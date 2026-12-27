//! `PlanNode::Reshape` dispatch arm.
//!
//! Per-correlation-group synthesis and trigger-row mutation. Blocking
//! grouping operator: it drains the predecessor's full output, groups
//! records by `partition_by`, optionally orders each group by `order_by`,
//! and per rule mutates the rows whose `when` predicate fires while
//! synthesizing new rows derived from those trigger rows. The dispatcher's
//! `Reshape` arm is a single delegating call into [`dispatch_reshape`].
//!
//! # Memory model
//!
//! Blocking and grouped: the whole input materializes into per-group
//! buffers before any output row leaves, because group observation must
//! see the complete group (the no-cascade contract forbids incremental
//! folding). The buffer is governed by the central
//! [`MemoryArbitrator`](crate::pipeline::memory::MemoryArbitrator): a
//! registered [`ReshapeConsumer`] reports the live group-buffer bytes, and
//! when the soft threshold trips the arm spills whole *input* records — not
//! post-processed output rows — through a [`SpillWriter`], then re-runs
//! mutation and synthesis on the reloaded group at finalize.
//!
//! Spilling input records (rather than output rows) is load-bearing for two
//! reasons. First, it preserves the no-cascade snapshot: synthesis re-runs
//! against the reloaded group exactly as it would in memory. Second, it
//! sidesteps a schema-width hazard — a `copy_from: none` synthesized row is
//! built against the *wider* output schema, while input records carry the
//! narrower input schema; a single spill file reconstructs every row against
//! one stored schema, so round-tripping a synthesized row would corrupt it.
//! Input records share one uniform schema per buffer slot, so the round-trip
//! is exact.
//!
//! A single oversized group is spilled incrementally — partitioned by the
//! upper bits of each record's admission sequence so successive spill waves
//! evict slices of the one group rather than buffering it whole — while
//! smaller groups stay resident under the byte budget. The consumer registers
//! at priority `15` (between grace-hash and external sort) and cannot
//! back-pressure: there is no upstream channel to gate once the predecessor
//! has drained. The buffer itself is walk-owned state registered in the
//! walk reclaim set, so a reclaim pass that another node's request starts
//! spills its resident groups as well.
//!
//! # No-cascade contract
//!
//! Every rule observes the **original** group snapshot. A row mutated by
//! rule A is not re-observed by rule B; conflicting writes are detected and
//! the whole group is rolled back rather than silently order-dependent.

use clinker_record::owned_storage::SharedStorage;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use clinker_record::{FieldMetadata, GroupByKey, Record, Schema, Value};
use cxl::eval::{EvalContext, EvalResult, ProgramEvaluator};
use petgraph::graph::NodeIndex;

use crate::executor::dispatch::{
    ExecutorContext, admit_node_buffer, finalize_node_rooted_windows, node_buffer_spill_allowed,
    push_dlq, require_single_input_node_buffer_slot, source_file_arc_of, source_name_arc_of,
    tee_emit_to_region_input_buffers,
};
use crate::executor::giant_group_error;
use crate::executor::node_buffer::resident_record_reclaimable_bytes;
use crate::executor::stream_event::SourceRowId;
use crate::executor::{DlqEntry, DlqFailureStamp};
use crate::pipeline::memory::walk::{
    OwnedSpillResult, WalkOwnedRegistration, WalkOwnedSpill, register_walk_owned,
};
use crate::pipeline::memory::{
    ConsumerHandle, ConsumerId, ConsumerSpillError, MemoryArbitrator, MemoryConsumer,
};
use crate::pipeline::sort_key::ResolvedSortKeys;
use crate::pipeline::spill::{SpillFile, SpillWriter};
use clinker_core_types::dlq::{DlqErrorCategory, stage_reshape_mutation_conflict};
use clinker_plan::config::SortField;
use clinker_plan::config::pipeline_node::{
    CopyFrom, RESHAPE_MUTATED_BY_COLUMN, RESHAPE_SYNTHESIZED_BY_COLUMN, RESHAPE_SYNTHETIC_COLUMN,
    ReshapeBody,
};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{
    CompiledReshapeRule, ExecutionPlanDag, PlanNode, single_predecessor,
};
use clinker_plan::runtime_error::{ConsumerLabel, MemorySurface, RowPosition};

use crate::executor::NullStorage;

/// A compiled rule: the trigger predicate plus the per-field mutation and
/// synthesis assignment evaluators. The evaluators are rebuilt here per
/// dispatch (by [`build_rules`]) from the rule's on-node typed programs —
/// the `ProgramEvaluator` holds per-thread state and is non-`Clone`, so it
/// cannot live on the node; the typechecking itself happened once at
/// lowering, mirroring how Route and Aggregation rebuild their evaluators
/// off-node.
struct CompiledRule {
    name: String,
    /// `filter <when>` — `Emit` iff the row is a trigger row.
    when: ProgramEvaluator,
    /// `mutate.set` field → `emit <field> = <expr>` evaluator.
    set: Vec<(String, ProgramEvaluator)>,
    /// Present iff the rule synthesizes rows.
    synth: Option<CompiledSynth>,
}

/// Compiled synthesis action.
struct CompiledSynth {
    copy_from: CopyFrom,
    /// `overrides` field → `emit <field> = <expr>` evaluator.
    overrides: Vec<(String, ProgramEvaluator)>,
}

/// Spill priority for the Reshape group buffer: between grace-hash (`10`)
/// and external sort (`20`). A grouped record buffer is costlier to evict
/// than grace partitions (reload re-runs synthesis CPU) but cheaper than an
/// external-sort merge. The plan-time mirror in `arbitration_class` returns
/// the same constant.
const RESHAPE_SPILL_PRIORITY: i32 = 15;

/// Maximum partition fan-out used to slice one oversized group across
/// successive spill waves. 12 bits (4096 partitions) matches the grace-hash
/// cap: beyond it, per-file overhead outweighs further skew reduction.
const MAX_SKEW_PARTITION_BITS: u32 = 12;

/// Arbitrator-facing wrapper over the Reshape group buffer.
///
/// Blocking operator: reports the live group-buffer byte footprint through a
/// shared [`ConsumerHandle`] and cannot back-pressure (no upstream channel
/// remains once the predecessor has drained). On `try_spill` it flips the
/// handle's spill-request flag; the dispatch loop reads it at the next
/// grouping boundary and evicts resident groups to disk in-thread, mirroring
/// the aggregate spill-request handshake.
///
/// The buffer is also walk-owned state registered under this consumer
/// ([`ReshapeGroups`]), so a reclaim pass that elects it spills the resident
/// groups at once. It ranks by the figure the buffer records on the handle:
/// what that spill frees now. Rows already on disk count 0, and so do rows
/// taken out of the buffer for the rules, which no spill can reach.
struct ReshapeConsumer {
    handle: Arc<ConsumerHandle>,
}

impl ReshapeConsumer {
    fn new(handle: Arc<ConsumerHandle>) -> Self {
        Self { handle }
    }
}

impl MemoryConsumer for ReshapeConsumer {
    fn current_usage(&self) -> u64 {
        self.handle.bytes()
    }

    /// What a spill of the resident groups frees now, as the buffer last
    /// recorded it after a push, spill or take.
    fn reclaimable_bytes(&self) -> u64 {
        self.handle.reclaimable()
    }

    fn peak_charged_bytes(&self) -> Option<u64> {
        Some(self.handle.peak_bytes())
    }

    fn spill_priority(&self) -> i32 {
        RESHAPE_SPILL_PRIORITY
    }

    fn try_spill(&self, target_bytes: u64) -> Result<u64, ConsumerSpillError> {
        self.handle.request_spill();
        let bytes = self.handle.bytes();
        if bytes >= target_bytes {
            Ok(bytes)
        } else {
            Err(ConsumerSpillError::BelowTarget {
                target: target_bytes,
                freed: bytes,
            })
        }
    }

    fn can_back_pressure(&self) -> bool {
        false
    }
}

/// Context carrier kept lazy until the node-kind guard has succeeded. Normal
/// dispatch passes the live executor context directly; the feature-gated
/// mismatch matrix uses the inert carrier to prove rejection precedes input
/// drain, rule evaluation, partition mutation, consumer registration, or spill.
pub(crate) enum ReshapeDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(feature = "test-utils")]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for ReshapeDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real reshape boundary with an inert context so tests can
    /// prove a wrong node returns before partition, rule, or spill state.
    #[doc(hidden)]
    pub fn dispatch_reshape_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_reshape(ReshapeDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// A detected runtime mutation conflict: two rules wrote the same field on
/// the same group row. Captured as owned data so the DLQ push (which needs
/// `&mut ExecutorContext`) runs after the eval context's immutable borrow
/// is released.
struct MutationConflict {
    rule_a: String,
    rule_b: String,
    field: String,
    record: Record,
    row_num: crate::executor::stream_event::SourceRowId,
    failed_at: DlqFailureStamp,
}

/// Execute the `Reshape` arm for `node_idx`. Drains the predecessor,
/// groups by `partition_by`, applies each rule's mutation and synthesis
/// per group, routes mutation conflicts to the DLQ (rolling back the whole
/// group), and emits originals (mutated, audit-stamped) followed by
/// synthesized rows. Blocking: the full input materializes before the
/// first output row leaves.
pub(crate) fn dispatch_reshape<'borrow, 'plan>(
    ctx: impl Into<ReshapeDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let PlanNode::Reshape {
        ref name,
        ref config,
        ref order_by,
        ref output_schema,
        ref compiled_rules,
        ..
    } = *node
    else {
        return Err(crate::executor::invariant::dispatch_mismatch(
            "dispatch_reshape",
            "reshape",
            node.kind_name(),
            node.name(),
        ));
    };
    #[cfg(feature = "test-utils")]
    let ReshapeDispatchContext::Live(ctx) = ctx.into() else {
        panic!("reshape dispatcher accessed inert context after accepting a reshape node")
    };
    #[cfg(not(feature = "test-utils"))]
    let ReshapeDispatchContext::Live(ctx) = ctx.into();
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Reshape, name);
    let result: Result<u64, PipelineError> = (|| {
        let pred = single_predecessor(current_dag, node_idx, "reshape", name)?;
        let producer_port = current_dag
            .graph
            .find_edge(pred, node_idx)
            .and_then(|edge| current_dag.graph.edge_weight(edge))
            .and_then(|edge| edge.producer_port.as_deref());
        let input_buffer = require_single_input_node_buffer_slot(
            ctx,
            node_idx,
            pred,
            name,
            current_dag.graph[pred].name(),
            producer_port,
        )?;
        let (input_buffer, _input_reservation) =
            input_buffer.into_materialized_parts(&ctx.memory_budget, name)?;
        let (input, input_puncts): (
            Vec<(Record, crate::executor::stream_event::SourceRowId)>,
            Vec<crate::executor::stream_event::Punctuation>,
        ) = input_buffer.drain_split()?;

        if input.is_empty() {
            // Empty-input fast path returns BEFORE any consumer registers, so
            // there is nothing to deregister: a `ConsumerId` left registered on
            // an early return inflates the run's peak for every downstream stage.
            finalize_node_rooted_windows(ctx, current_dag, node_idx, &[])?;
            tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &[])?;
            admit_node_buffer(
                ctx,
                current_dag,
                name,
                node_idx,
                Vec::new(),
                input_puncts,
                node_buffer_spill_allowed(current_dag, node_idx),
            )?;
            return Ok(0);
        }

        // Register the group buffer with the arbitrator only after the
        // empty-input guard, so the no-work path never leaks a consumer. The
        // handle's byte counter tracks live resident-group bytes; the wrapper
        // reads it on every arbitration round.
        let (consumer_id, handle) = register_reshape_consumer(&ctx.memory_budget, name)?;

        // Every exit path past this point must deregister `consumer_id`, so the
        // grouping/finalize work runs inside a closure whose result is matched
        // below — success, conflict-DLQ, and hard error all funnel through the
        // single `unregister_consumer` call.
        // The validated, placement-only ordering, in the form the Sort node's
        // comparator takes. Converted once per dispatch, not once per group.
        let order_fields: Vec<SortField> = order_by.iter().map(SortField::from).collect();
        let result = run_reshape_grouped(
            ctx,
            current_dag,
            node_idx,
            name,
            config,
            output_schema,
            compiled_rules,
            input,
            input_puncts,
            consumer_id,
            &handle,
            &order_fields,
        );
        ctx.memory_budget.unregister_consumer(consumer_id);
        result
    })();
    ctx.finish_operator_signal(op_signal, &result);
    result.map(|_| ())
}

/// Register the consumer that charges node `name`'s group buffer, as a
/// Reshape's held group rows.
fn register_reshape_consumer(
    budget: &MemoryArbitrator,
    name: &str,
) -> Result<(ConsumerId, Arc<ConsumerHandle>), PipelineError> {
    let handle = ConsumerHandle::new();
    let consumer_id = budget.register_node_consumer(
        Arc::new(ReshapeConsumer::new(handle.clone())),
        handle.clone(),
        ConsumerLabel {
            node: name.to_string(),
            surface: MemorySurface::ReshapeGroups,
        },
    )?;
    Ok((consumer_id, handle))
}

/// Group the drained input, spilling resident groups to disk under memory
/// pressure, then finalize each group (reloading spilled groups) through
/// [`process_group`] and admit the output buffer.
///
/// Split out of [`dispatch_reshape`] so the consumer deregistration there
/// covers every exit — success, mutation-conflict DLQ, and hard error all
/// return through this function's `Result`.
#[allow(clippy::too_many_arguments)]
fn run_reshape_grouped(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
    config: &ReshapeBody,
    output_schema: &SharedStorage<Schema>,
    compiled_rules: &[CompiledReshapeRule],
    input: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    input_puncts: Vec<crate::executor::stream_event::Punctuation>,
    consumer_id: ConsumerId,
    handle: &Arc<ConsumerHandle>,
    order_fields: &[SortField],
) -> Result<u64, PipelineError> {
    // Rebuild the per-dispatch evaluators from the node's compiled rule
    // programs (typechecked once at lowering). The `ProgramEvaluator` is
    // non-`Clone` and holds per-thread state, so it is reconstructed here
    // rather than carried on the node — the same seam Route/Aggregation use.
    let mut rules = build_rules(compiled_rules);
    // The schema is uniform across a node_buffer slot, so the first record's
    // schema drives the spill schema for the raw-record group buffer.
    let input_schema = input[0].0.schema().clone();

    // The spill file stores INPUT records, so the spill schema is the input
    // schema. The compression FLAG, however, is resolved against the
    // output-schema width so the on-disk format matches what `--explain`
    // projects for this stage — `spill_decision_column_count` reads the
    // stored (widened) output schema, and the two must agree. The flag is
    // independent of the schema header, so an output-width-resolved flag over
    // an input-schema file is consistent.
    let spill_compress = ctx
        .spill_compress
        .resolve_for_schema(output_schema.column_count(), ctx.batch_size as u64);

    // Accumulate records into per-group buffers, spilling resident groups (or
    // slices of one oversized group) to disk whenever the arbitrator reports
    // the soft threshold is crossed. `handle` mirrors the live resident-byte
    // footprint for the arbitration round.
    // The spill path needs only the arbitrator and the spill root, not the
    // whole executor context — clone the cheap handles up front so the per-
    // record loop borrows neither `ctx` mutably nor immutably across the call.
    let budget = Arc::clone(&ctx.memory_budget);
    let spill_root = Arc::clone(&ctx.spill_root_path);

    // The buffer lives in a walk-owned cell, borrowed only inside one push,
    // one spill or one take of a group; every other step below runs with it
    // free.
    let groups = ReshapeGroups::register(
        &budget,
        consumer_id,
        handle,
        name,
        &spill_root,
        ReshapeGroupBuffer::new(input_schema.clone(), spill_compress),
    )?;
    for (record, row_num) in input {
        let key = partition_key(&record, &config.partition_by);
        groups.push(key, record, row_num);
        // Poll for self-spill pressure at every admission. `should_spill_self`
        // updates the peak and reports the soft-threshold crossing WITHOUT
        // running the pausing arbitration round: Reshape relieves pressure by
        // spilling its OWN buffer in-thread, and that round can elect and
        // `pause()` a back-pressureable Source in a concurrent DAG branch that
        // Reshape never resumes — the deadlock the hash aggregator avoids the
        // same way. `take_spill_request` still honors a spill nudge another
        // stage's arbitration round set on this consumer.
        if budget.should_spill_self() || handle.take_spill_request() {
            groups.spill_until_under_budget(&budget)?;
        }
    }

    // Finalize: stream each group back in first-seen order (from memory when
    // it never spilled, else reloaded from its spill files and restored to
    // arrival order), re-sort by `order_by`, and run the rule kernel
    // unchanged. Releasing each group's resident bytes as it finalizes keeps
    // the buffer footprint shrinking through the drain. The hard limit gates
    // a single correlation group that is too large to observe whole.
    let hard_limit = budget.hard_limit();
    let mut out: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    let group_order = groups.take_group_order();
    let mut order: Option<ResolvedSortKeys> = None;
    for key in group_order {
        let mut group = groups.take_group(&key, hard_limit, &budget)?;
        order_group(&mut group, order_fields, &mut order);
        if let Some(conflict) =
            process_group(ctx, name, &mut rules, output_schema, group, &mut out)?
        {
            dlq_group_conflict(ctx, name, &conflict)?;
        }
    }
    // Every group is taken: the buffer and its registration leave before
    // the output is emitted.
    drop(groups);

    let records_out = out.len() as u64;
    finalize_node_rooted_windows(ctx, current_dag, node_idx, &out)?;
    tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &out)?;
    admit_node_buffer(
        ctx,
        current_dag,
        name,
        node_idx,
        out,
        input_puncts,
        node_buffer_spill_allowed(current_dag, node_idx),
    )?;
    Ok(records_out)
}

/// One buffered input record plus the two identities the spill round-trip must
/// preserve: a Reshape-local admission sequence that orders the record within
/// its group, and the upstream source-row identity the rule kernel needs for
/// source attribution and DLQ row identity.
///
/// `seq` — not the source-row identity — is the ordering key. The typed
/// identity distinguishes sources but does not encode their interleaved arrival
/// order after a `Merge`. The Reshape-local sequence is assigned once per
/// admitted record from a single monotonic counter, so it is globally unique
/// across all sources and captures the true merged arrival order.
struct BufferedRecord {
    record: Record,
    /// Reshape-local monotonic admission sequence; the within-group sort key.
    seq: u64,
    /// Upstream source-row identity, carried through for the rule kernel.
    row_num: crate::executor::stream_event::SourceRowId,
}

/// Spill payload for a buffered Reshape input record: the admission sequence
/// and the source-row identity, both reconstructed on reload. `SpillWriter` is
/// generic over the payload type, so this changes only what Reshape stores
/// per record — not the shared spill envelope or `RecordPayload`.
type ReshapeSpillPayload = (u64, crate::executor::stream_event::SourceRowId);

/// One group's buffered input records: a resident tail plus any slices
/// already evicted to disk.
///
/// Spill writes the raw input records (one uniform input schema), so reload
/// reconstructs them exactly and synthesis re-runs in memory at finalize.
/// A group may hold both spilled slices and a resident tail at once — under
/// skew, one oversized group is sliced across successive spill waves while
/// its newest arrivals stay resident until the next trip.
struct ReshapeGroupState {
    /// Records still in memory for this group, in arrival order.
    resident: Vec<BufferedRecord>,
    /// Estimated heap bytes of `resident`, maintained incrementally so the
    /// buffer's running total never rescans the group.
    resident_bytes: usize,
    /// Estimated in-memory heap bytes of the records already spilled to disk,
    /// summed at spill time. Drives the finalize-budget guard: a group whose
    /// reloaded footprint (`resident_bytes + spilled_bytes`) exceeds the hard
    /// limit cannot be observed whole, so finalize fails loud rather than
    /// OOMing on reload.
    spilled_bytes: usize,
    /// What spilling `resident` frees now, each row counted as a slot
    /// counts it ([`resident_record_reclaimable_bytes`]).
    reclaimable_bytes: u64,
    /// Input-record slices already written to disk, oldest first. Reloaded at
    /// finalize and merged with `resident` back into arrival order (by the
    /// admission sequence) so a spilled group emits identically to a resident
    /// one.
    spilled: Vec<SpillFile<ReshapeSpillPayload>>,
    /// The source-row identity of the group's first record, which names the
    /// group in a diagnostic without printing its key.
    first_row: SourceRowId,
}

impl ReshapeGroupState {
    fn new(first_row: SourceRowId) -> Self {
        Self {
            first_row,
            resident: Vec::new(),
            resident_bytes: 0,
            spilled_bytes: 0,
            reclaimable_bytes: 0,
            spilled: Vec::new(),
        }
    }
}

/// Per-group input buffer with arbitrator-driven spill.
///
/// Holds every drained input record grouped by `partition_by` in first-seen
/// order. Under memory pressure it evicts whole resident groups to disk
/// largest-first; a single group too large to fit on its own is sliced by
/// the upper bits of each record's admission sequence so successive waves
/// spill slices of the one group rather than buffering it whole. At finalize
/// each group is streamed back — resident records plus reloaded spill slices in
/// arrival order — and the kernel runs unchanged.
struct ReshapeGroupBuffer {
    /// Input schema every spill file stores and reloads against.
    input_schema: SharedStorage<Schema>,
    /// Whether spill files are LZ4-framed. Resolved once against the
    /// output-schema width so the on-disk format matches `--explain`.
    compress: bool,
    /// First-seen group order, the emission order at finalize.
    group_order: Vec<Vec<GroupByKey>>,
    /// Per-group buffered state.
    groups: HashMap<Vec<GroupByKey>, ReshapeGroupState>,
    /// Sum of every group's `resident_bytes`. Mirrored into the consumer
    /// handle so the arbitrator sees the live resident footprint.
    resident_bytes: usize,
    /// Sum of every group's `reclaimable_bytes`: what spilling every
    /// resident group frees now. Rows on disk or taken out count 0.
    reclaimable_bytes: u64,
    /// Next Reshape-local admission sequence. Incremented once per admitted
    /// record so the value stamped on each record is globally unique and
    /// monotonic in true (merged) arrival order across every source.
    next_seq: u64,
    /// The Source name behind each Source identity a group's first record
    /// carried, read from that record's `$source.name` stamp, or `None` when
    /// that record carried no stamp; one entry per Source identity seen.
    source_names: Vec<(clinker_plan::plan::PlanNodeId, Option<Arc<str>>)>,
}

impl ReshapeGroupBuffer {
    fn new(input_schema: SharedStorage<Schema>, compress: bool) -> Self {
        Self {
            input_schema,
            compress,
            group_order: Vec::new(),
            groups: HashMap::new(),
            resident_bytes: 0,
            reclaimable_bytes: 0,
            next_seq: 0,
            source_names: Vec::new(),
        }
    }

    /// Where `row` came from, as the dead-letter output names a row: its
    /// Source's name and its number among that Source's rows. `None` when no
    /// Source name is known for it (the group's first row carried no
    /// `$source.name` stamp): the report then names no group rather than an
    /// engine placeholder in the Source's place.
    fn row_position(&self, row: SourceRowId) -> Option<RowPosition> {
        let (_, name) = self
            .source_names
            .iter()
            .find(|(source, _)| *source == row.source())?;
        Some(RowPosition {
            source: name.as_deref()?.to_string(),
            row: row.ordinal(),
        })
    }

    /// Total resident (in-memory) input-record bytes across all groups.
    fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    /// What spilling every resident group frees now; 0 once nothing is
    /// resident.
    fn reclaimable_bytes(&self) -> u64 {
        self.reclaimable_bytes
    }

    /// Admit one record into its group, stamping a Reshape-local admission
    /// sequence and recording first-seen group order.
    fn push(
        &mut self,
        key: Vec<GroupByKey>,
        record: Record,
        row_num: crate::executor::stream_event::SourceRowId,
    ) {
        let bytes = estimated_input_bytes(&record);
        let reclaimable = resident_record_reclaimable_bytes(&record);
        let seq = self.next_seq;
        self.next_seq += 1;
        let order = &mut self.group_order;
        let names = &mut self.source_names;
        let state = self.groups.entry(key.clone()).or_insert_with(|| {
            order.push(key);
            if !names.iter().any(|(source, _)| *source == row_num.source()) {
                names.push((
                    row_num.source(),
                    crate::executor::dispatch::source_name_of(&record).map(Arc::from),
                ));
            }
            ReshapeGroupState::new(row_num)
        });
        state.resident.push(BufferedRecord {
            record,
            seq,
            row_num,
        });
        state.resident_bytes += bytes;
        self.resident_bytes += bytes;
        state.reclaimable_bytes += reclaimable;
        self.reclaimable_bytes += reclaimable;
    }

    /// Take the first-seen group order, consuming it for the finalize drain.
    fn take_group_order(&mut self) -> Vec<Vec<GroupByKey>> {
        std::mem::take(&mut self.group_order)
    }

    /// Evict resident groups to disk, largest-first, until the resident
    /// footprint drops back under the soft threshold (or nothing resident
    /// remains to evict). Refreshes `handle` to the live resident total after
    /// each eviction so the loop stops as soon as the buffer is back under
    /// budget rather than draining every group.
    ///
    /// Largest-resident-group-first matches the grace-hash Largest-Size
    /// victim policy: freeing the biggest holder reclaims the most headroom
    /// per spill. A single group whose resident tail alone still exceeds the
    /// budget is sliced incrementally by admission sequence rather than
    /// buffered whole — the cross-group resident peak stays bounded even under
    /// one giant correlation group.
    ///
    /// The stop condition keys on `self.resident_bytes` rather than the
    /// arbitrator's `should_spill_self`: that poll reads the monotonic
    /// `peak_rss` high-water, which never falls once crossed, so under a
    /// budget below baseline RSS it would report pressure forever and evict
    /// every group. The resident-byte total is the live, decreasing quantity
    /// that actually reflects what spilling reclaims.
    fn spill_until_under_budget(
        &mut self,
        node_name: &str,
        budget: &MemoryArbitrator,
        spill_root: &std::path::Path,
        handle: &Arc<ConsumerHandle>,
    ) -> Result<(), PipelineError> {
        let soft = budget.spill_threshold_bytes() as usize;
        // A zero/absent soft limit means "spill everything on any trip" — the
        // caller only enters this loop when the arbitrator already reported
        // pressure, so fall back to draining all resident groups.
        self.spill_resident_above(node_name, budget, spill_root, soft, |buffer| {
            handle.set_bytes(buffer.resident_bytes as u64);
            handle.set_reclaimable(buffer.reclaimable_bytes);
        })
        .map(|_| ())
    }

    /// Evict resident groups, largest first, until at most `keep` bytes stay
    /// resident, calling `evicted` after each eviction. A group larger than
    /// the soft threshold is sliced ([`Self::spill_group_partitioned`]),
    /// any other is spilled whole: the one per-group choice the Reshape's
    /// own spill and a reclaim pass both make. Returns whether any group was
    /// written.
    fn spill_resident_above(
        &mut self,
        node_name: &str,
        budget: &MemoryArbitrator,
        spill_root: &std::path::Path,
        keep: usize,
        mut evicted: impl FnMut(&Self),
    ) -> Result<bool, PipelineError> {
        let soft = budget.spill_threshold_bytes() as usize;
        let mut wrote = false;
        while self.resident_bytes > keep {
            let Some(key) = self.largest_resident_group() else {
                break;
            };
            let resident_bytes = self.groups[&key].resident_bytes;
            if resident_bytes > soft && soft > 0 {
                // One group dwarfs the budget on its own: slice it across
                // partitions so each wave evicts a fraction, never the whole
                // group at once.
                self.spill_group_partitioned(node_name, budget, spill_root, &key, soft)?;
            } else {
                self.spill_group_whole(node_name, budget, spill_root, &key)?;
            }
            wrote = true;
            evicted(self);
        }
        Ok(wrote)
    }

    /// Key of the resident group holding the most in-memory bytes, or `None`
    /// when every group is fully spilled.
    fn largest_resident_group(&self) -> Option<Vec<GroupByKey>> {
        self.groups
            .iter()
            .filter(|(_, s)| !s.resident.is_empty())
            .max_by_key(|(_, s)| s.resident_bytes)
            .map(|(k, _)| k.clone())
    }

    /// Evict one group's entire resident tail to a fresh spill file.
    fn spill_group_whole(
        &mut self,
        node_name: &str,
        budget: &MemoryArbitrator,
        spill_root: &std::path::Path,
        key: &[GroupByKey],
    ) -> Result<(), PipelineError> {
        let state = self
            .groups
            .get_mut(key)
            .expect("spill target group present");
        let records = std::mem::take(&mut state.resident);
        let freed = std::mem::take(&mut state.resident_bytes);
        self.resident_bytes -= freed;
        self.reclaimable_bytes -= std::mem::take(&mut state.reclaimable_bytes);
        let file = write_spill_slice(
            node_name,
            budget,
            spill_root,
            &self.input_schema,
            self.compress,
            records.iter(),
        )?;
        let state = self
            .groups
            .get_mut(key)
            .expect("spill target group present");
        state.spilled.push(file);
        // Carry the evicted records' in-memory footprint into the group's
        // on-disk total so the finalize-budget guard can size the reloaded
        // group without re-reading the file.
        state.spilled_bytes += freed;
        Ok(())
    }

    /// Slice one oversized group's resident tail across hash partitions,
    /// spilling enough partitions to bring the group's resident footprint
    /// under `soft`. The partition assignment uses the upper bits of each
    /// record's admission sequence, so a single giant group is evicted in
    /// fractions across successive waves and a duplicate-content group still
    /// distributes evenly.
    fn spill_group_partitioned(
        &mut self,
        node_name: &str,
        budget: &MemoryArbitrator,
        spill_root: &std::path::Path,
        key: &[GroupByKey],
        soft: usize,
    ) -> Result<(), PipelineError> {
        let state = self
            .groups
            .get_mut(key)
            .expect("partition-spill target group present");
        let resident = std::mem::take(&mut state.resident);
        let total_bytes = std::mem::take(&mut state.resident_bytes);
        self.resident_bytes -= total_bytes;
        self.reclaimable_bytes -= std::mem::take(&mut state.reclaimable_bytes);

        // Fan-out sized so each partition is roughly one `soft`-sized slice:
        // ceil(total / soft) rounded up to a power of two, capped at 4096.
        let parts_wanted = total_bytes.div_ceil(soft.max(1)).max(2);
        let bits =
            (usize::BITS - (parts_wanted - 1).leading_zeros()).clamp(1, MAX_SKEW_PARTITION_BITS);
        let shift = 64 - bits;

        let n = 1usize << bits;
        let mut buckets: Vec<Vec<BufferedRecord>> = (0..n).map(|_| Vec::new()).collect();
        let mut bucket_bytes: Vec<usize> = vec![0; n];
        for buffered in resident {
            // Partition on the admission sequence via the SplitMix64 finalizer:
            // the sequence is dense (`0, 1, 2, …`) so it varies only in its low
            // bits, but the slicer reads the *upper* bits — the finalizer
            // spreads that low-bit variation across the whole word so buckets
            // fill evenly. The sequence is globally unique, so a group of
            // duplicate-content records still distributes instead of collapsing
            // into one bucket. Deterministic, so a record lands in the same
            // bucket on every wave.
            let p = ((crate::sketch::splitmix64(buffered.seq) >> shift) as usize) & (n - 1);
            bucket_bytes[p] += estimated_input_bytes(&buffered.record);
            buckets[p].push(buffered);
        }

        // Spill whole buckets, largest first, until the group's residual
        // resident footprint drops under `soft`. `remaining` tracks the
        // un-spilled byte total straight off `bucket_bytes`, so the tail's
        // footprint is known without re-walking its records below.
        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&p| std::cmp::Reverse(bucket_bytes[p]));
        let mut remaining: usize = bucket_bytes.iter().sum();
        let mut spilled_files: Vec<SpillFile<ReshapeSpillPayload>> = Vec::new();
        for &p in &order {
            if remaining <= soft || buckets[p].is_empty() {
                continue;
            }
            let slice = std::mem::take(&mut buckets[p]);
            remaining -= bucket_bytes[p];
            let file = write_spill_slice(
                node_name,
                budget,
                spill_root,
                &self.input_schema,
                self.compress,
                slice.iter(),
            )?;
            spilled_files.push(file);
        }

        // Re-seat the un-spilled buckets as the group's resident tail (its
        // byte total is `remaining`) and record the freshly written slices.
        // The spilled fraction is `total_bytes - remaining`, accumulated into
        // the group's on-disk total for the finalize-budget guard.
        let tail: Vec<BufferedRecord> = buckets.into_iter().flatten().collect();
        let spilled_now = total_bytes - remaining;
        let retained_reclaimable = tail
            .iter()
            .map(|row| resident_record_reclaimable_bytes(&row.record))
            .sum::<u64>();
        let state = self
            .groups
            .get_mut(key)
            .expect("partition-spill target group present");
        state.resident = tail;
        state.resident_bytes = remaining;
        state.reclaimable_bytes = retained_reclaimable;
        self.reclaimable_bytes += retained_reclaimable;
        state.spilled_bytes += spilled_now;
        state.spilled.extend(spilled_files);
        self.resident_bytes += remaining;
        Ok(())
    }

    /// Reload one group's full record set in original arrival order, ready
    /// for the no-cascade rule kernel.
    ///
    /// No-cascade requires the WHOLE group resident at finalize (every rule
    /// observes the complete group), so a group whose reloaded footprint
    /// (`resident_bytes + spilled_bytes`) exceeds `hard_limit` cannot be
    /// observed within budget. The skew slicing bounds the *ingest* peak, but
    /// one correlation group bigger than the finalize budget has no in-budget
    /// representation — fail loud here rather than OOM on reload. A future
    /// two-pass finalize could lift this.
    ///
    /// A spilled group's records arrive in spill-file then bucket order, not
    /// arrival order, so the merged group is re-sorted by the Reshape-local
    /// admission sequence — a globally-unique, monotonic-in-arrival-order key
    /// that survives a multi-source `Merge` whose identities do not encode
    /// cross-source arrival order.
    /// A spilled group then emits identically to a resident one, which is
    /// essential because output must not depend on the memory budget. The
    /// never-spilled fast path keeps its already-ordered resident Vec
    /// untouched. The returned tuples carry the source-row identity the rule
    /// kernel needs; the admission sequence has done its job by reload.
    ///
    /// # Errors
    ///
    /// Returns [`PipelineError::MemoryBudgetExceeded`] (E310) when a single
    /// correlation group's reloaded footprint exceeds `hard_limit`.
    ///
    /// A spill file that cannot be read back currently surfaces through
    /// [`reshape_spill_error`]; see the classification caveat recorded there.
    fn take_group(
        &mut self,
        node_name: &str,
        key: &[GroupByKey],
        hard_limit: u64,
        arbitrator: &MemoryArbitrator,
    ) -> Result<Vec<(Record, crate::executor::stream_event::SourceRowId)>, PipelineError> {
        let state = self.groups.remove(key).expect("group key present in order");
        self.resident_bytes -= state.resident_bytes;
        self.reclaimable_bytes -= state.reclaimable_bytes;

        // Bounded-memory pillar: a group larger than the finalize budget
        // cannot be observed whole, so refuse it rather than OOM on reload.
        let group_bytes = (state.resident_bytes + state.spilled_bytes) as u64;
        if hard_limit > 0 && group_bytes > hard_limit {
            return Err(giant_group_error(
                arbitrator,
                node_name,
                MemorySurface::ReshapeGroups,
                group_bytes,
                self.row_position(state.first_row),
            ));
        }

        if state.spilled.is_empty() {
            // Fast path: never spilled, resident Vec already in arrival order.
            return Ok(state
                .resident
                .into_iter()
                .map(|b| (b.record, b.row_num))
                .collect());
        }

        let mut group: Vec<BufferedRecord> = Vec::new();
        for file in &state.spilled {
            let reader = file
                .reader()
                .map_err(|e| reshape_spill_error(node_name, e))?;
            for pair in reader {
                let (record, (seq, row_num)) =
                    pair.map_err(|e| reshape_spill_error(node_name, e))?;
                group.push(BufferedRecord {
                    record,
                    seq,
                    row_num,
                });
            }
        }
        group.extend(state.resident);
        // Restore arrival order: spill round-trips reorder records by file and
        // bucket, so a spilled group must be re-sorted by its admission
        // sequence to emit identically to a resident group.
        group.sort_by_key(|b| b.seq);
        Ok(group.into_iter().map(|b| (b.record, b.row_num)).collect())
    }
}

/// A Reshape's group buffer as walk-owned state: the buffer, and what
/// spilling it needs (the Reshape's node name, the run's spill root and the
/// handle of the consumer that charges it).
///
/// A reclaim pass that another consumer's request starts spills it
/// ([`WalkOwnedSpill`]) whenever the Reshape is between two of its own
/// operations on it, which is all the time but one push, one spill or one
/// take of a group.
struct ReshapeGroupCell {
    buffer: ReshapeGroupBuffer,
    node_name: String,
    spill_root: Arc<std::path::Path>,
    consumer: ConsumerId,
    handle: Arc<ConsumerHandle>,
}

impl ReshapeGroupCell {
    /// Mirror the buffer's resident charge onto the consumer's handle, and
    /// record there what spilling its resident groups frees now: the
    /// figure the consumer ranks by as a reclaim victim.
    fn publish(&self) {
        self.handle.set_bytes(self.buffer.resident_bytes() as u64);
        self.handle.set_reclaimable(self.buffer.reclaimable_bytes());
    }
}

impl WalkOwnedSpill for ReshapeGroupCell {
    /// A pass that elects the Reshape's consumer spills every resident
    /// group, each with the choice the Reshape's own spill makes, and
    /// records the files under the Reshape's node. It wrote when any group
    /// had rows resident. A buffer whose groups are all on disk or taken
    /// wrote nothing; one that holds no group holds no state. Never
    /// reserves.
    fn spill_owned(
        &mut self,
        id: ConsumerId,
        arbitrator: &MemoryArbitrator,
    ) -> Result<OwnedSpillResult, PipelineError> {
        if id != self.consumer || self.buffer.groups.is_empty() {
            return Ok(OwnedSpillResult::NotHeld);
        }
        let spilled = self.buffer.spill_resident_above(
            &self.node_name,
            arbitrator,
            &self.spill_root,
            0,
            |_| {},
        );
        self.publish();
        Ok(if spilled? {
            OwnedSpillResult::Wrote
        } else {
            OwnedSpillResult::NothingToWrite
        })
    }
}

/// A Reshape's group buffer in its walk-owned cell, registered in the walk
/// reclaim set under the Reshape's consumer for as long as this lives.
///
/// The cell is borrowed only inside one of the methods here (one push, one
/// spill, one take of a group), never across `partition_key`, a group's
/// sort, the rules, the dead-letter routing of a conflict or the emission
/// of the output, so a pass another request starts can always spill the
/// groups still resident.
struct ReshapeGroups {
    cell: Rc<RefCell<ReshapeGroupCell>>,
    /// Dropped with the cell, on every exit.
    _registration: WalkOwnedRegistration,
}

impl ReshapeGroups {
    /// Put `buffer` in a walk-owned cell for node `node_name`, whose consumer
    /// `consumer` charges it through `handle`, and register the cell on
    /// `budget`'s walk.
    ///
    /// # Errors
    ///
    /// As [`register_walk_owned`].
    fn register(
        budget: &MemoryArbitrator,
        consumer: ConsumerId,
        handle: &Arc<ConsumerHandle>,
        node_name: &str,
        spill_root: &Arc<std::path::Path>,
        buffer: ReshapeGroupBuffer,
    ) -> Result<Self, PipelineError> {
        let cell = Rc::new(RefCell::new(ReshapeGroupCell {
            buffer,
            node_name: node_name.to_string(),
            spill_root: Arc::clone(spill_root),
            consumer,
            handle: Arc::clone(handle),
        }));
        let registration = register_walk_owned(budget, consumer, handle, &cell)?;
        Ok(Self {
            cell,
            _registration: registration,
        })
    }

    /// Admit one record into its group.
    fn push(
        &self,
        key: Vec<GroupByKey>,
        record: Record,
        row_num: crate::executor::stream_event::SourceRowId,
    ) {
        let mut cell = self.cell.borrow_mut();
        cell.buffer.push(key, record, row_num);
        cell.publish();
    }

    /// The Reshape's own spill: evict resident groups until the buffer is
    /// back under the soft threshold.
    ///
    /// # Errors
    ///
    /// A failed spill, including E320 past the spill cap.
    fn spill_until_under_budget(&self, budget: &MemoryArbitrator) -> Result<(), PipelineError> {
        let mut cell = self.cell.borrow_mut();
        let cell = &mut *cell;
        let spilled = cell.buffer.spill_until_under_budget(
            &cell.node_name,
            budget,
            &cell.spill_root,
            &cell.handle,
        );
        cell.publish();
        spilled
    }

    /// Take the first-seen group order for the finalize drain.
    fn take_group_order(&self) -> Vec<Vec<GroupByKey>> {
        self.cell.borrow_mut().buffer.take_group_order()
    }

    /// Take group `key` out of the buffer, reloaded whole in arrival order.
    ///
    /// # Errors
    ///
    /// As [`ReshapeGroupBuffer::take_group`].
    fn take_group(
        &self,
        key: &[GroupByKey],
        hard_limit: u64,
        budget: &MemoryArbitrator,
    ) -> Result<Vec<(Record, crate::executor::stream_event::SourceRowId)>, PipelineError> {
        let mut cell = self.cell.borrow_mut();
        let cell = &mut *cell;
        let group = cell
            .buffer
            .take_group(&cell.node_name, key, hard_limit, budget);
        cell.publish();
        group
    }
}

/// Write one input-record slice to a fresh spill file, charging its on-disk
/// byte size against the arbitrator's per-stage and pipeline-wide spill
/// totals so `--explain` calibration and the disk-spill cap both see it.
///
/// Each record's payload carries its admission sequence (the reload sort key)
/// and its source-row identity (for the rule kernel) so both survive the
/// round-trip.
fn write_spill_slice<'a>(
    node_name: &str,
    budget: &MemoryArbitrator,
    spill_root: &std::path::Path,
    input_schema: &SharedStorage<Schema>,
    compress: bool,
    records: impl Iterator<Item = &'a BufferedRecord>,
) -> Result<SpillFile<ReshapeSpillPayload>, PipelineError> {
    let mut writer: SpillWriter<ReshapeSpillPayload> =
        SpillWriter::new(input_schema.clone(), Some(spill_root), compress)
            .map_err(|e| reshape_spill_error(node_name, e))?;
    for buffered in records {
        writer
            .write_pair(&buffered.record, &(buffered.seq, buffered.row_num))
            .map_err(|e| reshape_spill_error(node_name, e))?;
    }
    let file = writer
        .finish()
        .map_err(|e| reshape_spill_error(node_name, e))?;
    let bytes = std::fs::metadata(file.path()).map(|m| m.len()).unwrap_or(0);
    if budget.record_spill_bytes(node_name, bytes) {
        return Err(PipelineError::spill_cap_exceeded(
            node_name,
            budget.max_spill_bytes(),
            bytes,
            budget.cumulative_spill_bytes(),
        ));
    }
    Ok(file)
}

/// One input record's estimated buffered footprint: heap bytes plus the
/// owning [`BufferedRecord`] header overhead.
fn estimated_input_bytes(record: &Record) -> usize {
    record.estimated_heap_size() + std::mem::size_of::<BufferedRecord>()
}

/// Wrap a spill read/write fault from the Reshape group buffer as a hard
/// pipeline error. Spill faults are I/O failures, not data errors, so they
/// abort the run rather than route to the DLQ.
///
/// The `Internal` classification here is known to be wrong and is not a
/// contract to build on: a full or unavailable spill volume is host
/// infrastructure failing, not an engine invariant violated. The aggregate and
/// grace-hash paths map the same `SpillError` to `PipelineError::Spill`, which
/// keeps the E321 disk-full diagnostic and exits 4; this path flattens it to a
/// string and exits 1, so an orchestrator that retries infrastructure faults
/// treats a full disk here as a bad pipeline. Tracked in issue #1021 — changing
/// it moves an exit code, so it is not folded into an unrelated change.
fn reshape_spill_error(node_name: &str, e: clinker_plan::SpillError) -> PipelineError {
    PipelineError::Internal {
        op: "reshape",
        node: node_name.to_string(),
        detail: format!("group-buffer spill failed: {e}"),
    }
}

// Keep identities attached to records across stable ordering, even when
// several arrivals share a source ordinal and identical sort keys.
fn order_group<I>(
    group: &mut [(Record, I)],
    order_fields: &[SortField],
    order: &mut Option<ResolvedSortKeys>,
) {
    if !order_fields.is_empty() && group.len() >= 2 {
        // The Sort node's order, so each group's rows reach the rules in
        // the order a Sink `sort_order` would write them, with the
        // authored `null_order`. Stable, so arrival order breaks ties.
        // Resolved once per node, against the first sorted group's first
        // row, and re-bound in place for a group whose rows sit behind
        // another schema handle (one reloaded from a spill file).
        let keys = order.get_or_insert_with(|| {
            ResolvedSortKeys::for_sort_fields(order_fields, Some(group[0].0.schema()))
        });
        keys.bind_to(&group[0].0);
        group.sort_by(|(a, _), (b, _)| keys.compare(a, b));
    }
}

// Only a replay needs the trigger position. Keep live row storage unchanged,
// including the temporary vector of synthesized records.
trait GroupEvaluation {
    type Identity: Copy;
    fn context<'a>(
        &'a self,
        file: &'a Arc<str>,
        name: &'a Arc<str>,
        id: SourceRowId,
        record: &'a Record,
    ) -> EvalContext<'a>;
    fn source(identity: Self::Identity) -> SourceRowId;
}

impl GroupEvaluation for ExecutorContext<'_> {
    type Identity = SourceRowId;
    fn context<'a>(
        &'a self,
        file: &'a Arc<str>,
        name: &'a Arc<str>,
        id: SourceRowId,
        record: &'a Record,
    ) -> EvalContext<'a> {
        self.eval_ctx_for_record(file, name, id, record.doc_ctx())
    }
    fn source(identity: Self::Identity) -> SourceRowId {
        identity
    }
}

#[cfg(feature = "debugger")]
impl GroupEvaluation for EvalContext<'_> {
    // Keep the input event sequence attached through reordering and fan-out.
    // A missing event link stays missing even when its source is known.
    type Identity = (SourceRowId, Option<u64>);
    fn context<'a>(
        &'a self,
        file: &'a Arc<str>,
        name: &'a Arc<str>,
        id: SourceRowId,
        record: &'a Record,
    ) -> EvalContext<'a> {
        EvalContext {
            source_file: file,
            source_path: file,
            source_name: name,
            doc_ctx: record.doc_ctx(),
            ..self.with_row(id.ordinal())
        }
    }
    fn source(identity: Self::Identity) -> SourceRowId {
        identity.0
    }
}

/// Apply every rule to the original group. On conflict the caller owns
/// rejection handling and no emission from this group reaches the output.
fn process_group<C: GroupEvaluation>(
    ctx: &C,
    node_name: &str,
    rules: &mut [CompiledRule],
    output_schema: &SharedStorage<clinker_record::Schema>,
    group: Vec<(Record, C::Identity)>,
    out: &mut Vec<(Record, C::Identity)>,
) -> Result<Option<MutationConflict>, PipelineError> {
    // Per original row: accumulated field writes (field → (value, rule
    // name)). A second write to an already-written field by a different
    // rule is a conflict; the stored rule name names the prior writer.
    let mut mutations: Vec<HashMap<String, (Value, String)>> =
        (0..group.len()).map(|_| HashMap::new()).collect();
    // Per original row: the rule labels that mutated it, for the
    // `$meta.mutated_by` audit stamp.
    let mut mutated_by: Vec<Vec<String>> = (0..group.len()).map(|_| Vec::new()).collect();
    let mut synthesized = Vec::new();

    for rule in rules.iter_mut() {
        for (row_idx, (record, identity)) in group.iter().enumerate() {
            let row_num = C::source(*identity);
            // Per-record evaluation context carries the record's own
            // source attribution and envelope. The Arcs live for the
            // record's loop iteration so the borrowing `EvalContext` is
            // valid across every rule-program eval below.
            let source_file = source_file_arc_of(record);
            let source_name = source_name_arc_of(record);
            let eval_ctx = ctx.context(&source_file, &source_name, row_num, record);

            // `when` predicate: a trigger row emits.
            let triggered = matches!(
                rule.when
                    .eval_record::<NullStorage>(&eval_ctx, record, None)
                    .map_err(|e| reshape_eval_error(node_name, &rule.name, "when", e))?,
                EvalResult::Emit { .. } | EvalResult::EmitMany { .. }
            );
            if !triggered {
                continue;
            }

            // Mutation: evaluate each `set` expression and stage the write.
            let mut rule_mutated_this_row = false;
            for (field, evaluator) in rule.set.iter_mut() {
                let value = eval_scalar(evaluator, &eval_ctx, record, field)
                    .map_err(|e| reshape_eval_error(node_name, &rule.name, field, e))?;
                if let Some((_, prior_rule)) = mutations[row_idx].get(field) {
                    // Content-dependent collision two rules could not be
                    // proven disjoint at compile time. Capture the conflict
                    // and stop — the whole group rolls back to the DLQ.
                    return Ok(Some(MutationConflict {
                        rule_a: prior_rule.clone(),
                        rule_b: rule.name.clone(),
                        field: field.clone(),
                        record: record.clone(),
                        row_num,
                        failed_at: DlqFailureStamp::now(),
                    }));
                }
                mutations[row_idx].insert(field.clone(), (value, rule.name.clone()));
                rule_mutated_this_row = true;
            }
            if rule_mutated_this_row {
                mutated_by[row_idx].push(rule_label(node_name, &rule.name));
            }

            // Synthesis: derive a new row from this trigger row.
            if let Some(synth) = rule.synth.as_mut() {
                let mut new_row = match synth.copy_from {
                    CopyFrom::Trigger => clone_into_schema(record, output_schema),
                    // Only the user columns start null: binding guarantees a
                    // `copy_from: none` rule overrides every one of them. The
                    // row still derives from its trigger, so it keeps the
                    // trigger's `$source.*` identity just as it borrows the
                    // trigger's `SourceRowId` below.
                    CopyFrom::None => project_into_schema(record, output_schema, is_source_stamp),
                };
                for (field, evaluator) in synth.overrides.iter_mut() {
                    let value = eval_scalar(evaluator, &eval_ctx, record, field)
                        .map_err(|e| reshape_eval_error(node_name, &rule.name, field, e))?;
                    new_row.set(field, value);
                }
                stamp_audit(&mut new_row, true, &rule_label(node_name, &rule.name), &[]);
                synthesized.push((new_row, *identity));
            }
        }
    }

    // No conflict: emit originals (with staged mutations + audit stamps)
    // followed by synthesized rows, preserving within-group order.
    for (row_idx, (record, identity)) in group.into_iter().enumerate() {
        let mut row = clone_into_schema(&record, output_schema);
        for (field, (value, _)) in mutations[row_idx].drain() {
            row.set(&field, value);
        }
        stamp_audit(&mut row, false, "", &mutated_by[row_idx]);
        out.push((row, identity));
    }
    out.append(&mut synthesized);
    Ok(None)
}

/// Push a `MutationConflict` DLQ entry for the colliding row and roll the
/// whole group back. Returns `Ok(())` so the caller skips emitting this
/// group's rows.
fn dlq_group_conflict(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    conflict: &MutationConflict,
) -> Result<(), PipelineError> {
    let MutationConflict {
        rule_a,
        rule_b,
        field,
        record,
        row_num,
        failed_at,
    } = conflict;
    let stage = stage_reshape_mutation_conflict(node_name, rule_a, rule_b);
    let source_name = source_name_arc_of(record);
    push_dlq(
        ctx,
        DlqEntry {
            source_row: *row_num,
            category: DlqErrorCategory::MutationConflict,
            error_message: format!(
                "reshape {node_name:?}: rules {rule_a:?} and {rule_b:?} both write field \
                 {field:?} on the same row — the correlation group is rolled back"
            ),
            original_record: record.clone(),
            stage: Some(stage),
            route: None,
            trigger: true,
            source_name,
            triggering_field: Some(Arc::from(field.as_str())),
            triggering_value: None,
            failed_at: *failed_at,
        },
    )
}

/// Evaluate a single-`emit` scalar program and extract the assigned value.
fn eval_scalar(
    evaluator: &mut ProgramEvaluator,
    eval_ctx: &EvalContext<'_>,
    record: &Record,
    field: &str,
) -> Result<Value, cxl::eval::EvalError> {
    match evaluator.eval_record::<NullStorage>(eval_ctx, record, None)? {
        EvalResult::Emit { mut fields, .. } => {
            Ok(fields.shift_remove(field).unwrap_or(Value::Null))
        }
        EvalResult::EmitMany { .. } | EvalResult::Skip(_) => Ok(Value::Null),
    }
}

/// Rebuild the per-dispatch executor rules from the node's compiled rule
/// programs. Each [`CompiledReshapeRule`] carries the typechecked
/// `Arc<TypedProgram>`s (built once at lowering); the `ProgramEvaluator`
/// (non-`Clone`, holds per-thread state) is reconstructed here per dispatch,
/// mirroring how Route and Aggregation rebuild their evaluators off-node.
fn build_rules(compiled_rules: &[CompiledReshapeRule]) -> Vec<CompiledRule> {
    compiled_rules
        .iter()
        .map(|r| CompiledRule {
            name: r.name.clone(),
            when: ProgramEvaluator::new(Arc::clone(&r.when), false),
            set: r
                .set
                .iter()
                .map(|(field, prog)| {
                    (
                        field.clone(),
                        ProgramEvaluator::new(Arc::clone(prog), false),
                    )
                })
                .collect(),
            synth: r.synth.as_ref().map(|s| CompiledSynth {
                copy_from: s.copy_from,
                overrides: s
                    .overrides
                    .iter()
                    .map(|(field, prog)| {
                        (
                            field.clone(),
                            ProgramEvaluator::new(Arc::clone(prog), false),
                        )
                    })
                    .collect(),
            }),
        })
        .collect()
}

/// Extract the `partition_by` key tuple from a record. Mirrors the
/// correlation-buffer keying: an empty string and a null both map to
/// `GroupByKey::Null` so a missing partition value groups consistently.
fn partition_key(record: &Record, partition_by: &[String]) -> Vec<GroupByKey> {
    partition_by
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            let v = record.get(f).unwrap_or(&Value::Null);
            if v.is_null() || matches!(v, Value::String(s) if s.is_empty()) {
                return GroupByKey::Null;
            }
            clinker_record::value_to_group_key(v, f, idx as u64)
                .ok()
                .flatten()
                .unwrap_or(GroupByKey::Null)
        })
        .collect()
}

/// Re-key a record onto the (audit-widened) output schema, carrying every
/// matching column value through and defaulting new columns to null.
fn clone_into_schema(record: &Record, schema: &SharedStorage<clinker_record::Schema>) -> Record {
    project_into_schema(record, schema, |_| true)
}

/// Re-key a record onto the (audit-widened) output schema, carrying through
/// the value of each output column whose metadata `carry` admits and that the
/// record also has. Every other column starts null. The one re-keying path
/// for Reshape output rows, so an original, a `copy_from: trigger` row and a
/// `copy_from: none` row cannot disagree on how a carried column is read.
fn project_into_schema(
    record: &Record,
    schema: &SharedStorage<clinker_record::Schema>,
    carry: impl Fn(Option<&FieldMetadata>) -> bool,
) -> Record {
    let mut values = Vec::with_capacity(schema.column_count());
    for (idx, col) in schema.columns().iter().enumerate() {
        let value = if carry(schema.field_metadata(idx)) {
            record.get(col.as_ref()).cloned()
        } else {
            None
        };
        values.push(value.unwrap_or(Value::Null));
    }
    Record::new(schema.clone(), values)
}

/// The engine's per-record source identity stamps: `$source.file`,
/// `$source.name` and `$source.event_time`. A synthesized row inherits these
/// from its trigger whatever its `copy_from`, so it is attributed to the
/// trigger's Source downstream (dead-letter routing, per-source counters and
/// `$source.*` reads) rather than to the unstamped `<merged>` stand-in.
fn is_source_stamp(meta: Option<&FieldMetadata>) -> bool {
    matches!(
        meta,
        Some(
            FieldMetadata::SourceFile | FieldMetadata::SourceName | FieldMetadata::SourceEventTime
        )
    )
}

/// Write the three `$meta.*` audit columns onto a row.
fn stamp_audit(row: &mut Record, synthetic: bool, synthesized_by: &str, mutated_by: &[String]) {
    row.set(RESHAPE_SYNTHETIC_COLUMN, Value::Bool(synthetic));
    row.set(
        RESHAPE_SYNTHESIZED_BY_COLUMN,
        Value::String(synthesized_by.into()),
    );
    row.set(
        RESHAPE_MUTATED_BY_COLUMN,
        Value::String(mutated_by.join(",").into()),
    );
}

/// `<node>:<rule>` audit label.
fn rule_label(node_name: &str, rule_name: &str) -> String {
    format!("{node_name}:{rule_name}")
}

/// Wrap a CXL eval error from a rule fragment as a hard pipeline error.
/// Rule-fragment eval errors are setup-invariant violations (the fragment
/// typechecked at bind time), so they abort rather than route to the DLQ.
fn reshape_eval_error(
    node_name: &str,
    rule_name: &str,
    field: &str,
    e: cxl::eval::EvalError,
) -> PipelineError {
    PipelineError::Internal {
        op: "reshape",
        node: node_name.to_string(),
        detail: format!("rule {rule_name:?} field {field:?} eval failed: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::memory::NoOpPolicy;
    use clinker_plan::plan::{EntityRef, PlanNodeId};

    fn schema() -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(vec!["gid".into(), "payload".into()])))
    }

    /// One record carrying a `gid` group key and a fixed-width `payload`
    /// string, so each record has a predictable, non-trivial heap footprint.
    fn rec(schema: &SharedStorage<Schema>, gid: &str, payload: &str) -> Record {
        Record::new(
            schema.clone(),
            vec![Value::String(gid.into()), Value::String(payload.into())],
        )
    }

    fn source_row(ordinal: u64) -> crate::executor::stream_event::SourceRowId {
        crate::executor::stream_event::SourceRowId::new(PlanNodeId::new(23), ordinal)
    }

    /// [`schema`] with the `$source.name` stamp Source ingest adds.
    fn stamped_schema() -> SharedStorage<Schema> {
        clinker_record::SchemaBuilder::with_capacity(3)
            .with_field("gid")
            .with_field("payload")
            .with_field_meta("$source.name", FieldMetadata::SourceName)
            .build()
    }

    /// [`rec`] as Source `orders` read it, over [`stamped_schema`].
    fn stamped_rec(schema: &SharedStorage<Schema>, gid: &str, payload: &str) -> Record {
        Record::new(
            schema.clone(),
            vec![
                Value::String(gid.into()),
                Value::String(payload.into()),
                Value::from("orders"),
            ],
        )
    }

    /// The identity Source ingest mints for its `index`-th row (from 0):
    /// ordinals count from the first row, as the dead-letter output does.
    fn ingest_row(index: u64) -> crate::executor::stream_event::SourceRowId {
        source_row(crate::executor::stream_event::SourceRowId::FIRST_ORDINAL + index)
    }

    /// An arbitrator whose soft limit is `soft_bytes` and whose seeded peak
    /// RSS is well below it, so `should_spill_self` is driven purely by the
    /// caller's explicit spill calls rather than the live process RSS.
    /// An arbitrator held to exactly `limit` bytes, for a report that must
    /// name the limit a finalize gate enforced.
    fn limit_of(limit: u64) -> MemoryArbitrator {
        MemoryArbitrator::with_policy(limit, 0.80, 0.70, Box::new(NoOpPolicy))
    }

    fn arbitrator(soft_bytes: u64) -> MemoryArbitrator {
        // soft = limit * 0.80, so limit = soft / 0.80.
        let limit = (soft_bytes as f64 / 0.80) as u64;
        let arb = MemoryArbitrator::with_policy(limit, 0.80, 0.70, Box::new(NoOpPolicy));
        // Keep the RSS arm quiet: a tiny seeded peak never trips the soft
        // limit, so the buffer's own resident-byte total governs spilling.
        arb.set_peak_rss_for_test(1);
        arb
    }

    /// The single group key these tests partition on.
    fn single_group_key() -> Vec<GroupByKey> {
        vec![GroupByKey::Str("g".into())]
    }

    /// The `partition_by` field list that produced [`single_group_key`], so a
    /// diagnostic can name the group as the author declared it.
    fn partition_by() -> Vec<String> {
        vec!["gid".to_string()]
    }

    /// Accumulate `n` records into one group, spilling whenever the resident
    /// footprint exceeds the arbitrator's soft limit — the same admit-then-
    /// spill cadence the dispatch loop runs. Returns the populated buffer.
    fn fill_single_group(
        schema: &SharedStorage<Schema>,
        arb: &MemoryArbitrator,
        spill_root: &std::path::Path,
        n: u64,
    ) -> ReshapeGroupBuffer {
        fill_single_group_with(
            schema,
            arb,
            spill_root,
            (0..n).map(|row_num| {
                let payload = format!("{row_num:063}");
                (rec(schema, "g", &payload), source_row(row_num))
            }),
        )
    }

    /// [`fill_single_group`] over the given rows and their identities.
    fn fill_single_group_with(
        schema: &SharedStorage<Schema>,
        arb: &MemoryArbitrator,
        spill_root: &std::path::Path,
        rows: impl IntoIterator<Item = (Record, crate::executor::stream_event::SourceRowId)>,
    ) -> ReshapeGroupBuffer {
        let handle = ConsumerHandle::new();
        let mut buffer = ReshapeGroupBuffer::new(schema.clone(), true);
        for (row, row_num) in rows {
            buffer.push(single_group_key(), row, row_num);
            handle.set_bytes(buffer.resident_bytes() as u64);
            if arb.spill_threshold_bytes() < buffer.resident_bytes() as u64 {
                buffer
                    .spill_until_under_budget("rs", arb, spill_root, &handle)
                    .unwrap();
            }
        }
        buffer
    }

    // F2: a group with no `order_by` whose records partition-spill across
    // buckets must reload in arrival (row-number) order, identical to the
    // never-spilled path. The bug reassembled by bucket/spill order, making
    // emit order depend on the memory budget.
    #[test]
    fn partition_spill_preserves_arrival_order() {
        let schema = schema();
        let spill_root = tempfile::tempdir().unwrap();
        // One group, 64 records, each ~64-byte payload. Total ~5 KiB; a 512 B
        // soft limit forces the single group to partition-spill.
        let arb = arbitrator(512);
        let key = single_group_key();
        let mut buffer = fill_single_group(&schema, &arb, spill_root.path(), 64);
        // The group must have spilled (otherwise this asserts nothing).
        assert!(
            !buffer.groups[&key].spilled.is_empty(),
            "the single oversized group must have partition-spilled"
        );
        let group = buffer.take_group("rs", &key, 0, &arb).unwrap();
        let row_nums: Vec<u64> = group.iter().map(|(_, rn)| rn.ordinal()).collect();
        let expected: Vec<u64> = (0..64).collect();
        assert_eq!(
            row_nums, expected,
            "a partition-spilled group must reload in arrival (row-number) order"
        );
    }

    // F3: the spill loop must stop as soon as the resident footprint is back
    // under the soft threshold — it must NOT evict every resident group. The
    // bug read the monotonic RSS high-water and drained everything on the
    // first trip.
    #[test]
    fn spill_stops_at_soft_threshold_without_draining_all_groups() {
        let schema = schema();
        let spill_root = tempfile::tempdir().unwrap();
        // 20 small groups, each one ~80-byte record. Soft limit sized to hold
        // roughly half of them resident.
        let mut buffer = ReshapeGroupBuffer::new(schema.clone(), true);
        for g in 0..20u64 {
            let payload = format!("{g:063}");
            buffer.push(
                vec![GroupByKey::Int(g as i64)],
                rec(&schema, &g.to_string(), &payload),
                source_row(g),
            );
        }
        let total = buffer.resident_bytes();
        // Soft = ~40% of the total footprint, so spilling must stop with a
        // meaningful resident remainder rather than draining to zero.
        let soft = (total / 2) as u64;
        let arb = arbitrator(soft.max(1));
        let handle = ConsumerHandle::new();
        handle.set_bytes(total as u64);

        buffer
            .spill_until_under_budget("rs", &arb, spill_root.path(), &handle)
            .unwrap();

        assert!(
            buffer.resident_bytes() <= arb.spill_threshold_bytes() as usize,
            "spill loop must bring the resident footprint under the soft limit: \
             resident={} soft={}",
            buffer.resident_bytes(),
            arb.spill_threshold_bytes()
        );
        assert!(
            buffer.resident_bytes() > 0,
            "spill loop must NOT drain every group — some must remain resident \
             under the soft limit (resident={})",
            buffer.resident_bytes()
        );
        // The handle the arbitrator reads must reflect the reduced footprint,
        // not the stale pre-spill total.
        assert_eq!(
            handle.bytes() as usize,
            buffer.resident_bytes(),
            "the consumer handle must track the live resident footprint after spilling"
        );
    }

    // F4 prerequisite: `take_group` refuses a single correlation group whose
    // reloaded footprint exceeds the hard limit rather than reloading it and
    // risking an OOM. The skew slicing bounds ingest peak, not the finalize
    // reload of one giant group.
    #[test]
    fn take_group_rejects_a_group_larger_than_the_hard_limit() {
        // Rows as Source ingest delivers them: stamped with the Source that
        // read them and numbered from that Source's first row.
        let schema = stamped_schema();
        let spill_root = tempfile::tempdir().unwrap();
        let arb = arbitrator(512);
        let key = single_group_key();
        let mut buffer = fill_single_group_with(
            &schema,
            &arb,
            spill_root.path(),
            (0..64u64).map(|index| {
                let payload = format!("{index:063}");
                (stamped_rec(&schema, "g", &payload), ingest_row(index))
            }),
        );
        // A hard limit far below the group's reloaded footprint must fail loud.
        // The finalize gate and the report read the same limit in production
        // (`budget.hard_limit()` of the run's arbitrator); here the report
        // comes from an arbitrator held to the 256-byte limit the gate uses.
        let limit_in_force = limit_of(256);
        let err = buffer
            .take_group("rs", &key, 256, &limit_in_force)
            .expect_err("a group exceeding the hard limit must be rejected at finalize");

        // A group that outgrew the budget is an ordinary operational limit,
        // not an engine invariant violation, so it must carry the standard
        // memory report — typed, not merely reworded.
        let PipelineError::MemoryBudgetExceeded { report } = &err else {
            panic!("a giant correlation group must surface E310; got {err:?}");
        };
        assert_eq!(
            report.requester,
            Some(ConsumerLabel {
                node: "rs".to_string(),
                surface: MemorySurface::ReshapeGroups,
            }),
            "the diagnostic must name the Reshape node and its held group rows"
        );
        assert_eq!(
            report.limit.bytes(),
            256,
            "the limit must be the hard budget in force"
        );
        assert!(
            report.oversized && report.requested_bytes > report.limit.bytes(),
            "the reported request ({}) must be the group's footprint, above the limit ({})",
            report.requested_bytes,
            report.limit.bytes()
        );
        // The group is named by where its first row came from, never by its
        // key (a record value): the Source that read it and its row number,
        // counted from 1 as the dead-letter output counts it.
        assert_eq!(
            report.group_first_row,
            Some(RowPosition {
                source: "orders".to_string(),
                row: 1,
            }),
            "the diagnostic must identify the offending group"
        );

        // Rendered form: the E310 code, the node and the group reach the user,
        // with a route to the remedy for a Reshape group.
        let rendered = err.to_string();
        assert!(
            rendered.starts_with("E310 \"rs\":"),
            "the rendered diagnostic must lead with the E310 code and the node: {rendered}"
        );
        assert!(
            rendered.contains("\n  group: the one whose first row is row 1 of source \"orders\""),
            "the rendered diagnostic must name the group: {rendered}"
        );
        assert!(
            !rendered.contains("\"g\""),
            "the group's key is a record value and must not be printed: {rendered}"
        );
        assert!(
            rendered
                .contains("see \"Rows held for Reshape groups\" in clinker explain --code E310"),
            "the diagnostic must route to the remedy for a Reshape group: {rendered}"
        );
        assert!(
            !rendered.contains("finer `partition_by`"),
            "the remediation must not recommend narrowing partition_by: {rendered}"
        );

        let remedy = crate::executor::util::e310_section("Rows held for Reshape groups");
        assert!(
            remedy.contains("every rule sees"),
            "the remedy must explain why one group must fit the budget: {remedy}"
        );
        assert!(
            remedy.contains("memory.limit")
                && remedy.contains("only fix")
                && remedy.contains("leaves your output unchanged"),
            "the remedy must name raising the budget as the one output-preserving fix: {remedy}"
        );
        // The column-dropping remedy must be offered AND must carry its
        // consequence: this node writes every input column through, so
        // dropped columns leave the written output as well. Asserting the
        // pair rather than "consequence-if-offered" keeps the check live.
        assert!(
            remedy.contains("upstream Transform"),
            "the remedy must offer the column-drop remedy: {remedy}"
        );
        assert!(
            remedy.contains("leave the output too"),
            "offering the column-drop remedy requires disclosing that it changes which \
             columns are written: {remedy}"
        );
        // The engine must never recommend narrowing `partition_by` as a
        // memory fix. It redefines the group the rules evaluate against, so
        // it clears the abort by silently changing the answer. The warning
        // must be present and the suggestion absent.
        assert!(
            !remedy.contains("add a finer `partition_by`"),
            "the remediation must not recommend narrowing partition_by: {remedy}"
        );
        assert!(
            remedy.contains("Narrowing `partition_by`") && remedy.contains("changes results"),
            "the remedy must warn that narrowing partition_by changes results: {remedy}"
        );
    }

    // `partition_by: []` is the degenerate correlation key: every record keys
    // to the same empty tuple, so the node holds one group spanning the whole
    // input. Naming that group `[]` would print an empty bracket pair — a
    // diagnostic about a group the author cannot identify — and the standard
    // remediation would tell them to narrow a key they never declared.
    #[test]
    fn a_whole_input_group_names_itself_and_offers_no_key_to_narrow() {
        let schema = stamped_schema();
        let mut buffer = ReshapeGroupBuffer::new(schema.clone(), true);
        // Every record keys to the empty tuple, so all 8 land in one group.
        for index in 0..8u64 {
            let payload = format!("{index:063}");
            buffer.push(
                Vec::new(),
                stamped_rec(&schema, "any", &payload),
                ingest_row(index),
            );
        }
        assert_eq!(
            buffer.groups.len(),
            1,
            "an empty partition key must yield exactly one whole-input group"
        );

        let err = buffer
            .take_group("rs", &[], 64, &limit_of(64))
            .expect_err("a group exceeding the hard limit must be rejected at finalize");
        let PipelineError::MemoryBudgetExceeded { report } = &err else {
            panic!("a giant correlation group must surface E310; got {err:?}");
        };
        // The whole-input group is named by its first row, like any other
        // group, never as an empty bracket pair that names nothing.
        assert_eq!(
            report.group_first_row.as_ref().map(|first| first.row),
            Some(1),
            "the whole-input group must be named readably: {report:?}"
        );
        let rendered = err.to_string();
        assert!(
            !rendered.contains("[]"),
            "the empty bracket pair names nothing and must not reach the author: {rendered}"
        );
        // With no declared fields there is nothing to narrow; the remedy the
        // report routes to says so, and still states what declaring fields
        // would change.
        let remedy = crate::executor::util::e310_section("Rows held for Reshape groups");
        assert!(
            remedy.contains("`partition_by: []`") && remedy.contains("there is no key to narrow"),
            "the remedy must say the whole-input group offers no key: {remedy}"
        );
        assert!(
            remedy.contains("Declaring fields in an empty `partition_by`")
                && remedy.contains("changes results"),
            "splitting the whole-input group changes results, and the remedy must say so: \
             {remedy}"
        );
    }

    // This node folds a blank partition value into the null group
    // (`partition_key`), and a blank key is exactly the case most likely to
    // produce a giant group, since every blank row merges into one. The report
    // names such a group by its first row like any other, and the remedy it
    // routes to must say that `null` covers empty strings too, or the author
    // hunts for missing values they do not have.
    #[test]
    fn a_blank_partition_value_group_is_named_unambiguously() {
        let schema = stamped_schema();
        let spill_root = tempfile::tempdir().unwrap();
        let arb = arbitrator(512);
        let handle = ConsumerHandle::new();
        // A blank `gid` keys to Null through this node's `partition_key`.
        let key = partition_key(&stamped_rec(&schema, "", "x"), &partition_by());
        assert_eq!(
            key,
            vec![GroupByKey::Null],
            "a blank partition value must key to the null group for this test to be meaningful"
        );

        let mut buffer = ReshapeGroupBuffer::new(schema.clone(), true);
        for index in 0..64u64 {
            let payload = format!("{index:063}");
            buffer.push(
                key.clone(),
                stamped_rec(&schema, "", &payload),
                ingest_row(index),
            );
            handle.set_bytes(buffer.resident_bytes() as u64);
            if arb.spill_threshold_bytes() < buffer.resident_bytes() as u64 {
                buffer
                    .spill_until_under_budget("rs", &arb, spill_root.path(), &handle)
                    .unwrap();
            }
        }

        let err = buffer
            .take_group("rs", &key, 256, &limit_of(256))
            .expect_err("a group exceeding the hard limit must be rejected at finalize");
        let PipelineError::MemoryBudgetExceeded { report } = &err else {
            panic!("a giant correlation group must surface E310; got {err:?}");
        };
        assert_eq!(
            report.group_first_row.as_ref().map(|first| first.row),
            Some(1),
            "the group must still be named: {report:?}"
        );
        // `partition_key` funnels several distinct causes into the null group,
        // and naming only the blank case sends an author looking for blanks,
        // finding too few to explain the size, and stopping. The remedy the
        // report routes to must name every cause the code folds in. A NaN is
        // its own group key, so it is not one of them.
        let remedy = crate::executor::util::e310_section("Rows held for Reshape groups");
        for cause in [
            "missing column",
            "explicit null",
            "empty string",
            "array- or map-valued",
        ] {
            assert!(
                remedy.contains(cause),
                "the remedy must disclose that {cause:?} lands in a null group too: {remedy}"
            );
        }
    }

    // The disk-spill cap must abort the spill instead of writing past
    // `storage.spill.disk_cap_bytes`. The bug discarded the overflow signal
    // `record_spill_bytes` returns, so eviction kept writing unbounded.
    #[test]
    fn spill_past_disk_cap_fails_with_spill_cap_exceeded() {
        let schema = schema();
        let spill_root = tempfile::tempdir().unwrap();
        let arb = arbitrator(512);
        arb.set_max_spill_bytes(1).unwrap();
        let handle = ConsumerHandle::new();
        let mut buffer = ReshapeGroupBuffer::new(schema.clone(), true);
        // One group, ~5 KiB resident against a 512 B soft limit, so the
        // spill loop must evict — and the first flush already exceeds the
        // one-byte disk cap.
        for row_num in 0..64u64 {
            let payload = format!("{row_num:063}");
            buffer.push(
                single_group_key(),
                rec(&schema, "g", &payload),
                source_row(row_num),
            );
        }
        handle.set_bytes(buffer.resident_bytes() as u64);
        let err = buffer
            .spill_until_under_budget("rs", &arb, spill_root.path(), &handle)
            .expect_err("a one-byte disk cap must abort the first spill write");
        match &err {
            PipelineError::SpillCapExceeded {
                node,
                cap,
                attempted,
                current,
            } => {
                assert_eq!(node, "rs");
                assert_eq!(*cap, 1, "reported cap must equal the configured quota");
                assert!(*attempted > 0, "the overflowing flush must report its size");
                assert!(
                    *current > *cap,
                    "cumulative spilled ({current}) must exceed the cap ({cap})"
                );
            }
            other => panic!("disk-cap overflow must surface SpillCapExceeded; got {other:?}"),
        }
        assert!(
            arb.cumulative_spill_bytes() > 1,
            "cumulative_spill_bytes must reflect the overflowing write"
        );
    }

    /// Rows a reclaim test buffers: row `i` belongs to group `3i mod 4`, so
    /// the groups are first seen out of key order, and carries a 1 KiB
    /// payload.
    fn grouped_rows(schema: &SharedStorage<Schema>) -> Vec<(Vec<GroupByKey>, Record, SourceRowId)> {
        (0..48u64)
            .map(|i| {
                let record = rec(schema, &((3 * i) % 4).to_string(), &format!("{i:0>1024}"));
                (
                    partition_key(&record, &partition_by()),
                    record,
                    source_row(i),
                )
            })
            .collect()
    }

    /// Every group, taken in first-seen order, as row ordinals and values.
    fn take_every_group(
        take_order: Vec<Vec<GroupByKey>>,
        mut take: impl FnMut(&[GroupByKey]) -> Vec<(Record, SourceRowId)>,
    ) -> Vec<(u64, Vec<Value>)> {
        take_order
            .iter()
            .flat_map(|key| take(key))
            .map(|(record, row)| (row.ordinal(), record.values().to_vec()))
            .collect()
    }

    /// A walk request another consumer makes for more than is free, while a
    /// Reshape holds its groups resident, is granted by spilling those
    /// groups: the Reshape's figure falls to 0, every group is on disk, the
    /// spill is recorded under the Reshape's node, and taking every group
    /// yields the rows an unspilled buffer of the same input yields, in the
    /// same order.
    #[test]
    fn reshape_groups_spill_when_another_walk_request_falls_short() {
        use crate::pipeline::memory::walk::walk_test_support::{
            foreign_walk_request, with_test_walk_frame,
        };
        const FREE: u64 = 4 * 1024;
        let root = tempfile::tempdir().expect("spill root");
        let arbitrator = Arc::new(MemoryArbitrator::with_policy(
            64 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(crate::pipeline::memory::Priority),
        ));
        with_test_walk_frame(&arbitrator, || {
            let schema = schema();
            let (id, handle) = register_reshape_consumer(&arbitrator, "reshaped")
                .expect("a fresh handle registers");
            let groups = ReshapeGroups::register(
                &arbitrator,
                id,
                &handle,
                "reshaped",
                &Arc::from(root.path()),
                ReshapeGroupBuffer::new(schema.clone(), false),
            )
            .expect("registered");
            for (key, record, row) in grouped_rows(&schema) {
                groups.push(key, record, row);
            }
            let resident = handle.bytes();
            assert!(resident > 0);
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let spilled_before = arbitrator
                .per_stage_spill_bytes()
                .get("reshaped")
                .copied()
                .unwrap_or(0);

            let grant = foreign_walk_request(&arbitrator, FREE + resident / 2)
                .expect("the pass spills the Reshape's groups and the request fits");
            assert_eq!(
                handle.reclaimable(),
                0,
                "nothing the Reshape holds is resident"
            );
            assert!(
                groups
                    .cell
                    .borrow()
                    .buffer
                    .groups
                    .values()
                    .all(|group| group.resident.is_empty() && !group.spilled.is_empty()),
                "every group is on disk"
            );
            assert!(
                arbitrator
                    .per_stage_spill_bytes()
                    .get("reshaped")
                    .copied()
                    .unwrap_or(0)
                    > spilled_before,
                "the spill is recorded under the Reshape's node"
            );
            drop(grant);

            let spilled = take_every_group(groups.take_group_order(), |key| {
                groups
                    .take_group(key, u64::MAX, &arbitrator)
                    .expect("group reloads")
            });
            let mut unspilled = ReshapeGroupBuffer::new(schema.clone(), false);
            for (key, record, row) in grouped_rows(&schema) {
                unspilled.push(key, record, row);
            }
            let expected = take_every_group(unspilled.take_group_order(), |key| {
                unspilled
                    .take_group("reshaped", key, u64::MAX, &arbitrator)
                    .expect("group taken")
            });
            assert_eq!(spilled.len(), 48);
            assert_eq!(
                spilled, expected,
                "spilled groups come back as an unspilled buffer gives them"
            );
            drop(groups);
            arbitrator.unregister_consumer(id);
        });
    }
}

#[cfg(feature = "debugger")]
pub(crate) mod preview;

#[cfg(all(test, feature = "debugger"))]
mod preview_tests;
