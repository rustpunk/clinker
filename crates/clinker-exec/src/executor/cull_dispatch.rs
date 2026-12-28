//! `PlanNode::Cull` dispatch arm.
//!
//! Per-correlation-group record removal with a side-output port. Blocking
//! grouping operator: it drains the predecessor's full output, groups
//! records by `partition_by`, evaluates each rule's group-level
//! `drop_group_when` predicate over the whole group, and routes every
//! record of a dropped group to the `removed_to` output port while every
//! record of an untriggered group flows to the main output port. The
//! dispatcher's `Cull` arm is a single delegating call into
//! [`dispatch_cull`].
//!
//! # Two output ports (not the DLQ)
//!
//! `removed_to` is a first-class producer-side output port, mirroring the
//! Route fan-out seam — NOT the dead-letter queue. Removed records are not
//! errors; they are valid rows the operator deliberately partitions onto a
//! second stream (an audit sink, a reprocessing branch). The split is
//! resolved off the live edge graph: each outgoing edge carries a
//! [`producer_port`](clinker_plan::plan::execution::PlanEdge::producer_port)
//! tag, so an edge tagged with the `removed_to` port name receives removed
//! rows and every other edge (the bare main reference, tagged `None`)
//! receives kept rows. Both ports carry the unchanged upstream schema —
//! Cull does not widen. Per-port output volume is counted downstream at the
//! Sink nodes each port feeds (the same place Route's branch volumes are
//! counted), not at this arm.
//!
//! # Memory model
//!
//! Blocking and grouped: the whole input materializes into per-group
//! buffers before any output row leaves, because the group-level
//! `drop_group_when` predicate is an aggregate property of the whole group
//! and cannot be folded into a per-record keep/remove decision. The buffer
//! is governed by the central
//! [`MemoryArbitrator`](crate::pipeline::memory::MemoryArbitrator): a
//! registered [`CullConsumer`] reports the live group-buffer bytes, and when
//! the soft threshold trips the arm spills whole input records through a
//! [`SpillWriter`], then re-splits the reloaded group at finalize. A single
//! oversized group is spilled incrementally (sliced by the upper bits of
//! each record's admission sequence) so the ingest-time resident peak stays
//! bounded under skew. The consumer registers at priority `15` (between
//! grace-hash and external sort) and cannot back-pressure: there is no
//! upstream channel to gate once the predecessor has drained. The buffer
//! itself is walk-owned state registered in the walk reclaim set, so a
//! reclaim pass that another node's request starts spills its resident
//! groups as well.
//!
//! The drop decision per group is computed by folding the same records
//! through an in-memory aggregate over the predicate (group-by =
//! `partition_by`); that aggregate state is O(groups) and is not spilled —
//! only the raw buffered records (which dominate the footprint) spill. The
//! decision state cannot spill either (Cull has no upstream channel to gate,
//! so it can neither back-pressure nor evict this state), so its live
//! footprint is instead checked against the hard budget via
//! `reclaim_before_abort` on the walk — spilling other walk-owned state before
//! failing loud with [`PipelineError::MemoryBudgetExceeded`] once the group
//! cardinality would carry it past the ceiling — the many-distinct-groups
//! analogue of the single-giant-group finalize failure below.
//!
//! A single correlation group whose reloaded footprint exceeds the finalize
//! budget fails loud with the same [`PipelineError::MemoryBudgetExceeded`]
//! diagnostic, naming the offending group by the Source and row number of its
//! first row, rather than risking an out-of-memory crash on reload.

use clinker_record::owned_storage::SharedStorage;
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use clinker_record::{GroupByKey, Record, Schema, SchemaBuilder, Value};
use cxl::eval::ProgramEvaluator;
use petgraph::Direction;
use petgraph::graph::NodeIndex;
use petgraph::visit::EdgeRef;

use crate::executor::dispatch::{
    ExecutorContext, NodeBufferKey, admit_node_buffer, admit_node_buffer_with_readers,
    crosses_into_deferred_consumer, finalize_port_rooted_windows, node_buffer_spill_allowed,
    park_cross_region, require_single_input_node_buffer_slot, source_file_arc_of,
    source_name_arc_of,
};
use crate::executor::giant_group_error;
use crate::executor::node_buffer::{
    resident_record_reclaimable_bytes, unaccounted_record_byte_cost,
};
use crate::executor::stream_event::SourceRowId;
use crate::pipeline::memory::ledger::{Requester, Shortfall};
use crate::pipeline::memory::walk::{
    OwnedSpillResult, WalkOwnedRegistration, WalkOwnedSpill, register_walk_owned,
};
use crate::pipeline::memory::{
    ConsumerHandle, ConsumerId, ConsumerSpillError, MemoryArbitrator, MemoryConsumer,
};
use crate::pipeline::sort_key::ResolvedSortKeys;
use crate::pipeline::spill::{SpillFile, SpillWriter};
use clinker_plan::config::SortField;
use clinker_plan::config::pipeline_node::CullBody;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode, single_predecessor};
use clinker_plan::runtime_error::{ConsumerLabel, MemorySurface, RowPosition};

/// Spill priority for the Cull group buffer: between grace-hash (`10`) and
/// external sort (`20`), matching Reshape. A grouped record buffer is
/// costlier to evict than grace partitions (reload re-splits the group) but
/// cheaper than an external-sort merge. The plan-time mirror in
/// `arbitration_class` returns the same constant.
const CULL_SPILL_PRIORITY: i32 = 15;

/// Maximum partition fan-out used to slice one oversized group across
/// successive spill waves. 12 bits (4096 partitions) matches the grace-hash
/// cap: beyond it, per-file overhead outweighs further skew reduction.
const MAX_SKEW_PARTITION_BITS: u32 = 12;

// Synthetic output column the decision aggregate emits the per-group removal
// decision into. Shared with the compile-time binder, which builds the
// `emit <col> = (rule_1) or …` decision program with this target — both sides
// reference the one constant in clinker-plan so they cannot drift.
use clinker_plan::config::pipeline_node::CULL_DROP_DECISION_COLUMN as DROP_DECISION_COLUMN;

/// Arbitrator-facing wrapper over the Cull group buffer.
///
/// Blocking operator: reports the live group-buffer byte footprint through a
/// shared [`ConsumerHandle`] and cannot back-pressure (no upstream channel
/// remains once the predecessor has drained). On `try_spill` it flips the
/// handle's spill-request flag; the dispatch loop reads it at the next
/// grouping boundary and evicts resident groups to disk in-thread.
///
/// The buffer is also walk-owned state registered under this consumer
/// ([`CullGroups`]), so a reclaim pass that elects it spills the resident
/// groups at once. It ranks by the figure the buffer records on the handle:
/// what that spill frees now. Rows already on disk count 0, and so do rows
/// taken out of the buffer for routing, which no spill can reach.
struct CullConsumer {
    handle: Arc<ConsumerHandle>,
}

impl CullConsumer {
    fn new(handle: Arc<ConsumerHandle>) -> Self {
        Self { handle }
    }
}

impl MemoryConsumer for CullConsumer {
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
        CULL_SPILL_PRIORITY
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
/// drain, selection state, consumer registration, spill, and port emission.
pub(crate) enum CullDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(feature = "test-utils")]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for CullDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real cull boundary with an inert context so tests can prove
    /// a wrong node returns before selection or grouped state is touched.
    #[doc(hidden)]
    pub fn dispatch_cull_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_cull(CullDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// Execute the `Cull` arm for `node_idx`. Drains the predecessor, groups by
/// `partition_by`, evaluates each group's `drop_group_when` predicate over
/// the whole group, and splits kept vs. removed records onto the main and
/// `removed_to` output ports. Blocking: the full input materializes before
/// the first output row leaves.
pub(crate) fn dispatch_cull<'borrow, 'plan>(
    ctx: impl Into<CullDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let PlanNode::Cull {
        ref name,
        ref config,
        ref order_by,
        ref output_schema,
        ref compiled,
        ref typed,
        ..
    } = *node
    else {
        return Err(crate::executor::invariant::dispatch_mismatch(
            "dispatch_cull",
            "cull",
            node.kind_name(),
            node.name(),
        ));
    };
    #[cfg(feature = "test-utils")]
    let CullDispatchContext::Live(ctx) = ctx.into() else {
        panic!("cull dispatcher accessed inert context after accepting a cull node")
    };
    #[cfg(not(feature = "test-utils"))]
    let CullDispatchContext::Live(ctx) = ctx.into();
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Cull, name);
    let result: Result<u64, PipelineError> = (|| {
        let pred = single_predecessor(current_dag, node_idx, "cull", name)?;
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
            // Both ports still receive the punctuation broadcast so each
            // downstream subgraph sees the document boundaries.
            emit_ports(
                ctx,
                current_dag,
                node_idx,
                name,
                config,
                Vec::new(),
                Vec::new(),
                input_puncts,
            )?;
            return Ok(0);
        }

        // Register the group buffer with the arbitrator only after the
        // empty-input guard, so the no-work path never leaks a consumer.
        let (consumer_id, handle) = register_cull_consumer(&ctx.memory_budget, name)?;

        // Every exit path past this point must deregister `consumer_id`, so the
        // grouping/finalize work runs inside a helper whose result is matched
        // below — success and hard error both funnel through the single
        // `unregister_consumer` call.
        // The validated, placement-only ordering, in the form the Sort node's
        // comparator takes. Converted once per dispatch, not once per group.
        let order_fields: Vec<SortField> = order_by.iter().map(SortField::from).collect();
        let result = run_cull_grouped(
            ctx,
            current_dag,
            node_idx,
            name,
            config,
            output_schema,
            compiled,
            typed,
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
/// Cull's held group rows.
fn register_cull_consumer(
    budget: &MemoryArbitrator,
    name: &str,
) -> Result<(ConsumerId, Arc<ConsumerHandle>), PipelineError> {
    let handle = ConsumerHandle::new();
    let consumer_id = budget.register_node_consumer(
        Arc::new(CullConsumer::new(handle.clone())),
        handle.clone(),
        ConsumerLabel {
            node: name.to_string(),
            surface: MemorySurface::CullGroups,
        },
    )?;
    Ok((consumer_id, handle))
}

/// Group the drained input, spilling resident groups to disk under memory
/// pressure, compute the per-group `drop_group_when` decision, then split
/// each group's records (reloading spilled groups) onto the main and
/// `removed_to` output ports.
///
/// Split out of [`dispatch_cull`] so the consumer deregistration there
/// covers every exit — success and hard error both return through this
/// function's `Result`.
#[allow(clippy::too_many_arguments)]
fn run_cull_grouped(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
    config: &CullBody,
    output_schema: &SharedStorage<Schema>,
    compiled: &Arc<cxl::plan::CompiledAggregate>,
    typed: &Arc<cxl::typecheck::TypedProgram>,
    input: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    input_puncts: Vec<crate::executor::stream_event::Punctuation>,
    consumer_id: ConsumerId,
    handle: &Arc<ConsumerHandle>,
    order_fields: &[SortField],
) -> Result<u64, PipelineError> {
    // The schema is uniform across a node_buffer slot, so the first record's
    // schema drives the spill schema for the raw-record group buffer.
    let input_schema = input[0].0.schema().clone();

    // Compute the per-group removal decision by folding every record through
    // an in-memory aggregate over the OR of all rules' `drop_group_when`
    // predicates (group-by = `partition_by`), built once at lowering and
    // carried on the node. The aggregate's per-group state is O(groups) and
    // is not spilled — only the raw buffered records (which dominate the
    // footprint) spill, below. That unspilled O(groups) state is instead
    // bounded by a hard-limit gate inside `compute_drop_decisions`: an
    // unbounded group cardinality fails loud rather than growing it uncounted.
    let drop_decisions =
        compute_drop_decisions(ctx, name, config, compiled, typed, &input, consumer_id)?;

    let spill_compress = ctx
        .spill_compress
        .resolve_for_schema(output_schema.column_count(), ctx.batch_size as u64);

    let budget = Arc::clone(&ctx.memory_budget);
    let spill_root = Arc::clone(&ctx.spill_root_path);

    // The buffer lives in a walk-owned cell, borrowed only inside one push,
    // one spill or one take of a group; every other step below runs with it
    // free.
    let groups = CullGroups::register(
        &budget,
        consumer_id,
        handle,
        name,
        &spill_root,
        CullGroupBuffer::new(
            input_schema.clone(),
            spill_compress,
            ctx.allocation_resources.clone(),
        ),
    )?;
    for (record, row_num) in input {
        let key = partition_key(name, &record, &config.partition_by)?;
        groups.push(key, record, row_num);
        // Poll for self-spill pressure at every admission. `should_spill_self`
        // updates the peak and reports the soft-threshold crossing WITHOUT
        // running the pausing arbitration round: Cull relieves pressure by
        // spilling its OWN buffer in-thread, and that round can elect and
        // pause a back-pressureable Source in a concurrent DAG branch that
        // Cull never resumes — the deadlock the hash aggregator avoids the
        // same way. `take_spill_request` still honors a spill nudge another
        // stage's arbitration round set on this consumer.
        if budget.should_spill_self() || handle.take_spill_request() {
            groups.spill_until_under_budget(&budget)?;
        }
    }

    // Finalize: stream each group back in first-seen order (from memory when
    // it never spilled, else reloaded from its spill files and restored to
    // arrival order), then route every record of the group to the kept or
    // removed bucket per the precomputed decision. The hard limit gates a
    // single correlation group too large to observe whole.
    let hard_limit = budget.hard_limit();
    let mut kept: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    let mut removed: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    let group_order = groups.take_group_order();
    let mut order: Option<ResolvedSortKeys> = None;
    for key in group_order {
        let mut group = groups.take_group(&key, hard_limit, &budget)?;
        order_group(&mut group, order_fields, &mut order);
        // Every buffered group must have a computed decision: the decision
        // aggregate is keyed by the same `partition_key`, over the same
        // records, so a missing key is an internal invariant violation — fail
        // loud rather than silently default a should-be-removed group to the
        // main port.
        let Some(&drop) = drop_decisions.get(&key) else {
            return Err(PipelineError::Internal {
                op: "cull",
                node: name.to_string(),
                detail: "a buffered correlation group has no computed removal decision — the \
                         dispatch buffer and the decision aggregate diverged on the partition key"
                    .to_string(),
            });
        };
        if drop {
            removed.append(&mut group);
        } else {
            kept.append(&mut group);
        }
    }
    // Every group is taken: the buffer and its registration leave before
    // the rows are routed.
    drop(groups);

    emit_ports(
        ctx,
        current_dag,
        node_idx,
        name,
        config,
        kept,
        removed,
        input_puncts,
    )
}

fn order_group<I>(
    group: &mut [(Record, I)],
    order_fields: &[SortField],
    order: &mut Option<ResolvedSortKeys>,
) {
    if !order_fields.is_empty() && group.len() >= 2 {
        // The Sort node's order, so a group's rows arrive in the same
        // order a Sink `sort_order` would write them, with the authored
        // `null_order`. Stable, so arrival order breaks ties.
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

#[cfg(feature = "debugger")]
pub(crate) mod preview;

// The live dispatcher and the private debugger use the same compiled
// predicate, accumulator configuration and synthetic decision schema.
fn decision_aggregate(
    name: &str,
    config: &CullBody,
    compiled: &Arc<cxl::plan::CompiledAggregate>,
    typed: &Arc<cxl::typecheck::TypedProgram>,
    budget: &Arc<MemoryArbitrator>,
) -> crate::aggregation::HashAggregator {
    use crate::aggregation::{AggregatorConfig, HashAggregator};

    let evaluator = ProgramEvaluator::new(Arc::clone(typed), false);

    // Output schema = partition-by columns ++ the boolean decision column.
    // Spill schema is unused (the predicate aggregate runs in-memory: budget
    // 0 disables the group table's spill checks and `spill_dir: None` keeps
    // every group resident), but `AggregatorConfig` still requires a value.
    let drop_output_schema: SharedStorage<Schema> = config
        .partition_by
        .iter()
        .map(|s| Box::<str>::from(s.as_str()))
        .chain([Box::<str>::from(DROP_DECISION_COLUMN)])
        .collect::<SchemaBuilder>()
        .build();
    let spill_schema: SharedStorage<Schema> = config
        .partition_by
        .iter()
        .map(|s| Box::<str>::from(s.as_str()))
        .chain([Box::<str>::from("__acc_state")])
        .collect::<SchemaBuilder>()
        .build();

    let handle = ConsumerHandle::new();
    HashAggregator::new(AggregatorConfig {
        compiled: Arc::clone(compiled),
        evaluator,
        output_schema: drop_output_schema.clone(),
        spill_schema,
        // In-memory only: the raw-record buffer carries the spill burden,
        // and the aggregate state is O(groups) — never spilled. The ingest
        // loop below reads the hash aggregate's allocated group table, each
        // group's key and accumulator heap, and its variable value heap
        // before every admission; it can neither spill (`spill_dir: None`)
        // nor back-pressure, so an unbounded group cardinality must fail
        // loud rather than grow the state uncounted.
        memory_budget: 0,
        spill_dir: None,
        spill_compress: false,
        transform_name: Arc::from(format!("cull:{name}")),
        consumer_handle: Arc::clone(&handle),
        // The predicate aggregate runs in-memory (`budget: 0`,
        // `spill_dir: None`) so it never spills, but `AggregatorConfig`
        // requires an arbitrator; the run's shared one is the natural fit.
        arbitrator: Arc::clone(budget),
    })
}

/// Fold every input record through an in-memory aggregate over the OR of all
/// rules' `drop_group_when` predicates and return a per-group removal
/// decision keyed identically to the dispatch buffer.
///
/// The predicate program is `emit <decision> = (rule_1) or (rule_2) or …`,
/// typechecked and run in aggregate context (group-by = `partition_by`), so
/// an aggregate predicate such as `count(*) > 100` is well-formed. The
/// finalized per-group record carries the group-by columns and the boolean
/// decision; the decision map is keyed by `partition_key` over that record so
/// it matches the dispatch buffer's group keys exactly.
///
/// # Memory
///
/// The aggregate and the decision map it feeds are both O(distinct groups) and
/// run fully in memory (`budget: 0`, `spill_dir: None`) — the raw-record
/// dispatch buffer carries the spill burden, this state does not. Because Cull
/// cannot back-pressure or spill this state, the aggregate's live footprint is
/// checked via [`MemoryArbitrator::reclaim_before_abort`] whenever its estimate
/// grows, and the decision map's projected footprint is checked the same way
/// after `finalize` consumes the aggregate and before allocating the map. On the
/// walk, either check triggers a reclaim round to spill other walk-owned state
/// before refusing with [`PipelineError::MemoryBudgetExceeded`] rather than
/// growing the state uncounted toward an out-of-memory crash.
fn compute_drop_decisions(
    ctx: &mut ExecutorContext<'_>,
    name: &str,
    config: &CullBody,
    compiled: &Arc<cxl::plan::CompiledAggregate>,
    typed: &Arc<cxl::typecheck::TypedProgram>,
    input: &[(Record, crate::executor::stream_event::SourceRowId)],
    consumer_id: ConsumerId,
) -> Result<HashMap<Vec<GroupByKey>, bool>, PipelineError> {
    use crate::aggregation::SortRow;

    let mut stream = decision_aggregate(name, config, compiled, typed, &ctx.memory_budget);

    // The decision aggregate cannot spill (`budget: 0`, `spill_dir: None`) or
    // back-pressure, so its O(groups) accumulator state is arbitrator-invisible
    // and grows with the group cardinality. Gate its allocated table, its
    // per-group key/accumulator heap and its variable value heap against the
    // run's hard limit via `reclaim_before_abort` whenever the estimate grows
    // (skipping the ledger lock when `live` did not increase), so other
    // walk-owned state spills before failing loud. A `hard_limit` of 0 means
    // "no limit" (matching the finalize giant-group gate in `take_group`), so
    // the check is skipped.
    let hard_limit = ctx.memory_budget.hard_limit();
    let requester = Requester::for_consumer(consumer_id);
    let mut last_checked_live = 0u64;
    let mut emitted: Vec<SortRow> = Vec::new();
    for (record, row_num) in input {
        let source_file = source_file_arc_of(record);
        let source_name = source_name_arc_of(record);
        let eval_ctx =
            ctx.eval_ctx_for_record(&source_file, &source_name, *row_num, record.doc_ctx());
        stream
            .add_record(record, *row_num, &eval_ctx)
            .map_err(|e| cull_predicate_error(name, e))?;
        let live = stream.estimated_memory_bytes();
        if hard_limit > 0 && live > last_checked_live {
            last_checked_live = live;
            ctx.memory_budget
                .reclaim_before_abort(requester, live)
                .map_err(|shortfall| {
                    cull_decision_shortfall_error(&ctx.memory_budget, name, shortfall)
                })?;
        }
    }
    let finalize_ctx = ctx.merged_eval_ctx();
    stream
        .finalize(&finalize_ctx, &mut emitted)
        .map_err(|e| cull_predicate_error(name, e))?;

    // Each finalized row carries the group-by columns and the decision.
    // Re-derive the group key from those columns with the SAME `partition_key`
    // the dispatch buffer uses, so a buffered group and its decision can never
    // key differently. The finalized record's group-by columns hold the
    // group's key values verbatim (the aggregate stamps each group-by column
    // from its key tuple), so this reproduces the buffer key exactly.
    //
    // The decisions map is a second O(groups) structure — one entry per
    // emitted group, each a `Vec<GroupByKey>` key plus a bool in a hash slot.
    // The ingest gate above bounds the aggregate's own state; `finalize` has
    // consumed the aggregate above, so check the emitted rows plus this derived
    // map via `reclaim_before_abort` before allocating it so other walk-owned
    // state spills before refusing.
    let per_entry = std::mem::size_of::<(Vec<GroupByKey>, bool)>()
        + config.partition_by.len() * std::mem::size_of::<GroupByKey>();
    let decisions_bytes = (emitted.len() as u64).saturating_mul(per_entry as u64);
    let emitted_bytes = emitted.iter().fold(0u64, |bytes, (record, _)| {
        bytes.saturating_add(unaccounted_record_byte_cost(
            record,
            &ctx.allocation_resources,
        ))
    });
    let needed = emitted_bytes.saturating_add(decisions_bytes);
    if hard_limit > 0 {
        ctx.memory_budget
            .reclaim_before_abort(requester, needed)
            .map_err(|shortfall| {
                cull_decision_shortfall_error(&ctx.memory_budget, name, shortfall)
            })?;
    }
    let mut decisions: HashMap<Vec<GroupByKey>, bool> = HashMap::with_capacity(emitted.len());
    for (record, _) in emitted {
        let key = partition_key(name, &record, &config.partition_by)?;
        let drop = matches!(record.get(DROP_DECISION_COLUMN), Some(Value::Bool(true)));
        decisions.insert(key, drop);
    }
    Ok(decisions)
}

/// Deliver the kept and removed record sets to their producer-side output
/// ports. A successor whose incoming edge is tagged with the `removed_to` port
/// draws removed rows; every other successor (the bare main reference, tagged
/// `None`) draws kept rows.
///
/// Where the records land depends on how the successor reads its input. A
/// single-output consumer (Transform / Output / Reshape / Cull / Sort /
/// Aggregation) checks its own `node_buffers` slot first, so its port-selected
/// records go into the successor's own slot (`(succ, None)`). A multi-input
/// consumer (Merge / Combine) reads its *predecessor's* slot directly, keyed by
/// the incoming edge's producer port, so each distinct producer port lands in
/// this Cull's own `(node_idx, Some(port))` slot — the `main` and `removed_to`
/// ports stay separate, which a Combine build side depends on. Both ports
/// broadcast `input_puncts` so each downstream subgraph drives its own
/// per-document accumulators.
#[allow(clippy::too_many_arguments)]
fn emit_ports(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
    config: &CullBody,
    kept: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    removed: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    input_puncts: Vec<crate::executor::stream_event::Punctuation>,
) -> Result<u64, PipelineError> {
    // The edge's `producer_port` tag selects the record set: `Some(removed_to)`
    // → removed rows, anything else (the untagged main reference, or an
    // explicit `main`) → kept rows.
    let removed_port = config.removed_to.as_str();
    let is_removed_port = |port: Option<&str>| matches!(port, Some(p) if p == removed_port);

    let node = &current_dag.graph[node_idx];
    crate::executor::step_observer::report(ctx, node, None, &kept);
    crate::executor::step_observer::report(ctx, node, Some(removed_port), &removed);

    // Predecessor-slot readers (Merge / Combine) drain by incoming edge, so one
    // slot per distinct producer output port lands in this Cull's own slot
    // keyed `(node_idx, Some(port))`. Materialize each port's set once (multiple
    // consumers of the same port share the slot, as they did pre-port). Own-slot
    // readers admit inline into their own slot.
    let mut pred_ports: Vec<Option<Box<str>>> = Vec::new();
    // Collect outgoing edges first so the mutable `ctx` admissions below do not
    // overlap the immutable graph borrow.
    let outgoing: Vec<(NodeIndex, Option<Box<str>>, petgraph::graph::EdgeIndex)> = current_dag
        .graph
        .edges_directed(node_idx, Direction::Outgoing)
        .map(|edge| {
            (
                edge.target(),
                edge.weight().producer_port.as_deref().map(Box::from),
                edge.id(),
            )
        })
        .collect();

    // A window behind a port reads that port's rows only.
    let mut indexed: Vec<Option<&str>> = Vec::new();
    for (_, port, _) in &outgoing {
        let port = port.as_deref();
        if !indexed.contains(&port) {
            indexed.push(port);
            let records = if is_removed_port(port) {
                &removed
            } else {
                &kept
            };
            finalize_port_rooted_windows(ctx, current_dag, node_idx, port, records)?;
        }
    }

    let mut kept_connected = false;
    let mut removed_connected = false;
    for (succ, port, edge_id) in outgoing {
        let records: &Vec<(Record, crate::executor::stream_event::SourceRowId)> =
            if is_removed_port(port.as_deref()) {
                removed_connected = true;
                &removed
            } else {
                kept_connected = true;
                &kept
            };
        // Cross-region tee: a successor inside a deferred region this Cull is
        // not in needs this port's records parked on the matching outgoing edge
        // so the commit-time deferred dispatcher receives exactly them.
        // In-region and non-deferred edges skip the tee; their `node_buffers`
        // slot already covers them.
        if crosses_into_deferred_consumer(current_dag, node_idx, succ) {
            park_cross_region(ctx, current_dag, node_idx, edge_id, records)?;
            continue;
        }
        if reads_predecessor_slot(&current_dag.graph[succ]) {
            if !pred_ports.contains(&port) {
                pred_ports.push(port);
            }
        } else {
            // Own-slot reader: its port-selected records go into its own slot.
            let records = records.clone();
            admit_node_buffer_with_readers(
                ctx,
                name,
                succ,
                records,
                input_puncts.clone(),
                node_buffer_spill_allowed(current_dag, succ),
                1,
            )?;
        }
    }
    // A composition whose output this is reads it like a predecessor-slot
    // reader. A port with neither name has no rows.
    if let Some(port) = ctx.planned_node_buffer_readers.harvested_port(node_idx)
        && (port.is_none() || is_removed_port(port.as_deref()))
    {
        if port.is_some() {
            removed_connected = true;
        } else {
            kept_connected = true;
        }
        if !pred_ports.contains(&port) {
            pred_ports.push(port);
        }
    }
    let emitted = (if kept_connected { kept.len() } else { 0 }
        + if removed_connected { removed.len() } else { 0 }) as u64;
    let spill_allowed = node_buffer_spill_allowed(current_dag, node_idx);
    for port in pred_ports {
        let records = if is_removed_port(port.as_deref()) {
            removed.clone()
        } else {
            kept.clone()
        };
        let key = NodeBufferKey::with_port(node_idx, port.as_deref());
        admit_node_buffer(
            ctx,
            current_dag,
            name,
            key.clone(),
            records,
            input_puncts.clone(),
            spill_allowed,
        )?;
    }
    Ok(emitted)
}

/// Whether `node` must address each incoming predecessor slot directly rather
/// than receiving one successor-local slot from Route/Cull. Multi-input nodes
/// need the exact producer/port identity for every input; the remaining
/// single-input consumers can use their own successor-local slot.
pub(crate) fn reads_predecessor_slot(node: &PlanNode) -> bool {
    matches!(
        node,
        PlanNode::Merge { .. }
            | PlanNode::Combine { .. }
            | PlanNode::Composition { .. }
            | PlanNode::Envelope { .. }
    )
}

// ---------------------------------------------------------------------
// Per-group input buffer with arbitrator-driven spill.
//
// Mirrors the Reshape group buffer: holds every drained input record
// grouped by `partition_by` in first-seen order, spilling whole resident
// groups (or slices of one oversized group) to disk under memory pressure,
// and reloading each group in arrival order at finalize.
// ---------------------------------------------------------------------

/// One buffered input record plus the two identities the spill round-trip must
/// preserve: a Cull-local admission sequence that orders the record within
/// its group across a multi-source merge, and the upstream source-row identity
/// carried through for output.
struct BufferedRecord {
    record: Record,
    /// Cull-local monotonic admission sequence; the within-group sort key.
    seq: u64,
    /// Upstream source-row identity, carried through to the output ports.
    row_num: crate::executor::stream_event::SourceRowId,
}

/// Spill payload for a buffered Cull input record: the admission sequence and
/// the source-row identity, both reconstructed on reload.
type CullSpillPayload = (u64, crate::executor::stream_event::SourceRowId);

/// One group's buffered input records: a resident tail plus any slices
/// already evicted to disk.
struct CullGroupState {
    resident: Vec<BufferedRecord>,
    resident_bytes: usize,
    unaccounted_resident_bytes: usize,
    /// What spilling `resident` frees now, each row counted as a slot
    /// counts it ([`resident_record_reclaimable_bytes`]).
    reclaimable_bytes: u64,
    spilled_bytes: usize,
    spilled: Vec<SpillFile<CullSpillPayload>>,
    /// The source-row identity of the group's first record, which names the
    /// group in a diagnostic without printing its key.
    first_row: SourceRowId,
}

impl CullGroupState {
    fn new(first_row: SourceRowId) -> Self {
        Self {
            first_row,
            resident: Vec::new(),
            resident_bytes: 0,
            unaccounted_resident_bytes: 0,
            reclaimable_bytes: 0,
            spilled_bytes: 0,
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
/// spill fractions of the one group. At finalize each group is streamed back
/// — resident records plus reloaded spill slices in arrival order — and split
/// onto the output ports.
struct CullGroupBuffer {
    allocation_resources: clinker_record::owned_storage::AllocationResources,
    input_schema: SharedStorage<Schema>,
    compress: bool,
    group_order: Vec<Vec<GroupByKey>>,
    groups: HashMap<Vec<GroupByKey>, CullGroupState>,
    resident_bytes: usize,
    unaccounted_resident_bytes: usize,
    /// Sum of every group's `reclaimable_bytes`: what spilling every
    /// resident group frees now. Rows on disk or taken out count 0.
    reclaimable_bytes: u64,
    next_seq: u64,
    /// The Source name behind each Source identity a group's first record
    /// carried, read from that record's `$source.name` stamp, or `None` when
    /// that record carried no stamp; one entry per Source identity seen.
    source_names: Vec<(clinker_plan::plan::PlanNodeId, Option<Arc<str>>)>,
}

impl CullGroupBuffer {
    fn new(
        input_schema: SharedStorage<Schema>,
        compress: bool,
        allocation_resources: clinker_record::owned_storage::AllocationResources,
    ) -> Self {
        Self {
            input_schema,
            allocation_resources,
            compress,
            group_order: Vec::new(),
            groups: HashMap::new(),
            resident_bytes: 0,
            unaccounted_resident_bytes: 0,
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

    #[cfg(test)]
    fn resident_bytes(&self) -> usize {
        self.resident_bytes
    }

    fn unaccounted_resident_bytes(&self) -> usize {
        self.unaccounted_resident_bytes
    }

    /// What spilling every resident group frees now; 0 once nothing is
    /// resident.
    fn reclaimable_bytes(&self) -> u64 {
        self.reclaimable_bytes
    }

    /// Admit one record into its group, stamping a Cull-local admission
    /// sequence and recording first-seen group order.
    fn push(
        &mut self,
        key: Vec<GroupByKey>,
        record: Record,
        row_num: crate::executor::stream_event::SourceRowId,
    ) {
        let bytes = estimated_input_bytes(&record);
        let unaccounted = unaccounted_input_bytes(&record, &self.allocation_resources);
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
            CullGroupState::new(row_num)
        });
        state.resident.push(BufferedRecord {
            record,
            seq,
            row_num,
        });
        state.resident_bytes += bytes;
        self.resident_bytes += bytes;
        state.unaccounted_resident_bytes += unaccounted;
        self.unaccounted_resident_bytes += unaccounted;
        state.reclaimable_bytes += reclaimable;
        self.reclaimable_bytes += reclaimable;
    }

    /// Take the first-seen group order, consuming it for the finalize drain.
    fn take_group_order(&mut self) -> Vec<Vec<GroupByKey>> {
        std::mem::take(&mut self.group_order)
    }

    /// Evict resident groups to disk, largest-first, until the resident
    /// footprint drops back under the soft threshold. The stop condition keys
    /// on the live, decreasing `resident_bytes` rather than the arbitrator's
    /// monotonic `peak_rss` high-water, so under a budget below baseline RSS
    /// it stops at the threshold instead of draining every group.
    fn spill_until_under_budget(
        &mut self,
        node_name: &str,
        budget: &MemoryArbitrator,
        spill_root: &std::path::Path,
        handle: &Arc<ConsumerHandle>,
    ) -> Result<(), PipelineError> {
        let soft = budget.spill_threshold_bytes() as usize;
        self.spill_resident_above(node_name, budget, spill_root, soft, |buffer| {
            handle.set_bytes(buffer.unaccounted_resident_bytes as u64);
            handle.set_reclaimable(buffer.reclaimable_bytes);
        })
        .map(|_| ())
    }

    /// Evict resident groups, largest first, until at most `keep` bytes stay
    /// resident, calling `evicted` after each eviction. A group larger than
    /// the soft threshold is sliced ([`Self::spill_group_partitioned`]),
    /// any other is spilled whole: the one per-group choice the Cull's own
    /// spill and a reclaim pass both make. Returns whether any group was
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
        self.unaccounted_resident_bytes -= std::mem::take(&mut state.unaccounted_resident_bytes);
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
        self.unaccounted_resident_bytes -= std::mem::take(&mut state.unaccounted_resident_bytes);
        self.reclaimable_bytes -= std::mem::take(&mut state.reclaimable_bytes);

        let parts_wanted = total_bytes.div_ceil(soft.max(1)).max(2);
        let bits =
            (usize::BITS - (parts_wanted - 1).leading_zeros()).clamp(1, MAX_SKEW_PARTITION_BITS);
        let shift = 64 - bits;

        let n = 1usize << bits;
        let mut buckets: Vec<Vec<BufferedRecord>> = (0..n).map(|_| Vec::new()).collect();
        let mut bucket_bytes: Vec<usize> = vec![0; n];
        for buffered in resident {
            // Partition on the admission sequence via the SplitMix64 finalizer:
            // the sequence is dense, so it varies only in its low bits, but the
            // slicer reads the upper bits — the finalizer spreads that low-bit
            // variation across the whole word so buckets fill evenly.
            let p = ((crate::sketch::splitmix64(buffered.seq) >> shift) as usize) & (n - 1);
            bucket_bytes[p] += estimated_input_bytes(&buffered.record);
            buckets[p].push(buffered);
        }

        let mut order: Vec<usize> = (0..n).collect();
        order.sort_by_key(|&p| std::cmp::Reverse(bucket_bytes[p]));
        let mut remaining: usize = bucket_bytes.iter().sum();
        let mut spilled_files: Vec<SpillFile<CullSpillPayload>> = Vec::new();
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

        let tail: Vec<BufferedRecord> = buckets.into_iter().flatten().collect();
        let spilled_now = total_bytes - remaining;
        let state = self
            .groups
            .get_mut(key)
            .expect("partition-spill target group present");
        let retained_unaccounted = tail
            .iter()
            .map(|row| unaccounted_input_bytes(&row.record, &self.allocation_resources))
            .sum::<usize>();
        let retained_reclaimable = tail
            .iter()
            .map(|row| resident_record_reclaimable_bytes(&row.record))
            .sum::<u64>();
        state.resident = tail;
        state.unaccounted_resident_bytes = retained_unaccounted;
        self.unaccounted_resident_bytes += retained_unaccounted;
        state.reclaimable_bytes = retained_reclaimable;
        self.reclaimable_bytes += retained_reclaimable;
        state.resident_bytes = remaining;
        state.spilled_bytes += spilled_now;
        state.spilled.extend(spilled_files);
        self.resident_bytes += remaining;
        Ok(())
    }

    /// Reload one group's full record set in original arrival order.
    ///
    /// A group whose reloaded footprint (`resident_bytes + spilled_bytes`)
    /// exceeds `hard_limit` cannot be observed within budget — the
    /// `drop_group_when` decision needs the whole group — so finalize fails
    /// loud rather than OOM on reload. A spilled group's records arrive in
    /// spill-file then bucket order, so the merged group is re-sorted by the
    /// Cull-local admission sequence (globally unique and monotonic in
    /// arrival order, surviving a multi-source merge whose source-scoped
    /// identities do not encode cross-source arrival order) so it emits
    /// identically to a resident group.
    ///
    /// # Errors
    ///
    /// Returns [`PipelineError::MemoryBudgetExceeded`] (E310) when a single
    /// correlation group's reloaded footprint exceeds `hard_limit`.
    ///
    /// A spill file that cannot be read back currently surfaces through
    /// [`cull_spill_error`]; see the classification caveat recorded there.
    fn take_group(
        &mut self,
        node_name: &str,
        key: &[GroupByKey],
        hard_limit: u64,
        arbitrator: &MemoryArbitrator,
    ) -> Result<Vec<(Record, crate::executor::stream_event::SourceRowId)>, PipelineError> {
        let state = self.groups.remove(key).expect("group key present in order");
        self.resident_bytes -= state.resident_bytes;
        self.unaccounted_resident_bytes -= state.unaccounted_resident_bytes;
        self.reclaimable_bytes -= state.reclaimable_bytes;

        let group_bytes = (state.resident_bytes + state.spilled_bytes) as u64;
        if hard_limit > 0 && group_bytes > hard_limit {
            return Err(giant_group_error(
                arbitrator,
                node_name,
                MemorySurface::CullGroups,
                group_bytes,
                self.row_position(state.first_row),
            ));
        }

        if state.spilled.is_empty() {
            return Ok(state
                .resident
                .into_iter()
                .map(|b| (b.record, b.row_num))
                .collect());
        }

        let mut group: Vec<BufferedRecord> = Vec::new();
        for file in &state.spilled {
            let reader = file.reader().map_err(|e| cull_spill_error(node_name, e))?;
            for pair in reader {
                let (record, (seq, row_num)) = pair.map_err(|e| cull_spill_error(node_name, e))?;
                group.push(BufferedRecord {
                    record,
                    seq,
                    row_num,
                });
            }
        }
        group.extend(state.resident);
        group.sort_by_key(|b| b.seq);
        Ok(group.into_iter().map(|b| (b.record, b.row_num)).collect())
    }
}

/// A Cull's group buffer as walk-owned state: the buffer, and what spilling
/// it needs (the Cull's node name, the run's spill root and the handle of
/// the consumer that charges it).
///
/// A reclaim pass that another consumer's request starts spills it
/// ([`WalkOwnedSpill`]) whenever the Cull is between two of its own
/// operations on it, which is all the time but one push, one spill or one
/// take of a group.
struct CullGroupCell {
    buffer: CullGroupBuffer,
    node_name: String,
    spill_root: Arc<std::path::Path>,
    consumer: ConsumerId,
    handle: Arc<ConsumerHandle>,
}

impl CullGroupCell {
    /// Mirror the buffer's resident charge onto the consumer's handle, and
    /// record there what spilling its resident groups frees now: the
    /// figure the consumer ranks by as a reclaim victim.
    fn publish(&self) {
        self.handle
            .set_bytes(self.buffer.unaccounted_resident_bytes() as u64);
        self.handle.set_reclaimable(self.buffer.reclaimable_bytes());
    }
}

impl WalkOwnedSpill for CullGroupCell {
    /// A pass that elects the Cull's consumer spills every resident group,
    /// each with the choice the Cull's own spill makes, and records the
    /// files under the Cull's node. It wrote when any group had rows
    /// resident. A buffer whose groups are all on disk or taken wrote
    /// nothing; one that holds no group holds no state. Never reserves.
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

/// A Cull's group buffer in its walk-owned cell, registered in the walk
/// reclaim set under the Cull's consumer for as long as this lives.
///
/// The cell is borrowed only inside one of the methods here (one push, one
/// spill, one take of a group), never across `partition_key`, the decision
/// aggregate, a group's sort or the routing of its rows, so a pass another
/// request starts can always spill the groups still resident.
struct CullGroups {
    cell: Rc<RefCell<CullGroupCell>>,
    /// Dropped with the cell, on every exit.
    _registration: WalkOwnedRegistration,
}

impl CullGroups {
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
        buffer: CullGroupBuffer,
    ) -> Result<Self, PipelineError> {
        let cell = Rc::new(RefCell::new(CullGroupCell {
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

    /// The Cull's own spill: evict resident groups until the buffer is back
    /// under the soft threshold.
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

    /// Take the first-seen group order for the routing drain.
    fn take_group_order(&self) -> Vec<Vec<GroupByKey>> {
        self.cell.borrow_mut().buffer.take_group_order()
    }

    /// Take group `key` out of the buffer, reloaded whole in arrival order.
    ///
    /// # Errors
    ///
    /// As [`CullGroupBuffer::take_group`].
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
fn write_spill_slice<'a>(
    node_name: &str,
    budget: &MemoryArbitrator,
    spill_root: &std::path::Path,
    input_schema: &SharedStorage<Schema>,
    compress: bool,
    records: impl Iterator<Item = &'a BufferedRecord>,
) -> Result<SpillFile<CullSpillPayload>, PipelineError> {
    let mut writer: SpillWriter<CullSpillPayload> =
        SpillWriter::new(input_schema.clone(), Some(spill_root), compress)
            .map_err(|e| cull_spill_error(node_name, e))?;
    for buffered in records {
        writer
            .write_pair(&buffered.record, &(buffered.seq, buffered.row_num))
            .map_err(|e| cull_spill_error(node_name, e))?;
    }
    let file = writer
        .finish()
        .map_err(|e| cull_spill_error(node_name, e))?;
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

/// Contribution of the actual row excluding only allocations charged by this run.
fn unaccounted_input_bytes(
    record: &Record,
    resources: &clinker_record::owned_storage::AllocationResources,
) -> usize {
    record.unaccounted_heap_size(resources) + std::mem::size_of::<BufferedRecord>()
}

/// Extract the `partition_by` key tuple from a record, using the **exact**
/// construction the decision aggregate's internal grouping uses
/// ([`value_to_group_key`] with `Ok(None) → GroupByKey::Null`).
///
/// Keying the dispatch buffer and the decision aggregate by the same function
/// is load-bearing: any divergence (for example collapsing an empty string to
/// `Null` here while the aggregate keeps it as a distinct `Str("")` group)
/// would merge two groups in the buffer that the aggregate split — or vice
/// versa — and the merged group would then be routed by whichever decision the
/// `HashMap` happened to insert last. So this does not special-case empty
/// strings: `account=""` and `account=null` are distinct groups in both the
/// buffer and the aggregate, exactly as every other aggregate / correlation
/// grouping in the engine treats them.
///
/// # Errors
///
/// Returns [`PipelineError::Internal`] when a `partition_by` value cannot form
/// a group key (an array or map cell; a NaN is one key) — the same hard
/// failure the aggregate raises, so the two keyings stay in lockstep rather
/// than the buffer silently degrading a cell the aggregate rejects.
fn partition_key(
    node_name: &str,
    record: &Record,
    partition_by: &[String],
) -> Result<Vec<GroupByKey>, PipelineError> {
    partition_by
        .iter()
        .enumerate()
        .map(|(idx, f)| {
            let v = record.get(f).unwrap_or(&Value::Null);
            match clinker_record::value_to_group_key(v, f, idx as u64) {
                Ok(Some(gk)) => Ok(gk),
                Ok(None) => Ok(GroupByKey::Null),
                Err(e) => Err(PipelineError::Internal {
                    op: "cull",
                    node: node_name.to_string(),
                    detail: format!("partition_by field {f:?} cannot form a group key: {e}"),
                }),
            }
        })
        .collect()
}

/// Wrap a spill read/write fault from the Cull group buffer as a hard
/// pipeline error. Spill faults are I/O failures, not data errors, so they
/// abort the run rather than route anywhere.
///
/// The `Internal` classification here is known to be wrong and is not a
/// contract to build on: a full or unavailable spill volume is host
/// infrastructure failing, not an engine invariant violated. The aggregate and
/// grace-hash paths map the same `SpillError` to `PipelineError::Spill`, which
/// keeps the E321 disk-full diagnostic and exits 4; this path flattens it to a
/// string and exits 1, so an orchestrator that retries infrastructure faults
/// treats a full disk here as a bad pipeline. Tracked in issue #1021 — changing
/// it moves an exit code, so it is not folded into an unrelated change.
fn cull_spill_error(node_name: &str, e: clinker_plan::SpillError) -> PipelineError {
    PipelineError::Internal {
        op: "cull",
        node: node_name.to_string(),
        detail: format!("group-buffer spill failed: {e}"),
    }
}

/// Wrap a predicate-aggregate compile or eval fault as a hard pipeline error.
/// `bind_cull` already typechecked each rule fragment, so a failure here is a
/// setup-invariant violation that aborts the run.
///
/// The blanket `Internal` classification here is known to be wrong and is not a
/// contract to build on. Typechecking proves the fragment's shape, not that
/// every row evaluates: a runtime data error in the author's own
/// `drop_group_when` expression aborts as an engine bug at exit 1 rather than
/// routing to the DLQ under `strategy: continue`, which is what the same class
/// of fault does elsewhere. It also flattens `SpillCapExceeded` (E320, exit 4)
/// into the same bucket. Tracked in issue #1021 with the sibling spill-fault
/// misclassification — the fix moves user-visible exit codes and DLQ routing,
/// so the whole family lands under one review rather than riding along here.
///
/// An accumulator failure in a rule (an integer `sum` that overflows, say) is
/// the author's own data error, so its detail names the `drop_group_when` rule
/// and gives the accumulator's message with its fix, and not the aggregate
/// error's rendering, which spells the engine's label for the rule's
/// aggregate. Routing it to an internal error is the interim arrangement
/// until rule failures route as group failures.
fn cull_predicate_error(node_name: &str, e: crate::aggregation::HashAggError) -> PipelineError {
    let detail = match e {
        crate::aggregation::HashAggError::Accumulator { source, .. } => {
            format!("a `drop_group_when` rule failed: {source}")
        }
        e => format!("drop_group_when predicate evaluation failed: {e}"),
    };
    PipelineError::Internal {
        op: "cull",
        node: node_name.to_string(),
        detail,
    }
}

/// Hard error (E310) for the Cull drop-decision aggregate outgrowing the
/// memory budget after a walk reclaim round failed to make room. Preserves
/// `report.reclaim` from the [`Shortfall`] and stamps the requester as the
/// Cull node's [`MemorySurface::DecisionState`].
fn cull_decision_shortfall_error(
    budget: &MemoryArbitrator,
    node_name: &str,
    shortfall: Shortfall,
) -> PipelineError {
    let mut report = shortfall.into_report(budget);
    report.requester = Some(ConsumerLabel {
        node: node_name.to_string(),
        surface: MemorySurface::DecisionState,
    });
    PipelineError::MemoryBudgetExceeded { report }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::memory::NoOpPolicy;
    use clinker_plan::plan::{EntityRef, PlanNodeId};
    use clinker_record::Schema;

    fn record(schema: &SharedStorage<Schema>, account: Value) -> Record {
        Record::new(schema.clone(), vec![account])
    }

    /// An arbitrator whose soft limit is `soft_bytes` and whose seeded peak
    /// RSS is well below it, so spilling is driven purely by the buffer's own
    /// resident-byte total rather than the live process RSS.
    fn arbitrator(soft_bytes: u64) -> MemoryArbitrator {
        // soft = limit * 0.80, so limit = soft / 0.80.
        let limit = (soft_bytes as f64 / 0.80) as u64;
        let arb = MemoryArbitrator::with_policy(limit, 0.80, 0.70, Box::new(NoOpPolicy));
        arb.set_peak_rss_for_test(1);
        arb
    }

    // The decision aggregate groups by `value_to_group_key`, which keeps an
    // empty string as a distinct `Str("")` key and maps only a true null to
    // `Null`. The dispatch buffer MUST key identically, or an empty-string row
    // and a null row would merge in one but split in the other, and the merged
    // group would be routed by whichever decision the HashMap inserted last.
    fn admitted_input(
        schema: &SharedStorage<Schema>,
        resources: &clinker_record::owned_storage::AllocationResources,
        value: Value,
    ) -> Record {
        let scope = resources.scope().unwrap();
        let mut values =
            clinker_record::owned_storage::OwnedValues::try_with_capacity(8, &scope).unwrap();
        values.try_push(value, &scope).unwrap();
        Record::from_owned_values(schema.clone(), values).unwrap()
    }

    #[test]
    fn group_cache_classifies_mixed_vector_and_leaf_authorities_per_row() {
        use clinker_format::preparation::MemoryOnlyResources;
        let local = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
        let foreign = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
        let resources = local.resources().allocation().clone();
        let foreign_resources = foreign.resources().allocation().clone();
        let local_text =
            clinker_record::FieldStr::try_new(&"local".repeat(100), &resources.scope().unwrap())
                .unwrap();
        let foreign_text = clinker_record::FieldStr::try_new(
            &"foreign".repeat(100),
            &foreign_resources.scope().unwrap(),
        )
        .unwrap();
        let local_leaf = local.used();
        let foreign_leaf = foreign.used();
        let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["v".into()])));
        let rows = [
            admitted_input(&schema, &resources, Value::String(local_text.clone())),
            admitted_input(&schema, &resources, Value::String(foreign_text.clone())),
            admitted_input(
                &schema,
                &foreign_resources,
                Value::String(local_text.clone()),
            ),
            Record::new(schema.clone(), vec![Value::String(local_text.clone())]),
        ];
        let key = vec![GroupByKey::Null];
        let mut buffer = CullGroupBuffer::new(schema, false, resources.clone());
        let mut physical = 0;
        let mut relative = 0;
        for (i, row) in rows.into_iter().enumerate() {
            physical += estimated_input_bytes(&row);
            relative += unaccounted_input_bytes(&row, &resources);
            buffer.push(key.clone(), row, (i as u64).into());
            assert_eq!(buffer.resident_bytes(), physical);
            assert_eq!(buffer.unaccounted_resident_bytes(), relative);
            assert_eq!(buffer.groups[&key].unaccounted_resident_bytes, relative);
        }
        assert!(physical > relative);
        let rows = buffer
            .take_group("mixed", &key, u64::MAX, &arbitrator(512))
            .unwrap();
        assert_eq!(buffer.resident_bytes(), 0);
        assert_eq!(buffer.unaccounted_resident_bytes(), 0);
        assert_eq!(
            rows.iter()
                .map(|(r, _)| unaccounted_input_bytes(r, &resources))
                .sum::<usize>(),
            relative
        );
        drop(rows);
        assert_eq!(local.used(), local_leaf);
        assert_eq!(foreign.used(), foreign_leaf);
        drop(local_text);
        drop(foreign_text);
        assert_eq!(local.used(), 0);
        assert_eq!(foreign.used(), 0);
    }

    #[test]
    fn failed_group_spills_preserve_sibling_caches_and_escaped_grants() {
        use clinker_format::preparation::MemoryOnlyResources;
        for partitioned in [false, true] {
            let owner = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
            let foreign =
                MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
            let resources = owner.resources().allocation().clone();
            let escaped = clinker_record::FieldStr::try_new(
                &"foreign".repeat(100),
                &foreign.resources().allocation().scope().unwrap(),
            )
            .unwrap();
            let leaf_bytes = foreign.used();
            let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["v".into()])));
            let failing = vec![GroupByKey::Null];
            let sibling = vec![GroupByKey::Str("sibling".into())];
            let mut buffer = CullGroupBuffer::new(schema.clone(), false, resources.clone());
            buffer.push(
                sibling.clone(),
                admitted_input(&schema, &resources, Value::Integer(9)),
                99u64.into(),
            );
            let sibling_intrinsic = owner.used();
            let sibling_physical = buffer.resident_bytes();
            let sibling_relative = buffer.unaccounted_resident_bytes();
            for i in 0..32u64 {
                buffer.push(
                    failing.clone(),
                    admitted_input(&schema, &resources, Value::String(escaped.clone())),
                    i.into(),
                );
            }
            let handle = ConsumerHandle::new();
            let published = buffer.unaccounted_resident_bytes() as u64;
            handle.set_bytes(published);
            let arb = arbitrator(1024 * 1024);
            let dir = tempfile::tempdir().unwrap();
            let unavailable = dir.path().join("missing").join("spill");
            let result = if partitioned {
                buffer.spill_group_partitioned("failure", &arb, &unavailable, &failing, 1)
            } else {
                buffer.spill_group_whole("failure", &arb, &unavailable, &failing)
            };
            assert!(result.is_err());
            assert_eq!(buffer.resident_bytes(), sibling_physical);
            assert_eq!(buffer.unaccounted_resident_bytes(), sibling_relative);
            assert!(buffer.groups[&failing].resident.is_empty());
            assert_eq!(buffer.groups[&failing].unaccounted_resident_bytes, 0);
            assert_eq!(owner.used(), sibling_intrinsic);
            assert_eq!(foreign.used(), leaf_bytes);
            assert_eq!(
                handle.bytes(),
                published,
                "failed write leaves a conservative published value until dispatch cleanup"
            );
            let rows = buffer
                .take_group("failure", &sibling, u64::MAX, &arbitrator(512))
                .unwrap();
            assert_eq!(rows[0].1.ordinal(), 99);
            drop(rows);
            assert_eq!(owner.used(), 0);
            drop(escaped);
            assert_eq!(foreign.used(), 0);
        }
    }

    #[test]
    fn group_spill_uses_physical_sizes_and_reloads_independent_legacy_vectors() {
        use clinker_format::preparation::MemoryOnlyResources;
        for partitioned in [false, true] {
            let owner = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
            let resources = owner.resources().allocation().clone();
            let escaped =
                clinker_record::FieldStr::try_new(&"leaf".repeat(100), &resources.scope().unwrap())
                    .unwrap();
            let leaf_bytes = owner.used();
            let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["v".into()])));
            let key = vec![GroupByKey::Null];
            let mut buffer = CullGroupBuffer::new(schema.clone(), true, resources.clone());
            for i in 0..32u64 {
                buffer.push(
                    key.clone(),
                    admitted_input(&schema, &resources, Value::String(escaped.clone())),
                    i.into(),
                );
            }
            let physical = buffer.resident_bytes();
            assert!(physical > buffer.unaccounted_resident_bytes());
            let arb = arbitrator(1024 * 1024);
            let directory = tempfile::tempdir().unwrap();
            if partitioned {
                buffer
                    .spill_group_partitioned("groups", &arb, directory.path(), &key, physical / 2)
                    .unwrap();
                assert!(buffer.resident_bytes() > 0);
                assert!(buffer.resident_bytes() <= physical / 2);
            } else {
                buffer
                    .spill_group_whole("groups", &arb, directory.path(), &key)
                    .unwrap();
                assert_eq!(buffer.unaccounted_resident_bytes(), 0);
                buffer.push(
                    key.clone(),
                    admitted_input(&schema, &resources, Value::String(escaped.clone())),
                    32u64.into(),
                );
            }
            assert!(!buffer.groups[&key].spilled.is_empty());
            let actual = buffer.groups[&key]
                .resident
                .iter()
                .map(|r| unaccounted_input_bytes(&r.record, &resources))
                .sum::<usize>();
            assert_eq!(buffer.unaccounted_resident_bytes(), actual);
            let physical_group =
                buffer.groups[&key].resident_bytes + buffer.groups[&key].spilled_bytes;
            assert!(physical_group >= physical);
            let rows = buffer
                .take_group(
                    "groups",
                    &key,
                    physical_group as u64,
                    &arbitrator(physical_group as u64),
                )
                .unwrap();
            assert_eq!(buffer.unaccounted_resident_bytes(), 0);
            assert_eq!(rows.len(), if partitioned { 32 } else { 33 });
            assert!(
                rows.iter()
                    .any(|(r, _)| r.values_are_accounted_by(&resources))
            );
            assert!(
                rows.iter()
                    .any(|(r, _)| !r.values_are_accounted_by(&resources))
            );
            for (i, (record, row_id)) in rows.iter().enumerate() {
                assert_eq!(row_id.ordinal(), i as u64);
                assert_eq!(record.values()[0], Value::String(escaped.clone()));
            }
            drop(rows);
            assert_eq!(owner.used(), leaf_bytes);
            drop(escaped);
            assert_eq!(owner.used(), 0);
        }
    }

    #[test]
    fn partition_key_keeps_empty_string_distinct_from_null() {
        let schema: SharedStorage<Schema> =
            SharedStorage::from_arc(Arc::new(Schema::new(vec!["account".into()])));
        let part = vec!["account".to_string()];

        let empty = partition_key("c", &record(&schema, Value::String("".into())), &part).unwrap();
        let null = partition_key("c", &record(&schema, Value::Null), &part).unwrap();
        let nonempty =
            partition_key("c", &record(&schema, Value::String("X".into())), &part).unwrap();

        // Empty-string and null are DISTINCT keys (the divergence bug collapsed
        // both to Null), and neither equals a non-empty string key.
        assert_eq!(empty, vec![GroupByKey::Str("".into())]);
        assert_eq!(null, vec![GroupByKey::Null]);
        assert_ne!(empty, null);
        assert_ne!(empty, nonempty);

        // And the keys match the canonical aggregate construction exactly, so
        // the buffer and the decision aggregate can never diverge.
        let canon = |v: &Value| {
            clinker_record::value_to_group_key(v, "account", 0)
                .unwrap()
                .map(|gk| vec![gk])
                .unwrap_or_else(|| vec![GroupByKey::Null])
        };
        assert_eq!(empty, canon(&Value::String("".into())));
        assert_eq!(null, canon(&Value::Null));
    }

    // A single correlation group too large to observe whole at finalize is an
    // ordinary memory-budget condition — the author's data outgrew a
    // configured ceiling — not an engine invariant violation. It must carry
    // the standard E310 surface, the same one the sibling decision-state
    // overrun uses, so a user reads one memory diagnostic rather than an
    // "internal error" that implies a broken engine.
    #[test]
    fn take_group_rejects_a_group_larger_than_the_hard_limit_with_e310() {
        // Rows as Source ingest delivers them: stamped with the Source that
        // read them and numbered from that Source's first row.
        let schema = clinker_record::SchemaBuilder::with_capacity(2)
            .with_field("account")
            .with_field_meta("$source.name", clinker_record::FieldMetadata::SourceName)
            .build();
        // One group, ~5 KiB across 64 records against a 512 B soft limit, so
        // part of it partition-spills — exercising the reload path the hard
        // limit gates rather than a purely resident group.
        let (mut buffer, key, _spill_root) = oversized_group(&schema, |payload| {
            Record::new(
                schema.clone(),
                vec![Value::String(payload.into()), Value::from("orders")],
            )
        });

        // The finalize gate and the report read the same limit in production
        // (`budget.hard_limit()` of the run's arbitrator); here the report
        // comes from an arbitrator held to the 256-byte limit the gate uses.
        let limit_in_force = MemoryArbitrator::with_policy(256, 0.80, 0.70, Box::new(NoOpPolicy));
        let err = buffer
            .take_group("cl", &key, 256, &limit_in_force)
            .expect_err("a group exceeding the hard limit must be rejected at finalize");

        let PipelineError::MemoryBudgetExceeded { report } = &err else {
            panic!("a giant correlation group must surface E310; got {err:?}");
        };
        assert_eq!(
            report.requester,
            Some(ConsumerLabel {
                node: "cl".to_string(),
                surface: MemorySurface::CullGroups,
            }),
            "the diagnostic must name the Cull node and its held group rows"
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

        let rendered = err.to_string();
        assert!(
            rendered.starts_with("E310 \"cl\":"),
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
            rendered.contains("see \"Rows held for Cull groups\" in clinker explain --code E310"),
            "the diagnostic must route to the remedy for a Cull group: {rendered}"
        );
        assert!(
            !rendered.contains("finer `partition_by`"),
            "the remediation must not recommend narrowing partition_by: {rendered}"
        );

        // The remedy the report routes to explains why one group must fit and
        // offers only fixes whose consequence it states.
        let remedy = crate::executor::util::e310_section("Rows held for Cull groups");
        assert!(
            remedy.contains("drop_group_when"),
            "the remedy must explain why one group must fit the budget: {remedy}"
        );
        assert!(
            remedy.contains("memory.limit")
                && remedy.contains("only fix that leaves your output unchanged"),
            "the remedy must name raising the budget as the one output-preserving fix: {remedy}"
        );
        // The column-dropping remedy must be offered AND must carry its
        // consequence: this node writes every input column through, so
        // dropped columns leave the written output as well.
        assert!(
            remedy.contains("upstream Transform") && remedy.contains("leave the output too"),
            "offering the column-drop remedy requires disclosing that it changes which columns \
             are written: {remedy}"
        );
        // Narrowing `partition_by` splits the group, so a `count(*) > 100`
        // rule can stop firing and rows that should have routed to
        // `removed_to` land on the main port instead. The engine must warn
        // about that, never suggest it.
        assert!(
            !remedy.contains("add a finer `partition_by`"),
            "the remediation must not recommend narrowing partition_by: {remedy}"
        );
        assert!(
            remedy.contains("Narrowing `partition_by`")
                && remedy.contains("changes which rows are removed"),
            "the remedy must warn that narrowing partition_by changes the result set: {remedy}"
        );
    }

    /// One group of 64 rows, ~5 KiB, numbered from the first ordinal a
    /// Source mints, admitted against a 512 B soft limit so part of it
    /// partition-spills: the reload path the finalize's hard limit gates.
    /// `row` builds each row from its payload. The spill directory is
    /// returned so it outlives the buffer's spill files.
    fn oversized_group(
        schema: &SharedStorage<Schema>,
        row: impl Fn(String) -> Record,
    ) -> (CullGroupBuffer, Vec<GroupByKey>, tempfile::TempDir) {
        use crate::executor::stream_event::SourceRowId;
        let spill_root = tempfile::tempdir().unwrap();
        let arb = arbitrator(512);
        let handle = ConsumerHandle::new();
        let key = vec![GroupByKey::Str("g".into())];
        let mut buffer = CullGroupBuffer::new(
            schema.clone(),
            true,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation()
            .clone(),
        );
        for index in 0..64u64 {
            let payload = format!("{index:063}");
            buffer.push(
                key.clone(),
                row(payload),
                SourceRowId::new(PlanNodeId::new(0), SourceRowId::FIRST_ORDINAL + index),
            );
            handle.set_bytes(buffer.unaccounted_resident_bytes() as u64);
            if arb.spill_threshold_bytes() < buffer.resident_bytes() as u64 {
                buffer
                    .spill_until_under_budget("cl", &arb, spill_root.path(), &handle)
                    .unwrap();
            }
        }
        assert!(
            !buffer.groups[&key].spilled.is_empty(),
            "the oversized group must have partition-spilled for this to test the reload gate"
        );
        (buffer, key, spill_root)
    }

    /// A group whose first row carries no Source stamp (a row the engine
    /// made rather than read) has no Source to be named by, so its E310
    /// prints no `group:` line rather than an engine placeholder where the
    /// Source's name belongs.
    #[test]
    fn a_group_with_no_known_source_prints_no_group_line() {
        let schema: SharedStorage<Schema> =
            SharedStorage::from_arc(Arc::new(Schema::new(vec!["account".into()])));
        let (mut buffer, key, _spill_root) = oversized_group(&schema, |payload| {
            record(&schema, Value::String(payload.into()))
        });
        let limit_in_force = MemoryArbitrator::with_policy(256, 0.80, 0.70, Box::new(NoOpPolicy));
        let err = buffer
            .take_group("cl", &key, 256, &limit_in_force)
            .expect_err("a group exceeding the hard limit must be rejected at finalize");

        let PipelineError::MemoryBudgetExceeded { report } = &err else {
            panic!("a giant correlation group must surface E310; got {err:?}");
        };
        assert_eq!(
            report.group_first_row, None,
            "no Source is known for the group's first row, so none is named"
        );
        let rendered = err.to_string();
        assert!(
            rendered.starts_with("E310 \"cl\":"),
            "the refusal still leads with the E310 code and the node: {rendered}"
        );
        assert!(
            !rendered.contains("group:"),
            "with no Source to name, the report has no group line: {rendered}"
        );
        assert!(
            !rendered.contains(crate::executor::dispatch::MERGED_SOURCE_NAME.as_ref()),
            "the engine's placeholder is never printed as a Source: {rendered}"
        );
    }

    /// Text bytes of each row's note.
    const NOTE_BYTES: usize = 1024;
    /// Rows a reclaim test buffers, across [`GROUPS`] groups.
    const ROWS: u64 = 48;
    const GROUPS: u64 = 4;
    /// What is free beside the buffered rows when the foreign request is
    /// made.
    const FREE: u64 = 4 * 1024;

    /// A run's allocation provider over `arbitrator`, so text admitted
    /// through it is charged to the run's ledger as a Source's text is.
    fn run_provider(
        arbitrator: &Arc<MemoryArbitrator>,
    ) -> crate::executor::preparation::ExecutorResources {
        crate::executor::preparation::ExecutorResources::new(
            Arc::clone(arbitrator),
            crate::pipeline::shutdown::ShutdownToken::detached(),
            None,
            std::num::NonZeroUsize::MIN,
            None,
        )
        .expect("a run provider")
    }

    fn account_schema() -> SharedStorage<Schema> {
        SharedStorage::from_arc(Arc::new(Schema::new(vec!["account".into(), "note".into()])))
    }

    /// [`ROWS`] rows, each with its group key: row `i` belongs to account
    /// `3i mod GROUPS`, so the groups are first seen out of key order, and
    /// carries a [`NOTE_BYTES`] note admitted under `resources`, so the run
    /// holds the note charged until the row's last copy drops.
    fn admitted_rows(
        schema: &SharedStorage<Schema>,
        resources: &clinker_record::owned_storage::AllocationResources,
    ) -> Vec<(Vec<GroupByKey>, Record, SourceRowId)> {
        let scope = resources.scope().expect("an allocation scope");
        (0..ROWS)
            .map(|i| {
                let mut values =
                    clinker_record::owned_storage::OwnedValues::try_with_capacity(2, &scope)
                        .expect("values admitted");
                values
                    .try_push(Value::Integer(((3 * i) % GROUPS) as i64), &scope)
                    .expect("account admitted");
                let note = clinker_record::FieldStr::try_new(&format!("{i:0>NOTE_BYTES$}"), &scope)
                    .expect("note admitted");
                values
                    .try_push(Value::String(note), &scope)
                    .expect("note admitted");
                let record =
                    Record::from_owned_values(schema.clone(), values).expect("record built");
                let key = partition_key("culled", &record, &["account".to_string()])
                    .expect("a group key");
                (key, record, SourceRowId::new(PlanNodeId::new(0), i))
            })
            .collect()
    }

    /// Node `culled`'s consumer and its group buffer, registered as
    /// [`dispatch_cull`] and [`run_cull_grouped`] register them.
    fn registered_groups(
        arbitrator: &Arc<MemoryArbitrator>,
        root: &std::path::Path,
        schema: &SharedStorage<Schema>,
        resources: &clinker_record::owned_storage::AllocationResources,
    ) -> (ConsumerId, Arc<ConsumerHandle>, CullGroups) {
        let (id, handle) =
            register_cull_consumer(arbitrator, "culled").expect("a fresh handle registers");
        let groups = CullGroups::register(
            arbitrator,
            id,
            &handle,
            "culled",
            &Arc::from(root),
            CullGroupBuffer::new(schema.clone(), false, resources.clone()),
        )
        .expect("registered");
        (id, handle, groups)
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
    /// Cull holds its groups resident, is granted by spilling those groups:
    /// the Cull's figure falls to 0, every group is on disk, the spill is
    /// recorded under the Cull's node, and taking every group yields the
    /// rows an unspilled buffer of the same input yields, in the same order.
    #[test]
    fn cull_groups_spill_when_another_walk_request_falls_short() {
        use crate::pipeline::memory::walk::walk_test_support::{
            foreign_walk_request, with_test_walk_frame,
        };
        let root = tempfile::tempdir().expect("spill root");
        let arbitrator = Arc::new(MemoryArbitrator::with_policy(
            64 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(crate::pipeline::memory::Priority),
        ));
        with_test_walk_frame(&arbitrator, || {
            let provider = run_provider(&arbitrator);
            let resources = provider.allocation();
            let schema = account_schema();
            let (id, handle, groups) =
                registered_groups(&arbitrator, root.path(), &schema, &resources);
            for (key, record, row) in admitted_rows(&schema, &resources) {
                groups.push(key, record, row);
            }
            let notes = ROWS * NOTE_BYTES as u64;
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let spilled_before = arbitrator
                .per_stage_spill_bytes()
                .get("culled")
                .copied()
                .unwrap_or(0);

            let grant = foreign_walk_request(&arbitrator, FREE + notes / 2)
                .expect("the pass spills the Cull's groups and the request fits");
            assert_eq!(
                handle.reclaimable(),
                0,
                "nothing the Cull holds is resident"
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
                    .get("culled")
                    .copied()
                    .unwrap_or(0)
                    > spilled_before,
                "the spill is recorded under the Cull's node"
            );
            drop(grant);

            let spilled = take_every_group(groups.take_group_order(), |key| {
                groups
                    .take_group(key, u64::MAX, &arbitrator)
                    .expect("group reloads")
            });
            let mut unspilled = CullGroupBuffer::new(schema.clone(), false, resources.clone());
            for (key, record, row) in admitted_rows(&schema, &resources) {
                unspilled.push(key, record, row);
            }
            let expected = take_every_group(unspilled.take_group_order(), |key| {
                unspilled
                    .take_group("culled", key, u64::MAX, &arbitrator)
                    .expect("group taken")
            });
            assert_eq!(spilled.len(), ROWS as usize);
            assert_eq!(
                spilled, expected,
                "spilled groups come back as an unspilled buffer gives them"
            );
            drop(groups);
            arbitrator.unregister_consumer(id);
        });
    }

    /// The Cull's figure is what spilling its resident groups frees now,
    /// counted per row as a slot counts it, and a group taken out for
    /// routing leaves it; once every group is taken the Cull is never asked
    /// by a pass another request starts.
    #[test]
    fn cull_groups_taken_for_routing_are_not_reclaimable() {
        use crate::executor::node_buffer::resident_record_reclaimable_bytes;
        use crate::pipeline::memory::walk::walk_test_support::{
            TestWalkOwned, foreign_walk_request, with_test_walk_frame,
        };
        let root = tempfile::tempdir().expect("spill root");
        let arbitrator = Arc::new(MemoryArbitrator::with_policy(
            64 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(crate::pipeline::memory::Priority),
        ));
        with_test_walk_frame(&arbitrator, || {
            let provider = run_provider(&arbitrator);
            let resources = provider.allocation();
            let schema = account_schema();
            let (id, handle, groups) =
                registered_groups(&arbitrator, root.path(), &schema, &resources);
            let consumer = CullConsumer::new(Arc::clone(&handle));
            let mut per_group: HashMap<Vec<GroupByKey>, u64> = HashMap::new();
            for (key, record, row) in admitted_rows(&schema, &resources) {
                *per_group.entry(key.clone()).or_default() +=
                    resident_record_reclaimable_bytes(&record);
                groups.push(key, record, row);
            }
            let mut resident: u64 = per_group.values().sum();
            assert!(resident > 0);
            assert_eq!(
                consumer.reclaimable_bytes(),
                resident,
                "the figure counts every resident row as a slot counts it"
            );

            let mut taken = Vec::new();
            for key in groups.take_group_order() {
                taken.extend(
                    groups
                        .take_group(&key, u64::MAX, &arbitrator)
                        .expect("group taken"),
                );
                resident -= per_group[&key];
                assert_eq!(
                    consumer.reclaimable_bytes(),
                    resident,
                    "a group taken for routing leaves the figure"
                );
            }
            assert_eq!(consumer.reclaimable_bytes(), 0);

            let other = TestWalkOwned::register(&arbitrator, "other", (0..64).collect(), FREE);
            arbitrator
                .set_limit(arbitrator.charged_bytes() + FREE)
                .expect("limit");
            let shortfall = foreign_walk_request(&arbitrator, 3 * FREE)
                .expect_err("spilling the other owner leaves too little room");
            let report = shortfall.into_report(&arbitrator);
            let round = report.reclaim.as_ref().expect("the walk ran a round");
            assert_eq!(
                round.holders_asked,
                vec!["other".to_string()],
                "the round asks the other owner and never the Cull"
            );
            assert_eq!(taken.len(), ROWS as usize, "the routed rows stay held");
            drop(taken);
            drop(groups);
            arbitrator.unregister_consumer(other.id);
            arbitrator.unregister_consumer(id);
        });
    }

    // The disk-spill cap must abort the spill instead of writing past
    // `storage.spill.disk_cap_bytes`. The bug discarded the overflow signal
    // `record_spill_bytes` returns, so eviction kept writing unbounded.
    #[test]
    fn spill_past_disk_cap_fails_with_spill_cap_exceeded() {
        let schema: SharedStorage<Schema> =
            SharedStorage::from_arc(Arc::new(Schema::new(vec!["account".into()])));
        let spill_root = tempfile::tempdir().unwrap();
        let arb = arbitrator(512);
        arb.set_max_spill_bytes(1).unwrap();
        let handle = ConsumerHandle::new();
        let mut buffer = CullGroupBuffer::new(
            schema.clone(),
            true,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation()
            .clone(),
        );
        // One group, ~5 KiB resident against a 512 B soft limit, so the
        // spill loop must evict — and the first flush already exceeds the
        // one-byte disk cap.
        for row_num in 0..64u64 {
            let payload = format!("{row_num:063}");
            buffer.push(
                vec![GroupByKey::Str("g".into())],
                record(&schema, Value::String(payload.into())),
                crate::executor::stream_event::SourceRowId::new(PlanNodeId::new(0), row_num),
            );
        }
        handle.set_bytes(buffer.unaccounted_resident_bytes() as u64);
        let err = buffer
            .spill_until_under_budget("cl", &arb, spill_root.path(), &handle)
            .expect_err("a one-byte disk cap must abort the first spill write");
        match &err {
            PipelineError::SpillCapExceeded {
                node,
                cap,
                attempted,
                current,
            } => {
                assert_eq!(node, "cl");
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
}
