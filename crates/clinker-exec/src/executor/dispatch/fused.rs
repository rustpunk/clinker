//! Fused linear, merge, and transform streaming handoffs.

use super::context::ExecutorContext;
use super::dlq::ConsumedSourceEvent;
use super::dlq::MERGED_SOURCE_FILE;
use super::dlq::advance_cursor;
use super::dlq::consume_source_event;
use super::dlq::dispatch_transform_eval_error;
use super::dlq::publish_record_progress;
use super::dlq::source_file_arc_of;
use super::dlq::source_file_path_of;
use super::dlq::source_name_arc_of;
use super::node_buffer::admit_node_buffer;
use super::node_buffer::node_buffer_spill_allowed;
use super::node_buffer::tee_emit_to_region_input_buffers;
use crate::executor::evaluate_single_transform;
use crate::executor::schema_check::check_input_schema;
use crate::executor::stage_metrics;
use crate::log_dispatch::LogDispatcher;
use crate::log_dispatch::TransformSignalContext;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::ExecutionPlanDag;
use clinker_plan::plan::execution::PlanNode;
use clinker_record::FieldMetadata;
use clinker_record::Record;
use clinker_record::Schema;
use clinker_record::Value;
use clinker_record::owned_storage::SharedStorage;
use cxl::eval::EvalContext;
use cxl::eval::ProgramEvaluator;
use cxl::eval::SkipReason;
use petgraph::Direction;
use petgraph::graph::NodeIndex;
use std::sync::Arc;

/// Hand an operator's already-produced output rows to a downstream
/// streaming `Output` thread over the bounded crossbeam channel `sender`,
/// in `batch_size`-event batches, instead of admitting the whole stage to
/// a charged `node_buffers` slot.
///
/// The callers (single-branch Route, non-fused Merge, streaming-strategy
/// Aggregate, inline Combine probe) have each already materialized their
/// full output in the `rows` Vec by the time they reach this handoff, so
/// this does NOT bound the producer's working set to one batch — `rows`
/// still holds the whole result. What it saves over the materialized path
/// is the *second* full copy: the result is streamed straight to the
/// writer thread rather than admitted to a `node_buffers` slot that would
/// charge the memory budget, become spill-eligible, and be re-drained by
/// the Output arm. The writer thread also overlaps with the next topo
/// node's work. (The fused Source→Transform→Output and fused
/// Merge.interleave paths are the true one-batch-bounded streamers; they
/// pull record-by-record off a live channel and never build a full result
/// Vec — they do not call this helper.)
///
/// Each record is pushed through an [`EventBatcher`] sized at
/// `batch_size`; a full batch is routed through `charge` — the slot's
/// [`crate::executor::batch_handoff::StreamingChargeHandle`] — which
/// `add_bytes` the batch's footprint to the slot's arbitrator wrapper,
/// optionally spills the batch to disk on a soft-threshold trip (when the
/// slot has a single drain consumer), and then sends the events to the
/// writer thread. The writer discharges each record on drain, so the live
/// charge is "batches in flight," never the whole stage. The bounded
/// `send` inside the charge handle is the back-pressure pivot — a slow
/// writer stalls this producer and lets upstream channels fill.
/// Punctuations follow the records (a terminal `Output` consumes
/// punctuations, so their relative position past the records is immaterial
/// to the sink, and the within-records order — the FIFO the writer
/// observes — is preserved by the batcher's append-only cut). Callers
/// reach this only when [`crate::executor::certify_streaming_edge`] certified the
/// producer roots no window and tees to no deferred region, so no
/// materialized-tail bookkeeping is skipped that a downstream stage
/// depends on.
pub(crate) fn stream_linear_producer_emit(
    sender: &crate::executor::stream_hop::HopSender,
    batch_size: usize,
    node_name: &str,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    charge: &crate::executor::batch_handoff::StreamingChargeHandle,
) -> Result<(), PipelineError> {
    let mut batcher = crate::executor::batch_handoff::EventBatcher::new(
        batch_size,
        |batch: crate::executor::batch_handoff::EventBatch| -> Result<(), PipelineError> {
            charge.charge_and_route(
                batch,
                |events: Vec<crate::executor::stream_event::StreamEvent>| {
                    sender
                        .send(crate::executor::stream_hop::HopMessage::Events(events))
                        .map_err(|_| PipelineError::Internal {
                            op: "executor",
                            node: node_name.to_string(),
                            detail: String::from(
                                "streaming Sink writer task dropped its receiver before \
                             the streaming producer arm finished",
                            ),
                        })
                },
            )
        },
    );
    for (record, rn) in rows {
        if charge.is_stopped() {
            return Ok(());
        }
        batcher.push_record(record, rn)?;
    }
    for punct in puncts {
        if charge.is_stopped() {
            return Ok(());
        }
        batcher.push_punctuation(punct)?;
    }
    if charge.is_stopped() {
        return Ok(());
    }
    batcher.finish()
}

/// Puts a Source's records onto its plan-time schema, so every downstream
/// operator hits the `SharedStorage::ptr_eq` fast path on the first record.
/// Used by the Source arm and by the fused consumers that own Source
/// receivers directly.
///
/// Target columns take the same-named value from the reader's record. Readers
/// may be narrower (the extra target columns are engine-stamped) or wider
/// (a composition-body port Source whose port schema is a subset of its
/// parent's auto-widened schema; undeclared columns are not carried through).
///
/// Each `$ck.<field>` shadow column captures its user-declared field's value
/// here, before any downstream Transform can rewrite it. Every other
/// engine-stamped column was stamped at ingest or is filled by a later
/// operator, so it copies by name, and is `Null` when the reader lacks it.
pub(crate) struct SourceCanonicalizer {
    /// `None` leaves records on their reader's schema.
    target: Option<SharedStorage<Schema>>,
    last: Option<ResolvedSourceColumns>,
}

/// Where each target column comes from, for one reader schema.
struct ResolvedSourceColumns {
    /// Keeps the reader schema's address from being reused while pointer
    /// identity is the cache key.
    reader: SharedStorage<Schema>,
    columns: Vec<ColumnOrigin>,
}

#[derive(Clone, Copy)]
enum ColumnOrigin {
    /// A later target column reads the same reader column.
    Copied(usize),
    /// No later target column reads this reader column.
    Moved(usize),
    Absent,
}

impl SourceCanonicalizer {
    pub(crate) fn new(target: Option<SharedStorage<Schema>>) -> Self {
        Self { target, last: None }
    }

    /// `record` on the target schema, with its document context.
    pub(crate) fn apply(&mut self, mut record: Record) -> Record {
        let Some(target) = &self.target else {
            return record;
        };
        if SharedStorage::ptr_eq(record.schema(), target) {
            return record;
        }
        if !self
            .last
            .as_ref()
            .is_some_and(|last| SharedStorage::ptr_eq(&last.reader, record.schema()))
        {
            self.last = None;
        }
        let resolved = self
            .last
            .get_or_insert_with(|| ResolvedSourceColumns::resolve(record.schema(), target));
        // The row gets a fresh backing even when no column moves. This thread
        // may hold rows up to the memory budget, and the allocator returns
        // freed memory to the thread that allocated it: rows still backed by
        // the reader thread would leave memory this thread's later stages
        // could not reuse.
        let values: Vec<Value> = resolved
            .columns
            .iter()
            .map(|origin| match *origin {
                ColumnOrigin::Copied(index) => record.values()[index].clone(),
                ColumnOrigin::Moved(index) => held_value(record.take_value_at(index)),
                ColumnOrigin::Absent => Value::Null,
            })
            .collect();
        let mut out = Record::new(target.clone(), values);
        // The record is the same document's row: carry its envelope context
        // forward so `$doc.<section>.<field>` still resolves.
        out.set_doc_ctx(record.doc_ctx().clone());
        out
    }
}

/// `value` for a row this thread may hold until its Source has ended.
///
/// A list or map the reader built stays charged to the reader, and nothing can
/// spill it while the rows are still being collected, so a long input would be
/// refused memory that the buffer could have spilled. A copy is charged with
/// the buffer the rows go into, which can.
fn held_value(value: Option<Value>) -> Value {
    match value {
        Some(nested @ (Value::Array(_) | Value::Map(_))) => nested.clone(),
        Some(value) => value,
        None => Value::Null,
    }
}

impl ResolvedSourceColumns {
    fn resolve(reader: &SharedStorage<Schema>, target: &SharedStorage<Schema>) -> Self {
        let sources: Vec<Option<usize>> = target
            .columns()
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let metadata = target.field_metadata(index);
                let named = reader.index(name);
                debug_assert!(
                    named.is_some() || metadata.is_some(),
                    "target column {name:?} absent on reader and not engine-stamped — \
                     reader: {:?}, target: {:?}",
                    reader.columns(),
                    target.columns(),
                );
                match metadata {
                    Some(FieldMetadata::SourceCorrelation { source_field }) => {
                        reader.index(source_field).or(named)
                    }
                    _ => named,
                }
            })
            .collect();
        let columns = sources
            .iter()
            .enumerate()
            .map(|(index, source)| match source {
                None => ColumnOrigin::Absent,
                Some(column) if sources[index + 1..].contains(source) => {
                    ColumnOrigin::Copied(*column)
                }
                Some(column) => ColumnOrigin::Moved(*column),
            })
            .collect();
        Self {
            reader: reader.clone(),
            columns,
        }
    }
}

/// Seed declared and channel-supplied `$source.<key>` defaults for
/// the `(source, file_arc)` slot of this record. First observation
/// of a new file Arc grabs the stable context's write lock and
/// seeds; subsequent records skip the lock via the per-source
/// `source_vars_seeded_files` set.
///
/// Errors propagate as `PipelineError::PoisonedState` if the stable
/// context's `RwLock` is poisoned — non-recoverable.
pub(crate) fn seed_source_vars_for_record(
    ctx: &mut ExecutorContext<'_>,
    source_name: &str,
    record: &Record,
) -> Result<(), PipelineError> {
    if ctx.declared_source_defaults.is_empty() && !ctx.channel_source_vars.contains_key(source_name)
    {
        return Ok(());
    }
    let Some(file_path) = source_file_path_of(record) else {
        return Ok(());
    };
    let seen = ctx
        .source_vars_seeded_files
        .entry(source_name.to_string())
        .or_default();
    let file_arc: Arc<str> = Arc::from(file_path);
    if !seen.insert(Arc::clone(&file_arc)) {
        return Ok(());
    }
    let mut map = ctx
        .stable
        .source_vars
        .write()
        .map_err(|_| PipelineError::PoisonedState {
            op: "executor",
            node: source_name.to_string(),
            detail: "stable source_vars RwLock poisoned".to_string(),
        })?;
    let entry = map.entry(file_arc).or_default();
    for (k, v) in ctx.declared_source_defaults {
        entry.entry(k.clone()).or_insert_with(|| v.clone());
    }
    if let Some(ch) = ctx.channel_source_vars.get(source_name) {
        for (k, v) in ch {
            entry.insert(k.clone(), v.clone());
        }
    }
    Ok(())
}

/// Build node-rooted window runtimes for every IndexSpec rooted at
/// `upstream_idx` in the current DAG, after that operator has finalized
/// its emit buffer. Called from the dispatch arm of every operator with one
/// output that may feed a windowed Transform. An operator with several output
/// ports builds each port's windows from that port's rows, through
/// [`finalize_port_rooted_windows`].
///
/// `rows` is the buffer the upstream operator just produced. The arena
/// projects each row onto the spec's `arena_fields` against the spec's
/// `anchor_schema` (which equals the upstream operator's
/// `output_schema` at lowering time). The arena and SecondaryIndex are
/// inserted into `ctx.window_runtime` at the exact compiled body key when a
/// body is active, otherwise into the top-level slot.
pub(crate) fn finalize_node_rooted_windows(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    upstream_idx: NodeIndex,
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    finalize_port_rooted_windows(ctx, current_dag, upstream_idx, None, rows)
}

/// Build the window runtimes rooted at one output port of `upstream_idx` from
/// that port's `rows`: a Route branch, or a Cull's kept or removed rows.
///
/// A windowed Transform finds its rows in the arena by their position in its
/// input, so `rows` must be the port's rows in the order they are handed on.
pub(crate) fn finalize_port_rooted_windows(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    upstream_idx: NodeIndex,
    rows_port: Option<&str>,
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    use crate::executor::window_runtime::WindowRuntime;
    use crate::pipeline::arena::Arena;
    use crate::pipeline::index::SecondaryIndex;
    use clinker_plan::plan::index::PlanIndexRoot;
    use clinker_record::RecordStorage;

    for (idx, spec) in current_dag.indices_to_build.iter().enumerate() {
        let plan_anchor = match &spec.root {
            PlanIndexRoot::Node {
                upstream,
                port,
                anchor_schema,
            } if *upstream == upstream_idx && port.as_deref() == rows_port => anchor_schema,
            _ => continue,
        };
        // The plan-time `anchor_schema` is the upstream operator's
        // full `output_schema`. The forward pass invokes this helper
        // with rows carrying that exact `SharedStorage<Schema>`, so projection
        // by `anchor_schema.index(field)` lands on the right value
        // slots. The commit-pass deferred-region path invokes the
        // helper with NARROW rows (column-pruned to
        // `region.buffer_schema`), which carry their own `SharedStorage<Schema>`
        // — projecting against the wide plan-anchor would index off
        // the end / into the wrong slot. Whenever the actual rows
        // carry a different column count than the plan-anchor, drop
        // back to the rows' own schema so projection indexes match
        // the value vector. Empty `rows` keeps the plan-anchor (no
        // narrowing observed) so the resulting empty arena still
        // pins the canonical column set.
        let anchor_schema = match rows.first() {
            Some((rec, _)) if rec.schema().column_count() != plan_anchor.column_count() => {
                rec.schema()
            }
            _ => plan_anchor,
        };
        let arena_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::ArenaBuild);
        let arena =
            Arena::from_records(rows, &spec.arena_fields, anchor_schema, &ctx.memory_budget)
                .map_err(|e| {
                    e.into_pipeline_error(
                        current_dag.graph[upstream_idx].name(),
                        &ctx.memory_budget,
                    )
                })?;
        let arena_len = arena.record_count();
        ctx.collector
            .record(arena_timer.finish(arena_len, arena_len));

        // Register the arena with the pipeline-scoped arbitrator so its
        // projected footprint flows through pull-mode attribution
        // (`sum_consumer_usage`) like every other memory-touching
        // operator. The handle is seeded once from the arena's measured
        // bytes — the arena is immutable after this point, so a single
        // absolute write suffices. A re-build at the same slot (commit-
        // pass deferred-region replay overwrites the slot each
        // iteration) unregisters the stale wrapper first so the registry
        // holds exactly one entry per live arena slot.
        if let Some((stale_id, _)) = ctx.window_arena_consumer_ids.remove(&idx) {
            ctx.memory_budget.unregister_consumer(stale_id);
        }
        let arena_handle = crate::pipeline::memory::ConsumerHandle::new();
        arena_handle.set_bytes(arena.estimated_bytes() as u64);
        let arena_consumer_id = ctx.memory_budget.register_node_consumer(
            Arc::new(crate::pipeline::arena::ArenaConsumer::new(
                arena_handle.clone(),
            )),
            arena_handle.clone(),
            clinker_plan::runtime_error::ConsumerLabel {
                node: current_dag.graph[upstream_idx].name().to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::WindowIndex,
            },
        )?;
        ctx.window_arena_consumer_ids
            .insert(idx, (arena_consumer_id, arena_handle));

        // Node-rooted arenas project from already-coerced upstream output
        // Records — the upstream operator's plan-time `output_schema` is the
        // canonical type table, so every group-by value already arrives
        // pre-typed and the group key needs no per-field type pin.
        let index_name = format!(
            "node({}):{}",
            current_dag.graph[upstream_idx].name(),
            spec.group_by.join(","),
        );
        let index_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::IndexBuild {
            name: index_name,
        });
        let mut secondary_index = SecondaryIndex::build(&arena, &spec.group_by).map_err(|e| {
            PipelineError::Compilation {
                transform_name: String::new(),
                messages: vec![e.to_string()],
            }
        })?;
        ctx.collector
            .record(index_timer.finish(arena_len, arena_len));

        // Per-partition sort. Source-declared `already_sorted` does not
        // apply to a node-rooted arena: upstream emit order is the
        // partition's underlying order, which the windowed evaluator
        // sees normalized via this sort. lag/lead determinism over
        // hash-aggregate non-deterministic emit comes from this step.
        if !spec.already_sorted {
            // The fields are resolved once per window against the arena's
            // schema; every partition reads them by position and allocates
            // nothing of its own.
            let order = crate::pipeline::sort_key::ResolvedSortKeys::for_order_fields(
                &spec.sort_by,
                arena.schema(),
            );
            for partition in secondary_index.groups.values_mut() {
                if !crate::pipeline::sort::is_sorted(&arena, partition, &order) {
                    crate::pipeline::sort::sort_partition(&arena, partition, &order);
                }
            }
        }

        let runtime = WindowRuntime {
            arena: Arc::new(arena),
            index: Arc::new(secondary_index),
        };
        if let Some(body_id) = ctx.window_runtime.active_stack.last().copied() {
            let body = ctx.composition_bodies.get(&body_id).ok_or_else(|| {
                PipelineError::PlanMismatch {
                    op: "executor",
                    node: current_dag.graph[upstream_idx].name().to_string(),
                    detail: format!("active composition body {body_id:?} is missing"),
                }
            })?;
            let input_root = current_dag.graph[upstream_idx].id();
            let keys: Vec<_> = body
                .window_bindings
                .values()
                .filter(|binding| binding.index == idx && binding.key.input_root == input_root)
                .map(|binding| binding.key)
                .collect();
            if keys.is_empty() {
                return Err(PipelineError::PlanMismatch {
                    op: "executor",
                    node: current_dag.graph[upstream_idx].name().to_string(),
                    detail: format!(
                        "body window slot {idx} has no exact binding for input root {input_root}"
                    ),
                });
            }
            for key in keys {
                ctx.window_runtime.install_body(key, runtime.clone());
            }
        } else if !ctx.window_runtime.install_top(idx, runtime) {
            return Err(PipelineError::PlanMismatch {
                op: "executor",
                node: current_dag.graph[upstream_idx].name().to_string(),
                detail: format!(
                    "node-rooted window slot {idx} out of bounds; \
                     plan.indices_to_build size and runtime registry size diverged"
                ),
            });
        }
    }
    Ok(())
}

/// Streaming handoff bundle for the fused `Merge.interleave` arm: the
/// bounded-channel sender to the writer thread, the slot's per-batch
/// charge handle, and the flush batch size. Present only when a single
/// streaming-eligible Output downstream of the Merge installed its sender;
/// absent on the materialized path (the arm accumulates a full `merged`
/// Vec instead). Bundled into one struct so the arm's signature stays
/// under the argument-count lint.
pub(crate) struct MergeStreamHandoff<'a> {
    pub(crate) sender: crate::executor::stream_hop::HopSender,
    pub(crate) charge: &'a crate::executor::batch_handoff::StreamingChargeHandle,
    pub(crate) batch_size: usize,
}

/// Materialized result of the fused `Merge.interleave` arm: the merged
/// records on the Merge's output schema and the document boundaries the
/// arm reconciled across its Source inputs. Both empty on the streaming
/// path (records and boundaries went out the bounded channel instead);
/// on the materialized path the caller admits both into the node buffer,
/// boundaries trailing the records.
pub(crate) struct FusedMergeOutput {
    pub(crate) records: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    pub(crate) puncts: Vec<crate::executor::stream_event::Punctuation>,
    pub(crate) records_emitted: u64,
}

/// Drive the fused `Merge.mode: interleave` arm when every direct
/// predecessor is a `PlanNode::Source` whose receiver is parked in
/// `ctx.source_records`. Takes ownership of each predecessor's
/// crossbeam `Receiver`, runs a fair `crossbeam_channel::Select` over
/// them, applies the same per-record pipeline the non-fused Source arm
/// runs (canonicalize onto the source's plan-time schema, seed
/// `$record.<key>` defaults, seed `$source.<key>` defaults per
/// `(source, file_arc)`, advance the per-source running counter), and
/// re-canonicalizes each emitted record onto the Merge's output schema.
///
/// Live back-pressure semantic: a slow upstream Source's ingest thread
/// does not delay peer Source records from being consumed off their
/// bounded channel. `Select::select` blocks the merge thread (no busy
/// spin) until some receiver has a message or is disconnected, then
/// returns one ready operation; among several ready peers crossbeam
/// picks at random, and registering from a per-iteration rotating
/// cursor offset keeps the choice round-robin-fair so no predecessor
/// monopolizes the schedule.
///
/// This fused path runs UNSEEDED only — seeded interleaves
/// (`interleave_seed: Some(n)`) take the non-fused Merge arm, whose
/// `fastrand`-driven deterministic order is unaffected by this rewrite.
/// Unseeded interleave is arrival-order-driven by contract, which
/// crossbeam's randomized ready-pick matches; no snapshot/baseline test
/// asserts a specific order on this path.
///
/// Document-boundary punctuations arriving on the per-Source channels are
/// collected as records stream through, then reconciled once at close via
/// [`crate::executor::stream_event::reconcile_document_boundaries`] — the
/// same cross-input fold the non-fused Merge arm runs: one `DocumentOpen`
/// per document on first sighting, one `DocumentClose` once every input
/// that opened a document has closed it. A fused Merge's predecessors are
/// all Sources with independently minted `DocumentId`s, so in practice
/// each document is carried by one input and the fold is a pass-through
/// dedup; running it anyway keeps the fused and non-fused arms on one
/// boundary contract. The reconciled boundaries trail the records,
/// matching the non-fused arm's tail emission — a downstream
/// document-scoped operator (per-document Aggregate flush, Output
/// finalize) then observes each boundary exactly once.
///
/// `streaming` is `Some` iff the executor matched a fused
/// `Merge.interleave → single Output` chain against the streaming
/// eligibility predicate (issue #72). In streaming mode this function
/// pushes each canonicalized record through the bounded channel instead
/// of accumulating into a Vec, applies live back-pressure end-to-end
/// (writer slow → Merge `send` blocks → Sources' channels fill →
/// ingest threads block), emits the reconciled boundaries through the
/// same channel at the tail, and returns an empty [`FusedMergeOutput`]
/// at close. In materialized mode (`None`) the returned
/// [`FusedMergeOutput`] carries the accumulated records and the
/// reconciled boundaries, which the Merge arm admits into `node_buffers`
/// for downstream consumers.
pub(crate) fn merge_fused_interleave(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    merge_name: &str,
    sorted_preds: &[NodeIndex],
    merge_output_schema: Option<&SharedStorage<Schema>>,
    streaming: Option<MergeStreamHandoff<'_>>,
) -> Result<FusedMergeOutput, PipelineError> {
    // Per-predecessor state: the source's plan-time schema, its
    // engine-stamped tail mapping, its `Arc<str>` name (used for
    // the per-source running counter and the
    // `source_count_per_source` finalize stamp). Held in
    // declaration order matching `sorted_preds`.
    struct PredState {
        source_name_arc: Arc<str>,
        source_name_string: String,
        canonicalizer: SourceCanonicalizer,
    }

    let mut states: Vec<PredState> = Vec::with_capacity(sorted_preds.len());
    let mut receivers: Vec<Option<crate::executor::source_stream::SourceReceiver>> =
        Vec::with_capacity(sorted_preds.len());
    for pred in sorted_preds {
        let PlanNode::Source { name, .. } = &current_dag.graph[*pred] else {
            return Err(PipelineError::PlanMismatch {
                op: "executor",
                node: merge_name.to_string(),
                detail: format!(
                    "fused Merge.interleave reached non-Source predecessor at \
                     NodeIndex {pred:?} — fusion classifier diverged from runtime",
                ),
            });
        };
        let rx =
            ctx.source_records
                .remove(name.as_str())
                .ok_or_else(|| PipelineError::Internal {
                    op: "executor",
                    node: merge_name.to_string(),
                    detail: format!(
                        "fused Merge.interleave: predecessor Source {name:?} has no \
                     receiver in ctx.source_records — Source arm already consumed it?",
                    ),
                })?;
        states.push(PredState {
            source_name_arc: Arc::from(ctx.qualified_node_name(name).into_owned()),
            source_name_string: name.clone(),
            canonicalizer: SourceCanonicalizer::new(
                current_dag.graph[*pred].stored_output_schema().cloned(),
            ),
        });
        receivers.push(Some(rx));
    }

    let merge_schema_arc = merge_output_schema.cloned();
    let has_record_seed = !ctx.record_var_seed.is_empty();
    let mut merged: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    // Document-boundary punctuations arriving on the Source channels collect
    // here and reconcile once at close, mirroring the non-fused Merge arm's
    // collect-then-dedup pass. Punctuations are O(1) per document, so this
    // stays tiny next to the record stream.
    let mut collected_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
    // Streaming-mode batch accumulator: records collect into one
    // `EventBatch` and flush through the slot's charge handle once the
    // batch fills, so the fused Merge participates in per-batch arbitrator
    // accounting (and one-batch soft-threshold spill) exactly like the
    // other streaming arms. `None` in materialized mode (`merged`
    // accumulates the whole result instead).
    let batch_size = streaming.as_ref().map_or(1, |s| s.batch_size.max(1));
    let mut stream_batch: Option<crate::executor::batch_handoff::EventBatch> = streaming
        .as_ref()
        .map(|_| crate::executor::batch_handoff::EventBatch::with_capacity(batch_size));
    let mut per_source_counts: Vec<u64> = vec![0; receivers.len()];
    // Round-robin start cursor rotated each iteration so no
    // predecessor monopolizes the schedule when several are ready.
    // Seeded interleaves (`interleave_seed: Some(_)`) take the
    // non-fused path so their fastrand-driven determinism survives;
    // this fused path runs unseeded only.
    let mut cursor: usize = 0;

    // Each iteration: build a fresh `Select`, register every still-
    // active receiver starting from the rotating cursor offset (so
    // registration order rotates and crossbeam's random ready-pick
    // stays round-robin-fair across iterations), block on `select()`
    // (parks the thread — no busy spin — until some receiver has a
    // message or is disconnected), then map the chosen operation back
    // to its predecessor index. A source's `Ended` closes its slot inside
    // the same select loop; a disconnected channel surfaces as a ready op
    // whose `recv` returns `Err`, which fails the run.
    //
    // Flush one accumulated streaming batch through the slot's charge
    // handle: `add_bytes` its footprint, optionally one-batch spill on a
    // soft-threshold trip, then send each event over the bounded channel.
    // Borrows only the streaming sender, the charge handle, and the merge
    // name (never `ctx`), so it composes with the loop's `&mut ctx` work.
    let flush_stream_batch =
        |batch: crate::executor::batch_handoff::EventBatch| -> Result<(), PipelineError> {
            let Some(handoff) = streaming.as_ref() else {
                return Ok(());
            };
            handoff.charge.charge_and_route(
                batch,
                |events: Vec<crate::executor::stream_event::StreamEvent>| {
                    handoff
                        .sender
                        .send(crate::executor::stream_hop::HopMessage::Events(events))
                        .map_err(|_| PipelineError::Internal {
                            op: "executor",
                            node: merge_name.to_string(),
                            detail: String::from(
                                "streaming Sink writer task dropped its receiver \
                             before the Merge arm finished",
                            ),
                        })
                },
            )
        };
    // Resume-on-entry + active-exemption for EVERY predecessor Source: the
    // `select()` below can block on any of them, so all must be exempt from a
    // mid-walk pause and unparked if a prior round paused them. Missing even
    // one reinstates the deadlock — `Select` would block on a paused source
    // whose ingest thread never refills its channel. Each source's
    // `release_source_consumer` at close clears its own flag.
    for state in &states {
        ctx.activate_source_for_drain(&state.source_name_string);
    }
    let n = receivers.len();
    let mut streamed_records: u64 = 0;
    let mut abandoned = false;
    let loop_result: Result<(), PipelineError> = (|| {
        loop {
            // Honor cooperative shutdown at the chunk boundary before blocking on
            // the next `select()`. Without this poll a long fused
            // Merge.interleave -> streaming-Output stream ignores a tripped token
            // and runs to natural EOF, blowing the shutdown-latency bound that the
            // non-fused operator loops already respect.
            ctx.check_shutdown()?;
            if ctx.failure_stop.is_stopped() {
                abandoned = true;
                break;
            }
            let start = {
                let s = if n == 0 { 0 } else { cursor % n };
                cursor = cursor.wrapping_add(1);
                s
            };
            // Finish the runs already received, one record per Source in
            // turn, before waiting on any channel.
            let received = (0..n).map(|offset| (start + offset) % n).find_map(|i| {
                let event = receivers[i].as_ref()?.next_received()?;
                Some((i, event))
            });
            let (i, item) = if let Some((i, event)) = received {
                (i, Some(event))
            } else {
                let mut sel = crossbeam_channel::Select::new();
                // Map each registered select operation index back to its
                // predecessor index.
                let mut op_to_pred: Vec<usize> = Vec::with_capacity(n);
                for offset in 0..n {
                    let i = (start + offset) % n;
                    if let Some(rx) = receivers[i].as_ref() {
                        sel.recv(rx.channel());
                        op_to_pred.push(i);
                    }
                }
                if op_to_pred.is_empty() {
                    // Every source closed.
                    break;
                }
                // Publish the staged tail before blocking. This loop has no
                // record-count boundary of its own, so without this a fused
                // interleave over several sources would report a frozen count for
                // its whole run and jump only as each source closed — the stalled
                // reading this counter exists to rule out.
                let oper = match sel.try_select() {
                    Ok(ready) => ready,
                    Err(_) => {
                        publish_record_progress(ctx);
                        sel.select()
                    }
                };
                let op_index = oper.index();
                let i = op_to_pred[op_index];
                // Complete the chosen operation on its receiver. `Err(RecvError)`
                // means that source's channel disconnected (all senders dropped);
                // `ok()` hands it to `consume_source_event` as `None`, a failure.
                let receiver = receivers[i]
                    .as_ref()
                    .expect("select op_index maps to an active receiver");
                let item = oper
                    .recv(receiver.channel())
                    .ok()
                    .and_then(|message| receiver.unpack(message));
                (i, item)
            };
            // A document-boundary punctuation off a Source channel is collected
            // for the close-time reconcile rather than forwarded inline; only
            // records flow into the per-record pipeline below.
            let consumed = consume_source_event(ctx, &states[i].source_name_arc, item)?;
            let item: Option<(Record, crate::executor::stream_event::SourceRowId)> = match consumed
            {
                ConsumedSourceEvent::Record(record, row_id) => Some((record, row_id)),
                ConsumedSourceEvent::Rejected => {
                    per_source_counts[i] += 1;
                    continue;
                }
                ConsumedSourceEvent::Punctuation(p) => {
                    // A structural-count close condemns its whole file; mark it
                    // failed before the reconcile so the Output arm's per-file
                    // buffer rejects every already-streamed record of the file.
                    crate::executor::document_dlq::mark_structural_reject_if_present(
                        ctx,
                        &p,
                        &states[i].source_name_arc,
                    )?;
                    collected_puncts.push(p);
                    continue;
                }
                ConsumedSourceEvent::Population => continue,
                ConsumedSourceEvent::Ended => None,
                ConsumedSourceEvent::Abandoned => {
                    abandoned = true;
                    break;
                }
            };
            match item {
                Some((record, rn)) => {
                    let state = &mut states[i];
                    let mut rec = state.canonicalizer.apply(record);
                    if has_record_seed {
                        rec.seed_record_vars(ctx.record_var_seed);
                    }
                    seed_source_vars_for_record(ctx, &state.source_name_string, &rec)?;
                    per_source_counts[i] += 1;
                    // Re-canonicalize onto the Merge's output schema so
                    // downstream operators hit `Arc::ptr_eq` regardless of which
                    // Source produced the record. The rebuild carries the
                    // record's document context across, so a downstream
                    // per-document operator still buckets each row by the
                    // document its Source opened — otherwise the rebuilt row
                    // would carry the synthetic sentinel id and every document's
                    // `DocumentClose` would flush an empty bucket.
                    if let Some(merge_schema) = merge_schema_arc.as_ref() {
                        check_input_schema(
                            merge_schema,
                            rec.schema(),
                            merge_name,
                            "merge",
                            &state.source_name_string,
                        )?;
                        let doc_ctx = rec.doc_ctx().clone();
                        rec = Record::new(merge_schema.clone(), rec.into_values());
                        rec.set_doc_ctx(doc_ctx);
                    }
                    match stream_batch.as_mut() {
                        // Streaming: accumulate into the current batch and flush
                        // it through the charge handle once it fills. The
                        // charge handle's bounded `send` is the back-pressure
                        // pivot — a slow writer stalls the Merge thread here,
                        // stopping its `select()` calls and letting the Source
                        // channels fill.
                        Some(batch) => {
                            streamed_records = streamed_records.saturating_add(1);
                            batch.push_record(rec, rn);
                            if batch.len() >= batch_size {
                                let full = std::mem::replace(
                                    batch,
                                    crate::executor::batch_handoff::EventBatch::with_capacity(
                                        batch_size,
                                    ),
                                );
                                flush_stream_batch(full)?;
                            }
                        }
                        None => merged.push((rec, rn)),
                    }
                }
                None => {
                    // Source ended. Stamp finalized per-source count, drop
                    // the receiver slot so subsequent iterations skip it, and
                    // release the source's arbitrator registration — its
                    // channel is drained, so the Source's per-attempt queued
                    // charge must leave the ledger total `sum_consumer_usage`
                    // reads.
                    let count = per_source_counts[i];
                    let name_arc = Arc::clone(&states[i].source_name_arc);
                    receivers[i] = None;
                    ctx.finalize_source_count(&name_arc, count);
                    ctx.release_source_consumer(&states[i].source_name_string);
                }
            }
        }
        Ok(())
    })();
    // A producer delivers every row it took before it reports its failure,
    // so the step it streams into meets the rows in data order and fails on
    // the earliest row it cannot take. On a loop error the pending batch is
    // flushed first. The loop's error is earlier in data order than any row
    // that batch carries, so it is the error returned even when the flush
    // fails too.
    if let Err(loop_error) = loop_result {
        if let Some(batch) = stream_batch.take()
            && !batch.is_empty()
            && let Err(flush_error) = flush_stream_batch(batch)
        {
            tracing::warn!(
                node = merge_name,
                error = %flush_error,
                "the Merge could not hand the rows it took before its failure to the step \
                 it streams into; the run reports the Merge's failure"
            );
        }
        return Err(loop_error);
    }

    if abandoned {
        drop(stream_batch);
        drop(receivers);
        for state in &states {
            ctx.release_source_consumer(&state.source_name_string);
        }
        return Ok(FusedMergeOutput {
            records: Vec::new(),
            puncts: Vec::new(),
            records_emitted: 0,
        });
    }

    // Flush the trailing partial record batch (streaming mode only) before
    // the boundary punctuations, so the reconciled closes trail every record.
    if let Some(batch) = stream_batch.take()
        && !batch.is_empty()
    {
        flush_stream_batch(batch)?;
    }

    // Reconcile the collected boundaries down to one open + one close per
    // document (the non-fused Merge arm's cross-input fold). In streaming
    // mode emit them through the same bounded channel at the tail and
    // return an empty result; the consumer finishes on the hop's End, sent
    // once this arm returns `Ok`. In materialized mode hand the records and
    // the reconciled boundaries back to the Merge arm, which admits both into
    // the node buffer.
    let deduped_puncts =
        crate::executor::stream_event::reconcile_document_boundaries(collected_puncts);
    if streaming.is_some() {
        // Emit the reconciled boundaries through the same bounded channel,
        // chunked at `batch_size` exactly like the record stream above and
        // the non-fused arm's `stream_linear_producer_emit`, so a run
        // spanning very many documents never builds one unbounded tail
        // batch.
        let mut batch = crate::executor::batch_handoff::EventBatch::with_capacity(batch_size);
        for p in deduped_puncts {
            if streaming.as_ref().is_some_and(|s| s.charge.is_stopped()) {
                return Ok(FusedMergeOutput {
                    records: Vec::new(),
                    puncts: Vec::new(),
                    records_emitted: 0,
                });
            }
            batch.push_punctuation(p);
            if batch.len() >= batch_size {
                flush_stream_batch(std::mem::replace(
                    &mut batch,
                    crate::executor::batch_handoff::EventBatch::with_capacity(batch_size),
                ))?;
            }
        }
        if !batch.is_empty() {
            flush_stream_batch(batch)?;
        }
        return Ok(FusedMergeOutput {
            records: Vec::new(),
            puncts: Vec::new(),
            records_emitted: streamed_records,
        });
    }

    let records_emitted = merged.len() as u64;
    Ok(FusedMergeOutput {
        records: merged,
        puncts: deduped_puncts,
        records_emitted,
    })
}

/// Drive a `PlanNode::Transform` whose sole upstream is a
/// `PlanNode::Source` directly off the Source's crossbeam `Receiver`,
/// running per-record CXL evaluation inline instead of consuming a
/// pre-drained `Vec` from `node_buffers`. The Source dispatch arm
/// short-circuits via [`ExecutorContext::fused_sources`]; this helper
/// takes ownership of the receiver, applies the same per-record
/// pipeline the non-fused Source arm runs (canonicalize onto the
/// Source's plan-time schema, seed `$record.<key>` defaults, seed
/// `$source.<key>` defaults per `(source, file)`, advance the per-
/// source running counter), runs the Transform's `evaluate_single_transform`
/// per record, and emits records into the walk reclaim set's
/// `transform_idx` slot at the close.
/// See https://github.com/rustpunk/clinker/issues/74.
///
/// Eligibility (windowed Transforms, multi-input Transforms, body-
/// context Transforms, init-phase Transforms, fanned-out Sources) is
/// enforced upstream by `compute_transform_fused_sources` in
/// `executor/mod.rs`; this helper trusts the predicate and panics on
/// shape violations.
///
/// The per-record pieces the fused loop reads off a lowered
/// `PlanNode::Transform`: the record evaluator, the authored log directives,
/// and one compiled gate slot per directive. All three are absent together —
/// a node that did not lower carries no program, no directives, and no gates.
type FusedTransformParts<'a> = (
    Option<ProgramEvaluator>,
    &'a [clinker_plan::config::LogDirective],
    &'a [Option<Arc<cxl::typecheck::TypedProgram>>],
);

pub(crate) fn transform_fused_consume(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
) -> Result<(), PipelineError> {
    let pred_idx = current_dag
        .graph
        .neighbors_directed(node_idx, Direction::Incoming)
        .next()
        .ok_or_else(|| PipelineError::PlanMismatch {
            op: "executor",
            node: name.to_string(),
            detail: format!(
                "fused Transform {name:?} has no incoming edge — \
                 fusion classifier accepted a node the predicate rejects"
            ),
        })?;
    let PlanNode::Source {
        name: source_name, ..
    } = &current_dag.graph[pred_idx]
    else {
        return Err(PipelineError::PlanMismatch {
            op: "executor",
            node: name.to_string(),
            detail: format!(
                "fused Transform {name:?} predecessor at NodeIndex {pred_idx:?} \
                 is not a PlanNode::Source — fusion classifier diverged from runtime"
            ),
        });
    };
    let source_name_owned = source_name.clone();

    let mut canonicalizer =
        SourceCanonicalizer::new(current_dag.graph[pred_idx].stored_output_schema().cloned());

    // The typed program + fan-out ceiling come off the `PlanNode::Transform`
    // payload. `None` is the defensive pass-through (a node that did not lower
    // carries no program); the fused loop forwards records unevaluated.
    let transform_payload = match &current_dag.graph[node_idx] {
        PlanNode::Transform {
            resolved: Some(p),
            has_distinct,
            ..
        } => Some((p, *has_distinct)),
        _ => None,
    };
    let expected_input = current_dag.graph[node_idx]
        .expected_input_schema_in(current_dag)
        .cloned();
    let mut layout = crate::executor::EmittedLayout::default();
    // Per-Transform-resolved streaming batch size. The fused loop drives
    // emitted records through an `EventBatcher` of this size, bounding the
    // in-flight working set to one batch before each flush. Resolved
    // before the receiver is consumed so the immutable `ctx` borrow ends
    // before the loop's `&mut ctx` work begins.
    let batch_size = ctx.batch_size_for(name);

    // Streaming inter-stage handoff: when a single streaming-eligible
    // Output downstream of this fused Transform installed its sender under
    // this node's index at executor entry (per `classify_stream_nodes` /
    // `compute_streaming_sink_specs`), take it here. Each flushed batch
    // is then sent straight to the writer thread over the bounded channel
    // — the blocking `send` is the back-pressure pivot, so peak
    // inter-stage memory is one batch plus the channel's bound, never the
    // whole stage. The Transform admits no `node_buffers` slot in this
    // mode. When absent (the Transform feeds a fan-out, a window root, or
    // a blocking operator), each batch drains into the stage's full output
    // accumulator and `admit_node_buffer` charges it as one slot, the
    // existing materialized path.
    // The sender comes with the per-batch charge handle for the streaming
    // slot; `None` in materialized mode, where the batch drains into the
    // stage accumulator and `admit_node_buffer` charges the full slot
    // instead.
    let streaming_hop = ctx.take_streaming_hop(current_dag, node_idx, name)?;
    let streaming = streaming_hop.is_some();

    let (mut evaluator_opt, directives, log_conditions): FusedTransformParts<'_> =
        match transform_payload {
            Some((payload, has_distinct)) => (
                Some(crate::executor::transform::bind_transform(
                    payload,
                    has_distinct,
                )),
                payload.log.as_slice(),
                payload.log_conditions.as_slice(),
            ),
            None => (None, &[], &[]),
        };
    // Fusion is gated to the top level, so this resolves to the bare name
    // today; it goes through the same helper as the buffered arm so both name a
    // node the one way if that gate ever moves.
    let logical_node = ctx.qualified_node_name(name);
    let mut signals = LogDispatcher::new(
        ctx.telemetry_producer.clone(),
        directives,
        log_conditions,
        TransformSignalContext {
            execution_id: &ctx.stable.pipeline_execution_id,
            batch_id: &ctx.stable.pipeline_batch_id,
            pipeline_name: &ctx.stable.pipeline_name,
            logical_node: &logical_node,
        },
    );
    signals.fire_before_transform();

    let rx = ctx
        .source_records
        .remove(source_name_owned.as_str())
        .ok_or_else(|| PipelineError::Internal {
            op: "executor",
            node: name.to_string(),
            detail: format!(
                "fused Transform {name:?}: upstream Source {source_name_owned:?} \
                 has no receiver in ctx.source_records — Source arm already consumed it?"
            ),
        })?;
    let timeout = ctx.idle_timeouts.get(source_name_owned.as_str()).copied();
    let has_record_seed = !ctx.record_var_seed.is_empty();
    let source_name_arc: Arc<str> = Arc::from(source_name_owned.as_str());
    // Resume-on-entry + active-exemption: unpark the upstream Source if a
    // prior arbitration round paused it, and mark it active so the resume
    // controller never pauses the producer feeding the fused recv loop below.
    // `release_source_consumer` at drain end clears the flag and resumes.
    ctx.activate_source_for_drain(source_name_owned.as_str());

    // In materialized mode `output_records` accumulates emitted records
    // (records only), the input to `finalize_node_rooted_windows` and
    // `tee_emit_to_region_input_buffers` below — both reshape records and
    // never read punctuations — and `forwarded_puncts` carries the
    // document-boundary punctuations to the slot tail (matching the
    // non-fused Transform arm). In streaming mode both stay empty: the
    // batcher sink sends every event to the Output thread instead, and a
    // streaming-eligible Transform roots no window and tees to no region
    // (enforced by `certify_streaming_edge`), so the helper calls see
    // an empty slice and the slot is never admitted.
    //
    // The fused loop pushes each emitted record AND each document-boundary
    // punctuation through `event_batcher` in arrival order. The batcher
    // bounds the live working set to `batch_size` events before each
    // flush — the per-batch boundary the streaming inter-stage handoff is
    // built on. Forwarding punctuations (rather than dropping them, as
    // this fused path historically did) lets a downstream document-scoped
    // operator observe the same boundaries the non-fused Transform arm
    // preserves; punctuations are O(1) per document, so they stay tiny
    // next to the record stream — no per-record clone.
    let mut output_records: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    let mut forwarded_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
    let mut last_file: Arc<str> = Arc::clone(&MERGED_SOURCE_FILE);
    let mut count: u64 = 0;
    let mut records_since_check: u32 = 0;
    // The batcher's sink either streams each flushed batch to the Output
    // thread (back-pressured `send`, bounding inter-stage memory to one
    // batch) or, in materialized mode, splits the batch into the
    // records-only accumulator (the input to the window/region helpers)
    // and the punctuation list. A send error or accumulation error
    // bubbles out through `loop_result`. The consumer finishes only on the
    // hop's End, which the hop's driver sends once this arm returns `Ok`;
    // when the sender drops does not matter to it.
    let mut event_batcher = crate::executor::batch_handoff::EventBatcher::new(
        batch_size,
        |batch: crate::executor::batch_handoff::EventBatch| -> Result<(), PipelineError> {
            if let Some((tx, charge)) = streaming_hop.as_ref() {
                // Route the flushed batch through the slot's charge handle:
                // it `add_bytes` the batch footprint to the arbitrator
                // wrapper, optionally spills the batch on a soft-threshold
                // trip, then sends each event over the bounded channel. The
                // blocking `send` is the back-pressure pivot — a slow writer
                // stalls this producer's fused recv loop and lets the ingest
                // channel fill. A send error means the writer dropped its
                // receiver, so the streaming chain is broken; surface it
                // rather than silently dropping the record.
                return charge.charge_and_route(
                    batch,
                    |events: Vec<crate::executor::stream_event::StreamEvent>| {
                        tx.send(crate::executor::stream_hop::HopMessage::Events(events))
                            .map_err(|_| PipelineError::Internal {
                                op: "executor",
                                node: String::from("fused-transform-stream"),
                                detail: String::from(
                                    "streaming Sink writer task dropped its receiver \
                                 before the fused Transform arm finished",
                                ),
                            })
                    },
                );
            }
            for event in batch.into_events() {
                match event {
                    crate::executor::stream_event::StreamEvent::Record(r, rn) => {
                        output_records.push((r, rn));
                    }
                    crate::executor::stream_event::StreamEvent::Punctuation(p) => {
                        forwarded_puncts.push(p);
                    }
                }
            }
            Ok(())
        },
    );
    let mut abandoned = false;
    let loop_result: Result<(), PipelineError> = (|| {
        loop {
            if ctx.failure_stop.is_stopped() {
                abandoned = true;
                break;
            }
            let item: Option<crate::executor::source_stream::SourceStreamEvent> = match timeout {
                Some(t) => match rx.recv_timeout(t) {
                    Ok(item) => Some(item),
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                        ctx.watermarks
                            .mark_idle(source_name_owned.as_str(), &last_file);
                        continue;
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => None,
                },
                None => rx.recv().ok(),
            };
            // Transform-fused-with-Source: this path consumes the live
            // Source channel directly and drives per-record CXL eval
            // inline. A document-boundary punctuation forwards verbatim onto
            // this stage's output event stream at the position it arrived,
            // so a downstream document-scoped operator observes the same
            // boundaries the non-fused Transform arm preserves. Because it is
            // appended in arrival order, a `DocumentClose` stays after the
            // last record of its own document even when a multi-file Source
            // interleaves several documents through this one fused Transform.
            let (record, rn) = match consume_source_event(ctx, &source_name_arc, item)? {
                ConsumedSourceEvent::Record(record, row_id) => (record, row_id),
                ConsumedSourceEvent::Rejected => {
                    count += 1;
                    records_since_check += 1;
                    if records_since_check >= 1024 {
                        records_since_check = 0;
                        ctx.check_shutdown()?;
                    }
                    continue;
                }
                ConsumedSourceEvent::Punctuation(p) => {
                    // A structural-count close condemns its whole file; mark
                    // it failed before forwarding so the Output arm's
                    // per-file buffer rejects every already-streamed record
                    // of the file at this close.
                    crate::executor::document_dlq::mark_structural_reject_if_present(
                        ctx,
                        &p,
                        &source_name_arc,
                    )?;
                    event_batcher.push_punctuation(p)?;
                    continue;
                }
                ConsumedSourceEvent::Population => continue,
                ConsumedSourceEvent::Ended => break,
                ConsumedSourceEvent::Abandoned => {
                    abandoned = true;
                    break;
                }
            };
            last_file = source_file_arc_of(&record);
            let mut rec = canonicalizer.apply(record);
            if has_record_seed {
                rec.seed_record_vars(ctx.record_var_seed);
            }
            seed_source_vars_for_record(ctx, source_name_owned.as_str(), &rec)?;
            count += 1;
            records_since_check += 1;
            if records_since_check >= 1024 {
                records_since_check = 0;
                ctx.check_shutdown()?;
            }

            if let Some(exp) = expected_input.as_ref() {
                check_input_schema(exp, rec.schema(), name, "transform", &source_name_owned)?;
            }
            // One evaluation context per record, shared by the authored log
            // gates and the transform program. It is built before dispatch
            // because `fire_per_record` runs its gates against the input row,
            // which is only in scope until the program below rewrites it.
            //
            // The document context is cloned rather than borrowed from `rec`
            // so this context borrows locals only — the pass-through arm below
            // moves `rec` into the batcher, which a borrow of it would forbid.
            // Skipped entirely when nothing will read it: a pass-through node
            // in a deployment that configures no observability runs neither a
            // gate nor a program, and the reference-count bumps and source
            // lookup below would be per-record work with no reader.
            let eval_inputs =
                (signals.wants_per_record_context() || evaluator_opt.is_some()).then(|| {
                    let source_file_arc = Arc::clone(&last_file);
                    let rec_source_name_arc = source_name_arc_of(&rec);
                    let source_count = ctx.source_count_by_name(&rec_source_name_arc);
                    let rec_doc_ctx = rec.doc_ctx().clone();
                    (
                        source_file_arc,
                        rec_source_name_arc,
                        rec_doc_ctx,
                        source_count,
                    )
                });
            if let Some((source_file_arc, rec_source_name_arc, rec_doc_ctx, source_count)) =
                eval_inputs.as_ref()
            {
                let eval_ctx = EvalContext {
                    stable: ctx.stable,
                    source_file: source_file_arc,
                    source_row: rn.ordinal(),
                    source_path: source_file_arc,
                    source_count: *source_count,
                    source_batch: ctx.source_batch_arc,
                    ingestion_timestamp: ctx.source_ingestion_timestamp,
                    source_name: rec_source_name_arc,
                    doc_ctx: rec_doc_ctx,
                };
                signals.fire_per_record(&rec, &eval_ctx);
            }

            if let Some(evaluator) = evaluator_opt.as_mut() {
                let (source_file_arc, rec_source_name_arc, rec_doc_ctx, source_count) = eval_inputs
                    .as_ref()
                    .expect("an evaluator always assembles its evaluation context");
                let eval_ctx = EvalContext {
                    stable: ctx.stable,
                    source_file: source_file_arc,
                    source_row: rn.ordinal(),
                    source_path: source_file_arc,
                    source_count: *source_count,
                    source_batch: ctx.source_batch_arc,
                    ingestion_timestamp: ctx.source_ingestion_timestamp,
                    source_name: rec_source_name_arc,
                    doc_ctx: rec_doc_ctx,
                };
                let eval_result = {
                    let _guard = ctx.transform_timer.guard();
                    evaluate_single_transform(&rec, name, evaluator, &eval_ctx, &mut layout)
                };
                match eval_result {
                    Ok(records) => {
                        if records.is_empty() {
                            // No-record outcome (e.g. emit_each on Null source);
                            // still advance the cursor to keep watermarks live.
                            advance_cursor(ctx, &source_name_arc_of(&rec), rn);
                        } else {
                            let mut emitted_any = false;
                            for (modified_record, status) in records {
                                match status {
                                    Ok(()) => {
                                        let advance_source = source_name_arc_of(&modified_record);
                                        event_batcher.push_record(modified_record, rn)?;
                                        advance_cursor(ctx, &advance_source, rn);
                                        emitted_any = true;
                                    }
                                    Err(SkipReason::Filtered) => {
                                        ctx.counters.filtered_count += 1;
                                    }
                                    Err(SkipReason::Duplicate) => {
                                        ctx.counters.distinct_count += 1;
                                    }
                                }
                            }
                            if !emitted_any {
                                advance_cursor(ctx, &source_name_arc_of(&rec), rn);
                            }
                        }
                    }
                    Err((transform_name, eval_err)) => {
                        signals.fire_on_error(&rec);
                        dispatch_transform_eval_error(ctx, rec, rn, transform_name, eval_err)?;
                    }
                }
            } else {
                // Transform has no compiled CXL — passthrough behavior
                // mirrors the buffered arm's absent-payload pass-through.
                let advance_source = source_name_arc_of(&rec);
                event_batcher.push_record(rec, rn)?;
                advance_cursor(ctx, &advance_source, rn);
            }
        }
        Ok(())
    })();
    // A producer delivers every row it emitted before it reports its
    // failure, so the step it streams into meets the rows in data order and
    // fails on the earliest row it cannot take. On a loop error the pending
    // batch is flushed first. The loop's error is earlier in data order than
    // any row that batch carries, so it is the error returned even when the
    // flush fails too. `finish` consumes the batcher, dropping the streaming
    // sender or releasing the borrow of `output_records` for the
    // materialized-path helper calls below. Dropping the sender does not end
    // the consumer's input: only the hop's End does, sent after this arm
    // returns `Ok`.
    if let Err(loop_error) = loop_result {
        if let Err(flush_error) = event_batcher.finish() {
            tracing::warn!(
                node = name,
                error = %flush_error,
                "the Transform could not hand the rows it produced before its failure to \
                 the step it streams into; the run reports the Transform's failure"
            );
        }
        return Err(loop_error);
    }
    if abandoned {
        drop(event_batcher);
        drop(rx);
        ctx.release_source_consumer(source_name_owned.as_str());
        return Ok(());
    }
    event_batcher.finish()?;
    ctx.finalize_source_count(&source_name_arc, count);
    ctx.release_source_consumer(source_name_owned.as_str());
    if timeout.is_some() && ctx.watermarks.is_idle(source_name_owned.as_str()) {
        tracing::debug!(
            target: "clinker::watermark",
            source = %source_name_owned,
            "fused transform consumer ended with all partitions in WatermarkStatus::Idle"
        );
    }

    // Streaming mode already handed every record to the Output thread over
    // the bounded channel; it admits no `node_buffers` slot, so peak
    // inter-stage memory for this stage is one batch rather than the whole
    // output. The window-root / region-tee helpers are skipped because a
    // streaming-eligible Transform roots no node-anchored window and tees
    // to no deferred region (enforced by `certify_streaming_edge`), and
    // `output_records` is empty in this mode anyway.
    if streaming {
        signals.finish();
        return Ok(());
    }

    finalize_node_rooted_windows(ctx, current_dag, node_idx, &output_records)?;
    tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &output_records)?;
    admit_node_buffer(
        ctx,
        current_dag,
        name,
        node_idx,
        output_records,
        forwarded_puncts,
        node_buffer_spill_allowed(current_dag, node_idx),
    )?;
    signals.finish();
    Ok(())
}
