//! `PlanNode::Aggregation` dispatch arm.
//!
//! Holds the hash / streaming GROUP BY executor body lifted out of
//! [`crate::executor::dispatch::dispatch_plan_node`] — strategy selection,
//! per-record ingest, spill triggers, finalize, and the relaxed-CK
//! retraction handoff — together with the time-windowed aggregation
//! helpers it owns: window assignment, per-window add/error handling,
//! finalize, late-record DLQ, and the finalize-time DLQ emitter. The
//! dispatcher's `Aggregation` arm is a single delegating call into
//! [`dispatch_aggregation`].

use clinker_record::owned_storage::{OwnedKey, SharedStorage};
use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use clinker_record::{DocumentId, GroupByKey, Record, Schema, SchemaBuilder, Value};
use cxl::eval::{EvalContext, ProgramEvaluator};
use petgraph::graph::NodeIndex;

use crate::executor::dispatch::{
    ExecutorContext, RetainedAggregatorState, admit_node_buffer, advance_cursor,
    finalize_node_rooted_windows, node_buffer_spill_allowed, project_rows_to_buffer_schema,
    push_dlq, require_single_input_node_buffer_slot, source_file_arc_of, source_name_arc_of,
    stream_linear_producer_emit, tee_emit_to_region_input_buffers,
};
use crate::executor::schema_check::check_input_schema;
use crate::executor::{DlqEntry, DlqFailureStamp, operator_memory_limit, stage_metrics};
use crate::pipeline::memory::walk::{
    OwnedSpillResult, WalkOwnedRegistration, WalkOwnedSpill, register_walk_owned,
};
use clinker_plan::config::{ErrorStrategy, SortField};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode};
use clinker_plan::plan::types::AggregateStrategy;
use clinker_plan::runtime_error::{ConsumerLabel, MemorySurface};

/// Build the on-disk spill schema for an aggregate's group state: the
/// group-by columns ++ `__acc_state` ++ `__meta_tracker`. Mirrors the
/// column layout `HashAggregator::spill` writes, so a spilled table round-
/// trips through the same schema it was serialized against. Shared by every
/// arm that builds an `AggregateStream` (the relaxed-CK and windowed
/// preludes, and the per-document factory).
fn aggregate_spill_schema(compiled: &cxl::plan::CompiledAggregate) -> SharedStorage<Schema> {
    compiled
        .group_by_fields
        .iter()
        .map(|s| OwnedKey::from(s.as_str()))
        .chain([
            OwnedKey::from("__acc_state"),
            OwnedKey::from("__meta_tracker"),
        ])
        .collect::<SchemaBuilder>()
        .build()
}

/// Compiled identity of an `aggregate:` node — its name plus the typed and
/// compiled programs, output schema, strategy, input order and distinct-ness the dispatch
/// arm reads off [`PlanNode::Aggregation`]. Bundling the fields lets
/// [`dispatch_aggregation`] thread one value into both the per-document
/// factory ([`DocAggregatorFactory::from_ctx`]) and the streaming-ingest
/// helper ([`run_streaming_aggregate_ingest`]) instead of re-passing the same
/// list to each.
pub(crate) struct AggregateSpec<'a> {
    pub(crate) name: &'a str,
    pub(crate) typed: &'a Arc<cxl::typecheck::TypedProgram>,
    pub(crate) compiled: &'a Arc<cxl::plan::CompiledAggregate>,
    pub(crate) output_schema: &'a SharedStorage<Schema>,
    pub(crate) strategy: AggregateStrategy,
    /// The order the plan proved for a streaming node's input, over its
    /// `group_by` fields; empty under the hash strategy.
    pub(crate) input_order: &'a [SortField],
    pub(crate) has_distinct: bool,
}

/// Context carrier kept lazy until the node-kind guard has succeeded. Normal
/// dispatch passes the live executor context directly; the feature-gated
/// mismatch matrix uses the inert carrier to prove rejection precedes all
/// aggregate state and buffer access.
pub(crate) enum AggregateDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(feature = "test-utils")]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for AggregateDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real aggregate boundary with an inert context so tests can
    /// prove a wrong node returns before aggregate state is touched.
    #[doc(hidden)]
    pub fn dispatch_aggregation_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_aggregation(AggregateDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// Execute the `Aggregation` arm for `node_idx`: select hash or streaming
/// strategy, ingest the predecessor's records (per-record for hash, sorted
/// for streaming), trip soft/hard spill thresholds inside the RSS budget,
/// finalize, and hand relaxed-CK aggregates to the retraction-mode commit
/// path. Blocking: accumulates group state before emitting any output row.
/// Time-windowed configs route through [`run_time_windowed_aggregate`].
pub(crate) fn dispatch_aggregation<'borrow, 'plan>(
    ctx: impl Into<AggregateDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let PlanNode::Aggregation {
        ref name,
        ref compiled,
        ref typed,
        has_distinct,
        strategy: agg_strategy,
        ref qualified_sort_order,
        ref output_schema,
        ref config,
        ..
    } = *node
    else {
        return Err(crate::executor::invariant::dispatch_mismatch(
            "dispatch_aggregation",
            "aggregation",
            node.kind_name(),
            node.name(),
        ));
    };
    #[cfg(feature = "test-utils")]
    let AggregateDispatchContext::Live(ctx) = ctx.into() else {
        panic!("aggregate dispatcher accessed inert context after accepting an aggregate node")
    };
    #[cfg(not(feature = "test-utils"))]
    let AggregateDispatchContext::Live(ctx) = ctx.into();
    // Whether this aggregate participates in retraction-mode
    // commit is fully determined by the planner-set
    // retraction-strategy flags on `compiled`: `requires_lineage`
    // for all-Reversible bindings, `requires_buffer_mode` for
    // any BufferRequired binding. Strict aggregates have both
    // flags `false` and bypass the retain-finalize-into-state
    // path entirely. Time-windowed aggregates always take the
    // strict path — relaxed-CK retraction over multi-window
    // emissions is not supported (see `apply_retraction_flags`).
    let is_time_windowed = config.time_window.is_some();
    let is_relaxed =
        !is_time_windowed && (compiled.requires_lineage || compiled.requires_buffer_mode);
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Aggregate, name);
    let result: Result<u64, PipelineError> = (|| {
        let input_order = qualified_sort_order.as_deref().unwrap_or_default();
        let spec = AggregateSpec {
            name: name.as_str(),
            typed,
            compiled,
            output_schema,
            strategy: agg_strategy,
            input_order,
            has_distinct,
        };
        // Hash-aggregation dispatch arm.
        //
        // DataFusion PR #9241 / #12086 lesson: any
        // `PipelineError::Internal` raised here (e.g. via
        // `single_predecessor`, or via the wrapper enum's
        // Streaming-not-yet-implemented arm) MUST hard-abort
        // regardless of `error_strategy`. We achieve this
        // structurally by propagating those errors via `?`
        // before reaching the per-record FailFast/Continue
        // match — internal invariants always abort.
        use crate::aggregation::{HashAggError, SortRow as AggSortRow};

        let pred = clinker_plan::plan::execution::single_predecessor(
            current_dag,
            node_idx,
            "aggregation",
            name,
        )?;

        // Streaming-ingest fast path (issue #299): when `pred` is the certified
        // streaming producer for this Aggregate (top-level plan only — a
        // composition body shares the `NodeIndex` space but installs no ingest
        // edges), drive `add_record` off a bounded channel the producer fills
        // rather than pre-draining its whole output from a charged
        // `node_buffers` slot. Strict aggregates only: relaxed-CK and
        // time-windowed shapes were excluded by `certify_streaming_edge`, so
        // this never collides with the retain / multi-window branches below.
        let streaming_ingest_producer: Option<NodeIndex> =
            if ctx.current_body_node_input_refs.is_none()
                && !is_relaxed
                && !is_time_windowed
                && ctx
                    .streaming_aggregate_ingest_edges
                    .get(&pred)
                    .is_some_and(|&agg| agg == node_idx)
            {
                Some(pred)
            } else {
                None
            };

        let agg_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::Sort);

        if let Some(producer_idx) = streaming_ingest_producer {
            let ingest =
                run_streaming_aggregate_ingest(ctx, current_dag, node_idx, producer_idx, &spec)?;
            return finalize_aggregate_emit(ctx, current_dag, node_idx, name, agg_timer, ingest);
        }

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
        // The caller-explicit materialization reservation above covers the full
        // collected vector, including spill-backed reloads.
        let (input, input_puncts): (
            Vec<(Record, crate::executor::stream_event::SourceRowId)>,
            Vec<crate::executor::stream_event::Punctuation>,
        ) = input_buffer.drain_split()?;

        if let Some(expected) = current_dag.graph[node_idx]
            .expected_input_schema_in(current_dag)
            .cloned()
        {
            let upstream_name = current_dag.graph[pred].name().to_string();
            for (record, _) in &input {
                check_input_schema(
                    &expected,
                    record.schema(),
                    name,
                    "aggregation",
                    &upstream_name,
                )?;
            }
        }

        let input_count = input.len() as u64;

        let out_rows: Vec<AggSortRow> = if is_time_windowed {
            // Time-windowed path: per-(window) AggregateStream instances
            // dispatched in `run_time_windowed_aggregate`, each building its own
            // evaluator from the node's typed program (the heavy `TypedProgram`
            // lives behind an Arc, so a per-window evaluator clone is cheap). The
            // strict path below never reaches here, so the spill schema is built
            // only on this windowed branch — never built-then-dropped.
            let spill_schema = aggregate_spill_schema(compiled);
            let mem_limit = operator_memory_limit(&ctx.memory_budget);
            let win_ctx = WindowedAggContext {
                name,
                transform_name: Arc::from(name.as_str()),
                compiled,
                strategy: agg_strategy,
                input_order,
                output_schema: output_schema.clone(),
                spill_schema,
                mem_limit,
                typed: Arc::clone(typed),
                has_distinct,
            };
            run_time_windowed_aggregate(
                ctx,
                current_dag,
                node_idx,
                &win_ctx,
                &input,
                config
                    .time_window
                    .as_ref()
                    .expect("guarded by is_time_windowed"),
                config.allowed_lateness,
            )?
        } else if is_relaxed {
            // Relaxed-CK retraction path: one retained `HashAggregator`
            // spanning the whole input, parked on
            // `relaxed_aggregator_states` so the correlation-commit
            // orchestrator can `retract_row` + `finalize_in_place` against
            // the same instance that produced these rows. The commit model
            // requires every group live across the retract iterations, so
            // per-document flush does not apply here — a document-aware
            // relaxed-CK aggregate keeps its single cross-document table.
            //
            // No reclaim pass or soft-threshold poll may spill that table, while
            // it ingests or while the commit keeps it: the in-place finalize and
            // the commit's retract read only resident groups, so its spill would
            // end the run or lose its groups rather than free memory (#1288). It
            // is built kept for retraction, which makes it rank by 0, and it is
            // not registered in the walk reclaim set.
            //
            // The table is built and its `AggregateConsumer` registered through
            // the per-document factory the untimed arms use: the same evaluator,
            // spill schema, memory limit, spill directory and compression mode,
            // with the consumer registered only once the table exists. (The
            // time-windowed arm still builds its tables inline and registers
            // each consumer before its table exists; see #1403.) Its
            // `ConsumerId` is captured so the wrapper is unregistered the moment
            // the aggregator's state stops being live. Parking transfers
            // ownership of the unregister to `RetainedAggregatorState`, which
            // fires it when the aggregator drops.
            let factory = DocAggregatorFactory::from_ctx(ctx, &spec)?;
            let (mut stream, agg_consumer_id) = factory.make_for_retraction()?;

            // Per-record accumulator updates + spill I/O. The loop
            // threads `&mut ctx` (cursor advance, DLQ routing) per
            // record, so it stays on the dispatch thread rather than
            // crossing into the Rayon pool.
            let mut emitted_rows: Vec<AggSortRow> = Vec::with_capacity(64);
            (|| -> Result<(), PipelineError> {
                for (record, row_num) in &input {
                    let source_file_arc = source_file_arc_of(record);
                    let source_name_arc = source_name_arc_of(record);
                    let eval_ctx = ctx.eval_ctx_for_record(
                        &source_file_arc,
                        &source_name_arc,
                        *row_num,
                        record.doc_ctx(),
                    );
                    let add_result =
                        stream.add_record(record, *row_num, &eval_ctx, &mut emitted_rows);
                    if add_result.is_ok() {
                        advance_cursor(ctx, &source_name_arc, *row_num);
                    }
                    if let Err(e) = add_result {
                        handle_aggregate_add_error(ctx, name, record, *row_num, e)?;
                    }
                }
                Ok(())
            })()?;

            // Finalize into the retained boxed aggregator (rather than
            // consuming it) so the commit phase can drive the same
            // instance. Accumulator finalize errors route to the DLQ under
            // `Continue`; all other engine errors propagate.
            let finalize_ctx = ctx.merged_eval_ctx();
            let mut hash_box = match stream.into_retained_hash() {
                Some(b) => b,
                None => {
                    // Streaming + retraction-mode is rejected at
                    // compile time (E15Y); reaching this branch is
                    // a planner-pass bug.
                    return Err(PipelineError::PlanMismatch {
                        op: "aggregation",
                        node: name.clone(),
                        detail: "retraction-mode aggregate produced a non-Hash \
                             stream — E15Y should have rejected this at compile time"
                            .to_string(),
                    });
                }
            };
            let emits_synthetic = hash_box.emits_synthetic_ck();
            let pre_finalize_len = emitted_rows.len();
            let agg_out = match hash_box.finalize_in_place(&finalize_ctx, &mut emitted_rows) {
                Ok(()) => {
                    if emits_synthetic {
                        ctx.counters.retraction.synthetic_ck_columns_emitted_total +=
                            (emitted_rows.len() - pre_finalize_len) as u64;
                    }
                    ctx.relaxed_aggregator_states.insert(
                        node_idx,
                        RetainedAggregatorState {
                            aggregator: hash_box,
                            consumer_id: agg_consumer_id,
                        },
                    );
                    emitted_rows
                }
                Err(HashAggError::Accumulator {
                    transform,
                    binding,
                    source,
                }) => match ctx.config.error_handling.strategy {
                    ErrorStrategy::FailFast => {
                        return Err(PipelineError::Accumulator {
                            transform,
                            binding,
                            source,
                        });
                    }
                    ErrorStrategy::Continue => {
                        emit_aggregate_finalize_dlq(
                            ctx,
                            name,
                            &input,
                            output_schema,
                            AccumulatorFailure {
                                transform: &transform,
                                binding: &binding,
                                source: &source,
                            },
                            DlqFailureStamp::now(),
                        )?;
                        Vec::new()
                    }
                },
                Err(other) => return Err(other.into()),
            };
            // A relaxed aggregate that finalized successfully parked its
            // boxed aggregator on `relaxed_aggregator_states` (the key is
            // present): that state stays live across the commit phase's
            // retract + re-finalize iterations, so its wrapper must stay
            // registered — `RetainedAggregatorState` owns the unregister and
            // fires it when the aggregator drops. A finalize that failed and
            // routed to the DLQ dropped its aggregator without parking it, so
            // the key is absent and the wrapper is unregistered here.
            if !ctx.relaxed_aggregator_states.contains_key(&node_idx) {
                ctx.memory_budget.unregister_consumer(agg_consumer_id);
            }
            agg_out
        } else {
            // Strict path with per-document group flush — the dominant arm.
            // Builds nothing in the prelude: each document's table derives its
            // own evaluator + spill schema through the `ctx`-free factory, so a
            // strict run allocates no throwaway evaluator or spill schema here.
            let factory = DocAggregatorFactory::from_ctx(ctx, &spec)?;
            run_strict_aggregate_per_document(
                ctx,
                factory,
                name,
                output_schema,
                &input,
                &input_puncts,
            )?
        };

        finalize_aggregate_emit(
            ctx,
            current_dag,
            node_idx,
            name,
            agg_timer,
            AggregateEmit {
                input_count,
                out_rows,
                input_puncts,
            },
        )
    })();
    match (&result, is_relaxed) {
        (Ok(records_out), true) => {
            if let Some(signal) = op_signal {
                ctx.operator_signal_carry
                    .park(signal.into_carry(*records_out));
            }
        }
        _ => ctx.finish_operator_signal(op_signal, &result),
    }
    result.map(|_| ())
}

/// Emit a strict aggregate's finalized rows: record the stage timer, then
/// route `out_rows` to the deferred-region slot, the streaming-Output
/// handoff, or a charged `node_buffers` slot, forwarding `input_puncts` at
/// the output tail. Shared by the materialized ingest path and the
/// streaming-ingest path ([`run_streaming_aggregate_ingest`]) — both
/// produce the same finalized `out_rows`, so the emit half is identical.
fn finalize_aggregate_emit(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
    agg_timer: stage_metrics::StageTimer,
    emit: AggregateEmit,
) -> Result<u64, PipelineError> {
    let AggregateEmit {
        input_count,
        out_rows,
        input_puncts,
    } = emit;
    let records_out = out_rows.len() as u64;
    ctx.collector
        .record(agg_timer.finish(input_count, records_out));
    if let Some(region) = current_dag.deferred_region_at_producer(node_idx) {
        // Deferred-region producer. Project emits to the region's
        // buffer schema (the planner already pruned this to the
        // minimum columns the deferred operators reach via
        // `Expr::support_into` plus every windowed-Transform
        // member's `arena_fields`). Park narrow rows in
        // `node_buffers[node_idx]` and build any node-rooted
        // window runtimes against the same narrow projection so
        // a windowed-Transform member finds its slot populated
        // when the commit-time deferred dispatcher walks it —
        // the forward pass produces these emits exactly once and
        // every downstream member runs on the commit pass, so
        // pre-building here matches the strict path's window
        // lifecycle (forward-pass build, downstream consumption)
        // without an extra commit-time materialization for the
        // no-retraction case. Retraction iterations overwrite
        // the slot in `recompute_aggregates::emit_post_recompute`.
        // `out_rows` already carries each closing document's groups
        // flushed at its `DocumentClose` boundary (the ingest arm
        // split them per document); the inbound punctuations forward
        // unchanged at the output buffer tail (Preserving), trailing
        // the document's flushed rows.
        let buffer_schema = region.buffer_schema.clone();
        let projected = project_rows_to_buffer_schema(out_rows, &buffer_schema);
        finalize_node_rooted_windows(ctx, current_dag, node_idx, &projected)?;
        tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &projected)?;
        admit_node_buffer(
            ctx,
            current_dag,
            name,
            node_idx,
            projected,
            input_puncts,
            node_buffer_spill_allowed(current_dag, node_idx),
        )?;
    } else {
        // Streaming-Output handoff: a streaming-strategy
        // aggregate (the planner certified pre-sorted input)
        // whose sole downstream is a streaming-eligible Output
        // installed its sender under our `node_idx`. The finalized
        // group rows are already collected into `out_rows`, so
        // this does not shrink the aggregate's own working set;
        // what it saves is the second copy — hand `out_rows`
        // straight to the writer thread over the bounded channel
        // rather than admitting a charged `node_buffers` slot the
        // Output would re-drain, and overlap the writer with the
        // next topo node. Retraction-mode and time-windowed
        // aggregates take other branches above and never reach
        // this streaming handoff; the eligibility predicate
        // certified this aggregate roots no window and is not a
        // deferred-region producer, so the helper calls below are
        // correctly skipped. The writer closes its output only on the
        // hop's End, which the walk sends once this arm returns `Ok`.
        if let Some((sender, charge)) = ctx.take_streaming_hop(current_dag, node_idx, name)? {
            let batch_size = ctx.batch_size;
            stream_linear_producer_emit(
                &sender,
                batch_size,
                name,
                out_rows,
                input_puncts,
                &charge,
            )?;
            return Ok(records_out);
        }

        // Materialize node-rooted window runtimes for any IndexSpec
        // rooted at this aggregate. The aggregate emits columns the
        // source arena cannot project (e.g. `total = sum(amount)`,
        // `$ck.aggregate.<name>`); a downstream window's IndexSpec
        // pins its `arena_fields` against the aggregate's
        // `output_schema`, so the arena materializes from
        // `out_rows` here, not from the source stream.
        finalize_node_rooted_windows(ctx, current_dag, node_idx, &out_rows)?;
        tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &out_rows)?;
        admit_node_buffer(
            ctx,
            current_dag,
            name,
            node_idx,
            out_rows,
            input_puncts,
            node_buffer_spill_allowed(current_dag, node_idx),
        )?;
    }

    Ok(records_out)
}

/// `ctx`-free factory for one document's [`crate::aggregation::AggregateStream`].
///
/// A document-aware source feeds an Aggregate one document per source
/// file, each carrying its own [`DocumentId`] and a `DocumentClose`
/// boundary at its tail. Per-document aggregation builds a fresh group
/// table for each document and flushes it at the document's close, so a
/// multi-document run produces one set of grouped rows per document rather
/// than a single cross-document aggregate.
///
/// This factory captures everything [`crate::aggregation::AggregateStream::for_node`]
/// needs without borrowing the [`ExecutorContext`], so it works on both
/// the dispatch thread (materialized path) and the streaming-ingest scoped
/// thread, which holds no `&mut ExecutorContext`. Each built table
/// registers its own [`crate::aggregation::AggregateConsumer`] with the
/// shared arbitrator, so the open document's group bytes count toward the
/// run's RSS accounting and the existing per-aggregator spill triggers
/// fire normally.
///
/// The relaxed-key arm builds its one cross-document table through the
/// same factory ([`Self::make_for_retraction`]), so the untimed arms build
/// and register their hash tables one way. The time-windowed arm does not
/// yet: `WindowedAggContext::make_stream` builds its table inline and
/// registers the consumer before the table exists (#1403).
pub(crate) struct DocAggregatorFactory {
    strategy: AggregateStrategy,
    input_order: Vec<SortField>,
    compiled: Arc<cxl::plan::CompiledAggregate>,
    typed: Arc<cxl::typecheck::TypedProgram>,
    has_distinct: bool,
    max_expansion: u64,
    output_schema: SharedStorage<Schema>,
    spill_schema: SharedStorage<Schema>,
    mem_limit: usize,
    spill_dir: Arc<std::path::Path>,
    spill_compress: bool,
    transform_name: Arc<str>,
    arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
    /// A no-group-by fold owes one defaulted row per closing document even
    /// when that document contributed zero records; a grouped fold owes
    /// nothing for an empty document. Derived once here so the flush
    /// lifecycle never re-walks `compiled.group_by_fields`.
    is_global_fold: bool,
}

impl DocAggregatorFactory {
    /// Snapshot the build inputs out of `ctx` for an aggregate node.
    /// Resolves the spill schema, memory limit, and spill-compression mode
    /// from `ctx` itself — the same derivations the single-stream paths run
    /// inline. The typed `aggregate:` program and its distinct-ness are read
    /// off the `PlanNode::Aggregation` by the caller and passed in here; an
    /// aggregate's fan-out ceiling is always [`cxl::eval::DEFAULT_MAX_EXPANSION`].
    fn from_ctx(
        ctx: &ExecutorContext<'_>,
        spec: &AggregateSpec<'_>,
    ) -> Result<Self, PipelineError> {
        // The compression mode resolves against the output-schema width and
        // batch size so a spilled table's on-disk format matches what
        // `--explain` reports.
        let spill_compress = ctx
            .spill_compress
            .resolve_for_schema(spec.output_schema.column_count(), ctx.batch_size as u64);
        Ok(Self::new(
            spec,
            Arc::clone(&ctx.memory_budget),
            Arc::clone(&ctx.spill_root_path),
            spill_compress,
        ))
    }

    /// Snapshot the build inputs for an aggregate node whose tables are
    /// charged to `arbitrator`'s run, spill under `spill_dir` and compress
    /// their spill files as `spill_compress` resolved. Each table's memory
    /// limit is the run's limit now.
    pub(crate) fn new(
        spec: &AggregateSpec<'_>,
        arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
        spill_dir: Arc<std::path::Path>,
        spill_compress: bool,
    ) -> Self {
        Self {
            strategy: spec.strategy,
            input_order: spec.input_order.to_vec(),
            compiled: Arc::clone(spec.compiled),
            typed: Arc::clone(spec.typed),
            has_distinct: spec.has_distinct,
            max_expansion: cxl::eval::DEFAULT_MAX_EXPANSION,
            output_schema: spec.output_schema.clone(),
            spill_schema: aggregate_spill_schema(spec.compiled),
            mem_limit: operator_memory_limit(&arbitrator),
            spill_dir,
            spill_compress,
            transform_name: Arc::from(spec.name),
            arbitrator,
            is_global_fold: spec.compiled.group_by_fields.is_empty(),
        }
    }

    /// Build a fresh stream + register its arbitrator consumer. Building a
    /// new `ProgramEvaluator` per document is cheap: the heavy CXL
    /// pipeline lives behind `Arc<TypedProgram>`.
    pub(crate) fn make(
        &self,
    ) -> Result<
        (
            crate::aggregation::AggregateStream,
            crate::pipeline::memory::ConsumerId,
        ),
        PipelineError,
    > {
        let evaluator = ProgramEvaluator::with_max_expansion(
            Arc::clone(&self.typed),
            self.has_distinct,
            self.max_expansion,
        );
        let handle = crate::pipeline::memory::ConsumerHandle::new();
        // Build the stream before registering the arbitrator consumer.
        // `AggregateStream::for_node` is fallible, so registering first would
        // strand the consumer id in the arbitrator's registry on an early `?`:
        // the registry holds an independent `Arc` keyed by the id, so a stream
        // that failed to construct (and so never entered `RegisteredTables`'
        // map) leaves nothing that can release it. Registering only after a
        // live table exists keeps the invariant that every registered consumer
        // accounts for a real table.
        let stream = crate::aggregation::AggregateStream::for_node(
            self.strategy,
            &self.input_order,
            crate::aggregation::AggregatorConfig {
                compiled: Arc::clone(&self.compiled),
                evaluator,
                output_schema: self.output_schema.clone(),
                spill_schema: self.spill_schema.clone(),
                memory_budget: self.mem_limit,
                // Share the factory's `Arc<Path>` / `Arc<str>` across every
                // per-document table so `make()` only bumps refcounts instead
                // of allocating per document.
                spill_dir: Some(Arc::clone(&self.spill_dir)),
                spill_compress: self.spill_compress,
                transform_name: Arc::clone(&self.transform_name),
                consumer_handle: Arc::clone(&handle),
                arbitrator: Arc::clone(&self.arbitrator),
            },
        )?;
        let consumer_id = self.arbitrator.register_node_consumer(
            Arc::new(crate::aggregation::AggregateConsumer::new(Arc::clone(
                &handle,
            ))),
            handle,
            ConsumerLabel {
                node: self.transform_name.to_string(),
                surface: MemorySurface::GroupState,
            },
        )?;
        Ok((stream, consumer_id))
    }

    /// Build the relaxed-key arm's one table, which spans every document
    /// and which the correlation commit keeps to retract rows from and
    /// finalize again in place, and register its arbitrator consumer as
    /// [`Self::make`] does.
    ///
    /// The table is marked kept for retraction from its first record on, so
    /// it ranks by 0 and no reclaim pass or soft-threshold poll elects it: a
    /// spill of it cannot be finalized in place or retracted from, so it
    /// would end the run or lose the Aggregate's groups at the commit
    /// rather than free memory (#1288). It is not registered in the walk
    /// reclaim set. Its own spill triggers still fire.
    pub(crate) fn make_for_retraction(
        &self,
    ) -> Result<
        (
            crate::aggregation::AggregateStream,
            crate::pipeline::memory::ConsumerId,
        ),
        PipelineError,
    > {
        let (mut stream, consumer_id) = self.make()?;
        stream.keep_for_retraction();
        Ok((stream, consumer_id))
    }
}

/// Per-document group tables keyed by document id, with a teardown that
/// unregisters any table still present from the shared arbitrator, plus the
/// per-document flush lifecycle (close flush, empty-global-fold sentinel,
/// end-of-input drain) the materialized and streaming arms share.
///
/// Each built [`crate::aggregation::AggregateStream`] registers an
/// [`crate::aggregation::AggregateConsumer`] keyed by a [`ConsumerId`]; the
/// arbitrator's registry holds an independent `Arc`, so dropping the stream
/// alone leaves its consumer charged against `sum_consumer_usage`. The
/// per-document flush methods `remove` and finalize each table, then
/// unregister it explicitly — but an `add_record` `FailFast` error, a
/// non-`Accumulator` finalize error, or a `factory.make()` failure can exit
/// the routine with tables still live. This guard's `Drop` unregisters
/// every still-present consumer on *every* exit, so an early `?` cannot
/// strand a consumer in the registry. A normal completion `remove`s every
/// key as it flushes, so the guard drops an empty map and is a no-op; a
/// `remove`d-and-flushed table is gone from the map before drop, so no
/// consumer is unregistered twice.
///
/// The `flushed` dedup set lives here rather than in either arm so neither
/// re-implements it: a duplicate `DocumentClose` for an id that already
/// flushed must not synthesize a second global-fold row.
///
/// The materialized arm keeps its tables in a walk-owned cell
/// ([`WalkGroupTables`]), so a reclaim pass on the walk can spill them. The
/// streaming-ingest worker owns its tables by value on its own thread
/// (they must stay `Send`): no pass can reach them until they are lent to
/// the walk, so a pass that elects one skips it.
pub(crate) struct RegisteredTables {
    tables: HashMap<
        DocumentId,
        (
            crate::aggregation::AggregateStream,
            crate::pipeline::memory::ConsumerId,
        ),
    >,
    flushed: std::collections::HashSet<DocumentId>,
    arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
}

impl RegisteredTables {
    fn new(arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>) -> Self {
        Self {
            tables: HashMap::new(),
            flushed: std::collections::HashSet::new(),
            arbitrator,
        }
    }

    /// Borrow the table for `key`, building (and registering) a fresh one
    /// via `factory` when none exists yet. The freshly built consumer is
    /// tracked by the guard the moment it lands in the map, so a later early
    /// return unregisters it.
    fn entry_or_make(
        &mut self,
        key: DocumentId,
        factory: &DocAggregatorFactory,
    ) -> Result<&mut crate::aggregation::AggregateStream, PipelineError> {
        let entry = match self.tables.entry(key) {
            std::collections::hash_map::Entry::Occupied(o) => o.into_mut(),
            std::collections::hash_map::Entry::Vacant(v) => v.insert(factory.make()?),
        };
        Ok(&mut entry.0)
    }

    /// Whether no document has flushed yet. Both arms gate their
    /// empty-global-fold sentinel force-open on this so a run whose closes
    /// already paid the global fold's defaulted-row debt is not handed a
    /// second phantom row at end-of-input.
    fn flushed_is_empty(&self) -> bool {
        self.flushed.is_empty()
    }

    /// Flush the bucket for one closing document at its `DocumentClose`
    /// boundary, routing the finalize outcome through `route` — the
    /// materialized arm to the DLQ via [`route_document_flush_result`], the
    /// streaming arm into the failures it hands the walk. A duplicate close, or a grouped fold's
    /// empty document (which owes no row), does nothing; a global fold owes
    /// one defaulted row per closing document even with zero records, so an
    /// absent bucket is built fresh before finalizing in that case. The
    /// `factory.make()` failure for that fresh bucket is a hard
    /// `PipelineError` in both arms and propagates via `?`.
    fn flush_closing_document(
        &mut self,
        doc_id: DocumentId,
        factory: &DocAggregatorFactory,
        finalize_ctx: &EvalContext,
        out: &mut Vec<crate::aggregation::SortRow>,
        route: impl FnOnce(Result<(), crate::aggregation::HashAggError>) -> Result<(), PipelineError>,
    ) -> Result<(), PipelineError> {
        match self.take_closing_document(doc_id, factory)? {
            Some(bucket) => route(finalize_bucket(bucket, finalize_ctx, &self.arbitrator, out)),
            None => Ok(()),
        }
    }

    /// Remove the bucket a closing document `doc_id` flushes, for the caller
    /// to finalize: its own table, or for a global fold with no table yet a
    /// fresh one, which owes the fold's defaulted row. `None` for a
    /// duplicate close or a grouped fold's empty document.
    ///
    /// # Errors
    ///
    /// A failed build of the fresh global-fold table.
    fn take_closing_document(
        &mut self,
        doc_id: DocumentId,
        factory: &DocAggregatorFactory,
    ) -> Result<Option<ChargedAggregateStream>, PipelineError> {
        if !self.flushed.insert(doc_id) {
            return Ok(None);
        }
        Ok(match self.tables.remove(&doc_id) {
            Some(bucket) => Some(bucket),
            None if factory.is_global_fold => Some(factory.make()?),
            None => None,
        })
    }

    /// Force a fresh global-fold sentinel bucket open so an otherwise-empty
    /// run still emits the fold's single defaulted row. Idempotent — a
    /// sentinel already open is left as-is.
    fn force_open_global_fold_sentinel(
        &mut self,
        factory: &DocAggregatorFactory,
    ) -> Result<(), PipelineError> {
        self.entry_or_make(DocumentId::SYNTHETIC, factory)?;
        Ok(())
    }

    /// Finalize every surviving bucket in ascending [`DocumentId`] order
    /// (the sentinel for no-document / unreconciled records, plus any
    /// document whose close never arrived), routing each finalize `Result`
    /// through `route` so the materialized arm sends `Accumulator` failures
    /// to the DLQ while the streaming arm holds them for the walk to send.
    /// Deterministic order keeps emit ordering stable across runs; the
    /// dominant no-/single-document run leaves at most one bucket here, so
    /// the sort is skipped in that case.
    fn drain_remaining(
        &mut self,
        finalize_ctx: &EvalContext,
        out: &mut Vec<crate::aggregation::SortRow>,
        mut route: impl FnMut(Result<(), crate::aggregation::HashAggError>) -> Result<(), PipelineError>,
    ) -> Result<(), PipelineError> {
        for key in self.remaining_keys() {
            let bucket = self.tables.remove(&key).expect("key from this map");
            route(finalize_bucket(bucket, finalize_ctx, &self.arbitrator, out))?;
        }
        Ok(())
    }

    /// The keys of every surviving bucket in ascending [`DocumentId`] order,
    /// the order they flush in at end of input.
    fn remaining_keys(&self) -> Vec<DocumentId> {
        let mut keys: Vec<DocumentId> = self.tables.keys().copied().collect();
        if keys.len() > 1 {
            keys.sort_unstable();
        }
        keys
    }

    /// Open the sentinel bucket a global fold over an `empty_input` run that
    /// flushed no document still owes its defaulted row to.
    ///
    /// # Errors
    ///
    /// A failed build of the sentinel.
    fn open_owed_sentinel(
        &mut self,
        empty_input: bool,
        factory: &DocAggregatorFactory,
    ) -> Result<(), PipelineError> {
        if empty_input && self.flushed_is_empty() && factory.is_global_fold {
            self.force_open_global_fold_sentinel(factory)?;
        }
        Ok(())
    }

    /// End-of-input tail: a global fold over an `empty_input` run that
    /// flushed no document still owes its single defaulted row, so force the
    /// sentinel open first; then drain every surviving bucket. The
    /// `flushed_is_empty` guard keeps a run whose closes already each paid
    /// the global fold's row from gaining a phantom row here, and the
    /// `is_global_fold` guard makes an empty grouped run a no-op (a fresh
    /// grouped sentinel would finalize to zero rows anyway, so skipping it is
    /// identical output).
    fn drain_with_empty_sentinel(
        &mut self,
        empty_input: bool,
        factory: &DocAggregatorFactory,
        finalize_ctx: &EvalContext,
        out: &mut Vec<crate::aggregation::SortRow>,
        route: impl FnMut(Result<(), crate::aggregation::HashAggError>) -> Result<(), PipelineError>,
    ) -> Result<(), PipelineError> {
        self.open_owed_sentinel(empty_input, factory)?;
        self.drain_remaining(finalize_ctx, out, route)
    }
}

impl Drop for RegisteredTables {
    fn drop(&mut self) {
        for (_, (_, consumer_id)) in self.tables.drain() {
            self.arbitrator.unregister_consumer(consumer_id);
        }
    }
}

/// One Aggregate arm's stream, which holds its group table, and the consumer
/// that table is charged to.
pub(crate) type ChargedAggregateStream = (
    crate::aggregation::AggregateStream,
    crate::pipeline::memory::ConsumerId,
);

/// What a walk arm's table built by an add hands its registration: the
/// table's consumer and the handle that charges it, `None` for a table that
/// holds no group table (a streaming-strategy one).
type BuiltTable = (
    crate::pipeline::memory::ConsumerId,
    Option<Arc<crate::pipeline::memory::ConsumerHandle>>,
);

/// Group tables keyed by what they aggregate over: a document, a window or
/// a group's session.
pub(crate) trait KeyedGroupTables {
    /// The key one table answers to.
    type Key: Eq + std::hash::Hash + Clone;

    /// The tables, by key.
    fn tables(&self) -> &HashMap<Self::Key, ChargedAggregateStream>;

    /// The tables, by key, to add to or take from.
    fn tables_mut(&mut self) -> &mut HashMap<Self::Key, ChargedAggregateStream>;
}

/// Spill the table among `tables` that consumer `id` charges, for the pass
/// that elected `id`: wrote when it had groups resident, nothing to write
/// when it holds them all on disk, not held when no table here is `id`'s.
/// The table records the run under its node; never reserves.
fn spill_elected_table<K>(
    tables: &mut HashMap<K, ChargedAggregateStream>,
    id: crate::pipeline::memory::ConsumerId,
) -> Result<OwnedSpillResult, PipelineError> {
    let Some((stream, _)) = tables.values_mut().find(|(_, consumer)| *consumer == id) else {
        return Ok(OwnedSpillResult::NotHeld);
    };
    Ok(if stream.spill_resident()? {
        OwnedSpillResult::Wrote
    } else {
        OwnedSpillResult::NothingToWrite
    })
}

impl WalkOwnedSpill for RegisteredTables {
    /// A pass that elects one of these tables' consumers spills that
    /// table's resident groups, the way the table's own triggers do.
    fn spill_owned(
        &mut self,
        id: crate::pipeline::memory::ConsumerId,
        _arbitrator: &crate::pipeline::memory::MemoryArbitrator,
    ) -> Result<OwnedSpillResult, PipelineError> {
        spill_elected_table(&mut self.tables, id)
    }
}

impl KeyedGroupTables for RegisteredTables {
    type Key = DocumentId;

    fn tables(&self) -> &HashMap<DocumentId, ChargedAggregateStream> {
        &self.tables
    }

    fn tables_mut(&mut self) -> &mut HashMap<DocumentId, ChargedAggregateStream> {
        &mut self.tables
    }
}

/// A time-windowed Aggregate's tables: one per window (tumbling, hopping) or
/// per group's session, keyed by `K`. Every table finalizes at end of input.
///
/// Like [`RegisteredTables`], it is the arm's guard: a table still here when
/// it drops (an error exit before the finalize took it) has its consumer
/// unregistered, so an error cannot strand a charged consumer in the
/// arbitrator's registry that every later pass would elect and find out of
/// the walk's reach.
pub(crate) struct WindowTables<K> {
    tables: HashMap<K, ChargedAggregateStream>,
    arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
}

impl<K> Drop for WindowTables<K> {
    fn drop(&mut self) {
        for (_, (_, consumer_id)) in self.tables.drain() {
            self.arbitrator.unregister_consumer(consumer_id);
        }
    }
}

impl<K: 'static> WalkOwnedSpill for WindowTables<K> {
    /// A pass that elects one window's or session's consumer spills that
    /// table's resident groups, the way the table's own triggers do.
    fn spill_owned(
        &mut self,
        id: crate::pipeline::memory::ConsumerId,
        _arbitrator: &crate::pipeline::memory::MemoryArbitrator,
    ) -> Result<OwnedSpillResult, PipelineError> {
        spill_elected_table(&mut self.tables, id)
    }
}

impl<K: Eq + std::hash::Hash + Clone> KeyedGroupTables for WindowTables<K> {
    type Key = K;

    fn tables(&self) -> &HashMap<K, ChargedAggregateStream> {
        &self.tables
    }

    fn tables_mut(&mut self) -> &mut HashMap<K, ChargedAggregateStream> {
        &mut self.tables
    }
}

/// A walk arm's group tables in one walk-owned cell, each table that holds
/// a hash table registered in the walk reclaim set under its own consumer.
///
/// A reclaim pass that another consumer's request starts spills an elected
/// table whenever the arm is between two of its own operations on the cell,
/// which is all the time but one build-and-add of a record and one take of a
/// table. The build-and-add evaluates the record and folds it into its group
/// with the cell borrowed. Nothing in that evaluation or fold makes a
/// checked charge, so no pass can start while the cell is borrowed; a change
/// that moves group growth onto a checked charge must first split the
/// record's evaluation from its fold, so the cell is not borrowed across
/// the charge. The cell is never borrowed across a cursor advance,
/// dead-letter routing, a table's finalize or the routing of its result, so
/// none of those can find it busy. A table taken out of
/// the cell for its finalize leaves the walk reclaim set with it.
///
/// Holds an `Rc`, so it is `!Send`: it lives on the walk. Its registrations
/// drop with it on every exit, `?` and unwind included, and the tables still
/// in the cell drop as the arm's tables would on that exit.
pub(crate) struct WalkGroupTables<T> {
    /// One registration per table in the cell that holds a hash table, under
    /// that table's consumer.
    registrations: HashMap<crate::pipeline::memory::ConsumerId, WalkOwnedRegistration>,
    cell: Rc<RefCell<T>>,
    arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
}

impl<T: KeyedGroupTables> WalkGroupTables<T> {
    fn new(arbitrator: &Arc<crate::pipeline::memory::MemoryArbitrator>, tables: T) -> Self {
        Self {
            registrations: HashMap::new(),
            cell: Rc::new(RefCell::new(tables)),
            arbitrator: Arc::clone(arbitrator),
        }
    }

    /// Add `record` to the table under `key`, building that table through
    /// `make` first when there is none, under one borrow of the cell. Returns
    /// the add's own result and, for a table built now, what its
    /// registration needs.
    ///
    /// Blocks only on a spill the table's own triggers start inside the add.
    /// Neither `make` (it registers the table's consumer) nor the add starts
    /// a reclaim pass.
    ///
    /// # Errors
    ///
    /// `make`'s error, with nothing built.
    fn add_with(
        &self,
        key: T::Key,
        make: impl FnOnce() -> Result<ChargedAggregateStream, PipelineError>,
        record: &Record,
        row_num: crate::executor::stream_event::SourceRowId,
        eval_ctx: &EvalContext,
        out: &mut Vec<crate::aggregation::SortRow>,
    ) -> Result<
        (
            Result<(), crate::aggregation::HashAggError>,
            Option<BuiltTable>,
        ),
        PipelineError,
    > {
        let mut cell = self.cell.borrow_mut();
        let mut built = None;
        let (stream, _) = match cell.tables_mut().entry(key) {
            std::collections::hash_map::Entry::Occupied(o) => o.into_mut(),
            std::collections::hash_map::Entry::Vacant(v) => {
                let table = make()?;
                built = Some((table.1, table.0.consumer_handle().cloned()));
                v.insert(table)
            }
        };
        let result = stream.add_record(record, row_num, eval_ctx, out);
        Ok((result, built))
    }

    /// Take the table under `key` out of the cell for its finalize, under
    /// one short borrow; `None` when there is none.
    pub(crate) fn take(&mut self, key: &T::Key) -> Option<ChargedAggregateStream> {
        let table = self.cell.borrow_mut().tables_mut().remove(key)?;
        Some(self.withdraw(table))
    }

    /// The keys of the tables in the cell, in no particular order.
    pub(crate) fn keys(&self) -> Vec<T::Key> {
        self.cell.borrow().tables().keys().cloned().collect()
    }

    /// A table leaving the cell leaves the walk reclaim set with it, and
    /// ranks by 0 from here on: it is being finalized, and no pass can reach
    /// it.
    fn withdraw(&mut self, mut table: ChargedAggregateStream) -> ChargedAggregateStream {
        self.registrations.remove(&table.1);
        table.0.begin_finalize();
        table
    }

    /// Read the table under `key` in place.
    #[cfg(test)]
    pub(crate) fn inspect<R>(
        &self,
        key: &T::Key,
        read: impl FnOnce(&crate::aggregation::AggregateStream) -> R,
    ) -> Option<R> {
        self.cell
            .borrow()
            .tables()
            .get(key)
            .map(|(stream, _)| read(stream))
    }
}

impl<T: KeyedGroupTables + WalkOwnedSpill + 'static> WalkGroupTables<T> {
    /// Make the table just built reachable by every reclaim pass on the walk,
    /// under its consumer, until it leaves the cell. A table with no handle
    /// holds no group table and is not registered.
    ///
    /// # Errors
    ///
    /// As [`register_walk_owned`].
    fn enroll(&mut self, built: BuiltTable) -> Result<(), PipelineError> {
        let (id, Some(handle)) = built else {
            return Ok(());
        };
        let registration = register_walk_owned(&self.arbitrator, id, &handle, &self.cell)?;
        self.registrations.insert(id, registration);
        Ok(())
    }
}

impl WalkGroupTables<RegisteredTables> {
    /// The strict per-document arm's tables, empty, for the run whose
    /// arbitrator is `arbitrator`.
    pub(crate) fn for_documents(
        arbitrator: &Arc<crate::pipeline::memory::MemoryArbitrator>,
    ) -> Self {
        Self::new(arbitrator, RegisteredTables::new(Arc::clone(arbitrator)))
    }

    /// Add `record` to the table of flush key `key`, building and
    /// registering that table through `factory` when it is the key's first
    /// record. Returns the add's own result for the caller to route.
    ///
    /// # Errors
    ///
    /// A failed build or registration.
    pub(crate) fn add_document_record(
        &mut self,
        key: DocumentId,
        factory: &DocAggregatorFactory,
        record: &Record,
        row_num: crate::executor::stream_event::SourceRowId,
        eval_ctx: &EvalContext,
        out: &mut Vec<crate::aggregation::SortRow>,
    ) -> Result<Result<(), crate::aggregation::HashAggError>, PipelineError> {
        let (result, built) =
            self.add_with(key, || factory.make(), record, row_num, eval_ctx, out)?;
        if let Some(built) = built {
            self.enroll(built)?;
        }
        Ok(result)
    }

    /// Take the table a closing document `doc_id` flushes out of the cell,
    /// as [`RegisteredTables::take_closing_document`] chooses it.
    ///
    /// # Errors
    ///
    /// As [`RegisteredTables::take_closing_document`].
    pub(crate) fn take_closing_document(
        &mut self,
        doc_id: DocumentId,
        factory: &DocAggregatorFactory,
    ) -> Result<Option<ChargedAggregateStream>, PipelineError> {
        let table = self
            .cell
            .borrow_mut()
            .take_closing_document(doc_id, factory)?;
        Ok(table.map(|table| self.withdraw(table)))
    }

    /// The keys of every table left at the end of input, in the order they
    /// flush, after opening the sentinel a global fold over empty input
    /// owes.
    ///
    /// # Errors
    ///
    /// A failed build of that sentinel.
    pub(crate) fn remaining_keys(
        &mut self,
        empty_input: bool,
        factory: &DocAggregatorFactory,
    ) -> Result<Vec<DocumentId>, PipelineError> {
        let mut tables = self.cell.borrow_mut();
        tables.open_owed_sentinel(empty_input, factory)?;
        Ok(tables.remaining_keys())
    }
}

impl<K: Eq + std::hash::Hash + Clone + 'static> WalkGroupTables<WindowTables<K>> {
    /// A time-windowed arm's tables, empty, for the run whose arbitrator is
    /// `arbitrator`.
    pub(crate) fn for_windows(arbitrator: &Arc<crate::pipeline::memory::MemoryArbitrator>) -> Self {
        Self::new(
            arbitrator,
            WindowTables {
                tables: HashMap::new(),
                arbitrator: Arc::clone(arbitrator),
            },
        )
    }

    /// Add `record` to the table of window or session `key`, building and
    /// registering that table through `make` when it is the key's first
    /// record. Returns the add's own result for the caller to route.
    ///
    /// # Errors
    ///
    /// A failed build or registration.
    pub(crate) fn add_window_record(
        &mut self,
        key: K,
        make: impl FnOnce() -> Result<ChargedAggregateStream, PipelineError>,
        record: &Record,
        row_num: crate::executor::stream_event::SourceRowId,
        eval_ctx: &EvalContext,
        out: &mut Vec<crate::aggregation::SortRow>,
    ) -> Result<Result<(), crate::aggregation::HashAggError>, PipelineError> {
        let (result, built) = self.add_with(key, make, record, row_num, eval_ctx, out)?;
        if let Some(built) = built {
            self.enroll(built)?;
        }
        Ok(result)
    }
}

/// The error for a table listed for its finalize that is no longer in its
/// arm's cell: the arm took it twice.
fn missing_group_table(name: &str) -> PipelineError {
    PipelineError::Internal {
        op: "aggregation",
        node: name.to_string(),
        detail: "a group table listed for its finalize left before it".to_string(),
    }
}

/// Drive a strict (non-relaxed, non-time-windowed) Aggregate with
/// per-document group flush over a fully-drained input batch.
///
/// `drain_split` separated the predecessor's records from its boundaries,
/// so the closing-document set is read once from `input_puncts`, then each
/// record routes to a live group table keyed by a *flush key*: its own doc
/// id when that document's close was forwarded, or a shared sentinel
/// otherwise. On `DocumentClose(D)` the table for D finalizes, emits, and
/// drops; the sentinel table (every unreconciled / no-document record)
/// flushes at end-of-input. Keying by flush key — rather than tracking a
/// running document — is robust to arbitrary record interleaving (an
/// upstream Merge in `interleave` mode): a closing document's groups stay
/// isolated even when another document's records arrive between them, and
/// unreconciled documents fold together exactly as a no-document run would.
///
/// A no-document or single-document run keys every record to one table
/// (the file's single closing document, or the sentinel) flushed once —
/// byte-identical to a plain finalize.
///
/// Punctuations are not consumed here — the caller forwards the full
/// `input_puncts` at the output tail, preserving the boundary for
/// downstream operators while this arm flushes the closing document's
/// groups ahead of it. Peak footprint is the concurrently-open closing
/// documents plus the sentinel; each closing document drops at its close,
/// so per-document flush lowers peak rather than inflating it.
fn run_strict_aggregate_per_document(
    ctx: &mut ExecutorContext<'_>,
    factory: DocAggregatorFactory,
    name: &str,
    output_schema: &SharedStorage<Schema>,
    input: &[(Record, crate::executor::stream_event::SourceRowId)],
    input_puncts: &[crate::executor::stream_event::Punctuation],
) -> Result<Vec<crate::aggregation::SortRow>, PipelineError> {
    use crate::executor::stream_event::PunctuationKind;

    // Documents whose close was forwarded to this Aggregate. Only these key
    // their own table; every other record (unreconciled documents from a
    // Merge that swallowed their closes, and the synthetic no-document id)
    // shares the `SYNTHETIC` sentinel table and folds together. A real
    // closing document never collides with the sentinel — sources allocate
    // ids from a counter that starts past `DocumentId::SYNTHETIC`.
    let closing_docs: std::collections::HashSet<DocumentId> = input_puncts
        .iter()
        .filter(|p| p.kind() == PunctuationKind::DocumentClose)
        .map(|p| p.doc_id())
        .collect();
    let flush_key = |doc_id: DocumentId| -> DocumentId {
        if closing_docs.contains(&doc_id) {
            doc_id
        } else {
            DocumentId::SYNTHETIC
        }
    };

    // Hold the per-document tables behind a guard that unregisters any
    // still-present consumer on drop. A `FailFast` add error, a non-
    // `Accumulator` finalize error, or a `factory.make()` failure exits via
    // `?` with tables still live; without the guard each would strand its
    // arbitrator consumer in `sum_consumer_usage`. Normal completion removes
    // every key as it flushes, so the guard drops empty. The guard lives in a
    // walk-owned cell borrowed only for one build-and-add or one take, so a
    // reclaim pass another request starts can spill any table still in it;
    // the evaluation context, the cursor advance, dead-letter routing, each
    // finalize and the routing of its result all run with the cell free.
    let mut tables = WalkGroupTables::for_documents(&factory.arbitrator);
    let mut out_rows: Vec<crate::aggregation::SortRow> = Vec::with_capacity(64);

    for (record, row_num) in input {
        let key = flush_key(record.doc_ctx().id());
        let source_file_arc = source_file_arc_of(record);
        let source_name_arc = source_name_arc_of(record);
        let eval_ctx = ctx.eval_ctx_for_record(
            &source_file_arc,
            &source_name_arc,
            *row_num,
            record.doc_ctx(),
        );
        let add_result = tables.add_document_record(
            key,
            &factory,
            record,
            *row_num,
            &eval_ctx,
            &mut out_rows,
        )?;
        if add_result.is_ok() {
            advance_cursor(ctx, &source_name_arc, *row_num);
        }
        if let Err(e) = add_result {
            handle_aggregate_add_error(ctx, name, record, *row_num, e)?;
        }
    }

    // The merged-provenance finalize context borrows only `'a`/`'static`
    // data (the stable context and shared statics), not `ctx` itself, so one
    // binding stays valid across the `&mut ctx` DLQ routing of both flush
    // loops below — the merged `$source.count` is fixed by ingestion and does
    // not move between the two loops.
    let finalize_ctx = ctx.merged_eval_ctx();

    // Flush each closing document at its boundary (in `input_puncts` order),
    // dropping its table. `RegisteredTables` owns the dedup set, so a
    // duplicate `DocumentClose` for the same id does not synthesize a second
    // global-fold row for a document that already emitted. A bucket's
    // finalize failure routes to the DLQ, attributed to a record from THIS
    // document so the entry points at the document's own source file rather
    // than the batch's first document.
    for p in input_puncts {
        if p.kind() != PunctuationKind::DocumentClose {
            continue;
        }
        let doc_id = p.doc_id();
        // A real closing document keys its own table; the flush-key model
        // depends on its id never colliding with the sentinel. Sources
        // allocate ids from a counter that starts past `DocumentId::SYNTHETIC`,
        // so this holds by construction — assert it in debug builds.
        debug_assert_ne!(
            doc_id,
            DocumentId::SYNTHETIC,
            "a real closing document's id must never equal the sentinel id, \
             or its groups would fold into the unreconciled-remainder table"
        );
        if let Some(bucket) = tables.take_closing_document(doc_id, &factory)? {
            let result = finalize_bucket(bucket, &finalize_ctx, &factory.arbitrator, &mut out_rows);
            let attribution = document_attribution_record(input, doc_id);
            route_document_flush_result(
                ctx,
                name,
                attribution,
                output_schema,
                result,
                DlqFailureStamp::now(),
            )?;
        }
    }

    // Flush whatever is left in `DocumentId` order for deterministic emit
    // ordering: the sentinel (unreconciled / no-document remainder) and any
    // closing document whose close never arrived. A wholly-empty input that
    // flushed no closing document still owes its single defaulted row under a
    // global fold, so the sentinel is force-opened first inside
    // `remaining_keys`. This leftover fold spans no single document, so its
    // DLQ attribution keeps the batch-first-record behavior.
    for key in tables.remaining_keys(input.is_empty(), &factory)? {
        let bucket = tables.take(&key).ok_or_else(|| missing_group_table(name))?;
        let result = finalize_bucket(bucket, &finalize_ctx, &factory.arbitrator, &mut out_rows);
        route_document_flush_result(
            ctx,
            name,
            input,
            output_schema,
            result,
            DlqFailureStamp::now(),
        )?;
    }

    Ok(out_rows)
}

/// Pick a representative record for a flushing document so a finalize-time
/// DLQ entry is attributed to that document's source file, not the batch's
/// first document. Returns the input slice narrowed to the first record
/// whose `doc_ctx().id()` matches `doc_id`; when no record carries that id
/// (an empty closing document), returns the whole slice so
/// [`emit_aggregate_finalize_dlq`] keeps its existing first-record / node-
/// name fallback.
fn document_attribution_record(
    input: &[(Record, crate::executor::stream_event::SourceRowId)],
    doc_id: DocumentId,
) -> &[(Record, crate::executor::stream_event::SourceRowId)] {
    match input.iter().position(|(r, _)| r.doc_ctx().id() == doc_id) {
        Some(pos) => &input[pos..=pos],
        None => input,
    }
}

/// Finalize one already-removed bucket: finalize its group state into `out`,
/// then release its arbitrator consumer.
///
/// `ctx`-free, and returns the finalize `Result` rather than routing it,
/// precisely because the streaming-ingest scoped thread holds no
/// `&mut ExecutorContext` and so cannot reach the DLQ. That split is the seam
/// between the two arms: the materialized caller (which does hold `ctx`)
/// routes an `Accumulator` failure to the DLQ via
/// [`route_document_flush_result`] at once, while the streaming caller holds
/// it until its thread has joined and the walk can do the same. Centralizing the finalize-and-unregister step here
/// keeps both arms byte-identical on the part they share and isolates the
/// routing difference to the call site.
///
/// The caller `remove`s the `(stream, consumer_id)` entry from
/// [`RegisteredTables`] *before* calling this, so the guard no longer tracks
/// it: unregistering here cannot double-unregister, and an error return cannot
/// strand a consumer the guard already forgot. `finalize` consumes the stream
/// — its group bytes are gone — so the consumer is unregistered whether
/// finalize succeeds or fails.
fn finalize_bucket(
    table: (
        crate::aggregation::AggregateStream,
        crate::pipeline::memory::ConsumerId,
    ),
    finalize_ctx: &EvalContext,
    arbitrator: &crate::pipeline::memory::MemoryArbitrator,
    out: &mut Vec<crate::aggregation::SortRow>,
) -> Result<(), crate::aggregation::HashAggError> {
    let (stream, consumer_id) = table;
    let result = stream.finalize(finalize_ctx, out);
    arbitrator.unregister_consumer(consumer_id);
    result
}

/// Route a document-flush finalize result: an `Accumulator` failure goes
/// to the DLQ under `Continue` (mirroring the single-stream strict arm),
/// `FailFast` and every other engine error propagate.
///
/// `attribution` is the input slice narrowed to the flushing document — a
/// single record from that document, or the whole batch for the cross-
/// document leftover fold — so a DLQ entry points at the document that
/// actually failed rather than the batch's first document.
fn route_document_flush_result(
    ctx: &mut ExecutorContext<'_>,
    name: &str,
    attribution: &[(Record, crate::executor::stream_event::SourceRowId)],
    output_schema: &SharedStorage<Schema>,
    result: Result<(), crate::aggregation::HashAggError>,
    failed_at: DlqFailureStamp,
) -> Result<(), PipelineError> {
    use crate::aggregation::HashAggError;
    match result {
        Ok(_) => Ok(()),
        Err(HashAggError::Accumulator {
            transform,
            binding,
            source,
        }) => match ctx.config.error_handling.strategy {
            ErrorStrategy::FailFast => Err(PipelineError::Accumulator {
                transform,
                binding,
                source,
            }),
            ErrorStrategy::Continue => emit_aggregate_finalize_dlq(
                ctx,
                name,
                attribution,
                output_schema,
                AccumulatorFailure {
                    transform: &transform,
                    binding: &binding,
                    source: &source,
                },
                failed_at,
            ),
        },
        Err(other) => Err(other.into()),
    }
}

/// Per-record side effects a streaming-ingest scoped thread cannot apply
/// directly (it holds no `&mut ExecutorContext`), replayed onto the
/// dispatcher after the scope joins. Ordering within each vector is the
/// channel arrival order, so the replay reproduces the materialized
/// path's cursor / DLQ sequencing exactly.
struct StreamingIngestEffects {
    /// The furthest successfully ingested row per Source —
    /// replayed via [`advance_cursor`] so rollback cursors and watermark
    /// liveness match the drain-to-`Vec` path.
    cursor_advances: crate::executor::dispatch::CursorAdvances,
    /// Each `add_record` failure under `Continue`, written after join. It is
    /// stamped on the ingest thread as the failure is observed, so the dead
    /// letter reports that moment, not the join. `FailFast` surfaces the error
    /// eagerly instead.
    ///
    /// Every row can fail, so the store keeps a bounded part in memory,
    /// charged to the hop, and the rest on disk.
    add_errors: crate::executor::held_dead_letters::HeldDeadLetters,
    /// Groups that failed to finalize under `Continue`, replayed after
    /// `add_errors` through [`route_document_flush_result`], the order and
    /// the routing of the drain-to-`Vec` path. `FailFast` surfaces the error
    /// eagerly instead.
    finalize_errors: Vec<StreamedFinalizeError>,
}

/// One group table's finalize failure on the streaming-ingest thread.
struct StreamedFinalizeError {
    /// The row the dead letter names: the failing document's first, or the
    /// input's first for a table no document close flushed. `None` when no
    /// row reached the Aggregate.
    attribution: Option<(Record, crate::executor::stream_event::SourceRowId)>,
    error: crate::aggregation::HashAggError,
    failed_at: DlqFailureStamp,
}

/// The first row of the whole input and of each document whose group table
/// is still open, so a finalize failure names a row of the document that
/// failed. Holds one row per open table, and only where a failed group does
/// not end the run.
///
/// A held row keeps the charge its producer took for it on the hop, so holding
/// it asks for no memory. The charge is released when the row's document
/// closes, or with this value.
struct FirstRows {
    keep: bool,
    charge: Arc<crate::pipeline::memory::ConsumerHandle>,
    input: Option<HeldFirstRow>,
    documents: HashMap<DocumentId, HeldFirstRow>,
    /// The document of the last row seen, whose first row is already held.
    current: Option<DocumentId>,
}

/// One held row, shared when it is the first of both the input and a document.
#[derive(Clone)]
struct HeldFirstRow {
    row: Arc<(Record, crate::executor::stream_event::SourceRowId)>,
    /// What the producer charged for the row.
    bytes: u64,
}

impl FirstRows {
    fn new(strategy: ErrorStrategy, charge: Arc<crate::pipeline::memory::ConsumerHandle>) -> Self {
        Self {
            keep: matches!(strategy, ErrorStrategy::Continue),
            charge,
            input: None,
            documents: HashMap::new(),
            current: None,
        }
    }

    /// Take in one row the producer charged `bytes` for, holding it with that
    /// charge if it is a first row and releasing the charge otherwise.
    fn note(
        &mut self,
        record: &Record,
        rn: crate::executor::stream_event::SourceRowId,
        bytes: u64,
    ) {
        let document = record.doc_ctx().id();
        let continues = !self.keep || self.current == Some(document);
        self.current = Some(document);
        let first_of_document = !continues
            && document != DocumentId::SYNTHETIC
            && !self.documents.contains_key(&document);
        let first_of_input = !continues && self.input.is_none();
        if !first_of_document && !first_of_input {
            self.charge.sub_bytes(bytes);
            return;
        }
        let held = HeldFirstRow {
            row: Arc::new((record.clone(), rn)),
            bytes,
        };
        if first_of_document {
            self.documents.insert(document, held.clone());
        }
        if first_of_input {
            self.input = Some(held);
        }
    }

    /// A copy of the input's first row.
    fn first_of_input(&self) -> Option<(Record, crate::executor::stream_event::SourceRowId)> {
        self.input.as_ref().map(|held| (*held.row).clone())
    }

    /// Release `held`'s charge unless the row is still held elsewhere.
    fn release(charge: &crate::pipeline::memory::ConsumerHandle, held: HeldFirstRow) {
        if Arc::strong_count(&held.row) == 1 {
            charge.sub_bytes(held.bytes);
        }
    }

    /// The row a failure of `document`'s closing table names.
    fn close(
        &mut self,
        document: DocumentId,
    ) -> Option<(Record, crate::executor::stream_event::SourceRowId)> {
        if self.current == Some(document) {
            self.current = None;
        }
        let Some(held) = self.documents.remove(&document) else {
            return self.first_of_input();
        };
        let row = (*held.row).clone();
        Self::release(&self.charge, held);
        Some(row)
    }
}

impl Drop for FirstRows {
    fn drop(&mut self) {
        for held in self.documents.drain().map(|(_, held)| held) {
            Self::release(&self.charge, held);
        }
        if let Some(held) = self.input.take() {
            Self::release(&self.charge, held);
        }
    }
}

/// Keep a finalize failure `Continue` can set aside for the walk to
/// dead-letter; every other failure ends the ingest.
fn hold_streamed_finalize_error(
    strategy: ErrorStrategy,
    result: Result<(), crate::aggregation::HashAggError>,
    attribution: Option<(Record, crate::executor::stream_event::SourceRowId)>,
    held: &mut Vec<StreamedFinalizeError>,
) -> Result<(), PipelineError> {
    match result {
        Err(error @ crate::aggregation::HashAggError::Accumulator { .. })
            if matches!(strategy, ErrorStrategy::Continue) =>
        {
            held.push(StreamedFinalizeError {
                attribution,
                error,
                failed_at: DlqFailureStamp::now(),
            });
            Ok(())
        }
        other => other.map_err(Into::into),
    }
}

/// Finalized aggregate output handed to [`finalize_aggregate_emit`]: the
/// finalized group rows, the document-boundary punctuations forwarded at the
/// output tail, and the count of records ingested. Produced identically by the
/// materialized drain path and the streaming-ingest path
/// ([`run_streaming_aggregate_ingest`]), so both feed the same emit half.
struct AggregateEmit {
    input_count: u64,
    out_rows: Vec<crate::aggregation::SortRow>,
    input_puncts: Vec<crate::executor::stream_event::Punctuation>,
}

/// Drive a strict (non-relaxed, non-time-windowed) Aggregate's ingest off
/// a bounded channel the producer fills, instead of pre-draining the
/// producer's whole output from a charged `node_buffers` slot.
///
/// Streaming, not blocking on its ingest half: the producer runs inside
/// this call on the dispatch thread (its own topo turn was short-circuited
/// by [`crate::executor::dispatch::dispatch_plan_node`]), streaming each
/// batch into the channel, while a scoped thread drives `add_record` off
/// the receiver. The bounded `send` is the back-pressure pivot — a slow
/// `add_record` (e.g. a hash aggregate spilling) stalls the producer and
/// lets the upstream Source channel fill.
///
/// Group state is bucketed per [`DocumentId`] through the same
/// [`RegisteredTables`] engine the materialized path uses: each record adds
/// to the bucket for its raw document id, and a `DocumentClose(D)` flushes
/// only document D's bucket. This is correct for both producer emit orders.
/// A *fused* producer emits each close right after its document's records,
/// so only one bucket is ever live — identical row output and peak footprint
/// to a single-table flush. A *non-fused* producer
/// ([`crate::executor::dispatch::stream_linear_producer_emit`]) tail-batches
/// every close after all records, so several buckets populate during the
/// record run and each close flushes its own — splitting the documents
/// rather than folding them. The finalize half stays blocking: once the
/// producer's End arrives (this arm sends it after the producer's dispatch
/// returned `Ok`), every surviving bucket (the synthetic-doc-id sentinel of a
/// no-envelope pipeline, plus any document whose close never arrived) flushes
/// in ascending `DocumentId` order and the finalized rows return. A channel
/// that closes without End means the producer failed or was stopped: no
/// bucket is finalized, and the hop's join reports the first failure in data
/// order.
/// Document-boundary punctuations are forwarded at the output tail unchanged.
///
/// Memory: this holds one open table per open-but-not-yet-closed document —
/// the same envelope as the materialized path, which already buckets. For a
/// fused producer that is one table at a time; for a non-fused producer it is
/// bounded by the number of documents whose records have streamed but whose
/// closes have not. Each table registers its own `AggregateConsumer` and
/// spills independently under RSS pressure; flushing a table unregisters its
/// consumer, so the arbitrator's live-usage reflects exactly the open
/// documents. This is a deliberate, bounded change from the prior
/// single-table model — the correct per-document memory shape. The worker
/// owns its [`RegisteredTables`] by value on its own thread, so no reclaim
/// pass on the walk can reach them until they are lent to the walk: a pass
/// that elects one of their consumers skips it, and only the table's own
/// triggers spill it.
///
/// The scoped thread holds no `&mut ExecutorContext`; it accumulates cursor
/// advances and `add_record` DLQ errors into [`StreamingIngestEffects`],
/// replayed on the dispatch thread after the scope joins so rollback
/// cursors, watermark liveness, and DLQ sequencing match the drain-to-`Vec`
/// path exactly. A group that fails to finalize is dead-lettered under
/// `Continue` the same way and ends the run under `FailFast`. Spill stays
/// RSS-triggered inside `add_record` / `finalize`, never
/// channel-depth-triggered.
fn run_streaming_aggregate_ingest(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    producer_idx: NodeIndex,
    spec: &AggregateSpec<'_>,
) -> Result<AggregateEmit, PipelineError> {
    use crate::aggregation::SortRow as AggSortRow;
    use crate::executor::stream_event::StreamEvent;

    let name = spec.name;

    let expected_input = current_dag.graph[node_idx]
        .expected_input_schema_in(current_dag)
        .cloned();
    let upstream_name = current_dag.graph[producer_idx].name().to_string();

    // Build the `ctx`-free document-aggregator factory (same one the
    // materialized path uses). The scoped thread holds no
    // `&mut ExecutorContext`, so it builds and registers each document's
    // table through the factory's captured `Arc<MemoryArbitrator>`. Each
    // table's `AggregateConsumer` contributes its growing group state to
    // `sum_consumer_usage` while live, and is unregistered when that
    // document flushes (on its `DocumentClose`, or at the producer's End for
    // the document left open).
    let factory = DocAggregatorFactory::from_ctx(ctx, spec)?;
    let allocation_resources = ctx.allocation_resources.clone();

    // Install the bounded streaming-ingest channel keyed by the producer's
    // index, so its dispatch arm streams into it with no producer-side
    // change. The scoped thread's per-record `sub_bytes` discharge below
    // nets the producer's per-batch charge to zero. This arm is the hop's
    // driver: it holds the hop's end and sends End only once the producer's
    // redispatch below returned `Ok`.
    let crate::executor::stream_hop::StreamingIngestHop {
        rx,
        end: hop_end,
        charge_handle,
        charge_consumer_id,
    } = ctx.install_streaming_ingest_channel(producer_idx, &upstream_name, name)?;
    let hop_ends = ctx.hop_ends.clone();
    let failure_stop = ctx.failure_stop.clone();

    // Copy the stable-context reference out of `ctx` *before* the scope so
    // the scoped thread borrows `&'a StableEvalContext` directly (shared,
    // `Sync`) rather than through the `&mut ctx` the main thread holds for
    // the producer redispatch — the two borrows are disjoint.
    let stable = ctx.stable;
    let source_batch_arc = ctx.source_batch_arc;
    let ingestion_timestamp = ctx.source_ingestion_timestamp;
    let strategy = ctx.config.error_handling.strategy;

    let mut effects = StreamingIngestEffects {
        cursor_advances: Default::default(),
        add_errors: crate::executor::held_dead_letters::HeldDeadLetters::new(
            name,
            clinker_core_types::dlq::DlqErrorCategory::AggregateFinalize,
            clinker_core_types::dlq::stage_aggregate(name),
            Arc::clone(&charge_handle),
            crate::executor::held_dead_letters::HeldRowsRun::from_ctx(ctx),
        ),
        finalize_errors: Vec::new(),
    };
    let mut first_rows = FirstRows::new(strategy, Arc::clone(&charge_handle));
    let mut out_rows: Vec<AggSortRow> = Vec::with_capacity(64);
    let mut puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
    let mut input_count: u64 = 0;
    // Bucket group state per `DocumentId`, the same engine the materialized
    // path uses. `tables` lives in the OUTER (non-`move`) frame so the
    // `RegisteredTables` RAII `Drop` runs when this function returns —
    // including the `ingest_result?` early-return — releasing any bucket still
    // open on an error exit. The guard also owns the dedup set that makes a
    // duplicate `DocumentClose` for an already-flushed document a no-op.
    let mut tables = RegisteredTables::new(Arc::clone(&factory.arbitrator));

    // Run the ingest recv loop and the producer concurrently. The scoped
    // thread owns the document-flush aggregator and drains the channel; the
    // main thread redispatches the producer, which streams into the channel,
    // and then ends the hop if the producer returned `Ok`. The ingest
    // thread finalizes only on that End: a channel that closes without it
    // means the producer failed or was stopped, and the Aggregate finalizes
    // nothing. Both results are settled together by `settle_hop`; the ingest
    // thread drains to disconnect on every error exit so neither a producer
    // `send` nor the End can block on a dead consumer.
    let finalize_ctx = ctx.merged_eval_ctx();
    let ingest_result: Result<(), PipelineError> = std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            // The thread owns the receiver, so a panic on it drops the
            // receiver and a producer's next `send` fails instead of blocking.
            let mut rx = rx;
            let mut finalized = false;
            // The recv body is a single fallible closure so EVERY error exit
            // funnels through the one drain-then-return site below: an early
            // `?` inside it would otherwise leave the channel undrained, and a
            // producer blocked on the bounded `send` would deadlock the join.
            let mut drive = || -> Result<crate::executor::stream_hop::HopVerdict, PipelineError> {
                let verdict = loop {
                    let event = match crate::executor::stream_hop::next_event(&mut rx) {
                        std::ops::ControlFlow::Continue(event) => event,
                        std::ops::ControlFlow::Break(verdict) => break verdict,
                    };
                    let (record, rn) = match event {
                        StreamEvent::Record(r, rn) => (r, rn),
                        StreamEvent::Punctuation(p) => {
                            // Flush only the closing document's bucket. The
                            // bucket whose close arrives is the one that
                            // finalizes — correct whether closes arrive in
                            // stream order (fused producer: that bucket is the
                            // only one live) or tail-batched after every record
                            // (non-fused producer: each close flushes its own,
                            // splitting the documents rather than folding them).
                            // The finalize `?` stays inside `drive` so a
                            // failure that ends the run funnels through the
                            // single drain-then-return site below; one
                            // `Continue` sets aside is held for the walk.
                            // Punctuations carry zero charge, so there is no
                            // discharge here.
                            if p.kind()
                                == crate::executor::stream_event::PunctuationKind::DocumentClose
                            {
                                let attribution = first_rows.close(p.doc_id());
                                let held = &mut effects.finalize_errors;
                                tables.flush_closing_document(
                                    p.doc_id(),
                                    &factory,
                                    &finalize_ctx,
                                    &mut out_rows,
                                    |result| {
                                        hold_streamed_finalize_error(
                                            strategy,
                                            result,
                                            attribution,
                                            held,
                                        )
                                    },
                                )?;
                            }
                            puncts.push(p);
                            continue;
                        }
                    };
                    // Discharge this record's per-row cost — the consume half
                    // of the producer's per-batch admit — unless the row is
                    // held. The formula matches the producer's charge so a
                    // fully-drained stream nets to zero.
                    first_rows.note(
                        &record,
                        rn,
                        crate::executor::node_buffer::unaccounted_record_byte_cost(
                            &record,
                            &allocation_resources,
                        ),
                    );
                    input_count += 1;
                    if let Some(exp) = expected_input.as_ref() {
                        check_input_schema(
                            exp,
                            record.schema(),
                            name,
                            "aggregation",
                            &upstream_name,
                        )?;
                    }
                    let source_file_arc = source_file_arc_of(&record);
                    let source_name_arc = source_name_arc_of(&record);
                    // Mid-stream `$source.count` is `None` (defer-emit) — the
                    // total is unknown until the Source's stream ends, exactly
                    // as the per-record eval sites resolve it.
                    let eval_ctx = EvalContext {
                        stable,
                        source_file: &source_file_arc,
                        source_row: rn.ordinal(),
                        source_path: &source_file_arc,
                        source_count: None,
                        source_batch: source_batch_arc,
                        ingestion_timestamp,
                        source_name: &source_name_arc,
                        doc_ctx: record.doc_ctx(),
                    };
                    // Bucket by the record's raw document id. The streaming
                    // path cannot know which documents will close upfront
                    // (closes arrive at the tail for a non-fused producer), so
                    // unlike the materialized `flush_key` it keys on the raw id:
                    // a no-envelope record carries `DocumentId::SYNTHETIC` and
                    // buckets to the sentinel; a real document buckets to its
                    // own id and flushes when its close arrives.
                    let stream = tables.entry_or_make(record.doc_ctx().id(), &factory)?;
                    match stream.add_record(&record, rn, &eval_ctx, &mut out_rows) {
                        Ok(()) => effects.cursor_advances.note(&source_name_arc, rn),
                        // Only the current record's data errors can continue.
                        Err(e) if !e.is_record_error() => {
                            return Err(e.into_pipeline_error(name, &factory.arbitrator));
                        }
                        Err(e) => match strategy {
                            // An `OversizedRow` becomes the E310 naming this
                            // Aggregate, as in the materialized arm.
                            ErrorStrategy::FailFast => {
                                return Err(e.into_pipeline_error(name, &factory.arbitrator));
                            }
                            ErrorStrategy::Continue => {
                                effects.add_errors.push(DlqEntry {
                                    source_row: rn,
                                    category:
                                        clinker_core_types::dlq::DlqErrorCategory::AggregateFinalize,
                                    error_message: format!("aggregate {name}: {e}"),
                                    source_name: source_name_arc,
                                    original_record: record,
                                    stage: Some(clinker_core_types::dlq::stage_aggregate(name)),
                                    route: None,
                                    trigger: true,
                                    triggering_field: None,
                                    triggering_value: None,
                                    failed_at: DlqFailureStamp::now(),
                                })?;
                            }
                        },
                    }
                };
                if verdict == crate::executor::stream_hop::HopVerdict::UpstreamIncomplete {
                    // The producer failed or was stopped: these rows are a
                    // prefix of its output, so no group is finalized over them.
                    return Ok(verdict);
                }
                // The producer's End: its whole output has arrived. A
                // completely empty stream (no records, no forwarded close)
                // opened no bucket; a global fold still owes one defaulted
                // row, so `drain_with_empty_sentinel` forces the sentinel
                // bucket open before draining every surviving bucket in
                // ascending `DocumentId` order (SYNTHETIC id 0 sorts first):
                // the sentinel for no-document / unreconciled records, plus any
                // document whose close never arrived. A failure that
                // ends the run goes through the drain-then-return site below.
                finalized = true;
                tables.drain_with_empty_sentinel(
                    input_count == 0,
                    &factory,
                    &finalize_ctx,
                    &mut out_rows,
                    |result| {
                        hold_streamed_finalize_error(
                            strategy,
                            result,
                            first_rows.first_of_input(),
                            &mut effects.finalize_errors,
                        )
                    },
                )?;
                Ok(verdict)
            };
            // A governed allocation this worker was refused ends the ingest
            // here, on the thread that recorded the refusal's report.
            let result = crate::pipeline::memory::ledger::convert_governed_refusal(
                drive(),
                name,
                clinker_plan::runtime_error::MemorySurface::GroupState,
            );
            if result.is_err() {
                // Trip run-wide failure stop BEFORE draining so upstream
                // readers and producers stop promptly instead of reading to
                // EOF. Keep draining to disconnect so neither a producer
                // blocked on the bounded `send` nor the End can deadlock the
                // join.
                failure_stop.trip();
                crate::executor::stream_hop::discard_until_closed(
                    &mut rx,
                    &charge_handle,
                    &allocation_resources,
                );
            }
            hop_ends.record(name, result.as_ref().ok().copied(), finalized);
            result
        });

        // Redispatch the producer on the main thread. Clear its ingest-edge
        // entry first so the dispatcher's streaming-ingest short-circuit
        // (which made the producer's own topo turn a no-op) does not fire
        // again here — this is the one turn the producer must actually run.
        // It takes the sender we installed and streams into the channel.
        ctx.streaming_aggregate_ingest_edges.remove(&producer_idx);
        let producer_result =
            crate::executor::dispatch::dispatch_plan_node(ctx, current_dag, producer_idx);
        // Belt-and-suspenders: a producer error may leave its sender on
        // `ctx`; remove it so only the hop's end still holds the channel.
        ctx.streaming_output_senders.remove(&producer_idx);
        // The producer's whole output is on the channel only when it returned
        // `Ok` and no downstream failure tripped `failure_stop`. Otherwise the
        // end is dropped unsent, and the channel closes without End once the
        // last sender is gone, so the join below cannot wait on a channel that
        // stays open.
        if producer_result.is_ok() && !ctx.failure_stop.is_stopped() {
            hop_end.end();
        } else {
            drop(hop_end);
        }

        let ingest = handle.join().unwrap_or_else(|_| {
            Err(PipelineError::Internal {
                op: "aggregation",
                node: name.to_string(),
                detail: "streaming aggregate ingest thread panicked".to_string(),
            })
        });
        // The step was cut short by its producer's failure, not by its own.
        ctx.steps.failed_upstream = producer_result.is_err()
            && matches!(
                ingest,
                Ok(crate::executor::stream_hop::HopVerdict::UpstreamIncomplete)
            );
        crate::executor::stream_hop::settle_hop(name, &upstream_name, ingest, producer_result)
    });

    // Charge bookkeeping is complete: the producer charged each batch and
    // the ingest thread discharged each processed or discarded record, the
    // held first rows last. Remove
    // the per-edge charge consumer without masking an accounting mismatch. The per-document aggregate consumers are
    // released separately: a flushed bucket unregisters its own via
    // `finalize_bucket`, and `RegisteredTables`' `Drop` releases any bucket
    // still open when `tables` falls out of scope below — including on the
    // error path, where `ingest_result?` returns before the success-path
    // replay. So no aggregate consumer survives this arm on any exit.
    drop(first_rows);
    // Write the per-record side effects the scoped thread accumulated. The
    // cursor advances keep rollback / watermark state consistent; the failed
    // rows go to the dead-letter output directly, because no producer streams
    // under a correlation key, the one thing that holds a failure back. They
    // are charged to the hop, so they go before its consumer does, written or
    // not.
    let StreamingIngestEffects {
        cursor_advances,
        add_errors,
        finalize_errors,
    } = effects;
    let written = match ingest_result {
        Ok(()) => {
            cursor_advances.replay(ctx);
            add_errors.write(ctx)
        }
        Err(error) => {
            drop(add_errors);
            Err(error)
        }
    };
    ctx.streaming_charge_consumers.remove(&producer_idx);
    ctx.memory_budget.unregister_consumer(charge_consumer_id);
    written?;
    for failure in finalize_errors {
        route_document_flush_result(
            ctx,
            name,
            failure.attribution.as_slice(),
            spec.output_schema,
            Err(failure.error),
            failure.failed_at,
        )?;
    }

    Ok(AggregateEmit {
        input_count,
        out_rows,
        input_puncts: puncts,
    })
}

/// Immutable build configuration for a time-windowed aggregate, shared
/// by [`run_time_windowed_aggregate`] and its per-record [`add_to_window`]
/// helper. Bundling the seven aggregate-build fields keeps both functions
/// at their argument budget and gives the per-window stream factory one
/// home — [`Self::make_stream`] replaces the closure both call sites
/// previously threaded by reference.
struct WindowedAggContext<'a> {
    name: &'a str,
    transform_name: Arc<str>,
    compiled: &'a Arc<cxl::plan::CompiledAggregate>,
    strategy: AggregateStrategy,
    input_order: &'a [SortField],
    output_schema: SharedStorage<Schema>,
    spill_schema: SharedStorage<Schema>,
    mem_limit: usize,
    /// Typed `aggregate:` program read off the `PlanNode::Aggregation`. Each
    /// per-window stream clones a fresh `ProgramEvaluator` from this Arc.
    typed: Arc<cxl::typecheck::TypedProgram>,
    /// Distinct-ness of `typed`, computed once at lowering.
    has_distinct: bool,
}

impl WindowedAggContext<'_> {
    /// Build a fresh per-window [`crate::aggregation::AggregateStream`]
    /// sharing this aggregate's compiled CXL, output schema, and spill
    /// schema, and register its consumer with the pipeline-scoped
    /// arbitrator. Returns the `ConsumerId` alongside the stream so the
    /// caller can unregister the wrapper once the window finalizes —
    /// leaving it registered would keep every finalized window's bytes in
    /// `sum_consumer_usage` for the rest of the run. Building a new
    /// `ProgramEvaluator` per window is cheap: the heavy CXL pipeline
    /// lives behind `Arc<TypedProgram>`.
    fn make_stream(
        &self,
        ctx: &ExecutorContext<'_>,
    ) -> Result<
        (
            crate::aggregation::AggregateStream,
            crate::pipeline::memory::ConsumerId,
        ),
        PipelineError,
    > {
        let evaluator = ProgramEvaluator::with_max_expansion(
            Arc::clone(&self.typed),
            self.has_distinct,
            cxl::eval::DEFAULT_MAX_EXPANSION,
        );
        let agg_consumer_handle = crate::pipeline::memory::ConsumerHandle::new();
        let agg_consumer_id = ctx.memory_budget.register_node_consumer(
            Arc::new(crate::aggregation::AggregateConsumer::new(
                agg_consumer_handle.clone(),
            )),
            agg_consumer_handle.clone(),
            ConsumerLabel {
                node: self.name.to_string(),
                surface: MemorySurface::GroupState,
            },
        )?;
        // Resolve the spill compression mode against this aggregate's
        // output-schema width and the run's batch size, matching the
        // `--explain` projection for the Aggregation node so each window's
        // spill file's on-disk format agrees with the reported mode.
        let spill_compress = ctx
            .spill_compress
            .resolve_for_schema(self.output_schema.column_count(), ctx.batch_size as u64);
        let stream = crate::aggregation::AggregateStream::for_node(
            self.strategy,
            self.input_order,
            crate::aggregation::AggregatorConfig {
                compiled: Arc::clone(self.compiled),
                evaluator,
                output_schema: self.output_schema.clone(),
                spill_schema: self.spill_schema.clone(),
                memory_budget: self.mem_limit,
                spill_dir: Some(Arc::clone(&ctx.spill_root_path)),
                spill_compress,
                transform_name: Arc::clone(&self.transform_name),
                consumer_handle: agg_consumer_handle,
                arbitrator: Arc::clone(&ctx.memory_budget),
            },
        )?;
        Ok((stream, agg_consumer_id))
    }
}

/// Dispatch arm for time-windowed aggregates. Branches the existing
/// strict `PlanNode::Aggregation` flow when `AggregateConfig.time_window`
/// is `Some(_)`. Each window (tumbling / hopping window or per-key
/// session) gets its own [`crate::aggregation::AggregateStream`]
/// instance so the existing per-group hash-aggregator machinery is
/// reused without duplication — windowing partitions records, not the
/// accumulator implementation.
///
/// Close-readiness is decided once at dispatch entry: every window
/// whose `end + allowed_lateness <= min_across_sources` over the
/// upstream Source set is treated as closed, and any record whose
/// assigned window falls in that closed set routes to the DLQ as
/// `DlqErrorCategory::LateRecord`. Open windows accumulate every
/// in-order record; at end-of-input (drain-to-Vec batch model) every
/// open window finalizes and contributes one emit row per
/// (group-by-key) group it observed.
fn run_time_windowed_aggregate(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    win_ctx: &WindowedAggContext<'_>,
    input: &[(Record, crate::executor::stream_event::SourceRowId)],
    spec: &clinker_plan::config::pipeline_node::TimeWindowSpec,
    allowed_lateness: Option<std::time::Duration>,
) -> Result<Vec<crate::aggregation::SortRow>, PipelineError> {
    let name = win_ctx.name;
    let compiled = win_ctx.compiled;
    let output_schema = win_ctx.output_schema.clone();
    use crate::aggregation::{HashAggError, SortRow as AggSortRow};
    use crate::executor::time_window::{
        WindowBounds, duration_to_nanos, hopping_windows, partition_into_sessions,
        record_event_time_nanos, session_is_closed, tumbling_window, upstream_source_names,
        window_is_closed,
    };
    use clinker_plan::config::pipeline_node::TimeWindowSpec;
    use clinker_record::group_key::value_to_group_key;

    let upstream_sources = upstream_source_names(current_dag, node_idx);
    let allowed_lateness_nanos = allowed_lateness.map(duration_to_nanos).unwrap_or(0);
    // Per-record streaming watermark: as we walk `input` in arrival
    // order, each record's `$source.event_time` advances its source's
    // running max; the running `min_across_sources` at the moment we
    // examine record N is the min over per-source maxes from records
    // {0..N-1}. A record at event-time `t` whose window
    // `[w_start, w_end)` already satisfies
    // `w_end + allowed_lateness <= running_min` was assigned to a
    // closed window and routes to the DLQ as `LateRecord`. This
    // mirrors Flink's per-record watermark advance under the
    // BoundedOutOfOrdernessWatermarks pattern and gives the dispatch
    // arm correct late-record semantics in batch mode without waiting
    // for the post-execute_dag `ctx.watermarks` fold (which lands
    // after dispatch returns).
    let mut running_per_source_max: std::collections::HashMap<String, i64> =
        std::collections::HashMap::with_capacity(upstream_sources.len());
    let running_min_across =
        |running: &std::collections::HashMap<String, i64>, sources: &[String]| -> Option<i64> {
            sources
                .iter()
                .filter_map(|s| running.get(s.as_str()).copied())
                .min()
        };

    let mut out_rows: Vec<AggSortRow> = Vec::new();
    // Per-(group_by) key extraction for session bucketing: mirrors
    // `HashAggregator::add_record`'s prefix walk so session assignment
    // here groups records identically to how the underlying aggregator
    // would have grouped them post-walk.
    let compute_group_key = |record: &Record,
                             row_num: crate::executor::stream_event::SourceRowId|
     -> Result<Vec<GroupByKey>, PipelineError> {
        let mut key: Vec<GroupByKey> = Vec::with_capacity(compiled.group_by_indices.len());
        for (i, idx) in compiled.group_by_indices.iter().enumerate() {
            let field_name = compiled
                .group_by_fields
                .get(i)
                .map(String::as_str)
                .unwrap_or("");
            let val = record
                .values()
                .get(*idx as usize)
                .cloned()
                .unwrap_or(Value::Null);
            match value_to_group_key(&val, field_name, row_num.ordinal()) {
                Ok(Some(gk)) => key.push(gk),
                Ok(None) => key.push(GroupByKey::Null),
                Err(e) => {
                    return Err(PipelineError::Internal {
                        op: "time-windowed-aggregation",
                        node: name.to_string(),
                        detail: format!(
                            "group-by key extraction failed for field {field_name:?} at row {row_num}: {e}"
                        ),
                    });
                }
            }
        }
        Ok(key)
    };

    match spec {
        TimeWindowSpec::Tumbling { size } => {
            let size_nanos = duration_to_nanos(*size);
            if size_nanos <= 0 {
                return Err(PipelineError::PlanMismatch {
                    op: "time-windowed-aggregation",
                    node: name.to_string(),
                    detail: "tumbling window size must be > 0".to_string(),
                });
            }
            let mut per_window = WalkGroupTables::for_windows(&ctx.memory_budget);
            (|| -> Result<(), PipelineError> {
                for (record, row_num) in input {
                    let Some(t) = record_event_time_nanos(record) else {
                        continue;
                    };
                    let w = tumbling_window(t, size_nanos);
                    // Per-record running watermark BEFORE folding this
                    // record's event-time. Records with `event_time`
                    // older than the watermark by more than
                    // `allowed_lateness` past their window end route
                    // to the DLQ as `LateRecord`.
                    let running_min =
                        running_min_across(&running_per_source_max, &upstream_sources);
                    if window_is_closed(w.end, allowed_lateness_nanos, running_min) {
                        push_late_record(ctx, name, record, *row_num, w)?;
                        continue;
                    }
                    // Fold this record into the per-source running max
                    // AFTER the late check so a late record does not
                    // advance its source's watermark.
                    let src = source_name_arc_of(record).to_string();
                    running_per_source_max
                        .entry(src)
                        .and_modify(|v| {
                            if t > *v {
                                *v = t;
                            }
                        })
                        .or_insert(t);
                    add_to_window(
                        ctx,
                        win_ctx,
                        record,
                        *row_num,
                        w.start,
                        &mut per_window,
                        &mut out_rows,
                    )?;
                }
                Ok(())
            })()?;
            finalize_windows(ctx, name, per_window, &mut out_rows, &output_schema, input)?;
        }
        TimeWindowSpec::Hopping { size, slide } => {
            let size_nanos = duration_to_nanos(*size);
            let slide_nanos = duration_to_nanos(*slide);
            if size_nanos <= 0 || slide_nanos <= 0 {
                return Err(PipelineError::PlanMismatch {
                    op: "time-windowed-aggregation",
                    node: name.to_string(),
                    detail: "hopping window size and slide must both be > 0".to_string(),
                });
            }
            let mut per_window = WalkGroupTables::for_windows(&ctx.memory_budget);
            (|| -> Result<(), PipelineError> {
                for (record, row_num) in input {
                    let Some(t) = record_event_time_nanos(record) else {
                        continue;
                    };
                    let windows = hopping_windows(t, size_nanos, slide_nanos);
                    let running_min =
                        running_min_across(&running_per_source_max, &upstream_sources);
                    // A record is late iff EVERY window it would
                    // belong to is closed at the current watermark.
                    // For overlapping HOP windows, partial closure is
                    // possible (some closed, some still open) — route
                    // the record to its still-open windows and emit a
                    // single DLQ entry only when no window remains
                    // open. Mirrors Flink's late-event-on-sliding
                    // semantics.
                    let mut routed_to_any = false;
                    let mut first_closed: Option<crate::executor::time_window::WindowBounds> = None;
                    for w in windows {
                        if window_is_closed(w.end, allowed_lateness_nanos, running_min) {
                            if first_closed.is_none() {
                                first_closed = Some(w);
                            }
                            continue;
                        }
                        add_to_window(
                            ctx,
                            win_ctx,
                            record,
                            *row_num,
                            w.start,
                            &mut per_window,
                            &mut out_rows,
                        )?;
                        routed_to_any = true;
                    }
                    if !routed_to_any {
                        if let Some(w) = first_closed {
                            push_late_record(ctx, name, record, *row_num, w)?;
                            continue;
                        }
                        // No windows at all (slide > size gap) —
                        // record falls in no bucket; silently skip,
                        // matching the empty-window branch in
                        // `hopping_windows`.
                        continue;
                    }
                    let src = source_name_arc_of(record).to_string();
                    running_per_source_max
                        .entry(src)
                        .and_modify(|v| {
                            if t > *v {
                                *v = t;
                            }
                        })
                        .or_insert(t);
                }
                Ok(())
            })()?;
            finalize_windows(ctx, name, per_window, &mut out_rows, &output_schema, input)?;
        }
        TimeWindowSpec::Session { gap } => {
            let gap_nanos = duration_to_nanos(*gap);
            if gap_nanos <= 0 {
                return Err(PipelineError::PlanMismatch {
                    op: "time-windowed-aggregation",
                    node: name.to_string(),
                    detail: "session window gap must be > 0".to_string(),
                });
            }
            // First pass: bucket input indices by group-by key and
            // record each one's event-time. Records without
            // `$source.event_time` are skipped — session assignment
            // requires a per-record event-time anchor.
            let mut by_key: HashMap<Vec<GroupByKey>, Vec<(usize, i64)>> = HashMap::new();
            for (i, (record, row_num)) in input.iter().enumerate() {
                let Some(t) = record_event_time_nanos(record) else {
                    continue;
                };
                let key = compute_group_key(record, *row_num)?;
                by_key.entry(key).or_default().push((i, t));
            }
            // Second pass: per group, sort indices by event-time,
            // partition into sessions; remember the (group_key,
            // session_idx, session_bounds) assignment per input index.
            type SessionStreamKey = (Vec<GroupByKey>, usize);
            #[derive(Clone)]
            struct PerRecordSession {
                key: Vec<GroupByKey>,
                session_idx: usize,
                session: crate::executor::time_window::SessionInstance,
            }
            let mut record_session_info: Vec<Option<PerRecordSession>> = vec![None; input.len()];
            for (key, mut indexed_times) in by_key {
                indexed_times.sort_by_key(|(_, t)| *t);
                let sorted_times: Vec<i64> = indexed_times.iter().map(|(_, t)| *t).collect();
                let (assignments, sessions) = partition_into_sessions(&sorted_times, gap_nanos);
                for ((record_idx, _t), session_idx) in indexed_times.iter().zip(assignments.iter())
                {
                    record_session_info[*record_idx] = Some(PerRecordSession {
                        key: key.clone(),
                        session_idx: *session_idx,
                        session: sessions[*session_idx].clone(),
                    });
                }
            }
            // Third pass: walk input in arrival order so the
            // streaming running watermark advances monotonically with
            // the per-record check. Bucketing the AggregateStream by
            // (group_key, session_idx) separates session emits
            // without changing the underlying HashAggregator's
            // group-by contract.
            let mut session_streams: WalkGroupTables<WindowTables<SessionStreamKey>> =
                WalkGroupTables::for_windows(&ctx.memory_budget);
            (|| -> Result<(), PipelineError> {
                for (i, (rec, rn)) in input.iter().enumerate() {
                    let Some(info) = record_session_info[i].clone() else {
                        continue;
                    };
                    let running_min =
                        running_min_across(&running_per_source_max, &upstream_sources);
                    if session_is_closed(
                        &info.session,
                        gap_nanos,
                        allowed_lateness_nanos,
                        running_min,
                    ) {
                        let bounds = WindowBounds {
                            start: info.session.start,
                            end: info.session.last_event_time.saturating_add(gap_nanos),
                        };
                        push_late_record(ctx, name, rec, *rn, bounds)?;
                        continue;
                    }
                    if let Some(t) = record_event_time_nanos(rec) {
                        let src = source_name_arc_of(rec).to_string();
                        running_per_source_max
                            .entry(src)
                            .and_modify(|v| {
                                if t > *v {
                                    *v = t;
                                }
                            })
                            .or_insert(t);
                    }
                    let stream_key = (info.key, info.session_idx);
                    let source_file_arc = source_file_arc_of(rec);
                    let source_name_arc = source_name_arc_of(rec);
                    let walk_ctx: &ExecutorContext<'_> = ctx;
                    let eval_ctx = walk_ctx.eval_ctx_for_record(
                        &source_file_arc,
                        &source_name_arc,
                        *rn,
                        rec.doc_ctx(),
                    );
                    let add_result = session_streams.add_window_record(
                        stream_key,
                        || win_ctx.make_stream(walk_ctx),
                        rec,
                        *rn,
                        &eval_ctx,
                        &mut out_rows,
                    )?;
                    if add_result.is_ok() {
                        advance_cursor(ctx, &source_name_arc, *rn);
                    }
                    if let Err(e) = add_result {
                        handle_aggregate_add_error(ctx, name, rec, *rn, e)?;
                    }
                }
                Ok(())
            })()?;
            // Finalize every (group, session) stream. Walk in
            // deterministic order (sorted by (group_key, session_idx))
            // so emit order is stable across runs. Each stream leaves the
            // walk-owned cell just before its finalize.
            let mut keys: Vec<SessionStreamKey> = session_streams.keys();
            // `GroupByKey` does not implement `Ord`; fall back to a
            // Debug-formatted key for deterministic finalize order
            // across runs. The session_idx breaks ties for the same
            // group key.
            keys.sort_by(|a, b| {
                let ka: Vec<String> = a.0.iter().map(|k| format!("{k:?}")).collect();
                let kb: Vec<String> = b.0.iter().map(|k| format!("{k:?}")).collect();
                ka.cmp(&kb).then(a.1.cmp(&b.1))
            });
            let finalize_ctx = ctx.merged_eval_ctx();
            for key in keys {
                let (stream, consumer_id) = session_streams
                    .take(&key)
                    .ok_or_else(|| missing_group_table(name))?;
                // Finalize consumes this session's stream; unregister
                // its wrapper unconditionally afterward so the session's
                // bytes leave `sum_consumer_usage` whether finalize
                // emitted rows or routed a group failure to the DLQ.
                let result = stream.finalize(&finalize_ctx, &mut out_rows);
                ctx.memory_budget.unregister_consumer(consumer_id);
                match result {
                    Ok(()) => {}
                    Err(HashAggError::Accumulator {
                        transform,
                        binding,
                        source,
                    }) => match ctx.config.error_handling.strategy {
                        ErrorStrategy::FailFast => {
                            return Err(PipelineError::Accumulator {
                                transform,
                                binding,
                                source,
                            });
                        }
                        ErrorStrategy::Continue => {
                            emit_aggregate_finalize_dlq(
                                ctx,
                                name,
                                input,
                                &output_schema,
                                AccumulatorFailure {
                                    transform: &transform,
                                    binding: &binding,
                                    source: &source,
                                },
                                DlqFailureStamp::now(),
                            )?;
                        }
                    },
                    Err(other) => return Err(other.into()),
                }
            }
        }
    }

    Ok(out_rows)
}

/// Route a per-window add for tumbling/hopping. Wraps
/// `AggregateStream::add_record` with the existing per-record DLQ /
/// failfast policy.
fn add_to_window(
    ctx: &mut ExecutorContext<'_>,
    win_ctx: &WindowedAggContext<'_>,
    record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
    window_start: i64,
    per_window: &mut WalkGroupTables<WindowTables<i64>>,
    out_rows: &mut Vec<crate::aggregation::SortRow>,
) -> Result<(), PipelineError> {
    let source_file_arc = source_file_arc_of(record);
    let source_name_arc = source_name_arc_of(record);
    let walk_ctx: &ExecutorContext<'_> = ctx;
    let eval_ctx = walk_ctx.eval_ctx_for_record(
        &source_file_arc,
        &source_name_arc,
        row_num,
        record.doc_ctx(),
    );
    let add_result = per_window.add_window_record(
        window_start,
        || win_ctx.make_stream(walk_ctx),
        record,
        row_num,
        &eval_ctx,
        out_rows,
    )?;
    match add_result {
        Ok(()) => {
            advance_cursor(ctx, &source_name_arc, row_num);
            Ok(())
        }
        Err(e) => handle_aggregate_add_error(ctx, win_ctx.name, record, row_num, e),
    }
}

/// Shared per-record `add_record` error handler for every materialized
/// ingest arm — the strict per-document path, the relaxed-CK path, and
/// the tumbling/hopping/session windowed arms. `FailFast` surfaces the
/// error; `Continue` routes only record-data errors to the DLQ.
fn handle_aggregate_add_error(
    ctx: &mut ExecutorContext<'_>,
    name: &str,
    record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
    e: crate::aggregation::HashAggError,
) -> Result<(), PipelineError> {
    // A failed spill can involve every previously accepted group. It cannot
    // be recovered by dead-lettering the input record that triggered it.
    if !e.is_record_error() {
        return Err(e.into_pipeline_error(name, &ctx.memory_budget));
    }
    match ctx.config.error_handling.strategy {
        // An `OversizedRow` becomes the E310 naming this Aggregate.
        ErrorStrategy::FailFast => Err(e.into_pipeline_error(name, &ctx.memory_budget)),
        ErrorStrategy::Continue => {
            let failure = crate::executor::held_failure::HeldFailure::new(
                row_num,
                record.clone(),
                clinker_core_types::dlq::DlqErrorCategory::AggregateFinalize,
                format!("aggregate {name}: {e}"),
                Some(clinker_core_types::dlq::stage_aggregate(name)),
                None,
                None,
                None,
                DlqFailureStamp::now(),
            );
            if let Some(failure) =
                crate::executor::held_failure::hold_failure_if_grouped(ctx, failure)
            {
                crate::executor::held_failure::write_failure(ctx, failure)?;
            }
            Ok(())
        }
    }
}

/// Finalize every per-window aggregator after the per-record walk.
/// Walks windows in ascending `window_start` order for deterministic
/// emit ordering. Accumulator failures route to the DLQ as
/// `AggregateFinalize`, mirroring the positional aggregate arm.
fn finalize_windows(
    ctx: &mut ExecutorContext<'_>,
    name: &str,
    mut per_window: WalkGroupTables<WindowTables<i64>>,
    out_rows: &mut Vec<crate::aggregation::SortRow>,
    output_schema: &SharedStorage<Schema>,
    input: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    use crate::aggregation::HashAggError;
    let mut starts = per_window.keys();
    starts.sort_unstable();
    let finalize_ctx = ctx.merged_eval_ctx();
    for start in starts {
        // The window's table leaves the walk-owned cell just before its
        // finalize, so no pass can reach a table being finalized.
        let (stream, consumer_id) = per_window
            .take(&start)
            .ok_or_else(|| missing_group_table(name))?;
        // Finalize consumes this window's stream; unregister its
        // wrapper unconditionally afterward so the window's bytes leave
        // `sum_consumer_usage` whether finalize emitted rows or routed a
        // group failure to the DLQ. The state is gone either way.
        let result = stream.finalize(&finalize_ctx, out_rows);
        ctx.memory_budget.unregister_consumer(consumer_id);
        match result {
            Ok(()) => {}
            Err(HashAggError::Accumulator {
                transform,
                binding,
                source,
            }) => match ctx.config.error_handling.strategy {
                ErrorStrategy::FailFast => {
                    return Err(PipelineError::Accumulator {
                        transform,
                        binding,
                        source,
                    });
                }
                ErrorStrategy::Continue => {
                    emit_aggregate_finalize_dlq(
                        ctx,
                        name,
                        input,
                        output_schema,
                        AccumulatorFailure {
                            transform: &transform,
                            binding: &binding,
                            source: &source,
                        },
                        DlqFailureStamp::now(),
                    )?;
                }
            },
            Err(other) => return Err(other.into()),
        }
    }
    Ok(())
}

/// Route a late-arriving record to the DLQ as
/// `DlqErrorCategory::LateRecord`. The error detail carries the
/// window bounds in nanoseconds so a downstream reader can correlate
/// each late drop to the specific time bucket that had closed.
fn push_late_record(
    ctx: &mut ExecutorContext<'_>,
    transform: &str,
    record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
    bounds: crate::executor::time_window::WindowBounds,
) -> Result<(), PipelineError> {
    let source_name = source_name_arc_of(record);
    push_dlq(
        ctx,
        DlqEntry {
            source_row: row_num,
            category: clinker_core_types::dlq::DlqErrorCategory::LateRecord,
            error_message: format!(
                "time-window {transform}: record at event-time inside window \
                 [{}, {}) (nanos) which had already closed",
                bounds.start, bounds.end
            ),
            original_record: record.clone(),
            stage: Some(clinker_core_types::dlq::stage_time_window(transform)),
            route: None,
            trigger: true,
            source_name,
            triggering_field: None,
            triggering_value: None,
            failed_at: DlqFailureStamp::now(),
        },
    )
}

/// The accumulator that failed to finalize, and why.
struct AccumulatorFailure<'a> {
    transform: &'a str,
    binding: &'a str,
    source: &'a clinker_record::accumulator::AccumulatorError,
}

/// Emit an `AggregateFinalize` DLQ entry for an accumulator failure at
/// finalize-time. Shared by the strict per-document flush, the relaxed-CK
/// arm, and the tumbling/hopping/session windowed finalizers.
///
/// `records` carries the failure's source attribution: its first element
/// stamps the DLQ entry's `original_record` and `source_name`. The
/// per-document flush narrows it to a single record from the failing
/// document so the entry points at that document's file; the windowed and
/// relaxed-CK callers pass the whole batch (their failures span no single
/// document). Falls back to a synthetic record stamped with the node name
/// when `records` is empty (the failure has no real record to attribute to
/// a Source).
fn emit_aggregate_finalize_dlq(
    ctx: &mut ExecutorContext<'_>,
    name: &str,
    records: &[(Record, crate::executor::stream_event::SourceRowId)],
    output_schema: &SharedStorage<Schema>,
    failure: AccumulatorFailure<'_>,
    failed_at: DlqFailureStamp,
) -> Result<(), PipelineError> {
    let AccumulatorFailure {
        transform,
        binding,
        source,
    } = failure;
    let (synthetic, source_name) = if let Some((rec, _)) = records.first() {
        let sn = source_name_arc_of(rec);
        (rec.clone(), sn)
    } else {
        (
            Record::new(output_schema.clone(), Vec::new()),
            Arc::from(name),
        )
    };
    push_dlq(
        ctx,
        DlqEntry {
            source_row: crate::executor::stream_event::SourceRowId::synthetic(),
            category: clinker_core_types::dlq::DlqErrorCategory::AggregateFinalize,
            error_message: format!("aggregate {transform}.{binding}: {source}"),
            original_record: synthetic,
            stage: Some(clinker_core_types::dlq::stage_aggregate(name)),
            route: None,
            trigger: true,
            source_name,
            triggering_field: None,
            triggering_value: None,
            failed_at,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_record::{DocumentContext, Value};
    use cxl::eval::StableEvalContext;
    use cxl::parser::Parser;
    use cxl::plan::extract_aggregates;
    use cxl::resolve::pass::resolve_program;
    use cxl::typecheck::pass::{AggregateMode, type_check_with_mode};
    use cxl::typecheck::types::Type;
    use cxl::typecheck::{QualifiedField, Row};
    use indexmap::IndexMap;

    /// A disk-spill-unbounded arbitrator for the consumer-lifecycle tests, so
    /// the registry-count assertions never race an incidental spill. Mirrors
    /// the `aggregation::hash` spill-trigger test builder.
    fn test_arbitrator() -> Arc<crate::pipeline::memory::MemoryArbitrator> {
        Arc::new(crate::pipeline::memory::MemoryArbitrator::with_policy(
            0,
            0.8,
            0.70,
            crate::pipeline::memory::MemoryArbitrator::default_policy(),
        ))
    }

    /// Compile a strict-aggregate CXL snippet and assemble a
    /// [`DocAggregatorFactory`] over `arbitrator`, so the per-document
    /// consumer-lifecycle and zero-record-close branches can be driven without
    /// a full `ExecutorContext`. The compile pipeline mirrors the one the
    /// planner runs (`Parser` → resolve → typecheck → `extract_aggregates`);
    /// `group_by` empty selects the global-fold shape.
    fn build_factory(
        arbitrator: Arc<crate::pipeline::memory::MemoryArbitrator>,
        input_fields: &[(&str, Type)],
        group_by: &[&str],
        cxl_src: &str,
    ) -> DocAggregatorFactory {
        let parsed = Parser::parse(cxl_src);
        assert!(
            parsed.errors.is_empty(),
            "parse errors: {:?}",
            parsed.errors
        );
        let field_names: Vec<&str> = input_fields.iter().map(|(n, _)| *n).collect();
        let resolved =
            resolve_program(parsed.ast, &field_names, parsed.node_count).expect("resolve");
        let schema_map: IndexMap<QualifiedField, Type> = input_fields
            .iter()
            .map(|(n, t)| (QualifiedField::bare(*n), t.clone()))
            .collect();
        let row = Row::closed(schema_map, cxl::lexer::Span::new(0, 0));
        let mode = AggregateMode::GroupBy {
            group_by_fields: group_by.iter().map(|s| (*s).to_string()).collect(),
        };
        let typed = type_check_with_mode(resolved, &row, mode).expect("typecheck");
        let schema_names: Vec<String> =
            input_fields.iter().map(|(n, _)| (*n).to_string()).collect();
        let group_by_owned: Vec<String> = group_by.iter().map(|s| (*s).to_string()).collect();
        let compiled = Arc::new(
            extract_aggregates(&typed, &group_by_owned, &schema_names).expect("extract_aggregates"),
        );
        let output_schema = SharedStorage::from_arc(Arc::new(Schema::new(
            compiled
                .emits
                .iter()
                .map(|e| OwnedKey::from_box(e.output_name.clone()))
                .collect::<Vec<OwnedKey>>(),
        )));
        let spill_schema = aggregate_spill_schema(&compiled);
        let is_global_fold = compiled.group_by_fields.is_empty();
        DocAggregatorFactory {
            strategy: AggregateStrategy::Hash,
            input_order: Vec::new(),
            compiled,
            typed: Arc::new(typed),
            has_distinct: false,
            max_expansion: cxl::eval::DEFAULT_MAX_EXPANSION,
            output_schema,
            spill_schema,
            mem_limit: 512 * 1024 * 1024,
            spill_dir: Arc::from(std::env::temp_dir()),
            spill_compress: false,
            transform_name: Arc::from("test_agg"),
            arbitrator,
            is_global_fold,
        }
    }

    fn record_in_document(doc_id: DocumentId, tag: &str) -> Record {
        let schema = SharedStorage::from_arc(Arc::new(Schema::new(vec!["tag".into()])));
        let mut record = Record::new(schema, vec![Value::from(tag)]);
        record.set_doc_ctx(SharedStorage::from_arc(Arc::new(DocumentContext::new(
            doc_id,
            Arc::from("file.csv"),
            clinker_record::EnvelopeRecord::empty(),
        ))));
        record
    }

    /// `document_attribution_record` narrows the batch to the first record of
    /// the named document so a finalize-time DLQ entry is stamped with that
    /// document's record, not the batch's first.
    #[test]
    fn attribution_narrows_to_the_named_document() {
        let doc_a = DocumentId::next();
        let doc_b = DocumentId::next();
        let input = vec![
            (record_in_document(doc_a, "a0"), 0.into()),
            (record_in_document(doc_a, "a1"), 1.into()),
            (record_in_document(doc_b, "b0"), 2.into()),
            (record_in_document(doc_b, "b1"), 3.into()),
        ];

        // Document B narrows to B's first record, never A's.
        let attr_b = document_attribution_record(&input, doc_b);
        assert_eq!(
            attr_b.len(),
            1,
            "narrowed to a single representative record"
        );
        assert_eq!(
            attr_b[0].0.get("tag"),
            Some(&Value::from("b0")),
            "attribution points at document B's first record",
        );

        // Document A narrows to A's first record.
        let attr_a = document_attribution_record(&input, doc_a);
        assert_eq!(
            attr_a[0].0.get("tag"),
            Some(&Value::from("a0")),
            "attribution points at document A's first record",
        );
    }

    /// A document id absent from the batch (an empty closing document, or the
    /// cross-document leftover fold) falls back to the whole slice so the DLQ
    /// emitter keeps its first-record / node-name fallback.
    #[test]
    fn attribution_falls_back_to_whole_slice_when_document_absent() {
        let doc_a = DocumentId::next();
        let absent = DocumentId::next();
        let input = vec![
            (record_in_document(doc_a, "a0"), 0.into()),
            (record_in_document(doc_a, "a1"), 1.into()),
        ];

        let attr = document_attribution_record(&input, absent);
        assert_eq!(
            attr.len(),
            input.len(),
            "an absent document keeps the whole slice for the existing fallback",
        );

        // The empty-input case yields an empty slice (no record to attribute).
        let empty: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
        assert!(document_attribution_record(&empty, absent).is_empty());
    }

    /// A successful `DocAggregatorFactory::make` registers exactly one
    /// arbitrator consumer — the one whose id it returns — and only after the
    /// stream is built. This pins the register-after-construct ordering: the
    /// registry never gains an entry that no live table accounts for.
    #[test]
    fn factory_make_registers_exactly_one_consumer_for_the_built_table() {
        let arbitrator = test_arbitrator();
        let factory = build_factory(
            Arc::clone(&arbitrator),
            &[("amount", Type::Int)],
            &[],
            "emit total = sum(amount)\nemit n = count(*)",
        );
        assert_eq!(
            arbitrator.consumer_count(),
            0,
            "no consumer is registered before a table is built",
        );

        let (stream, consumer_id) = factory.make().expect("make builds a table");
        assert_eq!(
            arbitrator.consumer_count(),
            1,
            "make registers exactly one consumer for the live table",
        );

        // The returned id is the one that was registered: unregistering it
        // drains the registry back to empty, so no second/stranded entry hides
        // behind a different id.
        drop(stream);
        assert!(
            arbitrator.unregister_consumer(consumer_id).is_some(),
            "the returned id names the registered consumer",
        );
        assert_eq!(
            arbitrator.consumer_count(),
            0,
            "unregistering the returned id releases the sole entry",
        );
    }

    /// An aggregate error-exit (a mid-ingest `?` that leaves per-document
    /// tables live) must not strand their arbitrator consumers. Dropping
    /// `RegisteredTables` with tables still present — exactly what an early
    /// return does — fires the guard, which unregisters every open table's
    /// consumer. Regression guard for the `impl Drop for RegisteredTables`:
    /// remove it and the registry would keep both entries.
    #[test]
    fn error_exit_releases_open_document_table_consumers() {
        let arbitrator = test_arbitrator();
        let factory = build_factory(
            Arc::clone(&arbitrator),
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
        );
        assert_eq!(arbitrator.consumer_count(), 0);

        {
            let mut tables = RegisteredTables::new(Arc::clone(&arbitrator));
            // Two documents open concurrently — the state a mid-stream error
            // leaves behind (records ingested into several buckets, none
            // flushed yet).
            tables
                .entry_or_make(DocumentId::next(), &factory)
                .expect("build first document table");
            tables
                .entry_or_make(DocumentId::next(), &factory)
                .expect("build second document table");
            assert_eq!(
                arbitrator.consumer_count(),
                2,
                "each open document table registers its own consumer",
            );
            // `tables` drops here without flushing — the aggregate's error-exit
            // shape. The guard must release both consumers.
        }

        assert_eq!(
            arbitrator.consumer_count(),
            0,
            "the Drop guard releases every open table's consumer on error-exit",
        );
    }

    /// A global fold owes one defaulted row for a document that delivers a
    /// zero-record `DocumentClose` boundary (the mid-stream empty-document
    /// case no shipped source reader reaches today). The materialized flush
    /// force-opens a fresh table for the absent bucket, finalizes it to the
    /// fold's default (`sum` null, `count(*) == 0`), and releases the
    /// force-opened consumer afterward.
    #[test]
    fn mid_stream_zero_record_close_emits_global_fold_default_row() {
        let arbitrator = test_arbitrator();
        let factory = build_factory(
            Arc::clone(&arbitrator),
            &[("amount", Type::Int)],
            &[],
            "emit total = sum(amount)\nemit n = count(*)",
        );
        let mut tables = RegisteredTables::new(Arc::clone(&arbitrator));
        let stable = StableEvalContext::test_default();
        let finalize_ctx = EvalContext::test_default_borrowed(&stable);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();

        // The closing document contributed zero records, so `tables` has no
        // bucket for it. The global fold still owes its single defaulted row.
        let empty_doc = DocumentId::next();
        tables
            .flush_closing_document(empty_doc, &factory, &finalize_ctx, &mut out, |result| {
                result.map_err(Into::into)
            })
            .expect("flush the zero-record closing document");

        assert_eq!(
            out.len(),
            1,
            "a global fold emits exactly one defaulted row for a zero-record close",
        );
        assert_eq!(
            out[0].0.get("n"),
            Some(&Value::Integer(0)),
            "the defaulted row carries count(*) == 0",
        );
        assert_eq!(
            out[0].0.get("total"),
            Some(&Value::Null),
            "sum over no records is null in the defaulted row",
        );
        assert_eq!(
            arbitrator.consumer_count(),
            0,
            "the force-opened table's consumer is released once it finalizes",
        );
    }

    /// The grouped-fold control for the zero-record close: a grouped aggregate
    /// owns no group for an empty document, so its `DocumentClose` emits
    /// nothing and force-opens no table — the global-fold force-open must not
    /// fabricate a phantom grouped row.
    #[test]
    fn mid_stream_zero_record_close_emits_nothing_for_grouped_fold() {
        let arbitrator = test_arbitrator();
        let factory = build_factory(
            Arc::clone(&arbitrator),
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
        );
        let mut tables = RegisteredTables::new(Arc::clone(&arbitrator));
        let stable = StableEvalContext::test_default();
        let finalize_ctx = EvalContext::test_default_borrowed(&stable);
        let mut out: Vec<crate::aggregation::SortRow> = Vec::new();

        tables
            .flush_closing_document(
                DocumentId::next(),
                &factory,
                &finalize_ctx,
                &mut out,
                |result| result.map_err(Into::into),
            )
            .expect("flush the zero-record closing document");

        assert!(
            out.is_empty(),
            "a grouped fold emits nothing for a zero-record closing document, got {out:?}",
        );
        assert_eq!(
            arbitrator.consumer_count(),
            0,
            "a grouped zero-record close force-opens no table, so nothing is registered",
        );
    }

    #[test]
    fn factory_make_shares_spill_dir_and_transform_name_arcs() {
        let arbitrator = test_arbitrator();
        let mut factory = build_factory(
            Arc::clone(&arbitrator),
            &[("k", Type::String)],
            &["k"],
            "emit k = k\nemit n = count(*)",
        );

        let (first_hash, first_id) = factory.make().expect("build first hash stream");
        let (second_hash, second_id) = factory.make().expect("build second hash stream");
        match (&first_hash, &second_hash) {
            (
                crate::aggregation::AggregateStream::Hash(a),
                crate::aggregation::AggregateStream::Hash(b),
            ) => {
                let a_dir = a.spill_dir_arc_for_test().expect("hash spill_dir");
                let b_dir = b.spill_dir_arc_for_test().expect("hash spill_dir");
                assert!(
                    Arc::ptr_eq(a_dir, b_dir),
                    "per-document hash tables must share the factory's spill_dir Arc",
                );
                assert!(
                    Arc::ptr_eq(
                        a.transform_name_arc_for_test(),
                        b.transform_name_arc_for_test()
                    ),
                    "per-document hash tables must share the factory's transform_name Arc",
                );
            }
            _ => panic!("expected hash aggregate streams"),
        }
        drop(first_hash);
        drop(second_hash);
        arbitrator.unregister_consumer(first_id);
        arbitrator.unregister_consumer(second_id);

        factory.strategy = AggregateStrategy::Streaming;
        let (first_stream, first_stream_id) = factory.make().expect("build first streaming stream");
        let (second_stream, second_stream_id) =
            factory.make().expect("build second streaming stream");
        match (&first_stream, &second_stream) {
            (
                crate::aggregation::AggregateStream::Streaming(a),
                crate::aggregation::AggregateStream::Streaming(b),
            ) => {
                assert!(
                    Arc::ptr_eq(
                        a.transform_name_arc_for_test(),
                        b.transform_name_arc_for_test()
                    ),
                    "per-document streaming tables must share the factory's transform_name Arc",
                );
            }
            _ => panic!("expected streaming aggregate streams"),
        }
        drop(first_stream);
        drop(second_stream);
        arbitrator.unregister_consumer(first_stream_id);
        arbitrator.unregister_consumer(second_stream_id);
    }
}
