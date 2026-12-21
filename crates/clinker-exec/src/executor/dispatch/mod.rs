//! Top-level DAG dispatcher.
//!
//! [`dispatch_plan_node`] reads `current_dag.graph[node_idx]` and routes
//! the node to its executor arm — Source materialization, Transform projection,
//! Route fan-out, Merge concatenation, Sort enforcement, Aggregation,
//! Combine, Composition pass-through, and Output writing. Mutable per-walk
//! state (node buffers, counters, DLQ, timers, output writers, output errors,
//! the visited-source set for the dual-counter semantic) lives on
//! [`ExecutorContext`]; immutable plan-time state (config, artifacts, run
//! params, the current DAG) is borrowed.
//!
//! The free-function shape is the entry point composition body recursion
//! will reuse: a body walk constructs an `ExecutorContext` whose
//! `current_dag` borrows the body's mini-DAG and feeds nodes through the
//! same dispatcher, mirroring DataFusion's `RecursiveQueryExec` pattern
//! where `recursive_term.execute(partition, Arc::clone(&task_context))`
//! re-enters the same execution loop with a different plan.

use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::ExecutionPlanDag;
use clinker_plan::plan::execution::PlanNode;
use node_buffer::service_node_buffer_spill_requests;
use petgraph::graph::NodeIndex;
#[cfg(feature = "test-utils")]
use std::sync::Mutex;
#[cfg(feature = "test-utils")]
use std::sync::OnceLock;

/// Re-export of the correlation-buffer commit entry point, relocated to
/// [`crate::executor::correlation_dispatch`]. The commit subtree reaches it
/// through this module path, so the re-export preserves that surface.
pub(crate) use crate::executor::correlation_dispatch::commit_correlation_buffers;

mod context;
mod dlq;
mod fused;
mod node_buffer;

pub(crate) use dlq::AccountedRow;
pub(crate) use dlq::ConsumedSourceEvent;
pub(crate) use dlq::DlqAccounts;
pub(crate) use dlq::DlqCaptureMark;
pub(crate) use dlq::DlqFunnel;
pub(crate) use dlq::DlqWalkState;
pub(crate) use dlq::MERGED_SOURCE_FILE;
pub(crate) use dlq::MERGED_SOURCE_NAME;
pub(crate) use dlq::TypeErrorPopulation;
pub(crate) use dlq::advance_cursor;
pub(crate) use dlq::buffer_key_for_record;
pub(crate) use dlq::consume_source_event;
pub(crate) use dlq::dispatch_transform_eval_error;
pub(crate) use dlq::publish_record_progress;
pub(crate) use dlq::push_dlq;
pub(crate) use dlq::push_write_error;
pub(crate) use dlq::sink_collision_dlq_entry;
pub(crate) use dlq::source_file_arc_of;
pub(crate) use dlq::source_file_path_of;
pub(crate) use dlq::source_name_arc_of;
pub(crate) use dlq::source_name_of;

pub(crate) use context::CommitStepPath;
pub(crate) use context::CorrelationGroupBuffer;
pub(crate) use context::CorrelationRecordSlot;
pub(crate) use context::ExecutorContext;
pub(crate) use context::NodeBufferKey;
pub(crate) use context::NodeBufferReaderLedger;
pub(crate) use context::RetainedAggregatorState;
pub(crate) use context::mapping_probe;

pub(crate) use node_buffer::NodeBufferAdmission;
#[cfg(test)]
pub(crate) use node_buffer::NodeBufferInput;
#[cfg(test)]
pub(crate) use node_buffer::NodeBufferSpillSweep;
pub(crate) use node_buffer::ResidentSlotSpill;
pub(crate) use node_buffer::SlotSpillResult;
pub(crate) use node_buffer::admit_node_buffer;
pub(crate) use node_buffer::admit_node_buffer_transferred;
pub(crate) use node_buffer::admit_node_buffer_with_prior_owner;
pub(crate) use node_buffer::admit_node_buffer_with_readers;
pub(crate) use node_buffer::crosses_into_deferred_consumer;
pub(crate) use node_buffer::declare_node_buffer_readers;
pub(crate) use node_buffer::drain_node_buffer_slot;
#[cfg(test)]
pub(crate) use node_buffer::estimate_node_buffer_bytes;
pub(crate) use node_buffer::estimate_node_buffer_unaccounted_bytes;
pub(crate) use node_buffer::missing_node_buffer_input_error;
pub(crate) use node_buffer::node_buffer_spill_allowed;
#[cfg(test)]
pub(crate) use node_buffer::pair_streaming_hop;
pub(crate) use node_buffer::park_cross_region;
pub(crate) use node_buffer::planned_materialized_reader_counts;
pub(crate) use node_buffer::project_rows_to_buffer_schema;
pub(crate) use node_buffer::publish_node_buffer_view;
pub(crate) use node_buffer::require_node_buffer_input;
pub(crate) use node_buffer::require_node_buffer_input_transferred;
pub(crate) use node_buffer::require_single_input_node_buffer_slot;
#[cfg(test)]
pub(crate) use node_buffer::service_pending_node_buffer_spills;
#[cfg(test)]
pub(crate) use node_buffer::shared_node_buffer_read;
pub(crate) use node_buffer::single_input_node_buffer_key;
pub(crate) use node_buffer::tee_emit_to_region_input_buffers;
pub(crate) use node_buffer::validate_completed_node_buffer_scope;

pub(crate) use fused::FusedMergeOutput;
pub(crate) use fused::MergeStreamHandoff;
pub(crate) use fused::build_engine_stamped_tail;
pub(crate) use fused::canonicalize_to_source_schema;
pub(crate) use fused::finalize_node_rooted_windows;
pub(crate) use fused::merge_fused_interleave;
pub(crate) use fused::seed_source_vars_for_record;
pub(crate) use fused::stream_linear_producer_emit;
pub(crate) use fused::transform_fused_consume;

#[cfg(feature = "test-utils")]
const DISPATCH_FAULT_TARGET_MAX_BYTES: usize = 256;

#[cfg(feature = "test-utils")]
#[derive(Default)]
struct DispatchFaultState {
    next_id: u64,
    armed: Option<ArmedDispatchFault>,
}

#[cfg(feature = "test-utils")]
struct ArmedDispatchFault {
    id: u64,
    dispatcher: DispatchFaultKind,
    target_node: String,
}

#[cfg(feature = "test-utils")]
#[derive(Clone, Copy)]
enum DispatchFaultKind {
    Route,
    Aggregation,
    Source,
    Transform,
    Composition,
    Combine,
    Merge,
    Sort,
    Envelope,
    Sink,
    Cull,
    Reshape,
}

#[cfg(feature = "test-utils")]
impl DispatchFaultKind {
    fn from_dispatcher(dispatcher: &str) -> Option<Self> {
        match dispatcher {
            "dispatch_route" => Some(Self::Route),
            "dispatch_aggregation" => Some(Self::Aggregation),
            "dispatch_source" => Some(Self::Source),
            "dispatch_transform" => Some(Self::Transform),
            "dispatch_composition" => Some(Self::Composition),
            "dispatch_combine" => Some(Self::Combine),
            "dispatch_merge" => Some(Self::Merge),
            "dispatch_sort" => Some(Self::Sort),
            "dispatch_envelope" => Some(Self::Envelope),
            "dispatch_sink" => Some(Self::Sink),
            "dispatch_cull" => Some(Self::Cull),
            "dispatch_reshape" => Some(Self::Reshape),
            _ => None,
        }
    }
}

#[cfg(feature = "test-utils")]
static DISPATCH_FAULT: OnceLock<Mutex<DispatchFaultState>> = OnceLock::new();

/// Run-scoped owner for one process-local dispatch mismatch fault.
///
/// This seam exists only with `test-utils`, rejects concurrent arms, and is
/// consumed exactly once when the named logical node reaches the dispatcher.
/// Dropping an unconsumed guard disarms only the generation it created.
#[cfg(feature = "test-utils")]
#[doc(hidden)]
pub struct DispatchFaultGuard {
    id: u64,
}

#[cfg(feature = "test-utils")]
impl DispatchFaultGuard {
    /// Route one matching node through a selected dispatcher guard.
    pub fn dispatch_mismatch_once(
        dispatcher: &str,
        target_node: impl Into<String>,
    ) -> Result<Self, &'static str> {
        let dispatcher = DispatchFaultKind::from_dispatcher(dispatcher)
            .ok_or("dispatch fault names an unsupported dispatcher")?;
        let target_node = target_node.into();
        if target_node.is_empty() || target_node.len() > DISPATCH_FAULT_TARGET_MAX_BYTES {
            return Err("dispatch fault target is outside its byte bound");
        }
        let mut state = dispatch_fault_state();
        if state.armed.is_some() {
            return Err("a dispatch fault is already armed");
        }
        state.next_id = state
            .next_id
            .checked_add(1)
            .ok_or("dispatch fault generation is exhausted")?;
        let id = state.next_id;
        state.armed = Some(ArmedDispatchFault {
            id,
            dispatcher,
            target_node,
        });
        Ok(Self { id })
    }

    /// Route one matching non-Route node through the Route dispatcher guard.
    pub fn route_mismatch_once(target_node: impl Into<String>) -> Result<Self, &'static str> {
        Self::dispatch_mismatch_once("dispatch_route", target_node)
    }
}

#[cfg(feature = "test-utils")]
impl Drop for DispatchFaultGuard {
    fn drop(&mut self) {
        let mut state = dispatch_fault_state();
        if state
            .armed
            .as_ref()
            .is_some_and(|fault| fault.id == self.id)
        {
            state.armed = None;
        }
    }
}

#[cfg(feature = "test-utils")]
fn dispatch_fault_state() -> std::sync::MutexGuard<'static, DispatchFaultState> {
    DISPATCH_FAULT
        .get_or_init(|| Mutex::new(DispatchFaultState::default()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[cfg(feature = "test-utils")]
fn take_dispatch_mismatch_fault(node: &PlanNode) -> Option<DispatchFaultKind> {
    let mut state = dispatch_fault_state();
    let dispatcher = state
        .armed
        .as_ref()
        .filter(|fault| fault.target_node == node.name())
        .map(|fault| fault.dispatcher);
    if dispatcher.is_some() {
        state.armed = None;
    }
    dispatcher
}

/// Execute one DAG node by routing it to its arm.
///
/// Reads the node by `node_idx` from `current_dag.graph` and dispatches on
/// `PlanNode` variant. Each arm reads from and writes to the node-buffer
/// slots in the walk reclaim set and updates the cumulative counters /
/// timers. Errors short-circuit only for invariant violations and
/// `ErrorStrategy::FailFast` runtime failures;
/// per-record DLQ-able errors go through [`push_dlq`] under `Continue`.
/// Output sink errors are collected into `ctx.output_errors` instead of
/// short-circuiting so sibling outputs still get their chance to fail (and be
/// reported) — the caller aggregates after the walk.
///
/// While the arm runs, governed allocations on the walk are charged to the
/// node's own first registered consumer when it has one, so a reclaim they
/// start elects that node's state last; the previous walk requester is
/// restored afterwards, unless it unregistered while the arm ran. A spill a
/// reclaim pass could not complete during the arm fails the node with that
/// spill's error, ahead of whatever the arm returned (see
/// [`settle_reclaim_slot`]).
pub(crate) fn dispatch_plan_node(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
) -> Result<(), PipelineError> {
    let node = current_dag.graph.node_weight(node_idx);
    let node_consumer = node.and_then(|node| ctx.memory_budget.first_node_consumer(node.name()));
    let previous = ctx.memory_budget.set_walk_requester(node_consumer);
    let result = dispatch_plan_node_arm(ctx, current_dag, node_idx);
    ctx.memory_budget.set_walk_requester(previous);
    settle_reclaim_slot(
        &ctx.memory_budget,
        node.map_or("", |node| node.name()),
        result,
    )
}

/// The result of `node`'s dispatch turn, given the reclaim slot. Runs on the
/// walk's thread, once the turn's arm has returned.
///
/// A spill a reclaim pass could not complete while the turn ran fails the
/// node with that spill's error, ahead of whatever the arm returned: it is
/// earlier in data order, since the request that met it saw only a
/// shortfall and the arm went on from there. An error of the arm's own that
/// it replaces is logged with the node's name, unless it is the run's
/// cancellation, which is not a failure; it is never dropped silently.
pub(crate) fn settle_reclaim_slot(
    arbitrator: &crate::pipeline::memory::MemoryArbitrator,
    node: &str,
    result: Result<(), PipelineError>,
) -> Result<(), PipelineError> {
    match (arbitrator.take_reclaim_failure(), result) {
        (Some(failure), Err(arm)) => {
            if !super::preparation::is_explicit_cancellation(&arm) {
                tracing::warn!(
                    node,
                    error = %arm,
                    "this step also failed, after a spill a reclaim pass started for it had \
                     failed; the run reports the spill's failure"
                );
            }
            Err(failure)
        }
        (Some(failure), Ok(())) => Err(failure),
        (None, result) => result,
    }
}

fn dispatch_plan_node_arm(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
) -> Result<(), PipelineError> {
    // Every node runs on the walk that owns this context's reclaim set; a
    // reclaim started from a governed allocation in any arm relies on it.
    debug_assert_eq!(
        crate::pipeline::memory::walk::thread_role(&ctx.memory_budget),
        crate::pipeline::memory::walk::ThreadRole::Walk,
        "a plan node was dispatched off the run's walk"
    );
    debug_assert!(
        crate::pipeline::memory::walk::walk_reclaim_set(&ctx.memory_budget)
            .is_some_and(|installed| std::rc::Rc::ptr_eq(&installed, &ctx.walk_reclaim)),
        "the walk frame installed for this run does not own this context's reclaim set"
    );
    // Service any spill requests the arbitrator flagged on resident slots at
    // a prior admission boundary before doing this node's work, so an
    // elected victim actually frees its memory instead of only carrying a
    // flag no one reads.
    service_node_buffer_spill_requests(ctx, current_dag)?;
    // Single deferred-region guard: skip every non-producer member on
    // the forward pass so the producer's narrow emit can be parked for
    // commit-time replay. The flag flips when the commit-time deferred
    // dispatcher walks the same arms on post-recompute aggregate emits.
    // One guard, two pass modes — the architectural payoff of routing
    // both passes through the same operator arms.
    if !ctx.in_deferred_dispatch && current_dag.is_deferred_consumer(node_idx) {
        return Ok(());
    }
    // Streaming-ingest producer short-circuit. A producer feeding a
    // streaming-ingest Aggregate runs inside that Aggregate's dispatch turn
    // (on the main thread, streaming into the bounded channel a scoped
    // ingest thread drains), so its own topo turn is a no-op — mirroring the
    // streaming-Output producer-stays / consumer-no-ops split, inverted. The
    // composition-body guard matches `take_streaming_sender`: a body
    // operator's index can collide with a top-level producer's, and only the
    // top-level plan installs ingest edges.
    if ctx.current_body_node_input_refs.is_none()
        && ctx.streaming_aggregate_ingest_edges.contains_key(&node_idx)
    {
        return Ok(());
    }
    // Streaming-probe producer short-circuit. A driver (probe-side)
    // producer feeding a streaming-probe Combine runs inside that Combine's
    // dispatch turn — the Combine materializes its build-side hash table on
    // the main thread, spawns the probe consumer on its own thread, then
    // redispatches this driver producer to stream into the bounded channel.
    // So the driver's own topo turn is a no-op here. Same composition-body
    // guard as the Aggregate-ingest short-circuit: only the top-level plan
    // installs probe edges.
    if ctx.current_body_node_input_refs.is_none()
        && ctx.streaming_combine_probe_edges.contains_key(&node_idx)
    {
        return Ok(());
    }
    let node = current_dag.graph[node_idx].clone();
    #[cfg(feature = "test-utils")]
    if let Some(dispatcher) = take_dispatch_mismatch_fault(&node) {
        return match dispatcher {
            DispatchFaultKind::Route => {
                crate::executor::route_dispatch::dispatch_route(ctx, current_dag, node_idx, &node)
            }
            DispatchFaultKind::Aggregation => {
                crate::executor::aggregate_dispatch::dispatch_aggregation(
                    ctx,
                    current_dag,
                    node_idx,
                    &node,
                )
            }
            DispatchFaultKind::Source => {
                crate::executor::source_dispatch::dispatch_source(ctx, current_dag, node_idx, &node)
            }
            DispatchFaultKind::Transform => {
                crate::executor::transform_dispatch::dispatch_transform(
                    ctx,
                    current_dag,
                    node_idx,
                    &node,
                )
            }
            DispatchFaultKind::Composition => {
                crate::executor::composition_dispatch::dispatch_composition(
                    ctx,
                    current_dag,
                    node_idx,
                    &node,
                )
            }
            DispatchFaultKind::Combine => crate::executor::combine_dispatch::dispatch_combine(
                ctx,
                current_dag,
                node_idx,
                &node,
            ),
            DispatchFaultKind::Merge => {
                crate::executor::merge_dispatch::dispatch_merge(ctx, current_dag, node_idx, &node)
            }
            DispatchFaultKind::Sort => {
                crate::executor::sort_dispatch::dispatch_sort(ctx, current_dag, node_idx, &node)
            }
            DispatchFaultKind::Envelope => crate::executor::envelope_dispatch::dispatch_envelope(
                ctx,
                current_dag,
                node_idx,
                &node,
            ),
            DispatchFaultKind::Sink => {
                crate::executor::sink_dispatch::dispatch_sink(ctx, current_dag, node_idx, &node)
            }
            DispatchFaultKind::Cull => {
                crate::executor::cull_dispatch::dispatch_cull(ctx, current_dag, node_idx, &node)
            }
            DispatchFaultKind::Reshape => crate::executor::reshape_dispatch::dispatch_reshape(
                ctx,
                current_dag,
                node_idx,
                &node,
            ),
        };
    }
    match node {
        PlanNode::Source { .. } => {
            crate::executor::source_dispatch::dispatch_source(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Transform { .. } => {
            crate::executor::transform_dispatch::dispatch_transform(
                ctx,
                current_dag,
                node_idx,
                &node,
            )?;
        }

        PlanNode::Route { .. } => {
            crate::executor::route_dispatch::dispatch_route(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Merge { .. } => {
            crate::executor::merge_dispatch::dispatch_merge(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Sort { .. } => {
            crate::executor::sort_dispatch::dispatch_sort(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Aggregation { .. } => {
            crate::executor::aggregate_dispatch::dispatch_aggregation(
                ctx,
                current_dag,
                node_idx,
                &node,
            )?;
        }

        PlanNode::Sink { .. } => {
            if matches!(
                ctx.run_policy.preview(),
                crate::executor::PreviewPolicy::ConfigOnly
            ) {
                return Err(PipelineError::Internal {
                    op: "run-policy",
                    node: node.name().to_string(),
                    detail: "config-only policy reached Sink dispatch".to_string(),
                });
            }
            crate::executor::sink_dispatch::dispatch_sink(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Reshape { .. } => {
            crate::executor::reshape_dispatch::dispatch_reshape(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Cull { .. } => {
            crate::executor::cull_dispatch::dispatch_cull(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::Envelope { .. } => {
            crate::executor::envelope_dispatch::dispatch_envelope(
                ctx,
                current_dag,
                node_idx,
                &node,
            )?;
        }

        PlanNode::Composition { .. } => {
            crate::executor::composition_dispatch::dispatch_composition(
                ctx,
                current_dag,
                node_idx,
                &node,
            )?;
        }

        PlanNode::Combine { .. } => {
            crate::executor::combine_dispatch::dispatch_combine(ctx, current_dag, node_idx, &node)?;
        }

        PlanNode::CorrelationCommit { .. } => {
            crate::executor::correlation_dispatch::dispatch_correlation_commit(ctx, current_dag)?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod dlq_capture_tests {
    use super::*;
    use crate::executor::stream_event::SourceRowId;
    use crate::executor::{DlqEntry, DlqFailureStamp};
    use clinker_plan::plan::{EntityRef, PlanNodeId};
    use clinker_record::owned_storage::SharedStorage;
    use clinker_record::{PipelineCounters, Record, Value};
    use std::collections::HashMap;
    use std::sync::Arc;

    fn row(ordinal: u64) -> SourceRowId {
        SourceRowId::new(PlanNodeId::new(0), ordinal)
    }

    fn entry(ordinal: u64) -> DlqEntry {
        let schema =
            SharedStorage::from_arc(Arc::new(clinker_record::Schema::new(vec!["id".into()])));
        DlqEntry {
            source_row: row(ordinal),
            category: clinker_core_types::dlq::DlqErrorCategory::TypeCoercionFailure,
            error_message: "bad".to_string(),
            original_record: Record::new(schema, vec![Value::Integer(ordinal as i64)]),
            stage: Some("transform:t".to_string()),
            route: None,
            trigger: true,
            source_name: Arc::from("src"),
            triggering_field: None,
            triggering_value: None,
            failed_at: DlqFailureStamp::now(),
        }
    }

    /// The run-scoped state a push updates, owned by the test.
    struct Accounts {
        counters: PipelineCounters,
        dlq_per_source: HashMap<Arc<str>, u64>,
        total_per_source: HashMap<Arc<str>, u64>,
    }

    impl Accounts {
        fn new() -> Self {
            Self {
                counters: PipelineCounters::default(),
                dlq_per_source: HashMap::new(),
                total_per_source: HashMap::new(),
            }
        }

        fn push(&mut self, state: &mut DlqWalkState<'_>, ordinal: u64) {
            let mut accounts = DlqAccounts {
                counters: &mut self.counters,
                dlq_per_source: &mut self.dlq_per_source,
                total_per_source: &self.total_per_source,
                config: None,
            };
            state
                .push(entry(ordinal), &mut accounts)
                .expect("a dead letter with no destination is counted");
        }
    }

    fn take(state: &mut DlqWalkState<'_>, mark: DlqCaptureMark) -> Vec<SourceRowId> {
        let mut rows = Vec::new();
        state.take_capture(mark, |source_row| rows.push(source_row));
        rows
    }

    #[test]
    fn commit_capture_is_empty_between_dispatch_calls() {
        let mut state = DlqWalkState::open(None, None).expect("no layout opens");
        let mut accounts = Accounts::new();

        // A push outside any dispatch call is counted and never captured.
        accounts.push(&mut state, 1);
        let mark = state.arm_capture();
        accounts.push(&mut state, 2);
        accounts.push(&mut state, 3);
        assert_eq!(take(&mut state, mark), vec![row(2), row(3)]);

        accounts.push(&mut state, 4);
        let mark = state.arm_capture();
        assert_eq!(
            take(&mut state, mark),
            Vec::<SourceRowId>::new(),
            "the ids of one call never reach the next"
        );
        assert_eq!(accounts.counters.dlq_count, 4, "every push counts");
    }

    #[test]
    fn nested_commit_capture_keeps_inner_rows_for_the_outer_call() {
        let mut state = DlqWalkState::open(None, None).expect("no layout opens");
        let mut accounts = Accounts::new();

        let outer = state.arm_capture();
        accounts.push(&mut state, 1);
        let inner = state.arm_capture();
        accounts.push(&mut state, 2);
        assert_eq!(take(&mut state, inner), vec![row(2)]);
        accounts.push(&mut state, 3);
        assert_eq!(
            take(&mut state, outer),
            vec![row(1), row(2), row(3)],
            "a call nested in a dispatch call still counts toward the outer call"
        );
        let mark = state.arm_capture();
        assert_eq!(take(&mut state, mark), Vec::<SourceRowId>::new());
    }
}

#[cfg(test)]
mod correlation_group_overflow_tests {
    use super::*;
    use crate::executor::DlqFailureStamp;

    #[test]
    fn the_overflow_is_stamped_once_when_the_count_first_passes_the_cap() {
        let mut group = CorrelationGroupBuffer::default();
        group.admit_entry(2);
        group.admit_entry(2);
        assert!(group.overflowed_at.is_none(), "two entries fit a cap of 2");
        group.admit_entry(2);
        let crossing = group.overflowed_at.expect("the third entry crosses");
        group.admit_entry(2);
        assert_eq!(group.overflowed_at, Some(crossing), "later entries keep it");
        assert_eq!(group.held_entries, 4);

        let mut unbounded = CorrelationGroupBuffer::default();
        for _ in 0..10 {
            unbounded.admit_entry(0);
        }
        assert!(unbounded.overflowed_at.is_none(), "a cap of 0 never fires");
    }

    #[test]
    fn folding_overflows_keeps_the_earlier_crossing() {
        let earlier = DlqFailureStamp::now();
        let later = DlqFailureStamp::now();

        let mut group = CorrelationGroupBuffer::default();
        group.note_overflow(None, 7);
        assert!(group.overflowed_at.is_none());
        assert_eq!(
            group.held_entries, 0,
            "a view that did not overflow adds no count"
        );
        group.note_overflow(Some(later), 3);
        assert_eq!(group.overflowed_at, Some(later));
        assert_eq!(group.held_entries, 3);
        group.note_overflow(Some(earlier), 2);
        assert_eq!(group.overflowed_at, Some(earlier));
        assert_eq!(group.held_entries, 3, "the larger count is kept");
        group.note_overflow(Some(later), 1);
        assert_eq!(group.overflowed_at, Some(earlier));
        group.note_overflow(None, 9);
        assert_eq!(group.overflowed_at, Some(earlier));
        assert_eq!(group.held_entries, 3);
    }
}

#[cfg(test)]
mod output_admission_ownership_tests {
    use super::*;
    use crate::executor::batch_handoff::StreamingReservation;
    use crate::executor::node_buffer::NodeBuffer;
    use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator, NoOpPolicy};
    use clinker_record::owned_storage::SharedStorage;
    use clinker_record::{Record, Value};
    use std::sync::Arc;

    fn test_label(node: &str) -> clinker_plan::runtime_error::ConsumerLabel {
        clinker_plan::runtime_error::ConsumerLabel {
            node: node.to_string(),
            surface: clinker_plan::runtime_error::MemorySurface::SortBuffer,
        }
    }

    #[test]
    fn output_admission_prior_owner_survives_rejection_and_spill_failure() {
        for mode in ["unused", "adopt", "spill-failure"] {
            let budget = Arc::new(MemoryArbitrator::with_policy(
                1024 * 1024,
                0.8,
                0.7,
                Box::new(NoOpPolicy),
            ));
            let prior_handle = ConsumerHandle::new();
            let prior_id = budget
                .register_consumer(
                    Arc::new(crate::pipeline::sort_buffer::SortConsumer::new(
                        prior_handle.clone(),
                    )),
                    prior_handle.clone(),
                    test_label("sorted"),
                )
                .expect("a fresh handle registers");
            // This unrelated portion must survive release of the output token.
            prior_handle.add_bytes(7);
            let schema = SharedStorage::from_arc(Arc::new(clinker_record::Schema::new(vec![
                "value".into(),
            ])));
            let rows = vec![(
                Record::new(schema, vec![Value::String("retained".into())]),
                0u64.into(),
            )];
            let bytes = estimate_node_buffer_bytes(&rows);
            let owner = StreamingReservation::retain(prior_handle.clone(), bytes);
            let mut owned = NodeBufferAdmission::with_prior_owner(rows, Vec::new(), Some(owner));
            assert_eq!(prior_handle.bytes(), bytes + 7);
            if mode == "unused" {
                // The admission reader checks may reject/drop before a new
                // registration exists. Data and its token stay in one owner.
                drop(owned);
            } else {
                let next = ConsumerHandle::new();
                let next_id = budget
                    .register_consumer(
                        Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
                            next.clone(),
                        )),
                        next.clone(),
                        test_label("output"),
                    )
                    .expect("a fresh handle registers");
                owned.charge_to(&next, bytes);
                owned.release_prior();
                assert_eq!(next.bytes(), bytes);
                assert_eq!(prior_handle.bytes(), 7);
                assert_eq!(budget.sum_consumer_usage(), bytes + 7);
                assert_eq!(
                    budget.peak_consumer_usage(),
                    bytes + 7,
                    "local peak sampling must not record duplicate ownership"
                );
                let NodeBufferAdmission { rows, puncts, .. } = owned;
                if mode == "spill-failure" {
                    let root = tempfile::tempdir().unwrap();
                    let missing = root.path().join("missing");
                    let result = crate::executor::node_buffer_spill::spill_node_buffer(
                        rows,
                        Some(&missing),
                        false,
                    );
                    assert!(
                        result.is_err(),
                        "failed spill consumes and releases its input rows"
                    );
                } else {
                    let buffer = NodeBuffer::memory_from_records_and_puncts(rows, puncts);
                    assert_eq!(next.bytes(), bytes);
                    drop(buffer);
                }
                next.set_bytes(0);
                budget.unregister_consumer(next_id);
            }
            assert_eq!(
                prior_handle.bytes(),
                7,
                "only the owned output portion is released"
            );
            prior_handle.sub_bytes(7);
            budget.unregister_consumer(prior_id);
            assert_eq!(budget.consumer_count(), 0);
            assert_eq!(budget.sum_consumer_usage(), 0);
        }
    }
}
