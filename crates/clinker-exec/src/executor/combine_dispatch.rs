//! `PlanNode::Combine` dispatch arm.
//!
//! Holds the N-ary combine executor body lifted out of
//! [`crate::executor::dispatch::dispatch_plan_node`]: strategy selection
//! (inline hash build/probe, grace-hash, sort-merge, IEJoin), build/probe
//! orchestration, the per-driver match/emit loop, and the recoverable
//! output-row error path. The dispatcher's `Combine` arm is a single
//! delegating call into [`dispatch_combine`].

use clinker_record::owned_storage::{OwnedKey, OwnedMap, OwnedValues, SharedStorage};
use std::collections::HashMap;
use std::sync::Arc;

use clinker_record::{Record, Value};
use cxl::eval::{EvalResult, ProgramEvaluator, SkipReason};
use cxl::typecheck::TypedProgram;
use indexmap::IndexMap;
use petgraph::Direction;
use petgraph::graph::NodeIndex;

use crate::executor::dispatch::{
    ExecutorContext, NodeBufferKey, admit_node_buffer, advance_cursor, declare_node_buffer_readers,
    drain_node_buffer_slot, finalize_node_rooted_windows, node_buffer_spill_allowed,
    require_node_buffer_input, source_file_arc_of, source_name_arc_of, stream_linear_producer_emit,
    tee_emit_to_region_input_buffers,
};
use crate::executor::held_dead_letters::{HeldRows, HeldRowsRun};
use crate::executor::schema_check::check_input_schema;
use crate::executor::{
    DlqEntry, DlqFailureStamp, NullStorage, stage_metrics, widen_record_to_schema,
};
use crate::pipeline::combine::MatchedBuildFailure;
use crate::pipeline::combine_verdict::{
    Admit, DriverScan, DriverVerdict, MissToken, PredicateOutcome, eval_predicate,
};
use crate::pipeline::iejoin::RecordOrder;
use clinker_plan::config::ErrorStrategy;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{
    ExecutionPlanDag, OutputOrderPromise, PlanNode, assert_order_contract, matches_upstream_name,
};
use clinker_plan::runtime_error::{ConsumerLabel, MemorySurface};

/// Cap on matches collected per driver row under `match: collect` before
/// truncation. 10K mirrors the module constants in `pipeline/combine.rs`
/// and aligns with DataFusion's collect-list bound.
const COLLECT_PER_GROUP_CAP: usize = 10_000;

#[cfg(test)]
mod output_ownership_tests {
    use clinker_record::owned_storage::SharedStorage;

    /// An output drain that fails reading a later row first hands the step
    /// it streams into every row it produced before the failure, then
    /// reports the failure; the rows still in its pending batch are not
    /// dropped.
    #[test]
    fn an_output_drain_delivers_its_pending_rows_before_a_read_failure() {
        use crate::executor::stream_event::StreamEvent;
        use crate::executor::stream_hop::HopMessage;
        use clinker_plan::error::PipelineError;
        use clinker_record::{Record, Schema, Value};
        let schema = SharedStorage::from_arc(std::sync::Arc::new(Schema::new(vec!["v".into()])));
        let row = |v: i64| Record::new(schema.clone(), vec![Value::Integer(v)]);
        let resources = clinker_format::preparation::MemoryOnlyResources::new(
            std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
        );
        let charge = crate::executor::batch_handoff::StreamingChargeHandle::new(
            crate::pipeline::memory::ConsumerHandle::new(),
            std::sync::Arc::new(crate::pipeline::memory::MemoryArbitrator::with_policy(
                1024 * 1024,
                0.8,
                0.7,
                Box::new(crate::pipeline::memory::NoOpPolicy),
            )),
            std::sync::Arc::from(std::path::Path::new(".")),
            "joined".into(),
            false,
            clinker_plan::config::CompressMode::Off,
            8,
            resources.resources().allocation().clone(),
            crate::pipeline::shutdown::FailureStop::default(),
        );
        let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
        let rows = super::OutputDrainRows::Scripted(
            vec![
                Ok((row(1), 1u64.into())),
                Ok((row(2), 2u64.into())),
                Err(PipelineError::Internal {
                    op: "test",
                    node: "joined".into(),
                    detail: "spill run read failed".into(),
                }),
            ]
            .into_iter(),
        );
        let result =
            super::stream_block_band_rows(&tx, 8, "joined", rows, Vec::new(), &charge, None);
        drop(tx);
        assert!(
            matches!(&result, Err(PipelineError::Internal { detail, .. }) if detail == "spill run read failed"),
            "the drain reports its read failure: {result:?}"
        );
        let delivered: Vec<i64> = rx
            .iter()
            .flat_map(|message| match message {
                HopMessage::Events(events) => events,
                other => panic!("unexpected message {other:?}"),
            })
            .map(|event| match event {
                StreamEvent::Record(record, _) => match record.values()[0] {
                    Value::Integer(v) => v,
                    ref other => panic!("unexpected value {other:?}"),
                },
                other => panic!("unexpected event {other:?}"),
            })
            .collect();
        assert_eq!(
            delivered,
            vec![1, 2],
            "the rows before the failure are delivered in order"
        );
    }
    #[test]
    fn output_drain_excludes_only_local_grants_and_retains_vector_capacity() {
        use clinker_format::preparation::MemoryOnlyResources;
        use clinker_record::owned_storage::OwnedValues;
        use clinker_record::{Record, Schema, Value};
        let local = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
        let foreign = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
        let resources = local.resources().allocation().clone();
        let schema = SharedStorage::from_arc(std::sync::Arc::new(Schema::new(vec!["v".into()])));
        let make = |domain: &clinker_record::owned_storage::AllocationResources| {
            let scope = domain.scope().unwrap();
            let mut values = OwnedValues::try_with_capacity(4, &scope).unwrap();
            values.try_push(Value::Integer(42), &scope).unwrap();
            Record::from_owned_values(schema.clone(), values).unwrap()
        };
        let local_record = make(&resources);
        let foreign_record = make(foreign.resources().allocation());
        let foreign_heap = foreign_record.unaccounted_heap_size(&resources);
        assert_eq!(local_record.unaccounted_heap_size(&resources), 0);
        assert!(foreign_heap > 0);
        let mut pairs = Vec::with_capacity(32);
        pairs.push((local_record, (1u64.into(), 0, 0)));
        pairs.push((foreign_record, (2u64.into(), 0, 0)));
        let backing = pairs.capacity() * std::mem::size_of::<super::OutputPair>();
        let mut rows = super::OutputDrainRows::memory(pairs, resources.clone());
        assert_eq!(rows.retained_heap_bytes(&resources), backing + foreign_heap);
        let first = rows.next().unwrap().unwrap();
        assert_eq!(rows.retained_heap_bytes(&resources), backing + foreign_heap);
        drop(first);
        assert_eq!(local.used(), 0);
        let second = rows.next().unwrap().unwrap();
        assert_eq!(rows.retained_heap_bytes(&resources), backing);
        assert!(rows.next().is_none());
        assert_eq!(
            rows.retained_heap_bytes(&resources),
            backing,
            "IntoIter keeps its allocation until destruction"
        );
        assert!(foreign.used() > 0);
        drop(second);
        assert_eq!(foreign.used(), 0);
        drop(rows);
    }

    #[test]
    fn output_memory_drain_keeps_backing_after_transferring_a_row() {
        use clinker_record::{Record, Schema, Value};
        let schema = SharedStorage::from_arc(std::sync::Arc::new(Schema::new(vec!["v".into()])));
        let mut pairs = Vec::with_capacity(32);
        for ordinal in 0..2u64 {
            pairs.push((
                Record::new(schema.clone(), vec![Value::String("x".repeat(1000).into())]),
                (ordinal.into(), 0, 0),
            ));
        }
        let backing = pairs.capacity() * std::mem::size_of::<super::OutputPair>();
        let first_heap = pairs[0].0.estimated_heap_size();
        let resources = clinker_format::preparation::MemoryOnlyResources::new(
            std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
        )
        .resources()
        .allocation()
        .clone();
        let mut rows = super::OutputDrainRows::memory(pairs, resources.clone());
        let before = rows.retained_heap_bytes(&resources);
        let first = rows.next().unwrap().unwrap();
        assert_eq!(rows.retained_heap_bytes(&resources), before - first_heap);
        assert!(rows.retained_heap_bytes(&resources) >= backing);
        drop(first);
        drop(rows);
    }
}

/// Context carrier kept lazy until the node-kind guard has succeeded. Normal
/// dispatch passes the live executor context directly; the feature-gated
/// mismatch matrix uses the inert carrier to prove rejection precedes join
/// state, evaluator, and buffer access.
pub(crate) enum CombineDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(feature = "test-utils")]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for CombineDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real combine boundary with an inert context so tests can
    /// prove a wrong node returns before join state is touched.
    #[doc(hidden)]
    pub fn dispatch_combine_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_combine(CombineDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// Execute the `Combine` arm for `node_idx`: dispatch on the planner-
/// selected [`clinker_plan::plan::combine::CombineStrategy`], drive the build and
/// probe sides, emit combined rows onto the node's widened output schema,
/// and route recoverable per-row failures through the DLQ. Blocking on the
/// build side; the probe side streams. Charges build-side state against the
/// memory arbitrator and unregisters its consumer on completion.
pub(crate) fn dispatch_combine<'borrow, 'plan>(
    ctx: impl Into<CombineDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let PlanNode::Combine {
        ref name,
        ref strategy,
        ref driving_input,
        ref match_mode,
        ref on_miss,
        max_output_rows,
        ref resolved_column_map,
        ref propagate_ck,
        // Typed `cxl:` body program carried on the node (like
        // `PlanTransformPayload.typed`). The runtime context carries no
        // typed-program table, so the program is read off this node
        // instance. A lowered combine with a body has `Some`; body-less
        // steps (`match: collect`, synthetic non-final N-ary steps) have
        // `None`.
        typed: ref body_typed_on_node,
        // Per-input metadata and the decomposed `where:` predicate, carried
        // on the node for the same reason as `typed`: a single name-keyed
        // side-table would be last-writer-wins across same-named combines in
        // sibling composition bodies, so reading them off this node instance
        // is what makes the runtime join scope-correct.
        combine_inputs: ref combine_inputs_on_node,
        decomposed_predicate: ref predicate_on_node,
        ..
    } = *node
    else {
        return Err(crate::executor::invariant::dispatch_mismatch(
            "dispatch_combine",
            "combine",
            node.kind_name(),
            node.name(),
        ));
    };
    #[cfg(feature = "test-utils")]
    let CombineDispatchContext::Live(ctx) = ctx.into() else {
        panic!("combine dispatcher accessed inert context after accepting a combine node")
    };
    #[cfg(not(feature = "test-utils"))]
    let CombineDispatchContext::Live(ctx) = ctx.into();
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Combine, name);
    let result: Result<u64, PipelineError> = (|| {
        assert_order_contract(
            current_dag.order_contract(),
            node,
            OutputOrderPromise::Unordered,
        )?;
        use crate::executor::combine::CombineResolverMapping;
        use crate::pipeline::combine::CombineHashTable;
        use crate::pipeline::grace_hash::{GraceHashExec, execute_combine_grace_hash};
        use crate::pipeline::iejoin::{IEJoinExec, execute_combine_iejoin};
        use crate::pipeline::sort_merge_join::{SortMergeExec, execute_combine_sort_merge};
        use clinker_plan::plan::combine::CombineStrategy;

        // Strategy dispatch up front. HashBuildProbe stays
        // inline below (the long-standing path); both
        // HashPartitionIEJoin (equi+range) and pure-range
        // IEJoin route to the one bounded block-band IEJoin
        // executor — `partition_bits` is retained on the plan
        // variant for explain/compat but is vestigial at
        // runtime, since the block-band path derives equality
        // grouping from its sort rather than a fixed bucket
        // count; GraceHash routes to the grace-hash executor;
        // SortMerge routes to the sort-merge executor;
        // in-memory hash and the BNL fallback are not yet
        // wired.
        enum Dispatch {
            Inline,
            IEJoin,
            Grace(u8),
            SortMerge,
        }
        let dispatch = match strategy {
            CombineStrategy::HashBuildProbe => Dispatch::Inline,
            CombineStrategy::HashPartitionIEJoin { .. } => Dispatch::IEJoin,
            CombineStrategy::IEJoin => Dispatch::IEJoin,
            CombineStrategy::GraceHash { partition_bits } => Dispatch::Grace(*partition_bits),
            CombineStrategy::SortMerge => Dispatch::SortMerge,
            CombineStrategy::InMemoryHash | CombineStrategy::BlockNestedLoop => {
                return Err(PipelineError::PlanMismatch {
                    op: "combine",
                    node: name.clone(),
                    detail: format!(
                        "combine executor does not yet implement strategy {:?}",
                        strategy
                    ),
                });
            }
        };

        // Combine's widened output schema — every emitted
        // record lands on this `SharedStorage<Schema>` so downstream
        // operators hit the ptr_eq fast path and
        // `Record::set` always addresses a known slot.
        let combine_output_schema = current_dag.graph[node_idx].stored_output_schema().cloned();

        let combine_inputs =
            combine_inputs_on_node
                .as_ref()
                .ok_or_else(|| PipelineError::PlanMismatch {
                    op: "combine",
                    node: name.clone(),
                    detail: "no combine_inputs entry for combine node".to_string(),
                })?;
        let decomposed = predicate_on_node
            .as_ref()
            .ok_or_else(|| PipelineError::PlanMismatch {
                op: "combine",
                node: name.clone(),
                detail: "no combine_predicates entry for combine node".to_string(),
            })?;

        // E312 confines the executor to binary combines.
        // An escaped N>2 combine reaches the executor only
        // when the planner's post-pass skipped stamping —
        // that's a planner bug.
        if combine_inputs.len() != 2 {
            return Err(PipelineError::PlanMismatch {
                op: "combine",
                node: name.clone(),
                detail: format!(
                    "combine executor requires binary inputs (N=2); got {}",
                    combine_inputs.len()
                ),
            });
        }
        if driving_input.is_empty() {
            return Err(PipelineError::PlanMismatch {
                op: "combine",
                node: name.clone(),
                detail: "combine has no driving_input stamped (planner post-pass did not run)"
                    .to_string(),
            });
        }

        // Identify the single build-side qualifier —
        // everything that is not the driver.
        let build_qualifier: String = combine_inputs
            .keys()
            .find(|q| q.as_str() != driving_input.as_str())
            .cloned()
            .ok_or_else(|| PipelineError::PlanMismatch {
                op: "combine",
                node: name.clone(),
                detail: "no build-side input found among combine inputs".to_string(),
            })?;
        let driver_upstream: &str = combine_inputs[driving_input.as_str()]
            .upstream_name
            .as_ref();
        let build_upstream: &str = combine_inputs[build_qualifier.as_str()]
            .upstream_name
            .as_ref();

        // Resolve predecessor buffers by upstream node name.
        // DAG edges run upstream_source -> combine (or via
        // an intermediate Transform chain). We search the
        // incoming neighbors and match by the node's name.
        //
        // `inject_correlation_sort` splices a synthetic
        // `__correlation_sort_<source>` Sort node between the
        // primary source and its downstream consumers. The
        // suffix carries the original source name; treating
        // any such Sort as an alias for its prefix-stripped
        // upstream lets the combine arm transparently resolve
        // through the splice. See `plan::execution::CORRELATION_SORT_PREFIX`.
        // Resolve each side to its incoming edge, so the drain reads the exact
        // producer-port slot the edge carries. When the driver and build sides
        // resolve to the SAME predecessor node via different output ports — a
        // Combine drawing a Cull's `main` and `removed_to`, or two Route branches —
        // name matching alone cannot tell them apart, so disambiguate by the
        // qualifier's declared port (read off the combine node's `input:` map).
        // A single matching edge is used directly, which keeps a spliced
        // passthrough (e.g. `inject_correlation_sort`) working: its edge carries
        // `producer_port: None` and the passthrough re-materialised the records
        // into its own `(idx, None)` slot.
        use petgraph::visit::EdgeRef;
        // The qualifier's declared producer port, read off the node's own
        // `combine_inputs` so it is scope-correct inside a composition body (a
        // by-name lookup into `ctx.config.nodes` would miss a body combine, or
        // resolve to a same-named top-level one).
        let driver_port_ref = combine_inputs[driving_input.as_str()].producer_port.clone();
        let build_port_ref = combine_inputs[build_qualifier.as_str()]
            .producer_port
            .clone();
        let resolve_side = |upstream: &str,
                            port_ref: Option<&str>,
                            side: &str|
         -> Result<(NodeIndex, Option<Box<str>>), PipelineError> {
            let candidates: Vec<_> = current_dag
                .graph
                .edges_directed(node_idx, Direction::Incoming)
                .filter(|e| matches_upstream_name(current_dag.graph[e.source()].name(), upstream))
                .collect();
            let chosen = if candidates.len() == 1 {
                // Single candidate: the declared port is not needed to
                // disambiguate, and a spliced single-output passthrough
                // (`inject_correlation_sort`) carries `producer_port: None` even
                // when the qualifier named a port — so use the one edge directly.
                candidates[0]
            } else if candidates.is_empty() {
                return Err(PipelineError::PlanMismatch {
                    op: "combine",
                    node: name.clone(),
                    detail: format!(
                        "combine {side} upstream {upstream:?} is not an \
                         incoming neighbor in the DAG"
                    ),
                });
            } else {
                // Driver and build resolve to the same predecessor via distinct
                // output ports (a Cull's `main` + `removed_to`, or two Route
                // branches): the qualifier's declared port must identify exactly
                // one incoming edge. A miss means the node's declared port and the
                // DAG edge tag disagree — an invariant violation surfaced loud
                // rather than silently draining an arbitrary port's slot.
                *candidates
                    .iter()
                    .find(|e| e.weight().producer_port.as_deref() == port_ref)
                    .ok_or_else(|| PipelineError::PlanMismatch {
                        op: "combine",
                        node: name.clone(),
                        detail: format!(
                            "combine {side} input {upstream:?} declares producer port \
                         {port_ref:?}, which matched none of the {} incoming edges \
                         from that node",
                            candidates.len()
                        ),
                    })?
            };
            Ok((
                chosen.source(),
                chosen.weight().producer_port.as_deref().map(Box::from),
            ))
        };
        let (driver_pred, driver_port) =
            resolve_side(driver_upstream, driver_port_ref.as_deref(), "driver")?;
        let (build_pred, build_port) =
            resolve_side(build_upstream, build_port_ref.as_deref(), "build")?;

        // Streaming-probe detection (issue #300). When the driver predecessor
        // is the certified probe-side streaming producer for this Combine
        // (`HashBuildProbe` only, top-level plan only — composition bodies
        // share the `NodeIndex` space but install no probe edges), the driver's
        // records are NOT pre-drained from a `node_buffers` slot. Instead the
        // build side is materialized first, then the driver producer streams
        // record-at-a-time into a bounded channel a probe thread drains. The
        // detection mirrors the Aggregate-ingest gate.
        let streaming_probe_driver: Option<NodeIndex> = if matches!(dispatch, Dispatch::Inline)
            && ctx.current_body_node_input_refs.is_none()
            && ctx
                .streaming_combine_probe_edges
                .get(&driver_pred)
                .is_some_and(|&combine| combine == node_idx)
        {
            Some(driver_pred)
        } else {
            None
        };

        // Combine collects puncts from both inputs and forwards a
        // reconciled set downstream. Like Merge, it folds the two
        // inputs' boundary signals so a document spanning both sides
        // emits one `DocumentOpen` and one `DocumentClose`; a document
        // carried by only one side forwards its single close. Reconciling
        // before forwarding keeps a downstream per-document Aggregate flush
        // from double-firing on a spanning document while still flushing
        // per side-local document.
        //
        // Under streaming-probe the driver slot is empty (the driver has not
        // dispatched yet — it streams into the probe channel during the redispatch
        // below), so this drains nothing and the driver records (and their
        // punctuations) arrive on the channel instead, to be reconciled with the
        // retained `build_puncts` after the probe joins.
        let (driver_buf, driver_puncts, driver_clone_reservation): (
            Vec<(Record, crate::executor::stream_event::SourceRowId)>,
            Vec<crate::executor::stream_event::Punctuation>,
            Option<crate::executor::node_buffer::TransientNodeBufferReservation>,
        ) = if streaming_probe_driver.is_some() {
            (Vec::new(), Vec::new(), None)
        } else {
            let input = require_node_buffer_input(
                ctx,
                NodeBufferKey::with_port(driver_pred, driver_port.as_deref()),
                name,
                driver_upstream,
                driver_port.as_deref(),
            )?;
            let (input, reservation) = input.into_materialized_parts(&ctx.memory_budget, name)?;
            let (records, puncts) = input.drain_split()?;
            (records, puncts, reservation)
        };
        let build_input = require_node_buffer_input(
            ctx,
            NodeBufferKey::with_port(build_pred, build_port.as_deref()),
            name,
            build_upstream,
            build_port.as_deref(),
        )?;
        let (build_input, build_clone_reservation) =
            build_input.into_materialized_parts(&ctx.memory_budget, name)?;
        let (build_buf, build_puncts): (
            Vec<(Record, crate::executor::stream_event::SourceRowId)>,
            Vec<crate::executor::stream_event::Punctuation>,
        ) = build_input.drain_split()?;
        // The empty-punctuation common case folds to an empty vector,
        // leaving the no-document path byte-identical to a bare union. For
        // the streaming-probe path the driver's punctuations have not arrived
        // yet (they stream over the channel below), so defer the reconcile:
        // retain `build_puncts` and rebuild `combined_puncts` once the probe
        // returns its `driver_puncts`. For every other path both sides are
        // already drained, so reconcile now.
        let mut combined_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
        let mut build_puncts_retained: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
        if streaming_probe_driver.is_some() {
            build_puncts_retained = build_puncts;
        } else {
            combined_puncts = crate::executor::stream_event::reconcile_document_boundaries(
                driver_puncts.into_iter().chain(build_puncts),
            );
        }

        // Operator-entry schema check per D4: every record
        // arriving on the probe and build channels is
        // validated against its upstream's compile-time
        // output schema. Arc::ptr_eq is the fast path; a
        // mismatch raises E314.
        let driver_expected = current_dag.graph[driver_pred]
            .output_schema_in(current_dag)
            .clone();
        let build_expected = current_dag.graph[build_pred]
            .output_schema_in(current_dag)
            .clone();
        for (record, _) in &driver_buf {
            check_input_schema(
                &driver_expected,
                record.schema(),
                name,
                "combine",
                driver_upstream,
            )?;
        }
        for (record, _) in &build_buf {
            check_input_schema(
                &build_expected,
                record.schema(),
                name,
                "combine",
                build_upstream,
            )?;
        }

        // Snapshot per-source cursors for every Source contributing
        // a record to this Combine's fold. Captured at fold start so
        // a Combine-output-row failure rewinds every contributing
        // source independently — driver and build sides treat
        // symmetrically. Cleared at every Combine exit (inline,
        // IEJoin, Grace, SortMerge); the recoverable-DLQ rewind
        // path restores from this entry before clearing. Setup-time
        // `PipelineError::PlanMismatch { op: "combine" }` invariant
        // violations still fail-fast and bypass the rewind.
        let mut combine_snapshot: HashMap<Arc<str>, u64> = HashMap::new();
        for (rec, _) in driver_buf.iter().chain(build_buf.iter()) {
            let sn = source_name_arc_of(rec);
            let cursor = ctx.rollback_cursors.get(&sn).copied().unwrap_or(0);
            combine_snapshot.entry(sn).or_insert(cursor);
        }
        ctx.combine_input_snapshots
            .insert(node_idx, combine_snapshot);

        // Build the KeyExtractor pair: one side aligned to
        // the build qualifier, the other to the probe. The
        // i-th equality conjunct contributes one key column
        // to each extractor — the side that matches the
        // build qualifier feeds the build extractor; the
        // OTHER side feeds the probe extractor. For an
        // N-ary chain step, the probe-side qualifier may be
        // a chain-buried original qualifier (e.g. `b` in a
        // step that joins `__combine_X_step_0` against
        // `c`); the executor accepts any non-build
        // qualifier as probe-side and routes its lookup
        // through the resolver mapping below.
        let (build_extractor, probe_extractor) =
            key_extractors(decomposed, &build_qualifier, name)?;

        // Resolver mapping is built once and reused for
        // every probe iteration below. The `(side, u32)`
        // index pairs come from the CXL typechecker's
        // pre-resolved column map stashed on the PlanNode;
        // the `bare_to_side` fallback is derived here from
        // `combine_inputs` so unambiguous bare names keep
        // resolving after the resolver is constructed.
        let resolver_mapping =
            CombineResolverMapping::from_pre_resolved(resolved_column_map, combine_inputs);

        // IEJoin / HashPartitionIEJoin / GraceHash
        // dispatch: prep is identical to HashBuildProbe
        // up to this point (input fetch + schema check +
        // resolver mapping), but the matching kernel is
        // strategy-specific.
        match dispatch {
            Dispatch::IEJoin => {
                // Register an IEJoin consumer with the pipeline-
                // scoped arbitrator under `SortConsumer` (priority
                // 20), sharing a `ConsumerHandle` with the kernel. The
                // block-band kernel mirrors its live working-set bytes
                // (its external-sort drain buffers, resident blocks, and
                // output sort buffer) into this handle, so the
                // arbitrator's pull-mode `current_usage` reads the live
                // footprint while the join runs — for both pure-range and
                // equi+range combines, which now share the one path. The
                // path is threshold-driven: it spills its sorted runs,
                // min/max-tagged blocks, and output sort when a buffer
                // exceeds its own threshold, so its pre-output check is a
                // genuine last resort for a single block-pair plus kernel aux
                // that still cannot fit the whole limit.
                let ie_consumer_handle = crate::pipeline::memory::ConsumerHandle::new();
                let ie_consumer_id = ctx.memory_budget.register_node_consumer(
                    Arc::new(crate::pipeline::sort_buffer::SortConsumer::new(
                        ie_consumer_handle.clone(),
                    )),
                    ie_consumer_handle.clone(),
                    ConsumerLabel {
                        node: name.to_string(),
                        surface: MemorySurface::JoinState,
                    },
                )?;
                // Every exit past this registration must unregister the
                // consumer, so the kernel-install-through-admit body runs
                // inside a closure whose Result is captured: the clean return
                // and every `?` early-return funnel through the single
                // `unregister_consumer` call below, so a finished IEJoin branch
                // never lingers in the arbitrator's registry.
                let result = (|| -> Result<u64, PipelineError> {
                    // Advance per-source `rollback_cursors` for every
                    // build-side record before `build_buf` moves into the
                    // kernel with its row ids. Source→Combine direct paths
                    // (no intermediate Transform/Aggregate to advance the
                    // cursor on the way through) would otherwise leave
                    // the build source's cursor anchored at zero. Same
                    // pass advances driver-side cursors for symmetry —
                    // a Source→Combine direct driver has the same gap.
                    for (rec, rn) in &driver_buf {
                        advance_cursor(ctx, &source_name_arc_of(rec), *rn);
                    }
                    for (rec, rn) in &build_buf {
                        advance_cursor(ctx, &source_name_arc_of(rec), *rn);
                    }
                    let build_records_in = build_buf.len() as u64;
                    let build_timer =
                        stage_metrics::StageTimer::new(stage_metrics::StageName::CombineBuild {
                            name: name.clone(),
                        });
                    let build_records_out = build_buf.len() as u64;
                    ctx.collector
                        .record(build_timer.finish(build_records_in, build_records_out));
                    let probe_records_in = driver_buf.len() as u64;
                    let probe_timer =
                        stage_metrics::StageTimer::new(stage_metrics::StageName::CombineProbe {
                            name: name.clone(),
                        });
                    let body_typed = body_typed_on_node.as_ref();
                    let combine_output_schema_arc = combine_output_schema.clone();
                    // Resolve the spill compression mode against the combine's output
                    // schema width and the run's batch size, so the block-band path's
                    // spill runs and block files match what `--explain` projects.
                    // `auto` skips LZ4 on narrow combines where the per-frame fixed
                    // cost outweighs the savings. Both pure-range and equi+range
                    // combines run the block-band path, so this applies to either.
                    let ie_column_count = combine_output_schema_arc
                        .as_ref()
                        .map(|s| s.column_count())
                        .unwrap_or(0);
                    let ie_spill_compress = ctx
                        .spill_compress
                        .resolve_for_schema(ie_column_count, ctx.batch_size as u64);
                    let iejoin_ctx = ctx.merged_eval_ctx();
                    // CPU-bound block-band IEJoin kernel — external-sort +
                    // block-band range walk over a bounded working set. It runs
                    // on the walk, so its budget checks and spills run here; only
                    // its key scan and comparator sorts go to the run's kernel
                    // pool. Row order is the deterministic `(driver order,
                    // driver_idx, build_idx)` the output sort returns, not pool
                    // scheduling. The kernel owns both inputs' charges and ends
                    // each once its drain has consumed the side.
                    let kernel = {
                        let kernel = execute_combine_iejoin(
                            IEJoinExec {
                                allocation_resources: &ctx.allocation_resources,
                                name,
                                build_qualifier: &build_qualifier,
                                driver_records: driver_buf,
                                build_records: build_buf,
                                decomposed,
                                body_program: body_typed,
                                resolver_mapping: &resolver_mapping,
                                output_schema: combine_output_schema_arc.as_ref(),
                                match_mode: *match_mode,
                                on_miss: *on_miss,
                                max_output_rows,
                                propagate_ck,
                                ctx: &iejoin_ctx,
                                budget: &ctx.memory_budget,
                                consumer: &ie_consumer_handle,
                                spill_dir: ctx.spill_root_path.as_ref(),
                                spill_compress: ie_spill_compress,
                                strategy: ctx.strategy,
                                driver_input_charge: driver_clone_reservation,
                                build_input_charge: build_clone_reservation,
                            },
                            &ctx.kernel_pool,
                        )?;
                        let prior = crate::executor::batch_handoff::StreamingReservation::retain(
                            ie_consumer_handle.clone(),
                            sorted_output_retained_bytes(&kernel.sorted, &ctx.allocation_resources)
                                as u64,
                        );
                        OwnedKernelOutput { kernel, prior }
                    };
                    // Route each deferred output-stage eval failure through the same
                    // `combine_output_row` path the inline arm uses. This MUST run
                    // before the snapshot is dropped below —
                    // `dispatch_combine_output_error` reads the installed pre-fold
                    // snapshot to rewind each contributing source's rollback cursor.
                    dispatch_combine_output_errors(
                        ctx,
                        node_idx,
                        name,
                        kernel.kernel.output_eval_failures,
                    )?;
                    // Drain the bounded, payload-sorted output handle incrementally.
                    // When a downstream streaming Output certified this combine as
                    // its producer, the drain streams straight through the
                    // back-pressure sink so the output axis stays bounded end-to-end;
                    // otherwise it folds into a spillable node-buffer a blocking
                    // downstream drains. Both pure-range and equi+range combines
                    // return the same block-band handle, so the output axis is
                    // bounded either way.
                    match drain_block_band_output(
                        ctx,
                        current_dag,
                        node_idx,
                        name,
                        OwnedSortedRows {
                            sorted: kernel.kernel.sorted,
                            prior: Some(kernel.prior),
                        },
                        kernel.kernel.row_count,
                        combined_puncts,
                    )? {
                        BlockBandDrain::Streamed(count) => {
                            // The rows already streamed to the writer thread, so
                            // there is no node-buffer to admit. Record the probe
                            // timer, drop the per-fold snapshot as every clean exit
                            // does, and return before the shared `node_buffers.insert`
                            // tail.
                            ctx.collector
                                .record(probe_timer.finish(probe_records_in, count));
                            ctx.combine_input_snapshots.remove(&node_idx);
                            Ok(count)
                        }
                        BlockBandDrain::Buffered(probe_records_out) => {
                            ctx.collector
                                .record(probe_timer.finish(probe_records_in, probe_records_out));
                            ctx.combine_input_snapshots.remove(&node_idx);
                            Ok(probe_records_out)
                        }
                    }
                })();
                // The pre-output working set is freed once the kernel returns;
                // zero the handle before unregister so a policy poll in the
                // teardown window never reads a stale footprint for a consumer
                // that no longer holds any bytes.
                ie_consumer_handle.set_bytes(0);
                ctx.memory_budget.unregister_consumer(ie_consumer_id);
                return result;
            }
            Dispatch::Grace(partition_bits) => {
                // Single ConsumerHandle shared between the
                // GraceHashConsumer wrapper (Priority policy
                // priority 10) and the GraceHashExecutor that
                // mirrors its in-memory partition `bytes_estimated`
                // sum into the handle's counter on every admit /
                // spill_partition transition. The kernel registers its
                // partition table as walk-owned state under the same id.
                let (grace_consumer_id, grace_consumer_handle) =
                    crate::pipeline::grace_hash::register_grace_consumer(&ctx.memory_budget, name)?;
                // Every exit past this registration must unregister the
                // consumer, so the kernel-install-through-admit body runs
                // inside a closure whose Result is captured: the clean return
                // and every `?` early-return funnel through the single
                // `unregister_consumer` call below, so a finished grace-hash
                // branch never lingers in the arbitrator's registry.
                let result = (|| -> Result<u64, PipelineError> {
                    // Same per-source cursor advance the IEJoin arm
                    // performs; Source→Combine direct paths on either
                    // side need the explicit walk because the build /
                    // driver bufs flow directly out of `node_buffers`
                    // with no operator in between to advance.
                    for (rec, rn) in &driver_buf {
                        advance_cursor(ctx, &source_name_arc_of(rec), *rn);
                    }
                    for (rec, rn) in &build_buf {
                        advance_cursor(ctx, &source_name_arc_of(rec), *rn);
                    }
                    let build_records_in = build_buf.len() as u64;
                    let build_timer =
                        stage_metrics::StageTimer::new(stage_metrics::StageName::CombineBuild {
                            name: name.clone(),
                        });
                    let build_records_out = build_buf.len() as u64;
                    ctx.collector
                        .record(build_timer.finish(build_records_in, build_records_out));
                    let probe_records_in = driver_buf.len() as u64;
                    let probe_timer =
                        stage_metrics::StageTimer::new(stage_metrics::StageName::CombineProbe {
                            name: name.clone(),
                        });
                    let body_typed = body_typed_on_node.as_ref();
                    let combine_output_schema_arc = combine_output_schema.clone();
                    // Resolve the spill compression mode against the combine's output
                    // schema width and the run's batch size, so the grace-hash
                    // partition spill files match what `--explain` projects. `auto`
                    // skips LZ4 on narrow combines where the per-frame fixed cost
                    // outweighs the savings.
                    let grace_column_count = combine_output_schema_arc
                        .as_ref()
                        .map(|s| s.column_count())
                        .unwrap_or(0);
                    let grace_spill_compress = ctx
                        .spill_compress
                        .resolve_for_schema(grace_column_count, ctx.batch_size as u64);
                    let grace_ctx = ctx.merged_eval_ctx();
                    // CPU-bound grace-hash join kernel: partition build +
                    // probe + spill I/O. It runs on the walk, so its budget
                    // checks and spills run here; only its build-key extraction
                    // goes to the run's kernel pool. Emitted-row order is fixed
                    // by the kernel's deterministic partition-then-probe walk.
                    let kernel_out = execute_combine_grace_hash(
                        GraceHashExec {
                            name,
                            build_qualifier: &build_qualifier,
                            driver_records: driver_buf,
                            build_records: build_buf,
                            decomposed,
                            body_program: body_typed,
                            resolver_mapping: &resolver_mapping,
                            output_schema: combine_output_schema_arc.as_ref(),
                            match_mode: *match_mode,
                            on_miss: *on_miss,
                            max_output_rows,
                            partition_bits,
                            propagate_ck,
                            ctx: &grace_ctx,
                            budget: &ctx.memory_budget,
                            spill_dir: ctx.spill_root_path.as_ref(),
                            spill_compress: grace_spill_compress,
                            consumer_handle: grace_consumer_handle,
                            consumer_id: grace_consumer_id,
                            strategy: ctx.strategy,
                            stats_sink: crate::pipeline::grace_hash::GraceStatsSink {
                                catalog: std::sync::Arc::clone(&ctx.runtime_statistics),
                                node: build_upstream,
                                column: &build_qualifier,
                            },
                            build_input_charge: build_clone_reservation,
                            driver_input_charge: driver_clone_reservation,
                        },
                        &ctx.kernel_pool,
                    )?;
                    let crate::pipeline::combine::CombineKernelOutput {
                        records: output_records,
                        output_eval_failures,
                    } = kernel_out;
                    // Route each deferred output-stage eval failure through
                    // the `combine_output_row` path while the pre-fold
                    // snapshot is still installed (the rewind reads it).
                    for f in output_eval_failures {
                        dispatch_combine_output_error(
                            ctx,
                            node_idx,
                            &f.probe_record,
                            f.row,
                            f.matched_build.as_ref(),
                            name,
                            f.error,
                            f.failed_at,
                        )?;
                    }
                    let probe_records_out = output_records.len() as u64;
                    ctx.collector
                        .record(probe_timer.finish(probe_records_in, probe_records_out));
                    finalize_node_rooted_windows(ctx, current_dag, node_idx, &output_records)?;
                    tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &output_records)?;
                    admit_node_buffer(
                        ctx,
                        current_dag,
                        name,
                        node_idx,
                        output_records,
                        combined_puncts,
                        node_buffer_spill_allowed(current_dag, node_idx),
                    )?;
                    // Combine arm clean-exit: drop the per-fold cursor
                    // snapshot. Mirrors the inline arm's post-emit
                    // clear so non-inline strategies do not leak
                    // stale snapshot entries across runs.
                    ctx.combine_input_snapshots.remove(&node_idx);
                    Ok(probe_records_out)
                })();
                ctx.memory_budget.unregister_consumer(grace_consumer_id);
                return result;
            }
            Dispatch::SortMerge => {
                // Single ConsumerHandle shared between the
                // SortMergeConsumer wrapper (Priority policy
                // priority 25) and the SortMergeExec kernel that
                // mirrors Phase A `SortBuffer.bytes_used` + Phase B
                // matching-run accumulator size into the handle's
                // counter at every push / spill transition.
                let sm_consumer_handle = crate::pipeline::memory::ConsumerHandle::new();
                let sm_consumer_id = ctx.memory_budget.register_node_consumer(
                    Arc::new(crate::pipeline::sort_merge_join::SortMergeConsumer::new(
                        sm_consumer_handle.clone(),
                    )),
                    sm_consumer_handle.clone(),
                    ConsumerLabel {
                        node: name.to_string(),
                        surface: MemorySurface::JoinState,
                    },
                )?;
                // Every exit past this registration must unregister the
                // consumer, so the kernel-install-through-admit body runs
                // inside a closure whose Result is captured: the clean return
                // and every `?` early-return funnel through the single
                // `unregister_consumer` call below, so a finished sort-merge
                // branch never lingers in the arbitrator's registry.
                let result = (|| -> Result<u64, PipelineError> {
                    // SortMerge is selected by the planner only
                    // for pure-range predicates whose inputs
                    // already arrive sorted on the range key
                    // prefix. The kernel's `presorted: true`
                    // path skips Phase A external sort and walks
                    // the inputs in place via the two-cursor
                    // merge.
                    // Same per-source cursor advance the IEJoin /
                    // Grace arms perform; Source→Combine direct paths
                    // on either side need the explicit walk because
                    // the build / driver bufs flow directly out of
                    // `node_buffers` with no operator in between to
                    // advance.
                    for (rec, rn) in &driver_buf {
                        advance_cursor(ctx, &source_name_arc_of(rec), *rn);
                    }
                    for (rec, rn) in &build_buf {
                        advance_cursor(ctx, &source_name_arc_of(rec), *rn);
                    }
                    let build_records_in = build_buf.len() as u64;
                    let build_timer =
                        stage_metrics::StageTimer::new(stage_metrics::StageName::CombineBuild {
                            name: name.clone(),
                        });
                    let build_records_out = build_buf.len() as u64;
                    ctx.collector
                        .record(build_timer.finish(build_records_in, build_records_out));
                    let probe_records_in = driver_buf.len() as u64;
                    let probe_timer =
                        stage_metrics::StageTimer::new(stage_metrics::StageName::CombineProbe {
                            name: name.clone(),
                        });
                    let body_typed = body_typed_on_node.as_ref();
                    let combine_output_schema_arc = combine_output_schema.clone();
                    // Resolve the spill compression mode against the combine's output
                    // schema width and the run's batch size, so Phase A spill runs
                    // match what `--explain` projects. `auto` skips LZ4 on narrow
                    // combines where the per-frame fixed cost outweighs the savings.
                    let sm_column_count = combine_output_schema_arc
                        .as_ref()
                        .map(|s| s.column_count())
                        .unwrap_or(0);
                    let sm_spill_compress = ctx
                        .spill_compress
                        .resolve_for_schema(sm_column_count, ctx.batch_size as u64);
                    let sm_ctx = ctx.merged_eval_ctx();
                    // CPU-bound sort-merge join kernel: two-cursor merge
                    // over pre-sorted inputs. It runs on the walk, so its budget
                    // checks and spills run here; only its range-key extraction
                    // and comparator sorts go to the run's kernel pool. The
                    // two-cursor merge emits in a deterministic order.
                    let kernel_out = execute_combine_sort_merge(
                        SortMergeExec {
                            allocation_resources: &ctx.allocation_resources,
                            name,
                            build_qualifier: &build_qualifier,
                            driver_records: driver_buf,
                            build_records: build_buf,
                            decomposed,
                            body_program: body_typed,
                            resolver_mapping: &resolver_mapping,
                            output_schema: combine_output_schema_arc.as_ref(),
                            match_mode: *match_mode,
                            on_miss: *on_miss,
                            max_output_rows,
                            presorted: true,
                            propagate_ck,
                            ctx: &sm_ctx,
                            budget: &ctx.memory_budget,
                            spill_dir: ctx.spill_root_path.as_ref(),
                            spill_compress: sm_spill_compress,
                            consumer_handle: sm_consumer_handle,
                            strategy: ctx.strategy,
                            driver_input_charge: driver_clone_reservation,
                            build_input_charge: build_clone_reservation,
                        },
                        &ctx.kernel_pool,
                    )?;
                    let crate::pipeline::sort_merge_join::SortMergeOutput {
                        sorted,
                        row_count,
                        output_eval_failures,
                    } = kernel_out;
                    // Route each deferred output-stage eval failure through the same
                    // `combine_output_row` path the inline arm uses, before the
                    // pre-fold snapshot is dropped (the rewind reads it).
                    dispatch_combine_output_errors(ctx, node_idx, name, output_eval_failures)?;
                    // Drain the bounded, payload-sorted output handle through the
                    // same seam the block-band IEJoin uses, so the canonical
                    // (driver order, driver_idx, build_idx) order is realized and the
                    // output axis stays bounded: streamed straight to a downstream
                    // streaming Output, spilled runs adopted whole into a
                    // merge-on-drain node buffer, or admitted resident.
                    match drain_block_band_output(
                        ctx,
                        current_dag,
                        node_idx,
                        name,
                        OwnedSortedRows {
                            sorted,
                            prior: None,
                        },
                        row_count,
                        combined_puncts,
                    )? {
                        BlockBandDrain::Streamed(count) => {
                            ctx.collector
                                .record(probe_timer.finish(probe_records_in, count));
                            ctx.combine_input_snapshots.remove(&node_idx);
                            Ok(count)
                        }
                        BlockBandDrain::Buffered(probe_records_out) => {
                            ctx.collector
                                .record(probe_timer.finish(probe_records_in, probe_records_out));
                            ctx.combine_input_snapshots.remove(&node_idx);
                            Ok(probe_records_out)
                        }
                    }
                })();
                ctx.memory_budget.unregister_consumer(sm_consumer_id);
                return result;
            }
            Dispatch::Inline => {}
        }

        // Single ConsumerHandle shared between the
        // CombineHashConsumer wrapper (Priority policy
        // priority 30) and the post-build mirroring step below
        // that sets the handle's counter to the freshly-built
        // CombineHashTable's `memory_bytes()`. The wrapper's
        // ConsumerId is unregistered at arm exit so the
        // arbitrator's registry tracks live tables only.
        let inline_consumer_handle = crate::pipeline::memory::ConsumerHandle::new();
        let inline_consumer_id = ctx.memory_budget.register_node_consumer(
            Arc::new(crate::pipeline::combine::CombineHashConsumer::new(
                inline_consumer_handle.clone(),
            )),
            inline_consumer_handle.clone(),
            ConsumerLabel {
                node: name.to_string(),
                surface: MemorySurface::JoinBuildSide,
            },
        )?;
        // Every exit past this registration must unregister the
        // consumer, so the hash-build-through-admit body runs inside a
        // closure whose Result is captured: the clean return, the
        // streaming-handoff early return, and every `?` early-return
        // funnel through the single `unregister_consumer` call below, so
        // a finished inline hash-combine never lingers in the arbitrator's
        // registry.
        let result = (|| -> Result<u64, PipelineError> {
            // Hash-build phase — drain the build buffer into the
            // pipeline-scoped MemoryArbitrator-governed
            // CombineHashTable. The stage timer covers the full
            // build walk; on a budget abort the timer is dropped
            // without recording (matches the `StageTimer` "no
            // report on error" contract documented at its
            // definition). Arc-clone the pipeline-scoped handle
            // so subsequent `&mut ctx` borrows for cursor advance
            // are not blocked by an immutable borrow of `ctx`.
            let budget = ctx.memory_budget.clone();
            // Per-source cursor advance for both build and driver.
            // Source→Combine direct paths bypass the Transform /
            // Aggregate advance points so the cursor never moved off
            // zero for those records; this is the operator-entry
            // advance that catches the gap. The inline arm's driver
            // loop below does not advance per-row inline, so this is
            // the single advance point for driver and build alike.
            for (rec, rn) in &driver_buf {
                advance_cursor(ctx, &source_name_arc_of(rec), *rn);
            }
            for (rec, rn) in &build_buf {
                advance_cursor(ctx, &source_name_arc_of(rec), *rn);
            }
            // Keep the authoritative build-side identity aligned with the hash
            // table's stable insertion indices. The table owns only records, but
            // output-row failures must attribute both contributors by their exact
            // SourceRowId rather than borrowing the driver's identity.
            let (build_records, build_row_ids): (
                Vec<Record>,
                Vec<crate::executor::stream_event::SourceRowId>,
            ) = build_buf.into_iter().unzip();
            let build_records_in = build_records.len() as u64;
            let estimated_rows = Some(build_records.len());
            let hash_table_ctx = ctx.merged_eval_ctx();
            let build_timer =
                stage_metrics::StageTimer::new(stage_metrics::StageName::CombineBuild {
                    name: name.clone(),
                });
            let inline_requester =
                crate::pipeline::memory::ledger::Requester::for_consumer(inline_consumer_id);
            // The build rows stay charged under the build input's reservation
            // until the finished table takes them over below, so that charge is
            // what the table's checks count as already charged.
            let build_input_charge = build_clone_reservation.as_ref().map_or(
                0,
                crate::executor::node_buffer::TransientNodeBufferReservation::bytes,
            );
            let hash_table = CombineHashTable::build_from_reserved(
                build_records,
                &build_extractor,
                &hash_table_ctx,
                &budget,
                name,
                inline_requester,
                estimated_rows,
                build_input_charge,
            )
            .map_err(|e| e.into_build_error(name))?;
            let build_identity_bytes =
                build_row_ids.capacity().saturating_mul(std::mem::size_of::<
                    crate::executor::stream_event::SourceRowId,
                >());
            let inline_bytes = hash_table
                .memory_bytes()
                .saturating_add(build_identity_bytes) as u64;
            // The finished table is not charged yet: the backstop makes room for
            // what it adds beyond the build input's charge (spilling other state
            // on the walk), or refuses naming the reading that tripped. The
            // hand-over below then moves the input's charge to the table in one
            // ledger step, so the ledger holds what this check found fits and
            // each build row's slot is charged once. A row's text its Source
            // read stays charged under the Source as well as in the table's
            // figure (#1394).
            budget
                .check_hard_limit(
                    name,
                    clinker_plan::runtime_error::MemorySurface::JoinBuildSide,
                    inline_requester,
                    inline_bytes.saturating_sub(build_input_charge),
                )
                .map_err(|report| PipelineError::MemoryBudgetExceeded { report })?;
            let build_records_out = hash_table.len() as u64;
            // The table's footprint is charged to the inline consumer for the
            // probe loop, which only reads the table; arm exit below
            // unregisters the consumer.
            match build_clone_reservation {
                Some(reservation) => {
                    reservation.hand_over_to(&inline_consumer_handle, inline_bytes)
                }
                None => inline_consumer_handle.set_bytes(inline_bytes),
            }
            ctx.collector
                .record(build_timer.finish(build_records_in, build_records_out));

            // Body typed program (only used when the body is not empty —
            // `match: collect` and body-less synthetic N-ary steps leave it
            // `None`). Read off the node; shared with the streaming-probe thread
            // via the kernel.
            let body_program = body_typed_on_node.clone();

            // The probe matching kernel — owns the materialized hash table and
            // every per-combine artifact the probe reads, and holds no
            // `&mut ExecutorContext`. The materialized loop below and the
            // streaming-probe thread both drive it, so the two paths return a
            // byte-identical result set.
            let kernel = CombineProbeKernel {
                name,
                hash_table: &hash_table,
                build_row_ids: &build_row_ids,
                resolver_mapping: &resolver_mapping,
                probe_extractor: &probe_extractor,
                decomposed,
                body_program,
                combine_output_schema: combine_output_schema.clone(),
                build_qualifier: &build_qualifier,
                match_mode: *match_mode,
                on_miss: *on_miss,
                max_output_rows,
                propagate_ck,
                fail_fast: ctx.strategy == ErrorStrategy::FailFast,
            };

            // Per-driver probe loop. Stage timer covers the full per-driver
            // iteration; on early-return via the 10K-cadence E310 abort or a
            // residual/body eval error, the timer is dropped without recording.
            let mut probe_records_in = driver_buf.len() as u64;
            let probe_timer =
                stage_metrics::StageTimer::new(stage_metrics::StageName::CombineProbe {
                    name: name.clone(),
                });
            let output_records: Vec<(Record, crate::executor::stream_event::SourceRowId)> =
                if let Some(driver_producer) = streaming_probe_driver {
                    // Streaming-probe path: the build side is materialized into the
                    // hash table above; now spawn the probe consumer on its own thread,
                    // redispatch the driver producer to stream into the bounded channel,
                    // and collect the probe output. The kernel + `&budget` move into the
                    // thread; counter/cursor/DLQ effects replay onto `ctx` after the
                    // join inside the helper.
                    let streamed = run_streaming_combine_probe(
                        ctx,
                        current_dag,
                        node_idx,
                        driver_producer,
                        name,
                        &kernel,
                        &budget,
                        &inline_consumer_handle,
                    )?;
                    // The driver streamed its records over the channel, so the input
                    // count comes from the probe thread rather than a pre-drained Vec.
                    probe_records_in = streamed.input_count;
                    // The driver's punctuations arrived over the channel during the
                    // probe and were collected by the probe thread. Reconcile them now
                    // with the retained build-side punctuations — same fold as the
                    // materialized path, so a document spanning both inputs collapses
                    // to one open + one close and a side-local document forwards its
                    // close.
                    combined_puncts = crate::executor::stream_event::reconcile_document_boundaries(
                        streamed
                            .driver_puncts
                            .into_iter()
                            .chain(std::mem::take(&mut build_puncts_retained)),
                    );
                    streamed.output_records
                } else {
                    let mut output_records = Vec::with_capacity(driver_buf.len());
                    let mut emitted_since_check: usize = 0;
                    let mut probe_counters = ProbeCounters::default();
                    // Reused across every probe iteration to avoid an allocation per
                    // driver row. `KeyExtractor::extract_into` pushes onto the end; the
                    // kernel clears it before each call.
                    let mut probe_keys_buf: Vec<Value> = Vec::with_capacity(probe_extractor.len());
                    // One driver's failures, drained after each probe.
                    let mut probe_failures: Vec<ProbeFailure> = Vec::new();

                    for (probe_record, rn) in driver_buf {
                        let source_file_arc = source_file_arc_of(&probe_record);
                        let source_name_arc = source_name_arc_of(&probe_record);
                        let before = output_records.len();
                        let eval_ctx = ctx.eval_ctx_for_record(
                            &source_file_arc,
                            &source_name_arc,
                            rn,
                            probe_record.doc_ctx(),
                        );
                        kernel.probe_row(
                            &eval_ctx,
                            &probe_record,
                            rn,
                            &mut probe_keys_buf,
                            ProbeSink {
                                rows: &mut output_records,
                                failures: &mut probe_failures,
                                counters: &mut probe_counters,
                            },
                        )?;
                        // Each failing match is its own failure; the driver's
                        // successful matches keep their output rows.
                        for f in probe_failures.drain(..) {
                            dispatch_combine_output_error(
                                ctx,
                                node_idx,
                                &f.probe_record,
                                f.rn,
                                f.matched_build.as_ref(),
                                name,
                                f.error,
                                f.failed_at,
                            )?;
                        }
                        emitted_since_check += output_records.len() - before;

                        // The opt-in `max_output_rows` cap (E325) is enforced per-row
                        // inside `kernel.probe_row` (before each push), so it needs no
                        // check here — this loop only bounds memory.

                        // Budget check every 10K emitted records to bound memory under
                        // fan-out. The build phase checks every 10K inserts inside
                        // `CombineHashTable::build`; this covers the symmetric
                        // probe-side risk where a small build × large driver fan-out
                        // can blow the limit even though the table itself is bounded.
                        // Checked after the fact: the walk reclaims other state
                        // before it refuses.
                        if emitted_since_check >= 10_000 {
                            budget
                                .check_hard_limit(
                                    name,
                                    clinker_plan::runtime_error::MemorySurface::JoinState,
                                    inline_requester,
                                    0,
                                )
                                .map_err(|report| PipelineError::MemoryBudgetExceeded { report })?;
                        }
                        if emitted_since_check >= 10_000 {
                            emitted_since_check = 0;
                        }
                    }
                    // Every driver row was probed and dropped, and the input
                    // vector is freed: the input's charge stands for nothing from
                    // here, through the output's hand-off or admission.
                    drop(driver_clone_reservation);

                    // Fold the probe kernel's `distinct` / `filtered` skip counts into
                    // the run counters — applied after the loop, the same place the
                    // per-row `ctx.counters.*` increments used to live.
                    ctx.counters.filtered_count += probe_counters.filtered;
                    ctx.counters.distinct_count += probe_counters.distinct;
                    output_records
                };

            let probe_records_out = output_records.len() as u64;
            ctx.collector
                .record(probe_timer.finish(probe_records_in, probe_records_out));

            // Streaming-Output handoff: an inline hash build-probe combine
            // whose sole downstream is a streaming-eligible Output
            // installed its sender under our `node_idx`. The build side is
            // already fully materialized in the hash table and the whole
            // probe emit is already collected into `output_records`, so
            // this does not shrink the combine's own working set; what it
            // saves is the second copy — hand `output_records` straight to
            // the writer thread over the bounded channel rather than
            // admitting a charged `node_buffers` slot the Output would
            // re-drain, and overlap the writer with the next topo node.
            // The eligibility predicate certified this combine roots no
            // window and tees to no deferred region, so the helper calls
            // below are correctly skipped. The reconciled document boundaries
            // are forwarded on the inline path just like the materialized arms,
            // so a per-document Aggregate reached through this streamed handoff
            // flushes per document; a terminal writer downstream consumes them
            // harmlessly. The per-fold snapshot is dropped here; the
            // hash-table consumer is released by the shared unregister
            // funnel every exit from this arm passes through.
            if let Some((sender, charge)) = ctx.take_streaming_hop(current_dag, node_idx, name)? {
                let batch_size = ctx.batch_size;
                stream_linear_producer_emit(
                    &sender,
                    batch_size,
                    name,
                    output_records,
                    combined_puncts,
                    &charge,
                )?;
                ctx.combine_input_snapshots.remove(&node_idx);
                return Ok(probe_records_out);
            }

            finalize_node_rooted_windows(ctx, current_dag, node_idx, &output_records)?;
            tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &output_records)?;
            admit_node_buffer(
                ctx,
                current_dag,
                name,
                node_idx,
                output_records,
                combined_puncts,
                node_buffer_spill_allowed(current_dag, node_idx),
            )?;
            // Drop the per-fold cursor snapshot: every emitted record
            // has cleared into `node_buffers` without rewind, so the
            // snapshot is no longer needed. The rewind path on a
            // Combine-output-row failure reads and restores this entry
            // before clearing.
            ctx.combine_input_snapshots.remove(&node_idx);
            Ok(probe_records_out)
        })();
        ctx.memory_budget.unregister_consumer(inline_consumer_id);
        result
    })();
    ctx.finish_operator_signal(op_signal, &result);
    result.map(|_| ())
}

/// Result of a streaming-probe run handed back to [`dispatch_combine`]:
/// the probe output rows, the count of driver records the producer fed
/// over the channel (the streaming analogue of the materialized
/// `driver_buf.len()` probe input), and the driver's document-boundary
/// punctuations collected off the channel for post-join reconciliation
/// with the build side.
struct StreamingProbeOutput {
    output_records: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    input_count: u64,
    driver_puncts: Vec<crate::executor::stream_event::Punctuation>,
}

/// Per-record side effects the streaming-probe thread cannot apply directly
/// (it holds no `&mut ExecutorContext`), replayed onto the dispatcher after
/// the probe scope joins. Ordering within each vector is channel-arrival
/// order, so the replay reproduces the materialized path's cursor / DLQ
/// sequencing exactly.
struct StreamingProbeEffects {
    /// The furthest driver row the probe consumed per Source —
    /// replayed via [`advance_cursor`], the streaming analogue of the
    /// materialized arm's operator-entry driver cursor advance. It also names
    /// each driver Source. After the join — once the producer has fully
    /// advanced its sources but before these advances replay — the dispatch
    /// thread reads each source's live cursor as its pre-fold floor, matching
    /// the materialized path's fold-start snapshot timing.
    cursor_advances: crate::executor::dispatch::CursorAdvances,
    /// Recoverable per-row failures, written after join (cursor rewind + DLQ)
    /// in arrival order, matching the inline arm's per-row routing.
    /// `FailFast` surfaces eagerly instead.
    failures: HeldProbeFailures,
}

/// The probe thread's failures, held until the walk writes them.
///
/// Each owns a clone of the driver row and of the build row it failed on, and
/// under `match: all` a hot key adds one per failing pair, so their number
/// grows with the fan-out rather than with the driver. Both stores keep a
/// bounded part in memory, charged to the combine's consumer, and the rest on
/// disk. A spill file holds one schema, so the build rows have a store of
/// their own instead of ending the driver rows' file at every failure.
struct HeldProbeFailures {
    drivers: HeldRows<HeldProbeFailure>,
    /// One row for each of `drivers` with `has_build`, in the same order.
    builds: HeldRows<crate::executor::stream_event::SourceRowId>,
}

/// A held [`ProbeFailure`] without its records.
#[derive(serde::Serialize, serde::Deserialize)]
struct HeldProbeFailure {
    rn: crate::executor::stream_event::SourceRowId,
    has_build: bool,
    message: String,
    field: Option<String>,
    value: Option<Value>,
    id: [u8; 16],
    at: chrono::DateTime<chrono::Utc>,
}

impl HeldProbeFailures {
    fn new(
        name: &str,
        charge: &Arc<crate::pipeline::memory::ConsumerHandle>,
        run: HeldRowsRun,
    ) -> Self {
        Self {
            drivers: HeldRows::new(name, Arc::clone(charge), run.clone()),
            builds: HeldRows::new(name, Arc::clone(charge), run),
        }
    }

    fn push(&mut self, failure: ProbeFailure) -> Result<(), PipelineError> {
        let held = HeldProbeFailure {
            rn: failure.rn,
            has_build: failure.matched_build.is_some(),
            message: failure.error.to_string(),
            field: failure
                .error
                .triggering_field
                .as_ref()
                .map(|field| field.to_string()),
            value: failure.error.triggering_value(),
            id: failure.failed_at.id().into_bytes(),
            at: failure.failed_at.at(),
        };
        let heap = held.message.capacity()
            + held.field.as_ref().map_or(0, String::capacity)
            + held.value.as_ref().map_or(0, Value::heap_size);
        if let Some(build) = failure.matched_build {
            self.builds.push(build.record, build.row, 0)?;
        }
        self.drivers.push(failure.probe_record, held, heap)
    }

    /// Write every failure as [`dispatch_combine_output_error`] would have.
    fn write(
        self,
        ctx: &mut ExecutorContext<'_>,
        node_idx: NodeIndex,
        name: &str,
    ) -> Result<(), PipelineError> {
        let mut builds = self.builds.drain();
        for row in self.drivers.drain() {
            let (probe_record, held) = row?;
            let matched_build = if held.has_build {
                let (record, row) = builds.next().unwrap_or_else(|| {
                    Err(PipelineError::Internal {
                        op: "combine",
                        node: name.to_string(),
                        detail: "a held failure lost the build row it names".to_string(),
                    })
                })?;
                Some(MatchedBuildFailure { record, row })
            } else {
                None
            };
            write_combine_output_failure(
                ctx,
                node_idx,
                &probe_record,
                held.rn,
                matched_build.as_ref(),
                name,
                CombineFailureCause {
                    message: held.message,
                    field: held.field.map(Arc::from),
                    value: held.value,
                    failed_at: DlqFailureStamp::from_parts(
                        uuid::Uuid::from_bytes(held.id),
                        held.at,
                    ),
                },
            )?;
        }
        Ok(())
    }
}

/// Drive an inline hash build-probe Combine's probe (driver) side off a
/// bounded channel the driver producer fills, instead of pre-draining the
/// driver's whole output from a charged `node_buffers` slot. The build-side
/// hash table is already materialized inside `kernel` before this runs.
///
/// Build-before-probe is the deadlock-free invariant this enforces: the
/// hash table is complete (it lives in `kernel`) before the driver producer
/// is redispatched, so the probe never reads an incomplete table. The probe
/// consumer runs on its OWN scoped thread and is live before the driver's
/// first `send`, so the bounded channel can never deadlock — a slow driver
/// stalls on a full channel and the probe paces it; a slow probe (large
/// fan-out) back-pressures the driver → Source. The finalize is trivial
/// (the hash table is read-only), so there is no blocking finalize half.
///
/// The probe thread holds no `&mut ExecutorContext`; it accumulates cursor
/// advances, driver-snapshot floors, and DLQ failures into
/// [`StreamingProbeEffects`], replayed on the dispatch thread after the
/// scope joins so rollback cursors, the per-fold rewind snapshot, and DLQ
/// sequencing match the drain-to-`Vec` path exactly. Mid-stream
/// `$source.count` is `None` (the driver's total is unknown until its
/// Source's stream ends), the same defer-emit semantic the streaming
/// Aggregate ingest uses.
///
/// The materialized loop writes each driver's failures as it goes. This
/// thread has no way to reach the dead-letter output until it joins, so it
/// holds them in [`HeldProbeFailures`], charged to `held`, the combine's own
/// consumer, and on disk past a bound. The thread polls the arbitrator once
/// 10,000 output rows have accrued, as that loop does, and only between
/// drivers.
#[allow(clippy::too_many_arguments)]
fn run_streaming_combine_probe(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    producer_idx: NodeIndex,
    name: &str,
    kernel: &CombineProbeKernel<'_>,
    budget: &crate::pipeline::memory::MemoryArbitrator,
    held: &Arc<crate::pipeline::memory::ConsumerHandle>,
) -> Result<StreamingProbeOutput, PipelineError> {
    use crate::executor::stream_event::StreamEvent;
    use cxl::eval::EvalContext;

    let expected_input = current_dag.graph[producer_idx]
        .output_schema_in(current_dag)
        .clone();
    let upstream_name = current_dag.graph[producer_idx].name().to_string();

    // Install the bounded streaming-ingest channel keyed by the driver
    // producer's index, so its dispatch arm streams into it with no
    // producer-side change. The probe thread's per-record `sub_bytes`
    // discharge nets the producer's per-batch charge to zero.
    let crate::executor::stream_hop::StreamingIngestHop {
        rx,
        end: hop_end,
        charge_handle,
        charge_consumer_id,
    } = ctx.install_streaming_ingest_channel(
        producer_idx,
        current_dag.graph[producer_idx].name(),
        name,
    )?;

    // Copy the stable-context references out of `ctx` before the scope so
    // the probe thread borrows `&'a StableEvalContext` directly (shared,
    // `Sync`) rather than through the `&mut ctx` the main thread holds for
    // the driver redispatch — the two borrows are disjoint.
    let stable = ctx.stable;
    let source_batch_arc = ctx.source_batch_arc;
    let ingestion_timestamp = ctx.source_ingestion_timestamp;
    let allocation_resources = ctx.allocation_resources.clone();
    // The hard-limit check names the combine's own consumer, as the
    // materialized loop's does.
    let inline_requester = held.requester();

    let mut effects = StreamingProbeEffects {
        cursor_advances: Default::default(),
        failures: HeldProbeFailures::new(name, held, HeldRowsRun::from_ctx(ctx)),
    };
    let mut output_records: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    let mut driver_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
    let mut counters = ProbeCounters::default();
    let mut input_count: u64 = 0;

    // Run the probe recv loop and the driver producer concurrently. The
    // scoped thread owns the channel drain + probe; the main thread
    // redispatches the driver, which streams into the channel, and then
    // ends the hop if the driver returned `Ok`. The probe completes only on
    // that End: a channel that closes without it means the driver failed or
    // was stopped, and the probe completes nothing. Both results are
    // settled together by `settle_hop`; the probe thread drains to
    // disconnect on every error exit so neither a driver `send` nor the End
    // can block on a dead consumer.
    let hop_ends = ctx.hop_ends.clone();
    let failure_stop = ctx.failure_stop.clone();
    let probe_result: Result<(), PipelineError> = std::thread::scope(|scope| {
        let handle = scope.spawn(|| {
            // The thread owns the receiver, so a panic on it drops the
            // receiver and a driver's next `send` fails instead of blocking.
            let mut rx = rx;
            let mut completed = false;
            let mut probe = || -> Result<crate::executor::stream_hop::HopVerdict, PipelineError> {
                let mut probe_keys_buf: Vec<Value> =
                    Vec::with_capacity(kernel.probe_extractor.len());
                // One driver's failures, held after each probe.
                let mut probe_failures: Vec<ProbeFailure> = Vec::new();
                let mut budget_cadence: usize = 0;
                let verdict = loop {
                    let event = match crate::executor::stream_hop::next_event(&mut rx) {
                        std::ops::ControlFlow::Continue(event) => event,
                        std::ops::ControlFlow::Break(verdict) => break verdict,
                    };
                    let (record, rn) = match event {
                        StreamEvent::Record(r, rn) => (r, rn),
                        // Punctuations carry zero record charge (no `sub_bytes`
                        // discharge, no `input_count` increment), so collect them
                        // for post-join reconciliation with the build side rather
                        // than dropping them. The driver's document boundaries
                        // must reach a downstream per-document consumer.
                        StreamEvent::Punctuation(p) => {
                            driver_puncts.push(p);
                            continue;
                        }
                    };
                    // Discharge this record's per-row cost — the consume half of
                    // the driver's per-batch admit. The formula matches the
                    // charge so a fully-drained stream nets to zero.
                    charge_handle.sub_bytes(
                        crate::executor::node_buffer::unaccounted_record_byte_cost(
                            &record,
                            &allocation_resources,
                        ),
                    );
                    input_count += 1;

                    let source_file_arc = source_file_arc_of(&record);
                    let source_name_arc = source_name_arc_of(&record);

                    // Operator-entry schema check, mirroring the materialized
                    // driver-side `check_input_schema` loop.
                    check_input_schema(
                        &expected_input,
                        record.schema(),
                        name,
                        "combine",
                        &upstream_name,
                    )?;

                    // Record the driver source and its cursor advance for replay.
                    effects.cursor_advances.note(&source_name_arc, rn);

                    // Mid-stream `$source.count` is `None` (the driver's total
                    // is unknown until its Source's stream ends) — the same
                    // defer-emit semantic the streaming Aggregate ingest uses.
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

                    let before = output_records.len();
                    kernel.probe_row(
                        &eval_ctx,
                        &record,
                        rn,
                        &mut probe_keys_buf,
                        ProbeSink {
                            rows: &mut output_records,
                            failures: &mut probe_failures,
                            counters: &mut counters,
                        },
                    )?;

                    // The opt-in `max_output_rows` cap (E325) is enforced per-row inside
                    // `kernel.probe_row`; when it trips, `probe_row` returns `Err`, which
                    // funnels through the unified drain-then-return site below.

                    for failure in probe_failures.drain(..) {
                        effects.failures.push(failure)?;
                    }

                    // Budget check every 10K emitted records, the same cadence
                    // and abort the materialized loop uses. Failures do not
                    // count: their store bounds what they keep in memory.
                    budget_cadence += output_records.len() - before;
                    // The probe thread is off the walk, so the check refuses at
                    // once, with no reclaim round, when the run is past its limit.
                    if budget_cadence >= 10_000
                        && let Err(report) = budget.check_hard_limit(
                            name,
                            clinker_plan::runtime_error::MemorySurface::JoinState,
                            inline_requester,
                            0,
                        )
                    {
                        return Err(PipelineError::MemoryBudgetExceeded { report });
                    }
                    if budget_cadence >= 10_000 {
                        budget_cadence = 0;
                    }
                };
                // Only the driver's End completes the probe: a closed channel
                // is a prefix of the driver's output, which joins nothing.
                completed = verdict == crate::executor::stream_hop::HopVerdict::Ended;
                Ok(verdict)
            };
            // A governed allocation this worker was refused ends the probe
            // here, on the thread that recorded the refusal's report.
            let result = crate::pipeline::memory::ledger::convert_governed_refusal(
                probe(),
                name,
                clinker_plan::runtime_error::MemorySurface::JoinState,
            );
            if result.is_err() {
                // Trip run-wide failure stop BEFORE draining so upstream
                // readers and producers stop promptly instead of reading to
                // EOF. Keep draining to disconnect so neither a driver blocked
                // on the bounded `send` nor the End can deadlock the join.
                failure_stop.trip();
                crate::executor::stream_hop::discard_until_closed(
                    &mut rx,
                    &charge_handle,
                    &allocation_resources,
                );
            }
            hop_ends.record(name, result.as_ref().ok().copied(), completed);
            result
        });

        // Redispatch the driver producer on the main thread. Clear its
        // probe-edge entry first so the dispatcher's streaming-probe
        // short-circuit (which made the producer's own topo turn a no-op)
        // does not fire again here — this is the one turn the producer must
        // actually run. It takes the sender we installed and streams into
        // the channel.
        ctx.streaming_combine_probe_edges.remove(&producer_idx);
        let producer_result =
            crate::executor::dispatch::dispatch_plan_node(ctx, current_dag, producer_idx);
        // Belt-and-suspenders: a producer error may leave its sender on
        // `ctx`; remove it so only the hop's end still holds the channel.
        ctx.streaming_output_senders.remove(&producer_idx);
        // The driver's whole output is on the channel only when it returned
        // `Ok` and no downstream failure tripped `failure_stop`. Otherwise the
        // end is dropped unsent, and the channel closes without End once the
        // last sender is gone, so the join below cannot wait on a channel that
        // stays open.
        if producer_result.is_ok() && !ctx.failure_stop.is_stopped() {
            hop_end.end();
        } else {
            drop(hop_end);
        }

        let probe = handle.join().unwrap_or_else(|_| {
            Err(PipelineError::Internal {
                op: "combine",
                node: name.to_string(),
                detail: "streaming combine probe thread panicked".to_string(),
            })
        });
        // The step was cut short by its producer's failure, not by its own.
        ctx.steps.failed_upstream = producer_result.is_err()
            && matches!(
                probe,
                Ok(crate::executor::stream_hop::HopVerdict::UpstreamIncomplete)
            );
        crate::executor::stream_hop::settle_hop(name, &upstream_name, probe, producer_result)
    });

    // Charge bookkeeping is complete: the driver charged each batch and the
    // probe thread discharged each processed or discarded record. Unregister
    // the per-edge consumer without masking an accounting mismatch.
    ctx.streaming_charge_consumers.remove(&producer_idx);
    ctx.memory_budget.unregister_consumer(charge_consumer_id);

    probe_result?;

    // Capture each driver source's pre-fold floor from its LIVE cursor and
    // merge it into the installed combine snapshot, BEFORE the deferred
    // combine advances replay below. At this point the producer has fully
    // advanced its sources (it ran to completion on the main thread inside
    // the scope) but the combine's own operator-entry advance has not — so
    // the live cursor is exactly the floor the materialized path captures at
    // fold start. `or_insert` leaves any existing build-side entry (a source
    // that also drives) untouched.
    let driver_floors: Vec<(Arc<str>, u64)> = effects
        .cursor_advances
        .sources()
        .map(|src| {
            let floor = ctx.rollback_cursors.get(src).copied().unwrap_or(0);
            (Arc::clone(src), floor)
        })
        .collect();
    if let Some(snapshot) = ctx.combine_input_snapshots.get_mut(&node_idx) {
        for (src, floor) in driver_floors {
            snapshot.entry(src).or_insert(floor);
        }
    }

    // Replay the per-record side effects the probe thread accumulated. The
    // cursor advances keep rollback / watermark state consistent; the DLQ
    // failures route through the same recoverable path the inline loop uses.
    effects.cursor_advances.replay(ctx);
    effects.failures.write(ctx, node_idx, name)?;

    ctx.counters.filtered_count += counters.filtered;
    ctx.counters.distinct_count += counters.distinct;

    Ok(StreamingProbeOutput {
        output_records,
        input_count,
        driver_puncts,
    })
}

/// A recoverable combine output-row failure deferred for DLQ routing. The
/// streaming-probe thread cannot touch `&mut ExecutorContext`, so it
/// holds these ([`HeldProbeFailures`]) and the dispatch thread writes each
/// after the probe scope joins — matching the inline path's per-row routing in
/// channel-arrival order.
struct ProbeFailure {
    probe_record: Record,
    rn: crate::executor::stream_event::SourceRowId,
    matched_build: Option<MatchedBuildFailure>,
    error: cxl::eval::EvalError,
    /// Taken as the probe observed the failure, on whichever thread ran it.
    failed_at: DlqFailureStamp,
}

// Finite previews charge each output before retaining it. A driver can
// match many build records, so a post-driver limit would arrive too late.
trait ProbeRows {
    // Only a proven miss reaches apply_on_miss. A body filter can also
    // leave the output empty, so the preview must observe that decision.
    #[cfg(feature = "debugger")]
    fn missed(&mut self) {}

    // Only the matched body has a lookup parent. A null-filled miss
    // or a failed residual must never produce a relationship.
    #[cfg(feature = "debugger")]
    fn filtered_match(&mut self, _index: Self::BuildIndex) {}

    // Live dispatch pays no per-match storage for debugger event positions.
    type BuildIndex: Copy;
    fn build_index(&self, index: usize) -> Self::BuildIndex;
    // Live dispatch only needs the driver. The preview sink also records
    // the build source selected by the kernel after residual and body checks.
    fn matched(
        &mut self,
        row: (Record, crate::executor::SourceRowId),
        _lookup: crate::executor::SourceRowId,
        _index: Self::BuildIndex,
    ) -> Result<(), PipelineError> {
        self.emit(row)
    }
    fn len(&self) -> usize;
    fn emit(&mut self, row: (Record, crate::executor::SourceRowId)) -> Result<(), PipelineError>;
}
impl ProbeRows for Vec<(Record, crate::executor::SourceRowId)> {
    type BuildIndex = ();
    fn build_index(&self, _: usize) {}
    fn len(&self) -> usize {
        Vec::len(self)
    }
    fn emit(&mut self, row: (Record, crate::executor::SourceRowId)) -> Result<(), PipelineError> {
        self.push(row);
        Ok(())
    }
}

/// Where [`CombineProbeKernel::probe_row`] puts what one driver produced:
/// its output rows, its recoverable failures, and its skip counts.
struct ProbeSink<'a, R> {
    rows: &'a mut R,
    failures: &'a mut Vec<ProbeFailure>,
    counters: &'a mut ProbeCounters,
}

/// `distinct` / `filtered` skip counts the probe kernel accumulates so the
/// streaming thread (which holds no `&mut ExecutorContext`) can fold them
/// into `ctx.counters` after the join, exactly as the inline loop folds
/// them inline.
#[derive(Default)]
struct ProbeCounters {
    filtered: u64,
    distinct: u64,
}

/// The inline hash build-probe matching kernel for a single driver
/// (probe-side) record. Owns the fully-materialized build-side hash table
/// and every per-combine artifact the probe reads; holds no
/// `&mut ExecutorContext`, so it runs identically on the dispatch thread
/// (materialized path) and on a scoped probe thread (streaming path),
/// guaranteeing a byte-identical result set across the two paths.
///
/// The kernel borrows the hash table and the per-combine metadata for its
/// lifetime; the build side is complete before the first `probe_row` call,
/// so the table is read-only throughout.
struct CombineProbeKernel<'k> {
    name: &'k str,
    hash_table: &'k crate::pipeline::combine::CombineHashTable,
    /// Build-side identities in the hash table's stable insertion order.
    build_row_ids: &'k [crate::executor::stream_event::SourceRowId],
    resolver_mapping: &'k crate::executor::combine::CombineResolverMapping,
    probe_extractor: &'k crate::pipeline::combine::KeyExtractor,
    decomposed: &'k clinker_plan::plan::combine::DecomposedPredicate,
    /// Body typed program, `None` for `match: collect` (empty body) and
    /// body-less synthetic N-ary steps.
    body_program: Option<Arc<TypedProgram>>,
    combine_output_schema: Option<SharedStorage<clinker_record::Schema>>,
    build_qualifier: &'k str,
    match_mode: clinker_plan::config::pipeline_node::MatchMode,
    on_miss: clinker_plan::config::pipeline_node::OnMiss,
    /// Opt-in per-combine output-row cap (E325); `None` is unlimited. Enforced
    /// per driver against the shared output vec's cumulative length in both the
    /// materialized and streaming probe loops that drive this kernel.
    max_output_rows: Option<u64>,
    propagate_ck: &'k clinker_plan::config::pipeline_node::PropagateCkSpec,
    /// Whether `ErrorStrategy::FailFast` is active: surface a recoverable
    /// per-row eval failure as `Err` rather than deferring it to the DLQ.
    /// Constant for the whole probe, so it lives on the kernel rather than
    /// a per-call argument.
    fail_fast: bool,
}

impl CombineProbeKernel<'_> {
    fn build_row_id(
        &self,
        index: usize,
    ) -> Result<crate::executor::stream_event::SourceRowId, PipelineError> {
        crate::pipeline::combine::matched_build_row(self.build_row_ids, index, "combine", self.name)
    }

    /// Fail loud with E325 if the combine's cumulative output has already reached
    /// the opt-in `max_output_rows` cap. Called before each output push, so the
    /// cap is enforced per-row (exactly `cap` rows land, the first over-cap row
    /// aborts) — the same granularity the spill-backed strategies use, so every
    /// combine strategy matches the documented behavior.
    fn check_output_cap(&self, current_len: usize) -> Result<(), PipelineError> {
        if let Some(cap) = self.max_output_rows
            && current_len as u64 >= cap
        {
            return Err(PipelineError::CombineOutputCapExceeded {
                combine: self.name.to_string(),
                cap,
            });
        }
        Ok(())
    }

    /// The residual's outcome for one `(driver, build)` pair, or `True` when
    /// the predicate has no residual beyond its equality keys.
    fn residual_outcome(
        &self,
        residual_eval: Option<&mut ProgramEvaluator>,
        eval_ctx: &cxl::eval::EvalContext<'_>,
        probe_record: &Record,
        build_record: &Record,
    ) -> Result<PredicateOutcome, PipelineError> {
        let Some(residual_eval) = residual_eval else {
            return Ok(PredicateOutcome::True);
        };
        let resolver = crate::executor::combine::CombineResolver::new(
            self.resolver_mapping,
            probe_record,
            Some(build_record),
        );
        eval_predicate::<NullStorage>(
            residual_eval,
            eval_ctx,
            &resolver,
            "combine residual",
            self.name,
        )
    }

    /// Apply `on_miss` to a driver whose scan found no true and no failed
    /// candidate: `skip` drops it, `error` raises E319, `null_fields` runs the
    /// body over the driver alone. `_miss` is the scan's proof that the
    /// driver is a miss.
    fn apply_on_miss(
        &self,
        _miss: MissToken,
        eval_ctx: &cxl::eval::EvalContext<'_>,
        probe_record: &Record,
        rn: crate::executor::stream_event::SourceRowId,
        sink: ProbeSink<'_, impl ProbeRows>,
    ) -> Result<(), PipelineError> {
        use crate::executor::combine::CombineResolver;
        use clinker_plan::config::pipeline_node::OnMiss;
        let ProbeSink {
            rows: out,
            failures,
            counters,
        } = sink;
        let name = self.name;
        #[cfg(feature = "debugger")]
        out.missed();
        match self.on_miss {
            OnMiss::Skip => Ok(()),
            OnMiss::Error => Err(PipelineError::CombineMissingMatch {
                combine: name.to_string(),
                driver_row: rn.ordinal(),
            }),
            OnMiss::NullFields => {
                let resolver = CombineResolver::new(self.resolver_mapping, probe_record, None);
                let body =
                    self.body_program
                        .as_ref()
                        .ok_or_else(|| PipelineError::PlanMismatch {
                            op: "combine",
                            node: name.to_string(),
                            detail: "combine body typed program missing for on_miss: null_fields"
                                .to_string(),
                        })?;
                let mut evaluator = ProgramEvaluator::new(Arc::clone(body), false);
                match evaluator.eval_record::<NullStorage>(eval_ctx, &resolver, None) {
                    Ok(EvalResult::Emit {
                        fields: emitted,
                        record_vars,
                        ..
                    }) => {
                        let mut rec = match self.combine_output_schema.as_ref() {
                            Some(s) => widen_record_to_schema(probe_record, s),
                            None => probe_record.clone(),
                        };
                        for (n, v) in emitted {
                            rec.set(&n, v);
                        }
                        for (k, v) in *record_vars {
                            let _ = rec.set_record_var(&k, v);
                        }
                        self.check_output_cap(out.len())?;
                        out.emit((rec, rn))?;
                        Ok(())
                    }
                    Ok(EvalResult::Skip(SkipReason::Filtered)) => {
                        counters.filtered += 1;
                        Ok(())
                    }
                    Ok(EvalResult::Skip(SkipReason::Duplicate)) => {
                        counters.distinct += 1;
                        Ok(())
                    }
                    Ok(EvalResult::EmitMany { .. }) => Err(PipelineError::PlanMismatch {
                        op: "combine on_miss body",
                        node: name.to_string(),
                        detail: "emit_each fan-out is not supported in a combine body".into(),
                    }),
                    Err(e) => {
                        if self.fail_fast {
                            return Err(PipelineError::from(e));
                        }
                        // on_miss path: no build row matched, so only the
                        // driver source rewinds.
                        failures.push(ProbeFailure {
                            probe_record: probe_record.clone(),
                            rn,
                            matched_build: None,
                            error: e,
                            failed_at: DlqFailureStamp::now(),
                        });
                        Ok(())
                    }
                }
            }
        }
    }

    /// Probe one driver record against the materialized hash table, pushing
    /// every emitted `(Record, row_num)` into `out`, every recoverable
    /// output-stage failure into `failures`, and accumulating `distinct` /
    /// `filtered` skips into `counters`.
    ///
    /// Each candidate's residual outcome feeds one [`DriverScan`], so the
    /// driver's verdict is the one every join strategy reaches: a failing
    /// residual is neither a match nor a miss. Under `all` each failed pair is
    /// one failure, with that pair's build row, and each true pair runs the
    /// body; under `first` the earliest candidate that is not "not true"
    /// decides; under `collect` a failed candidate leaves no row. Only a
    /// driver with no true and no failed candidate reaches `on_miss`. A
    /// probe-key or `on_miss: null_fields` failure is one failure with no
    /// build row. Fatal errors (`FailFast`
    /// surfacing, `on_miss: error`, planner-invariant violations) return
    /// `Err`. The caller routes `failures` through the DLQ; the signature is
    /// `&mut ExecutorContext`-free so the streaming probe thread can call it.
    fn probe_row(
        &self,
        eval_ctx: &cxl::eval::EvalContext<'_>,
        probe_record: &Record,
        rn: crate::executor::stream_event::SourceRowId,
        probe_keys_buf: &mut Vec<Value>,
        sink: ProbeSink<'_, impl ProbeRows>,
    ) -> Result<(), PipelineError> {
        let ProbeSink {
            rows: out,
            failures,
            counters,
        } = sink;
        use crate::executor::combine::CombineResolver;
        use clinker_plan::config::pipeline_node::MatchMode;

        let name = self.name;

        let probe_key_resolver = CombineResolver::new(self.resolver_mapping, probe_record, None);
        probe_keys_buf.clear();
        if let Err(e) =
            self.probe_extractor
                .extract_into(eval_ctx, &probe_key_resolver, probe_keys_buf)
        {
            if self.fail_fast {
                return Err(PipelineError::Compilation {
                    transform_name: name.to_string(),
                    messages: vec![format!("combine probe key eval error: {e}")],
                });
            }
            // No build candidate matched yet — the failure is on the probe
            // key itself, so only the driver source rewinds.
            failures.push(ProbeFailure {
                probe_record: probe_record.clone(),
                rn,
                matched_build: None,
                error: e,
                failed_at: DlqFailureStamp::now(),
            });
            return Ok(());
        }

        let mut residual_eval = self
            .decomposed
            .residual
            .as_ref()
            .map(|residual| ProgramEvaluator::new(Arc::clone(residual), false));

        match self.match_mode {
            MatchMode::Collect => {
                let mut scan: DriverScan<(), ProbeFailure> = DriverScan::new(MatchMode::Collect);
                let mut arr: Vec<Value> = Vec::new();
                let mut first_collected_build: Option<Record> = None;
                let mut truncated = false;
                let probe_iter = self.hash_table.probe(probe_keys_buf);
                // The table yields a key's candidates in build arrival order,
                // so the walk position is the candidate order.
                for (order, candidate) in probe_iter.enumerate() {
                    let order = order as u64;
                    let admit = match self.residual_outcome(
                        residual_eval.as_mut(),
                        eval_ctx,
                        probe_record,
                        candidate.record,
                    )? {
                        PredicateOutcome::True => scan.observe_true(order, || ()),
                        PredicateOutcome::NotTrue => continue,
                        PredicateOutcome::Failed(e) => {
                            let row = self.build_row_id(candidate.index)?;
                            scan.observe_failed(order, || ProbeFailure {
                                probe_record: probe_record.clone(),
                                rn,
                                matched_build: Some(MatchedBuildFailure {
                                    record: candidate.record.clone(),
                                    row,
                                }),
                                error: e,
                                failed_at: DlqFailureStamp::now(),
                            })
                        }
                    };
                    match admit {
                        Admit::Take => {
                            if arr.len() >= COLLECT_PER_GROUP_CAP {
                                // Past the cap no element is kept, but every
                                // later candidate is still evaluated so each
                                // failure among them is written.
                                truncated = true;
                                continue;
                            }
                            if first_collected_build.is_none() {
                                first_collected_build = Some(candidate.record.clone());
                            }
                            // Build a `Value::Map` for every matched build
                            // record, preserving its own schema order.
                            // `iter_user_fields` filters engine-stamped columns
                            // (`$ck.*`, `$widened`) so a build record's sidecar
                            // Map payload never nests and reaches the writer as
                            // a nested Map.
                            let mut m: IndexMap<OwnedKey, Value> = IndexMap::new();
                            for (fname, val) in candidate.record.iter_user_fields() {
                                m.insert(fname.into(), val.clone());
                            }
                            arr.push(Value::Map(OwnedMap::from_map(m)));
                        }
                        Admit::Fail(failure) => {
                            if self.fail_fast {
                                return Err(PipelineError::from(failure.error));
                            }
                            failures.push(failure);
                            // The array is unknown now; release what it held.
                            arr = Vec::new();
                            first_collected_build = None;
                        }
                        Admit::Decides { .. } | Admit::Ignore => {}
                    }
                }
                match scan.finish() {
                    DriverVerdict::Collected => {}
                    DriverVerdict::CollectFailed => return Ok(()),
                    other => return Err(other.mode_mismatch("combine", name)),
                }
                if truncated {
                    eprintln!(
                        "W: combine {:?} match: collect truncated at \
                         {COLLECT_PER_GROUP_CAP} matches for driver row {}",
                        name, rn
                    );
                }
                let mut rec = match self.combine_output_schema.as_ref() {
                    Some(s) => widen_record_to_schema(probe_record, s),
                    None => probe_record.clone(),
                };
                if let Some(first_build) = first_collected_build.as_ref() {
                    crate::executor::copy_build_ck_columns(
                        &mut rec,
                        first_build,
                        self.propagate_ck,
                    );
                }
                rec.set(
                    self.build_qualifier,
                    Value::Array(OwnedValues::from_vec(arr)),
                );
                self.check_output_cap(out.len())?;
                out.emit((rec, rn))?;
                Ok(())
            }

            MatchMode::First | MatchMode::All => {
                // Residual pass. Clone each true candidate's build record
                // before dropping the iterator so the body evaluator borrow
                // doesn't alias the hash-table borrow.
                let mut scan: DriverScan<_, ProbeFailure> = DriverScan::new(self.match_mode);
                let mut taken = Vec::new();
                let probe_iter = self.hash_table.probe(probe_keys_buf);
                // The table yields a key's candidates in build arrival order,
                // so the walk position is the candidate order and a `first`
                // driver stops at its deciding candidate.
                for (order, candidate) in probe_iter.enumerate() {
                    if scan.settled() {
                        break;
                    }
                    let order = order as u64;
                    let row = self.build_row_id(candidate.index)?;
                    match self.residual_outcome(
                        residual_eval.as_mut(),
                        eval_ctx,
                        probe_record,
                        candidate.record,
                    )? {
                        PredicateOutcome::True => {
                            let matched = || {
                                (
                                    MatchedBuildFailure {
                                        record: candidate.record.clone(),
                                        row,
                                    },
                                    out.build_index(candidate.index),
                                )
                            };
                            if let Admit::Take = scan.observe_true(order, matched) {
                                taken.push(matched());
                            }
                        }
                        PredicateOutcome::NotTrue => {}
                        PredicateOutcome::Failed(e) => {
                            let admit = scan.observe_failed(order, || ProbeFailure {
                                probe_record: probe_record.clone(),
                                rn,
                                matched_build: Some(MatchedBuildFailure {
                                    record: candidate.record.clone(),
                                    row,
                                }),
                                error: e,
                                failed_at: DlqFailureStamp::now(),
                            });
                            if let Admit::Fail(failure) = admit {
                                if self.fail_fast {
                                    return Err(PipelineError::from(failure.error));
                                }
                                failures.push(failure);
                            }
                        }
                    }
                }

                let matched_records = match scan.finish() {
                    DriverVerdict::Selected(pick) => vec![pick],
                    DriverVerdict::Pairs => taken,
                    DriverVerdict::FailedFirst(failure) => {
                        if self.fail_fast {
                            return Err(PipelineError::from(failure.error));
                        }
                        failures.push(failure);
                        return Ok(());
                    }
                    DriverVerdict::Miss(miss) => {
                        return self.apply_on_miss(
                            miss,
                            eval_ctx,
                            probe_record,
                            rn,
                            ProbeSink {
                                rows: out,
                                failures,
                                counters,
                            },
                        );
                    }
                    other => return Err(other.mode_mismatch("combine", name)),
                };

                if let Some(body) = self.body_program.as_ref() {
                    let mut evaluator = ProgramEvaluator::new(Arc::clone(body), false);
                    for (matched, index) in &matched_records {
                        let resolver = CombineResolver::new(
                            self.resolver_mapping,
                            probe_record,
                            Some(&matched.record),
                        );
                        match evaluator.eval_record::<NullStorage>(eval_ctx, &resolver, None) {
                            Ok(EvalResult::Emit {
                                fields: emitted,
                                record_vars,
                                ..
                            }) => {
                                let mut rec = match self.combine_output_schema.as_ref() {
                                    Some(s) => widen_record_to_schema(probe_record, s),
                                    None => probe_record.clone(),
                                };
                                for (n, v) in emitted {
                                    rec.set(&n, v);
                                }
                                for (k, v) in *record_vars {
                                    let _ = rec.set_record_var(&k, v);
                                }
                                crate::executor::copy_build_ck_columns(
                                    &mut rec,
                                    &matched.record,
                                    self.propagate_ck,
                                );
                                self.check_output_cap(out.len())?;
                                out.matched((rec, rn), matched.row, *index)?;
                            }
                            Ok(EvalResult::Skip(SkipReason::Filtered)) => {
                                #[cfg(feature = "debugger")]
                                out.filtered_match(*index);
                                counters.filtered += 1;
                            }
                            Ok(EvalResult::Skip(SkipReason::Duplicate)) => counters.distinct += 1,
                            Ok(EvalResult::EmitMany { .. }) => {
                                return Err(PipelineError::PlanMismatch {
                                    op: "combine matched body",
                                    node: name.to_string(),
                                    detail: "emit_each fan-out is not supported in a combine body"
                                        .into(),
                                });
                            }
                            Err(e) => {
                                if self.fail_fast {
                                    return Err(PipelineError::from(e));
                                }
                                failures.push(ProbeFailure {
                                    probe_record: probe_record.clone(),
                                    rn,
                                    matched_build: Some(matched.clone()),
                                    error: e,
                                    failed_at: DlqFailureStamp::now(),
                                });
                                continue;
                            }
                        }
                    }
                    Ok(())
                } else {
                    // Body-less synthetic step from N-ary combine
                    // decomposition: the encoded output schema concatenates
                    // driver columns then build columns. Emit one record per
                    // match by concatenating value slices onto the encoded
                    // `SharedStorage<Schema>`. Build-side `$ck.<field>` values are
                    // already in the concatenated tail under their encoded
                    // names, recovered later by `widen_record_to_schema`.
                    let target_schema =
                        self.combine_output_schema
                            .as_ref()
                            .ok_or_else(|| PipelineError::PlanMismatch {
                                op: "combine",
                                node: name.to_string(),
                                detail: "synthetic combine step has no output schema; decomposition pass did not run"
                                    .to_string(),
                            })?;
                    for (matched, index) in &matched_records {
                        let mut values: Vec<Value> =
                            Vec::with_capacity(target_schema.column_count());
                        values.extend(probe_record.values().iter().cloned());
                        values.extend(matched.record.values().iter().cloned());
                        if values.len() != target_schema.column_count() {
                            return Err(PipelineError::PlanMismatch {
                                op: "combine",
                                node: name.to_string(),
                                detail: format!(
                                    "synthetic combine step produced {} concatenated values; encoded schema has {} columns",
                                    values.len(),
                                    target_schema.column_count()
                                ),
                            });
                        }
                        let rec = Record::new(target_schema.clone(), values);
                        self.check_output_cap(out.len())?;
                        out.matched((rec, rn), matched.row, *index)?;
                    }
                    Ok(())
                }
            }
        }
    }
}

/// Route every deferred output-stage eval failure through the shared
/// `combine_output_row` dead-letter path, in visitation order. Both IEJoin
/// dispatch shapes hand back the same failure vector, so this runs once per
/// combine before the shape-specific row handling — and, like the singular
/// helper, MUST run while the pre-fold input snapshot is still installed so each
/// contributing source's rollback cursor rewinds to the right floor.
fn dispatch_combine_output_errors(
    ctx: &mut ExecutorContext<'_>,
    node_idx: NodeIndex,
    combine_name: &str,
    failures: Vec<crate::pipeline::combine::CombineOutputEvalFailure>,
) -> Result<(), PipelineError> {
    for f in failures {
        dispatch_combine_output_error(
            ctx,
            node_idx,
            &f.probe_record,
            f.row,
            f.matched_build.as_ref(),
            combine_name,
            f.error,
            f.failed_at,
        )?;
    }
    Ok(())
}

/// Outcome of draining a pure-range block-band combine's payload-sorted output.
enum BlockBandDrain {
    /// The output streamed straight to a downstream streaming `Output` writer
    /// over the back-pressure sink; no `node_buffers` slot was admitted.
    /// Carries the emitted row count for the probe-stage timer.
    Streamed(u64),
    /// The output was admitted to a `node_buffers` slot (resident or spilled).
    /// Carries the emitted row count for the probe-stage timer.
    Buffered(u64),
}

/// Resolve the spill-compression mode for a k-way merge over `files`: the
/// output-column width (from any surviving run's schema) against `batch_size`,
/// exactly as the emit-phase sort chose it, so an intermediate cascade run and
/// the run being merged share one on-disk format. The three block-band output
/// drains — streaming, materialize, and adopt-on-drain — resolve it through this
/// one helper so they stay in lockstep with each other and with `--explain`.
fn merge_compress_for<P>(
    ctx: &ExecutorContext<'_>,
    files: &[crate::pipeline::spill::SpillFile<P>],
    batch_size: usize,
) -> bool {
    ctx.spill_compress.resolve_for_schema(
        files
            .first()
            .map(|f| f.schema().column_count())
            .unwrap_or(0),
        batch_size as u64,
    )
}

/// Drain a pure-range block-band combine's bounded, payload-sorted output,
/// preserving the deterministic `(driver order, driver_idx, build_idx)` order
/// the sort realized.
///
/// This is the single drain seam for the block-band output axis, with two
/// targets chosen by the downstream edge's streaming eligibility:
///
/// - **Streaming.** When a downstream streaming `Output` certified this combine
///   as its producer, a sender is installed under `node_idx`; the sorted rows
///   drain straight through the back-pressure sink to the writer thread. A
///   spilled result streams from the lazy k-way run merge, so at most one batch
///   plus the merge's per-run fronts is live — the output axis is bounded
///   end-to-end, not just at the operator. The certification declines a
///   producer that roots a node-anchored window, so no sender exists for that
///   surface; the materialization guard stays authoritative here to also
///   exclude a cross-region tee.
/// - **Buffered.** Otherwise the output is admitted to a `node_buffers` slot.
///   Resident output (the whole result fit the sort buffer's byte threshold) is
///   admitted through the shared `admit_node_buffer` path, which itself spills
///   the slot if RSS pressure warrants. Spilled output streams straight from the
///   k-way run merge into a single node-buffer spill chunk, never
///   re-materializing the full result — so a blocking downstream stays bounded.
///   When a downstream window is rooted on this node or a deferred region
///   abuts one of its out-edges, the spilled result is materialized once —
///   those surfaces hold the whole set regardless — and admitted in memory.
fn drain_block_band_output(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    combine_name: &str,
    owned: OwnedSortedRows,
    row_count: u64,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
) -> Result<BlockBandDrain, PipelineError> {
    use crate::pipeline::sort_buffer::SortedOutput;
    let OwnedSortedRows { sorted, mut prior } = owned;
    let spill_allowed = node_buffer_spill_allowed(current_dag, node_idx);
    // A window root or cross-region tee needs the whole
    // slice materialized; the traversal that decides this is walked once and
    // reused by both the streaming guard and the spilled-buffer branch.
    let needs_materialization = block_band_output_needs_materialization(current_dag, node_idx)
        || crate::executor::step_observer::observed(ctx);

    // Streaming graft: drain the SAME payload-sorted handle through the
    // back-pressure sink instead of admitting a node-buffer. Take the sender
    // only when the materialization guard is clear (no window root, no
    // cross-region tee — those consume the whole slice) AND a sender is
    // present: taking it without draining would strand the writer thread on
    // records that never arrive.
    if !needs_materialization
        && let Some((sender, charge)) =
            ctx.take_streaming_hop(current_dag, node_idx, combine_name)?
    {
        let batch_size = ctx.batch_size;
        // Both output shapes drain the identical `(order, driver_idx,
        // build_idx)` sort, so the streamed rows arrive in the same order the
        // buffered path admits — the determinism the cross-limit tests pin
        // holds regardless of which drain target is chosen.
        let count = match sorted {
            SortedOutput::InMemory(pairs) => stream_block_band_rows(
                &sender,
                batch_size,
                combine_name,
                OutputDrainRows::memory(pairs, ctx.allocation_resources.clone()),
                puncts,
                &charge,
                prior,
            )?,
            SortedOutput::Spilled(files) => {
                // The k-way run merge is lazy — one resident record per open
                // run — so streaming its rows through the batcher keeps the
                // spilled result bounded, never re-materializing the slice.
                let merge_compress = merge_compress_for(ctx, &files, batch_size);
                let merger = crate::pipeline::spill_merge::SortedRunMerger::new_range_output(
                    files,
                    "combine payload-sorted output merge",
                    crate::pipeline::spill_merge::MergeBudget {
                        budget: &ctx.memory_budget,
                        node: combine_name,
                        compress: merge_compress,
                        charge_owner: None,
                    },
                )?;
                stream_block_band_rows(
                    &sender,
                    batch_size,
                    combine_name,
                    OutputDrainRows::Spilled(merger),
                    puncts,
                    &charge,
                    prior,
                )?
            }
        };
        return Ok(BlockBandDrain::Streamed(count));
    }

    match sorted {
        SortedOutput::InMemory(pairs) => {
            // The result fit the buffer's byte threshold, so it is already
            // bounded. Strip the sort payload back to `(record, order)` and admit
            // as the equi+range path does, running the window-root and
            // cross-region tee side effects (no-ops when neither applies).
            let rows: Vec<(Record, crate::executor::stream_event::SourceRowId)> = pairs
                .into_iter()
                .map(|(record, (order, _, _))| (record, order))
                .collect();
            if let Some(owner) = &mut prior {
                owner.resize(buffered_output_bytes(&rows, &ctx.allocation_resources) as u64);
            }
            finalize_node_rooted_windows(ctx, current_dag, node_idx, &rows)?;
            tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &rows)?;
            crate::executor::dispatch::admit_node_buffer_with_prior_owner(
                ctx,
                current_dag,
                combine_name,
                node_idx,
                crate::executor::dispatch::NodeBufferAdmission::with_prior_owner(
                    rows,
                    puncts,
                    prior.take(),
                ),
                spill_allowed,
            )?;
        }
        SortedOutput::Spilled(files) => {
            if spill_allowed && !needs_materialization {
                // Bounded path: adopt the already-spilled sorted runs whole into a
                // merge-on-drain node buffer. The runs stay on disk and k-way-merge
                // lazily when the downstream drains — one resident record per open
                // run — so a blocking consumer stays bounded and the result is
                // never re-serialized to a second chunk.
                adopt_spilled_runs_into_node_buffer(
                    ctx,
                    current_dag,
                    node_idx,
                    combine_name,
                    files,
                    row_count,
                    puncts,
                )?;
            } else {
                // A window root or cross-region tee needs
                // the whole slice; those surfaces are O(N) regardless, so
                // re-materialize the sorted stream once and admit it in memory.
                let merge_compress = merge_compress_for(ctx, &files, ctx.batch_size);
                let merger = crate::pipeline::spill_merge::SortedRunMerger::new_range_output(
                    files,
                    "combine payload-sorted output merge",
                    crate::pipeline::spill_merge::MergeBudget {
                        budget: &ctx.memory_budget,
                        node: combine_name,
                        compress: merge_compress,
                        charge_owner: None,
                    },
                )?;
                let mut rows: Vec<(Record, crate::executor::stream_event::SourceRowId)> =
                    Vec::new();
                let mut merger = merger;
                let mut row_heap = 0;
                while let Some(item) = merger.next() {
                    let (record, (order, _, _)) = item?;
                    row_heap += record.unaccounted_heap_size(&ctx.allocation_resources);
                    rows.push((record, order));
                    if let Some(owner) = &mut prior {
                        owner.resize(
                            (merger.retained_unaccounted_heap_bytes(&ctx.allocation_resources)
                                + row_heap
                                + rows.capacity() * std::mem::size_of::<(Record, RecordOrder)>())
                                as u64,
                        );
                    }
                }
                drop(merger);
                if let Some(owner) = &mut prior {
                    owner.resize(buffered_output_bytes(&rows, &ctx.allocation_resources) as u64);
                }
                finalize_node_rooted_windows(ctx, current_dag, node_idx, &rows)?;
                tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &rows)?;
                crate::executor::dispatch::admit_node_buffer_with_prior_owner(
                    ctx,
                    current_dag,
                    combine_name,
                    node_idx,
                    crate::executor::dispatch::NodeBufferAdmission::with_prior_owner(
                        rows,
                        puncts,
                        prior.take(),
                    ),
                    spill_allowed,
                )?;
            }
        }
    }
    Ok(BlockBandDrain::Buffered(row_count))
}

/// Stream a block-band combine's payload-sorted output rows straight to a
/// downstream streaming `Output` over the back-pressure sink, returning the
/// emitted row count.
///
/// The output vector or merge frontier stays charged to the streaming slot
/// while this drain owns it. Each transferred row switches atomically to the
/// existing record-width estimate on that same counter; variable Value heap
/// after transfer remains outside that legacy estimate. One producer batch
/// backing is retained until routing consumes it. The bounded channel paces
/// the drain, and punctuations follow records as on the buffered path.
fn stream_block_band_rows(
    sender: &crate::executor::stream_hop::HopSender,
    batch_size: usize,
    node_name: &str,
    rows: OutputDrainRows,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    charge: &crate::executor::batch_handoff::StreamingChargeHandle,
    prior: Option<crate::executor::batch_handoff::StreamingReservation>,
) -> Result<u64, PipelineError> {
    let batch_size = batch_size.max(1);
    let retained = charge.retain_from_prior(
        rows.retained_heap_bytes(charge.allocation_resources()) as u64,
        prior,
    );
    let mut rows = RetainedOutputDrain { rows, retained };
    let mut batch = RetainedOutputBatch::new(batch_size, charge);
    let route = |owned: RetainedOutputBatch| {
        let RetainedOutputBatch {
            batch,
            pending,
            container,
        } = owned;
        let result = charge.own_charged_batch(batch, pending).and_then(|batch| charge.route_charged_batch(batch, |events| {
            sender.send(crate::executor::stream_hop::HopMessage::Events(events)).map_err(|_| PipelineError::Internal {
                op: "executor", node: node_name.to_string(),
                detail: "streaming Sink writer task dropped its receiver before the output drain finished".into(),
            })
        }));
        drop(container);
        result
    };
    let mut count: u64 = 0;
    while let Some(item) = rows.rows.next() {
        if charge.is_stopped() {
            return Ok(count);
        }
        let (record, rn) = match item {
            Ok(row) => row,
            Err(read_error) => {
                // A producer delivers every row it emitted before it reports
                // its failure, so the step it streams into meets the rows in
                // order and fails on the earliest one it cannot take. The
                // read failure is later in the output than any pending row,
                // so it is the error returned even when the delivery fails.
                if let Err(delivery_error) = route(batch) {
                    tracing::warn!(
                        node = node_name,
                        error = %delivery_error,
                        "the Combine could not hand the rows it produced before its failure \
                         to the step it streams into; the run reports the Combine's failure"
                    );
                }
                return Err(read_error);
            }
        };
        rows.retained.transfer_row(
            &mut batch.pending,
            rows.rows.retained_heap_bytes(charge.allocation_resources()) as u64,
            crate::executor::node_buffer::unaccounted_record_byte_cost(
                &record,
                charge.allocation_resources(),
            ),
        );
        batch.batch.push_record(record, rn);
        batch
            .container
            .resize(batch.batch.retained_container_overhead());
        count += 1;
        if batch.batch.len() == batch_size {
            route(batch)?;
            // The routed vector is gone before the next one is allocated.
            batch = RetainedOutputBatch::new(batch_size, charge);
        }
    }
    drop(rows);
    for punct in puncts {
        if charge.is_stopped() {
            return Ok(count);
        }
        batch.batch.push_punctuation(punct);
        batch
            .container
            .resize(batch.batch.retained_container_overhead());
        if batch.batch.len() == batch_size {
            route(batch)?;
            batch = RetainedOutputBatch::new(batch_size, charge);
        }
    }
    if charge.is_stopped() {
        return Ok(count);
    }
    route(batch)?;
    Ok(count)
}

struct OwnedKernelOutput {
    kernel: crate::pipeline::iejoin::BlockBandOutput,
    prior: crate::executor::batch_handoff::StreamingReservation,
}
struct OwnedSortedRows {
    sorted: crate::pipeline::sort_buffer::SortedOutput<(RecordOrder, u64, u64)>,
    prior: Option<crate::executor::batch_handoff::StreamingReservation>,
}
fn sorted_output_retained_bytes(
    sorted: &crate::pipeline::sort_buffer::SortedOutput<(RecordOrder, u64, u64)>,
    resources: &clinker_record::owned_storage::AllocationResources,
) -> usize {
    match sorted {
        crate::pipeline::sort_buffer::SortedOutput::InMemory(rows) => {
            rows.capacity() * std::mem::size_of::<OutputPair>()
                + rows
                    .iter()
                    .map(|(record, _)| record.unaccounted_heap_size(resources))
                    .sum::<usize>()
        }
        crate::pipeline::sort_buffer::SortedOutput::Spilled(files) => {
            crate::pipeline::spill_merge::retained_unaccounted_spill_files_bytes(files, resources)
        }
    }
}
fn buffered_output_bytes(
    rows: &Vec<(Record, RecordOrder)>,
    resources: &clinker_record::owned_storage::AllocationResources,
) -> usize {
    rows.capacity() * std::mem::size_of::<(Record, RecordOrder)>()
        + rows
            .iter()
            .map(|(record, _)| record.unaccounted_heap_size(resources))
            .sum::<usize>()
}

type OutputPair = (Record, (RecordOrder, u64, u64));
// Fields drop in declaration order: storage always dies before its charge.
struct RetainedOutputDrain {
    rows: OutputDrainRows,
    retained: crate::executor::batch_handoff::StreamingReservation,
}
struct RetainedOutputBatch {
    batch: crate::executor::batch_handoff::EventBatch,
    pending: crate::executor::batch_handoff::StreamingReservation,
    container: crate::executor::batch_handoff::StreamingReservation,
}
impl RetainedOutputBatch {
    fn new(
        capacity: usize,
        charge: &crate::executor::batch_handoff::StreamingChargeHandle,
    ) -> Self {
        let batch = crate::executor::batch_handoff::EventBatch::with_capacity(capacity);
        let container = charge.retain_bytes(batch.retained_container_overhead());
        Self {
            batch,
            pending: charge.retain_bytes(0),
            container,
        }
    }
}
enum OutputDrainRows {
    Memory {
        rows: std::vec::IntoIter<OutputPair>,
        backing_bytes: usize,
        record_heap_bytes: usize,
        allocation_resources: clinker_record::owned_storage::AllocationResources,
    },
    Spilled(crate::pipeline::spill_merge::SortedRunMerger<(RecordOrder, u64, u64)>),
    /// Rows and failures in a fixed order, for a test of the drain's failure
    /// path; it holds no charged storage.
    #[cfg(test)]
    Scripted(std::vec::IntoIter<Result<(Record, RecordOrder), PipelineError>>),
}
impl OutputDrainRows {
    fn memory(
        rows: Vec<OutputPair>,
        resources: clinker_record::owned_storage::AllocationResources,
    ) -> Self {
        let backing_bytes = rows.capacity() * std::mem::size_of::<OutputPair>();
        let record_heap_bytes = rows
            .iter()
            .map(|(record, _)| record.unaccounted_heap_size(&resources))
            .sum();
        Self::Memory {
            rows: rows.into_iter(),
            backing_bytes,
            record_heap_bytes,
            allocation_resources: resources,
        }
    }
    fn retained_heap_bytes(
        &self,
        resources: &clinker_record::owned_storage::AllocationResources,
    ) -> usize {
        match self {
            Self::Memory {
                backing_bytes,
                record_heap_bytes,
                ..
            } => *backing_bytes + *record_heap_bytes,
            Self::Spilled(merger) => merger.retained_unaccounted_heap_bytes(resources),
            #[cfg(test)]
            Self::Scripted(_) => 0,
        }
    }
}
impl Iterator for OutputDrainRows {
    type Item = Result<(Record, RecordOrder), PipelineError>;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Memory {
                rows,
                record_heap_bytes,
                allocation_resources,
                ..
            } => rows.next().map(|pair| {
                *record_heap_bytes -= pair.0.unaccounted_heap_size(allocation_resources);
                Ok(pair)
            }),
            Self::Spilled(merger) => merger.next(),
            #[cfg(test)]
            Self::Scripted(rows) => return rows.next(),
        }
        .map(|item| item.map(|(record, (order, _, _))| (record, order)))
    }
}

/// Whether the block-band output must be fully materialized before admission: a
/// downstream window is rooted on this node, or a deferred region abuts one of
/// its out-edges. Both side effects (node-rooted arena build, cross-region
/// tee) consume the whole emitted slice, so the streamed-spill path cannot serve
/// them. Kept in sync with the surfaces `finalize_node_rooted_windows` and
/// `tee_emit_to_region_input_buffers` act on.
fn block_band_output_needs_materialization(
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
) -> bool {
    node_roots_window(current_dag, node_idx) || node_tees_to_deferred_region(current_dag, node_idx)
}

/// Whether any node-rooted window index is anchored on `node_idx` — the exact
/// condition under which `finalize_node_rooted_windows` builds an arena from the
/// node's full output.
fn node_roots_window(current_dag: &ExecutionPlanDag, node_idx: NodeIndex) -> bool {
    use clinker_plan::plan::index::PlanIndexRoot;
    current_dag.indices_to_build.iter().any(
        |spec| matches!(&spec.root, PlanIndexRoot::Node { upstream, .. } if *upstream == node_idx),
    )
}

/// Whether any out-edge of `node_idx` crosses into a deferred region — the exact
/// condition under which `tee_emit_to_region_input_buffers` parks the node's full
/// output into a region input buffer. Mirrors that function's crossing test, so
/// the two agree on which edges cross.
fn node_tees_to_deferred_region(current_dag: &ExecutionPlanDag, node_idx: NodeIndex) -> bool {
    use petgraph::visit::EdgeRef;
    let producer_region_producer = current_dag.deferred_region_at(node_idx).map(|r| r.producer);
    current_dag
        .graph
        .edges_directed(node_idx, Direction::Outgoing)
        .any(|edge_ref| {
            let target_region_producer = current_dag
                .deferred_region_at(edge_ref.target())
                .map(|r| r.producer);
            match (producer_region_producer, target_region_producer) {
                (None, Some(_)) => true,
                (Some(p), Some(t)) => p != t,
                _ => false,
            }
        })
}

/// Adopt the block-band output sort's already-spilled payload-ordered runs whole
/// into a merge-on-drain node buffer. The runs stay on disk and k-way-merge
/// lazily when the slot drains — one resident record per open run, never the
/// whole result — so a blocking downstream stays bounded.
///
/// This performs NO disk write: the emit-phase output sort already serialized
/// these runs and charged their bytes against the disk quota (E320) when it
/// spilled them, so adopting them whole charges nothing further and both the
/// buffered and streaming drain shapes charge the result exactly once. Registers
/// a node-buffer consumer at zero resident bytes — the records live on disk —
/// mirroring `admit_node_buffer`'s spilled tail so the slot's later drain
/// unregisters through the same path.
fn adopt_spilled_runs_into_node_buffer(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    combine_name: &str,
    files: Vec<crate::pipeline::spill::SpillFile<(RecordOrder, u64, u64)>>,
    row_count: u64,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
) -> Result<(), PipelineError> {
    use crate::executor::node_buffer::{NodeBuffer, NodeBufferConsumer};
    let slot_key = crate::executor::dispatch::NodeBufferKey::from(node_idx);
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&slot_key) || set.slots().is_registered(&slot_key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: combine_name.to_string(),
            detail: "block-band output slot was republished without discarding its previous value"
                .to_string(),
        });
    }
    // Register the slot's node-buffer consumer at zero resident bytes so its
    // later drain unregisters through the same path `admit_node_buffer` sets up.
    let handle = crate::pipeline::memory::ConsumerHandle::new();
    let label = ctx.planned_node_buffer_readers.slot_label(
        combine_name,
        &node_idx.into(),
        &ctx.composition_call_sites,
    );
    let consumer_id = ctx.memory_budget.register_node_consumer(
        Arc::new(NodeBufferConsumer::new(handle.clone())),
        handle.clone(),
        label,
    )?;
    ctx.walk_reclaim.borrow_mut().slots_mut().register(
        slot_key.clone(),
        (consumer_id, handle),
        crate::pipeline::memory::walk::SlotSpill {
            spill_allowed: crate::executor::dispatch::node_buffer_spill_allowed(
                current_dag,
                node_idx,
            ),
            node_name: Box::from(current_dag.graph[node_idx].name()),
        },
    );
    if let Err(error) = declare_node_buffer_readers(ctx, current_dag, combine_name, node_idx) {
        let registration = ctx
            .walk_reclaim
            .borrow_mut()
            .slots_mut()
            .remove_registration(&slot_key);
        if let Some((id, handle)) = registration {
            handle.shrink(handle.bytes());
            ctx.memory_budget.unregister_consumer(id);
        }
        return Err(error);
    }
    // Park a charging context on the slot so that if this adopted run set is too
    // fragmented, the drain's k-way merge folds it down under the disk quota
    // (E320), charging the intermediate runs to this combine node — matching the
    // compression of the runs it adopts.
    let merge_compress = merge_compress_for(ctx, &files, ctx.batch_size);
    let merge_budget = crate::pipeline::spill_merge::OwnedMergeBudget::new(
        Arc::clone(&ctx.memory_budget),
        Arc::from(combine_name),
        merge_compress,
    );
    let buffer = NodeBuffer::merge_spilled(files, row_count, puncts, merge_budget);
    let replaced = ctx
        .walk_reclaim
        .borrow_mut()
        .slots_mut()
        .insert_buffer(slot_key, buffer)
        .is_some();
    if replaced {
        drain_node_buffer_slot(ctx, node_idx);
        return Err(PipelineError::Internal {
            op: "executor",
            node: combine_name.to_string(),
            detail: "block-band output slot changed during synchronous spill adoption".to_string(),
        });
    }
    Ok(())
}

/// Route one combine output-row failure to the dead-letter path: rewind the
/// contributing sources, then hold or write the failure: the probe-side
/// trigger and, when a build row contributed, the build-side row with it.
/// `failed_at` is the stamp taken where the failure was observed, which may
/// be a probe thread or a kernel that returned long after; the build-side row
/// shares its time and trigger id under its own id. Under correlation
/// buffering the failure is held with the probe row's group, so the build
/// row is written or rolled back with that group and condemns nothing by
/// itself.
#[allow(clippy::too_many_arguments)]
fn dispatch_combine_output_error(
    ctx: &mut ExecutorContext<'_>,
    node_idx: NodeIndex,
    probe_record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
    matched_build: Option<&MatchedBuildFailure>,
    combine_name: &str,
    eval_err: cxl::eval::EvalError,
    failed_at: DlqFailureStamp,
) -> Result<(), PipelineError> {
    let cause = CombineFailureCause {
        message: eval_err.to_string(),
        field: eval_err.triggering_field.clone(),
        value: eval_err.triggering_value(),
        failed_at,
    };
    write_combine_output_failure(
        ctx,
        node_idx,
        probe_record,
        row_num,
        matched_build,
        combine_name,
        cause,
    )
}

/// What a dead letter says about the evaluation that failed, and when it did.
struct CombineFailureCause {
    message: String,
    field: Option<Arc<str>>,
    value: Option<Value>,
    failed_at: DlqFailureStamp,
}

/// [`dispatch_combine_output_error`] for a failure already reduced to what its
/// dead letter says.
fn write_combine_output_failure(
    ctx: &mut ExecutorContext<'_>,
    node_idx: NodeIndex,
    probe_record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
    matched_build: Option<&MatchedBuildFailure>,
    combine_name: &str,
    cause: CombineFailureCause,
) -> Result<(), PipelineError> {
    let probe_source = source_name_arc_of(probe_record);
    let build_source = matched_build
        .as_ref()
        .map(|matched| source_name_arc_of(&matched.record));

    // Rewind every contributing source to its captured pre-fold floor
    // before admitting any DLQ entry. The snapshot was taken at fold
    // start (before this arm's operator-entry `advance_cursor` walk
    // raised each cursor to the highest contributed row), so restoring
    // it narrows the replay anchor back across this fold for the driver
    // and the matched build row alike. Only sources that fed THIS row
    // are rewound — co-folded sources that did not contribute keep their
    // forward progress. The snapshot is left installed: the arm's single
    // clear at fold exit is the only drop point.
    if let Some(snapshot) = ctx.combine_input_snapshots.get(&node_idx) {
        let mut floors: Vec<(Arc<str>, u64)> = Vec::new();
        if let Some(&floor) = snapshot.get(&probe_source) {
            floors.push((Arc::clone(&probe_source), floor));
        }
        if let Some(bsrc) = build_source.as_ref()
            && let Some(&floor) = snapshot.get(bsrc)
        {
            floors.push((Arc::clone(bsrc), floor));
        }
        for (sn, floor) in floors {
            ctx.rollback_cursors
                .entry(sn)
                .and_modify(|c| *c = (*c).min(floor))
                .or_insert(floor);
        }
    }

    // One failure: the probe row as its trigger and, when a build row
    // contributed, that build row with it, held together so the build row is
    // always written right after the trigger it names. Under correlation
    // buffering the failure is held with the probe row's group, never under
    // the build record's own key: the build record did not fail, so it must
    // not condemn its own group, nor the output of any other driver that
    // matched it and succeeded.
    let mut failure = crate::executor::held_failure::HeldFailure::new(
        row_num,
        probe_record.clone(),
        clinker_core_types::dlq::DlqErrorCategory::CombineOutputRow,
        cause.message,
        Some(DlqEntry::stage_combine(
            &ctx.qualified_node_name(combine_name),
        )),
        None,
        cause.field,
        cause.value,
        cause.failed_at,
    );
    if let Some(matched) = matched_build {
        failure = failure.with_contributing_build(matched.record.clone(), matched.row);
    }
    if let Some(failure) = crate::executor::held_failure::hold_failure_if_grouped(ctx, failure) {
        crate::executor::held_failure::write_failure(ctx, failure)?;
    }
    Ok(())
}

#[cfg(test)]
mod held_probe_failure_tests {
    use super::*;
    use clinker_record::owned_storage::SharedStorage;
    use clinker_record::{Schema, Value};

    /// Failures keep the build row they name through a spill, whichever of
    /// the two stores fills first, and leave nothing charged or recorded.
    #[test]
    fn a_failure_keeps_its_own_build_row_through_a_spill() {
        const FAILURES: u64 = 30_000;
        let schema = |name: &str| {
            SharedStorage::from_arc(Arc::new(Schema::new(vec![name.to_string().into()])))
        };
        let (driver, build) = (schema("driver"), schema("build"));
        let spill_dir = tempfile::tempdir().unwrap();
        let arbitrator = Arc::new(crate::pipeline::memory::MemoryArbitrator::with_policy(
            1024 * 1024,
            0.80,
            0.70,
            Box::new(crate::pipeline::memory::NoOpPolicy),
        ));
        let charge = crate::pipeline::memory::ConsumerHandle::new();
        let mut held = HeldProbeFailures::new(
            "join",
            &charge,
            HeldRowsRun {
                arbitrator: Arc::clone(&arbitrator),
                resources: clinker_format::preparation::MemoryOnlyResources::new(
                    std::num::NonZeroUsize::new(1 << 30).unwrap(),
                )
                .resources()
                .allocation()
                .clone(),
                spill_root_path: Arc::from(spill_dir.path()),
                spill_compress: clinker_plan::config::CompressMode::Off,
                batch_size: 2048,
            },
        );
        for id in 0..FAILURES {
            let matched_build = (id % 3 != 0).then(|| MatchedBuildFailure {
                record: Record::new(build.clone(), vec![Value::Integer(id as i64)]),
                row: (id + FAILURES).into(),
            });
            held.push(ProbeFailure {
                probe_record: Record::new(driver.clone(), vec![Value::Integer(id as i64)]),
                rn: id.into(),
                matched_build,
                error: cxl::eval::EvalError::division_by_zero(cxl::lexer::Span::new(0, 0)),
                failed_at: DlqFailureStamp::now(),
            })
            .unwrap();
        }
        assert!(arbitrator.cumulative_spill_bytes() > 0);
        assert!(charge.peak_bytes() < 4 * 1024 * 1024);

        let mut builds = held.builds.drain();
        let mut seen = 0;
        for row in held.drivers.drain() {
            let (record, failure) = row.unwrap();
            assert_eq!(failure.rn, seen);
            assert_eq!(record.values()[0], Value::Integer(seen as i64));
            assert_eq!(failure.has_build, seen % 3 != 0);
            if failure.has_build {
                let (record, row) = builds.next().unwrap().unwrap();
                assert_eq!(row, seen + FAILURES);
                assert_eq!(record.values()[0], Value::Integer(seen as i64));
            }
            seen += 1;
        }
        assert_eq!(seen, FAILURES);
        assert!(builds.next().is_none());
        drop(builds);
        assert_eq!(charge.bytes(), 0);
        assert_eq!(arbitrator.cumulative_spill_bytes(), 0);
    }
}

fn key_extractors(
    decomposed: &clinker_plan::plan::combine::DecomposedPredicate,
    build_qualifier: &str,
    name: &str,
) -> Result<
    (
        crate::pipeline::combine::KeyExtractor,
        crate::pipeline::combine::KeyExtractor,
    ),
    PipelineError,
> {
    use crate::pipeline::combine::KeyExtractor;
    let mut build_progs: Vec<(Arc<TypedProgram>, cxl::ast::Expr)> = Vec::new();
    let mut probe_progs: Vec<(Arc<TypedProgram>, cxl::ast::Expr)> = Vec::new();
    for eq in &decomposed.equalities {
        let (build_expr, build_prog, probe_expr, probe_prog) =
            if eq.left_input.as_ref() == build_qualifier {
                (
                    eq.left_expr.clone(),
                    Arc::clone(&eq.left_program),
                    eq.right_expr.clone(),
                    Arc::clone(&eq.right_program),
                )
            } else if eq.right_input.as_ref() == build_qualifier {
                (
                    eq.right_expr.clone(),
                    Arc::clone(&eq.right_program),
                    eq.left_expr.clone(),
                    Arc::clone(&eq.left_program),
                )
            } else {
                // Neither side matches the build
                // qualifier — the plan-time
                // decomposition placed a foreign
                // conjunct into `equalities`. Planner
                // bug.
                return Err(PipelineError::PlanMismatch {
                    op: "combine",
                    node: name.to_owned(),
                    detail: format!(
                        "equality conjunct has qualifiers ({}, {}); \
                                 neither matches build qualifier {build_qualifier:?}",
                        eq.left_input, eq.right_input,
                    ),
                });
            };
        build_progs.push((build_prog, build_expr));
        probe_progs.push((probe_prog, probe_expr));
    }
    let build_extractor = KeyExtractor::new(build_progs);
    let probe_extractor = KeyExtractor::new(probe_progs);

    Ok((build_extractor, probe_extractor))
}

#[cfg(feature = "debugger")]
pub(crate) mod preview;
