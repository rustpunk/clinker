//! `PlanNode::Route` dispatch arm.
//!
//! Holds the predicate-based fan-out body lifted out of
//! [`crate::executor::dispatch::dispatch_plan_node`]: per-branch predicate
//! evaluation, port emission to each matched successor, and default-branch
//! handling. The dispatcher's `Route` arm is a single delegating call into
//! [`dispatch_route`].

use std::collections::HashMap;

use clinker_record::Record;
use petgraph::Direction;
use petgraph::graph::NodeIndex;

use crate::executor::cull_dispatch::reads_predecessor_slot;
use crate::executor::dispatch::{
    ExecutorContext, NodeBufferKey, admit_node_buffer, admit_node_buffer_with_readers,
    advance_cursor, crosses_into_deferred_consumer, finalize_port_rooted_windows,
    node_buffer_spill_allowed, park_cross_region, require_node_buffer_input, source_file_arc_of,
    source_name_arc_of, stream_linear_producer_emit,
};
use crate::executor::schema_check::check_input_schema;
use crate::executor::{CompiledRoute, DlqEntry, DlqFailureStamp};
use clinker_plan::config::ErrorStrategy;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode};

/// The shared row dispatch boundary, before successor filtering or DLQ I/O.
/// A fresh instance owns the compiled predicate state for one walk.
pub(super) struct RouteDispatch<'a> {
    name: &'a String,
    route: CompiledRoute,
}

// The outer error aborts dispatch. An inner error is a record rejection.
type Delivery = Result<Vec<String>, cxl::eval::EvalError>;

impl<'a> RouteDispatch<'a> {
    pub(super) fn bind(node: &'a PlanNode) -> Result<Self, PipelineError> {
        let PlanNode::Route {
            ref name,
            mode,
            ref branches,
            ref default,
            ref branch_programs,
            ..
        } = *node
        else {
            return Err(crate::executor::invariant::dispatch_mismatch(
                "dispatch_route",
                "route",
                node.kind_name(),
                node.name(),
            ));
        };
        Ok(Self {
            name,
            route: CompiledRoute::from_node(name, branches, branch_programs, default, mode)?,
        })
    }

    pub(super) fn dispatch(
        &mut self,
        record: &Record,
        ctx: &cxl::eval::EvalContext<'_>,
        strategy: ErrorStrategy,
    ) -> Result<Delivery, PipelineError> {
        match self.route.evaluate(record, ctx) {
            Ok(targets) => Ok(Ok(targets)),
            Err(error) if strategy == ErrorStrategy::FailFast => Err(error.into()),
            Err(error) => Ok(Err(error)),
        }
    }
}

/// Context carrier kept lazy until the node-kind guard has succeeded. Normal
/// dispatch passes the live executor context directly; unit tests can provide
/// the inert carrier to prove a mismatch returns before any context access.
pub(crate) enum RouteDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(any(test, feature = "test-utils"))]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for RouteDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(test)]
pub(crate) struct InertRouteDispatchContext;

#[cfg(test)]
impl<'borrow, 'plan> From<InertRouteDispatchContext> for RouteDispatchContext<'borrow, 'plan> {
    fn from(_: InertRouteDispatchContext) -> Self {
        Self::Inert
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real route boundary with an inert context so tests can
    /// prove a wrong node returns before branch or buffer state is touched.
    #[doc(hidden)]
    pub fn dispatch_route_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_route(RouteDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// Execute the `Route` arm for `node_idx`: evaluate each branch predicate
/// against every input record and emit matching records onto the
/// corresponding successor port, falling back to the default branch.
/// Stateless and streaming — records route one at a time without per-record
/// state accumulation.
pub(crate) fn dispatch_route<'borrow, 'plan>(
    ctx: impl Into<RouteDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let mut route = RouteDispatch::bind(node)?;
    let name = route.name;
    #[cfg(any(test, feature = "test-utils"))]
    let RouteDispatchContext::Live(ctx) = ctx.into() else {
        panic!("route dispatcher accessed inert context after accepting a route node")
    };
    #[cfg(not(any(test, feature = "test-utils")))]
    let RouteDispatchContext::Live(ctx) = ctx.into();
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Route, name);
    let result: Result<u64, PipelineError> = (|| {
        // Body-context Routes that consume an input port have no
        // predecessor in the body's mini-DAG — the records are
        // seeded into this node's own buffer at composition entry.
        // Check own buffer first, fall back to predecessor.
        let predecessors: Vec<NodeIndex> = current_dag
            .graph
            .neighbors_directed(node_idx, Direction::Incoming)
            .collect();
        let authored_input = ctx
            .current_body_node_input_refs
            .as_ref()
            .and_then(|refs| refs.get(name.as_str()))
            .and_then(|refs| refs.first())
            .map(String::as_str);
        let own_key = NodeBufferKey::from(node_idx);
        let (input_key, producer_name, producer_port): (NodeBufferKey, String, Option<String>) =
            if ctx.walk_reclaim.borrow().slots().contains_buffer(&own_key) {
                let (producer, port) = authored_input
                    .and_then(|input| input.split_once('.'))
                    .map_or(
                        (authored_input.unwrap_or("composition input"), None),
                        |(p, port)| (p, Some(port)),
                    );
                (own_key, producer.to_string(), port.map(str::to_string))
            } else if let Some(&pred) = predecessors.first() {
                let port = current_dag
                    .graph
                    .find_edge(pred, node_idx)
                    .and_then(|edge| current_dag.graph.edge_weight(edge))
                    .and_then(|edge| edge.producer_port.as_deref());
                (
                    NodeBufferKey::with_port(pred, port),
                    current_dag.graph[pred].name().to_string(),
                    port.map(str::to_string),
                )
            } else {
                (
                    own_key,
                    authored_input.unwrap_or("composition input").to_string(),
                    None,
                )
            };
        let input_buffer = require_node_buffer_input(
            ctx,
            input_key,
            name,
            &producer_name,
            producer_port.as_deref(),
        )?;
        let (input_buffer, _input_reservation) =
            input_buffer.into_materialized_parts(&ctx.memory_budget, name)?;
        let (input_records, input_puncts): (
            Vec<(Record, crate::executor::stream_event::SourceRowId)>,
            Vec<crate::executor::stream_event::Punctuation>,
        ) = input_buffer.drain_split()?;

        if let Some(expected) = current_dag.graph[node_idx]
            .expected_input_schema_in(current_dag)
            .cloned()
        {
            let upstream_name = predecessors
                .first()
                .map(|&i| current_dag.graph[i].name().to_string())
                .unwrap_or_default();
            for (record, _) in &input_records {
                check_input_schema(&expected, record.schema(), name, "route", &upstream_name)?;
            }
        }

        // Map each branch output port to the successor(s) that draw from it.
        //
        // The producer-port tag on each outgoing edge is the single source
        // of truth: the planner stamps `PlanEdge.producer_port` with the
        // branch (or `default`) name the consumer referenced as
        // `<route>.<branch>`, so resolution is a direct walk of the live
        // edge graph — no re-parsing of `config.nodes` input refs and no
        // dependence on the route-name spelling. A branch may fan to more
        // than one consumer, so each port maps to a `Vec` of successors.
        use petgraph::visit::EdgeRef;
        let mut branch_to_succ: HashMap<&str, Vec<NodeIndex>> = HashMap::new();
        for edge in current_dag
            .graph
            .edges_directed(node_idx, Direction::Outgoing)
        {
            if let Some(port) = edge.weight().producer_port.as_deref() {
                branch_to_succ.entry(port).or_default().push(edge.target());
            }
        }

        // Records matched to each consumer-bearing branch (producer output port),
        // keyed by branch name. Keeping records per port — rather than unioned per
        // successor — lets a predecessor-slot reader (Merge / Combine) that draws
        // several branches of this Route drain each port's slot separately.
        let mut branch_records: HashMap<
            String,
            Vec<(Record, crate::executor::stream_event::SourceRowId)>,
        > = HashMap::new();
        for branch in branch_to_succ.keys() {
            branch_records.insert((*branch).to_string(), Vec::new());
        }

        let mut records_out: u64 = 0;
        for (i, (record, rn)) in input_records.into_iter().enumerate() {
            // Poll the shutdown flag every 1024 records so a long
            // Route chain terminates promptly on SIGINT. Same
            // chunk-boundary cadence the Transform arm uses.
            if i > 0 && i.is_multiple_of(1024) {
                ctx.check_shutdown()?;
            }
            let source_file_arc = source_file_arc_of(&record);
            let source_name_arc = source_name_arc_of(&record);
            let eval_ctx =
                ctx.eval_ctx_for_record(&source_file_arc, &source_name_arc, rn, record.doc_ctx());

            let route_result = {
                let _guard = ctx.route_timer.guard();
                route.dispatch(&record, &eval_ctx, ctx.strategy)?
            };
            match route_result {
                Ok(targets) => {
                    // A record reaching one branch, the usual case, moves
                    // there; only a further branch costs a copy.
                    let mut unplaced = Some(record);
                    let mut remaining = targets
                        .iter()
                        .filter(|target| branch_records.contains_key(target.as_str()))
                        .count();
                    for target in &targets {
                        if let Some(buf) = branch_records.get_mut(target.as_str()) {
                            remaining -= 1;
                            let placed = if remaining == 0 {
                                unplaced.take()
                            } else {
                                unplaced.clone()
                            };
                            buf.extend(placed.map(|record| (record, rn)));
                            records_out = records_out.saturating_add(1);
                        }
                    }
                    advance_cursor(ctx, &source_name_arc, rn);
                }
                Err(route_err) => {
                    let failure = crate::executor::held_failure::HeldFailure::new(
                        rn,
                        record,
                        clinker_core_types::dlq::DlqErrorCategory::TypeCoercionFailure,
                        route_err.to_string(),
                        Some(DlqEntry::stage_route_eval()),
                        None,
                        route_err.triggering_field.clone(),
                        route_err.triggering_value(),
                        DlqFailureStamp::now(),
                    );
                    if let Some(failure) =
                        crate::executor::held_failure::hold_failure_if_grouped(ctx, failure)
                    {
                        // Under `dlq_granularity: document`, a route-eval failure
                        // condemns the whole document — mark it failed (capturing
                        // this record as the root cause) so the Output emits the
                        // trigger + collateral entries at the document's close.
                        let marked =
                        crate::executor::document_dlq::record_error_to_document_buffer_if_doc_dlq(
                            ctx,
                            &failure.original_record,
                            failure.row_num,
                            failure.category,
                            failure.error_message.clone(),
                            failure.stage.clone(),
                            None,
                            failure.triggering_field.clone(),
                            failure.triggering_value.clone(),
                            failure.failed_at,
                            name,
                        )?;
                        if !marked {
                            crate::executor::held_failure::write_failure(ctx, failure)?;
                        }
                    }
                }
            }
        }

        // Streaming-Output handoff: a single-branch Route whose sole
        // successor is a streaming-eligible Output installed its
        // sender under our `node_idx` at executor entry. The one
        // branch's records are already collected into `merged`, so
        // this does not shrink the Route's own working set; what it
        // saves is the second copy — the records stream straight to
        // the writer thread rather than crossing a charged
        // `node_buffers` slot the Output would re-drain, and the
        // writer overlaps with the next topo node. The eligibility
        // predicate certified the single outgoing edge, so
        // `branch_buffers` holds exactly the one successor here, and a
        // streaming Route → terminal Output crosses no deferred
        // region, so the cross-region tee below is correctly skipped.
        // The writer closes its output only on the hop's End, which the walk
        // sends once this arm returns `Ok`.
        if let Some((sender, charge)) = ctx.take_streaming_hop(current_dag, node_idx, name)? {
            let batch_size = ctx.batch_size;
            let merged: Vec<(Record, crate::executor::stream_event::SourceRowId)> =
                branch_records.into_values().flatten().collect();
            stream_linear_producer_emit(&sender, batch_size, name, merged, input_puncts, &charge)?;
            return Ok(records_out);
        }

        // Deliver each branch's records to its consumers.
        //
        // An own-slot reader (Transform / Output / Reshape / …) checks its own
        // slot first, so its branch's records go into the successor's own slot
        // `(succ, None)`. A predecessor-slot reader (Merge / Combine) drains by
        // incoming edge, so each branch it draws lands in this Route's own slot
        // keyed `(node_idx, Some(branch))` — a Merge or Combine drawing several
        // branches of this Route keeps them separate rather than unioned.
        //
        // For successors that fall inside a deferred region while this Route does
        // not, also park the branch's records on the matching outgoing edge so the
        // commit-time deferred dispatcher receives the same records the forward
        // assignment selected. Internal-region edges and edges between two
        // non-deferred operators skip the tee — the `node_buffers` entry already
        // covers them.
        // Collect outgoing (branch, successor, edge) triples before the mutable
        // admissions below so the immutable graph borrow does not overlap them.
        let outgoing: Vec<(String, NodeIndex, petgraph::graph::EdgeIndex)> = current_dag
            .graph
            .edges_directed(node_idx, Direction::Outgoing)
            .filter_map(|edge| {
                edge.weight()
                    .producer_port
                    .as_deref()
                    .map(|branch| (branch.to_string(), edge.target(), edge.id()))
            })
            .collect();

        // Once per branch, before the fan-out below copies a branch for each of
        // its readers.
        for (branch, records) in &branch_records {
            crate::executor::step_observer::report(
                ctx,
                &current_dag.graph[node_idx],
                Some(branch),
                records,
            );
        }

        // A window behind a branch reads that branch's rows, so its index is
        // built from them and not from the rows the Route was given.
        let mut indexed: Vec<&str> = Vec::new();
        for (branch, ..) in &outgoing {
            if !indexed.contains(&branch.as_str()) {
                indexed.push(branch);
                finalize_port_rooted_windows(
                    ctx,
                    current_dag,
                    node_idx,
                    Some(branch),
                    branch_records.get(branch).map_or(&[], Vec::as_slice),
                )?;
            }
        }

        // Distinct branches whose records feed a predecessor-slot reader, admitted
        // last into this Route's own per-branch slots.
        let mut pred_branches: Vec<String> = Vec::new();
        // The last reader of a branch takes its records, so a branch with one
        // reader is never held twice. Predecessor-slot readers share one slot
        // admitted after this loop, which makes that slot the last reader.
        let mut last_reader: HashMap<String, petgraph::graph::EdgeIndex> = HashMap::new();
        for (branch, _, edge_id) in &outgoing {
            last_reader.insert(branch.clone(), *edge_id);
        }
        for (branch, succ_idx, _) in &outgoing {
            if !crosses_into_deferred_consumer(current_dag, node_idx, *succ_idx)
                && reads_predecessor_slot(&current_dag.graph[*succ_idx])
            {
                last_reader.remove(branch);
            }
        }
        for (branch, succ_idx, edge_id) in outgoing {
            let is_last = last_reader.get(&branch) == Some(&edge_id);
            let records: &[(Record, crate::executor::stream_event::SourceRowId)] =
                branch_records.get(&branch).map_or(&[], |v| v.as_slice());
            if crosses_into_deferred_consumer(current_dag, node_idx, succ_idx) {
                park_cross_region(ctx, current_dag, node_idx, edge_id, records)?;
                continue;
            }
            // Route broadcasts punctuations to every branch — each downstream
            // subgraph needs the same document-boundary signal to drive its own
            // per-document accumulators and writers.
            if reads_predecessor_slot(&current_dag.graph[succ_idx]) {
                if !pred_branches.contains(&branch) {
                    pred_branches.push(branch);
                }
            } else {
                let records = if is_last {
                    branch_records.remove(&branch).unwrap_or_default()
                } else {
                    records.to_vec()
                };
                admit_node_buffer_with_readers(
                    ctx,
                    name,
                    succ_idx,
                    records,
                    input_puncts.clone(),
                    node_buffer_spill_allowed(current_dag, succ_idx),
                    1,
                )?;
            }
        }
        let spill_allowed = node_buffer_spill_allowed(current_dag, node_idx);
        for branch in pred_branches {
            let records = branch_records.remove(&branch).unwrap_or_default();
            let key = NodeBufferKey::with_port(node_idx, Some(branch.as_str()));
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

        Ok(records_out)
    })();
    ctx.finish_operator_signal(op_signal, &result);
    result.map(|_| ())
}
