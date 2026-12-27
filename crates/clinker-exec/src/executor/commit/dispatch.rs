//! Commit-time deferred-region dispatcher.
//!
//! After `recompute_aggregates` has run `retract_row` + `finalize_in_place`
//! on every relaxed-CK aggregate and parked the post-recompute narrow
//! emits in `node_buffers[producer]` (projected to the region's
//! `buffer_schema`), this module walks each [`DeferredRegion`] in
//! topological order and drives the same operator arms in
//! [`crate::executor::dispatch::dispatch_plan_node`] that the forward
//! pass uses — only the deferred-region guard at the top of
//! `dispatch_plan_node` is inverted via
//! [`ExecutorContext::in_deferred_dispatch`].
//!
//! One evaluator everywhere: the per-arm CXL evaluation work
//! (Transform projection, Route predicates, Combine probe, Window /
//! Aggregate inner reductions, Output writer admission) lives in
//! `dispatch_plan_node`'s arms and runs identically on the forward and
//! commit passes. The forward pass parks narrow producer emits into
//! `node_buffers[producer]`, parks cross-region inputs in the run's
//! parked-row store, and short-circuits members. The commit pass seeds each
//! region's producer slot with post-recompute narrow rows, publishes a fresh
//! cursor over each parked cross-region input, then re-walks the same arms.
//!
//! Composition body recursion: when a region member is a
//! `PlanNode::Composition` whose body carries body-internal regions
//! (surfaced through [`ExecutionPlanDag::from_body`]'s
//! `deferred_regions` clone), the dispatcher pushes the body context
//! onto `window_runtime.active_stack` (mirroring
//! `execute_composition_body` in `dispatch.rs`), recursively dispatches
//! the body's regions on the body's transient DAG, then restores the
//! parent context. This keeps the EdgeIndex namespace (parked rows are
//! keyed by `(Option<CompositionBodyId>, EdgeIndex)`) consistent across
//! nesting: the body id on the active
//! stack disambiguates body-local edge ids from parent edge ids that
//! happen to number the same.

use std::collections::{BTreeSet, HashMap, HashSet};

use clinker_record::Record;
use petgraph::Direction;
use petgraph::graph::{EdgeIndex, NodeIndex};
use petgraph::visit::{EdgeRef, Topo};

use super::DlqEvent;
use super::detect::RetractScope;
use crate::executor::dispatch::{
    DlqCaptureMark, ExecutorContext, NodeBufferKey, admit_node_buffer,
    admit_node_buffer_transferred, crosses_into_deferred_consumer, dispatch_plan_node,
    drain_node_buffer_slot, estimate_node_buffer_unaccounted_bytes, harvested_slot,
    node_buffer_spill_allowed, planned_body_reader_counts, publish_node_buffer_view,
    require_node_buffer_input, validate_completed_node_buffer_scope,
};
use crate::executor::step_observer;
use crate::pipeline::memory::walk::{NodeBufferSlots, WalkReclaimSet};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::CompositionBodyId;
use clinker_plan::plan::deferred_region::{DeferredRegion, ParentContinuation};
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode};

/// Walk every [`DeferredRegion`] reachable from `current_dag` (top-level
/// regions plus body-internal regions surfaced through the
/// `Composition` arm's `from_body` clone) in topological order and
/// drive the same operator arms `dispatch_plan_node` runs on the
/// forward pass against the post-recompute aggregate emits parked in
/// each region's producer `node_buffers` slot.
///
/// Returns the per-member DLQ entries the deferred dispatch produced.
/// The orchestrator's outer loop feeds these back to
/// `RetractScope::expand_with_dlq_events` to widen the scope for the
/// next iteration when a deferred operator fails on a record that
/// previously did not trigger.
///
/// # Errors
///
/// Returns whatever the inner operator arms return on failure: schema
/// drift (`PipelineError::Compilation` from `check_input_schema`),
/// memory-budget overruns from `tee_emit_to_region_input_buffers`,
/// downstream Combine/Aggregate engine errors. `FailFast` strategy
/// short-circuits the walk; `Continue` routes per-record failures
/// through `push_dlq` (whose source rows the dispatcher captures into the
/// returned [`DlqEvent`] vec).
pub(crate) fn dispatch_deferred_subdag(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    scope: &RetractScope,
) -> Result<Vec<DlqEvent>, PipelineError> {
    // `scope` is currently consulted only by the orchestrator's outer
    // loop (which feeds it to `recompute_aggregates` BEFORE this
    // dispatcher runs); the regions to walk are read directly off
    // `current_dag.deferred_regions`. Held in the signature so future
    // refinements (per-scope filtering, partial-replay) can hook in
    // without an API break.
    let _ = scope;
    let mut events: Vec<DlqEvent> = Vec::new();

    // Flip the deferred-dispatch guard interpretation for the duration
    // of this call so the per-arm short-circuit at the top of
    // `dispatch_plan_node` becomes a no-op for region members. The
    // flag is restored explicitly on every exit path to keep the outer
    // forward pass observing its original value (currently always
    // `false`, but the contract is local).
    let saved_in_deferred = ctx.in_deferred_dispatch;
    ctx.in_deferred_dispatch = true;

    let result = dispatch_deferred_inner(ctx, current_dag, &mut events);

    ctx.in_deferred_dispatch = saved_in_deferred;
    result.map(|()| events)
}

/// Inner driver: factored out so the caller can balance
/// `in_deferred_dispatch` across `?`-bubble exits without a RAII
/// guard (an RAII guard holding `&mut ExecutorContext` would extend
/// the borrow through every recursive `dispatch_plan_node` call,
/// which the borrow-checker rejects).
fn dispatch_deferred_inner(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    events: &mut Vec<DlqEvent>,
) -> Result<(), PipelineError> {
    for producer in region_walk_order(current_dag) {
        // Clone the region metadata so the borrow on `current_dag`
        // releases before each recursive `dispatch_plan_node` call.
        let region = current_dag
            .deferred_regions
            .get(&producer)
            .expect("deferred_regions keys producer to its own region")
            .clone();
        dispatch_one_region(ctx, current_dag, &region, events)?;
    }

    // Body-internal regions: when any Composition node's bound body
    // declares its own deferred regions, recurse into the body's
    // transient DAG. The dispatcher walks every Composition node in
    // the current DAG and recurses if the body has any deferred
    // regions, regardless of parent-region containment, so a body
    // whose internal Aggregate sits below a strict-CK parent operator
    // still gets its commit-time replay.
    let composition_members: Vec<(NodeIndex, CompositionBodyId)> = current_dag
        .graph
        .node_indices()
        .filter_map(|idx| match &current_dag.graph[idx] {
            PlanNode::Composition { body, .. } => Some((idx, *body)),
            _ => None,
        })
        .collect();
    for (composition_idx, body_id) in composition_members {
        // Recurse when the body OR any descendant body carries a
        // deferred region. A pure-passthrough wrapper body (no
        // deferred region of its own) still owns the parent path
        // through which a nested body's deferred dispatch must fire,
        // and the parent-continuation harvest must run for any
        // Composition whose body has a `parent_continuations` entry —
        // both cases are subsumed by
        // `body_or_descendants_have_deferred_region`, which returns
        // true exactly when at least one body in the chain carries a
        // deferred region (the same predicate the plan-time
        // continuation walker uses to decide whether to record a
        // continuation in the first place).
        let needs_recurse = ctx.composition_bodies.get(&body_id).is_some_and(|b| {
            clinker_plan::plan::composition_body::body_or_descendants_have_deferred_region(
                ctx.composition_bodies,
                b,
            )
        });
        if !needs_recurse {
            continue;
        }
        // The call's own turn ended on the forward pass; its deferred steps
        // run now, so the call is reported as running again around them.
        let call = &current_dag.graph[composition_idx];
        step_observer::begin(ctx, call.name(), call.kind_name());
        let recursed = recurse_into_body(ctx, current_dag, composition_idx, body_id, events);
        let state = step_observer::ending(ctx, &recursed);
        step_observer::end(ctx, call.name(), state);
        recursed?;
    }

    Ok(())
}

/// The producers of `current_dag`'s deferred regions, in the order the
/// commit walks their regions, each once.
///
/// Every participating node belongs to the one region
/// `ExecutionPlanDag::deferred_region_at` names, even where the regions of
/// two relaxed aggregates overlap downstream. An edge from a node of one
/// region into a node of another carries rows the first parks for the
/// second, so the first is walked before the second; regions with no such
/// edge between them follow their producers' topological order, never map
/// order. The edges between regions always run the same way (from the
/// region the planner registered first), so the order exists; should it
/// not, the regions left over follow in topological order.
pub(crate) fn region_walk_order(current_dag: &ExecutionPlanDag) -> Vec<NodeIndex> {
    let owner = |node: NodeIndex| {
        current_dag
            .deferred_region_at(node)
            .map(|region| region.producer)
    };
    let mut topo_position: HashMap<NodeIndex, usize> = HashMap::new();
    let mut topo_walk = Topo::new(&current_dag.graph);
    while let Some(node) = topo_walk.next(&current_dag.graph) {
        let next = topo_position.len();
        topo_position.insert(node, next);
    }
    let position = |node: &NodeIndex| topo_position.get(node).copied().unwrap_or(usize::MAX);

    let producers: BTreeSet<(usize, NodeIndex)> = current_dag
        .deferred_regions
        .values()
        .map(|region| (position(&region.producer), region.producer))
        .collect();
    let mut reads_from: HashMap<NodeIndex, HashSet<NodeIndex>> = HashMap::new();
    for edge in current_dag.graph.edge_references() {
        if let (Some(from), Some(to)) = (owner(edge.source()), owner(edge.target()))
            && from != to
        {
            reads_from.entry(to).or_default().insert(from);
        }
    }

    let mut order: Vec<NodeIndex> = Vec::with_capacity(producers.len());
    let mut pending = producers;
    while let Some(ready) = pending
        .iter()
        .find(|(_, producer)| {
            reads_from
                .get(producer)
                .is_none_or(|sources| sources.iter().all(|source| order.contains(source)))
        })
        .or_else(|| pending.first())
        .copied()
    {
        pending.remove(&ready);
        order.push(ready.1);
    }
    order
}

/// Walk one region's members in topological order over a sub-graph
/// filter (`members ∪ {producer}`), seeding cross-region inputs from
/// the parked-row store before each member dispatch and capturing
/// any DLQ entries the arm produced.
fn dispatch_one_region(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    region: &DeferredRegion,
    events: &mut Vec<DlqEvent>,
) -> Result<(), PipelineError> {
    // Sub-DAG walk constrained to the region's producer + members +
    // outputs. `Topo` over the parent DAG yields every node; we filter
    // to region participants and start from the producer so members
    // see seeded buffers in the right order.
    //
    // The producer itself is NOT redispatched — its `node_buffers`
    // slot is already populated by `recompute_aggregates` with the
    // post-recompute narrow rows. Members and outputs run.
    // Where the regions of two relaxed aggregates overlap downstream, a node
    // is in both regions' member sets but belongs to one of them; it runs
    // once per iteration, in the walk of the region it belongs to, reading
    // what the other region parked for it.
    let in_region: HashSet<NodeIndex> = region
        .members
        .iter()
        .chain(region.outputs.iter())
        .chain(std::iter::once(&region.producer))
        .copied()
        .filter(|&node| {
            current_dag
                .deferred_region_at(node)
                .is_some_and(|owner| owner.producer == region.producer)
        })
        .collect();

    let mut topo_walk = Topo::new(&current_dag.graph);
    let mut topo: Vec<NodeIndex> = Vec::new();
    while let Some(idx) = topo_walk.next(&current_dag.graph) {
        if in_region.contains(&idx) {
            topo.push(idx);
        }
    }

    // Clear stale forward-pass `node_buffers` entries for every
    // non-producer member. Route's forward-pass branch dispatch
    // (and similar own-buffer-write arms) parks records into
    // `node_buffers[succ_idx]` BEFORE the consumer arm gets a chance
    // to short-circuit, so the slot carries pre-recompute records the
    // commit pass must not re-read. This includes any `(member, Some(port))`
    // port slots a member Route/Cull wrote for an in-region Merge/Combine —
    // draining only the `(member, None)` slot would leave those stale. The
    // producer's slot is preserved — `recompute_aggregates` populates it with
    // the post-recompute narrow rows.
    let stale_ported: Vec<NodeBufferKey> = ctx
        .walk_reclaim
        .borrow()
        .slots()
        .buffers()
        .keys()
        .filter(|k| {
            k.producer_port.is_some()
                && k.node != region.producer
                && (region.members.contains(&k.node) || region.outputs.contains(&k.node))
        })
        .cloned()
        .collect();
    for &m in &region.members {
        drain_node_buffer_slot(ctx, m);
    }
    for &o in &region.outputs {
        drain_node_buffer_slot(ctx, o);
    }
    for k in stale_ported {
        drain_node_buffer_slot(ctx, k);
    }

    let active_body = ctx.window_runtime.active_stack.last().copied();

    for idx in topo {
        if idx == region.producer {
            // Producer's slot was seeded by `recompute_aggregates`;
            // do not redispatch.
            continue;
        }
        seed_cross_region_inputs_for(ctx, current_dag, idx, active_body)?;
        let capture = ctx.dlq.arm_capture();
        // Count one partition emit per windowed-Transform member
        // dispatched on the commit pass. Each such Transform
        // re-evaluates a partition slice over the post-recompute
        // upstream emits seeded into `node_buffers[producer]`; the
        // counter measures deferred-region partition activity, not
        // an ahead-of-time recompute walk.
        let is_windowed_transform = matches!(
            &current_dag.graph[idx],
            PlanNode::Transform {
                window_index: Some(_),
                ..
            }
        );
        dispatch_plan_node(ctx, current_dag, idx)?;
        if is_windowed_transform {
            ctx.counters.retraction.partitions_dispatched += 1;
        }
        drain_dlq_capture(ctx, capture, events);
    }

    Ok(())
}

/// Append a [`DlqEvent`] for every dead letter pushed while `capture` was
/// armed, which the caller does around one `dispatch_plan_node` call.
/// Aggregate-finalize and similar non-buffer-routed arms push dead letters
/// directly through `push_dlq`; this lifts their source rows into the
/// orchestrator's event stream so its outer loop can widen the retract
/// scope. Buffer-routed errors carry richer lineage through the buffered
/// cell's synthetic-CK column and are recovered separately by
/// `detect_retract_scope`.
fn drain_dlq_capture(
    ctx: &mut ExecutorContext<'_>,
    capture: DlqCaptureMark,
    events: &mut Vec<DlqEvent>,
) {
    ctx.dlq
        .take_capture(capture, |source_row| events.push(DlqEvent { source_row }));
}

/// For each in-edge of `consumer_idx` whose rows were parked (its source is
/// outside every region, or in another region), publish a fresh cursor over
/// the rows parked for `(active_body, edge_idx)`. Internal-region edges are
/// skipped — `node_buffers` already carries those records from the upstream
/// member's emit on this same commit pass.
///
/// The Combine arm (and any other multi-input member) reads its inputs
/// by upstream-name lookup against incoming neighbors, so dropping the
/// records into the consumer's own `node_buffers` slot would not be
/// addressable by the Combine arm. Instead, the cursor is published as the
/// SOURCE of each crossing edge — the upstream node's slot — so the
/// consumer's existing predecessor-walk logic finds it. The parked rows stay
/// where they are, so every retraction iteration reads all of them.
fn seed_cross_region_inputs_for(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    consumer_idx: NodeIndex,
    active_body: Option<CompositionBodyId>,
) -> Result<(), PipelineError> {
    // Exactly the edges whose rows were parked: the one predicate decides
    // both, so an in-region edge (whose rows `node_buffers` carries from
    // this same commit pass) is never looked for among the parked ones.
    let crossings: Vec<(NodeIndex, EdgeIndex)> = current_dag
        .graph
        .edges_directed(consumer_idx, Direction::Incoming)
        .filter(|e| crosses_into_deferred_consumer(current_dag, e.source(), consumer_idx))
        .map(|e| (e.source(), e.id()))
        .collect();

    for (source_idx, edge_id) in crossings {
        let key = (active_body, edge_id);
        let Some(view) = ctx.parked_generations.borrow_mut().publish_view(&key)? else {
            continue;
        };
        // Seed the source node's slot keyed by the crossing edge's producer
        // output port, so a multi-output source (Route branch / Cull port) lands
        // in the exact slot the consumer's edge-based drain reads. The view
        // reads exactly the rows this crossing edge delivered on the forward
        // pass, so it REPLACES the slot rather than appending: the forward-pass
        // producer emit may have left its own copy in this same slot, and
        // appending would double it. The parked rows stay in the store, which
        // charges them, so the next retraction iteration reads them again; the
        // view adds no charge of its own.
        let producer_port = current_dag.graph[edge_id].producer_port.as_deref();
        let slot_key = NodeBufferKey::with_port(source_idx, producer_port);
        drain_node_buffer_slot(ctx, slot_key.clone());
        publish_node_buffer_view(
            ctx,
            current_dag.graph[source_idx].name(),
            current_dag.graph[consumer_idx].name(),
            slot_key,
            view,
            1,
        )?;
    }

    Ok(())
}

/// Set up body-context (window-runtime overlay, body-local
/// `node_buffers` namespace, body input-ref table) the way
/// `execute_composition_body` does, run a body-scoped detect +
/// recompute against the body's relaxed-CK aggregates, recursively
/// dispatch the body's deferred regions on the body's transient DAG,
/// harvest the body's output-port records back to the parent's
/// `node_buffers[composition_idx]` slot, then drive the parent's
/// continuation (operators downstream of the Composition node,
/// recorded plan-time in `parent_dag.parent_continuations`) through
/// the same `dispatch_plan_node` arms with `in_deferred_dispatch=true`.
///
/// Scope is per-DAG: the body's recompute fires only on body-internal
/// relaxed-CK aggregates (those whose `node_idx` lives in the body's
/// graph index space), and only against the source rows the body's
/// own [`detect_retract_scope`] folded in from the shared
/// `correlation_buffers`. The parent's retract scope does not flow
/// in — body and parent operate in disjoint NodeIndex namespaces, so
/// a parent-rooted aggregate's retract row id has no addressable
/// effect inside the body's `relaxed_aggregator_states` keyed by
/// body-local indices, and vice versa.
///
/// Harvest order: the body's commit-pass output-port records are
/// drained from `node_buffers` BEFORE the parent-scope swap restores
/// the parent's buffers (otherwise the body-local entries would be
/// dropped on the floor). After the swap, the harvested rows are
/// seeded into the parent's slot; pull-mode attribution flows through
/// the slot's registered `NodeBufferConsumer`, and the harvested rows'
/// reservations are resized through checked growth, which refuses past
/// the run's limit. The
/// continuation walk then runs against the parent DAG so its members
/// see the seeded slot via the same predecessor-walk logic the
/// forward pass uses.
fn recurse_into_body(
    ctx: &mut ExecutorContext<'_>,
    parent_dag: &ExecutionPlanDag,
    composition_idx: NodeIndex,
    body_id: CompositionBodyId,
    events: &mut Vec<DlqEvent>,
) -> Result<(), PipelineError> {
    let bound_body = match ctx.composition_bodies.get(&body_id) {
        Some(b) => b,
        None => return Ok(()),
    };
    let body_dag = ExecutionPlanDag::from_body(bound_body);

    // Push an empty body-scope frame of node-buffer slots so body
    // NodeIndices index a fresh namespace (parent-scope NodeIndex 0 and
    // body-scope NodeIndex 0 collide numerically). The buffers, their
    // registrations and the remaining-reader counts move as one frame, so
    // body-scope NodeBufferConsumer registrations don't survive into the
    // parent scope and a body fanout does not collide with a parent count.
    // The parent's frame stays beneath, where a reclaim started inside the
    // body can still spill the parent's resident slots. The guard pops the
    // frame on an early return or an unwind; every other exit pops it below.
    let body_frame = WalkReclaimSet::push_frame(
        &ctx.walk_reclaim,
        NodeBufferSlots::default(),
        &ctx.memory_budget,
    );
    let saved_planned_readers = std::mem::replace(
        &mut ctx.planned_node_buffer_readers,
        planned_body_reader_counts(
            bound_body,
            &body_dag,
            parent_dag.graph[composition_idx].name(),
            true,
        ),
    );
    // Window-arena consumer ids are keyed by slot index, which the body
    // re-uses from zero just like its window-runtime overlay. Swap to a
    // fresh map so a body slot-0 arena registration does not clobber the
    // parent's slot-0 entry; restore the parent map on exit.
    let saved_arena_ids = std::mem::take(&mut ctx.window_arena_consumer_ids);
    let saved_combine = std::mem::take(&mut ctx.source_records);
    let saved_body_refs = ctx
        .current_body_node_input_refs
        .replace(bound_body.node_input_refs.clone());

    // Push body context onto the window-runtime stack so
    // parked-row keys land under
    // `(Some(body_id), edge_id)` — the same key the forward-pass
    // body walker used when it tee'd cross-region inputs.
    ctx.window_runtime.active_stack.push(body_id);
    // The commit pass re-enters the body the forward pass already walked, so a
    // span or event it produces has to name the same call site that pass named.
    ctx.composition_call_sites
        .push(parent_dag.graph[composition_idx].name().to_string());

    // Body-scoped detect + recompute: detect against the body's
    // own DAG so the producer/region walk uses body-local
    // NodeIndices; recompute against that body scope so each
    // body-internal relaxed-CK aggregate's
    // `relaxed_aggregator_states[body_local_idx]` is retracted
    // and its `node_buffers[body_local_idx]` is re-seeded with
    // the post-recompute narrow rows. The body's iteration
    // structure mirrors the parent's: the parent orchestrator
    // already drives the cascading-retract loop one level up;
    // for body-internal cascades that stay inside the body, the
    // outer loop's next iteration re-enters this recurse and
    // re-runs the body detect against the updated
    // `correlation_buffers`.
    //
    // Wrapped in an immediately-invoked closure so the parent-scope
    // context fields can be restored explicitly on every exit path below
    // regardless of whether the inner walk succeeds: the harvest result
    // is bound here, the swaps are reversed, then the result is
    // unwrapped via `?`. A `Drop`-guard over those fields would extend the
    // `&mut ctx` borrow through the recursive dispatch calls, which the
    // borrow checker rejects; the slot frame's guard holds the reclaim set
    // by `Rc`, not through `ctx`.
    type CommitHarvest = (
        Vec<(Record, crate::executor::stream_event::SourceRowId)>,
        Vec<crate::executor::node_buffer::TransientNodeBufferReservation>,
    );
    let walk_and_harvest: Result<CommitHarvest, PipelineError> = (|| {
        let body_scope = super::detect::detect_retract_scope(ctx, &body_dag);
        let body_initial_rows: Vec<super::detect::RetractRow> =
            body_scope.seen_source_rows.iter().copied().collect();
        super::recompute_agg::recompute_aggregates(
            ctx,
            &body_dag,
            &body_scope,
            &body_initial_rows,
        )?;

        // Seed every body-region producer's `node_buffers[producer]`
        // from the retained body aggregator. Forward-pass body walks
        // drop body-local `node_buffers` on exit (the parent scope
        // restored its own map), so the body's projected emit is
        // gone by the time `recurse_into_body` swapped in a fresh
        // empty body-buffers map above. `recompute_aggregates`
        // populates the slot only when the per-iteration retract
        // delta is non-empty; the no-trigger initial pass would
        // otherwise leave the body's deferred members reading from
        // an empty input. Re-finalize via `emit_post_recompute` to
        // restore the body aggregator's emit before dispatching the
        // body region.
        for body_region in body_dag.deferred_regions.values() {
            let producer = body_region.producer;
            if ctx
                .walk_reclaim
                .borrow()
                .slots()
                .contains_buffer(&producer.into())
            {
                continue;
            }
            if !ctx.relaxed_aggregator_states.contains_key(&producer) {
                continue;
            }
            if let Err(e) = super::recompute_agg::emit_post_recompute(ctx, &body_dag, producer) {
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: body_dag.graph[producer].name().to_string(),
                    detail: format!("body-aggregate emit re-materialization failed: {e}"),
                });
            }
        }

        let inner_events = dispatch_deferred_subdag(ctx, &body_dag, &body_scope)?;
        events.extend(inner_events);

        // Drain every declared output port BEFORE the parent-scope
        // swap drops body buffers. `output_port_to_node_idx` is
        // order-stable (IndexMap); today's bodies declare exactly one
        // port, but draining the full set keeps a future multi-port
        // body covered without an extra code path.
        let mut harvested: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
        let mut harvest_reservations = Vec::new();
        let single = (bound_body.output_port_to_node_idx.len() == 1)
            .then(|| harvested_slot(bound_body, &body_dag))
            .flatten();
        for body_out_idx in bound_body.output_port_to_node_idx.values() {
            let slot = single.clone().unwrap_or_else(|| (*body_out_idx).into());
            let port = slot.producer_port.clone();
            let input = require_node_buffer_input(
                ctx,
                slot,
                parent_dag.graph[composition_idx].name(),
                body_dag.graph[*body_out_idx].name(),
                port.as_deref(),
            )?;
            let (input, reservation) = input.into_materialized_parts(
                &ctx.memory_budget,
                parent_dag.graph[composition_idx].name(),
            )?;
            // Commit-pass body harvest: composition body output punctuations
            // re-emit at the parent's call site; here we take records only.
            let (records, _puncts) = input.drain_split()?;
            if let Some(reservation) = reservation.as_ref() {
                // The body's output rows, buffered back into the call site.
                reservation.resize(
                    estimate_node_buffer_unaccounted_bytes(&records, &ctx.allocation_resources),
                    parent_dag.graph[composition_idx].name(),
                    clinker_plan::runtime_error::MemorySurface::BufferedRows {
                        from: body_dag.graph[*body_out_idx].name().to_string(),
                        to: clinker_plan::runtime_error::NonEmptyReaders::one(
                            parent_dag.graph[composition_idx].name().to_string(),
                        ),
                    },
                )?;
            }
            harvested.extend(records);
            if let Some(reservation) = reservation {
                harvest_reservations.push(reservation);
            }
        }
        validate_completed_node_buffer_scope(ctx, parent_dag.graph[composition_idx].name())?;
        Ok((harvested, harvest_reservations))
    })();

    // Unregister every body-local NodeBufferConsumer, taken from the body's
    // frame while it is still the top, so the arbitrator's registry stays
    // aligned with the parent scope's slots once that frame pops below;
    // failing to unregister here would leak wrappers whose `current_usage`
    // reads zero forever.
    let body_consumer_ids = ctx
        .walk_reclaim
        .borrow_mut()
        .slots_mut()
        .take_registrations();
    for (_, (id, _)) in body_consumer_ids {
        ctx.memory_budget.unregister_consumer(id);
    }
    // Unregister body-local window-arena consumers for the same reason:
    // the body's arenas drop when its window-runtime overlay is popped
    // below, so their wrappers must leave the arbitrator's registry too.
    let body_arena_ids = std::mem::take(&mut ctx.window_arena_consumer_ids);
    for (_, (id, _)) in body_arena_ids {
        ctx.memory_budget.unregister_consumer(id);
    }

    // Restore parent scope on every exit. The window-runtime body
    // overlay is popped first so subsequent parent-scope walks route
    // through `top` again, mirroring the forward-pass body executor's
    // exit ordering.
    ctx.window_runtime.active_stack.pop();
    ctx.composition_call_sites.pop();
    ctx.window_runtime.remove_body_scope(bound_body.body_scope);
    ctx.current_body_node_input_refs = saved_body_refs;
    ctx.source_records = saved_combine;
    // Pop the body's frame; its remaining buffers drop here, after their
    // registrations left.
    drop(body_frame.pop());
    ctx.planned_node_buffer_readers = saved_planned_readers;
    ctx.window_arena_consumer_ids = saved_arena_ids;

    let (harvested, mut harvest_reservations) = walk_and_harvest?;

    let continuation = parent_dag
        .parent_continuations
        .get(&composition_idx)
        .cloned();
    if !harvested.is_empty() || continuation.is_some() {
        // Republish the commit-pass harvest through the ordinary slot boundary.
        // Any stale forward-pass value is replacement state, not a logical
        // read; discard its count/registration before combining the rows.
        let mut rows = match drain_node_buffer_slot(ctx, composition_idx) {
            Some(slot) => {
                // The re-charge names the call site's own buffered rows,
                // under the label its slot is admitted under: the rows it
                // buffers for its readers.
                let slot_rows = ctx
                    .planned_node_buffer_readers
                    .slot_label(
                        parent_dag.graph[composition_idx].name(),
                        &crate::executor::dispatch::NodeBufferKey::from(composition_idx),
                        &ctx.composition_call_sites,
                    )
                    .surface;
                let reservation =
                    crate::executor::node_buffer::reserve_node_buffer_materialization(
                        slot.replacement_materialization_bytes_after_unregister(
                            &ctx.allocation_resources,
                        ),
                        &ctx.memory_budget,
                        parent_dag.graph[composition_idx].name(),
                    )?;
                let rows = slot.drain_split()?.0;
                reservation.resize(
                    estimate_node_buffer_unaccounted_bytes(&rows, &ctx.allocation_resources),
                    parent_dag.graph[composition_idx].name(),
                    slot_rows,
                )?;
                harvest_reservations.push(reservation);
                rows
            }
            None => Vec::new(),
        };
        rows.extend(harvested);
        let composition_name = parent_dag.graph[composition_idx].name();
        if let Some(primary) = harvest_reservations.pop() {
            // Consolidate already-charged harvested vectors into one live
            // registration, then transfer that exact registration into the
            // parent slot without a second admission charge.
            primary.absorb_charges(harvest_reservations);
            admit_node_buffer_transferred(
                ctx,
                parent_dag,
                composition_name,
                composition_idx,
                rows,
                Vec::new(),
                primary,
            )?;
        } else {
            admit_node_buffer(
                ctx,
                parent_dag,
                composition_name,
                composition_idx,
                rows,
                Vec::new(),
                node_buffer_spill_allowed(parent_dag, composition_idx),
            )?;
        }
    }

    if let Some(continuation) = continuation {
        dispatch_continuation(ctx, parent_dag, &continuation, events)?;
    }

    Ok(())
}

/// Walk the parent-DAG continuation downstream of a Composition node
/// in topological order, filtered to the continuation participants
/// (`composition_idx ∪ members ∪ outputs`), driving each non-seed
/// node through `dispatch_plan_node` with `in_deferred_dispatch=true`.
///
/// The seed Composition node is skipped — its `node_buffers` slot is
/// already populated by the harvest, and redispatching the
/// Composition arm would re-execute the body's forward pass on stale
/// baseline buffers. Members and outputs run.
///
/// Captures any DLQ entries the dispatched arms produce into `events`
/// so the orchestrator's outer cascading-retract loop sees them and
/// can widen the next iteration's scope.
fn dispatch_continuation(
    ctx: &mut ExecutorContext<'_>,
    parent_dag: &ExecutionPlanDag,
    continuation: &ParentContinuation,
    events: &mut Vec<DlqEvent>,
) -> Result<(), PipelineError> {
    let in_continuation: HashSet<NodeIndex> = continuation
        .members
        .iter()
        .chain(continuation.outputs.iter())
        .chain(std::iter::once(&continuation.composition_idx))
        .copied()
        .collect();

    let mut topo_walk = Topo::new(&parent_dag.graph);
    let mut topo: Vec<NodeIndex> = Vec::new();
    while let Some(idx) = topo_walk.next(&parent_dag.graph) {
        if in_continuation.contains(&idx) {
            topo.push(idx);
        }
    }

    // Clear stale forward-pass `node_buffers` entries for non-seed
    // continuation participants. Route's branch dispatch (and similar
    // own-buffer-write arms) parks records into successor slots
    // BEFORE the consumer arm short-circuits on the deferred guard,
    // so those slots carry pre-harvest records the commit pass must
    // not re-read. The Composition seed's slot is preserved — it
    // carries the harvest.
    for &m in &continuation.members {
        drain_node_buffer_slot(ctx, m);
    }
    for &o in &continuation.outputs {
        drain_node_buffer_slot(ctx, o);
    }

    for idx in topo {
        if idx == continuation.composition_idx {
            continue;
        }
        let capture = ctx.dlq.arm_capture();
        dispatch_plan_node(ctx, parent_dag, idx)?;
        drain_dlq_capture(ctx, capture, events);
    }

    Ok(())
}
