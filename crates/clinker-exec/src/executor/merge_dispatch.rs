//! `PlanNode::Merge` dispatch arm.
//!
//! Holds the streamwise-concatenation body lifted out of
//! [`crate::executor::dispatch::dispatch_plan_node`]: declaration-order
//! concat, round-robin interleave, and the fused exclusively-owned all-Source
//! interleave fast path that takes ownership of the parked source receivers
//! and runs a fair `crossbeam_channel::Select` for end-to-end back-pressure. The
//! dispatcher's `Merge` arm is a single delegating call into
//! [`dispatch_merge`].

use clinker_record::Record;
use petgraph::Direction;
use petgraph::graph::NodeIndex;

use crate::executor::dispatch::{
    ExecutorContext, FusedMergeOutput, MergeStreamHandoff, NodeBufferKey, admit_node_buffer,
    finalize_node_rooted_windows, merge_fused_interleave, node_buffer_spill_allowed,
    require_node_buffer_input, stream_linear_producer_emit, tee_emit_to_region_input_buffers,
};
use crate::executor::schema_check::check_input_schema;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{
    ExecutionPlanDag, OrderGuarantee, OutputOrderPromise, PlanNode, assert_order_contract,
    matches_upstream_name,
};

/// Context carrier kept lazy until the node-kind guard has succeeded. Normal
/// dispatch passes the live executor context directly; the feature-gated
/// mismatch matrix uses the inert carrier to prove rejection precedes source
/// handoff, channel, and buffer access.
pub(crate) enum MergeDispatchContext<'borrow, 'plan> {
    Live(&'borrow mut ExecutorContext<'plan>),
    #[cfg(feature = "test-utils")]
    Inert,
}

impl<'borrow, 'plan> From<&'borrow mut ExecutorContext<'plan>>
    for MergeDispatchContext<'borrow, 'plan>
{
    fn from(ctx: &'borrow mut ExecutorContext<'plan>) -> Self {
        Self::Live(ctx)
    }
}

#[cfg(feature = "test-utils")]
impl crate::executor::dispatch::DispatchFaultGuard {
    /// Execute the real merge boundary with an inert context so tests can
    /// prove a wrong node returns before source or buffer state is touched.
    #[doc(hidden)]
    pub fn dispatch_merge_mismatch_for_testing(
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node: &PlanNode,
    ) -> Result<(), PipelineError> {
        dispatch_merge(MergeDispatchContext::Inert, current_dag, node_idx, node)
    }
}

/// Execute the `Merge` arm for `node_idx`: concatenate predecessor buffers
/// in declaration order (Concat), round-robin across them (Interleave), or —
/// when every predecessor is an exclusively owned Source under
/// `mode: interleave` — drive the fused `crossbeam_channel::Select` path.
/// Streaming concatenation; emits
/// every record onto the canonical merge output schema for `Arc::ptr_eq`.
pub(crate) fn dispatch_merge<'borrow, 'plan>(
    ctx: impl Into<MergeDispatchContext<'borrow, 'plan>>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    node: &PlanNode,
) -> Result<(), PipelineError>
where
    'plan: 'borrow,
{
    let PlanNode::Merge {
        ref name,
        mode,
        interleave_seed,
        input_order: ref declaration_order,
        ..
    } = *node
    else {
        return Err(crate::executor::invariant::dispatch_mismatch(
            "dispatch_merge",
            "merge",
            node.kind_name(),
            node.name(),
        ));
    };
    #[cfg(feature = "test-utils")]
    let MergeDispatchContext::Live(ctx) = ctx.into() else {
        panic!("merge dispatcher accessed inert context after accepting a merge node")
    };
    #[cfg(not(feature = "test-utils"))]
    let MergeDispatchContext::Live(ctx) = ctx.into();
    let op_signal = ctx.start_operator_signal(crate::telemetry::OperatorKind::Merge, name);
    let result: Result<u64, PipelineError> = (|| {
        let advertised_promise = match (mode, interleave_seed) {
            (clinker_plan::config::MergeMode::Concat, _)
            | (clinker_plan::config::MergeMode::Interleave, Some(_)) => {
                OutputOrderPromise::Exact(OrderGuarantee::StableArrival)
            }
            (clinker_plan::config::MergeMode::Interleave, None) => OutputOrderPromise::Unordered,
        };
        assert_order_contract(current_dag.order_contract(), node, advertised_promise)?;
        // Two architectural modes for a Merge arm:
        //
        // 1. **Fused** — every direct predecessor is a Source owned only by
        //    this `mode: interleave` Merge. The pre-pass at executor entry
        //    marked each predecessor's source name in
        //    `ctx.fused_sources`, the Source dispatch arms
        //    returned cleanly without consuming, and the receivers
        //    are still parked in `ctx.source_records`. This arm
        //    takes ownership of those receivers and runs a fair
        //    `crossbeam_channel::Select` over them so a slow Source
        //    no longer blocks peers — back-pressure flows
        //    end-to-end.
        //
        // 2. **Non-fused** — concat mode, a mix of Source and non-Source
        //    predecessors, or any shared Source. Predecessor arms have
        //    already populated their node-buffer slots in the walk
        //    reclaim set; this arm
        //    consumes those buffers in declaration order (Concat)
        //    or round-robins across them (Interleave).
        //
        // Per-source FIFO survives both modes; per-record schema
        // canonicalization runs at consume time so the canonical
        // `Arc<Schema>` reaches downstream operators uniformly.
        let predecessors: Vec<NodeIndex> = current_dag
            .graph
            .neighbors_directed(node_idx, Direction::Incoming)
            .collect();

        // `mode`, `interleave_seed`, and `declaration_order` are read off the node
        // (destructured above) so a Merge inside a composition body resolves them
        // scope-correctly; a by-name lookup into the top-level `ctx.config.nodes`
        // would miss body nodes and silently fall back to Concat / empty order.

        // Sort predecessors by declaration order
        let mut sorted_preds = predecessors.clone();
        sorted_preds.sort_by_key(|p| {
            let pred_name = current_dag.graph[*p].name();
            declaration_order
                .iter()
                .position(|d| d == pred_name)
                .unwrap_or(usize::MAX)
        });

        let merge_output_schema = current_dag.graph[node_idx].stored_output_schema().cloned();
        // Detect fused mode: every predecessor is a Source whose
        // name is in `ctx.fused_sources`. The pre-pass at executor
        // entry already validated mode == Interleave for these,
        // but we double-check here defensively.
        let fused_mode = matches!(mode, clinker_plan::config::MergeMode::Interleave)
            && sorted_preds.iter().all(|p| match &current_dag.graph[*p] {
                PlanNode::Source { name: src_name, .. } => {
                    ctx.fused_sources.contains(src_name.as_str())
                }
                _ => false,
            });

        // Raw document-boundary punctuations drained from each non-fused input
        // NodeBuffer; the cross-input fold below the merge body reconciles them.
        // The fused path's inputs are live Source channels rather than
        // NodeBuffers, so it collects and reconciles its own boundaries inside
        // `merge_fused_interleave`, leaves `all_puncts` empty, and returns the
        // already-reconciled set.
        let mut all_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();

        // Streaming-Output handoff: if a single Output downstream of
        // this Merge passed the eligibility predicate at executor
        // entry, its crossbeam `Sender` was installed under our
        // `node_idx`. Take it here so the Merge arm streams every
        // record through the channel instead of accumulating. The writer
        // closes its output only on the hop's End, which the walk sends once
        // this arm returns `Ok`. The fused-interleave path streams
        // inside `merge_fused_interleave` (the sender moves there);
        // the non-fused path (concat, or interleave with non-Source
        // inputs) accumulates `merged` then streams it through
        // `stream_linear_producer_emit` below, skipping the
        // materialized `admit_node_buffer` slot.
        // The sender comes with the per-batch charge handle for the streaming
        // slot, shared by both fused and non-fused streaming paths; `None` when
        // this Merge is materialized (no streaming sender installed).
        let streaming_hop = ctx.take_streaming_hop(current_dag, node_idx, name)?;
        let fused_streaming_handoff = fused_mode && streaming_hop.is_some();
        let merge_batch_size = ctx.batch_size;
        // Held only on the non-fused streaming path; the fused path
        // consumes its sender inside `merge_fused_interleave`.
        let mut nonfused_hop: Option<(
            crate::executor::stream_hop::HopSender,
            crate::executor::batch_handoff::StreamingChargeHandle,
        )> = None;
        // Shared-input materialization reservations belong to the complete Merge
        // arm, not only the input-conversion block: collected records remain live through
        // boundary reconciliation, window finalization, and output admission.
        let mut input_reservations = Vec::new();
        let FusedMergeOutput {
            records: merged,
            puncts: fused_deduped_puncts,
            records_emitted: fused_records_emitted,
        } = if fused_mode {
            let handoff = streaming_hop
                .as_ref()
                .map(|(sender, charge)| MergeStreamHandoff {
                    sender: sender.clone(),
                    charge,
                    batch_size: merge_batch_size,
                });
            let merged = merge_fused_interleave(
                ctx,
                current_dag,
                name,
                &sorted_preds,
                merge_output_schema.as_ref(),
                handoff,
            );
            // The interleave's handoff held a clone of the sender; release the
            // arm's own so only the hop's end still holds the channel.
            drop(streaming_hop);
            merged?
        } else {
            nonfused_hop = streaming_hop;
            // Ordered incoming inputs as `(source, producer_port)` — one per incoming
            // edge, keyed by the producer output port the edge draws. A Merge that
            // draws several ports of one producer (Route branches, or a Cull's `main`
            // and `removed_to`) has several edges from the same source, each landing
            // in a distinct `(source, Some(port))` slot; draining per edge keeps
            // every port. Ordered by declaration order of the `node.port` (or bare
            // `node`) reference so Concat output is deterministic and byte-stable for
            // the single-output case. Built only on the non-fused path (the fused
            // path uses `sorted_preds` and never reads this).
            use petgraph::visit::EdgeRef;
            let mut ordered_inputs: Vec<(NodeIndex, Option<Box<str>>)> = current_dag
                .graph
                .edges_directed(node_idx, Direction::Incoming)
                .map(|e| {
                    (
                        e.source(),
                        e.weight().producer_port.as_deref().map(Box::from),
                    )
                })
                .collect();
            ordered_inputs.sort_by_key(|(src, port)| {
                let node_name = current_dag.graph[*src].name();
                declaration_order
                    .iter()
                    .position(|d| match d.split_once('.') {
                        Some((decl_node, decl_port)) => {
                            matches_upstream_name(node_name, decl_node)
                                && port.as_deref() == Some(decl_port)
                        }
                        None => matches_upstream_name(node_name, d) && port.is_none(),
                    })
                    .unwrap_or(usize::MAX)
            });
            let total: usize = {
                let set = ctx.walk_reclaim.borrow();
                ordered_inputs
                    .iter()
                    .map(|(src, port)| {
                        set.slots()
                            .buffer(&NodeBufferKey::with_port(*src, port.as_deref()))
                            .map_or(0, |b| b.len_hint())
                    })
                    .sum()
            };
            let mut merged = Vec::with_capacity(total);
            let emit = |merged: &mut Vec<(Record, crate::executor::stream_event::SourceRowId)>,
                        upstream_name: &str,
                        mut record: Record,
                        rn: crate::executor::stream_event::SourceRowId|
             -> Result<(), PipelineError> {
                if let Some(canonical) = merge_output_schema.as_ref() {
                    check_input_schema(canonical, record.schema(), name, "merge", upstream_name)?;
                    // Rebuild record with the Merge's
                    // `Arc<Schema>` so downstream operators hit
                    // the ptr_eq fast path regardless of which
                    // input the record originated from. Carry the
                    // per-record envelope context across the
                    // rebuild — each merged row keeps the document
                    // it came from.
                    let doc_ctx = record.doc_ctx().clone();
                    let values = record.values().to_vec();
                    record = Record::new(canonical.clone(), values);
                    record.set_doc_ctx(doc_ctx);
                }
                merged.push((record, rn));
                Ok(())
            };

            // Every input's punctuations accumulate in the outer
            // `all_puncts`; the post-merge dedup pass collapses
            // multiple-input duplicates so each `DocumentOpen` and
            // `DocumentClose` traverses downstream exactly once.
            match mode {
                clinker_plan::config::MergeMode::Concat => {
                    for (src, port) in &ordered_inputs {
                        let upstream_name = current_dag.graph[*src].name().to_string();
                        let buf = require_node_buffer_input(
                            ctx,
                            NodeBufferKey::with_port(*src, port.as_deref()),
                            name,
                            &upstream_name,
                            port.as_deref(),
                        )?;
                        let (buf, reservation) =
                            buf.into_materialized_parts(&ctx.memory_budget, name)?;
                        if let Some(reservation) = reservation {
                            input_reservations.push(reservation);
                        }
                        for event in buf.drain() {
                            match event? {
                                crate::executor::stream_event::StreamEvent::Record(record, rn) => {
                                    emit(&mut merged, &upstream_name, record, rn)?;
                                }
                                crate::executor::stream_event::StreamEvent::Punctuation(p) => {
                                    all_puncts.push(p);
                                }
                            }
                        }
                    }
                }
                clinker_plan::config::MergeMode::Interleave => {
                    // Round-robin across pre-buffered predecessor
                    // outputs. Reached only when predecessors are
                    // not all Sources (the fused path took
                    // those); the inputs are produced by upstream
                    // operator arms that wrote to `node_buffers`.
                    use std::collections::VecDeque;
                    let upstream_names: Vec<String> = ordered_inputs
                        .iter()
                        .map(|(src, _)| current_dag.graph[*src].name().to_string())
                        .collect();
                    let mut deques: Vec<
                        VecDeque<(Record, crate::executor::stream_event::SourceRowId)>,
                    > = ordered_inputs
                        .iter()
                        .map(
                            |(src, port)| -> Result<
                                VecDeque<(Record, crate::executor::stream_event::SourceRowId)>,
                                PipelineError,
                            > {
                                let upstream_name = current_dag.graph[*src].name();
                                let nb = require_node_buffer_input(
                                    ctx,
                                    NodeBufferKey::with_port(*src, port.as_deref()),
                                    name,
                                    upstream_name,
                                    port.as_deref(),
                                )?;
                                let (nb, reservation) =
                                    nb.into_materialized_parts(&ctx.memory_budget, name)?;
                                if let Some(reservation) = reservation {
                                    input_reservations.push(reservation);
                                }
                                let (records, puncts) = nb.drain_split()?;
                                all_puncts.extend(puncts);
                                Ok(VecDeque::from(records))
                            },
                        )
                        .collect::<Result<Vec<_>, _>>()?;
                    let mut rng = interleave_seed.map(fastrand::Rng::with_seed);
                    let mut cursor = 0usize;
                    loop {
                        let ready: Vec<usize> = deques
                            .iter()
                            .enumerate()
                            .filter_map(|(i, d)| (!d.is_empty()).then_some(i))
                            .collect();
                        if ready.is_empty() {
                            break;
                        }
                        let pick_idx = match rng.as_mut() {
                            Some(r) => ready[r.usize(0..ready.len())],
                            None => {
                                let mut chosen = ready[0];
                                for _ in 0..deques.len() {
                                    let candidate = cursor % deques.len();
                                    cursor = cursor.wrapping_add(1);
                                    if !deques[candidate].is_empty() {
                                        chosen = candidate;
                                        break;
                                    }
                                }
                                chosen
                            }
                        };
                        if let Some((record, rn)) = deques[pick_idx].pop_front() {
                            emit(&mut merged, &upstream_names[pick_idx], record, rn)?;
                        }
                    }
                }
            }
            FusedMergeOutput {
                records: merged,
                puncts: Vec::new(),
                records_emitted: 0,
            }
        };

        // Reconcile boundaries across every Merge input: one `DocumentOpen`
        // per document (first sighting wins) and one `DocumentClose` once
        // every input that opened a document has closed it. A document
        // carried by a single input branch forwards its close after that
        // branch's close, so a Merge of distinct single-document sources
        // lets each document flush independently downstream. The fused arm
        // already ran this fold inside `merge_fused_interleave`, so reuse its
        // reconciled set; the non-fused arm folds the raw `all_puncts` here.
        let deduped_puncts = if fused_mode {
            fused_deduped_puncts
        } else {
            crate::executor::stream_event::reconcile_document_boundaries(all_puncts)
        };

        // The fused interleave arm already sent every event directly to the
        // downstream writer and consumed/dropped its sender. Its returned record
        // vector is intentionally empty, so publishing it as a materialized Merge
        // slot would create an unread ledger entry after the streaming Output's
        // own dispatch turn no-ops.
        if fused_streaming_handoff {
            return Ok(fused_records_emitted);
        }

        let records_out = merged.len() as u64;

        // Non-fused streaming path: the predecessors' slots are
        // already drained into the full `merged` Vec, so this does not
        // shrink the Merge's own working set; what it saves is the
        // second copy — hand `merged` straight to the downstream
        // Output thread over the bounded channel rather than admitting
        // a charged `node_buffers` slot the Output would re-drain, and
        // overlap the writer with the next topo node. (The fused
        // Merge.interleave path is the true one-batch streamer; it
        // forwards records off the live Source channels inside
        // `merge_fused_interleave` and returns an empty `merged`.) The
        // eligibility predicate certified this Merge roots no window and
        // tees to no deferred region, so the helper calls below are
        // correctly skipped. The writer closes its output only on the hop's
        // End, which the walk sends once this arm returns `Ok`.
        if let Some((sender, charge)) = nonfused_hop {
            stream_linear_producer_emit(
                &sender,
                merge_batch_size,
                name,
                merged,
                deduped_puncts,
                &charge,
            )?;
            return Ok(records_out);
        }

        // Merge is rejected as a window root at compile time
        // (E150d) because the multi-producer concatenation has no
        // single producer identity for record_pos to anchor
        // against. The call below is a defense-in-depth no-op:
        // the helper iterates plan.indices_to_build and matches
        // nothing because no spec roots at a Merge NodeIndex.
        finalize_node_rooted_windows(ctx, current_dag, node_idx, &merged)?;
        tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &merged)?;
        admit_node_buffer(
            ctx,
            current_dag,
            name,
            node_idx,
            merged,
            deduped_puncts,
            node_buffer_spill_allowed(current_dag, node_idx),
        )?;

        Ok(records_out)
    })();
    ctx.finish_operator_signal(op_signal, &result);
    result.map(|_| ())
}
