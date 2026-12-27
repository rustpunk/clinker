//! Recompute relaxed-CK aggregates and re-seed their producer slots.
//!
//! For each affected aggregate, calls `HashAggregator::retract_row` for
//! every triggered input row id, re-finalizes the aggregator in place
//! against the surviving contributions, then projects the post-retract
//! finalize output onto the producer's deferred-region `buffer_schema`
//! and writes it into the walk reclaim set's `producer_idx` slot. The
//! deferred-region dispatcher consumes that slot to re-feed the
//! downstream operator chain on the commit pass — one set of operator
//! arms covers both forward and commit dispatch.
//!
//! The retained `HashAggregator` per relaxed-CK aggregate node lives on
//! `ExecutorContext.relaxed_aggregator_states`. The Aggregate dispatch
//! arm in `dispatch.rs` parks the aggregator instance there before
//! finalize-into-buffer; this phase drains and re-uses it.

use crate::aggregation::HashAggError;
use crate::executor::dispatch::{
    ExecutorContext, admit_node_buffer, drain_node_buffer_slot, finalize_node_rooted_windows,
    node_buffer_spill_allowed, project_rows_to_buffer_schema,
};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::ExecutionPlanDag;

/// Drive each affected aggregate through retract + refinalize, then
/// re-seed the producer's `node_buffers` slot with the post-recompute
/// rows projected to the deferred region's `buffer_schema`.
///
/// `new_retract_rows` carries only the row ids the orchestrator wants
/// applied THIS iteration. The retained `HashAggregator` lives across
/// iterations on `ctx.relaxed_aggregator_states` so each call retracts
/// only the per-iteration delta — re-feeding the cumulative set would
/// double-retract rows the previous iteration already removed and
/// `retract_row` is not idempotent on a row already taken out.
///
/// On per-aggregator failure (e.g. retract against a spilled aggregator),
/// the protocol degrades to "DLQ entire affected group" — the
/// orchestrator's flush phase emits collateral entries for every record
/// derived from the degraded aggregate, mirroring the strict-collateral
/// DLQ shape every aggregate uses on the strict path. Degraded
/// aggregates leave `node_buffers[agg_idx]` empty so the deferred
/// dispatcher emits nothing for the affected region on this iteration.
pub(crate) fn recompute_aggregates(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    new_retract_rows: &[super::detect::RetractRow],
) -> Result<(), PipelineError> {
    if current_dag.deferred_regions.is_empty() || new_retract_rows.is_empty() {
        return Ok(());
    }

    let mut degraded: Vec<petgraph::graph::NodeIndex> = Vec::new();

    // The planner identifies the producers in each scope. Body DAGs
    // have no top-level correlation-key lattice to rediscover them from.
    for agg_idx in current_dag
        .graph
        .node_indices()
        .filter(|&idx| current_dag.deferred_region_at_producer(idx).is_some())
    {
        // Apply the per-iteration retract delta in a borrow scope
        // that releases `&mut ctx.relaxed_aggregator_states` before
        // the emit pass needs `&mut ctx` for both the aggregator and
        // the buffer slot. A failed retract here marks the aggregate
        // degraded and skips the emit pass.
        let retract_err = {
            let Some(retained) = ctx.relaxed_aggregator_states.get_mut(&agg_idx) else {
                // No retained state — the aggregate either spilled
                // (degrade path) or was never instantiated. Mark for
                // degrade-fallback collateral handling in flush.
                tracing::warn!(
                    aggregate_index = agg_idx.index(),
                    "relaxed aggregate has no retained state; degrading to strict-collateral DLQ"
                );
                degraded.push(agg_idx);
                drain_node_buffer_slot(ctx, agg_idx);
                continue;
            };
            retract_and_refinalize(retained, new_retract_rows).err()
        };
        if let Some(err) = retract_err {
            tracing::warn!(
                aggregate_index = agg_idx.index(),
                error = %err,
                "relaxed aggregate retract failed; degrading to strict-collateral DLQ"
            );
            degraded.push(agg_idx);
            drain_node_buffer_slot(ctx, agg_idx);
            drop_retained_aggregator(ctx, agg_idx);
            continue;
        }

        match emit_post_recompute(ctx, current_dag, agg_idx) {
            Ok(emitted) => {
                ctx.counters.retraction.groups_recomputed += emitted as u64;
            }
            Err(err) => {
                tracing::warn!(
                    aggregate_index = agg_idx.index(),
                    error = %err,
                    "relaxed aggregate post-recompute emit failed; degrading to strict-collateral DLQ"
                );
                degraded.push(agg_idx);
                drain_node_buffer_slot(ctx, agg_idx);
                drop_retained_aggregator(ctx, agg_idx);
            }
        }
    }

    for &agg_idx in &degraded {
        let logical_node = ctx
            .qualified_node_name(current_dag.graph[agg_idx].name())
            .into_owned();
        ctx.operator_signal_carry
            .close_failed_one(crate::telemetry::OperatorKind::Aggregate, &logical_node);
    }
    ctx.counters.retraction.degrade_fallback_count += degraded.len() as u64;
    ctx.relaxed_aggregator_degrade.extend(degraded);
    Ok(())
}

/// Drop a degraded aggregate's retained state and unregister its memory
/// consumer from the arbitrator in the same step.
///
/// Degrade discards the aggregator mid-run while the rest of the
/// pipeline keeps executing, so its `value_heap_bytes` must leave
/// `sum_consumer_usage` immediately — otherwise the discarded group
/// state would keep inflating the reported peak for the remainder of the
/// run even though no live aggregator holds those bytes. Pairing the
/// unregister with the `remove` keeps the registry aligned with the set
/// of aggregators actually live, mirroring `drain_node_buffer_slot`.
fn drop_retained_aggregator(ctx: &mut ExecutorContext<'_>, agg_idx: petgraph::graph::NodeIndex) {
    if let Some(retained) = ctx.relaxed_aggregator_states.remove(&agg_idx) {
        ctx.memory_budget.unregister_consumer(retained.consumer_id);
    }
}

/// Apply the per-iteration retract delta to the retained aggregator
/// in place. Returns `Ok(())` on success, including the wide-net
/// "row not in this aggregator's lineage" case (treated as no-op).
///
/// Each retract carries its complete source-scoped `SourceRowId` directly.
fn retract_and_refinalize(
    retained: &mut crate::executor::dispatch::RetainedAggregatorState,
    retract_ids: &[super::detect::RetractRow],
) -> Result<(), HashAggError> {
    for &source_row in retract_ids {
        if let Err(e) = retained.aggregator.retract_row(source_row) {
            // Wide-net no-op: the orchestrator hands every relaxed-CK
            // aggregate every newly-failed source row, so an aggregate
            // that didn't ingest this row reports `RowNotFound` — that's
            // expected, not an error.
            if matches!(e, HashAggError::RowNotFound(_)) {
                continue;
            }
            return Err(e);
        }
    }
    Ok(())
}

/// Re-finalize the post-retract aggregator state in place and seed
/// the producer's `node_buffers` slot with the projected narrow rows.
/// Returns the number of rows emitted into the slot.
///
/// `pub(crate)` so the body-recursion helper in
/// [`super::dispatch::recurse_into_body`] can seed body-local
/// `node_buffers[producer]` from the body aggregator's retained state
/// — body forward passes drop body-local buffers on exit, so the
/// commit-pass dispatcher sees an empty slot until this seeds it.
pub(crate) fn emit_post_recompute(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    agg_idx: petgraph::graph::NodeIndex,
) -> Result<usize, HashAggError> {
    use cxl::eval::EvalContext;

    // Disjoint-field borrow: the synthetic finalize context reads only
    // the immutable provenance fields of `ctx` while `retained` holds a
    // `&mut` into `ctx.relaxed_aggregator_states`. A `&self`
    // `merged_eval_ctx` helper would borrow all of `ctx` and collide with
    // that mutable borrow, so this finalize context stays inline.
    let merged_source_count =
        ctx.source_count_by_name(&crate::executor::dispatch::MERGED_SOURCE_NAME);
    // A recompute replaces the forward-pass (or prior replay) producer slot;
    // that value is stale state, not another logical read. Discard it before
    // finalization so the old allocation does not overlap the new emit and the
    // atomic publisher sees an unoccupied slot/count/registration triple.
    drain_node_buffer_slot(ctx, agg_idx);
    let retained = ctx
        .relaxed_aggregator_states
        .get_mut(&agg_idx)
        .expect("caller verified retained state present");
    let mut new_rows: Vec<crate::aggregation::SortRow> = Vec::new();
    let finalize_ctx = EvalContext {
        stable: ctx.stable,
        source_file: &crate::executor::dispatch::MERGED_SOURCE_FILE,
        source_row: crate::executor::stream_event::SourceRowId::synthetic().ordinal(),
        source_path: &crate::executor::dispatch::MERGED_SOURCE_FILE,
        source_count: merged_source_count,
        source_batch: ctx.source_batch_arc,
        ingestion_timestamp: ctx.source_ingestion_timestamp,
        source_name: &crate::executor::dispatch::MERGED_SOURCE_NAME,
        doc_ctx: clinker_record::synthetic_document_context_ref(),
    };
    let emits_synthetic = retained.aggregator.emits_synthetic_ck();
    retained
        .aggregator
        .finalize_in_place(&finalize_ctx, &mut new_rows)?;
    let emitted = new_rows.len();
    if emits_synthetic {
        ctx.counters.retraction.synthetic_ck_columns_emitted_total += emitted as u64;
    }

    // Project to the deferred region's narrow buffer schema — same
    // helper the forward-pass Aggregate arm uses for region producers
    // — so the deferred dispatcher's downstream operator chain sees
    // identically shaped rows regardless of which pass produced them.
    let buffer_schema = current_dag
        .deferred_region_at_producer(agg_idx)
        .map(|r| r.buffer_schema.clone());
    let projected: Vec<(
        clinker_record::Record,
        crate::executor::stream_event::SourceRowId,
    )> = match buffer_schema {
        Some(schema_cols) => project_rows_to_buffer_schema(new_rows, &schema_cols),
        // Missing region at a relaxed-CK aggregate is a planner
        // contract violation; surface it as the wide-row identity
        // emit rather than panic so the orchestrator's
        // degrade-fallback can still route the affected group
        // through strict-collateral DLQ on flush.
        None => new_rows,
    };

    // Re-materialize node-rooted window arenas before the deferred
    // dispatcher walks the region's downstream members. The forward
    // pass skips this for deferred-region producers (the windows are
    // consumed by deferred members, which do not run on the forward
    // pass), so the runtime registry is empty when the commit pass
    // re-enters the windowed Transform arm. Each iteration overwrites
    // the slot so the arena reflects the post-retract emit set.
    //
    // `arena_fields` ⊆ `buffer_schema` by construction
    // (`pass_b_column_prune` seeds windowed Transforms with their
    // `IndexSpec.arena_fields`), so the narrow `projected` rows carry
    // every column the arena projection requires. Maps the
    // `Compilation` shape `finalize_node_rooted_windows` raises into
    // `HashAggError::Spill` so the surrounding match arm handles it
    // through the same degrade-fallback path a retract failure takes.
    if let Err(e) = finalize_node_rooted_windows(ctx, current_dag, agg_idx, &projected) {
        return Err(HashAggError::Spill(format!(
            "node-rooted window rebuild during commit-pass recompute: {e}"
        )));
    }
    // The stale slot was discarded before finalize; publish the replacement
    // through the ordinary atomic slot/count/registration boundary.
    let agg_name = current_dag.graph[agg_idx].name().to_string();
    crate::executor::step_observer::report_again(ctx, &current_dag.graph[agg_idx], &projected);
    admit_node_buffer(
        ctx,
        current_dag,
        &agg_name,
        agg_idx,
        projected,
        Vec::new(),
        node_buffer_spill_allowed(current_dag, agg_idx),
    )
    .map_err(|e| {
        // Mapping budget exceeded into `HashAggError::Spill` lets the
        // caller's degrade-fallback handle commit-pass admission
        // overflow consistently with the rest of the post-retract
        // emit path — the post-retract narrow projection is supplementary
        // to the forward-pass Aggregate arm's primary charge, and a
        // run-fatal bail there is the canonical surface for runaway
        // aggregate output.
        HashAggError::Spill(format!("post-recompute node-buffer admission: {e}"))
    })?;
    let logical_node = ctx.qualified_node_name(&agg_name).into_owned();
    ctx.operator_signal_carry.update_records(
        crate::telemetry::OperatorKind::Aggregate,
        &logical_node,
        emitted as u64,
    );
    Ok(emitted)
}
