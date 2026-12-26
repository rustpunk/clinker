//! `PlanNode::CorrelationCommit` dispatch arm and correlation-buffer commit.
//!
//! Holds the terminal correlation-commit body lifted out of
//! [`crate::executor::dispatch::dispatch_plan_node`] together with the
//! per-group commit machinery it drives: [`commit_correlation_buffers`]
//! walks every correlation buffer and emits, per group, either a clean
//! flush-to-writer or DLQ entries (trigger + collateral) for dirty /
//! overflowed groups. The buffer entry types (`CorrelationGroupBuffer`
//! and friends) stay in [`crate::executor::dispatch`] because they are part
//! of `ExecutorContext`'s surface and the shared error-routing path. The
//! dispatcher's `CorrelationCommit` arm is a single delegating call into
//! [`dispatch_correlation_commit`].

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use clinker_record::GroupByKey;

use crate::executor::dispatch::{
    CorrelationGroupBuffer, CorrelationRecordSlot, ExecutorContext, MERGED_SOURCE_NAME, push_dlq,
    push_write_error, source_name_arc_of,
};
use crate::executor::held_failure::{HeldFailure, write_failure};
use crate::executor::preparation::is_explicit_cancellation;
use crate::executor::step_observer::StepState;
use crate::executor::structured_output_guard::StructuredOutputDocumentGuard;
use crate::executor::{
    DlqEntry, DlqFailureStamp, OutputDeliveryId, build_format_writer, format_group_key,
};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{ExecutionPlanDag, WriterBoundaryMode};

/// Execute the `CorrelationCommit` arm: drive the relaxed-CK cascading
/// retraction orchestrator (which, for strict pipelines, runs a single
/// forward pass) and flush every correlation group at end-of-DAG via
/// [`commit_correlation_buffers`].
pub(crate) fn dispatch_correlation_commit(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
) -> Result<(), PipelineError> {
    crate::executor::commit::orchestrate(ctx, current_dag)?;
    Ok(())
}

/// Walk every correlation buffer and emit the per-group commit:
/// flush-to-writer for clean groups, DLQ-with-trigger for dirty groups,
/// and for groups that crossed `max_group_buffer` their held failures plus
/// a `group_size_exceeded` trigger over the rest.
///
/// Two-phase: phase 1 walks every group once, accumulating clean
/// records into a per-output queue and emitting DLQ entries for
/// dirty/overflow groups. Phase 2 opens each writer ONCE, writes the
/// accumulated queue, and flushes — one writer take per Output, not
/// one per group. The phasing is necessary because every group flush
/// would otherwise contend for `ctx.writers.remove(name)`, leaving
/// subsequent groups silently dropped.
///
/// Single source of truth for both strict and relaxed pipelines. The
/// relaxed-CK orchestrator runs its cascading-retraction loop, then
/// delegates here once the post-recompute aggregate output rows have
/// been substituted into the buffer. The per-group emission shape is
/// identical; only the path that populates the buffer differs.
pub(crate) fn commit_correlation_buffers(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
) -> Result<(), PipelineError> {
    use std::collections::BTreeMap;

    let Some(mut buffers) = ctx.correlation_buffers.take() else {
        return Ok(());
    };

    // Stable iteration order — sort by formatted group key so DLQ
    // emission and writer flush are deterministic across runs.
    let mut group_keys: Vec<Vec<GroupByKey>> = buffers.keys().cloned().collect();
    group_keys.sort_by_key(|k| format_group_key(k));

    // Phase 1: per-group disposition. Clean groups' records flow
    // into `clean_per_output` keyed by output_name; the BTreeMap key
    // ordering is the writer-flush order. Dirty groups land in the
    // DLQ inline.
    let mut clean_per_output: BTreeMap<String, Vec<CorrelationRecordSlot>> = BTreeMap::new();
    for group_key in group_keys {
        let Some(group) = buffers.remove(&group_key) else {
            continue;
        };
        commit_one_group(ctx, &group_key, group, &mut clean_per_output)?;
    }

    // Phase 2: drain the clean per-output queues to writers.
    flush_clean_records_to_writers(ctx, current_dag, clean_per_output)?;

    Ok(())
}

fn commit_one_group(
    ctx: &mut ExecutorContext<'_>,
    group_key: &[GroupByKey],
    group: CorrelationGroupBuffer,
    clean_per_output: &mut std::collections::BTreeMap<String, Vec<CorrelationRecordSlot>>,
) -> Result<(), PipelineError> {
    let CorrelationGroupBuffer {
        records,
        error_rows,
        error_messages,
        held_entries,
        overflowed_at,
    } = group;

    if let Some(overflow_stamp) = overflowed_at {
        return commit_overflowed_group(
            ctx,
            group_key,
            &records,
            &error_messages,
            held_entries,
            overflow_stamp,
        );
    }

    // A group is dirty when it holds at least one failure. A failure's
    // contributing build row is part of that failure and never makes a
    // group dirty by itself.
    let Some(first_err) = error_messages.first() else {
        if !error_rows.is_empty() {
            return Err(PipelineError::Internal {
                op: "correlation-commit",
                node: format_group_key(group_key),
                detail: "a correlation group records failing rows but holds no failure".to_string(),
            });
        }
        // Clean group → drop the records into the per-output queue
        // for batched flush after every group has been visited.
        for slot in records {
            clean_per_output
                .entry(slot.output_name.clone())
                .or_default()
                .push(slot);
        }
        return Ok(());
    };

    // Dirty group → drop projected records and write the DLQ: every held
    // failure, one trigger row per failure with its contributing build row,
    // then each distinct row of `records` (rows that succeeded their leg but
    // get rolled back because the group failed) not already written. The
    // group's first failure is the one its `records` collaterals are
    // attributed to: their detail quotes its message, and their trigger id
    // is its trigger row's id.
    let first_err_message = first_err.error_message.clone();
    let first_err_stamp = first_err.failed_at;

    // Per-source narrowing: a collateral slot is spared whenever its
    // originating Source did not contribute any trigger error to this
    // group. With multi-source ingest, a single trigger from `src_b`
    // would otherwise DLQ every co-grouped `src_a` slot purely by
    // sharing the correlation key — `src_a` had no causal role in the
    // failure. The set is built from `error_messages` before the
    // trigger loop so each trigger's `$source.name` stamp drives its
    // own narrowing of the collateral walk below. Empty in a
    // single-source pipeline by construction: every co-grouped slot
    // shares the failing source, so the wider behavior is
    // bit-identical to today's pipeline-wide collateral DLQ.
    // Only failing rows count: a contributing build row's source had no
    // causal role in the group's failure.
    let failing_sources: HashSet<Arc<str>> = error_messages
        .iter()
        .map(|err| source_name_arc_of(&err.original_record))
        .collect();

    // SourceRowId already carries the compiled Source scope. Dedup it
    // directly so Route fan-out emits one entry per source row without
    // reconstructing identity from a diagnostic source name.
    let mut seen_rows: HashSet<crate::executor::stream_event::SourceRowId> = HashSet::new();
    // Held failures, in parking order, one trigger row per failure, each
    // followed by its contributing build row. A contributing build row did
    // not fail, so it stays out of `seen_rows`: its own buffered slot in this
    // group is spared or condemned below like any other row, and is only
    // kept from a second dead letter once condemned.
    let mut written_build_rows: HashSet<crate::executor::stream_event::SourceRowId> =
        HashSet::new();
    write_held_failures(
        ctx,
        &error_messages,
        &mut seen_rows,
        &mut written_build_rows,
    )?;
    // Collateral entries: every other distinct row that flowed through
    // the group's Output buffers but didn't itself error. Two sparing
    // axes apply, in order:
    //   1. Per-source narrowing — a slot from a non-failing source is
    //      always spared. Falls back to today's `Any` semantics within
    //      single-source pipelines.
    //   2. CorrelationFanoutPolicy interpretation — Any/All/Primary
    //      operate WITHIN the failing-source's records.
    // The resolved policy is read per-Sink (per-Combine / per-Sink
    // overrides win against the pipeline default). Today the strict
    // path always resolves to `Any` so axis 2 sparing is a no-op; the
    // wire is in place for the relaxed-CK orchestrator to substitute a
    // different policy.
    for slot in &records {
        let slot_source = source_name_arc_of(&slot.original_record);
        if seen_rows.contains(&slot.row_num) {
            continue;
        }
        // Per-source spare: slot's Source did not contribute a trigger
        // to this group, so it never had a causal role in the failure.
        // Slots stamped as `MERGED_SOURCE_NAME` carry no single-source
        // attribution — Combine outputs (multi-input fold) and
        // synthetic aggregate emits both reach this branch. Treating
        // them as ambiguous, they stay on the collateral path so a
        // downstream failure on a Combine-derived row still flushes
        // the upstream-trigger correlation under today's
        // pipeline-wide-equivalent semantics. Per-source narrowing
        // only spares slots whose stamp identifies a distinct
        // non-failing Source.
        let slot_attributable = slot_source.as_ref() != MERGED_SOURCE_NAME.as_ref();
        if slot_attributable && !failing_sources.contains(&slot_source) {
            clean_per_output
                .entry(slot.output_name.clone())
                .or_default()
                .push(slot.clone());
            continue;
        }
        let policy = crate::executor::commit::output_fanout_policy(ctx, &slot.output_name);
        // Strict path: every slot's CK identity already equals the
        // group's CK identity by construction (the buffer key is
        // shared). `is_full_tuple_match` is `true`; `is_primary_match`
        // is also `true`. Under `Any` the slot DLQs; under `All` the
        // slot DLQs (full match); under `Primary` the slot DLQs
        // (primary match). The relaxed orchestrator's flush path
        // populates these flags differently per slot when multi-CK
        // fan-out makes the match partial.
        let spare = crate::executor::commit::should_spare_collateral(policy, true, true);
        if spare {
            // Spared collateral lands in the per-output clean queue
            // alongside the originally-clean records.
            clean_per_output
                .entry(slot.output_name.clone())
                .or_default()
                .push(slot.clone());
            continue;
        }
        if !seen_rows.insert(slot.row_num) || written_build_rows.contains(&slot.row_num) {
            continue;
        }
        push_dlq(
            ctx,
            DlqEntry {
                source_row: slot.row_num,
                category: clinker_core_types::dlq::DlqErrorCategory::Correlated,
                error_message: format!("correlated with failure in group: {first_err_message}"),
                original_record: slot.original_record.clone(),
                stage: Some("correlation_commit".to_string()),
                route: None,
                trigger: false,
                source_name: slot_source,
                triggering_field: None,
                triggering_value: None,
                // Stamped as the dirty group is condemned, at commit, by
                // the group's first error: the one the detail quotes.
                failed_at: DlqFailureStamp::condemned_by(&first_err_stamp),
            },
        )?;
    }

    Ok(())
}

/// Commit a group that crossed `max_group_buffer`.
///
/// Every held failure is written first, as the dirty path writes it: its own
/// trigger, category and stamp. The buffered rows not already written follow
/// under one `group_size_exceeded` trigger, the first such row, stamped with
/// `overflow_stamp` (taken when the group crossed the cap); the rest are
/// `correlated` rows condemned by it now. Overflow spares nothing: per-source
/// narrowing and the fan-out policy do not apply. A group holding only
/// failures writes no `group_size_exceeded` row, because the overflow
/// condemned nothing that had not already failed on its own.
///
/// Each contributing Source then rewinds its rollback cursor to the lowest
/// row it contributed, buffered or failed.
fn commit_overflowed_group(
    ctx: &mut ExecutorContext<'_>,
    group_key: &[GroupByKey],
    records: &[CorrelationRecordSlot],
    error_messages: &[HeldFailure],
    held_entries: u64,
    overflow_stamp: DlqFailureStamp,
) -> Result<(), PipelineError> {
    if let Some(producer) = &ctx.telemetry_producer {
        producer.record_metric(crate::telemetry::MetricKey::CorrelationGroupOverflows, 1);
    }

    let mut seen_rows: HashSet<crate::executor::stream_event::SourceRowId> = HashSet::new();
    let mut written_build_rows: HashSet<crate::executor::stream_event::SourceRowId> =
        HashSet::new();
    write_held_failures(ctx, error_messages, &mut seen_rows, &mut written_build_rows)?;
    // Overflow spares nothing, so a build row already written with its
    // failure is not written again.
    seen_rows.extend(written_build_rows);

    let overflow_msg = PipelineError::CorrelationGroupOverflow {
        group_key: format_group_key(group_key),
        max_group_buffer: ctx.correlation_max_group_buffer,
        held_entries,
    }
    .to_string();
    let mut overflow_written = false;
    for slot in records {
        if !seen_rows.insert(slot.row_num) {
            continue;
        }
        let (category, trigger, error_message, failed_at) = if overflow_written {
            (
                clinker_core_types::dlq::DlqErrorCategory::Correlated,
                false,
                format!("correlated with failure in group: {overflow_msg}"),
                DlqFailureStamp::condemned_by(&overflow_stamp),
            )
        } else {
            overflow_written = true;
            (
                clinker_core_types::dlq::DlqErrorCategory::GroupSizeExceeded,
                true,
                overflow_msg.clone(),
                overflow_stamp,
            )
        };
        push_dlq(
            ctx,
            DlqEntry {
                source_row: slot.row_num,
                category,
                error_message,
                original_record: slot.original_record.clone(),
                stage: Some("correlation_commit".to_string()),
                route: None,
                trigger,
                source_name: source_name_arc_of(&slot.original_record),
                triggering_field: None,
                triggering_value: None,
                failed_at,
            },
        )?;
    }

    // Per-source rollback rewind: each contributing source rewinds its
    // `rollback_cursors` entry to the lowest `row_num` of any group member
    // from that source, buffered or failed, so a downstream resume
    // reprocesses every record that contributed to the overflowing group,
    // including those whose forward operators had already advanced the
    // cursor past them. No causal-source attribution is required for an
    // overflow — every contributing source shared blame proportionally.
    let members = records
        .iter()
        .map(|slot| (&slot.original_record, slot.row_num))
        .chain(
            error_messages
                .iter()
                .map(|err| (&err.original_record, err.row_num)),
        );
    let mut per_source_min: HashMap<Arc<str>, u64> = HashMap::new();
    for (record, row_num) in members {
        per_source_min
            .entry(source_name_arc_of(record))
            .and_modify(|m| *m = (*m).min(row_num.ordinal()))
            .or_insert(row_num.ordinal());
    }
    for (sn, min_rn) in per_source_min {
        ctx.rollback_cursors
            .entry(sn)
            .and_modify(|c| *c = (*c).min(min_rn))
            .or_insert(min_rn);
    }
    Ok(())
}

/// Write a group's held failures in parking order, recording each written
/// trigger row in `seen_rows` and each written contributing build row in
/// `build_rows`. The two are kept apart because a build row did not fail:
/// the dirty commit still decides whether its own buffered slot is spared.
///
/// Every held failure writes one trigger row, with its own category,
/// message, stage, route, triggering field and value, and stamp, and then
/// its contributing build row, exactly as the failure is written without a
/// correlation key ([`HeldFailure::into_entries`]). A row that failed twice,
/// on two fan-out branches or against two build rows, is written once per
/// failure. The dirty and the overflowed commit both write held failures
/// here, so the two cannot diverge.
fn write_held_failures(
    ctx: &mut ExecutorContext<'_>,
    error_messages: &[HeldFailure],
    seen_rows: &mut HashSet<crate::executor::stream_event::SourceRowId>,
    build_rows: &mut HashSet<crate::executor::stream_event::SourceRowId>,
) -> Result<(), PipelineError> {
    for failure in error_messages {
        seen_rows.insert(failure.row_num);
        if let Some(build_row) = failure.contributing_build_row() {
            build_rows.insert(build_row);
        }
        write_failure(ctx, failure.clone())?;
    }
    Ok(())
}

fn flush_clean_records_to_writers(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    per_output: std::collections::BTreeMap<String, Vec<CorrelationRecordSlot>>,
) -> Result<(), PipelineError> {
    'outputs: for (output_name, slots) in per_output {
        if slots.is_empty() {
            continue;
        }
        let errors_before = ctx.output_errors.len();
        let mut signal = ctx.telemetry_producer.clone().map(|producer| {
            let logical_node = ctx.qualified_node_name(&output_name);
            crate::telemetry::SinkSignal::new(producer, logical_node.into_owned())
        });
        let sink_byte_counter = signal
            .as_ref()
            .map(|_| clinker_format::SharedByteCounter::new());
        let slots = match order_clean_slots(ctx, current_dag, &output_name, slots) {
            Ok(slots) => slots,
            Err(error) => {
                if !is_explicit_cancellation(&error) {
                    crate::executor::step_observer::end(ctx, &output_name, StepState::Failed);
                }
                if let Some(mut signal) = signal.take() {
                    if is_explicit_cancellation(&error) {
                        signal.interrupt();
                    } else {
                        signal.record_errors(1);
                        signal.fail();
                    }
                }
                return Err(error);
            }
        };
        if slots.is_empty() {
            if let Some(signal) = signal.take() {
                signal.complete();
            }
            continue;
        }
        let out_cfg = ctx
            .sink_configs
            .iter()
            .find(|o| o.name == output_name)
            .unwrap_or(ctx.primary_output);
        let mut structured_guard = StructuredOutputDocumentGuard::new(&out_cfg.format);
        for slot in &slots {
            if let Err(err) = structured_guard.observe(&output_name, slot.projected.doc_ctx()) {
                ctx.output_errors.push(err);
                crate::executor::step_observer::sink_errors(ctx, &output_name, errors_before);
                if let Some(mut signal) = signal.take() {
                    signal.record_errors(1);
                    signal.fail();
                }
                continue 'outputs;
            }
        }
        let output_schema = slots[0].projected.schema().clone();

        let Some(raw_writer) = ctx.writers.remove(&output_name) else {
            if let Some(mut signal) = signal.take() {
                signal.record_records(u64::try_from(slots.len()).unwrap_or(u64::MAX));
                signal.complete();
            }
            continue;
        };
        let truncations_before = ctx.truncation_ledger.truncated_cells(&out_cfg.name);
        match build_format_writer(
            out_cfg,
            raw_writer,
            output_schema.clone(),
            ctx.output_staging.clone(),
            sink_byte_counter.clone(),
            ctx.writer_resources.clone(),
            &ctx.truncation_ledger,
        ) {
            Ok(mut writer) => {
                let mut write_failed = false;
                let mut written_slots: Vec<&CorrelationRecordSlot> = Vec::new();
                for slot in &slots {
                    let write_result = {
                        let _guard = ctx.write_timer.guard();
                        writer.write_record(&slot.projected)
                    };
                    if let Err(e) = write_result {
                        // A `join_values` `on_conflict: error` collision is
                        // routed to the DLQ on the record-granularity Output
                        // arms (buffered + streaming). On this correlation-commit
                        // arm it keeps the existing fatal disposition: routing one
                        // record of a committed group to the DLQ mid-write would
                        // cross group-atomicity and ok/dlq accounting that this
                        // arm owns, so that combination is tracked as a follow-up
                        // rather than approximated here.
                        push_write_error(&mut ctx.output_errors, e);
                        write_failed = true;
                        break;
                    }
                    written_slots.push(slot);
                }
                if !write_failed {
                    let flush_result = {
                        let _guard = ctx.write_timer.guard();
                        writer.flush()
                    };
                    if let Err(e) = flush_result {
                        push_write_error(&mut ctx.output_errors, e);
                    } else if out_cfg.mapping.is_some() {
                        // Correlation records were projected before their group
                        // disposition. Observe only after this clean queue is
                        // fully written and flushed, so rejected groups, dry
                        // runs, and failed writers cannot affect advisories.
                        // Re-walking retained originals here is bounded and
                        // avoids storing per-record probe state in the group.
                        let probe = crate::executor::dispatch::mapping_probe(
                            &mut ctx.mapping_probes,
                            &output_name,
                            out_cfg,
                        );
                        for slot in &slots {
                            probe.observe_committed_record(&slot.original_record, out_cfg);
                        }
                    }
                }
                // Counter and delivery accounting is deferred until the writer
                // delivers each record. A later failure cannot manufacture
                // success evidence for the failed slot or the untouched tail.
                let undelivered =
                    usize::try_from(writer.undelivered_records()).unwrap_or(usize::MAX);
                written_slots.truncate(written_slots.len().saturating_sub(undelivered));
                let mut newly_ok: u64 = 0;
                for slot in &written_slots {
                    ctx.ok_deliveries
                        .insert(OutputDeliveryId::new(slot.row_num, slot.consumer));
                    if ctx.ok_source_rows.insert(slot.row_num) {
                        newly_ok += 1;
                    }
                }
                let written = written_slots.len() as u64;
                ctx.counters.ok_count += newly_ok;
                ctx.counters.records_written += written;
                ctx.records_emitted += written;
                // Settle the writer's truncations before they are read.
                drop(writer);
                crate::executor::step_observer::sink_errors(ctx, &output_name, errors_before);
                if let Some(mut signal) = signal.take() {
                    signal.record_records(written);
                    signal.record_bytes(
                        sink_byte_counter
                            .as_ref()
                            .map_or(0, clinker_format::SharedByteCounter::bytes_written),
                    );
                    signal.record_truncations(
                        ctx.truncation_ledger
                            .truncated_cells(&out_cfg.name)
                            .saturating_sub(truncations_before),
                    );
                    let new_errors = &ctx.output_errors[errors_before..];
                    let failures = new_errors
                        .iter()
                        .filter(|error| !is_explicit_cancellation(error))
                        .count();
                    signal.record_errors(u64::try_from(failures).unwrap_or(u64::MAX));
                    if failures != 0 {
                        signal.fail();
                    } else if new_errors.iter().any(is_explicit_cancellation)
                        || ctx
                            .shutdown_token
                            .as_ref()
                            .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
                    {
                        signal.interrupt();
                    } else {
                        signal.complete();
                    }
                }
            }
            Err(e) => {
                let cancelled = is_explicit_cancellation(&e);
                ctx.output_errors.push(e);
                crate::executor::step_observer::sink_errors(ctx, &output_name, errors_before);
                if let Some(mut signal) = signal.take() {
                    signal.record_bytes(
                        sink_byte_counter
                            .as_ref()
                            .map_or(0, clinker_format::SharedByteCounter::bytes_written),
                    );
                    if cancelled {
                        signal.interrupt();
                    } else {
                        signal.record_errors(1);
                        signal.fail();
                    }
                }
            }
        }
    }
    Ok(())
}

/// Enforce the correlation-deferred physical boundary after group disposition
/// has produced the complete clean population for one Output. Projected rows
/// move through the shared sorter with their slot index as inert payload; the
/// original record, consumer identity, and accounting metadata are reattached
/// only after the authored-key permutation is complete.
fn order_clean_slots(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    output_name: &str,
    slots: Vec<CorrelationRecordSlot>,
) -> Result<Vec<CorrelationRecordSlot>, PipelineError> {
    struct SlotMetadata {
        row_num: crate::executor::stream_event::SourceRowId,
        consumer: clinker_plan::plan::PlanNodeId,
        original_record: clinker_record::Record,
        output_name: String,
    }

    let output_id = slots[0].consumer;
    if slots
        .iter()
        .any(|slot| slot.consumer != output_id || slot.output_name != output_name)
    {
        return Err(PipelineError::Internal {
            op: "writer_boundary",
            node: output_name.to_string(),
            detail: "correlation writer queue contains mixed physical boundaries".to_string(),
        });
    }
    let boundary = crate::executor::sink_dispatch::OrderedWriterBoundary::for_sink(
        current_dag,
        output_id,
        WriterBoundaryMode::CorrelationDeferred,
    )?;

    let mut metadata = Vec::with_capacity(slots.len());
    let mut indexed_records = Vec::with_capacity(slots.len());
    for (index, slot) in slots.into_iter().enumerate() {
        let CorrelationRecordSlot {
            row_num,
            consumer,
            original_record,
            projected,
            output_name,
        } = slot;
        metadata.push(Some(SlotMetadata {
            row_num,
            consumer,
            original_record,
            output_name,
        }));
        indexed_records.push((projected, index));
    }

    boundary
        .order_indexed_records(ctx, indexed_records)?
        .into_iter()
        .map(|(projected, index)| {
            let slot = metadata
                .get_mut(index)
                .and_then(Option::take)
                .ok_or_else(|| PipelineError::Internal {
                    op: "writer_boundary",
                    node: output_name.to_string(),
                    detail: format!("sorted correlation slot index {index} is invalid"),
                })?;
            Ok(CorrelationRecordSlot {
                row_num: slot.row_num,
                consumer: slot.consumer,
                original_record: slot.original_record,
                projected,
                output_name: slot.output_name,
            })
        })
        .collect()
}
