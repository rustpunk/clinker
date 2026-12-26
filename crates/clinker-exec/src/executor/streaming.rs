//! The streaming-consumer substrate and its sole `Output` instantiation.
//!
//! Installs the fused producer → single streaming-consumer chains that the
//! plan's streaming-fusion analysis flagged as bypassing a `node_buffers`
//! slot, moving each such consumer onto its own thread fed by a bounded
//! channel. The channel-drain + per-record-discharge skeleton
//! ([`drain_streaming_channel`]) is parameterized over a
//! [`StreamingConsumer`], with [`SinkStreamConsumer`] (a file-writer)
//! as the sole instantiation today. The eligibility verdict comes from the
//! plan layer's `certify_streaming_edge`, so this runtime install can never
//! disagree with the `--explain` buffer-class annotation.

use clinker_record::owned_storage::SharedStorage;
use std::collections::HashSet;
use std::io::Write;
use std::ops::ControlFlow;
use std::sync::Arc;

use clinker_record::{Record, Schema};

use clinker_format::traits::FormatWriter;
use clinker_plan::config::{ErrorStrategy, PipelineConfig, SinkConfig};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::certify_streaming_edge;

use super::sink_dispatch::OrderedWriterBoundary;
use super::stream_event::{OutputDeliveryId, Punctuation, StreamEvent};
use super::structured_output_guard::StructuredOutputDocumentGuard;
use super::{DlqEntry, WriterRegistry, build_format_writer, dispatch, stage_metrics};

/// Hard cap on the number of `join_values` collision DLQ entries a streaming
/// Output thread buffers before draining them at thread-join. The thread has no
/// live `ctx`, so it cannot enforce the run-scoped DLQ rate ceiling itself; this
/// input-independent cap keeps the bounded-memory contract on the streaming path
/// — a stream that collides past it aborts loudly rather than holding a cloned
/// record per collision. Generous, so a normal continue-with-DLQ run never trips
/// it; the authoritative rate check still runs at join for what did accumulate.
const STREAMING_DLQ_BUFFER_CAP: u64 = 65_536;

/// Identify fused producer → single `Sink` chains eligible for
/// streaming writes and build a [`StreamingSinkSpec`] for each.
///
/// The buffered Sink arm waits until its producer has emitted every
/// record before invoking the writer; under a slow upstream Source this
/// defeats the live back-pressure the Source ingest channel delivers,
/// because every record sits in the producer's `node_buffers` slot until
/// the producer finishes. The streaming path moves the Output's writer
/// into a `std::thread` that consumes a bounded crossbeam channel the
/// producer arm fills as it produces; per-record `Writer::write_record`
/// fires concurrently with production and back-pressure flows writer →
/// producer → Source. The producer's output never crosses a
/// `node_buffers` slot, so peak inter-stage memory for that stage is one
/// bounded batch rather than its whole output.
///
/// Eligibility is decided by [`certify_streaming_edge`] (the shared
/// plan-derived predicate); this function adds the runtime writer-
/// registry checks (the writer must be a registered single writer, not a
/// fan-out) and packages the owned per-task metadata. It is the `Output`
/// instantiation of the generalized substrate: the writer-registry guard,
/// `out_cfg`, and projection metadata are all Output-specific.
///
/// Returns the list of streaming specs (one per qualifying Output). Empty
/// for pipelines that don't match the topology, leaving every Sink on
/// the existing buffered path. See
/// https://github.com/rustpunk/clinker/issues/72 for the rationale.
pub(super) fn compute_streaming_sink_specs(
    plan: &clinker_plan::plan::execution::ExecutionPlanDag,
    config: &PipelineConfig,
    fused_transforms: &HashSet<petgraph::graph::NodeIndex>,
    init_phase_set: &HashSet<petgraph::graph::NodeIndex>,
    sink_configs: &[SinkConfig],
    writers: &WriterRegistry,
) -> Vec<StreamingSinkSpec> {
    use clinker_plan::plan::execution::PlanNode;

    // Pipeline-wide correlation buffering disables streaming for every
    // Output — the CorrelationCommit terminal owns the actual writes.
    // Document-level DLQ disables it for the same structural reason: the
    // per-document Output buffer flushes or rejects each document at its
    // materialized `DocumentClose`, which a streaming-Output thread would
    // consume out of band before the buffer could decide the document.
    // Envelope reconstruction disables it because the fused streaming
    // consumer writes each record straight to disk with no per-document
    // framing — only the materialized envelope arm detects document
    // boundaries (from each record's `doc_ctx`) and fires the writer's
    // `begin_document` / `end_document`.
    if config.any_source_has_correlation_key()
        || config.any_source_has_document_dlq()
        || config.any_sink_reconstructs_envelope()
    {
        return Vec::new();
    }

    let mut specs: Vec<StreamingSinkSpec> = Vec::new();
    for output_idx in plan.graph.node_indices() {
        let PlanNode::Sink {
            name: output_name, ..
        } = &plan.graph[output_idx]
        else {
            continue;
        };
        let Some(producer_idx) =
            certify_streaming_edge(plan, output_idx, fused_transforms, init_phase_set)
        else {
            continue;
        };

        // Runtime writer-registry checks: the writer must be registered
        // as a single writer, never a fan-out. (The plan-derived
        // fan-out / split exclusions live in `certify_streaming_edge`'s
        // Output arm so the explain surface agrees; this is the
        // runtime-only registry confirmation.)
        if !writers.single.contains_key(output_name) || writers.fan_out.contains_key(output_name) {
            continue;
        }
        let Some(out_cfg) = sink_configs.iter().find(|o| &o.name == output_name) else {
            continue;
        };

        // Pre-compute the schema-check + projection metadata so the
        // spawned task carries owned `SharedStorage<Schema>` / `Vec<String>` / the
        // upstream node name for E314 diagnostics, with no borrow back
        // into the plan.
        let expected_input_schema = plan.graph[output_idx]
            .expected_input_schema_in(plan)
            .cloned();
        let cxl_emit_names: Vec<String> = plan.graph[output_idx].cxl_emit_names_in(plan);
        let Ok(writer_boundary) = OrderedWriterBoundary::for_sink(
            plan,
            plan.graph[output_idx].id(),
            clinker_plan::plan::execution::WriterBoundaryMode::Streaming,
        ) else {
            // A malformed compiled streaming contract must not take the fused
            // byte-emission path. Leaving it buffered makes the Output arm's
            // mode assertion surface the mismatch instead of weakening it.
            continue;
        };

        specs.push(StreamingSinkSpec {
            producer_idx,
            output_idx,
            consumer: plan.graph[output_idx].id(),
            output_name: output_name.clone(),
            producer_name: plan.graph[producer_idx].name().to_string(),
            out_cfg: out_cfg.clone(),
            expected_input_schema,
            cxl_emit_names,
            strategy: config.error_handling.strategy,
            writer_boundary,
        });
    }
    specs
}

/// Plan-time metadata for a streaming `Output` thread spawned at executor
/// entry. Carries every field the thread needs in owned form so it can run
/// independently of the borrowed `&PipelineConfig` / `&ExecutionPlanDag`
/// references that anchor the dispatcher's `ExecutorContext`.
pub(crate) struct StreamingSinkSpec {
    /// `NodeIndex` of the upstream producer node whose arm writes records
    /// into the streaming channel: whichever producer
    /// `certify_streaming_edge` certified for this Sink. Its arm takes the
    /// sender from [`dispatch::ExecutorContext::streaming_output_senders`],
    /// keyed by this index, whether that arm runs fused or materialized.
    pub(crate) producer_idx: petgraph::graph::NodeIndex,
    /// `NodeIndex` of the downstream `Sink` node. The Sink arm
    /// short-circuits when its index appears in
    /// [`dispatch::ExecutorContext::streaming_sink_nodes`].
    pub(crate) output_idx: petgraph::graph::NodeIndex,
    /// Stable compiled identity of the terminal Sink consumer.
    pub(crate) consumer: clinker_plan::plan::PlanNodeId,
    pub(crate) output_name: String,
    /// Name of the certified upstream producer, used as the upstream-node
    /// label in the streaming task's E314 schema-mismatch diagnostics.
    pub(crate) producer_name: String,
    pub(crate) out_cfg: SinkConfig,
    /// Compile-time input schema for the Output; used by the streaming
    /// task to run the same `check_input_schema` invariant the buffered
    /// path enforces (E314 SchemaMismatch diagnostics).
    pub(crate) expected_input_schema: Option<SharedStorage<Schema>>,
    /// Upstream `cxl_emit_names_in` result — passed to
    /// `project_output_from_record` so the streaming projection drops
    /// passthroughs the user didn't explicitly emit (matching the
    /// buffered path's `include_unmapped: false` semantic).
    pub(crate) cxl_emit_names: Vec<String>,
    /// The run's error strategy, carried in owned form so the detached
    /// streaming thread can route a `join_values` `on_conflict: error`
    /// collision to the DLQ under `Continue` (and abort under `FailFast`)
    /// with no borrow back into the config.
    pub(crate) strategy: ErrorStrategy,
    /// Exact compiled physical-writer contract consumed before this Output's
    /// raw writer is moved onto the fused streaming thread. Construction has
    /// already asserted `Streaming` mode and an incremental FIFO/unordered
    /// disposition; sorted streaming is rejected by planning.
    writer_boundary: OrderedWriterBoundary,
}

/// Per-thread return shape merged into the dispatcher's
/// [`dispatch::ExecutorContext`] after `JoinHandle::join`. Mirrors the
/// counter / timer / error accounting the buffered Output arm performs
/// inline; the streaming thread accumulates these locally and the
/// dispatcher folds them back into `ctx.counters`, `ctx.records_emitted`,
/// `ctx.write_timer`, `ctx.projection_timer`, `ctx.ok_source_rows`, and
/// `ctx.output_errors`.
pub(crate) struct StreamingOutputTaskOutput {
    pub(crate) records_written: u64,
    pub(crate) records_emitted: u64,
    pub(crate) seen_row_nums: super::source_rows::SourceRowSet,
    pub(crate) seen_deliveries: super::source_rows::OutputDeliverySet,
    pub(crate) write_timer: stage_metrics::CumulativeTimer,
    pub(crate) projection_timer: stage_metrics::CumulativeTimer,
    pub(crate) errors: Vec<PipelineError>,
    pub(crate) stage_metrics: Vec<stage_metrics::StageMetrics>,
    /// Collision DLQ entries gathered on the streaming thread (which has no
    /// live `ctx`), drained through `push_dlq` in [`Self::fold_into`] once the
    /// thread is joined and the dispatcher's `ctx` is available again.
    pub(crate) dlq_pending: Vec<DlqEntry>,
    /// This Output's `mapping:` resolution evidence, accumulated on the
    /// streaming thread and merged into the run-wide map in [`Self::fold_into`].
    /// Merged rather than replaced: an Output can also receive records through
    /// the dispatcher's arms, and only the union answers "did any record carry
    /// this column".
    pub(crate) mapping_probe: crate::projection::MappingProbe,
    /// The Output this task wrote, so the fold can key the probe without
    /// reaching back into the consumer's `spec`.
    pub(crate) output_name: String,
    /// This Sink's config, so the fold can size a probe entry the dispatcher
    /// arms never created. Owned for the same reason the rest of
    /// [`StreamingSinkSpec`] is: the thread outlives the borrow.
    pub(crate) out_cfg: SinkConfig,
    /// How the Sink's input ended: `Some(Ended)` when it read its producer's
    /// End and closed its output, `Some(UpstreamIncomplete)` when its
    /// channel closed without End and it closed nothing (its staged output
    /// is abandoned), `None` when a fatal record stopped it first.
    pub(crate) input_end: Option<super::stream_hop::HopVerdict>,
}

impl StreamingOutputTaskOutput {
    /// Count one row `consumer` delivered.
    fn count(
        &mut self,
        row: crate::executor::stream_event::SourceRowId,
        consumer: clinker_plan::plan::PlanNodeId,
    ) {
        self.records_written += 1;
        self.records_emitted += 1;
        self.seen_row_nums.insert(row);
        self.seen_deliveries
            .insert(OutputDeliveryId::new(row, consumer));
    }

    /// Fold the thread-local counters / timers / errors / stage metrics
    /// back into the dispatcher's [`dispatch::ExecutorContext`] after
    /// `JoinHandle::join`. Mirrors the buffered Output arm's inline
    /// counter accounting: `ok_count` counts distinct source rows
    /// (deduplicated against `ctx.ok_source_rows`), `records_written`
    /// counts every write, and the per-task timers accumulate via
    /// [`stage_metrics::CumulativeTimer::add`].
    pub(super) fn fold_into(self, ctx: &mut dispatch::ExecutorContext<'_>) {
        ctx.counters.ok_count += ctx.ok_source_rows.absorb(self.seen_row_nums);
        ctx.ok_deliveries.absorb(self.seen_deliveries);
        ctx.counters.records_written += self.records_written;
        ctx.records_emitted += self.records_emitted;
        ctx.write_timer.add(self.write_timer);
        ctx.projection_timer.add(self.projection_timer);
        ctx.output_errors.extend(self.errors);
        // Drain the collision DLQ entries gathered on the thread. `push_dlq`
        // enforces the DLQ rate ceiling (E315/E316); a breach is itself a fatal
        // run error, so it lands in `output_errors` (aborting at run end)
        // rather than changing this fold's signature.
        for entry in self.dlq_pending {
            if let Err(e) = dispatch::push_dlq(ctx, entry) {
                ctx.output_errors.push(e);
                break;
            }
        }
        for sm in self.stage_metrics {
            ctx.collector.record(sm);
        }
        ctx.merge_mapping_probe(&self.output_name, &self.out_cfg, &self.mapping_probe);
        ctx.hop_ends.record(
            &self.output_name,
            self.input_end,
            self.input_end == Some(super::stream_hop::HopVerdict::Ended),
        );
    }
}

/// A streaming Sink's writer thread, with the producer that feeds it and the
/// Sink's name.
pub(crate) struct StreamingSinkThread {
    /// The step whose top-level turn feeds this Sink.
    pub(crate) producer: petgraph::graph::NodeIndex,
    pub(crate) sink: String,
    pub(crate) handle: std::thread::JoinHandle<StreamingOutputTaskOutput>,
}

/// What a joined streaming Sink reports to the walk.
pub(crate) struct StreamingSinkOutcome {
    pub(crate) sink: String,
    /// Every error the Sink met, in the order it met them. A thread that
    /// panicked reports one [`PipelineError::Internal`] naming the Sink.
    pub(crate) errors: Vec<PipelineError>,
    /// How the Sink's input ended; `None` when a record stopped it first or
    /// its thread panicked.
    pub(crate) input_end: Option<super::stream_hop::HopVerdict>,
}

impl StreamingSinkThread {
    /// Wait for the Sink's thread and fold its counters, timers, metrics and
    /// dead letters into `ctx`, returning its errors instead of leaving them
    /// in `ctx.output_errors`.
    ///
    /// Blocks until the Sink has read its input to End or to the channel's
    /// close, so the caller must already have ended or dropped the hop's end
    /// and dropped the producer's sender. The wait is then bounded by the
    /// events still on the channel (at most its 256) and the Sink's flush.
    pub(crate) fn join_into(self, ctx: &mut dispatch::ExecutorContext<'_>) -> StreamingSinkOutcome {
        match self.handle.join() {
            Ok(output) => {
                let input_end = output.input_end;
                let pushed_before = ctx.output_errors.len();
                output.fold_into(ctx);
                StreamingSinkOutcome {
                    sink: self.sink,
                    errors: ctx.output_errors.split_off(pushed_before),
                    input_end,
                }
            }
            Err(_panic) => StreamingSinkOutcome {
                errors: vec![PipelineError::Internal {
                    op: "streaming_sink",
                    node: self.sink.clone(),
                    detail: String::from("streaming output thread panicked"),
                }],
                sink: self.sink,
                input_end: None,
            },
        }
    }
}

/// A streaming consumer plugged into [`drain_streaming_channel`].
///
/// The skeleton owns the channel recv loop, the per-record memory
/// discharge, the back-pressure semantics, and the deadlock-safe
/// drain-on-fatal; the consumer owns only what to do with each event.
/// Consumers are single-threaded — the skeleton drives one consumer per
/// streaming thread, so `&mut self` is the only mutation path and the
/// peak inter-stage footprint is one bounded batch.
///
/// `Output` (file writer) is the sole implementation today; future
/// streaming consumers (an `Aggregate` ingest, a `Combine` probe) plug in
/// as additional implementations without re-deriving the recv loop.
pub(super) trait StreamingConsumer {
    /// Handle one body record (already discharged from the shared charge
    /// handle by the skeleton). Return [`ControlFlow::Continue`] to keep
    /// draining or [`ControlFlow::Break`] on a fatal consumer error; on
    /// `Break` the skeleton drains the rest of the channel (so neither the
    /// bounded producer `send` nor the hop's End can deadlock), discharges
    /// what it discards, and returns without calling
    /// [`StreamingConsumer::on_close`].
    fn on_record(
        &mut self,
        record: Record,
        row_num: crate::executor::stream_event::SourceRowId,
    ) -> ControlFlow<()>;

    /// Handle one document-boundary punctuation. Carries no memory
    /// discharge — punctuations contribute zero to
    /// `EventBatch::estimated_bytes`, so the record-only discharge stays
    /// symmetric.
    fn on_punctuation(&mut self, punct: Punctuation);

    /// Finish on the producer's End: the events before it are the
    /// producer's whole output. Called at most once, and never when the
    /// channel closed without End or after an `on_record` `Break`.
    fn on_close(&mut self);

    /// The producer has sent nothing for a while. A consumer that gathers
    /// writes delivers them here, so rows already taken do not wait on a slow
    /// producer. `Break` is fatal, as for [`Self::on_record`].
    fn on_idle(&mut self) -> ControlFlow<()> {
        ControlFlow::Continue(())
    }

    /// The channel closed without End, so the rows taken are a prefix of the
    /// producer's output. Nothing may be finished; a consumer that gathers
    /// writes delivers them here, so a delivery that fails on an earlier row
    /// is still reported before the producer's later failure.
    fn on_incomplete(&mut self) {}
}

/// Drain a streaming consumer's bounded channel until its producer's End or
/// until the channel closes, applying the per-record memory discharge and
/// deadlock-safe fatal handling that every streaming consumer shares.
///
/// Streaming, not blocking: back-pressure flows consumer → producer →
/// Source through the bounded channel, and the per-batch admit/discharge
/// model keeps the slot's live byte count tracking only the batches in
/// flight, never the whole stage. For each body record the skeleton
/// discharges the record's `unaccounted_record_byte_cost` from `charge_handle` *before*
/// handing it to [`StreamingConsumer::on_record`] — the consume half of the
/// producer's per-batch `EventBatch::unaccounted_estimated_bytes` charge, so a fully
/// drained stream nets the counter back to zero. On an `on_record`
/// `Break`, the skeleton drains the rest of the channel (so the producer's
/// bounded `send` never blocks forever on a dead consumer) and discharges each
/// discarded row without finalizing the consumer, and returns `None`. On
/// the producer's End it finishes the consumer and returns
/// [`HopVerdict::Ended`]; on a channel that closes without End (the producer
/// failed or was stopped) it calls [`StreamingConsumer::on_incomplete`],
/// returns [`HopVerdict::UpstreamIncomplete`] and finishes nothing. Every path preserves any unrelated reservation on the
/// shared counter; exact discharge is never replaced by a reset.
///
/// [`HopVerdict::Ended`]: super::stream_hop::HopVerdict::Ended
/// [`HopVerdict::UpstreamIncomplete`]: super::stream_hop::HopVerdict::UpstreamIncomplete
pub(super) fn drain_streaming_channel<C: StreamingConsumer>(
    rx: &mut super::stream_hop::HopReceiver,
    charge_handle: &Arc<crate::pipeline::memory::ConsumerHandle>,
    consumer: &mut C,
    resources: &clinker_record::owned_storage::AllocationResources,
    failure_stop: &crate::pipeline::shutdown::FailureStop,
) -> Option<super::stream_hop::HopVerdict> {
    let abandon = |rx: &mut super::stream_hop::HopReceiver| {
        // Trip run-wide failure stop BEFORE draining so upstream readers and
        // producers stop promptly instead of reading to EOF. Keep draining the
        // rest of the channel so the producer's bounded `send` cannot deadlock
        // and every queued charge nets back to zero. The consumer is not
        // finalized: its fatal error already abandoned its work.
        failure_stop.trip();
        super::stream_hop::discard_until_closed(rx, charge_handle, resources);
    };
    let verdict = loop {
        let event = match super::stream_hop::next_event_or_idle(rx, || consumer.on_idle()) {
            Some(ControlFlow::Continue(event)) => event,
            Some(ControlFlow::Break(verdict)) => break verdict,
            None => {
                abandon(rx);
                return None;
            }
        };
        let (record, rn) = match event {
            StreamEvent::Record(r, rn) => (r, rn),
            StreamEvent::Punctuation(p) => {
                consumer.on_punctuation(p);
                continue;
            }
        };
        // Discharge this record's per-row cost from the shared charge
        // handle — the consume half of the per-batch admit/discharge
        // model. The producer charged the whole batch's
        // `EventBatch::unaccounted_estimated_bytes` on flush; subtracting each
        // record's authority-relative cost as it drains keeps the slot's live
        // count tracking exactly what is still buffered between producer
        // and consumer. The formula matches the producer's charge, so a
        // fully-drained stream nets the counter back to zero. It runs
        // before `on_record` so a consumer that drops the record still
        // accounts for it.
        charge_handle.sub_bytes(crate::executor::node_buffer::unaccounted_record_byte_cost(
            &record, resources,
        ));
        if consumer.on_record(record, rn).is_break() {
            abandon(rx);
            return None;
        }
    };

    // Only the producer's End means its whole output has arrived: let the
    // consumer finish (flush a writer, emit a final group) without changing
    // unrelated reservations. A channel closed without End carries a prefix
    // of the output, and the consumer finishes nothing on it.
    match verdict {
        super::stream_hop::HopVerdict::Ended => consumer.on_close(),
        super::stream_hop::HopVerdict::UpstreamIncomplete => consumer.on_incomplete(),
    }
    Some(verdict)
}

/// The `Output` instantiation of [`StreamingConsumer`]: projects each
/// record through `project_output_from_record`, lazily constructs the
/// format writer on the first record, calls `Writer::write_record` per
/// record, and flushes on the producer's End. Errors are accumulated into
/// `out` rather than aborting so the dispatcher can surface them alongside
/// any sibling `output_errors`.
struct SinkStreamConsumer {
    writer_resources: clinker_format::preparation::WriterResources,
    truncation_ledger: super::truncation_report::TruncationLedger,
    spec: StreamingSinkSpec,
    out: StreamingOutputTaskOutput,
    /// Pending `SchemaScan` timer, finished on the first writer build (or
    /// on close for the empty-stream case).
    scan_timer_slot: Option<stage_metrics::StageTimer>,
    /// Lazily built on the first record's projected schema.
    writer: Option<clinker_format::FormatWriterHandle>,
    /// Holds the raw sink until the first record triggers the lazy build.
    raw_writer_slot: Option<Box<dyn Write + Send>>,
    sink_byte_counter: Option<clinker_format::SharedByteCounter>,
    structured_guard: StructuredOutputDocumentGuard,
    projection: crate::projection::ProjectionCache,
    undelivered: super::undelivered_rows::UndeliveredRows,
    shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,
}

impl SinkStreamConsumer {
    fn new(
        raw_writer: Box<dyn Write + Send>,
        spec: StreamingSinkSpec,
        sink_byte_counter: Option<clinker_format::SharedByteCounter>,
        writer_resources: clinker_format::preparation::WriterResources,
        truncation_ledger: super::truncation_report::TruncationLedger,
    ) -> Self {
        debug_assert!(spec.writer_boundary.is_incremental_streaming());
        let structured_guard = StructuredOutputDocumentGuard::new(&spec.out_cfg.format);
        let mapping_probe = crate::projection::MappingProbe::for_config(&spec.out_cfg);
        let output_name = spec.output_name.clone();
        let out_cfg = spec.out_cfg.clone();
        Self {
            writer_resources,
            truncation_ledger,
            spec,
            out: StreamingOutputTaskOutput {
                records_written: 0,
                records_emitted: 0,
                seen_row_nums: Default::default(),
                seen_deliveries: Default::default(),
                write_timer: stage_metrics::CumulativeTimer::new(),
                projection_timer: stage_metrics::CumulativeTimer::new(),
                errors: Vec::new(),
                stage_metrics: Vec::new(),
                dlq_pending: Vec::new(),
                input_end: None,
                mapping_probe,
                output_name,
                out_cfg,
            },
            scan_timer_slot: Some(stage_metrics::StageTimer::new(
                stage_metrics::StageName::SchemaScan,
            )),
            writer: None,
            raw_writer_slot: Some(raw_writer),
            sink_byte_counter,
            structured_guard,
            projection: crate::projection::ProjectionCache::default(),
            undelivered: Default::default(),
            shutdown_token: None,
        }
    }
}

impl SinkStreamConsumer {
    fn cancelled(&self) -> bool {
        self.shutdown_token
            .as_ref()
            .is_some_and(|token| token.is_requested())
    }

    /// Deliver the bytes the writer has accepted and still gathers.
    fn deliver_gathered(&mut self) -> ControlFlow<()> {
        let Some(writer) = self.writer.as_mut() else {
            return ControlFlow::Continue(());
        };
        let _guard = self.out.write_timer.guard();
        match writer.flush_bytes() {
            Ok(()) => ControlFlow::Continue(()),
            Err(error) => {
                self.out.errors.push(PipelineError::from(error));
                ControlFlow::Break(())
            }
        }
    }
}

impl StreamingConsumer for SinkStreamConsumer {
    fn on_record(
        &mut self,
        record: Record,
        row_num: crate::executor::stream_event::SourceRowId,
    ) -> ControlFlow<()> {
        let cxl_emit_names_opt: Option<&[String]> = if self.spec.cxl_emit_names.is_empty() {
            None
        } else {
            Some(&self.spec.cxl_emit_names)
        };

        if let Some(expected) = self.spec.expected_input_schema.as_ref()
            && let Err(err) = crate::executor::schema_check::check_input_schema(
                expected,
                record.schema(),
                &self.spec.output_name,
                "sink",
                &self.spec.producer_name,
            )
        {
            self.out.errors.push(err);
            return ControlFlow::Continue(());
        }

        if let Err(err) = self
            .structured_guard
            .observe(&self.spec.output_name, record.doc_ctx())
        {
            self.out.errors.push(err);
            return ControlFlow::Break(());
        }

        let projected = {
            let _guard = self.out.projection_timer.guard();
            if self.spec.out_cfg.mapping.is_some() {
                crate::projection::project_output_staged(
                    &record,
                    &self.spec.out_cfg,
                    cxl_emit_names_opt,
                    &mut self.out.mapping_probe,
                    &mut self.projection,
                )
            } else {
                crate::projection::project_output_probed(
                    &record,
                    &self.spec.out_cfg,
                    cxl_emit_names_opt,
                    None,
                    &mut self.projection,
                )
            }
        };

        // Lazy writer construction: defer until we have the first record's
        // projected schema so the writer's column list matches what
        // `project_output_from_record` actually emits (same source of truth
        // as the buffered Output arm at dispatch.rs's `output_schema =
        // projected.schema().clone()`).
        if self.writer.is_none() {
            let raw = self
                .raw_writer_slot
                .take()
                .expect("raw_writer_slot is Some until first record arrives");
            let schema = projected.schema().clone();
            match build_format_writer(
                &self.spec.out_cfg,
                raw,
                schema,
                crate::output::staging::OutputStagingRegistry::default(),
                self.sink_byte_counter.clone(),
                self.writer_resources.clone(),
                &self.truncation_ledger,
            ) {
                Ok(w) => {
                    self.writer = Some(w);
                    if let Some(timer) = self.scan_timer_slot.take() {
                        self.out.stage_metrics.push(timer.finish(1, 1));
                    }
                }
                Err(e) => {
                    if self.spec.out_cfg.mapping.is_some() {
                        self.out.mapping_probe.discard_staged_record();
                    }
                    self.out.errors.push(e);
                    if let Some(timer) = self.scan_timer_slot.take() {
                        self.out.stage_metrics.push(timer.finish(0, 0));
                    }
                    return ControlFlow::Break(());
                }
            }
        }

        let write_result = {
            let _guard = self.out.write_timer.guard();
            self.writer
                .as_mut()
                .expect("writer is Some after lazy construction")
                .write_record(&projected)
        };
        match write_result {
            Ok(()) => {
                if self.spec.out_cfg.mapping.is_some() {
                    self.out.mapping_probe.commit_staged_record();
                }
                let (out, consumer) = (&mut self.out, self.spec.consumer);
                self.undelivered
                    .accept(row_num, self.writer.as_ref(), |row| {
                        out.count(row, consumer)
                    });
                ControlFlow::Continue(())
            }
            Err(e) => {
                if self.spec.out_cfg.mapping.is_some() {
                    self.out.mapping_probe.discard_staged_record();
                }
                // A `join_values` `on_conflict: error` collision dead-letters the
                // one offending record and keeps streaming (unless FailFast); the
                // entry is drained to the DLQ when the thread is joined. Any other
                // write error is fatal for this streaming output.
                if self.spec.strategy != ErrorStrategy::FailFast
                    && let Some(entry) = dispatch::sink_collision_dlq_entry(
                        &record,
                        &projected,
                        row_num,
                        &self.spec.output_name,
                        &e,
                    )
                {
                    self.out.dlq_pending.push(entry);
                    // The authoritative DLQ rate ceiling (E315/E316) is enforced
                    // at thread-join, where the run-scoped per-source totals live;
                    // this thread cannot see them. A hard cap on the pending
                    // buffer keeps the streaming path bounded-memory: a stream
                    // that collides past the cap fails loud here rather than
                    // buffering a cloned record per collision until it exhausts
                    // memory. The cap is independent of input size, so it does not
                    // scale with the stream.
                    if self.out.dlq_pending.len() as u64 >= STREAMING_DLQ_BUFFER_CAP {
                        self.out.errors.push(PipelineError::Internal {
                            op: "streaming_sink",
                            node: self.spec.output_name.clone(),
                            detail: format!(
                                "more than {STREAMING_DLQ_BUFFER_CAP} `join_values` collisions \
                                 buffered on the streaming output path; lower the collision rate \
                                 (a lossless `on_conflict: escape` / `encode_json`), set a DLQ \
                                 `max_rate` to abort earlier, or route this stream to a buffered \
                                 output",
                            ),
                        });
                        return ControlFlow::Break(());
                    }
                    return ControlFlow::Continue(());
                }
                self.out.errors.push(PipelineError::from(e));
                ControlFlow::Break(())
            }
        }
    }

    fn on_punctuation(&mut self, _punct: Punctuation) {
        // Streaming output is terminal — it writes records straight to disk,
        // so a document boundary needs no writer action here. A Sink that
        // declares `reconstruct_envelope: true` (where the boundary DOES drive
        // a writer's `begin_document` / `end_document`) is excluded from this
        // fused path at spec-build time, so no envelope-reconstructing Output
        // ever reaches this consumer; the boundaries it would discard belong
        // only to plain writers that render no framing, leaving the streamed
        // output byte-identical to the boundary-unaware buffered path.
    }

    fn on_close(&mut self) {
        // Flush whatever the writer has buffered. `writer.is_none()` is the
        // empty-stream case (zero records arrived); matches the buffered
        // path's `if unbuffered.is_empty() { return Ok(()); }` short-circuit
        // — the pending scan timer is still finished so the stage metric is
        // emitted with zero rows.
        if let Some(timer) = self.scan_timer_slot.take() {
            self.out.stage_metrics.push(timer.finish(0, 0));
        }
        if let Some(w) = self.writer.as_mut() {
            let flush_result = {
                let _guard = self.out.write_timer.guard();
                w.flush()
            };
            if let Err(e) = flush_result {
                self.out.errors.push(PipelineError::from(e));
            }
        }
    }

    fn on_idle(&mut self) -> ControlFlow<()> {
        self.deliver_gathered()
    }

    fn on_incomplete(&mut self) {
        // A cancelled run delivers nothing more, and counts what it already
        // delivered.
        if !self.cancelled() {
            let _ = self.deliver_gathered();
        }
    }
}

/// Writer staging and allocation admission retain their distinct run lifetimes.
pub(super) struct StreamingSinkResources {
    pub(super) writer_resources: clinker_format::preparation::WriterResources,
    pub(super) allocation_resources: clinker_record::owned_storage::AllocationResources,
    pub(super) truncation_ledger: super::truncation_report::TruncationLedger,
    pub(super) failure_stop: crate::pipeline::shutdown::FailureStop,
}

/// Streaming-output writer thread body — the `Sink` instantiation of the
/// generalized streaming-consumer substrate. Builds an
/// [`SinkStreamConsumer`] over the writer lifecycle and drives it with
/// [`drain_streaming_channel`], returning the folded-back per-task
/// counters. See [`StreamingSinkSpec`] for the eligibility predicate and
/// https://github.com/rustpunk/clinker/issues/72 for the rationale.
pub(super) fn streaming_sink(
    mut rx: super::stream_hop::HopReceiver,
    raw_writer: Box<dyn Write + Send>,
    spec: StreamingSinkSpec,
    charge_handle: Arc<crate::pipeline::memory::ConsumerHandle>,
    telemetry_producer: Option<crate::telemetry::TelemetryProducer>,
    shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,
    resources: StreamingSinkResources,
) -> StreamingOutputTaskOutput {
    let StreamingSinkResources {
        writer_resources,
        allocation_resources,
        truncation_ledger,
        failure_stop,
    } = resources;
    let truncation_key = spec.out_cfg.name.clone();
    let truncations_before = truncation_ledger.truncated_cells(&truncation_key);
    let mut signal = telemetry_producer
        .map(|producer| crate::telemetry::SinkSignal::new(producer, spec.output_name.clone()));
    let sink_byte_counter = signal
        .as_ref()
        .map(|_| clinker_format::SharedByteCounter::new());
    let mut consumer = SinkStreamConsumer::new(
        raw_writer,
        spec,
        sink_byte_counter.clone(),
        writer_resources,
        truncation_ledger.clone(),
    );
    consumer.shutdown_token = shutdown_token.clone();
    let input_end = drain_streaming_channel(
        &mut rx,
        &charge_handle,
        &mut consumer,
        &allocation_resources,
        &failure_stop,
    );
    let closed = input_end == Some(super::stream_hop::HopVerdict::Ended);
    consumer.out.input_end = input_end;
    // The writer is finished: flushed on the producer's End, or abandoned
    // unflushed when the input closed without End or a record was fatal, so
    // an abandoned output never gets its closing framing. Dropping it now
    // settles its truncations before they are read.
    let writer = consumer.writer.take();
    let (out, consumer_id) = (&mut consumer.out, consumer.spec.consumer);
    consumer
        .undelivered
        .settle(writer.as_ref(), |row| out.count(row, consumer_id));
    drop(writer);
    let errors = consumer
        .out
        .errors
        .iter()
        .filter(|error| !super::preparation::is_explicit_cancellation(error))
        .count();
    let has_interrupted_error = consumer
        .out
        .errors
        .iter()
        .any(super::preparation::is_explicit_cancellation);
    if let Some(mut signal) = signal.take() {
        signal.record_records(consumer.out.records_written);
        signal.record_bytes(
            sink_byte_counter
                .as_ref()
                .map_or(0, clinker_format::SharedByteCounter::bytes_written),
        );
        signal.record_truncations(
            truncation_ledger
                .truncated_cells(&truncation_key)
                .saturating_sub(truncations_before),
        );
        signal.record_errors(u64::try_from(errors).unwrap_or(u64::MAX));
        let has_failure = errors > 0;
        let interrupted = has_interrupted_error
            || shutdown_token
                .as_ref()
                .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested);
        // A Sink that did not close its output never reports completion.
        if has_failure || (!closed && !interrupted) {
            signal.fail();
        } else if interrupted {
            signal.interrupt();
        } else {
            signal.complete();
        }
    }
    drop(allocation_resources);
    consumer.out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::node_buffer::record_byte_cost;
    use crate::executor::stream_event::PunctuationKind;
    use crate::executor::stream_hop::{HopMessage, HopReceiver};
    use crate::pipeline::memory::ConsumerHandle;
    use clinker_record::{Schema, Value, synthetic_document_context};
    #[cfg(test)]
    use std::sync::Arc;

    /// Sends a producer's event onto a hop channel, as a producer arm does.
    trait SendEvent {
        fn send_event(
            &self,
            event: StreamEvent,
        ) -> Result<(), crossbeam_channel::SendError<HopMessage>>;
    }

    impl SendEvent for crossbeam_channel::Sender<HopMessage> {
        fn send_event(
            &self,
            event: StreamEvent,
        ) -> Result<(), crossbeam_channel::SendError<HopMessage>> {
            self.send(HopMessage::Events(vec![event]))
        }
    }

    /// One-column record used to size the per-record discharge against
    /// `record_byte_cost(1)`.
    fn rec(id: i64) -> Record {
        Record::new(
            SharedStorage::from_arc(Arc::new(Schema::new(vec!["id".into()]))),
            vec![Value::Integer(id)],
        )
    }

    /// Records every event the skeleton routes, so a test can assert
    /// arrival order, `on_close` invocation count, and the `Break` cutoff.
    /// `break_at_row` makes `on_record` return `Break` on the matching row
    /// number, exercising the deadlock-safe drain-on-fatal path.
    struct Recorder {
        records: Vec<u64>,
        puncts: Vec<PunctuationKind>,
        closes: usize,
        break_at_row: Option<u64>,
    }

    impl Recorder {
        fn new(break_at_row: Option<u64>) -> Self {
            Self {
                records: Vec::new(),
                puncts: Vec::new(),
                closes: 0,
                break_at_row,
            }
        }
    }

    impl StreamingConsumer for Recorder {
        fn on_record(
            &mut self,
            _record: Record,
            row_num: crate::executor::stream_event::SourceRowId,
        ) -> ControlFlow<()> {
            self.records.push(row_num.ordinal());
            if self.break_at_row == Some(row_num.ordinal()) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }

        fn on_punctuation(&mut self, punct: Punctuation) {
            self.puncts.push(punct.kind());
        }

        fn on_close(&mut self) {
            self.closes += 1;
        }
    }

    #[test]
    fn mixed_authority_discharge_preserves_baseline_on_success_and_callback_failure() {
        use crate::executor::node_buffer::unaccounted_record_byte_cost;
        use clinker_format::preparation::MemoryOnlyResources;
        use clinker_record::owned_storage::OwnedValues;
        struct Observe {
            charge: Arc<ConsumerHandle>,
            costs: Vec<u64>,
            remaining: u64,
            seen: usize,
            fail: bool,
            closed: bool,
        }
        impl StreamingConsumer for Observe {
            fn on_record(
                &mut self,
                _: Record,
                _: crate::executor::stream_event::SourceRowId,
            ) -> ControlFlow<()> {
                self.remaining -= self.costs[self.seen];
                assert_eq!(
                    self.charge.bytes(),
                    self.remaining,
                    "each row discharges before callback"
                );
                self.seen += 1;
                if self.fail {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            }
            fn on_punctuation(&mut self, _: Punctuation) {}
            fn on_close(&mut self) {
                self.closed = true;
            }
        }
        for fail in [false, true] {
            let local = MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
            let foreign =
                MemoryOnlyResources::new(std::num::NonZeroUsize::new(1024 * 1024).unwrap());
            let resources = local.resources().allocation().clone();
            let local_scope = resources.scope().unwrap();
            let escaped = clinker_record::FieldStr::try_new(
                "a shared leaf retained beyond its original record",
                &local_scope,
            )
            .unwrap();
            let leaf_bytes = local.used();
            let make = |domain: &clinker_record::owned_storage::AllocationResources,
                        width: usize| {
                let scope = domain.scope().unwrap();
                let mut values = OwnedValues::try_with_capacity(width + 2, &scope).unwrap();
                for _ in 0..width {
                    values
                        .try_push(Value::String(escaped.clone()), &scope)
                        .unwrap();
                }
                Record::from_owned_values(
                    SharedStorage::from_arc(Arc::new(Schema::new(
                        (0..width).map(|i| format!("f{i}").into()).collect(),
                    ))),
                    values,
                )
                .unwrap()
            };
            let rows = [
                make(&resources, 1),
                make(foreign.resources().allocation(), 3),
                rec(2),
            ];
            let costs: Vec<_> = rows
                .iter()
                .map(|r| unaccounted_record_byte_cost(r, &resources))
                .collect();
            assert_eq!(
                costs[0],
                std::mem::size_of::<(Record, crate::executor::stream_event::SourceRowId)>() as u64
            );
            assert_eq!(costs[1], record_byte_cost(3));
            let baseline = 123;
            let total = baseline + costs.iter().sum::<u64>();
            let charge = ConsumerHandle::new();
            charge.add_bytes(total);
            let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
            for (i, record) in rows.into_iter().enumerate() {
                tx.send_event(StreamEvent::record(record, i as u64))
                    .unwrap();
            }
            // The producer finished: its End follows its events.
            tx.send(HopMessage::End).unwrap();
            drop(tx);
            let mut consumer = Observe {
                charge: charge.clone(),
                costs,
                remaining: total,
                seen: 0,
                fail,
                closed: false,
            };
            drain_streaming_channel(
                &mut HopReceiver::new(rx),
                &charge,
                &mut consumer,
                &resources,
                &crate::pipeline::shutdown::FailureStop::default(),
            );
            assert_eq!(
                charge.bytes(),
                baseline,
                "cleanup must not reset unrelated ownership"
            );
            assert_eq!(consumer.seen, if fail { 1 } else { 3 });
            assert_eq!(consumer.closed, !fail);
            assert_eq!(foreign.used(), 0);
            assert_eq!(
                local.used(),
                leaf_bytes,
                "escaped leaf retains its intrinsic grant"
            );
            drop(escaped);
            assert_eq!(local.used(), 0);
        }
    }

    #[test]
    fn full_drain_nets_charge_to_zero_and_preserves_order() {
        let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
        let charge = ConsumerHandle::new();
        let n = 4u64;
        // Mirror the producer's per-batch admit: charge the whole stream
        // up front, then let the skeleton discharge each record as it
        // drains.
        charge.add_bytes(record_byte_cost(1) * n);
        for rn in 0..n {
            tx.send_event(StreamEvent::record(rec(rn as i64), rn))
                .unwrap();
        }
        // The producer finished: its End follows its events.
        tx.send(HopMessage::End).unwrap();
        drop(tx);

        let mut consumer = Recorder::new(None);
        drain_streaming_channel(
            &mut HopReceiver::new(rx),
            &charge,
            &mut consumer,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation(),
            &crate::pipeline::shutdown::FailureStop::default(),
        );

        assert_eq!(consumer.records, vec![0, 1, 2, 3], "records seen in order");
        assert_eq!(consumer.closes, 1, "on_close fires once on clean drain");
        assert_eq!(charge.bytes(), 0, "full drain nets the charge to zero");
    }

    #[test]
    fn break_drains_channel_zeroes_charge_and_skips_close() {
        let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
        let charge = ConsumerHandle::new();
        let n = 5u64;
        charge.add_bytes(record_byte_cost(1) * n);
        for rn in 0..n {
            tx.send_event(StreamEvent::record(rec(rn as i64), rn))
                .unwrap();
        }
        drop(tx);

        // Break on row 1: rows 2..5 remain in the channel and must be
        // drained so a bounded producer `send` could not deadlock.
        let mut consumer = Recorder::new(Some(1));
        drain_streaming_channel(
            &mut HopReceiver::new(rx.clone()),
            &charge,
            &mut consumer,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation(),
            &crate::pipeline::shutdown::FailureStop::default(),
        );

        assert_eq!(
            consumer.records,
            vec![0, 1],
            "stops handing records at Break"
        );
        assert_eq!(
            consumer.closes, 0,
            "on_close is skipped after a fatal Break"
        );
        assert_eq!(charge.bytes(), 0, "charge is zeroed even on the fatal path");
        assert!(rx.try_recv().is_err(), "remaining events are drained");
    }

    #[test]
    fn punctuations_route_without_discharge_in_arrival_order() {
        let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
        let charge = ConsumerHandle::new();
        // Charge only the single record; punctuations contribute nothing.
        charge.add_bytes(record_byte_cost(1));
        let doc = synthetic_document_context();
        tx.send_event(StreamEvent::punctuation(Punctuation::document_open(
            doc.clone(),
        )))
        .unwrap();
        tx.send_event(StreamEvent::record(rec(0), 0)).unwrap();
        tx.send_event(StreamEvent::punctuation(Punctuation::document_close(
            doc.clone(),
        )))
        .unwrap();
        drop(tx);

        let mut consumer = Recorder::new(None);
        drain_streaming_channel(
            &mut HopReceiver::new(rx),
            &charge,
            &mut consumer,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation(),
            &crate::pipeline::shutdown::FailureStop::default(),
        );

        assert_eq!(
            consumer.puncts,
            vec![
                PunctuationKind::DocumentOpen,
                PunctuationKind::DocumentClose
            ],
            "punctuations routed in arrival order"
        );
        assert_eq!(consumer.records, vec![0]);
        assert_eq!(
            charge.bytes(),
            0,
            "only the record discharged — punctuations carry no cost"
        );
    }

    #[test]
    fn an_ended_empty_stream_closes_once_then_zeroes_charge() {
        let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
        let charge = ConsumerHandle::new();
        // Empty stream: no records charged, the producer's End at once.
        tx.send(HopMessage::End).unwrap();
        drop(tx);

        let mut consumer = Recorder::new(None);
        let input_end = drain_streaming_channel(
            &mut HopReceiver::new(rx),
            &charge,
            &mut consumer,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation(),
            &crate::pipeline::shutdown::FailureStop::default(),
        );

        assert!(consumer.records.is_empty(), "no records on an empty stream");
        assert_eq!(
            consumer.closes, 1,
            "on_close fires exactly once on the producer's End"
        );
        assert_eq!(
            input_end,
            Some(crate::executor::stream_hop::HopVerdict::Ended)
        );
        assert_eq!(charge.bytes(), 0);
    }

    /// A channel whose senders all drop without the producer's End carries
    /// a prefix of the producer's output: the consumer sees every row it was
    /// sent and is never finished.
    #[test]
    fn a_stream_closed_without_its_end_never_closes_and_zeroes_charge() {
        let (tx, rx) = crossbeam_channel::unbounded::<HopMessage>();
        let charge = ConsumerHandle::new();
        let n = 3u64;
        charge.add_bytes(record_byte_cost(1) * n);
        for rn in 0..n {
            tx.send_event(StreamEvent::record(rec(rn as i64), rn))
                .unwrap();
        }
        drop(tx);

        let mut consumer = Recorder::new(None);
        let input_end = drain_streaming_channel(
            &mut HopReceiver::new(rx),
            &charge,
            &mut consumer,
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation(),
            &crate::pipeline::shutdown::FailureStop::default(),
        );

        assert_eq!(consumer.records, vec![0, 1, 2], "every row sent is seen");
        assert_eq!(consumer.closes, 0, "an incomplete input is never finished");
        assert_eq!(
            input_end,
            Some(crate::executor::stream_hop::HopVerdict::UpstreamIncomplete)
        );
        assert_eq!(charge.bytes(), 0);
    }
}
