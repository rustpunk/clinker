//! Source-identity accessors, DLQ capture/accounting, and source-event routing.

use super::context::ExecutorContext;
use crate::executor::DlqEntry;
use crate::executor::DlqFailureStamp;
use clinker_core_types::QuoteName;
use clinker_plan::config::ErrorStrategy;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::EntityRef;
use clinker_record::FieldMetadata;
use clinker_record::GroupByKey;
use clinker_record::PipelineCounters;
use clinker_record::Record;
use clinker_record::Value;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::LazyLock;

/// Stand-in `$source.file` value for dispatch sites that have no
/// originating source record (Combine/finalize/post-aggregate emits with
/// `source_row: 0`, body composition emits that lost lineage at fan-in).
/// Used when [`source_file_of`] returns `None`.
pub(crate) static MERGED_SOURCE_FILE: LazyLock<Arc<str>> = LazyLock::new(|| Arc::from("<merged>"));

/// Stand-in `$source.name` value for the same synthetic-emit sites that
/// [`MERGED_SOURCE_FILE`] covers — Combine / post-aggregate finalize and
/// composition-body emits that lost lineage at fan-in.
pub(crate) static MERGED_SOURCE_NAME: LazyLock<Arc<str>> = LazyLock::new(|| Arc::from("<merged>"));

/// Read the per-record source-file path from the record's
/// [`FieldMetadata::SourceFile`] engine-stamped column. Returns `None`
/// when the record carries no such column (typical for Combine /
/// post-aggregate synthetic emits with `source_row: 0`) or when the
/// column's value is non-String. Callers that need an owned `Arc<str>`
/// for `RecordContext.source_file` use [`source_file_arc_of`].
pub(crate) fn source_file_path_of(record: &Record) -> Option<&str> {
    let schema = record.schema();
    for idx in 0..schema.column_count() {
        if matches!(schema.field_metadata(idx), Some(FieldMetadata::SourceFile))
            && let Some(Value::String(s)) = record.values().get(idx)
        {
            return Some(s.as_ref());
        }
    }
    None
}

thread_local! {
    /// The last source-file and Source-node names this thread shared out.
    static LAST_SOURCE_FILE: RefCell<Option<Arc<str>>> = const { RefCell::new(None) };
    static LAST_SOURCE_NAME: RefCell<Option<Arc<str>>> = const { RefCell::new(None) };
}

/// `text` as an `Arc<str>`, reusing the one in `last` when it holds the same
/// text. Consecutive records nearly always share their source stamps, and
/// several stages read them for every record.
fn share_stamp(
    last: &'static std::thread::LocalKey<RefCell<Option<Arc<str>>>>,
    text: &str,
) -> Arc<str> {
    last.with_borrow_mut(|last| match last {
        Some(held) if **held == *text => Arc::clone(held),
        _ => Arc::clone(last.insert(Arc::from(text))),
    })
}

/// Read the per-record source-file name from the record's
/// [`FieldMetadata::SourceFile`] engine-stamped column. Falls back to
/// [`MERGED_SOURCE_FILE`] when the stamp is absent. Reading the record's own
/// stamp keeps records flowing past a Merge resolving to their actual origin
/// file.
pub(crate) fn source_file_arc_of(record: &Record) -> Arc<str> {
    match source_file_path_of(record) {
        Some(s) => share_stamp(&LAST_SOURCE_FILE, s),
        None => Arc::clone(&MERGED_SOURCE_FILE),
    }
}

/// Read the per-record Source-node name from the record's
/// [`FieldMetadata::SourceName`] engine-stamped column. Returns `None`
/// when the column is absent (synthetic emits) or non-String.
pub(crate) fn source_name_of(record: &Record) -> Option<&str> {
    let schema = record.schema();
    for idx in 0..schema.column_count() {
        if matches!(schema.field_metadata(idx), Some(FieldMetadata::SourceName))
            && let Some(Value::String(s)) = record.values().get(idx)
        {
            return Some(s.as_ref());
        }
    }
    None
}

/// Read the per-record Source-node name from the record's
/// [`FieldMetadata::SourceName`] engine-stamped column. Falls back to
/// [`MERGED_SOURCE_NAME`] when the stamp is absent.
pub(crate) fn source_name_arc_of(record: &Record) -> Arc<str> {
    match source_name_of(record) {
        Some(s) => share_stamp(&LAST_SOURCE_NAME, s),
        None => Arc::clone(&MERGED_SOURCE_NAME),
    }
}

/// Count one dead letter, write its row into its bucket, then check the
/// configured rate ceilings, in that order.
///
/// Counting first and checking last means the row that trips a ceiling is
/// itself counted and written, and the diagnostic's observed count equals
/// the rows counted. The row is encoded under its bucket's compiled header
/// and written through the walk's [`DlqRowWriter`](crate::dlq::DlqRowWriter)
/// before this returns; an entry whose source has no bucket is counted and
/// never formatted. Returns [`PipelineError::DlqRateExceeded`] (E315 or
/// E316) when the per-source ratio crosses
/// `error_handling.dlq.per_source.<name>.max_rate` or the pipeline-wide
/// ratio crosses `error_handling.dlq.max_rate`. Per-source > pipeline-wide
/// precedence so the offending source surfaces in the rendered diagnostic.
///
/// The rate denominator is [`ExecutorContext::total_per_source`], a running
/// count of the rows this source has ingested so far — seeded to zero at
/// executor entry and advanced as each row is accounted, not a total known
/// ahead of the read. A streaming source cannot supply one: its cardinality
/// is not established until its last row is read. The `min_records` floor in
/// [`check_dlq_rate`] exists for exactly that reason, keeping the first few
/// rows from tripping a ratio computed against a denominator still in single
/// digits.
pub(crate) fn push_dlq(
    ctx: &mut ExecutorContext<'_>,
    entry: DlqEntry,
) -> Result<(), PipelineError> {
    ctx.dlq_funnel().push(entry)
}

/// The run-scoped dead-letter counters [`DlqWalkState::push`] updates, and
/// the configuration its rate check reads.
///
/// Each field is borrowed from [`ExecutorContext`] on its own, so a caller
/// that already holds other fields of the context (the buffered Sink arm's
/// writer helpers) can still push a dead letter at the site it happens.
pub(crate) struct DlqAccounts<'b> {
    pub(crate) counters: &'b mut PipelineCounters,
    pub(crate) dlq_per_source: &'b mut HashMap<Arc<str>, u64>,
    /// The rate denominator; see [`ExecutorContext::total_per_source`].
    pub(crate) total_per_source: &'b HashMap<Arc<str>, u64>,
    pub(crate) config: Option<&'b clinker_plan::config::DlqConfig>,
}

/// A dead-letter push handle: the walk's [`DlqWalkState`] and the accounts
/// it updates, borrowed disjointly from the rest of [`ExecutorContext`].
///
/// [`push_dlq`] builds one from the whole context; a site holding other
/// context fields builds one from the fields directly. Holds borrows only.
pub(crate) struct DlqFunnel<'b, 'l> {
    pub(crate) state: &'b mut DlqWalkState<'l>,
    pub(crate) accounts: DlqAccounts<'b>,
}

impl DlqFunnel<'_, '_> {
    /// Count, write and rate-check one dead letter; see [`push_dlq`].
    ///
    /// # Errors
    ///
    /// As [`push_dlq`].
    pub(crate) fn push(&mut self, entry: DlqEntry) -> Result<(), PipelineError> {
        self.state.push(entry, &mut self.accounts)
    }

    /// Count, write and rate-check one dead letter whose row was encoded
    /// earlier; see [`DlqWalkState::account_row`].
    ///
    /// # Errors
    ///
    /// As [`DlqWalkState::account_row`].
    pub(crate) fn account_row(&mut self, row: AccountedRow<'_>) -> Result<(), PipelineError> {
        self.state.account_row(row, &mut self.accounts)
    }
}

impl<'a> ExecutorContext<'a> {
    /// A push handle over this context's dead-letter state and accounts.
    pub(crate) fn dlq_funnel(&mut self) -> DlqFunnel<'_, 'a> {
        DlqFunnel {
            state: &mut self.dlq,
            accounts: DlqAccounts {
                counters: &mut self.counters,
                dlq_per_source: &mut self.dlq_per_source,
                total_per_source: &self.total_per_source,
                config: self.config.error_handling.dlq.as_ref(),
            },
        }
    }
}

/// The walk thread's dead-letter output: the compiled layout, each bucket's
/// header encoded once, the row encoder, the walk's writer, and the run's
/// counters.
///
/// Holds no rows or entries. Its size is fixed by the plan: one header per
/// bucket, the encoder's reusable buffers and per-schema position cache, and
/// the writer's fixed buffer per open bucket. Owned by the walk thread only.
pub(crate) struct DlqWalkState<'a> {
    /// The compiled layout; `None` when the pipeline has no dead-letter block.
    layout: Option<&'a clinker_plan::plan::dlq_layout::DlqLayout>,
    /// Each bucket's CSV header line, indexed by bucket id.
    headers: Vec<Vec<u8>>,
    encoder: crate::dlq::DlqRowEncoder,
    writer: DlqWalkWriter,
    /// Rows per stage and category, and rows written per bucket.
    pub(crate) report: crate::dlq::DlqReport,
    /// The `source_row` of each dead letter pushed while a capture is armed;
    /// see [`Self::arm_capture`]. Holds only the ids of the dispatch call in
    /// flight, and is empty between calls.
    capture: Vec<crate::executor::stream_event::SourceRowId>,
    /// How many captures are armed.
    capture_depth: usize,
    /// The row [`Self::push`] encodes, kept between pushes so a push
    /// allocates nothing per row. Holds one row at most.
    row_scratch: Vec<u8>,
}

/// One dead letter as [`DlqWalkState::account_row`] counts and writes it: its
/// identity, what the report records, and its encoded row, `None` when it
/// has no destination.
pub(crate) struct AccountedRow<'r> {
    pub(crate) source_row: crate::executor::stream_event::SourceRowId,
    pub(crate) source_name: &'r Arc<str>,
    pub(crate) stage: Option<&'r str>,
    pub(crate) category: clinker_core_types::dlq::DlqErrorCategory,
    pub(crate) bytes: Option<&'r [u8]>,
}

/// Wrap a sink I/O error as the run's dead-letter exhaustion failure: a
/// [`PipelineError::Io`] of the same [`std::io::ErrorKind`] whose payload
/// names the dead-letter files, the rows dead-lettered so far, and the
/// stage and category most of them came from. Any other error is returned
/// unchanged.
fn dlq_write_failure(
    error: PipelineError,
    artifacts: Vec<std::path::PathBuf>,
    dead_letters: u64,
    report: &crate::dlq::DlqReport,
) -> PipelineError {
    let PipelineError::Io(source) = error else {
        return error;
    };
    let (top_stage, top_category) = report
        .top_stage_category()
        .map_or((String::new(), None), |(stage, category, _)| {
            (stage.to_owned(), Some(category))
        });
    PipelineError::Io(std::io::Error::new(
        source.kind(),
        crate::dlq::DlqWriteFailure {
            artifacts,
            dead_letters,
            top_stage,
            top_category,
            source,
        },
    ))
}

/// An open capture of [`DlqWalkState::arm_capture`], closed by
/// [`DlqWalkState::take_capture`].
#[must_use = "an armed capture is closed by take_capture"]
pub(crate) struct DlqCaptureMark(usize);

/// Where the walk's writer is in its life.
enum DlqWalkWriter {
    /// The run has no layout, or its caller supplied no sink. Without a
    /// layout no row has a destination; without a sink the first row that
    /// has one fails the run (see [`DlqWalkState::account_row`]).
    Absent,
    Open(Box<dyn crate::dlq::DlqRowWriter>),
    /// Closed at the end of the walk; no row may arrive after this.
    Closed,
}

impl<'a> DlqWalkState<'a> {
    /// Encode every bucket's header and open the walk's writer from `sink`
    /// when the plan has a layout and the caller supplied a sink. Opens no
    /// file: a bucket's file is staged by the sink on its first row.
    ///
    /// # Errors
    ///
    /// Returns [`PipelineError`] when a header cannot be encoded or the sink
    /// refuses a writer.
    pub(crate) fn open(
        layout: Option<&'a clinker_plan::plan::dlq_layout::DlqLayout>,
        sink: Option<&dyn crate::dlq::DlqSink>,
    ) -> Result<Self, PipelineError> {
        let mut encoder = crate::dlq::DlqRowEncoder::new();
        let headers = match layout {
            Some(layout) => layout
                .buckets()
                .iter()
                .map(|bucket| encoder.header(bucket).map(<[u8]>::to_vec))
                .collect::<Result<Vec<_>, _>>()?,
            None => Vec::new(),
        };
        let writer = match (layout, sink) {
            (Some(_), Some(sink)) => DlqWalkWriter::Open(sink.open_walk_writer()?),
            _ => DlqWalkWriter::Absent,
        };
        Ok(Self {
            layout,
            headers,
            encoder,
            writer,
            report: crate::dlq::DlqReport::default(),
            capture: Vec::new(),
            capture_depth: 0,
            row_scratch: Vec::new(),
        })
    }

    /// The one implementation behind [`push_dlq`]: encode `entry`'s row, then
    /// count it, write it and check the rate ceilings through
    /// [`Self::account_row`] (see [`push_dlq`] for the order). The row is
    /// encoded into a buffer the state reuses, so a push allocates nothing
    /// per row. May block on the sink's file I/O.
    ///
    /// # Errors
    ///
    /// As [`Self::encode_row`] and [`Self::account_row`].
    pub(crate) fn push(
        &mut self,
        entry: DlqEntry,
        accounts: &mut DlqAccounts<'_>,
    ) -> Result<(), PipelineError> {
        let mut row = std::mem::take(&mut self.row_scratch);
        row.clear();
        let has_row = match self.encode_row(&entry) {
            Ok(Some(bytes)) => {
                row.extend_from_slice(bytes);
                true
            }
            Ok(None) => false,
            Err(error) => {
                self.row_scratch = row;
                return Err(error);
            }
        };
        let result = self.account_row(
            AccountedRow {
                source_row: entry.source_row,
                source_name: &entry.source_name,
                stage: entry.stage.as_deref(),
                category: entry.category,
                bytes: has_row.then_some(row.as_slice()),
            },
            accounts,
        );
        self.row_scratch = row;
        result
    }

    /// Encode `entry` as its dead-letter row under its bucket's header, or
    /// `None` when the plan has no dead-letter block or the entry's source has
    /// no bucket: such an entry is counted and never formatted. The bytes live
    /// in the encoder's reusable buffer until the next encode. Touches no
    /// counter and no writer, so a row may be encoded where its failure is
    /// observed and accounted later (see [`Self::account_row`]).
    ///
    /// # Errors
    ///
    /// [`PipelineError::Internal`] when the record carries a column its
    /// bucket's compiled header does not admit.
    pub(crate) fn encode_row(&mut self, entry: &DlqEntry) -> Result<Option<&[u8]>, PipelineError> {
        let Some(layout) = self.layout else {
            return Ok(None);
        };
        let Some(id) = layout.bucket_for_source(&entry.source_name) else {
            return Ok(None);
        };
        self.encoder.row(layout, layout.bucket(id), entry).map(Some)
    }

    /// Count one dead letter in `accounts` and the report, write its encoded
    /// row when it has one, record the capture, then check the rate
    /// ceilings, in that order (see [`push_dlq`] for why). The row is routed
    /// to the bucket of its source, as [`Self::encode_row`] chose it. May
    /// block on the sink's file I/O.
    ///
    /// # Errors
    ///
    /// [`PipelineError::Internal`] when a row arrives whose source has no
    /// bucket, when the row has a bucket but the caller supplied no sink (the
    /// row would otherwise be counted and dropped), or when a row arrives
    /// after [`Self::close`]. A sink I/O error is returned as
    /// [`PipelineError::Io`] of the same kind carrying a
    /// [`DlqWriteFailure`](crate::dlq::DlqWriteFailure) that names the bucket
    /// and the run's `dead_letters` so far; any other sink error as is. Then
    /// [`PipelineError::DlqRateExceeded`] from the rate check.
    pub(crate) fn account_row(
        &mut self,
        row: AccountedRow<'_>,
        accounts: &mut DlqAccounts<'_>,
    ) -> Result<(), PipelineError> {
        accounts.counters.dlq_count += 1;
        *accounts
            .dlq_per_source
            .entry(Arc::clone(row.source_name))
            .or_insert(0) += 1;
        self.report.record(row.stage, row.category);
        if let Some(bytes) = row.bytes {
            self.write_row_bytes(&row, bytes, accounts.counters.dlq_count)?;
        }
        if self.capture_depth > 0 {
            self.capture.push(row.source_row);
        }
        check_dlq_rate(accounts, row.source_name)
    }

    /// Write one encoded row into its source's bucket and count it against
    /// the bucket. See [`Self::account_row`] for the errors.
    fn write_row_bytes(
        &mut self,
        row: &AccountedRow<'_>,
        bytes: &[u8],
        dead_letters: u64,
    ) -> Result<(), PipelineError> {
        let Some((layout, id)) = self
            .layout
            .and_then(|layout| Some((layout, layout.bucket_for_source(row.source_name)?)))
        else {
            return Err(PipelineError::Internal {
                op: "dead-letter",
                node: row.stage.unwrap_or_default().to_string(),
                detail: format!(
                    "an encoded dead-letter row of source {} has no bucket",
                    row.source_name.quoted_name()
                ),
            });
        };
        let writer = match &mut self.writer {
            DlqWalkWriter::Absent => {
                return Err(PipelineError::Internal {
                    op: "dead-letter",
                    node: layout.bucket(id).path().display().to_string(),
                    detail: "a dead-lettered row has a destination but the caller supplied \
                             no dead-letter sink"
                        .to_string(),
                });
            }
            DlqWalkWriter::Open(writer) => writer,
            DlqWalkWriter::Closed => {
                return Err(PipelineError::Internal {
                    op: "dead-letter-write",
                    node: row.stage.unwrap_or_default().to_string(),
                    detail: "a dead-letter row arrived after the walk closed its writer"
                        .to_string(),
                });
            }
        };
        let bucket = layout.bucket(id);
        let target = crate::dlq::DlqBucketTarget {
            id,
            path: bucket.path(),
            header: &self.headers[id.index()],
        };
        writer.write_row(&target, bytes).map_err(|error| {
            dlq_write_failure(
                error,
                vec![bucket.path().to_path_buf()],
                dead_letters,
                &self.report,
            )
        })?;
        self.report.record_bucket_row(id, bucket.path());
        Ok(())
    }

    /// Start collecting the `source_row` of every dead letter pushed until
    /// the matching [`Self::take_capture`]; the commit pass arms one around
    /// each `dispatch_plan_node` call.
    ///
    /// Captures nest: a capture armed while another is open sees only its
    /// own pushes, and the outer capture still sees them after the inner one
    /// is taken, as the whole call it wraps produced them.
    pub(crate) fn arm_capture(&mut self) -> DlqCaptureMark {
        if self.capture_depth == 0 {
            // A capture left open by a dispatch call that returned an error
            // belongs to a run that is already failing; never let its ids
            // reach the next call.
            self.capture.clear();
        }
        self.capture_depth += 1;
        DlqCaptureMark(self.capture.len())
    }

    /// End the capture `mark` opened and hand each `source_row` pushed since,
    /// in push order, to `out`. After the outermost capture is taken the
    /// capture is empty.
    pub(crate) fn take_capture(
        &mut self,
        mark: DlqCaptureMark,
        mut out: impl FnMut(crate::executor::stream_event::SourceRowId),
    ) {
        self.capture_depth = self.capture_depth.saturating_sub(1);
        let start = mark.0.min(self.capture.len());
        if self.capture_depth == 0 {
            self.capture.drain(start..).for_each(out);
        } else {
            self.capture[start..].iter().copied().for_each(&mut out);
        }
    }

    /// Flush and close the walk's writer, handing its bucket files back to
    /// the sink. Called once, after the last dead letter of the walk; a later
    /// row is refused. Blocks until every buffer is flushed.
    ///
    /// # Errors
    ///
    /// Returns the sink's flush error, an I/O error wrapped as in
    /// [`Self::write`] with every bucket written so far and the run's
    /// `dead_letters`; the run then fails and nothing is published.
    pub(crate) fn close(&mut self, dead_letters: u64) -> Result<(), PipelineError> {
        if let DlqWalkWriter::Absent = self.writer {
            return Ok(());
        }
        match std::mem::replace(&mut self.writer, DlqWalkWriter::Closed) {
            DlqWalkWriter::Open(writer) => writer.close().map_err(|error| {
                let artifacts = self
                    .report
                    .bucket_rows()
                    .iter()
                    .map(|(path, _)| path.clone())
                    .collect();
                dlq_write_failure(error, artifacts, dead_letters, &self.report)
            }),
            DlqWalkWriter::Absent | DlqWalkWriter::Closed => Ok(()),
        }
    }
}

/// One population shared by source-type strategy routing and its circuit
/// breaker. `attempted` counts decoded source rows observed so far;
/// `rejected` is the declared-type subset of source rejections.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TypeErrorPopulation {
    pub(crate) attempted: u64,
    pub(crate) rejected: u64,
}

/// Result of consuming one source-channel event through the shared population
/// accounting and type-error strategy boundary.
pub(crate) enum ConsumedSourceEvent {
    Record(Record, crate::executor::stream_event::SourceRowId),
    Punctuation(crate::executor::stream_event::Punctuation),
    Rejected,
    Population,
    /// The Source's reader reached the end of its input: every event before
    /// this one is the Source's complete output, and the channel carries
    /// nothing more. Only a complete read ends this way; an interrupted or
    /// failed read is the walk's error instead.
    Ended,
    /// The Source's reader stopped short because a downstream step already
    /// failed and tripped `ctx.failure_stop`. Distinct from `Ended` (never
    /// finalize on a prefix) and from `Interrupted` (never replace the
    /// downstream error with `PipelineError::Interrupted`).
    Abandoned,
}

/// Rows staged before the shared write path publishes them itself.
///
/// Matches the cadence the drain loops already poll shutdown at. Publishing
/// from inside the write path rather than at each loop's boundary is what
/// keeps a drain loop added later from silently reporting a frozen count:
/// there is one place to forget, and it is the place that cannot be skipped.
const RECORDS_PER_PUBLISH: u64 = 1024;

/// Advance every ingest population by `delta` rows attributed to `source`.
///
/// The one write path for both readings of "records ingested so far": the
/// exact per-source map a threshold decision fires on, and the delta staged
/// for the observer's published counter. Advancing them separately would let
/// the number a supervisor watches drift from the number a DLQ rate check
/// acts on, and nothing would notice.
///
/// Staged, not published: the caller flushes at a boundary it already crosses
/// via [`publish_record_progress`], so a record-at-a-time path pays one atomic
/// per chunk rather than one per row.
pub(super) fn advance_source_population(
    ctx: &mut ExecutorContext<'_>,
    source: &Arc<str>,
    delta: u64,
) {
    ctx.type_error_population.attempted = ctx.type_error_population.attempted.saturating_add(delta);
    if let Some(slot) = ctx.total_per_source.get_mut(source) {
        *slot = slot.saturating_add(delta);
    }
    ctx.records_pending_publish = ctx.records_pending_publish.saturating_add(delta);
    if ctx.records_pending_publish >= RECORDS_PER_PUBLISH {
        publish_record_progress(ctx);
    }
}

/// Publish the rows staged since the last flush to the run's progress handle.
///
/// Called at chunk boundaries. An observer therefore reads a count that lags
/// by at most one chunk — the bounded staleness a display tolerates and a
/// decision must not, which is why no threshold reads this value.
pub(crate) fn publish_record_progress(ctx: &mut ExecutorContext<'_>) {
    let staged = std::mem::take(&mut ctx.records_pending_publish);
    if let Some(progress) = &ctx.progress {
        progress.advance_records(staged);
    }
}

/// Record one successfully admitted source row in the threshold denominator.
pub(crate) fn record_source_success(ctx: &mut ExecutorContext<'_>, source: &Arc<str>) {
    advance_source_population(ctx, source, 1);
}

/// Add exactly one rejected row to the shared source-attempt population.
/// Only declared-type failures advance the type-error numerator.
pub(crate) fn record_source_rejection_population(
    ctx: &mut ExecutorContext<'_>,
    event: &crate::executor::dlq::SourceRejectionEvent,
) {
    advance_source_population(ctx, &event.source_name, 1);
    if event.counts_as_type_error() {
        ctx.type_error_population.rejected = ctx.type_error_population.rejected.saturating_add(1);
    }
}

/// Apply one complete ordered-file population exactly once, then decide its
/// threshold before any covered attempt or punctuation can be consumed.
pub(crate) fn apply_source_attempt_population(
    ctx: &mut ExecutorContext<'_>,
    expected_source: &Arc<str>,
    delta: crate::executor::source_stream::AttemptPopulationDelta,
) -> Result<(), PipelineError> {
    if delta.source_name.as_ref() != expected_source.as_ref() {
        return Err(PipelineError::Internal {
            op: "source-attempt-population",
            node: expected_source.to_string(),
            detail: format!(
                "population for source {} reached consumer {}",
                delta.source_name.quoted_name(),
                expected_source.quoted_name()
            ),
        });
    }
    if delta.rejected > delta.attempted {
        return Err(PipelineError::Internal {
            op: "source-attempt-population",
            node: expected_source.to_string(),
            detail: format!(
                "population reports {} rejected attempts out of {} total",
                delta.rejected, delta.attempted
            ),
        });
    }
    if !ctx.applied_attempt_populations.insert(delta.id) {
        return Err(PipelineError::Internal {
            op: "source-attempt-population",
            node: expected_source.to_string(),
            detail: format!("duplicate population application for {:?}", delta.id),
        });
    }
    advance_source_population(ctx, expected_source, delta.attempted);
    ctx.type_error_population.rejected = ctx
        .type_error_population
        .rejected
        .saturating_add(delta.rejected);
    if matches!(ctx.strategy, ErrorStrategy::Continue) {
        evaluate_type_error_threshold(ctx)?;
    }
    Ok(())
}

/// Consume all source-channel shapes through one accounting seam. Ordered
/// payloads prove their population was applied; direct unordered attempts are
/// counted one at a time through the same counters.
///
/// `item` is what the receive returned: `None` when the channel disconnected.
/// Every walk path that reads a Source's channel comes through here, so the
/// end of a Source's input is established in one place: only the reader's
/// [`Ended`](crate::executor::source_stream::SourceStreamEvent::Ended) ends
/// it. A reader's failure becomes the walk's error at the point in the
/// Source's data where the reader stopped, before any step finishes on the
/// rows that came before it. A read the run's cancellation cut off becomes
/// the walk's graceful interruption at that same point, so no step finishes
/// on its rows either. A channel that disconnects without a terminal event
/// means the reader's thread stopped without reporting how its read ended,
/// and is a failure too.
pub(crate) fn consume_source_event(
    ctx: &mut ExecutorContext<'_>,
    expected_source: &Arc<str>,
    item: Option<crate::executor::source_stream::SourceStreamEvent>,
) -> Result<ConsumedSourceEvent, PipelineError> {
    let consumed = take_source_event(ctx, expected_source, item);
    if let Err(error) = &consumed {
        crate::executor::step_observer::source_failed(ctx, expected_source, error);
    }
    consumed
}

fn take_source_event(
    ctx: &mut ExecutorContext<'_>,
    expected_source: &Arc<str>,
    item: Option<crate::executor::source_stream::SourceStreamEvent>,
) -> Result<ConsumedSourceEvent, PipelineError> {
    let Some(event) = item else {
        return Err(PipelineError::Internal {
            op: "source-read",
            node: expected_source.to_string(),
            detail: "the Source's reader stopped before it reached the end of its input \
                     without reporting why"
                .to_string(),
        });
    };
    match event {
        crate::executor::source_stream::SourceStreamEvent::Ended => Ok(ConsumedSourceEvent::Ended),
        crate::executor::source_stream::SourceStreamEvent::Run(_) => Err(PipelineError::Internal {
            op: "source-read",
            node: expected_source.to_string(),
            detail: "a run of records reached the walk before it was unpacked".to_string(),
        }),
        crate::executor::source_stream::SourceStreamEvent::Interrupted => {
            ctx.interrupted = true;
            Err(PipelineError::Interrupted)
        }
        crate::executor::source_stream::SourceStreamEvent::Abandoned => {
            if !ctx.failure_stop.is_stopped() {
                return Err(PipelineError::Internal {
                    op: "source-read",
                    node: expected_source.to_string(),
                    detail: "the Source's reader abandoned its stream without a downstream failure"
                        .to_string(),
                });
            }
            Ok(ConsumedSourceEvent::Abandoned)
        }
        crate::executor::source_stream::SourceStreamEvent::Failed(failure) => {
            Err(failure.take().unwrap_or_else(|| PipelineError::Internal {
                op: "source-read",
                node: expected_source.to_string(),
                detail: "the Source's reader failure was already reported".to_string(),
            }))
        }
        crate::executor::source_stream::SourceStreamEvent::Population(delta) => {
            apply_source_attempt_population(ctx, expected_source, delta)?;
            Ok(ConsumedSourceEvent::Population)
        }
        crate::executor::source_stream::SourceStreamEvent::Punctuation(punctuation) => {
            Ok(ConsumedSourceEvent::Punctuation(punctuation))
        }
        crate::executor::source_stream::SourceStreamEvent::Attempt {
            event,
            population,
            queued,
        } => {
            // The attempt has left the Source's channel: its queue charge
            // ends here, before the record goes downstream, and whatever
            // keeps the record charges it under its own rule.
            drop(queued);
            let source_row = event.source_row();
            if let Some(population) = population {
                if source_row.source() != population.source {
                    return Err(PipelineError::Internal {
                        op: "source-attempt-population",
                        node: expected_source.to_string(),
                        detail: format!(
                            "attempt identity {:?} does not belong to population source {:?}",
                            source_row.source(),
                            population.source
                        ),
                    });
                }
                if !ctx.applied_attempt_populations.contains(&population) {
                    return Err(PipelineError::Internal {
                        op: "source-attempt-population",
                        node: expected_source.to_string(),
                        detail: format!(
                            "attempt {:?} arrived before population {:?}",
                            source_row, population
                        ),
                    });
                }
            }
            match event {
                crate::executor::source_stream::SourceAttemptEvent::Record(record, row_id) => {
                    if population.is_none() {
                        record_source_success(ctx, expected_source);
                    }
                    Ok(ConsumedSourceEvent::Record(record, row_id))
                }
                crate::executor::source_stream::SourceAttemptEvent::Rejection(event) => {
                    let event = *event;
                    if event.source_name.as_ref() != expected_source.as_ref() {
                        return Err(PipelineError::Internal {
                            op: "source-attempt-population",
                            node: expected_source.to_string(),
                            detail: format!(
                                "rejected attempt for source {} reached consumer {}",
                                event.source_name.quoted_name(),
                                expected_source.quoted_name()
                            ),
                        });
                    }
                    if population.is_none() {
                        record_source_rejection_population(ctx, &event);
                    }
                    route_source_rejection(ctx, event)?;
                    Ok(ConsumedSourceEvent::Rejected)
                }
            }
        }
    }
}

/// Evaluate `rejected / attempted` after the event has entered the population.
/// Equality is admitted: the circuit breaker trips only when the observed
/// fraction is strictly greater than the authored threshold.
pub(crate) fn evaluate_type_error_threshold(
    ctx: &ExecutorContext<'_>,
) -> Result<(), PipelineError> {
    let Some(limit) = ctx.config.error_handling.type_error_threshold else {
        return Ok(());
    };
    let population = ctx.type_error_population;
    if population.attempted == 0 {
        return Ok(());
    }
    let observed = population.rejected as f64 / population.attempted as f64;
    if observed > limit {
        return Err(PipelineError::TypeErrorThresholdExceeded {
            observed_rate: observed,
            max_rate: limit,
            observed_count: population.rejected,
            total_count: population.attempted,
        });
    }
    Ok(())
}

/// Exhaustive source-rejection disposition. The failing row never leaves this
/// function as a downstream record: fail-fast returns immediately; continuing
/// strategies require an explicit DLQ and preserve the complete original row.
fn route_source_rejection(
    ctx: &mut ExecutorContext<'_>,
    event: crate::executor::dlq::SourceRejectionEvent,
) -> Result<(), PipelineError> {
    let diagnostic = event.diagnostic_message().to_string();
    tracing::error!(target: "clinker::source_rejection", "{diagnostic}");
    match ctx.strategy {
        ErrorStrategy::FailFast => Err(PipelineError::Format(
            clinker_format::FormatError::InvalidRecord {
                row: event.row,
                message: diagnostic,
            },
        )),
        ErrorStrategy::Continue => {
            if ctx.config.error_handling.dlq.is_none() {
                return Err(PipelineError::Config(
                    clinker_plan::config::ConfigError::Validation(format!(
                        "source rejection requires `error_handling.dlq` under strategy {:?}: {diagnostic}",
                        ctx.strategy,
                    )),
                ));
            }
            let document_marked =
                crate::executor::document_dlq::record_source_rejection_to_document_buffer_if_doc_dlq(
                    ctx,
                    &event,
                    diagnostic.clone(),
                )?;
            if !document_marked {
                let entry = DlqEntry {
                    source_row: event.source_row,
                    category: event.category(),
                    error_message: diagnostic,
                    original_record: event.original_record,
                    stage: Some(DlqEntry::stage_source()),
                    route: None,
                    trigger: true,
                    source_name: event.source_name,
                    triggering_field: Some(Arc::from(event.triggering_field)),
                    triggering_value: Some(event.triggering_value),
                    failed_at: event.failed_at,
                };
                push_dlq(ctx, entry)?;
            }
            evaluate_type_error_threshold(ctx)
        }
    }
}

/// Advance `rollback_cursors[source_name]` to `row_num` when the
/// argument exceeds the stored value. Called at every clean exit from
/// a forward operator: Transform / Route success branches, and the
/// per-record `add_record` Ok path on Aggregate ingest (the absorbing
/// step that hands a source row off to the accumulator's lineage —
/// the post-finalize emit operates on aggregator-synthetic identity
/// and has no per-record source row to advance against). Monotonic
/// per source — the cursor never moves backward through this entry
/// point. A backward write happens only when a Combine output-row
/// failure consumes a `combine_input_snapshots` entry and restores
/// each contributing source's cursor; that path applies under the
/// recoverable-DLQ arm and is bypassed by setup-time
/// `PipelineError::Internal { op: "combine" }` invariant violations,
/// which still fail-fast.
///
/// `row_num` is the engine-stamped source-row identity attached to each
/// record as it leaves the Source ingest thread's `SourceIngestChannel`
/// and threaded through every `(record, row_num)` tuple in the
/// dispatch path. It is the same value the relaxed-CK retract
/// orchestrator passes to
/// [`crate::aggregation::HashAggregator::retract_row`], so a cursor
/// stored here is directly comparable against `retract_row`
/// arguments at rewind time.
pub(crate) fn advance_cursor(
    ctx: &mut ExecutorContext<'_>,
    source_name: &Arc<str>,
    row_num: crate::executor::stream_event::SourceRowId,
) {
    let slot = ctx
        .rollback_cursors
        .entry(Arc::clone(source_name))
        .or_insert(0);
    if row_num.ordinal() > *slot {
        *slot = row_num.ordinal();
    }
}

/// Cursor advances a hop's thread observed and cannot apply itself, because
/// it has no `ExecutorContext`. A cursor only moves forward, so one furthest row
/// per Source says the same as every row would, and this stays as small as
/// the number of Sources whatever the input size.
#[derive(Default)]
pub(crate) struct CursorAdvances(Vec<(Arc<str>, crate::executor::stream_event::SourceRowId)>);

impl CursorAdvances {
    pub(crate) fn note(
        &mut self,
        source_name: &Arc<str>,
        row_num: crate::executor::stream_event::SourceRowId,
    ) {
        match self
            .0
            .iter_mut()
            .find(|(name, _)| Arc::ptr_eq(name, source_name) || name == source_name)
        {
            Some((_, furthest)) if furthest.ordinal() < row_num.ordinal() => *furthest = row_num,
            Some(_) => {}
            None => self.0.push((Arc::clone(source_name), row_num)),
        }
    }

    /// The Sources seen so far, in first-seen order.
    pub(crate) fn sources(&self) -> impl Iterator<Item = &Arc<str>> {
        self.0.iter().map(|(source_name, _)| source_name)
    }

    /// Apply the advances on the walk, once the hop's thread has joined.
    pub(crate) fn replay(self, ctx: &mut ExecutorContext<'_>) {
        for (source_name, row_num) in self.0 {
            advance_cursor(ctx, &source_name, row_num);
        }
    }
}

/// Resolve the configured DLQ rate ceiling for `source` and return an
/// E316 (per-source) or E315 (pipeline-wide) error when the cumulative
/// fraction exceeds it. Per-source thresholds win against pipeline-wide
/// when set. Both branches honor `min_records` to avoid 1/1 = 100%
/// false positives on the very first failure.
fn check_dlq_rate(accounts: &DlqAccounts<'_>, source: &Arc<str>) -> Result<(), PipelineError> {
    let Some(dlq) = accounts.config else {
        return Ok(());
    };
    let pipeline_min = dlq
        .min_records
        .unwrap_or(clinker_plan::config::DEFAULT_DLQ_MIN_RECORDS);

    if let Some(per) = dlq.per_source.get(source.as_ref())
        && let Some(max) = per.max_rate
    {
        let total = accounts.total_per_source.get(source).copied().unwrap_or(0);
        let observed = accounts.dlq_per_source.get(source).copied().unwrap_or(0);
        let min = per.min_records.unwrap_or(pipeline_min);
        if total >= min && total > 0 {
            let rate = observed as f64 / total as f64;
            if rate >= max {
                return Err(PipelineError::DlqRateExceeded {
                    source: Some(Arc::clone(source)),
                    observed_rate: rate,
                    max_rate: max,
                    observed_count: observed,
                    total_count: total,
                });
            }
        }
    }

    if let Some(max) = dlq.max_rate {
        let total: u64 = accounts.total_per_source.values().sum();
        let observed = accounts.counters.dlq_count;
        if total >= pipeline_min && total > 0 {
            let rate = observed as f64 / total as f64;
            if rate >= max {
                return Err(PipelineError::DlqRateExceeded {
                    source: None,
                    observed_rate: rate,
                    max_rate: max,
                    observed_count: observed,
                    total_count: total,
                });
            }
        }
    }

    Ok(())
}

fn value_to_correlation_key(v: &Value, idx: usize) -> GroupByKey {
    use clinker_record::value_to_group_key;
    if let Value::String(s) = v
        && s.is_empty()
    {
        return GroupByKey::Null;
    }
    if v.is_null() {
        return GroupByKey::Null;
    }
    value_to_group_key(v, "__correlation_key", idx as u64)
        .ok()
        .flatten()
        .unwrap_or(GroupByKey::Null)
}

/// True if every component of the key is null.
fn key_is_null(key: &[GroupByKey]) -> bool {
    key.iter().all(|k| matches!(k, GroupByKey::Null))
}

/// Build the buffer key for a record by reading every correlation-
/// lattice engine-stamped column. Two kinds of engine-stamped column
/// participate in the correlation lattice:
///
/// - `$ck.<field>` source-CK shadow columns. The shadow column carries
///   the user-declared field's value at Source ingest, so a downstream
///   Transform that rewrites the user-visible field cannot change a
///   row's group identity.
/// - `$ck.aggregate.<aggregate_name>` synthetic columns from relaxed
///   aggregates, carrying the aggregator's group index.
///
/// The `$widened` `auto_widen` sidecar absorber is engine-stamped but
/// **not** a lattice column — its `Value::Map` payload is a
/// per-record passthrough of unmapped fields, not a correlation
/// identity. Including it would split records of the same correlation
/// group into separate buffer cells (each record's distinct map
/// payload becomes a distinct key), defeating the source-CK invariant
/// that a downstream rewrite of the user-declared field cannot move
/// rows between buffer cells. The match arm below filters
/// `WidenedSidecar` out of the lattice walk.
///
/// When every component of the key is null — either because the
/// record carries no correlation-lattice columns (e.g. an Aggregate
/// output that did not propagate `$ck.*` because the user did not
/// list it in `group_by`) or because every snapshot value is itself
/// Null — a source-scoped row disambiguator lands the record in its own
/// buffer cell, preserving per-record null-rejection semantics
/// without forcing the Output arm onto a separate non-buffered writer
/// path.
pub(crate) fn buffer_key_for_record(
    record: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
) -> Vec<GroupByKey> {
    use clinker_record::FieldMetadata;
    let schema = record.schema();
    let mut key: Vec<GroupByKey> = Vec::new();
    for i in 0..schema.column_count() {
        match schema.field_metadata(i) {
            Some(FieldMetadata::SourceCorrelation { .. })
            | Some(FieldMetadata::AggregateGroupIndex { .. }) => {
                let idx = key.len();
                key.push(value_to_correlation_key(&record.values()[i], idx));
            }
            Some(FieldMetadata::WidenedSidecar)
            | Some(FieldMetadata::SourceFile)
            | Some(FieldMetadata::SourceName)
            | Some(FieldMetadata::SourceEventTime)
            | Some(FieldMetadata::ReshapeAudit)
            | None => {}
        }
    }
    if key.is_empty() || key_is_null(&key) {
        key.push(GroupByKey::Int(row_num.source().index() as i64));
        key.push(GroupByKey::Int(row_num.ordinal() as i64));
    }
    key
}

/// Dispatch a Transform CXL evaluation failure through the shared
/// error path used by every Transform call site.
///
/// Both the fused and buffered Transform arms route eval errors through
/// the same three-way decision: under [`ErrorStrategy::FailFast`] the
/// error propagates immediately; with correlation buffering active the
/// row is parked under its group cell so the group's success/failure
/// stays atomic; otherwise the row is pushed to the run-scoped DLQ with
/// the offending field/value attached. Folding the duplicated arm body
/// here keeps the three-way precedence honored in one place — any
/// future change to how Transform eval errors are routed lands here
/// rather than having to be mirrored across arms.
pub(crate) fn dispatch_transform_eval_error(
    ctx: &mut ExecutorContext<'_>,
    record: Record,
    row_num: crate::executor::stream_event::SourceRowId,
    transform_name: String,
    eval_err: cxl::eval::EvalError,
) -> Result<(), PipelineError> {
    if ctx.strategy == ErrorStrategy::FailFast {
        return Err(eval_err.into());
    }
    // emit_each fan-out overflow is its own DLQ category so users can
    // distinguish "I asked for too much fan-out" from "a coercion
    // failed". Every other eval-path failure stays under
    // TypeCoercionFailure, matching the pre-existing classification.
    let category = match &eval_err.kind {
        cxl::eval::EvalErrorKind::ExpansionLimitExceeded { .. } => {
            clinker_core_types::dlq::DlqErrorCategory::ExpansionLimitExceeded
        }
        _ => clinker_core_types::dlq::DlqErrorCategory::TypeCoercionFailure,
    };
    let failure = crate::executor::held_failure::HeldFailure::new(
        row_num,
        record,
        category,
        eval_err.to_string(),
        Some(DlqEntry::stage_transform(
            &ctx.qualified_node_name(&transform_name),
        )),
        None,
        eval_err.triggering_field.clone(),
        eval_err.triggering_value(),
        DlqFailureStamp::now(),
    );
    let Some(failure) = crate::executor::held_failure::hold_failure_if_grouped(ctx, failure) else {
        return Ok(());
    };
    // Under `dlq_granularity: document`, a failure here condemns the whole
    // document: mark it failed (capturing this record as the root cause)
    // instead of dead-lettering only the failing record. The Output arm
    // emits the trigger + collateral entries at the document's close.
    let marked = crate::executor::document_dlq::record_error_to_document_buffer_if_doc_dlq(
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
        &transform_name,
    )?;
    if marked {
        return Ok(());
    }
    crate::executor::held_failure::write_failure(ctx, failure)
}

/// Record a sink write/flush failure in `output_errors` instead of
/// short-circuiting, so sibling writers in the same Output still get
/// their chance to flush or report (the DataFusion collection-pattern,
/// PR #14439). The single conversion point for every writer error path —
/// both the single-writer arms (which push into `ctx.output_errors`) and
/// `emit_fan_out` (which threads its own `output_errors` vec) — so a
/// future change to how write errors are attributed lands here once.
pub(crate) fn push_write_error(
    output_errors: &mut Vec<PipelineError>,
    e: impl Into<PipelineError>,
) {
    output_errors.push(e.into());
}

/// Build the DLQ entry for a CSV `join_values` `on_conflict: error` collision —
/// a value being joined into one delimited cell that itself contains the
/// delimiter. Returns `None` for any other write error, which stays fatal (an
/// `Io`/`Csv` failure aborts the run the way it always has).
///
/// The entry names the offending column via `triggering_field` and the value
/// via `triggering_value`, and stamps `stage: output:<name>` — the first DLQ
/// category to originate at the sink-write stage. The buffered Sink arm pushes
/// it through a [`DlqFunnel`] borrowed beside the writer helpers' other `ctx`
/// fields, at the record that collided; the streaming Sink thread hands it
/// back to the walk, which pushes it through [`push_dlq`] at the join. Either
/// way the DLQ rate ceiling (E315/E316) is enforced.
pub(crate) fn sink_collision_dlq_entry(
    record: &Record,
    projected: &Record,
    row_num: crate::executor::stream_event::SourceRowId,
    output_name: &str,
    err: &clinker_format::error::FormatError,
) -> Option<DlqEntry> {
    let (column, value) = match err {
        clinker_format::FormatError::MultiValueDelimiterCollision { column, value, .. } => {
            (column.as_str(), Value::String(value.clone().into()))
        }
        clinker_format::FormatError::OutputEncoding {
            field,
            element: Some(element),
            kind: clinker_format::error::OutputEncodingKind::JoinCollision,
            ..
        } => {
            let column = projected
                .schema()
                .columns()
                .get(field.checked_sub(1)?)?
                .as_ref();
            let Value::Array(values) = projected.get(column)? else {
                return None;
            };
            let value = values.get(element.get() - 1)?;
            // Full evidence belongs to the existing DLQ record owner, not the
            // writer diagnostic. Reuse the codec's exact scalar representation.
            let value = clinker_format::csv::writer::scalar_text(value, *field, |text| {
                Ok(Value::String(text.into()))
            })
            .ok()?;
            (column, value)
        }
        _ => return None,
    };
    Some(DlqEntry {
        source_row: row_num,
        category: clinker_core_types::dlq::DlqErrorCategory::MultiValueJoinCollision,
        error_message: err.to_string(),
        original_record: record.clone(),
        stage: Some(DlqEntry::stage_output(output_name)),
        route: None,
        trigger: true,
        source_name: source_name_arc_of(record),
        triggering_field: Some(Arc::from(column)),
        triggering_value: Some(value),
        failed_at: DlqFailureStamp::now(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor::stream_event::SourceRowId;
    use clinker_plan::plan::PlanNodeId;

    #[test]
    fn cursor_advances_hold_one_furthest_row_per_source() {
        let mut advances = CursorAdvances::default();
        // Each record carries its own copy of its Source's name.
        for (source, ordinal) in [("a", 1), ("b", 7), ("a", 9), ("a", 4), ("b", 8)] {
            let row = SourceRowId::new(PlanNodeId::new(1), ordinal);
            advances.note(&Arc::from(source), row);
        }
        let held: Vec<_> = advances
            .0
            .iter()
            .map(|(source, row)| (source.to_string(), row.ordinal()))
            .collect();
        assert_eq!(held, [("a".to_string(), 9), ("b".to_string(), 8)]);
        assert_eq!(advances.sources().count(), 2);
    }
}
