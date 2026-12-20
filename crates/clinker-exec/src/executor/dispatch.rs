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

use clinker_core_types::QuoteName;
use clinker_record::owned_storage::SharedStorage;
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::sync::{Arc, LazyLock};
#[cfg(feature = "test-utils")]
use std::sync::{Mutex, OnceLock};

use clinker_record::{FieldMetadata, GroupByKey, PipelineCounters, Record, SchemaBuilder, Value};
use cxl::eval::{EvalContext, ProgramEvaluator, SkipReason, StableEvalContext};
use petgraph::Direction;
use petgraph::graph::NodeIndex;

use clinker_plan::config::{ErrorStrategy, PipelineConfig, SinkConfig};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::EntityRef;

use crate::log_dispatch::{LogDispatcher, TransformSignalContext};

/// Re-export of the correlation-buffer commit entry point, relocated to
/// [`crate::executor::correlation_dispatch`]. The commit subtree reaches it
/// through this module path, so the re-export preserves that surface.
pub(crate) use crate::executor::correlation_dispatch::commit_correlation_buffers;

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

/// Read the per-record source-file `Arc<str>` from the record's
/// [`FieldMetadata::SourceFile`] engine-stamped column, materializing
/// a fresh `Arc<str>` per call. Falls back to a clone of
/// [`MERGED_SOURCE_FILE`] when the stamp is absent. The Arc
/// construction is O(N) on the path length per call; per-record
/// dispatch sites accept this as a localized cost in exchange for
/// post-merge correctness — records flowing past a Merge still resolve
/// to their actual origin file rather than a primary-only fallback.
pub(crate) fn source_file_arc_of(record: &Record) -> Arc<str> {
    match source_file_path_of(record) {
        Some(s) => Arc::from(s),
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

/// Read the per-record Source-node `Arc<str>` from the record's
/// [`FieldMetadata::SourceName`] engine-stamped column, materializing
/// a fresh `Arc<str>` per call. Falls back to a clone of
/// [`MERGED_SOURCE_NAME`] when the stamp is absent. Same trade-off as
/// [`source_file_arc_of`]: localized O(N) per-record Arc construction
/// in exchange for post-merge correctness — peer Sources with shared
/// column shape still resolve to their originating Source by name.
pub(crate) fn source_name_arc_of(record: &Record) -> Arc<str> {
    match source_name_of(record) {
        Some(s) => Arc::from(s),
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
fn advance_source_population(ctx: &mut ExecutorContext<'_>, source: &Arc<str>, delta: u64) {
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
        crate::executor::source_stream::SourceStreamEvent::Interrupted => {
            ctx.interrupted = true;
            Err(PipelineError::Interrupted)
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
        Some(DlqEntry::stage_transform(&transform_name)),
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

use crate::executor::node_buffer::{NodeBuffer, TransientNodeBufferReservation};
use crate::executor::schema_check::check_input_schema;
use crate::executor::{DlqEntry, DlqFailureStamp, evaluate_single_transform, stage_metrics};
use clinker_plan::plan::composition_body::CompositionBodies;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode};
use clinker_record::Schema;

/// Key for a `node_buffers` slot.
///
/// A single-output producer keys its slot by node index alone; the
/// `From<NodeIndex>` conversion yields `producer_port: None`, so every
/// single-output insert/get/drain stays byte-identical to the pre-port model.
/// A multi-output producer (a [`PlanNode::Route`] branch or a
/// [`PlanNode::Cull`] `main` / `removed_to` port) writes each port to its own
/// `(node, Some(port))` slot, and a predecessor-slot consumer (Merge / Combine)
/// drains the slot named by its incoming edge's
/// [`producer_port`](clinker_plan::plan::execution::PlanEdge::producer_port).
/// Keying a scope's buffers and their consumer registrations by the same type
/// keeps the arbitrator's consumer registry aligned with the live slot map.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct NodeBufferKey {
    pub(crate) node: NodeIndex,
    pub(crate) producer_port: Option<Box<str>>,
}

impl NodeBufferKey {
    /// Slot for `node` on producer output `port`; `None` is the single unnamed
    /// output (identical to `NodeBufferKey::from(node)`).
    pub(crate) fn with_port(node: NodeIndex, port: Option<&str>) -> Self {
        Self {
            node,
            producer_port: port.map(Box::from),
        }
    }
}

impl From<NodeIndex> for NodeBufferKey {
    fn from(node: NodeIndex) -> Self {
        Self {
            node,
            producer_port: None,
        }
    }
}

/// Remaining materialized readers for each published node-buffer slot.
///
/// Counts are declared when the producer publishes the slot, rather than
/// inferred when a consumer happens to run. That makes the last-reader choice
/// independent of the memory-arbitrated dispatch order and keeps each output
/// port's ownership separate.
#[derive(Default)]
pub(crate) struct NodeBufferReaderLedger {
    remaining: HashMap<NodeBufferKey, usize>,
}

impl NodeBufferReaderLedger {
    pub(crate) fn publish(
        &mut self,
        key: NodeBufferKey,
        readers: usize,
        producer_name: &str,
    ) -> Result<(), PipelineError> {
        if readers == 0 {
            return Err(PipelineError::Internal {
                op: "executor",
                node: producer_name.to_string(),
                detail: format!("node-buffer slot {key:?} was published with zero readers"),
            });
        }
        match self.remaining.entry(key.clone()) {
            std::collections::hash_map::Entry::Vacant(entry) => {
                entry.insert(readers);
            }
            std::collections::hash_map::Entry::Occupied(_) => {
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: producer_name.to_string(),
                    detail: format!(
                        "node-buffer slot {key:?} was published while an earlier reader count was still live"
                    ),
                });
            }
        }
        Ok(())
    }

    /// How many readers the slot at `key` still expects.
    #[cfg(test)]
    pub(crate) fn remaining(&self, key: &NodeBufferKey) -> Option<usize> {
        self.remaining.get(key).copied()
    }

    fn remaining_for_slot(
        &self,
        key: &NodeBufferKey,
        slot_exists: bool,
        registration_exists: bool,
        consumer_name: &str,
    ) -> Result<Option<usize>, PipelineError> {
        let remaining = self.remaining.get(key).copied();
        match (remaining, slot_exists, registration_exists) {
            (None, false, false) => Ok(None),
            (None, _, _) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "slot or memory registration exists without a remaining-reader count",
            )),
            (Some(0), _, _) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "zero remaining readers were retained",
            )),
            (Some(_), false, _) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "positive remaining-reader count exists without its slot",
            )),
            (Some(_), true, false) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "published slot exists without its memory registration",
            )),
            (Some(remaining), true, true) => Ok(Some(remaining)),
        }
    }

    fn complete_clone(
        &mut self,
        key: &NodeBufferKey,
        consumer_name: &str,
    ) -> Result<(), PipelineError> {
        let Some(remaining) = self.remaining.get_mut(key) else {
            return Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "reader count disappeared before clone completion",
            ));
        };
        if *remaining <= 1 {
            return Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "clone completion did not have more than one remaining reader",
            ));
        }
        *remaining -= 1;
        Ok(())
    }

    fn complete_last(
        &mut self,
        key: &NodeBufferKey,
        consumer_name: &str,
    ) -> Result<(), PipelineError> {
        match self.remaining.get(key).copied() {
            Some(1) => {
                self.remaining.remove(key);
                Ok(())
            }
            Some(remaining) => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                &format!("last-reader completion still had {remaining} readers"),
            )),
            None => Err(node_buffer_reader_mismatch_error(
                consumer_name,
                key,
                "reader count disappeared before last-reader completion",
            )),
        }
    }

    fn discard(&mut self, key: &NodeBufferKey) {
        self.remaining.remove(key);
    }

    fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }
}

/// Mutable per-walk and borrowed plan-time state passed to
/// [`dispatch_plan_node`].
///
/// Borrowed (immutable for the entire walk):
/// * `config`      — the YAML pipeline config (e.g. error strategy).
/// * `composition_bodies` — the bound composition bodies the dispatcher
///   re-enters; the only compile-artifact slice the runtime walk needs.
/// * `current_dag` — the DAG being walked. Composition body recursion will
///   later swap this in place to re-enter the dispatcher on a body's
///   mini-DAG without duplicating arm logic.
/// * `sink_configs` / `primary_output` — output sinks and the
///   declaration-order primary used as the fallback projection target.
/// * `stable` / `source_batch_arc` / `strategy` — pipeline-stable scalars
///   reused at every per-record dispatch site.
///
/// Owned (mutated across the walk):
/// * `walk_reclaim` — the walk reclaim set, owning the node-buffer slots:
///   `(Record, row_num)` queues threaded between arms.
/// * `source_records` — per-source live crossbeam `Receiver`s keyed by
///   Source node name. The Source dispatch arm drains its receiver
///   via `recv`; the paired sender lives on a `std::thread` ingest
///   worker that drives the format reader and pushes through a
///   `SourceIngestChannel`. The `$source.file` per-record stamp travels
///   on each record's engine-stamped column.
/// * `writers` — output writer registry consumed lazily as Output arms fire.
/// * `counters` / `dlq` — pipeline-wide accounting and the walk's
///   dead-letter output.
/// * `output_errors` — collected sink failures so siblings still attempt
///   their writes (DataFusion collection-pattern PR #14439).
/// * `ok_source_rows` — distinct source rows that have reached at least
///   one Output, backing the dual-counter `counters.ok_count` semantic.
/// * `records_emitted` — drives stage-metric reporting at end of walk.
/// * Cumulative timers (`transform_timer`, `route_timer`,
///   `projection_timer`, `write_timer`) — accumulated under match-arm
///   guards.
/// * `collector` — stage-metrics collector receiving per-arm timing.
pub(crate) struct ExecutorContext<'a> {
    /// Shared run authority; cloning it never starts another memory budget.
    pub(crate) writer_resources: clinker_format::preparation::WriterResources,
    /// Allocation admission borrows the run weakly, independently of writer staging.
    pub(crate) allocation_resources: clinker_record::owned_storage::AllocationResources,
    /// Builds the allocation view each activated body Source reads through,
    /// charged in that Source's name.
    pub(crate) allocation_attribution: crate::executor::preparation::AllocationAttribution,
    // Borrowed plan-time state.
    pub(crate) config: &'a PipelineConfig,
    /// Bound composition bodies the dispatcher re-enters at runtime. The
    /// runtime-retained slice of the former compile artifacts; resolved
    /// by `CompositionBodyId` via `composition_bodies.get(&id)`.
    pub(crate) composition_bodies: &'a CompositionBodies,
    pub(crate) sink_configs: &'a [SinkConfig],
    pub(crate) primary_output: &'a SinkConfig,
    pub(crate) stable: &'a StableEvalContext,
    /// Run-scoped non-blocking telemetry handle. Cloned only when enabled;
    /// `None` keeps dispatch on the zero-work signal path.
    pub(crate) telemetry_producer: Option<crate::telemetry::TelemetryProducer>,
    /// Counter shared by every physical writer opened for the Sink currently
    /// executing on the dispatcher thread. It is installed only for that
    /// Sink's work-unit scope and cleared before the next node dispatch.
    pub(crate) sink_byte_counter: Option<clinker_format::SharedByteCounter>,
    /// Backing storage for `$source.batch` — per-pipeline-run UUID v7
    /// (per-source attribution is sub-issue #54). Distinct from
    /// `pipeline.batch_id`.
    pub(crate) source_batch_arc: &'a Arc<str>,
    /// Per-source finalized record count, keyed by Source node name.
    /// `Some(n)` once the Source's reader has ended its stream — i.e. it
    /// read its whole input and we know the total. `None` while the source
    /// is still streaming.
    ///
    /// The `$source.count` evaluator reads this through
    /// [`Self::source_count_for`], which resolves the right per-source
    /// slot from a record's engine-stamped `$source.name`. Mid-stream
    /// reads resolve to `Value::Null` (defer-emit semantics — see
    /// `EvalContext.source_count` docs); finalized reads (terminal
    /// aggregate emits, commit-time deferred dispatch, post-recompute
    /// paths) resolve to the per-source total.
    pub(crate) source_count_per_source: HashMap<Arc<str>, Option<u64>>,
    /// Backing storage for `$source.ingestion_timestamp` — wall-clock
    /// time when the pipeline run began.
    pub(crate) source_ingestion_timestamp: chrono::NaiveDateTime,
    pub(crate) strategy: ErrorStrategy,
    /// One resolved policy shared with Source readers and the final report.
    pub(crate) run_policy: crate::executor::RunPolicy,

    // Owned mutable per-walk state.
    /// The walk's reclaimable state, shared with the walk frame the run
    /// installs on this thread, so a reclaim started from any governed
    /// allocation on the walk reaches it without `&mut` access to this
    /// context. It owns each open scope's node-buffer slots: the
    /// `(Record, row_num)` queues threaded between arms, each slot's
    /// `NodeBufferConsumer` registration (the id unregistered after the
    /// slot's final reader, and the handle partial discharges drive), and the
    /// producer-declared remaining readers. A composition body pushes its
    /// own slots as a frame above its caller's so equal local `NodeIndex`
    /// values never collide across scopes; arms see only the top frame.
    /// Borrowed in short scopes only, never across a governed
    /// allocation, a `reserve`, a channel wait or a call into another
    /// dispatch arm.
    pub(crate) walk_reclaim:
        std::rc::Rc<std::cell::RefCell<crate::pipeline::memory::walk::WalkReclaimSet>>,
    /// Immutable reader cardinality for each producer-owned slot in the
    /// current DAG scope. Built once in one edge pass, then consulted in O(1)
    /// at publication so wide multi-port fan-out does not rescan the graph per
    /// port. Body scopes replace it alongside the mutable slot ledger.
    pub(crate) planned_node_buffer_readers: PlannedNodeBufferReaders,
    /// Per-slot consumer registration for window-runtime arenas.
    /// `finalize_node_rooted_windows` registers an `ArenaConsumer` with
    /// the pipeline-scoped arbitrator after each arena builds and stores
    /// the returned `ConsumerId` plus a clone of the seeded
    /// `Arc<ConsumerHandle>`. Keyed by the window-runtime slot index —
    /// the same `idx` `WindowRuntimeRegistry::install` uses — so a re-
    /// build at the same slot replaces exactly one entry. Body-scope
    /// swaps replace this map alongside `window_runtime` body overlays
    /// so a body walk's slot-0 arena does not clobber the parent's
    /// slot-0 registration. Without this, window arenas contribute zero
    /// to `sum_consumer_usage`, so `Priority` / `LargestFirst` cannot
    /// see them and the RSS-vs-charged disagreement warning false-trips
    /// when a large arena is the only sizable in-memory state.
    pub(crate) window_arena_consumer_ids: HashMap<
        usize,
        (
            crate::pipeline::memory::ConsumerId,
            std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// Per-source live ingest channels keyed by Source node name. Each
    /// declared Source has one `std::thread` pushing records through a
    /// `SourceIngestChannel`; this map holds the paired `Receiver` the
    /// dispatch loop's Source arm drains via `recv`. Replaces the
    /// pre-drained `Vec<(Record, crate::executor::stream_event::SourceRowId)>` carrier: producers run
    /// concurrently with consumption, bounded by channel capacity so
    /// back-pressure flows end-to-end. A missing entry at the Source arm
    /// surfaces as a defense-in-depth Internal error.
    pub(crate) source_records: HashMap<
        String,
        crossbeam_channel::Receiver<crate::executor::source_stream::SourceStreamEvent>,
    >,
    /// Arbitrator registration for each declared Source's ingest-channel
    /// consumer, keyed by Source node name in lockstep with
    /// [`Self::source_records`]. Ownership follows the receiver: the arm
    /// that removes a source's receiver (the Source arm, a fused
    /// `Merge.interleave`, or a fused Transform) also releases this entry
    /// via [`Self::release_source_consumer`] when the stream ends,
    /// zeroing the mirrored queue charge and unregistering the wrapper so
    /// the drained channel stops counting toward `sum_consumer_usage`.
    /// Body-scope walks save/restore this map with `source_records`, install
    /// registrations for activated body Sources, and sweep every residual
    /// entry before joining that scope's ingest workers. Entries still present
    /// after the top-level walk (error unwind, interrupt before dispatch) are
    /// swept at top-scope teardown.
    pub(crate) source_consumers: HashMap<
        String,
        (
            crate::pipeline::memory::ConsumerId,
            std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// Sealed run-local capability owner for composition-body Sources.
    ///
    /// `None` is retained only by crate-internal legacy test seams that do not
    /// execute external body Sources. Production compiled-plan entry points
    /// install the matching controller before any source work begins.
    pub(crate) source_activation:
        Option<crate::executor::source_activation::SourceActivationController>,
    /// Top-level Source-node names whose receivers have been moved out of
    /// `source_records` by a downstream Merge.interleave or Transform fusion.
    /// The Source dispatch arm returns cleanly without consuming when its name
    /// is present and no seeded own slot exists — a composition body may use
    /// the same bare name for an input-port Source, and that body-local seed
    /// takes precedence without touching the top-level fused receiver. Empty
    /// for pipelines whose Merge predecessors are not all exclusively owned
    /// Sources, or whose Merge mode is concat (concat keeps today's
    /// declaration-order drain through the Source arms).
    pub(crate) fused_sources: HashSet<String>,

    /// Transforms whose sole upstream is a `PlanNode::Source` and that
    /// have taken ownership of the Source's crossbeam `Receiver` out of
    /// [`Self::source_records`].
    /// The Transform arm drives `recv` per record and runs CXL
    /// evaluation inline; the upstream Source's dispatch arm short-
    /// circuits via [`Self::fused_sources`] (the same set membership
    /// the Merge.interleave fusion relies on). Populated at executor
    /// entry by the same pre-pass that fills `fused_sources`. See
    /// https://github.com/rustpunk/clinker/issues/74 for the
    /// eligibility predicate and the windowed-Transform fallback.
    pub(crate) fused_transforms: HashSet<NodeIndex>,
    /// Pipeline-wide `$record.<key>` default seed: declared
    /// `declares: scope: record` defaults plus channel
    /// `record_vars:` overrides. Borrowed by the Source dispatch
    /// arm and applied per record via
    /// [`clinker_record::Record::seed_record_vars`] at canonicalize
    /// time. Empty when no record-scope variables are declared.
    pub(crate) record_var_seed: &'a indexmap::IndexMap<String, Value>,
    /// Source-scope variable defaults from
    /// `declares: scope: source` Transforms. Seeded into
    /// [`StableEvalContext::source_vars`] at first observation of
    /// each `(source, file)` Arc by the Source dispatch arm.
    pub(crate) declared_source_defaults: &'a indexmap::IndexMap<String, Value>,
    /// Per-channel source-scope variable overrides. Layered atop
    /// [`Self::declared_source_defaults`] when the Source arm seeds
    /// the per-`(source, file)` slot. Outer key is the source-node
    /// name; inner map is the channel's `$source.<key>` overrides
    /// for that source.
    pub(crate) channel_source_vars:
        &'a indexmap::IndexMap<String, indexmap::IndexMap<String, Value>>,
    /// Per-source idle-timeout durations derived from
    /// `SourceConfig.watermark.idle_timeout`. The Source dispatch
    /// arm uses `rx.recv_timeout` when its source name is present;
    /// absent entries fall back to blocking `rx.recv`.
    pub(crate) idle_timeouts: &'a HashMap<String, std::time::Duration>,
    /// Per-source set of `(file_arc)` slots whose source-scope vars
    /// have already been seeded into `stable.source_vars`. The
    /// Source dispatch arm consults this map per record; the first
    /// observation of a new file Arc grabs the stable context's
    /// write lock and seeds; subsequent records skip the lock. Outer
    /// key is the source-node name.
    pub(crate) source_vars_seeded_files: HashMap<String, HashSet<Arc<str>>>,
    pub(crate) writers: HashMap<String, Box<dyn Write + Send>>,
    /// Per-source-file writers for outputs marked `fan_out_per_source_file`
    /// in the plan. Outer key is the output name; inner key is the
    /// per-file `Arc<str>` (matching the path returned by
    /// [`source_file_path_of`] for records flowing through). The CLI
    /// populates this for outputs whose path templates reference
    /// `{source_file}` / `{source_path}` AND whose input is
    /// `FilePartitioned`. Empty map means no fan-out outputs in this run.
    pub(crate) fan_out_writers: HashMap<String, HashMap<Arc<str>, Box<dyn Write + Send>>>,
    /// Resolved base paths for fan-out writers. Required when the output also
    /// splits, because each per-source writer lazily opens its own segments.
    pub(crate) fan_out_paths: HashMap<String, HashMap<Arc<str>, String>>,
    /// Destination-local pending publication ledger shared by lazy split
    /// writers and the run owner.
    pub(crate) output_staging: crate::output::staging::OutputStagingRegistry,
    /// Body-scope `input:` reference table installed by the body
    /// executor before each body walk and cleared afterward. The
    /// Route dispatcher arm consults this map (when present) to
    /// resolve branch successors instead of walking `ctx.config.nodes`,
    /// which is top-level only and would not see body siblings.
    /// `None` at the top level — the existing config-walk path
    /// covers every top-level node.
    pub(crate) current_body_node_input_refs: Option<HashMap<String, Vec<String>>>,
    /// Call-site node names of the composition bodies the walk is currently
    /// inside, outermost first. Empty at the top level. Pushed and popped in
    /// lockstep with `window_runtime.active_stack` by both body-entry paths —
    /// the forward-pass body executor and the commit pass's re-entry.
    ///
    /// A body node's name is body-local and may legally repeat a name used at
    /// the top level or in a sibling body, so it does not identify a node on
    /// its own. This is the prefix that makes it identify one; see
    /// [`ExecutorContext::qualified_node_name`].
    pub(crate) composition_call_sites: Vec<String>,
    pub(crate) counters: PipelineCounters,
    /// Dead-letter output and counters of the walk; see [`DlqWalkState`].
    pub(crate) dlq: DlqWalkState<'a>,
    /// Per-source DLQ counters keyed by Source-node name. Incremented
    /// alongside `counters.dlq_count` at the [`push_dlq`] funnel so
    /// per-source `max_rate` thresholds can fire with attribution.
    pub(crate) dlq_per_source: HashMap<Arc<str>, u64>,
    /// Rows ingested so far per Source-node name — a running count seeded to
    /// zero at executor entry and advanced through
    /// [`advance_source_population`] as each row is accounted. It is the DLQ
    /// rate denominator, so it is read for decisions and must stay exact;
    /// nothing samples it from another thread.
    pub(crate) total_per_source: HashMap<Arc<str>, u64>,
    /// Rows accounted but not yet published to [`Self::progress`], flushed at
    /// chunk boundaries by [`publish_record_progress`]. Staging keeps one
    /// atomic per chunk off a per-record path that would otherwise pay one
    /// per row.
    pub(crate) records_pending_publish: u64,
    /// Live counters an out-of-thread observer samples, when the caller asked
    /// for one. Write-only from here: the executor publishes and never reads
    /// back, so a sampled value can never reach a decision.
    pub(crate) progress: Option<crate::progress::RunProgress>,
    /// Decoded source attempts and their declared-type-error subset.
    pub(crate) type_error_population: TypeErrorPopulation,
    /// Ordered physical-file populations already applied. A covered attempt
    /// must name an entry in this set; reinserting a population is an invariant
    /// failure rather than double-counting its numerator and denominator.
    pub(crate) applied_attempt_populations:
        HashSet<crate::executor::source_stream::AttemptPopulationId>,
    /// Per-source forward-progress rollback cursor keyed by Source-node
    /// name. Advances at each clean exit from a forward operator via
    /// [`advance_cursor`]; consulted at every collateral-DLQ and
    /// aggregate-retract decision point to bound rewind to records from
    /// the failing source. Seeded empty — sources land in the map on
    /// their first cleanly-emitted record. Sibling of `dlq_per_source`
    /// and `total_per_source`; same source-keyed
    /// `HashMap<Arc<str>, u64>` shape.
    pub(crate) rollback_cursors: HashMap<Arc<str>, u64>,
    /// Per-Combine input-cursor snapshots captured at Combine fold
    /// entry. The outer key is the Combine node's `NodeIndex`; the
    /// inner map captures the `(source_name -> cursor)` pair for every
    /// source whose record participates in the fold. The snapshot is
    /// captured at fold start, cleared at every Combine exit (inline,
    /// IEJoin, Grace, SortMerge), and restored from at the
    /// recoverable-DLQ rewind path — driver and build sides are
    /// treated symmetrically. Setup-time
    /// `PipelineError::Internal { op: "combine" }` invariant violations
    /// still fail-fast and bypass the rewind path.
    pub(crate) combine_input_snapshots: HashMap<NodeIndex, HashMap<Arc<str>, u64>>,
    pub(crate) output_errors: Vec<PipelineError>,
    /// Per-Output `mapping:` resolution evidence, keyed by Sink node name and
    /// accumulated across every arm and every chunk. Drained once at the end of
    /// the run into the report's advisory findings.
    ///
    /// Run-scoped rather than arm-scoped because an Output's records can reach
    /// the projection from several arms and several chunks; only the union over
    /// the whole stream can distinguish a column no record carried (a typo) from
    /// one that some record carried (a sparse column in a heterogeneous stream).
    pub(crate) mapping_probes: BTreeMap<String, crate::projection::MappingProbe>,
    /// Per-Sink `truncation: warn` account, settled by every Sink writer as it
    /// drops and rendered once at the end of the run as W367 advisories. Shared
    /// with the streaming writer threads.
    pub(crate) truncation_ledger: crate::executor::truncation_report::TruncationLedger,
    pub(crate) ok_source_rows: HashSet<crate::executor::stream_event::SourceRowId>,
    /// Successful writes keyed by both the source row and the stable terminal
    /// Sink node. This preserves fan-out evidence without changing
    /// `ok_count`, which remains deduplicated by `ok_source_rows`.
    pub(crate) ok_deliveries: HashSet<crate::executor::stream_event::OutputDeliveryId>,
    pub(crate) records_emitted: u64,
    pub(crate) transform_timer: stage_metrics::CumulativeTimer,
    pub(crate) route_timer: stage_metrics::CumulativeTimer,
    pub(crate) projection_timer: stage_metrics::CumulativeTimer,
    pub(crate) write_timer: stage_metrics::CumulativeTimer,
    pub(crate) collector: &'a mut stage_metrics::StageCollector,

    /// Composition-body recursion depth. Incremented inside
    /// `execute_composition_body` before recursing on the body's
    /// mini-DAG and decremented at every exit path. Initialized to
    /// 0 at top-level `execute_dag_branching`; never read by
    /// non-Composition arms. The Composition arm in
    /// `dispatch_plan_node` checks this against
    /// `MAX_COMPOSITION_DEPTH` before recursing and emits E112 on
    /// overflow.
    pub(crate) recursion_depth: u32,

    /// Run-scoped document-level DLQ state. `Some` iff at least one source
    /// declares `dlq_granularity: document` — the Output arm then drives a
    /// per-document buffer (flush clean / reject dirty at each
    /// `DocumentClose`, peak = concurrently-open documents, spillable under
    /// budget), and upstream Transform / Route failures mark the failing
    /// record's document here instead of pushing a per-record DLQ entry.
    /// `None` otherwise; every record streams through per-record DLQ
    /// semantics with zero overhead.
    ///
    /// The state lives in a cell of its own that the walk reclaim set also
    /// holds, so a reclaim pass can flush its held rows. Every borrow of it
    /// is one step of the state's own work, never held across a call into
    /// another dispatch arm or the dead-letter writer.
    ///
    /// Declared before [`Self::spill_root`]: its held log keeps a file open
    /// inside the spill directory, which must close before the directory is
    /// removed.
    pub(crate) document_dlq:
        Option<std::rc::Rc<std::cell::RefCell<crate::executor::document_dlq::DocumentDlqState>>>,

    /// Pipeline-scoped spill directory bundled with the OS advisory lock held on
    /// its `.lock` file. Allocated once at `execute_dag_branching` start; every
    /// spilling operator (grace hash, sort-merge join, sort buffer, hash
    /// aggregation) writes spill files inside it. Shared across composition body
    /// recursion — body executors do not allocate a fresh subdir.
    ///
    /// Primary cleanup is per-file `tempfile::TempPath` Drop; secondary sweep is
    /// this guard's Drop on panic unwinding or error-return, which closes the
    /// operator-level panic-leak hole observed in Spark (SPARK-3563, SPARK-24340)
    /// and DuckDB (issues 6420, 5878). The held lock marks the directory as owned
    /// by a live process so the next run's startup crash-purge reaps only spill
    /// dirs whose lock it can acquire.
    ///
    /// The `Arc` keeps the directory alive while any outstanding spill file path
    /// borrows it; this matters in error paths where the executor returns before
    /// every reader has been drained. [`SpillDir`]'s `Drop` releases the lock
    /// *before* the directory is removed — on Windows an open handle blocks the
    /// directory deletion, so the lock must close first. The clean-exit path drops
    /// this guard explicitly for deterministic teardown timing; the early-error
    /// returns and panic unwinds drop it implicitly with the rest of `ctx`. Both
    /// run the same lock-before-removal `Drop`, so the ordering holds on every
    /// path by construction rather than by a manual `drop` no error-return could
    /// be trusted to reach.
    ///
    /// A field that holds a file inside the directory is declared before this
    /// one. Fields drop in declaration order, so an early return or an unwind
    /// closes those files before the directory's removal, which an open file
    /// can block on Windows; the clean path drops them explicitly first.
    ///
    /// [`SpillDir`]: crate::executor::spill_purge::SpillDir
    pub(crate) spill_root: Arc<crate::executor::spill_purge::SpillDir>,
    /// Cached path into [`Self::spill_root`]. Sharing an
    /// `Arc<Path>` keeps every operator-side `to_path_buf()` call
    /// off the `SpillDir::path()` chain in hot paths and bypasses a
    /// lifetime acrobatic that would otherwise force every operator
    /// to thread the same lifetime as the borrowed plan-time refs.
    pub(crate) spill_root_path: Arc<std::path::Path>,

    /// Per-window arena+index registry. Slot `i` corresponds to
    /// `plan.indices_to_build[i]`; source-rooted slots populate at
    /// Phase-0 setup, node-rooted slots populate at their upstream
    /// operator's dispatch-arm exit through
    /// `finalize_node_rooted_windows`. Body executors push a fresh
    /// per-body vec onto `bodies` at recursion entry and pop it at
    /// exit; body runtimes are addressed by exact scope/window/root keys.
    /// Replaces the singleton `(arena, indices)` pair the
    /// source-only geometry shipped: the singleton silently broke
    /// when a window sat downstream of an aggregate because the
    /// aggregate emitted columns the source arena could not project.
    pub(crate) window_runtime: crate::executor::window_runtime::WindowRuntimeRegistry,

    /// Per-(source, file) event-time watermark bookkeeping. Populated
    /// at ingest from each `SourceConfig.watermark.column` declaration;
    /// keyed by `(source_name, $source.file Arc)` so glob/regex/paths
    /// sources keep per-file isolation matching the
    /// `fan_out_per_source_file` 1:1 source-file → sink invariant.
    /// Today's only consumer is the [`ExecutionReport`]; future time-
    /// windowed aggregates will read
    /// [`PerSourceWatermarks::min_across_sources`] at the
    /// window-close decision.
    ///
    /// [`ExecutionReport`]: crate::executor::ExecutionReport
    /// [`PerSourceWatermarks::min_across_sources`]:
    ///   crate::executor::watermark::PerSourceWatermarks::min_across_sources
    pub(crate) watermarks: crate::executor::watermark::PerSourceWatermarks,

    /// Pipeline-scoped memory budget shared across the source-rooted
    /// Phase-0 arena and every node-rooted arena materialized at an
    /// upstream operator's dispatch-arm exit. One declared
    /// `mem_limit` envelopes the whole pipeline; per-arena charges
    /// accumulate against this budget so a relaxed pipeline cannot
    /// multiply its declared limit across N upstream operators by
    /// accident.
    /// Held as `Arc<MemoryArbitrator>` so the same instance is the
    /// single seat for every Combine dispatch arm, every per-operator
    /// `MemoryConsumer`, and any Rayon worker the kernel hands off to.
    /// One declared `mem_limit` cannot be multiplied across arms when
    /// every arm clones a handle to the same arbitrator instead of
    /// constructing its own.
    pub(crate) memory_budget: std::sync::Arc<crate::pipeline::memory::MemoryArbitrator>,

    /// Per-correlation-group buffer holding deferred output writes
    /// and per-record error events. `Some` iff the plan carries a
    /// [`PlanNode::CorrelationCommit`] terminal — that node walks the
    /// map at end-of-DAG to flush clean groups to writers and DLQ
    /// dirty groups uniformly across all output sinks. `None`
    /// otherwise; Output writes go straight to the FormatWriter.
    pub(crate) correlation_buffers: Option<HashMap<Vec<GroupByKey>, CorrelationGroupBuffer>>,

    /// Cap on per-group record count; mirrors
    /// `error_handling.max_group_buffer`. Zero when correlation
    /// buffering is disabled. Read by the Output arm before admitting
    /// a record into the buffer to detect overflow at admission time.
    pub(crate) correlation_max_group_buffer: u64,

    /// Per-aggregate retained state for nodes whose `group_by` omits a
    /// correlation-key field. Populated by the Aggregate dispatch arm
    /// BEFORE finalize on those aggregates; drained by the
    /// orchestrator's recompute-aggregates phase. Empty for pipelines
    /// whose every aggregate has `group_by ⊇ correlation_key`, so the
    /// strict commit path observes zero overhead.
    pub(crate) relaxed_aggregator_states: HashMap<NodeIndex, RetainedAggregatorState>,

    /// Per-aggregate-node degraded set: aggregates whose retract path
    /// failed (e.g. spilled state) and that the flush phase must roll
    /// back wholesale via strict-collateral DLQ. Empty for strict
    /// pipelines.
    pub(crate) relaxed_aggregator_degrade: Vec<NodeIndex>,

    /// Tracks which commit-step path the orchestrator selected. Read by
    /// the zero-overhead-on-strict-pipeline test so the assertion
    /// proves the short-circuit is taken on every strict workload.
    pub(crate) commit_step_path: CommitStepPath,

    /// Rows parked on every edge that crosses into a deferred-region member
    /// (typically a Combine's build-side input), from the producer's emit
    /// until the commit, keyed by `(active body, EdgeIndex)` because
    /// top-level and body graphs keep disjoint EdgeIndex namespaces.
    ///
    /// Bounded by its charge: each edge's resident rows are charged to the
    /// run's ledger through a consumer registered under the producer, and
    /// spill when a reclaim elects the edge or its own park falls short.
    /// Every retraction iteration of the commit reads them again; they are
    /// released when the commit returns, or at the end of a walk that never
    /// reached it. In its own cell, so a park growing its charge can let a
    /// reclaim spill the store's other edges.
    pub(crate) parked_generations:
        std::rc::Rc<std::cell::RefCell<crate::executor::parked_generations::ParkedGenerations>>,

    /// Inverts the meaning of the per-operator deferred-region guard at
    /// the top of `dispatch_plan_node`. `false` (forward pass) makes
    /// every deferred-region member short-circuit so the producer's
    /// emit can be parked for commit-time replay. `true` (commit-time
    /// deferred dispatch) lifts the short-circuit so the same operator
    /// arms run on the post-recompute aggregate emits the deferred
    /// dispatcher seeds into the producer's `node_buffers` slot. The
    /// flag is owned by the deferred dispatcher (set on entry, cleared
    /// on exit) and never touched anywhere else; the single dispatcher
    /// design — one set of operator arms, two pass modes — is the whole
    /// architectural value of the deferred-region landing.
    pub(crate) in_deferred_dispatch: bool,

    /// Signal state for transforms the cascading-retraction loop dispatches
    /// more than once, keyed by the exported logical node identity
    /// [`Self::qualified_node_name`] builds — the same identity the span
    /// carries, so two call sites of one composition body keep their state
    /// apart.
    ///
    /// A converge re-runs each deferred-region member once per iteration and
    /// keeps only the converged result, so those passes are one execution of
    /// the transform and have to report as one. An entry is taken out at the
    /// start of a pass and put back at its end; the orchestrator closes
    /// whatever remains once the loop stops, and whatever a loop that left by
    /// an error, a signal, or a panic did not close is reported as an
    /// interrupted execution rather than discarded.
    pub(crate) transform_signal_carry: crate::log_dispatch::ParkedTransformSignals,
    /// Parked lifecycle observations for intermediate operators dispatched
    /// inside a deferred region, keyed by `(OperatorKind, qualified_node_name)`.
    /// Mirrors [`Self::transform_signal_carry`]: closed once when the
    /// cascading-retraction loop converges, or reported as interrupted on drop.
    pub(crate) operator_signal_carry: crate::telemetry::ParkedOperatorSignals,

    /// Streaming-hop senders keyed by the producer's `NodeIndex`: one per
    /// edge the compiled plan certified as streaming, installed at executor
    /// entry for a streaming Sink's writer thread, or by a streaming
    /// Aggregate or Combine arm for its consumer thread. The producer's arm
    /// takes its sender and streams each event through the bounded channel
    /// instead of admitting a node buffer. Dropping a sender does not end the
    /// consumer's input: only the hop's End does, sent by the hop's driver
    /// once the producer's dispatch returned `Ok`. Empty for pipelines with
    /// no streaming edge. See
    /// https://github.com/rustpunk/clinker/issues/72.
    pub(crate) streaming_output_senders: HashMap<NodeIndex, crate::executor::stream_hop::HopSender>,
    /// How each streaming consumer stopped, recorded only for an in-process
    /// test that asks for it; production records nothing.
    pub(crate) hop_ends: crate::executor::stream_hop::HopEndLog,
    /// The end of each streaming Sink's hop, keyed by the Sink's producer,
    /// held until that producer's top-level turn returns `Ok`; the walk loop
    /// then sends End. Ends left here when the walk stops are released before
    /// the writer threads are joined.
    pub(crate) streaming_sink_ends: HashMap<NodeIndex, crate::executor::stream_hop::SinkHopEnd>,
    /// Per-streaming-producer-slot arbitrator registration. One
    /// `NodeBufferConsumer` is registered per logical streaming slot at
    /// executor entry (keyed by the producer's `NodeIndex`); its shared
    /// [`crate::pipeline::memory::ConsumerHandle`] is the per-batch charge
    /// counter the producer arm `add_bytes` into on flush and the writer
    /// thread `sub_bytes` out of on drain. Exactly one wrapper per slot so
    /// `sum_consumer_usage` never double-counts a streaming stage. The
    /// `ConsumerId` is unregistered at the end-of-DAG writer join, after
    /// the writer's discharge has completed. Empty for pipelines with no
    /// streaming chain.
    pub(crate) streaming_charge_consumers: HashMap<
        NodeIndex,
        (
            crate::pipeline::memory::ConsumerId,
            std::sync::Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    /// `Output` `NodeIndex`es whose writes are streamed by a task
    /// spawned at executor entry. The `Output` dispatch arm short-
    /// circuits at the top when its index is in this set — the writer
    /// has already been moved into the streaming task and there is no
    /// buffered batch to drain. Empty when no streaming chain
    /// qualified.
    pub(crate) streaming_sink_nodes: HashSet<NodeIndex>,

    /// `producer → Aggregate` edges whose ingest streams. Keyed by the
    /// producer's `NodeIndex`, valued by the consuming `Aggregate`'s
    /// `NodeIndex`. Computed once at executor entry from the plan's fusion
    /// analysis ([`certify_streaming_edge`] with an `Aggregation`
    /// consumer).
    ///
    /// The producer's own topo turn is short-circuited (the dispatcher
    /// skips a node whose index is a key here): the producer instead runs
    /// inside the consuming Aggregate's dispatch turn, on the main thread,
    /// streaming each batch into a bounded channel while a scoped thread
    /// drives `add_record` off the receiver. Running the producer inside
    /// the consumer's turn is what keeps the bounded `send` from
    /// dead-locking — the drain side is live before the producer's first
    /// flush, and back-pressure flows Aggregate-ingest → producer →
    /// Source. Empty for pipelines with no streaming-ingest Aggregate.
    pub(crate) streaming_aggregate_ingest_edges: HashMap<NodeIndex, NodeIndex>,

    /// `driver-producer → Combine` edges whose probe-side ingest streams.
    /// Keyed by the driver (probe-side) producer's `NodeIndex`, valued by
    /// the consuming `Combine`'s `NodeIndex`. Computed once at executor
    /// entry from the plan's fusion analysis
    /// ([`certify_streaming_edge`] with a `Combine` consumer, resolving
    /// the driver via the plan-stamped `driving_upstream` index).
    ///
    /// The driver producer's own topo turn is short-circuited (the
    /// dispatcher skips a node whose index is a key here): it instead runs
    /// inside the consuming Combine's dispatch turn, on the main thread,
    /// streaming each batch into a bounded channel while the probe consumer
    /// drains it on its own thread. The build side is fully materialized
    /// into the hash table on the main thread *before* the driver producer
    /// is redispatched, so the probe never reads an incomplete table and
    /// the bounded `send` cannot deadlock — the probe consumer is live
    /// before the driver's first flush, and back-pressure flows probe →
    /// driver → Source. Empty for pipelines with no streaming-probe
    /// Combine.
    pub(crate) streaming_combine_probe_edges: HashMap<NodeIndex, NodeIndex>,
    /// The streaming Sinks' writer threads not yet joined, in the order
    /// their specs were built. The walk joins a Sink's thread at the end of
    /// its producer's top-level turn and folds its counters, timers and
    /// errors back into this context; a Sink whose producer never had that
    /// turn (the walk failed or was cancelled first) is joined at teardown.
    pub(crate) streaming_output_tasks: Vec<crate::executor::StreamingSinkThread>,

    /// The run's Rayon pool for the parallel sections of the CPU-bound
    /// kernels (sort, grace-hash, IEJoin, sort-merge). Sized off the run's
    /// thread budget. A kernel runs on the walk and wraps only its pure
    /// parallel blocks (per-record key extraction, the comparator sort) in
    /// `pool.install(...)`, so its budget checks and spills never run on a
    /// pool worker; its output order does not depend on pool scheduling.
    pub(crate) kernel_pool: Arc<rayon::ThreadPool>,

    /// Per-run shutdown handle, cloned from `PipelineRunParams`. The
    /// operator loops poll it at chunk boundaries via
    /// [`Self::check_shutdown`]; `None` disables shutdown signaling.
    pub(crate) shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,

    /// Set when a chunk-boundary shutdown poll tripped and the run
    /// unwound early. Surfaced through the report so the CLI can return
    /// the interrupted exit code.
    pub(crate) interrupted: bool,

    /// Resolved per-batch event count for the streaming inter-stage
    /// handoff, from `pipeline.batch_size` (or
    /// [`crate::executor::batch_handoff::DEFAULT_BATCH_SIZE`] when
    /// omitted). A per-Transform `batch_size` override takes precedence
    /// for that one stage via [`Self::batch_size_for`]. Read by the fused
    /// streaming arms to size their [`crate::executor::batch_handoff::EventBatcher`].
    pub(crate) batch_size: usize,

    /// Spill-file compression policy from the workspace `[storage.spill]
    /// compress` knob. Resolved per blocking operator against the slot's
    /// schema width and [`Self::batch_size`] at each spill site, so `auto`
    /// can skip LZ4 on narrow/short batches where the per-frame fixed cost
    /// outweighs the savings. See [`clinker_plan::config::CompressMode`].
    pub(crate) spill_compress: clinker_plan::config::CompressMode,

    /// Exec-time statistics accumulator (Plane B of the statistics
    /// catalog). Operators fold finalized sketch results in at drain — the
    /// grace-hash join routes its merged per-partition distinct-count
    /// estimate here at completion, and a Source records its exact row
    /// count when its stream ends. Seeded from the plan-time
    /// catalog's Plane A row counts at executor entry so a downstream node
    /// reading this map sees both the metadata-derived estimates and any
    /// exec-measured figures that have superseded them. Behind a `Mutex`
    /// so Rayon-parallel kernel work can record into one shared seat.
    pub(crate) runtime_statistics:
        Arc<std::sync::Mutex<clinker_plan::plan::statistics::StatisticsCatalog>>,
}

/// Which commit-step body the orchestrator selected for the current
/// pipeline. `FastPath` short-circuits to the strict body and is the
/// only path strict pipelines ever touch; `ThreePhase` runs the
/// detect → recompute → deferred-dispatch loop followed by a single
/// flush. Surfaced on `ExecutorContext` so the
/// zero-overhead-invariant test can assert the FastPath branch fires
/// on every strict workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CommitStepPath {
    /// Default at executor start. Indicates the commit step has not
    /// yet selected its path (a no-correlation-buffer pipeline never
    /// fires the orchestrator and stays in this state).
    NotSelected,
    /// Strict pipeline (no relaxed-CK aggregate); orchestrator routed
    /// straight to the existing two-phase commit body.
    FastPath,
    /// Relaxed pipeline (at least one aggregate whose `group_by`
    /// omits a correlation-key field); orchestrator ran the
    /// cascading-retraction loop.
    ThreePhase,
}

/// Per-aggregate state retained from the Aggregate dispatch arm so the
/// orchestrator's recompute-aggregates phase can call `retract_row` +
/// `finalize_in_place`. Populated only on relaxed-CK aggregates;
/// strict pipelines never instantiate this struct.
///
/// The aggregator was built kept for retraction
/// ([`crate::aggregation::HashAggregator::keep_for_retraction`]): it ranks by
/// 0 and is not in the walk reclaim set, so no reclaim pass or
/// soft-threshold poll spills it while it is held here. A spilled table
/// would fail the next `retract_row` and send the Aggregate to the degrade
/// path, which loses its groups (#1288).
pub(crate) struct RetainedAggregatorState {
    pub(crate) aggregator: Box<crate::aggregation::HashAggregator>,
    /// Arbitrator registration for this aggregator's memory consumer.
    /// The aggregator survives past forward-pass finalize so the commit
    /// phase can retract and re-finalize against it, so its bytes stay
    /// live in `sum_consumer_usage` for that whole window. Held here so
    /// the consumer is unregistered exactly when the aggregator is
    /// dropped — at degrade, where the state is discarded mid-run —
    /// keeping the registry aligned with what is actually live.
    pub(crate) consumer_id: crate::pipeline::memory::ConsumerId,
}

/// The `mapping:` probe for one Output, created on first use and sized from
/// that Output's block.
///
/// Takes the map rather than the whole [`ExecutorContext`] so a per-record
/// projection can hold the probe alongside a disjoint borrow of another
/// context field — the correlation buffers, the writer registry, the
/// projection timer. Looks up before inserting so the steady-state path
/// allocates nothing: `entry()` would build the owned key on every record.
pub(crate) fn mapping_probe<'p>(
    probes: &'p mut BTreeMap<String, crate::projection::MappingProbe>,
    output_name: &str,
    out_cfg: &clinker_plan::config::SinkConfig,
) -> &'p mut crate::projection::MappingProbe {
    if !probes.contains_key(output_name) {
        probes.insert(
            output_name.to_string(),
            crate::projection::MappingProbe::for_config(out_cfg),
        );
    }
    probes
        .get_mut(output_name)
        .expect("inserted above when absent")
}

impl<'a> ExecutorContext<'a> {
    /// Fold a probe accumulated off the dispatcher's thread into the run's.
    pub(crate) fn merge_mapping_probe(
        &mut self,
        output_name: &str,
        out_cfg: &clinker_plan::config::SinkConfig,
        probe: &crate::projection::MappingProbe,
    ) {
        if out_cfg.mapping.is_some() {
            mapping_probe(&mut self.mapping_probes, output_name, out_cfg).merge(probe);
        }
    }

    /// Poll the run's shutdown flag at an operator chunk boundary. When
    /// the token has tripped (SIGINT/SIGTERM, or a programmatic
    /// request), record the interruption and return
    /// [`PipelineError::Interrupted`] so the dispatch unwinds back to
    /// the join surface, which drops senders and joins worker threads
    /// before the run exits — a graceful run → drain → exit, never an
    /// abort mid-write. Cheap (one relaxed atomic load) when no token is
    /// installed or the flag is clear.
    pub(crate) fn check_shutdown(&mut self) -> Result<(), PipelineError> {
        if self
            .shutdown_token
            .as_ref()
            .is_some_and(|t| t.is_requested())
        {
            self.interrupted = true;
            return Err(PipelineError::Interrupted);
        }
        Ok(())
    }

    /// Resolve `$source.count` by explicit source name. Used by
    /// finalize sites that don't have a per-record source attribution
    /// — they pass [`MERGED_SOURCE_NAME`], whose slot is stamped with
    /// the pipeline-wide total once every per-source slot is `Some`.
    pub(crate) fn source_count_by_name(&self, name: &Arc<str>) -> Option<u64> {
        self.source_count_per_source.get(name).copied().flatten()
    }

    /// Name `name` the way an operator reading telemetry has to see it: bare at
    /// the top level, and prefixed with the composition call sites it sits
    /// under — `enrich_eu.normalize` — inside a body.
    ///
    /// One pipeline can invoke the same composition at several call sites, and
    /// every one of them runs the same body node names through the same
    /// producer. Exported bare, the span closed for `normalize` under
    /// `enrich_eu` and the one closed under `enrich_us` are one indistinguishable
    /// name, and a body name may also collide with an unrelated top-level node's.
    /// `<call site>.<node>` is the spelling the lineage events already use for
    /// the same reason, so the two subsystems name a body node alike.
    pub(crate) fn qualified_node_name<'name>(&self, name: &'name str) -> Cow<'name, str> {
        if self.composition_call_sites.is_empty() {
            Cow::Borrowed(name)
        } else {
            let mut qualified = String::new();
            for call_site in &self.composition_call_sites {
                qualified.push_str(call_site);
                qualified.push('.');
            }
            qualified.push_str(name);
            Cow::Owned(qualified)
        }
    }

    /// Begin an operator lifecycle observation using [`Self::qualified_node_name`].
    /// Inside a deferred-dispatch pass, resumes any parked carry so retraction
    /// iterations emit one `*Started` metric and one closed span.
    pub(crate) fn start_operator_signal(
        &mut self,
        kind: crate::telemetry::OperatorKind,
        name: &str,
    ) -> Option<crate::telemetry::OperatorSignal> {
        let producer = self.telemetry_producer.clone()?;
        let logical_node = self.qualified_node_name(name).into_owned();
        let signal = if self.in_deferred_dispatch {
            let carry = self.operator_signal_carry.take(kind, &logical_node);
            crate::telemetry::OperatorSignal::deferred(producer, kind, logical_node, carry)
        } else {
            crate::telemetry::OperatorSignal::new(producer, kind, logical_node)
        };
        Some(signal)
    }

    /// Close an operator lifecycle observation, or park it for convergence
    /// when `self.in_deferred_dispatch` is active and the pass succeeded.
    pub(crate) fn finish_operator_signal(
        &mut self,
        signal: Option<crate::telemetry::OperatorSignal>,
        result: &Result<u64, PipelineError>,
    ) {
        let Some(signal) = signal else {
            return;
        };
        match result {
            Ok(records_out) if self.in_deferred_dispatch => {
                self.operator_signal_carry
                    .park(signal.into_carry(*records_out));
            }
            Ok(records_out) => signal.complete(*records_out),
            Err(error) if crate::executor::preparation::is_explicit_cancellation(error) => {
                signal.interrupt();
            }
            Err(_) => signal.fail(),
        }
    }

    /// True when the Transform at `node_idx` should run via the
    /// fused streaming arm. Composition bodies share `NodeIndex`
    /// numeric space with the top-level plan, so the membership check
    /// is gated by `current_body_node_input_refs.is_none()` —
    /// `fused_transforms` was populated against the top-level plan
    /// only.
    pub(crate) fn should_fuse_transform(&self, node_idx: NodeIndex) -> bool {
        self.current_body_node_input_refs.is_none() && self.fused_transforms.contains(&node_idx)
    }

    /// Take the streaming-Output sender installed under `node_idx`, but
    /// only for a top-level producer. Returns `None` inside a composition
    /// body even when the index happens to match.
    ///
    /// A composition body has no streaming arm by construction: its
    /// terminal is an output *port* harvested back into the parent's
    /// `node_buffers[composition_idx]` (and, for a body whose terminal
    /// aliases a relaxed-CK aggregate, re-emitted by the commit pass), not
    /// a sink `Output` with its own writer thread. The streaming substrate
    /// only ever targets a terminal `Output` writer thread, so there is no
    /// body sender to install — `streaming_output_senders` is computed
    /// over the top-level plan's `Output` nodes alone. Bodies nonetheless
    /// share the `NodeIndex` numeric space with the top-level plan and run
    /// on the same `ExecutorContext`, so a body operator whose index
    /// collides with a top-level Output's producer could otherwise steal
    /// that top-level sender; gating on
    /// `current_body_node_input_refs.is_none()` forecloses that collision.
    pub(crate) fn take_streaming_sender(
        &mut self,
        node_idx: NodeIndex,
    ) -> Option<crate::executor::stream_hop::HopSender> {
        if self.current_body_node_input_refs.is_some() {
            return None;
        }
        self.streaming_output_senders.remove(&node_idx)
    }

    /// Install a bounded streaming-ingest channel for the producer at
    /// `producer_idx`: register a per-edge `NodeBufferConsumer` charge
    /// consumer, key the sender by the producer index so its dispatch arm
    /// streams into the channel via the shared `take_streaming_sender`
    /// path, and return the receiver, the charge handle, and the charge
    /// consumer's id for later unregistration. A charge consumer that cannot
    /// be registered is an internal error and installs nothing.
    ///
    /// Shared by the streaming-ingest consumers (Aggregate ingest, Combine
    /// probe): both move a producer's emit onto a back-pressured channel a
    /// consumer thread drains. The 256-event bound mirrors the Source
    /// ingest channel so back-pressure paces both ends, and the per-batch
    /// `add_bytes` the producer charges on flush is netted to zero by the
    /// consumer's per-record `sub_bytes` discharge. The charge consumer is
    /// registered under `producer_name`, the name the producer's streaming
    /// spill is recorded under, as the rows buffered for `reader_name`.
    pub(crate) fn install_streaming_ingest_channel(
        &mut self,
        producer_idx: NodeIndex,
        producer_name: &str,
        reader_name: &str,
    ) -> Result<crate::executor::stream_hop::StreamingIngestHop, PipelineError> {
        let (tx, rx) = crossbeam_channel::bounded::<crate::executor::stream_hop::HopMessage>(256);
        let charge_handle = crate::pipeline::memory::ConsumerHandle::new();
        let charge_consumer_id = self.memory_budget.register_node_consumer(
            Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
                charge_handle.clone(),
            )),
            charge_handle.clone(),
            clinker_plan::runtime_error::ConsumerLabel {
                node: producer_name.to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::BufferedRows {
                    from: producer_name.to_string(),
                    to: clinker_plan::runtime_error::NonEmptyReaders::one(reader_name.to_string()),
                },
            },
        )?;
        let end = crate::executor::stream_hop::HopEnd::new(tx.clone());
        self.streaming_output_senders.insert(producer_idx, tx);
        self.streaming_charge_consumers
            .insert(producer_idx, (charge_consumer_id, charge_handle.clone()));
        Ok(crate::executor::stream_hop::StreamingIngestHop {
            rx,
            end,
            charge_handle,
            charge_consumer_id,
        })
    }

    /// Build the [`crate::executor::batch_handoff::StreamingChargeHandle`]
    /// for the streaming producer slot at `node_idx`, if one was
    /// registered at executor entry.
    ///
    /// The slot's `NodeBufferConsumer` wrapper and its shared
    /// `ConsumerHandle` are installed once per streaming spec; this clones
    /// the handle into a charge handle the producer arm drives per flushed
    /// batch. `spill_allowed` is computed by the caller via
    /// [`node_buffer_spill_allowed`], keeping the streaming and materialized
    /// spill classifications on the same compiled-plan boundary.
    pub(crate) fn streaming_charge_handle(
        &self,
        node_idx: NodeIndex,
        node_name: &str,
        spill_allowed: bool,
    ) -> Option<crate::executor::batch_handoff::StreamingChargeHandle> {
        let (_id, handle) = self.streaming_charge_consumers.get(&node_idx)?;
        Some(crate::executor::batch_handoff::StreamingChargeHandle::new(
            std::sync::Arc::clone(handle),
            std::sync::Arc::clone(&self.memory_budget),
            std::sync::Arc::clone(&self.spill_root_path),
            node_name.to_string(),
            spill_allowed,
            self.spill_compress,
            self.batch_size,
            self.allocation_resources.clone(),
        ))
    }

    /// Take the streaming hop installed for the producer at `node_idx`, with
    /// the charge handle its batches cross, if the compiled plan certified
    /// one and the producer runs at the top level. Its spill classification
    /// is the slot's [`node_buffer_spill_allowed`].
    ///
    /// A sender with no streaming charge consumer registered for it is
    /// [`PipelineError::Internal`] naming `node_name`: both are installed
    /// together, so the pair cannot be split outside an engine defect.
    pub(crate) fn take_streaming_hop(
        &mut self,
        current_dag: &ExecutionPlanDag,
        node_idx: NodeIndex,
        node_name: &str,
    ) -> Result<
        Option<(
            crate::executor::stream_hop::HopSender,
            crate::executor::batch_handoff::StreamingChargeHandle,
        )>,
        PipelineError,
    > {
        let sender = self.take_streaming_sender(node_idx);
        let charge = sender.as_ref().and_then(|_| {
            let spill_allowed = node_buffer_spill_allowed(current_dag, node_idx);
            self.streaming_charge_handle(node_idx, node_name, spill_allowed)
        });
        pair_streaming_hop(sender, charge, node_name)
    }

    /// Resolve the streaming-handoff batch size for the Transform named
    /// `transform_name`: its per-Transform `batch_size` override when
    /// present, otherwise the pipeline-resolved [`Self::batch_size`].
    /// Both have been validated `>= 1` at config time, so the returned
    /// value is always a usable flush threshold.
    pub(crate) fn batch_size_for(&self, transform_name: &str) -> usize {
        self.config
            .nodes
            .iter()
            .find_map(|spanned| match &spanned.value {
                clinker_plan::config::PipelineNode::Transform { header, config }
                    if header.name == transform_name =>
                {
                    config.batch_size
                }
                _ => None,
            })
            .unwrap_or(self.batch_size)
    }

    /// Stamp the per-source finalized count for `source_name` and, if
    /// every per-source slot is now populated, derive and stamp the
    /// pipeline-wide total under [`MERGED_SOURCE_NAME`]. Called by the
    /// Source dispatch arm (and the Merge.interleave fusion arm) when
    /// a source's reader ends its stream.
    pub(crate) fn finalize_source_count(&mut self, source_name: &Arc<str>, count: u64) {
        // Flush the drain's last partial chunk. Without this the tail of every
        // source — up to 1023 rows — would reach the observer only if some
        // later source happened to cross a boundary, and the final published
        // count of a short run would sit at zero.
        let staged = std::mem::take(&mut self.records_pending_publish);
        if let Some(progress) = &self.progress {
            progress.advance_records(staged);
        }
        self.source_count_per_source
            .insert(Arc::clone(source_name), Some(count));
        // Plane B: the exact post-read row count supersedes the Plane A
        // byte-derived estimate for this source in the statistics catalog,
        // so a downstream node sizing against it works off the measured
        // figure once the source has drained.
        if let Ok(mut catalog) = self.runtime_statistics.lock() {
            catalog.record_row_count(Arc::clone(source_name), count);
        }
        // Pre-seeded slots track every declared source. When none
        // remain `None` (excluding the MERGED slot itself, which we
        // are about to write), compute the cross-source total.
        let merged_key: &Arc<str> = &MERGED_SOURCE_NAME;
        let all_closed = self
            .source_count_per_source
            .iter()
            .filter(|(k, _)| !Arc::ptr_eq(k, merged_key))
            .all(|(_, v)| v.is_some());
        if all_closed {
            let total: u64 = self
                .source_count_per_source
                .iter()
                .filter(|(k, _)| !Arc::ptr_eq(k, merged_key))
                .map(|(_, v)| v.unwrap_or(0))
                .sum();
            self.source_count_per_source
                .insert(Arc::clone(merged_key), Some(total));
        }
    }

    /// Release the arbitrator registration for `source_name`'s ingest
    /// channel once its reader has ended its stream. Every queued attempt
    /// released its own charge when it left the channel, but an ordered
    /// Source's barrier never zeroes the figure it last charged to the shared
    /// handle, so without this release that figure stays in the run's
    /// charged total — memory that has already moved downstream keeps
    /// influencing spill victim selection and abort checks. Call only after
    /// the walk took the stream's `Ended`: the reader sends it after it has
    /// dropped its channel and released everything else it held in the
    /// Source's name, so zeroing cannot race a concurrent charge. The `remove`
    /// makes the release single-shot; a repeat call for the same source is a
    /// no-op.
    pub(crate) fn release_source_consumer(&mut self, source_name: &str) {
        if let Some((id, handle)) = self.source_consumers.remove(source_name) {
            #[cfg(any(test, feature = "test-utils"))]
            self.memory_budget.note_source_drain(source_name, id);
            // Resume before unregister: a prior arbitration round may have
            // paused this source's ingest thread, and once the wrapper leaves
            // the registry nothing else can unpark it — the thread would sit
            // parked forever and the ingest-thread join would hang. Clearing
            // the active flag keeps the handle tidy for any late reader.
            handle.resume();
            handle.clear_active();
            handle.set_bytes(0);
            self.memory_budget.unregister_consumer(id);
        }
    }

    /// Resume-on-entry + active-exemption for a source the walk is about to
    /// drain. Marks the source's ingest handle active — the resume
    /// controller's pause step skips an active consumer — and resumes it in
    /// case a prior arbitration round paused it before its drain turn.
    ///
    /// Together these make a paused source unable to stall the single-threaded
    /// walk: when the walk reaches a source's drain arm it unparks the ingest
    /// thread here and keeps it exempt for the whole drain, so the `recv()` /
    /// `select()` it then blocks on is always fed. No-op for a source with no
    /// registered handle (already released, or a body-port seed source).
    pub(crate) fn activate_source_for_drain(&self, source_name: &str) {
        if let Some((_, handle)) = self.source_consumers.get(source_name) {
            // If a prior round paused this source under genuine pressure,
            // shed reclaimable downstream state before resuming it, so the
            // resumed producer does not immediately re-trip the soft limit.
            // The shedding is one reclaim round (the walk spills its own
            // state, ranked by what each spill frees), aimed at how far the
            // larger of process memory and the charged total sits above the
            // soft limit: until a Source can wait for memory, this eager
            // spill is what leaves it room to resume into. Overshoot
            // reduction only — liveness does not depend on it, so an
            // over-target of 0 (no current pressure) is a no-op.
            if handle.is_paused() {
                let over = self
                    .memory_budget
                    .current_pressure()
                    .saturating_sub(self.memory_budget.soft_limit());
                self.memory_budget.spill_reclaimable(over);
            }
            handle.set_active();
            handle.resume();
        }
    }

    /// Build the per-record [`EvalContext`] view from a record's
    /// engine-stamped `source_file` / `source_name` and its envelope
    /// `doc_ctx`, at `row_num`. The single construction point for every
    /// record-driven dispatch arm (Transform, Route, hash probe,
    /// per-record aggregate add). The returned view borrows only the
    /// caller's argument references plus the context's `'a`-lifetime
    /// stable / batch handles — it does NOT hold a `&self` borrow, so the
    /// caller may mutate other `ExecutorContext` fields (timers, counters,
    /// cursors) while the view is live.
    pub(crate) fn eval_ctx_for_record<'r>(
        &self,
        source_file: &'r Arc<str>,
        source_name: &'r Arc<str>,
        row_num: crate::executor::stream_event::SourceRowId,
        doc_ctx: &'r SharedStorage<clinker_record::DocumentContext>,
    ) -> EvalContext<'r>
    where
        'a: 'r,
    {
        EvalContext {
            stable: self.stable,
            source_file,
            source_row: row_num.ordinal(),
            source_path: source_file,
            source_count: self.source_count_by_name(source_name),
            source_batch: self.source_batch_arc,
            ingestion_timestamp: self.source_ingestion_timestamp,
            source_name,
            doc_ctx,
        }
    }

    /// Build the synthetic-provenance [`EvalContext`] for a finalize /
    /// post-blocking emit that has no per-record source attribution. Uses
    /// the [`MERGED_SOURCE_FILE`] / [`MERGED_SOURCE_NAME`] sentinels,
    /// row 0, the finalized `$source.count` total, and the synthetic
    /// (empty-section) envelope so `$doc.*` resolves to `Null`. The single
    /// construction point for every blocking-operator finalize arm
    /// (aggregate / windowed-aggregate finalize, Combine kernel contexts).
    /// The returned view borrows only `'a`-lifetime and `'static` data, so
    /// it does not hold a `&self` borrow.
    pub(crate) fn merged_eval_ctx<'r>(&self) -> EvalContext<'r>
    where
        'a: 'r,
    {
        EvalContext {
            stable: self.stable,
            source_file: &MERGED_SOURCE_FILE,
            source_row: 0,
            source_path: &MERGED_SOURCE_FILE,
            source_count: self.source_count_by_name(&MERGED_SOURCE_NAME),
            source_batch: self.source_batch_arc,
            ingestion_timestamp: self.source_ingestion_timestamp,
            source_name: &MERGED_SOURCE_NAME,
            doc_ctx: clinker_record::synthetic_document_context_ref(),
        }
    }
}

/// project the post-retract finalize output onto the same buffer
/// schema before re-seeding the producer's `node_buffers` slot for
/// the deferred dispatcher to consume.
pub(crate) fn project_rows_to_buffer_schema(
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    buffer_schema: &[String],
) -> Vec<(Record, crate::executor::stream_event::SourceRowId)> {
    // Reuse the wide schema's field metadata for every narrow column;
    // dropping it would silently strip `FieldMetadata::SourceCorrelation`
    // / `AggregateGroupIndex` markers the downstream Output's
    // `buffer_key_for_record` keys on, collapsing every narrow record
    // into a per-row `null` group.
    let narrow_schema: SharedStorage<clinker_record::Schema> = match rows.first() {
        Some((rec, _)) => {
            let wide_schema = rec.schema();
            let mut builder = SchemaBuilder::with_capacity(buffer_schema.len());
            for col in buffer_schema {
                let metadata = wide_schema
                    .index(col)
                    .and_then(|i| wide_schema.field_metadata(i).cloned());
                builder = match metadata {
                    Some(meta) => builder.with_field_meta(col.as_str(), meta),
                    None => builder.with_field(col.as_str()),
                };
            }
            builder.build()
        }
        None => buffer_schema
            .iter()
            .map(|s| Box::<str>::from(s.as_str()))
            .collect::<SchemaBuilder>()
            .build(),
    };
    rows.into_iter()
        .map(|(record, rn)| {
            let wide_schema = record.schema();
            let mut values = Vec::with_capacity(buffer_schema.len());
            for col in buffer_schema {
                let v = wide_schema
                    .index(col)
                    .and_then(|i| record.values().get(i).cloned())
                    .unwrap_or(Value::Null);
                values.push(v);
            }
            let narrow = Record::new(narrow_schema.clone(), values);
            (narrow, rn)
        })
        .collect()
}

/// Park `emit_rows` for every outgoing edge from `producer_idx` whose target
/// is a deferred-region member or output AND whose source (`producer_idx`)
/// is NOT in the same region ([`park_cross_region`]). Internal-region edges
/// are skipped — they live in node-buffer slots already. Edges leaving the
/// region's producer toward a member are also skipped because the
/// producer's own slot (in the walk reclaim set's slots for the running
/// scope) is the canonical entry point the commit-time deferred dispatcher
/// reads from.
pub(crate) fn tee_emit_to_region_input_buffers(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    producer_idx: NodeIndex,
    emit_rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    use petgraph::visit::EdgeRef;
    let mut crossing_edges: Vec<petgraph::graph::EdgeIndex> = Vec::new();
    for edge_ref in current_dag
        .graph
        .edges_directed(producer_idx, petgraph::Direction::Outgoing)
    {
        let target = edge_ref.target();
        if crosses_into_deferred_consumer(current_dag, producer_idx, target) {
            crossing_edges.push(edge_ref.id());
        }
    }
    for edge_id in crossing_edges {
        park_cross_region(ctx, current_dag, producer_idx, edge_id, emit_rows)?;
    }
    Ok(())
}

/// Park a copy of `rows` on the crossing edge `edge_id` out of
/// `producer_idx`, in the active composition body's edge namespace, until
/// the commit reads them ([`ParkedGenerations::park`]).
///
/// The rows' resident size is charged before they are kept: on the walk
/// that growth reclaims other state first, and rows that still do not fit
/// spill. Never refused for memory; past the spill cap it fails with E320.
///
/// [`ParkedGenerations::park`]: crate::executor::parked_generations::ParkedGenerations::park
pub(crate) fn park_cross_region(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    producer_idx: NodeIndex,
    edge_id: petgraph::graph::EdgeIndex,
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    let active_body = ctx.window_runtime.active_stack.last().copied();
    let Some((_, target)) = current_dag.graph.edge_endpoints(edge_id) else {
        return Err(PipelineError::Internal {
            op: "executor",
            node: current_dag.graph[producer_idx].name().to_string(),
            detail: format!(
                "crossing edge {} is not in the current DAG",
                edge_id.index()
            ),
        });
    };
    // Rows a region member parks during the commit pass belong to that
    // iteration; the forward pass's are read by every iteration.
    let generation = if ctx.in_deferred_dispatch {
        crate::executor::parked_generations::Generation::CommitPass
    } else {
        crate::executor::parked_generations::Generation::Forward
    };
    crate::executor::parked_generations::ParkedGenerations::park(
        &ctx.parked_generations,
        generation,
        (active_body, edge_id),
        rows,
        current_dag.graph[producer_idx].name(),
        current_dag.graph[target].name(),
    )
}

/// Publish `view`, a cursor over rows another owner holds and charges, as
/// the slot at `key` for `readers` readers.
///
/// The slot is registered like any other, under `reader`, with nothing
/// charged: a materializing reader charges its own copy to it, as it would
/// to a slot it took over. A spill of the slot frees nothing while the view
/// shares its owner's backing, so it ranks with no reclaimable bytes.
pub(crate) fn publish_node_buffer_view(
    ctx: &mut ExecutorContext<'_>,
    producer: &str,
    reader: &str,
    key: NodeBufferKey,
    view: NodeBuffer,
    readers: usize,
) -> Result<(), PipelineError> {
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&key) || set.slots().is_registered(&key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: producer.to_string(),
            detail: format!(
                "node-buffer slot {key:?} was republished without first discarding the previous slot"
            ),
        });
    }
    let slot_spill = ctx
        .planned_node_buffer_readers
        .slot_spill(&key, true, producer)?;
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(key.clone(), readers, producer)?;
    let handle = crate::pipeline::memory::ConsumerHandle::new();
    let consumer = ctx.memory_budget.register_node_consumer(
        Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
            Arc::clone(&handle),
        )),
        Arc::clone(&handle),
        clinker_plan::runtime_error::ConsumerLabel {
            node: reader.to_string(),
            surface: clinker_plan::runtime_error::MemorySurface::ScanMaterialization,
        },
    )?;
    let mut set = ctx.walk_reclaim.borrow_mut();
    let slots = set.slots_mut();
    slots.register(key.clone(), (consumer, Arc::clone(&handle)), slot_spill);
    slots.insert_buffer(key, view);
    handle.set_reclaimable(0);
    Ok(())
}

/// Whether an edge must be parked for commit-time deferred dispatch.
///
/// Region producers still execute on the forward pass, even though
/// [`ExecutionPlanDag::deferred_region_at`] reports that they participate in a
/// region. Only members and outputs skipped by the forward dispatcher consume
/// a parked generation.
pub(crate) fn crosses_into_deferred_consumer(
    current_dag: &ExecutionPlanDag,
    producer: NodeIndex,
    target: NodeIndex,
) -> bool {
    if !current_dag.is_deferred_consumer(target) {
        return false;
    }
    let producer_region = current_dag
        .deferred_region_at(producer)
        .map(|region| region.producer);
    let target_region = current_dag
        .deferred_region_at(target)
        .map(|region| region.producer);
    matches!((producer_region, target_region), (None, Some(_)))
        || matches!((producer_region, target_region), (Some(source), Some(target)) if source != target)
}

/// Per-row heuristic byte cost. Returns `0` for an empty slice. The
/// formula matches `NodeBuffer::estimated_memory_bytes` so the
/// admission surfaces agree on the same per-row size.
#[cfg(test)]
pub(crate) fn estimate_node_buffer_bytes(
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> u64 {
    rows.iter().fold(0u64, |bytes, (record, _)| {
        bytes.saturating_add(crate::executor::node_buffer::record_byte_cost(
            record.schema().column_count(),
        ))
    })
}

/// Resident fixed-row attribution excluding slots already charged by this authority.
pub(crate) fn estimate_node_buffer_unaccounted_bytes(
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
    resources: &clinker_record::owned_storage::AllocationResources,
) -> u64 {
    rows.iter().fold(0u64, |bytes, (record, _)| {
        bytes.saturating_add(crate::executor::node_buffer::unaccounted_record_byte_cost(
            record, resources,
        ))
    })
}

/// Predicate: may this materialized slot spill, at its admission or when a
/// reclaim pass elects it?
///
/// Every materialized slot is eligible. Fan-out readers use sequential
/// re-readable cursors over immutable memory/spill backing, and producer-port
/// identity remains part of [`NodeBufferKey`], so neither multiple outgoing
/// edges nor port-scoped edges require a memory-only clone.
/// Pair a producer's streaming sender with its slot's charge handle. No
/// sender is no hop; a sender without a charge is an invariant violation
/// naming `node_name`, reported rather than unwrapped.
pub(crate) fn pair_streaming_hop<C>(
    sender: Option<crate::executor::stream_hop::HopSender>,
    charge: Option<C>,
    node_name: &str,
) -> Result<Option<(crate::executor::stream_hop::HopSender, C)>, PipelineError> {
    match (sender, charge) {
        (None, _) => Ok(None),
        (Some(sender), Some(charge)) => Ok(Some((sender, charge))),
        (Some(_), None) => Err(PipelineError::Internal {
            op: "executor",
            node: node_name.to_string(),
            detail: "the step holds its streaming hop's sender but no streaming charge \
                     consumer is registered for it"
                .to_string(),
        }),
    }
}

pub(crate) fn node_buffer_spill_allowed(
    _current_dag: &ExecutionPlanDag,
    _slot_key: NodeIndex,
) -> bool {
    true
}

/// Discard a `node_buffers` slot and all paired accounting state.
///
/// This is a cleanup/replacement primitive, not a logical read: semantic
/// consumers must use [`require_node_buffer_input`] so shared slots scan or
/// transfer according to their producer-declared reader count. Replacement
/// callers recover the ordinary owned representation when every synchronous
/// shared scan has completed, avoiding a clone from otherwise-stale backing.
pub(crate) fn drain_node_buffer_slot(
    ctx: &mut ExecutorContext<'_>,
    key: impl Into<NodeBufferKey>,
) -> Option<NodeBuffer> {
    let key = key.into();
    let (registration, buffer) = {
        let mut set = ctx.walk_reclaim.borrow_mut();
        let slots = set.slots_mut();
        slots.readers_mut().discard(&key);
        (slots.remove_registration(&key), slots.remove_buffer(&key))
    };
    if let Some((id, _)) = registration {
        ctx.memory_budget.unregister_consumer(id);
    }
    buffer.map(NodeBuffer::into_authoritative)
}

/// Build the cold-path invariant error for a required materialized input that
/// was not present after every intentional input alternative was exhausted.
#[cold]
pub(crate) fn missing_node_buffer_input_error(
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> PipelineError {
    let port_detail = producer_port
        .map(|port| format!(" on port '{port}'"))
        .unwrap_or_default();
    PipelineError::Internal {
        op: "executor",
        node: consumer_name.to_string(),
        detail: format!(
            "planned input from producer '{producer_name}'{port_detail} was unavailable; the run stopped instead of treating it as empty"
        ),
    }
}

/// One materialized slot read plus the optional reservation for its resident
/// scan materialization. The guard must remain live through the consumer's
/// complete synchronous operation.
///
/// A read of a slot that later readers still need is pending until the
/// consumer says how it reads: until then it has no cursor on the slot and is
/// not counted as a read.
#[must_use = "a materialized input must retain its scan reservation"]
pub(crate) struct NodeBufferInput {
    read: NodeBufferRead,
}

enum NodeBufferRead {
    /// The slot's last read: the slot itself, and its registration as a
    /// reservation when it had one.
    Last {
        allocation_resources: clinker_record::owned_storage::AllocationResources,
        buffer: NodeBuffer,
        reservation: Option<TransientNodeBufferReservation>,
    },
    /// A read of a slot later readers still need.
    Shared(PendingSharedRead),
}

impl NodeBufferInput {
    /// Split the input from its optional materialization/transfer lifetime
    /// guard, for a consumer that streams the input rather than collecting
    /// it. A read of a shared slot takes its cursor here and is counted.
    pub(crate) fn into_parts(
        self,
    ) -> Result<(NodeBuffer, Option<TransientNodeBufferReservation>), PipelineError> {
        match self.read {
            NodeBufferRead::Last {
                buffer,
                reservation,
                ..
            } => Ok((buffer, reservation)),
            NodeBufferRead::Shared(pending) => Ok((pending.take_cursor()?, None)),
        }
    }

    /// Prepare a consumer that will collect the sequential scan into a full
    /// resident vector. A standalone reservation covers the materialized
    /// footprint when ownership was not transferred; a transferred
    /// registration charges only the representation overlap.
    ///
    /// A read of a shared slot reserves its copy first, while the slot is
    /// still in the walk reclaim set with no cursor on it, so the reclaim
    /// pass that reservation may start can spill the shared slot like any
    /// other. It takes its cursor (from disk, if the slot spilled) and is
    /// counted as a read only once the reservation is granted; a refused
    /// reservation leaves the slot and its reader count as they were.
    pub(crate) fn into_materialized_parts(
        self,
        budget: &Arc<crate::pipeline::memory::MemoryArbitrator>,
        node: &str,
    ) -> Result<(NodeBuffer, Option<TransientNodeBufferReservation>), PipelineError> {
        match self.read {
            NodeBufferRead::Last {
                allocation_resources,
                buffer,
                reservation,
            } => {
                let reservation = match reservation {
                    Some(reservation) => {
                        reservation.reserve_additional(
                            buffer.transferred_materialization_overlap_bytes(),
                            node,
                            clinker_plan::runtime_error::MemorySurface::ScanMaterialization,
                        )?;
                        reservation
                    }
                    None => crate::executor::node_buffer::reserve_node_buffer_materialization(
                        buffer.materialization_bytes_without_transfer(&allocation_resources),
                        budget,
                        node,
                    )?,
                };
                Ok((buffer, Some(reservation)))
            }
            NodeBufferRead::Shared(pending) => {
                let reservation =
                    crate::executor::node_buffer::reserve_node_buffer_materialization(
                        pending.copy_bytes()?,
                        budget,
                        node,
                    )?;
                Ok((pending.take_cursor()?, Some(reservation)))
            }
        }
    }
}

/// A read of a slot that later readers still need, not yet taken: the slot
/// stays in the walk reclaim set, uncounted and with no cursor on it, so a
/// reclaim pass may still spill it.
///
/// Holds the walk's reclaim set handle, so it is walk-only (`!Send`), like
/// the set. It borrows the set only briefly and never across a reservation.
struct PendingSharedRead {
    reclaim: std::rc::Rc<std::cell::RefCell<crate::pipeline::memory::walk::WalkReclaimSet>>,
    key: NodeBufferKey,
    reader: Box<str>,
}

impl PendingSharedRead {
    /// The bytes this reader's collected copy of the slot will hold. The
    /// estimate counts every row at its decoded size, so it is the same
    /// whether the slot is resident or on disk, and so whether or not a pass
    /// spills the slot before the copy is made.
    fn copy_bytes(&self) -> Result<u64, PipelineError> {
        let set = self.reclaim.borrow();
        let buffer = set
            .slots()
            .buffer(&self.key)
            .ok_or_else(|| self.slot_missing())?;
        Ok(buffer.estimated_materialized_bytes())
    }

    /// Take this reader's cursor on the slot, which stays published for the
    /// readers after it, and count the read.
    fn take_cursor(self) -> Result<NodeBuffer, PipelineError> {
        // Making a slot re-readable can fold spilled runs, which allocates
        // under the run's budget, so the slot leaves the walk reclaim set for
        // the conversion and goes back whatever its outcome.
        let taken = self
            .reclaim
            .borrow_mut()
            .slots_mut()
            .remove_buffer(&self.key);
        let mut shared = taken.ok_or_else(|| self.slot_missing())?;
        let cursor = shared.reread();
        self.reclaim
            .borrow_mut()
            .slots_mut()
            .insert_buffer(self.key.clone(), shared);
        let cursor = cursor?;
        self.reclaim
            .borrow_mut()
            .slots_mut()
            .readers_mut()
            .complete_clone(&self.key, &self.reader)?;
        Ok(cursor)
    }

    #[cold]
    fn slot_missing(&self) -> PipelineError {
        node_buffer_reader_mismatch_error(
            &self.reader,
            &self.key,
            "slot disappeared after reader-ledger validation",
        )
    }
}

/// Open a read of the slot at `key` of the walk reclaim set `reclaim` for
/// `reader`, when more readers than this one still need it.
///
/// The read stays pending: the slot is neither re-read nor counted until the
/// consumer resolves the input through [`NodeBufferInput::into_parts`] or
/// [`NodeBufferInput::into_materialized_parts`]. Fails when the slot is not
/// published in `reclaim`.
pub(crate) fn shared_node_buffer_read(
    reclaim: &std::rc::Rc<std::cell::RefCell<crate::pipeline::memory::walk::WalkReclaimSet>>,
    key: NodeBufferKey,
    reader: &str,
) -> Result<NodeBufferInput, PipelineError> {
    let published = reclaim.borrow().slots().contains_buffer(&key);
    let pending = PendingSharedRead {
        reclaim: std::rc::Rc::clone(reclaim),
        key,
        reader: reader.into(),
    };
    if !published {
        return Err(pending.slot_missing());
    }
    Ok(NodeBufferInput {
        read: NodeBufferRead::Shared(pending),
    })
}

#[cold]
fn node_buffer_reader_mismatch_error(
    consumer_name: &str,
    key: &NodeBufferKey,
    detail: &str,
) -> PipelineError {
    PipelineError::Internal {
        op: "executor",
        node: consumer_name.to_string(),
        detail: format!("node-buffer reader ledger mismatch for slot {key:?}: {detail}"),
    }
}

/// Verify that a successfully completed dispatch scope consumed every
/// published slot and released every paired registration. Error and interrupt
/// unwinds skip this check and use cleanup-only discard so the original cause
/// remains authoritative.
pub(crate) fn validate_completed_node_buffer_scope(
    ctx: &ExecutorContext<'_>,
    scope_name: &str,
) -> Result<(), PipelineError> {
    let set = ctx.walk_reclaim.borrow();
    let slots = set.slots();
    if slots.buffers().is_empty() && slots.readers().is_empty() && slots.registrations().is_empty()
    {
        return Ok(());
    }

    Err(PipelineError::Internal {
        op: "executor",
        node: scope_name.to_string(),
        detail: format!(
            "completed node-buffer scope retained {} slot(s), {} reader-count entry/entries, and {} memory registration(s)",
            slots.buffers().len(),
            slots.readers().remaining.len(),
            slots.registrations().len(),
        ),
    })
}

/// Read one published materialized slot according to its producer-declared
/// remaining-reader count.
///
/// Earlier readers receive a pending read ([`shared_node_buffer_read`]) that
/// takes its sequential scan, and decrements the count, only when the
/// consumer resolves it; a materializing consumer reserves its copy first.
/// The last reader removes the authoritative slot and
/// transfers its ordinary node-buffer registration. A present empty buffer is a
/// valid zero-row input; missing, zero, or inconsistent ledger state fails as
/// an internal executor invariant instead of becoming an empty stream.
pub(crate) fn require_node_buffer_input(
    ctx: &mut ExecutorContext<'_>,
    key: impl Into<NodeBufferKey>,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> Result<NodeBufferInput, PipelineError> {
    require_node_buffer_input_inner(
        ctx,
        key.into(),
        consumer_name,
        producer_name,
        producer_port,
        false,
    )
}

/// Composition-boundary variant of [`require_node_buffer_input`]. On the last
/// reader, ownership of the original slot's existing registration moves into
/// the returned RAII guard instead of being unregistered. This keeps the
/// allocation continuously charged while it is re-seeded into a body scope.
pub(crate) fn require_node_buffer_input_transferred(
    ctx: &mut ExecutorContext<'_>,
    key: impl Into<NodeBufferKey>,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> Result<NodeBufferInput, PipelineError> {
    require_node_buffer_input_inner(
        ctx,
        key.into(),
        consumer_name,
        producer_name,
        producer_port,
        true,
    )
}

fn require_node_buffer_input_inner(
    ctx: &mut ExecutorContext<'_>,
    key: NodeBufferKey,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
    _transfer_last_registration: bool,
) -> Result<NodeBufferInput, PipelineError> {
    let remaining = {
        let set = ctx.walk_reclaim.borrow();
        let slots = set.slots();
        slots.readers().remaining_for_slot(
            &key,
            slots.contains_buffer(&key),
            slots.is_registered(&key),
            consumer_name,
        )?
    };
    let Some(remaining) = remaining else {
        return Err(missing_node_buffer_input_error(
            consumer_name,
            producer_name,
            producer_port,
        ));
    };
    if remaining > 1 {
        return shared_node_buffer_read(&ctx.walk_reclaim, key, consumer_name);
    }

    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .complete_last(&key, consumer_name)?;
    // The authoritative last reader takes the slot's existing registration as
    // a RAII guard for the complete synchronous read. This preserves the
    // original resident charge while a consuming drain moves memory out, and
    // gives spill-backed materialization a handle to charge its overlap.
    let taken = ctx
        .walk_reclaim
        .borrow_mut()
        .slots_mut()
        .remove_buffer(&key);
    let buffer = taken.ok_or_else(|| {
        node_buffer_reader_mismatch_error(
            consumer_name,
            &key,
            "last-reader slot disappeared during synchronous transfer",
        )
    })?;
    let buffer = buffer.into_authoritative();
    let registration = ctx
        .walk_reclaim
        .borrow_mut()
        .slots_mut()
        .remove_registration(&key);
    let reservation = registration.map(|(id, handle)| {
        TransientNodeBufferReservation::from_registration(
            Arc::clone(&ctx.memory_budget),
            id,
            handle,
        )
    });
    Ok(NodeBufferInput {
        read: NodeBufferRead::Last {
            allocation_resources: ctx.allocation_resources.clone(),
            buffer,
            reservation,
        },
    })
}

/// Drain a single-input consumer's materialized input using the executor's
/// uniform slot-addressing rule.
///
/// Route and Cull publish directly into a single-input successor's own
/// `(consumer, None)` slot. Other producers publish into their own
/// `(producer, producer_port)` slot. Prefer the successor-local slot when it
/// exists, including when it is explicitly empty, then require the incoming
/// predecessor slot so absence still fails closed.
pub(crate) fn require_single_input_node_buffer_slot(
    ctx: &mut ExecutorContext<'_>,
    consumer_idx: NodeIndex,
    producer_idx: NodeIndex,
    consumer_name: &str,
    producer_name: &str,
    producer_port: Option<&str>,
) -> Result<NodeBufferInput, PipelineError> {
    let key = single_input_node_buffer_key(
        ctx.walk_reclaim.borrow().slots().buffers(),
        consumer_idx,
        producer_idx,
        producer_port,
    );
    require_node_buffer_input(ctx, key, consumer_name, producer_name, producer_port)
}

/// Resolve the materialized slot key for a single-input consumer without
/// changing either slot. Kept separate from the draining helper so the
/// successor-local precedence can be tested for planner-synthesized nodes.
pub(crate) fn single_input_node_buffer_key(
    node_buffers: &HashMap<NodeBufferKey, NodeBuffer>,
    consumer_idx: NodeIndex,
    producer_idx: NodeIndex,
    producer_port: Option<&str>,
) -> NodeBufferKey {
    let own_key = NodeBufferKey::from(consumer_idx);
    if node_buffers.contains_key(&own_key) {
        own_key
    } else {
        NodeBufferKey::with_port(producer_idx, producer_port)
    }
}

#[cfg(test)]
mod required_node_buffer_tests {
    use super::{
        NodeBufferKey, NodeBufferReaderLedger, PlannedNodeBufferReaders,
        missing_node_buffer_input_error,
    };
    use clinker_plan::error::PipelineError;
    use clinker_plan::runtime_error::MemorySurface;
    use petgraph::graph::NodeIndex;

    /// A slot several nodes read is reported with every reader named on its
    /// own, once each, in the order the plan reads the slot: joined into one
    /// name, two readers would print like a single node whose name contains a
    /// comma.
    #[test]
    fn slot_label_lists_every_reader_of_a_shared_slot() {
        let split = NodeIndex::new(0);
        let key = NodeBufferKey::from(split);
        let mut planned = PlannedNodeBufferReaders::default();
        planned.node_names.insert(split, Box::from("split"));
        // One entry per reading edge: "b" reads the slot over two edges.
        planned.readers.insert(
            key.clone(),
            vec![Box::from("b"), Box::from("a"), Box::from("b")],
        );

        let label = planned.slot_label("split", &key, &[]);

        assert_eq!(label.node, "split");
        assert_eq!(
            label.surface,
            MemorySurface::BufferedRows {
                from: "split".to_string(),
                to: clinker_plan::runtime_error::NonEmptyReaders::from_vec(vec![
                    "b".to_string(),
                    "a".to_string()
                ])
                .expect("at least one reader"),
            },
            "every distinct reader, in planned order"
        );
        assert_eq!(
            label.surface.to_string(),
            "rows buffered between \"split\" and \"b\", \"a\"",
            "each reader is quoted on its own"
        );
    }

    fn internal_detail(error: PipelineError) -> String {
        let PipelineError::Internal { op, detail, .. } = error else {
            panic!("reader-ledger invariants must use the typed internal error");
        };
        assert_eq!(op, "executor");
        detail
    }

    #[test]
    fn missing_input_error_names_consumer_producer_and_port() {
        let error =
            missing_node_buffer_input_error("aggregate_orders", "route_orders", Some("matched"));

        let PipelineError::Internal { op, node, detail } = error else {
            panic!("missing node-buffer input must be an internal executor error");
        };
        assert_eq!(op, "executor");
        assert_eq!(node, "aggregate_orders");
        assert!(detail.contains("producer 'route_orders' on port 'matched'"));
        assert!(detail.contains("run stopped instead of treating it as empty"));
    }

    #[test]
    fn reader_ledger_rejects_slot_count_and_registration_mismatches() {
        let key = NodeBufferKey::from(NodeIndex::new(7));
        let mut ledger = NodeBufferReaderLedger::default();

        let detail = internal_detail(
            ledger
                .remaining_for_slot(&key, true, true, "consumer")
                .expect_err("a slot without its count must fail"),
        );
        assert!(detail.contains("without a remaining-reader count"));

        ledger
            .publish(key.clone(), 2, "producer")
            .expect("first publication is valid");
        let detail = internal_detail(
            ledger
                .remaining_for_slot(&key, false, true, "consumer")
                .expect_err("a count without its slot must fail"),
        );
        assert!(detail.contains("without its slot"));

        let detail = internal_detail(
            ledger
                .remaining_for_slot(&key, true, false, "consumer")
                .expect_err("a slot without its registration must fail"),
        );
        assert!(detail.contains("without its memory registration"));
    }

    #[test]
    fn reader_ledger_keeps_ports_and_publications_exact() {
        let main = NodeBufferKey::with_port(NodeIndex::new(4), Some("main"));
        let removed = NodeBufferKey::with_port(NodeIndex::new(4), Some("removed"));
        let mut ledger = NodeBufferReaderLedger::default();
        ledger
            .publish(main.clone(), 3, "producer")
            .expect("main port publication");
        ledger
            .publish(removed.clone(), 1, "producer")
            .expect("removed port publication");

        assert_eq!(
            ledger
                .remaining_for_slot(&main, true, true, "consumer")
                .expect("main ledger state"),
            Some(3)
        );
        assert_eq!(
            ledger
                .remaining_for_slot(&removed, true, true, "consumer")
                .expect("removed ledger state"),
            Some(1)
        );
        let detail = internal_detail(
            ledger
                .publish(main.clone(), 4, "producer")
                .expect_err("a live slot cannot be republished"),
        );
        assert!(detail.contains("earlier reader count was still live"));
        assert_eq!(
            ledger
                .remaining_for_slot(&main, true, true, "consumer")
                .expect("duplicate rejection preserves original count"),
            Some(3)
        );
    }

    #[test]
    fn reader_ledger_decrements_clones_then_removes_the_last_reader() {
        let key = NodeBufferKey::from(NodeIndex::new(9));
        let mut ledger = NodeBufferReaderLedger::default();
        ledger
            .publish(key.clone(), 3, "producer")
            .expect("three-reader publication");

        ledger
            .complete_clone(&key, "first")
            .expect("first shared scan completes");
        assert_eq!(
            ledger
                .remaining_for_slot(&key, true, true, "second")
                .expect("second reader sees the live slot"),
            Some(2)
        );
        ledger
            .complete_clone(&key, "second")
            .expect("second shared scan completes");
        assert_eq!(
            ledger
                .remaining_for_slot(&key, true, true, "last")
                .expect("last reader sees the original"),
            Some(1)
        );
        ledger
            .complete_last(&key, "last")
            .expect("last reader removes the generation");
        assert_eq!(
            ledger
                .remaining_for_slot(&key, false, false, "after")
                .expect("completed generation has no residue"),
            None
        );
    }
}

pub(crate) fn admit_node_buffer(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    spill_allowed: bool,
) -> Result<(), PipelineError> {
    let slot_key = key.into();
    let readers = published_reader_count(ctx, current_dag, &slot_key)?;
    admit_node_buffer_with_readers(
        ctx,
        node_name,
        slot_key,
        rows,
        puncts,
        spill_allowed,
        readers,
    )
}

/// Declare the structural readers for a producer slot that was materialized by
/// a specialized admission path (for example, adopted spill runs).
pub(crate) fn declare_node_buffer_readers(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
) -> Result<(), PipelineError> {
    let key = key.into();
    let readers = planned_materialized_reader_count(ctx, current_dag, &key)?;
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(key, readers, node_name)
}

/// Admit a slot whose reader set is established by a scope-local publication
/// rather than by all outgoing edges in the DAG. Route/Cull successor-local
/// slots and commit-time single-edge re-seeds use this path with one reader.
pub(crate) fn admit_node_buffer_with_readers(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    spill_allowed: bool,
    readers: usize,
) -> Result<(), PipelineError> {
    admit_owned_node_buffer_with_readers(
        ctx,
        node_name,
        key,
        NodeBufferAdmission {
            rows,
            puncts,
            prior: None,
        },
        spill_allowed,
        readers,
    )
}

/// Data precedes its prior charge so error and unused-output drops release
/// storage first. The token owns only its portion of the producer counter.
pub(crate) struct NodeBufferAdmission {
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    prior: Option<crate::executor::batch_handoff::StreamingReservation>,
}
impl NodeBufferAdmission {
    pub(crate) fn with_prior_owner(
        rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
        puncts: Vec<crate::executor::stream_event::Punctuation>,
        prior: Option<crate::executor::batch_handoff::StreamingReservation>,
    ) -> Self {
        Self {
            rows,
            puncts,
            prior,
        }
    }
    fn release_prior(&mut self) {
        drop(self.prior.take());
    }
    /// Charge `bytes` to `handle`, the slot that now owns these rows, taking
    /// them over from the prior owner in one step when there is one. Rows
    /// with no prior owner are new resident bytes: their charge grows the
    /// handle through the ledger, which on the walk reclaims first, and
    /// `false` means it still did not fit and nothing was charged.
    fn charge_to(&mut self, handle: &crate::pipeline::memory::ConsumerHandle, bytes: u64) -> bool {
        match self.prior.take() {
            Some(prior) => {
                prior.hand_over(handle, bytes);
                true
            }
            None => handle.try_grow(bytes).is_ok(),
        }
    }
}

pub(crate) fn admit_node_buffer_with_prior_owner(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    owned: NodeBufferAdmission,
    spill_allowed: bool,
) -> Result<(), PipelineError> {
    let key = key.into();
    let readers = published_reader_count(ctx, current_dag, &key)?;
    admit_owned_node_buffer_with_readers(ctx, node_name, key, owned, spill_allowed, readers)
}

fn admit_owned_node_buffer_with_readers(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    owned: NodeBufferAdmission,
    spill_allowed: bool,
    readers: usize,
) -> Result<(), PipelineError> {
    let slot_key = key.into();
    if readers == 0 {
        return Ok(());
    }
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&slot_key) || set.slots().is_registered(&slot_key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: node_name.to_string(),
            detail: format!(
                "node-buffer slot {slot_key:?} was republished without first discarding the previous slot"
            ),
        });
    }
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(slot_key.clone(), readers, node_name)?;
    match admit_node_buffer_inner(ctx, node_name, slot_key.clone(), owned, spill_allowed, None) {
        Ok(buffer) => {
            let replaced = ctx
                .walk_reclaim
                .borrow_mut()
                .slots_mut()
                .insert_buffer(slot_key.clone(), buffer)
                .is_some();
            if replaced {
                ctx.walk_reclaim
                    .borrow_mut()
                    .slots_mut()
                    .readers_mut()
                    .discard(&slot_key);
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: node_name.to_string(),
                    detail: format!(
                        "node-buffer slot {slot_key:?} changed during synchronous publication"
                    ),
                });
            }
            Ok(())
        }
        Err(error) => {
            let registration = {
                let mut set = ctx.walk_reclaim.borrow_mut();
                let slots = set.slots_mut();
                slots.readers_mut().discard(&slot_key);
                slots.remove_registration(&slot_key)
            };
            if let Some((id, handle)) = registration {
                handle.shrink(handle.bytes());
                ctx.memory_budget.unregister_consumer(id);
            }
            Err(error)
        }
    }
}

/// Admit a composition port Source's canonicalized rows while transferring
/// the materialization reservation already registered for the seeded body slot.
///
/// The registration keeps the same id and handle. Only its consumer wrapper
/// changes atomically from the transient, non-reclaimable form to the ordinary
/// spill-aware node-buffer form, so policy readers never observe an accounting
/// gap or a duplicate charge.
pub(crate) fn admit_node_buffer_transferred(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_name: &str,
    key: impl Into<NodeBufferKey>,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    reservation: TransientNodeBufferReservation,
) -> Result<(), PipelineError> {
    let slot_key = key.into();
    let spill_allowed = node_buffer_spill_allowed(current_dag, slot_key.node);
    let readers = published_reader_count(ctx, current_dag, &slot_key)?;
    if readers == 0 {
        return Ok(());
    }
    let occupied = {
        let set = ctx.walk_reclaim.borrow();
        set.slots().contains_buffer(&slot_key) || set.slots().is_registered(&slot_key)
    };
    if occupied {
        return Err(PipelineError::Internal {
            op: "executor",
            node: node_name.to_string(),
            detail: format!(
                "node-buffer slot {slot_key:?} was republished without first discarding the previous slot"
            ),
        });
    }
    ctx.walk_reclaim
        .borrow_mut()
        .slots_mut()
        .readers_mut()
        .publish(slot_key.clone(), readers, node_name)?;
    match admit_node_buffer_inner(
        ctx,
        node_name,
        slot_key.clone(),
        NodeBufferAdmission {
            rows,
            puncts,
            prior: None,
        },
        spill_allowed,
        Some(reservation),
    ) {
        Ok(buffer) => {
            let replaced = ctx
                .walk_reclaim
                .borrow_mut()
                .slots_mut()
                .insert_buffer(slot_key.clone(), buffer)
                .is_some();
            if replaced {
                ctx.walk_reclaim
                    .borrow_mut()
                    .slots_mut()
                    .readers_mut()
                    .discard(&slot_key);
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: node_name.to_string(),
                    detail: format!(
                        "node-buffer slot {slot_key:?} changed during synchronous publication"
                    ),
                });
            }
            Ok(())
        }
        Err(error) => {
            let registration = {
                let mut set = ctx.walk_reclaim.borrow_mut();
                let slots = set.slots_mut();
                slots.readers_mut().discard(&slot_key);
                slots.remove_registration(&slot_key)
            };
            if let Some((id, handle)) = registration {
                handle.shrink(handle.bytes());
                ctx.memory_budget.unregister_consumer(id);
            }
            Err(error)
        }
    }
}

/// The planned readers of every producer-owned materialized slot in one DAG
/// scope, and the name of every node in it, built once per scope.
#[derive(Default)]
pub(crate) struct PlannedNodeBufferReaders {
    /// One entry per reading edge, so the length is the slot's reader count.
    readers: HashMap<NodeBufferKey, Vec<Box<str>>>,
    node_names: HashMap<NodeIndex, Box<str>>,
}

impl PlannedNodeBufferReaders {
    fn count(&self, key: &NodeBufferKey) -> usize {
        self.readers.get(key).map_or(0, Vec::len)
    }

    /// What a spill of `key`'s slot needs from this scope's DAG: whether it
    /// may spill, and the keyed node's name its file bytes are reported
    /// under. `producer` names the node for the error when `key` is not in
    /// this scope.
    pub(crate) fn slot_spill(
        &self,
        key: &NodeBufferKey,
        spill_allowed: bool,
        producer: &str,
    ) -> Result<crate::pipeline::memory::walk::SlotSpill, PipelineError> {
        let node_name = self
            .node_names
            .get(&key.node)
            .ok_or_else(|| PipelineError::Internal {
                op: "executor",
                node: producer.to_string(),
                detail: format!(
                    "node-buffer slot {key:?} does not belong to the current DAG scope"
                ),
            })?;
        Ok(crate::pipeline::memory::walk::SlotSpill {
            spill_allowed,
            node_name: node_name.clone(),
        })
    }

    /// The label a slot's charge is reported under: the rows `producer`
    /// buffered for the nodes that read the slot, every distinct planned
    /// reader named on its own in planned order. A successor-local slot is
    /// read by the node it is keyed on; a slot with no planned reader (a
    /// composition body's terminal output) is read by the composition.
    pub(crate) fn slot_label(
        &self,
        producer: &str,
        key: &NodeBufferKey,
        composition_call_sites: &[String],
    ) -> clinker_plan::runtime_error::ConsumerLabel {
        // One entry per reading edge, so a node reading the slot over two
        // edges appears twice; the report names it once.
        let mut readers: Vec<String> = Vec::new();
        for name in self.readers.get(key).into_iter().flatten() {
            if !readers.iter().any(|reader| reader.as_str() == &**name) {
                readers.push(name.to_string());
            }
        }
        let to =
            clinker_plan::runtime_error::NonEmptyReaders::from_vec(readers).unwrap_or_else(|| {
                let reader = if let Some(keyed) = self.node_names.get(&key.node)
                    && &**keyed != producer
                {
                    keyed.to_string()
                } else if let Some(call_site) = composition_call_sites.last() {
                    call_site.clone()
                } else {
                    producer.to_string()
                };
                clinker_plan::runtime_error::NonEmptyReaders::one(reader)
            });
        clinker_plan::runtime_error::ConsumerLabel {
            node: producer.to_string(),
            surface: clinker_plan::runtime_error::MemorySurface::BufferedRows {
                from: producer.to_string(),
                to,
            },
        }
    }
}

/// Build the exact structural reader cardinality for every producer-owned
/// materialized slot in one O(V + E) pass per DAG scope.
///
/// Cross-region edges consume the separately parked/re-seeded generation, not
/// the producer's forward slot. Route and Cull also pre-fork simple
/// single-input consumers into successor-local slots, so only their
/// multi-input predecessor-slot readers contribute here.
pub(crate) fn planned_materialized_reader_counts(
    current_dag: &ExecutionPlanDag,
) -> PlannedNodeBufferReaders {
    use petgraph::visit::EdgeRef;

    let mut planned = PlannedNodeBufferReaders::default();
    for producer in current_dag.graph.node_indices() {
        planned
            .node_names
            .insert(producer, Box::from(current_dag.graph[producer].name()));
        let producer_preforks = matches!(
            current_dag.graph[producer],
            PlanNode::Route { .. } | PlanNode::Cull { .. }
        );
        for edge in current_dag
            .graph
            .edges_directed(producer, Direction::Outgoing)
        {
            let target = edge.target();
            if crosses_into_deferred_consumer(current_dag, producer, target)
                || (producer_preforks
                    && !crate::executor::cull_dispatch::reads_predecessor_slot(
                        &current_dag.graph[target],
                    ))
            {
                continue;
            }
            let key = NodeBufferKey::with_port(producer, edge.weight().producer_port.as_deref());
            planned
                .readers
                .entry(key)
                .or_default()
                .push(Box::from(current_dag.graph[target].name()));
        }
    }
    planned
}

/// How many reads a slot at `key` published in `current_dag` gets: its
/// planned readers, and for an output node of the running composition body
/// with none, the one harvest read of the scope driver, which no graph edge
/// represents. A body node whose every edge crosses into a deferred region
/// has no planned reader and is no output: its rows are parked for the
/// commit, and a slot published for it would never be read.
fn published_reader_count(
    ctx: &ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    key: &NodeBufferKey,
) -> Result<usize, PipelineError> {
    let readers = planned_materialized_reader_count(ctx, current_dag, key)?;
    let harvested = ctx.current_body_node_input_refs.is_some()
        && ctx
            .window_runtime
            .active_stack
            .last()
            .and_then(|body| ctx.composition_bodies.get(body))
            .is_some_and(|body| {
                body.output_port_to_node_idx
                    .values()
                    .any(|output| *output == key.node)
            });
    Ok(if readers == 0 && harvested {
        1
    } else {
        readers
    })
}

/// Read the precomputed publication cardinality in O(1), while failing loudly
/// if a slot key belongs to a different DAG scope.
fn planned_materialized_reader_count(
    ctx: &ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    key: &NodeBufferKey,
) -> Result<usize, PipelineError> {
    if current_dag.graph.node_weight(key.node).is_none() {
        return Err(PipelineError::Internal {
            op: "executor",
            node: format!("node-{}", key.node.index()),
            detail: format!("node-buffer slot {key:?} does not belong to the current DAG scope"),
        });
    }
    Ok(ctx.planned_node_buffer_readers.count(key))
}

/// Admit `rows` into a node-buffer slot of the walk reclaim set: in memory
/// when its charge fits and the arbitrator's soft threshold is not crossed,
/// on disk otherwise.
///
/// A fresh `NodeBufferConsumer` registers for the slot (or a composition
/// port's transferred reservation becomes one) and the slot's charge (the
/// rows' residue; their values are charged where they were allocated) is
/// grown through its handle. On the walk that growth first runs a reclaim
/// pass, which may spill other resident slots; the admitted slot is the
/// requester, so it is elected last and holds nothing yet.
///
/// The rows are spilled here, at their admission, when even then the charge
/// does not fit, or while the soft threshold is crossed
/// (`MemoryArbitrator::should_spill`, whose tripped branch also pauses and
/// resumes Sources on the charged total). They go to one `SpillFile`
/// through [`node_buffer_spill::spill_node_buffer`], releasing the values
/// they hold, and the file is charged to the disk quota; an over-quota total
/// surfaces `PipelineError::SpillCapExceeded` (E320), a disk-cap error kept
/// distinct from the memory E310. A slot is never refused for memory: every
/// published slot may spill.
fn admit_node_buffer_inner(
    ctx: &mut ExecutorContext<'_>,
    node_name: &str,
    slot_key: NodeBufferKey,
    mut owned: NodeBufferAdmission,
    spill_allowed: bool,
    transferred_reservation: Option<TransientNodeBufferReservation>,
) -> Result<NodeBuffer, PipelineError> {
    let slot_spill =
        ctx.planned_node_buffer_readers
            .slot_spill(&slot_key, spill_allowed, node_name)?;
    let bytes = transferred_reservation
        .as_ref()
        .map(TransientNodeBufferReservation::bytes)
        .unwrap_or_else(|| {
            estimate_node_buffer_unaccounted_bytes(&owned.rows, &ctx.allocation_resources)
        });
    // Register a NodeBufferConsumer with the pipeline-scoped
    // arbitrator for every slot admission. The handle's `bytes`
    // counter seeds to the admitted byte estimate so the consumer's
    // current_usage immediately reflects the slot's footprint at
    // policy-poll time. `can_back_pressure` is a by-design constant
    // false: the slot is materialized synchronously on this walk
    // thread, so there is no separate producer thread to park, and
    // spill is the only lever that relieves its memory — see
    // `NodeBufferConsumer` for the full rationale. Streaming the
    // inter-stage edges that stay materialized today (#301) is where a
    // producer thread — and any pause-based back-pressure — would
    // eventually come from. The Priority policy ranks node_buffer
    // consumers first among spill candidates (priority 0).
    //
    // A prior registration at the same slot (re-admit after partial
    // discharge — e.g. the post-recompute aggregate emit path)
    // unregisters first so the arbitrator's registry holds exactly
    // one wrapper per live slot.
    let (consumer_id, handle, admitted) = if let Some(reservation) = transferred_reservation {
        let (consumer_id, handle) = reservation.into_registration();
        let replacement = Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
            handle.clone(),
        ));
        if ctx
            .memory_budget
            .replace_consumer(consumer_id, replacement)
            .is_none()
        {
            // The RAII owner was consumed above, so explicitly zero and remove
            // the id on this invariant failure. `unregister_consumer` is safe
            // even when the missing-id result reflects a concurrently removed
            // final snapshot.
            handle.shrink(handle.bytes());
            ctx.memory_budget.unregister_consumer(consumer_id);
            return Err(PipelineError::Internal {
                op: "executor",
                node: node_name.to_string(),
                detail: "composition port node-buffer reservation was not registered during ownership transfer"
                    .to_string(),
            });
        }
        // The reservation already holds the slot's bytes charged.
        (consumer_id, handle, true)
    } else {
        let previous = ctx
            .walk_reclaim
            .borrow_mut()
            .slots_mut()
            .remove_registration(&slot_key);
        if let Some((prev_id, _)) = previous {
            ctx.memory_budget.unregister_consumer(prev_id);
        }
        // Registered empty: the slot's bytes are charged below, taken over
        // from the rows' prior owner in one step when they have one.
        let handle = crate::pipeline::memory::ConsumerHandle::new();
        let label = ctx.planned_node_buffer_readers.slot_label(
            node_name,
            &slot_key,
            &ctx.composition_call_sites,
        );
        let consumer_id = ctx.memory_budget.register_node_consumer(
            Arc::new(crate::executor::node_buffer::NodeBufferConsumer::new(
                handle.clone(),
            )),
            handle.clone(),
            label,
        )?;
        let admitted = owned.charge_to(&handle, bytes);
        (consumer_id, handle, admitted)
    };
    ctx.walk_reclaim.borrow_mut().slots_mut().register(
        slot_key,
        (consumer_id, handle.clone()),
        slot_spill,
    );
    // Establish the NodeBuffer owner first, then release any prior producer
    // portion still held before the pressure poll.
    owned.release_prior();
    let NodeBufferAdmission { rows, puncts, .. } = owned;
    debug_assert!(
        spill_allowed,
        "every published materialized node-buffer slot must be spill-eligible"
    );
    // Polled whether or not the charge fit: its tripped branch is also where
    // Sources pause and resume on the charged total.
    let soft_threshold_crossed = ctx.memory_budget.should_spill();
    if admitted && !soft_threshold_crossed {
        return Ok(NodeBuffer::memory_from_records_and_puncts(rows, puncts));
    }
    // Resolve the spill compression mode against this slot's schema width and
    // the run's batch size, so the file's on-disk format matches what
    // `--explain` projects. `auto` skips LZ4 on narrow/short batches where the
    // per-frame fixed cost outweighs the savings.
    let column_count = rows
        .first()
        .map(|(r, _)| r.schema().column_count())
        .unwrap_or(0);
    let compress = ctx
        .spill_compress
        .resolve_for_schema(column_count, ctx.batch_size as u64);
    match crate::executor::node_buffer_spill::spill_node_buffer(
        rows,
        Some(ctx.spill_root_path.as_ref()),
        compress,
    )? {
        Some((file, count)) => {
            // Rows are now on disk; the in-memory portion of this slot
            // is zero. The handle reflects the operator's live state
            // for the arbitrator's pull-mode `current_usage` —
            // Velox's "reclaimable ≠ held" point.
            handle.shrink(handle.bytes());
            let file_bytes = std::fs::metadata(file.path()).map(|m| m.len()).unwrap_or(0);
            if ctx.memory_budget.record_spill_bytes(node_name, file_bytes) {
                return Err(PipelineError::spill_cap_exceeded(
                    node_name,
                    ctx.memory_budget.max_spill_bytes(),
                    file_bytes,
                    ctx.memory_budget.cumulative_spill_bytes(),
                ));
            }
            Ok(NodeBuffer::Spilled {
                chunks: vec![(file, count)],
                pending_puncts: puncts,
            })
        }
        None => Ok(NodeBuffer::memory_from_records_and_puncts(
            Vec::new(),
            puncts,
        )),
    }
}

/// Hand an operator's already-produced output rows to a downstream
/// streaming `Output` thread over the bounded crossbeam channel `sender`,
/// in `batch_size`-event batches, instead of admitting the whole stage to
/// a charged `node_buffers` slot.
///
/// The callers (single-branch Route, non-fused Merge, streaming-strategy
/// Aggregate, inline Combine probe) have each already materialized their
/// full output in the `rows` Vec by the time they reach this handoff, so
/// this does NOT bound the producer's working set to one batch — `rows`
/// still holds the whole result. What it saves over the materialized path
/// is the *second* full copy: the result is streamed straight to the
/// writer thread rather than admitted to a `node_buffers` slot that would
/// charge the memory budget, become spill-eligible, and be re-drained by
/// the Output arm. The writer thread also overlaps with the next topo
/// node's work. (The fused Source→Transform→Output and fused
/// Merge.interleave paths are the true one-batch-bounded streamers; they
/// pull record-by-record off a live channel and never build a full result
/// Vec — they do not call this helper.)
///
/// Each record is pushed through an [`EventBatcher`] sized at
/// `batch_size`; a full batch is routed through `charge` — the slot's
/// [`crate::executor::batch_handoff::StreamingChargeHandle`] — which
/// `add_bytes` the batch's footprint to the slot's arbitrator wrapper,
/// optionally spills the batch to disk on a soft-threshold trip (when the
/// slot has a single drain consumer), and then sends the events to the
/// writer thread. The writer discharges each record on drain, so the live
/// charge is "batches in flight," never the whole stage. The bounded
/// `send` inside the charge handle is the back-pressure pivot — a slow
/// writer stalls this producer and lets upstream channels fill.
/// Punctuations follow the records (a terminal `Output` consumes
/// punctuations, so their relative position past the records is immaterial
/// to the sink, and the within-records order — the FIFO the writer
/// observes — is preserved by the batcher's append-only cut). Callers
/// reach this only when [`super::certify_streaming_edge`] certified the
/// producer roots no window and tees to no deferred region, so no
/// materialized-tail bookkeeping is skipped that a downstream stage
/// depends on.
pub(crate) fn stream_linear_producer_emit(
    sender: &crate::executor::stream_hop::HopSender,
    batch_size: usize,
    node_name: &str,
    rows: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    puncts: Vec<crate::executor::stream_event::Punctuation>,
    charge: &crate::executor::batch_handoff::StreamingChargeHandle,
) -> Result<(), PipelineError> {
    let mut batcher = crate::executor::batch_handoff::EventBatcher::new(
        batch_size,
        |batch: crate::executor::batch_handoff::EventBatch| -> Result<(), PipelineError> {
            charge.charge_and_route(
                batch,
                |event: crate::executor::stream_event::StreamEvent| {
                    sender
                        .send(crate::executor::stream_hop::HopMessage::Event(event))
                        .map_err(|_| PipelineError::Internal {
                            op: "executor",
                            node: node_name.to_string(),
                            detail: String::from(
                                "streaming Sink writer task dropped its receiver before \
                             the streaming producer arm finished",
                            ),
                        })
                },
            )
        },
    );
    for (record, rn) in rows {
        batcher.push_record(record, rn)?;
    }
    for punct in puncts {
        batcher.push_punctuation(punct)?;
    }
    batcher.finish()
}

/// Build the engine-stamped tail mapping for a Source's plan-time
/// target schema: `(target_index, source_field_name)` per
/// `$ck.<field>` shadow column. Resolved once per Source so the
/// per-record canonicalize call does a single name-to-index lookup
/// against the reader schema instead of re-scanning the target's
/// `field_metadata` every record.
///
/// Aggregate-emitted synthetic CK columns are stamped at aggregate
/// finalize, not at source ingest. The `$widened` sidecar is filled
/// by `CoercingReader` from input-record keys, not by name-based
/// mapping from the reader. `$source.file` and `$source.name` are
/// stamped at ingest into the record's value vector directly, so
/// they flow through canonicalize via the per-name copy loop in
/// `canonicalize_to_source_schema` rather than this engine-stamp
/// tail.
pub(crate) fn build_engine_stamped_tail(target: &SharedStorage<Schema>) -> Vec<(usize, Box<str>)> {
    (0..target.column_count())
        .filter_map(|i| match target.field_metadata(i) {
            Some(clinker_record::FieldMetadata::SourceCorrelation { source_field }) => {
                Some((i, Box::<str>::from(source_field.as_ref())))
            }
            Some(clinker_record::FieldMetadata::AggregateGroupIndex { .. })
            | Some(clinker_record::FieldMetadata::WidenedSidecar)
            | Some(clinker_record::FieldMetadata::SourceFile)
            | Some(clinker_record::FieldMetadata::SourceName)
            | Some(clinker_record::FieldMetadata::SourceEventTime)
            | Some(clinker_record::FieldMetadata::ReshapeAudit)
            | None => None,
        })
        .collect()
}

/// Canonicalize a record produced by an ingest reader (or a body-
/// port seeded record) onto a Source's plan-time `SharedStorage<Schema>` so
/// every downstream operator hits the `SharedStorage::ptr_eq` fast path on the
/// first record. Used by both the legacy Source dispatch arm and the
/// `Merge.interleave` fusion that consumes Source receivers directly.
///
/// Build target-positional values by name lookup from the reader's
/// record. Admits both narrower readers (extra target slots are
/// engine-stamped — `$ck.<field>` filled by the snapshot stamp loop;
/// `$widened` left `Null` when absent on the reader) and wider
/// readers (e.g. composition-body port-sources whose port schema is
/// a subset of the parent producer's auto_widen-extended schema —
/// sidecar columns the body never declared simply do not get copied
/// through).
///
/// The integrity contract: every user-declared column on the target
/// appears under the same name on the reader, OR the target column
/// is engine-stamped (filled here) or `$widened` (copied if reader
/// has it, `Null` otherwise).
pub(crate) fn canonicalize_to_source_schema(
    r: &Record,
    target: &SharedStorage<Schema>,
    engine_stamped: &[(usize, Box<str>)],
) -> Record {
    if SharedStorage::ptr_eq(r.schema(), target) {
        return r.clone();
    }
    let reader = r.schema();
    let reader_vals = r.values();
    let mut values: Vec<Value> = Vec::with_capacity(target.column_count());
    for (target_idx, target_name) in target.columns().iter().enumerate() {
        if let Some(src_idx) = reader.index(target_name) {
            values.push(reader_vals[src_idx].clone());
        } else {
            debug_assert!(
                target.field_metadata(target_idx).is_some(),
                "target column {target_name:?} absent on reader and \
                 not engine-stamped — reader: {:?}, target: {:?}",
                reader.columns(),
                target.columns(),
            );
            values.push(Value::Null);
        }
    }
    // Stamp the engine-stamped CK tail at ingest: each
    // `$ck.<field>` slot captures the user-declared field's value
    // here, before any downstream Transform can rewrite it. Frozen-
    // identity semantics flow through the schema column for the
    // rest of the DAG.
    for (target_idx, source_field) in engine_stamped {
        if let Some(src_idx) = reader.index(source_field) {
            values[*target_idx] = reader_vals[src_idx].clone();
        }
    }
    let mut out = Record::new(target.clone(), values);
    // Canonicalization reshapes the schema but the record is the same
    // document's row — carry its envelope context forward so
    // `$doc.<section>.<field>` resolves on the canonicalized record.
    out.set_doc_ctx(r.doc_ctx().clone());
    out
}

/// Seed declared and channel-supplied `$source.<key>` defaults for
/// the `(source, file_arc)` slot of this record. First observation
/// of a new file Arc grabs the stable context's write lock and
/// seeds; subsequent records skip the lock via the per-source
/// `source_vars_seeded_files` set.
///
/// Errors propagate as `PipelineError::Internal` if the stable
/// context's `RwLock` is poisoned — non-recoverable.
pub(crate) fn seed_source_vars_for_record(
    ctx: &mut ExecutorContext<'_>,
    source_name: &str,
    record: &Record,
) -> Result<(), PipelineError> {
    if ctx.declared_source_defaults.is_empty() && !ctx.channel_source_vars.contains_key(source_name)
    {
        return Ok(());
    }
    let Some(file_path) = source_file_path_of(record) else {
        return Ok(());
    };
    let seen = ctx
        .source_vars_seeded_files
        .entry(source_name.to_string())
        .or_default();
    let file_arc: Arc<str> = Arc::from(file_path);
    if !seen.insert(Arc::clone(&file_arc)) {
        return Ok(());
    }
    let mut map = ctx
        .stable
        .source_vars
        .write()
        .map_err(|_| PipelineError::Internal {
            op: "executor",
            node: source_name.to_string(),
            detail: "stable source_vars RwLock poisoned".to_string(),
        })?;
    let entry = map.entry(file_arc).or_default();
    for (k, v) in ctx.declared_source_defaults {
        entry.entry(k.clone()).or_insert_with(|| v.clone());
    }
    if let Some(ch) = ctx.channel_source_vars.get(source_name) {
        for (k, v) in ch {
            entry.insert(k.clone(), v.clone());
        }
    }
    Ok(())
}

/// Build node-rooted window runtimes for every IndexSpec rooted at
/// `upstream_idx` in the current DAG, after that operator has finalized
/// its emit buffer. Called from the upstream operator's dispatch arm
/// (Aggregation, Combine, Transform-with-schema-change, Merge,
/// Composition) — anything that may produce rows feeding a node-rooted
/// window. `Sort` and `Route` are pass-through and do not finalize
/// windows here; rooting walks past them at lowering time.
///
/// `rows` is the buffer the upstream operator just produced. The arena
/// projects each row onto the spec's `arena_fields` against the spec's
/// `anchor_schema` (which equals the upstream operator's
/// `output_schema` at lowering time). The arena and SecondaryIndex are
/// inserted into `ctx.window_runtime` at the exact compiled body key when a
/// body is active, otherwise into the top-level slot.
pub(crate) fn finalize_node_rooted_windows(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    upstream_idx: NodeIndex,
    rows: &[(Record, crate::executor::stream_event::SourceRowId)],
) -> Result<(), PipelineError> {
    use crate::executor::window_runtime::WindowRuntime;
    use crate::pipeline::arena::Arena;
    use crate::pipeline::index::SecondaryIndex;
    use clinker_plan::plan::index::PlanIndexRoot;
    use clinker_record::RecordStorage;

    for (idx, spec) in current_dag.indices_to_build.iter().enumerate() {
        let plan_anchor = match &spec.root {
            PlanIndexRoot::Node {
                upstream,
                anchor_schema,
            } if *upstream == upstream_idx => anchor_schema,
            _ => continue,
        };
        // The plan-time `anchor_schema` is the upstream operator's
        // full `output_schema`. The forward pass invokes this helper
        // with rows carrying that exact `SharedStorage<Schema>`, so projection
        // by `anchor_schema.index(field)` lands on the right value
        // slots. The commit-pass deferred-region path invokes the
        // helper with NARROW rows (column-pruned to
        // `region.buffer_schema`), which carry their own `SharedStorage<Schema>`
        // — projecting against the wide plan-anchor would index off
        // the end / into the wrong slot. Whenever the actual rows
        // carry a different column count than the plan-anchor, drop
        // back to the rows' own schema so projection indexes match
        // the value vector. Empty `rows` keeps the plan-anchor (no
        // narrowing observed) so the resulting empty arena still
        // pins the canonical column set.
        let anchor_schema = match rows.first() {
            Some((rec, _)) if rec.schema().column_count() != plan_anchor.column_count() => {
                rec.schema()
            }
            _ => plan_anchor,
        };
        let arena_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::ArenaBuild);
        let arena =
            Arena::from_records(rows, &spec.arena_fields, anchor_schema, &ctx.memory_budget)
                .map_err(|e| {
                    e.into_pipeline_error(
                        current_dag.graph[upstream_idx].name(),
                        &ctx.memory_budget,
                    )
                })?;
        let arena_len = arena.record_count();
        ctx.collector
            .record(arena_timer.finish(arena_len, arena_len));

        // Register the arena with the pipeline-scoped arbitrator so its
        // projected footprint flows through pull-mode attribution
        // (`sum_consumer_usage`) like every other memory-touching
        // operator. The handle is seeded once from the arena's measured
        // bytes — the arena is immutable after this point, so a single
        // absolute write suffices. A re-build at the same slot (commit-
        // pass deferred-region replay overwrites the slot each
        // iteration) unregisters the stale wrapper first so the registry
        // holds exactly one entry per live arena slot.
        if let Some((stale_id, _)) = ctx.window_arena_consumer_ids.remove(&idx) {
            ctx.memory_budget.unregister_consumer(stale_id);
        }
        let arena_handle = crate::pipeline::memory::ConsumerHandle::new();
        arena_handle.set_bytes(arena.estimated_bytes() as u64);
        let arena_consumer_id = ctx.memory_budget.register_node_consumer(
            Arc::new(crate::pipeline::arena::ArenaConsumer::new(
                arena_handle.clone(),
            )),
            arena_handle.clone(),
            clinker_plan::runtime_error::ConsumerLabel {
                node: current_dag.graph[upstream_idx].name().to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::WindowIndex,
            },
        )?;
        ctx.window_arena_consumer_ids
            .insert(idx, (arena_consumer_id, arena_handle));

        // Node-rooted arenas project from already-coerced upstream output
        // Records — the upstream operator's plan-time `output_schema` is the
        // canonical type table, so every group-by value already arrives
        // pre-typed and the group key needs no per-field type pin.
        let index_name = format!(
            "node({}):{}",
            current_dag.graph[upstream_idx].name(),
            spec.group_by.join(","),
        );
        let index_timer = stage_metrics::StageTimer::new(stage_metrics::StageName::IndexBuild {
            name: index_name,
        });
        let mut secondary_index = SecondaryIndex::build(&arena, &spec.group_by).map_err(|e| {
            PipelineError::Compilation {
                transform_name: String::new(),
                messages: vec![e.to_string()],
            }
        })?;
        ctx.collector
            .record(index_timer.finish(arena_len, arena_len));

        // Per-partition sort. Source-declared `already_sorted` does not
        // apply to a node-rooted arena: upstream emit order is the
        // partition's underlying order, which the windowed evaluator
        // sees normalized via this sort. lag/lead determinism over
        // hash-aggregate non-deterministic emit comes from this step.
        if !spec.already_sorted {
            // The fields are resolved once per window against the arena's
            // schema; every partition reads them by position and allocates
            // nothing of its own.
            let order = crate::pipeline::sort_key::ResolvedSortKeys::for_order_fields(
                &spec.sort_by,
                arena.schema(),
            );
            for partition in secondary_index.groups.values_mut() {
                if !crate::pipeline::sort::is_sorted(&arena, partition, &order) {
                    crate::pipeline::sort::sort_partition(&arena, partition, &order);
                }
            }
        }

        let runtime = WindowRuntime {
            arena: Arc::new(arena),
            index: Arc::new(secondary_index),
        };
        if let Some(body_id) = ctx.window_runtime.active_stack.last().copied() {
            let body =
                ctx.composition_bodies
                    .get(&body_id)
                    .ok_or_else(|| PipelineError::Internal {
                        op: "executor",
                        node: current_dag.graph[upstream_idx].name().to_string(),
                        detail: format!("active composition body {body_id:?} is missing"),
                    })?;
            let input_root = current_dag.graph[upstream_idx].id();
            let keys: Vec<_> = body
                .window_bindings
                .values()
                .filter(|binding| binding.index == idx && binding.key.input_root == input_root)
                .map(|binding| binding.key)
                .collect();
            if keys.is_empty() {
                return Err(PipelineError::Internal {
                    op: "executor",
                    node: current_dag.graph[upstream_idx].name().to_string(),
                    detail: format!(
                        "body window slot {idx} has no exact binding for input root {input_root}"
                    ),
                });
            }
            for key in keys {
                ctx.window_runtime.install_body(key, runtime.clone());
            }
        } else if !ctx.window_runtime.install_top(idx, runtime) {
            return Err(PipelineError::Internal {
                op: "executor",
                node: current_dag.graph[upstream_idx].name().to_string(),
                detail: format!(
                    "node-rooted window slot {idx} out of bounds; \
                     plan.indices_to_build size and runtime registry size diverged"
                ),
            });
        }
    }
    Ok(())
}

/// Streaming handoff bundle for the fused `Merge.interleave` arm: the
/// bounded-channel sender to the writer thread, the slot's per-batch
/// charge handle, and the flush batch size. Present only when a single
/// streaming-eligible Output downstream of the Merge installed its sender;
/// absent on the materialized path (the arm accumulates a full `merged`
/// Vec instead). Bundled into one struct so the arm's signature stays
/// under the argument-count lint.
pub(crate) struct MergeStreamHandoff<'a> {
    pub(crate) sender: crate::executor::stream_hop::HopSender,
    pub(crate) charge: &'a crate::executor::batch_handoff::StreamingChargeHandle,
    pub(crate) batch_size: usize,
}

/// Materialized result of the fused `Merge.interleave` arm: the merged
/// records on the Merge's output schema and the document boundaries the
/// arm reconciled across its Source inputs. Both empty on the streaming
/// path (records and boundaries went out the bounded channel instead);
/// on the materialized path the caller admits both into the node buffer,
/// boundaries trailing the records.
pub(crate) struct FusedMergeOutput {
    pub(crate) records: Vec<(Record, crate::executor::stream_event::SourceRowId)>,
    pub(crate) puncts: Vec<crate::executor::stream_event::Punctuation>,
    pub(crate) records_emitted: u64,
}

/// Drive the fused `Merge.mode: interleave` arm when every direct
/// predecessor is a `PlanNode::Source` whose receiver is parked in
/// `ctx.source_records`. Takes ownership of each predecessor's
/// crossbeam `Receiver`, runs a fair `crossbeam_channel::Select` over
/// them, applies the same per-record pipeline the non-fused Source arm
/// runs (canonicalize onto the source's plan-time schema, seed
/// `$record.<key>` defaults, seed `$source.<key>` defaults per
/// `(source, file_arc)`, advance the per-source running counter), and
/// re-canonicalizes each emitted record onto the Merge's output schema.
///
/// Live back-pressure semantic: a slow upstream Source's ingest thread
/// does not delay peer Source records from being consumed off their
/// bounded channel. `Select::select` blocks the merge thread (no busy
/// spin) until some receiver has a message or is disconnected, then
/// returns one ready operation; among several ready peers crossbeam
/// picks at random, and registering from a per-iteration rotating
/// cursor offset keeps the choice round-robin-fair so no predecessor
/// monopolizes the schedule.
///
/// This fused path runs UNSEEDED only — seeded interleaves
/// (`interleave_seed: Some(n)`) take the non-fused Merge arm, whose
/// `fastrand`-driven deterministic order is unaffected by this rewrite.
/// Unseeded interleave is arrival-order-driven by contract, which
/// crossbeam's randomized ready-pick matches; no snapshot/baseline test
/// asserts a specific order on this path.
///
/// Document-boundary punctuations arriving on the per-Source channels are
/// collected as records stream through, then reconciled once at close via
/// [`crate::executor::stream_event::reconcile_document_boundaries`] — the
/// same cross-input fold the non-fused Merge arm runs: one `DocumentOpen`
/// per document on first sighting, one `DocumentClose` once every input
/// that opened a document has closed it. A fused Merge's predecessors are
/// all Sources with independently minted `DocumentId`s, so in practice
/// each document is carried by one input and the fold is a pass-through
/// dedup; running it anyway keeps the fused and non-fused arms on one
/// boundary contract. The reconciled boundaries trail the records,
/// matching the non-fused arm's tail emission — a downstream
/// document-scoped operator (per-document Aggregate flush, Output
/// finalize) then observes each boundary exactly once.
///
/// `streaming` is `Some` iff the executor matched a fused
/// `Merge.interleave → single Output` chain against the streaming
/// eligibility predicate (issue #72). In streaming mode this function
/// pushes each canonicalized record through the bounded channel instead
/// of accumulating into a Vec, applies live back-pressure end-to-end
/// (writer slow → Merge `send` blocks → Sources' channels fill →
/// ingest threads block), emits the reconciled boundaries through the
/// same channel at the tail, and returns an empty [`FusedMergeOutput`]
/// at close. In materialized mode (`None`) the returned
/// [`FusedMergeOutput`] carries the accumulated records and the
/// reconciled boundaries, which the Merge arm admits into `node_buffers`
/// for downstream consumers.
pub(crate) fn merge_fused_interleave(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    merge_name: &str,
    sorted_preds: &[NodeIndex],
    merge_output_schema: Option<&SharedStorage<Schema>>,
    streaming: Option<MergeStreamHandoff<'_>>,
) -> Result<FusedMergeOutput, PipelineError> {
    // Per-predecessor state: the source's plan-time schema, its
    // engine-stamped tail mapping, its `Arc<str>` name (used for
    // the per-source running counter and the
    // `source_count_per_source` finalize stamp). Held in
    // declaration order matching `sorted_preds`.
    struct PredState {
        source_name_arc: Arc<str>,
        source_name_string: String,
        source_schema: Option<SharedStorage<Schema>>,
        engine_stamped: Vec<(usize, Box<str>)>,
    }

    let mut states: Vec<PredState> = Vec::with_capacity(sorted_preds.len());
    let mut receivers: Vec<
        Option<crossbeam_channel::Receiver<crate::executor::source_stream::SourceStreamEvent>>,
    > = Vec::with_capacity(sorted_preds.len());
    for pred in sorted_preds {
        let PlanNode::Source { name, .. } = &current_dag.graph[*pred] else {
            return Err(PipelineError::Internal {
                op: "executor",
                node: merge_name.to_string(),
                detail: format!(
                    "fused Merge.interleave reached non-Source predecessor at \
                     NodeIndex {pred:?} — fusion classifier diverged from runtime",
                ),
            });
        };
        let rx =
            ctx.source_records
                .remove(name.as_str())
                .ok_or_else(|| PipelineError::Internal {
                    op: "executor",
                    node: merge_name.to_string(),
                    detail: format!(
                        "fused Merge.interleave: predecessor Source {name:?} has no \
                     receiver in ctx.source_records — Source arm already consumed it?",
                    ),
                })?;
        let source_schema = current_dag.graph[*pred].stored_output_schema().cloned();
        let engine_stamped: Vec<(usize, Box<str>)> = source_schema
            .as_ref()
            .map(build_engine_stamped_tail)
            .unwrap_or_default();
        states.push(PredState {
            source_name_arc: Arc::from(ctx.qualified_node_name(name).into_owned()),
            source_name_string: name.clone(),
            source_schema,
            engine_stamped,
        });
        receivers.push(Some(rx));
    }

    let merge_schema_arc = merge_output_schema.cloned();
    let has_record_seed = !ctx.record_var_seed.is_empty();
    let mut merged: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    // Document-boundary punctuations arriving on the Source channels collect
    // here and reconcile once at close, mirroring the non-fused Merge arm's
    // collect-then-dedup pass. Punctuations are O(1) per document, so this
    // stays tiny next to the record stream.
    let mut collected_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
    // Streaming-mode batch accumulator: records collect into one
    // `EventBatch` and flush through the slot's charge handle once the
    // batch fills, so the fused Merge participates in per-batch arbitrator
    // accounting (and one-batch soft-threshold spill) exactly like the
    // other streaming arms. `None` in materialized mode (`merged`
    // accumulates the whole result instead).
    let batch_size = streaming.as_ref().map_or(1, |s| s.batch_size.max(1));
    let mut stream_batch: Option<crate::executor::batch_handoff::EventBatch> = streaming
        .as_ref()
        .map(|_| crate::executor::batch_handoff::EventBatch::with_capacity(batch_size));
    let mut per_source_counts: Vec<u64> = vec![0; receivers.len()];
    // Round-robin start cursor rotated each iteration so no
    // predecessor monopolizes the schedule when several are ready.
    // Seeded interleaves (`interleave_seed: Some(_)`) take the
    // non-fused path so their fastrand-driven determinism survives;
    // this fused path runs unseeded only.
    let mut cursor: usize = 0;

    // Each iteration: build a fresh `Select`, register every still-
    // active receiver starting from the rotating cursor offset (so
    // registration order rotates and crossbeam's random ready-pick
    // stays round-robin-fair across iterations), block on `select()`
    // (parks the thread — no busy spin — until some receiver has a
    // message or is disconnected), then map the chosen operation back
    // to its predecessor index. A source's `Ended` closes its slot inside
    // the same select loop; a disconnected channel surfaces as a ready op
    // whose `recv` returns `Err`, which fails the run.
    //
    // Flush one accumulated streaming batch through the slot's charge
    // handle: `add_bytes` its footprint, optionally one-batch spill on a
    // soft-threshold trip, then send each event over the bounded channel.
    // Borrows only the streaming sender, the charge handle, and the merge
    // name (never `ctx`), so it composes with the loop's `&mut ctx` work.
    let flush_stream_batch =
        |batch: crate::executor::batch_handoff::EventBatch| -> Result<(), PipelineError> {
            let Some(handoff) = streaming.as_ref() else {
                return Ok(());
            };
            handoff.charge.charge_and_route(
                batch,
                |event: crate::executor::stream_event::StreamEvent| {
                    handoff
                        .sender
                        .send(crate::executor::stream_hop::HopMessage::Event(event))
                        .map_err(|_| PipelineError::Internal {
                            op: "executor",
                            node: merge_name.to_string(),
                            detail: String::from(
                                "streaming Sink writer task dropped its receiver \
                             before the Merge arm finished",
                            ),
                        })
                },
            )
        };
    // Resume-on-entry + active-exemption for EVERY predecessor Source: the
    // `select()` below can block on any of them, so all must be exempt from a
    // mid-walk pause and unparked if a prior round paused them. Missing even
    // one reinstates the deadlock — `Select` would block on a paused source
    // whose ingest thread never refills its channel. Each source's
    // `release_source_consumer` at close clears its own flag.
    for state in &states {
        ctx.activate_source_for_drain(&state.source_name_string);
    }
    let n = receivers.len();
    let mut streamed_records: u64 = 0;
    let loop_result: Result<(), PipelineError> = (|| {
        loop {
            // Honor cooperative shutdown at the chunk boundary before blocking on
            // the next `select()`. Without this poll a long fused
            // Merge.interleave -> streaming-Output stream ignores a tripped token
            // and runs to natural EOF, blowing the shutdown-latency bound that the
            // non-fused operator loops already respect.
            ctx.check_shutdown()?;
            let start = {
                let s = if n == 0 { 0 } else { cursor % n };
                cursor = cursor.wrapping_add(1);
                s
            };
            let mut sel = crossbeam_channel::Select::new();
            // Map each registered select operation index back to its
            // predecessor index.
            let mut op_to_pred: Vec<usize> = Vec::with_capacity(n);
            for offset in 0..n {
                let i = (start + offset) % n;
                if let Some(rx) = receivers[i].as_ref() {
                    sel.recv(rx);
                    op_to_pred.push(i);
                }
            }
            if op_to_pred.is_empty() {
                // Every source closed.
                break;
            }
            // Publish the staged tail before blocking. This loop has no
            // record-count boundary of its own, so without this a fused
            // interleave over several sources would report a frozen count for
            // its whole run and jump only as each source closed — the stalled
            // reading this counter exists to rule out.
            let oper = match sel.try_select() {
                Ok(ready) => ready,
                Err(_) => {
                    publish_record_progress(ctx);
                    sel.select()
                }
            };
            let op_index = oper.index();
            let i = op_to_pred[op_index];
            // Complete the chosen operation on its receiver. `Err(RecvError)`
            // means that source's channel disconnected (all senders dropped);
            // `ok()` hands it to `consume_source_event` as `None`, a failure.
            let item: Option<crate::executor::source_stream::SourceStreamEvent> = oper
                .recv(
                    receivers[i]
                        .as_ref()
                        .expect("select op_index maps to an active receiver"),
                )
                .ok();
            // A document-boundary punctuation off a Source channel is collected
            // for the close-time reconcile rather than forwarded inline; only
            // records flow into the per-record pipeline below.
            let consumed = consume_source_event(ctx, &states[i].source_name_arc, item)?;
            let item: Option<(Record, crate::executor::stream_event::SourceRowId)> = match consumed
            {
                ConsumedSourceEvent::Record(record, row_id) => Some((record, row_id)),
                ConsumedSourceEvent::Rejected => {
                    per_source_counts[i] += 1;
                    continue;
                }
                ConsumedSourceEvent::Punctuation(p) => {
                    // A structural-count close condemns its whole file; mark it
                    // failed before the reconcile so the Output arm's per-file
                    // buffer rejects every already-streamed record of the file.
                    crate::executor::document_dlq::mark_structural_reject_if_present(
                        ctx,
                        &p,
                        &states[i].source_name_arc,
                    )?;
                    collected_puncts.push(p);
                    continue;
                }
                ConsumedSourceEvent::Population => continue,
                ConsumedSourceEvent::Ended => None,
            };
            match item {
                Some((record, rn)) => {
                    let state = &states[i];
                    let mut rec = match state.source_schema.as_ref() {
                        Some(target) => {
                            canonicalize_to_source_schema(&record, target, &state.engine_stamped)
                        }
                        None => record,
                    };
                    if has_record_seed {
                        rec.seed_record_vars(ctx.record_var_seed);
                    }
                    seed_source_vars_for_record(ctx, &state.source_name_string, &rec)?;
                    per_source_counts[i] += 1;
                    // Re-canonicalize onto the Merge's output schema so
                    // downstream operators hit `Arc::ptr_eq` regardless of which
                    // Source produced the record. The rebuild carries the
                    // record's document context across, so a downstream
                    // per-document operator still buckets each row by the
                    // document its Source opened — otherwise the rebuilt row
                    // would carry the synthetic sentinel id and every document's
                    // `DocumentClose` would flush an empty bucket.
                    if let Some(merge_schema) = merge_schema_arc.as_ref() {
                        check_input_schema(
                            merge_schema,
                            rec.schema(),
                            merge_name,
                            "merge",
                            &state.source_name_string,
                        )?;
                        let doc_ctx = rec.doc_ctx().clone();
                        let values = rec.values().to_vec();
                        rec = Record::new(merge_schema.clone(), values);
                        rec.set_doc_ctx(doc_ctx);
                    }
                    match stream_batch.as_mut() {
                        // Streaming: accumulate into the current batch and flush
                        // it through the charge handle once it fills. The
                        // charge handle's bounded `send` is the back-pressure
                        // pivot — a slow writer stalls the Merge thread here,
                        // stopping its `select()` calls and letting the Source
                        // channels fill.
                        Some(batch) => {
                            streamed_records = streamed_records.saturating_add(1);
                            batch.push_record(rec, rn);
                            if batch.len() >= batch_size {
                                let full = std::mem::replace(
                                    batch,
                                    crate::executor::batch_handoff::EventBatch::with_capacity(
                                        batch_size,
                                    ),
                                );
                                flush_stream_batch(full)?;
                            }
                        }
                        None => merged.push((rec, rn)),
                    }
                }
                None => {
                    // Source ended. Stamp finalized per-source count, drop
                    // the receiver slot so subsequent iterations skip it, and
                    // release the source's arbitrator registration — its
                    // channel is drained, so the Source's per-attempt queued
                    // charge must leave the ledger total `sum_consumer_usage`
                    // reads.
                    let count = per_source_counts[i];
                    let name_arc = Arc::clone(&states[i].source_name_arc);
                    receivers[i] = None;
                    ctx.finalize_source_count(&name_arc, count);
                    ctx.release_source_consumer(&states[i].source_name_string);
                }
            }
        }
        Ok(())
    })();
    // A producer delivers every row it took before it reports its failure,
    // so the step it streams into meets the rows in data order and fails on
    // the earliest row it cannot take. On a loop error the pending batch is
    // flushed first. The loop's error is earlier in data order than any row
    // that batch carries, so it is the error returned even when the flush
    // fails too.
    if let Err(loop_error) = loop_result {
        if let Some(batch) = stream_batch.take()
            && !batch.is_empty()
            && let Err(flush_error) = flush_stream_batch(batch)
        {
            tracing::warn!(
                node = merge_name,
                error = %flush_error,
                "the Merge could not hand the rows it took before its failure to the step \
                 it streams into; the run reports the Merge's failure"
            );
        }
        return Err(loop_error);
    }

    // Flush the trailing partial record batch (streaming mode only) before
    // the boundary punctuations, so the reconciled closes trail every record.
    if let Some(batch) = stream_batch.take()
        && !batch.is_empty()
    {
        flush_stream_batch(batch)?;
    }

    // Reconcile the collected boundaries down to one open + one close per
    // document (the non-fused Merge arm's cross-input fold). In streaming
    // mode emit them through the same bounded channel at the tail and
    // return an empty result; the consumer finishes on the hop's End, sent
    // once this arm returns `Ok`. In materialized mode hand the records and
    // the reconciled boundaries back to the Merge arm, which admits both into
    // the node buffer.
    let deduped_puncts =
        crate::executor::stream_event::reconcile_document_boundaries(collected_puncts);
    if streaming.is_some() {
        // Emit the reconciled boundaries through the same bounded channel,
        // chunked at `batch_size` exactly like the record stream above and
        // the non-fused arm's `stream_linear_producer_emit`, so a run
        // spanning very many documents never builds one unbounded tail
        // batch.
        let mut batch = crate::executor::batch_handoff::EventBatch::with_capacity(batch_size);
        for p in deduped_puncts {
            batch.push_punctuation(p);
            if batch.len() >= batch_size {
                flush_stream_batch(std::mem::replace(
                    &mut batch,
                    crate::executor::batch_handoff::EventBatch::with_capacity(batch_size),
                ))?;
            }
        }
        if !batch.is_empty() {
            flush_stream_batch(batch)?;
        }
        return Ok(FusedMergeOutput {
            records: Vec::new(),
            puncts: Vec::new(),
            records_emitted: streamed_records,
        });
    }

    let records_emitted = merged.len() as u64;
    Ok(FusedMergeOutput {
        records: merged,
        puncts: deduped_puncts,
        records_emitted,
    })
}

/// Drive a `PlanNode::Transform` whose sole upstream is a
/// `PlanNode::Source` directly off the Source's crossbeam `Receiver`,
/// running per-record CXL evaluation inline instead of consuming a
/// pre-drained `Vec` from `node_buffers`. The Source dispatch arm
/// short-circuits via [`ExecutorContext::fused_sources`]; this helper
/// takes ownership of the receiver, applies the same per-record
/// pipeline the non-fused Source arm runs (canonicalize onto the
/// Source's plan-time schema, seed `$record.<key>` defaults, seed
/// `$source.<key>` defaults per `(source, file)`, advance the per-
/// source running counter), runs the Transform's `evaluate_single_transform`
/// per record, and emits records into the walk reclaim set's
/// `transform_idx` slot at the close.
/// See https://github.com/rustpunk/clinker/issues/74.
///
/// Eligibility (windowed Transforms, multi-input Transforms, body-
/// context Transforms, init-phase Transforms, fanned-out Sources) is
/// enforced upstream by `compute_transform_fused_sources` in
/// `executor/mod.rs`; this helper trusts the predicate and panics on
/// shape violations.
///
/// The per-record pieces the fused loop reads off a lowered
/// `PlanNode::Transform`: the record evaluator, the authored log directives,
/// and one compiled gate slot per directive. All three are absent together —
/// a node that did not lower carries no program, no directives, and no gates.
type FusedTransformParts<'a> = (
    Option<ProgramEvaluator>,
    &'a [clinker_plan::config::LogDirective],
    &'a [Option<Arc<cxl::typecheck::TypedProgram>>],
);

pub(crate) fn transform_fused_consume(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    name: &str,
) -> Result<(), PipelineError> {
    let pred_idx = current_dag
        .graph
        .neighbors_directed(node_idx, Direction::Incoming)
        .next()
        .ok_or_else(|| PipelineError::Internal {
            op: "executor",
            node: name.to_string(),
            detail: format!(
                "fused Transform {name:?} has no incoming edge — \
                 fusion classifier accepted a node the predicate rejects"
            ),
        })?;
    let PlanNode::Source {
        name: source_name, ..
    } = &current_dag.graph[pred_idx]
    else {
        return Err(PipelineError::Internal {
            op: "executor",
            node: name.to_string(),
            detail: format!(
                "fused Transform {name:?} predecessor at NodeIndex {pred_idx:?} \
                 is not a PlanNode::Source — fusion classifier diverged from runtime"
            ),
        });
    };
    let source_name_owned = source_name.clone();

    let source_schema = current_dag.graph[pred_idx].stored_output_schema().cloned();
    let engine_stamped: Vec<(usize, Box<str>)> = source_schema
        .as_ref()
        .map(build_engine_stamped_tail)
        .unwrap_or_default();
    let canonicalize = |r: &Record| -> Record {
        match source_schema.as_ref() {
            Some(target) => canonicalize_to_source_schema(r, target, &engine_stamped),
            None => r.clone(),
        }
    };

    // The typed program + fan-out ceiling come off the `PlanNode::Transform`
    // payload. `None` is the defensive pass-through (a node that did not lower
    // carries no program); the fused loop forwards records unevaluated.
    let transform_payload = match &current_dag.graph[node_idx] {
        PlanNode::Transform {
            resolved: Some(p),
            has_distinct,
            ..
        } => Some((
            Arc::clone(&p.typed),
            p.max_expansion,
            *has_distinct,
            p.log.as_slice(),
            p.log_conditions.as_slice(),
        )),
        _ => None,
    };
    let expected_input = current_dag.graph[node_idx]
        .expected_input_schema_in(current_dag)
        .cloned();
    let output_schema = current_dag.graph[node_idx].stored_output_schema().cloned();
    // Per-Transform-resolved streaming batch size. The fused loop drives
    // emitted records through an `EventBatcher` of this size, bounding the
    // in-flight working set to one batch before each flush. Resolved
    // before the receiver is consumed so the immutable `ctx` borrow ends
    // before the loop's `&mut ctx` work begins.
    let batch_size = ctx.batch_size_for(name);

    // Streaming inter-stage handoff: when a single streaming-eligible
    // Output downstream of this fused Transform installed its sender under
    // this node's index at executor entry (per `classify_stream_nodes` /
    // `compute_streaming_sink_specs`), take it here. Each flushed batch
    // is then sent straight to the writer thread over the bounded channel
    // — the blocking `send` is the back-pressure pivot, so peak
    // inter-stage memory is one batch plus the channel's bound, never the
    // whole stage. The Transform admits no `node_buffers` slot in this
    // mode. When absent (the Transform feeds a fan-out, a window root, or
    // a blocking operator), each batch drains into the stage's full output
    // accumulator and `admit_node_buffer` charges it as one slot, the
    // existing materialized path.
    // The sender comes with the per-batch charge handle for the streaming
    // slot; `None` in materialized mode, where the batch drains into the
    // stage accumulator and `admit_node_buffer` charges the full slot
    // instead.
    let streaming_hop = ctx.take_streaming_hop(current_dag, node_idx, name)?;
    let streaming = streaming_hop.is_some();

    let (mut evaluator_opt, directives, log_conditions): FusedTransformParts<'_> =
        match transform_payload {
            Some((typed, max_expansion, has_distinct, directives, log_conditions)) => (
                Some(ProgramEvaluator::with_max_expansion(
                    typed,
                    has_distinct,
                    max_expansion,
                )),
                directives,
                log_conditions,
            ),
            None => (None, &[], &[]),
        };
    // Fusion is gated to the top level, so this resolves to the bare name
    // today; it goes through the same helper as the buffered arm so both name a
    // node the one way if that gate ever moves.
    let logical_node = ctx.qualified_node_name(name);
    let mut signals = LogDispatcher::new(
        ctx.telemetry_producer.clone(),
        directives,
        log_conditions,
        TransformSignalContext {
            execution_id: &ctx.stable.pipeline_execution_id,
            batch_id: &ctx.stable.pipeline_batch_id,
            pipeline_name: &ctx.stable.pipeline_name,
            logical_node: &logical_node,
        },
    );
    signals.fire_before_transform();

    let rx = ctx
        .source_records
        .remove(source_name_owned.as_str())
        .ok_or_else(|| PipelineError::Internal {
            op: "executor",
            node: name.to_string(),
            detail: format!(
                "fused Transform {name:?}: upstream Source {source_name_owned:?} \
                 has no receiver in ctx.source_records — Source arm already consumed it?"
            ),
        })?;
    let timeout = ctx.idle_timeouts.get(source_name_owned.as_str()).copied();
    let has_record_seed = !ctx.record_var_seed.is_empty();
    let source_name_arc: Arc<str> = Arc::from(source_name_owned.as_str());
    // Resume-on-entry + active-exemption: unpark the upstream Source if a
    // prior arbitration round paused it, and mark it active so the resume
    // controller never pauses the producer feeding the fused recv loop below.
    // `release_source_consumer` at drain end clears the flag and resumes.
    ctx.activate_source_for_drain(source_name_owned.as_str());

    // In materialized mode `output_records` accumulates emitted records
    // (records only), the input to `finalize_node_rooted_windows` and
    // `tee_emit_to_region_input_buffers` below — both reshape records and
    // never read punctuations — and `forwarded_puncts` carries the
    // document-boundary punctuations to the slot tail (matching the
    // non-fused Transform arm). In streaming mode both stay empty: the
    // batcher sink sends every event to the Output thread instead, and a
    // streaming-eligible Transform roots no window and tees to no region
    // (enforced by `certify_streaming_edge`), so the helper calls see
    // an empty slice and the slot is never admitted.
    //
    // The fused loop pushes each emitted record AND each document-boundary
    // punctuation through `event_batcher` in arrival order. The batcher
    // bounds the live working set to `batch_size` events before each
    // flush — the per-batch boundary the streaming inter-stage handoff is
    // built on. Forwarding punctuations (rather than dropping them, as
    // this fused path historically did) lets a downstream document-scoped
    // operator observe the same boundaries the non-fused Transform arm
    // preserves; punctuations are O(1) per document, so they stay tiny
    // next to the record stream — no per-record clone.
    let mut output_records: Vec<(Record, crate::executor::stream_event::SourceRowId)> = Vec::new();
    let mut forwarded_puncts: Vec<crate::executor::stream_event::Punctuation> = Vec::new();
    let mut last_file: Arc<str> = Arc::clone(&MERGED_SOURCE_FILE);
    let mut count: u64 = 0;
    let mut records_since_check: u32 = 0;
    // The batcher's sink either streams each flushed batch to the Output
    // thread (back-pressured `send`, bounding inter-stage memory to one
    // batch) or, in materialized mode, splits the batch into the
    // records-only accumulator (the input to the window/region helpers)
    // and the punctuation list. A send error or accumulation error
    // bubbles out through `loop_result`. The consumer finishes only on the
    // hop's End, which the hop's driver sends once this arm returns `Ok`;
    // when the sender drops does not matter to it.
    let mut event_batcher = crate::executor::batch_handoff::EventBatcher::new(
        batch_size,
        |batch: crate::executor::batch_handoff::EventBatch| -> Result<(), PipelineError> {
            if let Some((tx, charge)) = streaming_hop.as_ref() {
                // Route the flushed batch through the slot's charge handle:
                // it `add_bytes` the batch footprint to the arbitrator
                // wrapper, optionally spills the batch on a soft-threshold
                // trip, then sends each event over the bounded channel. The
                // blocking `send` is the back-pressure pivot — a slow writer
                // stalls this producer's fused recv loop and lets the ingest
                // channel fill. A send error means the writer dropped its
                // receiver, so the streaming chain is broken; surface it
                // rather than silently dropping the record.
                return charge.charge_and_route(
                    batch,
                    |event: crate::executor::stream_event::StreamEvent| {
                        tx.send(crate::executor::stream_hop::HopMessage::Event(event))
                            .map_err(|_| PipelineError::Internal {
                                op: "executor",
                                node: String::from("fused-transform-stream"),
                                detail: String::from(
                                    "streaming Sink writer task dropped its receiver \
                                 before the fused Transform arm finished",
                                ),
                            })
                    },
                );
            }
            for event in batch.into_events() {
                match event {
                    crate::executor::stream_event::StreamEvent::Record(r, rn) => {
                        output_records.push((r, rn));
                    }
                    crate::executor::stream_event::StreamEvent::Punctuation(p) => {
                        forwarded_puncts.push(p);
                    }
                }
            }
            Ok(())
        },
    );
    let loop_result: Result<(), PipelineError> = (|| {
        loop {
            let item: Option<crate::executor::source_stream::SourceStreamEvent> = match timeout {
                Some(t) => match rx.recv_timeout(t) {
                    Ok(item) => Some(item),
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                        ctx.watermarks
                            .mark_idle(source_name_owned.as_str(), &last_file);
                        continue;
                    }
                    Err(crossbeam_channel::RecvTimeoutError::Disconnected) => None,
                },
                None => rx.recv().ok(),
            };
            // Transform-fused-with-Source: this path consumes the live
            // Source channel directly and drives per-record CXL eval
            // inline. A document-boundary punctuation forwards verbatim onto
            // this stage's output event stream at the position it arrived,
            // so a downstream document-scoped operator observes the same
            // boundaries the non-fused Transform arm preserves. Because it is
            // appended in arrival order, a `DocumentClose` stays after the
            // last record of its own document even when a multi-file Source
            // interleaves several documents through this one fused Transform.
            let (record, rn) = match consume_source_event(ctx, &source_name_arc, item)? {
                ConsumedSourceEvent::Record(record, row_id) => (record, row_id),
                ConsumedSourceEvent::Rejected => {
                    count += 1;
                    records_since_check += 1;
                    if records_since_check >= 1024 {
                        records_since_check = 0;
                        ctx.check_shutdown()?;
                    }
                    continue;
                }
                ConsumedSourceEvent::Punctuation(p) => {
                    // A structural-count close condemns its whole file; mark
                    // it failed before forwarding so the Output arm's
                    // per-file buffer rejects every already-streamed record
                    // of the file at this close.
                    crate::executor::document_dlq::mark_structural_reject_if_present(
                        ctx,
                        &p,
                        &source_name_arc,
                    )?;
                    event_batcher.push_punctuation(p)?;
                    continue;
                }
                ConsumedSourceEvent::Population => continue,
                ConsumedSourceEvent::Ended => break,
            };
            last_file = source_file_arc_of(&record);
            let mut rec = canonicalize(&record);
            if has_record_seed {
                rec.seed_record_vars(ctx.record_var_seed);
            }
            seed_source_vars_for_record(ctx, source_name_owned.as_str(), &rec)?;
            count += 1;
            records_since_check += 1;
            if records_since_check >= 1024 {
                records_since_check = 0;
                ctx.check_shutdown()?;
            }

            if let Some(exp) = expected_input.as_ref() {
                check_input_schema(exp, rec.schema(), name, "transform", &source_name_owned)?;
            }
            // One evaluation context per record, shared by the authored log
            // gates and the transform program. It is built before dispatch
            // because `fire_per_record` runs its gates against the input row,
            // which is only in scope until the program below rewrites it.
            //
            // The document context is cloned rather than borrowed from `rec`
            // so this context borrows locals only — the pass-through arm below
            // moves `rec` into the batcher, which a borrow of it would forbid.
            // Skipped entirely when nothing will read it: a pass-through node
            // in a deployment that configures no observability runs neither a
            // gate nor a program, and the reference-count bumps and source
            // lookup below would be per-record work with no reader.
            let eval_inputs =
                (signals.wants_per_record_context() || evaluator_opt.is_some()).then(|| {
                    let source_file_arc = Arc::clone(&last_file);
                    let rec_source_name_arc = source_name_arc_of(&rec);
                    let source_count = ctx.source_count_by_name(&rec_source_name_arc);
                    let rec_doc_ctx = rec.doc_ctx().clone();
                    (
                        source_file_arc,
                        rec_source_name_arc,
                        rec_doc_ctx,
                        source_count,
                    )
                });
            if let Some((source_file_arc, rec_source_name_arc, rec_doc_ctx, source_count)) =
                eval_inputs.as_ref()
            {
                let eval_ctx = EvalContext {
                    stable: ctx.stable,
                    source_file: source_file_arc,
                    source_row: rn.ordinal(),
                    source_path: source_file_arc,
                    source_count: *source_count,
                    source_batch: ctx.source_batch_arc,
                    ingestion_timestamp: ctx.source_ingestion_timestamp,
                    source_name: rec_source_name_arc,
                    doc_ctx: rec_doc_ctx,
                };
                signals.fire_per_record(&rec, &eval_ctx);
            }

            if let Some(evaluator) = evaluator_opt.as_mut() {
                let (source_file_arc, rec_source_name_arc, rec_doc_ctx, source_count) = eval_inputs
                    .as_ref()
                    .expect("an evaluator always assembles its evaluation context");
                let eval_ctx = EvalContext {
                    stable: ctx.stable,
                    source_file: source_file_arc,
                    source_row: rn.ordinal(),
                    source_path: source_file_arc,
                    source_count: *source_count,
                    source_batch: ctx.source_batch_arc,
                    ingestion_timestamp: ctx.source_ingestion_timestamp,
                    source_name: rec_source_name_arc,
                    doc_ctx: rec_doc_ctx,
                };
                let target_schema = output_schema
                    .as_ref()
                    .cloned()
                    .unwrap_or_else(|| rec.schema().clone());
                let eval_result = {
                    let _guard = ctx.transform_timer.guard();
                    evaluate_single_transform(&rec, name, evaluator, &eval_ctx, &target_schema)
                };
                match eval_result {
                    Ok(records) => {
                        if records.is_empty() {
                            // No-record outcome (e.g. emit_each on Null source);
                            // still advance the cursor to keep watermarks live.
                            advance_cursor(ctx, &source_name_arc_of(&rec), rn);
                        } else {
                            let mut emitted_any = false;
                            for (modified_record, status) in records {
                                match status {
                                    Ok(()) => {
                                        let advance_source = source_name_arc_of(&modified_record);
                                        event_batcher.push_record(modified_record, rn)?;
                                        advance_cursor(ctx, &advance_source, rn);
                                        emitted_any = true;
                                    }
                                    Err(SkipReason::Filtered) => {
                                        ctx.counters.filtered_count += 1;
                                    }
                                    Err(SkipReason::Duplicate) => {
                                        ctx.counters.distinct_count += 1;
                                    }
                                }
                            }
                            if !emitted_any {
                                advance_cursor(ctx, &source_name_arc_of(&rec), rn);
                            }
                        }
                    }
                    Err((transform_name, eval_err)) => {
                        signals.fire_on_error(&rec);
                        dispatch_transform_eval_error(ctx, rec, rn, transform_name, eval_err)?;
                    }
                }
            } else {
                // Transform has no compiled CXL — passthrough behavior
                // mirrors the buffered arm's absent-payload pass-through.
                let advance_source = source_name_arc_of(&rec);
                event_batcher.push_record(rec, rn)?;
                advance_cursor(ctx, &advance_source, rn);
            }
        }
        Ok(())
    })();
    // A producer delivers every row it emitted before it reports its
    // failure, so the step it streams into meets the rows in data order and
    // fails on the earliest row it cannot take. On a loop error the pending
    // batch is flushed first. The loop's error is earlier in data order than
    // any row that batch carries, so it is the error returned even when the
    // flush fails too. `finish` consumes the batcher, dropping the streaming
    // sender or releasing the borrow of `output_records` for the
    // materialized-path helper calls below. Dropping the sender does not end
    // the consumer's input: only the hop's End does, sent after this arm
    // returns `Ok`.
    if let Err(loop_error) = loop_result {
        if let Err(flush_error) = event_batcher.finish() {
            tracing::warn!(
                node = name,
                error = %flush_error,
                "the Transform could not hand the rows it produced before its failure to \
                 the step it streams into; the run reports the Transform's failure"
            );
        }
        return Err(loop_error);
    }
    event_batcher.finish()?;
    ctx.finalize_source_count(&source_name_arc, count);
    ctx.release_source_consumer(source_name_owned.as_str());
    if timeout.is_some() && ctx.watermarks.is_idle(source_name_owned.as_str()) {
        tracing::debug!(
            target: "clinker::watermark",
            source = %source_name_owned,
            "fused transform consumer ended with all partitions in WatermarkStatus::Idle"
        );
    }

    // Streaming mode already handed every record to the Output thread over
    // the bounded channel; it admits no `node_buffers` slot, so peak
    // inter-stage memory for this stage is one batch rather than the whole
    // output. The window-root / region-tee helpers are skipped because a
    // streaming-eligible Transform roots no node-anchored window and tees
    // to no deferred region (enforced by `certify_streaming_edge`), and
    // `output_records` is empty in this mode anyway.
    if streaming {
        signals.finish();
        return Ok(());
    }

    finalize_node_rooted_windows(ctx, current_dag, node_idx, &output_records)?;
    tee_emit_to_region_input_buffers(ctx, current_dag, node_idx, &output_records)?;
    admit_node_buffer(
        ctx,
        current_dag,
        name,
        node_idx,
        output_records,
        forwarded_puncts,
        node_buffer_spill_allowed(current_dag, node_idx),
    )?;
    signals.finish();
    Ok(())
}

/// Service any pending node-buffer spill requests before dispatching the
/// next node.
///
/// A spill request reaches a slot when an operator's `should_spill` poll
/// elects it (`try_spill`), or when a reclaim pass (a request's, or the
/// round `spill_reclaimable` runs before a paused Source resumes) finds the
/// slot held by the running arm; each only flips the slot's
/// [`ConsumerHandle`] spill-request flag and performs no I/O. This sweep is
/// the servicing half: it
/// reads each live slot's flag via `take_spill_request` and, for a resident
/// resident `NodeBuffer::Memory` slot whose compiled classification permits
/// spilling ([`node_buffer_spill_allowed`]), flushes it to
/// disk through [`NodeBuffer::spill_resident_memory`], discharges the slot's
/// in-memory charge, and records the file against the arbitrator's disk
/// quota (surfacing the `SpillCapExceeded` (E320) disk-cap error on an
/// over-quota total, exactly as the admission and streaming spill paths do).
///
/// Thin `ExecutorContext` adapter over [`service_pending_node_buffer_spills`],
/// which holds the testable core (the full context is impractical to build
/// for a unit test, and whether a live run raises a request between two
/// admissions depends on the other operators' polls).
fn service_node_buffer_spill_requests(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
) -> Result<(), PipelineError> {
    let is_spill_allowed = |idx: NodeIndex| node_buffer_spill_allowed(current_dag, idx);
    let node_name = |idx: NodeIndex| current_dag.graph[idx].name().to_string();
    // The sweep only writes spill files and charges the disk quota; it makes
    // no governed allocation, so it holds the set for its whole pass.
    let mut set = ctx.walk_reclaim.borrow_mut();
    // What each slot captured at registration is what this DAG answers, so a
    // reclaim that has no DAG decides every slot the same way.
    debug_assert!(
        set.slots().registrations().keys().all(|key| {
            set.slots().slot_spill(key).is_some_and(|captured| {
                captured.spill_allowed == is_spill_allowed(key.node)
                    && current_dag
                        .graph
                        .node_weight(key.node)
                        .is_some_and(|node| *captured.node_name == *node.name())
            })
        }),
        "a node-buffer slot's captured spill facts disagree with its DAG"
    );
    let (node_buffers, consumer_ids, settings) = set.spill_sweep_parts();
    service_pending_node_buffer_spills(
        node_buffers,
        &NodeBufferSpillSweep {
            consumer_ids,
            arbitrator: &ctx.memory_budget,
            spill_root: settings.spill_root.as_ref(),
            spill_compress: settings.spill_compress,
            batch_size: settings.batch_size,
            is_spill_allowed: &is_spill_allowed,
            node_name: &node_name,
        },
    )
}

/// Non-buffer inputs to [`service_pending_node_buffer_spills`]: the per-slot
/// consumer registry, the arbitrator, the run's spill settings, and the
/// `is_spill_allowed` / `node_name` resolvers the caller derives from the live
/// DAG. Bundling them keeps the sweep's signature within clippy's argument
/// budget and gives the thin [`service_node_buffer_spill_requests`] adapter
/// and the white-box test one shape to construct.
pub(crate) struct NodeBufferSpillSweep<'a> {
    pub(crate) consumer_ids: &'a HashMap<
        NodeBufferKey,
        (
            crate::pipeline::memory::ConsumerId,
            Arc<crate::pipeline::memory::ConsumerHandle>,
        ),
    >,
    pub(crate) arbitrator: &'a crate::pipeline::memory::MemoryArbitrator,
    pub(crate) spill_root: &'a std::path::Path,
    pub(crate) spill_compress: clinker_plan::config::CompressMode,
    pub(crate) batch_size: usize,
    pub(crate) is_spill_allowed: &'a dyn Fn(NodeIndex) -> bool,
    pub(crate) node_name: &'a dyn Fn(NodeIndex) -> String,
}

/// Spill every resident `node_buffers` slot whose consumer flagged a
/// spill request, discharging its in-memory charge and recording the
/// file against the arbitrator's disk quota.
///
/// The `ExecutorContext`-free core of [`service_node_buffer_spill_requests`]:
/// it takes the slot map plus a [`NodeBufferSpillSweep`] carrying the per-slot
/// consumer registry, the arbitrator, the run's spill settings, and the
/// `is_spill_allowed` / `node_name` resolvers the caller derives from the live
/// DAG. Splitting it out lets a white-box test drive the resident-slot spill
/// path deterministically, raising the request itself rather than depending
/// on another operator's poll to raise it between two admissions.
pub(crate) fn service_pending_node_buffer_spills(
    node_buffers: &mut HashMap<NodeBufferKey, NodeBuffer>,
    sweep: &NodeBufferSpillSweep<'_>,
) -> Result<(), PipelineError> {
    let spill = ResidentSlotSpill {
        arbitrator: sweep.arbitrator,
        spill_root: sweep.spill_root,
        spill_compress: sweep.spill_compress,
        batch_size: sweep.batch_size,
    };
    // Phase 1: collect the slots whose consumer flagged a spill request and
    // that are eligible to spill (resident `Memory` or re-readable resident
    // memory). `take_spill_request` read-and-clears every observed flag.
    let mut to_spill: Vec<NodeBufferKey> = Vec::new();
    for (key, (_id, handle)) in sweep.consumer_ids {
        if handle.take_spill_request()
            && node_buffers
                .get(key)
                .is_some_and(NodeBuffer::is_resident_memory)
            && (sweep.is_spill_allowed)(key.node)
        {
            to_spill.push(key.clone());
        }
    }
    // Phase 2: flush each elected slot. Single-threaded dispatch means
    // nothing mutated the slot between the two phases, so it is still the
    // `Memory` variant Phase 1 saw.
    for key in to_spill {
        let Some(handle) = sweep
            .consumer_ids
            .get(&key)
            .map(|(_id, handle)| Arc::clone(handle))
        else {
            continue;
        };
        let name = (sweep.node_name)(key.node);
        spill.spill_slot(node_buffers, &key, &handle, &name)?;
    }
    Ok(())
}

/// What spilling one resident node-buffer slot needs besides the slot: the
/// arbitrator its file bytes are charged to and the run's spill settings.
pub(crate) struct ResidentSlotSpill<'a> {
    pub(crate) arbitrator: &'a crate::pipeline::memory::MemoryArbitrator,
    pub(crate) spill_root: &'a std::path::Path,
    pub(crate) spill_compress: clinker_plan::config::CompressMode,
    pub(crate) batch_size: usize,
}

/// What spilling one node-buffer slot did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SlotSpillResult {
    /// The slot's rows went to one spill file of this many bytes.
    Written(u64),
    /// Nothing was written and the slot's rows stay in memory: a live
    /// cursor or view shares their backing, so they stay where its reader
    /// holds them and a spill could free none of them.
    StillShared,
    /// Nothing was written because the slot holds no rows in memory: it is
    /// absent, already on disk, or holds only document boundaries.
    NothingResident,
}

impl ResidentSlotSpill<'_> {
    /// Spill the slot at `key` to one file now, if it is resident, and
    /// release its in-memory charge: the slot's residue through `handle`,
    /// and its records' own allocations as they drop once written. Charges
    /// the file to `node_name` against the disk quota, failing with the
    /// spill-cap error (E320) past it. A slot that is not resident, or is
    /// absent, is left as it is.
    ///
    /// Reports what it did. A slot whose rows a live cursor or view still
    /// shares writes nothing and keeps them; its handle's reclaimable figure
    /// and its charge are left exactly as they were, so a view published
    /// with nothing reclaimable still reports nothing reclaimable after a
    /// sweep. Otherwise the figure is re-set to what the slot still holds in
    /// memory.
    ///
    /// Blocks on the file write. Never reserves memory, so a reclaim may call
    /// it while it holds the reclaim set.
    pub(crate) fn spill_slot(
        &self,
        node_buffers: &mut HashMap<NodeBufferKey, NodeBuffer>,
        key: &NodeBufferKey,
        handle: &crate::pipeline::memory::ConsumerHandle,
        node_name: &str,
    ) -> Result<SlotSpillResult, PipelineError> {
        let Some(buffer) = node_buffers.remove(key) else {
            return Ok(SlotSpillResult::NothingResident);
        };
        // Resolve the compression mode against this slot's schema width and
        // the run's batch size, matching the admission path so the on-disk
        // format agrees with what `--explain` projects.
        let column_count = buffer.first_record_column_count();
        let compress = self
            .spill_compress
            .resolve_for_schema(column_count, self.batch_size as u64);
        let (spilled, file_bytes) =
            buffer.spill_resident_memory(Some(self.spill_root), compress)?;
        let still_resident = spilled.reclaimable_bytes();
        if file_bytes == 0 && still_resident > 0 {
            node_buffers.insert(key.clone(), spilled);
            return Ok(SlotSpillResult::StillShared);
        }
        handle.set_reclaimable(still_resident);
        node_buffers.insert(key.clone(), spilled);
        if file_bytes == 0 {
            return Ok(SlotSpillResult::NothingResident);
        }
        // Rows are on disk now; the slot's in-memory charge is zero.
        handle.shrink(handle.bytes());
        if self.arbitrator.record_spill_bytes(node_name, file_bytes) {
            return Err(PipelineError::spill_cap_exceeded(
                node_name,
                self.arbitrator.max_spill_bytes(),
                file_bytes,
                self.arbitrator.cumulative_spill_bytes(),
            ));
        }
        Ok(SlotSpillResult::Written(file_bytes))
    }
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

/// Correlation-group buffer entry.
///
/// One per correlation-key group cell in
/// [`ExecutorContext::correlation_buffers`]. `records` holds projected
/// output rows captured by the Sink arm before any writer commit, one per
/// Sink a row reaches; `error_rows` carries the source-row IDs of records
/// that failed somewhere in the pipeline, and `error_messages` holds each
/// held failure ([`crate::executor::held_failure::HeldFailure`]) in parking order.
///
/// `held_entries` counts held entries, not distinct source rows: every
/// Sink slot and every parked failure is one entry, so a row an inclusive
/// Route sends to two Sinks counts twice. [`Self::admit_entry`] bumps it
/// and, the first time it passes `max_group_buffer`, stamps `overflowed_at`
/// with the failure stamp of the group's `group_size_exceeded` row. Crossing
/// the cap changes nothing at admission: later rows are still projected and
/// buffered, and later failures still parked, until the group commits. The
/// stamp only decides the commit's disposition.
///
/// `Clone` is derived so the relaxed-CK orchestrator can snapshot the
/// forward-pass baseline state and restore it at the top of each
/// cascading-retraction iteration. Records are `Arc`-shared, so cloning
/// is cheap; per-iteration restore costs one `Arc::clone` per buffered
/// slot plus one `HashMap` rebuild.
#[derive(Debug, Default, Clone)]
pub(crate) struct CorrelationGroupBuffer {
    pub(crate) records: Vec<CorrelationRecordSlot>,
    pub(crate) error_rows: HashSet<crate::executor::stream_event::SourceRowId>,
    pub(crate) error_messages: Vec<crate::executor::held_failure::HeldFailure>,
    pub(crate) held_entries: u64,
    /// Taken when `held_entries` first passed `max_group_buffer`; `Some`
    /// exactly when the group has overflowed.
    pub(crate) overflowed_at: Option<DlqFailureStamp>,
}

impl CorrelationGroupBuffer {
    /// Count one more held entry against `max_group_buffer` (`0` is
    /// unbounded), stamping the overflow the first time the count passes it.
    /// The caller pushes the entry itself.
    pub(crate) fn admit_entry(&mut self, max_group_buffer: u64) {
        self.held_entries += 1;
        if max_group_buffer > 0
            && self.held_entries > max_group_buffer
            && self.overflowed_at.is_none()
        {
            self.overflowed_at = Some(DlqFailureStamp::now());
        }
    }

    /// Fold another view of this group's overflow into this one, keeping
    /// the earlier crossing. Ids come from one process-wide UUIDv7
    /// generator, so the smaller id is the stamp taken first.
    ///
    /// An overflowing view also carries its held-entry count, and the larger
    /// count is kept, so a group whose overflow came from another view (an
    /// earlier retraction iteration) never reports a count at or under the
    /// cap it crossed.
    pub(crate) fn note_overflow(&mut self, other: Option<DlqFailureStamp>, other_held: u64) {
        if other.is_some() {
            self.held_entries = self.held_entries.max(other_held);
        }
        self.overflowed_at = match (self.overflowed_at, other) {
            (Some(ours), Some(theirs)) if theirs.id() < ours.id() => Some(theirs),
            (None, theirs) => theirs,
            (ours, _) => ours,
        };
    }
}

/// One buffered output record awaiting commit.
///
/// Captured at the Output arm. `output_name` identifies which writer
/// the record will land in once the group is flushed clean. The
/// `original_record` is held alongside the projected row because a
/// dirty group's DLQ entry uses the original (pre-projection) record
/// to preserve source-side context.
#[derive(Debug, Clone)]
pub(crate) struct CorrelationRecordSlot {
    pub(crate) row_num: crate::executor::stream_event::SourceRowId,
    pub(crate) consumer: clinker_plan::plan::PlanNodeId,
    pub(crate) original_record: Record,
    pub(crate) projected: Record,
    pub(crate) output_name: String,
}

#[cfg(test)]
mod dlq_capture_tests {
    use super::*;
    use crate::executor::stream_event::SourceRowId;
    use clinker_plan::plan::PlanNodeId;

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
    use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator, NoOpPolicy};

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
