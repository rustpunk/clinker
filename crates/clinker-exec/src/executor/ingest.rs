//! Source ingest: format-reader construction and the per-source driver
//! thread body that widens, stamps, and pushes records into the dispatch
//! channel.

use clinker_core_types::QuoteName;
#[cfg(test)]
use clinker_record::owned_storage::OwnedKey;
use clinker_record::owned_storage::{AllocationResources, OwnedMap, OwnedValues, SharedStorage};
use std::io::Read;
use std::sync::Arc;

use clinker_format::Charset;
use clinker_format::ReopenableSource;
use clinker_format::csv::reader::{CsvReader, CsvReaderConfig};
use clinker_format::edifact::reader::{EdifactReader, EdifactReaderConfig};
use clinker_format::fixed_width::reader::{FixedWidthReader, FixedWidthReaderConfig};
use clinker_format::hl7::reader::{Hl7Reader, Hl7ReaderConfig};
use clinker_format::json::reader::{JsonMode, JsonReader, JsonReaderConfig};
use clinker_format::preparation::{DecodeWorkspace, TextStorage};
use clinker_format::swift::reader::{SwiftReader, SwiftReaderConfig};
use clinker_format::traits::FormatReader;
use clinker_format::x12::reader::{X12Reader, X12ReaderConfig};
use clinker_format::xml::reader::{NamespaceMode, XmlReader, XmlReaderConfig};
use clinker_format::{Column, NumericObserver, SourceSchema};
use clinker_plan::error::PipelineError;

use super::context::SourceRuntimePolicy;

/// Runtime factories always carry the run's finite authority. The legacy arm
/// is reserved for the public, non-executing authoring reader helper.
enum ReaderAllocation {
    Admitted(AllocationResources),
    Legacy,
}

/// Whether a format reads its input more than once.
///
/// The envelope pre-scan of a multi-pass format re-opens the source, so its
/// bytes cross the run's byte counter twice and the count stops describing
/// input consumed. A run containing one publishes no byte denominator.
///
/// Answered from the declared format, before any reader exists, so the
/// denominator is decided once and cannot change under a reader that has
/// already been observed — the alternative, discovering it when a reader
/// happens to convert its source, would let a published total turn back into
/// an absence part-way through a run.
///
/// Enumerated rather than matched with a wildcard, and deliberately adjacent to
/// [`build_format_reader`] whose arms decide the same thing: a format added
/// there without an answer here fails to compile.
pub(super) fn format_rereads_input(format: &clinker_plan::config::InputFormat) -> bool {
    use clinker_plan::config::InputFormat;
    match format {
        // Both open the source a second time for their envelope pre-scan; see
        // the `into_reopenable` calls in the json and xml readers.
        InputFormat::Json(_) | InputFormat::Xml(_) => true,
        InputFormat::Csv(_)
        | InputFormat::FixedWidth(_)
        | InputFormat::Edifact(_)
        | InputFormat::X12(_)
        | InputFormat::Hl7(_)
        | InputFormat::Swift(_) => false,
    }
}

/// Build a format-specific reader from input config and a re-openable source.
///
/// Dispatches on `InputFormat` to construct the correct reader type. The JSON
/// and XML arms thread the [`ReopenableSource`] straight through so their
/// envelope pre-scan and body stream each open a fresh `Read` without buffering
/// the whole file; every other (one-pass) format opens the source once and
/// streams that single `Read`. Returns `Box<dyn FormatReader>` — all downstream
/// code uses trait methods (`schema()`, `next_record()`).
///
/// Which arms thread the source through is the same question
/// [`format_rereads_input`] answers, and
/// `every_one_pass_format_reads_its_input_exactly_once` holds the two to it.
fn build_format_reader(
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
    source: ReopenableSource,
    numeric_observer: Option<NumericObserver>,
    allocation: &ReaderAllocation,
) -> Result<Box<dyn FormatReader>, PipelineError> {
    // External `.schema.yaml` (`SourceSchema::File`) references are resolved to
    // their inline form once at compile time (config load + `compile`), so the
    // reader never touches disk here. A `File` surviving to runtime is a
    // resolution-invariant breach, surfaced loudly rather than silently
    // re-reading the file.
    if let SourceSchema::File(path) = schema {
        return Err(PipelineError::PlanMismatch {
            op: "build_format_reader",
            node: input.name.clone(),
            detail: format!(
                "external schema file '{path}' was not resolved to an inline form before runtime"
            ),
        });
    }

    match &input.format {
        clinker_plan::config::InputFormat::Csv(opts) => match schema {
            // A CSV source whose `schema:` is a multi-record schema is a
            // discriminator-driven flat file: one row per line on a superset
            // schema. Any other schema shape stays on the single-schema reader.
            SourceSchema::MultiRecord { .. } => build_multi_record_reader(
                input,
                schema,
                MultiRecordKind::Csv(opts.as_ref()),
                open_one_shot(&source)?,
                numeric_observer,
                allocation,
            ),
            _ => {
                let mut config = build_csv_reader_config(opts.as_ref())?;
                // `split_values` is applied only on the single-schema CSV
                // reader. The multi-record backend does not consume it, and the
                // plan-time gate rejects a multi-record source that declares it.
                config.split_values = input.split_values.clone().unwrap_or_default();
                match allocation {
                    ReaderAllocation::Admitted(resources) => {
                        let workspace = DecodeWorkspace::new(resources.clone())
                            .map_err(clinker_format::FormatError::from)?;
                        Ok(Box::new(CsvReader::from_reader_admitted(
                            open_one_shot(&source)?,
                            config,
                            workspace,
                            TextStorage::Shared,
                        )?))
                    }
                    ReaderAllocation::Legacy => Ok(Box::new(CsvReader::from_reader(
                        open_one_shot(&source)?,
                        config,
                    ))),
                }
            }
        },
        clinker_plan::config::InputFormat::Json(opts) => {
            let config = build_json_reader_config(opts.as_ref(), input, schema);
            match numeric_observer {
                Some(observer) => Ok(Box::new(JsonReader::from_source_observing(
                    source, config, observer,
                )?)),
                None => Ok(Box::new(JsonReader::from_source(source, config)?)),
            }
        }
        clinker_plan::config::InputFormat::Xml(opts) => {
            let config = build_xml_reader_config(opts.as_ref(), input, schema);
            match numeric_observer {
                Some(observer) => Ok(Box::new(XmlReader::from_source_observing(
                    source, config, observer,
                )?)),
                None => Ok(Box::new(XmlReader::from_source(source, config)?)),
            }
        }
        clinker_plan::config::InputFormat::FixedWidth(opts) => match schema {
            // A multi-record `schema:` is a header/trailer/body byte-range flat
            // file; a plain column list stays on the single-layout reader.
            SourceSchema::MultiRecord { .. } => build_multi_record_reader(
                input,
                schema,
                MultiRecordKind::FixedWidth(opts.as_ref()),
                open_one_shot(&source)?,
                numeric_observer,
                allocation,
            ),
            SourceSchema::Columns(cols) => {
                let mut config = build_fw_reader_config(opts.as_ref());
                // Single-layout fixed-width only; the multi-record backend does
                // not consume `split_values` and the plan-time gate rejects a
                // multi-record source that declares it.
                config.split_values = input.split_values.clone().unwrap_or_default();
                Ok(Box::new(FixedWidthReader::new(
                    open_one_shot(&source)?,
                    cols.clone(),
                    config,
                )?))
            }
            SourceSchema::Generated(_) => Err(PipelineError::Config(
                clinker_plan::config::ConfigError::Validation(format!(
                    "source {:?}: a fixed-width source needs a column-list or multi-record \
                     schema, not a `generated` schema",
                    input.name
                )),
            )),
            SourceSchema::File(_) => Err(PipelineError::PlanMismatch {
                op: "build_format_reader",
                node: input.name.clone(),
                detail: "SourceSchema::File was not resolved to an inline form before format \
                         dispatch"
                    .into(),
            }),
        },
        clinker_plan::config::InputFormat::Edifact(opts) => {
            let config = build_edifact_reader_config(opts.as_ref());
            Ok(Box::new(EdifactReader::new(
                open_one_shot(&source)?,
                config,
            )))
        }
        clinker_plan::config::InputFormat::X12(opts) => {
            let config = build_x12_reader_config(opts.as_ref())?;
            Ok(Box::new(X12Reader::new(open_one_shot(&source)?, config)))
        }
        clinker_plan::config::InputFormat::Hl7(opts) => {
            let config = build_hl7_reader_config(opts.as_ref());
            Ok(Box::new(Hl7Reader::new(open_one_shot(&source)?, config)))
        }
        clinker_plan::config::InputFormat::Swift(opts) => {
            let config = build_swift_reader_config(opts.as_ref());
            Ok(Box::new(SwiftReader::new(open_one_shot(&source)?, config)))
        }
    }
}

/// Build one read-only source reader from an already-resolved effective source
/// configuration and byte source.
///
/// This is the shared construction seam for runtime ingest and authoring tools:
/// format options, multi-value behavior, schema projection, and coercion all
/// pass through the same builders. When `numeric_observer` is present, native
/// JSON/XML scalars and positional multi-record fields are observed before
/// record-value conversion; decoded text formats are observed at the canonical
/// schema-coercion boundary. The callback is synchronous and must retain only
/// bounded evidence.
///
/// The function performs no pipeline execution and does not retain the input.
/// File-backed callers should pass [`ReopenableSource::path`] so JSON and XML
/// remain streaming rather than buffering a complete document.
pub fn build_source_format_reader(
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
    policy: clinker_plan::config::pipeline_node::OnUnmapped,
    source: ReopenableSource,
    numeric_observer: Option<NumericObserver>,
) -> Result<Box<dyn FormatReader>, PipelineError> {
    let format_observer = if matches!(schema, SourceSchema::MultiRecord { .. })
        || matches!(
            &input.format,
            clinker_plan::config::InputFormat::Json(_) | clinker_plan::config::InputFormat::Xml(_)
        ) {
        numeric_observer.clone()
    } else {
        None
    };
    let coercion_observer = if format_observer.is_some() {
        None
    } else {
        numeric_observer
    };
    let reader = build_format_reader(
        input,
        schema,
        source,
        format_observer,
        &ReaderAllocation::Legacy,
    )?;
    wrap_reader_with_schema_coercion(
        reader,
        input,
        schema,
        policy,
        coercion_observer,
        &ReaderAllocation::Legacy,
    )
}

/// Open a single `Read` from a re-openable source for a one-pass format reader,
/// preserving an open failure as structured pipeline I/O.
fn open_one_shot(source: &ReopenableSource) -> Result<Box<dyn Read + Send>, PipelineError> {
    source.open().map_err(PipelineError::Io)
}

/// Build a [`MultiFileFormatReader`] wrapping every file the discovery
/// layer returned for this source. Single-file sources go through the
/// same path with a one-element slot list — the wrapper short-circuits
/// transparently.
fn build_multi_file_reader(
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
    files: Vec<crate::source::multi_file::FileSlot>,
    progress: Option<crate::progress::RunProgress>,
    allocation: AllocationResources,
) -> Result<Box<dyn FormatReader>, PipelineError> {
    use crate::source::multi_file::{FactoryFn, MultiFileFormatReader};

    // The factory closure captures the source config + unified schema by clone
    // so each file gets a fresh format reader configured identically. Format
    // construction must preserve resource/cancellation identity through the
    // trait boundary. Each physical reader receives this same run authority
    // before any headers or rows are decoded; there is no legacy fallback.
    let owned_config = input.clone();
    let owned_schema = schema.clone();
    let allocation = ReaderAllocation::Admitted(allocation);
    let factory: Box<FactoryFn> = Box::new(
        move |source: ReopenableSource|
              -> Result<Box<dyn FormatReader>, clinker_format::FormatError> {
            build_format_reader(&owned_config, &owned_schema, source, None, &allocation).map_err(|e| match e {
                PipelineError::Format(error) => error,
                PipelineError::Io(error) => clinker_format::FormatError::Io(error),
                PipelineError::Interrupted => clinker_format::FormatError::Interrupted,
                other => clinker_format::FormatError::SchemaInference(format!(
                    "format reader construction failed: {other}"
                )),
            })
        },
    );
    // Attach the run's byte counter to every slot before any of them is opened.
    // Counting lives with the source rather than with the reader, so a format
    // added later is counted without knowing this exists.
    let files = match progress.as_ref() {
        Some(progress) => {
            let tally = progress.byte_tally();
            files
                .into_iter()
                .map(|slot| crate::source::multi_file::FileSlot {
                    path: slot.path,
                    source: slot.source.with_tally(tally.clone()),
                })
                .collect()
        }
        None => files,
    };
    Ok(Box::new(
        MultiFileFormatReader::new(files, factory).with_progress(progress),
    ))
}

/// Wrap a format reader with schema-based type coercion if the source
/// declares typed columns in its `schema:` block.
fn wrap_reader_with_schema_coercion(
    reader: Box<dyn FormatReader>,
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
    policy: clinker_plan::config::pipeline_node::OnUnmapped,
    numeric_observer: Option<NumericObserver>,
    allocation: &ReaderAllocation,
) -> Result<Box<dyn FormatReader>, PipelineError> {
    use clinker_plan::config::pipeline_node::OnUnmapped;
    let source_name = input.name.as_str();
    let format = &input.format;

    // The unified `schema:` is resolved to its effective column list (single-
    // record columns, or the multi-record superset). Its `File` form was
    // already resolved inline at compile time, so this reads no file. A
    // `generated` schema seeds no inline columns, so it is not wrapped (its
    // reader synthesizes and types its own positional columns).
    let columns = coercible_columns(schema, source_name)?;

    // Positional formats (single fixed-width, and either multi-record backend)
    // parse their bytes into final typed values in the reader itself, so the
    // coercing wrapper must not re-coerce them; the untyped/native formats
    // (single-record CSV, JSON, XML) are coerced here. This is the sole
    // coercion pass for the latter.
    let pretyped = matches!(format, clinker_plan::config::InputFormat::FixedWidth(_))
        || matches!(schema, SourceSchema::MultiRecord { .. });

    match columns {
        Some(columns) if !columns.is_empty() => {
            // Fixed-width format: the reader's schema is constructed
            // positionally from the user-declared column list, so the
            // reader cannot ever produce an "undeclared field" — every
            // byte that isn't covered by a declared column is
            // structurally invisible. `auto_widen`'s sidecar
            // therefore stays Null forever for fixed-width sources.
            // Surface the inertness once per source at compile time
            // so a user who set `auto_widen` (the engine-wide
            // default) on a fixed-width source sees the no-op
            // explicitly and can either pick `drop`/`reject` (the
            // honest scalar policies for fixed-width) or accept the
            // empty sidecar.
            if matches!(policy, OnUnmapped::AutoWiden)
                && matches!(format, clinker_plan::config::InputFormat::FixedWidth(_))
            {
                tracing::info!(
                    source = source_name,
                    "on_unmapped: auto_widen is structurally inert for fixed_width sources — \
                     the schema is positional, so the reader cannot detect undeclared \
                     fields. The `$widened` sidecar slot will always carry Value::Null. \
                     Set `on_unmapped: drop` or `reject` to make the policy explicit."
                );
            }
            let coercing = match (schema, format, allocation) {
                (
                    SourceSchema::Columns(_),
                    clinker_plan::config::InputFormat::Csv(_),
                    ReaderAllocation::Admitted(resources),
                ) => crate::pipeline::schema_coerce::CoercingReader::new_csv_admitted(
                    reader,
                    &columns,
                    policy,
                    source_name,
                    resources.clone(),
                ),
                (
                    SourceSchema::MultiRecord { record_types, .. },
                    clinker_plan::config::InputFormat::Csv(_),
                    ReaderAllocation::Admitted(resources),
                ) => crate::pipeline::schema_coerce::CoercingReader::new_csv_admitted_with_record_types(
                    reader, &columns, record_types, policy, source_name, resources.clone(),
                ),
                _ => match schema {
                    SourceSchema::MultiRecord { record_types, .. } => {
                        crate::pipeline::schema_coerce::CoercingReader::new_with_record_types(
                            reader,
                            &columns,
                            record_types,
                            policy,
                            source_name,
                        )
                    }
                    _ => match numeric_observer {
                        Some(observer) => {
                            crate::pipeline::schema_coerce::CoercingReader::new_observing(
                                reader,
                                &columns,
                                policy,
                                source_name,
                                pretyped,
                                observer,
                            )
                        }
                        None => crate::pipeline::schema_coerce::CoercingReader::new(
                            reader,
                            &columns,
                            policy,
                            source_name,
                            pretyped,
                        ),
                    },
                },
            }
            .map_err(|error| match error {
                // Header admission can fail while coercion requests the raw
                // schema. Resource refusal and cancellation are control flow,
                // not compilation diagnostics.
                clinker_format::FormatError::Resource(_) => PipelineError::Format(error),
                clinker_format::FormatError::Interrupted => PipelineError::Interrupted,
                clinker_format::FormatError::Charset(_)
                | clinker_format::FormatError::Csv(_)
                | clinker_format::FormatError::Json(_)
                | clinker_format::FormatError::Xml(_)
                | clinker_format::FormatError::Io(_)
                    if matches!(
                        format,
                        clinker_plan::config::InputFormat::Csv(_)
                            | clinker_plan::config::InputFormat::Json(_)
                            | clinker_plan::config::InputFormat::Xml(_)
                    ) =>
                {
                    // Discovering columns can read source bytes. Keep malformed
                    // input and transport failures distinct from configuration,
                    // even before the first record reaches the pipeline.
                    PipelineError::Format(error)
                }
                other => PipelineError::Compilation {
                    transform_name: source_name.to_string(),
                    messages: vec![format!("schema coercion init error: {other}")],
                },
            })?;
            Ok(Box::new(coercing))
        }
        _ => Ok(reader),
    }
}

/// The effective column list a [`CoercingReader`](crate::pipeline::schema_coerce)
/// projects onto. `None` when the schema seeds no inline columns (`Generated` —
/// the reader synthesizes its own positional columns).
///
/// External `.schema.yaml` ([`SourceSchema::File`]) references are resolved to
/// their inline form at compile time, so `File` never reaches here.
///
/// # Errors
///
/// Returns [`PipelineError::Internal`] if an unresolved `File` schema reaches
/// runtime (a compile-time resolution-invariant breach).
fn coercible_columns(
    schema: &SourceSchema,
    source_name: &str,
) -> Result<Option<Vec<Column>>, PipelineError> {
    match schema {
        SourceSchema::File(path) => Err(PipelineError::PlanMismatch {
            op: "coercible_columns",
            node: source_name.to_string(),
            detail: format!(
                "external schema file '{path}' was not resolved to an inline form before runtime"
            ),
        }),
        other => Ok(other.bound_columns()),
    }
}

/// Convert a record value at a declared watermark column into the
/// canonical i64-nanoseconds event-time stamp folded into
/// [`crate::executor::watermark::PerSourceWatermarks`].
///
/// Accepts [`clinker_record::Value::DateTime`] (preserved at nano
/// resolution via `and_utc().timestamp_nanos_opt()`) and
/// [`clinker_record::Value::Date`] (anchored at 00:00:00 UTC). Null,
/// non-temporal, or out-of-`i64`-nanos-range values return `None`
/// and are silently skipped — late-record dropping is the time-window
/// operator's job.
fn value_to_event_time_nanos(value: &clinker_record::Value) -> Option<i64> {
    use clinker_record::Value;
    match value {
        Value::DateTime(nd) => nd.and_utc().timestamp_nanos_opt(),
        Value::Date(d) => d
            .and_hms_opt(0, 0, 0)
            .and_then(|nd| nd.and_utc().timestamp_nanos_opt()),
        _ => None,
    }
}

/// One ingest thread's outcome, collected by the executor entry once
/// dispatch has drained the paired receiver. The watermark
/// observations are folded back into the executor's owned
/// `PerSourceWatermarks` (per-(source, file) max-event-time map);
/// `total_count` increments `counters.total_count` and seeds the
/// `$source.count` pipeline-wide total.
#[derive(Debug)]
pub(super) struct IngestTaskOutcome {
    pub(super) source_name: String,
    pub(super) total_count: u64,
    /// The source observed cancellation; progress remains valid on this exit.
    pub(super) interrupted: bool,
    /// The walk stopped listening before the reader reached the end of its
    /// input, with no cancellation requested: the read stopped short and is
    /// not complete. Reported like an interrupted read, never as complete.
    pub(super) abandoned: bool,
    pub(super) watermark_observations: Vec<(Arc<str>, i64)>,
}

impl IngestTaskOutcome {
    fn new(source_name: String) -> Self {
        Self {
            source_name,
            total_count: 0,
            interrupted: false,
            abandoned: false,
            watermark_observations: Vec::new(),
        }
    }

    /// The reader stopped before the end of its input: the run was
    /// cancelled, or the walk stopped listening.
    pub(super) fn stopped_short(&self) -> bool {
        self.interrupted || self.abandoned
    }
}

/// Record that the walk dropped this Source's receiver before the reader
/// reached the end of its input.
///
/// Every push the reader makes, a record's, a rejection's or a document
/// boundary's, can meet the closed channel; each is reported here. Under a
/// requested cancellation the closed channel is the cancellation's teardown,
/// so the read is interrupted. Otherwise the walk stopped reading this
/// Source (it failed elsewhere), so the read is abandoned. Either way the
/// read is not complete.
fn stop_on_closed_channel(
    outcome: &mut IngestTaskOutcome,
    shutdown: Option<&crate::pipeline::shutdown::ShutdownToken>,
) {
    if shutdown.is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested) {
        outcome.interrupted = true;
    } else {
        outcome.abandoned = true;
    }
}

/// A Source reader's thread, named for its Source.
///
/// The thread's result is its outcome, or the failure it also sent as its
/// stream's last event. The name travels beside the handle so a join can say
/// which Source a failure belongs to even when the thread died without a
/// result.
pub(super) struct SourceWorker {
    source: Arc<str>,
    handle: std::thread::JoinHandle<
        Result<IngestTaskOutcome, crate::executor::source_stream::SourceReadFailure>,
    >,
}

impl SourceWorker {
    /// The reader thread `handle`, reading `source`.
    pub(super) fn new(
        source: &str,
        handle: std::thread::JoinHandle<
            Result<IngestTaskOutcome, crate::executor::source_stream::SourceReadFailure>,
        >,
    ) -> Self {
        Self {
            source: Arc::from(source),
            handle,
        }
    }

    /// Wait for the thread. A thread that died without a result yields the
    /// message it panicked with.
    fn join(
        self,
    ) -> (
        Arc<str>,
        Result<
            Result<IngestTaskOutcome, crate::executor::source_stream::SourceReadFailure>,
            String,
        >,
    ) {
        let result = self
            .handle
            .join()
            .map_err(|payload| panic_message(payload.as_ref()).to_string());
        (self.source, result)
    }
}

/// The message a panic carried, when it was text.
pub(super) fn panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("a non-text panic payload")
}

/// How a walk over a scope's Sources ended. It decides what a reader failure
/// the walk never reached becomes once the scope's workers are joined.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum WalkEnd {
    /// The walk ran to its end: an unreached reader failure is the run's
    /// error ([`join_source_workers`]).
    Completed,
    /// The walk stopped on the run's cancellation: the run is cancelled, and
    /// an unreached reader failure is logged
    /// ([`join_source_workers_after_interrupt`]).
    Interrupted,
    /// The walk failed: its error is the run's, and an unreached reader
    /// failure is logged ([`join_source_workers_after_failure`]).
    Failed,
}

impl WalkEnd {
    /// Join every finite worker as this walk end requires, returning the
    /// outcomes a completed or interrupted walk keeps. After a failed walk
    /// the outcomes are empty: the walk's error is the run's.
    pub(super) fn join_source_workers(
        self,
        workers: impl IntoIterator<Item = SourceWorker>,
        op: &'static str,
    ) -> Result<Vec<IngestTaskOutcome>, PipelineError> {
        match self {
            Self::Completed => join_source_workers(workers, op),
            Self::Interrupted => join_source_workers_after_interrupt(workers, op),
            Self::Failed => {
                join_source_workers_after_failure(workers);
                Ok(Vec::new())
            }
        }
    }
}

/// Join every finite worker after a walk that ran to its end, before
/// returning a genuine failure or all progress. The caller must drop
/// receivers and release paused consumers before entry.
///
/// A reader failure here is one the walk never reached: a Source the walk
/// stopped reading early. It is the run's error. A failure the walk did take,
/// yet ran to its end anyway, and a reader the walk stopped listening to
/// before its input ended, are invariant violations: a completed walk reads
/// every Source to its end.
pub(super) fn join_source_workers(
    workers: impl IntoIterator<Item = SourceWorker>,
    op: &'static str,
) -> Result<Vec<IngestTaskOutcome>, PipelineError> {
    let mut outcomes = Vec::new();
    let mut first_error = None;
    for worker in workers {
        let (source, joined) = worker.join();
        let result = match joined {
            Ok(Ok(outcome)) if outcome.abandoned => Err(PipelineError::Internal {
                op,
                node: source.to_string(),
                detail: "the walk completed without reading the Source to its end".to_string(),
            }),
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(failure)) => Err(failure.take().unwrap_or_else(|| PipelineError::Internal {
                op,
                node: source.to_string(),
                detail: "the walk completed after it took the Source's reader failure".to_string(),
            })),
            Err(message) => Err(PipelineError::Internal {
                op,
                node: source.to_string(),
                detail: format!("the Source's reader panicked: {message}"),
            }),
        };
        match result {
            Ok(outcome) => outcomes.push(outcome),
            Err(error) if first_error.is_none() => first_error = Some(error),
            Err(_) => {}
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(outcomes),
    }
}

/// Join every finite worker after the walk stopped on the run's
/// cancellation, keeping the cancellation as the run's outcome and the
/// progress of every reader that did not fail. The caller must drop
/// receivers and release paused consumers before entry.
///
/// A reader failure the walk had reached would have failed the walk instead,
/// so a failure here is one the walk never reached: later in its Source's
/// data, or on a Source the walk had not read. It is logged on the walk's
/// thread, naming the Source, and never reported in place of the
/// cancellation. The log does not claim the failure is unrelated to the
/// cancellation: a reader can fail on the teardown the cancellation itself
/// caused. A failure the walk did take, yet stopped as cancelled anyway, is
/// an invariant violation.
pub(super) fn join_source_workers_after_interrupt(
    workers: impl IntoIterator<Item = SourceWorker>,
    op: &'static str,
) -> Result<Vec<IngestTaskOutcome>, PipelineError> {
    let mut outcomes = Vec::new();
    let mut first_error = None;
    for worker in workers {
        let (source, joined) = worker.join();
        match joined {
            Ok(Ok(outcome)) => outcomes.push(outcome),
            Ok(Err(failure)) => match failure.take() {
                Some(error) => tracing::warn!(
                    source = &*source,
                    error = %error,
                    "the Source's reader stopped with an error after the run was cancelled; \
                     the run reports the cancellation"
                ),
                None if first_error.is_none() => {
                    first_error = Some(PipelineError::Internal {
                        op,
                        node: source.to_string(),
                        detail: "the walk stopped as cancelled after it took the Source's \
                                 reader failure"
                            .to_string(),
                    });
                }
                None => {}
            },
            Err(message) => tracing::warn!(
                source = &*source,
                error = %message,
                "the Source's reader panicked after the run was cancelled; \
                 the run reports the cancellation"
            ),
        }
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(outcomes),
    }
}

/// Join every finite worker after the walk failed, keeping the walk's error
/// as the run's. The caller must drop receivers and release paused consumers
/// before entry.
///
/// The walk reads each Source's events in order and fails at the first
/// failure it meets, a reader's included, so its error is the first cause in
/// data order. A reader failure the walk never reached came later in its
/// Source's data, or on a Source the walk had not reached: it is logged on
/// the walk's thread, naming the Source, never dropped silently, and never
/// reported in place of the walk's. A failure the walk took is already its
/// error and is not logged again.
pub(super) fn join_source_workers_after_failure(workers: impl IntoIterator<Item = SourceWorker>) {
    for worker in workers {
        let (source, joined) = worker.join();
        match joined {
            Ok(Ok(_)) => {}
            Ok(Err(failure)) => {
                if let Some(error) = failure.take() {
                    tracing::warn!(
                        source = &*source,
                        error = %error,
                        "the Source's reader also failed after the run had already failed; \
                         the run reports its first failure"
                    );
                }
            }
            Err(message) => tracing::warn!(
                source = &*source,
                error = %message,
                "the Source's reader thread panicked; the run reports its first failure"
            ),
        }
    }
}

/// Ingest one retained Source body into a bounded
/// [`SourceIngestChannel`](crate::executor::source_stream::SourceIngestChannel)
/// through the common finite reader path so the dispatch loop drains the paired
/// crossbeam `Receiver` via `recv`. Used uniformly by top-level and
/// composition-body Sources — no primary asymmetry.
///
/// Each ingested record is widened with two tail engine-stamped columns:
///
/// - `$source.file` (`FieldMetadata::SourceFile`) — per-record originating
///   file `Arc<str>` from `MultiFileFormatReader::current_source_file()`.
/// - `$source.name` (`FieldMetadata::SourceName`) — per-record originating
///   Source-node name as a shared `Arc<str>`.
///
/// The caller must supply the planner-retained resolved body; this function
/// never reconstructs schema or reader policy. Explicit reader cancellation
/// becomes an interrupted outcome retaining progress, before either caller
/// observes the Source lifecycle. Other failures retain their original
/// evidence even when shutdown has also been requested.
pub(super) fn ingest_source_body(
    body: clinker_plan::config::pipeline_node::SourceBody,
    input: crate::source::SourceInput,
    stream: crate::executor::source_stream::SourceIngestChannel,
    shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,
    failure_stop: crate::pipeline::shutdown::FailureStop,
    progress: Option<crate::progress::RunProgress>,
    source_runtime: SourceRuntimePolicy,
) -> Result<IngestTaskOutcome, PipelineError> {
    // Own progress outside every fallible setup/read/close boundary. Only an
    // explicit cancellation changes the terminal outcome; a concurrently
    // requested shutdown never erases a genuine reader or storage failure.
    let mut outcome = IngestTaskOutcome::new(body.source.name.clone());
    let caller_shutdown = shutdown_token.clone();
    match ingest_source_body_inner(
        body,
        input,
        stream,
        shutdown_token,
        failure_stop.clone(),
        progress,
        source_runtime,
        &mut outcome,
    ) {
        Ok(()) => {}
        Err(PipelineError::Interrupted)
        | Err(PipelineError::Format(clinker_format::FormatError::Interrupted)) => {
            if failure_stop.is_stopped()
                && !caller_shutdown
                    .as_ref()
                    .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
            {
                outcome.abandoned = true;
            } else {
                outcome.interrupted = true;
            }
        }
        Err(PipelineError::Format(clinker_format::FormatError::Resource(resource)))
            if resource.kind == clinker_record::owned_storage::ResourceErrorKind::Cancelled =>
        {
            if failure_stop.is_stopped()
                && !caller_shutdown
                    .as_ref()
                    .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
            {
                outcome.abandoned = true;
            } else {
                outcome.interrupted = true;
            }
        }
        Err(error) => return Err(error),
    }
    Ok(outcome)
}

#[allow(clippy::too_many_arguments)]
fn ingest_source_body_inner(
    body: clinker_plan::config::pipeline_node::SourceBody,
    input: crate::source::SourceInput,
    stream: crate::executor::source_stream::SourceIngestChannel,
    shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,
    failure_stop: crate::pipeline::shutdown::FailureStop,
    progress: Option<crate::progress::RunProgress>,
    source_runtime: SourceRuntimePolicy,
    outcome: &mut IngestTaskOutcome,
) -> Result<(), PipelineError> {
    let src_cfg = body.source.clone();
    // Branch once on transport. The file arm builds the
    // MultiFileFormatReader + schema-coercion stack and hands the
    // resulting `Box<dyn FormatReader>` to the shared driver as a
    // `RecordSource`; the records arm hands its already-built row
    // yielder straight through. Everything downstream of the source
    // reader — schema widening, document boundaries, watermark
    // observation, channel push — is identical, so it lives in
    // `drive_record_source`.
    match input {
        crate::source::SourceInput::Files(files) => {
            if files.is_empty() {
                return Err(PipelineError::Config(
                    clinker_plan::config::ConfigError::Validation(format!(
                        "source {} has empty file list",
                        src_cfg.name.quoted_name()
                    )),
                ));
            }
            let raw_reader = build_multi_file_reader(
                &src_cfg,
                &body.schema,
                files,
                progress.clone(),
                stream.allocation_resources().clone(),
            )?;
            let src_reader = wrap_reader_with_schema_coercion(
                raw_reader,
                &src_cfg,
                &body.schema,
                body.on_unmapped.clone(),
                None,
                &ReaderAllocation::Admitted(stream.allocation_resources().clone()),
            )?;
            // The file arm reaches the shared driver through the blanket
            // `RecordSource for Box<dyn FormatReader>` impl.
            let physical_columns =
                if matches!(src_cfg.format, clinker_plan::config::InputFormat::Csv(_)) {
                    body.schema.as_columns().unwrap_or_default()
                } else {
                    &[]
                };
            drive_record_source(
                src_cfg,
                physical_columns,
                Box::new(src_reader),
                stream,
                shutdown_token,
                failure_stop,
                source_runtime,
                outcome,
            )
        }
        // A non-file transport reads no files, so it credits none. The run's
        // file denominator was already withdrawn for this shape.
        crate::source::SourceInput::Records(src_reader) => drive_record_source(
            src_cfg,
            &[],
            src_reader,
            stream,
            shutdown_token,
            failure_stop,
            source_runtime,
            outcome,
        ),
    }
}

/// Drive one Source's [`RecordSource`](crate::source::RecordSource) to
/// completion, widening every record with the `$source.*` engine-stamped
/// tail columns, emitting document-boundary punctuation, observing
/// event-time watermarks, and pushing into `stream`. Shared by both the
/// file and non-file ingest arms — see [`ingest_source_body`].
///
/// `stream` is dropped last, on every return: the reader and everything else
/// this body holds in the Source's name are released before its sender. The
/// stream's terminal event is sent through its
/// [`SourceStreamEnd`](crate::executor::source_stream::SourceStreamEnd) only
/// after this returns, so a walk that takes it sees the Source's charge
/// settled.
#[allow(clippy::too_many_arguments)]
fn drive_record_source(
    src_cfg: clinker_plan::config::SourceConfig,
    physical_columns: &[Column],
    src_reader: Box<dyn crate::source::RecordSource>,
    mut stream: crate::executor::source_stream::SourceIngestChannel,
    shutdown_token: Option<crate::pipeline::shutdown::ShutdownToken>,
    failure_stop: crate::pipeline::shutdown::FailureStop,
    source_runtime: SourceRuntimePolicy,
    outcome: &mut IngestTaskOutcome,
) -> Result<(), PipelineError> {
    {
        let mut src_reader = src_reader;
        let shutdown_for_poll = shutdown_token.clone();
        // Hand the reader a linked token carrying `failure_stop` as a
        // secondary stop flag so a network reader (e.g. `RestSource`) wakes
        // between HTTP pages on downstream failure without mutating the
        // caller's `ShutdownToken`. `shutdown_for_poll` keeps only the
        // caller's token so failure stops are recorded as `abandoned`, never
        // `interrupted`.
        let reader_token = match shutdown_token {
            Some(token) => token.with_secondary_stop(failure_stop.handle()),
            None => crate::pipeline::shutdown::ShutdownToken::detached()
                .with_secondary_stop(failure_stop.handle()),
        };
        src_reader.set_shutdown_token(reader_token);
        // Schema work shares the run capacity, but an already-requested
        // shutdown is handled by the established graceful-stop check at the
        // top of the record loop. Turning it into a schema error here would
        // change a clean interruption into a failed run.
        let schema_permit = source_runtime
            .acquire(None, None)
            .ok_or(PipelineError::Interrupted)?;
        let reader_schema = src_reader.schema()?;
        drop(schema_permit);

        // Widen the reader schema with `$source.file`, `$source.name`,
        // and `$source.event_time` engine-stamped tail columns. The
        // stamps travel with every record so downstream operators
        // resolve them per-record via column reads (see
        // `dispatch::source_file_arc_of`, `dispatch::source_name_arc_of`,
        // and the time-windowed aggregate arm) instead of indexing
        // external row-keyed Vecs. Tail order is load-bearing — see
        // `bind_schema::columns_from_decl`: `$ck.<field>` shadows first,
        // then `$widened`, then `$source.file`, then `$source.name`,
        // then `$source.event_time` last.
        let mut widened_builder =
            clinker_record::SchemaBuilder::with_capacity(reader_schema.column_count() + 3);
        for (idx, col) in reader_schema.columns().iter().enumerate() {
            widened_builder = match reader_schema.field_metadata(idx) {
                Some(meta) => widened_builder.with_field_meta(col.as_ref(), meta.clone()),
                None => widened_builder.with_field(col.as_ref()),
            };
        }
        let widened_schema = widened_builder
            .with_field_meta(
                clinker_plan::config::pipeline_node::SOURCE_FILE_COLUMN,
                clinker_record::FieldMetadata::source_file(),
            )
            .with_field_meta(
                clinker_plan::config::pipeline_node::SOURCE_NAME_COLUMN,
                clinker_record::FieldMetadata::source_name(),
            )
            .with_field_meta(
                clinker_plan::config::pipeline_node::SOURCE_EVENT_TIME_COLUMN,
                clinker_record::FieldMetadata::source_event_time(),
            )
            .build();

        // Rejected source attempts use one common spill schema regardless of
        // rejection kind. It mirrors the reader columns, carries a reserved
        // decoded-physical-row slot, then uses the same three source stamps as
        // successful rows. A declared-type failure leaves the raw slot Null;
        // an undeclared discriminator or fan-out ceiling breach fills it
        // without fabricating a declared record layout. The source-order
        // barrier can therefore spill and merge every kind in one
        // ordinal-ordered stream.
        let rejection_schema =
            clinker_plan::plan::dlq_layout::source_rejection_schema(&reader_schema);

        // Fallback `$source.file` for records whose reader exposes no
        // per-record file identity (`current_source_file() == None`):
        // single-file readers and every non-file transport. Derived from
        // the Source node name so a pathless source has one stable
        // synthetic identifier. The document-boundary `need_new_doc`
        // logic keys on this Arc by pointer equality, so a single stable
        // Arc yields exactly one document per pathless source rather than
        // a fresh document per record.
        let static_source_file: Arc<str> = if src_cfg.path_str().is_empty() {
            Arc::from(format!("<source:{}>", src_cfg.name))
        } else {
            Arc::from(src_cfg.path_str())
        };
        let source_name_arc: Arc<str> = Arc::from(src_cfg.name.as_str());

        let (watermark_column_idx, delay_nanos): (Option<usize>, i64) = match src_cfg
            .watermark
            .as_ref()
        {
            None => (None, 0),
            Some(wm) => {
                let idx = widened_schema.index(wm.column.as_str()).ok_or_else(|| {
                    PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
                        "source {} declares watermark.column = '{}' but no such column \
                         exists on the runtime schema (declared columns: {:?})",
                        src_cfg.name.quoted_name(),
                        wm.column,
                        widened_schema.columns(),
                    )))
                })?;
                // Saturating i64 nanos — a 292-year `Duration` is the
                // theoretical ceiling. Anything beyond saturates to
                // `i64::MAX` and stays a useful (if extreme) shift.
                let delay_nanos = wm
                    .delay
                    .map(|d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
                    .unwrap_or(0);
                (Some(idx), delay_nanos)
            }
        };

        let preserve_empty_physical_files = stream.has_order_barrier();
        let mut read_attempts: u64 = 0;
        let source_name_value = clinker_record::Value::from(source_name_arc.as_ref());
        let mut file_value: Option<(Arc<str>, clinker_record::Value)> = None;
        // First successfully decoded body record for the current physical
        // file, kept together with the exact identity minted for it. A
        // trailer-level structural failure selects this pair as its DLQ
        // representative instead of fabricating a later ordinal.
        let mut file_representative: Option<(
            Arc<str>,
            clinker_record::Record,
            crate::executor::stream_event::SourceRowId,
        )> = None;
        // Per-file envelope-level stack, outermost (file-level) first.
        //
        // A single-level source (XML, JSON, EDIFACT, plain CSV) holds at
        // most one entry: the file-level document opened from the reader's
        // pre-scan. A multi-level source (EDI X12 ISA → GS → ST) pushes a
        // child context per nested `OpenLevel` event and pops it on the
        // matching `CloseLevel`, so the stack depth tracks the live
        // envelope nesting. The INNERMOST entry (`last()`) is the context
        // every body record carries — its flattened sections expose every
        // enclosing level's `$doc.<section>.<field>` through the unchanged
        // two-level lookup. Envelope sections are empty until reader-side
        // pre-scan lands; absent sections resolve to `Value::Null` per the
        // streaming-resolver convention.
        // The file currently being streamed is the `source_file` of the
        // file-level document at the base of the stack (`doc_stack[0]`), so
        // no separate file-tracking variable is needed — the stack is the
        // single source of truth for both the live nesting and the open
        // file's identity.
        let mut doc_stack: Vec<SharedStorage<clinker_record::DocumentContext>> = Vec::new();
        loop {
            // Ordered sources do not publish body attempts until the complete
            // physical file closes. Poll at the ingest boundary as well as in
            // the dispatcher so cancellation can discard an in-progress
            // barrier instead of waiting for its whole reader to finish.
            if shutdown_for_poll
                .as_ref()
                .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
            {
                outcome.interrupted = true;
                break;
            }
            if failure_stop.is_stopped() {
                outcome.abandoned = true;
                break;
            }
            if source_runtime
                .preview()
                .records_per_source()
                .is_some_and(|limit| read_attempts >= limit.get())
            {
                break;
            }
            let Some(read_permit) =
                source_runtime.acquire(shutdown_for_poll.as_ref(), Some(&failure_stop))
            else {
                if shutdown_for_poll
                    .as_ref()
                    .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
                {
                    outcome.interrupted = true;
                } else {
                    outcome.abandoned = true;
                }
                break;
            };
            read_attempts = read_attempts.saturating_add(1);
            let next_record = src_reader.next_record();
            drop(read_permit);
            match next_record {
                Ok(Some(record)) => {
                    outcome.total_count = outcome.total_count.checked_add(1).ok_or_else(|| {
                        PipelineError::Internal {
                            op: "source-ingest-count",
                            node: src_cfg.name.clone(),
                            detail: String::from(
                                "source record count cannot advance beyond u64::MAX",
                            ),
                        }
                    })?;
                    let file_arc = src_reader
                        .current_source_file()
                        .cloned()
                        .unwrap_or_else(|| Arc::clone(&static_source_file));
                    // Document boundary detection: on the first record, or
                    // when the reader transitions to a new file, close the
                    // prior file's whole level stack and open a fresh
                    // file-level document whose Arc is shared across all
                    // records of this file.
                    if stack_belongs_to_other_file(&doc_stack, &file_arc) {
                        open_file_level_doc(
                            &src_cfg,
                            &mut stream,
                            &mut doc_stack,
                            &mut src_reader,
                            &file_arc,
                        )?;
                    }
                    // Apply the envelope boundaries the reader crossed to
                    // reach this record BEFORE stamping it, so the record
                    // carries the innermost level it actually sits inside.
                    // A reader queues `OpenLevel`/`CloseLevel` as it crosses
                    // each envelope segment during `next_record`; draining
                    // here puts every level opened ahead of this record on
                    // the stack first, and pops every level that closed
                    // before it.
                    apply_source_lifecycle_events(
                        &src_cfg,
                        &mut stream,
                        &mut doc_stack,
                        &mut src_reader,
                        &file_arc,
                        preserve_empty_physical_files,
                    )?;
                    let mut values = record.into_values();
                    values.reserve_exact(widened_schema.column_count() - values.len());
                    let event_time_value: clinker_record::Value = if let Some(idx) =
                        watermark_column_idx
                        && let Some(value) = values.get(idx)
                        && let Some(raw_nanos) = value_to_event_time_nanos(value)
                    {
                        let effective = raw_nanos.saturating_sub(delay_nanos);
                        outcome
                            .watermark_observations
                            .push((Arc::clone(&file_arc), effective));
                        clinker_record::Value::Integer(effective)
                    } else {
                        clinker_record::Value::Null
                    };
                    // Rows of one file share its name's storage.
                    if !file_value
                        .as_ref()
                        .is_some_and(|(file, _)| Arc::ptr_eq(file, &file_arc))
                    {
                        file_value = Some((
                            Arc::clone(&file_arc),
                            clinker_record::Value::from(file_arc.as_ref()),
                        ));
                    }
                    values.extend(file_value.as_ref().map(|(_, value)| value.clone()));
                    values.push(source_name_value.clone());
                    values.push(event_time_value);
                    let mut widened_record =
                        clinker_record::Record::new(widened_schema.clone(), values);
                    // The record carries the INNERMOST open level, so its
                    // `$doc.*` sees every enclosing envelope's sections.
                    if let Some(ctx) = doc_stack.last() {
                        widened_record.set_doc_ctx(ctx.clone());
                    }
                    let representative_record = file_representative
                        .as_ref()
                        .filter(|(representative_file, _, _)| {
                            Arc::ptr_eq(representative_file, &file_arc)
                        })
                        .is_none()
                        .then(|| widened_record.clone());
                    // A closed channel means the walk dropped this Source's
                    // receiver before the reader reached the end of its
                    // input: the run's cancellation tore the walk down, or
                    // the walk failed elsewhere and stopped listening. Either
                    // way the read is not complete: stop producing and record
                    // it as interrupted or abandoned.
                    match stream.push(widened_record) {
                        Ok(row_id) => {
                            if let Some(record) = representative_record {
                                file_representative = Some((Arc::clone(&file_arc), record, row_id));
                            }
                        }
                        Err(crate::executor::source_stream::SourceStreamError::Closed) => {
                            stop_on_closed_channel(outcome, shutdown_for_poll.as_ref());
                            break;
                        }
                        Err(
                            crate::executor::source_stream::SourceStreamError::OrdinalExhausted {
                                source,
                            },
                        ) => {
                            return Err(PipelineError::Internal {
                                op: "source-ingest-identity",
                                node: src_cfg.name.clone(),
                                detail: format!(
                                    "source row identity exhausted for {source}: ordinal cannot advance beyond u64::MAX"
                                ),
                            });
                        }
                        Err(crate::executor::source_stream::SourceStreamError::OrderViolation(
                            error,
                        )) => return Err(*error),
                    }
                }
                Ok(None) => {
                    // RecordSource transports may signal cancellation as EOF.
                    // Observe it here, before declaring the source complete.
                    if shutdown_for_poll
                        .as_ref()
                        .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
                    {
                        outcome.interrupted = true;
                        break;
                    }
                    if failure_stop.is_stopped() {
                        outcome.abandoned = true;
                        break;
                    }
                    // End of input. The reader may still hold trailing
                    // envelope events — a header-only interchange (envelope
                    // structure, zero body records), or an inner envelope
                    // that closed, or even one that opened, after the last
                    // body record. Applying them here, NOT skipping them, is
                    // load-bearing: a trailing `OpenLevel` left unapplied
                    // would leave the level stack unbalanced and every
                    // downstream `DocumentClose` count would be off,
                    // aborting the run. This is the symmetric end of the
                    // before-record drain above — every event a reader
                    // queues is applied, whether a record follows it or not.
                    //
                    // The reader's own `current_source_file()` names the
                    // file these trailing events belong to: a header-only
                    // interchange for a NEW file (one whose body produced no
                    // record) points here at that new file, and
                    // `apply_source_lifecycle_events` then transitions to it,
                    // closing the prior file's stack first. The static
                    // fallback covers a single-file reader with no
                    // per-record file identity.
                    let file_arc = src_reader
                        .current_source_file()
                        .cloned()
                        .unwrap_or_else(|| Arc::clone(&static_source_file));
                    apply_source_lifecycle_events(
                        &src_cfg,
                        &mut stream,
                        &mut doc_stack,
                        &mut src_reader,
                        &file_arc,
                        preserve_empty_physical_files,
                    )?;
                    break;
                }
                Err(clinker_format::FormatError::Interrupted) => {
                    if failure_stop.is_stopped()
                        && !shutdown_for_poll
                            .as_ref()
                            .is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
                    {
                        outcome.abandoned = true;
                        break;
                    }
                    return Err(PipelineError::Interrupted);
                }
                Err(clinker_format::FormatError::DeclaredType(failure)) => {
                    let clinker_format::error::DeclaredTypeFailure {
                        source: _,
                        field,
                        column,
                        declared_type,
                        original_value,
                        mut original_record,
                        message,
                    } = *failure;
                    outcome.total_count = outcome.total_count.checked_add(1).ok_or_else(|| {
                        PipelineError::Internal {
                            op: "source-ingest-count",
                            node: src_cfg.name.clone(),
                            detail: String::from(
                                "source record count cannot advance beyond u64::MAX",
                            ),
                        }
                    })?;
                    let file_arc = src_reader
                        .current_source_file()
                        .cloned()
                        .unwrap_or_else(|| Arc::clone(&static_source_file));
                    if stack_belongs_to_other_file(&doc_stack, &file_arc) {
                        open_file_level_doc(
                            &src_cfg,
                            &mut stream,
                            &mut doc_stack,
                            &mut src_reader,
                            &file_arc,
                        )?;
                    }
                    apply_source_lifecycle_events(
                        &src_cfg,
                        &mut stream,
                        &mut doc_stack,
                        &mut src_reader,
                        &file_arc,
                        preserve_empty_physical_files,
                    )?;
                    let doc_ctx = rejection_document_context(
                        &src_cfg,
                        &doc_stack,
                        &file_arc,
                        stream.allocation_resources(),
                    )?;
                    original_record = stamp_source_rejection_record(
                        &rejection_schema,
                        reader_schema.column_count(),
                        reader_schema
                            .columns()
                            .iter()
                            .map(|column| {
                                // CSV coercion retains the physical input row
                                // on failure. Resolve its declared aliases before
                                // stamping onto the logical rejection schema.
                                let physical = physical_columns
                                    .iter()
                                    .find(|declared| declared.name == column.as_ref())
                                    .map_or(column.as_ref(), Column::physical_name);
                                original_record
                                    .get(physical)
                                    .cloned()
                                    .unwrap_or(clinker_record::Value::Null)
                            })
                            .collect(),
                        clinker_record::Value::Null,
                        &doc_ctx,
                        &file_arc,
                        &source_name_arc,
                    )?;
                    let row_id = stream.reserve_rejected_row_id().map_err(|err| {
                        PipelineError::Internal {
                            op: "source-ingest-identity",
                            node: src_cfg.name.clone(),
                            detail: err.to_string(),
                        }
                    })?;
                    let event = crate::executor::dlq::SourceRejectionEvent::declared_type(
                        row_id,
                        Arc::clone(&source_name_arc),
                        file_arc,
                        column,
                        field,
                        declared_type,
                        original_record,
                        original_value,
                        message,
                    );
                    match stream.push_rejection(event) {
                        Ok(()) => {}
                        Err(crate::executor::source_stream::SourceStreamError::Closed) => {
                            stop_on_closed_channel(outcome, shutdown_for_poll.as_ref());
                            break;
                        }
                        Err(
                            crate::executor::source_stream::SourceStreamError::OrdinalExhausted {
                                source,
                            },
                        ) => {
                            return Err(PipelineError::Internal {
                                op: "source-ingest-identity",
                                node: src_cfg.name.clone(),
                                detail: format!(
                                    "source row identity exhausted for {source}: ordinal cannot advance beyond u64::MAX"
                                ),
                            });
                        }
                        Err(crate::executor::source_stream::SourceStreamError::OrderViolation(
                            error,
                        )) => return Err(*error),
                    }
                }
                Err(clinker_format::FormatError::FanOutLimit(failure)) => {
                    let clinker_format::error::FanOutLimitFailure {
                        field,
                        limit,
                        actual,
                        original_record: raw_record,
                    } = *failure;
                    outcome.total_count = outcome.total_count.checked_add(1).ok_or_else(|| {
                        PipelineError::Internal {
                            op: "source-ingest-count",
                            node: src_cfg.name.clone(),
                            detail: String::from(
                                "source record count cannot advance beyond u64::MAX",
                            ),
                        }
                    })?;
                    let file_arc = src_reader
                        .current_source_file()
                        .cloned()
                        .unwrap_or_else(|| Arc::clone(&static_source_file));
                    if stack_belongs_to_other_file(&doc_stack, &file_arc) {
                        open_file_level_doc(
                            &src_cfg,
                            &mut stream,
                            &mut doc_stack,
                            &mut src_reader,
                            &file_arc,
                        )?;
                    }
                    apply_source_lifecycle_events(
                        &src_cfg,
                        &mut stream,
                        &mut doc_stack,
                        &mut src_reader,
                        &file_arc,
                        preserve_empty_physical_files,
                    )?;
                    let doc_ctx = rejection_document_context(
                        &src_cfg,
                        &doc_stack,
                        &file_arc,
                        stream.allocation_resources(),
                    )?;
                    let original_record = stamp_source_rejection_record(
                        &rejection_schema,
                        reader_schema.column_count(),
                        vec![clinker_record::Value::Null; reader_schema.column_count()],
                        raw_record,
                        &doc_ctx,
                        &file_arc,
                        &source_name_arc,
                    )?;
                    let row_id = stream.reserve_rejected_row_id().map_err(|err| {
                        PipelineError::Internal {
                            op: "source-ingest-identity",
                            node: src_cfg.name.clone(),
                            detail: err.to_string(),
                        }
                    })?;
                    let event = crate::executor::dlq::SourceRejectionEvent::fan_out_limit(
                        row_id,
                        Arc::clone(&source_name_arc),
                        file_arc,
                        field,
                        limit,
                        actual,
                        original_record,
                    );
                    match stream.push_rejection(event) {
                        Ok(()) => {}
                        Err(crate::executor::source_stream::SourceStreamError::Closed) => {
                            stop_on_closed_channel(outcome, shutdown_for_poll.as_ref());
                            break;
                        }
                        Err(
                            crate::executor::source_stream::SourceStreamError::OrdinalExhausted {
                                source,
                            },
                        ) => {
                            return Err(PipelineError::Internal {
                                op: "source-ingest-identity",
                                node: src_cfg.name.clone(),
                                detail: format!(
                                    "source row identity exhausted for {source}: ordinal cannot advance beyond u64::MAX"
                                ),
                            });
                        }
                        Err(crate::executor::source_stream::SourceStreamError::OrderViolation(
                            error,
                        )) => return Err(*error),
                    }
                }
                Err(clinker_format::FormatError::UnknownRecordType(failure))
                    if src_cfg.dlq_granularity == clinker_plan::config::DlqGranularity::Record =>
                {
                    let clinker_format::error::UnknownRecordTypeFailure {
                        row,
                        discriminator,
                        raw_record,
                        message,
                    } = *failure;
                    outcome.total_count = outcome.total_count.checked_add(1).ok_or_else(|| {
                        PipelineError::Internal {
                            op: "source-ingest-count",
                            node: src_cfg.name.clone(),
                            detail: String::from(
                                "source record count cannot advance beyond u64::MAX",
                            ),
                        }
                    })?;
                    let file_arc = src_reader
                        .current_source_file()
                        .cloned()
                        .unwrap_or_else(|| Arc::clone(&static_source_file));
                    if stack_belongs_to_other_file(&doc_stack, &file_arc) {
                        open_file_level_doc(
                            &src_cfg,
                            &mut stream,
                            &mut doc_stack,
                            &mut src_reader,
                            &file_arc,
                        )?;
                    }
                    apply_source_lifecycle_events(
                        &src_cfg,
                        &mut stream,
                        &mut doc_stack,
                        &mut src_reader,
                        &file_arc,
                        preserve_empty_physical_files,
                    )?;
                    let doc_ctx = rejection_document_context(
                        &src_cfg,
                        &doc_stack,
                        &file_arc,
                        stream.allocation_resources(),
                    )?;
                    let mut body_values =
                        vec![clinker_record::Value::Null; reader_schema.column_count()];
                    let record_type_index = reader_schema.index("record_type").ok_or_else(|| {
                        PipelineError::PlanMismatch {
                            op: "source-ingest-rejection",
                            node: src_cfg.name.clone(),
                            detail: String::from(
                                "an unknown multi-record discriminator reached ingest without the reserved record_type column",
                            ),
                        }
                    })?;
                    body_values[record_type_index] =
                        clinker_record::Value::from(discriminator.as_str());
                    let original_record = stamp_source_rejection_record(
                        &rejection_schema,
                        reader_schema.column_count(),
                        body_values,
                        raw_record,
                        &doc_ctx,
                        &file_arc,
                        &source_name_arc,
                    )?;
                    let row_id = stream.reserve_rejected_row_id().map_err(|err| {
                        PipelineError::Internal {
                            op: "source-ingest-identity",
                            node: src_cfg.name.clone(),
                            detail: err.to_string(),
                        }
                    })?;
                    let event = crate::executor::dlq::SourceRejectionEvent::unknown_record_type(
                        row_id,
                        Arc::clone(&source_name_arc),
                        file_arc,
                        row,
                        original_record,
                        discriminator,
                        message,
                    );
                    match stream.push_rejection(event) {
                        Ok(()) => {}
                        Err(crate::executor::source_stream::SourceStreamError::Closed) => {
                            stop_on_closed_channel(outcome, shutdown_for_poll.as_ref());
                            break;
                        }
                        Err(
                            crate::executor::source_stream::SourceStreamError::OrdinalExhausted {
                                source,
                            },
                        ) => {
                            return Err(PipelineError::Internal {
                                op: "source-ingest-identity",
                                node: src_cfg.name.clone(),
                                detail: format!(
                                    "source row identity exhausted for {source}: ordinal cannot advance beyond u64::MAX"
                                ),
                            });
                        }
                        Err(crate::executor::source_stream::SourceStreamError::OrderViolation(
                            error,
                        )) => return Err(*error),
                    }
                }
                Err(other) => {
                    // Two error classes condemn the WHOLE source file rather
                    // than aborting the run under `dlq_granularity: document`:
                    // an envelope trailer's declared count disagreeing with
                    // the body the reader streamed (X12 SE/GE/IEA, EDIFACT
                    // UNT/UNZ, HL7 BTS/FTS, a multi-record trailer), and a
                    // multi-record structural failure (an unknown record-type
                    // discriminator, a body record after the trailer). The
                    // unknown-tag case reaches this branch only under document
                    // granularity; record-grained continue was handled above.
                    // A trailer count is only known at the trailer,
                    // AFTER every body record it counts has already streamed,
                    // so the document cannot be rejected before its first
                    // record. Instead, tag the file's close with a
                    // structural-reject payload carrying a representative
                    // document record; the consumer-side Source arm marks the
                    // file failed through the #97 reject seam, and #97's
                    // per-file Output buffer rejects every already-streamed
                    // record of the file at its close. Genuine corruption
                    // (truncation, bad delimiters, control-number echo
                    // mismatch) is neither class and keeps aborting even
                    // under the opt-in.
                    if other.is_document_structural()
                        && src_cfg.dlq_granularity == clinker_plan::config::DlqGranularity::Document
                    {
                        let file_arc = src_reader
                            .current_source_file()
                            .cloned()
                            .unwrap_or_else(|| Arc::clone(&static_source_file));
                        // A malformed file whose FIRST body record fails — for
                        // example an unknown tag under document granularity on
                        // an early line of file N>=2 of a multi-file source —
                        // condemns a file the driver
                        // has NOT yet opened a document for: the reader already
                        // advanced `current_source_file()` to the condemned
                        // file, but the open level stack still belongs to the
                        // PREVIOUS (clean) file, because the driver only closes
                        // a file's document when the next file's first record
                        // arrives and here an error arrived first. Close that
                        // prior file's stack CLEANLY so the reject rides the
                        // condemned file's OWN synthesized context (below), not
                        // the clean predecessor's document close: the reject
                        // seam keys on the representative record's `$source.file`
                        // stamp, so the file grain stays correct either way, but
                        // letting a clean file's close carry a foreign reject
                        // payload leaves the boundary stream internally
                        // inconsistent. A single-file source, and a condemned
                        // file whose own records already opened its document,
                        // leave the base owned by `file_arc`, so this is a
                        // no-op.
                        if stack_belongs_to_other_file(&doc_stack, &file_arc) {
                            close_open_levels(&mut stream, &mut doc_stack)?;
                        }
                        // The document context the reject keys on. A malformed
                        // file that streamed at least one body record has its
                        // level stack open, so use the innermost level. A
                        // ZERO-body malformed envelope (a trailer claiming a
                        // count with no body segment — X12 `ISA … IEA*5~`,
                        // EDIFACT `UNB … UNZ` with no `UNH`, HL7 `BHS`/`BTS`
                        // with no `MSH`), and a first-record failure whose
                        // prior-file stack was just closed above, leave the
                        // stack empty, so synthesize a file-level context from
                        // the file grain instead.
                        let doc_ctx = rejection_document_context(
                            &src_cfg,
                            &doc_stack,
                            &file_arc,
                            stream.allocation_resources(),
                        )?;
                        let (rep_record, rejected_row_id) = match file_representative
                            .as_ref()
                            .filter(|(representative_file, _, _)| {
                                Arc::ptr_eq(representative_file, &file_arc)
                            }) {
                            Some((_, record, row_id)) => (record.clone(), *row_id),
                            None => {
                                // A zero-body or first-record structural
                                // failure has no decoded row to select. Only
                                // that case mints a rejected-attempt identity
                                // for the synthetic representative.
                                let record = build_representative_record(
                                    &widened_schema,
                                    &doc_ctx,
                                    &file_arc,
                                    &source_name_arc,
                                );
                                let row_id = stream.reserve_rejected_row_id().map_err(|err| {
                                    PipelineError::Internal {
                                        op: "source-ingest-identity",
                                        node: src_cfg.name.clone(),
                                        detail: err.to_string(),
                                    }
                                })?;
                                (record, row_id)
                            }
                        };
                        let reject = crate::executor::stream_event::StructuralReject {
                            record: rep_record,
                            row_num: rejected_row_id,
                            message: other.to_string(),
                            failed_at: crate::executor::DlqFailureStamp::now(),
                        };
                        emit_structural_reject_close(
                            &mut stream,
                            &mut doc_stack,
                            &doc_ctx,
                            reject,
                        )?;
                        // A trailer-count error fires at the file's closing
                        // segment (fully consumed); a mid-file validation
                        // failure (unknown tag, body after trailer) abandons
                        // the file's unread remainder — either way the whole
                        // file is already condemned above. Advance to the
                        // next file of a multi-file source and keep
                        // streaming — dead-lettering one malformed file must
                        // not silently drop the clean files after it (that
                        // would turn the prior loud run-abort into a silent
                        // partial success). With the failed file's level stack
                        // already drained above, the next record reopens a
                        // fresh file-level document. A single-file source has
                        // no next file, so this breaks at end-of-input.
                        if src_reader.advance_to_next_file()? {
                            continue;
                        }
                        break;
                    }
                    return Err(other.into());
                }
            }
        }
        // A document boundary's push carries no outcome, so the channel keeps
        // the closure it met; a read whose last pushes were boundaries is
        // reported short here, before anything more is pushed into a channel
        // no one reads.
        if stream.receiver_dropped() {
            stop_on_closed_channel(outcome, shutdown_for_poll.as_ref());
        }
        if !outcome.stopped_short() {
            // Close every level still open at end-of-input, innermost first.
            // This balances both the file-level document and any nested level
            // a reader left open (a truncated `--dry-run -n` read, or a reader
            // that opens a level it never explicitly closes).
            close_open_levels(&mut stream, &mut doc_stack)?;
            // A close can be the push that meets the closed channel.
            if stream.receiver_dropped() {
                stop_on_closed_channel(outcome, shutdown_for_poll.as_ref());
            }
        }
        // On a short read the still-open ordered barrier is deliberately not
        // closed: dropping `stream` aborts it, removes partial spill files,
        // and balances its arbitrator charges without releasing partial data.
        // `stream` drops on return, after this block's locals; the caller
        // then ends the stream through its `SourceStreamEnd`.
        Ok(())
    }
}

/// `true` when no file-level document is open yet, or the open stack
/// belongs to a different file than `file_arc` — i.e. the driver must open
/// a fresh file-level document (closing the prior file's stack first)
/// before streaming `file_arc`'s records or applying its envelope events.
///
/// The file-level document sits at the base of the stack (`doc_stack[0]`)
/// and carries the file's `source_file` identity, so this is a pointer
/// comparison against that base — the same `Arc::ptr_eq` discriminator the
/// reader uses to mark file transitions.
fn stack_belongs_to_other_file(
    doc_stack: &[SharedStorage<clinker_record::DocumentContext>],
    file_arc: &Arc<str>,
) -> bool {
    match doc_stack.first() {
        None => true,
        Some(file_doc) => !Arc::ptr_eq(file_doc.source_file(), file_arc),
    }
}

/// Push a document-boundary punctuation.
///
/// A closed channel during punctuation delivery carries the same meaning as
/// during record delivery: the walk dropped the receiver before the reader
/// reached the end of its input. It is not an error, so it does not fail the
/// read here; the channel keeps the closure, the driver's next record push
/// meets it too, and the driver reports the read as stopped short through
/// [`stop_on_closed_channel`] before it returns.
fn push_doc_punctuation(
    stream: &mut crate::executor::source_stream::SourceIngestChannel,
    punct: crate::executor::stream_event::Punctuation,
) -> Result<(), PipelineError> {
    match stream.push_punctuation(punct) {
        Ok(()) | Err(crate::executor::source_stream::SourceStreamError::Closed) => Ok(()),
        Err(crate::executor::source_stream::SourceStreamError::OrdinalExhausted { source }) => {
            Err(PipelineError::Internal {
                op: "source-ingest-identity",
                node: String::new(),
                detail: format!(
                    "source row identity exhausted for {source}: ordinal cannot advance beyond u64::MAX"
                ),
            })
        }
        Err(crate::executor::source_stream::SourceStreamError::OrderViolation(error)) => {
            Err(*error)
        }
    }
}

/// Close every open level on `doc_stack`, innermost first, draining it to
/// empty.
///
/// Each `DocumentOpen` is balanced by exactly one `DocumentClose` in
/// strict LIFO order. Used at a file transition (the prior file's stack
/// closes before the next file opens) and at end-of-input.
fn close_open_levels(
    stream: &mut crate::executor::source_stream::SourceIngestChannel,
    doc_stack: &mut Vec<SharedStorage<clinker_record::DocumentContext>>,
) -> Result<(), PipelineError> {
    while let Some(level) = doc_stack.pop() {
        push_doc_punctuation(
            stream,
            crate::executor::stream_event::Punctuation::document_close(level),
        )?;
    }
    Ok(())
}

/// Stamp one rejected attempt onto the shared rejection schema. `body_values`
/// must match the reader schema exactly; the raw decoded row is separate so an
/// undeclared discriminator never causes positional fields to be guessed.
#[allow(clippy::too_many_arguments)]
fn stamp_source_rejection_record(
    rejection_schema: &SharedStorage<clinker_record::Schema>,
    reader_column_count: usize,
    mut body_values: Vec<clinker_record::Value>,
    raw_record: clinker_record::Value,
    doc_ctx: &SharedStorage<clinker_record::DocumentContext>,
    file_arc: &Arc<str>,
    source_name_arc: &Arc<str>,
) -> Result<clinker_record::Record, PipelineError> {
    if body_values.len() != reader_column_count {
        return Err(PipelineError::Internal {
            op: "source-ingest-rejection",
            node: source_name_arc.to_string(),
            detail: format!(
                "rejected record carried {} reader values for a {}-column source schema",
                body_values.len(),
                reader_column_count,
            ),
        });
    }
    body_values.push(raw_record);
    body_values.push(clinker_record::Value::from(file_arc.as_ref()));
    body_values.push(clinker_record::Value::from(source_name_arc.as_ref()));
    body_values.push(clinker_record::Value::Null);
    let mut record = clinker_record::Record::new(rejection_schema.clone(), body_values);
    record.set_doc_ctx(doc_ctx.clone());
    Ok(record)
}

/// Build a representative record for a document the ingest thread condemned
/// for an envelope structural-count failure.
///
/// No single body record is at fault (the whole document is structurally
/// invalid), so this synthesizes one onto the engine-widened schema: the
/// body columns are `Null` and the three engine-stamped tail columns carry
/// the file's `$source.file`, the source's `$source.name`, and a `Null`
/// `$source.event_time`, mirroring the per-record widening in
/// [`drive_record_source`]. The record carries the document's innermost
/// context so its `source_file` stamp keys the document-DLQ reject at the
/// correct file grain. It becomes the `trigger: true` root cause for the
/// file's reject.
fn build_representative_record(
    widened_schema: &SharedStorage<clinker_record::Schema>,
    doc_ctx: &SharedStorage<clinker_record::DocumentContext>,
    file_arc: &Arc<str>,
    source_name_arc: &Arc<str>,
) -> clinker_record::Record {
    let column_count = widened_schema.column_count();
    // The three engine-stamped tail columns are the last three; every
    // body column ahead of them is Null on this synthetic trigger row.
    let mut values: Vec<clinker_record::Value> =
        vec![clinker_record::Value::Null; column_count.saturating_sub(3)];
    values.push(clinker_record::Value::from(file_arc.as_ref()));
    values.push(clinker_record::Value::from(source_name_arc.as_ref()));
    values.push(clinker_record::Value::Null);
    let mut record = clinker_record::Record::new(widened_schema.clone(), values);
    record.set_doc_ctx(doc_ctx.clone());
    record
}

/// Condemn the open document for an envelope structural-count failure: emit
/// the innermost open level's `DocumentClose` carrying the structural-reject
/// payload, then close every remaining open level (the file-level document
/// and any enclosing nested levels) so the boundary stack stays balanced.
///
/// The reject payload rides the INNERMOST close because that is the level
/// the trailer just failed; the consumer-side reject seam keys on the
/// representative record's `$source.file` stamp, so the file grain is
/// correct regardless of which level carries the payload. Draining the rest
/// of the stack here keeps every `DocumentOpen` balanced by exactly one
/// `DocumentClose`, the invariant downstream per-document consumers rely on.
///
/// When the stack is EMPTY — a zero-body malformed envelope whose queued
/// `OpenLevel` never drained into the stack — the payload rides a standalone
/// `DocumentClose` on the synthesized `synthesized_ctx` so the consumer-side
/// Source arm still marks the file failed and emits its trigger (with no
/// collaterals, since no record of the file streamed). The end-of-DAG sweep
/// `reject_unclosed_failed_documents` then emits the trigger for that
/// recordless document, so a zero-body malformed file still dead-letters.
fn emit_structural_reject_close(
    stream: &mut crate::executor::source_stream::SourceIngestChannel,
    doc_stack: &mut Vec<SharedStorage<clinker_record::DocumentContext>>,
    synthesized_ctx: &SharedStorage<clinker_record::DocumentContext>,
    reject: crate::executor::stream_event::StructuralReject,
) -> Result<(), PipelineError> {
    match doc_stack.pop() {
        Some(innermost) => {
            push_doc_punctuation(
                stream,
                crate::executor::stream_event::Punctuation::structural_reject_close(
                    innermost, reject,
                ),
            )?;
        }
        None => {
            push_doc_punctuation(
                stream,
                crate::executor::stream_event::Punctuation::structural_reject_close(
                    synthesized_ctx.clone(),
                    reject,
                ),
            )?;
        }
    }
    close_open_levels(stream, doc_stack)
}

/// Open the file-level document for `file_arc`, closing the prior file's
/// entire level stack first.
///
/// Runs the envelope pre-scan that populates the file-level sections (the
/// head/tail metadata a single-level reader extracts), emits the
/// file-level `DocumentOpen`, and seeds `doc_stack` with the new
/// file-level context. The file-level document opens on whichever comes
/// first for a file — its first body record or its first envelope event;
/// a header-only interchange with no body still surfaces its envelope and
/// boundaries (issue #395).
///
/// # Errors
///
/// Preserves typed resource refusal and cancellation from pre-scan or context
/// admission. Native JSON/XML input failures remain format errors; other
/// pre-scan failures retain their existing internal diagnostic.
fn open_file_level_doc(
    src_cfg: &clinker_plan::config::SourceConfig,
    stream: &mut crate::executor::source_stream::SourceIngestChannel,
    doc_stack: &mut Vec<SharedStorage<clinker_record::DocumentContext>>,
    src_reader: &mut Box<dyn crate::source::RecordSource>,
    file_arc: &Arc<str>,
) -> Result<(), PipelineError> {
    close_open_levels(stream, doc_stack)?;
    // Pre-scan declared envelope sections for the new file. Sources
    // without `envelope:` config — and the default trait impl — return an
    // empty section map. Sections populate before the `DocumentOpen`
    // emits, so every record of this file carries the same fully-populated
    // context.
    let envelope_sections = match src_cfg.envelope.as_ref() {
        Some(cfg) => src_reader.prepare_document(cfg).map_err(|e| match e {
            clinker_format::FormatError::Resource(_) => PipelineError::Format(e),
            clinker_format::FormatError::Interrupted => PipelineError::Interrupted,
            _ if matches!(
                src_cfg.format,
                clinker_plan::config::InputFormat::Json(_)
                    | clinker_plan::config::InputFormat::Xml(_)
            ) =>
            {
                PipelineError::Format(e)
            }
            _ => PipelineError::Internal {
                op: "envelope-pre-scan",
                node: src_cfg.name.clone(),
                detail: e.to_string(),
            },
        })?,
        None => OwnedMap::from_map(indexmap::IndexMap::new()),
    };
    let new_ctx = build_file_level_context(
        src_cfg,
        envelope_sections,
        file_arc,
        stream.allocation_resources(),
    )?;
    push_doc_punctuation(
        stream,
        crate::executor::stream_event::Punctuation::document_open(new_ctx.clone()),
    )?;
    doc_stack.push(new_ctx);
    Ok(())
}

/// Reuse the active document or admit a zero-body rejection context before
/// publishing the rejection. The empty-stack case has no decoded row owner.
fn rejection_document_context(
    src_cfg: &clinker_plan::config::SourceConfig,
    doc_stack: &[SharedStorage<clinker_record::DocumentContext>],
    file_arc: &Arc<str>,
    resources: &AllocationResources,
) -> Result<SharedStorage<clinker_record::DocumentContext>, PipelineError> {
    match doc_stack.last() {
        Some(context) => Ok(context.clone()),
        None => build_file_level_context(
            src_cfg,
            OwnedMap::from_map(indexmap::IndexMap::new()),
            file_arc,
            resources,
        ),
    }
}

/// Move captured sections into their published context before emitting any event.
/// CSV schema, slots and outer context use the source's finite allocation scope;
/// other formats retain their existing legacy outer allocation semantics.
fn build_file_level_context(
    src_cfg: &clinker_plan::config::SourceConfig,
    sections: OwnedMap,
    file_arc: &Arc<str>,
    resources: &AllocationResources,
) -> Result<SharedStorage<clinker_record::DocumentContext>, PipelineError> {
    let id = clinker_record::DocumentId::next();
    if matches!(src_cfg.format, clinker_plan::config::InputFormat::Csv(_)) {
        let scope = resources
            .scope()
            .map_err(clinker_format::FormatError::from)?;
        let mut schema = clinker_record::schema::AdmittedSchemaBuilder::try_with_capacity(
            sections.len(),
            &scope,
        )
        .map_err(clinker_format::FormatError::from)?;
        let mut values = OwnedValues::try_with_capacity(sections.len(), &scope)
            .map_err(clinker_format::FormatError::from)?;
        for (name, payload) in sections {
            schema
                .try_push(name, None, &scope)
                .map_err(clinker_format::FormatError::from)?;
            values
                .try_push(payload, &scope)
                .map_err(|(error, _)| clinker_format::FormatError::from(error))?;
        }
        let schema = schema
            .finish(&scope)
            .map_err(clinker_format::FormatError::from)?;
        let envelope =
            clinker_record::EnvelopeRecord::from_owned_values(schema, values).map_err(|e| {
                PipelineError::Internal {
                    op: "envelope-context",
                    node: src_cfg.name.clone(),
                    detail: e.to_string(),
                }
            })?;
        return clinker_record::DocumentContext::try_new(
            id,
            Arc::clone(file_arc),
            envelope,
            &scope,
        )
        .map_err(clinker_format::FormatError::from)
        .map_err(PipelineError::from);
    }
    Ok(SharedStorage::from_arc(Arc::new(
        clinker_record::DocumentContext::new(
            id,
            Arc::clone(file_arc),
            clinker_record::EnvelopeRecord::from_sections(sections),
        ),
    )))
}

/// Apply the reader's pending physical-file and nested-envelope events.
///
/// Physical-file events bracket every file, including a zero-record file.
/// `OpenLevel` mints a child of the current innermost level (flattening the
/// enclosing sections in) and emits its `DocumentOpen`; `CloseLevel` pops the
/// innermost nested level and emits its `DocumentClose`. A file that has not
/// yet opened its file-level document opens it here before applying any nested
/// event, so an envelope boundary with no preceding body record still frames
/// the document (issue #395).
///
/// A stray `CloseLevel` that would pop the file-level document or
/// underflow an empty stack is ignored: the file-transition / end-of-input
/// sweep owns the file-level close, and a balanced reader never emits one.
///
/// # Errors
///
/// Forwards file-level pre-scan and admission errors, preserving resource
/// refusal and cancellation before any nested document is published.
fn apply_source_lifecycle_events(
    src_cfg: &clinker_plan::config::SourceConfig,
    stream: &mut crate::executor::source_stream::SourceIngestChannel,
    doc_stack: &mut Vec<SharedStorage<clinker_record::DocumentContext>>,
    src_reader: &mut Box<dyn crate::source::RecordSource>,
    file_arc: &Arc<str>,
    preserve_empty_physical_files: bool,
) -> Result<(), PipelineError> {
    for event in src_reader.take_source_lifecycle_events() {
        match event {
            clinker_format::SourceLifecycleEvent::PhysicalFileOpen(event_file) => {
                if preserve_empty_physical_files
                    && stack_belongs_to_other_file(doc_stack, &event_file)
                {
                    open_file_level_doc(src_cfg, stream, doc_stack, src_reader, &event_file)?;
                }
            }
            clinker_format::SourceLifecycleEvent::Envelope(
                clinker_format::EnvelopeEvent::OpenLevel { sections, frame },
            ) => {
                // A multi-file reader has already supplied its physical open;
                // direct readers without physical lifecycle events still open
                // their stable file-level document here before the first
                // nested boundary.
                if doc_stack.is_empty() {
                    open_file_level_doc(src_cfg, stream, doc_stack, src_reader, file_arc)?;
                }
                let parent = doc_stack.last().expect("file-level document opened above");
                let id = clinker_record::DocumentId::next();
                // `FrameRole::NewFrame` (an HL7 `MSH` message) begins its own
                // output-envelope / document-DLQ frame via `child_frame`;
                // `Inherit` (an X12 `GS`/`ST`) stays inside the enclosing
                // interchange frame via `child`.
                let envelope = clinker_record::EnvelopeRecord::from_sections(sections);
                let child = SharedStorage::from_arc(Arc::new(match frame {
                    clinker_format::FrameRole::NewFrame => parent.child_frame(id, envelope),
                    clinker_format::FrameRole::Inherit => parent.child(id, envelope),
                }));
                push_doc_punctuation(
                    stream,
                    crate::executor::stream_event::Punctuation::document_open(child.clone()),
                )?;
                doc_stack.push(child);
            }
            clinker_format::SourceLifecycleEvent::Envelope(
                clinker_format::EnvelopeEvent::CloseLevel,
            ) => {
                // Keep the file-level document (index 0) — its close is the
                // file-transition / EOF sweep's job — so only pop a
                // genuinely nested level.
                if doc_stack.len() > 1
                    && let Some(level) = doc_stack.pop()
                {
                    push_doc_punctuation(
                        stream,
                        crate::executor::stream_event::Punctuation::document_close(level),
                    )?;
                }
            }
            clinker_format::SourceLifecycleEvent::PhysicalFileClose(event_file) => {
                if preserve_empty_physical_files
                    && doc_stack
                        .first()
                        .is_some_and(|context| Arc::ptr_eq(context.source_file(), &event_file))
                {
                    close_open_levels(stream, doc_stack)?;
                }
            }
        }
    }
    Ok(())
}

/// Build a multi-record flat-file reader (CSV or fixed-width) from a
/// [`SourceSchema::MultiRecord`] schema.
///
/// The `kind` selects the discriminator semantics: a fixed-width source reads
/// the discriminator byte range and per-field byte ranges; a CSV source reads
/// the discriminator column and positional per-type fields.
///
/// # Errors
///
/// Returns a config validation error when the schema is not a multi-record
/// schema, or [`PipelineError::Compilation`] when the reader rejects the
/// discriminator / record-type declarations. Resource refusal and cancellation
/// keep their typed runtime errors.
fn build_multi_record_reader(
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
    kind: MultiRecordKind,
    reader: Box<dyn Read + Send>,
    numeric_observer: Option<NumericObserver>,
    allocation: &ReaderAllocation,
) -> Result<Box<dyn FormatReader>, PipelineError> {
    let SourceSchema::MultiRecord {
        discriminator,
        record_types,
        structure,
    } = schema
    else {
        return Err(PipelineError::Config(
            clinker_plan::config::ConfigError::Validation(format!(
                "source {:?}: internal error — multi-record reader built from a non-multi-record \
                 schema",
                input.name
            )),
        ));
    };
    // The header record-type tags are the `record_type` extracts the source's
    // `envelope:` config declares. The reader learns them at construction so
    // its bounded header pre-scan runs before any body record, and a header
    // row is never misclassified as a body record (the driver calls
    // `next_record` before `prepare_document`).
    let header_tags = header_record_type_tags(input);
    let to_pipeline_err = |e: clinker_format::FormatError| match e {
        clinker_format::FormatError::Resource(_) => PipelineError::Format(e),
        clinker_format::FormatError::Interrupted => PipelineError::Interrupted,
        _ => PipelineError::Compilation {
            transform_name: input.name.clone(),
            messages: vec![format!("multi-record reader init error: {e}")],
        },
    };
    let spec = clinker_format::multi_record::MultiRecordSpec {
        discriminator: discriminator.clone(),
        record_types: record_types.clone(),
        structure: structure.clone().unwrap_or_default(),
        header_tags,
    };
    let built: Box<dyn FormatReader> = match kind {
        MultiRecordKind::FixedWidth(opts) => {
            let cfg = build_fw_reader_config(opts);
            let reader = clinker_format::multi_record::MultiRecordReader::new_fixed_width(
                reader,
                spec,
                cfg.line_separator,
            )
            .map_err(to_pipeline_err)?;
            Box::new(match numeric_observer {
                Some(observer) => reader.with_numeric_observer(observer),
                None => reader,
            })
        }
        MultiRecordKind::Csv(opts) => {
            let cfg = build_csv_reader_config(opts)?;
            let dialect = clinker_format::multi_record::CsvDialect {
                delimiter: cfg.delimiter,
                quote_char: cfg.quote_char,
                // Skip the optional textual column header before routing tags.
                has_header: cfg.has_header,
            };
            let reader = match allocation {
                ReaderAllocation::Admitted(resources) => {
                    let workspace = DecodeWorkspace::new(resources.clone())
                        .map_err(clinker_format::FormatError::from)?;
                    clinker_format::multi_record::MultiRecordReader::new_csv_admitted(
                        reader,
                        spec,
                        dialect,
                        cfg.charset,
                        workspace,
                        TextStorage::Shared,
                    )
                }
                ReaderAllocation::Legacy => {
                    clinker_format::multi_record::MultiRecordReader::new_csv(
                        reader,
                        spec,
                        dialect,
                        cfg.charset,
                    )
                }
            }
            .map_err(to_pipeline_err)?;
            Box::new(match numeric_observer {
                Some(observer) => reader.with_numeric_observer(observer),
                None => reader,
            })
        }
    };
    Ok(built)
}

/// Collect the header record-type tags a source's `envelope:` config declares
/// via `record_type` extracts. These name the header rows the multi-record
/// reader captures in its bounded pre-scan and excludes from the body stream.
fn header_record_type_tags(input: &clinker_plan::config::SourceConfig) -> Vec<String> {
    use clinker_format::EnvelopeExtract;
    let Some(envelope) = input.envelope.as_ref() else {
        return Vec::new();
    };
    envelope
        .sections
        .values()
        .filter_map(|section| match &section.extract {
            EnvelopeExtract::RecordType(tag) => Some(tag.clone()),
            // Exhaustive on purpose: a new extract variant must force a decision
            // here rather than silently dropping a header tag.
            EnvelopeExtract::XmlPath(_)
            | EnvelopeExtract::JsonPointer(_)
            | EnvelopeExtract::Segment(_) => None,
        })
        .collect()
}

/// Selects the multi-record reader backend and carries that format's input
/// options through to the reader config builders.
enum MultiRecordKind<'a> {
    Csv(Option<&'a clinker_plan::config::CsvInputOptions>),
    FixedWidth(Option<&'a clinker_plan::config::FixedWidthInputOptions>),
}

/// Build CSV reader config from optional CSV input options.
///
/// A declared `encoding` is resolved to a [`Charset`] here so an unsupported
/// value fails at startup with the name the user must fix, rather than being
/// silently dropped (the reader otherwise always decoded as UTF-8). A declared
/// `delimiter` / `quote_char` is likewise resolved to its single byte, failing
/// at startup on an empty, multi-character, or non-ASCII value rather than
/// truncating it to a single (possibly wrong) byte.
fn build_csv_reader_config(
    opts: Option<&clinker_plan::config::CsvInputOptions>,
) -> Result<CsvReaderConfig, PipelineError> {
    let mut config = CsvReaderConfig::default();
    if let Some(opts) = opts {
        if let Some(ref d) = opts.delimiter {
            config.delimiter = crate::executor::util::csv_single_byte("delimiter", d)?;
        }
        if let Some(ref q) = opts.quote_char {
            config.quote_char = crate::executor::util::csv_single_byte("quote_char", q)?;
        }
        if let Some(h) = opts.has_header {
            config.has_header = h;
        }
        if let Some(encoding) = opts.encoding.as_deref() {
            config.charset = parse_csv_charset(encoding)?;
        }
    }
    Ok(config)
}

/// Resolve a source-declared CSV `encoding` name to a [`Charset`], mapping an
/// unsupported value to a config-validation error so the run fails at startup
/// with the name the user must fix.
fn parse_csv_charset(encoding: &str) -> Result<Charset, PipelineError> {
    Charset::from_name(encoding).map_err(|e| {
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
            "CSV source: {e}"
        )))
    })
}

/// Default cap on the JSON envelope pre-scan's path-pruned document index
/// when a source declares no explicit `max_index_bytes`. Finite by design:
/// the index retains only declared `$doc.*` subtrees, so 64 MB is generous
/// headroom for envelope metadata while still failing loud before an
/// unbounded-retention OOM.
const DEFAULT_JSON_MAX_INDEX_BYTES: usize = 64 * 1_000_000;

/// Build JSON reader config from optional JSON input options, array paths,
/// and the source's planner-attributed `$doc.*` path set.
///
/// `declared_doc_paths` is the set of envelope paths some downstream
/// program references through this source; the reader's pre-scan retains
/// only the sections these paths name. When the source declares no
/// `max_index_bytes`, the pre-scan index is capped at
/// [`DEFAULT_JSON_MAX_INDEX_BYTES`].
fn build_json_reader_config(
    opts: Option<&clinker_plan::config::JsonInputOptions>,
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
) -> JsonReaderConfig {
    let mut config = JsonReaderConfig {
        declared_doc_paths: input.declared_doc_paths.clone(),
        max_index_bytes: Some(DEFAULT_JSON_MAX_INDEX_BYTES),
        ..Default::default()
    };
    if let Some(opts) = opts {
        config.format = opts.format.as_ref().map(|f| match f {
            clinker_plan::config::JsonFormat::Array => JsonMode::Array,
            clinker_plan::config::JsonFormat::Ndjson => JsonMode::Ndjson,
            clinker_plan::config::JsonFormat::Object => JsonMode::Object,
        });
        config.record_path = opts.record_path.clone();
        if let Some(cap) = opts.max_index_bytes {
            config.max_index_bytes = Some(cap.0 as usize);
        }
    }
    config.multi_value_fields = multi_value_fields(schema);
    config.split_to_rows = input.split_to_rows.clone().unwrap_or_default();
    config.max_output_rows_per_input = input.max_output_rows_per_input;
    config.split_values = input.split_values.clone().unwrap_or_default();
    config
}

/// The physical field names a source schema declares `multiple: true`.
///
/// Physical (`source_name` when the column aliases a differently-named input
/// field) because the readers match against the names the document carries,
/// before the declared-schema reprojection renames anything. Reads the BOUND
/// column list so a multi-record schema's record types are covered by the same
/// rule the plan-time gate applies.
fn multi_value_fields(schema: &SourceSchema) -> Vec<String> {
    schema
        .bound_columns()
        .unwrap_or_default()
        .iter()
        .filter(|c| c.is_multiple())
        .map(|c| c.physical_name().to_string())
        .collect()
}

/// Default cap on the XML envelope pre-scan's path-pruned document index
/// when a source declares no explicit `max_index_bytes`. Finite by design:
/// the index retains only declared `$doc.*` subtrees, so 64 MB is generous
/// headroom for envelope metadata while still failing loud before an
/// unbounded-retention OOM. Mirrors [`DEFAULT_JSON_MAX_INDEX_BYTES`].
const DEFAULT_XML_MAX_INDEX_BYTES: usize = 64 * 1_000_000;

/// Build XML reader config from optional XML input options, array paths, and
/// the source's planner-attributed `$doc.*` path set.
///
/// `declared_doc_paths` is the set of envelope paths some downstream program
/// references through this source; the reader's pre-scan retains only the
/// sections these paths name. When the source declares no `max_index_bytes`,
/// the pre-scan index is capped at [`DEFAULT_XML_MAX_INDEX_BYTES`].
fn build_xml_reader_config(
    opts: Option<&clinker_plan::config::XmlInputOptions>,
    input: &clinker_plan::config::SourceConfig,
    schema: &SourceSchema,
) -> XmlReaderConfig {
    let mut config = XmlReaderConfig {
        declared_doc_paths: input.declared_doc_paths.clone(),
        max_index_bytes: Some(DEFAULT_XML_MAX_INDEX_BYTES),
        ..Default::default()
    };
    if let Some(opts) = opts {
        config.record_path = opts.record_path.clone();
        if let Some(ref prefix) = opts.attribute_prefix {
            config.attribute_prefix = prefix.clone();
        }
        config.namespace_handling = match opts.namespace_handling {
            Some(clinker_plan::config::NamespaceHandling::Qualify) => NamespaceMode::Qualify,
            _ => NamespaceMode::Strip,
        };
        if let Some(cap) = opts.max_index_bytes {
            config.max_index_bytes = Some(cap.0 as usize);
        }
    }
    config.multi_value_fields = multi_value_fields(schema);
    config.split_to_rows = input.split_to_rows.clone().unwrap_or_default();
    config.max_output_rows_per_input = input.max_output_rows_per_input;
    config.split_values = input.split_values.clone().unwrap_or_default();
    config
}

/// Build fixed-width reader config from optional fixed-width input options.
fn build_fw_reader_config(
    opts: Option<&clinker_plan::config::FixedWidthInputOptions>,
) -> FixedWidthReaderConfig {
    let mut config = FixedWidthReaderConfig::default();
    if let Some(opts) = opts
        && let Some(ref sep) = opts.line_separator
    {
        config.line_separator = sep.clone();
    }
    config
}

fn build_edifact_reader_config(
    opts: Option<&clinker_plan::config::EdifactInputOptions>,
) -> EdifactReaderConfig {
    let mut config = EdifactReaderConfig::default();
    if let Some(opts) = opts
        && let Some(max) = opts.max_elements
    {
        config.max_elements = max;
    }
    config
}

fn build_x12_reader_config(
    opts: Option<&clinker_plan::config::X12InputOptions>,
) -> Result<X12ReaderConfig, PipelineError> {
    let mut config = X12ReaderConfig::default();
    if let Some(opts) = opts {
        if let Some(max) = opts.max_elements {
            config.max_elements = max;
        }
        if let Some(encoding) = opts.encoding.as_deref() {
            config.charset = parse_x12_charset(encoding)?;
        }
        config.group_section = opts.group_section.clone();
        config.set_section = opts.set_section.clone();
    }
    Ok(config)
}

/// Resolve a source-declared X12 `encoding` name to a [`Charset`], mapping
/// an unsupported value to a config-validation error so the run fails at
/// startup with the name the user must fix.
fn parse_x12_charset(encoding: &str) -> Result<Charset, PipelineError> {
    Charset::from_name(encoding).map_err(|e| {
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
            "X12 source: {e}"
        )))
    })
}

fn build_hl7_reader_config(
    opts: Option<&clinker_plan::config::Hl7InputOptions>,
) -> Hl7ReaderConfig {
    let mut config = Hl7ReaderConfig::default();
    if let Some(opts) = opts {
        if let Some(max) = opts.max_fields {
            config.max_fields = max;
        }
        // `resolved_splits` parses each `fNN` field name to its wire position
        // and drops an unparseable one defensively (config validation already
        // surfaced it with a span). Shared with the compile-time Generated-HL7
        // bind so the reader and the typechecked row agree on split-leaf columns.
        config.split_fields = opts.resolved_splits();
    }
    config
}

fn build_swift_reader_config(
    opts: Option<&clinker_plan::config::SwiftInputOptions>,
) -> SwiftReaderConfig {
    let mut config = SwiftReaderConfig::default();
    if let Some(opts) = opts
        && let Some(max) = opts.max_fields
    {
        config.max_fields = max;
    }
    config
}

#[cfg(test)]
mod byte_pass_contract {
    //! Holds [`format_rereads_input`] to what the readers actually do.
    //!
    //! The exhaustive match there catches a format *variant* added without an
    //! answer, but not an existing arm of [`build_format_reader`] later gaining
    //! a second read — a header-sniff pre-pass on csv, say. That change would
    //! leave the predicate answering `false` while `bytes_read` quietly grew
    //! past a published `bytes_total`, and a supervisor would render more than
    //! 100%. Nothing in the type system ties the two together, so this does:
    //! every format declared single-pass is built and drained, and its source
    //! must have handed over its bytes exactly once.

    use clinker_format::{ByteTally, ReopenableSource};

    use super::{build_format_reader, format_rereads_input};

    /// A source config for `format_type`, taken through the real config parser
    /// so the reader is built from the same shape a pipeline would produce.
    fn source_config(format_type: &str) -> clinker_plan::config::SourceConfig {
        let yaml = format!(
            r#"
pipeline:
  name: byte_pass_contract
nodes:
  - type: source
    name: probe
    config:
      name: probe
      type: {format_type}
      path: placeholder.dat
      schema:
        - {{ name: id, type: string }}
        - {{ name: name, type: string }}
  - type: sink
    name: out
    input: probe
    config:
      name: out
      type: csv
      path: out.csv
"#
        );
        let mut config = clinker_plan::config::parse_config(&yaml).expect("parse");
        for spanned in &mut config.nodes {
            if let clinker_plan::config::PipelineNode::Source { config: body, .. } =
                &mut spanned.value
            {
                body.source.path = None;
                return body.source.clone();
            }
        }
        unreachable!("source node present")
    }

    #[test]
    fn every_one_pass_format_reads_its_input_exactly_once() {
        let text = "id,name\n1,a\n2,b\n";
        let input = source_config("csv");
        assert!(
            !format_rereads_input(&input.format),
            "the probe must cover a format declared single-pass"
        );

        let tally = ByteTally::new();
        let source = ReopenableSource::buffer(std::io::Cursor::new(text.as_bytes().to_vec()))
            .expect("buffer")
            .with_tally(tally.clone());
        let schema = clinker_format::SourceSchema::Columns(vec![
            clinker_format::Column::bare("id", cxl::typecheck::Type::String),
            clinker_format::Column::bare("name", cxl::typecheck::Type::String),
        ]);

        let provider = clinker_format::preparation::MemoryOnlyResources::new(
            std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
        );
        let mut reader = build_format_reader(
            &input,
            &schema,
            source,
            None,
            &super::ReaderAllocation::Admitted(provider.resources().allocation().clone()),
        )
        .expect("build reader");
        while reader.next_record().expect("read record").is_some() {}

        assert_eq!(
            tally.read(),
            text.len() as u64,
            "a format declared single-pass must deliver its bytes once; reading \
             them twice would push bytes_read past a published bytes_total"
        );
    }
}

#[cfg(test)]
mod tests {
    //! These tests observe the exact `StreamEvent` punctuation stream the
    //! driver emits — the only place the document open/close boundaries
    //! are visible before downstream operators consume them. End-to-end
    //! pipeline tests assert on record counts and `$doc` resolution; they
    //! cannot see whether a *record-less* boundary (a header-only
    //! interchange, or a trailing empty inner envelope) was emitted at
    //! all, because such a boundary contributes no record and no `$doc`
    //! read. Draining the source channel here pins exactly that: that the
    //! end-of-input drain emits the trailing/header-only document
    //! boundaries instead of dropping them.

    use super::*;
    use crate::executor::stream_event::{PunctuationKind, StreamEvent};
    use clinker_format::EnvelopeEvent;
    use clinker_record::{Schema, SchemaBuilder, Value};
    use indexmap::IndexMap;

    /// An external-file (`SourceSchema::File`) schema is resolved to its inline
    /// form once at compile time (config load + `compile`), so `File` never
    /// reaches the runtime coercion path. If one does, it is a resolution-
    /// invariant breach surfaced loudly rather than a silent re-read.
    #[test]
    fn coercible_columns_rejects_unresolved_file_schema() {
        let schema = SourceSchema::File("cols.schema.yaml".to_string());
        let err = coercible_columns(&schema, "src").unwrap_err();
        assert!(
            matches!(err, PipelineError::PlanMismatch { .. }),
            "expected PlanMismatch invariant breach, got {err:?}"
        );
    }

    /// A `generated` schema seeds no inline columns for the coercion path (its
    /// reader synthesizes and types its own positional columns).
    #[test]
    fn coercible_columns_none_for_generated() {
        let schema = SourceSchema::Generated(clinker_format::GeneratedSchema::default());
        assert!(coercible_columns(&schema, "src").unwrap().is_none());
    }

    /// A scripted step: emit a record, or queue an envelope boundary the
    /// driver drains around the surrounding `next_record` call.
    enum Step {
        Open(&'static str),
        Close,
        Record(i64),
    }

    /// Replays a fixed [`Step`] script as a `RecordSource`, modeling a
    /// multi-level envelope reader. Single pathless file (no per-record
    /// file identity), so the driver uses one stable synthetic id.
    struct ScriptedReader {
        schema: SharedStorage<Schema>,
        steps: std::collections::VecDeque<Step>,
        pending: Vec<EnvelopeEvent>,
    }

    impl ScriptedReader {
        fn new(steps: Vec<Step>) -> Self {
            Self {
                schema: SchemaBuilder::with_capacity(1).with_field("id").build(),
                steps: steps.into_iter().collect(),
                pending: Vec::new(),
            }
        }
    }

    impl crate::source::RecordSource for ScriptedReader {
        fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
            Ok(self.schema.clone())
        }

        fn next_record(
            &mut self,
        ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
            while let Some(step) = self.steps.pop_front() {
                match step {
                    Step::Open(name) => {
                        let mut field = IndexMap::new();
                        field.insert(OwnedKey::from("tag"), Value::String(name.into()));
                        let mut sections = IndexMap::new();
                        sections
                            .insert(OwnedKey::from(name), Value::Map(OwnedMap::from_map(field)));
                        self.pending.push(EnvelopeEvent::OpenLevel {
                            sections,
                            frame: clinker_format::FrameRole::Inherit,
                        });
                    }
                    Step::Close => self.pending.push(EnvelopeEvent::CloseLevel),
                    Step::Record(id) => {
                        return Ok(Some(clinker_record::Record::new(
                            self.schema.clone(),
                            vec![Value::Integer(id)],
                        )));
                    }
                }
            }
            Ok(None)
        }

        fn take_envelope_events(&mut self) -> Vec<EnvelopeEvent> {
            std::mem::take(&mut self.pending)
        }
    }

    /// One observed event from the driver's output channel, projected to
    /// just what the boundary assertions need.
    #[derive(Debug, PartialEq, Eq)]
    enum Observed {
        Open,
        Close,
        Record(i64),
    }

    /// Minimal pathless CSV `SourceConfig` — the transport the driver
    /// drives is supplied directly, so only the name/format matter.
    fn pathless_source_config() -> clinker_plan::config::SourceConfig {
        pathless_source_body().source
    }

    fn pathless_source_body() -> clinker_plan::config::pipeline_node::SourceBody {
        let yaml = r#"
pipeline:
  name: drive_test
nodes:
  - type: source
    name: edi
    config:
      name: edi
      type: csv
      path: placeholder.csv
      schema:
        - { name: id, type: int }
  - type: sink
    name: out
    input: edi
    config:
      name: out
      type: csv
      path: out.csv
"#;
        let mut config = clinker_plan::config::parse_config(yaml).expect("parse");
        for spanned in &mut config.nodes {
            if let clinker_plan::config::PipelineNode::Source { config: body, .. } =
                &mut spanned.value
            {
                body.source.path = None;
                return body.clone();
            }
        }
        unreachable!("source node present")
    }

    #[test]
    fn csv_document_context_moves_admitted_sections_and_retains_alias_ownership() {
        let provider = clinker_format::preparation::MemoryOnlyResources::new(
            std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
        );
        let resources = provider.resources().allocation().clone();
        let scope = resources.scope().unwrap();
        let text = clinker_record::FieldStr::try_new_unique(
            &"retained-document-payload-".repeat(8),
            &scope,
        )
        .unwrap();
        let pointer = text.as_str().as_ptr();
        let mut fields = OwnedMap::try_with_capacity(1, &scope).unwrap();
        fields
            .try_insert(
                OwnedKey::try_new("value", &scope).unwrap(),
                Value::String(text),
                &scope,
            )
            .unwrap();
        let mut sections = OwnedMap::try_with_capacity(1, &scope).unwrap();
        sections
            .try_insert(
                OwnedKey::try_new("manifest", &scope).unwrap(),
                Value::Map(fields),
                &scope,
            )
            .unwrap();
        let file: Arc<str> = Arc::from("input.csv");
        let context =
            build_file_level_context(&pathless_source_config(), sections, &file, &resources)
                .unwrap();
        assert_eq!(context.unaccounted_outer_heap_size(&resources), 0);
        // Physical source identity remains its existing, separately tracked Arc.
        assert_eq!(
            context.unaccounted_heap_size(&resources),
            file.len() + 2 * std::mem::size_of::<usize>()
        );
        let (_, Value::Map(fields)) = context.envelope_record().sections().next().unwrap() else {
            panic!("section")
        };
        let Value::String(text) = fields.get("value").unwrap() else {
            panic!("text")
        };
        assert_eq!(
            text.as_str().as_ptr(),
            pointer,
            "the unique text allocation must move"
        );
        let charged = provider.used();
        assert!(charged > 0);
        let alias = context.clone();
        drop(context);
        assert_eq!(
            provider.used(),
            charged,
            "published aliases retain the full charge"
        );
        drop(alias);
        assert_eq!(provider.used(), 0);
    }

    #[test]
    fn csv_document_context_admission_fails_before_publishing_an_open() {
        let provider =
            clinker_format::preparation::MemoryOnlyResources::new(std::num::NonZeroUsize::MIN);
        let (mut stream, rx) = crate::executor::source_stream::SourceIngestChannel::new(
            1,
            crate::pipeline::memory::ConsumerHandle::new(),
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
            provider.resources().allocation().clone(),
        );
        let mut stack = Vec::new();
        let mut reader: Box<dyn crate::source::RecordSource> =
            Box::new(ScriptedReader::new(vec![]));
        let error = open_file_level_doc(
            &pathless_source_config(),
            &mut stream,
            &mut stack,
            &mut reader,
            &Arc::from("input.csv"),
        )
        .expect_err("the context must be admitted before document open");
        assert!(
            matches!(error, PipelineError::Format(clinker_format::FormatError::Resource(resource))
            if resource.kind == clinker_record::owned_storage::ResourceErrorKind::Budget)
        );
        assert!(stack.is_empty());
        assert!(rx.try_recv().is_err());
        drop(reader);
        drop(stream);
        assert_eq!(provider.used(), 0);
    }

    #[test]
    fn csv_rejection_context_admits_empty_documents_and_preserves_active_owner() {
        let source = pathless_source_config();
        let file: Arc<str> = Arc::from("rejected.csv");
        let denied =
            clinker_format::preparation::MemoryOnlyResources::new(std::num::NonZeroUsize::MIN);
        let error =
            rejection_document_context(&source, &[], &file, denied.resources().allocation())
                .unwrap_err();
        assert!(
            matches!(error, PipelineError::Format(clinker_format::FormatError::Resource(resource))
            if resource.kind == clinker_record::owned_storage::ResourceErrorKind::Budget)
        );
        assert_eq!(denied.used(), 0);
        let provider = clinker_format::preparation::MemoryOnlyResources::new(
            std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
        );
        let resources = provider.resources();
        let context =
            rejection_document_context(&source, &[], &file, resources.allocation()).unwrap();
        assert_eq!(
            context.unaccounted_outer_heap_size(resources.allocation()),
            0
        );
        let charged = provider.used();
        let active = rejection_document_context(
            &source,
            std::slice::from_ref(&context),
            &file,
            denied.resources().allocation(),
        )
        .unwrap();
        assert!(SharedStorage::ptr_eq(&active, &context));
        drop(context);
        assert_eq!(provider.used(), charged);
        drop(active);
        assert_eq!(provider.used(), 0);
    }

    #[test]
    fn document_prescan_preserves_typed_resource_and_interruption_errors() {
        struct PrescanFailure(Option<clinker_format::FormatError>);
        impl crate::source::RecordSource for PrescanFailure {
            fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
                panic!("pre-scan must not request schema")
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                panic!("pre-scan must not publish records")
            }
            fn prepare_document(
                &mut self,
                _: &clinker_format::EnvelopeConfig,
            ) -> Result<OwnedMap, clinker_format::FormatError> {
                Err(self.0.take().unwrap())
            }
        }
        use clinker_record::owned_storage::{ResourceError, ResourceErrorKind};
        let resource = ResourceError::new(ResourceErrorKind::Budget, 73, 19);
        let cancelled = ResourceError::new(ResourceErrorKind::Cancelled, 0, 0);
        for failure in [
            clinker_format::FormatError::Resource(resource),
            clinker_format::FormatError::Resource(cancelled),
            clinker_format::FormatError::Interrupted,
        ] {
            let expected = match &failure {
                clinker_format::FormatError::Resource(resource) => Some(*resource),
                _ => None,
            };
            let mut source = pathless_source_config();
            source.envelope = Some(clinker_format::EnvelopeConfig::default());
            let provider = clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            );
            let (mut stream, rx) = crate::executor::source_stream::SourceIngestChannel::new(
                1,
                crate::pipeline::memory::ConsumerHandle::new(),
                <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
                provider.resources().allocation().clone(),
            );
            let mut stack = Vec::new();
            let mut reader: Box<dyn crate::source::RecordSource> =
                Box::new(PrescanFailure(Some(failure)));
            let error = open_file_level_doc(
                &source,
                &mut stream,
                &mut stack,
                &mut reader,
                &Arc::from("input.csv"),
            )
            .unwrap_err();
            match (error, expected) {
                (
                    PipelineError::Format(clinker_format::FormatError::Resource(actual)),
                    Some(expected),
                ) => assert_eq!(actual, expected),
                (PipelineError::Interrupted, None) => {}
                (actual, expected) => {
                    panic!("changed pre-scan failure: {actual:?}, expected {expected:?}")
                }
            }
            assert!(stack.is_empty());
            assert!(rx.try_recv().is_err());
            assert_eq!(provider.used(), 0);
        }
    }

    #[test]
    fn multi_record_csv_factory_preserves_resource_refusal() {
        let schema = SourceSchema::MultiRecord {
            discriminator: clinker_format::schema::Discriminator {
                field: Some("kind".into()),
                start: None,
                width: None,
            },
            record_types: vec![clinker_format::schema::RecordType {
                id: "detail".into(),
                tag: "D".into(),
                description: None,
                parent: None,
                join_key: None,
                columns: vec![Column::bare("kind", cxl::typecheck::Type::String)],
            }],
            structure: None,
        };
        let provider =
            clinker_format::preparation::MemoryOnlyResources::new(std::num::NonZeroUsize::MIN);
        let result = build_format_reader(
            &pathless_source_config(),
            &schema,
            ReopenableSource::buffer(std::io::Cursor::new(b"kind\nD\n".to_vec())).unwrap(),
            None,
            &ReaderAllocation::Admitted(provider.resources().allocation().clone()),
        );
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("one byte cannot admit CSV metadata"),
        };
        assert!(
            matches!(error, PipelineError::Format(clinker_format::FormatError::Resource(resource))
            if resource.kind == clinker_record::owned_storage::ResourceErrorKind::Budget)
        );
        assert_eq!(provider.used(), 0);
    }

    fn body_schema_failure(
        error: clinker_format::FormatError,
        shutdown_requested: bool,
    ) -> Result<IngestTaskOutcome, PipelineError> {
        struct FailingSchema {
            error: Option<clinker_format::FormatError>,
            shutdown: Option<crate::pipeline::shutdown::ShutdownToken>,
            dropped: Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::source::RecordSource for FailingSchema {
            fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
                if let Some(shutdown) = &self.shutdown {
                    shutdown.request();
                }
                Err(self.error.take().expect("schema requested once"))
            }

            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                panic!("schema failure must prevent record reads");
            }
        }
        impl Drop for FailingSchema {
            fn drop(&mut self) {
                self.dropped
                    .store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let shutdown = crate::pipeline::shutdown::ShutdownToken::detached();
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let (stream, receiver) = crate::executor::source_stream::SourceIngestChannel::new(
            1,
            crate::pipeline::memory::ConsumerHandle::new(),
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation()
            .clone(),
        );
        // This is also the composition activation entry: there is deliberately
        // no top-level PipelineConfig lookup or telemetry producer here.
        let result = ingest_source_body(
            pathless_source_body(),
            crate::source::SourceInput::Records(Box::new(FailingSchema {
                error: Some(error),
                shutdown: shutdown_requested.then(|| shutdown.clone()),
                dropped: dropped.clone(),
            })),
            stream,
            Some(shutdown.clone()),
            crate::pipeline::shutdown::FailureStop::default(),
            None,
            SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                std::num::NonZeroUsize::MIN,
                crate::executor::PreviewPolicy::Disabled,
            )),
        );
        assert_eq!(shutdown.is_requested(), shutdown_requested);
        assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(matches!(
            receiver.try_recv(),
            Err(crossbeam_channel::TryRecvError::Disconnected)
        ));
        result
    }

    #[test]
    fn source_body_normalizes_explicit_resource_cancellation_without_shutdown_or_telemetry() {
        use clinker_record::owned_storage::{ResourceError, ResourceErrorKind};
        for shutdown_requested in [false, true] {
            let error = body_schema_failure(
                clinker_format::FormatError::Resource(ResourceError::new(
                    ResourceErrorKind::Cancelled,
                    0,
                    0,
                )),
                shutdown_requested,
            );
            let outcome = error.expect("resource cancellation returns established progress");
            assert!(outcome.interrupted);
            assert_eq!(outcome.total_count, 0);
            assert!(outcome.watermark_observations.is_empty());
        }
    }

    #[test]
    fn source_body_preserves_resource_and_data_failures_with_shutdown_requested() {
        use clinker_record::owned_storage::{ResourceError, ResourceErrorKind};
        for kind in [
            ResourceErrorKind::Budget,
            ResourceErrorKind::Allocation,
            ResourceErrorKind::Layout,
            ResourceErrorKind::DiskQuota,
            ResourceErrorKind::DescriptorQuota,
            ResourceErrorKind::Storage,
            ResourceErrorKind::Readback,
            ResourceErrorKind::DeliveryPoisoned,
            ResourceErrorKind::Finalized,
            ResourceErrorKind::Authority,
        ] {
            let expected = ResourceError {
                kind,
                requested: 42,
                available: 7,
                field: Some(3),
                offset: Some(11),
            };
            let error = body_schema_failure(clinker_format::FormatError::Resource(expected), true)
                .unwrap_err();
            assert!(
                matches!(error, PipelineError::Format(clinker_format::FormatError::Resource(actual)) if actual == expected),
                "{error:?}"
            );
        }
        let error = body_schema_failure(
            clinker_format::FormatError::Charset("invalid byte".into()),
            true,
        )
        .unwrap_err();
        assert!(
            matches!(error, PipelineError::Format(clinker_format::FormatError::Charset(ref detail)) if detail == "invalid byte"),
            "{error:?}"
        );
        let error = body_schema_failure(
            clinker_format::FormatError::Io(std::io::Error::other("read failure")),
            true,
        )
        .unwrap_err();
        assert!(
            matches!(error, PipelineError::Format(clinker_format::FormatError::Io(ref detail)) if detail.kind() == std::io::ErrorKind::Other && detail.to_string() == "read failure"),
            "{error:?}"
        );
    }

    #[test]
    fn interrupted_next_file_preserves_the_prior_read_count() {
        struct NextFileCancellation {
            schema: SharedStorage<Schema>,
            read: bool,
            advanced: Arc<std::sync::atomic::AtomicBool>,
        }
        impl crate::source::RecordSource for NextFileCancellation {
            fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
                Ok(self.schema.clone())
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                if !std::mem::replace(&mut self.read, true) {
                    return Ok(Some(clinker_record::Record::new(
                        self.schema.clone(),
                        vec![Value::Integer(1)],
                    )));
                }
                Err(clinker_format::FormatError::StructuralCount {
                    format: "CSV",
                    message: "invalid trailer".into(),
                })
            }
            fn advance_to_next_file(&mut self) -> Result<bool, clinker_format::FormatError> {
                self.advanced
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                Err(clinker_format::FormatError::Resource(
                    clinker_record::owned_storage::ResourceError::new(
                        clinker_record::owned_storage::ResourceErrorKind::Cancelled,
                        42,
                        7,
                    ),
                ))
            }
        }
        let mut body = pathless_source_body();
        body.source.dlq_granularity = clinker_plan::config::DlqGranularity::Document;
        let resources = clinker_format::preparation::MemoryOnlyResources::new(
            std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
        );
        let (stream, receiver) = crate::executor::source_stream::SourceIngestChannel::new(
            32,
            crate::pipeline::memory::ConsumerHandle::new(),
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
            resources.resources().allocation().clone(),
        );
        let advanced = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let outcome = ingest_source_body(
            body,
            crate::source::SourceInput::Records(Box::new(NextFileCancellation {
                schema: clinker_record::SchemaBuilder::new()
                    .with_field("id")
                    .build(),
                read: false,
                advanced: advanced.clone(),
            })),
            stream,
            None,
            crate::pipeline::shutdown::FailureStop::default(),
            None,
            SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                std::num::NonZeroUsize::MIN,
                crate::executor::PreviewPolicy::Disabled,
            )),
        )
        .unwrap();
        assert!(advanced.load(std::sync::atomic::Ordering::SeqCst));
        assert!(outcome.interrupted);
        assert_eq!(outcome.total_count, 1);
        assert!(receiver.iter().count() > 0);
    }

    #[test]
    fn ordered_eof_cancellation_aborts_close_and_releases_spills() {
        use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator, NoOpPolicy};
        use crate::pipeline::shutdown::ShutdownToken;
        struct CancelAtEof {
            schema: SharedStorage<Schema>,
            remaining: u8,
            shutdown: ShutdownToken,
            memory: Arc<MemoryArbitrator>,
        }
        impl crate::source::RecordSource for CancelAtEof {
            fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
                Ok(self.schema.clone())
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                if self.remaining == 0 {
                    assert!(
                        self.memory.cumulative_spill_bytes() > 0,
                        "fixture must hold real spill bytes before interruption"
                    );
                    self.shutdown.request();
                    return Ok(None);
                }
                self.remaining -= 1;
                Ok(Some(clinker_record::Record::new(
                    self.schema.clone(),
                    vec![
                        Value::Integer(i64::from(self.remaining)),
                        Value::from("payload".repeat(3000)),
                    ],
                )))
            }
        }
        let plan = clinker_plan::config::parse_config(
            r#"
pipeline: { name: interrupted_ordered_close }
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: csv
      path: input.csv
      schema: [{ name: id, type: int }, { name: payload, type: string }]
      sort_order: [id]
  - type: sink
    name: out
    input: rows
    config: { name: out, type: csv, path: out.csv }
"#,
        )
        .unwrap()
        .compile(&clinker_plan::config::CompileContext::default())
        .unwrap();
        let body = plan.config().source_bodies().next().unwrap().clone();
        let order = &plan.dag().order_contract().source_orders[0];
        let config = crate::source::order_barrier::SourceOrderConfig::from_compiled(
            order,
            order.source_id,
            "rows",
            &body.schema,
        )
        .unwrap();
        let memory = Arc::new(MemoryArbitrator::with_policy(
            1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let resource_memory = Arc::new(MemoryArbitrator::with_policy(
            16 * 1024 * 1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let shutdown = ShutdownToken::detached();
        let resources = crate::executor::preparation::ExecutorResources::new(
            resource_memory.clone(),
            shutdown.clone(),
            None,
            std::num::NonZeroUsize::new(8).unwrap(),
            None,
        )
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let (stream, receiver) = crate::executor::source_stream::SourceIngestChannel::new_ordered(
            32,
            ConsumerHandle::new(),
            order.source_id,
            config,
            memory.clone(),
            directory.path().to_path_buf(),
            false,
            resources.allocation(),
        );
        let result = ingest_source_body(
            body,
            crate::source::SourceInput::Records(Box::new(CancelAtEof {
                schema: clinker_record::SchemaBuilder::new()
                    .with_field("id")
                    .with_field("payload")
                    .build(),
                remaining: 2,
                shutdown: shutdown.clone(),
                memory: memory.clone(),
            })),
            stream,
            Some(shutdown.clone()),
            crate::pipeline::shutdown::FailureStop::default(),
            None,
            SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                std::num::NonZeroUsize::MIN,
                crate::executor::PreviewPolicy::Disabled,
            )),
        );
        // The reader signalled EOF under cancellation. The driver observes
        // its real handle before closing or releasing the partial barrier.
        let outcome = result.expect("close cancellation retains established progress");
        assert!(shutdown.is_requested());
        assert!(outcome.interrupted);
        assert_eq!(outcome.total_count, 2);
        assert_eq!(
            memory.cumulative_spill_bytes(),
            0,
            "all live spill charges must be released"
        );
        assert_eq!(
            receiver.iter().count(),
            0,
            "the partial barrier must not publish"
        );
        drop(receiver);
        assert_eq!(memory.consumer_count(), 0);
        assert_eq!(memory.sum_consumer_usage(), 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        drop(resources);
        assert_eq!(resource_memory.writer_resource_usage().memory, 0);
    }

    /// An ordered read whose channel the walk closed is short even when only
    /// a document boundary met the closure: the file still staged at end of
    /// input is dropped with the stream, never sorted and released into a
    /// channel no one reads.
    ///
    /// The walk has stopped listening before the read starts. The first
    /// file's release, at the boundary into the second, meets the closed
    /// channel; the second file is out of order, so releasing it would repair
    /// it and warn.
    #[test]
    fn an_ordered_read_abandoned_at_a_file_boundary_releases_no_later_file() {
        use crate::pipeline::memory::{ConsumerHandle, MemoryArbitrator, NoOpPolicy};
        struct TwoFiles {
            schema: SharedStorage<Schema>,
            files: [Arc<str>; 2],
            rows: std::collections::VecDeque<(usize, i64)>,
            current: usize,
        }
        impl crate::source::RecordSource for TwoFiles {
            fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
                Ok(self.schema.clone())
            }
            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                let Some((file, id)) = self.rows.pop_front() else {
                    return Ok(None);
                };
                self.current = file;
                Ok(Some(clinker_record::Record::new(
                    self.schema.clone(),
                    vec![Value::Integer(id)],
                )))
            }
            fn current_source_file(&self) -> Option<&Arc<str>> {
                Some(&self.files[self.current])
            }
        }
        let plan = clinker_plan::config::parse_config(
            r#"
pipeline: { name: abandoned_ordered_read }
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: csv
      path: input.csv
      schema: [{ name: id, type: int }]
      sort_order: [id]
      on_unsorted: warn
  - type: sink
    name: out
    input: rows
    config: { name: out, type: csv, path: out.csv }
"#,
        )
        .unwrap()
        .compile(&clinker_plan::config::CompileContext::default())
        .unwrap();
        let body = plan.config().source_bodies().next().unwrap().clone();
        let order = &plan.dag().order_contract().source_orders[0];
        let config = crate::source::order_barrier::SourceOrderConfig::from_compiled(
            order,
            order.source_id,
            "rows",
            &body.schema,
        )
        .unwrap();
        let memory = Arc::new(MemoryArbitrator::with_policy(
            16 * 1024 * 1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let resources = crate::executor::preparation::ExecutorResources::new(
            memory.clone(),
            crate::pipeline::shutdown::ShutdownToken::detached(),
            None,
            std::num::NonZeroUsize::new(8).unwrap(),
            None,
        )
        .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let (stream, receiver) = crate::executor::source_stream::SourceIngestChannel::new_ordered(
            32,
            ConsumerHandle::new(),
            order.source_id,
            config,
            memory.clone(),
            directory.path().to_path_buf(),
            false,
            resources.allocation(),
        );
        drop(receiver);
        let reader = TwoFiles {
            schema: clinker_record::SchemaBuilder::new()
                .with_field("id")
                .build(),
            files: [Arc::from("first.csv"), Arc::from("second.csv")],
            rows: [(0, 1), (1, 5), (1, 3)].into_iter().collect(),
            current: 0,
        };
        let (result, warnings) = crate::executor::tests::capture_warnings(|| {
            ingest_source_body(
                body,
                crate::source::SourceInput::Records(Box::new(reader)),
                stream,
                None,
                crate::pipeline::shutdown::FailureStop::default(),
                None,
                SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                    std::num::NonZeroUsize::MIN,
                    crate::executor::PreviewPolicy::Disabled,
                )),
            )
        });
        let outcome = result.expect("an abandoned read keeps its progress");
        assert!(outcome.abandoned, "the read stopped short: {outcome:?}");
        assert!(!outcome.interrupted);
        assert_eq!(outcome.total_count, 3);
        let repairs: Vec<&String> = warnings
            .iter()
            .filter(|line| line.contains("W307"))
            .collect();
        assert!(
            repairs.is_empty(),
            "the staged second file must not be sorted and released after the walk stopped \
             listening, but it was repaired: {repairs:?}"
        );
        assert_eq!(memory.cumulative_spill_bytes(), 0);
        assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
    }

    /// What a reader's `Drop` saw on its Source's channel.
    #[derive(Debug, PartialEq, Eq)]
    enum ChannelAtReaderDrop {
        /// Still open, with no terminal event: the walk cannot yet take the
        /// Source as finished.
        Open,
        /// Its senders were gone.
        Closed,
        /// The terminal event had already been sent.
        Ended,
    }

    /// A reader that reads one row, then ends or fails, and records on drop
    /// what its channel showed.
    struct DropObservingReader {
        schema: SharedStorage<Schema>,
        read: bool,
        fail: bool,
        receiver: crate::executor::source_stream::SourceReceiver,
        seen: Arc<std::sync::Mutex<Option<ChannelAtReaderDrop>>>,
    }

    impl crate::source::RecordSource for DropObservingReader {
        fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
            Ok(self.schema.clone())
        }

        fn next_record(
            &mut self,
        ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
            if !std::mem::replace(&mut self.read, true) {
                return Ok(Some(clinker_record::Record::new(
                    self.schema.clone(),
                    vec![Value::Integer(1)],
                )));
            }
            if self.fail {
                return Err(clinker_format::FormatError::Io(std::io::Error::other(
                    "reader failure",
                )));
            }
            Ok(None)
        }
    }

    impl Drop for DropObservingReader {
        fn drop(&mut self) {
            let seen = loop {
                match self.receiver.try_recv() {
                    Ok(
                        crate::executor::source_stream::SourceStreamEvent::Ended
                        | crate::executor::source_stream::SourceStreamEvent::Failed(_),
                    ) => break ChannelAtReaderDrop::Ended,
                    Ok(_) => {}
                    Err(crossbeam_channel::TryRecvError::Empty) => break ChannelAtReaderDrop::Open,
                    Err(crossbeam_channel::TryRecvError::Disconnected) => {
                        break ChannelAtReaderDrop::Closed;
                    }
                }
            };
            *self.seen.lock().unwrap() = Some(seen);
        }
    }

    /// The reader, and everything else the ingest body holds in the Source's
    /// name, is released before the body lets go of the Source's channel, on
    /// a successful read and on a failed one; and the stream's terminal
    /// event, the walk's signal that the Source has finished, is sent only
    /// after that, as the channel's last event.
    #[test]
    fn a_reader_is_released_before_its_channel_closes_and_before_its_stream_ends() {
        for fail in [false, true] {
            for with_end in [false, true] {
                let (stream, receiver) = crate::executor::source_stream::SourceIngestChannel::new(
                    8,
                    crate::pipeline::memory::ConsumerHandle::new(),
                    <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
                    clinker_format::preparation::MemoryOnlyResources::new(
                        std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
                    )
                    .resources()
                    .allocation()
                    .clone(),
                );
                // Taken before the read, as production takes it before the
                // reader's thread starts: an extra sender, so the channel
                // closes only once the terminal event has been sent.
                let end = with_end.then(|| stream.end("edi"));
                let seen = Arc::new(std::sync::Mutex::new(None));
                let reader = DropObservingReader {
                    schema: SchemaBuilder::with_capacity(1).with_field("id").build(),
                    read: false,
                    fail,
                    receiver: receiver.share(),
                    seen: seen.clone(),
                };
                let runtime = SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                    std::num::NonZeroUsize::MIN,
                    crate::executor::PreviewPolicy::Disabled,
                ));
                let read = move || {
                    ingest_source_body(
                        pathless_source_body(),
                        crate::source::SourceInput::Records(Box::new(reader)),
                        stream,
                        None,
                        crate::pipeline::shutdown::FailureStop::default(),
                        None,
                        runtime,
                    )
                };
                let Some(end) = end else {
                    assert_eq!(read().is_err(), fail);
                    assert_eq!(
                        seen.lock().unwrap().take(),
                        Some(ChannelAtReaderDrop::Open),
                        "fail={fail}: the reader was dropped after its channel closed"
                    );
                    continue;
                };
                // The thread body production runs: the read, then the
                // stream's terminal event.
                let finished =
                    super::super::source_activation::run_source_reader("edi", None, end, read);
                assert_eq!(finished.is_err(), fail);
                assert_eq!(
                    seen.lock().unwrap().take(),
                    Some(ChannelAtReaderDrop::Open),
                    "fail={fail}: the reader was dropped after its channel closed or its \
                     stream ended"
                );
                let terminal = receiver
                    .try_recv()
                    .expect("the stream's terminal event follows the reader's release");
                assert!(
                    matches!(
                        (&terminal, fail),
                        (
                            crate::executor::source_stream::SourceStreamEvent::Ended,
                            false
                        ) | (
                            crate::executor::source_stream::SourceStreamEvent::Failed(_),
                            true
                        )
                    ),
                    "fail={fail}: {terminal:?}"
                );
                assert!(
                    matches!(
                        receiver.try_recv(),
                        Err(crossbeam_channel::TryRecvError::Disconnected)
                    ),
                    "the terminal event is the channel's last"
                );
            }
        }
    }

    #[test]
    fn worker_failure_waits_for_every_reader_before_returning() {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let (result_tx, result_rx) = std::sync::mpsc::channel();
        let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let worker_dropped = dropped.clone();
        let failure = std::thread::spawn(|| {
            Err(crate::executor::source_stream::SourceReadFailure::new(
                "failing",
                PipelineError::Io(std::io::Error::other("original reader failure")),
            ))
        });
        let remaining = std::thread::spawn(move || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            worker_dropped.store(true, std::sync::atomic::Ordering::SeqCst);
            let mut outcome = IngestTaskOutcome::new("remaining".into());
            outcome.interrupted = true;
            Ok(outcome)
        });
        let joiner = std::thread::spawn(move || {
            result_tx
                .send(join_source_workers(
                    [
                        SourceWorker::new("failing", failure),
                        SourceWorker::new("remaining", remaining),
                    ],
                    "test-source-join",
                ))
                .unwrap();
        });
        entered_rx.recv().unwrap();
        let premature = result_rx.recv_timeout(std::time::Duration::from_millis(50));
        // Always release before asserting so a failing test cannot strand its worker.
        release_tx.send(()).unwrap();
        assert!(matches!(
            premature,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout)
        ));
        let error = result_rx
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap()
            .unwrap_err();
        assert!(
            matches!(error, PipelineError::Io(ref io) if io.to_string() == "original reader failure")
        );
        assert!(dropped.load(std::sync::atomic::Ordering::SeqCst));
        joiner.join().unwrap();
    }

    /// Drive `drive_record_source` over a pathless source and collect the
    /// ordered raw stream the driver emitted. The reader (scripted stand-in
    /// or a real format reader) is small relative to the channel capacity, so
    /// the driver runs to completion on this thread and drops the sender,
    /// after which the receiver drains cleanly. Each caller projects the
    /// returned `StreamEvent`s into the boundary/record shape it asserts on.
    fn drive_to_stream_events(reader: Box<dyn crate::source::RecordSource>) -> Vec<StreamEvent> {
        let src_cfg = pathless_source_config();
        let handle = crate::pipeline::memory::ConsumerHandle::new();
        let (stream, rx) = crate::executor::source_stream::SourceIngestChannel::new(
            crate::executor::source_stream::SourceIngestChannel::DEFAULT_CAPACITY,
            handle,
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation()
            .clone(),
        );
        let mut outcome = IngestTaskOutcome::new(src_cfg.name.clone());
        drive_record_source(
            src_cfg,
            &[],
            reader,
            stream,
            None,
            crate::pipeline::shutdown::FailureStop::default(),
            SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                std::num::NonZeroUsize::MIN,
                crate::executor::PreviewPolicy::Disabled,
            )),
            &mut outcome,
        )
        .expect("drive");
        rx.iter()
            .map(|event| match event {
                crate::executor::source_stream::SourceStreamEvent::Attempt {
                    event:
                        crate::executor::source_stream::SourceAttemptEvent::Record(record, row_id),
                    ..
                } => StreamEvent::record(record, row_id),
                crate::executor::source_stream::SourceStreamEvent::Attempt {
                    event: crate::executor::source_stream::SourceAttemptEvent::Rejection(event),
                    ..
                } => panic!("unexpected source rejection in envelope fixture: {event:?}"),
                crate::executor::source_stream::SourceStreamEvent::Punctuation(punctuation) => {
                    StreamEvent::punctuation(punctuation)
                }
                crate::executor::source_stream::SourceStreamEvent::Population(population) => {
                    panic!("unexpected ordered population in envelope fixture: {population:?}")
                }
                crate::executor::source_stream::SourceStreamEvent::Run(run) => {
                    panic!("the receiver unpacks every run: {run:?}")
                }
                crate::executor::source_stream::SourceStreamEvent::Ended
                | crate::executor::source_stream::SourceStreamEvent::Interrupted
                | crate::executor::source_stream::SourceStreamEvent::Abandoned
                | crate::executor::source_stream::SourceStreamEvent::Failed(_) => {
                    panic!("the driver sends no terminal event; its caller ends the stream")
                }
            })
            .collect()
    }

    /// Drive the script and return the ordered stream of records and document
    /// boundaries the driver emitted.
    fn drive(steps: Vec<Step>) -> Vec<Observed> {
        let reader: Box<dyn crate::source::RecordSource> = Box::new(ScriptedReader::new(steps));
        drive_to_stream_events(reader)
            .into_iter()
            .map(|ev| match ev {
                StreamEvent::Record(rec, _) => match rec.values()[0] {
                    Value::Integer(id) => Observed::Record(id),
                    ref other => panic!("unexpected record value {other:?}"),
                },
                StreamEvent::Punctuation(p) => match p.kind() {
                    PunctuationKind::DocumentOpen => Observed::Open,
                    PunctuationKind::DocumentClose => Observed::Close,
                },
            })
            .collect()
    }

    #[test]
    fn preview_stops_before_the_next_record_call_at_its_per_source_limit() {
        struct CountingReader {
            schema: SharedStorage<Schema>,
            calls: Arc<std::sync::atomic::AtomicU64>,
        }

        impl crate::source::RecordSource for CountingReader {
            fn schema(&mut self) -> Result<SharedStorage<Schema>, clinker_format::FormatError> {
                Ok(self.schema.clone())
            }

            fn next_record(
                &mut self,
            ) -> Result<Option<clinker_record::Record>, clinker_format::FormatError> {
                let value = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Some(clinker_record::Record::new(
                    self.schema.clone(),
                    vec![Value::Integer(value as i64)],
                )))
            }
        }

        let calls = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let schema = SchemaBuilder::with_capacity(1).with_field("id").build();
        let reader: Box<dyn crate::source::RecordSource> = Box::new(CountingReader {
            schema,
            calls: Arc::clone(&calls),
        });
        let src_cfg = pathless_source_config();
        let handle = crate::pipeline::memory::ConsumerHandle::new();
        let (stream, rx) = crate::executor::source_stream::SourceIngestChannel::new(
            crate::executor::source_stream::SourceIngestChannel::DEFAULT_CAPACITY,
            handle,
            <clinker_plan::plan::PlanNodeId as clinker_plan::plan::EntityRef>::new(0),
            clinker_format::preparation::MemoryOnlyResources::new(
                std::num::NonZeroUsize::new(1024 * 1024).unwrap(),
            )
            .resources()
            .allocation()
            .clone(),
        );
        let mut outcome = IngestTaskOutcome::new(src_cfg.name.clone());
        drive_record_source(
            src_cfg,
            &[],
            reader,
            stream,
            None,
            crate::pipeline::shutdown::FailureStop::default(),
            SourceRuntimePolicy::new(crate::executor::RunPolicy::new(
                std::num::NonZeroUsize::MIN,
                crate::executor::PreviewPolicy::RecordsPerSource(
                    std::num::NonZeroU64::new(2).unwrap(),
                ),
            )),
            &mut outcome,
        )
        .expect("bounded preview");
        let records = rx
            .iter()
            .filter(|event| {
                matches!(
                    event,
                    crate::executor::source_stream::SourceStreamEvent::Attempt {
                        event: crate::executor::source_stream::SourceAttemptEvent::Record(..),
                        ..
                    }
                )
            })
            .count();
        assert_eq!(records, 2);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[test]
    fn nested_levels_emit_balanced_open_close_around_records() {
        // ISA → GS → ST → record → close ST → close GS → close ISA.
        let observed = drive(vec![
            Step::Open("interchange"),
            Step::Open("group"),
            Step::Open("transaction"),
            Step::Record(1),
            Step::Close, // ST
            Step::Close, // GS
            Step::Close, // ISA
        ]);
        // File-level Open, then the three nested Opens, the record, the
        // three nested Closes, and the file-level Close — every Open
        // balanced by a Close, innermost first.
        assert_eq!(
            observed,
            vec![
                Observed::Open, // file-level document
                Observed::Open, // interchange
                Observed::Open, // group
                Observed::Open, // transaction
                Observed::Record(1),
                Observed::Close, // transaction
                Observed::Close, // group
                Observed::Close, // interchange
                Observed::Close, // file-level document
            ]
        );
    }

    #[test]
    fn trailing_inner_envelope_after_last_record_emits_its_boundaries() {
        // The desync regression, observed at the boundary stream: an inner
        // envelope that OPENS and closes after the last body record. The
        // end-of-input drain must emit that trailing open AND its close —
        // reverting the drain to a bare `break` drops both, which this
        // assertion catches.
        let observed = drive(vec![
            Step::Open("interchange"),
            Step::Open("transaction"),
            Step::Record(10),
            Step::Close, // ST closes after its record
            // Trailing inner envelope: opens and closes with no record
            // between, after the file's final record.
            Step::Open("transaction"),
            Step::Close,
            Step::Close, // ISA
        ]);
        assert_eq!(
            observed,
            vec![
                Observed::Open, // file-level document
                Observed::Open, // interchange
                Observed::Open, // transaction
                Observed::Record(10),
                Observed::Close, // transaction
                Observed::Open,  // trailing transaction — emitted by the EOF drain
                Observed::Close, // trailing transaction close
                Observed::Close, // interchange
                Observed::Close, // file-level document
            ]
        );
        // Three of the boundaries (the trailing inner open+close and the
        // interchange close) are produced entirely by the end-of-input
        // drain — there is no body record after the final close to carry
        // them. A bare `break` at end-of-input would emit only the
        // file-level close (the sweep), losing the trailing pair.
        let opens = observed.iter().filter(|o| **o == Observed::Open).count();
        let closes = observed.iter().filter(|o| **o == Observed::Close).count();
        assert_eq!(opens, 4, "file + interchange + 2 transaction opens");
        assert_eq!(closes, 4, "every open balanced by a close");
    }

    #[test]
    fn header_only_interchange_emits_open_and_close_with_no_records() {
        // Issue #395: a file carrying envelope structure but zero body
        // records still opens a document and emits its open/close
        // boundaries. The entire script is an interchange that opens and
        // closes with nothing inside — every boundary here is produced by
        // the end-of-input drain, since no record ever triggers the
        // record-arm open.
        let observed = drive(vec![Step::Open("interchange"), Step::Close]);
        assert_eq!(
            observed,
            vec![
                Observed::Open,  // file-level document, opened by the first envelope event
                Observed::Open,  // interchange
                Observed::Close, // interchange
                Observed::Close, // file-level document
            ],
            "header-only interchange must surface its document boundaries"
        );
        // No records, but four boundary punctuations — the #395 fix. With
        // the end-of-input drain reverted, zero punctuations are emitted
        // and this vector would be empty.
        assert!(
            observed.iter().all(|o| *o != Observed::Record(0)),
            "header-only interchange has no body records"
        );
        assert_eq!(observed.len(), 4);
    }

    /// One observed event from driving a real [`FormatReader`], with records
    /// projected to a chosen string column so a per-record assertion can name
    /// which record landed where in the boundary stream.
    #[derive(Debug, PartialEq, Eq)]
    enum ObservedTagged {
        Open,
        Close,
        Record(String),
    }

    /// Drive a real [`FormatReader`] (not the scripted stand-in) through the
    /// shared ingest loop and return the ordered stream of document
    /// boundaries and records, each record projected to its named string
    /// column. Pins the exact interleaving of `DocumentOpen`/`DocumentClose`
    /// punctuations with body records that the driver emits.
    fn drive_format_reader(
        reader: Box<dyn FormatReader>,
        record_column: &str,
    ) -> Vec<ObservedTagged> {
        let src_reader: Box<dyn crate::source::RecordSource> = Box::new(reader);
        drive_to_stream_events(src_reader)
            .into_iter()
            .map(|ev| match ev {
                StreamEvent::Record(rec, _) => {
                    let tag = match rec.get(record_column) {
                        Some(Value::String(s)) => s.to_string(),
                        other => panic!("record column {record_column:?} not a string: {other:?}"),
                    };
                    ObservedTagged::Record(tag)
                }
                StreamEvent::Punctuation(p) => match p.kind() {
                    PunctuationKind::DocumentOpen => ObservedTagged::Open,
                    PunctuationKind::DocumentClose => ObservedTagged::Close,
                },
            })
            .collect()
    }

    #[test]
    fn swift_message_close_follows_its_last_record() {
        // A SWIFT message's CloseLevel must be applied AFTER the message's
        // last body record, not before it: the driver drains
        // `take_envelope_events` and applies each boundary before pushing the
        // record that pull returned, so a close queued alongside the final
        // record-bearing pull would strand that record outside its own
        // document level. This locks the close onto the terminal `Ok(None)`
        // pull so every body record stays inside the message document.
        let mt103 = "{1:F01BANKBEBBAXXX0000000000}{2:I103BANKDEFFXXXXN}\
            {4:\r\n:20:REF1\r\n:23B:CRED\r\n:32A:240101USD100,00\r\n-}";
        let reader: Box<dyn FormatReader> = Box::new(SwiftReader::new(
            std::io::Cursor::new(mt103.as_bytes().to_vec()),
            SwiftReaderConfig::default(),
        ));
        let observed = drive_format_reader(reader, "tag");
        // File document opens, the message level opens, all three block-4
        // records stream, THEN the message and file levels close. The third
        // record (`32A`) must precede the message `Close`.
        assert_eq!(
            observed,
            vec![
                ObservedTagged::Open, // file-level document
                ObservedTagged::Open, // message level
                ObservedTagged::Record("20".to_string()),
                ObservedTagged::Record("23B".to_string()),
                ObservedTagged::Record("32A".to_string()),
                ObservedTagged::Close, // message level — after the last record
                ObservedTagged::Close, // file-level document
            ],
            "the message Close must follow its last body record"
        );
        // Pin the invariant directly: the last record precedes the first
        // Close. A regression that queues the close on the final
        // record-bearing pull would place a Close before the `32A` record.
        let last_record = observed
            .iter()
            .rposition(|o| matches!(o, ObservedTagged::Record(_)))
            .expect("at least one record");
        let first_close = observed
            .iter()
            .position(|o| *o == ObservedTagged::Close)
            .expect("at least one close");
        assert!(
            last_record < first_close,
            "every body record must precede the message close; got {observed:?}"
        );
    }

    fn csv_opts(encoding: Option<&str>) -> clinker_plan::config::CsvInputOptions {
        clinker_plan::config::CsvInputOptions {
            encoding: encoding.map(str::to_string),
            ..Default::default()
        }
    }

    #[test]
    fn build_csv_reader_config_defaults_to_utf8() {
        let cfg = build_csv_reader_config(None).expect("no options resolves");
        assert_eq!(cfg.charset, Charset::Utf8);
        let cfg = build_csv_reader_config(Some(&csv_opts(Some("utf-8")))).expect("utf-8 resolves");
        assert_eq!(cfg.charset, Charset::Utf8);
    }

    #[test]
    fn build_csv_reader_config_resolves_latin1() {
        let cfg = build_csv_reader_config(Some(&csv_opts(Some("iso-8859-1"))))
            .expect("iso-8859-1 resolves");
        assert_eq!(cfg.charset, Charset::Latin1);
    }

    #[test]
    fn build_csv_reader_config_rejects_unsupported_encoding_at_startup() {
        // `CsvReaderConfig` is not `Debug`, so destructure rather than
        // `expect_err` to reach the error.
        let Err(err) = build_csv_reader_config(Some(&csv_opts(Some("shift_jis")))) else {
            panic!("an unsupported CSV encoding must fail config build");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("shift_jis") && msg.contains("iso-8859-1"),
            "error must name the unsupported value and the supported set: {msg}"
        );
    }

    #[test]
    fn build_csv_reader_config_resolves_single_byte_delimiter_and_quote() {
        let opts = clinker_plan::config::CsvInputOptions {
            delimiter: Some("|".to_string()),
            quote_char: Some("'".to_string()),
            ..Default::default()
        };
        let cfg =
            build_csv_reader_config(Some(&opts)).expect("single-byte delimiter/quote resolve");
        assert_eq!(cfg.delimiter, b'|');
        assert_eq!(cfg.quote_char, b'\'');
    }

    #[test]
    fn build_csv_reader_config_resolves_tab_delimiter() {
        let opts = clinker_plan::config::CsvInputOptions {
            delimiter: Some("\t".to_string()),
            ..Default::default()
        };
        let cfg = build_csv_reader_config(Some(&opts)).expect("tab delimiter resolves");
        assert_eq!(cfg.delimiter, b'\t');
    }

    #[test]
    fn build_csv_reader_config_rejects_multichar_delimiter() {
        let opts = clinker_plan::config::CsvInputOptions {
            delimiter: Some("||".to_string()),
            ..Default::default()
        };
        let Err(err) = build_csv_reader_config(Some(&opts)) else {
            panic!("a multi-character delimiter must fail config build");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("delimiter") && msg.contains("one ASCII byte"),
            "error must name the option and the requirement: {msg}"
        );
    }

    #[test]
    fn build_csv_reader_config_rejects_non_ascii_quote() {
        let opts = clinker_plan::config::CsvInputOptions {
            quote_char: Some("→".to_string()),
            ..Default::default()
        };
        let Err(err) = build_csv_reader_config(Some(&opts)) else {
            panic!("a non-ASCII quote_char must fail config build");
        };
        let msg = err.to_string();
        assert!(
            msg.contains("quote_char") && msg.contains("one ASCII byte"),
            "error must name the option: {msg}"
        );
    }
}
