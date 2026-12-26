//! Fixed-memory, transport-neutral telemetry production.
//!
//! The producer owns one preallocated byte arena split into disjoint ordinary
//! and high-severity lanes. Privacy policy, attribute limits, sampling, rate
//! limiting, and severity routing all run before a byte becomes retained.
//! Producers never block, grow the arena, spill, or write the metrics spool.

use std::borrow::Cow;
use std::collections::{BTreeMap, VecDeque};
use std::fmt;
use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, TryLockError};
use std::time::Instant;

use clinker_plan::config::{FieldPolicyAction, ResolvedFieldPolicy, ResolvedObservabilityPolicy};
use clinker_record::Value;
use serde::ser::{SerializeMap, Serializer};
use serde::{Deserialize, Serialize};

/// Closed severity vocabulary used for lane routing.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Severity {
    Trace,
    Debug,
    Info,
    Warn,
    Error,
}

impl Severity {
    const fn lane(self) -> AdmissionLane {
        match self {
            Self::Trace | Self::Debug | Self::Info => AdmissionLane::Ordinary,
            Self::Warn | Self::Error => AdmissionLane::HighSeverity,
        }
    }
}

/// One explicitly requested event field. Unlisted fields remain denied.
#[derive(Clone, Copy, Debug)]
pub struct SignalField<'a> {
    pub name: &'a str,
    pub value: SignalValue<'a>,
}

/// Borrowed producer-side field value. Record values remain typed until exact
/// event-field policy has authorized their serialization.
#[derive(Clone, Copy, Debug)]
pub enum SignalValue<'a> {
    Text(&'a str),
    Record(&'a Value),
}

impl<'a> SignalField<'a> {
    #[must_use]
    pub const fn new(name: &'a str, value: &'a str) -> Self {
        Self {
            name,
            value: SignalValue::Text(value),
        }
    }

    /// Keep an explicitly selected record value typed until deployment policy
    /// has allowed, hashed, or replaced this exact event-field pair.
    #[must_use]
    pub const fn from_record(name: &'a str, value: &'a Value) -> Self {
        Self {
            name,
            value: SignalValue::Record(value),
        }
    }
}

/// Engine-supplied identity of the run that produced a signal.
///
/// These are not record data and never derive from a source, so exact
/// per-(event, field) privacy policy does not gate them: a deployment that
/// declares an event without also declaring three correlation rules still gets
/// telemetry it can join to the machine stream and the lineage events.
/// `S` is `&str` on the producer side and `String` once received.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct RunCorrelation<S> {
    pub execution_id: S,
    pub batch_id: S,
    pub pipeline_name: S,
}

impl RunCorrelation<String> {
    /// Bound each identity the way the producer side already bounds it.
    ///
    /// A consumer outside this crate has the same three strings but not the
    /// cap, and an identity that is bounded on the log records and unbounded on
    /// the run's own envelopes would name one run two ways.
    pub fn bounded(execution_id: &str, batch_id: &str, pipeline_name: &str) -> Self {
        Self {
            execution_id: bounded_identity(execution_id).into_owned(),
            batch_id: bounded_identity(batch_id).into_owned(),
            pipeline_name: bounded_identity(pipeline_name).into_owned(),
        }
    }
}

/// Borrowed producer-side log event.
#[derive(Clone, Copy, Debug)]
pub struct LogEvent<'a> {
    pub event: &'a str,
    pub severity: Severity,
    pub message: &'a str,
    pub correlation: RunCorrelation<&'a str>,
    pub fields: &'a [SignalField<'a>],
}

/// Closed fixed-cardinality metric keys.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum MetricKey {
    TransformStarted,
    TransformCompleted,
    TransformRecords,
    TransformErrors,
    CredentialResolveStarted,
    CredentialResolveCompleted,
    CredentialResolveFailed,
    CredentialResolveInterrupted,
    ResourceOpenStarted,
    ResourceOpenCompleted,
    ResourceOpenFailed,
    ResourceOpenInterrupted,
    CredentialRenewStarted,
    CredentialRenewCompleted,
    CredentialRenewFailed,
    CredentialRenewInterrupted,
    CredentialRevokeStarted,
    CredentialRevokeCompleted,
    CredentialRevokeFailed,
    CredentialRevokeInterrupted,
    SourceStarted,
    SourceCompleted,
    SourceFailed,
    SourceInterrupted,
    GuessStarted,
    GuessCompleted,
    GuessUnresolved,
    GuessFailed,
    GuessInterrupted,
    SinkStarted,
    SinkCompleted,
    SinkFailed,
    SinkInterrupted,
    SinkRecords,
    SinkErrors,
    SinkBytes,
    WriterAdmissionStarted,
    WriterAdmissionCompleted,
    WriterAdmissionFailed,
    WriterAdmissionInterrupted,
    WriterStageStarted,
    WriterStageCompleted,
    WriterStageFailed,
    WriterStageInterrupted,
    WriterStageDropped,
    WriterSpillStarted,
    WriterSpillCompleted,
    WriterSpillFailed,
    WriterSpillInterrupted,
    WriterSpillBytes,
    WriterCleanupStarted,
    WriterCleanupCompleted,
    WriterCleanupFailed,
    WriterCleanupInterrupted,
    /// Values a Sink cut to fit a `truncation: warn` column.
    SinkTruncations,
    /// One dead-letter bucket file of the run began receiving rows.
    DeadLetterStarted,
    /// A dead-letter bucket file was written in full and handed back for
    /// publication.
    DeadLetterCompleted,
    /// A dead-letter bucket file failed to write or was abandoned by a failed
    /// run.
    DeadLetterFailed,
    /// A dead-letter bucket file was abandoned by an interrupted run.
    DeadLetterInterrupted,
    /// Rows written to a dead-letter bucket file.
    DeadLetterRecords,
    /// Bytes a dead-letter bucket file accepted, its header included.
    DeadLetterBytes,
    /// Correlation-key groups that held more than `max_group_buffer` entries
    /// when the run committed them, one per group, whether or not the
    /// overflow wrote a `group_size_exceeded` row.
    CorrelationGroupOverflows,
    AggregateStarted,
    AggregateCompleted,
    AggregateFailed,
    AggregateInterrupted,
    AggregateRecords,
    CombineStarted,
    CombineCompleted,
    CombineFailed,
    CombineInterrupted,
    CombineRecords,
    ReshapeStarted,
    ReshapeCompleted,
    ReshapeFailed,
    ReshapeInterrupted,
    ReshapeRecords,
    CullStarted,
    CullCompleted,
    CullFailed,
    CullInterrupted,
    CullRecords,
    SortStarted,
    SortCompleted,
    SortFailed,
    SortInterrupted,
    SortRecords,
    RouteStarted,
    RouteCompleted,
    RouteFailed,
    RouteInterrupted,
    RouteRecords,
    MergeStarted,
    MergeCompleted,
    MergeFailed,
    MergeInterrupted,
    MergeRecords,
    EnvelopeStarted,
    EnvelopeCompleted,
    EnvelopeFailed,
    EnvelopeInterrupted,
    EnvelopeRecords,
}

impl MetricKey {
    /// Every fixed metric key in stable counter-index order.
    pub const ALL: [Self; 102] = [
        Self::TransformStarted,
        Self::TransformCompleted,
        Self::TransformRecords,
        Self::TransformErrors,
        Self::CredentialResolveStarted,
        Self::CredentialResolveCompleted,
        Self::CredentialResolveFailed,
        Self::CredentialResolveInterrupted,
        Self::ResourceOpenStarted,
        Self::ResourceOpenCompleted,
        Self::ResourceOpenFailed,
        Self::ResourceOpenInterrupted,
        Self::CredentialRenewStarted,
        Self::CredentialRenewCompleted,
        Self::CredentialRenewFailed,
        Self::CredentialRenewInterrupted,
        Self::CredentialRevokeStarted,
        Self::CredentialRevokeCompleted,
        Self::CredentialRevokeFailed,
        Self::CredentialRevokeInterrupted,
        Self::SourceStarted,
        Self::SourceCompleted,
        Self::SourceFailed,
        Self::SourceInterrupted,
        Self::GuessStarted,
        Self::GuessCompleted,
        Self::GuessUnresolved,
        Self::GuessFailed,
        Self::GuessInterrupted,
        Self::SinkStarted,
        Self::SinkCompleted,
        Self::SinkFailed,
        Self::SinkInterrupted,
        Self::SinkRecords,
        Self::SinkErrors,
        Self::SinkBytes,
        Self::WriterAdmissionStarted,
        Self::WriterAdmissionCompleted,
        Self::WriterAdmissionFailed,
        Self::WriterAdmissionInterrupted,
        Self::WriterStageStarted,
        Self::WriterStageCompleted,
        Self::WriterStageFailed,
        Self::WriterStageInterrupted,
        Self::WriterStageDropped,
        Self::WriterSpillStarted,
        Self::WriterSpillCompleted,
        Self::WriterSpillFailed,
        Self::WriterSpillInterrupted,
        Self::WriterSpillBytes,
        Self::WriterCleanupStarted,
        Self::WriterCleanupCompleted,
        Self::WriterCleanupFailed,
        Self::WriterCleanupInterrupted,
        Self::SinkTruncations,
        Self::DeadLetterStarted,
        Self::DeadLetterCompleted,
        Self::DeadLetterFailed,
        Self::DeadLetterInterrupted,
        Self::DeadLetterRecords,
        Self::DeadLetterBytes,
        Self::CorrelationGroupOverflows,
        Self::AggregateStarted,
        Self::AggregateCompleted,
        Self::AggregateFailed,
        Self::AggregateInterrupted,
        Self::AggregateRecords,
        Self::CombineStarted,
        Self::CombineCompleted,
        Self::CombineFailed,
        Self::CombineInterrupted,
        Self::CombineRecords,
        Self::ReshapeStarted,
        Self::ReshapeCompleted,
        Self::ReshapeFailed,
        Self::ReshapeInterrupted,
        Self::ReshapeRecords,
        Self::CullStarted,
        Self::CullCompleted,
        Self::CullFailed,
        Self::CullInterrupted,
        Self::CullRecords,
        Self::SortStarted,
        Self::SortCompleted,
        Self::SortFailed,
        Self::SortInterrupted,
        Self::SortRecords,
        Self::RouteStarted,
        Self::RouteCompleted,
        Self::RouteFailed,
        Self::RouteInterrupted,
        Self::RouteRecords,
        Self::MergeStarted,
        Self::MergeCompleted,
        Self::MergeFailed,
        Self::MergeInterrupted,
        Self::MergeRecords,
        Self::EnvelopeStarted,
        Self::EnvelopeCompleted,
        Self::EnvelopeFailed,
        Self::EnvelopeInterrupted,
        Self::EnvelopeRecords,
    ];
    /// Number of entries in [`Self::ALL`].
    pub const COUNT: usize = Self::ALL.len();

    /// Stable position of this key in the fixed counter array.
    #[must_use]
    pub const fn index(self) -> usize {
        match self {
            Self::TransformStarted => 0,
            Self::TransformCompleted => 1,
            Self::TransformRecords => 2,
            Self::TransformErrors => 3,
            Self::CredentialResolveStarted => 4,
            Self::CredentialResolveCompleted => 5,
            Self::CredentialResolveFailed => 6,
            Self::CredentialResolveInterrupted => 7,
            Self::ResourceOpenStarted => 8,
            Self::ResourceOpenCompleted => 9,
            Self::ResourceOpenFailed => 10,
            Self::ResourceOpenInterrupted => 11,
            Self::CredentialRenewStarted => 12,
            Self::CredentialRenewCompleted => 13,
            Self::CredentialRenewFailed => 14,
            Self::CredentialRenewInterrupted => 15,
            Self::CredentialRevokeStarted => 16,
            Self::CredentialRevokeCompleted => 17,
            Self::CredentialRevokeFailed => 18,
            Self::CredentialRevokeInterrupted => 19,
            Self::SourceStarted => 20,
            Self::SourceCompleted => 21,
            Self::SourceFailed => 22,
            Self::SourceInterrupted => 23,
            Self::GuessStarted => 24,
            Self::GuessCompleted => 25,
            Self::GuessUnresolved => 26,
            Self::GuessFailed => 27,
            Self::GuessInterrupted => 28,
            Self::SinkStarted => 29,
            Self::SinkCompleted => 30,
            Self::SinkFailed => 31,
            Self::SinkInterrupted => 32,
            Self::SinkRecords => 33,
            Self::SinkErrors => 34,
            Self::SinkBytes => 35,
            Self::WriterAdmissionStarted => 36,
            Self::WriterAdmissionCompleted => 37,
            Self::WriterAdmissionFailed => 38,
            Self::WriterAdmissionInterrupted => 39,
            Self::WriterStageStarted => 40,
            Self::WriterStageCompleted => 41,
            Self::WriterStageFailed => 42,
            Self::WriterStageInterrupted => 43,
            Self::WriterStageDropped => 44,
            Self::WriterSpillStarted => 45,
            Self::WriterSpillCompleted => 46,
            Self::WriterSpillFailed => 47,
            Self::WriterSpillInterrupted => 48,
            Self::WriterSpillBytes => 49,
            Self::WriterCleanupStarted => 50,
            Self::WriterCleanupCompleted => 51,
            Self::WriterCleanupFailed => 52,
            Self::WriterCleanupInterrupted => 53,
            Self::SinkTruncations => 54,
            Self::DeadLetterStarted => 55,
            Self::DeadLetterCompleted => 56,
            Self::DeadLetterFailed => 57,
            Self::DeadLetterInterrupted => 58,
            Self::DeadLetterRecords => 59,
            Self::DeadLetterBytes => 60,
            Self::CorrelationGroupOverflows => 61,
            Self::AggregateStarted => 62,
            Self::AggregateCompleted => 63,
            Self::AggregateFailed => 64,
            Self::AggregateInterrupted => 65,
            Self::AggregateRecords => 66,
            Self::CombineStarted => 67,
            Self::CombineCompleted => 68,
            Self::CombineFailed => 69,
            Self::CombineInterrupted => 70,
            Self::CombineRecords => 71,
            Self::ReshapeStarted => 72,
            Self::ReshapeCompleted => 73,
            Self::ReshapeFailed => 74,
            Self::ReshapeInterrupted => 75,
            Self::ReshapeRecords => 76,
            Self::CullStarted => 77,
            Self::CullCompleted => 78,
            Self::CullFailed => 79,
            Self::CullInterrupted => 80,
            Self::CullRecords => 81,
            Self::SortStarted => 82,
            Self::SortCompleted => 83,
            Self::SortFailed => 84,
            Self::SortInterrupted => 85,
            Self::SortRecords => 86,
            Self::RouteStarted => 87,
            Self::RouteCompleted => 88,
            Self::RouteFailed => 89,
            Self::RouteInterrupted => 90,
            Self::RouteRecords => 91,
            Self::MergeStarted => 92,
            Self::MergeCompleted => 93,
            Self::MergeFailed => 94,
            Self::MergeInterrupted => 95,
            Self::MergeRecords => 96,
            Self::EnvelopeStarted => 97,
            Self::EnvelopeCompleted => 98,
            Self::EnvelopeFailed => 99,
            Self::EnvelopeInterrupted => 100,
            Self::EnvelopeRecords => 101,
        }
    }
}

/// Closed span names retained by the executor.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanName {
    Transform,
    CredentialResolve,
    ResourceOpen,
    CredentialRenew,
    CredentialRevoke,
    Source,
    Guess,
    Sink,
    WriterAdmission,
    WriterStage,
    WriterSpill,
    WriterCleanup,
    /// One dead-letter bucket file, from its first row to its hand-back.
    DeadLetter,
    Aggregate,
    Combine,
    Reshape,
    Cull,
    Sort,
    Route,
    Merge,
    Envelope,
}

impl SpanName {
    /// Every span name in stable index order.
    pub const ALL: [Self; 21] = [
        Self::Transform,
        Self::CredentialResolve,
        Self::ResourceOpen,
        Self::CredentialRenew,
        Self::CredentialRevoke,
        Self::Source,
        Self::Guess,
        Self::Sink,
        Self::WriterAdmission,
        Self::WriterStage,
        Self::WriterSpill,
        Self::WriterCleanup,
        Self::DeadLetter,
        Self::Aggregate,
        Self::Combine,
        Self::Reshape,
        Self::Cull,
        Self::Sort,
        Self::Route,
        Self::Merge,
        Self::Envelope,
    ];

    /// Return this name's stable slot in the closed span vocabulary.
    #[must_use]
    pub const fn index(self) -> usize {
        match self {
            Self::Transform => 0,
            Self::CredentialResolve => 1,
            Self::ResourceOpen => 2,
            Self::CredentialRenew => 3,
            Self::CredentialRevoke => 4,
            Self::Source => 5,
            Self::Guess => 6,
            Self::Sink => 7,
            Self::WriterAdmission => 8,
            Self::WriterStage => 9,
            Self::WriterSpill => 10,
            Self::WriterCleanup => 11,
            Self::DeadLetter => 12,
            Self::Aggregate => 13,
            Self::Combine => 14,
            Self::Reshape => 15,
            Self::Cull => 16,
            Self::Sort => 17,
            Self::Route => 18,
            Self::Merge => 19,
            Self::Envelope => 20,
        }
    }
}

/// Bounded span result fact.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanStatus {
    Unset,
    Ok,
    Error,
}

/// Borrowed producer-side trace fact. No record or error payload is accepted.
///
/// One admitted fact is one complete span, closed at both ends. A span is
/// emitted after its work finishes rather than as a start fact plus a later
/// end fact, because a collector has no representation for half a span: both
/// wall-clock boundaries are required, and independent admission of two halves
/// lets sampling, lane routing, or a full arena deliver one without the other.
/// The live "this work has begun" signal is the corresponding `*Started`
/// metric, which is still recorded before the work runs.
#[derive(Clone, Copy, Debug)]
pub struct SpanFact<'a> {
    pub name: SpanName,
    pub status: SpanStatus,
    /// The bounded logical scope this span covers. Node-scoped spans carry the
    /// authored pipeline node verbatim, prefixed with composition call sites
    /// for body nodes. Lifecycle spans that must not disclose authored or
    /// resource identity use a fixed operation scope instead.
    pub logical_node: &'a str,
    /// Span boundaries as Unix nanoseconds, `started_at <= ended_at`.
    pub started_at_unix_nanos: u64,
    pub ended_at_unix_nanos: u64,
}

/// One terminal Sink work unit's fixed-cardinality lifecycle observation.
///
/// Construction records the live start metric. Completion records aggregate
/// record/error counts, one completion metric, and one closed span. Dropping
/// an unfinished observation records a bounded error outcome and an error span,
/// which covers `?` propagation and panic unwinding without making telemetry
/// admission part of execution control flow.
pub(crate) struct SinkSignal {
    producer: TelemetryProducer,
    logical_node: Box<str>,
    started_at_unix_nanos: u64,
    records: u64,
    errors: u64,
    bytes: u64,
    truncations: u64,
    closed: bool,
}

impl SinkSignal {
    /// Begin one Sink work unit. The caller constructs this immediately before
    /// the runtime owner starts the work, never at a dispatch placeholder whose
    /// bytes are emitted elsewhere.
    pub(crate) fn new(producer: TelemetryProducer, logical_node: impl Into<Box<str>>) -> Self {
        let started_at_unix_nanos = unix_nanos_now();
        producer.record_metric(MetricKey::SinkStarted, 1);
        Self {
            producer,
            logical_node: logical_node.into(),
            started_at_unix_nanos,
            records: 0,
            errors: 0,
            bytes: 0,
            truncations: 0,
            closed: false,
        }
    }

    /// Add records handled by this work unit, using saturating arithmetic so
    /// observability cannot overflow into execution behavior.
    pub(crate) fn record_records(&mut self, records: u64) {
        self.records = self.records.saturating_add(records);
    }

    /// Add errors observed by this work unit.
    pub(crate) fn record_errors(&mut self, errors: u64) {
        self.errors = self.errors.saturating_add(errors);
    }

    /// Record bytes accepted by the physical writer boundary.
    pub(crate) fn record_bytes(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    /// Record values this work unit cut to fit a `truncation: warn` column.
    pub(crate) fn record_truncations(&mut self, truncations: u64) {
        self.truncations = self.truncations.saturating_add(truncations);
    }

    /// Close a work unit that reached its runtime completion boundary.
    pub(crate) fn complete(mut self) {
        let status = if self.errors == 0 {
            SpanStatus::Ok
        } else {
            SpanStatus::Error
        };
        self.emit_counts();
        self.producer.record_metric(MetricKey::SinkCompleted, 1);
        self.close_span(status);
    }

    /// Close a work unit that returned a failure before completion.
    pub(crate) fn fail(mut self) {
        if self.errors == 0 {
            self.errors = 1;
        }
        self.emit_counts();
        self.producer.record_metric(MetricKey::SinkFailed, 1);
        self.close_span(SpanStatus::Error);
    }

    /// Close a work unit stopped by run cancellation.
    pub(crate) fn interrupt(mut self) {
        self.emit_counts();
        self.producer.record_metric(MetricKey::SinkInterrupted, 1);
        self.close_span(SpanStatus::Unset);
    }

    fn emit_counts(&self) {
        if self.records > 0 {
            self.producer
                .record_metric(MetricKey::SinkRecords, self.records);
        }
        if self.errors > 0 {
            self.producer
                .record_metric(MetricKey::SinkErrors, self.errors);
        }
        if self.bytes > 0 {
            self.producer
                .record_metric(MetricKey::SinkBytes, self.bytes);
        }
        if self.truncations > 0 {
            self.producer
                .record_metric(MetricKey::SinkTruncations, self.truncations);
        }
    }

    fn close_span(&mut self, status: SpanStatus) {
        if self.closed {
            return;
        }
        let ended_at_unix_nanos = unix_nanos_now().max(self.started_at_unix_nanos);
        let _ = self.producer.emit_span(SpanFact {
            name: SpanName::Sink,
            status,
            logical_node: &self.logical_node,
            started_at_unix_nanos: self.started_at_unix_nanos,
            ended_at_unix_nanos,
        });
        self.closed = true;
    }
}

impl Drop for SinkSignal {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        if self.errors == 0 {
            self.errors = 1;
        }
        self.emit_counts();
        self.producer.record_metric(MetricKey::SinkFailed, 1);
        self.close_span(SpanStatus::Error);
    }
}

/// Closed vocabulary of intermediate plan operators instrumented by
/// [`OperatorSignal`].
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum OperatorKind {
    Aggregate,
    Combine,
    Reshape,
    Cull,
    Sort,
    Route,
    Merge,
    Envelope,
}

impl OperatorKind {
    /// Every operator kind covered by [`OperatorSignal`].
    pub const ALL: [Self; 8] = [
        Self::Aggregate,
        Self::Combine,
        Self::Reshape,
        Self::Cull,
        Self::Sort,
        Self::Route,
        Self::Merge,
        Self::Envelope,
    ];

    /// Span name emitted for this operator.
    #[must_use]
    pub const fn span_name(self) -> SpanName {
        match self {
            Self::Aggregate => SpanName::Aggregate,
            Self::Combine => SpanName::Combine,
            Self::Reshape => SpanName::Reshape,
            Self::Cull => SpanName::Cull,
            Self::Sort => SpanName::Sort,
            Self::Route => SpanName::Route,
            Self::Merge => SpanName::Merge,
            Self::Envelope => SpanName::Envelope,
        }
    }

    /// Metric key incremented when this operator begins executing.
    #[must_use]
    pub const fn started_key(self) -> MetricKey {
        match self {
            Self::Aggregate => MetricKey::AggregateStarted,
            Self::Combine => MetricKey::CombineStarted,
            Self::Reshape => MetricKey::ReshapeStarted,
            Self::Cull => MetricKey::CullStarted,
            Self::Sort => MetricKey::SortStarted,
            Self::Route => MetricKey::RouteStarted,
            Self::Merge => MetricKey::MergeStarted,
            Self::Envelope => MetricKey::EnvelopeStarted,
        }
    }

    /// Metric key incremented when this operator finishes successfully.
    #[must_use]
    pub const fn completed_key(self) -> MetricKey {
        match self {
            Self::Aggregate => MetricKey::AggregateCompleted,
            Self::Combine => MetricKey::CombineCompleted,
            Self::Reshape => MetricKey::ReshapeCompleted,
            Self::Cull => MetricKey::CullCompleted,
            Self::Sort => MetricKey::SortCompleted,
            Self::Route => MetricKey::RouteCompleted,
            Self::Merge => MetricKey::MergeCompleted,
            Self::Envelope => MetricKey::EnvelopeCompleted,
        }
    }

    /// Metric key incremented when this operator fails or unwinds.
    #[must_use]
    pub const fn failed_key(self) -> MetricKey {
        match self {
            Self::Aggregate => MetricKey::AggregateFailed,
            Self::Combine => MetricKey::CombineFailed,
            Self::Reshape => MetricKey::ReshapeFailed,
            Self::Cull => MetricKey::CullFailed,
            Self::Sort => MetricKey::SortFailed,
            Self::Route => MetricKey::RouteFailed,
            Self::Merge => MetricKey::MergeFailed,
            Self::Envelope => MetricKey::EnvelopeFailed,
        }
    }

    /// Metric key incremented when this operator stops due to cancellation.
    #[must_use]
    pub const fn interrupted_key(self) -> MetricKey {
        match self {
            Self::Aggregate => MetricKey::AggregateInterrupted,
            Self::Combine => MetricKey::CombineInterrupted,
            Self::Reshape => MetricKey::ReshapeInterrupted,
            Self::Cull => MetricKey::CullInterrupted,
            Self::Sort => MetricKey::SortInterrupted,
            Self::Route => MetricKey::RouteInterrupted,
            Self::Merge => MetricKey::MergeInterrupted,
            Self::Envelope => MetricKey::EnvelopeInterrupted,
        }
    }

    /// Metric key counting records emitted by this operator.
    #[must_use]
    pub const fn records_key(self) -> MetricKey {
        match self {
            Self::Aggregate => MetricKey::AggregateRecords,
            Self::Combine => MetricKey::CombineRecords,
            Self::Reshape => MetricKey::ReshapeRecords,
            Self::Cull => MetricKey::CullRecords,
            Self::Sort => MetricKey::SortRecords,
            Self::Route => MetricKey::RouteRecords,
            Self::Merge => MetricKey::MergeRecords,
            Self::Envelope => MetricKey::EnvelopeRecords,
        }
    }
}

/// Carried lifecycle state for an operator dispatched across cascading
/// retraction iterations inside a deferred region.
///
/// The `*Started` metric is recorded once when the first pass begins; later
/// passes reuse the same start timestamp and replace `records` with the latest
/// pass's emitted count so the converged report matches one execution rather
/// than multiplying counts by the iteration count.
pub(crate) struct OperatorSignalCarry {
    kind: OperatorKind,
    logical_node: Box<str>,
    started_at_unix_nanos: u64,
    records: u64,
}

impl OperatorSignalCarry {
    fn close_with(self, producer: &TelemetryProducer, status: SpanStatus, terminal: MetricKey) {
        if self.records > 0 {
            producer.record_metric(self.kind.records_key(), self.records);
        }
        producer.record_metric(terminal, 1);
        let ended_at_unix_nanos = unix_nanos_now().max(self.started_at_unix_nanos);
        let _ = producer.emit_span(SpanFact {
            name: self.kind.span_name(),
            status,
            logical_node: &self.logical_node,
            started_at_unix_nanos: self.started_at_unix_nanos,
            ended_at_unix_nanos,
        });
    }
}

/// Parked operator lifecycles waiting for the deferred-region converge loop to
/// stop. `close_converged` emits each operator's converged counts and `Ok`
/// span, `close_interrupted` handles explicit cancellation (`Unset` span),
/// `close_failed` and `close_failed_one` emit `Failed` / `SpanStatus::Error`,
/// and `Drop` emits `Failed` / `SpanStatus::Error` for any entry left behind
/// by a non-cancellation error or unwind (matching [`OperatorSignal::drop`],
/// [`SinkSignal::drop`], and [`DeadLetterSignal::drop`]).
pub(crate) struct ParkedOperatorSignals {
    producer: Option<TelemetryProducer>,
    parked: std::collections::HashMap<(OperatorKind, Box<str>), OperatorSignalCarry>,
}

impl ParkedOperatorSignals {
    pub(crate) fn new(producer: Option<TelemetryProducer>) -> Self {
        Self {
            producer,
            parked: std::collections::HashMap::new(),
        }
    }

    pub(crate) fn take(
        &mut self,
        kind: OperatorKind,
        logical_node: &str,
    ) -> Option<OperatorSignalCarry> {
        self.parked.remove(&(kind, Box::from(logical_node)))
    }

    pub(crate) fn park(&mut self, carry: OperatorSignalCarry) {
        let key = (carry.kind, carry.logical_node.clone());
        self.parked.insert(key, carry);
    }

    /// Replace the parked record count for `(kind, logical_node)` when present.
    pub(crate) fn update_records(&mut self, kind: OperatorKind, logical_node: &str, records: u64) {
        if let Some(carry) = self.parked.get_mut(&(kind, Box::from(logical_node))) {
            carry.records = records;
        }
    }

    /// Remove and close a single parked operator as failed (`SpanStatus::Error`).
    pub(crate) fn close_failed_one(&mut self, kind: OperatorKind, logical_node: &str) {
        let Some(carry) = self.parked.remove(&(kind, Box::from(logical_node))) else {
            return;
        };
        let Some(producer) = self.producer.clone() else {
            return;
        };
        let terminal = carry.kind.failed_key();
        carry.close_with(&producer, SpanStatus::Error, terminal);
    }

    pub(crate) fn close_converged(&mut self) {
        let Some(producer) = self.producer.clone() else {
            self.parked.clear();
            return;
        };
        for (_, carry) in self.parked.drain() {
            let terminal = carry.kind.completed_key();
            carry.close_with(&producer, SpanStatus::Ok, terminal);
        }
    }

    /// Close all parked operators as interrupted by explicit cancellation.
    pub(crate) fn close_interrupted(&mut self) {
        let Some(producer) = self.producer.clone() else {
            self.parked.clear();
            return;
        };
        for (_, carry) in self.parked.drain() {
            let terminal = carry.kind.interrupted_key();
            carry.close_with(&producer, SpanStatus::Unset, terminal);
        }
    }

    /// Close all parked operators as failed (`SpanStatus::Error`).
    pub(crate) fn close_failed(&mut self) {
        let Some(producer) = self.producer.clone() else {
            self.parked.clear();
            return;
        };
        for (_, carry) in self.parked.drain() {
            let terminal = carry.kind.failed_key();
            carry.close_with(&producer, SpanStatus::Error, terminal);
        }
    }
}

impl Drop for ParkedOperatorSignals {
    fn drop(&mut self) {
        let Some(producer) = self.producer.clone() else {
            return;
        };
        for (_, carry) in self.parked.drain() {
            let terminal = carry.kind.failed_key();
            carry.close_with(&producer, SpanStatus::Error, terminal);
        }
    }
}

/// One intermediate operator execution's fixed-cardinality lifecycle
/// observation.
///
/// Mirrors [`SinkSignal`]: construction records `<Op>Started`; `complete`
/// records `<Op>Records` (when non-zero), `<Op>Completed`, and a closed
/// `SpanStatus::Ok` span; `interrupt` records `<Op>Interrupted` and
/// `SpanStatus::Unset`; `fail` and unfinished `Drop` record `<Op>Failed` and
/// `SpanStatus::Error`, covering `?` propagation and panic unwinding.
pub(crate) struct OperatorSignal {
    producer: TelemetryProducer,
    kind: OperatorKind,
    logical_node: Box<str>,
    started_at_unix_nanos: u64,
    records: u64,
    closed: bool,
}

impl OperatorSignal {
    /// Begin one operator work unit immediately before execution.
    pub(crate) fn new(
        producer: TelemetryProducer,
        kind: OperatorKind,
        logical_node: impl Into<Box<str>>,
    ) -> Self {
        let started_at_unix_nanos = unix_nanos_now();
        producer.record_metric(kind.started_key(), 1);
        Self {
            producer,
            kind,
            logical_node: logical_node.into(),
            started_at_unix_nanos,
            records: 0,
            closed: false,
        }
    }

    /// Begin or resume one deferred-dispatch pass. When `carry` is `Some`,
    /// `<Op>Started` was already recorded on the first pass and the original
    /// start timestamp is preserved.
    pub(crate) fn deferred(
        producer: TelemetryProducer,
        kind: OperatorKind,
        logical_node: impl Into<Box<str>>,
        carry: Option<OperatorSignalCarry>,
    ) -> Self {
        match carry {
            Some(carry) => Self {
                producer,
                kind: carry.kind,
                logical_node: carry.logical_node,
                started_at_unix_nanos: carry.started_at_unix_nanos,
                records: 0,
                closed: false,
            },
            None => Self::new(producer, kind, logical_node),
        }
    }

    /// Hand this pass back to [`ParkedOperatorSignals`] without closing the
    /// span or triggering `Drop`'s failure reporting.
    pub(crate) fn into_carry(mut self, records_out: u64) -> OperatorSignalCarry {
        self.closed = true;
        OperatorSignalCarry {
            kind: self.kind,
            logical_node: std::mem::take(&mut self.logical_node),
            started_at_unix_nanos: self.started_at_unix_nanos,
            records: records_out,
        }
    }

    /// Close a work unit that completed normally with `records_out` emitted.
    pub(crate) fn complete(mut self, records_out: u64) {
        self.records = records_out;
        self.emit_records();
        self.producer.record_metric(self.kind.completed_key(), 1);
        self.close_span(SpanStatus::Ok);
    }

    /// Close a work unit that returned a failure before completion.
    pub(crate) fn fail(mut self) {
        self.emit_records();
        self.producer.record_metric(self.kind.failed_key(), 1);
        self.close_span(SpanStatus::Error);
    }

    /// Close a work unit stopped by explicit cancellation.
    pub(crate) fn interrupt(mut self) {
        self.emit_records();
        self.producer.record_metric(self.kind.interrupted_key(), 1);
        self.close_span(SpanStatus::Unset);
    }

    fn emit_records(&self) {
        if self.records > 0 {
            self.producer
                .record_metric(self.kind.records_key(), self.records);
        }
    }

    fn close_span(&mut self, status: SpanStatus) {
        if self.closed {
            return;
        }
        let ended_at_unix_nanos = unix_nanos_now().max(self.started_at_unix_nanos);
        let _ = self.producer.emit_span(SpanFact {
            name: self.kind.span_name(),
            status,
            logical_node: &self.logical_node,
            started_at_unix_nanos: self.started_at_unix_nanos,
            ended_at_unix_nanos,
        });
        self.closed = true;
    }
}

impl Drop for OperatorSignal {
    fn drop(&mut self) {
        if self.closed {
            return;
        }
        self.emit_records();
        self.producer.record_metric(self.kind.failed_key(), 1);
        self.close_span(SpanStatus::Error);
    }
}

/// One dead-letter bucket file's fixed-cardinality lifecycle observation,
/// from its first row until the file is handed back complete or abandoned.
///
/// Mirrors [`SinkSignal`]: construction records the start metric; each
/// terminal records the row and byte counts, one terminal metric and one
/// closed span; dropping an unfinished observation records a failure. The
/// logical node is a fixed `dead_letter` label with the bucket index, never a
/// path or a record value.
pub(crate) struct DeadLetterSignal {
    producer: TelemetryProducer,
    logical_node: Box<str>,
    started_at_unix_nanos: u64,
    records: u64,
    bytes: u64,
    closed: bool,
}

impl DeadLetterSignal {
    /// Begin the work unit of the dead-letter bucket at `bucket_index`, when
    /// its file is staged.
    pub(crate) fn new(producer: TelemetryProducer, bucket_index: usize) -> Self {
        let started_at_unix_nanos = unix_nanos_now();
        producer.record_metric(MetricKey::DeadLetterStarted, 1);
        Self {
            producer,
            logical_node: format!("dead_letter[{bucket_index}]").into_boxed_str(),
            started_at_unix_nanos,
            records: 0,
            bytes: 0,
            closed: false,
        }
    }

    /// Add rows written to the bucket file.
    pub(crate) fn record_records(&mut self, records: u64) {
        self.records = self.records.saturating_add(records);
    }

    /// Add bytes the bucket file's writer accepted.
    pub(crate) fn record_bytes(&mut self, bytes: u64) {
        self.bytes = self.bytes.saturating_add(bytes);
    }

    /// Close a bucket file handed back complete.
    pub(crate) fn complete(mut self) {
        self.close(MetricKey::DeadLetterCompleted, SpanStatus::Ok);
    }

    /// Close a bucket file whose write failed or whose run failed.
    pub(crate) fn fail(mut self) {
        self.close(MetricKey::DeadLetterFailed, SpanStatus::Error);
    }

    /// Close a bucket file abandoned by an interrupted run.
    pub(crate) fn interrupt(mut self) {
        self.close(MetricKey::DeadLetterInterrupted, SpanStatus::Unset);
    }

    fn close(&mut self, terminal: MetricKey, status: SpanStatus) {
        if self.closed {
            return;
        }
        self.closed = true;
        if self.records > 0 {
            self.producer
                .record_metric(MetricKey::DeadLetterRecords, self.records);
        }
        if self.bytes > 0 {
            self.producer
                .record_metric(MetricKey::DeadLetterBytes, self.bytes);
        }
        self.producer.record_metric(terminal, 1);
        let ended_at_unix_nanos = unix_nanos_now().max(self.started_at_unix_nanos);
        let _ = self.producer.emit_span(SpanFact {
            name: SpanName::DeadLetter,
            status,
            logical_node: &self.logical_node,
            started_at_unix_nanos: self.started_at_unix_nanos,
            ended_at_unix_nanos,
        });
    }
}

impl Drop for DeadLetterSignal {
    fn drop(&mut self) {
        self.close(MetricKey::DeadLetterFailed, SpanStatus::Error);
    }
}

impl Serialize for SpanFact<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Wire<'a> {
            name: SpanName,
            status: SpanStatus,
            logical_node: &'a str,
            started_at_unix_nanos: u64,
            ended_at_unix_nanos: u64,
        }

        let logical_node = bounded_identity(self.logical_node);
        Wire {
            name: self.name,
            status: self.status,
            logical_node: &logical_node,
            started_at_unix_nanos: self.started_at_unix_nanos,
            ended_at_unix_nanos: self.ended_at_unix_nanos,
        }
        .serialize(serializer)
    }
}

/// Wall clock as Unix nanoseconds, saturating at the epoch.
#[must_use]
pub fn unix_nanos_now() -> u64 {
    u64::try_from(
        chrono::Utc::now()
            .timestamp_nanos_opt()
            .unwrap_or(i64::MAX)
            .max(0),
    )
    .unwrap_or(0)
}

/// Lane selected before serialization.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionLane {
    Ordinary,
    HighSeverity,
}

/// Why an optional signal was not retained.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DropReason {
    Sampled,
    RateLimited,
    Contended,
    Full,
    Oversize,
    InvalidLogicalIdentity,
}

/// Non-blocking producer outcome.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AdmissionOutcome {
    Accepted { lane: AdmissionLane, bytes: u64 },
    Dropped(DropReason),
}

impl AdmissionOutcome {
    #[must_use]
    pub const fn is_accepted(self) -> bool {
        matches!(self, Self::Accepted { .. })
    }

    #[must_use]
    pub const fn is_full(self) -> bool {
        matches!(self, Self::Dropped(DropReason::Full))
    }
}

/// Arena construction failure. Enabled telemetry must reserve its complete
/// fixed baseline before execution starts.
#[derive(Debug)]
pub enum TelemetryArenaError {
    Disabled,
    CapacityOutOfRange,
    Allocation(std::collections::TryReserveError),
}

impl fmt::Display for TelemetryArenaError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Disabled => f.write_str("telemetry policy is disabled"),
            Self::CapacityOutOfRange => {
                f.write_str("telemetry capacity cannot be represented on this platform")
            }
            Self::Allocation(_) => f.write_str("telemetry arena reservation failed"),
        }
    }
}

impl std::error::Error for TelemetryArenaError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Allocation(error) => Some(error),
            Self::Disabled | Self::CapacityOutOfRange => None,
        }
    }
}

/// Factory for the one fixed telemetry arena.
pub struct TelemetryArena;

impl TelemetryArena {
    /// Reserve the complete arena and return its clonable producer plus sole
    /// bounded receiver.
    pub fn reserve(
        policy: &ResolvedObservabilityPolicy,
    ) -> Result<(TelemetryProducer, TelemetryReceiver), TelemetryArenaError> {
        if !policy.is_enabled() {
            return Err(TelemetryArenaError::Disabled);
        }

        let arena_bytes = usize::try_from(policy.arena_bytes())
            .map_err(|_| TelemetryArenaError::CapacityOutOfRange)?;
        let ordinary_bytes = usize::try_from(policy.ordinary_lane_bytes())
            .map_err(|_| TelemetryArenaError::CapacityOutOfRange)?;
        let high_bytes = usize::try_from(policy.high_severity_lane_bytes())
            .map_err(|_| TelemetryArenaError::CapacityOutOfRange)?;
        let slot_bytes = usize::try_from(policy.max_batch_bytes())
            .map_err(|_| TelemetryArenaError::CapacityOutOfRange)?;

        let mut bytes = Vec::new();
        bytes
            .try_reserve_exact(arena_bytes)
            .map_err(TelemetryArenaError::Allocation)?;
        bytes.resize(arena_bytes, 0);

        let ordinary = LaneState::new(0, ordinary_bytes, slot_bytes)?;
        let high = LaneState::new(ordinary_bytes, high_bytes, slot_bytes)?;
        let queue_capacity = ordinary
            .slots
            .len()
            .checked_add(high.slots.len())
            .ok_or(TelemetryArenaError::CapacityOutOfRange)?;
        let mut queue = VecDeque::new();
        queue
            .try_reserve_exact(queue_capacity)
            .map_err(TelemetryArenaError::Allocation)?;

        let retained = Arc::new(RetainedAccounting::default());
        let metrics = Arc::new(MetricCounters::default());
        let stats = Arc::new(ProducerCounters::default());
        let shared = Arc::new(Mutex::new(ArenaState {
            bytes: bytes.into_boxed_slice(),
            ordinary,
            high,
            queue,
            rate: RateLimiter::new(policy.rate_limit_per_second(), policy.rate_limit_burst()),
        }));
        // Initialize native mutex storage within the fixed startup allowance.
        // On platforms with lazy mutex allocation, the first producer call
        // must not allocate while reporting another allocation's failure.
        drop(shared.lock().unwrap_or_else(|e| e.into_inner()));

        let producer = TelemetryProducer {
            policy: Arc::new(policy.clone()),
            shared: Arc::clone(&shared),
            metrics: Arc::clone(&metrics),
            stats: Arc::clone(&stats),
            retained: Arc::clone(&retained),
            sample_sequence: Arc::new(LaneSampling::default()),
        };
        let receiver = TelemetryReceiver {
            shared,
            metrics,
            stats,
            retained,
        };
        Ok((producer, receiver))
    }

    /// Disabled policies perform no allocation and create no producer.
    pub fn optional(
        policy: &ResolvedObservabilityPolicy,
    ) -> Result<Option<(TelemetryProducer, TelemetryReceiver)>, TelemetryArenaError> {
        if policy.is_enabled() {
            Self::reserve(policy).map(Some)
        } else {
            Ok(None)
        }
    }
}

/// Clonable, non-blocking telemetry producer.
#[derive(Clone)]
pub struct TelemetryProducer {
    policy: Arc<ResolvedObservabilityPolicy>,
    shared: Arc<Mutex<ArenaState>>,
    metrics: Arc<MetricCounters>,
    stats: Arc<ProducerCounters>,
    retained: Arc<RetainedAccounting>,
    sample_sequence: Arc<LaneSampling>,
}

/// One admission counter per disjoint lane.
#[derive(Default)]
struct LaneSampling {
    ordinary: AtomicU64,
    high: AtomicU64,
}

impl LaneSampling {
    fn next(&self, lane: AdmissionLane) -> u64 {
        match lane {
            AdmissionLane::Ordinary => self.ordinary.fetch_add(1, Ordering::Relaxed),
            AdmissionLane::HighSeverity => self.high.fetch_add(1, Ordering::Relaxed),
        }
    }
}

/// One signal's sampling decision, already taken and already counted.
///
/// Returned by [`TelemetryProducer::peek_log`] and spent by
/// [`TelemetryProducer::commit_log`]. It carries the lane whose sampling budget
/// was charged, so the commit cannot route the signal to a lane other than the
/// one the decision was made for, and the decision is never taken twice: the
/// lane counter advanced when the ticket was issued, and a commit that looked
/// again would charge one signal against two positions in the sequence.
///
/// The type is deliberately neither `Copy` nor `Clone` — one ticket is one
/// signal.
#[must_use = "a ticket that is never committed has already spent its place in the sampling sequence, and the signal it stood for is lost"]
pub struct AdmissionTicket {
    lane: AdmissionLane,
}

/// How often a signal that meets a held arena tries again before it is dropped.
/// Another producer holds the arena only to write one signal into its slot, so
/// this outlasts two steps that end at the same moment. It never sleeps: a run
/// loses tens of microseconds at most, whoever holds the arena.
const ADMISSION_RETRIES: u32 = 1024;

impl TelemetryProducer {
    /// Apply exact field policy and admit one log record without blocking.
    pub fn emit_log(&self, event: LogEvent<'_>) -> AdmissionOutcome {
        match self.peek_log(event.event, event.severity) {
            Ok(ticket) => self.commit_log(ticket, event),
            Err(outcome) => outcome,
        }
    }

    /// Take every admission decision that does not need the signal's fields.
    ///
    /// A caller that has to read a record to build those fields can ask this
    /// first and skip the read entirely for signals sampling was going to
    /// discard anyway — at `sample_every = 100`, ninety-nine records in every
    /// hundred. What is decidable here is the event's own identity and the
    /// sampling sequence for the lane its severity routes to; the rate limiter
    /// and the arena both need the shared lock, and oversize is only knowable
    /// by serializing, so those stay in [`Self::commit_log`].
    ///
    /// A refusal is already counted under exactly the reason and lane
    /// [`Self::emit_log`] would have counted it under, so a caller that drops
    /// the signal here has nothing further to report.
    pub fn peek_log(
        &self,
        event: &str,
        severity: Severity,
    ) -> Result<AdmissionTicket, AdmissionOutcome> {
        if !valid_logical_identity(event) {
            self.stats.invalid.fetch_add(1, Ordering::Relaxed);
            return Err(AdmissionOutcome::Dropped(
                DropReason::InvalidLogicalIdentity,
            ));
        }
        self.peek(severity.lane())
    }

    /// Apply exact field policy and admit one signal whose ticket is already in
    /// hand, without blocking.
    pub fn commit_log(&self, ticket: AdmissionTicket, event: LogEvent<'_>) -> AdmissionOutcome {
        debug_assert_eq!(
            ticket.lane,
            event.severity.lane(),
            "a ticket must be committed in the lane it was peeked for"
        );

        // The scan runs before the signal is retained, because the policy
        // decides what a record may say regardless of whether this one lands in
        // the arena. Its totals are credited only once the record is admitted:
        // they tell an operator what the field policy did to the telemetry that
        // was exported, and counting the records that rate limiting or a full
        // arena threw away inflated them by the whole sampling factor.
        let privacy = PrivacyScan::new(&self.policy, event.event, event.fields);
        let filtered = FilteredLog {
            event,
            policy: &self.policy,
        };
        let outcome = self.admit_sampled(ticket, &QueuedSignal::Log(filtered));
        if matches!(outcome, AdmissionOutcome::Accepted { .. }) {
            self.stats
                .denied_fields
                .fetch_add(privacy.denied, Ordering::Relaxed);
            self.stats
                .truncated_fields
                .fetch_add(privacy.truncated, Ordering::Relaxed);
            self.stats
                .attribute_limit_drops
                .fetch_add(privacy.limit_drops, Ordering::Relaxed);
        }
        outcome
    }

    /// Admit one closed trace fact without accepting arbitrary attributes.
    ///
    /// A span carries no identity grammar. Its `logical_node` is either an
    /// authored pipeline node name or a closed operation-scope literal. The
    /// planner constrains authored names only for duplication, so any grammar
    /// imposed here would reject names the planner accepts and compiles,
    /// leaving metrics and authored log events in the collector with their span
    /// missing and nothing to explain the hole. Serialization instead bounds
    /// the name to the same identity ceiling the run correlation ids use, and
    /// marks it when that ceiling bites — which keeps the fixed arena budget
    /// without discarding the fact.
    pub fn emit_span(&self, span: SpanFact<'_>) -> AdmissionOutcome {
        let lane = if span.status == SpanStatus::Error {
            AdmissionLane::HighSeverity
        } else {
            AdmissionLane::Ordinary
        };
        self.admit(lane, &QueuedSignal::Trace(span))
    }

    /// Coalesce a closed metric key with saturating arithmetic.
    pub fn record_metric(&self, key: MetricKey, delta: u64) {
        self.metrics.add(key, delta);
    }

    /// Return exact fixed-capacity and aggregate outcome accounting.
    #[must_use]
    pub fn snapshot(&self) -> ArenaSnapshot {
        ArenaSnapshot {
            owned_bytes: self.policy.arena_bytes(),
            ordinary_capacity_bytes: self.policy.ordinary_lane_bytes(),
            high_capacity_bytes: self.policy.high_severity_lane_bytes(),
            retained_bytes: self.retained.total.load(Ordering::Acquire),
            ordinary_retained_bytes: self.retained.ordinary.load(Ordering::Acquire),
            high_retained_bytes: self.retained.high.load(Ordering::Acquire),
            peak_retained_bytes: self.retained.peak.load(Ordering::Acquire),
            accepted: self.stats.accepted.load(Ordering::Relaxed),
            denied_fields: self.stats.denied_fields.load(Ordering::Relaxed),
            truncated_fields: self.stats.truncated_fields.load(Ordering::Relaxed),
            attribute_limit_drops: self.stats.attribute_limit_drops.load(Ordering::Relaxed),
            sampled_drops: self.stats.sampled.total(),
            ordinary_sampled_drops: self.stats.sampled.ordinary(),
            high_sampled_drops: self.stats.sampled.high(),
            rate_limited_drops: self.stats.rate_limited.load(Ordering::Relaxed),
            contention_drops: self.stats.contended.load(Ordering::Relaxed),
            full_drops: self.stats.full.total(),
            ordinary_full_drops: self.stats.full.ordinary(),
            high_full_drops: self.stats.full.high(),
            oversize_drops: self.stats.oversize.load(Ordering::Relaxed),
            invalid_drops: self.stats.invalid.load(Ordering::Relaxed),
            undecodable_drops: self.stats.undecodable.load(Ordering::Relaxed),
            missing_field_drops: self.stats.missing_fields.load(Ordering::Relaxed),
            arena_recoveries: self.stats.arena_recoveries.load(Ordering::Relaxed),
        }
    }

    /// Count one field a directive asked for that the record did not carry.
    ///
    /// Counted where the signal is built, so it covers only the signals
    /// admission kept — under sampling, one miss in `sample_every`. That makes
    /// it a backstop and not the answer: a field name that matches nothing in
    /// the upstream row is decidable when the pipeline compiles, and the
    /// diagnostic an author needs is the one that names the offending selector
    /// before the run starts.
    pub(crate) fn record_missing_field(&self) {
        self.stats.missing_fields.fetch_add(1, Ordering::Relaxed);
    }

    fn admit<T: Serialize>(&self, lane: AdmissionLane, signal: &T) -> AdmissionOutcome {
        match self.peek(lane) {
            Ok(ticket) => self.admit_sampled(ticket, signal),
            Err(outcome) => outcome,
        }
    }

    /// Advance one lane's sampling sequence and report whether this position
    /// admits. This is the single decision point: nothing downstream samples
    /// again, so one signal occupies exactly one position.
    fn peek(&self, lane: AdmissionLane) -> Result<AdmissionTicket, AdmissionOutcome> {
        // Sampling counts within the destination lane, never across lanes. The
        // two lanes exist so ordinary volume cannot starve high severity; one
        // shared counter would have reintroduced exactly that coupling, letting
        // nine Info events per Error discard the same nine tenths of Errors.
        let sequence = self.sample_sequence.next(lane);
        if !sequence.is_multiple_of(u64::from(self.policy.sample_every())) {
            self.stats.sampled.increment(lane);
            return Err(AdmissionOutcome::Dropped(DropReason::Sampled));
        }
        Ok(AdmissionTicket { lane })
    }

    fn admit_sampled<T: Serialize>(&self, ticket: AdmissionTicket, signal: &T) -> AdmissionOutcome {
        let lane = ticket.lane;
        let mut attempt = self.shared.try_lock();
        for _ in 0..ADMISSION_RETRIES {
            if !matches!(attempt, Err(TryLockError::WouldBlock)) {
                break;
            }
            std::hint::spin_loop();
            attempt = self.shared.try_lock();
        }
        let mut shared = match attempt {
            Ok(shared) => shared,
            Err(TryLockError::WouldBlock) => {
                self.stats.contended.fetch_add(1, Ordering::Relaxed);
                return AdmissionOutcome::Dropped(DropReason::Contended);
            }
            Err(TryLockError::Poisoned(poisoned)) => recover_arena(
                &self.shared,
                poisoned.into_inner(),
                &self.retained,
                &self.stats,
            ),
        };
        if !shared.rate.allow() {
            self.stats.rate_limited.fetch_add(1, Ordering::Relaxed);
            return AdmissionOutcome::Dropped(DropReason::RateLimited);
        }

        // The token is spent before the arena is asked, because asking needs
        // the same lock and the limiter is what bounds how often we ask.
        //
        // Given back only when the refusal cost nothing. A full arena is
        // detected before the signal is serialized, so charging for it let a
        // burst of drops exhaust the budget and silence the error an operator
        // configured observability to see. An oversize is detected by
        // serializing into the slot and finding it does not fit -- that work
        // is what the budget exists to bound, so it stays spent.
        match shared.admit(lane, signal) {
            Ok(bytes) => {
                let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
                self.retained.add(lane, bytes);
                self.stats.accepted.fetch_add(1, Ordering::Relaxed);
                AdmissionOutcome::Accepted { lane, bytes }
            }
            Err(DropReason::Full) => {
                shared.rate.refund();
                self.stats.full.increment(lane);
                AdmissionOutcome::Dropped(DropReason::Full)
            }
            Err(DropReason::Oversize) => {
                self.stats.oversize.fetch_add(1, Ordering::Relaxed);
                AdmissionOutcome::Dropped(DropReason::Oversize)
            }
            Err(reason) => AdmissionOutcome::Dropped(reason),
        }
    }
}

/// Take back an arena lock a panic left poisoned, restore the accounting that
/// panic can have made inconsistent, and clear the flag.
///
/// `Mutex::try_lock` reports `Poisoned` permanently, so treating it as
/// contention ended a run's telemetry the first time anything panicked under
/// the arena guard — a field value's `Display`, reached from field filtering,
/// is enough — and attributed the whole loss to a transient timing collision.
/// Every other lock in this crate recovers; this one now does too, and there is
/// no lasting condition left to report under a reason of its own.
///
/// What recovery has to re-establish is not a running byte total: the arena
/// keeps no such number under the lock. Each slot carries its own length and
/// the queue names the slots that hold a signal, so the state under the guard
/// is self-describing and cannot be left half-updated by a panic — the only
/// site that can unwind is the serialization inside
/// [`ArenaState::admit`], which happens before the slot is marked or queued.
/// What can drift is the retained-byte accounting, which lives in atomics
/// outside the lock and is read by the operator-facing snapshot. It is
/// re-derived from the queue rather than adjusted, so the figure is the arena's
/// true occupancy and not an estimate of it; the occupancy flags are reconciled
/// against the same queue so a slot cannot be leaked. The peak is a high-water
/// mark of the whole run and is deliberately not rewound.
fn recover_arena<'arena>(
    shared: &'arena Mutex<ArenaState>,
    mut state: MutexGuard<'arena, ArenaState>,
    retained: &RetainedAccounting,
    stats: &ProducerCounters,
) -> MutexGuard<'arena, ArenaState> {
    let (ordinary, high) = state.reconcile_queued_slots();
    retained.reset(ordinary, high);
    stats.arena_recoveries.fetch_add(1, Ordering::Relaxed);
    // Cleared last, and only once the invariant holds: leaving it set would
    // re-derive on every lock for the rest of the run.
    shared.clear_poison();
    state
}

/// Sole bounded receiver for structured telemetry facts.
pub struct TelemetryReceiver {
    shared: Arc<Mutex<ArenaState>>,
    metrics: Arc<MetricCounters>,
    stats: Arc<ProducerCounters>,
    retained: Arc<RetainedAccounting>,
}

impl TelemetryReceiver {
    /// Drain currently retained facts into one bounded transport-neutral batch.
    /// Returns immediately when the arena is busy or no signal is ready.
    ///
    /// A caller that has to distinguish "the arena is empty" from "a producer
    /// held it" — a final flush deciding whether it flushed everything — has to
    /// ask [`Self::drain`], which is the same drain reported without that
    /// conflation.
    pub fn try_recv_batch(&self) -> Option<TelemetryBatch> {
        match self.drain() {
            DrainOutcome::Batch(batch) => Some(batch),
            DrainOutcome::Empty | DrainOutcome::Contended => None,
        }
    }

    /// Drain the arena, saying which of the three things happened.
    pub fn drain(&self) -> DrainOutcome {
        let Some(staged) = self.stage_queued() else {
            return DrainOutcome::Contended;
        };
        // Decoding runs with the arena released. It is the expensive half of a
        // drain — one `serde_json::from_slice` per slot, allocating a `String`
        // per field — and holding the arena across it made a producer's
        // `try_lock` fail for as long as the whole batch took to parse. A
        // producer never waits, so those admissions were not delayed but
        // discarded: at `when: per_record, every: 1` with the export worker
        // polling every 2 ms, an author who asked for every record got an
        // arbitrary subset of them, reported as momentary contention while the
        // arena had free slots throughout.
        let mut logs = Vec::with_capacity(staged.spans.len());
        let mut traces = Vec::with_capacity(staged.spans.len());
        let mut serialized_bytes = 0_u64;
        for (start, len) in staged.spans {
            match serde_json::from_slice::<StoredSignal>(&staged.bytes[start..start + len]) {
                Ok(StoredSignal::Log(log)) => {
                    logs.push(log);
                    serialized_bytes = serialized_bytes.saturating_add(len as u64);
                }
                Ok(StoredSignal::Trace(trace)) => {
                    traces.push(trace);
                    serialized_bytes = serialized_bytes.saturating_add(len as u64);
                }
                // Admission already credited this signal to `accepted`, so
                // leaving the failure uncounted would report a signal as
                // exported that no collector ever received. Its slot was
                // already reclaimed: telemetry is optional, and a signal that
                // cannot be read back must not hold arena bytes or stop the
                // rest of the batch from draining.
                Err(_) => {
                    self.stats.undecodable.fetch_add(1, Ordering::Relaxed);
                }
            }
        }

        let metrics = self.metrics.drain();
        if logs.is_empty() && traces.is_empty() && metrics.is_empty() {
            return DrainOutcome::Empty;
        }
        DrainOutcome::Batch(TelemetryBatch {
            logs,
            metrics,
            traces,
            serialized_bytes,
        })
    }

    /// Copy every queued signal out of the arena and free the slots it held.
    ///
    /// This is everything a drain genuinely needs the arena for. A slot is
    /// handed back to producers the moment its bytes are copied, so the arena
    /// is left emptier than the drain found it rather than held while the copy
    /// is interpreted. `None` is a refused lock and nothing else — a drain that
    /// found the arena empty returns an empty staging.
    ///
    /// The copy is bounded by what the arena can hold, which is fixed and
    /// already reserved, and it lives only for the drain that made it.
    fn stage_queued(&self) -> Option<StagedSignals> {
        let mut shared = match self.shared.try_lock() {
            Ok(shared) => shared,
            Err(TryLockError::WouldBlock) => return None,
            Err(TryLockError::Poisoned(poisoned)) => recover_arena(
                &self.shared,
                poisoned.into_inner(),
                &self.retained,
                &self.stats,
            ),
        };

        let state = &*shared;
        let queued = state.queue.len();
        let total: usize = state
            .queue
            .iter()
            .copied()
            .map(|token| state.slot_location(token).1)
            .sum();
        let mut staged = StagedSignals {
            bytes: Vec::with_capacity(total),
            spans: Vec::with_capacity(queued),
        };
        while let Some(token) = shared.queue.pop_front() {
            let (offset, len) = shared.slot_location(token);
            let start = staged.bytes.len();
            staged
                .bytes
                .extend_from_slice(&shared.bytes[offset..offset + len]);
            staged.spans.push((start, len));
            shared.release(token);
            self.retained.subtract(token.lane, len as u64);
        }
        Some(staged)
    }
}

/// One drain's payload, copied out of the arena and no longer occupying it.
struct StagedSignals {
    bytes: Vec<u8>,
    /// `(start, len)` per signal, in admission order.
    spans: Vec<(usize, usize)>,
}

/// What one drain attempt found.
#[derive(Debug)]
pub enum DrainOutcome {
    /// Signals were taken out of the arena.
    Batch(TelemetryBatch),
    /// The arena held nothing: everything admitted so far has been drained.
    Empty,
    /// A producer held the arena, so nothing was taken and nothing is known
    /// about what is still in it. Distinct from [`Self::Empty`] because a
    /// flush that treats the two alike reports a run as fully exported on
    /// exactly the runs where it was not.
    Contended,
}

/// Receiver-owned typed log record.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct LogRecord {
    pub event: String,
    pub severity: Severity,
    pub message: String,
    pub correlation: RunCorrelation<String>,
    pub fields: BTreeMap<String, String>,
}

/// Receiver-owned fixed metric point.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct MetricPoint {
    pub key: MetricKey,
    pub value: u64,
}

/// Receiver-owned bounded trace fact. One value is one complete span.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TraceSpan {
    pub name: SpanName,
    pub status: SpanStatus,
    pub logical_node: String,
    pub started_at_unix_nanos: u64,
    pub ended_at_unix_nanos: u64,
}

/// One transport-neutral bounded three-signal batch.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TelemetryBatch {
    logs: Vec<LogRecord>,
    metrics: Vec<MetricPoint>,
    traces: Vec<TraceSpan>,
    serialized_bytes: u64,
}

impl TelemetryBatch {
    #[must_use]
    pub fn logs(&self) -> &[LogRecord] {
        &self.logs
    }

    #[must_use]
    pub fn metrics(&self) -> &[MetricPoint] {
        &self.metrics
    }

    #[must_use]
    pub fn traces(&self) -> &[TraceSpan] {
        &self.traces
    }

    #[must_use]
    pub fn serialized_bytes(&self) -> u64 {
        self.serialized_bytes
    }

    #[must_use]
    pub fn presence(&self) -> SignalPresence {
        SignalPresence {
            logs: !self.logs.is_empty(),
            metrics: !self.metrics.is_empty(),
            traces: !self.traces.is_empty(),
        }
    }

    #[must_use]
    pub fn metric(&self, key: MetricKey) -> u64 {
        self.metrics
            .iter()
            .find(|point| point.key == key)
            .map_or(0, |point| point.value)
    }
}

/// Exact signal presence for delivery routing.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SignalPresence {
    pub logs: bool,
    pub metrics: bool,
    pub traces: bool,
}

/// Exact fixed capacity and aggregate producer outcome accounting.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ArenaSnapshot {
    pub owned_bytes: u64,
    pub ordinary_capacity_bytes: u64,
    pub high_capacity_bytes: u64,
    pub retained_bytes: u64,
    pub ordinary_retained_bytes: u64,
    pub high_retained_bytes: u64,
    pub peak_retained_bytes: u64,
    pub accepted: u64,
    pub denied_fields: u64,
    pub truncated_fields: u64,
    pub attribute_limit_drops: u64,
    pub sampled_drops: u64,
    /// `sampled_drops` split across the two disjoint lanes. Sampling counts
    /// within a lane, so only the split shows whether a run's `error` signals
    /// kept their configured share while ordinary volume rose.
    pub ordinary_sampled_drops: u64,
    pub high_sampled_drops: u64,
    pub rate_limited_drops: u64,
    pub contention_drops: u64,
    pub full_drops: u64,
    /// `full_drops` split across the two disjoint lanes. The lanes have
    /// separate byte capacities, so a full ordinary lane and a full
    /// high-severity lane are different conditions with different corrections.
    pub ordinary_full_drops: u64,
    pub high_full_drops: u64,
    pub oversize_drops: u64,
    pub invalid_drops: u64,
    /// Signals counted in `accepted` whose stored bytes could not be read back
    /// at drain, and so were never exported.
    pub undecodable_drops: u64,
    /// Fields an authored directive requested that the record did not carry, on
    /// signals that were otherwise admitted. A misspelled selector publishes an
    /// event with nothing in it, and this is the only figure that says so at
    /// run time.
    pub missing_field_drops: u64,
    /// Times a panic under the arena lock was recovered from rather than left
    /// to end the run's telemetry. Distinct from `contention_drops`, which
    /// counts a momentary lock collision and nothing else: this condition is
    /// permanent until it is repaired, and no signal is charged to contention
    /// for it.
    pub arena_recoveries: u64,
}

#[derive(Serialize)]
#[serde(tag = "signal", content = "data", rename_all = "snake_case")]
enum QueuedSignal<'a> {
    Log(FilteredLog<'a>),
    Trace(SpanFact<'a>),
}

#[derive(Deserialize)]
#[serde(tag = "signal", content = "data", rename_all = "snake_case")]
enum StoredSignal {
    Log(LogRecord),
    Trace(TraceSpan),
}

struct FilteredLog<'a> {
    event: LogEvent<'a>,
    policy: &'a ResolvedObservabilityPolicy,
}

impl Serialize for FilteredLog<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        #[derive(Serialize)]
        struct Header<'a, F> {
            event: &'a str,
            severity: Severity,
            message: &'a str,
            correlation: RunCorrelation<&'a str>,
            fields: F,
        }

        Header {
            event: self.event.event,
            severity: self.event.severity,
            message: self.event.message,
            correlation: self.event.correlation,
            fields: FilteredFields {
                policy: self.policy,
                event: self.event.event,
                fields: self.event.fields,
            },
        }
        .serialize(serializer)
    }
}

struct FilteredFields<'a> {
    policy: &'a ResolvedObservabilityPolicy,
    event: &'a str,
    fields: &'a [SignalField<'a>],
}

impl Serialize for FilteredFields<'_> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let limit = self.policy.max_attributes_per_event() as usize;
        let mut map = serializer.serialize_map(None)?;
        let mut retained = 0_usize;
        for field in self.fields {
            let Some(rule) = field_rule(self.policy, self.event, field.name) else {
                continue;
            };
            if retained == limit {
                break;
            }
            retained += 1;
            match rule.action() {
                FieldPolicyAction::Allow => match field.value {
                    SignalValue::Text(value) => map.serialize_entry(
                        field.name,
                        &bounded_utf8(value, self.policy.max_attribute_bytes() as usize),
                    )?,
                    SignalValue::Record(value) => {
                        let value = render_record_value_bounded(
                            value,
                            self.policy.max_attribute_bytes() as usize,
                        );
                        map.serialize_entry(field.name, &value)?;
                    }
                },
                FieldPolicyAction::Hash => {
                    let hash = match field.value {
                        SignalValue::Text(value) => blake3::hash(value.as_bytes()),
                        SignalValue::Record(value) => hash_record_value(value),
                    };
                    map.serialize_entry(field.name, &HashValue(hash))?;
                }
                FieldPolicyAction::Replace => {
                    let replacement = rule.replacement().unwrap_or("[redacted]");
                    map.serialize_entry(
                        field.name,
                        &bounded_utf8(replacement, self.policy.max_attribute_bytes() as usize),
                    )?;
                }
            }
        }
        map.end()
    }
}

struct HashValue(blake3::Hash);

impl fmt::Display for HashValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "blake3:{}", self.0.to_hex())
    }
}

impl Serialize for HashValue {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.collect_str(self)
    }
}

struct PrivacyScan {
    denied: u64,
    truncated: u64,
    limit_drops: u64,
}

impl PrivacyScan {
    fn new(policy: &ResolvedObservabilityPolicy, event: &str, fields: &[SignalField<'_>]) -> Self {
        let mut denied = 0_u64;
        let mut truncated = 0_u64;
        let mut limit_drops = 0_u64;
        let mut retained = 0_u32;
        for field in fields {
            let Some(rule) = field_rule(policy, event, field.name) else {
                denied += 1;
                continue;
            };
            if retained == policy.max_attributes_per_event() {
                limit_drops += 1;
                continue;
            }
            retained += 1;
            let candidate = match rule.action() {
                FieldPolicyAction::Allow => match field.value {
                    SignalValue::Text(value) => {
                        Some(value.len() > policy.max_attribute_bytes() as usize)
                    }
                    SignalValue::Record(value) => Some(record_value_exceeds(
                        value,
                        policy.max_attribute_bytes() as usize,
                    )),
                },
                FieldPolicyAction::Replace => rule
                    .replacement()
                    .map(|replacement| replacement.len() > policy.max_attribute_bytes() as usize),
                FieldPolicyAction::Hash => None,
            };
            if candidate == Some(true) {
                truncated += 1;
            }
        }
        Self {
            denied,
            truncated,
            limit_drops,
        }
    }
}

/// `fmt::Write` target that never retains more than one configured attribute.
/// Returning `fmt::Error` at the boundary stops recursive `Value::Display`
/// formatting immediately, so arrays and maps cannot force an unbounded
/// intermediate allocation.
struct BoundedString {
    value: String,
    max_bytes: usize,
}

impl BoundedString {
    fn new(max_bytes: usize) -> Self {
        Self {
            value: String::with_capacity(max_bytes.min(256)),
            max_bytes,
        }
    }
}

impl fmt::Write for BoundedString {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        let remaining = self.max_bytes.saturating_sub(self.value.len());
        if value.len() <= remaining {
            self.value.push_str(value);
            return Ok(());
        }
        self.value.push_str(truncate_utf8(value, remaining));
        Err(fmt::Error)
    }
}

/// Render one typed record value, marked when the byte cap cut it short.
///
/// [`BoundedString`] reports the cut by returning `fmt::Error`, which is the
/// only signal available here: the rendering is produced incrementally and
/// never materializes the full value to compare lengths against.
fn render_record_value_bounded(value: &Value, max_bytes: usize) -> String {
    let mut bounded = BoundedString::new(max_bytes);
    if fmt::write(&mut bounded, format_args!("{value}")).is_ok() {
        return bounded.value;
    }
    mark_truncated(&bounded.value, max_bytes)
}

struct LimitProbe {
    remaining: usize,
}

impl fmt::Write for LimitProbe {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        if value.len() <= self.remaining {
            self.remaining -= value.len();
            Ok(())
        } else {
            Err(fmt::Error)
        }
    }
}

fn record_value_exceeds(value: &Value, max_bytes: usize) -> bool {
    let mut probe = LimitProbe {
        remaining: max_bytes,
    };
    fmt::write(&mut probe, format_args!("{value}")).is_err()
}

struct HashWriter<'a>(&'a mut blake3::Hasher);

impl fmt::Write for HashWriter<'_> {
    fn write_str(&mut self, value: &str) -> fmt::Result {
        self.0.update(value.as_bytes());
        Ok(())
    }
}

fn hash_record_value(value: &Value) -> blake3::Hash {
    let mut hasher = blake3::Hasher::new();
    let mut writer = HashWriter(&mut hasher);
    let _ = fmt::write(&mut writer, format_args!("{value}"));
    hasher.finalize()
}

fn field_rule<'a>(
    policy: &'a ResolvedObservabilityPolicy,
    event: &str,
    field: &str,
) -> Option<&'a ResolvedFieldPolicy> {
    policy
        .field_policies()
        .iter()
        .find(|rule| rule.event() == event && rule.field() == field)
}

/// Ceiling on one exported identity string: a run correlation id, or the
/// logical node name on a span.
///
/// Matches the largest `--batch-id` the CLI admits. An identity exists to be
/// joined against the machine stream and the lineage events, both of which
/// carry it whole, so a lower ceiling here would export an identifier that
/// silently matches neither.
pub(crate) const MAX_IDENTITY_BYTES: usize = 256;

/// Appended to any exported value a byte cap forced short.
///
/// A consumer reading an exported attribute has no other way to tell a whole
/// value from its prefix. Capped at four bytes, an `amount` of `123456789`
/// exports as `1234`, an ISO timestamp exports as a shorter but well-formed
/// date, and an array exports as a plausible shorter array — each of which a
/// dashboard or alert rule will happily compute against. The marker is a single
/// character that appears in no number, timestamp, or bare identifier, so those
/// consumers fail on the value instead of trusting it.
const TRUNCATION_MARKER: &str = "…";

/// Return `value` under `max_bytes`, marked when the cap forced it short.
///
/// The marker is charged against the same cap, so a value that fits is returned
/// whole and a marked result stays within `max_bytes` at every cap wide enough
/// to hold the marker. `max_attribute_bytes` also admits caps below the marker's
/// own width; there the marker alone is the result and it is the one case that
/// exceeds the cap, by at most two bytes. Nothing sizes the arena from this cap
/// — the lanes are reserved from `arena_bytes` and each event is bounded by
/// `max_batch_bytes` — so the fixed budget is unchanged either way.
pub(crate) fn bounded_utf8(value: &str, max_bytes: usize) -> Cow<'_, str> {
    if value.len() <= max_bytes {
        return Cow::Borrowed(value);
    }
    Cow::Owned(mark_truncated(value, max_bytes))
}

/// Bound one exported identity string against [`MAX_IDENTITY_BYTES`].
pub(crate) fn bounded_identity(value: &str) -> Cow<'_, str> {
    bounded_utf8(value, MAX_IDENTITY_BYTES)
}

/// Cut `value` to leave room for [`TRUNCATION_MARKER`] and append it.
///
/// `value` may already sit at the cap, so the head is re-cut rather than
/// assumed short enough.
///
/// The marker is emitted whole even at a cap too narrow to hold it. Cutting it
/// to fit produces nothing at all — the marker is one three-byte character, and
/// its first two bytes are not a character — so the alternative is an exported
/// empty string, which a consumer cannot tell from a field that genuinely holds
/// one. A whole marker at a one- or two-byte cap overshoots by at most two
/// bytes and stays legible as what it is.
fn mark_truncated(value: &str, max_bytes: usize) -> String {
    let head = truncate_utf8(value, max_bytes.saturating_sub(TRUNCATION_MARKER.len()));
    let mut marked = String::with_capacity(head.len() + TRUNCATION_MARKER.len());
    marked.push_str(head);
    marked.push_str(TRUNCATION_MARKER);
    marked
}

fn truncate_utf8(value: &str, max_bytes: usize) -> &str {
    if value.len() <= max_bytes {
        return value;
    }
    let mut end = max_bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    &value[..end]
}

/// Return whether an event name is one deployment field policy can address.
///
/// This mirrors the dotted-identifier grammar `clinker-plan` enforces on a log
/// directive's `name`, where an author gets a diagnostic naming the offending
/// input. The two rules agree by construction: the planner's grammar is the
/// stricter of the pair, so a compiled directive always passes here and a
/// rejection means the event reached the producer from somewhere other than an
/// authored directive. Node names carry no such grammar and are not checked
/// here — see [`TelemetryProducer::emit_span`].
fn valid_logical_identity(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

#[derive(Clone, Copy)]
struct SlotToken {
    lane: AdmissionLane,
    index: usize,
}

#[derive(Clone, Copy, Default)]
struct SlotMeta {
    len: usize,
    occupied: bool,
}

struct LaneState {
    start: usize,
    slot_bytes: usize,
    slots: Vec<SlotMeta>,
    next: usize,
}

impl LaneState {
    fn new(start: usize, capacity: usize, slot_bytes: usize) -> Result<Self, TelemetryArenaError> {
        if slot_bytes == 0 {
            return Err(TelemetryArenaError::CapacityOutOfRange);
        }
        let slot_count = capacity / slot_bytes;
        if slot_count == 0 {
            return Err(TelemetryArenaError::CapacityOutOfRange);
        }
        let mut slots = Vec::new();
        slots
            .try_reserve_exact(slot_count)
            .map_err(TelemetryArenaError::Allocation)?;
        slots.resize(slot_count, SlotMeta::default());
        Ok(Self {
            start,
            slot_bytes,
            slots,
            next: 0,
        })
    }

    fn free_slot(&mut self) -> Option<usize> {
        for distance in 0..self.slots.len() {
            let index = (self.next + distance) % self.slots.len();
            if !self.slots[index].occupied {
                self.next = (index + 1) % self.slots.len();
                return Some(index);
            }
        }
        None
    }

    fn offset(&self, index: usize) -> usize {
        self.start + index * self.slot_bytes
    }
}

struct ArenaState {
    bytes: Box<[u8]>,
    ordinary: LaneState,
    high: LaneState,
    queue: VecDeque<SlotToken>,
    rate: RateLimiter,
}

impl ArenaState {
    fn admit<T: Serialize>(&mut self, lane: AdmissionLane, value: &T) -> Result<usize, DropReason> {
        let index = match lane {
            AdmissionLane::Ordinary => self.ordinary.free_slot(),
            AdmissionLane::HighSeverity => self.high.free_slot(),
        }
        .ok_or(DropReason::Full)?;
        let (offset, slot_bytes) = match lane {
            AdmissionLane::Ordinary => (self.ordinary.offset(index), self.ordinary.slot_bytes),
            AdmissionLane::HighSeverity => (self.high.offset(index), self.high.slot_bytes),
        };

        let mut writer = FixedWriter::new(&mut self.bytes[offset..offset + slot_bytes]);
        if serde_json::to_writer(&mut writer, value).is_err() {
            return Err(DropReason::Oversize);
        }
        let len = writer.len();
        let slot = match lane {
            AdmissionLane::Ordinary => &mut self.ordinary.slots[index],
            AdmissionLane::HighSeverity => &mut self.high.slots[index],
        };
        slot.len = len;
        slot.occupied = true;
        self.queue.push_back(SlotToken { lane, index });
        Ok(len)
    }

    /// Make the slot occupancy agree with the queue and return the bytes each
    /// lane actually holds.
    ///
    /// The queue is the authority: a slot holds a signal exactly while a token
    /// naming it is waiting to be drained. A slot marked occupied that no token
    /// names would never be handed out again, which is capacity lost for the
    /// rest of the run.
    fn reconcile_queued_slots(&mut self) -> (u64, u64) {
        for slot in self
            .ordinary
            .slots
            .iter_mut()
            .chain(self.high.slots.iter_mut())
        {
            slot.occupied = false;
        }
        let mut ordinary = 0_u64;
        let mut high = 0_u64;
        // By index rather than by iterator: the queue and the slots it names
        // are both owned here, and the slot flags are written while walking it.
        for position in 0..self.queue.len() {
            let token = self.queue[position];
            let lane = match token.lane {
                AdmissionLane::Ordinary => &mut self.ordinary,
                AdmissionLane::HighSeverity => &mut self.high,
            };
            let slot = &mut lane.slots[token.index];
            slot.occupied = true;
            let len = u64::try_from(slot.len).unwrap_or(u64::MAX);
            match token.lane {
                AdmissionLane::Ordinary => ordinary = ordinary.saturating_add(len),
                AdmissionLane::HighSeverity => high = high.saturating_add(len),
            }
        }
        (ordinary, high)
    }

    fn slot_location(&self, token: SlotToken) -> (usize, usize) {
        let lane = match token.lane {
            AdmissionLane::Ordinary => &self.ordinary,
            AdmissionLane::HighSeverity => &self.high,
        };
        (lane.offset(token.index), lane.slots[token.index].len)
    }

    fn release(&mut self, token: SlotToken) {
        let slot = match token.lane {
            AdmissionLane::Ordinary => &mut self.ordinary.slots[token.index],
            AdmissionLane::HighSeverity => &mut self.high.slots[token.index],
        };
        slot.len = 0;
        slot.occupied = false;
    }
}

struct FixedWriter<'a> {
    bytes: &'a mut [u8],
    len: usize,
}

impl<'a> FixedWriter<'a> {
    fn new(bytes: &'a mut [u8]) -> Self {
        Self { bytes, len: 0 }
    }

    const fn len(&self) -> usize {
        self.len
    }
}

impl Write for FixedWriter<'_> {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let end = self
            .len
            .checked_add(input.len())
            .filter(|end| *end <= self.bytes.len())
            .ok_or_else(|| io::Error::new(io::ErrorKind::WriteZero, "telemetry slot is full"))?;
        self.bytes[self.len..end].copy_from_slice(input);
        self.len = end;
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

struct RateLimiter {
    tokens: u64,
    capacity: u64,
    per_second: u64,
    last_refill: Instant,
}

impl RateLimiter {
    fn new(per_second: u32, burst: u32) -> Self {
        Self {
            tokens: u64::from(burst),
            capacity: u64::from(burst),
            per_second: u64::from(per_second),
            last_refill: Instant::now(),
        }
    }

    fn allow(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill);
        let refill = elapsed
            .as_nanos()
            .saturating_mul(u128::from(self.per_second))
            / 1_000_000_000;
        if refill > 0 {
            let whole = u64::try_from(refill).unwrap_or(u64::MAX);
            self.tokens = self.tokens.saturating_add(whole).min(self.capacity);
            // Advanced by the time those whole tokens cost, not to now. Moving
            // it to now threw away whatever fraction of the next token had
            // already accrued, so a caller arriving a little more often than
            // one token's worth of time lost most of a token every call and
            // the sustained rate settled below the configured one.
            let consumed = u128::from(whole)
                .saturating_mul(1_000_000_000)
                .checked_div(u128::from(self.per_second))
                .unwrap_or(0);
            self.last_refill = u64::try_from(consumed)
                .ok()
                .and_then(|nanos| {
                    self.last_refill
                        .checked_add(std::time::Duration::from_nanos(nanos))
                })
                .unwrap_or(now);
        }
        if self.tokens == 0 {
            return false;
        }
        self.tokens -= 1;
        true
    }

    /// Return a token taken for a signal the arena then refused for free.
    ///
    /// The budget bounds two things at once: how many signals reach a
    /// collector, and how much work is spent deciding. A refusal that cost
    /// nothing bounds neither, so charging for it let a burst of drops
    /// exhaust the bucket and silence the error an operator had configured
    /// observability to see. A refusal reached by serializing the signal is
    /// the work the budget exists to bound and stays spent -- see the call
    /// site, which refunds `Full` and not `Oversize`.
    fn refund(&mut self) {
        self.tokens = self.tokens.saturating_add(1).min(self.capacity);
    }
}

struct MetricCounters {
    values: [AtomicU64; MetricKey::COUNT],
}

impl Default for MetricCounters {
    fn default() -> Self {
        Self {
            values: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl MetricCounters {
    fn add(&self, key: MetricKey, delta: u64) {
        let counter = &self.values[key.index()];
        let mut current = counter.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_add(delta);
            match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            {
                Ok(_) => break,
                Err(observed) => current = observed,
            }
        }
    }

    fn drain(&self) -> Vec<MetricPoint> {
        let mut points = Vec::with_capacity(MetricKey::COUNT);
        for key in MetricKey::ALL {
            let value = self.values[key.index()].swap(0, Ordering::AcqRel);
            if value != 0 {
                points.push(MetricPoint { key, value });
            }
        }
        points
    }
}

#[derive(Default)]
struct ProducerCounters {
    accepted: AtomicU64,
    denied_fields: AtomicU64,
    truncated_fields: AtomicU64,
    attribute_limit_drops: AtomicU64,
    sampled: LaneCounter,
    rate_limited: AtomicU64,
    contended: AtomicU64,
    full: LaneCounter,
    oversize: AtomicU64,
    invalid: AtomicU64,
    undecodable: AtomicU64,
    missing_fields: AtomicU64,
    arena_recoveries: AtomicU64,
}

/// One drop counter kept per disjoint lane.
///
/// Sampling and a full arena are the two refusals that can discard an `error`
/// while the ordinary lane is the thing under pressure. A single total cannot
/// tell those apart, so the lane split is what makes the documented guarantee —
/// that ordinary volume does not thin out high-severity signals — checkable
/// from a run's own accounting rather than only from the code.
#[derive(Default)]
struct LaneCounter {
    ordinary: AtomicU64,
    high: AtomicU64,
}

impl LaneCounter {
    fn increment(&self, lane: AdmissionLane) {
        self.lane(lane).fetch_add(1, Ordering::Relaxed);
    }

    fn lane(&self, lane: AdmissionLane) -> &AtomicU64 {
        match lane {
            AdmissionLane::Ordinary => &self.ordinary,
            AdmissionLane::HighSeverity => &self.high,
        }
    }

    fn ordinary(&self) -> u64 {
        self.ordinary.load(Ordering::Relaxed)
    }

    fn high(&self) -> u64 {
        self.high.load(Ordering::Relaxed)
    }

    fn total(&self) -> u64 {
        self.ordinary().saturating_add(self.high())
    }
}

#[derive(Default)]
struct RetainedAccounting {
    total: AtomicU64,
    ordinary: AtomicU64,
    high: AtomicU64,
    peak: AtomicU64,
}

impl RetainedAccounting {
    fn add(&self, lane: AdmissionLane, bytes: u64) {
        let total = self.total.fetch_add(bytes, Ordering::AcqRel) + bytes;
        match lane {
            AdmissionLane::Ordinary => {
                self.ordinary.fetch_add(bytes, Ordering::AcqRel);
            }
            AdmissionLane::HighSeverity => {
                self.high.fetch_add(bytes, Ordering::AcqRel);
            }
        }
        self.peak.fetch_max(total, Ordering::AcqRel);
    }

    /// Replace the live accounting with a figure re-derived from the arena.
    ///
    /// The peak is left alone: it is the high-water mark of the whole run, and
    /// a run that really did retain that many bytes still did.
    fn reset(&self, ordinary: u64, high: u64) {
        self.ordinary.store(ordinary, Ordering::Release);
        self.high.store(high, Ordering::Release);
        self.total
            .store(ordinary.saturating_add(high), Ordering::Release);
    }

    fn subtract(&self, lane: AdmissionLane, bytes: u64) {
        self.total.fetch_sub(bytes, Ordering::AcqRel);
        match lane {
            AdmissionLane::Ordinary => {
                self.ordinary.fetch_sub(bytes, Ordering::AcqRel);
            }
            AdmissionLane::HighSeverity => {
                self.high.fetch_sub(bytes, Ordering::AcqRel);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use clinker_plan::config::{ClinkerToml, ResolvedObservabilityPolicy};
    use clinker_record::Value;

    use std::sync::Arc;

    use super::{
        AdmissionLane, AdmissionOutcome, DeadLetterSignal, DrainOutcome, DropReason, LogEvent,
        MAX_IDENTITY_BYTES, MetricKey, OperatorKind, OperatorSignal, ParkedOperatorSignals,
        RunCorrelation, Severity, SignalField, SinkSignal, SpanFact, SpanName, SpanStatus,
        TRUNCATION_MARKER, TelemetryArena, TelemetryProducer, TelemetryReceiver, bounded_utf8,
    };

    #[test]
    fn lifecycle_metric_keys_have_one_stable_index_each() {
        let expected = [
            MetricKey::TransformStarted,
            MetricKey::TransformCompleted,
            MetricKey::TransformRecords,
            MetricKey::TransformErrors,
            MetricKey::CredentialResolveStarted,
            MetricKey::CredentialResolveCompleted,
            MetricKey::CredentialResolveFailed,
            MetricKey::CredentialResolveInterrupted,
            MetricKey::ResourceOpenStarted,
            MetricKey::ResourceOpenCompleted,
            MetricKey::ResourceOpenFailed,
            MetricKey::ResourceOpenInterrupted,
            MetricKey::CredentialRenewStarted,
            MetricKey::CredentialRenewCompleted,
            MetricKey::CredentialRenewFailed,
            MetricKey::CredentialRenewInterrupted,
            MetricKey::CredentialRevokeStarted,
            MetricKey::CredentialRevokeCompleted,
            MetricKey::CredentialRevokeFailed,
            MetricKey::CredentialRevokeInterrupted,
            MetricKey::SourceStarted,
            MetricKey::SourceCompleted,
            MetricKey::SourceFailed,
            MetricKey::SourceInterrupted,
            MetricKey::GuessStarted,
            MetricKey::GuessCompleted,
            MetricKey::GuessUnresolved,
            MetricKey::GuessFailed,
            MetricKey::GuessInterrupted,
            MetricKey::SinkStarted,
            MetricKey::SinkCompleted,
            MetricKey::SinkFailed,
            MetricKey::SinkInterrupted,
            MetricKey::SinkRecords,
            MetricKey::SinkErrors,
            MetricKey::SinkBytes,
            MetricKey::WriterAdmissionStarted,
            MetricKey::WriterAdmissionCompleted,
            MetricKey::WriterAdmissionFailed,
            MetricKey::WriterAdmissionInterrupted,
            MetricKey::WriterStageStarted,
            MetricKey::WriterStageCompleted,
            MetricKey::WriterStageFailed,
            MetricKey::WriterStageInterrupted,
            MetricKey::WriterStageDropped,
            MetricKey::WriterSpillStarted,
            MetricKey::WriterSpillCompleted,
            MetricKey::WriterSpillFailed,
            MetricKey::WriterSpillInterrupted,
            MetricKey::WriterSpillBytes,
            MetricKey::WriterCleanupStarted,
            MetricKey::WriterCleanupCompleted,
            MetricKey::WriterCleanupFailed,
            MetricKey::WriterCleanupInterrupted,
            MetricKey::SinkTruncations,
            MetricKey::DeadLetterStarted,
            MetricKey::DeadLetterCompleted,
            MetricKey::DeadLetterFailed,
            MetricKey::DeadLetterInterrupted,
            MetricKey::DeadLetterRecords,
            MetricKey::DeadLetterBytes,
            MetricKey::CorrelationGroupOverflows,
            MetricKey::AggregateStarted,
            MetricKey::AggregateCompleted,
            MetricKey::AggregateFailed,
            MetricKey::AggregateInterrupted,
            MetricKey::AggregateRecords,
            MetricKey::CombineStarted,
            MetricKey::CombineCompleted,
            MetricKey::CombineFailed,
            MetricKey::CombineInterrupted,
            MetricKey::CombineRecords,
            MetricKey::ReshapeStarted,
            MetricKey::ReshapeCompleted,
            MetricKey::ReshapeFailed,
            MetricKey::ReshapeInterrupted,
            MetricKey::ReshapeRecords,
            MetricKey::CullStarted,
            MetricKey::CullCompleted,
            MetricKey::CullFailed,
            MetricKey::CullInterrupted,
            MetricKey::CullRecords,
            MetricKey::SortStarted,
            MetricKey::SortCompleted,
            MetricKey::SortFailed,
            MetricKey::SortInterrupted,
            MetricKey::SortRecords,
            MetricKey::RouteStarted,
            MetricKey::RouteCompleted,
            MetricKey::RouteFailed,
            MetricKey::RouteInterrupted,
            MetricKey::RouteRecords,
            MetricKey::MergeStarted,
            MetricKey::MergeCompleted,
            MetricKey::MergeFailed,
            MetricKey::MergeInterrupted,
            MetricKey::MergeRecords,
            MetricKey::EnvelopeStarted,
            MetricKey::EnvelopeCompleted,
            MetricKey::EnvelopeFailed,
            MetricKey::EnvelopeInterrupted,
            MetricKey::EnvelopeRecords,
        ];

        assert_eq!(MetricKey::COUNT, expected.len());
        assert_eq!(MetricKey::ALL, expected);
        for (index, key) in MetricKey::ALL.into_iter().enumerate() {
            assert_eq!(key.index(), index, "{key:?} has a mismatched index");
            assert_eq!(
                MetricKey::ALL
                    .iter()
                    .filter(|candidate| **candidate == key)
                    .count(),
                1,
                "{key:?} appears more than once"
            );
        }
    }

    #[test]
    fn operator_signal_closes_each_terminal_outcome_with_one_span() {
        for kind in OperatorKind::ALL {
            let (producer, receiver) = arena("256B");
            OperatorSignal::new(producer.clone(), kind, "op_ok").complete(7);
            drop(producer);
            let batch = receiver
                .try_recv_batch()
                .expect("expected batch for complete");
            assert_eq!(batch.metric(kind.started_key()), 1);
            assert_eq!(batch.metric(kind.completed_key()), 1);
            assert_eq!(batch.metric(kind.failed_key()), 0);
            assert_eq!(batch.metric(kind.interrupted_key()), 0);
            assert_eq!(batch.metric(kind.records_key()), 7);
            assert_eq!(batch.traces().len(), 1);
            assert_eq!(batch.traces()[0].name, kind.span_name());
            assert_eq!(batch.traces()[0].status, SpanStatus::Ok);
            assert_eq!(batch.traces()[0].logical_node.as_str(), "op_ok");

            let (producer, receiver) = arena("256B");
            OperatorSignal::new(producer.clone(), kind, "op_fail").fail();
            drop(producer);
            let batch = receiver.try_recv_batch().expect("expected batch for fail");
            assert_eq!(batch.metric(kind.started_key()), 1);
            assert_eq!(batch.metric(kind.completed_key()), 0);
            assert_eq!(batch.metric(kind.failed_key()), 1);
            assert_eq!(batch.metric(kind.interrupted_key()), 0);
            assert_eq!(batch.traces().len(), 1);
            assert_eq!(batch.traces()[0].status, SpanStatus::Error);

            let (producer, receiver) = arena("256B");
            OperatorSignal::new(producer.clone(), kind, "op_int").interrupt();
            drop(producer);
            let batch = receiver
                .try_recv_batch()
                .expect("expected batch for interrupt");
            assert_eq!(batch.metric(kind.started_key()), 1);
            assert_eq!(batch.metric(kind.completed_key()), 0);
            assert_eq!(batch.metric(kind.failed_key()), 0);
            assert_eq!(batch.metric(kind.interrupted_key()), 1);
            assert_eq!(batch.traces().len(), 1);
            assert_eq!(batch.traces()[0].status, SpanStatus::Unset);

            let (producer, receiver) = arena("256B");
            drop(OperatorSignal::new(producer.clone(), kind, "op_drop"));
            drop(producer);
            let batch = receiver.try_recv_batch().expect("expected batch for drop");
            assert_eq!(batch.metric(kind.started_key()), 1);
            assert_eq!(batch.metric(kind.completed_key()), 0);
            assert_eq!(batch.metric(kind.failed_key()), 1);
            assert_eq!(batch.metric(kind.interrupted_key()), 0);
            assert_eq!(batch.traces().len(), 1);
            assert_eq!(batch.traces()[0].status, SpanStatus::Error);
        }
    }

    #[test]
    fn parked_operator_signals_converge_to_one_span_and_last_pass_records() {
        let (producer, receiver) = arena("256B");
        let mut parked = ParkedOperatorSignals::new(Some(producer.clone()));

        // Pass 1 emits Started once and parks records=5.
        let carry = parked.take(OperatorKind::Sort, "s");
        let sig = OperatorSignal::deferred(producer.clone(), OperatorKind::Sort, "s", carry);
        parked.park(sig.into_carry(5));

        // Pass 2 reuses carry without re-recording Started and replaces records=3.
        let carry = parked.take(OperatorKind::Sort, "s");
        let sig = OperatorSignal::deferred(producer.clone(), OperatorKind::Sort, "s", carry);
        parked.park(sig.into_carry(3));

        parked.close_converged();
        drop(parked);
        drop(producer);

        let batch = receiver.try_recv_batch().expect("expected converged batch");
        assert_eq!(batch.metric(MetricKey::SortStarted), 1);
        assert_eq!(batch.metric(MetricKey::SortCompleted), 1);
        assert_eq!(batch.metric(MetricKey::SortFailed), 0);
        assert_eq!(batch.metric(MetricKey::SortInterrupted), 0);
        assert_eq!(batch.metric(MetricKey::SortRecords), 3);
        assert_eq!(batch.traces().len(), 1);
        assert_eq!(batch.traces()[0].name, SpanName::Sort);
        assert_eq!(batch.traces()[0].status, SpanStatus::Ok);
        assert_eq!(batch.traces()[0].logical_node.as_str(), "s");
    }

    #[test]
    fn parked_operator_signals_drop_emits_failed_error_span() {
        let (producer, receiver) = arena("256B");
        let mut parked = ParkedOperatorSignals::new(Some(producer.clone()));
        let sig = OperatorSignal::deferred(producer.clone(), OperatorKind::Route, "r", None);
        parked.park(sig.into_carry(4));
        drop(parked);
        drop(producer);

        let batch = receiver.try_recv_batch().expect("expected failed batch");
        assert_eq!(batch.metric(MetricKey::RouteStarted), 1);
        assert_eq!(batch.metric(MetricKey::RouteCompleted), 0);
        assert_eq!(batch.metric(MetricKey::RouteFailed), 1);
        assert_eq!(batch.metric(MetricKey::RouteInterrupted), 0);
        assert_eq!(batch.metric(MetricKey::RouteRecords), 4);
        assert_eq!(batch.traces().len(), 1);
        assert_eq!(batch.traces()[0].name, SpanName::Route);
        assert_eq!(batch.traces()[0].status, SpanStatus::Error);
    }

    #[test]
    fn parked_operator_signals_close_interrupted_and_close_failed() {
        let (producer, receiver) = arena("256B");
        let mut parked = ParkedOperatorSignals::new(Some(producer.clone()));
        let sig = OperatorSignal::deferred(producer.clone(), OperatorKind::Merge, "m", None);
        parked.park(sig.into_carry(2));
        parked.close_interrupted();
        drop(parked);
        drop(producer);

        let batch = receiver
            .try_recv_batch()
            .expect("expected interrupted batch");
        assert_eq!(batch.metric(MetricKey::MergeStarted), 1);
        assert_eq!(batch.metric(MetricKey::MergeCompleted), 0);
        assert_eq!(batch.metric(MetricKey::MergeFailed), 0);
        assert_eq!(batch.metric(MetricKey::MergeInterrupted), 1);
        assert_eq!(batch.metric(MetricKey::MergeRecords), 2);
        assert_eq!(batch.traces().len(), 1);
        assert_eq!(batch.traces()[0].name, SpanName::Merge);
        assert_eq!(batch.traces()[0].status, SpanStatus::Unset);

        let (producer, receiver) = arena("256B");
        let mut parked = ParkedOperatorSignals::new(Some(producer.clone()));
        let sig = OperatorSignal::deferred(producer.clone(), OperatorKind::Reshape, "sh", None);
        parked.park(sig.into_carry(6));
        parked.close_failed();
        drop(parked);
        drop(producer);

        let batch = receiver.try_recv_batch().expect("expected failed batch");
        assert_eq!(batch.metric(MetricKey::ReshapeStarted), 1);
        assert_eq!(batch.metric(MetricKey::ReshapeCompleted), 0);
        assert_eq!(batch.metric(MetricKey::ReshapeFailed), 1);
        assert_eq!(batch.metric(MetricKey::ReshapeInterrupted), 0);
        assert_eq!(batch.metric(MetricKey::ReshapeRecords), 6);
        assert_eq!(batch.traces().len(), 1);
        assert_eq!(batch.traces()[0].name, SpanName::Reshape);
        assert_eq!(batch.traces()[0].status, SpanStatus::Error);
    }

    #[test]
    fn parked_operator_signals_update_records_and_close_failed_one() {
        let (producer, receiver) = arena("512B");
        let mut parked = ParkedOperatorSignals::new(Some(producer.clone()));

        let ok_sig =
            OperatorSignal::deferred(producer.clone(), OperatorKind::Aggregate, "agg_ok", None);
        parked.park(ok_sig.into_carry(9));
        parked.update_records(OperatorKind::Aggregate, "agg_ok", 3);

        let zero_sig =
            OperatorSignal::deferred(producer.clone(), OperatorKind::Aggregate, "agg_zero", None);
        parked.park(zero_sig.into_carry(5));
        parked.update_records(OperatorKind::Aggregate, "agg_zero", 0);

        let bad_sig =
            OperatorSignal::deferred(producer.clone(), OperatorKind::Aggregate, "agg_bad", None);
        parked.park(bad_sig.into_carry(4));
        parked.close_failed_one(OperatorKind::Aggregate, "agg_bad");
        // Calling again for a missing entry is a no-op.
        parked.close_failed_one(OperatorKind::Aggregate, "agg_bad");

        parked.close_converged();
        drop(parked);
        drop(producer);

        let batch = receiver.try_recv_batch().expect("expected batch");
        assert_eq!(batch.metric(MetricKey::AggregateStarted), 3);
        assert_eq!(batch.metric(MetricKey::AggregateCompleted), 2);
        assert_eq!(batch.metric(MetricKey::AggregateFailed), 1);
        assert_eq!(batch.metric(MetricKey::AggregateInterrupted), 0);
        assert_eq!(batch.metric(MetricKey::AggregateRecords), 7);
        assert_eq!(batch.traces().len(), 3);
        let status_for = |node: &str| {
            batch
                .traces()
                .iter()
                .find(|s| s.logical_node.as_str() == node)
                .map(|s| s.status)
        };
        assert_eq!(status_for("agg_ok"), Some(SpanStatus::Ok));
        assert_eq!(status_for("agg_zero"), Some(SpanStatus::Ok));
        assert_eq!(status_for("agg_bad"), Some(SpanStatus::Error));
    }

    #[test]
    fn dead_letter_lifecycle_closes_each_terminal_outcome_with_one_span() {
        let cases = [
            (MetricKey::DeadLetterCompleted, SpanStatus::Ok),
            (MetricKey::DeadLetterFailed, SpanStatus::Error),
            (MetricKey::DeadLetterInterrupted, SpanStatus::Unset),
        ];
        for (terminal, expected_status) in cases {
            let (producer, receiver) = arena("256B");
            let mut signal = DeadLetterSignal::new(producer, 2);
            signal.record_records(3);
            signal.record_bytes(41);
            match terminal {
                MetricKey::DeadLetterCompleted => signal.complete(),
                MetricKey::DeadLetterFailed => signal.fail(),
                MetricKey::DeadLetterInterrupted => signal.interrupt(),
                _ => unreachable!("test covers only dead-letter terminal outcomes"),
            }

            let batch = receiver
                .try_recv_batch()
                .expect("an isolated dead-letter lifecycle is admitted");
            assert_eq!(batch.metric(MetricKey::DeadLetterStarted), 1);
            assert_eq!(batch.metric(terminal), 1);
            assert_eq!(
                batch.metric(MetricKey::DeadLetterCompleted)
                    + batch.metric(MetricKey::DeadLetterFailed)
                    + batch.metric(MetricKey::DeadLetterInterrupted),
                1
            );
            assert_eq!(batch.metric(MetricKey::DeadLetterRecords), 3);
            assert_eq!(batch.metric(MetricKey::DeadLetterBytes), 41);
            assert_eq!(batch.traces().len(), 1);
            assert_eq!(batch.traces()[0].name, SpanName::DeadLetter);
            assert_eq!(batch.traces()[0].status, expected_status);
            assert_eq!(
                batch.traces()[0].logical_node.as_str(),
                "dead_letter[2]",
                "a fixed label and the bucket index, never a path"
            );
        }
    }

    #[test]
    fn dropped_dead_letter_unit_reports_failure() {
        let (producer, receiver) = arena("256B");
        drop(DeadLetterSignal::new(producer, 0));
        let batch = receiver
            .try_recv_batch()
            .expect("an abandoned dead-letter unit is admitted");
        assert_eq!(batch.metric(MetricKey::DeadLetterFailed), 1);
        assert_eq!(batch.traces().len(), 1);
        assert_eq!(batch.traces()[0].status, SpanStatus::Error);
    }

    #[test]
    fn sink_lifecycle_closes_each_terminal_outcome_with_one_span() {
        let cases = [
            (MetricKey::SinkCompleted, SpanStatus::Ok),
            (MetricKey::SinkFailed, SpanStatus::Error),
            (MetricKey::SinkInterrupted, SpanStatus::Unset),
        ];

        for (terminal, expected_status) in cases {
            let (producer, receiver) = arena("256B");
            let mut signal = SinkSignal::new(producer, "sink".to_string());
            signal.record_records(2);
            signal.record_bytes(17);
            signal.record_truncations(3);
            match terminal {
                MetricKey::SinkCompleted => signal.complete(),
                MetricKey::SinkFailed => signal.fail(),
                MetricKey::SinkInterrupted => signal.interrupt(),
                _ => unreachable!("test covers only Sink terminal outcomes"),
            }

            let batch = receiver
                .try_recv_batch()
                .expect("an isolated Sink lifecycle is admitted");
            assert_eq!(batch.metric(MetricKey::SinkStarted), 1);
            assert_eq!(batch.metric(terminal), 1);
            assert_eq!(
                batch.metric(MetricKey::SinkCompleted)
                    + batch.metric(MetricKey::SinkFailed)
                    + batch.metric(MetricKey::SinkInterrupted),
                1
            );
            assert_eq!(batch.metric(MetricKey::SinkRecords), 2);
            assert_eq!(batch.metric(MetricKey::SinkBytes), 17);
            assert_eq!(
                batch.metric(MetricKey::SinkTruncations),
                3,
                "truncations are reported on every terminal outcome"
            );
            assert_eq!(batch.traces().len(), 1);
            assert_eq!(batch.traces()[0].name, SpanName::Sink);
            assert_eq!(batch.traces()[0].status, expected_status);
        }
    }

    /// A policy whose only variable is the attribute cap under test. Declares
    /// one `allow` field and one `replace` field so both rendering paths are
    /// reachable from the same event.
    fn policy(max_attribute_bytes: &str, replacement: &str) -> ResolvedObservabilityPolicy {
        policy_sampling(max_attribute_bytes, replacement, 1)
    }

    /// The same policy with a sampling factor, for the tests that exercise the
    /// admission sequence rather than attribute rendering.
    fn policy_sampling(
        max_attribute_bytes: &str,
        replacement: &str,
        sample_every: u32,
    ) -> ResolvedObservabilityPolicy {
        let text = format!(
            r#"
[observability]
arena_bytes = "768KB"
ordinary_lane_bytes = "512KB"
high_severity_lane_bytes = "256KB"
max_batch_bytes = "8KB"
max_attributes_per_event = 8
max_attribute_bytes = "{max_attribute_bytes}"
drop_policy = "drop_newest"
sample_every = {sample_every}
rate_limit_per_second = 100000
rate_limit_burst = 100000
flush_timeout_ms = 1000

[observability.otlp]
endpoint = "https://collector.invalid"
connect_timeout_ms = 100
request_timeout_ms = 200
retry_max_attempts = 1
retry_total_timeout_ms = 500
max_response_bytes = "1KB"

[observability.otlp.auth]
mode = "none"

[observability.lineage]
queue_bytes = "1KB"
max_event_bytes = "512B"
drop_policy = "drop_newest"
flush_timeout_ms = 500
identity_mode = "local_diagnostic_paths"

[[observability.field_policy]]
event = "transform.seen"
field = "amount"
action = "allow"

[[observability.field_policy]]
event = "transform.seen"
field = "region"
action = "replace"
replacement = "{replacement}"
"#
        );
        ClinkerToml::parse(&text)
            .expect("telemetry policy parses")
            .resolve_observability(None)
            .expect("telemetry policy resolves")
    }

    fn arena(max_attribute_bytes: &str) -> (TelemetryProducer, TelemetryReceiver) {
        TelemetryArena::reserve(&policy(max_attribute_bytes, "[region]")).expect("arena reserves")
    }

    fn correlation() -> RunCorrelation<&'static str> {
        RunCorrelation {
            execution_id: "execution-1",
            batch_id: "batch-1",
            pipeline_name: "pipeline-1",
        }
    }

    fn span(logical_node: &str) -> SpanFact<'_> {
        SpanFact {
            name: SpanName::Transform,
            status: SpanStatus::Ok,
            logical_node,
            started_at_unix_nanos: 10,
            ended_at_unix_nanos: 20,
        }
    }

    /// Admit one span and return the logical node name that reached the
    /// receiver, or `None` when the span never arrived.
    fn exported_node_name(logical_node: &str) -> Option<String> {
        let (producer, receiver) = arena("256B");
        let outcome = producer.emit_span(span(logical_node));
        assert!(
            outcome.is_accepted(),
            "span for {logical_node:?} was not admitted: {outcome:?}"
        );
        let batch = receiver.try_recv_batch()?;
        batch
            .traces()
            .iter()
            .map(|trace| trace.logical_node.clone())
            .next()
    }

    /// Admit one log carrying `value` under `field` and return the attribute
    /// the receiver saw.
    fn exported_attribute(
        max_attribute_bytes: &str,
        field: &str,
        value: SignalField<'_>,
    ) -> String {
        let (producer, receiver) = arena(max_attribute_bytes);
        let outcome = producer.emit_log(LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &[value],
        });
        assert!(outcome.is_accepted(), "log was not admitted: {outcome:?}");
        let batch = receiver
            .try_recv_batch()
            .expect("admitted log is drainable");
        batch.logs()[0]
            .fields
            .get(field)
            .unwrap_or_else(|| panic!("field {field} is missing: {:?}", batch.logs()[0]))
            .clone()
    }

    #[test]
    fn contended_logs_do_not_credit_truncation_until_admitted() {
        let (producer, receiver) = arena("8B");
        let fields = [SignalField::new("amount", "123456789")];
        let event = LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &fields,
        };

        let guard = producer.shared.lock().expect("hold the admission lock");
        assert_eq!(
            producer.emit_log(event),
            AdmissionOutcome::Dropped(DropReason::Contended)
        );
        let rejected = producer.snapshot();
        assert_eq!(rejected.contention_drops, 1);
        assert_eq!(rejected.accepted, 0);
        assert_eq!(rejected.truncated_fields, 0);
        drop(guard);

        assert!(producer.emit_log(event).is_accepted());
        let accepted = producer.snapshot();
        assert_eq!(accepted.accepted, 1);
        assert_eq!(accepted.truncated_fields, 1);
        assert_eq!(accepted.contention_drops, 1);
        let batch = receiver
            .try_recv_batch()
            .expect("accepted event is drainable");
        assert_eq!(batch.logs().len(), 1);
        assert_eq!(
            batch.logs()[0].fields.get("amount").map(String::as_str),
            Some("12345…")
        );
    }

    #[test]
    fn exhausted_rate_budget_rejects_before_truncation_is_credited() {
        let (producer, receiver) = arena("8B");
        // Freeze refill in this private test state. The production policy and
        // clock remain unchanged; no elapsed-time assumption can grant tokens.
        {
            let mut shared = producer.shared.lock().expect("configure test rate budget");
            shared.rate.per_second = 0;
            shared.rate.tokens = 1;
        }
        let fields = [SignalField::new("amount", "123456789")];
        let event = LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &fields,
        };
        assert!(producer.emit_log(event).is_accepted());
        assert_eq!(
            producer.emit_log(event),
            AdmissionOutcome::Dropped(DropReason::RateLimited)
        );
        let snapshot = producer.snapshot();
        assert_eq!(snapshot.accepted, 1);
        assert_eq!(snapshot.rate_limited_drops, 1);
        assert_eq!(snapshot.truncated_fields, 1);
        assert_eq!(snapshot.full_drops, 0);
        assert_eq!(snapshot.contention_drops, 0);
        let batch = receiver
            .try_recv_batch()
            .expect("accepted event is drainable");
        assert_eq!(batch.logs().len(), 1);
    }

    /// A steady per-record pipeline must not lose authored events to the drain.
    ///
    /// The drain used to hold the arena across the whole batch, including a
    /// `serde_json::from_slice` per slot. Producers never wait — a refused
    /// `try_lock` discards the signal as `Contended` — so with the export
    /// worker polling every two milliseconds, a `when: per_record, every: 1`
    /// directive lost an arbitrary subset of its records to a parse that had
    /// nothing to do with them, while the arena had free slots throughout.
    ///
    /// What the drain genuinely needs the arena for is copying the bytes out
    /// and freeing the slots. Staging is exactly that half, so a producer
    /// admitting between the staging and the decode is a producer admitting
    /// while the old drain would have been holding the lock.
    #[test]
    fn a_producer_admits_while_the_drain_decodes() {
        let (producer, receiver) = arena("256B");
        for _ in 0..16 {
            assert!(
                producer
                    .emit_log(LogEvent {
                        event: "transform.seen",
                        severity: Severity::Info,
                        message: "seen",
                        correlation: correlation(),
                        fields: &[SignalField::new("amount", "1")],
                    })
                    .is_accepted()
            );
        }

        let staged = receiver
            .stage_queued()
            .expect("an uncontended arena stages its queue");
        assert_eq!(staged.spans.len(), 16, "every queued signal is staged");

        // The decode has not run yet. Under the old drain this is the window
        // that swallowed a per-record directive's events.
        for amount in 0..16 {
            let outcome = producer.emit_log(LogEvent {
                event: "transform.seen",
                severity: Severity::Info,
                message: "seen",
                correlation: correlation(),
                fields: &[SignalField::new("amount", &amount.to_string())],
            });
            assert!(
                outcome.is_accepted(),
                "a record admitted while the drain decodes must not be lost: {outcome:?}"
            );
        }
        assert_eq!(
            producer.snapshot().contention_drops,
            0,
            "decoding a drained batch must not read as contention"
        );
    }

    /// A refused drain is not an empty arena.
    ///
    /// `try_recv_batch` answers `None` to both, so a final flush that reads it
    /// as "nothing left" reported `flush_complete: true` for a flush that was
    /// merely refused the lock — claiming a run fully exported on exactly the
    /// runs where signals were left behind.
    #[test]
    fn a_refused_drain_is_not_an_empty_arena() {
        let (producer, receiver) = arena("256B");
        assert!(
            matches!(receiver.drain(), DrainOutcome::Empty),
            "an arena nothing was admitted to is empty"
        );
        assert!(
            producer
                .emit_log(LogEvent {
                    event: "transform.seen",
                    severity: Severity::Info,
                    message: "seen",
                    correlation: correlation(),
                    fields: &[SignalField::new("amount", "1")],
                })
                .is_accepted()
        );

        let held = receiver.shared.lock().expect("the arena lock is available");
        assert!(
            matches!(receiver.drain(), DrainOutcome::Contended),
            "a drain that was refused the arena must say so"
        );
        drop(held);

        match receiver.drain() {
            DrainOutcome::Batch(batch) => assert_eq!(
                batch.logs().len(),
                1,
                "the signal the refused drain could not see is still there"
            ),
            other => panic!("the arena still holds the admitted log: {other:?}"),
        }
    }

    /// Configuration validates node names only for duplication, so every one of
    /// these compiles and runs. Each must reach a collector as its own span:
    /// dropping one leaves that transform's metrics and authored log events in
    /// place with the span missing, which reads as a collector fault.
    #[test]
    fn every_node_name_configuration_accepts_reaches_the_collector() {
        for name in [
            "normalize orders",
            "orders+returns",
            "stage:normalize",
            "récapitulatif",
            "订单",
            "normalize/orders",
            "(unnamed)",
        ] {
            assert_eq!(
                exported_node_name(name).as_deref(),
                Some(name),
                "a node named {name:?} must export its span verbatim"
            );
        }
    }

    /// The conventional name shape keeps working; without this the test above
    /// would pass on an exporter that mangles every name equally.
    #[test]
    fn conventional_node_name_is_unchanged() {
        assert_eq!(
            exported_node_name("normalize_orders").as_deref(),
            Some("normalize_orders")
        );
    }

    /// A name past the identity ceiling is exported marked rather than as a
    /// shorter name that would read as a different, real node.
    #[test]
    fn node_name_over_the_identity_ceiling_is_marked() {
        let name = "n".repeat(MAX_IDENTITY_BYTES + 40);
        let exported = exported_node_name(&name).expect("an over-long name still exports a span");
        assert!(
            exported.len() <= MAX_IDENTITY_BYTES,
            "the identity ceiling still binds: {} bytes",
            exported.len()
        );
        assert!(
            exported.ends_with(TRUNCATION_MARKER),
            "a shortened node name must say so: {exported:?}"
        );
        assert!(
            exported.starts_with("nnn"),
            "the retained prefix is the authored name: {exported:?}"
        );
    }

    /// The event name is a different vocabulary from the node name: it is
    /// matched by deployment field policy and `clinker-plan` enforces a dotted
    /// identifier grammar on it with a diagnostic. That gate stays.
    #[test]
    fn event_name_outside_the_authored_grammar_is_refused() {
        let (producer, _receiver) = arena("256B");
        let outcome = producer.emit_log(LogEvent {
            event: "transform seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &[],
        });
        assert_eq!(
            outcome,
            AdmissionOutcome::Dropped(DropReason::InvalidLogicalIdentity)
        );
        assert_eq!(producer.snapshot().invalid_drops, 1);
    }

    /// Admission counts a signal as accepted before the drain reads it back,
    /// so a slot that no longer parses is a loss the operator-facing totals
    /// would otherwise hide inside `accepted`.
    #[test]
    fn a_stored_signal_that_cannot_be_read_back_is_counted_as_a_drop() {
        let (producer, receiver) = arena("64B");
        let outcome = producer.emit_log(LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &[],
        });
        assert!(outcome.is_accepted(), "log was not admitted: {outcome:?}");

        {
            let mut shared = receiver.shared.lock().expect("arena lock");
            let token = *shared.queue.front().expect("one queued signal");
            let (offset, len) = shared.slot_location(token);
            shared.bytes[offset..offset + len].fill(b'~');
        }

        assert!(
            receiver.try_recv_batch().is_none(),
            "an unreadable signal must not reach a batch"
        );
        let snapshot = producer.snapshot();
        assert_eq!(snapshot.accepted, 1);
        assert_eq!(snapshot.undecodable_drops, 1);
        assert_eq!(
            snapshot.retained_bytes, 0,
            "the slot must be reclaimed like any other drained signal"
        );
    }

    /// A panic under the arena lock is permanent; contention is momentary.
    ///
    /// `Mutex::try_lock` reports `Poisoned` for the rest of the process, so
    /// treating it as `WouldBlock` ended every signal for the rest of the run
    /// the first time anything panicked under the guard — a field value's
    /// `Display`, reached from field filtering, is enough — and charged the
    /// whole loss to `contention_drops`, a reason that clears by itself. The
    /// arena is recovered instead, so nothing is charged to contention and the
    /// accounting a panic can have disturbed is re-derived rather than trusted.
    #[test]
    fn a_panic_under_the_arena_lock_neither_ends_telemetry_nor_reads_as_contention() {
        let (producer, receiver) = arena("256B");
        let before = LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &[SignalField::new("amount", "1")],
        };
        assert!(producer.emit_log(before).is_accepted());

        let poisoner = Arc::clone(&producer.shared);
        let retained = Arc::clone(&producer.retained);
        let unwound = std::thread::spawn(move || {
            let mut shared = poisoner.lock().expect("the first lock is clean");
            // The two inconsistencies an unwind between taking a slot and
            // queueing it can leave: a slot nothing will ever hand out again,
            // and retained bytes charged for a signal that never arrived.
            shared.ordinary.slots[5].occupied = true;
            shared.ordinary.slots[5].len = 4096;
            retained.add(AdmissionLane::Ordinary, 4096);
            panic!("a producer panics while holding the arena lock");
        })
        .join();
        assert!(unwound.is_err(), "the producer panicked under the lock");
        assert!(
            producer.shared.is_poisoned(),
            "which poisons the arena lock"
        );

        let after = producer.emit_log(LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &[SignalField::new("amount", "2")],
        });
        assert!(
            after.is_accepted(),
            "a later signal still reaches the arena: {after:?}"
        );
        assert!(
            !producer.shared.is_poisoned(),
            "and the lock is usable again"
        );

        let snapshot = producer.snapshot();
        assert_eq!(
            snapshot.contention_drops, 0,
            "a permanent failure must not be reported as a momentary lock collision"
        );
        assert_eq!(
            snapshot.arena_recoveries, 1,
            "and it must be visible as the distinct condition it is"
        );

        {
            let shared = producer.shared.lock().expect("uncontended");
            assert!(
                !shared.ordinary.slots[5].occupied,
                "a slot no queued signal names must go back into circulation"
            );
        }

        let batch = receiver
            .try_recv_batch()
            .expect("both admitted signals are drainable");
        assert_eq!(batch.logs().len(), 2, "neither signal was lost");
        assert_eq!(
            snapshot.retained_bytes,
            batch.serialized_bytes(),
            "the recovered accounting is the arena's true occupancy, not an estimate"
        );
        assert_eq!(
            producer.snapshot().retained_bytes,
            0,
            "and it still returns to zero once the queue drains"
        );
    }

    /// The exact sequence both admission paths are driven through.
    ///
    /// It mixes both lanes, an event name the grammar refuses, a field no rule
    /// declares, a replacement the byte cap cuts short, and one event carrying
    /// more attributes than the policy retains — so every counter the split
    /// could have disturbed actually moves.
    fn admission_sequence() -> Vec<(&'static str, Severity, Vec<SignalField<'static>>)> {
        let mut events: Vec<(&'static str, Severity, Vec<SignalField<'static>>)> = (0..12)
            .map(|index| {
                let severity = if index % 4 == 0 {
                    Severity::Error
                } else {
                    Severity::Info
                };
                (
                    "transform.seen",
                    severity,
                    vec![
                        SignalField::new("amount", "123456789"),
                        SignalField::new("secret", "classified"),
                    ],
                )
            })
            .collect();
        events.push(("transform seen", Severity::Info, Vec::new()));
        events.push((
            "transform.seen",
            Severity::Warn,
            vec![SignalField::new("region", "north")],
        ));
        events.push((
            "transform.seen",
            Severity::Info,
            vec![SignalField::new("amount", "1"); 10],
        ));
        events
    }

    /// Drive one producer through [`admission_sequence`], either as the single
    /// `emit_log` call or as the peek/commit pair a caller uses to avoid
    /// building fields for a signal sampling will refuse.
    fn drive_admission(producer: &TelemetryProducer, split: bool) {
        for (event, severity, fields) in &admission_sequence() {
            let log = LogEvent {
                event,
                severity: *severity,
                message: "seen",
                correlation: correlation(),
                fields,
            };
            if split {
                match producer.peek_log(event, *severity) {
                    Ok(ticket) => {
                        let _ = producer.commit_log(ticket, log);
                    }
                    Err(_) => continue,
                }
            } else {
                let _ = producer.emit_log(log);
            }
        }
    }

    /// Deciding sampling before the fields exist must not change what a run
    /// reports. Every admission counter is operator-facing — the machine
    /// terminal and the stderr summary name each reason and lane — so a split
    /// that moved one signal from `sampled` to `accepted`, counted it twice, or
    /// dropped it silently would misreport the run even though nothing about
    /// the exported telemetry changed.
    #[test]
    fn peeking_before_committing_leaves_every_counter_where_it_was() {
        let whole = TelemetryArena::reserve(&policy_sampling("6B", "[redacted-by-policy]", 3))
            .expect("arena reserves")
            .0;
        let split = TelemetryArena::reserve(&policy_sampling("6B", "[redacted-by-policy]", 3))
            .expect("arena reserves")
            .0;

        drive_admission(&whole, false);
        drive_admission(&split, true);

        let expected = whole.snapshot();
        assert_eq!(
            split.snapshot(),
            expected,
            "the peek/commit pair must account for a run exactly as one call did"
        );

        // Without this the equality above would pass on two producers that
        // counted nothing at all.
        assert!(expected.accepted > 0, "{expected:?}");
        assert!(expected.sampled_drops > 0, "{expected:?}");
        assert!(expected.ordinary_sampled_drops > 0, "{expected:?}");
        assert!(expected.high_sampled_drops > 0, "{expected:?}");
        assert!(expected.denied_fields > 0, "{expected:?}");
        assert!(expected.truncated_fields > 0, "{expected:?}");
        assert!(expected.attribute_limit_drops > 0, "{expected:?}");
        assert_eq!(expected.invalid_drops, 1, "{expected:?}");
    }

    /// A peek routes on severity like the admission it stands in for. Sampling
    /// counts within a lane, and the peek is now where that count happens, so
    /// six ordinary signals must leave the high-severity lane's share of its
    /// own three exactly where it was.
    #[test]
    fn a_peek_counts_in_the_lane_its_signal_would_land_in() {
        let (producer, _receiver) = TelemetryArena::reserve(&policy_sampling("64B", "[region]", 3))
            .expect("arena reserves");

        for _ in 0..6 {
            let _ = producer.peek_log("transform.seen", Severity::Info);
        }
        for _ in 0..3 {
            let _ = producer.peek_log("transform.seen", Severity::Error);
        }

        let snapshot = producer.snapshot();
        assert_eq!(
            snapshot.ordinary_sampled_drops, 4,
            "six ordinary signals at one in three keep two"
        );
        assert_eq!(
            snapshot.high_sampled_drops, 2,
            "three high-severity signals keep one regardless of ordinary volume"
        );
        assert_eq!(
            snapshot.accepted, 0,
            "a peek decides admission and retains nothing"
        );
    }

    #[test]
    fn attribute_under_the_cap_is_exported_whole_and_unmarked() {
        let exported = exported_attribute("64B", "amount", SignalField::new("amount", "123456789"));
        assert_eq!(exported, "123456789");
        assert!(!exported.contains(TRUNCATION_MARKER));
    }

    #[test]
    fn attribute_over_the_cap_is_marked_and_stays_within_the_cap() {
        let exported = exported_attribute("4B", "amount", SignalField::new("amount", "123456789"));
        assert!(
            exported.len() <= 4,
            "the byte cap still binds: {exported:?} is {} bytes",
            exported.len()
        );
        assert!(
            exported.ends_with(TRUNCATION_MARKER),
            "a shortened amount must not read as a complete one: {exported:?}"
        );
        assert_ne!(exported, "1234", "the bare prefix is a plausible amount");
    }

    /// The cap lands inside a two-byte character. The retained prefix must stop
    /// at the preceding boundary, and the marker still has to fit.
    #[test]
    fn attribute_cut_inside_a_character_keeps_valid_utf8() {
        let exported = exported_attribute("8B", "amount", SignalField::new("amount", "ααααα"));
        assert_eq!(exported, "αα…");
        assert!(exported.len() <= 8, "{} bytes", exported.len());
    }

    /// The typed record path renders incrementally and learns of the cut only
    /// from its writer, so it needs its own coverage.
    #[test]
    fn typed_record_value_over_the_cap_is_marked() {
        let value = Value::Integer(123_456_789);
        let exported =
            exported_attribute("4B", "amount", SignalField::from_record("amount", &value));
        assert_eq!(exported, "1…");
    }

    #[test]
    fn typed_record_value_under_the_cap_is_exported_whole() {
        let value = Value::Integer(12);
        let exported =
            exported_attribute("4B", "amount", SignalField::from_record("amount", &value));
        assert_eq!(exported, "12");
    }

    /// A replacement is author-supplied text and can exceed the cap like any
    /// other value.
    #[test]
    fn replacement_over_the_cap_is_marked() {
        let policy = policy("6B", "[redacted-by-policy]");
        let (producer, receiver) = TelemetryArena::reserve(&policy).expect("arena reserves");
        let outcome = producer.emit_log(LogEvent {
            event: "transform.seen",
            severity: Severity::Info,
            message: "seen",
            correlation: correlation(),
            fields: &[SignalField::new("region", "north")],
        });
        assert!(outcome.is_accepted(), "log was not admitted: {outcome:?}");
        let batch = receiver
            .try_recv_batch()
            .expect("admitted log is drainable");
        let exported = batch.logs()[0]
            .fields
            .get("region")
            .expect("replaced field is retained");
        assert_eq!(exported, "[re…");
        assert!(exported.len() <= 6, "{} bytes", exported.len());
    }

    /// `max_attribute_bytes` accepts any nonzero size, including caps narrower
    /// than the marker. Those export the marker alone: no data prefix a consumer
    /// would read as the whole value, and nothing empty either — an empty export
    /// is exactly what a field holding the empty string produces.
    #[test]
    fn cap_narrower_than_the_marker_exports_the_marker_alone() {
        for cap in 0..TRUNCATION_MARKER.len() {
            let bounded = bounded_utf8("123456789", cap);
            assert_eq!(
                bounded, TRUNCATION_MARKER,
                "cap {cap} must export the whole marker and nothing else"
            );
        }
    }

    /// The end-to-end reading of the case above, across the caps either side of
    /// the marker's own width. Every one of these is a policy a deployment can
    /// write, and at every one of them a cut value has to stay legible as cut.
    #[test]
    fn attribute_at_every_cap_around_the_marker_width_is_marked() {
        for (cap, expected) in [("1B", "…"), ("2B", "…"), ("3B", "…"), ("4B", "1…")] {
            let exported =
                exported_attribute(cap, "amount", SignalField::new("amount", "123456789"));
            assert_eq!(exported, expected, "cap {cap}");
        }
    }

    /// The typed record path renders incrementally into its own bounded writer,
    /// so it reaches the same narrow caps by a different route.
    #[test]
    fn typed_record_value_at_every_cap_around_the_marker_width_is_marked() {
        let value = Value::Integer(123_456_789);
        for (cap, expected) in [("1B", "…"), ("2B", "…"), ("3B", "…"), ("4B", "1…")] {
            let exported =
                exported_attribute(cap, "amount", SignalField::from_record("amount", &value));
            assert_eq!(exported, expected, "cap {cap}");
        }
    }

    /// The other half of the distinction: a field that genuinely holds the empty
    /// string is already under every cap, so it exports whole and unmarked.
    /// Without this the marking tests would pass on an exporter that emitted the
    /// marker for everything.
    #[test]
    fn genuinely_empty_attribute_is_exported_unmarked_at_every_narrow_cap() {
        for cap in ["1B", "2B", "3B", "4B"] {
            let exported = exported_attribute(cap, "amount", SignalField::new("amount", ""));
            assert_eq!(exported, "", "cap {cap}");
        }
    }

    #[test]
    fn value_exactly_at_the_cap_is_not_marked() {
        let bounded = bounded_utf8("1234", 4);
        assert_eq!(bounded, "1234");
    }

    #[test]
    fn closed_metric_and_span_indices_cover_each_inventory_once() {
        for (expected, key) in MetricKey::ALL.into_iter().enumerate() {
            assert_eq!(key.index(), expected, "metric index for {key:?}");
        }
        for (expected, name) in SpanName::ALL.into_iter().enumerate() {
            assert_eq!(name.index(), expected, "span index for {name:?}");
        }
    }
}
