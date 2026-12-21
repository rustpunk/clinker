//! Top-level pipeline error type.
//!
//! The structured compile-time diagnostic vocabulary (`Diagnostic`,
//! `Severity`, `LabeledSpan`, `DiagnosticPayload`) lives in
//! [`clinker_core_types`]; this module owns only [`PipelineError`], the
//! runtime error enum that aggregates every subsystem failure with the
//! `From` conversions that thread them together.

use clinker_core_types::QuoteName;
use clinker_record::owned_storage::SharedStorage;
use std::fmt;

/// Maximum UTF-8 bytes retained from a logical node name in a dispatch
/// mismatch. The dispatcher truncates before constructing the error; Display
/// applies the same bound defensively for callers that construct the public
/// enum directly.
pub const DISPATCH_MISMATCH_NODE_MAX_BYTES: usize = 128;

/// Top-level pipeline error enum with From impls for subsystem errors.
#[derive(Debug)]
pub enum PipelineError {
    Config(crate::config::ConfigError),
    Schema(crate::schema::SchemaError),
    Format(clinker_format::FormatError),
    Eval(cxl::eval::EvalError),
    /// Plan-time compile failure, carrying the diagnostics whole.
    ///
    /// Every plan-time gate produces a [`Diagnostic`](clinker_core_types::Diagnostic)
    /// with a code, a source span, and (usually) a help paragraph naming the
    /// fix. Callers that flatten those into `Compilation`'s `Vec<String>` drop
    /// all three, leaving the user with a bare sentence and no code to hand to
    /// `clinker explain --code`. Carry them intact so the renderer can put the
    /// code, the help, and the offending YAML line back on screen.
    ///
    /// `Display` folds each diagnostic to `[CODE] message` plus its help, so a
    /// consumer that only has the `Display` string still gets the code.
    ///
    /// A renderer may draw a source snippet from a diagnostic's line anchor
    /// only if it knows the anchor belongs to the document it is rendering;
    /// see [`PipelineError::plan_diagnostics_unanchored`] for why that is not
    /// always so, and how a caller that cannot tell says so.
    PlanDiagnostics {
        diagnostics: Vec<clinker_core_types::Diagnostic>,
        /// Whether these line-only spans belong to the pipeline document a
        /// CLI renderer holds.
        anchors_trusted: bool,
    },
    /// Plan-time failure raised while applying a channel/group overlay, so the
    /// offending input is an overlay file rather than the pipeline file.
    ///
    /// Distinct from [`PipelineError::PlanDiagnostics`] purely so a renderer
    /// does not attribute the fault to the pipeline it was handed: these
    /// diagnostics name their own channel and overlay path in the message, and
    /// a report headed `pipeline error in <pipeline.yaml>` sends the author to
    /// a file with nothing wrong in it. They never carry a usable line anchor
    /// either — an overlay op numbers lines in the overlay file — so a renderer
    /// draws no snippet for them.
    OverlayDiagnostics(Vec<clinker_core_types::Diagnostic>),
    Compilation {
        transform_name: String,
        messages: Vec<String>,
    },
    Io(std::io::Error),
    /// Spill-format I/O or decode failure surfaced by the execution
    /// layer's spill reader. Distinct from `Io` so the rendered
    /// diagnostic preserves postcard and JSON-schema decode context that
    /// bare `std::io::Error` would lose.
    Spill(crate::runtime_error::SpillError),
    ThreadPool(String),
    /// Multiple errors collected from parallel writer threads.
    /// DataFusion `Collection` pattern (PR #14439).
    Multiple(Vec<PipelineError>),
    /// Runtime invariant violated — Clinker bug, not a data error. ALWAYS
    /// aborts the run regardless of `ErrorStrategy::Continue`. Classifies as
    /// `runtime.invariant.unknown`; use [`Self::PlanMismatch`] when compiled
    /// plan and runtime state disagree, [`Self::DispatchMismatch`] for wrong
    /// node kinds at a dispatcher, and [`Self::PoisonedState`] for poisoned
    /// locks.
    /// Mirrors DataFusion's `internal_err!` macro and PR #9241 / #12086
    /// post-mortem on unreachable-arm panics in long-lived executors.
    Internal {
        op: &'static str,
        node: String,
        detail: String,
    },
    /// Compiled plan and runtime state disagree — Clinker bug, not a data
    /// error. ALWAYS aborts the run regardless of `ErrorStrategy::Continue`.
    /// Classifies as `runtime.invariant.plan_mismatch`.
    PlanMismatch {
        op: &'static str,
        node: String,
        detail: String,
    },
    /// Shared runtime lock or state was poisoned and is unavailable. ALWAYS
    /// aborts the run regardless of `ErrorStrategy::Continue`. Classifies as
    /// `runtime.invariant.poisoned_state`.
    PoisonedState {
        op: &'static str,
        node: String,
        detail: String,
    },
    /// A specialized runtime dispatcher received a compiled node of another
    /// closed kind. The tags are fixed literals and `node` is a bounded logical
    /// name; no record, path, credential, debug payload, or graph index is
    /// retained.
    DispatchMismatch {
        dispatcher: &'static str,
        expected_kind: &'static str,
        actual_kind: &'static str,
        node: String,
    },
    /// Finalize-time accumulator failure (an overflow, a zero total weight,
    /// a decimal mixed with a float). Wraps `AccumulatorError` with the
    /// failing node and the author's name for the failing value: the `emit`
    /// of an Aggregate, or `<section>.<field>` of an Envelope footer. Each
    /// Aggregate dispatch arm routes it by error strategy; an Envelope
    /// footer's is propagated under either strategy.
    Accumulator {
        transform: String,
        binding: String,
        source: clinker_record::accumulator::AccumulatorError,
    },
    /// Streaming aggregation detected an out-of-order group key on the
    /// USER-INPUT path (`StreamingAggregator<AddRaw>`). ALWAYS hard-aborts
    /// regardless of error strategy — the user's declared sort order was
    /// wrong. Surfaced to the user as a DLQ-styled error.
    SortOrderViolation {
        message: String,
    },
    /// Spill-merge produced an out-of-order group key. This is a
    /// **Clinker bug** because the LoserTree should never produce
    /// out-of-order keys; the only way to reach this variant is an
    /// internal invariant violation in the spill-recovery path. ALWAYS
    /// hard-aborts.
    MergeSortOrderViolation {
        message: String,
    },
    /// E314 — a record arriving at an operator carried a schema whose
    /// column list does not match the operator's compile-time input
    /// schema. Surfaces at the start of every executor arm that reads
    /// from an upstream channel (Transform, Aggregate, Combine probe/
    /// build, Output, Route, Merge, Composition). Owns the two `Arc`s
    /// so the diagnostic can be rendered lazily without lifetime
    /// gymnastics.
    SchemaMismatch {
        expected: SharedStorage<clinker_record::Schema>,
        actual: SharedStorage<clinker_record::Schema>,
        operator_name: String,
        operator_kind: &'static str,
        upstream_name: String,
    },
    /// E112 — a composition node's runtime body recursion exceeded
    /// `MAX_COMPOSITION_DEPTH`. Distinct from E107 (compile-time depth
    /// guard) so log greppers can pinpoint the runtime emission site
    /// without ambiguity. Always aborts the run.
    CompositionDepthExceeded {
        composition_name: String,
        depth: u32,
    },
    /// Internal invariant violation: `PlanNode::Composition.body`
    /// resolves to no entry in `CompileArtifacts.composition_bodies`.
    /// Should never happen post-bind. Always aborts the run.
    CompositionBodyMissing {
        composition_name: String,
    },
    /// Internal invariant violation: a body input port has no
    /// `BoundBody.port_name_to_node_idx` entry, so no body node
    /// consumes the parent's records. Should never happen post-bind.
    /// Always aborts the run.
    CompositionUnknownPort {
        composition_name: String,
        port_name: String,
    },
    /// Wraps an error that surfaced inside a composition body's
    /// recursive walk so the rendered diagnostic carries the
    /// composition's name. Lets users see `in composition "<name>"`
    /// in failure messages instead of an opaque inner error.
    ///
    /// # Two-path model for composition-involved errors
    ///
    /// This wrapper is applied **only** to errors that bubble up
    /// from a body operator whose `node` field names a body-internal
    /// identifier the user never wrote (e.g. a body-internal Transform
    /// named `stage_split`). The outer `composition_name` field
    /// supplies the user-visible call-site name so the rendered
    /// diagnostic can attribute the failure to the operator the
    /// user actually authored.
    ///
    /// Errors emitted at the **composition boundary** — when records
    /// are cloned into a body input port, or when the body's output
    /// is harvested back into the parent's `node_buffers` slot — are
    /// **not** wrapped. Their `node` field already carries the
    /// call-site composition name, so an outer wrapper would just
    /// duplicate the same identifier in two places. Consumers that
    /// want to catch every composition-involved failure must match
    /// both this variant and the bare inner-variant form.
    ///
    /// `inner` can itself be a [`PipelineError::Multiple`] or another
    /// `CompositionBodyError` (a composition used inside a body), so code
    /// looking for one kind of failure, such as an E310
    /// [`PipelineError::MemoryBudgetExceeded`], walks `inner` recursively
    /// and through `Multiple` rather than matching one level.
    ///
    /// The wrapper is purely diagnostic attribution, not a separate
    /// enforcement path: body operators share the same `MemoryArbitrator`
    /// instance as the parent pipeline and admit through the same
    /// site-level primitives.
    CompositionBodyError {
        composition_name: String,
        inner: Box<PipelineError>,
    },
    /// Diagnostic carrier for a correlation-key group that exceeded
    /// `error_handling.max_group_buffer`. The actual flow-control
    /// signal lives in the DLQ entries the `CorrelationCommit` arm
    /// emits — this variant is rendered into the `group_size_exceeded`
    /// entry's `error_message` and never propagated up the call stack.
    /// `held_entries` counts every Sink slot and parked failure the group
    /// held, not distinct source rows: at commit, or, when a relaxed-key
    /// retry merged earlier passes, the largest count of any pass that
    /// overflowed.
    CorrelationGroupOverflow {
        group_key: String,
        max_group_buffer: u64,
        held_entries: u64,
    },
    /// E310 — a request for memory did not fit `memory.limit` after the
    /// engine tried to make room. `report` is everything the diagnostic
    /// says, built from one reading of the run's memory account at the
    /// refusal: the node that asked and what for (when known), the bytes it
    /// asked for, the charged total against the limit, the largest holders
    /// and their state, what the reclaim round tried, and the smallest limit
    /// that would have granted the request. It names nodes, surfaces and byte
    /// counts only, never a record value; a group too large to hold whole is
    /// identified by the Source and row number of its first row. Always
    /// aborts the run.
    ///
    /// # Composition involvement
    ///
    /// When a composition is in play, this variant can reach the
    /// user in two shapes — see [`CompositionBodyError`] for the
    /// full two-path model. In summary: a refusal at a composition
    /// boundary (records flowing into a body input port or back out of the
    /// body) surfaces as a **bare** `MemoryBudgetExceeded` whose requester is
    /// the call-site composition name; a refusal inside the body surfaces
    /// **wrapped** in `CompositionBodyError`, its requester then a
    /// body-internal node. The limit itself is shared across the whole run —
    /// body operators charge the same memory account the parent pipeline
    /// uses.
    ///
    /// Code that matches only this variant catches the boundary shape and
    /// misses the wrapped one; code that matches only
    /// [`CompositionBodyError`] catches the wrapped shape and misses the
    /// boundary one. To catch every E310 a run can return, match this variant
    /// and also look inside [`CompositionBodyError`]'s `inner` and each member
    /// of [`PipelineError::Multiple`], recursively: a refusal on a Source,
    /// writer or worker thread converts to this variant inside either wrapper
    /// and keeps the wrapper.
    ///
    /// [`CompositionBodyError`]: PipelineError::CompositionBodyError
    MemoryBudgetExceeded {
        report: Box<crate::runtime_error::MemoryShortfallReport>,
    },
    /// E312 — the configured `memory.limit` is below the process's
    /// baseline resident memory (RSS), measured at startup before any
    /// pipeline data loads. Such a budget is unsatisfiable: the whole
    /// process — including any host memory when clinker runs embedded — sits
    /// above the ceiling with an empty pipeline, and none of that is
    /// clinker's to spill, so no amount of spilling or back-pressure can
    /// bring RSS under it. Under a producer-pausing policy the run would
    /// otherwise churn — pausing producers against a ceiling it can never get
    /// under — so rejecting at startup fails fast on the impossible budget
    /// instead. `limit` is the configured ceiling in bytes; `baseline_rss` is
    /// the measured startup RSS. Always aborts the run before any
    /// source-ingest thread spawns.
    UnsatisfiableMemoryBudget {
        limit: u64,
        baseline_rss: u64,
    },
    /// E319 — a combine with `on_miss: error` saw a driver row that
    /// matched no build row. Semantically distinct from E310 (which
    /// is a memory-budget overflow). Always aborts the run.
    CombineMissingMatch {
        combine: String,
        driver_row: u64,
    },
    /// E326 — a combine range/inequality predicate on a `decimal` axis met a
    /// range key that the numeric join axis cannot represent exactly. The axis
    /// places every decimal on a shared 10^18 fixed-point grid as an `i128`; a
    /// value whose magnitude overflows that grid (integer part beyond ~1.7e20)
    /// or whose scale exceeds 18 fractional digits (which would truncate) cannot
    /// be placed there without dropping or corrupting the comparison. Rather
    /// than silently emit an empty or wrong result, the run aborts. `combine`
    /// names the node; `value` is the offending decimal rendered for the
    /// diagnostic. Always aborts the run.
    CombineRangeKeyOutOfRange {
        combine: String,
        value: String,
    },
    /// E325 — a combine's emitted-row count would exceed the opt-in
    /// `max_output_rows` cap configured on the node. A result-size runaway guard,
    /// deliberately distinct from E310 (`MemoryBudgetExceeded`): a permissive
    /// high-fan-out join can produce a correct but explosively large result while
    /// sitting well inside its memory envelope (the output sort spills), so the
    /// cap fires on row COUNT, not bytes. Fails loud rather than truncating — a
    /// capped/partial result would silently corrupt downstream data — so it always
    /// aborts the run. `combine` names the node; `cap` is the configured ceiling.
    CombineOutputCapExceeded {
        combine: String,
        cap: u64,
    },
    /// E350 — an Envelope node with the `concat` strategy collapsed a
    /// multi-document body into one framed document, but the body carried
    /// two or more distinct non-empty envelope headers. One consolidated
    /// document can frame only one header, so emitting it would silently
    /// drop every header but one. Rather than shadow, concat rejects: the
    /// run needs a header-folding strategy (e.g. choose one, regenerate, or
    /// merge) to declare which header wins. `envelope` names the node.
    /// Always aborts the run.
    EnvelopeMultiHeaderConflict {
        envelope: String,
        header_count: usize,
    },
    /// E351 — an Envelope node with a wired `header:` port received a header
    /// record whose document grain matches no in-flight body grain (or is the
    /// synthetic / ungrounded grain a Transform stamps onto an in-pipeline-
    /// synthesized record). The node attaches a header to a body strictly by
    /// grain, so it cannot place a header that grounds to no body document —
    /// doing so would either drop the header or mis-frame an unrelated document.
    /// The fix is to carry the body's grain forward onto the header record: a
    /// grain-preserving Transform of the source's promoted header keeps it, and
    /// a replacement from a different source establishes it via a business-key
    /// join against the body. `envelope` names the node; `grain` is the
    /// offending header record's grain rendered for the diagnostic. Always
    /// aborts the run.
    EnvelopeHeaderGrainUnmatched {
        envelope: String,
        grain: String,
    },
    /// E352 — an Envelope node with a wired `header:` port received two or more
    /// header records carrying the SAME body document grain. The node attaches
    /// exactly one header per document grain, so a second header on a grain is
    /// ambiguous: keeping last-write-wins would silently drop the earlier header
    /// (data loss), and the node has no fold rule to reconcile them. The fix is
    /// to deduplicate the header stream to one record per grain upstream — an
    /// Aggregate or distinct keyed on the grain's business key, or a Transform
    /// that emits a single rewritten header per source document. `envelope`
    /// names the node; `grain` is the offending duplicated grain rendered for
    /// the diagnostic. Always aborts the run.
    EnvelopeHeaderMultipleForGrain {
        envelope: String,
        grain: String,
    },
    /// E320 — the cumulative on-disk size of the run's spill files crossed
    /// the configured `storage.spill.disk_cap_bytes` quota. Deliberately
    /// distinct from E310 (`MemoryBudgetExceeded`): a run can sit well
    /// inside its RSS envelope yet still exhaust local disk through an
    /// unbounded stream of spill files, and conflating the two reproduces
    /// the duckdb/duckdb#14142 trap where a disk-cap hit rendered as an
    /// out-of-memory message and operators wrongly concluded the engine was
    /// broken. Also distinct from E321 (`SpillDiskFull`): the cap is a
    /// configured policy ceiling the run chose to stop at, not the physical
    /// volume running out of space. `node` names the spilling operator;
    /// `cap` is the configured quota; `attempted` is the byte count of the
    /// flush that would have crossed it; `current` is the cumulative total
    /// after that flush. Always aborts the run.
    SpillCapExceeded {
        node: String,
        cap: u64,
        attempted: u64,
        current: u64,
    },
    /// E315 (pipeline-wide, `source: None`) or E316 (per-source,
    /// `source: Some(name)`) — the cumulative DLQ fraction crossed
    /// the configured `max_rate` after at least `min_records` rows
    /// from the relevant scope had been observed. ALWAYS aborts the
    /// run regardless of `ErrorStrategy::Continue`; this is a halt
    /// directive, not a per-record error.
    DlqRateExceeded {
        source: Option<std::sync::Arc<str>>,
        observed_rate: f64,
        max_rate: f64,
        observed_count: u64,
        total_count: u64,
    },
    /// E368 — the cumulative declared source-type error population is
    /// strictly above `error_handling.type_error_threshold`.
    TypeErrorThresholdExceeded {
        observed_rate: f64,
        max_rate: f64,
        observed_count: u64,
        total_count: u64,
    },
    /// A chunk-boundary shutdown poll tripped (SIGINT/SIGTERM or a
    /// programmatic shutdown request from the execution layer).
    /// The dispatch unwinds so the executor can drop senders, join worker
    /// threads, and exit gracefully (the CLI maps this to exit code 130).
    Interrupted,
}

impl PipelineError {
    /// Plan diagnostics whose line anchors must not be used to draw a source
    /// snippet.
    ///
    /// A plan-time diagnostic's span is a bare line number
    /// ([`Span::line_only`](clinker_core_types::span::Span::line_only)) with no
    /// file identity attached. Most come from the pipeline file, but a
    /// composition body's gates number lines in the *body* file and a
    /// structural overlay op numbers them in the channel/group file. A
    /// renderer holding only the pipeline text cannot tell those apart, and
    /// resolving a body-file line against the pipeline would underline
    /// unrelated YAML — or, past its end, nothing at all.
    ///
    /// So the caller decides. One that can prove every diagnostic came from
    /// the file being rendered passes them through
    /// [`PipelineError::PlanDiagnostics`] and keeps the snippet; one that
    /// cannot uses this, which tells a renderer to leave the spans unanchored.
    /// The spans themselves remain intact for structured consumers that can
    /// resolve their provenance.
    pub fn plan_diagnostics(diags: Vec<clinker_core_types::Diagnostic>) -> Self {
        Self::PlanDiagnostics {
            diagnostics: diags,
            anchors_trusted: true,
        }
    }

    pub fn plan_diagnostics_unanchored(diags: Vec<clinker_core_types::Diagnostic>) -> Self {
        Self::PlanDiagnostics {
            diagnostics: diags,
            anchors_trusted: false,
        }
    }

    /// Diagnostics raised while applying a channel/group overlay.
    ///
    /// Anchors are not rendered for the same reason
    /// [`PipelineError::plan_diagnostics_unanchored`] marks them untrusted — an
    /// overlay op numbers lines in the overlay file, not the pipeline — and the
    /// [`PipelineError::OverlayDiagnostics`] variant additionally tells the
    /// renderer not to name the pipeline file as the offending input.
    pub fn overlay_diagnostics(diags: Vec<clinker_core_types::Diagnostic>) -> Self {
        Self::OverlayDiagnostics(diags)
    }

    /// Return the stable machine classification owned by this typed failure.
    ///
    /// Other variants continue through their existing edge-specific adapters;
    /// the internal invariant variants are registered here so every edge uses
    /// one code/category/retry tuple without parsing rendered prose.
    pub fn failure_classification(&self) -> Option<clinker_core_types::FailureClassification> {
        let code = match self {
            Self::DispatchMismatch { .. } => "runtime.invariant.dispatch_mismatch",
            Self::PlanMismatch { .. }
            | Self::SchemaMismatch { .. }
            | Self::CompositionBodyMissing { .. }
            | Self::CompositionUnknownPort { .. }
            | Self::CompositionDepthExceeded { .. } => "runtime.invariant.plan_mismatch",
            Self::PoisonedState { .. } => "runtime.invariant.poisoned_state",
            Self::Internal { .. } | Self::MergeSortOrderViolation { .. } => {
                "runtime.invariant.unknown"
            }
            _ => return None,
        };
        clinker_core_types::FailureClassification::for_code(code)
    }

    /// Bound the sole authored value retained by a dispatch mismatch, and
    /// carry it as a name.
    ///
    /// The error tells an operator to report this operator's identity, so the
    /// identity has to survive the rendering. Configuration applies no grammar
    /// to a node name: `normalize  orders` and `orders{eu}` are both names a
    /// planner admits, and `redact_secret_columns` is an apt name for a node
    /// that redacts secret columns.
    ///
    /// None of it goes through the stable *message* sanitizer. That sanitizer
    /// decides what free-form prose may echo, where a quoted credential or a
    /// dumped record is a value the tool found somewhere and the reader never
    /// asked to see; it therefore whitespace-normalizes, reads a brace or a
    /// leading `/` as a leaked Debug payload or path, and rejects a plain
    /// substring `secret` or `authorization` anywhere in the text. A node name
    /// is none of those things. The operator reading this line wrote the name,
    /// in the pipeline file the line is sending them back to, so there is
    /// nothing in it to withhold from them — and withholding it defeated the
    /// message: the sentence asked for an identity it had just erased, and
    /// every name the label rule caught rendered as the same fixed marker, so
    /// two unrelated failures became one indistinguishable string.
    ///
    /// What a name still may not do is break the line that carries it. A
    /// control character would let an authored name forge a record in whatever
    /// consumes the rendered error, and a name with no printable content is no
    /// identity to report; both collapse to a fixed marker instead. Length is
    /// bounded here for the same reason it is bounded at the dispatcher.
    pub fn bounded_dispatch_node_name(node: &str) -> String {
        let mut end = node.len().min(DISPATCH_MISMATCH_NODE_MAX_BYTES);
        while !node.is_char_boundary(end) {
            end -= 1;
        }
        let bounded = &node[..end];
        if !Self::node_name_is_reportable(bounded) {
            return "<redacted-node>".to_owned();
        }
        if end == node.len() {
            bounded.to_owned()
        } else {
            // Mark the cut, so an operator reports a name they can tell is
            // partial instead of a shorter name that may exist in the plan.
            format!("{bounded}...")
        }
    }

    /// Whether a bounded node name can be rendered as written.
    ///
    /// Rendering integrity only. A control character is not part of any name
    /// and would let an authored name forge a line in whatever consumes the
    /// rendered error; a name with no printable content names nothing.
    /// Everything else a planner admitted is the operator's own identifier and
    /// is reported back to them unaltered.
    fn node_name_is_reportable(name: &str) -> bool {
        !name.trim().is_empty() && !name.chars().any(char::is_control)
    }
}

impl fmt::Display for PipelineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Config(e) => write!(f, "config error: {e}"),
            Self::Schema(e) => write!(f, "schema error: {e}"),
            Self::Format(e) => write!(f, "format error: {e}"),
            Self::Eval(e) => write!(f, "evaluation error: {e}"),
            Self::PlanDiagnostics { diagnostics, .. } | Self::OverlayDiagnostics(diagnostics) => {
                write!(
                    f,
                    "{}",
                    match self {
                        Self::OverlayDiagnostics(_) => "channel overlay failed:",
                        _ => "plan compilation failed:",
                    }
                )?;
                for d in diagnostics {
                    // Some messages already open with their own `[CODE]`
                    // prefix -- the composition-body patch pass re-emits an op
                    // failure that way. Prefixing again would print the code
                    // twice.
                    if d.message.starts_with(&format!("[{}]", d.code)) {
                        write!(f, "\n  {}", d.message)?;
                    } else {
                        write!(f, "\n  [{}] {}", d.code, d.message)?;
                    }
                    if let Some(help) = &d.help {
                        write!(f, "\n        help: {help}")?;
                    }
                }
                Ok(())
            }
            Self::Compilation {
                transform_name,
                messages,
            } => {
                write!(
                    f,
                    "CXL compilation failed for transform {transform_name}: ",
                    transform_name = transform_name.quoted_name()
                )?;
                for msg in messages {
                    write!(f, "\n  {msg}")?;
                }
                Ok(())
            }
            Self::Io(e) => write!(f, "I/O error: {e}"),
            Self::Spill(e) => write!(f, "{e}"),
            Self::ThreadPool(e) => write!(f, "thread pool error: {e}"),
            Self::Multiple(errors) => {
                write!(f, "{} errors:", errors.len())?;
                for e in errors {
                    write!(f, "\n  - {e}")?;
                }
                Ok(())
            }
            Self::Internal { op, node, detail } => {
                write!(f, "internal error in {op} '{node}': {detail}")
            }
            Self::PlanMismatch { op, node, detail } => {
                write!(f, "internal plan mismatch in {op} '{node}': {detail}")
            }
            Self::PoisonedState { op, node, detail } => {
                write!(f, "internal poisoned state in {op} '{node}': {detail}")
            }
            Self::DispatchMismatch {
                dispatcher,
                expected_kind,
                actual_kind,
                node,
            } => write!(
                f,
                "internal dispatch mismatch in {dispatcher}: expected {expected_kind}, got \
                 {actual_kind} at node {}; contact support with this operator identity",
                (Self::bounded_dispatch_node_name(node)).quoted_name(),
            ),
            Self::Accumulator {
                transform,
                binding,
                source,
            } => write!(
                f,
                "accumulator finalize failed for {transform}.{binding}: {source}"
            ),
            Self::SortOrderViolation { message } => {
                write!(f, "sort-order violation: {message}")
            }
            Self::MergeSortOrderViolation { message } => {
                write!(f, "spill-merge sort-order violation: {message}")
            }
            Self::SchemaMismatch {
                expected,
                actual,
                operator_name,
                operator_kind,
                upstream_name,
            } => {
                let exp_list = expected
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!("{c}@{i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                let act_list = actual
                    .columns()
                    .iter()
                    .enumerate()
                    .map(|(i, c)| format!("{c}@{i}"))
                    .collect::<Vec<_>>()
                    .join(", ");
                write!(
                    f,
                    "E314 Schema mismatch at operator {operator_name} (kind={operator_kind}, \
                     input from {upstream_name}): expected {} columns: [{exp_list}] \
                     record has {} columns: [{act_list}]",
                    expected.column_count(),
                    actual.column_count(),
                    operator_name = operator_name.quoted_name(),
                    upstream_name = upstream_name.quoted_name(),
                )
            }
            Self::CompositionDepthExceeded {
                composition_name,
                depth,
            } => write!(
                f,
                "E112 runtime composition recursion depth exceeded ({depth}) \
                 in composition {composition_name}",
                composition_name = composition_name.quoted_name()
            ),
            Self::CompositionBodyMissing { composition_name } => write!(
                f,
                "internal error in composition {composition_name}: \
                 body handle resolves to no entry in composition_bodies",
                composition_name = composition_name.quoted_name()
            ),
            Self::CompositionUnknownPort {
                composition_name,
                port_name,
            } => write!(
                f,
                "internal error in composition {composition_name}: \
                 input port '{port_name}' has no body-side consumer",
                composition_name = composition_name.quoted_name()
            ),
            Self::CompositionBodyError {
                composition_name,
                inner,
            } => write!(
                f,
                "in composition {composition_name}: {inner}",
                composition_name = composition_name.quoted_name()
            ),
            Self::CorrelationGroupOverflow {
                group_key,
                max_group_buffer,
                held_entries,
            } => write!(
                f,
                "correlation-key group {group_key:?} held {held_entries} entries, \
                 over max_group_buffer ({max_group_buffer}), so the whole group is \
                 dead-lettered; to commit a group this size, set \
                 error_handling.max_group_buffer: {held_entries} or higher"
            ),
            Self::MemoryBudgetExceeded { report } => report.fmt(f),
            Self::UnsatisfiableMemoryBudget {
                limit,
                baseline_rss,
            } => write!(
                f,
                "E312 memory.limit of {limit} bytes is below this process's \
                 whole-process baseline resident memory ({baseline_rss} bytes), \
                 measured before any data loads — a figure that, when clinker runs \
                 embedded in a larger host, includes the host's own memory, which \
                 clinker cannot spill. Raise memory.limit above the baseline \
                 (realistic budgets are hundreds of MiB), or partition the input \
                 across smaller invocations when a single host cannot hold the \
                 working set under a satisfiable budget. Setting \
                 memory.backpressure: spill only opts out of this producer-pausing \
                 startup check; it does not let an undersized budget hold a \
                 working set that does not fit. \
                 See: clinker explain --code E312"
            ),
            Self::CombineMissingMatch {
                combine,
                driver_row,
            } => write!(
                f,
                "E319 combine {combine}: on_miss: error — no matching build row \
                 for driver row {driver_row}",
                combine = combine.quoted_name()
            ),
            Self::CombineRangeKeyOutOfRange { combine, value } => write!(
                f,
                "E326 combine {combine}: range key {value} is outside the exact \
                 fixed-point range the decimal inequality-join axis supports — its \
                 magnitude exceeds ~1.7e20 or it carries more than 18 fractional \
                 digits, so it cannot be placed on the join's fixed-point grid \
                 without corrupting the comparison. The run stops rather than \
                 dropping the row or emitting a wrong match. Rescale or narrow the \
                 compared values. See: clinker explain --code E326",
                combine = combine.quoted_name()
            ),
            Self::CombineOutputCapExceeded { combine, cap } => write!(
                f,
                "E325 combine {combine}: output exceeded max_output_rows of {cap} \
                 rows. This is a result-size runaway guard, not an out-of-memory \
                 condition: the combine would emit more than the configured cap, so \
                 the run stops rather than truncating to a partial result. Raise \
                 max_output_rows if the large result is expected, or tighten the \
                 combine predicate.",
                combine = combine.quoted_name()
            ),
            Self::EnvelopeMultiHeaderConflict {
                envelope,
                header_count,
            } => write!(
                f,
                "E350 envelope {envelope}: concat collapses the body into one \
                 framed document, but the body carried {header_count} distinct \
                 non-empty envelope headers — one document can frame only one \
                 header, so concat will not silently drop the rest. Make the \
                 headers identical upstream, or add a header-folding strategy \
                 that declares which header the consolidated document keeps. \
                 See: clinker explain --code E350",
                envelope = envelope.quoted_name()
            ),
            Self::EnvelopeHeaderGrainUnmatched { envelope, grain } => write!(
                f,
                "E351 envelope {envelope}: a wired header record carries document \
                 grain {grain}, which matches no in-flight body grain (or is a \
                 synthetic / ungrounded grain). The node attaches a header to a body \
                 strictly by grain, so it cannot place a header that grounds to no \
                 body document. Carry the body's grain onto the header record — a \
                 grain-preserving transform of the source's promoted header keeps it, \
                 or a business-key join against the body establishes it. \
                 See: clinker explain --code E351",
                envelope = envelope.quoted_name()
            ),
            Self::EnvelopeHeaderMultipleForGrain { envelope, grain } => write!(
                f,
                "E352 envelope {envelope}: the wired header input carries two or \
                 more records for document grain {grain} — exactly one header \
                 record per document grain is required. The node attaches one \
                 header per grain and has no rule to fold a second, so it will not \
                 silently drop one. Deduplicate the header stream to one record \
                 per grain upstream (an aggregate or distinct on the grain's \
                 business key, or a transform that emits a single rewritten header \
                 per source document). See: clinker explain --code E352",
                envelope = envelope.quoted_name()
            ),
            Self::SpillCapExceeded {
                node,
                cap,
                attempted,
                current,
            } => write!(
                f,
                "E320 {node}: spill disk cap exceeded — the configured \
                 storage.spill.disk_cap_bytes of {cap} bytes was crossed by a \
                 {attempted}-byte flush ({current} bytes spilled in total). This \
                 is a disk-cap stop, not an out-of-memory condition and not a \
                 full volume; raise storage.spill.disk_cap_bytes, reduce input \
                 size, or point storage.spill.dir at a larger volume."
            ),
            Self::DlqRateExceeded {
                source,
                observed_rate,
                max_rate,
                observed_count,
                total_count,
            } => match source {
                Some(name) => write!(
                    f,
                    "E316 source {name:?} DLQ rate {observed_rate:.4} exceeds \
                     per_source.{name}.max_rate {max_rate:.4} \
                     ({observed_count}/{total_count} records)"
                ),
                None => write!(
                    f,
                    "E315 pipeline DLQ rate {observed_rate:.4} exceeds \
                     max_rate {max_rate:.4} ({observed_count}/{total_count} records)"
                ),
            },
            Self::TypeErrorThresholdExceeded {
                observed_rate,
                max_rate,
                observed_count,
                total_count,
            } => write!(
                f,
                "E368 type error threshold exceeded: observed rate {observed_rate:.4} is above \
                 configured type_error_threshold {max_rate:.4} \
                 ({observed_count}/{total_count} source records)"
            ),
            Self::Interrupted => write!(f, "pipeline interrupted by shutdown signal"),
        }
    }
}

impl PipelineError {
    /// E112 — runtime recursion depth guard fired in a composition
    /// body executor. Distinct from E107 (compile-time depth check)
    /// so log greppers can pinpoint the runtime emission site.
    pub fn compose_depth_exceeded(composition_name: String, depth: u32) -> Self {
        Self::CompositionDepthExceeded {
            composition_name,
            depth,
        }
    }

    /// Invariant violation: `PlanNode::Composition.body` resolved to
    /// no body in `CompileArtifacts.composition_bodies`. Should never
    /// happen post-bind; constructed only from a debug-asserted path.
    pub fn compose_body_missing(composition_name: String) -> Self {
        Self::CompositionBodyMissing { composition_name }
    }

    /// Invariant violation: a body input port has no
    /// `port_name_to_node_idx` entry, so no body node consumes the
    /// parent's records. Should never happen post-bind.
    pub fn compose_unknown_port(composition_name: &str, port_name: &str) -> Self {
        Self::CompositionUnknownPort {
            composition_name: composition_name.to_string(),
            port_name: port_name.to_string(),
        }
    }

    /// Wrap an inner error from a composition body walk so the
    /// rendered diagnostic carries the composition's name. Apply
    /// only to body-interior errors whose inner `node` would
    /// otherwise be opaque to the user; boundary admits already
    /// carry the call-site composition name and should stay
    /// unwrapped — see [`PipelineError::CompositionBodyError`].
    pub fn compose_body_error(composition_name: String, inner: Box<PipelineError>) -> Self {
        Self::CompositionBodyError {
            composition_name,
            inner,
        }
    }

    /// E320 — the run crossed its configured `storage.spill.disk_cap_bytes`
    /// quota. Built at every spill site the moment a flush would push the
    /// cumulative spilled total past the cap, so the cap-exceeded surface
    /// stays uniform across the node-buffer, streaming-handoff, grace-hash,
    /// and sort-merge spill paths. Kept distinct from
    /// [`PipelineError::MemoryBudgetExceeded`] (E310) on purpose — see the
    /// variant docs.
    pub fn spill_cap_exceeded(
        node: impl Into<String>,
        cap: u64,
        attempted: u64,
        current: u64,
    ) -> Self {
        Self::SpillCapExceeded {
            node: node.into(),
            cap,
            attempted,
            current,
        }
    }
}

impl std::error::Error for PipelineError {}

impl From<crate::config::ConfigError> for PipelineError {
    fn from(e: crate::config::ConfigError) -> Self {
        Self::Config(e)
    }
}

impl From<clinker_format::FormatError> for PipelineError {
    fn from(e: clinker_format::FormatError) -> Self {
        Self::Format(e)
    }
}

impl From<cxl::eval::EvalError> for PipelineError {
    fn from(e: cxl::eval::EvalError) -> Self {
        Self::Eval(e)
    }
}

impl From<crate::schema::SchemaError> for PipelineError {
    fn from(e: crate::schema::SchemaError) -> Self {
        Self::Schema(e)
    }
}

impl From<std::io::Error> for PipelineError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<crate::runtime_error::SpillError> for PipelineError {
    fn from(e: crate::runtime_error::SpillError) -> Self {
        Self::Spill(e)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clinker_core_types::span::Span;
    use clinker_core_types::{Diagnostic, FailureCategory, LabeledSpan, RetryAdvice};

    fn diag(code: &str, message: &str) -> Diagnostic {
        Diagnostic::error(
            code,
            message,
            LabeledSpan::primary(Span::line_only(4), String::new()),
        )
    }

    #[test]
    fn dispatch_mismatch() {
        let error = PipelineError::DispatchMismatch {
            dispatcher: "dispatch_route",
            expected_kind: "route",
            actual_kind: "transform",
            node: "normalize_orders".to_owned(),
        };

        let classification = error
            .failure_classification()
            .expect("dispatch mismatches have a registered classification");
        assert_eq!(classification.code(), "runtime.invariant.dispatch_mismatch");
        assert_eq!(
            classification.category(),
            FailureCategory::InternalInvariant
        );
        assert_eq!(classification.retry_advice(), RetryAdvice::PolicyRequired);
        assert_eq!(
            error.to_string(),
            "internal dispatch mismatch in dispatch_route: expected route, got transform at node \"normalize_orders\"; contact support with this operator identity"
        );

        // Whatever the planner admitted as a name is the operator's own text,
        // reported back to them as written. The rendering stays bounded.
        let awkward = PipelineError::DispatchMismatch {
            dispatcher: "dispatch_route",
            expected_kind: "route",
            actual_kind: "transform",
            node: "/srv/private.csv record={token=secret}".to_owned(),
        }
        .to_string();
        assert!(
            awkward.contains(r#"at node "/srv/private.csv record={token=secret}""#),
            "{awkward}"
        );
        assert!(awkward.len() < 320, "{awkward}");
    }

    /// A node whose name reads as a label is still a node with a name.
    ///
    /// `redact_secret_columns` is what an author calls a node that redacts
    /// secret columns. Routing the name through the prose sanitizer's
    /// plain-substring label rule erased it, so a sentence whose whole purpose
    /// is to hand over an operator identity handed over none — and handed over
    /// the *same* none for every such node, making two distinct failures one
    /// string.
    #[test]
    fn dispatch_mismatch_reports_a_node_whose_name_reads_as_a_label() {
        let renderings: Vec<String> = [
            "redact_secret_columns",
            "strip_authorization_header",
            "mask_password_field",
            "rotate_apikey_column",
            "drop_credential_columns",
        ]
        .into_iter()
        .map(|node| {
            let rendered = PipelineError::DispatchMismatch {
                dispatcher: "dispatch_route",
                expected_kind: "route",
                actual_kind: "transform",
                node: node.to_owned(),
            }
            .to_string();
            assert!(
                rendered.contains(&format!("at node {node}", node = node.quoted_name())),
                "the reported identity must be the authored one: {rendered}"
            );
            rendered
        })
        .collect();

        // The point of naming the node is telling these failures apart.
        let distinct: std::collections::BTreeSet<&String> = renderings.iter().collect();
        assert_eq!(distinct.len(), renderings.len(), "{renderings:?}");
    }

    /// The error asks for an operator identity, so it has to render one.
    ///
    /// Configuration applies no grammar to a node name, so a name with repeated
    /// internal whitespace, a brace, or a leading `/` is one the planner
    /// accepts. Rendering it through the prose sanitizer renamed it — or
    /// dropped it entirely — and named a node that is not in the plan.
    #[test]
    fn dispatch_mismatch_reports_the_node_name_the_planner_admitted() {
        for node in [
            "normalize  orders",
            "orders{eu}",
            "Ok(orders)",
            "/nightly",
            "route to sink",
        ] {
            let rendered = PipelineError::DispatchMismatch {
                dispatcher: "dispatch_route",
                expected_kind: "route",
                actual_kind: "transform",
                node: node.to_owned(),
            }
            .to_string();
            assert!(
                rendered.contains(&format!("at node {node}", node = node.quoted_name())),
                "the reported identity must be the authored one: {rendered}"
            );
        }
    }

    #[test]
    fn a_dispatch_node_name_stays_bounded_and_marks_its_cut() {
        let long = "n".repeat(DISPATCH_MISMATCH_NODE_MAX_BYTES + 40);
        let bounded = PipelineError::bounded_dispatch_node_name(&long);
        assert_eq!(
            bounded,
            format!("{}...", "n".repeat(DISPATCH_MISMATCH_NODE_MAX_BYTES))
        );

        // A name with no reportable content is not an identity.
        assert_eq!(
            PipelineError::bounded_dispatch_node_name("   "),
            "<redacted-node>"
        );
        assert_eq!(
            PipelineError::bounded_dispatch_node_name("orders\nrouted"),
            "<redacted-node>"
        );
    }

    #[test]
    fn plan_diagnostics_display_states_the_code_once() {
        // The composition-body patch pass re-emits an op failure with its code
        // already spelled into the message; prefixing again printed it twice.
        let e = PipelineError::plan_diagnostics(vec![
            diag(
                "E231",
                "[E231] channel schema patch: unknown column 'ghost'",
            ),
            diag("E363", "source 'src': record_path is not a path"),
        ]);
        let rendered = e.to_string();
        assert_eq!(rendered.matches("E231").count(), 1, "{rendered}");
        assert!(
            rendered.contains("[E231] channel schema patch"),
            "{rendered}"
        );
        // A message without the prefix still gets one.
        assert!(rendered.contains("[E363] source 'src'"), "{rendered}");
    }

    #[test]
    fn plan_diagnostics_unanchored_preserves_spans_but_marks_them_untrusted() {
        // A caller that cannot prove the lines belong to the document being
        // rendered says so without destroying data another consumer may be
        // able to attribute.
        let anchored = diag("E363", "source 'src': record_path is not a path")
            .with_secondary(LabeledSpan::new(Span::line_only(9), None));
        assert_eq!(anchored.primary.span.synthetic_line_number(), Some(4));

        let e = PipelineError::plan_diagnostics_unanchored(vec![anchored]);
        let PipelineError::PlanDiagnostics {
            diagnostics,
            anchors_trusted,
        } = &e
        else {
            panic!("expected PlanDiagnostics");
        };
        assert!(!anchors_trusted);
        assert_eq!(diagnostics[0].primary.span.synthetic_line_number(), Some(4));
        assert_eq!(
            diagnostics[0].secondary[0].span.synthetic_line_number(),
            Some(9)
        );
        assert_eq!(diagnostics[0].code, "E363");
        assert!(e.to_string().contains("record_path is not a path"));
    }

    #[test]
    fn spill_cap_exceeded_renders_e320_distinct_from_oom() {
        let e =
            PipelineError::spill_cap_exceeded("sort_orders", 104_857_600, 8_388_608, 109_051_904);
        let rendered = e.to_string();
        assert!(rendered.contains("E320"), "{rendered}");
        assert!(rendered.contains("spill disk cap exceeded"), "{rendered}");
        assert!(rendered.contains("104857600"), "{rendered}");
        assert!(rendered.contains("109051904"), "{rendered}");
        // The message must steer the reader away from reading this as an OOM.
        assert!(
            rendered.contains("not an out-of-memory condition"),
            "{rendered}"
        );
    }

    #[test]
    fn spill_cap_exceeded_carries_structured_fields() {
        match PipelineError::spill_cap_exceeded("n", 100, 200, 300) {
            PipelineError::SpillCapExceeded {
                node,
                cap,
                attempted,
                current,
            } => {
                assert_eq!(node, "n");
                assert_eq!(cap, 100);
                assert_eq!(attempted, 200);
                assert_eq!(current, 300);
            }
            other => panic!("constructor must build SpillCapExceeded; got {other:?}"),
        }
    }
}
