use clinker_core_types::FailureClassification;
use clinker_plan::error::PipelineError;

use crate::lifecycle::{LifecycleFactsError, RunLifecycleFacts, RunTerminalOutcome};
use crate::machine::MachineEmitter;
use crate::observability;

pub(crate) fn pipeline_error_exit_code(error: &PipelineError) -> u8 {
    if is_explicit_cancellation(error) {
        return 130;
    }
    match error {
        PipelineError::Config(_)
        | PipelineError::Schema(_)
        | PipelineError::PlanDiagnostics { .. }
        | PipelineError::OverlayDiagnostics(_)
        | PipelineError::Compilation { .. }
        | PipelineError::Internal { .. }
        | PipelineError::PlanMismatch { .. }
        | PipelineError::PoisonedState { .. }
        | PipelineError::DispatchMismatch { .. }
        | PipelineError::SortOrderViolation { .. }
        | PipelineError::MergeSortOrderViolation { .. }
        | PipelineError::SchemaMismatch { .. }
        | PipelineError::CompositionDepthExceeded { .. }
        | PipelineError::CompositionBodyMissing { .. }
        | PipelineError::CompositionUnknownPort { .. }
        | PipelineError::CompositionBodyError { .. }
        | PipelineError::MemoryBudgetExceeded { .. }
        | PipelineError::UnsatisfiableMemoryBudget { .. }
        | PipelineError::CombineMissingMatch { .. }
        | PipelineError::CombineOutputCapExceeded { .. }
        | PipelineError::EnvelopeMultiHeaderConflict { .. }
        | PipelineError::EnvelopeHeaderGrainUnmatched { .. }
        | PipelineError::EnvelopeHeaderMultipleForGrain { .. } => 1,
        // Disk-cap exceedance (E320) is a resource-exhaustion halt — the run
        // filled its configured spill budget. Group it with the other
        // infrastructure failures (I/O, spill, full-volume) at exit 4 rather
        // than the config exit 1: the pipeline is valid, the host ran out of
        // the disk headroom the cap allotted.
        PipelineError::Io(_) | PipelineError::Spill(_) | PipelineError::SpillCapExceeded { .. } => {
            4
        }
        // Runtime data-quality halts sit between config (1) and infrastructure
        // (4). This includes values outside an exact range axis and configured
        // DLQ or declared-type error ceilings.
        PipelineError::Eval(_)
        | PipelineError::Accumulator { .. }
        | PipelineError::CombineRangeKeyOutOfRange { .. }
        | PipelineError::DlqRateExceeded { .. }
        | PipelineError::TypeErrorThresholdExceeded { .. } => 3,
        PipelineError::Format(_) | PipelineError::ThreadPool(_) | PipelineError::Multiple(_) => 4,
        // Diagnostic-carrier — never propagated as a top-level error; folded
        // into DLQ at the emission site. Treat as exit 4 defensively in case a
        // future caller surfaces it.
        PipelineError::CorrelationGroupOverflow { .. } => 4,
        // A shutdown signal unwound the run before it finished draining. 130
        // is the conventional "terminated by SIGINT" status.
        PipelineError::Interrupted => 130,
    }
}

pub(crate) fn classify_pipeline_error(
    error: &PipelineError,
) -> clinker_core_types::FailureClassification {
    use clinker_core_types::{FailureClassification, RetryAdvice};

    // Registry text only. These classifications leave the host — the machine
    // terminal carries the message, and `--lineage` ships the OpenLineage
    // error facet to an external collector — so what may appear in them is a
    // question about disclosure, not about convenience.
    //
    // Carrying `error.to_string()` was tried and withdrawn twice. The
    // sanitizer that guards it matches shapes: absolute paths, debug braces,
    // credential labels. Engine error text is not a shape. A combine key
    // rendered from a record is a bare number; a staging collision is a
    // relative path; neither is recognisable to a shape rule, and each new
    // variant is another chance to be wrong in the same direction. The detail
    // an engineer needs is on stderr, which does not leave the host.
    let registered = |code| {
        FailureClassification::for_code(code)
            .unwrap_or_else(|| FailureClassification::unknown_internal("unregistered failure"))
    };
    match error {
        PipelineError::Io(error) if is_observability_delivery_failure(error) => {
            registered("observability.delivery.failed")
        }
        // Ordered before the general I/O arm: the outcome of a published run
        // is not a transient runtime fault, and the advice a supervisor acts
        // on turns on that difference.
        PipelineError::Io(error) if is_unreportable_outcome(error) => {
            registered("infrastructure.delivery.unreportable_outcome")
        }
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(message))
            if split_leading_code(message)
                .is_some_and(|(code, _)| code == "observability.configuration.invalid") =>
        {
            registered("observability.configuration.invalid")
        }
        PipelineError::Format(format_error) => {
            if let clinker_format::FormatError::Resource(resource) = format_error {
                use clinker_record::owned_storage::ResourceErrorKind;
                return registered(match resource.kind {
                    ResourceErrorKind::Budget => "runtime.resource.memory_budget_exceeded",
                    ResourceErrorKind::Allocation | ResourceErrorKind::Layout => {
                        "runtime.resource.allocation_failed"
                    }
                    ResourceErrorKind::DiskQuota => "runtime.resource.spill_cap_exceeded",
                    ResourceErrorKind::DescriptorQuota => {
                        "runtime.resource.descriptor_cap_exceeded"
                    }
                    ResourceErrorKind::Storage | ResourceErrorKind::Readback => {
                        "runtime.resource.storage_failed"
                    }
                    ResourceErrorKind::DeliveryPoisoned => "runtime.resource.delivery_poisoned",
                    ResourceErrorKind::Finalized | ResourceErrorKind::Authority => {
                        "runtime.invariant.unknown"
                    }
                    // Terminal callers recognize cancellation before entering
                    // this failure-only classifier. A misrouted cancellation
                    // is an invariant violation, never invalid source data.
                    ResourceErrorKind::Cancelled => "runtime.invariant.unknown",
                });
            }
            if let Some(code) = format_error.classification_code() {
                return registered(code);
            }
            if matches!(format_error, clinker_format::FormatError::Io(_)) {
                registered("infrastructure.runtime.transient")
            } else {
                registered("source.data.invalid")
            }
        }
        PipelineError::Config(_)
        | PipelineError::Schema(_)
        | PipelineError::PlanDiagnostics { .. }
        | PipelineError::OverlayDiagnostics(_)
        | PipelineError::Compilation { .. } => registered("admission.configuration.invalid"),
        PipelineError::Internal { .. } | PipelineError::MergeSortOrderViolation { .. } => {
            registered("runtime.invariant.unknown")
        }
        PipelineError::PlanMismatch { .. }
        | PipelineError::CompositionDepthExceeded { .. }
        | PipelineError::CompositionBodyMissing { .. }
        | PipelineError::CompositionUnknownPort { .. }
        | PipelineError::SchemaMismatch { .. } => registered("runtime.invariant.plan_mismatch"),
        PipelineError::PoisonedState { .. } => registered("runtime.invariant.poisoned_state"),
        PipelineError::DispatchMismatch { .. } => {
            error.failure_classification().unwrap_or_else(|| {
                FailureClassification::unknown_internal(
                    "dispatch mismatch classification unavailable",
                )
            })
        }
        PipelineError::CompositionBodyError { inner, .. } => classify_pipeline_error(inner),
        PipelineError::Io(_) | PipelineError::ThreadPool(_) => {
            registered("infrastructure.runtime.transient")
        }
        PipelineError::Spill(_) => registered("runtime.resource.spill_failed"),
        PipelineError::SpillCapExceeded { .. } => registered("runtime.resource.spill_cap_exceeded"),
        PipelineError::Multiple(errors) => errors
            .iter()
            .filter(|error| !is_explicit_cancellation(error))
            .map(classify_pipeline_error)
            .min_by_key(|classification| {
                let retry_rank = match classification.retry_advice() {
                    RetryAdvice::DoNotRetry => 0_u8,
                    RetryAdvice::PolicyRequired => 1,
                    RetryAdvice::RetryWithBackoff => 2,
                };
                (retry_rank, classification.code())
            })
            .unwrap_or_else(|| registered("runtime.invariant.unknown")),
        PipelineError::Eval(_)
        | PipelineError::Accumulator { .. }
        | PipelineError::SortOrderViolation { .. }
        | PipelineError::CombineMissingMatch { .. }
        | PipelineError::CombineRangeKeyOutOfRange { .. }
        | PipelineError::CombineOutputCapExceeded { .. }
        | PipelineError::EnvelopeMultiHeaderConflict { .. }
        | PipelineError::EnvelopeHeaderGrainUnmatched { .. }
        | PipelineError::EnvelopeHeaderMultipleForGrain { .. }
        | PipelineError::DlqRateExceeded { .. }
        | PipelineError::TypeErrorThresholdExceeded { .. }
        | PipelineError::CorrelationGroupOverflow { .. } => registered("source.data.invalid"),
        PipelineError::MemoryBudgetExceeded { .. } => {
            registered("runtime.resource.memory_budget_exceeded")
        }
        PipelineError::UnsatisfiableMemoryBudget { .. } => {
            registered("admission.configuration.memory_budget_unsatisfiable")
        }
        // Cancellation is an operator action, not a defect: it is retryable and
        // it is not an engine invariant violation. Callers that can distinguish
        // a cancelled run should use `run_terminal_outcome` instead of asking
        // for a failure classification at all.
        PipelineError::Interrupted => registered("infrastructure.runtime.transient"),
    }
}

/// Whether `error` is the shape a source cancelled mid-read unwinds with.
///
/// A cancelled socket read surfaces the transport's own I/O error rather than
/// [`PipelineError::Interrupted`], so a genuinely interrupted run can arrive
/// wearing an I/O failure and must still be reported as a cancellation. Only
/// that shape qualifies. A sort order violation, a DLQ rate breach, or a spill
/// cap that happened to be unwinding when a signal arrived is a real defect,
/// and rewriting it would file a failed batch as a clean stop — the orchestrator
/// would re-queue it and the cause would appear nowhere. An observability
/// delivery failure is excluded for the same reason: it carries its own
/// classification and did not come from a source read.
pub(super) fn is_cancelled_transport_error(error: &PipelineError) -> bool {
    /// The kinds that tearing down a read in progress produces.
    ///
    /// Named by what it is rather than by what it is not. Listing exclusions
    /// instead was tried and reverted: `ErrorKind::Other` is what the engine
    /// stamps on its own wrapped defects — a spill run that failed to decode
    /// during a k-way merge, a sidecar that could not be opened — and treating
    /// the unlisted remainder as cancellation turned those into clean operator
    /// stops whenever a signal happened to be pending. A defect that coincides
    /// with a signal is still a defect, and one recorded nowhere is worse than
    /// one recorded under the wrong kind.
    fn is_interrupted_read(io: &std::io::Error) -> bool {
        matches!(
            io.kind(),
            std::io::ErrorKind::Interrupted
                | std::io::ErrorKind::ConnectionAborted
                | std::io::ErrorKind::ConnectionReset
                | std::io::ErrorKind::BrokenPipe
                | std::io::ErrorKind::NotConnected
                | std::io::ErrorKind::UnexpectedEof
        )
    }

    match error {
        PipelineError::Io(io) => !is_observability_delivery_failure(io) && is_interrupted_read(io),
        PipelineError::Format(clinker_format::FormatError::Io(io)) => is_interrupted_read(io),
        // A cancellation carried inside a wrapper counts, though a bare one
        // does not: this answers whether an error should be *replaced* by
        // `Interrupted`, and one that already is needs no replacing. The
        // wrapper does -- a reader inside a composition body that observed the
        // shutdown itself kept the body's identity out here, so an operator's
        // interrupt was reported as the run failing.
        PipelineError::CompositionBodyError { inner, .. } => {
            matches!(**inner, PipelineError::Interrupted) || is_cancelled_transport_error(inner)
        }
        PipelineError::Multiple(errors) => {
            !errors.is_empty()
                && errors.iter().all(|error| {
                    matches!(error, PipelineError::Interrupted)
                        || is_cancelled_transport_error(error)
                })
        }
        _ => false,
    }
}

/// The error a run reports once its executor has returned `error`.
///
/// A source cancelled mid-read reports whatever its transport produced: a
/// file source drains and returns a report flagged interrupted, while a socket
/// read unwinds with the transport's own I/O error. Both are one operator
/// action, so while `shutdown` is requested an error the cancellation tore
/// down ([`is_cancelled_transport_error`]) becomes
/// [`PipelineError::Interrupted`]. Otherwise the same cancellation would be an
/// infrastructure failure or a cancellation depending on which source noticed
/// first, and under load that varies run to run. A signal arriving while the
/// run was already failing for its own reasons is not that case, and the error
/// keeps its identity.
///
/// The full run and the bounded preview both pass their executor's error
/// through this one function, so the two cannot classify the same error
/// differently.
pub(super) fn normalize_cancelled_run_error(
    error: PipelineError,
    shutdown: &clinker_exec::pipeline::shutdown::ShutdownToken,
) -> PipelineError {
    if shutdown.is_requested() && is_cancelled_transport_error(&error) {
        tracing::warn!(error = %error, "cancelled run unwound through a transport error");
        PipelineError::Interrupted
    } else {
        error
    }
}

/// Recognize explicit cancellation without inferring it from shutdown state.
/// Source and executor boundaries own normalization inside error wrappers.
pub(crate) fn is_explicit_cancellation(error: &PipelineError) -> bool {
    matches!(error, PipelineError::Interrupted)
        || matches!(
            error,
            PipelineError::Format(clinker_format::FormatError::Resource(resource))
                if resource.kind == clinker_record::owned_storage::ResourceErrorKind::Cancelled
        )
}

/// The lifecycle terminal a finished run earned.
///
/// Cancellation is [`RunTerminalOutcome::Abort`] regardless of which source
/// observed the shutdown token first. A file source drains and returns a report
/// flagged `interrupted`; a REST source cancelled inside a page read returns
/// [`PipelineError::Interrupted`] instead, and both are the same operator
/// action on the lineage and OTLP terminals.
pub(super) fn run_terminal_outcome(error: &PipelineError) -> RunTerminalOutcome {
    if is_explicit_cancellation(error) {
        RunTerminalOutcome::Abort
    } else {
        RunTerminalOutcome::Fail(classify_pipeline_error(error))
    }
}

/// Hand-rolled `Error + Diagnostic` wrapper so we can attach a
/// `NamedSource` without pulling in a new `thiserror` dependency
/// in the binary crate.
///
/// Carries the pieces miette renders separately: the stable diagnostic code
/// in the header, the help paragraph under the snippet, and a label pointing
/// into the attached source. A `PipelineError` with no structured diagnostic
/// behind it fills in the generic `clinker::pipeline_error` code and no
/// label, which is how every error rendered before plan diagnostics were
/// carried whole.
struct WrappedPipelineError {
    /// Prefixed onto the message. `None` when the snippet header already
    /// prints the path, so the filename is stated once per report.
    filename: Option<String>,
    code: String,
    severity: miette::Severity,
    message: String,
    help: Option<String>,
    labels: Vec<miette::LabeledSpan>,
    src: Option<std::sync::Arc<miette::NamedSource<String>>>,
}

impl WrappedPipelineError {
    fn prefixed_message(&self) -> String {
        match (&self.filename, self.severity) {
            // "pipeline error in ..." on a warning contradicts the glyph
            // miette prints beside it. Name the file without calling the
            // advisory a failure.
            (Some(f), miette::Severity::Error) => {
                format!("pipeline error in {f}: {}", self.message)
            }
            (Some(f), _) => format!("in {f}: {}", self.message),
            (None, _) => self.message.clone(),
        }
    }
}

impl std::fmt::Debug for WrappedPipelineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.filename {
            Some(name) => write!(f, "{name}: {}", self.message),
            None => write!(f, "{}", self.message),
        }
    }
}

impl std::fmt::Display for WrappedPipelineError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.prefixed_message())
    }
}

impl std::error::Error for WrappedPipelineError {}

impl miette::Diagnostic for WrappedPipelineError {
    fn code<'a>(&'a self) -> Option<Box<dyn std::fmt::Display + 'a>> {
        Some(Box::new(&self.code))
    }
    fn severity(&self) -> Option<miette::Severity> {
        Some(self.severity)
    }
    fn help<'a>(&'a self) -> Option<Box<dyn std::fmt::Display + 'a>> {
        self.help
            .as_ref()
            .map(|h| Box::new(h) as Box<dyn std::fmt::Display + 'a>)
    }
    fn labels(&self) -> Option<Box<dyn Iterator<Item = miette::LabeledSpan> + '_>> {
        if self.labels.is_empty() {
            return None;
        }
        Some(Box::new(self.labels.clone().into_iter()))
    }
    fn source_code(&self) -> Option<&dyn miette::SourceCode> {
        self.src.as_deref().map(|s| s as &dyn miette::SourceCode)
    }
}

/// Byte range of 1-based `line` in `text`, excluding the line terminator.
///
/// Plan-time diagnostics anchor to a YAML line rather than a byte range:
/// serde-saphyr loses node-header byte offsets through the tagged-enum +
/// flatten shape the `nodes:` taxonomy uses, so the compile path stamps
/// `Span::line_only`. That is enough to point miette's snippet at the
/// offending node.
///
/// The carriage return of a CRLF-saved file is excluded along with the `\n`:
/// including it would run the underline one column past the line's last
/// visible character.
pub(super) fn line_byte_range(text: &str, line: u32) -> Option<(usize, usize)> {
    let target = usize::try_from(line).ok()?.checked_sub(1)?;
    let bytes = text.as_bytes();
    let mut current = 0usize;
    let mut start = 0usize;

    while current < target {
        let mut i = start;
        while i < bytes.len() && bytes[i] != b'\n' && bytes[i] != b'\r' {
            i += 1;
        }
        if i == bytes.len() {
            return None;
        }
        start = if bytes[i] == b'\r' && bytes.get(i + 1) == Some(&b'\n') {
            i + 2
        } else {
            i + 1
        };
        current += 1;
    }

    let mut end = start;
    while end < bytes.len() && bytes[end] != b'\n' && bytes[end] != b'\r' {
        end += 1;
    }
    Some((start, end - start))
}

/// Whether plan diagnostic line anchors can be resolved against their owning
/// source files on disk.
///
/// Composition-body diagnostics carry their own `source_file` pointing at the
/// `.comp.yaml` file whose lines they index, so the presence of a composition
/// call no longer invalidates snippets for either file. An overlay that
/// rewrites the compiled config — a structural op, a source patch, or a
/// composition `config:` fold — leaves the compiler working on something the
/// file on disk no longer describes, so line numbers are dropped rather than
/// quote stale content.
pub(super) fn plan_line_anchors_trusted(overlay_active: bool) -> bool {
    !overlay_active
}

/// Marker for a failure whose diagnostic has already been printed by
/// [`render_pipeline_error`].
///
/// `run_explain` and `run_channels_resolve` return `Box<dyn Error>` and their
/// callers print whatever comes back. Returning this instead of a message keeps
/// them from printing a second, flatter version of a report the user has
/// already been shown.
#[derive(Debug)]
pub(crate) struct AlreadyReported;

impl std::fmt::Display for AlreadyReported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Never surfaced: the caller checks for this type before printing.
        f.write_str("plan compilation failed")
    }
}

impl std::error::Error for AlreadyReported {}

/// Whether an overlay changed the config that was compiled.
///
/// The rule a snippet has to satisfy is that the text being quoted is the text
/// that was parsed. `--channel`/`--group` being passed does not decide that,
/// and neither does whether the overlay resolved to anything: a channel that
/// contributes only var overlays leaves the pipeline file byte-for-byte what
/// the compiler saw, so its snippets are correct and dropping them costs the
/// author a source line for nothing.
///
/// What does decide it is whether the overlay rewrote the document — a
/// structural op, a source patch, or a composition `config:` fold. Any of those
/// and the compiled config is no longer the file on disk, so a line number
/// resolved against that file quotes the wrong content. See
/// [`OverlayResolution::modifies_compiled_config`], which owns the list.
pub(super) fn overlay_contributed(overlay: Option<&clinker_channel::OverlayResolution>) -> bool {
    overlay.is_some_and(clinker_channel::OverlayResolution::modifies_compiled_config)
}

/// Build the plan-diagnostic error, keeping line anchors only when
/// [`plan_line_anchors_trusted`] vouches for them.
pub(super) fn plan_diagnostics(
    diags: Vec<clinker_core_types::Diagnostic>,
    anchors_trusted: bool,
) -> PipelineError {
    if anchors_trusted {
        PipelineError::plan_diagnostics(diags)
    } else {
        PipelineError::plan_diagnostics_unanchored(diags)
    }
}

/// Translate a diagnostic's severity into miette's, so a warning is not
/// painted as a failure.
///
/// `compile()` returns warnings alongside errors in its `Err` vector by
/// design, and the whole vector is rendered. Without this a `W002` advisory
/// prints as a red `×` indistinguishable from the error that actually stopped
/// the run.
pub(super) fn miette_severity(severity: clinker_core_types::Severity) -> miette::Severity {
    match severity {
        clinker_core_types::Severity::Error => miette::Severity::Error,
        clinker_core_types::Severity::Warning => miette::Severity::Warning,
        clinker_core_types::Severity::Note => miette::Severity::Advice,
    }
}

/// Append `See: clinker explain --code <CODE>` to `help`.
///
/// Only when a page exists for `code` — the pointer is a promise that the
/// command answers, and `explain --code` on a code with no page reports it as
/// unknown.
///
/// Gates that already spell the pointer themselves keep the one they wrote, so
/// a report never says the same thing twice. `message` is checked alongside
/// `help` because the two families put it in different places: a structured
/// diagnostic attaches it to its help, while a `ConfigError::Validation`
/// carries it at the end of the message text.
fn with_explain_pointer(code: &str, message: &str, help: Option<String>) -> Option<String> {
    let pointer = format!("clinker explain --code {code}");
    if message.contains(&pointer)
        || help.as_deref().is_some_and(|h| h.contains(&pointer))
        || clinker_plan::plan::explain_provenance::explain_code(code).is_none()
    {
        return help;
    }
    Some(match help {
        Some(h) => format!("{h}\nSee: {pointer}"),
        None => format!("See: {pointer}"),
    })
}

/// Split a message that opens with its own registered `[CODE]` into that code
/// and the body after it.
///
/// A large family of plan-time gates reports through
/// `ConfigError::Validation(format!("[E346] ..."))` rather than as a structured
/// `Diagnostic`, so the code the user needs is carried in the message text.
/// `None` for a message that names no code, or names one neither the diagnostic
/// nor shared failure-classification registry lists — an unregistered `[...]`
/// is ordinary prose, not a code.
fn split_leading_code(message: &str) -> Option<(&str, &str)> {
    let (code, body) = message.strip_prefix('[')?.split_once(']')?;
    (clinker_core_types::diagnostic::is_registered(code)
        || FailureClassification::for_code(code).is_some())
    .then(|| (code, body.trim_start()))
}

/// Turn one of a diagnostic's spans into a miette label against `text`.
fn plan_label(
    span: clinker_core_types::span::Span,
    label: Option<&str>,
    fallback: &str,
    text: &str,
) -> Option<miette::LabeledSpan> {
    let (start, len) = line_byte_range(text, span.synthetic_line_number()?)?;
    let text = match label {
        Some(l) if !l.is_empty() => l.to_owned(),
        _ => fallback.to_owned(),
    };
    Some(miette::LabeledSpan::new(Some(text), start, len))
}

/// Render one plan-time diagnostic with its code, help, and source lines.
///
/// `source` is the pipeline file's text, and is supplied only when the plan is
/// a single document — see [`plan_line_anchors_trusted`]. Every secondary
/// label is rendered alongside the primary one: a two-location diagnostic such
/// as E164 is unactionable with only half of it shown, because the node the
/// author has to change is the one the secondary label points at.
///
/// The `See: clinker explain --code <CODE>` pointer is appended only when an
/// explain page exists, matching the wording the storage-validation and
/// staging-copy errors already use, so a user meets one phrasing across every
/// coded failure.
fn render_plan_diagnostic(
    diag: &clinker_core_types::Diagnostic,
    filename: Option<&str>,
    source: Option<&std::sync::Arc<miette::NamedSource<String>>>,
    source_text: Option<&str>,
) {
    let mut labels = Vec::new();
    if let Some(text) = source_text {
        if let Some(primary) = plan_label(
            diag.primary.span,
            diag.primary.label.as_deref(),
            "declared here",
            text,
        ) {
            labels.push(primary);
        }
        for secondary in &diag.secondary {
            if let Some(l) = plan_label(
                secondary.span,
                secondary.label.as_deref(),
                "related location",
                text,
            ) {
                labels.push(l);
            }
        }
    }

    // Some messages open with their own `[CODE]` prefix -- the composition-body
    // patch pass re-emits an op failure that way, and the CXL wrap carries the
    // resolver's code through. The code is already the report header, so a
    // prefix here would state it twice.
    let message = diag
        .message
        .strip_prefix(&format!("[{}]", diag.code))
        .map_or_else(|| diag.message.clone(), |rest| rest.trim_start().to_owned());

    let help = with_explain_pointer(&diag.code, &message, diag.help.clone());

    let has_labels = !labels.is_empty();
    let wrapped = WrappedPipelineError {
        // With a snippet the header already prints the path; without one the
        // message is the only place the failing pipeline is named. A caller
        // that cannot vouch for the file passes `None` rather than have the
        // report blame a document that is not at fault.
        filename: (!has_labels)
            .then_some(filename)
            .flatten()
            .map(str::to_owned),
        code: diag.code.clone(),
        severity: miette_severity(diag.severity),
        message,
        help,
        // A label needs its source attached; without one miette renders the
        // message alone, which is what a spanless diagnostic deserves.
        src: has_labels.then(|| source.cloned()).flatten(),
        labels,
    };
    eprintln!("{:?}", miette::Report::new(wrapped));
}

/// Format `path` for human diagnostic headers: relative to the current working
/// directory when the user invoked clinker with a relative `config_path`, so
/// body diagnostics match the style of pipeline diagnostics.
fn display_source_path(path: &std::path::Path, config_path: &std::path::Path) -> String {
    if config_path.is_relative()
        && let Ok(cwd) = std::env::current_dir()
    {
        if let Ok(rel) = path.strip_prefix(&cwd) {
            return rel.to_string_lossy().into_owned();
        }
        // On Windows, `path` may carry a `\\?\` verbatim prefix while
        // `current_dir()` does not. Canonicalizing `cwd` aligns both prefixes.
        if let Ok(canon) = std::fs::canonicalize(&cwd)
            && let Ok(rel) = path.strip_prefix(&canon)
        {
            return rel.to_string_lossy().into_owned();
        }
    }
    path.to_string_lossy().into_owned()
}

struct LoadedSource {
    display: String,
    source: Option<std::sync::Arc<miette::NamedSource<String>>>,
    text: Option<String>,
}

/// Render a batch of plan-time diagnostics (errors or warnings) to stderr,
/// resolving each diagnostic's `source_file` independently so composition-body
/// diagnostics quote their own `.comp.yaml` file and never fall back to the
/// pipeline file.
///
/// Quoting is always from the RAW file on disk, never interpolated text. For
/// the pipeline file, line numbers are dropped when any `${VAR}` substitution
/// introduced a line break; composition body files are not env-interpolated,
/// so their raw text always matches parser line numbers.
pub(crate) fn render_plan_diagnostics(
    diagnostics: &[clinker_core_types::Diagnostic],
    config_path: &std::path::Path,
    extra_vars: &[(&str, &str)],
    anchors_trusted: bool,
) {
    let mut pipeline_loaded: Option<LoadedSource> = None;
    let mut body_sources: std::collections::HashMap<std::path::PathBuf, LoadedSource> =
        std::collections::HashMap::new();

    for diag in diagnostics {
        if let Some(body_path) = diag.source_file.as_deref() {
            let loaded = body_sources
                .entry(body_path.to_path_buf())
                .or_insert_with(|| {
                    let display = display_source_path(body_path, config_path);
                    let (source, text) = if anchors_trusted {
                        match clinker_plan::yaml::read_bounded_to_string(body_path) {
                            Ok(text) => {
                                let source = std::sync::Arc::new(miette::NamedSource::new(
                                    display.clone(),
                                    text.clone(),
                                ));
                                (Some(source), Some(text))
                            }
                            Err(_) => (None, None),
                        }
                    } else {
                        (None, None)
                    };
                    LoadedSource {
                        display,
                        source,
                        text,
                    }
                });
            render_plan_diagnostic(
                diag,
                Some(loaded.display.as_str()),
                loaded.source.as_ref(),
                loaded.text.as_deref(),
            );
            continue;
        }

        let loaded = pipeline_loaded.get_or_insert_with(|| {
            let display = config_path.to_string_lossy().into_owned();
            if !anchors_trusted {
                return LoadedSource {
                    display,
                    source: None,
                    text: None,
                };
            }
            let raw = clinker_plan::yaml::read_bounded_to_string(config_path).ok();
            let shifted = raw.as_deref().is_some_and(|text| {
                !clinker_plan::config::interpolate_env_vars_with_metadata(text, extra_vars)
                    .is_ok_and(|i| !i.shifted_lines)
            });
            let source = raw
                .as_ref()
                .map(|s| std::sync::Arc::new(miette::NamedSource::new(display.clone(), s.clone())));
            LoadedSource {
                display,
                source,
                text: if shifted { None } else { raw },
            }
        });
        render_plan_diagnostic(
            diag,
            Some(loaded.display.as_str()),
            loaded.source.as_ref(),
            loaded.text.as_deref(),
        );
    }
}

/// Renders a `PipelineError` via miette with the YAML source attached
/// as a `NamedSource`, falling back to plain-text output when the
/// config file is unreadable.
///
/// Every rendered diagnostic carries the source filename so CLI
/// output contains the `.yaml` path as part of the message or the
/// attached `NamedSource` header. The regression test
/// `test_diagnostic_renders_via_miette_in_cli` asserts that stderr
/// contains the config filename when a bad YAML is passed.
///
/// A `PlanDiagnostics` error renders one report per diagnostic so each keeps
/// its own code, help paragraph, and source line; everything else renders as
/// one report under the generic `clinker::pipeline_error` code.
pub(crate) fn render_pipeline_error(
    err: &PipelineError,
    config_path: &std::path::Path,
    extra_vars: &[(&str, &str)],
) {
    match err {
        PipelineError::PlanDiagnostics {
            diagnostics,
            anchors_trusted,
        } => {
            render_plan_diagnostics(diagnostics, config_path, extra_vars, *anchors_trusted);
            return;
        }
        // The fault is in a channel/group file, which each message names for
        // itself. Attributing it to the pipeline file would send the author to
        // a document with nothing wrong in it, and no anchor here indexes the
        // pipeline text, so no snippet is drawn either.
        PipelineError::OverlayDiagnostics(diags) => {
            for diag in diags {
                render_plan_diagnostic(diag, None, None, None);
            }
            return;
        }
        _ => {}
    }

    // Best-effort source attach. If the config file is unreadable
    // we still render the raw error via miette's graphical handler
    // so the user sees consistent formatting.
    //
    // Quoting is always from the RAW file, never the interpolated text.
    let source_text = clinker_plan::yaml::read_bounded_to_string(config_path).ok();
    let filename = config_path.to_string_lossy().into_owned();
    let source = source_text
        .as_ref()
        .map(|s| std::sync::Arc::new(miette::NamedSource::new(filename.clone(), s.clone())));

    // A large family of gates reports through `ConfigError::Validation` with
    // its code at the head of the message rather than as a structured
    // diagnostic. Rendering those under the placeholder
    // `clinker::pipeline_error` drops the code out of the header and the
    // explain pointer off the report, while the pages this PR adds describe
    // the fuller shape. The code is already in hand, so lift it and give the
    // message the same treatment a structured diagnostic gets.
    let validation = match err {
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(msg)) => {
            split_leading_code(msg)
        }
        _ => None,
    };
    let (code, message, help) = match validation {
        Some((code, body)) => (
            code.to_owned(),
            body.to_owned(),
            with_explain_pointer(code, body, None),
        ),
        None => (
            String::from("clinker::pipeline_error"),
            err.to_string(),
            None,
        ),
    };

    let wrapped = WrappedPipelineError {
        filename: Some(filename),
        code,
        severity: miette::Severity::Error,
        message,
        help,
        labels: Vec::new(),
        src: source,
    };

    eprintln!("{:?}", miette::Report::new(wrapped));
}

/// Print every non-error diagnostic from a channel-overlay result and turn
/// any error-severity entry into a `PipelineError::PlanDiagnostics` so the
/// run aborts before executor init.
///
/// Errors are handed on whole rather than printed here: the top-level
/// renderer gives them the same code / help / source-line treatment as any
/// other plan-time diagnostic, and printing them here as well would show each
/// failure twice.
///
/// The anchors are dropped unconditionally, which is this path's correct
/// verdict rather than a blanket precaution: every diagnostic here is produced
/// while applying the channel/group overlay, so its line -- if it ever carries
/// one -- numbers the overlay file, never the pipeline. Threading the caller's
/// [`plan_line_anchors_trusted`] result would anchor them whenever the overlay
/// resolved to nothing, which is the one case that verdict returns `true` for.
/// Inert today because every channel diagnostic uses a synthetic span; stated
/// here so it stays correct when one does not.
pub(super) fn abort_on_overlay_errors(
    overlay: &clinker_channel::ChannelOverlayResult,
) -> Result<(), PipelineError> {
    use clinker_core_types::Severity;
    let mut errors: Vec<clinker_core_types::Diagnostic> = Vec::new();
    for d in &overlay.diagnostics {
        match d.severity {
            Severity::Error => errors.push(d.clone()),
            Severity::Warning => eprintln!("warning: [{}] {}", d.code, d.message),
            Severity::Note => eprintln!("note: [{}] {}", d.code, d.message),
        }
    }
    if !errors.is_empty() {
        return Err(PipelineError::overlay_diagnostics(errors));
    }
    Ok(())
}

/// Compile the target once without config clobbers, validate every authored
/// channel/group config candidate against that typed provenance, and install
/// only the resulting validated fold into the executable compile context.
pub(super) fn resolve_overlay_config_before_compile(
    config: &clinker_plan::config::PipelineConfig,
    compile_ctx: &mut clinker_plan::config::CompileContext,
    resolution: &clinker_channel::OverlayResolution,
) -> Result<(), PipelineError> {
    let mut validation_ctx = compile_ctx.clone();
    validation_ctx.config_overrides.clear();
    let validation_plan = config.compile(&validation_ctx).map_err(|diagnostics| {
        plan_diagnostics(
            diagnostics,
            plan_line_anchors_trusted(overlay_contributed(Some(resolution))),
        )
    })?;
    let resolved = resolution
        .resolve_config(&validation_plan)
        .map_err(PipelineError::overlay_diagnostics)?;
    compile_ctx.config_overrides = resolved.into_compile_overrides();
    Ok(())
}

/// Resolve the `(workspace_root, pipeline_dir)` pair for a `run` /
/// `run --explain` compile context from the pipeline file `config` and an
/// optional `--base-dir`.
///
/// Upholds the invariant `workspace_root.join(pipeline_dir) == config`'s
/// parent directory: that reconstructed directory is the anchor relative
/// source `path:` strings resolve against at compile time, and it must equal
/// the runtime source-discovery anchor (the pipeline file's directory) so a
/// file-size estimate computed at compile time names the same bytes the run
/// actually reads. The anchor is independent of the process CWD, keeping the
/// estimate reproducible across machines and launch directories.
///
/// `--base-dir` selects the workspace root used for the `.comp.yaml` scan and
/// composition `use:` resolution; absent, it defaults to the pipeline file's
/// own directory (`pipeline_dir` then empty). When a `--base-dir` is supplied
/// that is an ancestor of the pipeline file, `pipeline_dir` is the pipeline
/// file's directory expressed relative to it, so the join still reconstructs
/// the pipeline file's directory. Paths are canonicalized when they exist so
/// the result is symlink- and `..`-stable; a non-existent path falls back to
/// its lexical form rather than failing the run.
pub(crate) fn resolve_compile_anchor(
    config: &std::path::Path,
    base_dir: Option<&std::path::Path>,
) -> (std::path::PathBuf, std::path::PathBuf) {
    let config_dir = config
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .to_path_buf();
    let config_dir = config_dir.canonicalize().unwrap_or(config_dir);
    let workspace_root = match base_dir {
        Some(base) => base.canonicalize().unwrap_or_else(|_| base.to_path_buf()),
        None => config_dir.clone(),
    };
    let pipeline_dir = config_dir
        .strip_prefix(&workspace_root)
        .unwrap_or_else(|_| std::path::Path::new(""))
        .to_path_buf();
    (workspace_root, pipeline_dir)
}

/// Map a workspace `[storage]` configuration failure onto the top-level
/// `PipelineError::Config` so it renders through the same miette path as a
/// pipeline-YAML validation error and exits with the config status code.
///
/// The `StorageConfigError` Display already names the offending
/// `storage.spill.dir` path and the underlying OS reason, so no span is
/// attached — the failing setting lives in `clinker.toml`, not the pipeline
/// YAML the diagnostic renderer carries as its `NamedSource`.
pub(super) fn storage_config_error(e: clinker_plan::config::StorageConfigError) -> PipelineError {
    match e {
        clinker_plan::config::StorageConfigError::Observability(error) => {
            observability_configuration_error(error)
        }
        error => PipelineError::Config(clinker_plan::config::ConfigError::Validation(
            error.to_string(),
        )),
    }
}

const OBSERVABILITY_CONFIGURATION_INVALID: &str = "observability.configuration.invalid";

pub(crate) fn observability_configuration_error(error: impl std::fmt::Display) -> PipelineError {
    PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
        "[{OBSERVABILITY_CONFIGURATION_INVALID}] {error}"
    )))
}

#[derive(Debug)]
struct ObservabilityDeliveryFailure {
    message: String,
}

impl std::fmt::Display for ObservabilityDeliveryFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for ObservabilityDeliveryFailure {}

// Raised when a bounded delivery worker cannot be started or cannot finish.
// Both such workers — the OTLP exporter and the lineage exporter — are
// optional capabilities, so a build with neither has nothing to raise it.
#[cfg(any(feature = "otlp", feature = "lineage"))]
pub(crate) fn observability_delivery_error(error: impl std::fmt::Display) -> PipelineError {
    PipelineError::Io(std::io::Error::other(ObservabilityDeliveryFailure {
        message: error.to_string(),
    }))
}

fn is_observability_delivery_failure(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<ObservabilityDeliveryFailure>())
}

/// A machine terminal that could not be delivered for a run that had already
/// published.
#[derive(Debug)]
struct UnreportableOutcome {
    message: String,
}

impl std::fmt::Display for UnreportableOutcome {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.message)
    }
}

impl std::error::Error for UnreportableOutcome {}

/// The failure a run raises when its outputs are live and the terminal saying
/// so could not be written.
///
/// It is deliberately not a plain I/O failure. A plain one classifies as
/// `infrastructure.runtime.transient`, whose advice is `retry_with_backoff` —
/// so a momentary `WouldBlock` on the supervisor's own pipe, at the one moment
/// the terminal is written, asked the supervisor to re-run a batch whose
/// finals were already visible. The delivery of a report is not evidence about
/// what the run did, and it must not be allowed to become the loudest
/// evidence: the artifacts stay published, the terminal still carries them,
/// and the advice becomes one no supervisor can act on unattended.
pub(super) fn unreportable_outcome_error(error: std::io::Error) -> PipelineError {
    PipelineError::Io(std::io::Error::other(UnreportableOutcome {
        message: error.to_string(),
    }))
}

fn is_unreportable_outcome(error: &std::io::Error) -> bool {
    error
        .get_ref()
        .is_some_and(|source| source.is::<UnreportableOutcome>())
}

/// Say on standard error that telemetry was lost, and why.
///
/// The machine terminal carries this in full, but a run without
/// `--machine ndjson-v1` discards that object entirely — so without this line
/// a run whose arena refused most of its signals reported a clean export of a
/// silently truncated dataset. Lineage already reports its losses this way;
/// telemetry, the noisier of the two, said nothing.
///
/// Suppressed when the accounting has nothing to report, exactly as the
/// lineage line is suppressed on a clean shutdown that dropped nothing: a run
/// that lost no telemetry has nothing to report about losing telemetry. Which
/// counters that covers, and why the two outside `dropped` break the silence
/// on their own, is
/// [`observability::AdmissionSummary::standard_error_line`] — which is also
/// where the line itself is built, so that both the rule and the text it
/// produces are decided by a snapshot rather than by a run.
fn report_telemetry_admission(admission: observability::AdmissionSummary) {
    if let Some(line) = admission.standard_error_line() {
        eprintln!("{line}");
    }
}

pub(super) fn finish_otlp_delivery(
    worker: &mut Option<observability::OtlpWorker>,
    producer: Option<&clinker_exec::telemetry::TelemetryProducer>,
    lifecycle: &RunLifecycleFacts,
    machine: Option<&MachineEmitter>,
) {
    let Some(worker) = worker.take() else {
        return;
    };
    let summary = worker.finish(lifecycle.snapshot());
    if let Some(emitter) = machine {
        emitter.set_observability_summary(summary);
    }
    // Read after the flush. `undecodable` is credited by the receiver as it
    // drains, so an arena read before the worker finished would report a loss
    // the run had not finished discovering.
    //
    // A flush that expired on its deadline detaches its worker instead of
    // joining it — the bound on a cancelled or finishing run is not negotiable
    // against an unresponsive collector — so on that path the worker is still
    // draining while this reads, and the counts are a mid-drain sample. They
    // are reported as one: marked incomplete rather than silently partial,
    // which is the difference between "nothing was lost" and "we could not
    // finish counting".
    let Some(producer) = producer else {
        return;
    };
    let admission =
        observability::AdmissionSummary::from_arena(producer.snapshot(), summary.flush_complete);
    if let Some(emitter) = machine {
        emitter.set_observability_admission(admission);
    }
    report_telemetry_admission(admission);
}

pub(super) fn lifecycle_error(error: impl std::fmt::Display) -> PipelineError {
    PipelineError::Internal {
        op: "run lifecycle facts",
        node: "pipeline".to_owned(),
        detail: error.to_string(),
    }
}

pub(super) fn lifecycle_admission_error(error: LifecycleFactsError) -> PipelineError {
    match error {
        LifecycleFactsError::InvalidBatchId => PipelineError::Config(
            clinker_plan::config::ConfigError::Validation(error.to_string()),
        ),
        LifecycleFactsError::InvalidExecutionId | LifecycleFactsError::TerminalAlreadyRecorded => {
            lifecycle_error(error)
        }
    }
}

/// Map a comprehensive run-startup storage-validation failure onto the
/// top-level `PipelineError::Config`, the same path the config-time storage
/// errors take, so it renders through the shared miette diagnostic surface and
/// exits with the config status code.
///
/// The `StorageValidationError` Display already carries the stable diagnostic
/// code (E330–E334), the offending `clinker.toml` field, and the
/// `clinker explain --code <CODE>` pointer, so no span is attached — the
/// failing setting lives in `clinker.toml`, not the pipeline YAML the renderer
/// carries as its `NamedSource`.
pub(super) fn storage_validation_error(
    e: clinker_exec::executor::StorageValidationError,
) -> PipelineError {
    PipelineError::Config(clinker_plan::config::ConfigError::Validation(e.to_string()))
}

/// Map a source-staging copy failure into the run's error type.
///
/// Staging is a run-setup concern (it happens before any record flows), so a
/// failure surfaces as a config-style validation error carrying the
/// staging-copy engine's full message — which already distinguishes a BLAKE3
/// verify mismatch, a disk-cap overflow, and a plain I/O failure.
pub(super) fn staging_error(e: clinker_channel::StagingError) -> PipelineError {
    PipelineError::Config(clinker_plan::config::ConfigError::Validation(e.to_string()))
}

pub(super) struct RunAttemptAbandonGuard(
    pub(super) clinker_exec::output::attempt::RunAttemptPublication,
);

impl Drop for RunAttemptAbandonGuard {
    fn drop(&mut self) {
        let _ = self.0.abandon();
    }
}

pub(super) fn insert_publication_root(
    roots: &mut std::collections::BTreeMap<
        std::path::PathBuf,
        clinker_plan::security::ValidatedPath,
    >,
    destination: &std::path::Path,
) -> Result<(), PipelineError> {
    let parent = destination
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let base = std::env::current_dir().map_err(PipelineError::Io)?;
    let root = clinker_plan::security::validate_path(parent, &base, parent.is_absolute()).map_err(
        |diagnostic| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
                "{}: {}",
                diagnostic.code, diagnostic.message
            )))
        },
    )?;
    roots.insert(root.as_path().to_path_buf(), root);
    Ok(())
}

pub(super) fn run_unix_ms() -> Result<u64, PipelineError> {
    let duration = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                "system clock is earlier than the Unix epoch".to_owned(),
            ))
        })?;
    u64::try_from(duration.as_millis()).map_err(|_| {
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(
            "system clock exceeds the supported publication range".to_owned(),
        ))
    })
}

#[derive(Clone)]
pub(super) enum PublicationFailureKind {
    Readiness,
    ReadinessAndAbandonment,
    CleanupDebt(usize),
    Incomplete(usize),
    Publish(String),
}

pub(super) fn publication_failure_diagnostic(
    execution_id: &str,
    failure: PublicationFailureKind,
) -> String {
    let reason = match failure {
        PublicationFailureKind::Readiness => "output readiness failed",
        PublicationFailureKind::ReadinessAndAbandonment => {
            "output readiness failed and the abandoned state could not be persisted"
        }
        PublicationFailureKind::CleanupDebt(count) => {
            return format!(
                "output publication completed with {count} cleanup debt item(s) for execution {execution_id}; run `clinker attempts inspect <pipeline> --execution-id {execution_id}` with the same identity options"
            );
        }
        PublicationFailureKind::Incomplete(count) => {
            return format!(
                "output publication was incomplete with {count} cleanup debt item(s) for execution {execution_id}; run `clinker attempts inspect <pipeline> --execution-id {execution_id}` with the same identity options"
            );
        }
        PublicationFailureKind::Publish(category) => {
            return format!(
                "output publication failed ({category}) for execution {execution_id}; run `clinker attempts inspect <pipeline> --execution-id {execution_id}` with the same identity options"
            );
        }
    };
    format!(
        "{reason} for execution {execution_id}; run `clinker attempts inspect <pipeline> --execution-id {execution_id}` with the same identity options"
    )
}

pub(super) fn publication_error_category(
    error: &clinker_exec::output::attempt::AttemptError,
) -> String {
    use clinker_exec::output::attempt::AttemptError;

    match error {
        AttemptError::Containment(error) => {
            use clinker_exec::output::containment::ContainmentError;
            match error {
                ContainmentError::SecurityPolicy { code, .. } => {
                    format!("containment security policy {code}")
                }
                ContainmentError::PolicyRequired { profile, .. } => {
                    format!("unqualified destination profile {profile}")
                }
                ContainmentError::Io {
                    operation, source, ..
                } => format!(
                    "containment {operation}: kind={:?}, os_code={:?}",
                    source.kind(),
                    source.raw_os_error()
                ),
                ContainmentError::VisibleButUnsynced { source, .. } => format!(
                    "destination synchronization: kind={:?}, os_code={:?}",
                    source.kind(),
                    source.raw_os_error()
                ),
                ContainmentError::PublishedCleanup { .. } => {
                    "published cleanup operation".to_owned()
                }
            }
        }
        AttemptError::Pipeline(PipelineError::Io(source)) => format!(
            "I/O operation: kind={:?}, os_code={:?}",
            source.kind(),
            source.raw_os_error()
        ),
        AttemptError::Io {
            operation, source, ..
        } => format!(
            "{operation}: kind={:?}, os_code={:?}",
            source.kind(),
            source.raw_os_error()
        ),
        AttemptError::Pipeline(_) => "pipeline operation".to_owned(),
        AttemptError::Serialize(_) | AttemptError::Deserialize(_) => "manifest encoding".to_owned(),
        AttemptError::InvalidManifest(_)
        | AttemptError::InvalidTransition(_)
        | AttemptError::InvalidQuery(_)
        | AttemptError::InvalidContinuation(_) => "invalid durable state".to_owned(),
        AttemptError::Injected(_) | AttemptError::QualificationControl(_) => {
            "qualification control".to_owned()
        }
        AttemptError::RegistrationCollision { .. } => "destination collision".to_owned(),
        AttemptError::IntegrityMismatch { .. } => "integrity verification".to_owned(),
        AttemptError::AttemptByteLimitExceeded { .. }
        | AttemptError::AggregateAdmissionUnproven(_)
        | AttemptError::RetainedAttemptLimitExceeded { .. }
        | AttemptError::RetainedByteLimitExceeded { .. } => "publication admission".to_owned(),
    }
}
