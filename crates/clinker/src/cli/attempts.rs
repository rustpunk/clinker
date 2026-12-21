use std::path::PathBuf;

use clinker_core_types::QuoteName;
use serde::Serialize;

use super::args::{
    AttemptIdentityArgs, AttemptsCommands, AttemptsFormat, AttemptsInspectArgs, AttemptsListArgs,
    AttemptsPurgeArgs,
};
use super::channels::catalog_pipeline_id;
use super::diagnostics::resolve_overlay_config_before_compile;
use super::run::upstream_source_for_output;

#[derive(Debug)]
pub(crate) struct AttemptCommandError(pub(crate) String);

impl AttemptCommandError {
    fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl std::fmt::Display for AttemptCommandError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl std::error::Error for AttemptCommandError {}

struct AttemptCommandContext {
    query: Option<clinker_exec::output::attempt::AttemptQuery>,
    root_ids: Vec<String>,
    workspace_root: PathBuf,
    pipeline: String,
    identity_argv: Vec<String>,
}

#[derive(Serialize)]
struct AttemptOperationView {
    operation: &'static str,
    pipeline: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<&'static str>,
    roots: Vec<AttemptRootView>,
}

#[derive(Serialize)]
struct AttemptRootView {
    root_id: String,
    disposition: String,
    attempts: Vec<AttemptInspectionView>,
    selected_execution_ids: Vec<String>,
    removed_execution_ids: Vec<String>,
    kept_execution_ids: Vec<String>,
    removed_artifact_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    continuation: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resume_command: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    resume_argv: Option<Vec<String>>,
    cleanup_debt: Vec<AttemptDebtView>,
    diagnostics: Vec<AttemptDiagnosticView>,
    bounds: AttemptBoundsView,
}

#[derive(Serialize)]
struct AttemptInspectionView {
    execution_id: String,
    disposition: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    state: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    created_unix_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    eligible_after_unix_ms: Option<u64>,
    artifact_ids: Vec<String>,
    eligible: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    path: Option<String>,
    cleanup_debt: Vec<AttemptDebtView>,
    diagnostics: Vec<AttemptDiagnosticView>,
    bounds: AttemptBoundsView,
}

#[derive(Serialize)]
struct AttemptDebtView {
    kind: &'static str,
    detail: &'static str,
}

#[derive(Serialize)]
struct AttemptDiagnosticView {
    diagnostic_code: &'static str,
    failure_code: &'static str,
    failure_category: &'static str,
    operation: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    execution_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    artifact_id: Option<String>,
    final_visibility: &'static str,
    durability_uncertain: bool,
    retry_advice: &'static str,
    recovery_command: String,
    recovery_argv: Vec<String>,
}

#[derive(Clone, Copy, Serialize)]
struct AttemptBoundsView {
    considered_entries: u64,
    considered_bytes: u64,
    elapsed_ms: u64,
}

impl From<clinker_exec::output::attempt::AttemptQueryBounds> for AttemptBoundsView {
    fn from(bounds: clinker_exec::output::attempt::AttemptQueryBounds) -> Self {
        Self {
            considered_entries: bounds.considered_entries(),
            considered_bytes: bounds.considered_bytes(),
            elapsed_ms: bounds.elapsed_ms(),
        }
    }
}

pub(crate) fn run_attempts(command: &AttemptsCommands) -> Result<u8, AttemptCommandError> {
    if matches!(command, AttemptsCommands::Purge(args) if args.execute) {
        clinker_exec::pipeline::shutdown::install_signal_handler().map_err(|error| {
            AttemptCommandError::new(format!("cannot install cleanup signal handler: {error}"))
        })?;
    }
    match command {
        AttemptsCommands::List(args) => run_attempts_list(args),
        AttemptsCommands::Inspect(args) => run_attempts_inspect(args),
        AttemptsCommands::Purge(args) => run_attempts_purge(args),
    }
}

fn run_attempts_list(args: &AttemptsListArgs) -> Result<u8, AttemptCommandError> {
    if let Some(execution_id) = args.identity.path_execution_id.as_deref() {
        validate_execution_selector(execution_id)?;
    }
    let context = compile_attempt_context(
        &args.pipeline,
        &args.identity,
        args.identity.path_execution_id.as_deref(),
    )?;
    let continuation = decode_attempt_continuation(args.continuation.as_deref())?;
    let observed_unix_ms = observed_unix_ms()?;
    let mut roots = Vec::new();
    let Some(query) = context.query.as_ref() else {
        if continuation.is_some() {
            return Err(AttemptCommandError::new(
                "--continuation cannot be used because the compiled pipeline has no existing owned roots",
            ));
        }
        render_attempt_operation(
            AttemptOperationView {
                operation: "list",
                pipeline: context.pipeline,
                mode: None,
                roots,
            },
            args.format,
        )?;
        return Ok(0);
    };

    if let Some(continuation) = continuation.as_ref() {
        let mut last_error = None;
        for root_id in &context.root_ids {
            match query.list(root_id, observed_unix_ms, Some(continuation)) {
                Ok(list) => {
                    roots.push(list_root_view(root_id, &list, args.show_paths, &context)?);
                    last_error = None;
                    break;
                }
                Err(error) => last_error = Some(error.to_string()),
            }
        }
        if let Some(error) = last_error {
            return Err(AttemptCommandError::new(format!(
                "invalid --continuation: {error}"
            )));
        }
    } else {
        for root_id in &context.root_ids {
            let list = query
                .list(root_id, observed_unix_ms, None)
                .map_err(attempt_query_error)?;
            roots.push(list_root_view(root_id, &list, args.show_paths, &context)?);
        }
    }
    let has_debt = roots.iter().any(root_has_debt);
    render_attempt_operation(
        AttemptOperationView {
            operation: "list",
            pipeline: context.pipeline,
            mode: None,
            roots,
        },
        args.format,
    )?;
    Ok(if has_debt { 4 } else { 0 })
}

fn run_attempts_inspect(args: &AttemptsInspectArgs) -> Result<u8, AttemptCommandError> {
    validate_execution_selector(&args.execution_id)?;
    if let Some(execution_id) = args.identity.path_execution_id.as_deref() {
        validate_execution_selector(execution_id)?;
    }
    let context = compile_attempt_context(
        &args.pipeline,
        &args.identity,
        args.identity
            .path_execution_id
            .as_deref()
            .or(Some(args.execution_id.as_str())),
    )?;
    let observed_unix_ms = observed_unix_ms()?;
    let mut roots = Vec::new();
    if let Some(query) = context.query.as_ref() {
        for root_id in &context.root_ids {
            let inspection = query
                .inspect(root_id, &args.execution_id, observed_unix_ms)
                .map_err(attempt_query_error)?;
            let bounds = inspection.bounds().into();
            let cleanup_debt = debt_views(inspection.cleanup_debt());
            let diagnostics = inspection_diagnostic_views(
                &inspection,
                clinker_core_types::diagnostic::AttemptOperation::Inspect,
                &context,
            );
            roots.push(AttemptRootView {
                root_id: root_id.clone(),
                disposition: cleanup_disposition_name(inspection.disposition()).to_owned(),
                attempts: vec![inspection_view(
                    &inspection,
                    args.show_paths,
                    &context,
                    clinker_core_types::diagnostic::AttemptOperation::Inspect,
                )],
                selected_execution_ids: Vec::new(),
                removed_execution_ids: Vec::new(),
                kept_execution_ids: Vec::new(),
                removed_artifact_count: 0,
                continuation: None,
                resume_command: None,
                resume_argv: None,
                cleanup_debt,
                diagnostics,
                bounds,
            });
        }
    }
    let has_debt = roots.iter().any(root_has_debt);
    render_attempt_operation(
        AttemptOperationView {
            operation: "inspect",
            pipeline: context.pipeline,
            mode: None,
            roots,
        },
        args.format,
    )?;
    Ok(if has_debt { 4 } else { 0 })
}

fn run_attempts_purge(args: &AttemptsPurgeArgs) -> Result<u8, AttemptCommandError> {
    match (&args.execution_id, args.expired) {
        (Some(_), true) | (None, false) => {
            return Err(AttemptCommandError::new(
                "purge requires exactly one selector: --execution-id <id> or --expired",
            ));
        }
        (Some(execution_id), false) => validate_execution_selector(execution_id)?,
        (None, true) => {}
    }
    if let Some(execution_id) = args.identity.path_execution_id.as_deref() {
        validate_execution_selector(execution_id)?;
    }
    let context = compile_attempt_context(
        &args.pipeline,
        &args.identity,
        args.identity
            .path_execution_id
            .as_deref()
            .or(args.execution_id.as_deref()),
    )?;
    let continuation = decode_attempt_continuation(args.continuation.as_deref())?;
    let observed_unix_ms = observed_unix_ms()?;
    let mut roots = Vec::new();
    let Some(query) = context.query.as_ref() else {
        if continuation.is_some() {
            return Err(AttemptCommandError::new(
                "--continuation cannot be used because the compiled pipeline has no existing owned roots",
            ));
        }
        render_attempt_operation(
            AttemptOperationView {
                operation: "purge",
                pipeline: context.pipeline,
                mode: Some(if args.execute { "execute" } else { "preview" }),
                roots,
            },
            args.format,
        )?;
        return Ok(0);
    };

    let shutdown = clinker_exec::pipeline::shutdown::ShutdownToken::new();
    if let Some(continuation) = continuation.as_ref() {
        let mut last_error = None;
        for root_id in &context.root_ids {
            match purge_root_view(
                query,
                root_id,
                args,
                observed_unix_ms,
                Some(continuation),
                &shutdown,
                &context,
            ) {
                Ok(root) => {
                    roots.push(root);
                    last_error = None;
                    break;
                }
                Err(error) => last_error = Some(error.to_string()),
            }
        }
        if let Some(error) = last_error {
            return Err(AttemptCommandError::new(format!(
                "invalid --continuation: {error}"
            )));
        }
    } else {
        for root_id in &context.root_ids {
            roots.push(purge_root_view(
                query,
                root_id,
                args,
                observed_unix_ms,
                None,
                &shutdown,
                &context,
            )?);
        }
    }
    let has_debt = roots.iter().any(root_has_debt);
    render_attempt_operation(
        AttemptOperationView {
            operation: "purge",
            pipeline: context.pipeline,
            mode: Some(if args.execute { "execute" } else { "preview" }),
            roots,
        },
        args.format,
    )?;
    Ok(if has_debt { 4 } else { 0 })
}

#[allow(clippy::too_many_arguments)]
fn purge_root_view(
    query: &clinker_exec::output::attempt::AttemptQuery,
    root_id: &str,
    args: &AttemptsPurgeArgs,
    observed_unix_ms: u64,
    continuation: Option<&clinker_exec::output::attempt::AttemptContinuation>,
    shutdown: &clinker_exec::pipeline::shutdown::ShutdownToken,
    context: &AttemptCommandContext,
) -> Result<AttemptRootView, AttemptCommandError> {
    let request = match args.execution_id.as_deref() {
        Some(execution_id) => query.purge_execution(root_id, execution_id),
        None => query.purge_expired(root_id),
    }
    .map_err(attempt_query_error)?;

    if args.execute {
        let report = query
            .execute(&request, observed_unix_ms, continuation, shutdown)
            .map_err(attempt_query_error)?;
        let diagnostics = root_diagnostic_views(
            report.cleanup_debt(),
            clinker_core_types::diagnostic::AttemptOperation::Purge,
            context,
        );
        let continuation = encode_attempt_continuation(report.continuation())?;
        let resume_command = continuation
            .as_deref()
            .map(|continuation| purge_resume_command(args, &context.pipeline, continuation));
        let resume_argv = continuation
            .as_deref()
            .map(|continuation| purge_resume_argv(args, &context.pipeline, continuation));
        Ok(AttemptRootView {
            root_id: root_id.to_owned(),
            disposition: purge_disposition_name(report.disposition()).to_owned(),
            attempts: Vec::new(),
            selected_execution_ids: report.selected_execution_ids().to_vec(),
            removed_execution_ids: report.removed_execution_ids().to_vec(),
            kept_execution_ids: report.kept_execution_ids().to_vec(),
            removed_artifact_count: report.removed_artifact_count(),
            continuation,
            resume_command,
            resume_argv,
            cleanup_debt: debt_views(report.cleanup_debt()),
            diagnostics,
            bounds: report.bounds().into(),
        })
    } else {
        let preview = query
            .preview(&request, observed_unix_ms, continuation)
            .map_err(attempt_query_error)?;
        let attempts = preview
            .inspections()
            .iter()
            .map(|inspection| {
                inspection_view(
                    inspection,
                    args.show_paths,
                    context,
                    clinker_core_types::diagnostic::AttemptOperation::Purge,
                )
            })
            .collect::<Vec<_>>();
        let mut diagnostics = preview
            .inspections()
            .iter()
            .flat_map(|inspection| {
                inspection_diagnostic_views(
                    inspection,
                    clinker_core_types::diagnostic::AttemptOperation::Purge,
                    context,
                )
            })
            .collect::<Vec<_>>();
        diagnostics.extend(root_diagnostic_views(
            preview.cleanup_debt(),
            clinker_core_types::diagnostic::AttemptOperation::Purge,
            context,
        ));
        let kept_execution_ids = preview
            .inspections()
            .iter()
            .map(|inspection| inspection.execution_id().to_owned())
            .collect();
        let continuation = encode_attempt_continuation(preview.continuation())?;
        let resume_command = continuation
            .as_deref()
            .map(|continuation| purge_resume_command(args, &context.pipeline, continuation));
        let resume_argv = continuation
            .as_deref()
            .map(|continuation| purge_resume_argv(args, &context.pipeline, continuation));
        Ok(AttemptRootView {
            root_id: root_id.to_owned(),
            disposition: "preview".to_owned(),
            attempts,
            selected_execution_ids: preview.selected_execution_ids().to_vec(),
            removed_execution_ids: Vec::new(),
            kept_execution_ids,
            removed_artifact_count: 0,
            continuation,
            resume_command,
            resume_argv,
            cleanup_debt: debt_views(preview.cleanup_debt()),
            diagnostics,
            bounds: preview.bounds().into(),
        })
    }
}

fn list_root_view(
    root_id: &str,
    list: &clinker_exec::output::attempt::AttemptList,
    show_paths: bool,
    context: &AttemptCommandContext,
) -> Result<AttemptRootView, AttemptCommandError> {
    let attempts = list
        .entries()
        .iter()
        .map(|entry| {
            inspection_view(
                entry.inspection(),
                show_paths,
                context,
                clinker_core_types::diagnostic::AttemptOperation::List,
            )
        })
        .collect::<Vec<_>>();
    let mut diagnostics = list
        .entries()
        .iter()
        .flat_map(|entry| {
            inspection_diagnostic_views(
                entry.inspection(),
                clinker_core_types::diagnostic::AttemptOperation::List,
                context,
            )
        })
        .collect::<Vec<_>>();
    diagnostics.extend(root_diagnostic_views(
        list.cleanup_debt(),
        clinker_core_types::diagnostic::AttemptOperation::List,
        context,
    ));
    let continuation = encode_attempt_continuation(list.continuation())?;
    let resume_argv = continuation.as_deref().map(|continuation| {
        let mut argv = vec![
            "clinker".to_owned(),
            "attempts".to_owned(),
            "list".to_owned(),
            context.pipeline.clone(),
        ];
        argv.extend(context.identity_argv.iter().cloned());
        argv.extend(["--continuation".to_owned(), continuation.to_owned()]);
        argv
    });
    let resume_command = resume_argv.as_deref().map(render_attempt_command);
    Ok(AttemptRootView {
        root_id: root_id.to_owned(),
        disposition: "listed".to_owned(),
        attempts,
        selected_execution_ids: Vec::new(),
        removed_execution_ids: Vec::new(),
        kept_execution_ids: Vec::new(),
        removed_artifact_count: 0,
        continuation,
        resume_command,
        resume_argv,
        cleanup_debt: debt_views(list.cleanup_debt()),
        diagnostics,
        bounds: AttemptBoundsView {
            considered_entries: list.considered_entries(),
            considered_bytes: list.considered_bytes(),
            elapsed_ms: list.elapsed_ms(),
        },
    })
}

fn inspection_view(
    inspection: &clinker_exec::output::attempt::AttemptInspection,
    show_paths: bool,
    context: &AttemptCommandContext,
    operation: clinker_core_types::diagnostic::AttemptOperation,
) -> AttemptInspectionView {
    let path = show_paths
        .then(|| {
            inspection.physical_path_for_sanitized_output(
                clinker_exec::output::attempt::SanitizedPathOptIn,
            )
        })
        .flatten()
        .map(|path| sanitize_attempt_path(path, &context.workspace_root));
    AttemptInspectionView {
        execution_id: inspection.execution_id().to_owned(),
        disposition: cleanup_disposition_name(inspection.disposition()),
        state: inspection.state().map(attempt_state_name),
        created_unix_ms: inspection.created_unix_ms(),
        eligible_after_unix_ms: inspection.eligible_after_unix_ms(),
        artifact_ids: inspection.artifact_ids().to_vec(),
        eligible: inspection.is_eligible(),
        path,
        cleanup_debt: debt_views(inspection.cleanup_debt()),
        diagnostics: inspection_diagnostic_views(inspection, operation, context),
        bounds: inspection.bounds().into(),
    }
}

fn inspection_diagnostic_views(
    inspection: &clinker_exec::output::attempt::AttemptInspection,
    operation: clinker_core_types::diagnostic::AttemptOperation,
    context: &AttemptCommandContext,
) -> Vec<AttemptDiagnosticView> {
    let (artifact_id, final_visibility, durability_uncertain) =
        diagnostic_artifact_evidence(inspection.artifact_states());
    inspection
        .cleanup_debt()
        .iter()
        .filter_map(|debt| {
            clinker_core_types::diagnostic::AttemptDiagnosticData::for_failure(
                failure_code_for_debt(debt.kind()),
                operation,
                inspection.execution_id(),
                artifact_id,
                final_visibility,
                durability_uncertain,
                &context.pipeline,
            )
        })
        .map(|diagnostic| {
            let mut recovery_argv = diagnostic.recovery_argv().to_vec();
            recovery_argv.extend(context.identity_argv.iter().cloned());
            AttemptDiagnosticView {
                diagnostic_code: diagnostic.diagnostic_code(),
                failure_code: diagnostic.failure_code(),
                failure_category: diagnostic.failure_category().as_str(),
                operation: diagnostic.operation().as_str(),
                execution_id: Some(diagnostic.execution_id().to_owned()),
                artifact_id: diagnostic.artifact_id().map(str::to_owned),
                final_visibility: diagnostic.final_visibility().as_str(),
                durability_uncertain: diagnostic.durability_uncertain(),
                retry_advice: diagnostic.retry_advice().as_str(),
                recovery_command: render_attempt_command(&recovery_argv),
                recovery_argv,
            }
        })
        .collect()
}

fn diagnostic_artifact_evidence(
    artifact_states: &[(String, clinker_exec::output::attempt::ArtifactState)],
) -> (
    Option<&str>,
    clinker_core_types::diagnostic::FinalVisibility,
    bool,
) {
    use clinker_exec::output::attempt::ArtifactState;

    if let Some((artifact_id, _)) = artifact_states
        .iter()
        .find(|(_, state)| *state == ArtifactState::VisibleUnsynchronized)
    {
        return (
            Some(artifact_id),
            clinker_core_types::diagnostic::FinalVisibility::Some,
            true,
        );
    }
    if let Some((artifact_id, _)) = artifact_states
        .iter()
        .find(|(_, state)| *state == ArtifactState::Promoting)
    {
        return (
            Some(artifact_id),
            clinker_core_types::diagnostic::FinalVisibility::Unknown,
            true,
        );
    }
    if let Some((artifact_id, _)) = artifact_states
        .iter()
        .find(|(_, state)| *state == ArtifactState::Published)
    {
        return (
            Some(artifact_id),
            clinker_core_types::diagnostic::FinalVisibility::Some,
            false,
        );
    }
    (
        artifact_states
            .first()
            .map(|(artifact_id, _)| artifact_id.as_str()),
        clinker_core_types::diagnostic::FinalVisibility::None,
        false,
    )
}

fn root_diagnostic_views(
    debt: &[clinker_exec::output::attempt::CleanupDebt],
    operation: clinker_core_types::diagnostic::AttemptOperation,
    context: &AttemptCommandContext,
) -> Vec<AttemptDiagnosticView> {
    debt.iter()
        .filter_map(|debt| {
            let failure_code = failure_code_for_debt(debt.kind());
            let failure = clinker_core_types::FailureClassification::for_code(failure_code)?;
            let diagnostic_code = match debt.kind() {
                clinker_exec::output::attempt::CleanupDebtKind::EntryBudget
                | clinker_exec::output::attempt::CleanupDebtKind::ByteBudget
                | clinker_exec::output::attempt::CleanupDebtKind::TimeBudget => "E372",
                _ => "E371",
            };
            let mut recovery_argv = vec![
                "clinker".to_owned(),
                "attempts".to_owned(),
                "list".to_owned(),
                context.pipeline.clone(),
            ];
            recovery_argv.extend(context.identity_argv.iter().cloned());
            Some(AttemptDiagnosticView {
                diagnostic_code,
                failure_code: failure.code(),
                failure_category: failure.category().as_str(),
                operation: operation.as_str(),
                execution_id: None,
                artifact_id: None,
                final_visibility: clinker_core_types::diagnostic::FinalVisibility::Unknown.as_str(),
                durability_uncertain: true,
                retry_advice: failure.retry_advice().as_str(),
                recovery_command: render_attempt_command(&recovery_argv),
                recovery_argv,
            })
        })
        .collect()
}

fn debt_views(debt: &[clinker_exec::output::attempt::CleanupDebt]) -> Vec<AttemptDebtView> {
    debt.iter()
        .map(|debt| AttemptDebtView {
            kind: cleanup_debt_kind_name(debt.kind()),
            detail: debt.detail(),
        })
        .collect()
}

fn render_attempt_operation(
    view: AttemptOperationView,
    format: AttemptsFormat,
) -> Result<(), AttemptCommandError> {
    match format {
        AttemptsFormat::Json => {
            let json = serde_json::to_string(&view).map_err(|error| {
                AttemptCommandError::new(format!("cannot encode attempt result: {error}"))
            })?;
            println!("{json}");
        }
        AttemptsFormat::Text => render_attempt_text(&view),
    }
    Ok(())
}

fn render_attempt_text(view: &AttemptOperationView) {
    println!("operation: {}", view.operation);
    println!("pipeline: {}", view.pipeline);
    if let Some(mode) = view.mode {
        println!("mode: {mode}");
    }
    if view.roots.is_empty() {
        println!("attempts: none");
        return;
    }
    for root in &view.roots {
        println!("root: {}", root.root_id);
        println!("  disposition: {}", root.disposition);
        for attempt in &root.attempts {
            println!("  execution: {}", attempt.execution_id);
            println!("    disposition: {}", attempt.disposition);
            println!("    state: {}", attempt.state.unwrap_or("absent"));
            println!("    eligible: {}", attempt.eligible);
            println!("    artifacts: {}", attempt.artifact_ids.len());
            for artifact_id in &attempt.artifact_ids {
                println!("      - {artifact_id}");
            }
            if let Some(path) = &attempt.path {
                println!("    path: {path}");
            }
            for diagnostic in &attempt.diagnostics {
                render_attempt_diagnostic_text(diagnostic, "    ");
            }
        }
        if !root.selected_execution_ids.is_empty() {
            println!("  selected: {}", root.selected_execution_ids.join(","));
        }
        if !root.removed_execution_ids.is_empty() {
            println!("  removed: {}", root.removed_execution_ids.join(","));
        }
        if !root.kept_execution_ids.is_empty() {
            println!("  kept: {}", root.kept_execution_ids.join(","));
        }
        println!("  removed_artifacts: {}", root.removed_artifact_count);
        for debt in &root.cleanup_debt {
            println!("  debt: {} ({})", debt.kind, debt.detail);
        }
        for diagnostic in &root.diagnostics {
            render_attempt_diagnostic_text(diagnostic, "  ");
        }
        if let Some(continuation) = &root.continuation {
            println!("  continuation: {continuation}");
        }
        if let Some(resume_command) = &root.resume_command {
            println!("  resume: {resume_command}");
        }
        println!(
            "  bounds: entries={} bytes={} elapsed_ms={}",
            root.bounds.considered_entries, root.bounds.considered_bytes, root.bounds.elapsed_ms
        );
    }
}

fn render_attempt_diagnostic_text(diagnostic: &AttemptDiagnosticView, indent: &str) {
    println!("{indent}diagnostic: {}", diagnostic.diagnostic_code);
    println!("{indent}failure: {}", diagnostic.failure_code);
    println!("{indent}retry: {}", diagnostic.retry_advice);
    println!("{indent}recover: {}", diagnostic.recovery_command);
}

fn compile_attempt_context(
    pipeline: &std::path::Path,
    identity: &AttemptIdentityArgs,
    execution_id: Option<&str>,
) -> Result<AttemptCommandContext, AttemptCommandError> {
    let pipeline_display = workspace_pipeline_display(pipeline)?;
    let (workspace_root, pipeline_dir, validated_pipeline) =
        if let Some(base_dir) = identity.base_dir.as_deref() {
            let workspace_root = base_dir.canonicalize().map_err(|error| {
                AttemptCommandError::new(format!("cannot resolve workspace root: {error}"))
            })?;
            let validated_pipeline =
                clinker_plan::security::validate_path(pipeline, &workspace_root, false)
                    .map_err(|diagnostic| AttemptCommandError::new(diagnostic.message))?;
            let pipeline_parent = validated_pipeline
                .as_path()
                .parent()
                .unwrap_or(&workspace_root)
                .canonicalize()
                .map_err(|error| {
                    AttemptCommandError::new(format!("cannot resolve pipeline directory: {error}"))
                })?;
            let pipeline_dir = pipeline_parent
                .strip_prefix(&workspace_root)
                .map_err(|_| AttemptCommandError::new("pipeline must remain within the workspace"))?
                .to_path_buf();
            (workspace_root, pipeline_dir, validated_pipeline)
        } else {
            let current_dir = std::env::current_dir().map_err(|error| {
                AttemptCommandError::new(format!("cannot resolve current directory: {error}"))
            })?;
            let pipeline_path = current_dir.join(pipeline).canonicalize().map_err(|error| {
                AttemptCommandError::new(format!("cannot resolve pipeline: {error}"))
            })?;
            let workspace_root = pipeline_path
                .parent()
                .ok_or_else(|| AttemptCommandError::new("pipeline has no parent directory"))?
                .to_path_buf();
            let pipeline_leaf = pipeline_path
                .file_name()
                .ok_or_else(|| AttemptCommandError::new("pipeline has no file name"))?;
            let validated_pipeline = clinker_plan::security::validate_path(
                std::path::Path::new(pipeline_leaf),
                &workspace_root,
                false,
            )
            .map_err(|diagnostic| AttemptCommandError::new(diagnostic.message))?;
            (workspace_root, PathBuf::new(), validated_pipeline)
        };
    let pipeline_path = validated_pipeline.as_path();
    if !pipeline_path.is_file() {
        return Err(AttemptCommandError::new(format!(
            "pipeline does not exist or is not a file: {pipeline_display}"
        )));
    }
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    let overlay_resolution = if identity.channel.is_none() && identity.groups.is_empty() {
        None
    } else {
        let catalog =
            clinker_plan::resources::WorkspaceCatalog::load(&workspace_root, &clinker_toml.catalog)
                .map_err(|error| AttemptCommandError::new(error.to_string()))?;
        let pipeline_id =
            catalog_pipeline_id(&workspace_root, &clinker_toml.catalog, pipeline_path)
                .map_err(AttemptCommandError::new)?;
        Some(
            clinker_channel::resolve_target_channel(
                &workspace_root,
                &catalog,
                &clinker_toml.group,
                &pipeline_id,
                identity.channel.as_deref(),
                &identity.groups,
                !identity.no_auto_groups,
            )
            .map_err(|error| {
                AttemptCommandError::new(format!("overlay resolution failed: {error}"))
            })?,
        )
    };
    let empty_patches = indexmap::IndexMap::new();
    let source_patches = overlay_resolution
        .as_ref()
        .and_then(clinker_channel::OverlayResolution::source_patches)
        .unwrap_or(&empty_patches);
    let mut pipeline_config =
        clinker_plan::config::load_config_with_vars_and_patches(pipeline_path, &[], source_patches)
            .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    let template_context = clinker_plan::config::path_template::TemplateContext {
        source_name_default: None,
        source_name_by_node: std::collections::HashMap::new(),
        channel: overlay_resolution
            .as_ref()
            .and_then(|overlay| overlay.channel_id()),
        pipeline_hash: pipeline_config.source_hash,
        timestamp: identity.timestamp.as_deref(),
        execution_id,
        batch_id: identity.batch_id.as_deref(),
        n: None,
        unique_suffix_width: 0,
    };
    clinker_plan::config::path_template::resolve_output_path_templates_in_place(
        &mut pipeline_config,
        &template_context,
    )
    .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    let mut compile_context = clinker_plan::config::CompileContext::with_pipeline_dir(
        workspace_root.clone(),
        pipeline_dir.clone(),
    );
    compile_context.allow_absolute_paths = identity.allow_absolute_paths;
    if let Some(overlay) = &overlay_resolution {
        compile_context.overlay_ops = overlay.op_stream().to_vec();
    }
    let clinker_plan::resources::CompositionDiscovery { fields, identities } =
        clinker_plan::resources::collect_cxl_fields_with_composition_identities(
            &pipeline_config.nodes,
            compile_context.workspace_root(),
            &compile_context.pipeline_dir,
        )
        .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    compile_context.composition_body_identities = identities;
    let direct_imports = clinker_plan::resources::collect_direct_imports(&fields)
        .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    if !direct_imports.is_empty() {
        let catalog = clinker_plan::resources::WorkspaceCatalog::load(
            compile_context.workspace_root(),
            &clinker_toml.catalog,
        )
        .map_err(|error| AttemptCommandError::new(error.to_string()))?;
        let rules_root = catalog
            .select_rules_root(
                identity.rules_path.as_deref(),
                pipeline_config
                    .pipeline
                    .rules_path
                    .as_deref()
                    .map(std::path::Path::new),
            )
            .map_err(|error| AttemptCommandError::new(error.to_string()))?;
        compile_context.cxl_modules = clinker_plan::resources::compile_module_closure(
            &catalog,
            &rules_root,
            &direct_imports,
            clinker_plan::resources::ModuleLimits::default(),
        )
        .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    }
    if let Some(overlay) = &overlay_resolution {
        resolve_overlay_config_before_compile(&pipeline_config, &mut compile_context, overlay)
            .map_err(|error| AttemptCommandError::new(error.to_string()))?;
    }
    let mut compiled_plan = pipeline_config
        .compile(&compile_context)
        .map_err(|diagnostics| {
            let rendered = diagnostics
                .iter()
                .map(|diagnostic| format!("[{}] {}", diagnostic.code, diagnostic.message))
                .collect::<Vec<_>>()
                .join("; ");
            AttemptCommandError::new(format!("pipeline compilation failed: {rendered}"))
        })?;
    if let Some(overlay) = &overlay_resolution {
        let result = overlay.apply_config_and_vars(&mut compiled_plan, &pipeline_config);
        let errors = result
            .diagnostics
            .iter()
            .filter(|diagnostic| diagnostic.severity == clinker_core_types::Severity::Error)
            .map(|diagnostic| format!("[{}] {}", diagnostic.code, diagnostic.message))
            .collect::<Vec<_>>();
        if !errors.is_empty() {
            return Err(AttemptCommandError::new(format!(
                "overlay application failed: {}",
                errors.join("; ")
            )));
        }
    }

    let pipeline_base = workspace_root.join(&pipeline_dir);
    let receipt_root =
        clinker_plan::security::validate_path(std::path::Path::new("."), &pipeline_base, false)
            .map_err(|diagnostic| AttemptCommandError::new(diagnostic.message))?;
    let historical_receipts = clinker_exec::output::attempt::discover_retained_root_receipts(
        &compiled_plan,
        &receipt_root,
        execution_id,
        observed_unix_ms()?,
    )
    .map_err(attempt_query_error)?;
    let mut source_files_by_name = std::collections::BTreeMap::new();
    for body in pipeline_config.source_bodies() {
        let source = &body.source;
        if !source.transport.is_file() {
            source_files_by_name.insert(source.name.clone(), Vec::new());
            continue;
        }
        let outcome = match clinker_plan::config::discovery::discover(source, &pipeline_base) {
            Ok(outcome) => Some(outcome),
            Err(clinker_plan::config::discovery::DiscoveryError::NoMatch { .. })
                if historical_receipts.iter().any(|receipt| {
                    receipt
                        .historical_sources()
                        .iter()
                        .any(|identity| identity.source_name() == source.name)
                }) =>
            {
                None
            }
            Err(error) => {
                return Err(AttemptCommandError::new(format!(
                    "source {} discovery failed while reconstructing attempt roots: {error}",
                    source.name.quoted_name()
                )));
            }
        };
        source_files_by_name.insert(
            source.name.clone(),
            outcome
                .as_ref()
                .map_or(
                    &[][..],
                    clinker_plan::config::discovery::DiscoveryOutcome::files,
                )
                .iter()
                .map(|file| file.path.clone())
                .collect::<Vec<_>>(),
        );
    }
    let mut destination_roots = std::collections::BTreeMap::new();
    for output in compiled_plan.config().sink_configs() {
        if output.has_per_record_path_tokens() {
            let upstream_source = upstream_source_for_output(compiled_plan.dag(), &output.name)
                .ok_or_else(|| {
                    AttemptCommandError::new(format!(
                        "output {:?} has per-source path tokens but no reconstructible file source",
                        output.name
                    ))
                })?;
            let files = source_files_by_name.get(&upstream_source).ok_or_else(|| {
                AttemptCommandError::new(format!(
                    "output {:?} references undiscovered source {upstream_source:?}",
                    output.name
                ))
            })?;
            if files.is_empty()
                && !historical_receipts.iter().any(|receipt| {
                    receipt
                        .historical_sources()
                        .iter()
                        .any(|identity| identity.source_name() == upstream_source)
                })
            {
                return Err(AttemptCommandError::new(format!(
                    "output {:?} has per-source path tokens but source {upstream_source:?} has no discovered files",
                    output.name
                )));
            }
            for source_path in files {
                let source_file = source_path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .unwrap_or("source");
                let rendered = output
                    .render_runtime_path(source_file, &source_path.to_string_lossy())
                    .map_err(|error| AttemptCommandError::new(error.to_string()))?;
                insert_attempt_root(
                    &mut destination_roots,
                    &rendered,
                    &pipeline_base,
                    identity.allow_absolute_paths,
                )?;
            }
        } else {
            insert_attempt_root(
                &mut destination_roots,
                &output.path,
                &pipeline_base,
                identity.allow_absolute_paths,
            )?;
        }
    }
    if let Some(dlq) = &compiled_plan.config().error_handling.dlq {
        if let Some(path) = &dlq.path {
            insert_attempt_root(
                &mut destination_roots,
                path,
                &pipeline_base,
                identity.allow_absolute_paths,
            )?;
        }
        for source in dlq.per_source.values() {
            if let Some(path) = &source.path {
                insert_attempt_root(
                    &mut destination_roots,
                    path,
                    &pipeline_base,
                    identity.allow_absolute_paths,
                )?;
            }
        }
    }
    if destination_roots.is_empty() && historical_receipts.is_empty() {
        return Err(AttemptCommandError::new(
            "compiled pipeline has no file destination roots",
        ));
    }

    let policy = clinker_toml.storage.publication;
    let mut resolved_policy = None;
    for root in destination_roots
        .values()
        .filter(|root| root.as_path().is_dir())
    {
        let resolved = policy
            .resolve(root.as_path(), 0, u64::MAX)
            .map_err(|error| AttemptCommandError::new(error.to_string()))?;
        resolved_policy.get_or_insert(resolved);
    }
    if resolved_policy.is_none() {
        let resolved = policy
            .resolve(&pipeline_base, 0, u64::MAX)
            .map_err(|error| AttemptCommandError::new(error.to_string()))?;
        resolved_policy = Some(resolved);
    }
    if let Some(spool) = resolved_policy
        .as_ref()
        .and_then(clinker_plan::config::ResolvedPublicationPolicy::local_spool_dir)
    {
        let root = clinker_plan::security::validate_path(std::path::Path::new("."), spool, false)
            .map_err(|diagnostic| AttemptCommandError::new(diagnostic.message))?;
        destination_roots.insert(root.as_path().to_path_buf(), root);
    }
    for receipt in &historical_receipts {
        for root in reconstruct_historical_receipt_roots(
            &compiled_plan,
            receipt,
            &pipeline_base,
            identity.allow_absolute_paths,
            resolved_policy
                .as_ref()
                .and_then(clinker_plan::config::ResolvedPublicationPolicy::local_spool_dir),
        )? {
            destination_roots.insert(root.as_path().to_path_buf(), root);
        }
    }
    if !historical_receipts.is_empty() {
        destination_roots.insert(receipt_root.as_path().to_path_buf(), receipt_root);
    }

    let existing_roots = destination_roots
        .into_values()
        .filter(|root| root.as_path().is_dir())
        .collect::<Vec<_>>();
    let query = if existing_roots.is_empty() {
        None
    } else {
        Some(
            clinker_exec::output::attempt::AttemptQuery::new(
                &compiled_plan,
                resolved_policy
                    .as_ref()
                    .expect("publication policy was resolved above"),
                existing_roots,
            )
            .map_err(attempt_query_error)?,
        )
    };
    let root_ids = query
        .as_ref()
        .map(|query| {
            query
                .owned_root_ids()
                .into_iter()
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    Ok(AttemptCommandContext {
        query,
        root_ids,
        workspace_root,
        pipeline: pipeline_display,
        identity_argv: attempt_identity_argv(identity),
    })
}

fn attempt_identity_argv(identity: &AttemptIdentityArgs) -> Vec<String> {
    let mut argv = Vec::new();
    if let Some(base_dir) = &identity.base_dir {
        argv.extend([
            "--base-dir".to_owned(),
            base_dir.to_string_lossy().into_owned(),
        ]);
    }
    if identity.allow_absolute_paths {
        argv.push("--allow-absolute-paths".to_owned());
    }
    if let Some(rules_path) = &identity.rules_path {
        argv.extend([
            "--rules-path".to_owned(),
            rules_path.to_string_lossy().into_owned(),
        ]);
    }
    if let Some(channel) = &identity.channel {
        argv.extend(["--channel".to_owned(), channel.clone()]);
    }
    for group in &identity.groups {
        argv.extend(["--group".to_owned(), group.clone()]);
    }
    if identity.no_auto_groups {
        argv.push("--no-auto-groups".to_owned());
    }
    if let Some(execution_id) = &identity.path_execution_id {
        argv.extend(["--path-execution-id".to_owned(), execution_id.clone()]);
    }
    if let Some(batch_id) = &identity.batch_id {
        argv.extend(["--batch-id".to_owned(), batch_id.clone()]);
    }
    if let Some(timestamp) = &identity.timestamp {
        argv.extend(["--timestamp".to_owned(), timestamp.clone()]);
    }
    argv
}

fn insert_attempt_root(
    roots: &mut std::collections::BTreeMap<PathBuf, clinker_plan::security::ValidatedPath>,
    authored_path: &str,
    pipeline_base: &std::path::Path,
    allow_absolute_paths: bool,
) -> Result<(), AttemptCommandError> {
    let path = std::path::Path::new(authored_path);
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."));
    let parent_text = parent.to_string_lossy();
    if parent_text.contains(['{', '}']) || authored_path.contains("{source_path}") {
        return Err(AttemptCommandError::new(format!(
            "attempt operations require a static destination directory; {authored_path:?} can resolve to more than one directory"
        )));
    }
    let validated = clinker_plan::security::validate_path(
        parent,
        pipeline_base,
        allow_absolute_paths && parent.is_absolute(),
    )
    .map_err(|diagnostic| AttemptCommandError::new(diagnostic.message))?;
    roots.insert(validated.as_path().to_path_buf(), validated);
    Ok(())
}

fn reconstruct_historical_receipt_roots(
    compiled_plan: &clinker_plan::plan::CompiledPlan,
    receipt: &clinker_exec::output::attempt::RetainedRootReceipt,
    pipeline_base: &std::path::Path,
    allow_absolute_paths: bool,
    local_spool_dir: Option<&std::path::Path>,
) -> Result<Vec<clinker_plan::security::ValidatedPath>, AttemptCommandError> {
    let mut roots = std::collections::BTreeMap::new();
    for output in compiled_plan.config().sink_configs() {
        if output.has_per_record_path_tokens() {
            let upstream_source = upstream_source_for_output(compiled_plan.dag(), &output.name)
                .ok_or_else(|| {
                    AttemptCommandError::new(format!(
                        "output {:?} has historical path tokens but no reconstructible file source",
                        output.name
                    ))
                })?;
            let sources = receipt
                .historical_sources()
                .iter()
                .filter(|identity| identity.source_name() == upstream_source)
                .collect::<Vec<_>>();
            if sources.is_empty() {
                return Err(AttemptCommandError::new(format!(
                    "retained execution {} has no historical source identity for output {:?}",
                    receipt.execution_id(),
                    output.name
                )));
            }
            for identity in sources {
                let source_path = std::path::Path::new(identity.source_path());
                let source_file = source_path
                    .file_stem()
                    .and_then(|stem| stem.to_str())
                    .unwrap_or("source");
                let rendered = output
                    .render_runtime_path(source_file, identity.source_path())
                    .map_err(|error| AttemptCommandError::new(error.to_string()))?;
                insert_attempt_root(&mut roots, &rendered, pipeline_base, allow_absolute_paths)?;
            }
        } else {
            insert_attempt_root(
                &mut roots,
                &output.path,
                pipeline_base,
                allow_absolute_paths,
            )?;
        }
    }
    if let Some(dlq) = &compiled_plan.config().error_handling.dlq {
        if let Some(path) = &dlq.path {
            insert_attempt_root(&mut roots, path, pipeline_base, allow_absolute_paths)?;
        }
        for source in dlq.per_source.values() {
            if let Some(path) = &source.path {
                insert_attempt_root(&mut roots, path, pipeline_base, allow_absolute_paths)?;
            }
        }
    }
    if let Some(spool) = local_spool_dir {
        let root = clinker_plan::security::validate_path(std::path::Path::new("."), spool, false)
            .map_err(|diagnostic| AttemptCommandError::new(diagnostic.message))?;
        roots.insert(root.as_path().to_path_buf(), root);
    }
    let roots = roots.into_values().collect::<Vec<_>>();
    receipt
        .authenticate_roots(&roots)
        .map_err(attempt_query_error)?;
    Ok(roots)
}

fn workspace_pipeline_display(pipeline: &std::path::Path) -> Result<String, AttemptCommandError> {
    if pipeline.is_absolute()
        || pipeline.components().any(|component| {
            matches!(
                component,
                std::path::Component::ParentDir
                    | std::path::Component::RootDir
                    | std::path::Component::Prefix(_)
            )
        })
    {
        return Err(AttemptCommandError::new(
            "pipeline must be a traversal-free workspace-relative .yaml or .yml path",
        ));
    }
    let display = pipeline.to_string_lossy();
    if display.is_empty()
        || display.contains(['\\', '\0', '\n', '\r'])
        || !(display.ends_with(".yaml") || display.ends_with(".yml"))
    {
        return Err(AttemptCommandError::new(
            "pipeline must be a traversal-free workspace-relative .yaml or .yml path",
        ));
    }
    Ok(display.into_owned())
}

fn validate_execution_selector(execution_id: &str) -> Result<(), AttemptCommandError> {
    let valid = execution_id.len() == 36
        && execution_id
            .bytes()
            .enumerate()
            .all(|(index, byte)| match index {
                8 | 13 | 18 | 23 => byte == b'-',
                _ => byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase(),
            });
    if valid {
        Ok(())
    } else {
        Err(AttemptCommandError::new(
            "--execution-id must be a canonical lowercase UUID",
        ))
    }
}

fn observed_unix_ms() -> Result<u64, AttemptCommandError> {
    let duration = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_err(|_| AttemptCommandError::new("system clock is earlier than the Unix epoch"))?;
    u64::try_from(duration.as_millis())
        .map_err(|_| AttemptCommandError::new("system clock exceeds the supported range"))
}

fn decode_attempt_continuation(
    continuation: Option<&str>,
) -> Result<Option<clinker_exec::output::attempt::AttemptContinuation>, AttemptCommandError> {
    continuation
        .map(|value| {
            clinker_exec::output::attempt::AttemptContinuation::from_bytes(value.as_bytes())
                .map_err(|error| {
                    AttemptCommandError::new(format!("invalid --continuation: {error}"))
                })
        })
        .transpose()
}

fn encode_attempt_continuation(
    continuation: Option<&clinker_exec::output::attempt::AttemptContinuation>,
) -> Result<Option<String>, AttemptCommandError> {
    continuation
        .map(|continuation| {
            let bytes = continuation.to_bytes().map_err(attempt_query_error)?;
            String::from_utf8(bytes)
                .map_err(|_| AttemptCommandError::new("attempt continuation is not valid UTF-8"))
        })
        .transpose()
}

fn purge_resume_command(args: &AttemptsPurgeArgs, pipeline: &str, continuation: &str) -> String {
    render_attempt_command(&purge_resume_argv(args, pipeline, continuation))
}

fn purge_resume_argv(args: &AttemptsPurgeArgs, pipeline: &str, continuation: &str) -> Vec<String> {
    let mut argv = vec![
        "clinker".to_owned(),
        "attempts".to_owned(),
        "purge".to_owned(),
        pipeline.to_owned(),
    ];
    match args.execution_id.as_deref() {
        Some(execution_id) => {
            argv.push("--execution-id".to_owned());
            argv.push(execution_id.to_owned());
        }
        None => argv.push("--expired".to_owned()),
    }
    if args.execute {
        argv.push("--execute".to_owned());
    }
    argv.extend(attempt_identity_argv(&args.identity));
    argv.push("--continuation".to_owned());
    argv.push(continuation.to_owned());
    argv
}

pub(super) fn render_attempt_command(argv: &[String]) -> String {
    argv.iter()
        .map(|argument| quote_attempt_argument(argument))
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(not(windows))]
fn quote_attempt_argument(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-'))
    {
        return value.to_owned();
    }
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('\'');
    for character in value.chars() {
        if character == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(character);
        }
    }
    quoted.push('\'');
    quoted
}

#[cfg(windows)]
fn quote_attempt_argument(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'/' | b'.' | b'_' | b'-'))
    {
        return value.to_owned();
    }
    quote_windows_argument(value)
}

#[cfg_attr(not(windows), allow(dead_code))]
pub(super) fn quote_windows_argument(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('"');
    let mut backslashes = 0_usize;
    for character in value.chars() {
        match character {
            '\\' => backslashes += 1,
            '"' => {
                for _ in 0..backslashes {
                    quoted.push('\\');
                    quoted.push('\\');
                }
                quoted.push('\\');
                quoted.push('"');
                backslashes = 0;
            }
            _ => {
                for _ in 0..backslashes {
                    quoted.push('\\');
                }
                backslashes = 0;
                quoted.push(character);
            }
        }
    }
    for _ in 0..backslashes {
        quoted.push('\\');
        quoted.push('\\');
    }
    quoted.push('"');
    quoted
}

fn attempt_query_error(error: clinker_exec::output::attempt::AttemptError) -> AttemptCommandError {
    AttemptCommandError::new(error.to_string())
}

fn root_has_debt(root: &AttemptRootView) -> bool {
    !root.cleanup_debt.is_empty()
        || root
            .attempts
            .iter()
            .any(|attempt| !attempt.cleanup_debt.is_empty())
        || root.continuation.is_some()
}

fn sanitize_attempt_path(path: &std::path::Path, workspace_root: &std::path::Path) -> String {
    let Ok(relative) = path.strip_prefix(workspace_root) else {
        return "<redacted-outside-workspace>".to_owned();
    };
    let mut sanitized = PathBuf::new();
    for component in relative.components() {
        let text = component.as_os_str().to_string_lossy();
        let lowercase = text.to_ascii_lowercase();
        if [
            "secret",
            "token",
            "password",
            "credential",
            "apikey",
            "api_key",
        ]
        .iter()
        .any(|marker| lowercase.contains(marker))
        {
            sanitized.push("<redacted>");
        } else {
            sanitized.push(component.as_os_str());
        }
    }
    if sanitized.as_os_str().is_empty() {
        ".".to_owned()
    } else {
        sanitized.to_string_lossy().into_owned()
    }
}

fn attempt_state_name(state: clinker_exec::output::attempt::AttemptState) -> &'static str {
    use clinker_exec::output::attempt::AttemptState;
    match state {
        AttemptState::Staging => "staging",
        AttemptState::Ready => "ready",
        AttemptState::Publishing => "publishing",
        AttemptState::Complete => "complete",
        AttemptState::Incomplete => "incomplete",
        AttemptState::Abandoned => "abandoned",
    }
}

fn cleanup_disposition_name(
    disposition: clinker_exec::output::attempt::CleanupDisposition,
) -> &'static str {
    use clinker_exec::output::attempt::CleanupDisposition;
    match disposition {
        CleanupDisposition::Removed => "removed",
        CleanupDisposition::AlreadyAbsent => "already_absent",
        CleanupDisposition::Kept => "kept",
    }
}

fn purge_disposition_name(
    disposition: clinker_exec::output::attempt::PurgeDisposition,
) -> &'static str {
    use clinker_exec::output::attempt::PurgeDisposition;
    match disposition {
        PurgeDisposition::Removed => "removed",
        PurgeDisposition::AlreadyAbsent => "already_absent",
        PurgeDisposition::Kept => "kept",
        PurgeDisposition::Partial => "partial",
    }
}

fn cleanup_debt_kind_name(kind: clinker_exec::output::attempt::CleanupDebtKind) -> &'static str {
    use clinker_exec::output::attempt::CleanupDebtKind;
    match kind {
        CleanupDebtKind::EntryBudget => "entry_budget",
        CleanupDebtKind::ByteBudget => "byte_budget",
        CleanupDebtKind::TimeBudget => "time_budget",
        CleanupDebtKind::MonotonicClock => "monotonic_clock",
        CleanupDebtKind::LiveAttempt => "live_attempt",
        CleanupDebtKind::InvalidOwnership => "invalid_ownership",
        CleanupDebtKind::InvalidManifest => "invalid_manifest",
        CleanupDebtKind::UnknownChild => "unknown_child",
        CleanupDebtKind::UnsafeEntry => "unsafe_entry",
        CleanupDebtKind::ClockAmbiguous => "clock_ambiguous",
        CleanupDebtKind::Operational => "operational",
        CleanupDebtKind::Interrupted => "interrupted",
    }
}

fn failure_code_for_debt(kind: clinker_exec::output::attempt::CleanupDebtKind) -> &'static str {
    use clinker_exec::output::attempt::CleanupDebtKind;
    match kind {
        CleanupDebtKind::InvalidManifest => "attempt.retention.manifest_invalid",
        CleanupDebtKind::LiveAttempt => "attempt.retention.live",
        CleanupDebtKind::MonotonicClock | CleanupDebtKind::ClockAmbiguous => {
            "attempt.retention.clock_ambiguous"
        }
        CleanupDebtKind::EntryBudget
        | CleanupDebtKind::ByteBudget
        | CleanupDebtKind::TimeBudget
        | CleanupDebtKind::Interrupted => "attempt.retention.budget_exhausted",
        CleanupDebtKind::Operational => "attempt.retention.cleanup_failed",
        CleanupDebtKind::InvalidOwnership
        | CleanupDebtKind::UnknownChild
        | CleanupDebtKind::UnsafeEntry => "attempt.retention.ownership_refused",
    }
}
