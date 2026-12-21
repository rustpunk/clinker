use std::process::ExitCode;

use clap::Parser;

// Re-exports consumed by `crate::lineage::emit` via `use crate::*;`.
#[cfg(feature = "lineage")]
use clinker_plan::error::PipelineError;
#[cfg(feature = "lineage")]
use lifecycle::{RunLifecycleSnapshot, RunLifecycleStartFacts, RunTerminalOutcome};
#[cfg(feature = "lineage")]
use std::path::PathBuf;

mod capability;
mod cli;
pub mod credential_profile;
mod guess;
mod lifecycle;
mod lineage;
mod machine;
mod observability;
mod refactor;

use machine::MachineEmitter;

// Preserve crate-root CLI types and helpers referenced by sibling modules
// (`machine`, `guess`, `refactor`, `capability`, and `lineage::emit`).
pub use cli::args::*;
use cli::attempts::run_attempts;
pub(crate) use cli::channels::{catalog_pipeline_id, diag_message, run_channels_lint};
use cli::channels::{run_channels_group_members, run_channels_label_set, run_channels_resolve};
use cli::config_cmd::run_config;
#[cfg(any(not(feature = "otlp"), feature = "lineage"))]
pub(crate) use cli::diagnostics::observability_configuration_error;
#[cfg(feature = "lineage")]
use cli::diagnostics::observability_delivery_error;
pub(crate) use cli::diagnostics::resolve_compile_anchor;
use cli::diagnostics::{
    AlreadyReported, classify_pipeline_error, is_explicit_cancellation, pipeline_error_exit_code,
    render_pipeline_error,
};
use cli::explain::run_explain;
use cli::run::{run, run_metrics};

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(error) => {
            let exit_code = if error.use_stderr() {
                1
            } else {
                u8::try_from(error.exit_code()).unwrap_or(1)
            };
            let _ = error.print();
            if std::env::args_os().any(|arg| {
                arg == "--error-threshold"
                    || arg
                        .to_str()
                        .is_some_and(|value| value.starts_with("--error-threshold="))
            }) {
                eprintln!(
                    "Correction: configure `error_handling.type_error_threshold` in pipeline YAML:\nerror_handling:\n  type_error_threshold: 0.05"
                );
            }
            return ExitCode::from(exit_code);
        }
    };

    match &cli.command {
        Commands::Run(args) => {
            let filter = tracing_subscriber::filter::LevelFilter::from(args.log_level);
            // Diagnostics move to stderr exactly when standard output is
            // carrying data a consumer parses: the machine stream, a lineage
            // export addressed to `-`, or an explain document in one of the
            // machine-readable formats. Human-formatted log lines written into
            // any of those corrupt the feed. Everywhere else they stay on
            // stdout, where the run's own completion summary is reported and
            // where callers already expect to read it.
            let stdout_carries_data = args.machine.is_some()
                || (args.dry_run_n.is_some() && args.dry_run_output.is_none())
                || matches!(args.explain, Some(ExplainFormat::Json | ExplainFormat::Dot))
                || [args.lineage.as_deref(), args.lineage_events.as_deref()]
                    .into_iter()
                    .flatten()
                    .any(|path| path.as_os_str() == std::ffi::OsStr::new("-"));
            if stdout_carries_data {
                tracing_subscriber::fmt()
                    .with_max_level(filter)
                    .with_writer(std::io::stderr)
                    .with_ansi(false)
                    .init();
            } else {
                tracing_subscriber::fmt().with_max_level(filter).init();
            }

            // Install the process-wide SIGINT/SIGTERM handler before the
            // run starts so an interrupt during a long pipeline trips the
            // run's shutdown token. Every caller observes the first result.
            if let Err(e) = clinker_exec::pipeline::shutdown::install_signal_handler() {
                // Nothing has been read, written, or staged at this point, and
                // the run refuses to start one it could not later cancel. The
                // status is 4 and the environment is what has to change:
                // another handler already owns these signals, or a sandbox
                // policy refuses them.
                //
                // Nothing is announced either. A `started` record would claim
                // a run that never began, and the protocol's own rule is that
                // this refusal leaves no trace at all -- so the supervisor
                // learns of it from the exit status and stderr, which is why
                // the status is a distinct one.
                eprintln!(
                    "clinker: failed to install signal handler: {e}. Correction: run clinker as the process that owns SIGINT and SIGTERM, or relax the sandbox policy that refuses them"
                );
                return ExitCode::from(4);
            }

            let machine = match MachineEmitter::admit(args) {
                Ok(machine) => machine,
                Err(message) => {
                    eprintln!("clinker: {message}");
                    return ExitCode::from(1);
                }
            };
            // A required lifecycle record the supervisor will never see, at a
            // point where nothing has been published. That is the documented
            // 130: the run refuses to publish an outcome it cannot report, and
            // the attempt's final paths are unchanged. Reporting infrastructure
            // here instead would make a supervisor classify one condition two
            // ways depending only on which record happened to fail first.
            if let Some(emitter) = machine.as_ref()
                && let Err(error) = emitter.emit_started()
            {
                eprintln!("clinker: cannot write machine protocol: {error}");
                return ExitCode::from(130);
            }
            if let Some(emitter) = machine.as_ref()
                && let Err(error) = emitter.emit_progress_transition("planning")
            {
                eprintln!("clinker: cannot write machine protocol: {error}");
                return ExitCode::from(130);
            }

            // The executor is fully synchronous — call it directly.
            match run(args, machine.as_ref()) {
                Ok(code) => {
                    if let Some(emitter) = machine.as_ref()
                        && let Err(error) = emitter.emit_completed(code)
                    {
                        eprintln!("clinker: cannot write machine terminal event: {error}");
                        // A run that concluded 130 published nothing, and an
                        // unwritable terminal does not change that. A run that
                        // did publish cannot be relabelled a cancellation, so
                        // there the unreportable terminal is infrastructure.
                        return ExitCode::from(if code == 130 { 130 } else { 4 });
                    }
                    ExitCode::from(code)
                }
                Err(e) => {
                    let exit_code = pipeline_error_exit_code(&e);
                    if let Some(emitter) = machine.as_ref() {
                        let terminal_result = if is_explicit_cancellation(&e) {
                            emitter.emit_completed(exit_code)
                        } else {
                            emitter.emit_failed(exit_code, &classify_pipeline_error(&e))
                        };
                        if let Err(error) = terminal_result {
                            eprintln!("clinker: cannot write machine terminal event: {error}");
                        }
                    }
                    let resolved_env = args
                        .env
                        .clone()
                        .or_else(|| std::env::var("CLINKER_ENV").ok());
                    let mut extra_vars: Vec<(&str, &str)> = Vec::new();
                    if let Some(ref env_name) = resolved_env {
                        extra_vars.push(("CLINKER_ENV", env_name.as_str()));
                    }
                    render_pipeline_error(&e, &args.config, &extra_vars);
                    ExitCode::from(exit_code)
                }
            }
        }
        Commands::Guess(args) => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .with_writer(std::io::stderr)
                .with_ansi(false)
                .init();
            if let Err(error) = clinker_exec::pipeline::shutdown::install_signal_handler() {
                eprintln!(
                    "clinker guess error: cannot install signal handler: {error}. Correction: run clinker as the process that owns SIGINT and SIGTERM, or relax the sandbox policy that refuses them"
                );
                return ExitCode::from(4);
            }
            match guess::run(args) {
                Ok(code) => ExitCode::from(code),
                Err(error) => {
                    eprintln!("clinker guess error: {error}");
                    ExitCode::from(error.exit_code())
                }
            }
        }
        Commands::Metrics { subcommand } => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .init();
            match run_metrics(subcommand) {
                Ok(()) => ExitCode::SUCCESS,
                Err(e) => {
                    eprintln!("clinker metrics error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Attempts { subcommand } => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .init();
            match run_attempts(subcommand) {
                Ok(code) => ExitCode::from(code),
                Err(error) => {
                    eprintln!("clinker attempts error: {error}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Explain(args) => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .init();
            match run_explain(args) {
                Ok(()) => ExitCode::SUCCESS,
                // A plan diagnostic has already been rendered in full; saying
                // it again in one flat line would bury the report above it.
                Err(e) if e.is::<AlreadyReported>() => ExitCode::FAILURE,
                Err(e) => {
                    eprintln!("clinker explain error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Channels { subcommand } => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .init();
            let result = match subcommand {
                ChannelsCommands::Resolve(args) => run_channels_resolve(args),
                ChannelsCommands::Lint(args) => run_channels_lint(args),
                ChannelsCommands::Group {
                    subcommand: GroupCommands::Members(args),
                } => run_channels_group_members(args),
                ChannelsCommands::Label {
                    subcommand: LabelCommands::Set(args),
                } => run_channels_label_set(args),
            };
            match result {
                Ok(code) => ExitCode::from(code),
                // A plan diagnostic has already been rendered in full; saying
                // it again in one flat line would bury the report above it.
                Err(e) if e.is::<AlreadyReported>() => ExitCode::FAILURE,
                Err(e) => {
                    eprintln!("clinker channels error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Refactor { subcommand } => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .init();
            let result = match subcommand {
                RefactorCommands::RenameNode(args) => refactor::run_rename_node(args),
            };
            match result {
                Ok(code) => ExitCode::from(code),
                Err(e) => {
                    eprintln!("clinker refactor error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Config(args) => {
            tracing_subscriber::fmt()
                .with_max_level(tracing_subscriber::filter::LevelFilter::WARN)
                .init();
            match run_config(args) {
                Ok(code) => ExitCode::from(code),
                Err(e) => {
                    eprintln!("clinker config error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
