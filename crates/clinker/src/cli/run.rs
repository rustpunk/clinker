use clinker_core_types::{FailureClassification, QuoteName};
use clinker_exec::executor::PipelineExecutor;
use clinker_exec::metrics::{self, ExecutionMetrics};
use clinker_plan::error::PipelineError;

use crate::capability;
use crate::credential_profile;
use crate::lifecycle::{
    RunCorrelationIdentity, RunCountFacts, RunLifecycleFacts, RunTerminalOutcome,
};
use crate::lineage::*;
use crate::machine::MachineEmitter;
use crate::observability;

use super::args::{ExplainFormat, MetricsCommands, RunArgs};
use super::channels::catalog_pipeline_id;
#[cfg(feature = "otlp")]
use super::diagnostics::observability_delivery_error;
use super::diagnostics::{
    PublicationFailureKind, RunAttemptAbandonGuard, abort_on_overlay_errors,
    classify_pipeline_error, finish_otlp_delivery, insert_publication_root,
    lifecycle_admission_error, lifecycle_error, normalize_cancelled_run_error,
    observability_configuration_error, overlay_contributed, plan_diagnostics,
    plan_line_anchors_trusted, publication_error_category, publication_failure_diagnostic,
    render_plan_diagnostics, resolve_compile_anchor, resolve_overlay_config_before_compile,
    run_terminal_outcome, run_unix_ms, staging_error, storage_config_error,
    storage_validation_error, unreportable_outcome_error,
};
use super::explain::{
    build_storage_summary_json, cap_headroom_explain, overlay_summary, print_resolved_outputs,
    staging_plan_explain,
};

/// Cloneable handle to the one explicit preview destination.
///
/// Multiple terminal nodes may format into the preview stream, but no handle
/// points at an authored output path. The mutex is bounded run state (one
/// writer regardless of input volume) and serialization keeps preview bytes in
/// deterministic dispatch order.
#[derive(Clone)]
struct SharedPreviewWriter(std::sync::Arc<std::sync::Mutex<Box<dyn std::io::Write + Send>>>);

impl std::io::Write for SharedPreviewWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .flush()
    }
}

fn preview_writer_registry(
    destination: Option<&std::path::Path>,
    config: &clinker_plan::config::PipelineConfig,
    dag: &clinker_plan::plan::execution::ExecutionPlanDag,
    source_files: &std::collections::HashMap<String, Vec<std::path::PathBuf>>,
) -> Result<clinker_exec::executor::WriterRegistry, PipelineError> {
    let destination: Box<dyn std::io::Write + Send> = match destination {
        Some(path) => Box::new(std::fs::File::create(path).map_err(PipelineError::Io)?),
        None => Box::new(std::io::stdout()),
    };
    let shared = SharedPreviewWriter(std::sync::Arc::new(std::sync::Mutex::new(destination)));
    let mut single = std::collections::HashMap::new();
    let mut fan_out = std::collections::HashMap::new();
    for output in config.sink_configs() {
        if output_is_fan_out(dag, &output.name) {
            let upstream = upstream_source_for_output(dag, &output.name);
            let mut per_file = std::collections::HashMap::new();
            for path in upstream
                .as_ref()
                .and_then(|source| source_files.get(source))
                .into_iter()
                .flatten()
            {
                per_file.insert(
                    std::sync::Arc::from(path.to_string_lossy().into_owned()),
                    Box::new(shared.clone()) as Box<dyn std::io::Write + Send>,
                );
            }
            fan_out.insert(output.name.clone(), per_file);
        } else {
            single.insert(
                output.name.clone(),
                Box::new(shared.clone()) as Box<dyn std::io::Write + Send>,
            );
        }
    }
    Ok(clinker_exec::executor::WriterRegistry {
        single,
        fan_out,
        fan_out_paths: std::collections::HashMap::new(),
        output_staging: Default::default(),
        auto_commit_staged: false,
        // Preview publishes nothing, dead letters included; the exit code
        // reads the report's counters.
        dlq_sink: Some(std::sync::Arc::new(clinker_exec::dlq::DiscardingDlqSink)),
    })
}

pub(crate) fn run(args: &RunArgs, machine: Option<&MachineEmitter>) -> Result<u8, PipelineError> {
    // Resolve CLINKER_ENV without mutating process environment state.
    let resolved_env = args
        .env
        .clone()
        .or_else(|| std::env::var("CLINKER_ENV").ok());
    let mut extra_vars: Vec<(&str, &str)> = Vec::new();
    if let Some(ref env_name) = resolved_env {
        extra_vars.push(("CLINKER_ENV", env_name.as_str()));
    }

    // Resolve workspace_root and pipeline_dir ONCE at the entry point so
    // `compile()` never touches the process CWD. The invariant the compile
    // context must uphold is `workspace_root.join(pipeline_dir) ==` the
    // pipeline file's directory — that reconstructed directory is the
    // anchor every relative source `path:` resolves against, and it MUST
    // equal the runtime discovery anchor (`args.config.parent()` below at
    // the reader-registry build) so a file-size estimate computed at compile
    // time names the same bytes the run actually reads.
    let (workspace_root, pipeline_dir) =
        resolve_compile_anchor(&args.config, args.base_dir.as_deref());

    // Workspace `[storage]` config (clinker.toml at the workspace root).
    // The comprehensive run-startup validation (spill/staging filesystem-type
    // rejections, staging same-device, spill == staging, free-space preflight)
    // runs once on the run path below via `validate_storage_config`, after the
    // plan compiles and the source file set is discovered, and before any
    // source-ingest thread spawns. The lighter `spill.resolve()` here checks
    // only that a configured spill dir exists and is writable; it serves the
    // plan-only `--explain` display path (which never ingests, so the
    // filesystem-class rejections do not apply) and seeds the run path with the
    // same resolved root the validator re-derives.
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(storage_config_error)?;
    let observability_policy = clinker_toml
        .resolve_observability(None)
        .map_err(observability_configuration_error)?;
    capability::check_observability(&observability_policy)?;
    #[cfg(feature = "otlp")]
    let mut otlp_runtime = observability::OtlpRuntimeBundle::admit(&observability_policy)
        .map_err(observability_configuration_error)?;
    // Every statement below that names `clinker_lineage` is gated the same way
    // and for the same reason: `capability::check_lineage_requested` has
    // already refused `--lineage` and `--lineage-events` in a build without the
    // feature, so in that build these conditions are all statically false.
    #[cfg(feature = "lineage")]
    let lineage_configuration = if args.lineage.is_some() || args.lineage_events.is_some() {
        Some(resolve_cli_lineage_configuration(&observability_policy)?)
    } else {
        None
    };
    let group_layout = clinker_toml.group.clone();
    let catalog_config = clinker_toml.catalog.clone();
    let storage_config = clinker_toml.storage;
    let spill_root_dir = storage_config
        .spill
        .resolve()
        .map_err(storage_config_error)?;
    // Cumulative disk-spill quota (`storage.spill.disk_cap_bytes`). `None`
    // leaves the run's spill budget unlimited, the historical default; a
    // configured cap is folded into the arbitrator so a run that fills the
    // spill volume aborts with a dedicated cap diagnostic instead of an
    // out-of-memory message (the duckdb/duckdb#14142 trap).
    let spill_disk_cap_bytes = storage_config.spill.disk_cap();

    // Workspace `[storage.staging]` policy. Off by default; when enabled it
    // copies matched source files to a local volume before the run reads them.
    // Validated below against the discovered file set by
    // `validate_storage_config`, then driven per file by the staging-copy
    // engine at reader-open: a matched file is copied to a stable
    // content-addressed path under the staging root (`<source_id>.staged` plus a
    // `<source_id>.manifest.json` sidecar), single-pass BLAKE3 verify + atomic
    // publish, and the reader opens the local copy. The flat content-addressed
    // layout lets a later run reuse a still-fresh prior copy instead of
    // re-copying it per run.
    let staging_policy = storage_config.staging.clone();

    // Anchor for plan-derived lineage (--lineage): the pipeline file's directory,
    // i.e. the `workspace_root.join(pipeline_dir)` the compile context
    // reconstructs and against which relative source/output `path:` strings
    // resolve — so dataset names name the same bytes a run reads/writes. Both
    // halves are moved into `compile_ctx` next, so capture the join now.
    #[cfg(feature = "lineage")]
    let lineage_base_dir = workspace_root.join(&pipeline_dir);

    // Resolve the channel/group overlay stack (op stream + config/vars clobber +
    // per-source patches) before loading the pipeline config, so the resolved
    // `sources:` patches can be applied to the parsed config pre-compile. A
    // `--channel <id>` selects a tenant by computed path (its manifest labels
    // drive selector-derived group membership); `--group <name>` force-includes
    // a group regardless of selector. An empty request (no channel, no groups)
    // resolves to nothing, keeping a plain run byte-identical.
    // Strip the full `.comp.yaml` / `.yaml` suffix (not just the last extension)
    // so a composition target `score.comp.yaml` resolves to the bare stem the
    // discovery layer expects — matching `channels resolve` / `channels lint`.
    let overlay_resolution = if args.channel.is_none() && args.groups.is_empty() {
        None
    } else {
        let catalog =
            clinker_plan::resources::WorkspaceCatalog::load(&workspace_root, &catalog_config)
                .map_err(|error| {
                    PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                        error.to_string(),
                    ))
                })?;
        let pipeline_id = catalog_pipeline_id(&workspace_root, &catalog_config, &args.config)
            .map_err(|error| {
                PipelineError::Config(clinker_plan::config::ConfigError::Validation(error))
            })?;
        Some(
            clinker_channel::resolve_target_channel(
                &workspace_root,
                &catalog,
                &group_layout,
                &pipeline_id,
                args.channel.as_deref(),
                &args.groups,
                !args.no_auto_groups,
            )
            .map_err(|e| {
                PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
                    "overlay resolution failed: {e}"
                )))
            })?,
        )
    };
    if let Some(res) = &overlay_resolution
        && !args.quiet
        && !res.is_empty()
    {
        eprintln!("clinker: applied overlay — {}", overlay_summary(res));
    }

    // Apply the resolved channel's per-source config patches (schema /
    // multi-value / options) to the parsed config before it is validated and
    // compiled, so every run path — normal run, `--explain`, and `--lineage` —
    // observes the patched shape. An absent channel (or one whose per-target
    // overlay declares no `sources:` block) is an empty map, making this
    // equivalent to a plain validated load.
    let empty_patches = indexmap::IndexMap::new();
    let source_patches = overlay_resolution
        .as_ref()
        .and_then(|res| res.source_patches())
        .unwrap_or(&empty_patches);
    let mut pipeline_config = clinker_plan::config::load_config_with_vars_and_patches(
        &args.config,
        &extra_vars,
        source_patches,
    )
    .map_err(PipelineError::Config)?;
    apply_cli_force_policy(&mut pipeline_config, args.force);
    // Before the plan compiles, before any source is discovered, and before a
    // byte is staged: a construct this build cannot carry out is refused while
    // there is still nothing to unpick.
    capability::check_pipeline(&pipeline_config)?;
    capability::check_lineage_requested(args.lineage.is_some() || args.lineage_events.is_some())?;

    // A `--memory-limit` flag overrides the pipeline's `memory.limit`, matching
    // the documented CLI-wins precedence. The flag is validated at the boundary,
    // before it can reach the plan: only a valid budget is injected, so a
    // malformed value fails loudly (naming the flag) instead of parsing to the
    // default downstream and silently shrinking a larger configured budget. An
    // absent flag — or an empty/whitespace-only value, as an ops wrapper produces
    // when it forwards an unset variable — resolves to `None`, leaving the YAML
    // value untouched (the arbitrator's own 512 MiB default still applies when
    // the YAML is silent too), so it never clobbers a configured budget. The
    // executor recomputes the byte budget from the injected string through the
    // identical grammar, so the validated verdict, not the byte count, matters here.
    if let Some(limit) = args
        .resolved_memory_limit()
        .map_err(PipelineError::Config)?
    {
        pipeline_config.pipeline.memory.limit = Some(limit);
        pipeline_config.memory_limit_source = clinker_plan::config::MemoryLimitSource::CliFlag;
    }

    // Every run mode needs a primary source identity. Reject an empty
    // top-level pipeline through the normal diagnostic path instead of letting
    // the runtime setup below panic. This is config inspection only: it does
    // not discover or open the source.
    if pipeline_config.source_configs().next().is_none() {
        return Err(PipelineError::Config(
            clinker_plan::config::ConfigError::Validation(
                "pipeline must declare at least one source node".to_string(),
            ),
        ));
    }
    let run_policy = resolve_run_policy(args, &pipeline_config);

    let mut compile_ctx =
        clinker_plan::config::CompileContext::with_pipeline_dir(workspace_root, pipeline_dir);
    compile_ctx.allow_absolute_paths = args.allow_absolute_paths;
    let clinker_plan::resources::CompositionDiscovery {
        fields: cxl_fields,
        identities: composition_body_identities,
    } = clinker_plan::resources::collect_cxl_fields_with_composition_identities(
        &pipeline_config.nodes,
        compile_ctx.workspace_root(),
        &compile_ctx.pipeline_dir,
    )
    .map_err(|error| {
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(
            error.to_string(),
        ))
    })?;
    compile_ctx.composition_body_identities = composition_body_identities;
    let direct_imports =
        clinker_plan::resources::collect_direct_imports(&cxl_fields).map_err(|error| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                error.to_string(),
            ))
        })?;
    if !direct_imports.is_empty() {
        let catalog = clinker_plan::resources::WorkspaceCatalog::load(
            compile_ctx.workspace_root(),
            &catalog_config,
        )
        .map_err(|error| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                error.to_string(),
            ))
        })?;
        let rules_root = catalog
            .select_rules_root(
                args.rules_path.as_deref(),
                pipeline_config
                    .pipeline
                    .rules_path
                    .as_deref()
                    .map(std::path::Path::new),
            )
            .map_err(|error| {
                PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                    error.to_string(),
                ))
            })?;
        compile_ctx.cxl_modules = clinker_plan::resources::compile_module_closure(
            &catalog,
            &rules_root,
            &direct_imports,
            clinker_plan::resources::ModuleLimits::default(),
        )
        .map_err(|error| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                error.to_string(),
            ))
        })?;
    }
    if let Some(res) = &overlay_resolution {
        compile_ctx.overlay_ops = res.op_stream().to_vec();
    }

    // Run identity values flow through Output path templates and the
    // provenance sidecar. Generated before --explain so resolved-path
    // summaries match the values the actual run would use. The id pair
    // re-rolls per invocation; consumers correlate runs via batch_id.
    let execution_id = machine.map_or_else(
        || uuid::Uuid::now_v7().to_string(),
        |emitter| emitter.execution_id(),
    );
    let batch_id = machine.map_or_else(|| args.resolved_batch_id(), |emitter| emitter.batch_id());
    let correlation_identity = RunCorrelationIdentity::new(batch_id.clone(), execution_id.clone())
        .map_err(lifecycle_admission_error)?;
    let pipeline_hash = pipeline_config.source_hash;
    let timestamp_str = chrono::Utc::now().format("%Y-%m-%dT%H-%M-%SZ").to_string();
    let mut source_name_by_node: std::collections::HashMap<String, String> =
        std::collections::HashMap::new();
    for src in pipeline_config.source_configs() {
        if !src.transport.is_file() {
            // A network source has no file path. Resolve `{source_file}`
            // to the same stable synthetic id the executor stamps on each
            // record (`<source:NAME>`) so fan-out templates render a
            // deterministic, source-identifying token instead of an empty
            // stem.
            source_name_by_node.insert(src.name.clone(), format!("<source:{}>", src.name));
        } else if let Some(stem) = std::path::Path::new(src.path_str())
            .file_stem()
            .and_then(|s| s.to_str())
        {
            source_name_by_node.insert(src.name.clone(), stem.to_string());
        }
    }
    let source_name_default: Option<String> =
        pipeline_config.source_configs().next().and_then(|s| {
            if !s.transport.is_file() {
                Some(format!("<source:{}>", s.name))
            } else {
                std::path::Path::new(s.path_str())
                    .file_stem()
                    .and_then(|st| st.to_str().map(|s| s.to_string()))
            }
        });
    let template_ctx = clinker_plan::config::path_template::TemplateContext {
        source_name_default: source_name_default.as_deref(),
        source_name_by_node: source_name_by_node.clone(),
        channel: overlay_resolution.as_ref().and_then(|r| r.channel_id()),
        pipeline_hash,
        timestamp: Some(&timestamp_str),
        execution_id: Some(&execution_id),
        batch_id: Some(&batch_id),
        n: None,
        unique_suffix_width: 0,
    };
    // --lineage names output datasets from the pipeline's declared output paths,
    // so snapshot the config before per-run tokens ({execution_id}/{timestamp}/…)
    // are baked into them just below; the export compiles from this snapshot to
    // keep dataset names reproducible across runs of the same pipeline.
    #[cfg(feature = "lineage")]
    let lineage_config = args.lineage.as_ref().map(|_| pipeline_config.clone());
    clinker_plan::config::path_template::resolve_output_path_templates_in_place(
        &mut pipeline_config,
        &template_ctx,
    )
    .map_err(PipelineError::Config)?;

    // The resolved-outputs preamble is human-readable text decoration. The
    // text explain and the compile-validation dry run want it; the JSON and
    // DOT explain formats are machine-consumed, so emitting a non-JSON / non-
    // DOT preamble to stdout would make their output unparseable (the JSON
    // form exists precisely so downstream tooling can read the plan and the
    // storage summary without parsing prose).
    let preamble_wanted = match args.explain {
        Some(ExplainFormat::Text) => true,
        Some(ExplainFormat::Json) | Some(ExplainFormat::Dot) => false,
        None => args.dry_run && args.dry_run_n.is_none(),
    };
    if preamble_wanted {
        print_resolved_outputs(&pipeline_config);
    }

    if let Some(format) = args.explain {
        let mut effective_compile_ctx = compile_ctx.clone();
        if let Some(res) = &overlay_resolution {
            resolve_overlay_config_before_compile(
                &pipeline_config,
                &mut effective_compile_ctx,
                res,
            )?;
        }
        let anchors_trusted =
            plan_line_anchors_trusted(overlay_contributed(overlay_resolution.as_ref()));
        let (mut compiled_plan, warnings) = pipeline_config
            .compile_with_diagnostics(&effective_compile_ctx)
            .map_err(|d| plan_diagnostics(d, anchors_trusted))?;
        if !warnings.is_empty() {
            render_plan_diagnostics(&warnings, &args.config, &extra_vars, anchors_trusted);
        }
        let effective_runtime_variables = if let Some(res) = &overlay_resolution {
            let overlay = res.apply_config_and_vars(&mut compiled_plan, &pipeline_config);
            abort_on_overlay_errors(&overlay)?;
            clinker_plan::plan::EffectiveRuntimeVariables {
                static_vars: overlay.static_vars,
                pipeline_vars: overlay.pipeline_vars,
                source_vars: overlay.source_vars,
                record_vars: overlay.record_vars,
            }
        } else {
            clinker_plan::plan::EffectiveRuntimeVariables::default()
        };
        if let Some(emitter) = machine {
            let fingerprint = compiled_plan
                .semantic_fingerprint_with_runtime_variables(&effective_runtime_variables)
                .map_err(|error| PipelineError::Internal {
                    op: "machine semantic fingerprint",
                    node: "pipeline".to_owned(),
                    detail: error.to_string(),
                })?;
            emitter
                .emit_plan_resolved(fingerprint)
                .map_err(PipelineError::Io)?;
        }
        let dag = compiled_plan.dag();
        let statistics = compiled_plan.statistics();
        match format {
            ExplainFormat::Text => {
                print!(
                    "{}",
                    dag.explain_text_with_statistics(&pipeline_config, statistics)
                );
                // Resolved spill root: the directory under which the per-run
                // `clinker-spill-*` directory is created. Shows the configured
                // `storage.spill.dir` when set, the OS temp dir otherwise, so
                // an operator can confirm where blocking operators will spill
                // before committing to the run.
                let spill_root_display = spill_root_dir.clone().unwrap_or_else(std::env::temp_dir);
                let spill_root_source = if spill_root_dir.is_some() {
                    "storage.spill.dir"
                } else {
                    "OS temp dir (default)"
                };
                println!(
                    "Spill root: {} [{}]",
                    spill_root_display.display(),
                    spill_root_source
                );
                // Resolved disk-spill cap: the cumulative on-disk spill budget
                // (`storage.spill.disk_cap_bytes`), or unlimited when unset. An
                // operator can confirm the cap before a run that might fill the
                // spill volume — a cap hit aborts with E320, distinct from an
                // out-of-memory (E310) or a full volume (E321).
                match spill_disk_cap_bytes {
                    Some(cap) => {
                        println!("Spill disk cap: {cap} bytes [storage.spill.disk_cap_bytes]")
                    }
                    None => println!("Spill disk cap: unlimited (default)"),
                }
                // Resolved spill-compression decision per blocking operator.
                // Under `auto` the choice varies by operator width, so an
                // operator can confirm which spills will be LZ4-framed and
                // which write raw postcard before committing to the run.
                let batch_size = pipeline_config
                    .pipeline
                    .batch_size
                    .unwrap_or(clinker_exec::executor::DEFAULT_BATCH_SIZE);
                print!(
                    "{}",
                    dag.spill_compression_explain(storage_config.spill.compress, batch_size)
                );
                // Cap-headroom: the spill cap minus the run's estimated spill
                // volume. Surfaced only when a cap is configured; the figure is
                // per invocation and explicitly disclaims sibling invocations
                // sharing the volume under the partition-and-run model.
                print!(
                    "{}",
                    cap_headroom_explain(spill_disk_cap_bytes, dag.estimated_spill_bytes())
                );
                // Staging plan per source: whether each source (or each
                // discovered file under a multi-file matcher) would be staged,
                // the resolved staged path, and the reuse-if-fresh decision.
                // The discovery anchor matches the run path's
                // (`args.config.parent()`), so the staged paths shown are the
                // exact paths the real run would write.
                let discovery_anchor = args
                    .config
                    .parent()
                    .map(|p| p.to_path_buf())
                    .unwrap_or_else(|| std::path::PathBuf::from("."));
                print!(
                    "{}",
                    staging_plan_explain(&pipeline_config, &staging_policy, &discovery_anchor)
                );
                // Dead-letter files and their compiled headers: an author can
                // read exactly which columns each file will carry before any
                // data is read. Absent without an `error_handling.dlq` block.
                if let Some(layout) = compiled_plan.dlq_layout() {
                    print!(
                        "{}",
                        clinker_plan::plan::execution::dead_letter_explain_text(layout)
                    );
                }
            }
            ExplainFormat::Json => {
                // Storage observability at parity with the text path: the
                // same per-stage spill estimate, spill root / disk cap,
                // compression decision, cap headroom, and staging plan,
                // structured so downstream tooling reads it without
                // re-parsing prose.
                let storage_summary = build_storage_summary_json(
                    dag,
                    &pipeline_config,
                    &storage_config,
                    spill_root_dir.as_deref(),
                    &args.config,
                );
                let view = clinker_plan::plan::execution::ExplainJson::new(dag, statistics)
                    .with_storage_summary(storage_summary)
                    .with_dead_letter_layout(compiled_plan.dlq_layout());
                let json = serde_json::to_string_pretty(&view).map_err(|e| {
                    PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
                        "JSON serialization failed: {e}"
                    )))
                })?;
                println!("{json}");
            }
            ExplainFormat::Dot => {
                print!("{}", dag.explain_dot());
            }
        }
        return Ok(0);
    }

    // Plan-derived OpenLineage column lineage. Like --explain, compile the plan
    // and emit without reading any data, then exit. The export is static: its
    // runId is this invocation's execution_id and does NOT identify a
    // data-processing run (for live run-lifecycle events with real timing and row
    // counts, run the pipeline with --lineage-events instead). Compiles from the
    // pre-template snapshot so output dataset names are the declared paths, not
    // this run's resolved ones.
    #[cfg(feature = "lineage")]
    if let Some(path) = &args.lineage {
        let cfg = lineage_config
            .as_ref()
            .expect("lineage_config is captured whenever --lineage is set");
        let mut effective_compile_ctx = compile_ctx.clone();
        if let Some(res) = &overlay_resolution {
            resolve_overlay_config_before_compile(cfg, &mut effective_compile_ctx, res)?;
        }
        let anchors_trusted =
            plan_line_anchors_trusted(overlay_contributed(overlay_resolution.as_ref()));
        let (mut compiled_plan, warnings) = cfg
            .compile_with_diagnostics(&effective_compile_ctx)
            .map_err(|d| plan_diagnostics(d, anchors_trusted))?;
        if !warnings.is_empty() {
            render_plan_diagnostics(&warnings, &args.config, &extra_vars, anchors_trusted);
        }
        let effective_runtime_variables = if let Some(res) = &overlay_resolution {
            let overlay = res.apply_config_and_vars(&mut compiled_plan, cfg);
            abort_on_overlay_errors(&overlay)?;
            clinker_plan::plan::EffectiveRuntimeVariables {
                static_vars: overlay.static_vars,
                pipeline_vars: overlay.pipeline_vars,
                source_vars: overlay.source_vars,
                record_vars: overlay.record_vars,
            }
        } else {
            clinker_plan::plan::EffectiveRuntimeVariables::default()
        };
        let lineage = build_cli_lineage(
            &compiled_plan,
            &lineage_configuration
                .as_ref()
                .expect("lineage configuration is resolved whenever --lineage is set")
                .identity,
            &lineage_base_dir,
        )?;

        let fingerprint = compiled_plan
            .semantic_fingerprint_with_runtime_variables(&effective_runtime_variables)
            .map_err(|error| PipelineError::Internal {
                op: "run semantic fingerprint",
                node: "pipeline".to_owned(),
                detail: error.to_string(),
            })?;
        if let Some(emitter) = machine
            && let Err(error) = emitter.emit_plan_resolved(fingerprint)
        {
            // The same required record, at the same point, as the run path's
            // `plan_resolved`: the supervisor will never see this run's
            // outcome and nothing has been written yet, so the run stops
            // before it can produce one. Reporting infrastructure here
            // instead would classify one condition two ways depending only on
            // whether the invocation was asked for a document or a run.
            tracing::warn!(error = %error, "machine lifecycle record failed before the plan-only export");
            return Err(PipelineError::Interrupted);
        }

        let source_hash = clinker_exec::output::sidecar::hash_to_hex(&pipeline_hash);
        let job = clinker_lineage::Job::for_pipeline(cfg.pipeline.name.clone(), source_hash);
        let started_at = chrono::Utc::now();
        let lifecycle =
            RunLifecycleFacts::new(correlation_identity.clone(), fingerprint, started_at);
        lifecycle
            .record_terminal(
                started_at,
                RunTerminalOutcome::Complete,
                // A plan-only export runs nothing, so there are no counts to
                // report and zeros would claim it ran and read nothing.
                None,
            )
            .map_err(lifecycle_error)?;
        let lifecycle_snapshot = lineage_lifecycle_facts(&lifecycle.snapshot())?;
        let events = clinker_lineage::run_events(&lineage, job, &lifecycle_snapshot);

        let configuration = lineage_configuration
            .as_ref()
            .expect("lineage configuration is resolved whenever --lineage is set");
        if let Some(delivery_config) = configuration.delivery {
            let delivery = clinker_lineage::LineageDelivery::start(
                delivery_config,
                external_lineage_sink(path)?,
            )
            .map_err(lineage_worker_start_error)?;
            truncate_lineage_destination("--lineage", path)?;
            let mut rejected = Vec::new();
            for (index, event) in events.iter().enumerate() {
                match delivery.try_emit(event) {
                    clinker_lineage::LineageAdmission::Accepted => {}
                    admission => rejected.push((index, admission)),
                }
            }
            let outcome = delivery.finish();
            report_lineage_delivery(outcome);
            // Unlike `--lineage-events`, which is a bulkhead alongside a real
            // run, this export IS the invocation. An unwritten or partial
            // export that still exits 0 leaves a CI step uploading a stale
            // file from a previous run, or none at all.
            if let Some(error) = lineage_export_failure(path, events.len(), &rejected, outcome) {
                return Err(error);
            }
        } else {
            let writer: Box<dyn std::io::Write> = if path.as_os_str() == std::ffi::OsStr::new("-") {
                Box::new(std::io::stdout().lock())
            } else {
                Box::new(
                    std::fs::File::create(path)
                        .map_err(|e| lineage_open_error("--lineage", path, &e))?,
                )
            };
            clinker_lineage::write_ndjson(&events, writer).map_err(PipelineError::Io)?;
        }
        // A plan-only export runs no attempt, so it says so explicitly rather
        // than leaving the terminal's inventory absent — an omission the
        // contract's success row reads as publication complete, and which the
        // reference adapter reads as a stream it cannot accept.
        //
        // The document is written and flushed above, so by here this
        // invocation has published everything it was going to publish. A
        // refused terminal is a fault on the reporting channel and is raised
        // as one — the same failure the run path raises for a published
        // attempt — rather than as a transient runtime fault whose advice
        // would ask a supervisor to re-run an export that already exists.
        if let Some(emitter) = machine {
            emitter
                .emit_completed_without_attempt()
                .map_err(unreportable_outcome_error)?;
        }
        return Ok(0);
    }

    // Resolve spool directory (CLI > env > YAML)
    let yaml_spool = pipeline_config
        .pipeline
        .metrics
        .as_ref()
        .and_then(|m| m.spool_dir.as_deref());
    let spool_dir = metrics::resolve_spool_dir(args.metrics_spool_dir.as_deref(), yaml_spool);

    // Channel/group-resolved var overrides land here when an overlay applies.
    // Populated below from the overlay resolution's `apply_config_and_vars`
    // after compile; the executor layers them atop Transform-declared defaults
    // at init.
    let mut channel_static_vars: indexmap::IndexMap<String, clinker_record::Value> =
        Default::default();
    let mut channel_pipeline_vars: indexmap::IndexMap<String, clinker_record::Value> =
        Default::default();
    let mut channel_source_vars: indexmap::IndexMap<
        String,
        indexmap::IndexMap<String, clinker_record::Value>,
    > = Default::default();
    let mut channel_record_vars: indexmap::IndexMap<String, clinker_record::Value> =
        Default::default();

    // Build the source reader registry. Each source's matcher
    // (`path` / `glob` / `regex` / `paths`) resolves through the
    // discovery layer; every matched file becomes one `FileSlot` and
    // the executor's `MultiFileFormatReader` concatenates them into
    // a single record stream stamped with `$source.file` per record.
    let mut readers: clinker_exec::executor::SourceReaders = std::collections::HashMap::new();
    let workspace_root = args
        .config
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| std::path::PathBuf::from("."));
    // Side-table: per-source discovered file paths, used by the
    // fan-out output setup below to pre-render `{source_file}` per
    // matched file. Mirrors the FileSlot Arcs the executor stamps on
    // each record so fan-out writers key correctly.
    let mut source_files_by_name: std::collections::HashMap<String, Vec<std::path::PathBuf>> =
        std::collections::HashMap::new();
    // Compile the plan before opening any reader so the run-startup storage
    // validation can read the plan's estimated spill volume for its free-space
    // preflight, and so output-side fan-out detection (§5) can read
    // `fan_out_per_source_file` flags before the writer setup decides whether
    // to open one writer or N.
    // The structural overlay op stream (if any) is applied inside `compile`
    // via `compile_ctx.overlay_ops`, so a bad splice anchor or ill-typed op is
    // a compile diagnostic, not a panic — propagate it rather than unwrapping.
    if let Some(res) = &overlay_resolution {
        resolve_overlay_config_before_compile(&pipeline_config, &mut compile_ctx, res)?;
    }
    let anchors_trusted =
        plan_line_anchors_trusted(overlay_contributed(overlay_resolution.as_ref()));
    let (mut compiled_plan, warnings) = pipeline_config
        .compile_with_diagnostics(&compile_ctx)
        .map_err(|d| plan_diagnostics(d, anchors_trusted))?;
    if !warnings.is_empty() {
        render_plan_diagnostics(&warnings, &args.config, &extra_vars, anchors_trusted);
    }
    // Channel/group overlay: config/vars clobber over the compiled plan's
    // provenance, resolving the four scoped var registries into the runtime
    // values the executor layers atop Transform-declared defaults at init.
    if let Some(res) = &overlay_resolution {
        let overlay = res.apply_config_and_vars(&mut compiled_plan, &pipeline_config);
        abort_on_overlay_errors(&overlay)?;
        channel_static_vars.extend(overlay.static_vars);
        channel_pipeline_vars.extend(overlay.pipeline_vars);
        for (src, inner) in overlay.source_vars {
            channel_source_vars.entry(src).or_default().extend(inner);
        }
        channel_record_vars.extend(overlay.record_vars);
    }

    // Validate and retain the runtime activation contract immediately after the
    // effective plan exists and before lineage construction, machine lifecycle
    // writes, worker startup, discovery, staging, or the caller-owned reader /
    // writer setup below. Composition-body file-resource openers are prepared
    // here and consumed later through the opaque executor bundle. This binary
    // does not yet expose a credential-profile surface, so any nonempty logical
    // credential set or credential-handle capacity fails closed here.
    let activation_catalog = clinker_plan::resources::WorkspaceCatalog::load(
        compile_ctx.workspace_root(),
        &catalog_config,
    )
    .map_err(|error| {
        PipelineError::Config(clinker_plan::config::ConfigError::Validation(
            error.to_string(),
        ))
    })?;
    let admitted_run_capabilities =
        credential_profile::admit_uncredentialed_run_capabilities_with_catalog(
            &compiled_plan,
            &activation_catalog,
        )
        .map_err(|error| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(format!(
                "activation admission failed: {error}"
            )))
        })?;

    // Resolve every emitted source/output identity before discovery, staging,
    // publication-attempt creation, or lineage-sink opening. A missing or
    // ambiguous external binding is an admission failure, not a mid-run event.
    #[cfg(feature = "lineage")]
    let mut live_lineage = if args.lineage_events.is_some() {
        Some(build_cli_lineage(
            &compiled_plan,
            &lineage_configuration
                .as_ref()
                .expect("lineage configuration is resolved whenever --lineage-events is set")
                .identity,
            &lineage_base_dir,
        )?)
    } else {
        None
    };

    let effective_runtime_variables = clinker_plan::plan::EffectiveRuntimeVariables {
        static_vars: channel_static_vars,
        pipeline_vars: channel_pipeline_vars,
        source_vars: channel_source_vars,
        record_vars: channel_record_vars,
    };

    let semantic_fingerprint = compiled_plan
        .semantic_fingerprint_with_runtime_variables(&effective_runtime_variables)
        .map_err(|error| PipelineError::Internal {
            op: "run semantic fingerprint",
            node: "pipeline".to_owned(),
            detail: error.to_string(),
        })?;
    if let Some(emitter) = machine {
        // Required records, and nothing has been staged or published yet. An
        // I/O failure here is not infrastructure to report as such: it is a
        // supervisor that will never see this run's outcome, so the run stops
        // before it can publish one, which is what 130 says.
        if let Err(error) = emitter
            .emit_plan_resolved(semantic_fingerprint)
            .and_then(|()| emitter.emit_progress_transition("executing"))
        {
            tracing::warn!(error = %error, "machine lifecycle record failed before execution");
            return Err(PipelineError::Interrupted);
        }
    }

    if matches!(
        run_policy.preview(),
        clinker_exec::executor::PreviewPolicy::ConfigOnly
    ) {
        // Compile-validation mode (no -n): the plan and any channel/group
        // overlay are fully checked, but runtime source discovery, reader and
        // writer setup, and record processing do not begin. Compilation may
        // inspect source metadata for planning estimates.
        tracing::info!(
            "Dry run: plan valid, {} inputs, {} outputs, {} transforms",
            pipeline_config.source_configs().count(),
            pipeline_config.sink_configs().count(),
            pipeline_config.transform_node_count(),
        );
        return Ok(0);
    }

    // Construct every optional worker before discovery, staging, publication
    // attempts, sink writes, or lifecycle START. A capability failure is an
    // admission error; a worker that starts successfully remains an optional
    // bulkhead whose later delivery outcome cannot redefine run truth.
    let shutdown_token = machine.map_or_else(
        clinker_exec::pipeline::shutdown::ShutdownToken::new,
        MachineEmitter::shutdown_token,
    );
    // One handle, two holders: the executor advances it from this thread while
    // the periodic worker samples it from its own. Created before the worker
    // starts so the first record it writes already reads real counters.
    //
    // Only the machine stream reads these counters, so a run without one gets
    // no handle at all and the executor's publishing calls compile down to a
    // `None` check — nobody pays to maintain a number nobody reads.
    let run_progress = machine.map(|emitter| {
        let progress = clinker_exec::progress::RunProgress::new();
        emitter.attach_run_progress(progress.clone());
        progress
    });
    let machine_progress = machine
        .map(MachineEmitter::start_execution_progress)
        .transpose()
        .map_err(PipelineError::Io)?;
    #[cfg(feature = "otlp")]
    if run_policy.preview().records_per_source().is_some() {
        // Preview is an authoring check, not a published pipeline run. It
        // produces no run-lifecycle telemetry and reserves no signal arena.
        otlp_runtime = None;
    }
    #[cfg(feature = "otlp")]
    let telemetry_handles = otlp_runtime
        .as_ref()
        .map(|runtime| runtime.reserve_arena(&observability_policy))
        .transpose()
        .map_err(observability_delivery_error)?;
    // Nothing would drain the arena, so nothing reserves one. The executor
    // then records no telemetry at all, which is what the refusal in
    // `capability::check_observability` tells an author to expect.
    #[cfg(not(feature = "otlp"))]
    let telemetry_handles: Option<(
        clinker_exec::telemetry::TelemetryProducer,
        clinker_exec::telemetry::TelemetryReceiver,
    )> = None;
    // The exporter names this run on every envelope it ships, including the
    // metrics and spans a pipeline produces whether or not it authors any `log:`
    // directives. Bounded here in the spelling the log records already use, so
    // one run reads the same across all three signals.
    let telemetry_correlation = clinker_exec::telemetry::RunCorrelation::bounded(
        &execution_id,
        &batch_id,
        &pipeline_config.pipeline.name,
    );
    #[cfg(feature = "otlp")]
    let (telemetry_producer, mut otlp_worker) = match (otlp_runtime.take(), telemetry_handles) {
        (Some(runtime), Some((producer, receiver))) => (
            Some(producer),
            Some(
                observability::OtlpWorker::start(
                    runtime,
                    receiver,
                    shutdown_token.clone(),
                    telemetry_correlation,
                )
                .map_err(observability_delivery_error)?,
            ),
        ),
        (None, None) => (None, None),
        _ => {
            return Err(PipelineError::PlanMismatch {
                op: "observability runtime composition",
                node: "pipeline".to_owned(),
                detail: "admitted runtime and reserved telemetry arena disagree".to_owned(),
            });
        }
    };
    #[cfg(not(feature = "otlp"))]
    let (telemetry_producer, mut otlp_worker): (
        Option<clinker_exec::telemetry::TelemetryProducer>,
        Option<observability::OtlpWorker>,
    ) = {
        drop(telemetry_handles);
        drop(telemetry_correlation);
        (None, None)
    };
    // Handed over as soon as the worker exists, so a terminal written on any
    // path between here and the flush still reports what had been delivered.
    // Pushing the summary only at the flush left exactly the early failures —
    // the ones an operator most needs to interpret — with no field at all.
    if let (Some(emitter), Some(worker)) = (machine, otlp_worker.as_ref()) {
        emitter.attach_observability_progress(worker.progress_handle());
    }
    // The arena, on the same terms and for the same reason. `finish_otlp_delivery`
    // runs only on the paths that reach a recorded terminal, and every early
    // return between here and the executor — storage validation, a lineage
    // destination that will not open, a source that does not resolve — bypassed
    // it. The terminal then omitted `observability.admission` entirely, which the
    // field defines as "no arena was reserved" for a run that had reserved one.
    // Handing the arena over here is what makes the accounting unskippable.
    if let (Some(emitter), Some(producer)) = (machine, telemetry_producer.as_ref()) {
        emitter.attach_observability_arena(producer.clone());
    }
    let mut lineage_output: Option<LiveLineageOutput> = None;
    #[cfg(feature = "lineage")]
    if let Some(path) = &args.lineage_events {
        let configuration = lineage_configuration
            .as_ref()
            .expect("lineage configuration is resolved whenever --lineage-events is set");
        if let Some(delivery_config) = configuration.delivery {
            let lineage = live_lineage
                .take()
                .expect("live lineage is preflighted whenever --lineage-events is set");
            let source_hash = clinker_exec::output::sidecar::hash_to_hex(&pipeline_hash);
            let job = clinker_lineage::Job::for_pipeline(
                pipeline_config.pipeline.name.clone(),
                source_hash,
            );
            let sink = LiveLineageSink::External(
                clinker_lineage::LineageDelivery::start(
                    delivery_config,
                    external_lineage_sink(path)?,
                )
                .map_err(lineage_worker_start_error)?,
            );
            truncate_lineage_destination("--lineage-events", path)?;
            lineage_output = Some(LiveLineageOutput::new(sink, lineage, job));
        } else {
            // The local-diagnostic sink is a file the run opens, so refusing it
            // is an admission failure like any other worker's. Opening it here
            // rather than after discovery means an unwritable destination stops
            // the run before it has copied a staged source or created a
            // publication attempt it would then have to abandon.
            let lineage = live_lineage
                .take()
                .expect("live lineage is preflighted whenever --lineage-events is set");
            let source_hash = clinker_exec::output::sidecar::hash_to_hex(&pipeline_hash);
            let job = clinker_lineage::Job::for_pipeline(
                pipeline_config.pipeline.name.clone(),
                source_hash,
            );
            let writer: Box<dyn std::io::Write> = if path.as_os_str() == std::ffi::OsStr::new("-") {
                // Unlocked stdout handle: locking per write avoids deadlocking the run's
                // own stdout prints (the spill-volume summary and completion line).
                Box::new(std::io::stdout())
            } else {
                // Emptied here, when the run is admitted, rather than at its
                // first event. A destination this run was handed is this run's
                // to overwrite, and holding the previous run's events until the
                // first write means a run that fails before emitting anything
                // leaves a file whose COMPLETE terminal belongs to a different
                // run — which a catalogue reads as this one having succeeded.
                // An empty file cannot be misread that way.
                // A pipe or device is opened by the first write instead, on
                // the thread that does the writing, because opening one here
                // would block admission until a reader attached. Everything
                // else — including a symlink to a regular file — is opened
                // now, which is what proves the destination writable before
                // the run stages anything. Sending a directory or an unwritable
                // path down the lazy path instead would produce a green run
                // that exported nothing.
                match std::fs::metadata(path) {
                    // Neither a file nor a directory: a pipe, socket, or
                    // device, whose open is what can block. A directory is
                    // excluded deliberately — it is also "not a file", and
                    // letting it defer produced a run that exited 0 having
                    // exported nothing, because every later write failed with
                    // EISDIR and lineage write failures are only reported.
                    // Opening it here is what refuses it.
                    Ok(metadata) if !metadata.is_file() && !metadata.is_dir() => {
                        Box::new(LazyLineageFile::deferred(path.clone()))
                    }
                    _ => Box::new(
                        std::fs::File::create(path)
                            .map_err(|e| lineage_open_error("--lineage-events", path, &e))?,
                    ),
                }
            };
            lineage_output = Some(LiveLineageOutput::new(
                LiveLineageSink::LocalDiagnostic(writer),
                lineage,
                job,
            ));
        }
    }

    // Discovery pre-pass: resolve every File source's matcher to its file set
    // and build a Rest reader for every network source, before any storage
    // validation or staging copy. Collecting the full discovered file set up
    // front lets the run-startup validation below run once against all sources
    // (the staging same-device rule needs the complete matched set), rather
    // than per source.
    let mut discovered_files: Vec<(String, Vec<std::path::PathBuf>)> = Vec::new();
    let mut all_source_paths: Vec<std::path::PathBuf> = Vec::new();
    for body in pipeline_config.source_bodies() {
        let source = &body.source;
        match &source.transport {
            clinker_plan::config::SourceTransport::File => {
                let outcome = clinker_plan::config::discovery::discover(source, &workspace_root)
                    .map_err(|e| {
                        use clinker_plan::config::discovery::DiscoveryError;
                        let code = match &e {
                            DiscoveryError::MultipleMatchers { .. } => "E210",
                            DiscoveryError::NoMatcher => "E211",
                            DiscoveryError::InvalidGlob { .. } => "E212",
                            DiscoveryError::InvalidRegex { .. } => "E213",
                            DiscoveryError::NoMatch { .. } => "E216",
                            DiscoveryError::TakeBothSpecified => "E218",
                            DiscoveryError::Io(_) => "E216",
                        };
                        clinker_plan::error::PipelineError::Config(
                            clinker_plan::config::ConfigError::Validation(format!(
                                "[{code}] source {} discovery failed: {e}",
                                source.name.quoted_name()
                            )),
                        )
                    })?;
                let paths: Vec<std::path::PathBuf> =
                    outcome.files().iter().map(|f| f.path.clone()).collect();
                all_source_paths.extend(paths.iter().cloned());
                discovered_files.push((source.name.clone(), paths));
            }
            // A build without the `rest` capability never reaches this arm:
            // `capability::check_pipeline` refused the same pipeline before the
            // plan compiled, so this is the only place the transport is named.
            #[cfg(feature = "rest")]
            clinker_plan::config::SourceTransport::Rest(rest_cfg) => {
                // The rest transport bypasses fs discovery entirely. The
                // reader is a row yielder driven on the ingest thread; the
                // `{source_file}` fan-out side-table gets no file paths, so
                // the `<source:NAME>` synthetic id is the stable identity.
                let rest_columns = body.schema.bound_columns().unwrap_or_default();
                let reader = clinker_net::build_rest_source(
                    rest_cfg.clone(),
                    source,
                    &rest_columns,
                    body.on_unmapped.clone(),
                )
                .map_err(clinker_plan::error::PipelineError::Format)?;
                source_files_by_name.insert(source.name.clone(), Vec::new());
                readers.insert(
                    source.name.clone(),
                    clinker_exec::executor::SourceInput::Records(reader),
                );
            }
            #[cfg(not(feature = "rest"))]
            clinker_plan::config::SourceTransport::Rest(_) => {
                return Err(PipelineError::PlanMismatch {
                    op: "rest source discovery",
                    node: source.name.clone(),
                    detail: "a rest source survived the compiled-out capability check".to_owned(),
                });
            }
        }
    }

    // Run-startup storage-config validation — the single, comprehensive pass.
    // Runs after the plan compiles and the source file set is discovered, and
    // before any source-ingest thread spawns or any staged copy is written, so
    // a spill dir on tmpfs/network (E330/E331), a staging dir on a network FS
    // (E332), a staging dir sharing a device with a staged source (E333), or a
    // spill dir equal to the staging dir (E334) fails the run at startup rather
    // than at the first spill or copy. The free-space preflight reads the
    // plan's estimated spill volume and warns (W330) — without aborting — when
    // the spill volume looks too small, a backstop separate from the runtime
    // disk cap (E320) and full-volume (E321) surfaces.
    let estimated_spill_bytes = compiled_plan.dag().estimated_spill_bytes();
    let resolved_storage = clinker_exec::executor::validate_storage_config(
        &storage_config,
        &all_source_paths,
        estimated_spill_bytes,
    )
    .map_err(storage_validation_error)?;
    let spill_root_dir = resolved_storage.spill_root_dir;
    if let Some(warning) = &resolved_storage.free_space_warning {
        tracing::warn!("{warning}");
        eprintln!("{warning}");
    }
    // Cap-headroom warning: the run's estimated spill volume is within 80% of
    // the configured `storage.spill.disk_cap_bytes`, so it is likely to abort
    // with E320 mid-stream. Fired here on the REAL run path — before any source
    // ingest — so the operator sees the signal at startup; advisory, not fatal.
    if let Some(warning) = &resolved_storage.cap_headroom_warning {
        tracing::warn!("{warning}");
        eprintln!("{warning}");
    }

    // Idempotent staging crash-purge, run once before this run stages. A
    // crashed prior run (SIGKILL, OOM-killer, power loss) skips the cleanup a
    // clean exit performs, leaking its staged artifacts under the staging root.
    // Best-effort: it reaps a `.partial` whose owning run is dead and any
    // `.staged` with no committed manifest. It IS concurrency-safe, so runs may
    // safely share a staging root: a per-source advisory lock (fs4) serializes
    // concurrent invocations of the same source — exactly one copies and the
    // rest reuse — and this purge is liveness-aware, reaping a `.partial` only
    // when its owner's lock is acquirable (the owner is gone) and the file has
    // aged past a creation grace window, never a live sibling's in-flight copy.
    // The staging root is always an explicitly configured local volume, so
    // unlike the spill purge (which skips the unconfigured OS-temp default) this
    // always runs when staging is enabled; it lives here because staging is a
    // CLI-only concern.
    clinker_channel::SourceStager::crash_purge(&staging_policy);

    // Stage + open pass: with validation passed, copy each matched source to
    // its stable content-addressed path under the staging root
    // (`<source_id>.staged` + `<source_id>.manifest.json`, single-pass BLAKE3
    // verify + atomic publish) and open the reader on the local copy, or open
    // the source in place when staging is disabled or no pattern matched. One
    // staging engine for the whole run reuses a still-fresh prior copy when the
    // manifest matches and accumulates the disk-cap byte total across every
    // source it actually copies.
    let mut source_stager = clinker_channel::SourceStager::new(staging_policy.clone());
    for (source_name, paths) in discovered_files {
        let mut slots: Vec<clinker_exec::source::multi_file::FileSlot> = Vec::new();
        for path in &paths {
            // A matched file is copied to its content-addressed local path and
            // `read_path()` points at the local copy; an unmatched file or a
            // disabled policy reads in place. Either way the reader opens
            // `read_path()` and stays agnostic to staging.
            let staged = source_stager.resolve(path.clone()).map_err(staging_error)?;
            let read_path = staged.read_path().to_path_buf();
            // `resolve` returned holding this source's shared advisory read lock
            // (retained inside `source_stager` for the run), so between that
            // return and this open a concurrent run's cleanup/overwrite — which
            // need the exclusive lock — cannot remove or replace the staged file.
            // `open_source_file` adds the Windows FILE_SHARE_DELETE share mode so
            // a concurrent atomic-rename publish or delete still interoperates
            // with this open handle on Windows.
            // Validate readability up front (surfacing a permission/missing
            // error here, before the executor thread starts) while leaving the
            // reader to re-open the stable staged `read_path` per pass. The
            // staged copy is held under this source's shared advisory read lock
            // for the run, so re-opens read byte-identical content.
            clinker_channel::open_source_file(&read_path)?;
            slots.push(clinker_exec::source::multi_file::FileSlot::from_path(
                path.clone(),
                read_path,
            ));
        }
        source_files_by_name.insert(source_name.clone(), paths);
        // EmptyWarn / EmptySkip outcomes leave `slots` empty; the executor
        // short-circuits via the empty-list guard upstream.
        if slots.is_empty() {
            // Stash a single empty reader so the executor's "missing reader"
            // check passes. Records flow through as zero-row sources.
            slots.push(clinker_exec::source::multi_file::FileSlot::empty("<empty>"));
        }
        readers.insert(
            source_name,
            clinker_exec::executor::SourceInput::Files(slots),
        );
    }

    if run_policy.preview().records_per_source().is_some() {
        // The preview registry is admitted before the normal publication
        // branch and contains no authored destination, attempt ledger, split
        // path, or auto-commit capability. Output dispatch can therefore use
        // the authored formats without opening or publishing any configured
        // Sink path.
        let registry = preview_writer_registry(
            args.dry_run_output.as_deref(),
            &pipeline_config,
            compiled_plan.dag(),
            &source_files_by_name,
        )?;
        let preview_params = clinker_exec::executor::PipelineRunParams {
            execution_id: execution_id.clone(),
            batch_id: batch_id.clone(),
            pipeline_vars: effective_runtime_variables.pipeline_vars.clone(),
            static_vars: effective_runtime_variables.static_vars.clone(),
            source_vars: effective_runtime_variables.source_vars.clone(),
            record_vars: effective_runtime_variables.record_vars.clone(),
            telemetry_producer: None,
            progress: None,
            step_observer: None,
            shutdown_token: Some(shutdown_token.clone()),
            spill_root_dir: spill_root_dir.clone(),
            spill_disk_cap_bytes,
            spill_compress: storage_config.spill.compress,
            memory_test: clinker_exec::executor::MemoryTestOverrides::process(),
        };
        let report =
            PipelineExecutor::run_admitted_plan_with_readers_writers_in_context_with_policy(
                &compiled_plan,
                admitted_run_capabilities,
                readers,
                registry,
                &preview_params,
                run_policy,
                compile_ctx.without_overlay_ops(),
            )
            .map_err(|error| normalize_cancelled_run_error(error, &shutdown_token))?;
        source_stager.cleanup(true);
        // A preview's read limit ends its input normally; a cancellation
        // that cut the preview short is a cancelled run like any other, so
        // it reports 130 rather than the status of a finished preview.
        return Ok(if report.interrupted {
            130
        } else if report.counters.dlq_count > 0 {
            2
        } else {
            0
        });
    }

    // Every output writes to a hidden destination-local leaf admitted through
    // a retained containment boundary. The shared ledger also serves lazy
    // split writers, and the CLI publishes the complete ledger only after the
    // executor reports success. Failed runs leave existing finals untouched
    // and preserve hidden partials for inspection.
    let mut writers: std::collections::HashMap<String, Box<dyn std::io::Write + Send>> =
        std::collections::HashMap::new();
    let mut fan_out_destinations: std::collections::HashMap<
        String,
        Vec<(std::sync::Arc<str>, std::path::PathBuf, std::path::PathBuf)>,
    > = std::collections::HashMap::new();
    let mut historical_source_identities = std::collections::BTreeSet::new();
    for output in pipeline_config.sink_configs() {
        if !output_is_fan_out(compiled_plan.dag(), &output.name) {
            continue;
        }
        let upstream_source = upstream_source_for_output(compiled_plan.dag(), &output.name);
        let files = upstream_source
            .as_ref()
            .and_then(|source| source_files_by_name.get(source.as_str()))
            .cloned()
            .unwrap_or_default();
        let mut identities: std::collections::HashMap<std::path::PathBuf, std::path::PathBuf> =
            std::collections::HashMap::new();
        let mut rendered = Vec::with_capacity(files.len());
        for source_path in files {
            if let Some(source_name) = &upstream_source {
                historical_source_identities.insert(
                    clinker_exec::output::attempt::HistoricalSourceIdentity::new(
                        source_name.clone(),
                        source_path.to_string_lossy().into_owned(),
                    )
                    .map_err(|error| {
                        PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                            error.to_string(),
                        ))
                    })?,
                );
            }
            let source_key: std::sync::Arc<str> =
                std::sync::Arc::from(source_path.to_string_lossy().into_owned());
            let source_file = source_path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .unwrap_or("source");
            let destination = std::path::PathBuf::from(
                output.render_runtime_path(source_file, &source_path.to_string_lossy())?,
            );
            if !output.authored_path_was_absolute() && destination.is_absolute() {
                return Err(PipelineError::Config(
                    clinker_plan::config::ConfigError::Validation(format!(
                        "fan-out output {:?} rendered an absolute path from a relative template",
                        output.name
                    )),
                ));
            }
            let identity = std::path::absolute(&destination)?;
            if let Some(first_source) = identities.insert(identity.clone(), source_path.clone()) {
                return Err(PipelineError::Config(
                    clinker_plan::config::ConfigError::Validation(format!(
                        "fan-out output {:?} renders both {} and {} to {}; include {{source_path}} or another distinguishing path component",
                        output.name,
                        first_source.display(),
                        source_path.display(),
                        identity.display(),
                    )),
                ));
            }
            rendered.push((source_key, destination, source_path));
        }
        fan_out_destinations.insert(output.name.clone(), rendered);
    }

    // Resolve publication against every compiled destination parent before
    // the first output reservation or attempt file is created. The estimate
    // is deliberately the effective configured ceiling (the lower of the
    // per-attempt and retained-byte limits): admission is advisory, but a run
    // admitted below its own enforced byte ceiling could otherwise fail merely
    // because formatting expands the source representation.
    let mut publication_roots = std::collections::BTreeMap::new();
    for output in pipeline_config.sink_configs() {
        if let Some(destinations) = fan_out_destinations.get(&output.name) {
            for (_, destination, _) in destinations {
                insert_publication_root(&mut publication_roots, destination)?;
            }
        } else {
            let destination =
                std::path::PathBuf::from(output.render_runtime_path("<merged>", "<merged>")?);
            insert_publication_root(&mut publication_roots, &destination)?;
        }
    }
    if let Some(dlq) = &pipeline_config.error_handling.dlq {
        if let Some(path) = &dlq.path {
            insert_publication_root(&mut publication_roots, std::path::Path::new(path))?;
        }
        for per_source in dlq.per_source.values() {
            if let Some(path) = &per_source.path {
                insert_publication_root(&mut publication_roots, std::path::Path::new(path))?;
            }
        }
    }
    if publication_roots.is_empty() {
        return Err(PipelineError::Config(
            clinker_plan::config::ConfigError::Validation(
                "compiled pipeline has no file destination roots".to_owned(),
            ),
        ));
    }
    let estimated_attempt_bytes = storage_config
        .publication
        .max_attempt_bytes
        .0
        .min(storage_config.publication.retained_byte_limit.0);
    let mut publication_policy = None;
    for root in publication_roots.values() {
        let observed_free_bytes = clinker_exec::output::attempt::observed_available_space(
            root.as_path(),
        )
        .map_err(|error| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                error.to_string(),
            ))
        })?;
        let resolved = storage_config
            .publication
            .resolve(root.as_path(), estimated_attempt_bytes, observed_free_bytes)
            .map_err(|error| {
                PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                    error.to_string(),
                ))
            })?;
        if publication_policy
            .as_ref()
            .map(
                |current: &clinker_plan::config::ResolvedPublicationPolicy| {
                    current.explain().observed_free_bytes > observed_free_bytes
                },
            )
            .unwrap_or(true)
        {
            publication_policy = Some(resolved);
        }
    }
    let publication_policy = publication_policy.expect("non-empty roots resolve one policy");
    let created_unix_ms = run_unix_ms()?;
    let eligible_after_unix_ms = created_unix_ms
        .checked_add(
            publication_policy
                .creation_grace_seconds()
                .checked_mul(1_000)
                .ok_or_else(|| {
                    PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                        "storage.publication creation grace overflows the durable clock".to_owned(),
                    ))
                })?,
        )
        .ok_or_else(|| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                "publication attempt eligibility overflows the durable clock".to_owned(),
            ))
        })?;
    let receipt_root =
        clinker_plan::security::validate_path(std::path::Path::new("."), &workspace_root, false)
            .map_err(|diagnostic| {
                PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                    diagnostic.message,
                ))
            })?;
    let run_attempt =
        clinker_exec::output::attempt::RunAttemptPublication::create_with_root_receipt(
            publication_policy,
            &compiled_plan,
            receipt_root,
            historical_source_identities.into_iter().collect(),
            &execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            publication_roots.into_values().collect(),
        )
        .map_err(|error| {
            PipelineError::Config(clinker_plan::config::ConfigError::Validation(
                error.to_string(),
            ))
        })?;
    let _attempt_guard = RunAttemptAbandonGuard(run_attempt.clone());
    let output_staging =
        clinker_exec::output::staging::OutputStagingRegistry::for_run_attempt(run_attempt.clone());
    let mut fan_out_writers: std::collections::HashMap<
        String,
        std::collections::HashMap<std::sync::Arc<str>, Box<dyn std::io::Write + Send>>,
    > = std::collections::HashMap::new();
    let mut fan_out_paths: std::collections::HashMap<
        String,
        std::collections::HashMap<std::sync::Arc<str>, String>,
    > = std::collections::HashMap::new();
    for output in pipeline_config.sink_configs() {
        // Fan-out path: when the plan flagged this Output for per-
        // source-file routing, render the template once per matched
        // source file. Each rendered path gets its own writer; the
        // dispatcher routes records by `$source.file` Arc.
        if output_is_fan_out(compiled_plan.dag(), &output.name) {
            let mut per_file: std::collections::HashMap<
                std::sync::Arc<str>,
                Box<dyn std::io::Write + Send>,
            > = std::collections::HashMap::new();
            let mut per_file_paths = std::collections::HashMap::new();
            for (file_arc, resolved_path, _source_path) in fan_out_destinations
                .remove(&output.name)
                .unwrap_or_default()
            {
                per_file_paths.insert(
                    std::sync::Arc::clone(&file_arc),
                    resolved_path.to_string_lossy().into_owned(),
                );
                if output.split.is_some() {
                    per_file.insert(file_arc, Box::new(std::io::sink()));
                    continue;
                }
                let bare = resolved_path.clone();
                let unique_suffix_width = output.unique_suffix_width;
                let path_for_n = |n: Option<u64>| -> Result<
                    std::path::PathBuf,
                    clinker_plan::config::ConfigError,
                > {
                    Ok(match n {
                        None => bare.clone(),
                        Some(k) => {
                            let suffix = if unique_suffix_width == 0 {
                                format!("-{k}")
                            } else {
                                format!("-{:0>width$}", k, width = unique_suffix_width as usize)
                            };
                            clinker_exec::output::open::append_suffix_before_ext(&bare, &suffix)
                        }
                    })
                };
                let (_final_path, file) = output_staging.stage_attempt_output(
                    clinker_exec::output::attempt::ArtifactKind::FanOut,
                    output.name.clone(),
                    output.if_exists,
                    false,
                    path_for_n,
                )?;
                per_file.insert(file_arc, Box::new(file));
            }
            fan_out_writers.insert(output.name.clone(), per_file);
            fan_out_paths.insert(output.name.clone(), per_file_paths);
            continue;
        }
        // Non-fan-out split outputs lazily stage each `{seq}` file through the
        // shared ledger inside `build_format_writer`.
        if output.split.is_some() {
            writers.insert(output.name.clone(), Box::new(std::io::sink()));
            continue;
        }
        let bare = std::path::PathBuf::from(output.render_runtime_path("<merged>", "<merged>")?);
        let unique_suffix_width = output.unique_suffix_width;
        let path_for_n =
            |n: Option<u64>| -> Result<std::path::PathBuf, clinker_plan::config::ConfigError> {
                Ok(match n {
                    None => bare.clone(),
                    Some(k) => {
                        let suffix = if unique_suffix_width == 0 {
                            format!("-{k}")
                        } else {
                            format!("-{:0>width$}", k, width = unique_suffix_width as usize)
                        };
                        clinker_exec::output::open::append_suffix_before_ext(&bare, &suffix)
                    }
                })
            };
        let (_final_path, handle) = output_staging.stage_attempt_output(
            clinker_exec::output::attempt::ArtifactKind::Primary,
            output.name.clone(),
            output.if_exists,
            false,
            path_for_n,
        )?;
        let writer: Box<dyn std::io::Write + Send> = Box::new(handle);
        writers.insert(output.name.clone(), writer);
    }

    // Dead-letter rows stream into staged bucket files during the run; the
    // attempt publishes them with every other artifact once the run succeeds.
    // Each staged bucket file is one dead-letter telemetry work unit; one the
    // run abandons while the shutdown token is requested reports interrupted.
    let dlq_sink = std::sync::Arc::new(
        clinker_exec::output::dlq_sink::StagedDlqSink::new(
            output_staging.clone(),
            telemetry_producer.clone(),
        )
        .with_shutdown_token(shutdown_token.clone()),
    );
    let registry = clinker_exec::executor::WriterRegistry {
        single: writers,
        fan_out: fan_out_writers,
        fan_out_paths,
        output_staging: output_staging.clone(),
        auto_commit_staged: false,
        dlq_sink: Some(dlq_sink.clone()),
    };
    let run_params = clinker_exec::executor::PipelineRunParams {
        execution_id: execution_id.clone(),
        batch_id: batch_id.clone(),
        pipeline_vars: effective_runtime_variables.pipeline_vars,
        static_vars: effective_runtime_variables.static_vars,
        source_vars: effective_runtime_variables.source_vars,
        record_vars: effective_runtime_variables.record_vars,
        telemetry_producer: telemetry_producer.clone(),
        progress: run_progress.clone(),
        step_observer: None,
        shutdown_token: Some(shutdown_token.clone()),
        spill_root_dir: spill_root_dir.clone(),
        spill_disk_cap_bytes,
        spill_compress: storage_config.spill.compress,
        // The binary always measures real process memory: feature
        // unification under `cargo test` builds the executor with its
        // in-process test default, which must never reach a real run.
        memory_test: clinker_exec::executor::MemoryTestOverrides::process(),
    };
    // One CLI-owned fact source starts immediately before the finite executor.
    // Optional lineage receives only bounded owned snapshots from it; the sink
    // has no terminal authority and cannot mint or reconstruct correlation IDs.
    let run_lifecycle = RunLifecycleFacts::new(
        correlation_identity,
        semantic_fingerprint,
        chrono::Utc::now(),
    );
    // The START is offered, and whether it lands is the sink's business. A
    // lineage event that could not be written is reported on stderr and in the
    // delivery summary; it does not decide whether this run executes.
    if let Some(output) = lineage_output.as_mut() {
        output.emit_start(&run_lifecycle.start_snapshot());
    }

    // The executor executes `&compiled_plan` directly without recompiling its
    // embedded config; `_compile_ctx` is retained only for signature
    // compatibility and carries no overlay ops.
    let execution_result =
        PipelineExecutor::run_admitted_plan_with_readers_writers_in_context_with_policy(
            &compiled_plan,
            admitted_run_capabilities,
            readers,
            registry,
            &run_params,
            run_policy,
            compile_ctx.without_overlay_ops(),
        );
    // The periodic worker only ever writes discardable observations. A lost
    // snapshot is not run-controlling evidence: the protocol's required
    // records are the lifecycle transitions and the terminal, and those still
    // fail closed below. Treating an advisory write error as an interruption
    // would abandon a run that finished, discard its staged output, and report
    // 130 for a run nothing cancelled.
    if let Some(error) = machine_progress.and_then(|worker| worker.finish().err()) {
        tracing::warn!(error = %error, "machine progress channel failed");
    }
    let mut report = match execution_result {
        Ok(report) => report,
        Err(e) => {
            // A failed run keeps its staged copies so the operator can inspect
            // the exact inputs the failure saw (cleanup = on_success); only
            // cleanup = always reaps them on failure.
            source_stager.cleanup(false);
            // Normalize before the outcome is derived, so the lifecycle
            // terminal and the exit status read the same cancellation.
            let e = normalize_cancelled_run_error(e, &shutdown_token);
            let terminal_error = match run_attempt.abandon() {
                Ok(()) => e,
                Err(attempt_error) => PipelineError::Io(std::io::Error::other(format!(
                    "pipeline failed and attempt state could not be persisted: {attempt_error}"
                ))),
            };
            run_lifecycle
                .record_terminal(
                    chrono::Utc::now(),
                    // A source that surfaces the tripped shutdown token as an
                    // error — a REST read cancelled mid-page — unwinds through
                    // here rather than through `report.interrupted`. The same
                    // operator SIGTERM against a file source records ABORT, and
                    // one signal must not produce two different lineage
                    // terminals depending on which source observed it.
                    run_terminal_outcome(&terminal_error),
                    // Execution returned an error rather than a report, so no
                    // counts were observed. Reporting zeros here told a
                    // catalogue that a run which failed at four million records
                    // had read none of them.
                    None,
                )
                .map_err(lifecycle_error)?;
            if let Some(output) = lineage_output.as_mut()
                && let Err(err) = output.emit_terminal(&run_lifecycle.snapshot())
            {
                tracing::warn!(error = %err, "failed to write FAIL lineage event");
            }
            finish_otlp_delivery(
                &mut otlp_worker,
                telemetry_producer.as_ref(),
                &run_lifecycle,
                machine,
            );
            finish_live_lineage(&mut lineage_output);
            return Err(terminal_error);
        }
    };

    if let Some(emitter) = machine
        && let Err(error) = emitter.emit_progress_transition("finalizing")
    {
        tracing::warn!(error = %error, "machine finalization transition failed");
        // A required lifecycle record the supervisor will never see. Fail
        // closed at the last point before staged output becomes visible:
        // never publish an attempt whose outcome cannot be reported.
        report.interrupted = true;
    }

    let counters = &report.counters;

    // The executor already streamed every dead-letter row into its bucket's
    // staged file under the header the compiled plan fixed for it, and closed
    // its writer before returning. `finish` releases those files; they are
    // already registered with the attempt and publish with it. An interrupted
    // run skips this and abandons the attempt, so no dead-letter file is
    // promoted.
    let publication_preparation = (|| -> Result<(), PipelineError> {
        if report.interrupted {
            return Ok(());
        }
        let artifacts = clinker_exec::dlq::DlqSink::finish(dlq_sink.as_ref())?;
        let staged_rows = artifacts.iter().map(|artifact| artifact.rows);
        let counted_rows = report
            .dead_letters
            .bucket_rows()
            .iter()
            .map(|(_, rows)| *rows);
        if !staged_rows.eq(counted_rows) {
            return Err(PipelineError::Internal {
                op: "dead-letter-publication",
                node: pipeline_config.pipeline.name.clone(),
                detail: format!(
                    "the staged dead-letter files hold {:?} rows, the run counted {:?}",
                    artifacts
                        .iter()
                        .map(|artifact| (&artifact.final_path, artifact.rows))
                        .collect::<Vec<_>>(),
                    report.dead_letters.bucket_rows(),
                ),
            });
        }
        for output in pipeline_config.sink_configs() {
            if !output.write_meta {
                continue;
            }
            let targets = output_staging.pending_paths(&output.name);
            let dlq_counts: std::collections::BTreeMap<String, u64> = report
                .dead_letters
                .for_stage(&format!("output:{}", output.name))
                .map(|(category, rows)| (format!("{category:?}"), rows))
                .collect();
            let elapsed_ms = (report.finished_at - report.started_at)
                .num_milliseconds()
                .max(0) as u64;
            let hash_full = clinker_exec::output::sidecar::hash_to_hex(&pipeline_hash);
            let hash_short = hash_full[..8.min(hash_full.len())].to_string();
            for target in targets {
                let resolved_path = if output.authored_path_was_absolute() {
                    target.clone()
                } else {
                    let current_dir = std::env::current_dir().map_err(PipelineError::Io)?;
                    target
                        .strip_prefix(current_dir)
                        .unwrap_or(&target)
                        .to_path_buf()
                };
                let sidecar = clinker_exec::output::sidecar::OutputSidecar {
                    pipeline_path: args.config.to_string_lossy().into_owned(),
                    pipeline_hash: hash_full.clone(),
                    pipeline_hash_short: hash_short.clone(),
                    channel: None,
                    clinker_version: env!("CARGO_PKG_VERSION").to_string(),
                    run_started_at: report.started_at.to_rfc3339(),
                    run_finished_at: report.finished_at.to_rfc3339(),
                    elapsed_total_ms: elapsed_ms,
                    execution_id: Some(execution_id.clone()),
                    batch_id: Some(batch_id.clone()),
                    output_name: output.name.clone(),
                    resolved_path: resolved_path.to_string_lossy().into_owned(),
                    record_count: None,
                    bytes_written: None,
                    dlq_counts: dlq_counts.clone(),
                    route_counts: std::collections::BTreeMap::new(),
                    node_timings_ms: std::collections::BTreeMap::new(),
                };
                let bytes = clinker_exec::output::sidecar::serialize_sidecar(&sidecar)?;
                let sidecar_path =
                    clinker_exec::output::sidecar::OutputSidecar::sidecar_path(&target);
                let bare = sidecar_path.clone();
                let (_, mut handle) = output_staging.stage_attempt_output(
                    clinker_exec::output::attempt::ArtifactKind::Sidecar,
                    format!("metadata sidecar for output {:?}", output.name),
                    clinker_plan::config::IfExistsPolicy::Overwrite,
                    false,
                    move |n| {
                        debug_assert!(n.is_none());
                        Ok(bare.clone())
                    },
                )?;
                std::io::Write::write_all(&mut handle, &bytes).map_err(PipelineError::Io)?;
            }
        }
        Ok(())
    })();
    if let Err(error) = publication_preparation {
        source_stager.cleanup(false);
        let terminal_error = match run_attempt.abandon() {
            Ok(()) => error,
            Err(attempt_error) => PipelineError::Io(std::io::Error::other(format!(
                "publication preparation failed and attempt state could not be persisted: {attempt_error}"
            ))),
        };
        run_lifecycle
            .record_terminal(
                chrono::Utc::now(),
                RunTerminalOutcome::Fail(classify_pipeline_error(&terminal_error)),
                Some(RunCountFacts {
                    records_read: counters.total_count,
                    records_written: counters.records_written,
                    records_dlq: counters.dlq_count,
                }),
            )
            .map_err(lifecycle_error)?;
        if let Some(output) = lineage_output.as_mut()
            && let Err(lineage_error) = output.emit_terminal(&run_lifecycle.snapshot())
        {
            tracing::warn!(error = %lineage_error, "failed to write FAIL lineage event");
        }
        finish_otlp_delivery(
            &mut otlp_worker,
            telemetry_producer.as_ref(),
            &run_lifecycle,
            machine,
        );
        finish_live_lineage(&mut lineage_output);
        return Err(terminal_error);
    }

    let mut publication_failure: Option<String> = None;
    let mut publication_failure_code: Option<&'static str> = None;
    let mut publication_outcome = None;
    if report.interrupted {
        if let Err(error) = run_attempt.abandon() {
            let error = PipelineError::Io(std::io::Error::other(format!(
                "interrupted attempt state could not be persisted: {error}"
            )));
            run_lifecycle
                .record_terminal(
                    chrono::Utc::now(),
                    RunTerminalOutcome::Fail(classify_pipeline_error(&error)),
                    Some(RunCountFacts {
                        records_read: counters.total_count,
                        records_written: counters.records_written,
                        records_dlq: counters.dlq_count,
                    }),
                )
                .map_err(lifecycle_error)?;
            if let Some(output) = lineage_output.as_mut()
                && let Err(lineage_error) = output.emit_terminal(&run_lifecycle.snapshot())
            {
                tracing::warn!(error = %lineage_error, "failed to write FAIL lineage event");
            }
            finish_otlp_delivery(
                &mut otlp_worker,
                telemetry_producer.as_ref(),
                &run_lifecycle,
                machine,
            );
            finish_live_lineage(&mut lineage_output);
            return Err(error);
        }
    } else {
        match run_attempt.mark_all_ready() {
            Err(_) => {
                publication_failure_code = Some("attempt.publication.finalization_failed");
                if run_attempt.abandon().is_err() {
                    publication_failure = Some(publication_failure_diagnostic(
                        &execution_id,
                        PublicationFailureKind::ReadinessAndAbandonment,
                    ));
                } else {
                    publication_failure = Some(publication_failure_diagnostic(
                        &execution_id,
                        PublicationFailureKind::Readiness,
                    ));
                }
            }
            Ok(()) => {
                if let Some(emitter) = machine
                    && let Err(error) = emitter.emit_progress_transition("publishing")
                {
                    // The emitter trips the run's shutdown token on a failed
                    // write, and `publish_run` polls that token before the
                    // first final rename, so this failure still fails closed
                    // through the cancellation gate below.
                    tracing::warn!(error = %error, "machine publication transition failed");
                }
                match run_attempt.publish_run(&output_staging, &shutdown_token) {
                Ok(None) => report.interrupted = true,
                Ok(Some(outcome @ clinker_exec::output::attempt::AttemptPublicationOutcome::Complete {
                    cleanup_debt_count: 0,
                    ..
                })) => publication_outcome = Some(outcome),
                Ok(Some(outcome @ clinker_exec::output::attempt::AttemptPublicationOutcome::Complete {
                    cleanup_debt_count,
                    ..
                })) => {
                    publication_failure_code = Some("attempt.publication.finalization_failed");
                    publication_failure = Some(publication_failure_diagnostic(
                        &execution_id,
                        PublicationFailureKind::CleanupDebt(cleanup_debt_count),
                    ));
                    publication_outcome = Some(outcome);
                }
                Ok(Some(outcome @ clinker_exec::output::attempt::AttemptPublicationOutcome::Incomplete {
                    cleanup_debt_count,
                    ..
                })) => {
                    publication_failure_code = Some("attempt.publication.promotion_failed");
                    publication_failure = Some(publication_failure_diagnostic(
                        &execution_id,
                        PublicationFailureKind::Incomplete(cleanup_debt_count),
                    ));
                    publication_outcome = Some(outcome);
                }
                Err(error) => {
                    publication_failure_code = Some("attempt.publication.promotion_failed");
                    publication_failure = Some(publication_failure_diagnostic(
                        &execution_id,
                        PublicationFailureKind::Publish(publication_error_category(
                            error.source_error(),
                        )),
                    ));
                    publication_outcome = Some(error.outcome().clone());
                }
                }
            }
        }
    }

    if let Some(error) = &publication_failure {
        tracing::error!(execution_id = %execution_id, "{error}");
        eprintln!("{error}");
    } else {
        tracing::info!(
            "Pipeline complete: {} total, {} ok, {} written, {} dlq",
            counters.total_count,
            counters.ok_count,
            counters.records_written,
            counters.dlq_count
        );
        // Named only when it happened. An operator who never wrote
        // `null_order: drop` should not have to learn what a zero here
        // means, and one who did should not have to configure a metrics
        // spool to find out that records left this way.
        if counters.null_dropped_count > 0 {
            tracing::info!(
                "{} record(s) excluded by null_order: drop",
                counters.null_dropped_count
            );
        }
    }

    // Per-stage actual spill volume at end-of-run, so an operator can compare
    // each stage's real spilled bytes against the pre-run `--explain` per-stage
    // estimate (the calibration loop #176 exists for). Printed only when a stage
    // actually spilled; a run that stayed in memory adds no noise.
    if machine.is_none() && !report.per_stage_spill_bytes.is_empty() {
        println!("=== Spill Volume (actual, per stage) ===");
        for (stage, bytes) in &report.per_stage_spill_bytes {
            println!("  {stage} → {bytes} bytes");
        }
        println!(
            "  Total: {} bytes (compare against the --explain estimate)",
            report.cumulative_spill_bytes
        );
    }

    // Advisory end-of-run findings — today the per-Sink `mapping:` report
    // (W365 / W366). Rendered like the startup storage warnings: to stderr and
    // the tracing log, leaving stdout for the run summary, and never affecting
    // the exit code. Each describes a file that was written and is readable.
    for advisory in &report.advisories {
        tracing::warn!("{advisory}");
        eprintln!("{advisory}");
    }

    // Exit codes per spec §10.2. An interrupted run takes precedence:
    // the pipeline drained what it could before unwinding on the
    // shutdown signal, so report the conventional SIGINT status (130)
    // even when some DLQ entries also landed.
    let exit_code: u8 = if report.interrupted {
        130
    } else if publication_failure.is_some() {
        4
    } else if counters.dlq_count > 0 {
        2
    } else {
        0
    };

    // Record the one authoritative terminal snapshot at the publication boundary.
    let lifecycle_outcome = if report.interrupted {
        RunTerminalOutcome::Abort
    } else if let Some(code) = publication_failure_code {
        RunTerminalOutcome::Fail(
            FailureClassification::for_code(code)
                .expect("publication failures use registered codes"),
        )
    } else {
        RunTerminalOutcome::Complete
    };
    run_lifecycle
        .record_terminal(
            chrono::Utc::now(),
            lifecycle_outcome,
            Some(RunCountFacts {
                records_read: counters.total_count,
                records_written: counters.records_written,
                records_dlq: counters.dlq_count,
            }),
        )
        .map_err(lifecycle_error)?;
    finish_otlp_delivery(
        &mut otlp_worker,
        telemetry_producer.as_ref(),
        &run_lifecycle,
        machine,
    );
    if let Some(output) = lineage_output.as_mut()
        && let Err(err) = output.emit_terminal(&run_lifecycle.snapshot())
    {
        tracing::warn!(error = %err, "failed to write terminal lineage event");
    }
    finish_live_lineage(&mut lineage_output);

    // Staging cleanup, keyed on a clean exit. A zero exit code is the
    // "exited cleanly" signal `cleanup = on_success` removes after; an
    // interrupted run (130) or one that produced DLQ entries (2) keeps its
    // staged inputs so the operator can re-run or inspect what the partial run
    // saw. `cleanup = always` reaps regardless; `cleanup = never` keeps the
    // copies as a persistent reuse cache.
    source_stager.cleanup(exit_code == 0);

    // Write execution metrics to spool directory (if configured)
    if let Some(ref dir) = spool_dir {
        let hostname = hostname_string();
        let dlq_path = pipeline_config
            .error_handling
            .dlq
            .as_ref()
            .and_then(|d| d.path.clone());

        let duration_ms = (report.finished_at - report.started_at).num_milliseconds();

        let execution_metrics = ExecutionMetrics {
            execution_id: execution_id.clone(),
            schema_version: 3,
            pipeline_name: pipeline_config.pipeline.name.clone(),
            config_path: args.config.to_string_lossy().into_owned(),
            hostname,
            started_at: report.started_at,
            finished_at: report.finished_at,
            duration_ms,
            exit_code,
            records_total: counters.total_count,
            records_ok: counters.ok_count,
            records_written: counters.records_written,
            records_dlq: counters.dlq_count,
            records_null_dropped: counters.null_dropped_count,
            execution_mode: report.execution_summary.clone(),
            peak_rss_bytes: report.peak_rss_bytes,
            thread_count: run_policy.thread_capacity().get(),
            input_files: pipeline_config
                .source_configs()
                .map(|i| i.path_str().to_string())
                .collect(),
            output_files: pipeline_config
                .sink_configs()
                .map(|o| o.path.clone())
                .collect(),
            dlq_path,
            error: publication_failure.clone(),
            retraction: clinker_exec::metrics::RetractionMetrics::from(&counters.retraction),
            per_source_record_counts: report.per_source_record_counts.clone(),
            per_source_dlq_counts: report.per_source_dlq_counts.clone(),
        };

        if let Err(e) = metrics::write_spool(&execution_metrics, dir) {
            tracing::warn!(
                error = %e,
                spool_dir = %dir.display(),
                execution_id = %execution_metrics.execution_id,
                pipeline_name = %execution_metrics.pipeline_name,
                records_total = execution_metrics.records_total,
                records_ok = execution_metrics.records_ok,
                records_written = execution_metrics.records_written,
                records_dlq = execution_metrics.records_dlq,
                duration_ms = execution_metrics.duration_ms,
                exit_code = execution_metrics.exit_code,
                "metrics spool write failed — emitting inline"
            );
        }
    }

    if let Some(emitter) = machine {
        let terminal_result = if let Some(code) = publication_failure_code {
            let failure = FailureClassification::for_code(code)
                .expect("publication failures use registered codes");
            emitter.emit_failed_with_publication(exit_code, &failure, publication_outcome.as_ref())
        } else {
            emitter.emit_completed_with_publication(exit_code, publication_outcome.as_ref())
        };
        if let Err(error) = terminal_result {
            if report.interrupted {
                // Nothing was published, so the unwritable terminal does not
                // change what happened to the data: the run is still the
                // cancellation it already concluded it was.
                tracing::warn!(error = %error, "machine terminal write failed for an unpublished run");
            } else if publication_failure.is_none() {
                // The run published. What failed is the report of it, so the
                // failure it raises says exactly that and carries advice a
                // supervisor can act on without re-running live outputs.
                return Err(unreportable_outcome_error(error));
            } else {
                tracing::warn!(error = %error, "machine terminal write failed after publication failure");
            }
        }
    }

    Ok(exit_code)
}

fn apply_cli_force_policy(config: &mut clinker_plan::config::PipelineConfig, force: bool) {
    if !force {
        return;
    }
    for node in &mut config.nodes {
        if let clinker_plan::config::PipelineNode::Sink { config: body, .. } = &mut node.value
            && body.sink.if_exists == clinker_plan::config::IfExistsPolicy::Error
        {
            body.sink.if_exists = clinker_plan::config::IfExistsPolicy::Overwrite;
        }
    }
}

/// Whether the named Output is flagged for per-source-file fan-out by
/// the plan-time `populate_fan_out_flags` pass. Returns `false` for
/// outputs whose template lacks per-record tokens or whose input is
/// `Single`-partitioned.
fn output_is_fan_out(
    dag: &clinker_plan::plan::execution::ExecutionPlanDag,
    output_name: &str,
) -> bool {
    use clinker_plan::plan::execution::PlanNode;
    dag.graph
        .node_indices()
        .find(|i| dag.graph[*i].name() == output_name)
        .and_then(|i| match &dag.graph[i] {
            PlanNode::Sink { resolved, .. } => resolved.as_ref().map(|r| r.fan_out_per_source_file),
            _ => None,
        })
        .unwrap_or(false)
}

/// Walk back from the named Output through Transform/Sort/Aggregate/
/// Combine nodes to find the FilePartitioned upstream Source that
/// feeds it. For Combine nodes the driver's `$source.file` lineage
/// flows through (each output record derives from a driver record),
/// so we pick whichever parent is FilePartitioned. Returns `None`
/// when the chain runs through a Merge that consumed partitioning.
pub(super) fn upstream_source_for_output(
    dag: &clinker_plan::plan::execution::ExecutionPlanDag,
    output_name: &str,
) -> Option<String> {
    use clinker_plan::plan::execution::PlanNode;
    use clinker_plan::plan::properties::PartitioningKind;
    let start = dag
        .graph
        .node_indices()
        .find(|i| dag.graph[*i].name() == output_name)?;
    let mut cur = start;
    let mut downstream = None;
    loop {
        match &dag.graph[cur] {
            PlanNode::Source { name, .. } => return Some(name.clone()),
            PlanNode::Merge { .. } => return None,
            PlanNode::Combine { .. } => {
                // Pick the FilePartitioned parent (the driver after
                // the partition propagation pass). Falls back to
                // `None` if the combine destroyed partitioning.
                let parents: Vec<_> = dag
                    .graph
                    .neighbors_undirected(cur)
                    .filter(|neighbor| Some(*neighbor) != downstream)
                    .collect();
                let next = parents.into_iter().find(|p| {
                    dag.node_properties.get(p).is_some_and(|np| {
                        matches!(
                            np.partitioning.kind,
                            PartitioningKind::FilePartitioned { .. }
                        )
                    })
                })?;
                downstream = Some(cur);
                cur = next;
            }
            _ => {
                let next = dag
                    .graph
                    .neighbors_undirected(cur)
                    .find(|neighbor| Some(*neighbor) != downstream)?;
                downstream = Some(cur);
                cur = next;
            }
        }
    }
}

pub(crate) fn run_metrics(cmd: &MetricsCommands) -> Result<(), std::io::Error> {
    match cmd {
        MetricsCommands::Collect(args) => {
            let entries: Vec<_> = metrics::collect_spool(&args.spool_dir)?.collect();
            let count = entries.len();

            if args.dry_run {
                println!(
                    "Would collect {count} file(s) from {}",
                    args.spool_dir.display()
                );
                for entry in &entries {
                    println!(
                        "  {} ({})",
                        entry.path.display(),
                        entry.metrics.pipeline_name
                    );
                }
                return Ok(());
            }

            let mut written = 0usize;
            for entry in entries {
                metrics::append_ndjson(&entry.metrics, &args.output_file)?;
                if args.delete_after_collect
                    && let Err(e) = std::fs::remove_file(&entry.path)
                {
                    tracing::warn!(
                        path = %entry.path.display(),
                        error = %e,
                        "metrics collect: failed to delete spool file after collection"
                    );
                }
                written += 1;
            }

            println!(
                "Collected {written} file(s) → {}",
                args.output_file.display()
            );
            Ok(())
        }
    }
}

/// Resolve one nonzero capacity and one preview mode before runtime effects.
fn resolve_run_policy(
    args: &RunArgs,
    config: &clinker_plan::config::PipelineConfig,
) -> clinker_exec::executor::RunPolicy {
    let yaml_capacity = config
        .pipeline
        .concurrency
        .as_ref()
        .and_then(|concurrency| concurrency.threads)
        .and_then(std::num::NonZeroUsize::new);
    let thread_capacity = args.threads.or(yaml_capacity).unwrap_or_else(|| {
        std::num::NonZeroUsize::new(num_cpus::get()).unwrap_or(std::num::NonZeroUsize::MIN)
    });
    let preview = match (args.dry_run, args.dry_run_n) {
        (false, None) => clinker_exec::executor::PreviewPolicy::Disabled,
        (true, None) => clinker_exec::executor::PreviewPolicy::ConfigOnly,
        (true, Some(limit)) => clinker_exec::executor::PreviewPolicy::RecordsPerSource(limit),
        (false, Some(_)) => unreachable!("clap requires --dry-run with --dry-run-n"),
    };
    clinker_exec::executor::RunPolicy::new(thread_capacity, preview)
}

/// Best-effort hostname for the metrics payload.
fn hostname_string() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| {
            // Read from /etc/hostname on Linux
            std::fs::read_to_string("/etc/hostname").map(|s| s.trim().to_string())
        })
        .unwrap_or_else(|_| "unknown".to_string())
}
