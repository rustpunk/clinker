use super::args::ExplainArgs;
use super::channels::catalog_pipeline_id;
use super::diagnostics::{
    AlreadyReported, abort_on_overlay_errors, overlay_contributed, plan_diagnostics,
    plan_line_anchors_trusted, render_pipeline_error, render_plan_diagnostics,
    resolve_overlay_config_before_compile,
};

/// Render a "Resolved Outputs" block listing each output's expanded
/// path, collision policy, and sidecar opt-in. Called after path
/// templates resolve, before --explain or --dry-run early-returns.
///
/// `{n}` is shown literally (not expanded) when the policy is
/// `unique_suffix` so the user can see where the collision counter
/// would land at runtime.
pub(super) fn print_resolved_outputs(config: &clinker_plan::config::PipelineConfig) {
    use clinker_plan::config::IfExistsPolicy;
    println!("=== Resolved Outputs ===");
    println!();
    for output in config.sink_configs() {
        let policy = match output.if_exists {
            IfExistsPolicy::Overwrite => "overwrite",
            IfExistsPolicy::Error => "error",
            IfExistsPolicy::UniqueSuffix => "unique_suffix",
        };
        let split_note = match &output.split {
            Some(s) => format!(" (split, naming={:?})", s.naming),
            None => String::new(),
        };
        let unique_note = if matches!(output.if_exists, IfExistsPolicy::UniqueSuffix) {
            let width = output.unique_suffix_width;
            if width == 0 {
                " — collisions append `-{n}` before extension".to_string()
            } else {
                format!(" — collisions append `-{{n:0{width}}}` before extension")
            }
        } else {
            String::new()
        };
        println!("  '{}' → {}{}", output.name, output.path, split_note,);
        println!(
            "      [if_exists={policy}, write_meta={}]{unique_note}",
            output.write_meta,
        );
    }
    println!();
}

/// Render the cap-headroom line for `clinker run --explain`.
///
/// Reports the spill cap minus the run's estimated spill volume, plus a
/// per-invocation disclaimer. Returns an empty string when no
/// `storage.spill.disk_cap_bytes` is configured (unlimited spill has no
/// headroom to report) or the estimate is unknown (`0`). The figure is **per
/// invocation**: under the partition-and-run model several `clinker`
/// invocations can share one spill volume and one cap, so the disclaimer states
/// the headroom does not account for sibling invocations sharing the volume.
/// Rendered in raw bytes, matching the "Spill disk cap" line above it.
pub(super) fn cap_headroom_explain(
    disk_cap_bytes: Option<u64>,
    estimated_spill_bytes: u64,
) -> String {
    let Some(cap) = disk_cap_bytes else {
        return String::new();
    };
    if estimated_spill_bytes == 0 {
        return String::new();
    }
    let headroom = cap.saturating_sub(estimated_spill_bytes);
    let pct = if cap == 0 {
        0.0
    } else {
        (estimated_spill_bytes as f64 / cap as f64) * 100.0
    };
    let over_threshold = estimated_spill_bytes as f64 >= cap as f64 * 0.80;
    let mut out = format!(
        "Cap headroom: {headroom} bytes free ({estimated_spill_bytes} estimated of {cap} cap, \
         {pct:.0}%) [per invocation — does NOT account for sibling invocations sharing the \
         spill volume under partition-and-run]\n",
    );
    if over_threshold {
        out.push_str(
            "  WARNING: the estimate exceeds 80% of the cap; a real run may abort with a \
             spill-cap error (E320). Raise storage.spill.disk_cap_bytes or reduce the spill \
             footprint.\n",
        );
    }
    out
}

/// Render the `=== Staging Plan ===` block for `clinker run --explain`.
///
/// For each file-backed source, resolves its matcher to the file set the run
/// would read and emits one line per file: whether it would be staged, the
/// resolved `<staging_root>/<source_id>.staged` path, and (under
/// `on_existing = reuse`) the reuse-if-fresh cache decision (hit/miss). Network
/// sources are not stagable and render an explicit in-place note. When staging
/// is disabled the block states that every source reads in place. Read-only:
/// resolves through the same [`clinker_channel::SourceStager::plan_entry`] the
/// run would consult, copying nothing.
pub(super) fn staging_plan_explain(
    config: &clinker_plan::config::PipelineConfig,
    staging_policy: &clinker_plan::config::StagingPolicy,
    discovery_anchor: &std::path::Path,
) -> String {
    let mut out = String::from("=== Staging Plan ===\n\n");
    if !staging_policy.enabled {
        out.push_str("Source staging is disabled — every source reads in place.\n\n");
        return out;
    }
    let stager = clinker_channel::SourceStager::new(staging_policy.clone());
    for body in config.source_bodies() {
        let source = &body.source;
        if !source.transport.is_file() {
            out.push_str(&format!(
                "Source '{}': not stagable (network source reads in place)\n",
                source.name
            ));
            continue;
        }
        out.push_str(&format!("Source '{}':\n", source.name));
        // Resolve the matcher to its file set with the same anchor the run
        // uses. A discovery failure (no match, bad glob) is reported inline
        // rather than aborting the explain; the run's own discovery will
        // surface the coded diagnostic.
        match clinker_plan::config::discovery::discover(source, discovery_anchor) {
            Ok(outcome) => {
                let files = outcome.files();
                if files.is_empty() {
                    out.push_str("  (no files matched)\n");
                }
                for f in files {
                    let entry = stager.plan_entry(&f.path);
                    if entry.staged {
                        let path = entry
                            .staged_path
                            .as_ref()
                            .map(|p| p.display().to_string())
                            .unwrap_or_default();
                        out.push_str(&format!(
                            "  {} → staged: yes, path: {}, reuse: {}\n",
                            f.path.display(),
                            path,
                            entry.reuse.label(),
                        ));
                    } else {
                        out.push_str(&format!(
                            "  {} → staged: no (no pattern match, reads in place)\n",
                            f.path.display(),
                        ));
                    }
                }
            }
            Err(e) => {
                out.push_str(&format!("  (discovery failed: {e})\n"));
            }
        }
    }
    out.push('\n');
    out
}

/// Assemble the structured storage observability summary for
/// `clinker run --explain --format json`.
///
/// Carries the same information the text path renders — per-stage spill
/// estimate, resolved spill root, spill disk cap, per-operator spill
/// compression, cap headroom, and the per-source staging plan — but
/// structured so downstream tooling reads per-stage figures and the cap /
/// staging summary without re-parsing prose. The plan-derivable parts come
/// from the DAG ([`estimated_spill_json`](clinker_plan::plan::execution::ExecutionPlanDag::estimated_spill_json)
/// / [`spill_compression_json`](clinker_plan::plan::execution::ExecutionPlanDag::spill_compression_json)),
/// so they cannot drift from the text rendering; the resolved storage
/// config the CLI loaded supplies the spill root / cap / compression /
/// staging. `config_path` is the pipeline file's path: its parent is the
/// discovery anchor the run uses, so the staged paths shown match the
/// paths the real run would write.
pub(super) fn build_storage_summary_json(
    dag: &clinker_plan::plan::execution::ExecutionPlanDag,
    config: &clinker_plan::config::PipelineConfig,
    storage: &clinker_plan::config::StorageConfig,
    spill_root_dir: Option<&std::path::Path>,
    config_path: &std::path::Path,
) -> clinker_plan::plan::execution::StorageSummaryJson {
    use clinker_plan::plan::execution::{
        CapHeadroomJson, SpillRootJson, StagingFileJson, StagingPlanJson, StagingSourceJson,
        StorageSummaryJson,
    };

    let spill_disk_cap_bytes = storage.spill.disk_cap();
    let compress = storage.spill.compress;
    let staging_policy = &storage.staging;
    let batch_size = config
        .pipeline
        .batch_size
        .unwrap_or(clinker_exec::executor::DEFAULT_BATCH_SIZE);
    let discovery_anchor = config_path
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| std::path::PathBuf::from("."));
    let discovery_anchor = discovery_anchor.as_path();

    // Spill root: configured dir, else the OS temp dir — the same
    // resolution the text path's "Spill root" line reports.
    let spill_root = match spill_root_dir {
        Some(dir) => SpillRootJson {
            path: dir.display().to_string(),
            source: "storage.spill.dir".to_string(),
        },
        None => SpillRootJson {
            path: std::env::temp_dir().display().to_string(),
            source: "OS temp dir (default)".to_string(),
        },
    };

    // Cap headroom: cap minus the run's estimated spill volume. Omitted
    // when no cap is configured or the estimate is unknown (`0`), matching
    // the text path's `cap_headroom_explain` suppression.
    let estimated_spill_bytes = dag.estimated_spill_bytes();
    let cap_headroom = match spill_disk_cap_bytes {
        Some(cap) if estimated_spill_bytes > 0 => {
            let headroom_bytes = cap.saturating_sub(estimated_spill_bytes);
            let pct_of_cap = if cap == 0 {
                0.0
            } else {
                (estimated_spill_bytes as f64 / cap as f64) * 100.0
            };
            let over_threshold = estimated_spill_bytes as f64 >= cap as f64 * 0.80;
            Some(CapHeadroomJson {
                headroom_bytes,
                estimated_bytes: estimated_spill_bytes,
                cap_bytes: cap,
                pct_of_cap,
                over_threshold,
            })
        }
        _ => None,
    };

    // Staging plan: resolve each source's matcher through the same
    // `SourceStager::plan_entry` the text path consults, copying nothing.
    let staging = if !staging_policy.enabled {
        StagingPlanJson {
            enabled: false,
            sources: Vec::new(),
        }
    } else {
        let stager = clinker_channel::SourceStager::new(staging_policy.clone());
        let mut sources = Vec::new();
        for body in config.source_bodies() {
            let source = &body.source;
            if !source.transport.is_file() {
                sources.push(StagingSourceJson {
                    name: source.name.clone(),
                    stagable: false,
                    files: Vec::new(),
                    discovery_error: None,
                });
                continue;
            }
            match clinker_plan::config::discovery::discover(source, discovery_anchor) {
                Ok(outcome) => {
                    let files = outcome
                        .files()
                        .iter()
                        .map(|f| {
                            let entry = stager.plan_entry(&f.path);
                            if entry.staged {
                                StagingFileJson {
                                    source_path: f.path.display().to_string(),
                                    staged: true,
                                    staged_path: entry
                                        .staged_path
                                        .as_ref()
                                        .map(|p| p.display().to_string()),
                                    reuse: Some(entry.reuse.label().to_string()),
                                }
                            } else {
                                StagingFileJson {
                                    source_path: f.path.display().to_string(),
                                    staged: false,
                                    staged_path: None,
                                    reuse: None,
                                }
                            }
                        })
                        .collect();
                    sources.push(StagingSourceJson {
                        name: source.name.clone(),
                        stagable: true,
                        files,
                        discovery_error: None,
                    });
                }
                Err(e) => sources.push(StagingSourceJson {
                    name: source.name.clone(),
                    stagable: true,
                    files: Vec::new(),
                    discovery_error: Some(e.to_string()),
                }),
            }
        }
        StagingPlanJson {
            enabled: true,
            sources,
        }
    };

    StorageSummaryJson {
        spill_root,
        spill_disk_cap_bytes,
        estimated_spill: dag.estimated_spill_json(),
        spill_compression: dag.spill_compression_json(compress, batch_size),
        cap_headroom,
        staging,
    }
}

pub(crate) fn run_explain(args: &ExplainArgs) -> Result<(), Box<dyn std::error::Error>> {
    use clinker_core_types::diagnostic::{
        DiagnosticCategory, DiagnosticLifecycle, REGISTRY, RegistryEntry, registry_entry,
    };

    let selected_modes = usize::from(args.list)
        + usize::from(args.code.is_some())
        + usize::from(args.field.is_some());
    if selected_modes != 1 {
        return Err(
            "select exactly one explain mode: --list, --code <CODE>, or <PIPELINE> --field <PATH>"
                .into(),
        );
    }

    if args.list {
        if args.config.is_some() {
            return Err("a pipeline path cannot be combined with --list".into());
        }
        let lifecycle = args
            .status
            .as_deref()
            .map(|value| {
                DiagnosticLifecycle::parse(value).ok_or_else(|| {
                    let valid = DiagnosticLifecycle::ALL
                        .iter()
                        .map(|value| value.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("unknown diagnostic status '{value}'. Valid statuses: {valid}")
                })
            })
            .transpose()?;
        let category = args
            .category
            .as_deref()
            .map(|value| {
                DiagnosticCategory::parse(value).ok_or_else(|| {
                    let valid = DiagnosticCategory::ALL
                        .iter()
                        .map(|value| value.as_str())
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("unknown diagnostic category '{value}'. Valid categories: {valid}")
                })
            })
            .transpose()?;

        let mut entries: Vec<&RegistryEntry> = REGISTRY
            .iter()
            .filter(|entry| lifecycle.is_none_or(|value| entry.lifecycle == value))
            .filter(|entry| category.is_none_or(|value| entry.category == value))
            .collect();
        entries.sort_unstable_by_key(|entry| entry.code);
        if entries.is_empty() {
            return Err("diagnostic filters matched no registered codes".into());
        }
        for (index, entry) in entries.iter().enumerate() {
            if index > 0 {
                println!();
            }
            print!("{}", render_diagnostic_descriptor(entry));
        }
        return Ok(());
    }

    if args.status.is_some() || args.category.is_some() {
        return Err("--status and --category require --list".into());
    }

    // Mode 2: --code — render the leaf descriptor, then join optional detail.
    if let Some(ref code) = args.code {
        if args.config.is_some() {
            return Err("a pipeline path cannot be combined with --code".into());
        }
        let Some(entry) = registry_entry(code) else {
            let suggestions = nearest_diagnostic_codes(code, 3);
            return Err(format!(
                "unknown diagnostic code '{code}'. Nearest registered codes: {}. Run 'clinker explain --list' to browse all registered diagnostic codes.",
                suggestions.join(", ")
            )
            .into());
        };
        print!("{}", render_diagnostic_descriptor(entry));
        match clinker_plan::plan::explain_provenance::explain_code(code) {
            Some(doc) => print!("\nDetail page:\n\n{doc}"),
            None => println!("\nDetail page: none; the descriptor above is authoritative."),
        }
        return Ok(());
    }

    // Mode 3: --field — field provenance chain.
    let config_path = args.config.as_ref().ok_or(
        "a pipeline config path is required when using --field (usage: clinker explain pipeline.yaml --field node.param)",
    )?;

    let field = args.field.as_ref().expect("one explain mode was selected");

    let yaml = clinker_plan::yaml::read_bounded_to_string(config_path)?;
    let interpolated = clinker_plan::config::interpolate_env_vars(&yaml, &[])
        .map_err(|e| format!("environment variable interpolation failed: {e}"))?;
    let mut pipeline_config: clinker_plan::config::PipelineConfig =
        clinker_plan::yaml::from_str(&interpolated)
            .map_err(|e| format!("YAML parse error: {e}"))?;

    // Resolve workspace root and pipeline_dir so composition `use:` paths
    // resolve correctly. The workspace root is the base_dir (default: CWD),
    // and pipeline_dir is the config file's parent relative to workspace_root.
    let workspace_root = args.base_dir.canonicalize()?;
    let config_parent = config_path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| std::path::Path::new("."))
        .canonicalize()?;
    let pipeline_dir = config_parent
        .strip_prefix(&workspace_root)
        .unwrap_or_else(|_| std::path::Path::new(""))
        .to_path_buf();

    // Resolve the channel/group overlay stack. A `--channel <id>` selects a
    // tenant by computed path (deriving matching groups from its labels);
    // `--group <name>` force-includes a group. The op stream and `config`/`vars`
    // clobber apply before provenance is computed, mirroring `run`.
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(|e| format!("clinker.toml: {e}"))?;
    let overlay_resolution = if args.channel.is_none() && args.groups.is_empty() {
        None
    } else {
        let catalog = clinker_plan::resources::WorkspaceCatalog::load(
            &workspace_root,
            &clinker_toml.catalog,
        )?;
        let pipeline_id = catalog_pipeline_id(&workspace_root, &clinker_toml.catalog, config_path)?;
        Some(
            clinker_channel::resolve_target_channel(
                &workspace_root,
                &catalog,
                &clinker_toml.group,
                &pipeline_id,
                args.channel.as_deref(),
                &args.groups,
                !args.no_auto_groups,
            )
            .map_err(|e| format!("overlay resolution failed: {e}"))?,
        )
    };

    // Apply the resolved channel's per-source config patches before compile, so
    // provenance is computed against the same patched plan a `run` would
    // execute — no explain path compiles an unpatched config.
    if let Some(patches) = overlay_resolution.as_ref().and_then(|r| r.source_patches()) {
        clinker_plan::config::apply_source_patches(&mut pipeline_config, patches)
            .map_err(|e| format!("{e}"))?;
    }

    let mut compile_ctx =
        clinker_plan::config::CompileContext::with_pipeline_dir(&workspace_root, pipeline_dir);
    if let Some(res) = &overlay_resolution {
        compile_ctx.overlay_ops = res.op_stream().to_vec();
        resolve_overlay_config_before_compile(&pipeline_config, &mut compile_ctx, res)
            .map_err(|error| format!("overlay validation failed: {error}"))?;
    }

    // Compile failures render through the same path `clinker run` uses, so a
    // user who hits a gate here gets the code, help and source line rather
    // than a bare message with no way to reach `clinker explain --code`.
    let anchors_trusted =
        plan_line_anchors_trusted(overlay_contributed(overlay_resolution.as_ref()));
    let (mut compiled_plan, warnings) = pipeline_config
        .compile_with_diagnostics(&compile_ctx)
        .map_err(|diags| {
            render_pipeline_error(&plan_diagnostics(diags, anchors_trusted), config_path, &[]);
            AlreadyReported
        })?;
    if !warnings.is_empty() {
        render_plan_diagnostics(&warnings, config_path, &[], anchors_trusted);
    }

    if let Some(res) = &overlay_resolution {
        let overlay = res.apply_config_and_vars(&mut compiled_plan, &pipeline_config);
        if let Err(e) = abort_on_overlay_errors(&overlay) {
            render_pipeline_error(&e, config_path, &[]);
            return Err(AlreadyReported.into());
        }
    }

    let output =
        clinker_plan::plan::explain_provenance::explain_field_provenance(&compiled_plan, field)
            .map_err(|e| format!("{e}"))?;

    print!("{output}");
    Ok(())
}

/// Return up to `limit` registered diagnostic codes closest to `query` by
/// ASCII case-insensitive Levenshtein distance (tie-broken lexicographically).
fn nearest_diagnostic_codes(query: &str, limit: usize) -> Vec<&'static str> {
    fn edit_distance(a: &[u8], b: &[u8]) -> usize {
        let mut prev: Vec<usize> = (0..=b.len()).collect();
        let mut curr = vec![0usize; b.len() + 1];
        for (i, &ca) in a.iter().enumerate() {
            curr[0] = i + 1;
            let la = ca.to_ascii_lowercase();
            for (j, &cb) in b.iter().enumerate() {
                let cost = usize::from(la != cb.to_ascii_lowercase());
                curr[j + 1] = (prev[j + 1] + 1).min(curr[j] + 1).min(prev[j] + cost);
            }
            std::mem::swap(&mut prev, &mut curr);
        }
        prev[b.len()]
    }

    let q = query.as_bytes();
    let mut ranked: Vec<(usize, &'static str)> = clinker_core_types::diagnostic::REGISTRY
        .iter()
        .map(|entry| (edit_distance(q, entry.code.as_bytes()), entry.code))
        .collect();
    ranked.sort_unstable();
    ranked.truncate(limit);
    ranked.into_iter().map(|(_, code)| code).collect()
}

/// Render the registry-owned portion shared byte-for-byte by list and code
/// views. Only static descriptor fields are emitted here; producer values and
/// runtime records never enter diagnostic discovery.
fn render_diagnostic_descriptor(entry: &clinker_core_types::diagnostic::RegistryEntry) -> String {
    let severity = match entry.severity {
        clinker_core_types::Severity::Error => "error",
        clinker_core_types::Severity::Warning => "warning",
        clinker_core_types::Severity::Note => "note",
    };
    format!(
        "Code: {}\nSeverity: {severity}\nStatus: {}\nCategory: {}\nRetryability: {}\nMeaning: {}\nCorrection: {}\n",
        entry.code,
        descriptor_token(entry.lifecycle.as_str()),
        descriptor_token(entry.category.as_str()),
        descriptor_token(entry.retry_advice.as_str()),
        entry.meaning,
        entry.correction,
    )
}

/// Normalize closed enum values for the descriptor's lowercase kebab-case
/// surface without defining a second spelling table.
fn descriptor_token(value: &str) -> String {
    value.replace('_', "-")
}

/// One-line summary of an applied overlay resolution for run/explain output.
pub(super) fn overlay_summary(res: &clinker_channel::OverlayResolution) -> String {
    let mut parts: Vec<String> = Vec::new();
    if let Some(id) = res.channel_id() {
        parts.push(format!("channel {id}"));
    }
    if res.applied_groups().is_empty() {
        parts.push("no groups".to_string());
    } else {
        let groups: Vec<String> = res
            .applied_groups()
            .iter()
            .map(|g| format!("{} ({}, priority {})", g.name, g.source.label(), g.priority))
            .collect();
        parts.push(format!("groups: {}", groups.join(", ")));
    }
    parts.join("; ")
}

/// Human-readable label for an op-stream overlay layer.
pub(super) fn op_layer_label(layer: clinker_plan::overlay_ops::OverlayLayer) -> String {
    use clinker_plan::overlay_ops::OverlayLayer;
    match layer {
        OverlayLayer::PipelineDefault => "pipeline-default".to_string(),
        OverlayLayer::Group { priority } => format!("group (priority {priority})"),
        OverlayLayer::ChannelWide => "channel-wide".to_string(),
        OverlayLayer::ChannelPerTarget => "channel-per-target".to_string(),
    }
}

/// Format a JSON value for the provenance table (strip quotes from strings).
pub(super) fn format_overlay_value(v: &serde_json::Value) -> String {
    match v {
        serde_json::Value::String(s) => format!("\"{s}\""),
        other => other.to_string(),
    }
}
