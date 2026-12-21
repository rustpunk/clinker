use clinker_plan::error::PipelineError;

use super::args::{GroupMembersArgs, LabelSetArgs, LintArgs, ResolveArgs};
use super::diagnostics::{AlreadyReported, render_pipeline_error, render_plan_diagnostics};
use super::explain::{format_overlay_value, op_layer_label};

/// Compile the effective (post-overlay) plan for a target under a resolution.
///
/// Applies the resolved per-source `sources:` patches and the structural op
/// stream pre-compile (via `overlay_ops`) and the `config`/`vars` clobber
/// post-compile, returning the config, the compiled plan, the overlay result
/// (whose diagnostics carry any `E113`/`E109`), and non-fatal compile
/// warnings. A compile failure (e.g. a dangling splice anchor) is a hard `Err`.
/// Why [`compile_effective_plan`] could not produce an effective plan.
///
/// Compile-gate diagnostics are carried whole rather than flattened to a
/// string: `channels resolve` renders one report per diagnostic, with the same
/// code, help, and explain pointer the identical failure gets under `run`,
/// while `channels lint` folds them into its per-target failure table. Both
/// need the parts, and a joined string has already thrown them away.
enum EffectivePlanError {
    /// Diagnostics from `config.compile()`.
    Diagnostics(Vec<clinker_core_types::Diagnostic>),
    /// A failure before compile — unreadable base file, `${VAR}` with nothing
    /// behind it, YAML syntax, or a source patch that would not apply. These
    /// carry no diagnostic code, so there is nothing to preserve.
    Setup(String),
}

impl EffectivePlanError {
    /// One line per underlying failure, for a caller assembling a summary
    /// table rather than rendering a report.
    fn lines(&self) -> Vec<String> {
        match self {
            Self::Diagnostics(diags) => diags
                .iter()
                .map(|d| format!("[{}] {}", d.code, d.message))
                .collect(),
            Self::Setup(msg) => msg.lines().map(str::to_owned).collect(),
        }
    }
}

fn compile_effective_plan(
    base_path: &std::path::Path,
    workspace_root: &std::path::Path,
    res: &clinker_channel::OverlayResolution,
) -> Result<
    (
        clinker_plan::config::PipelineConfig,
        clinker_plan::plan::CompiledPlan,
        clinker_channel::ChannelOverlayResult,
        Vec<clinker_core_types::Diagnostic>,
    ),
    EffectivePlanError,
> {
    use EffectivePlanError as E;
    let yaml = clinker_plan::yaml::read_bounded_to_string(base_path)
        .map_err(|e| E::Setup(format!("cannot read {}: {e}", base_path.display())))?;
    let interpolated = clinker_plan::config::interpolate_env_vars(&yaml, &[])
        .map_err(|e| E::Setup(format!("environment variable interpolation failed: {e}")))?;
    let mut config: clinker_plan::config::PipelineConfig =
        clinker_plan::yaml::from_str(&interpolated)
            .map_err(|e| E::Setup(format!("YAML parse error: {e}")))?;

    // Per-source patches shape the parsed config before compile, so the
    // effective DAG this reports reflects the same schema / multi-value /
    // options changes a `run --channel` would execute.
    if let Some(patches) = res.source_patches() {
        clinker_plan::config::apply_source_patches(&mut config, patches)
            .map_err(|e| E::Setup(e.to_string()))?;
    }

    let base_parent = base_path
        .parent()
        .unwrap_or_else(|| std::path::Path::new("."))
        .canonicalize()
        .unwrap_or_else(|_| std::path::PathBuf::from("."));
    let pipeline_dir = base_parent
        .strip_prefix(workspace_root)
        .unwrap_or_else(|_| std::path::Path::new(""))
        .to_path_buf();
    let mut ctx =
        clinker_plan::config::CompileContext::with_pipeline_dir(workspace_root, pipeline_dir);
    ctx.overlay_ops = res.op_stream().to_vec();

    let validation_plan = config.compile(&ctx).map_err(E::Diagnostics)?;
    let resolved_config = res
        .resolve_config(&validation_plan)
        .map_err(E::Diagnostics)?;
    ctx.config_overrides = resolved_config.into_compile_overrides();

    let (mut plan, warnings) = config
        .compile_with_diagnostics(&ctx)
        .map_err(E::Diagnostics)?;
    let overlay = res.apply_config_and_vars(&mut plan, &config);
    Ok((config, plan, overlay, warnings))
}

/// Render the effective post-overlay plan with per-node/op provenance — the
/// `channels resolve` report. Deterministic (no file sizes / timing), so it
/// snapshots cleanly.
fn render_resolved(
    plan: &clinker_plan::plan::CompiledPlan,
    overlay: &clinker_channel::ChannelOverlayResult,
    res: &clinker_channel::OverlayResolution,
    target_name: &str,
) -> String {
    use clinker_core_types::Severity;
    use clinker_plan::config::composition::LayerKind;

    let mut out = String::new();
    out.push_str(&format!("Effective plan for `{target_name}`\n"));
    match res.channel_id() {
        Some(id) => out.push_str(&format!("  channel: {id}\n")),
        None => out.push_str("  channel: <none>\n"),
    }
    if res.applied_groups().is_empty() {
        out.push_str("  groups:  <none>\n");
    } else {
        out.push_str("  groups:\n");
        for g in res.applied_groups() {
            out.push_str(&format!(
                "    - {} (priority {}, {})\n",
                g.name,
                g.priority,
                g.source.label()
            ));
        }
    }
    out.push('\n');

    out.push_str("Injected nodes:\n");
    if res.injected_nodes().is_empty() {
        out.push_str("  <none>\n");
    } else {
        for inj in res.injected_nodes() {
            out.push_str(&format!(
                "  {} <- {} [{}]\n",
                inj.node,
                inj.source,
                op_layer_label(inj.layer)
            ));
        }
    }
    out.push('\n');

    out.push_str("Config provenance (overlay-affected):\n");
    let mut rows: Vec<String> = Vec::new();
    for (_key, address, resolved) in plan.provenance().iter() {
        let Some(win) = resolved.winning_layer() else {
            continue;
        };
        if win.kind == LayerKind::PipelineDefault {
            continue;
        }
        let base = resolved
            .layer_value(LayerKind::PipelineDefault)
            .map(format_overlay_value)
            .unwrap_or_else(|| "<none>".to_string());
        // Surface the per-value lock: a `fixed:` overlay value holds against
        // every higher-precedence layer, so the winning layer here may be a
        // lower one than plain precedence would pick.
        let lock = if win.fixed { " (fixed)" } else { "" };
        let display_field = if address.call_path().is_empty() {
            format!("{}.{}", address.node_name(), address.field().name())
        } else {
            address.render()
        };
        rows.push(format!(
            "  {} = {}  [{}]{lock}  (base: {})",
            display_field,
            format_overlay_value(&resolved.value),
            win.kind,
            base
        ));
    }
    rows.sort();
    if rows.is_empty() {
        out.push_str("  <none>\n");
    } else {
        for r in rows {
            out.push_str(&r);
            out.push('\n');
        }
    }

    let diags: Vec<&clinker_core_types::Diagnostic> = overlay
        .diagnostics
        .iter()
        .filter(|d| matches!(d.severity, Severity::Error | Severity::Warning))
        .collect();
    if !diags.is_empty() {
        out.push('\n');
        out.push_str("Diagnostics:\n");
        for d in diags {
            let label = match d.severity {
                Severity::Error => "error",
                Severity::Warning => "warning",
                Severity::Note => "note",
            };
            out.push_str(&format!("  {label}: [{}] {}\n", d.code, d.message));
        }
    }

    out
}

/// `clinker channels resolve <target>` — render the effective post-overlay plan
/// for one target with per-value provenance.
pub(crate) fn run_channels_resolve(args: &ResolveArgs) -> Result<u8, Box<dyn std::error::Error>> {
    let workspace_root = args.base_dir.canonicalize()?;
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(|e| format!("clinker.toml: {e}"))?;
    let catalog =
        clinker_plan::resources::WorkspaceCatalog::load(&workspace_root, &clinker_toml.catalog)?;
    let pipeline_id = catalog_pipeline_id(&workspace_root, &clinker_toml.catalog, &args.target)?;

    let res = clinker_channel::resolve_target_channel(
        &workspace_root,
        &catalog,
        &clinker_toml.group,
        &pipeline_id,
        args.channel.as_deref(),
        &args.groups,
        !args.no_auto_groups,
    )
    .map_err(|e| format!("overlay resolution failed: {e}"))?;

    // A compile failure renders here rather than propagating as a message, so
    // the identical gate reads the same under `channels resolve` as under
    // `run`: code in the header, help below it, explain pointer attached.
    let (config, plan, overlay, warnings) =
        match compile_effective_plan(&args.target, &workspace_root, &res) {
            Ok(quad) => quad,
            Err(EffectivePlanError::Diagnostics(diags)) => {
                // Unanchored: an overlay op numbers lines in the overlay file, and
                // this path always has an overlay applied.
                render_pipeline_error(
                    &PipelineError::plan_diagnostics_unanchored(diags),
                    &args.target,
                    &[],
                );
                return Err(Box::new(AlreadyReported));
            }
            Err(e @ EffectivePlanError::Setup(_)) => return Err(e.lines().join("\n").into()),
        };
    if !warnings.is_empty() {
        render_plan_diagnostics(&warnings, &args.target, &[], false);
    }

    // Overlay report (deterministic) followed by the effective DAG for context.
    print!("{}", render_resolved(&plan, &overlay, &res, &pipeline_id));
    println!("\nEffective DAG:");
    print!("{}", plan.dag().explain_text(&config));

    // An overlay that raised an error diagnostic (e.g. an unknown config key)
    // resolves to a non-zero exit so `resolve` doubles as a targeted check.
    use clinker_core_types::Severity;
    let has_error = overlay
        .diagnostics
        .iter()
        .any(|d| matches!(d.severity, Severity::Error));
    Ok(if has_error { 1 } else { 0 })
}

/// `clinker channels lint` — compile every (target × overlay) combination in the
/// workspace and report failures. This is the full-tree scan (kept off the run
/// path, which resolves by computed lookup).
pub(crate) fn run_channels_lint(args: &LintArgs) -> Result<u8, Box<dyn std::error::Error>> {
    let workspace_root = args.base_dir.canonicalize()?;
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(|e| format!("clinker.toml: {e}"))?;

    let catalog =
        clinker_plan::resources::WorkspaceCatalog::load(&workspace_root, &clinker_toml.catalog)?;

    let mut checked = 0usize;
    let mut failures: Vec<(String, String, Vec<String>)> = Vec::new();

    for channel_id in clinker_toml.catalog.channels.keys() {
        let logical_channel = clinker_plan::resources::LogicalResourceId::parse(channel_id)?;
        let channel_dir = catalog.resolve(
            clinker_plan::resources::CatalogResourceKind::Channel,
            &logical_channel,
        )?;
        let manifest = match clinker_channel::ChannelManifest::load(
            &channel_dir.join(clinker_channel::CHANNEL_MANIFEST_FILE),
        ) {
            Ok(manifest) => manifest,
            Err(error) => {
                failures.push((
                    channel_id.clone(),
                    "channel.cfg.yaml".to_string(),
                    vec![format!("manifest error: {error}")],
                ));
                continue;
            }
        };
        for target in &manifest.channel.targets {
            let pipeline_id = target.value.clone();
            let logical_pipeline =
                match clinker_plan::resources::LogicalResourceId::parse(&pipeline_id) {
                    Ok(id) => id,
                    Err(error) => {
                        failures.push((channel_id.clone(), pipeline_id, vec![error.to_string()]));
                        continue;
                    }
                };
            let base_path = match catalog.resolve(
                clinker_plan::resources::CatalogResourceKind::Pipeline,
                &logical_pipeline,
            ) {
                Ok(path) => path.to_path_buf(),
                Err(error) => {
                    failures.push((channel_id.clone(), pipeline_id, vec![error.to_string()]));
                    continue;
                }
            };
            checked += 1;
            let res = match clinker_channel::resolve_target_channel(
                &workspace_root,
                &catalog,
                &clinker_toml.group,
                &pipeline_id,
                Some(channel_id),
                &[],
                true,
            ) {
                Ok(r) => r,
                Err(e) => {
                    failures.push((
                        channel_id.clone(),
                        pipeline_id.clone(),
                        vec![format!("resolution failed: {e}")],
                    ));
                    continue;
                }
            };

            match compile_effective_plan(&base_path, &workspace_root, &res) {
                Ok((_, _, overlay, _)) => {
                    use clinker_core_types::Severity;
                    let errs: Vec<String> = overlay
                        .diagnostics
                        .iter()
                        .filter(|d| matches!(d.severity, Severity::Error))
                        .map(|d| format!("[{}] {}", d.code, d.message))
                        .collect();
                    if !errs.is_empty() {
                        failures.push((channel_id.clone(), pipeline_id.clone(), errs));
                    }
                }
                Err(e) => {
                    failures.push((channel_id.clone(), pipeline_id.clone(), e.lines()));
                }
            }
        }
    }

    if failures.is_empty() {
        println!(
            "channels lint: OK — {checked} (target × overlay) combination(s) across {} channel(s) compiled clean",
            clinker_toml.catalog.channels.len()
        );
        Ok(0)
    } else {
        for (channel_id, target, msgs) in &failures {
            eprintln!("FAIL  channel `{channel_id}`  target `{target}`");
            for m in msgs {
                eprintln!("        {m}");
            }
        }
        eprintln!(
            "channels lint: {} failure(s) of {checked} combination(s)",
            failures.len()
        );
        Ok(1)
    }
}

/// Find the logical pipeline identity for a CLI path. Runtime overlay
/// selection never derives identity from a filename or current directory.
pub(crate) fn catalog_pipeline_id(
    workspace_root: &std::path::Path,
    catalog: &clinker_plan::resources::CatalogConfig,
    pipeline_path: &std::path::Path,
) -> Result<String, String> {
    let selected = pipeline_path
        .canonicalize()
        .map_err(|error| format!("cannot open selected pipeline: {error}"))?;
    for (id, configured) in &catalog.pipelines {
        let candidate = if configured.is_absolute() {
            configured.clone()
        } else {
            workspace_root.join(configured)
        };
        if candidate.canonicalize().ok().as_deref() == Some(selected.as_path()) {
            return Ok(id.clone());
        }
    }
    Err(
        "selected pipeline is not cataloged; add it to `[catalog.pipelines]` in clinker.toml before using channels or groups"
            .to_string(),
    )
}

/// `clinker channels group members <group>` — list the channels whose labels
/// satisfy a group's selector, evaluated through the same group-derivation
/// machinery the overlay resolver uses.
pub(crate) fn run_channels_group_members(
    args: &GroupMembersArgs,
) -> Result<u8, Box<dyn std::error::Error>> {
    let workspace_root = args.base_dir.canonicalize()?;
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(|e| format!("clinker.toml: {e}"))?;

    let groups = clinker_channel::scan_groups(&clinker_toml.group, &workspace_root)
        .map_err(diag_message("group scan failed"))?;
    let group = groups
        .iter()
        .find(|g| g.name == args.group)
        .ok_or_else(|| {
            let known: Vec<&str> = groups.iter().map(|g| g.name.as_str()).collect();
            format!(
                "no group named `{}` under the group root (known: {})",
                args.group,
                if known.is_empty() {
                    "<none>".to_string()
                } else {
                    known.join(", ")
                }
            )
        })?;

    // An explicit-only group (no `match:`) is never derived — it applies only by
    // name. Report that rather than pretend an empty membership is meaningful.
    let Some(selector) = group.selector.as_deref() else {
        println!(
            "group `{}` has no selector (explicit-only); it has no derived members",
            args.group
        );
        return Ok(0);
    };

    let channels = clinker_channel::scan_channels(&clinker_toml.channel, &workspace_root)
        .map_err(diag_message("channel scan failed"))?;

    let mut matched: Vec<String> = Vec::new();
    let mut errors: Vec<(String, String)> = Vec::new();
    for channel in &channels {
        let labels = channel
            .manifest
            .as_ref()
            .map(|m| m.labels.clone())
            .unwrap_or_default();
        // Route through CH-8 derivation so a selector error (e.g. a channel
        // missing a referenced label) surfaces transparently, never as a silent
        // non-match.
        let derivation = clinker_channel::derive_groups(std::slice::from_ref(group), &labels);
        // `derive_groups` yields one record per input group, so a single-group
        // slice always has exactly one; `first()` keeps this panic-free.
        match derivation.all().first().map(|s| &s.outcome) {
            Some(clinker_channel::SelectionOutcome::Selected { .. }) => {
                matched.push(channel.id.clone())
            }
            Some(clinker_channel::SelectionOutcome::Error(e)) => {
                errors.push((channel.id.clone(), e.to_string()))
            }
            _ => {}
        }
    }
    matched.sort();

    println!("group `{}` (match: {selector})", args.group);
    if matched.is_empty() {
        println!("  members: <none>");
    } else {
        println!("  members ({}):", matched.len());
        for id in &matched {
            println!("    - {id}");
        }
    }
    if !errors.is_empty() {
        eprintln!("  selector errors ({}):", errors.len());
        for (id, reason) in &errors {
            eprintln!("    - {id}: {reason}");
        }
        return Ok(1);
    }
    Ok(0)
}

/// `clinker channels label set <key>=<value> <id...>` — stamp/overwrite one
/// label across the named channels' manifests, idempotently.
pub(crate) fn run_channels_label_set(
    args: &LabelSetArgs,
) -> Result<u8, Box<dyn std::error::Error>> {
    let (key, raw_value) = args
        .assignment
        .split_once('=')
        .ok_or("label assignment must be `key=value`")?;
    validate_label_key(key)?;
    let value = parse_label_value(raw_value);
    let rendered = render_label_scalar(&value);

    let workspace_root = args.base_dir.canonicalize()?;
    let clinker_toml = clinker_plan::config::ClinkerToml::load_from_workspace(&workspace_root)
        .map_err(|e| format!("clinker.toml: {e}"))?;

    let mut errors: Vec<(String, String)> = Vec::new();
    let mut changed = 0usize;
    let mut unchanged = 0usize;
    for id in &args.ids {
        let dir = clinker_channel::channel_dir(&clinker_toml.channel, &workspace_root, id);
        if !dir.is_dir() {
            errors.push((
                id.clone(),
                format!("channel folder not found ({})", dir.display()),
            ));
            continue;
        }
        let manifest_path = dir.join(clinker_channel::CHANNEL_MANIFEST_FILE);
        match set_manifest_label(&manifest_path, id, key, &value) {
            Ok(LabelOutcome::Unchanged) => {
                unchanged += 1;
                println!("{id}: {key}={rendered} (unchanged)");
            }
            Ok(outcome) => {
                changed += 1;
                let verb = match outcome {
                    LabelOutcome::Updated => "set",
                    LabelOutcome::Unchanged => unreachable!(),
                };
                println!("{id}: {verb} {key}={rendered}");
            }
            Err(e) => errors.push((id.clone(), e)),
        }
    }

    println!(
        "label set: {changed} channel(s) changed, {unchanged} already current, {} error(s)",
        errors.len()
    );
    if !errors.is_empty() {
        for (id, reason) in &errors {
            eprintln!("FAIL {id}: {reason}");
        }
        return Ok(1);
    }
    Ok(0)
}

/// The effect of a `label set` on one manifest.
#[derive(Debug)]
pub(super) enum LabelOutcome {
    /// The label was added or its value changed.
    Updated,
    /// The label already had this exact value; nothing was written.
    Unchanged,
}

/// A label key must be a CXL identifier so a group selector can reference it.
pub(super) fn validate_label_key(key: &str) -> Result<(), String> {
    if key.is_empty() {
        return Err("label key is empty".to_string());
    }
    if !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
        return Err(format!(
            "invalid label key `{key}`: keys may only contain letters, digits, and `_` \
             (so a selector can reference them)"
        ));
    }
    Ok(())
}

/// Infer a label value's type from its text the way YAML scalar inference would,
/// so numeric/boolean labels compare correctly in selectors.
pub(super) fn parse_label_value(raw: &str) -> serde_json::Value {
    match raw {
        "true" => return serde_json::Value::Bool(true),
        "false" => return serde_json::Value::Bool(false),
        _ => {}
    }
    if let Ok(i) = raw.parse::<i64>() {
        return serde_json::Value::from(i);
    }
    // Only treat as float when it round-trips and actually looks numeric (a bare
    // `inf`/`nan` parses as f64 but should stay a string label).
    if raw
        .chars()
        .next()
        .map(|c| c.is_ascii_digit() || c == '-' || c == '+' || c == '.')
        .unwrap_or(false)
        && let Ok(f) = raw.parse::<f64>()
        && f.is_finite()
        && let Some(n) = serde_json::Number::from_f64(f)
    {
        return serde_json::Value::Number(n);
    }
    serde_json::Value::String(raw.to_string())
}

/// Render a scalar label value as a YAML scalar: bare when unambiguous,
/// double-quoted when it would otherwise be misread (empty, special chars, or
/// bool/number/null-looking strings).
pub(super) fn render_label_scalar(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::Bool(b) => b.to_string(),
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::String(s) => {
            if is_plain_yaml_scalar(s) {
                s.clone()
            } else {
                // Double-quoted YAML scalar with the minimal escapes.
                let escaped = s.replace('\\', "\\\\").replace('"', "\\\"");
                format!("\"{escaped}\"")
            }
        }
        // Non-scalar labels are out of the selector's scope; render defensively.
        other => other.to_string(),
    }
}

/// Whether a string can be emitted as a bare (unquoted) YAML scalar without the
/// reader reinterpreting it as another type or breaking mapping syntax.
///
/// The reader is serde-saphyr with YAML 1.1 scalar resolution, which is a
/// strictly larger recognizer than Rust's `str::parse`: it resolves booleans
/// case-insensitively (including single-letter `y`/`n`), nulls, and integers in
/// hex/octal/binary/underscore forms. This function is deliberately
/// conservative — it emits bare only for values that are unambiguously strings
/// under those rules — so a label never silently changes type on round-trip.
fn is_plain_yaml_scalar(s: &str) -> bool {
    if s.is_empty() {
        return false;
    }
    // Leading/trailing whitespace is trimmed by a plain scalar; must quote.
    if s.starts_with(char::is_whitespace) || s.ends_with(char::is_whitespace) {
        return false;
    }
    // YAML 1.1 boolean / null tokens, matched case-insensitively (the reader is
    // case-insensitive and accepts the single-letter y/n forms).
    let lower = s.to_ascii_lowercase();
    if matches!(
        lower.as_str(),
        "y" | "yes"
            | "true"
            | "on"
            | "n"
            | "no"
            | "false"
            | "off"
            | "null"
            | "~"
            | "nan"
            | "inf"
            | "-inf"
            | "+inf"
    ) {
        return false;
    }
    // A bare scalar that starts with anything but an ASCII letter risks being
    // read as a number (any digit / sign / dot / `0x`/`0o`/`0b` prefix start
    // here) or an indicator; require an alphabetic lead. Rust's number parser is
    // a further guard against letter-leading numerics like `inf`.
    if !s.starts_with(|c: char| c.is_ascii_alphabetic()) {
        return false;
    }
    if s.parse::<i64>().is_ok() || s.parse::<f64>().is_ok() {
        return false;
    }
    // Keep the character set narrow and reject interior structure that would
    // change the mapping's meaning.
    s.chars()
        .all(|c| c.is_ascii_alphanumeric() || " _./-".contains(c))
        && !s.contains(": ")
        && !s.ends_with(':')
        && !s.contains(" #")
}

/// Set (or overwrite) `key` to `value` in a channel manifest, rewriting only the
/// top-level `labels:` block. Idempotent: an identical value writes nothing.
pub(super) fn set_manifest_label(
    manifest_path: &std::path::Path,
    channel_id: &str,
    key: &str,
    value: &serde_json::Value,
) -> Result<LabelOutcome, String> {
    if !manifest_path.exists() {
        return Err(format!(
            "channel `{channel_id}` has no {}; create it with `channel.targets` before setting labels",
            clinker_channel::CHANNEL_MANIFEST_FILE
        ));
    }

    let original = clinker_plan::yaml::read_bounded_to_string(manifest_path)
        .map_err(|e| format!("reading {}: {e}", manifest_path.display()))?;
    // Parse-validate and read the current labels through the CH-2 model.
    let manifest = clinker_channel::ChannelManifest::load(manifest_path)
        .map_err(|e| format!("{}: {e}", manifest_path.display()))?;

    if manifest.labels.get(key) == Some(value) {
        return Ok(LabelOutcome::Unchanged);
    }

    let mut labels = manifest.labels.clone();
    labels.insert(key.to_string(), value.clone());
    let block = render_labels_block(&labels.into_iter().collect::<Vec<_>>());

    let new_text = splice_top_level_block(&original, "labels", &block);
    if new_text == original {
        return Ok(LabelOutcome::Unchanged);
    }
    std::fs::write(manifest_path, new_text)
        .map_err(|e| format!("writing {}: {e}", manifest_path.display()))?;
    Ok(LabelOutcome::Updated)
}

/// Render a `labels:` block as YAML lines (block style, deterministic order).
fn render_labels_block(labels: &[(String, serde_json::Value)]) -> Vec<String> {
    let mut lines = vec!["labels:".to_string()];
    for (k, v) in labels {
        lines.push(format!("  {k}: {}", render_label_scalar(v)));
    }
    lines
}

/// Replace the top-level `<key>:` block (that line plus its indented body) with
/// `block`, or insert `block` (after a `channel:` block if present, else at end)
/// when the key is absent. Preserves every other line, including comments.
fn splice_top_level_block(text: &str, key: &str, block: &[String]) -> String {
    let had_trailing_newline = text.ends_with('\n');
    // Preserve the file's line ending: `lines()` strips `\r`, so re-join with the
    // same terminator the manifest already used rather than forcing LF.
    let newline = if text.contains("\r\n") { "\r\n" } else { "\n" };
    let lines: Vec<&str> = text.lines().collect();

    let key_line = lines.iter().position(|l| top_level_key(l) == Some(key));

    let mut out: Vec<String> = Vec::new();
    match key_line {
        Some(start) => {
            let end = block_extent(&lines, start);
            out.extend(lines[..start].iter().map(|s| s.to_string()));
            out.extend(block.iter().cloned());
            out.extend(lines[end..].iter().map(|s| s.to_string()));
        }
        None => {
            // Insert after the `channel:` block if there is one, else at the end.
            let insert_at = match lines
                .iter()
                .position(|l| top_level_key(l) == Some("channel"))
            {
                Some(c) => block_extent(&lines, c),
                None => lines.len(),
            };
            out.extend(lines[..insert_at].iter().map(|s| s.to_string()));
            out.extend(block.iter().cloned());
            out.extend(lines[insert_at..].iter().map(|s| s.to_string()));
        }
    }

    let mut joined = out.join(newline);
    if had_trailing_newline {
        joined.push_str(newline);
    }
    joined
}

/// The extent of a top-level block: the key line at `start` up to (excluding)
/// the next top-level mapping key, or end of input.
///
/// The block ends at the next *key* — not merely the next column-0 line — so a
/// column-0 comment or blank interleaved between indented body lines stays
/// inside the block rather than splitting it (which would orphan the body lines
/// after it into invalid YAML). The cost is that a comment sitting inside the
/// replaced block is dropped; for the `labels:` rewrite this is a bounded,
/// block-local formatting loss, never a correctness hazard.
fn block_extent(lines: &[&str], start: usize) -> usize {
    let mut end = start + 1;
    while end < lines.len() && top_level_key(lines[end]).is_none() {
        end += 1;
    }
    end
}

/// The key name of a top-level (column-0) mapping entry line, or `None` for
/// indented lines, comments, blanks, and list items.
fn top_level_key(line: &str) -> Option<&str> {
    let first = line.chars().next()?;
    if first.is_whitespace() || first == '#' || first == '-' {
        return None;
    }
    let key = line.split_once(':')?.0;
    if key.is_empty() || key.contains(' ') {
        return None;
    }
    Some(key)
}

/// Build a closure that renders channel/group scan diagnostics into a message.
pub(crate) fn diag_message(
    prefix: &'static str,
) -> impl FnOnce(Vec<clinker_core_types::Diagnostic>) -> String {
    move |diags| {
        let msgs: Vec<String> = diags
            .iter()
            .map(|d| format!("[{}] {}", d.code, d.message))
            .collect();
        format!("{prefix}: {}", msgs.join("; "))
    }
}
