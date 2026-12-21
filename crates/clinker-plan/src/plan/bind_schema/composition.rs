//! Composition body binding (`bind_composition`) and boundary validation.

use super::bind_loop::bind_schema_inner;
use super::schema_cxl::{resolve_use_path, schema_from_field_names};
use super::validation::{
    authored_value_span, build_body_scoped_vars, populate_body_config, span_for_node,
};
use super::{BindContext, CompileArtifacts, MAX_COMPOSITION_DEPTH};
use crate::config::compile_context::CompileContext;
use crate::config::composition::{
    CompositionFile, CompositionSignature, LayerKind, OutputAlias, PortDecl, ProvenanceDb,
    ResolvedValue, ResourceBinding,
};
use crate::config::pipeline_node::PipelineNode;
use crate::plan::PlanNodeId;
use crate::plan::composition_body::{BoundBody, CompositionBodyId};
use crate::plan::execution::{CompiledResourceRequirement, CompiledSourceInstance};
use crate::resources::WorkspaceCatalog;
use crate::yaml::Spanned;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan};
use clinker_format::SourceSchema;
use cxl::typecheck::{QualifiedField, Row, RowTail, Type};
use indexmap::IndexMap;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::Path;

/// Immutable call-site inputs to [`bind_composition`]: the node's name and
/// `use:` path, plus the three call-site maps (`inputs:`, `config:`,
/// `resources:`) read off the
/// `PipelineNode::Composition` variant. Grouped so the mutable binding
/// accumulators (`diags`, `bind_ctx`, `artifacts`, parent scope) stay
/// visually distinct from the read-only call-site data the function
/// validates against the resolved signature.
pub(super) struct CompositionBindParams<'a> {
    pub(super) node_name: &'a str,
    /// The call-site composition node's stable identity. Keys the body
    /// assignment so two compositions named the same in disjoint scopes
    /// (or sharing a name with a top-level node) get distinct entries.
    pub(super) node_id: PlanNodeId,
    pub(super) use_path: &'a Path,
    pub(super) call_inputs: &'a IndexMap<String, String>,
    pub(super) call_config: &'a IndexMap<String, serde_json::Value>,
    pub(super) call_resources: &'a IndexMap<String, ResourceBinding>,
    pub(super) span: Span,
}

/// Bind a composition body at its call-site boundary.
///
/// This is the `PipelineNode::Composition` arm of `bind_schema_inner`.
/// It recursively binds the body as a sub-problem within a nested scope
/// (preserve-and-recurse, not flatten-and-splice).
pub(super) fn bind_composition(
    params: &CompositionBindParams<'_>,
    diags: &mut Vec<Diagnostic>,
    bind_ctx: &mut BindContext<'_>,
    artifacts: &mut CompileArtifacts,
    parent_schema_by_name: &mut HashMap<String, Row>,
    parent_declared_multiple_by_name: &mut HashMap<String, BTreeSet<String>>,
) {
    let &CompositionBindParams {
        node_name,
        node_id,
        use_path,
        call_inputs,
        call_config,
        call_resources,
        span,
    } = params;
    // 1. Resolve use_path to workspace-relative key and look up in symbol_table.
    let resolved_path = resolve_use_path(
        use_path,
        &bind_ctx.origin_dir,
        bind_ctx.ctx.workspace_root(),
        bind_ctx.symbol_table,
    );
    let signature = match bind_ctx.symbol_table.get(&resolved_path) {
        Some(sig) => sig,
        None => {
            diags.push(Diagnostic::error(
                "E103",
                format!(
                    "composition node {node_name:?}: `use: {}` does not match any \
                     .comp.yaml in the workspace",
                    use_path.display()
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            return;
        }
    };

    // 2. Cycle detection: check use_path_stack and depth guard.
    if bind_ctx.use_path_stack.contains(&resolved_path) {
        let cycle: Vec<String> = bind_ctx
            .use_path_stack
            .iter()
            .map(|p| p.display().to_string())
            .chain(std::iter::once(resolved_path.display().to_string()))
            .collect();
        diags.push(Diagnostic::error(
            "E107",
            format!("cycle in composition `use:` graph: {}", cycle.join(" -> ")),
            LabeledSpan::primary(span, String::new()),
        ));
        return;
    }
    if bind_ctx.depth > MAX_COMPOSITION_DEPTH {
        diags.push(Diagnostic::error(
            "E107",
            format!(
                "composition nesting too deep (>{MAX_COMPOSITION_DEPTH}) \
                 at node {node_name:?}"
            ),
            LabeledSpan::primary(span, String::new()),
        ));
        return;
    }

    // 3. Validate call-site inputs against signature.
    let mut has_errors = false;
    if !validate_inputs(call_inputs, signature, node_name, span, diags) {
        has_errors = true;
    }

    // 4. Validate call-site config against signature.
    if !validate_config(call_config, signature, node_name, span, diags) {
        has_errors = true;
    }

    // 5. Validate every logical resource binding against the declared slot.
    if !validate_resources(
        call_resources,
        signature,
        bind_ctx.resource_catalog,
        node_name,
        span,
        diags,
    ) {
        has_errors = true;
    }

    if has_errors {
        return;
    }

    // 5b. Populate provenance entries for each resolved config param.
    populate_config_provenance(
        call_config,
        signature,
        node_id,
        node_name,
        span,
        &mut artifacts.provenance,
    );

    // 6. Build input port rows: validate upstream satisfies port schema,
    //    build Row::open(declared, fresh_tail) for each port.
    let input_port_rows = match build_input_port_rows(
        call_inputs,
        signature,
        parent_schema_by_name,
        &mut artifacts.next_tail_var,
        node_name,
        span,
        diags,
    ) {
        Some(rows) => rows,
        None => return, // E102 errors already pushed
    };

    // 7. Re-read body from disk and verify it is the same snapshot module
    // closure discovery admitted earlier in this compile invocation.
    let mut body_file = match read_and_parse_body(
        &signature.source_path,
        &resolved_path,
        bind_ctx.ctx,
        artifacts,
        node_name,
        span,
        diags,
    ) {
        Some(f) => f,
        None => return,
    };

    // 7a. Apply any channel `sources:` patch addressed at a source declared
    // inside this composition body (qualified key `<this-node>.<inner-source>`).
    // These could not be applied at patch time because the body is expanded
    // only here; apply them to the freshly re-read body so its source nodes
    // carry the channel's schema / options / array changes before the body
    // binds, exactly as a top-level source patch shapes a top-level source
    // before it binds. An unknown inner source or a failed op abandons the
    // body with a spanned diagnostic naming the call site and body file.
    //
    // Gate on `depth == 0`: a qualified key names a TOP-LEVEL composition node
    // (`apply_source_patches` validates the alias against `config.nodes` only,
    // and a two-dot key naming a source inside a *nested* body is rejected).
    // The patch map is keyed by bare node name, so without this gate a patch
    // keyed for a top-level composition would also match a same-named
    // composition node nested inside another body and mutate the wrong body.
    // `depth` is 0 here only for top-level call sites — it is incremented at
    // step 8 before recursing into a body — so this restricts application to
    // the top-level composition the qualified key actually addresses.
    if bind_ctx.depth == 0
        && let Some(inner_patches) = bind_ctx.ctx.body_source_patches.get(node_name)
    {
        for (inner_source, patch) in inner_patches {
            let Some(source_body) =
                crate::config::patch::source_body_in_nodes(&mut body_file.nodes, inner_source)
            else {
                // Match the channel-patch family: the E-code is embedded in the
                // message so it survives the messages-only compile-error render,
                // as the top-level `[E230]` unknown-source error does.
                diags.push(Diagnostic::error(
                    "E230",
                    format!(
                        "[E230] composition node {node_name:?}: body file {}: channel source \
                         patch targets unknown source {inner_source:?}: no source node by that \
                         name in the composition body",
                        resolved_path.display()
                    ),
                    LabeledSpan::primary(span, String::new()),
                ));
                return;
            };
            if let Err(err) =
                crate::config::patch::apply_patch_to_source_body(source_body, patch, inner_source)
            {
                let raw = match err {
                    crate::config::ConfigError::Validation(m) => m,
                    other => other.to_string(),
                };
                let (code, detail) = crate::config::patch::split_diagnostic_code(&raw);
                diags.push(Diagnostic::error(
                    code,
                    format!(
                        "[{code}] composition node {node_name:?}: body file {}: {detail}",
                        resolved_path.display()
                    ),
                    LabeledSpan::primary(span, String::new()),
                ));
                return;
            }
        }
    }

    // 7b. Resolve every authored body Source through one explicit resource
    // slot before the ordinary body bind. Synthetic input-port Sources are
    // introduced later and deliberately do not appear in this inventory:
    // they receive parent records and do not open an external dataset.
    let pending_source_requirements = match compile_body_source_requirements(
        &body_file.nodes,
        signature,
        call_resources,
        bind_ctx.resource_catalog,
        node_name,
        &resolved_path,
        diags,
    ) {
        Some(requirements) => requirements,
        None => return,
    };

    // 7c. Body nodes never flow through top-level config validation
    // (`validate_config` sees only the call-site pipeline's own nodes),
    // so run the shared node-scoped checks here. Without this pass a
    // body Envelope with a wired `trailer:` — or a Transform with a
    // reserved `declares:` name, a mistyped declare default, a zero
    // `batch_size`, or an invalid log directive — reaches the executor
    // and dies as an internal error instead of a compile diagnostic.
    // Emit one E115 per violation and abandon the body, mirroring the
    // other early-outs.
    {
        let violations = crate::config::pipeline::validate_node_configs(&body_file.nodes);
        if !violations.is_empty() {
            for violation in violations {
                diags.push(Diagnostic::error(
                    "E115",
                    format!(
                        "composition node {node_name:?}: body file {}: {}",
                        resolved_path.display(),
                        violation.message
                    ),
                    LabeledSpan::primary(
                        span_for_node(&body_file.nodes[violation.node_index]),
                        String::new(),
                    ),
                ));
            }
            return;
        }
    }

    // 7d. A body Source/Output CSV `delimiter` / `quote_char` is only ever
    // rejected at runtime by the writer's single-byte lowering guard, because
    // top-level `validate_config` (which runs the same check) sees only the
    // call-site pipeline's own nodes. Run the shared byte-option check here so
    // an empty, multi-character, or non-ASCII value on a body node fails at
    // compile / `--explain` — the same stage a top-level node is rejected at —
    // rather than after the run has already started producing output. Collect
    // every violation, then abandon the body, mirroring the E115 pass above.
    {
        let mut has_csv_violation = false;
        for spanned in &body_file.nodes {
            let node_span = span_for_node(spanned);
            let mut check = |result: Result<(), crate::config::ConfigError>| {
                if let Err(err) = result {
                    let raw = match err {
                        crate::config::ConfigError::Validation(m) => m,
                        other => other.to_string(),
                    };
                    diags.push(Diagnostic::error(
                        "E115",
                        format!(
                            "composition node {node_name:?}: body file {}: {raw}",
                            resolved_path.display()
                        ),
                        LabeledSpan::primary(node_span, String::new()),
                    ));
                    has_csv_violation = true;
                }
            };
            match &spanned.value {
                PipelineNode::Source { config, .. } => {
                    if let crate::config::InputFormat::Csv(Some(opts)) = &config.source.format {
                        if let Some(delimiter) = opts.delimiter.as_deref() {
                            check(crate::config::pipeline::validate_csv_byte_option(
                                "source",
                                &config.source.name,
                                "delimiter",
                                delimiter,
                            ));
                        }
                        if let Some(quote_char) = opts.quote_char.as_deref() {
                            check(crate::config::pipeline::validate_csv_byte_option(
                                "source",
                                &config.source.name,
                                "quote_char",
                                quote_char,
                            ));
                        }
                    }
                }
                PipelineNode::Sink { config, .. } => {
                    if let crate::config::OutputFormat::Csv(Some(opts)) = &config.sink.format
                        && let Some(delimiter) = opts.delimiter.as_deref()
                    {
                        check(crate::config::pipeline::validate_csv_byte_option(
                            "output",
                            &config.sink.name,
                            "delimiter",
                            delimiter,
                        ));
                    }
                }
                _ => {}
            }
        }
        if has_csv_violation {
            return;
        }
    }

    // 7e. Resolve external `.schema.yaml` (`SourceSchema::File`) references on
    // body Source and Sink nodes to their inline column form, each path
    // resolved relative to the composition file's own directory. Top-level
    // nodes have their externals resolved at parse time by
    // `resolve_and_hash_external_schemas`; body files are re-read here and
    // never pass through that fold. Two consequences motivate resolving them:
    // a body Output's declared-decimal `scale` and fixed-width column widths
    // both read through `SourceSchema::as_columns`, which yields `None` for an
    // unresolved `File`, so the write boundary silently skips scale rounding;
    // and a body Source's `File` would otherwise resolve against the process
    // working directory (`resolve_source_columns`) instead of the composition
    // directory. Resolving in place, before the body binds and lowers, fixes
    // both. The pipeline-identity fold of the referenced content is
    // intentionally not mirrored here.
    {
        let comp_dir = signature
            .source_path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_default();
        // Pass 1: immutable walk loading each external file once.
        let mut resolved: Vec<(usize, SourceSchema)> = Vec::new();
        for (idx, spanned) in body_file.nodes.iter().enumerate() {
            let (rel, node_label) = match &spanned.value {
                PipelineNode::Source { config, .. } => match &config.schema {
                    SourceSchema::File(rel) => (rel, format!("source {:?}", config.source.name)),
                    _ => continue,
                },
                PipelineNode::Sink { config, .. } => match &config.sink.schema {
                    Some(SourceSchema::File(rel)) => {
                        (rel, format!("output {:?}", config.sink.name))
                    }
                    _ => continue,
                },
                _ => continue,
            };
            let path = comp_dir.join(rel);
            match crate::schema::load_source_schema(&path) {
                Ok(inline) => resolved.push((idx, inline)),
                Err(e) => {
                    diags.push(Diagnostic::error(
                        "E157",
                        format!(
                            "composition node {node_name:?}: body file {}: {node_label} declares \
                             an external schema file {rel:?} that failed to load: {e}",
                            resolved_path.display()
                        ),
                        LabeledSpan::primary(span_for_node(spanned), String::new()),
                    ));
                    return;
                }
            }
        }
        // Pass 2: write each resolved inline schema back onto its body node.
        for (idx, inline) in resolved {
            match &mut body_file.nodes[idx].value {
                PipelineNode::Source { config, .. } => config.schema = inline,
                PipelineNode::Sink { config, .. } => config.sink.schema = Some(inline),
                _ => {}
            }
        }
    }

    // 7f. The multi-value gates (E358 / E359 / E360 / E361) and the E363
    // `record_path` grammar gate, which the call-site pipeline runs over its
    // OWN `nodes:` — a list that never contains a body's nodes. Without this
    // pass a body source declaring the retired `array_paths:`, a `multiple:
    // true` column its format cannot produce, a malformed `split_to_rows`
    // block, or an XPath-shaped `record_path` reaches the executor ungated and
    // emits one record per document — or none at all — where the author asked
    // for one per element. The XML reader's construction-time
    // nesting/duplicate rejection used to catch part of that for body sources
    // and was replaced by the plan-time gate, so running the gate here is what
    // keeps the replacement whole. Runs after 7d so an external `.schema.yaml`
    // is already folded inline and the gates see its columns. Collect every
    // finding, then abandon the body, mirroring the passes above.
    {
        let faults = crate::config::multi_value::source_node_faults(&body_file.nodes)
            .into_iter()
            .chain(crate::config::multi_value::sink_node_faults(
                &body_file.nodes,
            ))
            .chain(crate::config::record_path::record_path_faults(
                &body_file.nodes,
            ));
        let mut has_node_config_violation = false;
        for fault in faults {
            diags.push(
                Diagnostic::error(
                    fault.code,
                    format!(
                        "composition node {node_name:?}: body file {}: {}",
                        resolved_path.display(),
                        fault.message
                    ),
                    LabeledSpan::primary(
                        span_for_node(&body_file.nodes[fault.node_index]),
                        String::new(),
                    ),
                )
                .with_help(fault.help),
            );
            has_node_config_violation = true;
        }
        for fault in crate::config::output_mapping::output_mapping_faults_spanned(&body_file.nodes)
        {
            diags.push(
                Diagnostic::error(
                    fault.code,
                    format!(
                        "composition node {node_name:?}: body file {}: {}",
                        resolved_path.display(),
                        fault.message
                    ),
                    LabeledSpan::primary(
                        fault
                            .item_line
                            .map(Span::line_only)
                            .unwrap_or_else(|| span_for_node(&body_file.nodes[fault.node_index])),
                        String::new(),
                    ),
                )
                .with_help(fault.help),
            );
            has_node_config_violation = true;
        }
        if has_node_config_violation {
            return;
        }
    }

    // 8. Enter nested scope.
    let body_id = artifacts.fresh_body_id();

    // Save parent state and set up nested scope.
    let saved_enclosing = std::mem::take(&mut bind_ctx.enclosing_scope_names);
    let saved_origin_dir = std::mem::replace(
        &mut bind_ctx.origin_dir,
        // Set origin_dir to the composition file's directory (workspace-relative)
        // so nested `use:` paths resolve correctly.
        resolved_path
            .parent()
            .unwrap_or(Path::new(""))
            .to_path_buf(),
    );
    // Composition bodies are sealed from parent scoped vars by default
    // — the body sees an empty `ScopedVarsRegistry` and the
    // resolver rejects every `$pipeline.<custom>` / `$source.<custom>` /
    // `$record.<custom>` read with the standard "unknown member"
    // diagnostic.
    //
    // Opt-in inheritance via the composition's
    // `_compose.scoped_vars` schema: for each `(scope, key)` declared
    // in `signature.scoped_vars_schema`, if the parent has a matching
    // declaration with the same type, the body's registry includes it.
    // Mismatches (parent missing the var, or type doesn't match) emit
    // E174.
    let saved_scoped_vars = std::mem::take(&mut bind_ctx.scoped_vars);
    let mut body_scoped_vars = build_body_scoped_vars(
        &signature.scoped_vars_schema,
        &saved_scoped_vars,
        &signature.name,
        span,
        diags,
    );
    // Wire `$config.<param>` for this instantiation's body: the declared
    // types drive resolve/typecheck, and the resolved values drive the
    // compile-time fold (see `fold_body_config`). Two call sites of the same
    // composition with different config therefore compile to different bodies.
    populate_body_config(
        &mut body_scoped_vars,
        signature,
        node_name,
        call_config,
        &bind_ctx.ctx.config_overrides,
    );
    bind_ctx.scoped_vars = body_scoped_vars;
    // The new enclosing_scope is the parent's node names (for E108).
    bind_ctx.enclosing_scope_names = parent_schema_by_name.keys().cloned().collect();
    // Also include the enclosing scope's names so nested compositions
    // can detect references to any ancestor scope.
    bind_ctx
        .enclosing_scope_names
        .extend(saved_enclosing.iter().cloned());

    bind_ctx.use_path_stack.push(resolved_path.clone());
    bind_ctx.depth += 1;

    // Seed body_schema_by_name with input port rows.
    let mut body_schema_by_name: HashMap<String, Row> = HashMap::new();
    let mut body_declared_multiple_by_name: HashMap<String, BTreeSet<String>> = HashMap::new();
    for (port_name, row) in &input_port_rows {
        body_schema_by_name.insert(port_name.clone(), row.clone());
        let declared_multiple = call_inputs
            .get(port_name)
            .and_then(|upstream| parent_declared_multiple_by_name.get(upstream))
            .cloned()
            .unwrap_or_default();
        body_declared_multiple_by_name.insert(port_name.clone(), declared_multiple);
    }

    // Reject duplicate body node names (E001) before minting. The
    // top-level E001 pass in `validate_acyclic` never sees body files, so a
    // body with two same-named nodes would otherwise collapse to ONE
    // `PlanNodeId` at the pre-mint below (`entry().or_insert_with`), which
    // both trips the `rebuild_id_index` coverage assert in debug and
    // silently aliases the two nodes' compiled programs in release. Emit
    // one diagnostic per offending node and abandon this body — leaving it
    // unbound mirrors the other `bind_composition` early-outs.
    {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut has_duplicate = false;
        for spanned in &body_file.nodes {
            let n_name = spanned.value.name();
            if !seen.insert(n_name) {
                has_duplicate = true;
                diags.push(Diagnostic::error(
                    "E001",
                    format!(
                        "composition node {node_name:?}: body file {} declares \
                         duplicate node name: {n_name:?}",
                        resolved_path.display()
                    ),
                    LabeledSpan::primary(span_for_node(spanned), String::new()),
                ));
            }
        }
        if has_duplicate {
            return;
        }
    }

    // Reject a dotted body node name (E010) on the same grounds and with
    // the same message as the top-level pass, which never sees body files.
    // A body node's key is the call-site path joined to its name, so a `.`
    // in the name is a second join the reader cannot tell from the first.
    {
        let mut has_dotted = false;
        for spanned in &body_file.nodes {
            if let Some(diag) = crate::config::pipeline::dotted_node_name_diagnostic(
                spanned.value.name(),
                LabeledSpan::primary(span_for_node(spanned), String::new()),
            ) {
                has_dotted = true;
                diags.push(diag);
            }
        }
        if has_dotted {
            return;
        }
    }

    // Pre-mint a stable id per body node and per synthetic input-port
    // source BEFORE binding, so the bind walk can key this body's typed /
    // combine side-table entries by id — body node ids are not available
    // at lowering time, which runs after binding. Step-14 lowering CARRIES
    // these ids onto the body `PlanNode`s rather than minting fresh, so an
    // id is minted exactly once per node and two instantiations of one
    // composition body still get disjoint id sets (the shared counter
    // advances on each pre-mint). Body names are unique here (the E001 pass
    // above rejected duplicates), so each `or_insert_with` mints exactly
    // once. Port-source ids are minted into a separate map because a port
    // name and a body-internal node name can legally collide; each is
    // consumed in its own lowering context.
    let mut body_node_ids: HashMap<String, PlanNodeId> = HashMap::new();
    for spanned in &body_file.nodes {
        let n_name = spanned.value.name().to_string();
        body_node_ids
            .entry(n_name)
            .or_insert_with(|| artifacts.fresh_node_id());
    }
    let mut body_port_source_ids: HashMap<String, PlanNodeId> = HashMap::new();
    for (port_name, _row) in &input_port_rows {
        body_port_source_ids
            .entry(port_name.clone())
            .or_insert_with(|| artifacts.fresh_node_id());
    }

    let source_instances: Vec<CompiledSourceInstance> = pending_source_requirements
        .into_iter()
        .map(|(source_name, resource)| {
            CompiledSourceInstance::composition_body(
                body_id.into(),
                body_node_ids[&source_name],
                source_name,
                resource,
            )
        })
        .collect();

    // Recursive bind_schema on body nodes.
    bind_schema_inner(
        &body_file.nodes,
        &body_node_ids,
        diags,
        bind_ctx,
        artifacts,
        &mut body_schema_by_name,
        &mut body_declared_multiple_by_name,
    );

    // Restore parent state.
    bind_ctx.depth -= 1;
    bind_ctx.use_path_stack.pop();
    bind_ctx.enclosing_scope_names = saved_enclosing;
    bind_ctx.scoped_vars = saved_scoped_vars;
    bind_ctx.origin_dir = saved_origin_dir;

    // 9. Compute output rows from signature.outputs → body schemas.
    let output_port_rows = compute_output_rows(&signature.outputs, &body_schema_by_name);

    // 10. W101 check: body-declared columns shadowing input port pass-throughs.
    check_w101_shadows(
        &input_port_rows,
        &output_port_rows,
        &body_schema_by_name,
        signature,
        node_name,
        span,
        diags,
    );

    // 11. Collect nested body ids from artifacts (bodies added during recursive call).
    let nested_body_ids: Vec<CompositionBodyId> = artifacts
        .composition_body_assignments
        .values()
        .copied()
        .filter(|id| {
            // Only include bodies that were added after our body_id was allocated.
            id.0 > body_id.0
        })
        .collect();

    // 12. Persist body per-node rows.
    let body_rows: HashMap<String, Row> = body_schema_by_name.clone();

    // 13. Empty-body rejection (E111). A composition with zero body
    // nodes has nothing to execute and would silently no-op at runtime,
    // which is the strict rejection pattern enforced by
    // StreamSets / Camel / Logstash. Reject at bind time so authors
    // see the bug at compile rather than as missing output rows.
    if body_file.nodes.is_empty() {
        diags.push(Diagnostic::error(
            "E111",
            format!(
                "composition node {node_name:?}: body file {} has zero nodes",
                resolved_path.display()
            ),
            LabeledSpan::primary(span, String::new()),
        ));
        return;
    }

    // 14. Lower body nodes to PlanNodes via the shared lowering
    // function and build a mini-DAG keyed by NodeIndex. The body
    // executor walks this graph topologically using the same
    // dispatcher entry as the top-level walker — edges come from
    // each body node's declared `input:` field, mirroring the
    // edge-wiring loop in top-level `PipelineConfig::compile()`.
    use crate::plan::execution::{DependencyType, PlanEdge};
    use petgraph::graph::DiGraph;

    let mut body_graph: DiGraph<crate::plan::execution::PlanNode, PlanEdge> = DiGraph::new();
    let mut body_name_to_idx: std::collections::HashMap<String, petgraph::graph::NodeIndex> =
        std::collections::HashMap::new();

    // 14a. Synthesize a `PlanNode::Source` per declared input port. The
    // body's mini-DAG sees ports as first-class root nodes — body
    // consumers reference them by name through the same edge-wiring
    // pass that handles body-internal references, and the dispatcher
    // walks them via the standard Source arm with pre-seeded records
    // from the parent scope. Without these synthetics, multi-port
    // consumers (notably combine, whose `input:` map keys ARE port
    // names) would have no incoming edges in the body DAG and fail
    // their predecessor-by-name lookup at dispatch time.
    //
    // The synthetic node's `output_schema` adopts the parent source's
    // declared columns (the schema records actually carry at runtime),
    // not the port's declared columns — port rows declare a subset
    // and rely on Open-tail pass-through, but records flowing in
    // already carry every parent column.
    for (port_name, _port_row) in &input_port_rows {
        let parent_node_name = match call_inputs.get(port_name) {
            Some(n) => n.as_str(),
            None => continue, // optional port not bound — skip
        };
        let parent_row = match parent_schema_by_name.get(parent_node_name) {
            Some(r) => r,
            None => continue, // upstream missing — already diagnosed
        };
        let port_schema =
            schema_from_field_names(parent_row.field_names().map(|qf| qf.name.as_ref()));
        // Carry the port-source id pre-minted before binding (never
        // re-mint), so it never collides with a top-level or body node id.
        let port_source = crate::plan::execution::PlanNode::Source {
            name: port_name.clone(),
            id: body_port_source_ids[port_name],
            span,
            resolved: None,
            output_schema: port_schema,
        };
        let idx = body_graph.add_node(port_source);
        body_name_to_idx.insert(port_name.clone(), idx);
    }

    for spanned in &body_file.nodes {
        let saphyr_line = spanned.referenced.line();
        let body_span = if saphyr_line > 0 {
            clinker_core_types::span::Span::line_only(saphyr_line as u32)
        } else {
            clinker_core_types::span::Span::SYNTHETIC
        };
        let n = &spanned.value;
        let n_name = n.name().to_string();
        // Body nodes are lowered without the top-level
        // parallelism/index enrichment — those live on the
        // top-level mini-DAG. Body aggregate retraction-mode flags are
        // re-derived after the body's mini-DAG is built, alongside the
        // top-level pass that walks the lattice. Lowering only stamps
        // the strict default; `apply_retraction_flags` rewrites it.
        let lower_ctx = crate::config::LoweringCtx::default();
        // Carry the body node's id pre-minted before binding (never
        // re-mint), so the typed/combine entries the bind walk keyed by
        // this id resolve to the node lowered here.
        let node_id = body_node_ids[&n_name];
        if let Some(mut plan_node) = crate::config::lower_node_to_plan_node(
            n, node_id, body_span, artifacts, &lower_ctx, diags,
        ) {
            if let crate::plan::execution::PlanNode::Source {
                resolved: Some(payload),
                ..
            } = &mut plan_node
            {
                payload.resource = source_instances
                    .iter()
                    .find(|instance| instance.id().source_node == node_id)
                    .and_then(CompiledSourceInstance::resource)
                    .cloned();
            }
            let idx = body_graph.add_node(plan_node);
            body_name_to_idx.insert(n_name, idx);
        }
    }

    // Wire edges by walking each body node's `input:` reference(s).
    // `input_full_reference` strips ports lazily; the producer key is
    // the bare node name (the part before `.`).
    fn body_strip_port(r: &str) -> &str {
        r.split('.').next().unwrap_or(r)
    }
    for spanned in &body_file.nodes {
        let n = &spanned.value;
        let consumer_name = n.name().to_string();
        let Some(&consumer_idx) = body_name_to_idx.get(consumer_name.as_str()) else {
            continue;
        };
        let mut wire = |producer_full: &str, port: Option<String>| {
            let producer_key = body_strip_port(producer_full);
            // Body-internal references resolve through name_to_idx;
            // references to a signature input port don't produce a
            // graph edge — port seeding is handled at composition
            // entry by the executor through the live edge graph.
            if let Some(&producer_idx) = body_name_to_idx.get(producer_key) {
                // Tag the producer output port a `<route>.<branch>` (or
                // bare-name) reference draws from, mirroring the top-level
                // wiring so the body executor routes Route branches off the
                // live edge graph too.
                let producer_port = crate::config::resolve_producer_port(
                    &body_graph[producer_idx],
                    producer_full,
                    producer_key,
                    &consumer_name,
                );
                body_graph.add_edge(
                    producer_idx,
                    consumer_idx,
                    PlanEdge {
                        dependency_type: DependencyType::Data,
                        port,
                        producer_port,
                    },
                );
            }
        };
        match n {
            // Sources are roots and Compositions inside the body are
            // call-sites whose own input(s) come from upstream nodes
            // in the body — wire those, the same way top-level
            // compile() does.
            PipelineNode::Source { .. } => {}
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. }
            | PipelineNode::Sink { header, .. } => {
                let r = match &header.input.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                };
                wire(&r, None);
            }
            PipelineNode::Composition {
                inputs: nested_inputs,
                ..
            } => {
                // Composition's named-port `inputs:` map is the
                // authoritative call-site binding. Each entry produces
                // one port-tagged edge — the dispatcher walks
                // incoming edges and reads the tag to harvest records
                // per port. `header.input:` is YAML-shape obligation
                // for the shared `NodeHeader` struct but is redundant
                // for a Composition's wiring (every required port is
                // already covered by `inputs:` per E104), so it does
                // not produce its own edge.
                for (port_name, upstream) in nested_inputs {
                    wire(upstream, Some(port_name.clone()));
                }
            }
            PipelineNode::Merge { header, .. } => {
                for inp in &header.inputs {
                    let r = match &inp.value {
                        crate::config::node_header::NodeInput::Single(s) => s.clone(),
                        crate::config::node_header::NodeInput::Port { node, port } => {
                            format!("{node}.{port}")
                        }
                    };
                    wire(&r, None);
                }
            }
            PipelineNode::Combine { header, .. } => {
                for ni in header.input.values() {
                    let r = match &ni.value {
                        crate::config::node_header::NodeInput::Single(s) => s.clone(),
                        crate::config::node_header::NodeInput::Port { node, port } => {
                            format!("{node}.{port}")
                        }
                    };
                    wire(&r, None);
                }
            }
            PipelineNode::Envelope { header, .. } => {
                let refs = std::iter::once(&header.body)
                    .chain(header.header.iter())
                    .chain(header.trailer.iter());
                for ni in refs {
                    let r = match &ni.value {
                        crate::config::node_header::NodeInput::Single(s) => s.clone(),
                        crate::config::node_header::NodeInput::Port { node, port } => {
                            format!("{node}.{port}")
                        }
                    };
                    wire(&r, None);
                }
            }
        }
    }

    // Topo sort. Cycles inside a body are surfaced as bind-time
    // errors with the composition node's call-site span — distinct
    // from E108 (enclosing-scope reference) which fires earlier on
    // body-internal CXL evaluation.
    let body_topo = match petgraph::algo::toposort(&body_graph, None) {
        Ok(order) => order,
        Err(_) => {
            diags.push(Diagnostic::error(
                "E107",
                format!("cycle detected inside composition body for node {node_name:?}"),
                LabeledSpan::primary(span, String::new()),
            ));
            return;
        }
    };

    // Resolve each input port name to its synthetic-source NodeIndex.
    // The synthetic port-source was added to `body_name_to_idx` in
    // step 14a; the body executor seeds parent-scope records into
    // that index's buffer at composition entry, and the dispatcher's
    // standard Source arm reads them through. Each port owns its own
    // NodeIndex — multi-port consumers (notably combine) read each
    // port's records from a distinct buffer slot, with no collision.
    let mut port_name_to_node_idx: std::collections::HashMap<String, petgraph::graph::NodeIndex> =
        std::collections::HashMap::new();
    for port_name in signature.inputs.keys() {
        if let Some(&idx) = body_name_to_idx.get(port_name.as_str()) {
            port_name_to_node_idx.insert(port_name.clone(), idx);
        }
    }

    // `output_port_to_node_idx` resolves each declared output port
    // alias to the body NodeIndex that produces it. Aliases of the
    // form `node_name` or `node_name.channel` strip to the bare
    // node name; the executor harvests records from this index at
    // end of the body walk.
    let mut output_port_to_node_idx: IndexMap<String, petgraph::graph::NodeIndex> = IndexMap::new();
    for (port_name, alias) in &signature.outputs {
        let internal_ref = &alias.internal_ref.value;
        let bare = internal_ref.split('.').next().unwrap_or(internal_ref);
        if let Some(&idx) = body_name_to_idx.get(bare) {
            output_port_to_node_idx.insert(port_name.clone(), idx);
        }
    }

    // Populate `node_input_refs` from the body file so the body executor
    // can resolve `<route>.<branch>` references without re-parsing the
    // .comp.yaml at runtime.
    let mut node_input_refs: HashMap<String, Vec<String>> = HashMap::new();
    for spanned in &body_file.nodes {
        let n = &spanned.value;
        let n_name = n.name().to_string();
        let inputs: Vec<String> = match n {
            PipelineNode::Source { .. } => Vec::new(),
            PipelineNode::Composition { header, .. }
            | PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. }
            | PipelineNode::Sink { header, .. } => {
                vec![match &header.input.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                }]
            }
            PipelineNode::Merge { header, .. } => header
                .inputs
                .iter()
                .map(|inp| match &inp.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                })
                .collect(),
            PipelineNode::Combine { header, .. } => header
                .input
                .values()
                .map(|ni| match &ni.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                })
                .collect(),
            PipelineNode::Envelope { header, .. } => std::iter::once(&header.body)
                .chain(header.header.iter())
                .chain(header.trailer.iter())
                .map(|ni| match &ni.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                })
                .collect(),
        };
        node_input_refs.insert(n_name, inputs);
    }

    // Capture analytic-window configs from body Transform nodes so
    // the post-parent-DAG-build pass can build `body_indices_to_build`
    // without re-reading the body file. Body lowering does not stamp
    // `window_index` on the PlanNode::Transform — that backfill is
    // owned by the body-window pass once parent NodeIndex space is
    // allocated.
    let mut body_window_configs: HashMap<String, crate::plan::index::AnalyticWindowSpec> =
        HashMap::new();
    for spanned in &body_file.nodes {
        if let PipelineNode::Transform { header, config } = &spanned.value
            && let Some(spec) = config.analytic_window.as_ref()
        {
            body_window_configs.insert(header.name.clone(), spec.clone());
        }
    }

    // 15. Build and insert BoundBody. `body_indices_to_build` is
    // empty here — the post-parent-DAG-build pass populates it once
    // the parent's NodeIndex space exists, threading the parent's
    // body call tree is available and every window can receive a stable,
    // scope-local runtime key.
    let mut bound_body = BoundBody::empty(resolved_path);
    bound_body.body_scope = body_id.into();
    bound_body.semantic_name = body_file.signature.name.clone();
    // Digested here rather than at parse: steps 7a and 7d rewrote the body's
    // nodes with this call site's channel `sources:` patches and any external
    // schema file they name, and the identity has to be of the body that
    // binds, not the body the file spelled.
    bound_body.semantic_digest = body_file.semantic_digest();
    bound_body.resource_bindings = call_resources.clone();
    bound_body.source_instances = source_instances;
    bound_body.graph = body_graph;
    bound_body.topo_order = body_topo;
    bound_body.name_to_idx = body_name_to_idx;
    bound_body.port_name_to_node_idx = port_name_to_node_idx;
    bound_body.body_rows = body_rows;
    bound_body.node_input_refs = node_input_refs;
    bound_body.output_port_rows = output_port_rows.clone();
    bound_body.output_port_to_node_idx = output_port_to_node_idx;
    bound_body.input_port_rows = input_port_rows;
    bound_body.nested_body_ids = nested_body_ids;
    bound_body.body_window_configs = body_window_configs;
    // The body mini-DAG is structurally final here (its graph is built
    // once and toposorted above; later body passes only stamp fields).
    // Build the id→index bridge so every body node id resolves.
    bound_body.rebuild_id_index();
    artifacts.insert_body(body_id, bound_body);
    artifacts
        .composition_body_assignments
        .insert(node_id, body_id);

    // 16. Write composition's output row to parent scope.
    // Use the first output port's row as the composition node's output.
    if let Some((port_name, row)) = output_port_rows.into_iter().next() {
        let declared_multiple = signature
            .outputs
            .get(&port_name)
            .and_then(|output| {
                let internal_name = output
                    .internal_ref
                    .value
                    .split('.')
                    .next()
                    .unwrap_or(output.internal_ref.value.as_str());
                body_declared_multiple_by_name.get(internal_name)
            })
            .cloned()
            .unwrap_or_default();
        parent_declared_multiple_by_name.insert(node_name.to_string(), declared_multiple.clone());
        artifacts
            .declared_multiple
            .insert(node_id, declared_multiple);
        parent_schema_by_name.insert(node_name.to_string(), row);
    }
}

// ─── Validation helpers ─────────────────────────────────────────────

fn compile_body_source_requirements(
    nodes: &[Spanned<PipelineNode>],
    signature: &CompositionSignature,
    call_resources: &IndexMap<String, ResourceBinding>,
    catalog: &WorkspaceCatalog,
    call_name: &str,
    body_path: &Path,
    diags: &mut Vec<Diagnostic>,
) -> Option<Vec<(String, CompiledResourceRequirement)>> {
    let mut requirements = Vec::new();
    let mut valid = true;

    for spanned in nodes {
        let PipelineNode::Source { config, .. } = &spanned.value else {
            continue;
        };
        let source_name = config.source.name.as_str();
        let node_span = span_for_node(spanned);
        let Some(authored_slot) = config.resource.as_ref() else {
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {call_name:?}: body file {}: source {source_name:?} declares no resource slot; authored body Sources cannot use an inert direct file target",
                        body_path.display()
                    ),
                    LabeledSpan::primary(node_span, "missing body Source resource slot"),
                )
                .with_help(
                    "add `resource: <slot>` to this Source, declare that slot under `_compose.resources_schema`, and bind it at the composition call; if rows arrive from the caller, remove this Source and consume the declared `_compose.inputs` port directly",
                ),
            );
            valid = false;
            continue;
        };
        let slot = authored_slot.value.as_str();
        let resource_span = authored_value_span(authored_slot, node_span);
        let matchers: Vec<&str> = [
            ("path", config.source.path.is_some()),
            ("glob", config.source.glob.is_some()),
            ("regex", config.source.regex.is_some()),
            ("paths", config.source.paths.is_some()),
        ]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
        .collect();
        if !matchers.is_empty() {
            let remove = matchers
                .iter()
                .map(|matcher| format!("`{matcher}`"))
                .collect::<Vec<_>>()
                .join(", ");
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {call_name:?}: body file {}: source {source_name:?} declares `resource: {slot}` together with direct matcher(s) {}; a resource-backed Source has exactly one external target",
                        body_path.display(),
                        matchers.join(", ")
                    ),
                    LabeledSpan::primary(resource_span, "resource conflicts with direct matcher"),
                )
                .with_help(format!(
                    "remove {remove}; the catalog resource bound through `resource: {slot}` supplies the Source target"
                )),
            );
            valid = false;
            continue;
        }
        if !config.source.transport.is_file() {
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {call_name:?}: body file {}: source {source_name:?} binds file resource slot {slot:?} but declares `{}` transport",
                        body_path.display(),
                        config.source.transport.transport_name()
                    ),
                    LabeledSpan::primary(resource_span, "file resource requires file transport"),
                )
                .with_help("remove `transport:` so the Source uses the default file transport"),
            );
            valid = false;
            continue;
        }
        let Some(declaration) = signature.resources_schema.get(slot) else {
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {call_name:?}: body file {}: source {source_name:?} names resource slot {slot:?}, but `_compose.resources_schema` does not declare it",
                        body_path.display()
                    ),
                    LabeledSpan::primary(resource_span, "undeclared body Source resource slot"),
                )
                .with_help(format!(
                    "add `{slot}: {{ kind: file, required: true }}` under `_compose.resources_schema`"
                )),
            );
            valid = false;
            continue;
        };
        let Some(binding) = call_resources.get(slot) else {
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {call_name:?}: body source {source_name:?} uses resource slot {slot:?}, but this call does not bind it"
                    ),
                    LabeledSpan::primary(resource_span, "unbound body Source resource slot"),
                )
                .with_help(format!(
                    "add `resources: {{ {slot}: <catalog-resource-id> }}` to composition node {call_name:?}"
                )),
            );
            valid = false;
            continue;
        };
        let resource = match catalog.resolve_resource(binding.logical_id()) {
            Ok(resource) => resource,
            Err(error) => {
                diags.push(
                    Diagnostic::error(
                        "E103",
                        format!(
                            "composition node {call_name:?}: body source {source_name:?} cannot resolve resource slot {slot:?}: {error}"
                        ),
                        LabeledSpan::primary(resource_span, "unresolved body Source resource"),
                    )
                    .with_help("bind the slot to an existing compatible catalog resource"),
                );
                valid = false;
                continue;
            }
        };
        requirements.push((
            source_name.to_owned(),
            CompiledResourceRequirement {
                slot: slot.to_owned(),
                binding: binding.clone(),
                kind: declaration.kind,
                required_capabilities: declaration
                    .kind
                    .required_capabilities()
                    .to_vec()
                    .into_boxed_slice(),
                opener: declaration.kind.opener_kind(),
                lifetime: declaration.kind.lifetime(),
                dataset_identity: resource.dataset_identity(),
            },
        ));
    }

    valid.then_some(requirements)
}

/// Validate call-site `inputs:` against the signature's declared input ports.
/// Returns `true` if validation passes (no errors emitted).
fn validate_inputs(
    call_site: &IndexMap<String, String>,
    signature: &CompositionSignature,
    node_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let mut ok = true;

    // Check for missing required ports.
    for (port_name, port_decl) in &signature.inputs {
        if port_decl.required && !call_site.contains_key(port_name) {
            diags.push(Diagnostic::error(
                "E104",
                format!(
                    "composition node {node_name:?}: missing required input port {port_name:?}"
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            ok = false;
        }
    }

    // Check for extra keys not in signature.
    for key in call_site.keys() {
        if !signature.inputs.contains_key(key) {
            diags.push(Diagnostic::error(
                "E103",
                format!(
                    "composition node {node_name:?}: input port {key:?} is not declared \
                     in the composition signature"
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            ok = false;
        }
    }

    ok
}

/// Validate call-site `config:` against the signature's config_schema.
/// Returns `true` if validation passes.
fn validate_config(
    call_site: &IndexMap<String, serde_json::Value>,
    signature: &CompositionSignature,
    node_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let mut ok = true;

    // Check for missing required config params (no default).
    for (param_name, param_decl) in &signature.config_schema {
        if param_decl.required
            && param_decl.default.is_none()
            && !call_site.contains_key(param_name)
        {
            diags.push(Diagnostic::error(
                "E104",
                format!(
                    "composition node {node_name:?}: missing required config param {param_name:?}"
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            ok = false;
        }
    }

    // Check for extra keys not in config_schema.
    for key in call_site.keys() {
        if !signature.config_schema.contains_key(key) {
            diags.push(Diagnostic::error(
                "E103",
                format!(
                    "composition node {node_name:?}: config param {key:?} is not declared \
                     in the composition signature"
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            ok = false;
        }
    }

    ok
}

fn validate_resources(
    call_site: &IndexMap<String, ResourceBinding>,
    signature: &CompositionSignature,
    catalog: &WorkspaceCatalog,
    node_name: &str,
    fallback_span: Span,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let mut valid = true;
    for (slot, declaration) in &signature.resources_schema {
        let Some(binding) = call_site.get(slot) else {
            if declaration.required {
                diags.push(
                    Diagnostic::error(
                        "E103",
                        format!(
                            "composition node {node_name:?}: required resource slot {slot:?} has no catalog binding"
                        ),
                        LabeledSpan::primary(fallback_span, "missing required resource binding"),
                    )
                    .with_help(format!(
                        "add `resources: {{ {slot}: <catalog-resource-id> }}` to this composition call"
                    )),
                );
                valid = false;
            }
            continue;
        };
        let span = binding
            .provenance()
            .winning_layer()
            .map_or(fallback_span, |layer| layer.span);
        let resource = match catalog.resolve_resource(binding.logical_id()) {
            Ok(resource) => resource,
            Err(error) => {
                diags.push(
                    Diagnostic::error(
                        "E103",
                        format!(
                            "composition node {node_name:?}: resource slot {slot:?} cannot bind `{}`: {error}",
                            binding.logical_id()
                        ),
                        LabeledSpan::primary(span, "unknown catalog resource"),
                    )
                    .with_help(format!(
                        "add `[catalog.resources.{}]` to clinker.toml or bind {slot:?} to an existing resource",
                        binding.logical_id()
                    )),
                );
                valid = false;
                continue;
            }
        };
        if resource.descriptor().kind() != declaration.kind {
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {node_name:?}: resource slot {slot:?} requires kind `{}`, but `{}` has kind `{}`",
                        declaration.kind.label(),
                        binding.logical_id(),
                        resource.descriptor().kind().label()
                    ),
                    LabeledSpan::primary(span, "incompatible resource kind"),
                )
                .with_help(format!(
                    "bind {slot:?} to a catalog resource with `kind = {:?}`",
                    declaration.kind.label()
                )),
            );
            valid = false;
            continue;
        }
        let missing = declaration
            .kind
            .required_capabilities()
            .iter()
            .find(|required| !resource.descriptor().capabilities().contains(required));
        if let Some(missing) = missing {
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {node_name:?}: resource slot {slot:?} requires capability {missing:?}, but `{}` does not provide it",
                        binding.logical_id()
                    ),
                    LabeledSpan::primary(span, "incompatible resource capability"),
                )
                .with_help("choose a compatible catalog resource or correct its `access` declaration"),
            );
            valid = false;
        }
    }
    for (slot, binding) in call_site {
        if !signature.resources_schema.contains_key(slot) {
            let span = binding
                .provenance()
                .winning_layer()
                .map_or(fallback_span, |layer| layer.span);
            diags.push(
                Diagnostic::error(
                    "E103",
                    format!(
                        "composition node {node_name:?}: resource slot {slot:?} is not declared in `_compose.resources_schema`"
                    ),
                    LabeledSpan::primary(span, "undeclared resource slot"),
                )
                .with_help("remove the binding or declare the slot in the composition signature"),
            );
            valid = false;
        }
    }
    valid
}

/// Populate [`ProvenanceDb`] entries for each resolved config param.
///
/// For each param in the signature's `config_schema`, the resolved value is:
/// - The call-site override if present, or
/// - The signature's default if present.
///
/// All values at this stage are tagged as [`LayerKind::PipelineDefault`]
/// since channel/group-level resolution is layered on afterwards.
fn populate_config_provenance(
    call_site: &IndexMap<String, serde_json::Value>,
    signature: &CompositionSignature,
    node_id: PlanNodeId,
    node_name: &str,
    span: Span,
    provenance: &mut ProvenanceDb,
) {
    for (param_name, param_decl) in &signature.config_schema {
        let resolved_value = if let Some(call_value) = call_site.get(param_name) {
            // Call-site override: use the call-site span (the composition node's span).
            call_value.clone()
        } else if let Some(default_value) = &param_decl.default {
            // Signature default: use the param declaration's span.
            default_value.clone()
        } else {
            // No value available (required param without default — should
            // have been caught by validate_config, but guard defensively).
            continue;
        };

        // Use param_decl.span for defaults, node span for call-site overrides.
        let value_span = if call_site.contains_key(param_name) {
            span
        } else {
            param_decl.span
        };

        provenance.insert_unscoped(
            node_id,
            node_name.to_owned(),
            param_name.clone(),
            ResolvedValue::new(resolved_value, LayerKind::PipelineDefault, value_span),
        );
    }
}

// ─── Input port row building ────────────────────────────────────────

/// Build input port rows for a composition call site.
///
/// For each declared input port, validates that the upstream row satisfies
/// the declared minimum schema, then builds `Row::open(declared, fresh_tail)`.
/// Returns `None` if any E102 errors were emitted.
fn build_input_port_rows(
    call_inputs: &IndexMap<String, String>,
    signature: &CompositionSignature,
    parent_schemas: &HashMap<String, Row>,
    next_tail_var: &mut u32,
    node_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> Option<IndexMap<String, Row>> {
    let mut rows = IndexMap::new();
    let mut has_errors = false;

    for (port_name, port_decl) in &signature.inputs {
        // Look up the upstream node binding for this port.
        let upstream_name = match call_inputs.get(port_name) {
            Some(name) => name,
            None => {
                if !port_decl.required {
                    // Optional port not bound — skip.
                    continue;
                }
                // Required port missing — already diagnosed by validate_inputs.
                continue;
            }
        };

        // Look up upstream row.
        let upstream_row = match parent_schemas.get(upstream_name.as_str()) {
            Some(row) => row,
            None => {
                diags.push(Diagnostic::error(
                    "E102",
                    format!(
                        "composition node {node_name:?}: input port {port_name:?} \
                         binds to {upstream_name:?} which has no bound schema"
                    ),
                    LabeledSpan::primary(span, String::new()),
                ));
                has_errors = true;
                continue;
            }
        };

        // Validate declared minimum columns against upstream.
        let declared_columns = port_columns(port_decl);
        for (col_name, col_type) in &declared_columns {
            let col_str = col_name.name.as_ref();
            match upstream_row.lookup(col_str) {
                cxl::typecheck::ColumnLookup::Unknown => {
                    // Closed upstream, no match — required column missing.
                    diags.push(Diagnostic::error(
                        "E102",
                        format!(
                            "composition node {node_name:?}: input port {port_name:?} \
                             requires column {col_str:?} but upstream {upstream_name:?} \
                             does not provide it"
                        ),
                        LabeledSpan::primary(span, String::new()),
                    ));
                    has_errors = true;
                }
                cxl::typecheck::ColumnLookup::PassThrough(_) => {
                    // Open upstream: column may pass through — allow it.
                }
                cxl::typecheck::ColumnLookup::Declared(upstream_type) => {
                    // Type compatibility check: Any matches anything.
                    if *upstream_type != Type::Any
                        && *col_type != Type::Any
                        && upstream_type != col_type
                    {
                        diags.push(Diagnostic::error(
                            "E102",
                            format!(
                                "composition node {node_name:?}: input port {port_name:?} \
                                 declares column {col_str:?} as {col_type:?} but upstream \
                                 {upstream_name:?} provides {upstream_type:?}"
                            ),
                            LabeledSpan::primary(span, String::new()),
                        ));
                        has_errors = true;
                    }
                }
                cxl::typecheck::ColumnLookup::Ambiguous(_) => {
                    // Composition ports don't traffic in qualified fields —
                    // an ambiguous match can only arise from a misconstructed
                    // upstream row. Report as E102.
                    diags.push(Diagnostic::error(
                        "E102",
                        format!(
                            "composition node {node_name:?}: input port {port_name:?} \
                             column {col_str:?} is ambiguous in upstream {upstream_name:?}"
                        ),
                        LabeledSpan::primary(span, String::new()),
                    ));
                    has_errors = true;
                }
            }
        }

        // Append the parent's engine-stamped tail columns to the
        // body's port declared set. Three engine-stamp shapes
        // propagate from parent to body:
        //
        // - `$ck.<field>` source-CK shadow columns from each parent
        //   source's `correlation_key:` widening.
        // - `$widened` sidecar absorber column from
        //   `on_unmapped: auto_widen`.
        // - `$source.file` per-record source-file lineage stamp
        //   every Source carries.
        //
        // The runtime port-synthetic Source built at body entry adopts
        // every parent column, so the body sees these at runtime;
        // declaring them here keeps the compile-time Row aligned with
        // that runtime shape — without this step the open-tail
        // mechanism would silently drop engine-stamped columns from
        // the body's compile-time view and surface as a schema
        // mismatch when records flow back to the parent (the
        // composition's `output_schema` is derived from the body's
        // terminal Row).
        let mut declared_columns = declared_columns;
        for (qf, ty) in upstream_row.fields() {
            let is_engine_stamped = qf.name.starts_with("$ck.")
                || qf.name.as_ref() == crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN
                || qf.name.as_ref() == crate::config::pipeline_node::SOURCE_FILE_COLUMN
                || qf.name.as_ref() == crate::config::pipeline_node::SOURCE_NAME_COLUMN
                || qf.name.as_ref() == crate::config::pipeline_node::SOURCE_EVENT_TIME_COLUMN;
            if is_engine_stamped && !declared_columns.contains_key(qf) {
                declared_columns.insert(qf.clone(), ty.clone());
            }
        }
        // Build Row::open(declared, fresh_tail) for the port.
        let tail_var = cxl::typecheck::row::TailVarId(*next_tail_var);
        *next_tail_var += 1;
        let cxl_span = cxl::lexer::Span::new(span.start as usize, span.start as usize);
        let row = Row::open(declared_columns, cxl_span, tail_var);
        rows.insert(port_name.clone(), row);
    }

    if has_errors { None } else { Some(rows) }
}

/// Extract declared columns from a `PortDecl` as bare
/// `IndexMap<QualifiedField, Type>`. Composition ports never carry
/// qualifiers — qualification is a Combine-only concept.
fn port_columns(decl: &PortDecl) -> IndexMap<QualifiedField, Type> {
    match &decl.schema {
        Some(columns) => columns
            .iter()
            .map(|c| (QualifiedField::bare(c.name.as_str()), c.bound_type()))
            .collect(),
        None => IndexMap::new(),
    }
}

// ─── Body re-parse ──────────────────────────────────────────────────

/// Re-read and parse a composition body from disk.
fn read_and_parse_body(
    source_path: &Path,
    resolved_path: &Path,
    ctx: &CompileContext,
    artifacts: &mut CompileArtifacts,
    node_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> Option<CompositionFile> {
    let bytes = match crate::yaml::read_bounded_bytes(source_path) {
        Ok(bytes) => bytes,
        Err(e) => {
            diags.push(Diagnostic::error(
                "E103",
                format!(
                    "composition node {node_name:?}: failed to read body from {}: {e}",
                    source_path.display()
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            return None;
        }
    };
    if let Some(expected) = ctx.composition_body_identities.get(resolved_path)
        && blake3::hash(&bytes).as_bytes() != expected
    {
        diags.push(Diagnostic::error(
            "E103",
            format!(
                "composition node {node_name:?}: body {} changed after module-closure discovery; retry compilation against a stable workspace snapshot",
                source_path.display()
            ),
            LabeledSpan::primary(span, String::new()),
        ));
        return None;
    }
    let yaml = match String::from_utf8(bytes) {
        Ok(yaml) => yaml,
        Err(e) => {
            diags.push(Diagnostic::error(
                "E101",
                format!(
                    "composition node {node_name:?}: body parse failed for {}: body is not UTF-8: {e}",
                    source_path.display()
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            return None;
        }
    };
    let file_id = artifacts.fresh_file_id();
    match CompositionFile::parse(&yaml, file_id, source_path.to_path_buf()) {
        Ok(file) => Some(file),
        Err(e) => {
            diags.push(Diagnostic::error(
                "E101",
                format!(
                    "composition node {node_name:?}: body parse failed for {}: {e}",
                    source_path.display()
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            None
        }
    }
}

// ─── Output row computation ─────────────────────────────────────────

/// Compute output port rows from signature outputs by resolving
/// internal node references against the body's schema map.
fn compute_output_rows(
    signature_outputs: &IndexMap<String, OutputAlias>,
    body_schemas: &HashMap<String, Row>,
) -> IndexMap<String, Row> {
    let mut rows = IndexMap::new();
    for (port_name, alias) in signature_outputs {
        // Parse "node_name.channel" or just "node_name".
        let internal_ref = &alias.internal_ref.value;
        let node_name = internal_ref.split('.').next().unwrap_or(internal_ref);
        if let Some(row) = body_schemas.get(node_name) {
            rows.insert(port_name.clone(), row.clone());
        }
    }
    rows
}

// ─── W101 shadow detection ──────────────────────────────────────────

/// Check for W101: body-declared columns that shadow input port
/// pass-through columns at the output boundary.
fn check_w101_shadows(
    input_port_rows: &IndexMap<String, Row>,
    output_port_rows: &IndexMap<String, Row>,
    _body_schemas: &HashMap<String, Row>,
    _signature: &CompositionSignature,
    node_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) {
    // Collect all columns declared in input ports (the minimum-required set).
    // Columns NOT in this set but flowing through via Open tail are pass-throughs.
    // Composition ports are never qualified, so `.name.as_ref()` is the
    // full identifier.
    let mut input_declared: HashSet<String> = HashSet::new();
    for row in input_port_rows.values() {
        for qf in row.field_names() {
            input_declared.insert(qf.name.to_string());
        }
    }

    // For each output row, check if any body-added column has the same name
    // as a column that would pass through from the input tail.
    for (port_name, output_row) in output_port_rows {
        for col_qf in output_row.field_names() {
            let col_name = col_qf.name.as_ref();
            // If this column is NOT in the input declared set but COULD
            // pass through via an Open tail, and the body also declares it,
            // that's a shadow. However, in practice the shadow case is:
            // the body declares a column with the same name as a pass-through.
            // A pass-through column is one that exists in the upstream row
            // but is NOT in the port's declared minimum.
            if !input_declared.contains(col_name) {
                // This column was added by the body (not declared in input ports).
                // Check if any input port has an Open tail — if so, this column
                // name could shadow a pass-through from the upstream.
                let has_open_input = input_port_rows
                    .values()
                    .any(|r| matches!(r.tail, RowTail::Open(_)));
                if has_open_input {
                    diags.push(Diagnostic::warning(
                        "W101",
                        format!(
                            "composition node {node_name:?}, output port {port_name:?}: \
                             body-declared column {col_name:?} may shadow a pass-through \
                             column from the input port"
                        ),
                        LabeledSpan::primary(span, "body creates this column".to_string()),
                    ));
                }
            }
        }
    }
}

// ─── Use-path resolution ────────────────────────────────────────────
