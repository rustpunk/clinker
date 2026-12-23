//! Composition body binding (`bind_composition`) and boundary validation.

use super::bind_loop::bind_schema_inner;
use super::schema_cxl::{
    Authored, AuthoredLine, MayBeEmpty, Rewrite, input_target, may_convert,
    resolve_failure_diagnostic, yaml_entry,
};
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
use crate::config::node_header::NodeInput;
use crate::config::pipeline_node::PipelineNode;
use crate::plan::PlanNodeId;
use crate::plan::composition_body::{BoundBody, CompositionBodyId};
use crate::plan::execution::{CompiledResourceRequirement, CompiledSourceInstance};
use crate::resources::WorkspaceCatalog;
use crate::yaml::Spanned;
use clinker_core_types::diagnostic::Severity;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan};
use clinker_format::{Column, SourceSchema};
use cxl::ast::{Expr, LiteralValue, Statement};
use cxl::typecheck::{
    CarriedColumn, ColumnLookup, ColumnMark, PortAccess, PortOrigin, QualifiedField, Row, Type,
};
use indexmap::IndexMap;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// The binding state a composition body binds in: its `use:` path (for
/// cycle detection), the directory its own `use:` paths resolve from, its
/// sealed scoped variables, and the node names of every enclosing scope.
pub(super) struct BodyScope {
    pub(super) use_path: PathBuf,
    pub(super) origin_dir: PathBuf,
    pub(super) scoped_vars: cxl::resolve::ScopedVarsRegistry,
    pub(super) enclosing_scope_names: HashSet<String>,
    /// The body nodes the composition names as its outputs.
    pub(super) outputs: HashSet<String>,
    /// The input ports the call binds, in declaration order.
    pub(super) ports: Vec<String>,
}

/// Run `bind` with `bind_ctx` one composition level deeper, in `scope`, and
/// put the calling scope's state back when it returns.
///
/// Entering and leaving happen here and nowhere else, so no exit from
/// `bind` (or before it) can leave the calling scope bound as if it were
/// inside a body.
pub(super) fn in_body_scope<'a, R>(
    bind_ctx: &mut BindContext<'a>,
    scope: BodyScope,
    bind: impl FnOnce(&mut BindContext<'a>) -> R,
) -> R {
    let BodyScope {
        use_path,
        origin_dir,
        scoped_vars,
        enclosing_scope_names,
        outputs,
        ports,
    } = scope;
    let saved_enclosing =
        std::mem::replace(&mut bind_ctx.enclosing_scope_names, enclosing_scope_names);
    let saved_outputs = std::mem::replace(&mut bind_ctx.body_outputs, outputs);
    let saved_ports = std::mem::replace(&mut bind_ctx.body_ports, ports);
    let saved_origin_dir = std::mem::replace(&mut bind_ctx.origin_dir, origin_dir);
    let saved_scoped_vars = std::mem::replace(&mut bind_ctx.scoped_vars, scoped_vars);
    bind_ctx.use_path_stack.push(use_path);
    bind_ctx.depth += 1;
    let out = bind(bind_ctx);
    bind_ctx.depth -= 1;
    bind_ctx.use_path_stack.pop();
    bind_ctx.enclosing_scope_names = saved_enclosing;
    bind_ctx.body_outputs = saved_outputs;
    bind_ctx.body_ports = saved_ports;
    bind_ctx.scoped_vars = saved_scoped_vars;
    bind_ctx.origin_dir = saved_origin_dir;
    out
}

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
    pub(super) header_input: Option<&'a Spanned<NodeInput>>,
    pub(super) call_inputs: &'a IndexMap<String, String>,
    pub(super) call_config: &'a IndexMap<String, serde_json::Value>,
    pub(super) call_resources: &'a IndexMap<String, ResourceBinding>,
    /// The calling scope's Source nodes, so an E102 can point at the
    /// `schema:` line that declares a column's type.
    pub(super) source_nodes: &'a HashSet<String>,
    /// Every node of the calling scope, so an E102 about a `node.port`
    /// upstream can say what kind of node it names.
    pub(super) scope: &'a [Spanned<PipelineNode>],
    /// The nodes of the calling scope whose bind failed with an error.
    pub(super) failed_nodes: &'a HashSet<String>,
    /// The signature to bind the call against in place of the one its
    /// `use:` path names: a trial of a fix that edits the composition's
    /// input ports (see [`offer_port_declarations`]). `None` for every
    /// real bind.
    pub(super) signature: Option<&'a CompositionSignature>,
    pub(super) span: Span,
}

/// Bind a composition body at its call-site boundary.
///
/// This is the `PipelineNode::Composition` arm of `bind_schema_inner`.
/// It recursively binds the body as a sub-problem within a nested scope
/// (preserve-and-recurse, not flatten-and-splice). The declarations an
/// E169, W101 or E102 raised by the call says to add to the composition's
/// input ports are then tried, and shown where the call compiles with them
/// ([`offer_port_declarations`]).
pub(super) fn bind_composition(
    params: &CompositionBindParams<'_>,
    diags: &mut Vec<Diagnostic>,
    bind_ctx: &mut BindContext<'_>,
    artifacts: &mut CompileArtifacts,
    parent_schema_by_name: &mut HashMap<String, Row>,
    parent_declared_multiple_by_name: &mut HashMap<String, BTreeSet<String>>,
) {
    let from = diags.len();
    bind_call(
        params,
        diags,
        bind_ctx,
        artifacts,
        parent_schema_by_name,
        parent_declared_multiple_by_name,
    );
    if !bind_ctx.verifying && diags[from..].iter().any(|d| d.help.is_some()) {
        offer_port_declarations(
            params,
            from,
            diags,
            bind_ctx,
            artifacts,
            parent_schema_by_name,
            parent_declared_multiple_by_name,
        );
    }
}

/// A declaration of one column on one input port of a composition, which
/// a diagnostic of a call of it says to add: the diagnostic, by code, the
/// opening of its message and its help as raised, and the fix to show in
/// that help once the call compiles with the declaration.
struct PortDeclaration {
    code: &'static str,
    opening: String,
    /// The help as raised: `plain` then `after`.
    plain: String,
    after: String,
    lead: String,
    paste: String,
    port: String,
    column: String,
    ty: Type,
}

impl PortDeclaration {
    /// The `schema:` line declaring the column, to paste under the input
    /// port's `schema:` in the composition file.
    fn line(column: &str, ty: &Type) -> String {
        format!("- {{ name: {column}, type: {} }}", port_column_type(ty))
    }

    /// `signature` with the column declared.
    fn applied(&self, signature: &CompositionSignature) -> Option<CompositionSignature> {
        let mut edited = signature.clone();
        let decl = edited.inputs.get_mut(&self.port)?;
        let columns = decl.schema.get_or_insert_with(Vec::new);
        match columns.iter_mut().find(|column| column.name == self.column) {
            Some(column) => column.ty = self.ty.clone(),
            None => columns.push(Column::bare(&self.column, self.ty.clone())),
        }
        Some(edited)
    }
}

/// The declarations the diagnostics of a call of `signature` (in `file`)
/// can name: each caller column a bound port does not declare (E169, W101),
/// each declared column the caller may leave empty that the port needs
/// never empty (E102), and each column the port declares possibly empty
/// that a call inside the composition needs never empty (E102).
fn port_declarations(
    params: &CompositionBindParams<'_>,
    signature: &CompositionSignature,
    file: &str,
    rows: &HashMap<String, Row>,
) -> Vec<PortDeclaration> {
    let call = params.node_name;
    let mut out = Vec::new();
    for (port, decl) in &signature.inputs {
        let Some(upstream) = params.call_inputs.get(port) else {
            continue;
        };
        let declared = port_columns(decl);
        if let Some(row) = rows.get(upstream.as_str()) {
            for (field, ty) in row.fields() {
                let column = field.name.as_ref();
                if field.qualifier.is_some()
                    || column.starts_with('$')
                    || declared.contains_key(field)
                {
                    continue;
                }
                let line = PortDeclaration::line(column, ty);
                out.push(PortDeclaration {
                    code: "E169",
                    opening: e169_opening(call, column),
                    plain: e169_help(column, port, file),
                    after: String::new(),
                    lead: e169_lead(column, port, file),
                    paste: line.clone(),
                    port: port.clone(),
                    column: column.to_string(),
                    ty: ty.clone(),
                });
                out.push(PortDeclaration {
                    code: "W101",
                    opening: w101_opening(call, column),
                    plain: w101_help(column, port, file),
                    after: String::new(),
                    lead: w101_lead(column, port, file),
                    paste: line,
                    port: port.clone(),
                    column: column.to_string(),
                    ty: ty.clone(),
                });
            }
        }
        for (field, declared_ty) in &declared {
            let column = field.name.as_ref();
            if let Some(ColumnLookup::Declared(Type::Nullable(inner))) =
                rows.get(upstream.as_str()).map(|row| row.lookup(column))
                && inner.as_ref() == declared_ty
            {
                let nullable = Type::Nullable(Box::new(declared_ty.clone()));
                let help = nullable_port_help(upstream, column, port, file);
                let plain = help
                    .strip_suffix(PORT_ADMISSION_RULE)
                    .unwrap_or(&help)
                    .to_string();
                out.push(PortDeclaration {
                    code: "E102",
                    opening: format!(
                        "composition {call:?}: input port `{port}` declares `{column}`"
                    ),
                    lead: plain.clone(),
                    plain,
                    after: PORT_ADMISSION_RULE.to_string(),
                    paste: format!(
                        "- {{ name: {column}, type: {} }}",
                        port_column_type(&nullable)
                    ),
                    port: port.clone(),
                    column: column.to_string(),
                    ty: nullable,
                });
            }
            if let Type::Nullable(inner) = declared_ty
                && !matches!(inner.as_ref(), Type::Any)
            {
                let plain = enclosing_port_help(call, port, column, file);
                out.push(PortDeclaration {
                    code: "E102",
                    opening: enclosing_port_opening(call, column),
                    lead: plain.clone(),
                    plain,
                    after: String::new(),
                    paste: format!("- {{ name: {column}, type: {} }}", port_column_type(inner)),
                    port: port.clone(),
                    column: column.to_string(),
                    ty: inner.as_ref().clone(),
                });
            }
        }
    }
    out
}

/// Show in each diagnostic the call raised (from `from` on) the
/// declaration it says to add to one of the composition's input ports,
/// once binding the call against the composition with that declaration
/// clears the diagnostic without raising an error the compile did not
/// already raise. A declaration that does not check out leaves the
/// diagnostic's sentence.
fn offer_port_declarations(
    params: &CompositionBindParams<'_>,
    from: usize,
    diags: &mut [Diagnostic],
    bind_ctx: &mut BindContext<'_>,
    artifacts: &CompileArtifacts,
    rows: &HashMap<String, Row>,
    declared_multiple: &HashMap<String, BTreeSet<String>>,
) {
    let resolved_path = resolve_use_path(
        params.use_path,
        &bind_ctx.origin_dir,
        bind_ctx.ctx.workspace_root(),
        bind_ctx.symbol_table,
    );
    let symbol_table = bind_ctx.symbol_table;
    let Some(signature) = params
        .signature
        .or_else(|| symbol_table.get(&resolved_path))
    else {
        return;
    };
    let file = author_path(&resolved_path);
    let mut trials = 0usize;
    for declaration in port_declarations(params, signature, &file, rows) {
        if trials >= MAX_FIX_TRIALS {
            break;
        }
        let raised = format!("{}{}", declaration.plain, declaration.after);
        let matching: Vec<usize> = (from..diags.len())
            .filter(|&i| {
                let d = &diags[i];
                d.code == declaration.code
                    && d.help.as_deref() == Some(raised.as_str())
                    && d.message.starts_with(&declaration.opening)
            })
            .collect();
        let Some(&first) = matching.first() else {
            continue;
        };
        trials += 1;
        let PortDeclaration {
            plain,
            after,
            lead,
            paste,
            ..
        } = &declaration;
        let help = crate::plan::fix_offer::offer_fix(
            plain.clone(),
            after,
            [(
                crate::plan::fix_offer::PasteFix::new(lead.clone(), paste.clone()),
                &declaration,
            )],
            |declaration| {
                let Some(edited) = declaration.applied(signature) else {
                    return false;
                };
                let tried = trial_call(
                    &CompositionBindParams {
                        signature: Some(&edited),
                        ..*params
                    },
                    bind_ctx,
                    artifacts,
                    rows,
                    declared_multiple,
                );
                crate::plan::fix_offer::fix_resolves(&diags[first], diags, &tried)
            },
        );
        for i in matching {
            diags[i].help = Some(help.clone());
        }
    }
}

/// The diagnostics of binding the call `params` describes again, in
/// scratch state, as a trial ([`BindContext::verifying`]): nothing it does
/// reaches `artifacts`, `rows` or the record of passed contract checks.
fn trial_call(
    params: &CompositionBindParams<'_>,
    bind_ctx: &mut BindContext<'_>,
    artifacts: &CompileArtifacts,
    rows: &HashMap<String, Row>,
    declared_multiple: &HashMap<String, BTreeSet<String>>,
) -> Vec<Diagnostic> {
    let mut scratch = artifacts.scratch();
    let mut rows = rows.clone();
    let mut multiple = declared_multiple.clone();
    rows.remove(params.node_name);
    multiple.remove(params.node_name);
    let was_verifying = std::mem::replace(&mut bind_ctx.verifying, true);
    let warnings_discarded = std::mem::replace(&mut bind_ctx.warnings_discarded, false);
    let in_provided_pass = std::mem::replace(&mut bind_ctx.in_provided_pass, false);
    let checks = bind_ctx.passed_contract_checks.len();
    let mut tried = Vec::new();
    bind_call(
        params,
        &mut tried,
        bind_ctx,
        &mut scratch,
        &mut rows,
        &mut multiple,
    );
    bind_ctx.passed_contract_checks.truncate(checks);
    bind_ctx.in_provided_pass = in_provided_pass;
    bind_ctx.warnings_discarded = warnings_discarded;
    bind_ctx.verifying = was_verifying;
    tried
}

/// Bind one call of a composition: [`bind_composition`] without the check
/// of the port declarations its diagnostics name.
fn bind_call(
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
        header_input,
        call_inputs,
        call_config,
        call_resources,
        source_nodes,
        scope,
        failed_nodes,
        signature,
        span,
    } = params;
    // 1. Resolve use_path to workspace-relative key and look up in symbol_table.
    let resolved_path = resolve_use_path(
        use_path,
        &bind_ctx.origin_dir,
        bind_ctx.ctx.workspace_root(),
        bind_ctx.symbol_table,
    );
    let symbol_table = bind_ctx.symbol_table;
    let signature = match signature.or_else(|| symbol_table.get(&resolved_path)) {
        Some(sig) => sig,
        None => {
            diags.push(Diagnostic::error(
                "E103",
                format!(
                    "composition node {node_name:?}: `use: {}` does not match any \
                     .comp.yaml in the workspace",
                    author_path(use_path)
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
            .map(|p| author_path(p))
            .chain(std::iter::once(author_path(&resolved_path)))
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
    if !validate_inputs(call_inputs, header_input, signature, node_name, span, diags) {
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

    // 6. Check each bound port against its upstream (E102) and record the
    //    port's declared columns, the vocabulary the body may name.
    let first_output_of = {
        let symbol_table = bind_ctx.symbol_table;
        let origin_dir = bind_ctx.origin_dir.clone();
        let workspace_root = bind_ctx.ctx.workspace_root().to_path_buf();
        move |use_path: &Path| {
            let resolved = resolve_use_path(use_path, &origin_dir, &workspace_root, symbol_table);
            symbol_table
                .get(&resolved)
                .and_then(|called| called.outputs.keys().next().cloned())
        }
    };
    let mut scope_fixes: Vec<ScopeFix> = Vec::new();
    let caller_body_file = current_body_file(bind_ctx);
    let admitted = build_input_port_rows(
        &PortAdmission {
            call: node_name,
            call_inputs,
            signature,
            parent_schemas: parent_schema_by_name,
            source_nodes,
            scope,
            failed_nodes,
            body_file: &resolved_path,
            caller_body_file: caller_body_file.as_deref(),
            first_output_of: &first_output_of,
            in_body: bind_ctx.depth > 0,
            span,
        },
        &mut artifacts.next_tail_var,
        diags,
        &mut scope_fixes,
    );
    let input_port_rows = match admitted {
        Some(rows) => rows,
        None => {
            // E102 errors already pushed; each fix one prints is checked
            // by binding the calling scope with it.
            if !bind_ctx.verifying {
                for fix in scope_fixes.into_iter().take(MAX_FIX_TRIALS) {
                    check_scope_fix(
                        fix,
                        &ScopeTrialAt {
                            scope,
                            call: node_name,
                            rows: parent_schema_by_name,
                            declared_multiple: parent_declared_multiple_by_name,
                        },
                        diags,
                        bind_ctx,
                        artifacts,
                    );
                }
            }
            return;
        }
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
    // `depth` is 0 here only for top-level call sites — it is incremented by
    // `in_body_scope` while the body binds — so this restricts application to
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
                        author_path(&resolved_path)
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
                        author_path(&resolved_path)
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
    let pending_source_requirements = {
        let from = diags.len();
        let reqs = compile_body_source_requirements(
            &body_file.nodes,
            signature,
            call_resources,
            bind_ctx.resource_catalog,
            node_name,
            &resolved_path,
            diags,
        );
        stamp_body_source_file(&mut diags[from..], &signature.source_path);
        match reqs {
            Some(requirements) => requirements,
            None => return,
        }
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
                diags.push(
                    Diagnostic::error(
                        "E115",
                        format!(
                            "composition node {node_name:?}: body file {}: {}",
                            author_path(&resolved_path),
                            violation.message
                        ),
                        LabeledSpan::primary(
                            span_for_node(&body_file.nodes[violation.node_index]),
                            String::new(),
                        ),
                    )
                    .with_source_file(&signature.source_path),
                );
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
                    diags.push(
                        Diagnostic::error(
                            "E115",
                            format!(
                                "composition node {node_name:?}: body file {}: {raw}",
                                author_path(&resolved_path)
                            ),
                            LabeledSpan::primary(node_span, String::new()),
                        )
                        .with_source_file(&signature.source_path),
                    );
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
                    diags.push(
                        Diagnostic::error(
                            "E157",
                            format!(
                                "composition node {node_name:?}: body file {}: {node_label} declares \
                                 an external schema file {rel:?} that failed to load: {e}",
                                author_path(&resolved_path)
                            ),
                            LabeledSpan::primary(span_for_node(spanned), String::new()),
                        )
                        .with_source_file(&signature.source_path),
                    );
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
                        author_path(&resolved_path),
                        fault.message
                    ),
                    LabeledSpan::primary(
                        span_for_node(&body_file.nodes[fault.node_index]),
                        String::new(),
                    ),
                )
                .with_help(fault.help)
                .with_source_file(&signature.source_path),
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
                        author_path(&resolved_path),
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
                .with_help(fault.help)
                .with_source_file(&signature.source_path),
            );
            has_node_config_violation = true;
        }
        if has_node_config_violation {
            return;
        }
    }

    // 7g. A body node that reads an input port this call leaves unbound (a
    // port declared `required: false`), or an output port that is such a
    // port, could receive no row. Left alone it would bind against nothing
    // and escape every check, and the call would run writing nothing; the
    // call is refused instead, with the binding to add at the call site.
    {
        let unbound =
            |port: &str| signature.inputs.contains_key(port) && !call_inputs.contains_key(port);
        let mut refused: Vec<(usize, String, UnboundPortReader<'_>)> = Vec::new();
        for spanned in &body_file.nodes {
            for port in node_input_names(&spanned.value) {
                if unbound(port) {
                    refused.push((
                        diags.len(),
                        port.to_string(),
                        UnboundPortReader::Node(spanned.value.name()),
                    ));
                    diags.push(unbound_port_read(&UnboundPortRead {
                        call: node_name,
                        reader: UnboundPortReader::Node(spanned.value.name()),
                        port,
                        body_file: &resolved_path,
                        span,
                    }));
                }
            }
        }
        for (output, alias) in &signature.outputs {
            let port = output_node(alias);
            if unbound(port) {
                refused.push((
                    diags.len(),
                    port.to_string(),
                    UnboundPortReader::Output(output),
                ));
                diags.push(unbound_port_read(&UnboundPortRead {
                    call: node_name,
                    reader: UnboundPortReader::Output(output),
                    port,
                    body_file: &resolved_path,
                    span,
                }));
            }
        }
        if !refused.is_empty() {
            if !bind_ctx.verifying {
                offer_port_bindings(
                    &refused,
                    &CallFeeders {
                        call: node_name,
                        call_inputs,
                        scope,
                        failed_nodes,
                    },
                    diags,
                    bind_ctx,
                    artifacts,
                    parent_schema_by_name,
                    parent_declared_multiple_by_name,
                );
            }
            return;
        }
    }

    // 8. Prepare the nested scope. Nothing in `bind_ctx` changes until the
    //    body binds inside it (`in_body_scope`), so every early return below
    //    leaves the calling scope as it found it.
    let body_id = artifacts.fresh_body_id();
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
    let mut body_scoped_vars = build_body_scoped_vars(
        &signature.scoped_vars_schema,
        &bind_ctx.scoped_vars,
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
    // The body's enclosing scope is the parent's node names (for E108),
    // plus the names of every scope enclosing the parent, so nested
    // compositions can detect references to any ancestor scope.
    let mut enclosing_scope_names: HashSet<String> =
        parent_schema_by_name.keys().cloned().collect();
    enclosing_scope_names.extend(bind_ctx.enclosing_scope_names.iter().cloned());
    let body_scope = BodyScope {
        use_path: resolved_path.clone(),
        // The composition file's directory (workspace-relative), so nested
        // `use:` paths resolve correctly.
        origin_dir: resolved_path
            .parent()
            .unwrap_or(Path::new(""))
            .to_path_buf(),
        scoped_vars: body_scoped_vars,
        enclosing_scope_names,
        outputs: body_output_nodes(signature),
        ports: input_port_rows.keys().cloned().collect(),
    };

    // Seed each port with the row its upstream carries: the records reach
    // the body untouched, in the upstream's column order with the
    // upstream's engine columns, so the body binds against exactly what it
    // will read, as the same nodes written inline would. Every position a
    // body node compiles (an Aggregate's group key and field arguments, a
    // Cull's decision aggregate) then addresses the record's real layout.
    // The port's declaration decides what the body may name and the types
    // it sees (see `seed_port_row`). The body binds against the types this
    // call provides; when those differ from the declared types, it is also
    // checked against the declared ones (see `bind_body`).
    let mut body_schema_by_name: HashMap<String, Row> = HashMap::new();
    let mut body_declared_multiple_by_name: HashMap<String, BTreeSet<String>> = HashMap::new();
    let body_file_label: Arc<str> = Arc::from(author_path(&resolved_path).as_str());
    let mut port_seeds: IndexMap<String, Row> = IndexMap::new();
    let mut contract_seeds: IndexMap<String, Row> = IndexMap::new();
    for port_name in input_port_rows.keys() {
        let Some(upstream_row) = call_inputs
            .get(port_name)
            .and_then(|upstream| parent_schema_by_name.get(upstream))
        else {
            continue; // build_input_port_rows already diagnosed it
        };
        let schema_line = signature
            .inputs
            .get(port_name)
            .and_then(|decl| decl.schema_line);
        let origin = Arc::new(PortOrigin {
            call: Arc::from(node_name),
            port: Arc::from(port_name.as_str()),
            body_file: Arc::clone(&body_file_label),
            schema_line,
        });
        let declared = signature
            .inputs
            .get(port_name)
            .map(port_columns)
            .unwrap_or_default();
        let contract = seed_port_row(
            upstream_row,
            &declared,
            Arc::clone(&origin),
            PortTypes::Declared,
        );
        contract_seeds.insert(port_name.clone(), contract);
        let seed = seed_port_row(upstream_row, &declared, origin, PortTypes::Provided);
        body_schema_by_name.insert(port_name.clone(), seed.clone());
        port_seeds.insert(port_name.clone(), seed);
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
                diags.push(
                    Diagnostic::error(
                        "E001",
                        format!(
                            "composition node {node_name:?}: body file {} declares \
                             duplicate node name: {n_name:?}",
                            author_path(&resolved_path)
                        ),
                        LabeledSpan::primary(span_for_node(spanned), String::new()),
                    )
                    .with_source_file(&signature.source_path),
                );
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
            if let Some(mut diag) = crate::config::pipeline::dotted_node_name_diagnostic(
                spanned.value.name(),
                LabeledSpan::primary(span_for_node(spanned), String::new()),
            ) {
                has_dotted = true;
                diag.set_source_file_if_unset(&signature.source_path);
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

    // A channel `sources:` patch rewrites this call's body (step 7a), so
    // its check stands for no other call.
    let shared_body =
        !(bind_ctx.depth == 0 && bind_ctx.ctx.body_source_patches.contains_key(node_name));

    // Recursive bind_schema on body nodes, inside the body's scope.
    in_body_scope(bind_ctx, body_scope, |bind_ctx| {
        bind_body(
            &BodyBind {
                call: node_name,
                body_file: &resolved_path,
                source_file: &signature.source_path,
                shared_body,
                nodes: &body_file.nodes,
                node_ids: &body_node_ids,
                port_seeds: &port_seeds,
                contract_seeds: &contract_seeds,
                span,
            },
            diags,
            bind_ctx,
            artifacts,
            &mut body_schema_by_name,
            &mut body_declared_multiple_by_name,
        )
    });

    // 9. Compute output rows from signature.outputs → body schemas.
    let output_port_rows = compute_output_rows(&signature.outputs, &body_schema_by_name);

    // 10. A body node that named a caller column its port does not declare
    // was refused where it named it (E169). The body is still recorded, as
    // a body with any other refused node is, so a nested call it holds is
    // not left without an owner.
    //
    // W101: a body column written under the name of a caller column one of
    // the input ports passes through undeclared.
    for (port_name, row) in &output_port_rows {
        let output_node = signature
            .outputs
            .get(port_name)
            .map(output_node)
            .unwrap_or_default();
        let reaching_inputs: HashSet<&str> = {
            let mut visited: HashSet<&str> = HashSet::new();
            let mut queue: Vec<&str> = vec![output_node];
            let mut inputs: HashSet<&str> = HashSet::new();
            while let Some(name) = queue.pop() {
                if !visited.insert(name) {
                    continue;
                }
                if port_seeds.contains_key(name) {
                    inputs.insert(name);
                    continue;
                }
                if let Some(spanned) = body_file.nodes.iter().find(|n| n.value.name() == name) {
                    queue.extend(node_input_names(&spanned.value));
                }
            }
            inputs
        };
        for (field, _) in row.fields() {
            let column = field.name.as_ref();
            if column.starts_with('$') || !matches!(row.mark_of(field), Some(ColumnMark::Own)) {
                continue; // an engine column, or the caller's own value
            }
            let Some(input) = port_seeds
                .iter()
                .filter(|(input, _)| reaching_inputs.contains(input.as_str()))
                .find_map(|(input, seed)| seed.undeclared_carried(column).map(|_| input))
            else {
                continue;
            };
            let writer = body_writer_of(
                &body_file.nodes,
                &body_node_ids,
                artifacts,
                output_node,
                column,
            );
            let (writer_span, writer_label, writer_file) = match writer {
                Some(spanned) => (
                    span_for_node(spanned),
                    format!("node {:?} writes `{column}`", spanned.value.name()),
                    Some(&signature.source_path),
                ),
                None => (span, "body creates this column".to_string(), None),
            };
            let mut warning = Diagnostic::warning(
                "W101",
                format!(
                    "composition {node_name:?} writes column `{column}` to output port \
                     {port_name:?}, replacing the caller's `{column}`, which input port \
                     {input:?} passes through undeclared"
                ),
                LabeledSpan::primary(writer_span, writer_label),
            )
            .with_help(w101_help(column, input, &author_path(&resolved_path)));
            if let Some(file) = writer_file {
                warning.set_source_file_if_unset(file);
            }
            diags.push(warning);
        }
    }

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
                author_path(&resolved_path)
            ),
            LabeledSpan::primary(span, String::new()),
        ));
        return;
    }

    // A body with a node on a cycle or reading itself was refused when it
    // bound (E107, see `body_input_diagnostics`); its graph has no order to
    // lower in, and the same cycle is not reported twice.
    let reads_itself = body_file
        .nodes
        .iter()
        .any(|spanned| node_input_names(&spanned.value).contains(&spanned.value.name()));
    if reads_itself || !bind_order(&body_file.nodes).1.is_empty() {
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
    // The synthetic node's `output_schema` is the upstream's columns: the
    // records flowing in carry every upstream column, and the body bound
    // against that same row (step 8), so the port Source and every body
    // node agree on the layout by construction.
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
        let lower_from = diags.len();
        let lowered = crate::config::lower_node_to_plan_node(
            n, node_id, body_span, artifacts, &lower_ctx, diags,
        );
        stamp_body_source_file(&mut diags[lower_from..], &signature.source_path);
        if let Some(mut plan_node) = lowered {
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
    let mut output_port_refs = IndexMap::new();
    for (port_name, alias) in &signature.outputs {
        if let Some(&idx) = body_name_to_idx.get(output_node(alias)) {
            output_port_to_node_idx.insert(port_name.clone(), idx);
            output_port_refs.insert(port_name.clone(), alias.internal_ref.value.clone());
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
            PipelineNode::Composition { inputs, .. } => inputs.values().cloned().collect(),
            PipelineNode::Transform { header, .. }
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
    #[cfg(feature = "debugger")]
    {
        bound_body.replay_material = body_file.replay_material().map(Box::new);
    }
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
    bound_body.output_port_refs = output_port_refs;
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
            .and_then(|output| body_declared_multiple_by_name.get(output_node(output)))
            .cloned()
            .unwrap_or_default();
        parent_declared_multiple_by_name.insert(node_name.to_string(), declared_multiple.clone());
        artifacts
            .declared_multiple
            .insert(node_id, declared_multiple);
        let row = carry_into_caller_scope(
            row,
            &CallerScope {
                call: node_name,
                in_body: bind_ctx.depth > 0,
                call_inputs,
                parent_schema_by_name,
                span,
            },
            diags,
        );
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
                        author_path(body_path)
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
                        author_path(body_path),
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
                        author_path(body_path),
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
                        author_path(body_path)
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

/// Validate call-site `inputs:` (and optional header `input:`) against the
/// signature's declared input ports. Returns `true` if validation passes
/// (no errors emitted).
fn validate_inputs(
    call_site: &IndexMap<String, String>,
    header_input: Option<&Spanned<NodeInput>>,
    signature: &CompositionSignature,
    node_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let mut ok = true;

    // Reject an authored `input:` header on a zero-input composition.
    if signature.inputs.is_empty()
        && let Some(unused) = header_input
    {
        let unused_name = match &unused.value {
            NodeInput::Single(s) => s.clone(),
            NodeInput::Port { node, port } => format!("{node}.{port}"),
        };
        let comp_name = &signature.name;
        diags.push(
            Diagnostic::error(
                "E103",
                format!(
                    "composition node {node_name:?}: `input: {unused_name}` is unused \
                     because composition {comp_name:?} declares no input ports"
                ),
                LabeledSpan::primary(
                    authored_value_span(unused, span),
                    format!("remove `input: {unused_name}`"),
                ),
            )
            .with_help(format!(
                "composition {comp_name:?} declares `inputs: {{}}`, so `input: {unused_name}` \
                 is not wired to any port; remove the line `input: {unused_name}` from \
                 composition node {node_name:?}"
            )),
        );
        ok = false;
    }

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

/// One call site's input ports, as [`build_input_port_rows`] checks them.
pub(super) struct PortAdmission<'a> {
    /// The composition node's name at the call site.
    pub(super) call: &'a str,
    /// The call site's `inputs:` map: port name to upstream node.
    pub(super) call_inputs: &'a IndexMap<String, String>,
    pub(super) signature: &'a CompositionSignature,
    /// The calling scope's bound rows.
    pub(super) parent_schemas: &'a HashMap<String, Row>,
    /// The calling scope's Source nodes, whose `schema:` declares a type.
    pub(super) source_nodes: &'a HashSet<String>,
    /// Every node of the calling scope.
    pub(super) scope: &'a [Spanned<PipelineNode>],
    /// The nodes of the calling scope whose bind failed with an error.
    pub(super) failed_nodes: &'a HashSet<String>,
    /// The composition file, as the author refers to it.
    pub(super) body_file: &'a Path,
    /// The calling scope's composition file, if this call sits inside one.
    pub(super) caller_body_file: Option<&'a str>,
    /// The first output port of the composition a `use:` path names.
    pub(super) first_output_of: &'a dyn Fn(&Path) -> Option<String>,
    /// Whether the calling scope is a composition body rather than the
    /// pipeline.
    pub(super) in_body: bool,
    pub(super) span: Span,
}

impl PortAdmission<'_> {
    /// The call node with each `(port, upstream)` of `bindings` bound under
    /// its `inputs:`, and its `input:` line moved from `from` to the first
    /// binding's upstream when it reads `from`.
    fn call_rebound(
        &self,
        bindings: &[(&str, &str)],
        from: Option<&str>,
    ) -> Option<Spanned<PipelineNode>> {
        let mut edited = call_with_inputs(self.scope, self.call, bindings)?;
        if let (Some(from), Some((_, to))) = (from, bindings.first())
            && let PipelineNode::Composition { header, .. } = &mut edited.value
            && let Some(existing) = header.input.as_mut()
            && input_target(&existing.value) == from
        {
            existing.value = crate::config::node_header::NodeInput::Single(to.to_string());
        }
        Some(edited)
    }
}

/// Composition node `call` of `scope` with each `(port, upstream)` of
/// `bindings` bound under its `inputs:`.
fn call_with_inputs(
    scope: &[Spanned<PipelineNode>],
    call: &str,
    bindings: &[(&str, &str)],
) -> Option<Spanned<PipelineNode>> {
    let mut edited = scope
        .iter()
        .find(|spanned| spanned.value.name() == call)?
        .clone();
    let PipelineNode::Composition { inputs, .. } = &mut edited.value else {
        return None;
    };
    for (port, upstream) in bindings {
        inputs.insert(port.to_string(), upstream.to_string());
    }
    Some(edited)
}

/// Source `source` of `scope` with `column` declared `ty` in its `schema:`
/// (the column's line retyped, or added after the last one), where the
/// schema is a column list.
fn source_declaring(
    scope: &[Spanned<PipelineNode>],
    source: &str,
    column: &str,
    ty: &Type,
) -> Option<Spanned<PipelineNode>> {
    let mut edited = scope
        .iter()
        .find(|spanned| spanned.value.name() == source)?
        .clone();
    let PipelineNode::Source { config, .. } = &mut edited.value else {
        return None;
    };
    let SourceSchema::Columns(columns) = &mut config.schema else {
        return None;
    };
    match columns.iter_mut().find(|declared| declared.name == column) {
        Some(declared) => declared.ty = ty.clone(),
        None => columns.push(Column::bare(column, ty.clone())),
    }
    Some(edited)
}

/// A fix an E102 prints that edits the calling scope: the nodes it adds or
/// changes, shown once the calling scope binds the call with them (see
/// [`check_scope_fix`]).
pub(super) struct ScopeFix {
    /// The diagnostic's index in the diagnostics list.
    diag: usize,
    /// The help without a fix, and what follows the fix in the help.
    plain: String,
    after: String,
    lead: String,
    paste: String,
    /// Nodes that replace the calling scope's node of the same name, or
    /// join the scope.
    edits: Vec<Spanned<PipelineNode>>,
}

/// The calling scope a [`ScopeFix`] is tried in.
struct ScopeTrialAt<'a> {
    scope: &'a [Spanned<PipelineNode>],
    call: &'a str,
    rows: &'a HashMap<String, Row>,
    declared_multiple: &'a HashMap<String, BTreeSet<String>>,
}

/// Show `fix` in its diagnostic's help when the calling scope, edited as
/// it says, binds the call without the error and without one the compile
/// did not already raise; otherwise the help keeps its sentence.
fn check_scope_fix(
    fix: ScopeFix,
    at: &ScopeTrialAt<'_>,
    diags: &mut [Diagnostic],
    bind_ctx: &mut BindContext<'_>,
    artifacts: &CompileArtifacts,
) {
    let ScopeFix {
        diag,
        plain,
        after,
        lead,
        paste,
        edits,
    } = fix;
    let help = crate::plan::fix_offer::offer_fix(
        plain,
        &after,
        [(crate::plan::fix_offer::PasteFix::new(lead, paste), edits)],
        |edits| {
            let tried = trial_scope(
                &ScopeTrial {
                    scope: at.scope,
                    edits,
                    targets: &[at.call],
                },
                bind_ctx,
                artifacts,
                at.rows,
                at.declared_multiple,
            );
            crate::plan::fix_offer::fix_resolves(&diags[diag], diags, &tried)
        },
    );
    diags[diag].help = Some(help);
}

/// Push `diag` with the plain help of `fix`, and keep `fix` to check.
fn push_with_scope_fix(
    diag: Diagnostic,
    fix: Option<ScopeFix>,
    diags: &mut Vec<Diagnostic>,
    fixes: &mut Vec<ScopeFix>,
) {
    if let Some(mut fix) = fix {
        fix.diag = diags.len();
        diags.push(diag.with_help(format!("{}{}", fix.plain, fix.after)));
        fixes.push(fix);
    } else {
        diags.push(diag);
    }
}

/// Check a call site's bound input ports and return each port's vocabulary.
///
/// For each bound port, every declared column must reach the call with a
/// type the declaration admits (E102): the same type; `T` into
/// `{ nullable: T }`; anything into `any`. Nothing is converted at the port,
/// so there is no numeric widening, and a column the caller has no type for
/// (`any`) is admitted only by an `any` declaration: the body is typed by
/// the port, and a value the caller never typed is not known to be one.
///
/// Each port's declared columns are recorded as `Row::open(declared,
/// fresh_tail)`, the port's vocabulary. Nothing positional is compiled from
/// it: the body binds against the caller's row (see `seed_port_row`).
/// Returns `None` if any port was refused. A fix an E102 prints that edits
/// the calling scope is pushed to `fixes`, to check before it is shown.
pub(super) fn build_input_port_rows(
    admission: &PortAdmission<'_>,
    next_tail_var: &mut u32,
    diags: &mut Vec<Diagnostic>,
    fixes: &mut Vec<ScopeFix>,
) -> Option<IndexMap<String, Row>> {
    let &PortAdmission {
        call,
        call_inputs,
        signature,
        parent_schemas,
        source_nodes,
        scope,
        failed_nodes,
        caller_body_file,
        span,
        ..
    } = admission;
    let mut rows = IndexMap::new();
    let mut has_errors = false;

    for (port_name, port_decl) in &signature.inputs {
        // An unbound port is optional or already diagnosed by validate_inputs.
        let Some(upstream_name) = call_inputs.get(port_name) else {
            continue;
        };
        let Some(upstream_row) = parent_schemas.get(upstream_name.as_str()) else {
            // A node of this scope whose own bind failed said why where it
            // failed; a second error here would only say that the call
            // cannot read it. A `node.port` upstream names the node.
            has_errors = true;
            let node = upstream_name.split('.').next().unwrap_or(upstream_name);
            if !failed_nodes.contains(node) {
                let (diag, fix) = unbound_port_upstream(admission, port_name, upstream_name);
                push_with_scope_fix(diag, fix, diags, fixes);
            }
            continue;
        };
        let from_source = source_nodes.contains(upstream_name.as_str());

        let declared_columns = port_columns(port_decl);
        for (col_name, col_type) in &declared_columns {
            let col_str = col_name.name.as_ref();
            // A nested call inside a body names each column its port
            // declares: one the enclosing port carries undeclared is E169.
            if let Some(refused) =
                refuse_undeclared(upstream_row, call, col_str, span, caller_body_file)
            {
                diags.push(refused);
                has_errors = true;
                continue;
            }
            match upstream_row.lookup(col_str) {
                ColumnLookup::Declared(provided) if admits(col_type, provided) => {}
                ColumnLookup::Declared(provided) => {
                    let (diag, fix) =
                        port_type_refusal(admission, port_name, col_str, col_type, provided);
                    push_with_scope_fix(diag, fix, diags, fixes);
                    has_errors = true;
                }
                // Every bound row is closed: a column it does not declare is
                // not there.
                ColumnLookup::Unknown | ColumnLookup::PassThrough(_) => {
                    let diag = Diagnostic::error(
                        "E102",
                        format!(
                            "composition {call:?}: input port `{port_name}` needs column \
                             `{col_str}`, which {upstream_name:?} does not provide"
                        ),
                        LabeledSpan::primary(span, String::new()),
                    );
                    let ty = port_column_type(col_type);
                    let fix = if from_source {
                        source_declaring(scope, upstream_name, col_str, col_type).map(|source| {
                            ScopeFix {
                                diag: 0,
                                plain: format!(
                                    "add `{col_str}` to the `schema:` of source {upstream_name:?}"
                                ),
                                after: String::new(),
                                lead: format!(
                                    "add the column to the `schema:` of source {upstream_name:?}"
                                ),
                                paste: format!("- {{ name: {col_str}, type: {ty} }}"),
                                edits: vec![source],
                            }
                        })
                    } else {
                        None
                    };
                    let diag = if fix.is_some() {
                        diag
                    } else if from_source {
                        diag.with_help(format!(
                            "add `{col_str}` to the `schema:` of source {upstream_name:?}"
                        ))
                    } else {
                        diag.with_help(format!(
                            "make node {upstream_name:?} provide `{col_str}`, so the call \
                             receives it"
                        ))
                    };
                    push_with_scope_fix(diag, fix, diags, fixes);
                    has_errors = true;
                }
                ColumnLookup::Ambiguous(_) => {
                    diags.push(
                        Diagnostic::error(
                            "E102",
                            format!(
                                "composition {call:?}: input port `{port_name}` needs column \
                                 `{col_str}`, and {upstream_name:?} provides more than one \
                                 column of that name"
                            ),
                            LabeledSpan::primary(span, String::new()),
                        )
                        .with_help(format!(
                            "make {upstream_name:?} provide only one column named `{col_str}`, \
                             so input port `{port_name}` reads one value"
                        )),
                    );
                    has_errors = true;
                }
            }
        }

        // Record the port's vocabulary: its declared columns, open to the
        // columns that pass through.
        let tail_var = cxl::typecheck::row::TailVarId(*next_tail_var);
        *next_tail_var += 1;
        let cxl_span = cxl::lexer::Span::new(span.start as usize, span.start as usize);
        let row = Row::open(declared_columns, cxl_span, tail_var);
        rows.insert(port_name.clone(), row);
    }

    if has_errors { None } else { Some(rows) }
}

/// The body nodes a composition names as its outputs (`out: node.port`
/// names `node`).
fn body_output_nodes(signature: &CompositionSignature) -> HashSet<String> {
    signature
        .outputs
        .values()
        .map(|alias| output_node(alias).to_string())
        .collect()
}

/// The body node (or input port) an output port names: `node` for both
/// `out: node` and `out: node.port`.
fn output_node(alias: &OutputAlias) -> &str {
    let internal_ref = alias.internal_ref.value.as_str();
    internal_ref.split('.').next().unwrap_or(internal_ref)
}

/// What reads an input port a call leaves unbound: a body node, or one of
/// the composition's output ports.
#[derive(Clone, Copy)]
enum UnboundPortReader<'a> {
    Node(&'a str),
    Output(&'a str),
}

/// A reader `reader` in the composition of the call `call` of input port
/// `port`, which the call does not bind.
struct UnboundPortRead<'a> {
    call: &'a str,
    reader: UnboundPortReader<'a>,
    port: &'a str,
    body_file: &'a Path,
    span: Span,
}

/// E104 for a composition call whose composition reads an input port the
/// call does not bind: a body node reads it, or an output port is it. The
/// port is optional, but what reads it needs it. The help is the sentence
/// to bind the port at the call; [`offer_port_bindings`] puts the line to
/// paste in its place once one checks out.
fn unbound_port_read(at: &UnboundPortRead<'_>) -> Diagnostic {
    let &UnboundPortRead {
        call,
        reader,
        port,
        body_file,
        span,
    } = at;
    let file = author_path(body_file);
    let message = match reader {
        UnboundPortReader::Node(node) => format!(
            "composition {call:?}: node {node:?} in `{file}` reads input port `{port}`, which \
             this call does not bind, so the node could receive no row"
        ),
        UnboundPortReader::Output(output) => format!(
            "composition {call:?}: output port `{output}` in `{file}` carries input port \
             `{port}`, which this call does not bind, so the call could write no row"
        ),
    };
    Diagnostic::error(
        "E104",
        message,
        LabeledSpan::primary(span, format!("does not bind `{port}`")),
    )
    .with_help(format!(
        "bind input port `{port}` under `inputs:` of composition {call:?} to a node whose rows \
         have the columns `{port}` declares"
    ))
}

/// The calling scope of a composition call, as a fix that binds one of
/// its ports chooses the node to bind it to.
struct CallFeeders<'a> {
    call: &'a str,
    call_inputs: &'a IndexMap<String, String>,
    scope: &'a [Spanned<PipelineNode>],
    failed_nodes: &'a HashSet<String>,
}

impl CallFeeders<'_> {
    /// The names a port of the call could be bound to, in the order a fix
    /// tries them: the nodes feeding the call's other ports, the calling
    /// body's own input ports, then every other node of the calling scope
    /// in declaration order. A node is left out when it has no row to
    /// give, failed, is the call, writes rows out (a Sink), or is a Route
    /// or a Cull, whose rows a call reads through one of its output ports.
    fn candidates(&self, bind_ctx: &BindContext<'_>, rows: &HashMap<String, Row>) -> Vec<String> {
        let feeds = |name: &str| {
            name != self.call
                && rows.contains_key(name)
                && !self.failed_nodes.contains(name)
                && !self.scope.iter().any(|spanned| {
                    spanned.value.name() == name
                        && matches!(
                            spanned.value,
                            PipelineNode::Sink { .. }
                                | PipelineNode::Route { .. }
                                | PipelineNode::Cull { .. }
                        )
                })
        };
        let mut out: Vec<String> = Vec::new();
        let named = self
            .call_inputs
            .values()
            .map(String::as_str)
            .chain(bind_ctx.body_ports.iter().map(String::as_str))
            .chain(self.scope.iter().map(|spanned| spanned.value.name()));
        for name in named {
            if feeds(name) && !out.iter().any(|seen| seen == name) {
                out.push(name.to_string());
            }
        }
        out
    }

    /// The call node, as the calling scope declares it, with `port` bound
    /// to `upstream`.
    fn binding(&self, port: &str, upstream: &str) -> Option<Spanned<PipelineNode>> {
        call_with_inputs(self.scope, self.call, &[(port, upstream)])
    }
}

/// Put in each E104 of `refused` (diagnostic index, port, reader) the line
/// that binds its port, naming the first node of the calling scope that,
/// bound to the port, lets the call compile without the E104 and without
/// an error the compile did not already raise (see
/// [`crate::plan::fix_offer`]). With none, the E104 keeps its sentence.
fn offer_port_bindings(
    refused: &[(usize, String, UnboundPortReader<'_>)],
    feeders: &CallFeeders<'_>,
    diags: &mut [Diagnostic],
    bind_ctx: &mut BindContext<'_>,
    artifacts: &CompileArtifacts,
    rows: &HashMap<String, Row>,
    declared_multiple: &HashMap<String, BTreeSet<String>>,
) {
    let call = feeders.call;
    let candidates = feeders.candidates(bind_ctx, rows);
    // The node each port binds to, decided by the port's first E104.
    let mut chosen: HashMap<&str, Option<String>> = HashMap::new();
    let mut remaining_trials = MAX_FIX_TRIALS;
    for (diag, port, reader) in refused {
        let lead = match reader {
            UnboundPortReader::Node(node) => format!(
                "bind input port `{port}` at the call, so node {node:?} receives rows: add under \
                 `inputs:` of composition {call:?}"
            ),
            UnboundPortReader::Output(output) => format!(
                "bind input port `{port}` at the call, so output port `{output}` has rows to \
                 carry: add under `inputs:` of composition {call:?}"
            ),
        };
        let Some(plain) = diags[*diag].help.clone() else {
            continue;
        };
        let help = match chosen.get(port.as_str()) {
            Some(decided) => {
                let offered = candidates.iter().map(|upstream| {
                    (
                        crate::plan::fix_offer::PasteFix::new(
                            lead.clone(),
                            format!("{port}: {upstream}"),
                        ),
                        upstream.clone(),
                    )
                });
                crate::plan::fix_offer::offer_fix(plain, "", offered, |upstream| {
                    decided.as_ref() == Some(upstream)
                })
            }
            None => {
                if remaining_trials == 0 {
                    continue;
                }
                let offered = candidates.iter().take(remaining_trials).map(|upstream| {
                    (
                        crate::plan::fix_offer::PasteFix::new(
                            lead.clone(),
                            format!("{port}: {upstream}"),
                        ),
                        upstream.clone(),
                    )
                });
                let mut passed = None;
                let help = crate::plan::fix_offer::offer_fix(plain, "", offered, |upstream| {
                    let Some(edited) = feeders.binding(port, upstream) else {
                        return false;
                    };
                    remaining_trials = remaining_trials.saturating_sub(1);
                    let tried = trial_scope(
                        &ScopeTrial {
                            scope: feeders.scope,
                            edits: std::slice::from_ref(&edited),
                            targets: &[call],
                        },
                        bind_ctx,
                        artifacts,
                        rows,
                        declared_multiple,
                    );
                    let resolves =
                        crate::plan::fix_offer::fix_resolves(&diags[*diag], diags, &tried);
                    if resolves {
                        passed = Some(upstream.clone());
                    }
                    resolves
                });
                chosen.insert(port, passed);
                help
            }
        };
        diags[*diag].help = Some(help);
    }
}

/// A Transform an E102 prints to add before a call, `name` reading
/// `upstream` and running the one CXL line `cxl`, as YAML to paste and as
/// the node that YAML parses to.
fn relay_transform(
    name: &str,
    upstream: &str,
    cxl: &str,
) -> (String, Option<Spanned<PipelineNode>>) {
    let yaml = format!(
        "- type: transform\n  name: {name}\n  input: {upstream}\n  config:\n    cxl: |\n      \
         {cxl}"
    );
    let parsed = crate::yaml::from_str::<Vec<Spanned<PipelineNode>>>(&yaml)
        .ok()
        .and_then(|mut nodes| (nodes.len() == 1).then(|| nodes.remove(0)));
    (yaml, parsed)
}

/// E102 for a port whose upstream has no bound row, and the fix that
/// edits the calling scope where one exists. A `node.port` reference names
/// an output port of a node of the scope: of a Route or a Cull, which a
/// composition input port cannot read yet (#888), so the fix routes the
/// rows through a Transform that passes them on; of a composition, whose
/// call carries only the rows of its first output port (#1315), so a port
/// reading that first output port reads the call by its name; or of a node
/// that has no output ports at all.
fn unbound_port_upstream(
    admission: &PortAdmission<'_>,
    port: &str,
    upstream: &str,
) -> (Diagnostic, Option<ScopeFix>) {
    let &PortAdmission {
        call,
        scope,
        in_body,
        span,
        ..
    } = admission;
    let node_of = |name: &str| {
        scope
            .iter()
            .find(|spanned| spanned.value.name() == name)
            .map(|spanned| &spanned.value)
    };
    let named = upstream
        .split_once('.')
        .and_then(|(node, branch)| node_of(node).map(|kind| (node, branch, kind)));
    let fix =
        |plain: String, lead: String, paste: String, edits: Vec<Spanned<PipelineNode>>| ScopeFix {
            diag: 0,
            plain,
            after: String::new(),
            lead,
            paste,
            edits,
        };
    let rebind_to = |node: &str, plain: String, lead: String| {
        admission
            .call_rebound(&[(port, node)], Some(upstream))
            .map(|edited| fix(plain, lead, format!("{port}: {node}"), vec![edited]))
    };
    match named {
        Some((node, branch, PipelineNode::Route { .. } | PipelineNode::Cull { .. })) => {
            let relay = fresh_node_name(scope, format!("{node}_{branch}"));
            let (yaml, parsed) = relay_transform(&relay, upstream, "filter true");
            let diag = Diagnostic::error(
                "E102",
                format!(
                    "composition {call:?}: input port `{port}` cannot read {upstream:?}, an \
                     output port of {node:?}; a composition input port cannot read the output \
                     port of a Route or a Cull yet"
                ),
                LabeledSpan::primary(span, String::new()),
            );
            let plain = format!(
                "feed input port `{port}` from a Transform that reads {upstream:?} and passes its \
                 rows on (issue #888 tracks reading the branch directly)"
            );
            let relayed = parsed.and_then(|relay_node| {
                let call_node = admission.call_rebound(&[(port, &relay)], Some(upstream))?;
                Some(fix(
                    plain.clone(),
                    format!(
                        "pass the rows through a Transform and feed the port from it: write \
                         `{relay}` for `{upstream}` in the call's `input:` and as \
                         `{port}: {relay}` under `inputs:`, and add the Transform (issue #888 \
                         tracks reading the branch directly)"
                    ),
                    yaml,
                    vec![relay_node, call_node],
                ))
            });
            match relayed {
                Some(fix) => (diag, Some(fix)),
                None => (diag.with_help(plain), None),
            }
        }
        Some((node, branch, PipelineNode::Composition { r#use, .. }))
            if (admission.first_output_of)(r#use).as_deref() == Some(branch) =>
        {
            let diag = Diagnostic::error(
                "E102",
                format!(
                    "composition {call:?}: input port `{port}` reads {upstream:?}, output port \
                     `{branch}` of composition {node:?}; that is the port a call's rows come \
                     from, and they are read by the call's name, {node:?}"
                ),
                LabeledSpan::primary(span, String::new()),
            );
            let plain = format!("read {node:?} in place of {upstream:?} under `inputs:`");
            match rebind_to(
                node,
                plain.clone(),
                "read the call by its name: write under `inputs:`".to_string(),
            ) {
                Some(fix) => (diag, Some(fix)),
                None => (diag.with_help(plain), None),
            }
        }
        Some((node, branch, PipelineNode::Composition { .. })) => (
            Diagnostic::error(
                "E102",
                format!(
                    "composition {call:?}: input port `{port}` cannot read {upstream:?}, output \
                     port `{branch}` of composition {node:?}; a call carries only the rows of \
                     its first output port"
                ),
                LabeledSpan::primary(span, String::new()),
            )
            .with_help(format!(
                "move the nodes that read output port `{branch}` into the composition {node:?} \
                 calls (issue #1315 tracks reading another output port)"
            )),
            None,
        ),
        Some((node, branch, kind)) => {
            let diag = Diagnostic::error(
                "E102",
                format!(
                    "composition {call:?}: input port `{port}` reads {upstream:?}, but {node:?} \
                     is a {} node, which has no output port `{branch}`",
                    kind.type_tag()
                ),
                LabeledSpan::primary(span, String::new()),
            );
            let plain = format!("read {node:?} itself under `inputs:`");
            match rebind_to(
                node,
                plain.clone(),
                format!("feed the port from {node:?}: write under `inputs:`"),
            ) {
                Some(fix) => (diag, Some(fix)),
                None => (diag.with_help(plain), None),
            }
        }
        // A node of this scope that has no row when the call binds: one
        // downstream of the call, which E003 does not see through a call's
        // `inputs:` ports.
        None if node_of(upstream).is_some() => (
            Diagnostic::error(
                "E102",
                format!(
                    "composition node {call:?}: input port {port:?} binds to {upstream:?} which \
                     has no bound schema"
                ),
                LabeledSpan::primary(span, String::new()),
            ),
            None,
        ),
        _ => {
            let (scope_word, readable) = if in_body {
                ("composition", "a node or input port")
            } else {
                ("pipeline", "a node")
            };
            (
                Diagnostic::error(
                    "E102",
                    format!(
                        "composition {call:?}: input port `{port}` reads {upstream:?}, which is \
                         not a node this {scope_word} binds"
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(format!(
                    "under `inputs:`, bind input port `{port}` to {readable} of this \
                     {scope_word} in place of {upstream:?}"
                )),
                None,
            )
        }
    }
}

/// How E102 says what type a caller provides a column with, in the author's
/// words: the port spelling where there is one, and a description for a
/// value a port cannot declare.
fn provided_type_words(ty: &Type) -> String {
    match ty {
        Type::Null => "always empty (every value is null)".to_string(),
        Type::Array => "as a list".to_string(),
        Type::Map => "as a map".to_string(),
        Type::Numeric => "as a number".to_string(),
        Type::Any => "with no declared type (`any`)".to_string(),
        other => format!("as `{}`", port_column_type(other)),
    }
}

/// Whether a port column declared `declared` admits a caller column of type
/// `provided`: the same type, `T` into `{ nullable: T }`, or anything into
/// `any`. A caller column typed `any` is admitted only by `any`.
fn admits(declared: &Type, provided: &Type) -> bool {
    match declared {
        Type::Any => true,
        // `{ nullable: any }` is `any`: an empty value is already one.
        Type::Nullable(inner) if matches!(inner.as_ref(), Type::Any) => true,
        Type::Nullable(inner) => provided == declared || provided == inner.as_ref(),
        _ => provided == declared,
    }
}

/// What follows every E102 help about a port's types: the admission rule.
const PORT_ADMISSION_RULE: &str = ". A port admits the type it declares, that type's non-empty form \
     into a `{ nullable: ... }` declaration, and anything into `any`; nothing is converted at \
     the port";

/// The help an E102 gives for a caller column `column` that `upstream` may
/// leave empty while input port `port` of the composition in `file`
/// declares it never empty: declare it nullable on the port.
/// [`offer_port_declarations`] matches the E102 by this help.
fn nullable_port_help(upstream: &str, column: &str, port: &str, file: &str) -> String {
    format!(
        "{upstream:?} can provide an empty `{column}`; declare `{column}` as nullable on input \
         port `{port}` in `{file}`{PORT_ADMISSION_RULE}"
    )
}

/// E102 for a caller column whose type the port's declaration does not
/// admit, with the one change that makes the call compile, and the fix
/// that edits the calling scope where one exists.
fn port_type_refusal(
    admission: &PortAdmission<'_>,
    port: &str,
    column: &str,
    declared: &Type,
    provided: &Type,
) -> (Diagnostic, Option<ScopeFix>) {
    let &PortAdmission {
        call,
        call_inputs,
        source_nodes,
        scope,
        body_file,
        span,
        ..
    } = admission;
    if let Some(refusal) = enclosing_port_may_be_empty(admission, port, column, declared, provided)
    {
        return (refusal, None);
    }
    let upstream = call_inputs
        .get(port)
        .map(String::as_str)
        .unwrap_or_default();
    let from_source = source_nodes.contains(upstream);
    let declared_spelling = port_column_type(declared);
    let base = declared.unwrap_nullable();
    let message = if matches!(provided, Type::Any) {
        format!(
            "composition {call:?}: input port `{port}` declares `{column}` as \
             `{declared_spelling}`, but {upstream:?} provides `{column}` with no declared type \
             (`any`), so nothing guarantees its values are `{declared_spelling}`"
        )
    } else {
        format!(
            "composition {call:?}: input port `{port}` declares `{column}` as \
             `{declared_spelling}`, but {upstream:?} provides `{column}` {}",
            provided_type_words(provided)
        )
    };
    let diag = Diagnostic::error("E102", message, LabeledSpan::primary(span, String::new()));
    let after = PORT_ADMISSION_RULE.to_string();
    match (provided, conversion_method(base)) {
        (Type::Any, _) if from_source => {
            let plain = format!(
                "declare the type of `{column}` where source {upstream:?} declares the column"
            );
            match source_declaring(scope, upstream, column, base) {
                Some(source) => (
                    diag,
                    Some(ScopeFix {
                        diag: 0,
                        plain: plain.clone(),
                        after,
                        lead: format!(
                            "declare the type where source {upstream:?} declares the column"
                        ),
                        paste: format!("- {{ name: {column}, type: {} }}", port_column_type(base)),
                        edits: vec![source],
                    }),
                ),
                None => (diag.with_help(format!("{plain}{after}")), None),
            }
        }
        (Type::Nullable(inner), _) if inner.as_ref() == declared => (
            diag.with_help(nullable_port_help(
                upstream,
                column,
                port,
                &author_path(body_file),
            )),
            None,
        ),
        (_, Some(method)) if may_convert(provided, base) => {
            let plain = format!(
                "convert `{column}` to `{declared_spelling}` in a node before the call, and feed \
                 input port `{port}` from it"
            );
            // The help prints the one CXL line; the trial adds it as a
            // Transform between the upstream and the call.
            let conversion = format!("emit {column} = {column}.{method}()");
            let converter = fresh_node_name(scope, format!("{upstream}_{column}"));
            let (_, parsed) = relay_transform(&converter, upstream, &conversion);
            let fix = parsed.and_then(|converter_node| {
                let call_node = admission.call_rebound(&[(port, &converter)], Some(upstream))?;
                Some(ScopeFix {
                    diag: 0,
                    plain: plain.clone(),
                    after: after.clone(),
                    lead: "convert the column in a Transform before the call".to_string(),
                    paste: conversion,
                    edits: vec![converter_node, call_node],
                })
            });
            match fix {
                Some(fix) => (diag, Some(fix)),
                None => (diag.with_help(format!("{plain}{after}")), None),
            }
        }
        _ => (
            diag.with_help(format!(
                "give `{column}` the type `{declared_spelling}` before the call{after}"
            )),
            None,
        ),
    }
}

/// The help the E102 of [`enclosing_port_may_be_empty`] gives: declare
/// `column` never empty (`never_empty`) on input port `port` of composition
/// `outer` in `file`. [`offer_port_declarations`] matches the E102 by it.
fn enclosing_port_help(outer: &str, port: &str, column: &str, file: &str) -> String {
    format!(
        "declare `{column}` as never empty on input port `{port}` in `{file}`, so {outer:?} \
         accepts only a `{column}` that is never empty"
    )
}

/// The opening of the E102 of [`enclosing_port_may_be_empty`].
fn enclosing_port_opening(outer: &str, column: &str) -> String {
    format!("composition {outer:?} passes a `{column}` that may be empty to composition ")
}

/// E102 for a call inside a composition body whose port needs `column` never
/// empty, when the column reaches it unchanged from the enclosing
/// composition's own input port, which declares it `{ nullable: T }`.
///
/// The enclosing body is checked at every call as if the column could be
/// empty, so the cause is that declaration, not the node feeding the call:
/// the error names the enclosing port, and the fix is that port's line
/// with the never-empty type, shown once the enclosing call compiles with
/// it ([`offer_port_declarations`]). `None` for every other refusal.
fn enclosing_port_may_be_empty(
    admission: &PortAdmission<'_>,
    port: &str,
    column: &str,
    declared: &Type,
    provided: &Type,
) -> Option<Diagnostic> {
    let &PortAdmission {
        call,
        call_inputs,
        parent_schemas,
        span,
        ..
    } = admission;
    let Type::Nullable(inner) = provided else {
        return None;
    };
    if inner.as_ref() != declared {
        return None;
    }
    let carried = parent_schemas
        .get(call_inputs.get(port)?.as_str())?
        .carried(&QualifiedField::bare(column))?;
    if carried.access != PortAccess::Declared {
        return None;
    }
    let PortOrigin {
        call: outer,
        port: outer_port,
        body_file: outer_file,
        ..
    } = carried.port.as_ref();
    let needed = port_column_type(declared);
    let possibly_empty = port_column_type(provided);
    Some(
        Diagnostic::error(
            "E102",
            format!(
                "{}{call:?}, whose input port `{port}` needs `{column}` never empty \
                 (`{needed}`): input port `{outer_port}` of {outer:?} declares `{column}` as \
                 `{possibly_empty}` in `{outer_file}`, so {outer:?} is checked at every call as \
                 if `{column}` could be empty",
                enclosing_port_opening(outer, column)
            ),
            LabeledSpan::primary(span, String::new()),
        )
        .with_help(enclosing_port_help(outer, outer_port, column, outer_file)),
    )
}

/// The CXL method that converts a value to `ty`, where one exists.
pub(super) fn conversion_method(ty: &Type) -> Option<&'static str> {
    Some(match ty {
        Type::Int => "to_int",
        Type::Float => "to_float",
        Type::Decimal => "to_decimal",
        Type::String => "to_string",
        Type::Bool => "to_bool",
        Type::Date => "to_date",
        Type::DateTime => "to_datetime",
        _ => return None,
    })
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
                    author_path(source_path)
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
                author_path(source_path)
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
                    author_path(source_path)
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
                    author_path(source_path)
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
        if let Some(row) = body_schemas.get(output_node(alias)) {
            rows.insert(port_name.clone(), row.clone());
        }
    }
    rows
}

// ─── Port vocabulary ────────────────────────────────────────────────

/// The body node nearest `output` (walking its inputs back) whose emits
/// write `column`: the line W101 points at.
fn body_writer_of<'a>(
    nodes: &'a [Spanned<PipelineNode>],
    node_ids: &HashMap<String, PlanNodeId>,
    artifacts: &CompileArtifacts,
    output: &str,
    column: &str,
) -> Option<&'a Spanned<PipelineNode>> {
    let mut queue: std::collections::VecDeque<&str> = std::collections::VecDeque::from([output]);
    let mut seen: HashSet<&str> = HashSet::new();
    while let Some(name) = queue.pop_front() {
        if !seen.insert(name) {
            continue;
        }
        let Some(spanned) = nodes.iter().find(|spanned| spanned.value.name() == name) else {
            continue;
        };
        let mut writes = false;
        if let Some(typed) = node_ids.get(name).and_then(|id| artifacts.typed_get(*id)) {
            cxl::ast::for_each_field_emit(&typed.program.statements, &mut |emitted, _| {
                writes |= emitted == column;
            });
        }
        if writes {
            return Some(spanned);
        }
        queue.extend(node_input_names(&spanned.value));
    }
    None
}

/// The names of the nodes `node` reads, with a port suffix stripped: its
/// `input:` (or inputs), and for a composition call only each `inputs:`
/// port's upstream (ignoring the inert `header.input` placeholder).
pub(super) fn node_input_names(node: &PipelineNode) -> Vec<&str> {
    match node {
        PipelineNode::Composition { inputs: ports, .. } => ports
            .values()
            .map(|upstream| upstream.split('.').next().unwrap_or(upstream))
            .collect(),
        _ => node.direct_input_names(),
    }
}

/// The order the bind walk binds `nodes` in: each node after every node of
/// the same scope it reads, keeping the authored order wherever it already
/// holds. Returns the order and the nodes that could not be placed because
/// they are on, or read from, a cycle; those come last in the order.
pub(super) fn bind_order(nodes: &[Spanned<PipelineNode>]) -> (Vec<usize>, Vec<usize>) {
    let names: HashSet<&str> = nodes.iter().map(|spanned| spanned.value.name()).collect();
    let reads: Vec<Vec<&str>> = nodes
        .iter()
        .map(|spanned| {
            let own = spanned.value.name();
            node_input_names(&spanned.value)
                .into_iter()
                .filter(|input| names.contains(input) && *input != own)
                .collect()
        })
        .collect();
    let mut placed: HashSet<&str> = HashSet::new();
    let mut order: Vec<usize> = Vec::with_capacity(nodes.len());
    let mut pending: Vec<usize> = (0..nodes.len()).collect();
    loop {
        let Some(at) = pending
            .iter()
            .position(|&i| reads[i].iter().all(|input| placed.contains(input)))
        else {
            break;
        };
        let i = pending.remove(at);
        placed.insert(nodes[i].value.name());
        order.push(i);
    }
    order.extend(pending.iter().copied());
    (order, pending)
}

/// Whether `node` reads one node through a single `input:` line, so a fix
/// can rewrite that line.
fn reads_through_one_input_line(node: &PipelineNode) -> bool {
    matches!(
        node,
        PipelineNode::Transform { .. }
            | PipelineNode::Aggregate { .. }
            | PipelineNode::Route { .. }
            | PipelineNode::Sink { .. }
            | PipelineNode::Reshape { .. }
            | PipelineNode::Cull { .. }
    )
}

/// `node` reading `to` through its single `input:` line, for a node that
/// has one ([`reads_through_one_input_line`]).
fn with_single_input(node: &Spanned<PipelineNode>, to: &str) -> Option<Spanned<PipelineNode>> {
    let mut edited = node.clone();
    match &mut edited.value {
        PipelineNode::Transform { header, .. }
        | PipelineNode::Aggregate { header, .. }
        | PipelineNode::Route { header, .. }
        | PipelineNode::Sink { header, .. }
        | PipelineNode::Reshape { header, .. }
        | PipelineNode::Cull { header, .. } => {
            header.input.value = crate::config::node_header::NodeInput::Single(to.to_string());
        }
        _ => return None,
    }
    Some(edited)
}

/// What [`body_input_diagnostics`] reads of a composition body.
pub(super) struct BodyInputs<'a> {
    pub(super) nodes: &'a [Spanned<PipelineNode>],
    /// The nodes [`bind_order`] could not place.
    pub(super) unplaced: &'a [usize],
    /// Every name a body node may read besides the body's own nodes.
    pub(super) ports: &'a HashSet<&'a str>,
    /// The input ports the call binds, in declaration order.
    pub(super) declared_ports: &'a [String],
    pub(super) enclosing: &'a HashSet<String>,
    /// The body nodes the composition names as its outputs.
    pub(super) outputs: &'a HashSet<String>,
}

/// The nodes [`body_input_diagnostics`] reported, which cannot receive a
/// row, and the fixes its diagnostics would print once checked.
pub(super) struct BodyInputFaults {
    pub(super) failed: Vec<String>,
    pub(super) fixes: Vec<BodyInputFix>,
}

/// A fix one of [`body_input_diagnostics`]' errors would print: node
/// `node` reading one of `candidates` through its `input:` line. It is
/// printed only when the body, edited so, binds `targets` without the error
/// (see [`check_body_input_fixes`]).
pub(super) struct BodyInputFix {
    /// The diagnostic's index in the diagnostics list.
    diag: usize,
    node: usize,
    /// The names the node could read instead, in the order to try them.
    candidates: Vec<String>,
    /// The nodes the edit is for: the node, and every other node of its
    /// cycle.
    targets: Vec<String>,
    /// The sentence leading to the `input:` line.
    lead: String,
}

/// E004 and E107 for a composition body's nodes whose input the bind walk
/// cannot bind: an input that names no node and no input port of the body,
/// a node that reads itself, and a cycle. At pipeline level the same shapes
/// are refused before binding (E004, E002, E003); a body is first read here.
///
/// Each diagnostic's help is one plain sentence. Where the fix is one
/// node's `input:` line, the line is offered as well (see
/// [`BodyInputFix`]), and replaces the sentence once checked. A cycle
/// through a Merge, a Combine or a composition call keeps the sentence:
/// such a node reads several inputs, and the line to change is the
/// author's choice. A fix never makes a node read an output node, since a
/// body node that reads an output node fails when the call runs (#1315).
pub(super) fn body_input_diagnostics(
    body: &BodyInputs<'_>,
    diags: &mut Vec<Diagnostic>,
) -> BodyInputFaults {
    let &BodyInputs {
        nodes,
        unplaced,
        ports,
        declared_ports,
        enclosing,
        outputs,
    } = body;
    let names: HashSet<&str> = nodes.iter().map(|spanned| spanned.value.name()).collect();
    let mut faults = BodyInputFaults {
        failed: Vec::new(),
        fixes: Vec::new(),
    };
    for (index, spanned) in nodes.iter().enumerate() {
        let node = spanned.value.name();
        let span = span_for_node(spanned);
        for input in node_input_names(&spanned.value) {
            let (diag, candidates, lead) = if input == node {
                (
                    Diagnostic::error(
                        "E107",
                        format!(
                            "composition node {node:?} reads itself, so it can never \
                             receive a row"
                        ),
                        LabeledSpan::primary(span, "reads itself".to_string()),
                    )
                    .with_help(format!(
                        "make node {node:?} read an input port of the composition instead of \
                         itself"
                    )),
                    declared_ports.to_vec(),
                    format!("set `input:` of node {node:?} to an input port of the composition"),
                )
            } else if !names.contains(input) && !ports.contains(input) && !enclosing.contains(input)
            {
                // A misspelt name may have meant a port or a node; any node
                // but an output node, which a body node cannot read.
                let candidates = declared_ports
                    .iter()
                    .cloned()
                    .chain(
                        nodes
                            .iter()
                            .map(|other| other.value.name())
                            .filter(|other| *other != node && !outputs.contains(*other))
                            .map(str::to_string),
                    )
                    .collect();
                (
                    Diagnostic::error(
                        "E004",
                        format!(
                            "composition node {node:?} input {input:?} references no node and \
                             no input port of the composition"
                        ),
                        LabeledSpan::primary(span, format!("reads {input:?}")),
                    )
                    .with_help(format!(
                        "change `input:` of node {node:?}, which names nothing in the \
                         composition, to a node of the composition or one of its input ports"
                    )),
                    candidates,
                    format!("set `input:` of node {node:?} to a name the composition has"),
                )
            } else {
                continue;
            };
            faults.failed.push(node.to_string());
            if reads_through_one_input_line(&spanned.value) {
                faults.fixes.push(BodyInputFix {
                    diag: diags.len(),
                    node: index,
                    candidates,
                    targets: vec![node.to_string()],
                    lead,
                });
            }
            diags.push(diag);
        }
    }
    // Of the unplaced nodes, those on a cycle: each reaches itself through
    // the unplaced nodes it reads. The nodes that reach each other are one
    // cycle, reported once, naming every node on it in declaration order.
    let unplaced_names: HashSet<&str> = unplaced.iter().map(|&i| nodes[i].value.name()).collect();
    faults
        .failed
        .extend(unplaced_names.iter().map(|name| name.to_string()));
    let reads_of = |name: &str| -> Vec<&str> {
        nodes
            .iter()
            .find(|spanned| spanned.value.name() == name)
            .map(|spanned| {
                node_input_names(&spanned.value)
                    .into_iter()
                    .filter(|input| unplaced_names.contains(input) && *input != name)
                    .collect()
            })
            .unwrap_or_default()
    };
    // Every unplaced node `from` reaches by reading, `from` itself included
    // exactly when it is on a cycle.
    let reaches = |from: &str| -> HashSet<&str> {
        let mut seen: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = reads_of(from);
        while let Some(next) = stack.pop() {
            if seen.insert(next) {
                stack.extend(reads_of(next));
            }
        }
        seen
    };
    let mut reported: HashSet<&str> = HashSet::new();
    for &i in unplaced {
        let node = nodes[i].value.name();
        if reported.contains(node) {
            continue;
        }
        let reach = reaches(node);
        if !reach.contains(node) {
            continue;
        }
        let members: Vec<&str> = unplaced
            .iter()
            .map(|&j| nodes[j].value.name())
            .filter(|member| {
                *member == node || (reach.contains(member) && reaches(member).contains(node))
            })
            .collect();
        reported.extend(members.iter().copied());
        let named: Vec<String> = members.iter().map(|name| format!("{name:?}")).collect();
        let (listed, none) = match named.as_slice() {
            [first, second] => (format!("{first} and {second}"), "neither"),
            [rest @ .., last] => (format!("{} and {last}", rest.join(", ")), "none of them"),
            [] => unreachable!("a node on a cycle is one of its members"),
        };
        // Changing one member to read a port leaves every other member
        // reading the member before it. A member reading an output node
        // would then be a node that reads the node the call's rows leave
        // by, which fails when the call runs; so the member to change is the
        // one that reads an output node on the cycle, or, when none does,
        // the first.
        let reading_an_output: Vec<&str> = members
            .iter()
            .copied()
            .filter(|member| {
                reads_of(member)
                    .iter()
                    .any(|input| members.contains(input) && outputs.contains(*input))
            })
            .collect();
        let to_change = match reading_an_output.as_slice() {
            [] => Some(members[0]),
            [only] => Some(*only),
            _ => None,
        };
        let change = to_change.and_then(|member| {
            let index = nodes
                .iter()
                .position(|spanned| spanned.value.name() == member)?;
            let from = reads_of(member)
                .into_iter()
                .find(|input| members.contains(input))?;
            Some((index, member, from))
        });
        let plain = match (change, reading_an_output.as_slice()) {
            (Some((_, member, from)), _) => format!(
                "change what node {member:?} reads so that it no longer reads node {from:?}, \
                 which ends the cycle"
            ),
            (None, several) => format!(
                "change what nodes {} read so that none of them reads a node the composition \
                 names as an output, which ends the cycle",
                several
                    .iter()
                    .map(|name| format!("{name:?}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        if let Some((index, member, _)) = change
            && reads_through_one_input_line(&nodes[index].value)
            && members
                .iter()
                .all(|other| reads_through_one_input_line_or_is(nodes, other, member))
        {
            faults.fixes.push(BodyInputFix {
                diag: diags.len(),
                node: index,
                candidates: declared_ports.to_vec(),
                targets: members.iter().map(|name| name.to_string()).collect(),
                lead: format!(
                    "set `input:` of node {member:?} to an input port of the composition"
                ),
            });
        }
        diags.push(
            Diagnostic::error(
                "E107",
                format!(
                    "composition nodes {listed} read each other in a cycle, so {none} can receive \
                     a row"
                ),
                LabeledSpan::primary(span_for_node(&nodes[i]), "on a cycle".to_string()),
            )
            .with_help(plain),
        );
    }
    faults
}

/// Whether body node `name` reads through a single `input:` line, or is
/// `member`. A cycle through a node that reads several inputs (a Merge, a
/// Combine, a composition call) gets no generated fix.
fn reads_through_one_input_line_or_is(
    nodes: &[Spanned<PipelineNode>],
    name: &str,
    member: &str,
) -> bool {
    name == member
        || nodes
            .iter()
            .find(|spanned| spanned.value.name() == name)
            .is_some_and(|spanned| reads_through_one_input_line(&spanned.value))
}

/// Show the `input:` line of each fix in `fixes` in place of its diagnostic's
/// sentence when the body, edited so, binds the nodes the fix is for without
/// the error and without an error the bind did not already raise.
///
/// Shares a single [`MAX_FIX_TRIALS`] budget across all fixes in the list.
pub(super) fn check_body_input_fixes(
    fixes: Vec<BodyInputFix>,
    nodes: &[Spanned<PipelineNode>],
    diags: &mut [Diagnostic],
    bind_ctx: &mut BindContext<'_>,
    artifacts: &CompileArtifacts,
    schema_by_name: &HashMap<String, Row>,
    declared_multiple_by_name: &HashMap<String, BTreeSet<String>>,
) {
    let mut remaining_trials = MAX_FIX_TRIALS;
    for fix in fixes {
        if remaining_trials == 0 {
            break;
        }
        let BodyInputFix {
            diag,
            node,
            candidates,
            targets,
            lead,
        } = fix;
        let targets: Vec<&str> = targets.iter().map(String::as_str).collect();
        let Some(plain) = diags[diag].help.clone() else {
            continue;
        };
        let offered = candidates
            .into_iter()
            .take(remaining_trials)
            .filter_map(|candidate| {
                let edited = with_single_input(&nodes[node], &candidate)?;
                Some((
                    crate::plan::fix_offer::PasteFix::new(
                        lead.clone(),
                        format!("input: {candidate}"),
                    ),
                    edited,
                ))
            });
        let help = crate::plan::fix_offer::offer_fix(plain, "", offered, |edited| {
            remaining_trials = remaining_trials.saturating_sub(1);
            let tried = trial_scope(
                &ScopeTrial {
                    scope: nodes,
                    edits: std::slice::from_ref(edited),
                    targets: &targets,
                },
                bind_ctx,
                artifacts,
                schema_by_name,
                declared_multiple_by_name,
            );
            crate::plan::fix_offer::fix_resolves(&diags[diag], diags, &tried)
        });
        diags[diag].help = Some(help);
    }
}

/// Pick a relay node name starting from `base` that does not collide with
/// any node already in `scope`.
pub(super) fn fresh_node_name(scope: &[Spanned<PipelineNode>], base: String) -> String {
    let exists = |name: &str| scope.iter().any(|spanned| spanned.value.name() == name);
    if !exists(&base) {
        return base;
    }
    for n in 2.. {
        let candidate = format!("{base}_{n}");
        if !exists(&candidate) {
            return candidate;
        }
    }
    unreachable!()
}

/// The most edits one help tries before it settles for its sentence.
pub(super) const MAX_FIX_TRIALS: usize = 16;

/// An edit to a scope's nodes, to try in scratch state (see
/// [`trial_scope`]).
struct ScopeTrial<'a> {
    scope: &'a [Spanned<PipelineNode>],
    /// Nodes that replace the scope's node of the same name, or join the
    /// scope when it has none.
    edits: &'a [Spanned<PipelineNode>],
    /// The nodes the edit is for. The trial binds them and every node of
    /// the edited scope they read, directly or not.
    targets: &'a [&'a str],
}

/// The diagnostics of binding `trial`'s edited scope, in scratch state.
///
/// Only the nodes the targets read, and the targets, bind; every other
/// node keeps the row it has in `rows`. The bind runs as a trial
/// ([`BindContext::verifying`]): nothing it does reaches `artifacts`,
/// `rows` or the record of passed contract checks.
fn trial_scope(
    trial: &ScopeTrial<'_>,
    bind_ctx: &mut BindContext<'_>,
    artifacts: &CompileArtifacts,
    rows: &HashMap<String, Row>,
    declared_multiple: &HashMap<String, BTreeSet<String>>,
) -> Vec<Diagnostic> {
    let edit_of = |name: &str| trial.edits.iter().find(|edit| edit.value.name() == name);
    let mut edited: Vec<Spanned<PipelineNode>> = trial
        .scope
        .iter()
        .map(|spanned| edit_of(spanned.value.name()).unwrap_or(spanned).clone())
        .collect();
    edited.extend(
        trial
            .edits
            .iter()
            .filter(|edit| {
                !trial
                    .scope
                    .iter()
                    .any(|spanned| spanned.value.name() == edit.value.name())
            })
            .cloned(),
    );
    let mut needed: HashSet<String> = HashSet::new();
    let mut stack: Vec<String> = trial.targets.iter().map(|name| name.to_string()).collect();
    while let Some(name) = stack.pop() {
        if !needed.insert(name.clone()) {
            continue;
        }
        if let Some(spanned) = edited.iter().find(|spanned| spanned.value.name() == name) {
            stack.extend(
                node_input_names(&spanned.value)
                    .into_iter()
                    .map(str::to_string),
            );
        }
    }
    edited.retain(|spanned| needed.contains(spanned.value.name()));
    let mut scratch = artifacts.scratch();
    let ids: HashMap<String, PlanNodeId> = edited
        .iter()
        .map(|spanned| (spanned.value.name().to_string(), scratch.fresh_node_id()))
        .collect();
    let mut rows = rows.clone();
    let mut multiple = declared_multiple.clone();
    for name in ids.keys() {
        rows.remove(name);
        multiple.remove(name);
    }
    let was_verifying = std::mem::replace(&mut bind_ctx.verifying, true);
    let warnings_discarded = std::mem::replace(&mut bind_ctx.warnings_discarded, false);
    let in_provided_pass = std::mem::replace(&mut bind_ctx.in_provided_pass, false);
    let checks = bind_ctx.passed_contract_checks.len();
    let mut tried = Vec::new();
    bind_schema_inner(
        &edited,
        &ids,
        &mut tried,
        bind_ctx,
        &mut scratch,
        &mut rows,
        &mut multiple,
    );
    bind_ctx.passed_contract_checks.truncate(checks);
    bind_ctx.in_provided_pass = in_provided_pass;
    bind_ctx.warnings_discarded = warnings_discarded;
    bind_ctx.verifying = was_verifying;
    tried
}

/// Which types a body's port rows give the columns the port declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PortTypes {
    /// The declared types: the composition's contract, which every call is
    /// checked against. A `{ nullable: T }` column is seen as possibly empty
    /// whatever the caller passes.
    Declared,
    /// The types this call provides, where the declaration admits them as
    /// they are: a `{ nullable: T }` column fed a never-empty `T` is `T`.
    /// The rows a call carries out, and so the types after the call, follow
    /// from these, as they would for the same nodes written inline.
    Provided,
}

/// One composition body to bind at one call site.
struct BodyBind<'a> {
    /// The composition node's name at the call site.
    call: &'a str,
    /// The composition file, workspace-relative: which body this is.
    body_file: &'a Path,
    /// On-disk path to the composition file whose lines body diagnostics index.
    source_file: &'a Path,
    /// Whether `nodes` is the composition file as every call reads it, so a
    /// check of it can stand for another call's (no channel patch rewrote
    /// it for this call).
    shared_body: bool,
    nodes: &'a [Spanned<PipelineNode>],
    node_ids: &'a HashMap<String, PlanNodeId>,
    /// Each port's row with the types this call provides
    /// ([`PortTypes::Provided`]); already in the body's row map.
    port_seeds: &'a IndexMap<String, Row>,
    /// Each port's row with the declared types ([`PortTypes::Declared`]).
    contract_seeds: &'a IndexMap<String, Row>,
    span: Span,
}

/// Everything a composition body's check against its ports' declared types
/// depends on, except the call's name.
///
/// The check is a pure function of these: the body (its file; a channel
/// patch makes a call's body its own, see [`BodyBind::shared_body`]), the
/// rows its ports are seeded with at their declared types, which columns
/// hold several values, the scoped variables and `$config` values the body
/// sees, where the body sits in the `use:` chain, and which of the names
/// its nodes read from outside the body belong to an enclosing scope. The
/// call's name only words the check's diagnostics, so a check that raised
/// none stands for every call with the same inputs. A successful check that
/// may warn is reused only where warnings are discarded; visible checks run
/// again so their diagnostics name and point to the current call.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct ContractCheck {
    body_file: PathBuf,
    /// Each port's seed row, in port order: its tail, and its columns in
    /// order with their types and what the body may do with each (see
    /// [`SeedRow`]).
    seeds: Vec<(String, SeedRow)>,
    declared_multiple: HashMap<String, BTreeSet<String>>,
    scoped_vars: ScopedVarsSeen,
    use_path_stack: Vec<PathBuf>,
    depth: u32,
    /// Each name a body node reads that is neither a body node nor an input
    /// port, and whether an enclosing scope has a node of that name.
    outside_inputs: Vec<(String, bool)>,
}

/// A successful check and whether it established the absence of warnings.
/// Entries stay immutable so diagnostic trials can roll back by truncating.
pub(crate) struct PassedContractCheck {
    inputs: ContractCheck,
    silent: bool,
}

/// What a body's check reads of a port's seed row: its tail, which decides
/// what a name the row does not declare resolves to ([`Row::lookup`]: an
/// unknown column on a closed row, a pass-through on an open one), and its
/// columns in order ([`SeedColumn`]). The row's declaration span only words
/// diagnostics, and so does the call's name in a mark, so neither is in the
/// key.
#[derive(Debug, Clone, PartialEq)]
pub(super) struct SeedRow {
    tail: cxl::typecheck::RowTail,
    columns: Vec<SeedColumn>,
}

impl SeedRow {
    pub(super) fn of_row(row: &Row) -> Self {
        Self {
            tail: row.tail.clone(),
            columns: SeedColumn::of_row(row),
        }
    }
}

/// What a body's check reads of one column of a port's seed row: its
/// position (the column's place in the row), its name, its type and what
/// the port's declaration lets the body do with it.
#[derive(Debug, Clone, PartialEq)]
struct SeedColumn {
    field: QualifiedField,
    ty: Type,
    access: Option<SeedAccess>,
}

/// A seed column's mark, as a check reads it: the body's own column, or one
/// carried in through the port being seeded with the port's access.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeedAccess {
    Own,
    Carried(PortAccess),
}

impl SeedColumn {
    /// The columns of a seed row, in order.
    fn of_row(row: &Row) -> Vec<Self> {
        row.fields()
            .map(|(field, ty)| Self {
                field: field.clone(),
                ty: ty.clone(),
                access: row.mark_of(field).map(|mark| match mark {
                    ColumnMark::Own => SeedAccess::Own,
                    ColumnMark::Carried(column) => SeedAccess::Carried(column.access),
                }),
            })
            .collect()
    }
}

/// The parts of a body's [`cxl::resolve::ScopedVarsRegistry`] a check can
/// see differ between calls. The module exports and runtime modules are
/// the compile's own, the same in every body.
#[derive(Debug, Clone, PartialEq)]
struct ScopedVarsSeen {
    pipeline: IndexMap<String, cxl::resolve::ScopedVarType>,
    source: IndexMap<String, cxl::resolve::ScopedVarType>,
    record: IndexMap<String, cxl::resolve::ScopedVarType>,
    hidden_pipeline: IndexMap<String, cxl::resolve::ScopedVarType>,
    hidden_source: IndexMap<String, cxl::resolve::ScopedVarType>,
    hidden_record: IndexMap<String, cxl::resolve::ScopedVarType>,
    static_vars: IndexMap<String, cxl::resolve::ScopedVarType>,
    config: IndexMap<String, cxl::resolve::ScopedVarType>,
    config_fold: IndexMap<String, LiteralValue>,
}

impl ContractCheck {
    /// The check `bind` runs inside the body scope `bind_ctx` is in, or
    /// `None` when its body is this call's own.
    fn of(
        bind: &BodyBind<'_>,
        bind_ctx: &BindContext<'_>,
        body_declared_multiple_by_name: &HashMap<String, BTreeSet<String>>,
    ) -> Option<Self> {
        if !bind.shared_body {
            return None;
        }
        let names: HashSet<&str> = bind.nodes.iter().map(|n| n.value.name()).collect();
        let mut outside_inputs: Vec<(String, bool)> = bind
            .nodes
            .iter()
            .flat_map(|n| node_input_names(&n.value))
            .filter(|input| !names.contains(input) && !bind.port_seeds.contains_key(*input))
            .map(|input| {
                (
                    input.to_string(),
                    bind_ctx.enclosing_scope_names.contains(input),
                )
            })
            .collect();
        outside_inputs.sort();
        outside_inputs.dedup();
        let vars = &bind_ctx.scoped_vars;
        Some(Self {
            body_file: bind.body_file.to_path_buf(),
            seeds: bind
                .contract_seeds
                .iter()
                .map(|(port, row)| (port.clone(), SeedRow::of_row(row)))
                .collect(),
            declared_multiple: body_declared_multiple_by_name.clone(),
            scoped_vars: ScopedVarsSeen {
                pipeline: vars.pipeline.clone(),
                source: vars.source.clone(),
                record: vars.record.clone(),
                hidden_pipeline: vars.hidden_pipeline.clone(),
                hidden_source: vars.hidden_source.clone(),
                hidden_record: vars.hidden_record.clone(),
                static_vars: vars.static_vars.clone(),
                config: vars.config.clone(),
                config_fold: vars.config_fold.clone(),
            },
            use_path_stack: bind_ctx.use_path_stack.clone(),
            depth: bind_ctx.depth,
            outside_inputs,
        })
    }
}

/// Bind a composition body's nodes at one call site.
///
/// The body is bound against the types this call provides, and those rows,
/// programs and output types are what the call carries out: a column the
/// body does not write leaves with the type it arrived with, and a column it
/// writes has the type the body computes from what the caller passed, as
/// the same nodes written inline would.
///
/// The composition's contract is its ports' declared types. Where this call
/// provides a narrower type (a never-empty `T` into `{ nullable: T }`), the
/// body is first bound against the declared types as well, into scratch
/// artifacts that are then dropped ([`CompileArtifacts::scratch`]), and only
/// that check's diagnostics are kept: a body that does not cope with an empty value its port admits fails
/// at every call, whoever the caller is. Every CXL and planner rule is
/// monotone in nullability, so a body that passes the declared-type check
/// passes the provided-type bind too; a failure there is reported as an
/// internal error (E000) rather than dropped.
///
/// Successful checks with the same [`ContractCheck`] inputs are reused in
/// provided-type passes, which discard warnings. Visible passes reuse only
/// checks proven silent, so every call still reports its own diagnostics.
fn bind_body(
    bind: &BodyBind<'_>,
    diags: &mut Vec<Diagnostic>,
    bind_ctx: &mut BindContext<'_>,
    artifacts: &mut CompileArtifacts,
    body_schema_by_name: &mut HashMap<String, Row>,
    body_declared_multiple_by_name: &mut HashMap<String, BTreeSet<String>>,
) {
    let check = ContractCheck::of(bind, bind_ctx, body_declared_multiple_by_name);
    let record_passed = |bind_ctx: &mut BindContext<'_>,
                         check: Option<ContractCheck>,
                         diagnostics: &[Diagnostic]| {
        if let Some(check) = check
            && !diagnostics.iter().any(|d| d.severity == Severity::Error)
            && !bind_ctx
                .passed_contract_checks
                .iter()
                .any(|passed| passed.inputs == check)
        {
            // A discarded-warning pass may have skipped nested warnings;
            // an empty diagnostic vector there cannot prove silence.
            let silent = !bind_ctx.warnings_discarded && diagnostics.is_empty();
            bind_ctx.passed_contract_checks.push(PassedContractCheck {
                inputs: check,
                silent,
            });
        }
    };
    if bind.contract_seeds == bind.port_seeds || bind_ctx.in_provided_pass {
        let checked_from = diags.len();
        artifacts.body_binds += 1;
        bind_schema_inner(
            bind.nodes,
            bind.node_ids,
            diags,
            bind_ctx,
            artifacts,
            body_schema_by_name,
            body_declared_multiple_by_name,
        );
        stamp_body_source_file(&mut diags[checked_from..], bind.source_file);
        if !bind_ctx.in_provided_pass {
            record_passed(bind_ctx, check, &diags[checked_from..]);
        }
        return;
    }
    let passed_before = check.as_ref().is_some_and(|check| {
        bind_ctx
            .passed_contract_checks
            .iter()
            .any(|passed| passed.inputs == *check && (passed.silent || bind_ctx.warnings_discarded))
    });
    let contract_failed = !passed_before && {
        let mut scratch = artifacts.scratch();
        let mut contract_rows = body_schema_by_name.clone();
        for (port, seed) in bind.contract_seeds {
            contract_rows.insert(port.clone(), seed.clone());
        }
        let mut contract_multiple = body_declared_multiple_by_name.clone();
        let checked_from = diags.len();
        scratch.body_binds += 1;
        bind_schema_inner(
            bind.nodes,
            bind.node_ids,
            diags,
            bind_ctx,
            &mut scratch,
            &mut contract_rows,
            &mut contract_multiple,
        );
        stamp_body_source_file(&mut diags[checked_from..], bind.source_file);
        artifacts.body_binds += scratch.body_binds;
        record_passed(bind_ctx, check, &diags[checked_from..]);
        diags[checked_from..]
            .iter()
            .any(|d| d.severity == Severity::Error)
    };
    // Avoid re-binding the body (and recursing into nested calls) when its
    // declared-type contract check already failed: the diagnostics are already
    // recorded and `unchecked_instantiation_error` ignores `produced`.
    if contract_failed {
        return;
    }
    let mut produced: Vec<Diagnostic> = Vec::new();
    artifacts.body_binds += 1;
    let warnings_discarded = std::mem::replace(&mut bind_ctx.warnings_discarded, true);
    let in_provided_pass = std::mem::replace(&mut bind_ctx.in_provided_pass, true);
    bind_schema_inner(
        bind.nodes,
        bind.node_ids,
        &mut produced,
        bind_ctx,
        artifacts,
        body_schema_by_name,
        body_declared_multiple_by_name,
    );
    bind_ctx.in_provided_pass = in_provided_pass;
    bind_ctx.warnings_discarded = warnings_discarded;
    if let Some(internal) =
        unchecked_instantiation_error(bind.call, contract_failed, &produced, bind.span)
    {
        diags.push(internal);
    }
}

/// E000 when a composition body that passed the check against its ports'
/// declared types fails to bind against the narrower types a call provides.
/// That cannot happen while every typing rule is monotone in nullability;
/// if it does, the call must not compile on the strength of a check whose
/// result the compiled body no longer matches.
pub(super) fn unchecked_instantiation_error(
    call: &str,
    contract_failed: bool,
    produced: &[Diagnostic],
    span: Span,
) -> Option<Diagnostic> {
    if contract_failed {
        return None;
    }
    let errors: Vec<String> = produced
        .iter()
        .filter(|d| d.severity == Severity::Error)
        .map(|d| format!("{}: {}", d.code, d.message))
        .collect();
    if errors.is_empty() {
        return None;
    }
    Some(Diagnostic::error(
        "E000",
        format!(
            "internal error: composition {call:?} passed the check against its input ports' \
             declared types but failed to bind against the types this call provides: {}",
            errors.join("; ")
        ),
        LabeledSpan::primary(span, String::new()),
    ))
}

/// The row a composition body binds input port `port` against: the row the
/// call site feeds it, with the port's declaration applied.
///
/// Positions, engine columns and every other column are the caller's, so
/// each position a body node compiles addresses the records the body
/// receives. A column the port declares with a concrete type is seen with
/// that type (E102 has admitted the caller's type into it); under
/// [`PortTypes::Provided`] a `{ nullable: T }` column the caller provides as
/// `T` is seen as `T`. A column the port declares `any` keeps the type this
/// call provides. Every author column is marked as carried in through the
/// port, and one the port does not declare cannot be named by the body
/// ([`Row::lookup`] refuses it), which every name check in the body reports
/// as E169. The marks are the same under either [`PortTypes`].
fn seed_port_row(
    upstream: &Row,
    declared: &IndexMap<QualifiedField, Type>,
    origin: Arc<PortOrigin>,
    types: PortTypes,
) -> Row {
    // A declaration with a concrete type retypes the column; `any` and
    // `{ nullable: any }` keep the type this call provides.
    let typed_by_port = |ty: &Type| !matches!(ty.unwrap_nullable(), Type::Any);
    let columns: IndexMap<QualifiedField, Type> = upstream
        .fields()
        .map(|(field, ty)| match declared.get(field) {
            Some(Type::Nullable(inner)) if types == PortTypes::Provided && inner.as_ref() == ty => {
                (field.clone(), ty.clone())
            }
            Some(port_ty) if !field.name.starts_with('$') && typed_by_port(port_ty) => {
                (field.clone(), port_ty.clone())
            }
            _ => (field.clone(), ty.clone()),
        })
        .collect();
    let mut seed = Row::from_parts(columns, upstream.declared_span, upstream.tail.clone());
    seed.enter_body_scope();
    let fields: Vec<QualifiedField> = seed.field_names().cloned().collect();
    for field in fields {
        if field.name.starts_with('$') {
            // Engine columns stay nameable where authors may name them.
            seed.mark(field, ColumnMark::Own);
            continue;
        }
        let access = match declared.get(&field) {
            None => PortAccess::Undeclared,
            Some(ty) if typed_by_port(ty) => PortAccess::Declared,
            Some(_) => PortAccess::DeclaredAny,
        };
        seed.mark(
            field,
            ColumnMark::Carried(CarriedColumn::new(Arc::clone(&origin), access)),
        );
    }
    seed
}

/// The scope a composition call returns its output row into, for
/// [`carry_into_caller_scope`].
pub(super) struct CallerScope<'a> {
    /// The composition node's name at the call site.
    pub(super) call: &'a str,
    /// Whether the calling scope is itself a composition body. Decided by
    /// the bind depth, not by the rows feeding the call's ports: a call
    /// that binds no input port (a composition reading only its own
    /// Sources) still returns into a body when it sits in one.
    pub(super) in_body: bool,
    /// The call site's `inputs:` map: port name to upstream node.
    pub(super) call_inputs: &'a IndexMap<String, String>,
    /// The calling scope's bound rows.
    pub(super) parent_schema_by_name: &'a HashMap<String, Row>,
    pub(super) span: Span,
}

/// A composition call's output row as the scope that called it sees it.
///
/// Inside the body, a carried mark means the column is the caller's,
/// unchanged. Seen from the calling scope, such a column is whatever it was
/// in the row that fed the port: the mark that row gave it (from an enclosing
/// body's own port). A column the body wrote is the calling scope's own, as
/// any column a node there writes is. When the calling scope is the pipeline
/// itself, the row leaves the body scope and every column may be named.
///
/// Inside an enclosing body every column must leave with a mark: a carried
/// column takes the mark of the row that fed its port, which was seeded from
/// that row. A carried column whose port has no fed row, or whose fed row
/// does not mark it, or a column with no mark at all, is a state no bind
/// produces; it is reported as an internal error (E000) naming the call, the
/// port and the column, and the column is left unmarked, so not nameable.
pub(super) fn carry_into_caller_scope(
    row: Row,
    scope: &CallerScope<'_>,
    diags: &mut Vec<Diagnostic>,
) -> Row {
    let &CallerScope {
        call,
        in_body,
        call_inputs,
        parent_schema_by_name,
        span,
    } = scope;
    let fed = |port: &str| {
        call_inputs
            .get(port)
            .and_then(|upstream| parent_schema_by_name.get(upstream))
    };
    let mut out = row.clone();
    out.leave_body_scope();
    if !in_body {
        return out;
    }
    out.enter_body_scope();
    for field in row.field_names() {
        let mark = match row.mark_of(field) {
            Some(ColumnMark::Carried(column)) => {
                let mut combined: Option<ColumnMark> = None;
                let mut failure: Option<String> = None;
                for origin in column.origins() {
                    let resolved = match fed(&origin.port) {
                        Some(fed) => fed.mark_of(field).cloned().ok_or_else(|| {
                            format!(
                                "the row that fed input port `{}` does not mark column `{}`",
                                origin.port, field.name
                            )
                        }),
                        None => Err(format!(
                            "column `{}` came in through input port `{}`, which no row fed",
                            field.name, origin.port
                        )),
                    };
                    match resolved {
                        Err(reason) => {
                            failure = Some(reason);
                            break;
                        }
                        Ok(next_mark) => {
                            combined = Some(match (combined, next_mark) {
                                (None, m) => m,
                                (Some(ColumnMark::Own), m) => m,
                                (Some(m), ColumnMark::Own) => m,
                                (Some(ColumnMark::Carried(mut cur)), ColumnMark::Carried(inc)) => {
                                    if inc.access == PortAccess::Undeclared
                                        && cur.access != PortAccess::Undeclared
                                    {
                                        let mut next = inc;
                                        for o in cur.origins() {
                                            next.push_origin(Arc::clone(o));
                                        }
                                        ColumnMark::Carried(next)
                                    } else {
                                        for o in inc.origins() {
                                            cur.push_origin(Arc::clone(o));
                                        }
                                        ColumnMark::Carried(cur)
                                    }
                                }
                            });
                        }
                    }
                }
                match failure {
                    Some(reason) => Err(reason),
                    None => combined.ok_or_else(|| {
                        format!("column `{}` has no contributing port origin", field.name)
                    }),
                }
            }
            Some(ColumnMark::Own) => Ok(ColumnMark::Own),
            None => Err(format!(
                "column `{}` left the body without a mark",
                field.name
            )),
        };
        match mark {
            Ok(mark) => out.mark(field.clone(), mark),
            Err(reason) => diags.push(Diagnostic::error(
                "E000",
                format!(
                    "internal error: composition {call:?} returned a row to the composition \
                     that called it, but {reason}"
                ),
                LabeledSpan::primary(span, String::new()),
            )),
        }
    }
    out
}

/// Workspace-relative author path of the composition body currently being bound.
pub(super) fn current_body_file(bind_ctx: &BindContext<'_>) -> Option<String> {
    bind_ctx.use_path_stack.last().map(|p| author_path(p))
}

/// Stamp `source_file` onto any newly emitted body diagnostic that an inner
/// scope has not already attributed to a more specific file.
fn stamp_body_source_file(diags: &mut [Diagnostic], source_file: &Path) {
    for diag in diags {
        diag.set_source_file_if_unset(source_file);
    }
}

/// E169 for `column` when `row` carries it through a composition port that
/// does not declare it; `None` for any other name.
///
/// Every name a body node uses outside CXL (a `group_by`, a `partition_by`,
/// a Sink `mapping:` source, ...) goes through this before its own presence
/// check, so the author reads which port to edit rather than "not present".
pub(super) fn refuse_undeclared(
    row: &Row,
    node: &str,
    column: &str,
    span: Span,
    current_body_file: Option<&str>,
) -> Option<Diagnostic> {
    let (_, carried) = row.undeclared_carried(column)?;
    Some(undeclared_column_diagnostic(
        node,
        column,
        carried,
        span,
        current_body_file,
    ))
}

/// [`refuse_undeclared`] for each of `names`, once per column. Returns
/// whether any was refused.
pub(super) fn refuse_undeclared_names<'a>(
    row: &Row,
    node: &str,
    names: impl IntoIterator<Item = &'a str>,
    span: Span,
    current_body_file: Option<&str>,
    diags: &mut Vec<Diagnostic>,
) -> bool {
    let mut refused: Vec<&str> = Vec::new();
    for column in names {
        if refused.contains(&column) {
            continue;
        }
        if let Some(d) = refuse_undeclared(row, node, column, span, current_body_file) {
            refused.push(column);
            diags.push(d);
        }
    }
    !refused.is_empty()
}

/// E169: a composition body names a caller column its input port does not
/// declare.
///
/// The help says to declare the column on the port; the declaration to
/// paste, with the type the caller's column has at the call, is shown once
/// the call compiles with it ([`offer_port_declarations`]).
pub(super) fn undeclared_column_diagnostic(
    node: &str,
    column: &str,
    carried: &CarriedColumn,
    span: Span,
    current_body_file: Option<&str>,
) -> Diagnostic {
    let PortOrigin {
        call,
        port,
        body_file,
        schema_line,
    } = carried.port.as_ref();
    let mut diag = Diagnostic::error(
        "E169",
        format!(
            "composition {call:?} uses column `{column}` in node {node:?}, but its input \
             port `{port}` does not declare `{column}`. A composition may use only the \
             columns its input ports declare; every other column passes through the call \
             unchanged."
        ),
        LabeledSpan::primary(span, format!("uses `{column}`")),
    )
    .with_help(e169_help(column, port, body_file));
    if let Some(line) = *schema_line
        && line > 0
        && current_body_file.is_some_and(|current| current == body_file.as_ref())
    {
        diag = diag.with_secondary(LabeledSpan::new(
            Span::line_only(line),
            Some(format!("input port `{port}` schema declared here")),
        ));
    }
    diag
}

/// The help E169 gives for `column` of input port `port` of the
/// composition in `file`. [`offer_port_declarations`] matches the E169 by
/// it, and shows the declaration to paste once the call compiles with it.
fn e169_help(column: &str, port: &str, file: &str) -> String {
    format!(
        "declare `{column}` on input port `{port}` in `{file}`, so every call of the \
         composition has to provide it"
    )
}

/// What E169 says before the `schema:` line it prints for `column`, once
/// the call compiles with it: where the line goes.
fn e169_lead(column: &str, port: &str, file: &str) -> String {
    format!(
        "declare `{column}` under input port `{port}`'s `schema:` in `{file}`, so every call \
         of the composition has to provide it"
    )
}

/// The opening of an E169 for `column`, used by `call`.
fn e169_opening(call: &str, column: &str) -> String {
    format!("composition {call:?} uses column `{column}` in node ")
}

/// The help W101 gives for `column` of input port `port` of the
/// composition in `file`; see [`e169_help`].
fn w101_help(column: &str, port: &str, file: &str) -> String {
    format!(
        "declare `{column}` on input port `{port}` in `{file}` so replacing the caller's value \
         is part of the port's contract"
    )
}

/// What W101 says before the `schema:` line it prints for `column`; see
/// [`e169_lead`].
fn w101_lead(column: &str, port: &str, file: &str) -> String {
    format!(
        "declare `{column}` under input port `{port}`'s `schema:` in `{file}` so replacing the \
         caller's value is part of the port's contract"
    )
}

/// The opening of a W101 for `column`, written by `call`.
fn w101_opening(call: &str, column: &str) -> String {
    format!("composition {call:?} writes column `{column}` to output port ")
}

/// The names a CXL program bound against `row` may resolve as columns:
/// every column except one a composition port carries undeclared.
pub(super) fn nameable_columns(row: &Row) -> Vec<&str> {
    row.field_names()
        .filter(|field| row.is_nameable(field))
        .map(|field| field.name.as_ref())
        .collect()
}

/// Where a program [`resolve_against_row`] resolves sits: its node, the
/// context its resolver failures are reported under, and the node's span.
#[derive(Clone, Copy)]
pub(super) struct ResolveSite<'a> {
    pub(super) node: &'a str,
    pub(super) context: &'a str,
    pub(super) span: Span,
    /// Workspace-relative author path of the composition body being bound,
    /// used to guard E169 secondary spans against cross-file mismatches.
    pub(super) body_file: Option<&'a str>,
}

/// Resolve `program`'s names against `row`, as [`cxl::resolve`] does, with
/// the columns a composition port carries undeclared left out of the names
/// it may resolve.
///
/// A field reference that fails only because it names such a column is
/// E169, one per column; every other failure is the resolver's own, worded
/// by [`resolve_failure_diagnostic`] under `context`. Leaving those columns
/// out is also what keeps them out of a "did you mean" suggestion.
pub(super) fn resolve_against_row(
    site: ResolveSite<'_>,
    program: cxl::ast::Program,
    node_count: u32,
    row: &Row,
    module_exports: &HashMap<String, cxl::resolve::ModuleExports>,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
) -> Result<cxl::resolve::ResolvedProgram, Vec<Diagnostic>> {
    let ResolveSite {
        node,
        context,
        span,
        body_file,
    } = site;
    struct FieldRefs(Vec<(cxl::lexer::Span, Box<str>)>);
    impl cxl::analyzer::visitor::Visitor for FieldRefs {
        fn visit_expr(&mut self, expr: &Expr) {
            if let Expr::FieldRef { name, span, .. } = expr {
                self.0.push((*span, name.clone()));
            }
            cxl::analyzer::visitor::walk_expr(self, expr);
        }
    }
    // Field references are collected only where a refusal can need them:
    // in a composition body, whose rows mark the columns the body may use.
    let mut refs = FieldRefs(Vec::new());
    if row.in_body_scope() {
        for statement in &program.statements {
            cxl::analyzer::visitor::Visitor::visit_statement(&mut refs, statement);
        }
    }
    let names = nameable_columns(row);
    cxl::resolve::resolve_program_with_modules_and_vars(
        program,
        &names,
        node_count,
        module_exports,
        scoped_vars,
    )
    .map_err(|failures| {
        let mut out: Vec<Diagnostic> = Vec::new();
        let mut refused: Vec<&str> = Vec::new();
        let mut other = Vec::new();
        for failure in failures {
            let undeclared = refs
                .0
                .iter()
                .find(|(at, name)| *at == failure.span && row.undeclared_carried(name).is_some())
                .map(|(_, name)| name);
            match undeclared {
                Some(name) => {
                    if !refused.contains(&name.as_ref()) {
                        refused.push(name);
                        out.extend(refuse_undeclared(row, node, name, span, body_file));
                    }
                }
                None => other.push(failure),
            }
        }
        if !other.is_empty() {
            out.push(resolve_failure_diagnostic(context, other, span));
        }
        out
    })
}

/// The column names a resolved program reads, gathered in one walk for the
/// checks a composition body adds: the names the resolver does not check
/// (`distinct by` fields, positional window fields, qualified references),
/// and each field reference with its span.
#[derive(Default)]
pub(super) struct BodyReads {
    /// `(qualifier, name)` for a name outside the resolver's reach; the
    /// qualifier is set for a qualified reference.
    unresolved: Vec<(Option<String>, Box<str>)>,
    /// Each column the program reads, bare (`v`) or qualified (`a.v`).
    fields: Vec<FieldRead>,
}

/// One read of a column in a program: where it is, and the column it names.
pub(super) struct FieldRead {
    pub(super) at: cxl::lexer::Span,
    /// The input a qualified reference (`a.v`) names; `None` for a bare one.
    pub(super) qualifier: Option<Box<str>>,
    pub(super) name: Box<str>,
}

impl FieldRead {
    /// Whether this read names `field` of `row`, the row the program was
    /// checked against. A qualified read (`a.v`) names the column of that
    /// input and no other. A bare read (`v`) names the one column of that
    /// name the body may name, which is the column the type checker reads
    /// it as; a bare name that matches several, or none, names no column.
    pub(super) fn reads(&self, field: &QualifiedField, row: &Row) -> bool {
        if self.name.as_ref() != field.name.as_ref() {
            return false;
        }
        match &self.qualifier {
            Some(read) => field.qualifier.as_deref() == Some(read.as_ref()),
            None => {
                let mut nameable = row
                    .field_names()
                    .filter(|candidate| candidate.name == field.name && row.is_nameable(candidate));
                nameable.next() == Some(field) && nameable.next().is_none()
            }
        }
    }

    /// The reference as the author wrote it: `a.v` or `v`.
    fn written(&self) -> String {
        match &self.qualifier {
            Some(qualifier) => format!("{qualifier}.{}", self.name),
            None => self.name.to_string(),
        }
    }
}

impl BodyReads {
    pub(super) fn collect(resolved: &cxl::resolve::ResolvedProgram) -> Self {
        struct Walk<'a> {
            bindings: &'a [Option<cxl::resolve::ResolvedBinding>],
            reads: BodyReads,
        }
        impl cxl::analyzer::visitor::Visitor for Walk<'_> {
            fn visit_statement(&mut self, statement: &Statement) {
                if let Statement::Distinct {
                    field: Some(field), ..
                } = statement
                {
                    self.reads.unresolved.push((None, field.clone()));
                }
                cxl::analyzer::visitor::walk_statement(self, statement);
            }
            fn visit_expr(&mut self, expr: &Expr) {
                let binding = |node_id: &cxl::ast::NodeId| {
                    self.bindings
                        .get(node_id.0 as usize)
                        .and_then(|binding| binding.as_ref())
                };
                match expr {
                    Expr::FieldRef {
                        node_id,
                        name,
                        span,
                    } if matches!(
                        binding(node_id),
                        Some(cxl::resolve::ResolvedBinding::Field(_))
                    ) =>
                    {
                        self.reads.fields.push(FieldRead {
                            at: *span,
                            qualifier: None,
                            name: name.clone(),
                        });
                    }
                    // A qualified reference reads its last part; outside a
                    // Combine the qualifier names no input.
                    Expr::QualifiedFieldRef {
                        node_id,
                        parts,
                        span,
                    } if !matches!(
                        binding(node_id),
                        Some(cxl::resolve::ResolvedBinding::ModuleConstant(..))
                    ) =>
                    {
                        if let Some((name, qualifier)) = parts.split_last() {
                            let qualifier = qualifier
                                .iter()
                                .map(|part| part.as_ref())
                                .collect::<Vec<&str>>()
                                .join(".");
                            self.reads.fields.push(FieldRead {
                                at: *span,
                                qualifier: Some(qualifier.clone().into()),
                                name: name.clone(),
                            });
                            self.reads.unresolved.push((Some(qualifier), name.clone()));
                        }
                    }
                    Expr::MethodCall {
                        receiver,
                        method,
                        args,
                        ..
                    } if args.is_empty()
                        && matches!(
                            receiver.as_ref(),
                            Expr::WindowCall { function, .. }
                                if matches!(function.as_ref(), "first" | "last" | "lag" | "lead")
                        ) =>
                    {
                        self.reads.unresolved.push((None, method.clone()));
                    }
                    _ => {}
                }
                cxl::analyzer::visitor::walk_expr(self, expr);
            }
        }
        let mut walk = Walk {
            bindings: &resolved.bindings,
            reads: BodyReads::default(),
        };
        for statement in &resolved.program.statements {
            cxl::analyzer::visitor::Visitor::visit_statement(&mut walk, statement);
        }
        walk.reads
    }

    /// E169 for each name outside the resolver's reach that `row` carries
    /// undeclared. A qualified reference is checked against the input its
    /// qualifier names when the row has one, and by its bare name otherwise,
    /// which is the column the runtime reads.
    pub(super) fn refused(
        &self,
        row: &Row,
        node: &str,
        span: Span,
        current_body_file: Option<&str>,
    ) -> Vec<Diagnostic> {
        let mut seen: Vec<(Option<&str>, &str)> = Vec::new();
        let mut out = Vec::new();
        for (qualifier, name) in &self.unresolved {
            let qualified_input = qualifier.as_deref().filter(|qualifier| {
                row.field_names()
                    .any(|field| field.qualifier.as_deref() == Some(*qualifier))
            });
            let key = (qualified_input, name.as_ref());
            if seen.contains(&key) {
                continue;
            }
            let refused = match qualified_input {
                Some(qualifier) => {
                    row.undeclared_carried_qualified(qualifier, name)
                        .map(|(_, carried)| {
                            undeclared_column_diagnostic(
                                node,
                                name,
                                carried,
                                span,
                                current_body_file,
                            )
                        })
                }
                None => refuse_undeclared(row, node, name, span, current_body_file),
            };
            if let Some(diag) = refused {
                seen.push(key);
                out.push(diag);
            }
        }
        out
    }

    /// The columns of `empty_by_port` a type error spanning one of `within`
    /// reads, or every one the program reads when no error span holds one.
    pub(super) fn possibly_empty_in<'e>(
        &self,
        row: &Row,
        empty_by_port: &'e [MayBeEmpty],
        within: &[cxl::lexer::Span],
    ) -> Vec<&'e MayBeEmpty> {
        let read = |inside: &dyn Fn(cxl::lexer::Span) -> bool| {
            empty_by_port
                .iter()
                .filter(|empty| {
                    self.fields
                        .iter()
                        .any(|read| inside(read.at) && read.reads(&empty.field, row))
                })
                .collect::<Vec<_>>()
        };
        let in_errors = read(&|at| {
            within
                .iter()
                .any(|span| span.start <= at.start && at.end <= span.end)
        });
        if in_errors.is_empty() {
            read(&|_| true)
        } else {
            in_errors
        }
    }

    /// The author's line that reads `field` inside one of the failing
    /// expressions (`line.within`), or the first line reading it when none
    /// does, with every read of `field` on it written `(v ?? stand_in)`
    /// (`(a.v ?? stand_in)` for a qualified read). See
    /// [`BodyReads::line_rewriting`].
    pub(super) fn line_with_stand_in(
        &self,
        line: &AuthoredLine<'_>,
        field: &QualifiedField,
        stand_in: &str,
    ) -> Option<Rewrite> {
        self.line_rewriting(line, field, &|written| format!("({written} ?? {stand_in})"))
    }

    /// The author's line that reads `field` inside one of the failing
    /// expressions (`line.within`), or the first line reading it when none
    /// does, with every read of `field` on it, written `written`, replaced
    /// by `rewrite(written)`: the line to show (for an expression the author
    /// wrote under a YAML key, the rewritten entry, `key: '<expression>'`),
    /// and the program's text with the line rewritten, to check the line
    /// compiles. `None` when the program is the planner's own, the
    /// expression spans several lines, or the reads' spans do not address
    /// the text.
    pub(super) fn line_rewriting(
        &self,
        line: &AuthoredLine<'_>,
        field: &QualifiedField,
        rewrite: &dyn Fn(&str) -> String,
    ) -> Option<Rewrite> {
        let reads_of_name = || {
            self.fields
                .iter()
                .filter(|read| read.reads(field, line.row))
                .map(|read| (read.at.start as usize, read.at.end as usize, read.written()))
        };
        let anchor = reads_of_name()
            .filter(|(start, end, _)| {
                line.within
                    .iter()
                    .any(|span| span.start as usize <= *start && *end <= span.end as usize)
            })
            .map(|(start, ..)| start)
            .min()
            .or_else(|| reads_of_name().map(|(start, ..)| start).min())?;
        // The bounds, within the program's text, of what to rewrite: the
        // line holding the anchor, or the authored expression.
        let source = line.source;
        let (start, end) = match line.authored {
            Authored::Program => {
                let start = source.get(..anchor)?.rfind('\n').map_or(0, |at| at + 1);
                let end = source
                    .get(anchor..)?
                    .find('\n')
                    .map_or(source.len(), |at| anchor + at);
                (start, end)
            }
            Authored::Expression { text, at, .. } => {
                if text.contains('\n') || source.get(at..at + text.len())? != text {
                    return None;
                }
                (at, at + text.len())
            }
            Authored::Synthesized => return None,
        };
        let mut reads: Vec<(usize, usize, String)> = reads_of_name()
            .filter(|(read_start, read_end, _)| start <= *read_start && *read_end <= end)
            .collect();
        reads.sort_unstable();
        reads.dedup();
        let mut rewritten = String::new();
        let mut from = start;
        for (read_start, read_end, written) in reads {
            if source.get(read_start..read_end)? != written {
                return None;
            }
            rewritten.push_str(source.get(from..read_start)?);
            rewritten.push_str(&rewrite(&written));
            from = read_end;
        }
        rewritten.push_str(source.get(from..end)?);
        let program = format!("{}{rewritten}{}", source.get(..start)?, source.get(end..)?);
        let rewritten = rewritten.trim();
        let shown = match line.authored {
            Authored::Expression { key, .. } => yaml_entry(key, rewritten)?,
            _ => rewritten.to_string(),
        };
        Some(Rewrite { shown, program })
    }

    /// The `any`-declared column the field reference inside `within` reads,
    /// if one does: the column a type error spanning `within` is about.
    pub(super) fn caller_typed_in<'r>(
        &self,
        row: &'r Row,
        within: cxl::lexer::Span,
    ) -> Option<(&'r QualifiedField, &'r Type, &'r CarriedColumn)> {
        self.fields
            .iter()
            .filter(|read| within.start <= read.at.start && read.at.end <= within.end)
            .find_map(|read| {
                row.carried_columns().find(|(field, _, column)| {
                    column.access == PortAccess::DeclaredAny && read.reads(field, row)
                })
            })
    }
}

/// How a port schema spells `ty`: the spelling a `- { name: ..., type: ... }`
/// line takes, so a declaration built from it is admitted by E102 when the
/// caller provides `ty`. A type a port column cannot declare directly (an
/// array, a map, or a type the caller's row leaves open) is written `any`,
/// which admits whatever the caller provides.
pub(super) fn port_column_type(ty: &Type) -> String {
    match ty {
        Type::Nullable(inner) => match inner.as_ref() {
            Type::Null | Type::Array | Type::Map | Type::Numeric | Type::Any => "any".to_string(),
            inner => format!("{{ nullable: {} }}", port_column_type(inner)),
        },
        Type::Bool => "bool".to_string(),
        Type::Int => "int".to_string(),
        Type::Float => "float".to_string(),
        Type::Decimal => "decimal".to_string(),
        Type::String => "string".to_string(),
        Type::Date => "date".to_string(),
        Type::DateTime => "date_time".to_string(),
        Type::Null | Type::Array | Type::Map | Type::Numeric | Type::Any => "any".to_string(),
    }
}

// ─── Use-path resolution ────────────────────────────────────────────

/// Spell a composition file path the way pipeline YAML spells `use:`,
/// for a diagnostic message or help text: components joined by `/` on
/// every operating system, so a fix printed on Windows reads the same
/// as on Linux and can be pasted back into YAML as written. A `\` inside
/// a component is read as a separator too: a path built from a Windows
/// spelling prints the same on every OS.
pub(crate) fn author_path(path: &Path) -> String {
    use std::path::Component;
    let mut out = String::new();
    for component in path.components() {
        match component {
            Component::Prefix(prefix) => out.push_str(&prefix.as_os_str().to_string_lossy()),
            Component::RootDir => out.push('/'),
            other => {
                if !out.is_empty() && !out.ends_with('/') {
                    out.push('/');
                }
                out.push_str(&other.as_os_str().to_string_lossy().replace('\\', "/"));
            }
        }
    }
    out
}
