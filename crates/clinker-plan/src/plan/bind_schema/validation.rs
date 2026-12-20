//! Schema-binding validation passes (init-phase isolation, read-after-write,
//! DLQ per-source, output path collisions, log event shapes, output mapping columns)
//! and scoped-variable helpers for composition bodies.

use super::CompileArtifacts;
use crate::config::compile_context::ConfigOverrides;
use crate::config::composition::{CompositionSignature, ParamType};
use crate::config::pipeline_node::PipelineNode;
use crate::plan::PlanNodeId;
use crate::yaml::Spanned;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan};
use cxl::ast::{Expr, LiteralValue, Statement};
use cxl::typecheck::{Row, TypedProgram};
use indexmap::IndexMap;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

/// Owned-key view of [`CompileArtifacts::top_level_name_ids`] for the
/// consumers that key by `String` — the read-after-write / post-merge /
/// init validators and `bind_schema_inner`, all of which look up by an
/// owned node name. The correlation itself lives once on the artifacts
/// method; this only re-keys the borrowed names into owned `String`s.
pub(super) fn top_level_name_ids(
    nodes: &[Spanned<PipelineNode>],
    artifacts: &CompileArtifacts,
) -> HashMap<String, PlanNodeId> {
    artifacts
        .top_level_name_ids(nodes)
        .into_iter()
        .map(|(name, id)| (name.to_string(), id))
        .collect()
}

/// Compile-time check: a `phase: init` Transform may not read
/// scoped variables that are written ONLY by `phase: runtime`
/// Transforms. The init sub-DAG runs to completion before any
/// runtime node executes, so the read would silently observe the
/// declaration default — the "invisible default" hazard.
///
/// Reads of vars written by other init-phase Transforms are fine
/// (init runs as one unit). Reads of vars with no writer are fine
/// (declaration default is the intended value). Only the
/// init-reads-runtime-only case is flagged.
///
/// Reuses `iter_writers` for the writer-map shape and
/// `validate_read_after_write`'s AST walker (`collect_scope_reads_*`).
/// Iterate every (scope, var) writer in the pipeline. Each writer is
/// a Transform with one or more `config.declares:` entries; one
/// `WriterInfo` is emitted per (Transform, declare-entry) pair.
struct WriterInfo<'a> {
    scope: crate::config::VarScope,
    var: &'a str,
    node_name: &'a str,
    phase: crate::config::Phase,
}

fn iter_writers<'a>(nodes: &'a [Spanned<PipelineNode>]) -> Vec<WriterInfo<'a>> {
    let mut out = Vec::new();
    for spanned in nodes {
        if let PipelineNode::Transform { header, config } = &spanned.value {
            for entry in &config.declares {
                out.push(WriterInfo {
                    scope: entry.scope,
                    var: &entry.name,
                    node_name: &header.name,
                    phase: config.phase,
                });
            }
        }
    }
    out
}

pub(super) fn validate_init_phase_isolation(
    nodes: &[Spanned<PipelineNode>],
    top_level_ids: &HashMap<String, PlanNodeId>,
    artifacts: &CompileArtifacts,
    diags: &mut Vec<Diagnostic>,
) {
    use crate::config::{Phase as ConfPhase, VarScope};

    // Build (scope, var) → (writer-name, writer-phase) map from every
    // declared writer.
    let mut writers: std::collections::HashMap<(VarScope, String), (String, ConfPhase)> =
        std::collections::HashMap::new();
    for w in iter_writers(nodes) {
        writers
            .entry((w.scope, w.var.to_string()))
            .or_insert_with(|| (w.node_name.to_string(), w.phase));
    }
    if writers.is_empty() {
        return;
    }

    // Collect (reader_name, read_span, typed_keys) for every init-phase
    // writer. Each Transform contributes one entry whose typed_keys
    // is its bare node name (one CXL block per node).
    type ReaderEntry<'a> = (&'a str, Span, Vec<String>);
    let mut readers: Vec<ReaderEntry<'_>> = Vec::new();
    for spanned in nodes {
        match &spanned.value {
            PipelineNode::Transform { header, config } if config.phase == ConfPhase::Init => {
                readers.push((
                    header.name.as_str(),
                    span_for_node(spanned),
                    vec![header.name.clone()],
                ));
            }
            _ => {}
        }
    }

    for (reader_name, read_span, typed_keys) in readers {
        for typed_key in &typed_keys {
            let Some(typed) = top_level_ids
                .get(typed_key)
                .and_then(|id| artifacts.typed_get(*id))
            else {
                continue;
            };
            let mut reads: Vec<(VarScope, String)> = Vec::new();
            for stmt in &typed.program.statements {
                collect_scope_reads_in_statement(stmt, &mut reads);
            }
            for (scope, var) in reads {
                let Some((writer_name, writer_phase)) = writers.get(&(scope, var.clone())).cloned()
                else {
                    continue;
                };
                if writer_phase == ConfPhase::Init {
                    continue;
                }
                if writer_name == reader_name {
                    continue;
                }
                let scope_str = match scope {
                    VarScope::Pipeline => "$pipeline",
                    VarScope::Source => "$source",
                    VarScope::Record => "$record",
                };
                let writer_span = nodes
                    .iter()
                    .find(|n| n.value.name() == writer_name.as_str())
                    .map(span_for_node)
                    .unwrap_or(Span::SYNTHETIC);
                diags.push(
                    Diagnostic::error(
                        "E175",
                        format!(
                            "init-phase node {reader_name:?} reads {scope_str}.{var} \
                             which is only written by runtime-phase node \
                             {writer_name:?} — init runs to completion before runtime, so \
                             the read would silently observe the declaration default. \
                             Move the writer to `phase: init` or remove the read."
                        ),
                        LabeledSpan::primary(read_span, "init-phase reader".to_string()),
                    )
                    .with_secondary(LabeledSpan::new(
                        writer_span,
                        Some("runtime-phase writer".to_string()),
                    )),
                );
            }
        }
    }
}

/// Compile-time check: nodes downstream of `Merge` / `Combine` must
/// not read user-declared `$source.<key>` (custom keys); the
/// per-source-file Arc keying that backs source-scope state means
/// each record reads its OWN origin source's value, but in cross-
/// source comparison contexts the user might intend "give me Source
/// A's batch_id and Source B's batch_id" — which is ambiguous in the
/// current syntax. Avoids Talend's `globalMap`-collapse-after-merge
/// surprise (each record sees its own source value, but the
/// cross-source intent is silently lost).
///
/// Builtin `$source.*` members (`file`, `row`, `path`, `count`,
/// `batch`, `ingestion_timestamp`) remain valid post-merge — those
/// are per-record provenance and the per-record-source semantic is
/// the desired one.
///
/// Emits E172 with primary span on the offending CXL reference and a
/// secondary span on the closest Merge/Combine ancestor.
pub(super) fn validate_post_merge_source_reads(
    nodes: &[Spanned<PipelineNode>],
    top_level_ids: &HashMap<String, PlanNodeId>,
    artifacts: &CompileArtifacts,
    diags: &mut Vec<Diagnostic>,
) {
    // Compute per-node "closest merge/combine ancestor" map. A node is
    // post-merge iff this entry is `Some(_)`. The same declaration-
    // order walk used by `validate_read_after_write` works here
    // because Stage-3 already proved topological soundness.
    let mut post_merge: std::collections::HashMap<String, Option<(String, Span)>> =
        std::collections::HashMap::new();
    for spanned in nodes {
        let name = spanned.value.name().to_string();
        let span = span_for_node(spanned);
        let direct_inputs: Vec<String> = spanned
            .value
            .direct_input_names()
            .into_iter()
            .map(String::from)
            .collect();
        // A Merge or Combine node IS the merge ancestor for everything
        // downstream — including itself in the lookup so its own
        // direct descendants pick it up.
        let self_is_merge = matches!(
            &spanned.value,
            PipelineNode::Merge { .. } | PipelineNode::Combine { .. }
        );
        let inherited = direct_inputs
            .iter()
            .find_map(|inp| post_merge.get(inp).cloned().unwrap_or(None));
        let entry = if self_is_merge {
            Some((name.clone(), span))
        } else {
            inherited
        };
        post_merge.insert(name, entry);
    }

    // Walk every CXL-bearing node's typed program(s); for each
    // `$source.<custom>` read in a post-merge node, emit E172.
    for spanned in nodes {
        let reader_name = spanned.value.name().to_string();
        let Some(Some((merge_name, merge_span))) = post_merge.get(&reader_name).cloned() else {
            continue;
        };
        let reader_id = top_level_ids.get(&reader_name).copied();
        let mut typed_keys: Vec<PlanNodeId> = Vec::new();
        if spanned.value.reads_scope_vars_in_cxl()
            && let Some(id) = reader_id
            && artifacts.typed_contains(id)
        {
            typed_keys.push(id);
        }
        let span = span_for_node(spanned);
        for key in typed_keys {
            let Some(typed) = artifacts.typed_get(key) else {
                continue;
            };
            let mut reads: Vec<(crate::config::VarScope, String)> = Vec::new();
            for stmt in &typed.program.statements {
                collect_scope_reads_in_statement(stmt, &mut reads);
            }
            for (scope, var) in reads {
                if scope != crate::config::VarScope::Source {
                    continue;
                }
                if is_builtin_source_member(&var) {
                    continue;
                }
                diags.push(
                    Diagnostic::error(
                        "E172",
                        format!(
                            "node {reader_name:?} reads user-declared $source.{var} downstream \
                             of Merge/Combine node {merge_name:?}: post-merge cross-source \
                             access is ambiguous (each record carries its own source's value, \
                             but cross-source comparison requires explicit per-input \
                             qualification). Project the value into a record field before \
                             merging, or write a per-input value via a Transform with \
                             `declares:` placed upstream of the merge."
                        ),
                        LabeledSpan::primary(span, "post-merge reader".to_string()),
                    )
                    .with_secondary(LabeledSpan::new(
                        merge_span,
                        Some("merge / combine ancestor".to_string()),
                    )),
                );
            }
        }
    }
}

fn is_builtin_source_member(field: &str) -> bool {
    matches!(
        field,
        "file" | "row" | "path" | "count" | "batch" | "ingestion_timestamp" | "name"
    )
}

/// Compile-time check: every `$pipeline.<key>` / `$source.<key>` /
/// `$record.<key>` read whose `(scope, key)` pair is written by some
/// `state` node must originate at a node whose DAG ancestor set
/// includes that writer. A reader on a sibling branch (no path from
/// writer to reader) would observe the variable's default value, not
/// the written value — exactly the "hidden DAG edge" anti-pattern
/// Airflow Variables and Talend `globalMap` are infamous for.
///
/// Self-reads (a Transform referencing the same variable it writes)
/// are allowed: the read evaluates BEFORE the write within a single
/// record's processing, observing the previous value.
///
/// Reads of `(scope, key)` pairs declared in `vars:` but never written
/// by any Transform are NOT flagged here — those are valid reads of
/// the declaration default. Reads that aren't declared at all are
/// already rejected by the resolver in Phase B / C-1.
///
/// Emits E171 with primary span on the offending CXL reference and a
/// secondary span on the writer Transform.
pub(super) fn validate_read_after_write(
    nodes: &[Spanned<PipelineNode>],
    top_level_ids: &HashMap<String, PlanNodeId>,
    artifacts: &CompileArtifacts,
    diags: &mut Vec<Diagnostic>,
) {
    use crate::config::{Phase as ConfPhase, VarScope};

    // Build (scope, var) → (writer-node-name, writer-phase) map. Phase
    // is needed because init-phase writers' values are visible to ALL
    // runtime readers regardless of DAG topology — init runs to
    // completion before runtime starts, so
    // descendant ancestry is irrelevant for those reads.
    let mut writers: std::collections::HashMap<(VarScope, String), (String, ConfPhase)> =
        std::collections::HashMap::new();
    for w in iter_writers(nodes) {
        writers
            .entry((w.scope, w.var.to_string()))
            .or_insert_with(|| (w.node_name.to_string(), w.phase));
    }
    if writers.is_empty() {
        return;
    }

    // Build transitive ancestor map keyed by node name. Iterates
    // `nodes` in declaration order, which is topologically sound per
    // Stage-3 validation, so each node's ancestor set can be assembled
    // from already-processed predecessors.
    let mut ancestors: std::collections::HashMap<String, std::collections::HashSet<String>> =
        std::collections::HashMap::new();
    for spanned in nodes {
        let name = spanned.value.name().to_string();
        let mut anc: std::collections::HashSet<String> = std::collections::HashSet::new();
        let direct: Vec<String> = spanned
            .value
            .direct_input_names()
            .into_iter()
            .map(String::from)
            .collect();
        for parent in direct {
            anc.insert(parent.clone());
            if let Some(parent_anc) = ancestors.get(&parent) {
                anc.extend(parent_anc.iter().cloned());
            }
        }
        ancestors.insert(name, anc);
    }

    // Walk every CXL-bearing node's typed program(s); for each scope
    // read whose key has a known writer, check the writer is in the
    // reader's ancestor set.
    for spanned in nodes {
        let reader_name = spanned.value.name().to_string();
        let reader_id = top_level_ids.get(&reader_name).copied();
        let mut typed_keys: Vec<PlanNodeId> = Vec::new();
        if spanned.value.reads_scope_vars_in_cxl()
            && let Some(id) = reader_id
            && artifacts.typed_contains(id)
        {
            typed_keys.push(id);
        }
        let span = span_for_node(spanned);
        for key in typed_keys {
            let Some(typed) = artifacts.typed_get(key) else {
                continue;
            };
            let mut reads: Vec<(VarScope, String)> = Vec::new();
            for stmt in &typed.program.statements {
                collect_scope_reads_in_statement(stmt, &mut reads);
            }
            // Determine the reader's phase — Transforms carry their
            // own `phase`; every other node kind is runtime by
            // definition. Init readers' visibility into init-only
            // writers depends on DAG ancestry within the init pass;
            // runtime readers see init writers regardless of topology
            // because init completes first.
            let reader_phase = match &spanned.value {
                PipelineNode::Transform { config, .. } => config.phase,
                _ => ConfPhase::Runtime,
            };
            for (scope, var) in reads {
                let Some((writer_name, writer_phase)) = writers.get(&(scope, var.clone())).cloned()
                else {
                    continue;
                };
                // Self-read inside the writing Transform is fine.
                if writer_name == reader_name {
                    continue;
                }
                // Init writer + runtime reader: init runs to completion
                // before runtime, so the value is visible everywhere
                // downstream regardless of DAG topology.
                if writer_phase == ConfPhase::Init && reader_phase == ConfPhase::Runtime {
                    continue;
                }
                // Init reader + runtime writer is the E175 case — skip
                // here to avoid a duplicate diagnostic; E175 fires from
                // `validate_init_phase_isolation`.
                if writer_phase == ConfPhase::Runtime && reader_phase == ConfPhase::Init {
                    continue;
                }
                // Same phase (init+init or runtime+runtime): the
                // descendant-ancestry rule applies — both run in the
                // same pass and the writer's effect must precede the
                // reader's evaluation in topo order.
                let reader_anc = ancestors.get(&reader_name);
                let is_descendant = reader_anc
                    .map(|set| set.contains(&writer_name))
                    .unwrap_or(false);
                if !is_descendant {
                    let scope_str = match scope {
                        VarScope::Pipeline => "$pipeline",
                        VarScope::Source => "$source",
                        VarScope::Record => "$record",
                    };
                    let writer_span = nodes
                        .iter()
                        .find(|n| n.value.name() == writer_name.as_str())
                        .map(span_for_node)
                        .unwrap_or(Span::SYNTHETIC);
                    diags.push(
                        Diagnostic::error(
                            "E171",
                            format!(
                                "node {reader_name:?} reads {scope_str}.{var} but is not a DAG \
                                 descendant of writer Transform {writer_name:?} — the read \
                                 would observe the declaration default, not the written value \
                                 (move the reader downstream of the writer or remove the read)"
                            ),
                            LabeledSpan::primary(span, "non-descendant reader".to_string()),
                        )
                        .with_secondary(LabeledSpan::new(
                            writer_span,
                            Some("writer Transform".to_string()),
                        )),
                    );
                }
            }
        }
    }
}

/// build a composition body's scoped-vars registry from the
/// intersection of the body's `_compose.scoped_vars` schema and the
/// parent's actual declarations.
///
/// For each `(scope, key)` declared in the schema:
/// - If the parent has the same `(scope, key)` with the same type,
///   include it in the body's registry.
/// - If the parent doesn't declare it (or declares it with a different
///   type), emit E174 and skip the entry. The body's CXL referencing
///   that name then falls back to the resolver's "unknown member"
///   diagnostic — which is the right outcome because the schema's
///   contract was unfulfillable.
///
/// Returns the body-visible registry. An empty schema produces an
/// empty registry, preserving the seal as the default.
pub(super) fn build_body_scoped_vars(
    schema: &crate::config::ScopedVarsSchema,
    parent: &cxl::resolve::ScopedVarsRegistry,
    composition_name: &str,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) -> cxl::resolve::ScopedVarsRegistry {
    use cxl::resolve::ScopedVarsRegistry;

    let mut registry = ScopedVarsRegistry {
        module_exports: parent.module_exports.clone(),
        runtime_modules: Arc::clone(&parent.runtime_modules),
        ..ScopedVarsRegistry::default()
    };

    let check = |scope_str: &str,
                 schema_map: &indexmap::IndexMap<String, crate::config::ScopedVarType>,
                 parent_map: &indexmap::IndexMap<String, cxl::resolve::ScopedVarType>,
                 out_map: &mut indexmap::IndexMap<String, cxl::resolve::ScopedVarType>,
                 diags: &mut Vec<Diagnostic>| {
        for (key, schema_ty) in schema_map {
            let cxl_schema_ty: cxl::resolve::ScopedVarType = (*schema_ty).into();
            match parent_map.get(key) {
                Some(parent_ty) if *parent_ty == cxl_schema_ty => {
                    out_map.insert(key.clone(), cxl_schema_ty);
                }
                Some(parent_ty) => {
                    diags.push(Diagnostic::error(
                        "E174",
                        format!(
                            "composition {composition_name:?}: scoped_vars schema declares \
                                 ${scope_str}.{key} as {cxl_schema_ty:?}, but the parent \
                                 pipeline declares it as {parent_ty:?} — types must match"
                        ),
                        LabeledSpan::primary(span, "composition call site".to_string()),
                    ));
                }
                None => {
                    diags.push(Diagnostic::error(
                        "E174",
                        format!(
                            "composition {composition_name:?}: scoped_vars schema declares \
                                 ${scope_str}.{key} but no parent Transform declares it via \
                                 `declares:` — add a Transform with `declares: [{{ name: {key}, \
                                 scope: {scope_str}, type: ... }}]` upstream of the composition \
                                 or remove it from the composition's scoped_vars schema"
                        ),
                        LabeledSpan::primary(span, "composition call site".to_string()),
                    ));
                }
            }
        }
    };

    check(
        "pipeline",
        &schema.pipeline,
        &parent.pipeline,
        &mut registry.pipeline,
        diags,
    );
    check(
        "source",
        &schema.source,
        &parent.source,
        &mut registry.source,
        diags,
    );
    check(
        "record",
        &schema.record,
        &parent.record,
        &mut registry.record,
        diags,
    );

    // — populate the hidden tier with parent vars
    // that are NOT opted into the schema. The composition body's
    // resolver consults `hidden_*` on miss to emit E173 (composition-
    // aware "this is a parent var hidden from your body — declare in
    // _compose.scoped_vars to opt in") rather than the generic
    // "unknown member" diagnostic.
    for (key, ty) in &parent.pipeline {
        if !schema.pipeline.contains_key(key) {
            registry.hidden_pipeline.insert(key.clone(), *ty);
        }
    }
    for (key, ty) in &parent.source {
        if !schema.source.contains_key(key) {
            registry.hidden_source.insert(key.clone(), *ty);
        }
    }
    for (key, ty) in &parent.record {
        if !schema.record.contains_key(key) {
            registry.hidden_record.insert(key.clone(), *ty);
        }
    }

    registry
}

/// Populate the body registry's `$config.<param>` tiers for one composition
/// instantiation.
///
/// `config` carries the declared type of every param (so the resolver
/// accepts `$config.<param>` and rejects unknown ones, and the typechecker
/// types each read); `config_fold` carries the resolved literal the planner
/// folds each read to. Resolution precedence, highest first:
/// channel/group `config:` clobber → call-site `config:` → signature default
/// → `null`. An absent value folds to `null`, matching the `$vars.*`
/// missing-read convention.
pub(super) fn populate_body_config(
    registry: &mut cxl::resolve::ScopedVarsRegistry,
    signature: &CompositionSignature,
    node_name: &str,
    call_config: &IndexMap<String, serde_json::Value>,
    config_overrides: &ConfigOverrides,
) {
    let node_overrides = config_overrides.get(node_name);
    for (param_name, decl) in &signature.config_schema {
        registry
            .config
            .insert(param_name.clone(), param_type_to_scoped(decl.param_type));

        let resolved = node_overrides
            .and_then(|m| m.get(param_name))
            .or_else(|| call_config.get(param_name))
            .or(decl.default.as_ref());
        let literal = match resolved {
            Some(value) => config_value_to_literal(value, decl.param_type),
            None => LiteralValue::Null,
        };
        registry.config_fold.insert(param_name.clone(), literal);
    }
}

/// Map a composition config [`ParamType`] to the CXL scoped-var type used by
/// the resolver / typechecker. `path` is a string at the CXL layer.
fn param_type_to_scoped(param_type: ParamType) -> cxl::resolve::ScopedVarType {
    use cxl::resolve::ScopedVarType;
    match param_type {
        ParamType::String | ParamType::Path => ScopedVarType::String,
        ParamType::Int => ScopedVarType::Int,
        ParamType::Float => ScopedVarType::Float,
        ParamType::Bool => ScopedVarType::Bool,
    }
}

/// Coerce a resolved config value to the CXL literal the fold substitutes,
/// driven by the param's declared type. Values are already type-validated
/// (signature-load and `validate_config`), so a shape mismatch here can only
/// be a `null`/absent value, which folds to [`LiteralValue::Null`].
fn config_value_to_literal(value: &serde_json::Value, param_type: ParamType) -> LiteralValue {
    if value.is_null() {
        return LiteralValue::Null;
    }
    match param_type {
        ParamType::Int => value
            .as_i64()
            .map(LiteralValue::Int)
            .or_else(|| value.as_f64().map(|f| LiteralValue::Int(f as i64)))
            .unwrap_or(LiteralValue::Null),
        ParamType::Float => value
            .as_f64()
            .map(LiteralValue::Float)
            .unwrap_or(LiteralValue::Null),
        ParamType::Bool => value
            .as_bool()
            .map(LiteralValue::Bool)
            .unwrap_or(LiteralValue::Null),
        ParamType::String | ParamType::Path => value
            .as_str()
            .map(|s| LiteralValue::String(s.into()))
            .unwrap_or(LiteralValue::Null),
    }
}

/// Constant-fold every `$config.<param>` in a freshly typechecked body
/// program to its resolved literal. A no-op outside a composition body
/// (empty `config_fold`), so a plain pipeline compiles byte-identically.
pub(super) fn fold_body_config(
    typed: &mut TypedProgram,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
) {
    if scoped_vars.config_fold.is_empty() {
        return;
    }
    cxl::ast::fold_config_program(&mut typed.program, &|param| {
        scoped_vars.config_fold.get(param).cloned()
    });
}

pub(super) fn span_for_node(spanned: &Spanned<PipelineNode>) -> Span {
    let line = spanned.referenced.line() as u32;
    if line > 0 {
        Span::line_only(line)
    } else {
        Span::SYNTHETIC
    }
}

pub(super) fn authored_value_span<T>(spanned: &Spanned<T>, fallback: Span) -> Span {
    let line = spanned.referenced.line() as u32;
    if line > 0 {
        Span::line_only(line)
    } else {
        fallback
    }
}

fn collect_scope_reads_in_statement(
    stmt: &Statement,
    out: &mut Vec<(crate::config::VarScope, String)>,
) {
    match stmt {
        Statement::Emit { expr, .. }
        | Statement::Let { expr, .. }
        | Statement::ExprStmt { expr, .. } => collect_scope_reads_in_expr(expr, out),
        Statement::Filter { predicate, .. } => collect_scope_reads_in_expr(predicate, out),
        Statement::Trace { guard, message, .. } => {
            if let Some(g) = guard {
                collect_scope_reads_in_expr(g, out);
            }
            collect_scope_reads_in_expr(message, out);
        }
        Statement::UseStmt { .. } | Statement::Distinct { .. } => {}
        Statement::EmitEach { source, body, .. } | Statement::ExplodeOuter { source, body, .. } => {
            collect_scope_reads_in_expr(source, out);
            for inner in body {
                collect_scope_reads_in_statement(inner, out);
            }
        }
    }
}

fn collect_scope_reads_in_expr(expr: &Expr, out: &mut Vec<(crate::config::VarScope, String)>) {
    use crate::config::VarScope;
    match expr {
        Expr::PipelineAccess { field, .. } => out.push((VarScope::Pipeline, field.to_string())),
        Expr::SourceAccess { field, .. } => out.push((VarScope::Source, field.to_string())),
        Expr::RecordAccess { field, .. } => out.push((VarScope::Record, field.to_string())),
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            collect_scope_reads_in_expr(lhs, out);
            collect_scope_reads_in_expr(rhs, out);
        }
        Expr::Unary { operand, .. } => collect_scope_reads_in_expr(operand, out),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                collect_scope_reads_in_expr(element, out);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    collect_scope_reads_in_expr(key, out);
                }
                collect_scope_reads_in_expr(&entry.value, out);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            collect_scope_reads_in_expr(source, out);
            collect_scope_reads_in_expr(item, out);
            if let Some(predicate) = predicate {
                collect_scope_reads_in_expr(predicate, out);
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            collect_scope_reads_in_expr(condition, out);
            collect_scope_reads_in_expr(then_branch, out);
            if let Some(eb) = else_branch {
                collect_scope_reads_in_expr(eb, out);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject {
                collect_scope_reads_in_expr(s, out);
            }
            for arm in arms {
                collect_scope_reads_in_expr(&arm.pattern, out);
                collect_scope_reads_in_expr(&arm.body, out);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            collect_scope_reads_in_expr(receiver, out);
            for a in args {
                collect_scope_reads_in_expr(a, out);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for a in args {
                collect_scope_reads_in_expr(a, out);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            collect_scope_reads_in_expr(receiver, out);
            collect_scope_reads_in_expr(index, out);
        }
        Expr::Closure { body, .. } => {
            collect_scope_reads_in_expr(body, out);
        }
        Expr::Literal { .. }
        | Expr::FieldRef { .. }
        | Expr::QualifiedFieldRef { .. }
        | Expr::Now { .. }
        | Expr::Wildcard { .. }
        | Expr::AggSlot { .. }
        | Expr::GroupKey { .. }
        | Expr::QualifiedSourceAccess { .. }
        | Expr::DocAccess { .. }
        | Expr::ConfigAccess { .. }
        | Expr::VarsAccess { .. } => {
            // $vars.* reads are global static config — no producer, no
            // DAG-descendant rule applies. $config.* is folded to a literal
            // before this walk runs. Both are skipped from the scope-read
            // accounting that drives E170/E171/E175 validation.
        }
    }
}

/// Compile-time check: an init-phase node may feed only other
/// init-phase nodes — runtime-phase consumers never see init-phase
/// nodes' record-pass-through output because the runtime walk skips
/// init-only sub-DAG nodes. Silent record-loss would be a debugging
/// nightmare; this rule surfaces the structural mismatch up front.
///
/// Walks each `phase: init` node (State or Transform) and checks
/// whether any non-init node in the topology references it as input.
/// Emits E164 with the init node's span and the offending downstream
/// runtime node's name.
pub(super) fn validate_init_phase_terminals(
    nodes: &[Spanned<PipelineNode>],
    diags: &mut Vec<Diagnostic>,
) {
    let span_for = |spanned: &Spanned<PipelineNode>| -> Span {
        let line = spanned.referenced.line() as u32;
        if line > 0 {
            Span::line_only(line)
        } else {
            Span::SYNTHETIC
        }
    };
    let init_node_names: HashSet<&str> = nodes
        .iter()
        .filter_map(|spanned| match &spanned.value {
            PipelineNode::Transform { header, config }
                if config.phase == crate::config::Phase::Init =>
            {
                Some(header.name.as_str())
            }
            _ => None,
        })
        .collect();
    if init_node_names.is_empty() {
        return;
    }
    for spanned in nodes {
        // For every node, check its inputs against the init-node-name
        // set. Each input declared on a node implies a downstream
        // dependency on that input, so an init node showing up as an
        // input means it has a non-init descendant.
        let inputs: Vec<&str> = spanned.value.direct_input_names();
        let consumer_name = spanned.value.name();
        let consumer_span = span_for(spanned);
        // Init-phase consumers (State or Transform) are fine — the
        // two-pass walk handles them as part of the init sub-DAG.
        // Only runtime descendants are forbidden.
        let consumer_is_init = match &spanned.value {
            PipelineNode::Transform { config, .. } => config.phase == crate::config::Phase::Init,
            _ => false,
        };
        if consumer_is_init {
            continue;
        }
        for input_name in inputs {
            if init_node_names.contains(input_name) {
                let init_node_span = nodes
                    .iter()
                    .find(|n| n.value.name() == input_name)
                    .map(span_for)
                    .unwrap_or(Span::SYNTHETIC);
                diags.push(
                    Diagnostic::error(
                        "E164",
                        format!(
                            "init-phase node {input_name:?} has runtime descendant \
                             {consumer_name:?}: init nodes can feed other init-phase \
                             nodes but must not be consumed by runtime-phase nodes \
                             (their record output is not visible in the runtime walk). \
                             Either change the consumer to `phase: init` or detach it from \
                             this init node."
                        ),
                        LabeledSpan::primary(init_node_span, "init node".to_string()),
                    )
                    .with_secondary(LabeledSpan::new(
                        consumer_span,
                        Some("runtime consumer".to_string()),
                    )),
                );
            }
        }
    }
}

/// Build a placeholder `TypedProgram` carrying only `output_row`, for
/// node variants without a CXL body (Source/Merge/Output/Composition).
/// Validate `error_handling.dlq.per_source` against the declared Source
/// nodes and the DLQ-routing path set. Emits E317 when a `per_source`
/// key does not name a declared Source node, and E318 when a configured
/// `max_rate` is outside `(0.0, 1.0]` (zero is rejected because a
/// `max_rate: 0.0` config halts on the very first failure — a
/// `min_records`-bypassing footgun that should be expressed via a
/// dedicated halt-on-any-DLQ surface instead) or a configured DLQ
/// output path collides with another DLQ path (pipeline-wide or
/// per-source).
pub(crate) fn validate_dlq_per_source(
    dlq: Option<&crate::config::DlqConfig>,
    nodes: &[Spanned<PipelineNode>],
    diags: &mut Vec<Diagnostic>,
) {
    /// Accepts the half-open interval `(0.0, 1.0]` — see the function-
    /// level docstring for why zero is rejected.
    fn is_valid_max_rate(r: f64) -> bool {
        r > 0.0 && r <= 1.0 && r.is_finite()
    }

    let Some(dlq) = dlq else {
        return;
    };

    // Range-check the pipeline-wide max_rate. Accepts the half-open
    // interval `(0.0, 1.0]`: zero is rejected as an unintended
    // halt-on-first-failure footgun (the `min_records` floor would also
    // be bypassed when the numerator and denominator both start at 0).
    if let Some(r) = dlq.max_rate
        && !is_valid_max_rate(r)
    {
        diags.push(Diagnostic::error(
            "E318",
            format!("error_handling.dlq.max_rate {r} is out of range; must be in (0.0, 1.0]"),
            LabeledSpan::primary(Span::SYNTHETIC, String::new()),
        ));
    }

    // Collect declared Source-node names so unknown per_source keys
    // can be flagged with a precise message.
    let source_names: HashSet<&str> = nodes
        .iter()
        .filter_map(|n| match &n.value {
            PipelineNode::Source { header, .. } => Some(header.name.as_ref()),
            _ => None,
        })
        .collect();

    // Track path collisions across the pipeline-wide + every per-source
    // entry. Two paths collide when they name the *same physical file*, and a
    // filesystem decides that along two independent axes: case, and Unicode
    // normalization. `errors.csv` and `Errors.csv` are one file wherever case
    // is folded; `Ärger.csv` written composed and decomposed is one file
    // wherever normalization is ignored, which includes case-*sensitive*
    // APFS. Either way the per-source and pipeline-wide writers would
    // silently overwrite each other. Each axis is therefore applied only when
    // the actual target filesystem exercises it, probed independently, so two
    // legitimately-distinct files are not falsely flagged. First insertion
    // wins; subsequent insertions onto the same key emit E318. The stored
    // value keeps the raw path for the diagnostic message; the value's `.1`
    // is the config label.
    let mut paths: HashMap<String, (String, String)> = HashMap::new();
    if let Some(p) = dlq.path.as_deref() {
        paths.insert(
            crate::config::destination_identity(std::path::Path::new(p)),
            (p.to_string(), "error_handling.dlq.path".to_string()),
        );
    }

    for (src_name, per) in &dlq.per_source {
        if !source_names.contains(src_name.as_str()) {
            diags.push(Diagnostic::error(
                "E317",
                format!(
                    "error_handling.dlq.per_source key {src_name:?} does not match \
                     any declared Source node"
                ),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
        }
        if let Some(r) = per.max_rate
            && !is_valid_max_rate(r)
        {
            diags.push(Diagnostic::error(
                "E318",
                format!(
                    "error_handling.dlq.per_source.{src_name}.max_rate {r} \
                     is out of range; must be in (0.0, 1.0]"
                ),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
        }
        if let Some(p) = per.path.as_deref()
            && let Some((prev_path, prev_label)) = paths.insert(
                crate::config::destination_identity(std::path::Path::new(p)),
                (
                    p.to_string(),
                    format!("error_handling.dlq.per_source.{src_name}.path"),
                ),
            )
        {
            // Surface the prior path explicitly so a case-only collision reads
            // clearly (`Errors.csv` collides with `errors.csv` …).
            let collide_note = if prev_path == p {
                format!("collides with {prev_label}")
            } else {
                format!(
                    "collides with {prev_label} ({prev_path:?}) — these paths name \
                     the same file: they may differ only in case on a \
                     case-insensitive output filesystem, differ only in being \
                     written relatively or absolutely, or reach one directory \
                     through a symlink"
                )
            };
            diags.push(Diagnostic::error(
                "E318",
                format!("error_handling.dlq.per_source.{src_name}.path {p:?} {collide_note}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
        }
    }
}

/// Flags E322 when two output destinations resolve to the same physical
/// file: two `Output` nodes' paths, or an `Output` node's path and a
/// configured DLQ path. The engine otherwise only checks whether a single
/// output path already exists on disk (`validate_path`), so two writers onto
/// one file are silent — and on a case-insensitive output filesystem (macOS
/// APFS / Windows NTFS) paths differing only in case (`out.csv` / `Out.csv`)
/// name one file.
///
/// Keyed through [`crate::config::destination_identity`] — the same identity
/// the runtime staging registry uses — so a collision the run would refuse is
/// refused here instead, before any record is read. Case folding and Unicode
/// normalization are each applied within it only when the target filesystem
/// exercises that axis, so two legitimately-distinct files are not flagged.
/// Collisions that only emerge after
/// path-template token resolution are still left to runtime. DLQ-vs-DLQ collisions stay owned by
/// [`validate_dlq_per_source`] (E318): this pass seeds the map with DLQ paths
/// only to catch Output-vs-DLQ overlap, and never re-reports a DLQ-only
/// collision.
pub(crate) fn validate_output_path_collisions(
    nodes: &[Spanned<PipelineNode>],
    dlq: Option<&crate::config::DlqConfig>,
    diags: &mut Vec<Diagnostic>,
) {
    // (raw path, config label) keyed by the case-folded collision key.
    let mut paths: HashMap<String, (String, String)> = HashMap::new();

    // Seed DLQ paths silently so an Output colliding with one surfaces, while
    // DLQ-vs-DLQ collisions remain E318's responsibility.
    if let Some(dlq) = dlq {
        if let Some(p) = dlq.path.as_deref() {
            paths.insert(
                crate::config::destination_identity(std::path::Path::new(p)),
                (p.to_string(), "error_handling.dlq.path".to_string()),
            );
        }
        for (src_name, per) in &dlq.per_source {
            if let Some(p) = per.path.as_deref() {
                paths.insert(
                    crate::config::destination_identity(std::path::Path::new(p)),
                    (
                        p.to_string(),
                        format!("error_handling.dlq.per_source.{src_name}.path"),
                    ),
                );
            }
        }
    }

    for n in nodes {
        let PipelineNode::Sink { config, .. } = &n.value else {
            continue;
        };
        let p = config.sink.path.as_str();
        if p.is_empty() {
            continue;
        }
        let name = config.sink.name.as_str();
        if let Some((prev_path, prev_label)) = paths.insert(
            crate::config::destination_identity(std::path::Path::new(p)),
            (p.to_string(), format!("output {name:?}")),
        ) {
            let collide_note = if prev_path == p {
                format!("collides with {prev_label}")
            } else {
                format!(
                    "collides with {prev_label} ({prev_path:?}) — these paths name the \
                     same file: they may differ only in case on a case-insensitive \
                     output filesystem, differ only in being written relatively or \
                     absolutely, or reach one directory through a symlink"
                )
            };
            diags.push(Diagnostic::error(
                "E322",
                format!("output {name:?} path {p:?} {collide_note}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
        }
    }
}

/// **E375** — one `log` event name carrying two different field sets anywhere
/// in the plan.
///
/// A collector groups records by the event name and holds no node identity:
/// the runtime dispatcher looks a directive up as `peek_log(&name, severity)`,
/// so two shapes filed under one name arrive as records nothing downstream can
/// separate. Several transforms emitting the *same* event with the *same*
/// fields stay legal — that is how one event is reported from several places.
///
/// The rule is plan-wide because the identity it protects is plan-wide. Run
/// per node slice it held within the top-level nodes and within each
/// composition body, but a body transform and a top-level transform were never
/// compared — so the one arrangement the collector cannot survive was the one
/// arrangement that passed. This pass runs after composition expansion, where
/// every transform is flattened and each instantiation is its own node, which
/// is also what makes a shared registry sound here and not in the per-slice
/// pass: a composition instantiated twice repeats its own events, and repeats
/// agree with themselves, so only a genuine disagreement is reported.
///
/// Reported against a synthetic span: the two transforms may live in two
/// files, and neither location alone is the offence. The message names both,
/// each qualified by the composition it was expanded from.
pub(crate) fn validate_log_event_shapes(
    nodes: &[Spanned<PipelineNode>],
    artifacts: &CompileArtifacts,
    diags: &mut Vec<Diagnostic>,
) {
    // Compared as a set: `[a, b]` and `[b, a]` request the same fields, and an
    // event is its fields rather than their order.
    fn field_set(directive: &crate::config::LogDirective) -> Vec<&str> {
        let mut fields: Vec<&str> = directive.fields.as_ref().map_or_else(Vec::new, |fields| {
            fields.iter().map(String::as_str).collect()
        });
        fields.sort_unstable();
        fields.dedup();
        fields
    }

    // event name → (label of the transform that declared it first, field set).
    // Owned rather than borrowed: the two halves of the plan are reached
    // through two independent borrows, and one registry has to outlive both.
    let mut shapes: std::collections::BTreeMap<String, (String, Vec<String>)> =
        std::collections::BTreeMap::new();
    let mut check = |label: String, directives: &[crate::config::LogDirective]| {
        for directive in directives {
            let fields: Vec<String> = field_set(directive)
                .into_iter()
                .map(str::to_owned)
                .collect();
            match shapes.get(directive.name.as_str()) {
                Some((first, first_fields)) if *first_fields != fields => {
                    diags.push(Diagnostic::error(
                        "E375",
                        format!(
                            "[E375] {label}: `log` event {:?} is also declared by {first} with \
                             different fields; one event name carries one set of fields — give \
                             both declarations the same `fields`, or give one of them its own \
                             event name",
                            directive.name
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                }
                Some(_) => {}
                None => {
                    shapes.insert(directive.name.clone(), (label.clone(), fields));
                }
            }
        }
    };

    for spanned in nodes {
        if let PipelineNode::Transform {
            header,
            config: body,
        } = &spanned.value
            && let Some(directives) = &body.log
        {
            check(format!("transform {:?}", header.name), directives);
        }
    }
    // Bodies in bind order, each walked in its own topological order, so which
    // of two conflicting transforms is named first does not depend on hashing.
    for body in artifacts.composition_bodies.values() {
        for index in &body.topo_order {
            let Some(crate::plan::execution::PlanNode::Transform {
                name,
                resolved: Some(payload),
                ..
            }) = body.graph.node_weight(*index)
            else {
                continue;
            };
            if payload.log.is_empty() {
                continue;
            }
            check(
                format!("transform {name:?} in composition {:?}", body.semantic_name),
                &payload.log,
            );
        }
    }
}

/// The two schema-dependent `mapping:` gates on a Sink node.
///
/// **E365** — an entry reads a column the graph does not supply at that point.
/// The output schema is known at plan time, so a stale or mistyped column name
/// is answerable here with a span instead of by reading the written file and
/// noticing a header that is not the one the block declared.
///
/// **E364** — an entry's OUTPUT name collides with an upstream column that
/// `include_unmapped` would append beside it. Two same-named columns on one
/// schema resolve last-write-wins through `Record::get`, so the writer would
/// serve the passthrough column's value under the renamed column's header —
/// the renamed value silently dropped.
///
/// Both run only against a **closed** row. An open row is the composition-port
/// case: the caller's extra columns bind to the row variable and flow through,
/// so a name missing from `declared` there is not evidence the column is absent
/// at run time, and an unlisted column set that cannot be enumerated cannot be
/// checked for collisions either. Reporting either would reject a body that is
/// correct for every caller. The runtime carries its own guard for both, which
/// is what covers the open-row and sidecar cases.
pub(super) fn validate_output_mapping_columns(
    node_name: &str,
    output: &crate::config::SinkConfig,
    upstream: &Row,
    span: Span,
    diags: &mut Vec<Diagnostic>,
) {
    let Some(mapping) = output.mapping.as_ref() else {
        return;
    };
    if !matches!(upstream.tail, cxl::typecheck::RowTail::Closed) {
        return;
    }
    // A Sink's upstream row carries only bare names: a Combine publishes its
    // merged row as `QualifiedField::bare`, so the qualified spelling never
    // reaches here and matching it would accept a name the record cannot carry.
    let is_available = |wanted: &str| upstream.fields().any(|(qf, _)| qf.name.as_ref() == wanted);
    let excluded = |name: &str| {
        output
            .exclude
            .as_ref()
            .is_some_and(|ex| ex.iter().any(|x| x == name))
    };

    // A row that reserves the `auto_widen` sidecar can carry columns the
    // declared set does not name — but only where the sidecar is expanded, and
    // expansion is gated on `include_unmapped: true`. Under `false` the sidecar
    // stays packed and a mapping naming one of its columns genuinely cannot
    // resolve, so the gate still applies there.
    let sidecar_expands = upstream.has_field(crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN)
        && output.include_unmapped;

    // Suggest only author-facing columns: the engine-stamped namespaces
    // (`$widened`, `$source.*`, `$ck.*`) are not names a pipeline author types.
    let candidates: Vec<String> = upstream
        .fields()
        .map(|(qf, _)| qf.name.to_string())
        .filter(|n| !n.starts_with('$'))
        .collect();
    let candidate_refs: Vec<&str> = candidates.iter().map(String::as_str).collect();
    let available = if candidate_refs.is_empty() {
        "(none)".to_string()
    } else {
        candidate_refs
            .iter()
            .map(|c| format!("'{c}'"))
            .collect::<Vec<_>>()
            .join(", ")
    };

    let mut missing: Vec<(usize, &str)> = Vec::new();
    for (index, entry) in mapping.entries().iter().enumerate() {
        let source = entry.source.as_str();
        if !is_available(source) && !missing.iter().any(|(_, name)| *name == source) {
            missing.push((index, source));
        }
    }
    for (entry_index, name) in missing {
        let entry = &mapping.entries()[entry_index];
        let near = cxl::resolve::levenshtein::best_match(name, &candidate_refs, 3);
        // Edit distance is useful help only after absence is known. A sidecar
        // can legitimately carry a drift column whose spelling happens to be
        // close to a declared column, so similarity cannot turn an unknown
        // runtime fact into a compile-time error. W365 reports the item after
        // the run if no delivered record actually carried it.
        if sidecar_expands {
            continue;
        }
        let help = match near {
            Some(near) => {
                let corrected =
                    crate::config::output_mapping::render_mapping_item(&entry.output, near);
                format!(
                    "did you mean `{corrected}`? Columns available at output \
                     {node_name:?}: {available}"
                )
            }
            None => format!(
                "columns available at output {node_name:?}: {available}. If '{name}' reaches \
                 the sink only through `on_unmapped: auto_widen`, either set \
                 `include_unmapped: true` on this output so the sidecar is expanded before \
                 the mapping reads it, or declare the column in the source's `schema:` block"
            ),
        };
        diags.push(
            Diagnostic::error(
                "E365",
                format!(
                    "output {node_name:?}: `mapping:` reads column '{name}', which does not \
                     exist at this point in the pipeline"
                ),
                LabeledSpan::primary(
                    mapping
                        .entry_line(entry_index)
                        .map(Span::line_only)
                        .unwrap_or(span),
                    String::new(),
                ),
            )
            .with_help(help),
        );
    }

    // Collision gate. Only `include_unmapped: true` appends anything, so only
    // it can collide. A column some entry READS is consumed by that entry and
    // never appended; one this output excludes is removed before the append.
    if !output.include_unmapped {
        return;
    }
    let mut collisions: Vec<(&str, usize)> = Vec::new();
    for (qf, _) in upstream.fields() {
        let column = qf.name.as_ref();
        let mapped_entry = mapping
            .entries()
            .iter()
            .enumerate()
            .find(|(_, entry)| entry.output == column);
        if column.starts_with('$')
            || mapping.claims_source(column)
            || excluded(column)
            || mapped_entry.is_none()
            || collisions.iter().any(|(name, _)| *name == column)
        {
            continue;
        }
        collisions.push((column, mapped_entry.expect("checked above").0));
    }
    for (column, entry_index) in collisions {
        let source = mapping.entries()[entry_index].source.as_str();
        diags.push(
            Diagnostic::error(
                "E364",
                format!(
                    "output {node_name:?}: `mapping:` writes column '{column}', and \
                     `include_unmapped: true` would also carry the upstream column of that name \
                     through beside it — the file would carry two '{column}' columns and readers \
                     would resolve the wrong one"
                ),
                LabeledSpan::primary(
                    mapping
                        .entry_line(entry_index)
                        .map(Span::line_only)
                        .unwrap_or(span),
                    String::new(),
                ),
            )
            .with_help(format!(
                "rename the mapped column to a name the upstream does not already use, add \
                 '{column}' to this output's `exclude:` so only the mapped column is written, \
                 or set `include_unmapped: false` so the block is the whole output. The \
                 colliding item reads '{source}'."
            )),
        );
    }
}

pub(super) fn synthetic_typed_program(output_row: Row) -> TypedProgram {
    TypedProgram {
        program: cxl::ast::Program {
            statements: Vec::new(),
            span: cxl::lexer::Span::default(),
        },
        bindings: Vec::new(),
        runtime_modules: Arc::new(Default::default()),
        types: Vec::new(),
        field_types: IndexMap::new(),
        regexes: Vec::new(),
        node_count: 0,
        output_row,
        source: None,
    }
}
