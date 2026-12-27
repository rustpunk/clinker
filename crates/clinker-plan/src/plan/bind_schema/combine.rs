//! Schema binding and predicate/body typechecking for `Combine` nodes.

use super::CompileArtifacts;
use super::composition::{
    BodyReads, ResolveSite, resolve_against_row, undeclared_column_diagnostic,
};
use super::schema_cxl::{
    Authored, CxlSource, FailedProgram, ProgramText, Recheck, body_type_errors,
};
use super::schema_cxl::{input_target, typecheck_cxl};
use super::validation::{fold_body_config, synthetic_typed_program};
use crate::config::node_header::CombineHeader;
use crate::config::pipeline_node::{CombineBody, MatchMode, PropagateCkSpec};
use crate::plan::PlanNodeId;
use crate::plan::combine::{CombineInput, decompose_predicate, select_driving_input};
use crate::plan::types::JoinSide;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan, QuoteName};
use cxl::ast::{Expr, Statement};
use cxl::typecheck::{
    AggregateMode, ColumnLookup, ColumnMark, QualifiedField, Row, Type, TypedProgram,
};
use indexmap::IndexMap;
use std::collections::HashMap;
use std::sync::Arc;

/// Immutable inputs describing the `PipelineNode::Combine` being bound:
/// its node name, header (input qualifiers), body config, call-site
/// span, and the enclosing scoped-vars registry. Grouped so
/// [`bind_combine`]'s read-only node description stays separate from its
/// mutable accumulators (`diags`, `artifacts`, the parent schema map).
pub(super) struct CombineNodeBinding<'a> {
    pub(super) name: &'a str,
    pub(super) header: &'a CombineHeader,
    pub(super) config: &'a CombineBody,
    pub(super) span: Span,
    pub(super) scoped_vars: &'a cxl::resolve::ScopedVarsRegistry,
    /// This combine's stable [`PlanNodeId`], resolved from the bind walk's
    /// scope name→id map. Keys every per-combine side-table entry
    /// (`combine_where_typed`, `combine_inputs`, `combine_driving`,
    /// `combine_strategy_hints`, `combine_predicates`,
    /// `combine_resolved_columns`, `typed`) so a combine named the same in
    /// two composition scopes does not collide.
    pub(super) id: PlanNodeId,
    /// Workspace-relative author path of the composition body being bound.
    pub(super) body_file: Option<&'a str>,
}

/// Bind a `PipelineNode::Combine` node in one bottom-up traversal.
///
/// Architecture: a single pass does merged-schema construction (C.1.1),
/// where-clause typecheck + predicate decomposition, body typecheck +
/// output-row publication. Splitting these into three passes with
/// intermediate side-table handoffs is the pattern Spark SPIP-49834 is
/// actively migrating away from.
///
/// Per-input metadata is keyed by node-visible upstream NAME (not a
/// graph-layer `NodeIndex`) because `bind_schema` runs before
/// `ExecutionPlanDag` is built. See `CombineInput` rustdoc for the full
/// rationale.
///
/// Diagnostics emitted:
/// - E300 — fewer than 2 inputs
/// - E301 — reserved-namespace or dotted qualifier
/// - E303 — where-clause does not evaluate to Bool
/// - E304 — where-clause references unknown or 3+ part qualified field
/// - E305 — no cross-input equality/range extractable from predicate
/// - E308 — cxl body references unknown or 3+ part qualified field
/// - E309 — cxl body has no emit statements
///
/// E307 (undeclared upstream reference) is NOT emitted here — it fires
/// from `ExecutionPlanDag::compile` during DAG wiring.
pub(super) fn bind_combine(
    node: &CombineNodeBinding<'_>,
    diags: &mut Vec<Diagnostic>,
    artifacts: &mut CompileArtifacts,
    schema_by_name: &mut HashMap<String, Row>,
) {
    let &CombineNodeBinding {
        name,
        header,
        config,
        span,
        scoped_vars,
        id,
        body_file,
    } = node;
    // E300: combine requires at least 2 inputs.
    if header.input.len() < 2 {
        diags.push(combine_e300(name, header.input.len(), span));
        return;
    }

    // Build merged row + collect per-input metadata. Any E301 violation
    // short-circuits this combine's downstream processing — cascading
    // E303/E304/E305/E308 errors from a partly-broken merged row are
    // pure noise. Callers who want to see multiple E301 errors can fix
    // them and re-run.
    let mut merged_declared: IndexMap<QualifiedField, Type> = IndexMap::new();
    let mut combine_inputs_entries: IndexMap<String, CombineInput> = IndexMap::new();
    let mut e301_fired = false;

    for (qualifier, node_input_spanned) in &header.input {
        if qualifier.starts_with('$') {
            diags.push(combine_e301_reserved(name, qualifier, span));
            e301_fired = true;
            continue;
        }
        if qualifier.contains('.') {
            diags.push(combine_e301_dotted(name, qualifier, span));
            e301_fired = true;
            continue;
        }
        let upstream_target = input_target(&node_input_spanned.value);
        // E307 (undeclared upstream) fires at DAG wiring time. In the
        // standalone bind_schema path missing upstreams are silently
        // skipped — DAG-level reporting owns that diagnostic.
        let upstream_row = match schema_by_name.get(upstream_target) {
            Some(r) => r,
            None => continue,
        };
        for (field, ty) in upstream_row.fields() {
            let qf = QualifiedField::qualified(qualifier.as_str(), field.name.clone());
            // Collision is structurally impossible: outer qualifier
            // uniqueness (IndexMap in CombineHeader.input) + inner field
            // uniqueness (IndexMap per upstream Row) → combined
            // `(qualifier, name)` key is always fresh. E302 was retired
            // in the C.1.0 corrective (Decisions Log #15).
            merged_declared.insert(qf, ty.clone());
        }
        let producer_port = match &node_input_spanned.value {
            crate::config::node_header::NodeInput::Port { port, .. } => Some(port.clone()),
            crate::config::node_header::NodeInput::Single(_) => None,
        };
        combine_inputs_entries.insert(
            qualifier.clone(),
            CombineInput {
                upstream_name: Arc::from(upstream_target),
                producer_port,
                row: upstream_row.clone(),
            },
        );
    }

    if e301_fired {
        return;
    }

    // Select the driving (probe) input — explicit `drive:` hint, then
    // cardinality, then first-in-IndexMap. E306 fires for an unknown
    // hint; we still proceed with the rest of bind_combine so the user
    // sees any other diagnostics in one pass, but `combine_driving`
    // stays empty for this combine and the post-pass skips it.
    if let Some(driver) = select_driving_input(
        &combine_inputs_entries,
        &artifacts.statistics,
        config.drive.as_deref(),
        name,
        span,
        diags,
    ) {
        artifacts.combine_driving.insert(id, driver);
    }

    artifacts.combine_inputs.insert(id, combine_inputs_entries);
    artifacts.combine_strategy_hints.insert(id, config.strategy);

    let cxl_span = cxl::lexer::Span::new(span.start as usize, span.start as usize);
    let mut merged_row = Row::closed(merged_declared, cxl_span);
    // Each input's marks stay on its columns under their qualifier, so
    // `b.extra` is refused where `b`'s port does not declare `extra`.
    let inputs_in_body = artifacts
        .combine_inputs
        .get(&id)
        .is_some_and(|inputs| inputs.values().any(|input| input.row.in_body_scope()));
    if inputs_in_body {
        merged_row.enter_body_scope();
    }
    for (qualifier, input) in artifacts
        .combine_inputs
        .get(&id)
        .into_iter()
        .flat_map(|inputs| inputs.iter())
    {
        for field in input.row.field_names() {
            if let Some(mark) = input.row.mark_of(field) {
                merged_row.mark(
                    QualifiedField::qualified(qualifier.as_str(), field.name.clone()),
                    mark.clone(),
                );
            }
        }
    }

    // ── Where-clause typecheck ─────────────────────────────────────
    let typed_where = match typecheck_combine_where(
        name,
        config.where_expr.as_ref(),
        &merged_row,
        span,
        scoped_vars,
        body_file,
    ) {
        Ok(t) => Arc::new(t),
        Err(mut new_diags) => {
            diags.append(&mut new_diags);
            return;
        }
    };

    artifacts
        .combine_where_typed
        .insert(id, Arc::clone(&typed_where));

    // Post-walk for E304 (unknown / 3-part qualified refs in where).
    let refused_where = |d: &Diagnostic| d.code == "E304" || d.code == "E169";
    let e304_before = diags.iter().filter(|d| refused_where(d)).count();
    if let Some(Statement::Filter { predicate, .. }) = typed_where.program.statements.first() {
        walk_for_unknown_refs(
            predicate,
            CombineWalkContext {
                merged_row: &merged_row,
                combine_name: name,
                err_code: "E304",
                context: "where-clause",
                combine_span: span,
                body_file,
            },
            diags,
        );
    }
    let e304_fired = diags.iter().filter(|d| refused_where(d)).count() > e304_before;

    // Decompose predicate → DecomposedPredicate. The shared typed_where
    // Arc is threaded through so each EqualityConjunct captures the
    // typed program the runtime key compilation needs — no re-typecheck
    // per side, since equality sub-`Expr`s preserve their NodeIds and the
    // where-program's regex cache covers them.
    let decomposed = match decompose_predicate(&typed_where, &merged_row, cxl_span, scoped_vars) {
        Ok(d) => d,
        Err(type_diags) => {
            for td in type_diags {
                if !td.is_warning {
                    diags.push(Diagnostic::error(
                        "E200",
                        format!("combine {name:?} residual predicate: {}", td.message),
                        LabeledSpan::primary(span, String::new()),
                    ));
                }
            }
            return;
        }
    };

    // E305: no extractable cross-input comparisons. Fires independently
    // of E304 — a combine with an unknown field AND no cross-input
    // extraction gets both diagnostics, which is correct.
    if decomposed.equalities.is_empty() && decomposed.ranges.is_empty() {
        diags.push(combine_e305(name, span));
    }

    artifacts.combine_predicates.insert(id, decomposed);

    // If the where-clause was structurally broken (E304), short-circuit
    // to avoid cascading body errors. The body may be fine, but without
    // a sound predicate the output isn't trustworthy.
    if e304_fired {
        return;
    }

    // ── Collect-mode short-circuit (R1) ────────────────────────────
    // Per Phase Combine R1, `match: collect` REJECTS any non-empty
    // `cxl:` body at compile time (E311). The output row is auto-
    // derived from `(driver fields ++ build_qualifier as Array)` so
    // downstream nodes can bind against it without an emit. The
    // executor synthesizes the output record at probe time; no body
    // evaluator runs for Collect.
    //
    // Auto-derivation is only meaningful for N=2. The N-ary
    // decomposition pass rewrites N>2 combines into a chain of binary
    // steps before strategy selection, so a Collect-mode N>2 fixture
    // would lose its single build_qualifier — skip the auto-derivation
    // here and let downstream passes surface diagnostics on the
    // decomposed chain.
    if matches!(config.match_mode, MatchMode::Collect) {
        if !config.cxl.source.trim().is_empty() {
            diags.push(combine_e311_collect_with_body(name, span));
            return;
        }
        let driving = match artifacts.combine_driving.get(&id).cloned() {
            Some(d) => d,
            None => return,
        };
        let inputs = artifacts
            .combine_inputs
            .get(&id)
            .expect("combine_inputs populated above");
        if inputs.len() != 2 {
            return;
        }
        let driver_input = inputs
            .get(&driving)
            .expect("driving qualifier present in combine_inputs");
        let build_qualifier = inputs
            .keys()
            .find(|k| k.as_str() != driving)
            .expect("N=2 guarantees a non-driver qualifier");

        // Pre-resolve qualified field references that appear in the
        // where-clause — collect mode has no body, but the residual
        // predicate (if any) still drives a `CombineResolver` at
        // probe time.
        let mut resolved_map: HashMap<QualifiedField, (JoinSide, u32)> = HashMap::new();
        for stmt in &typed_where.program.statements {
            for sub in statement_exprs(stmt) {
                walk_expr_for_qualified_refs(Some(sub), inputs, Some(&driving), &mut resolved_map);
            }
        }
        artifacts
            .combine_resolved_columns
            .insert(id, Arc::new(resolved_map));

        let mut output_decl: IndexMap<QualifiedField, Type> = IndexMap::new();
        for (qf, ty) in driver_input.row.fields() {
            output_decl.insert(qf.clone(), ty.clone());
        }
        output_decl.insert(QualifiedField::bare(build_qualifier.as_str()), Type::Array);
        // Synthetic CK rides through collect-mode combines regardless
        // of `propagate_ck`. See `combine_output_row` rustdoc for why
        // the engine-managed `$ck.aggregate.*` lineage is exempt from
        // the user-facing knob.
        for (qualifier, input) in inputs {
            if qualifier == &driving {
                continue;
            }
            for (qf, ty) in input.row.fields() {
                if qf.name.starts_with("$ck.aggregate.") {
                    let bare = QualifiedField::bare(qf.name.clone());
                    output_decl.entry(bare).or_insert_with(|| ty.clone());
                }
            }
        }
        // Build-side source-CK propagation under collect mode. The
        // matched-array column carries every per-build payload, but
        // the propagation slot itself is single-valued — the first
        // match contributes its $ck value; later matches keep their
        // own $ck inside the array's per-row Map. Mirrors the first-
        // match-wins discipline for hashable scalar slots while
        // letting the array preserve full lineage.
        if !matches!(config.propagate_ck, PropagateCkSpec::Driver) {
            for (qualifier, input) in inputs {
                if qualifier == &driving {
                    continue;
                }
                for (qf, ty) in input.row.fields() {
                    if qf.name.starts_with("$ck.aggregate.") {
                        continue;
                    }
                    let Some(field_name) = qf.name.strip_prefix("$ck.") else {
                        continue;
                    };
                    let allowed = match &config.propagate_ck {
                        PropagateCkSpec::Driver => false,
                        PropagateCkSpec::All => true,
                        PropagateCkSpec::Named(names) => names.contains(field_name),
                    };
                    if !allowed {
                        continue;
                    }
                    let bare = QualifiedField::bare(qf.name.clone());
                    output_decl.entry(bare).or_insert_with(|| ty.clone());
                }
            }
        }
        let mut output_row = Row::closed(output_decl, cxl_span);
        // The driver's columns pass through collect mode unchanged; the
        // matched-array column and the propagated keys are the engine's.
        output_row.inherit_marks(&driver_input.row, |_| true);
        let own: Vec<QualifiedField> = output_row
            .field_names()
            .filter(|field| {
                field.name.as_ref() == build_qualifier.as_str()
                    || (field.name.starts_with('$') && driver_input.row.mark_of(field).is_none())
            })
            .cloned()
            .collect();
        for field in own {
            output_row.mark(field, ColumnMark::Own);
        }
        schema_by_name.insert(name.to_string(), output_row.clone());
        artifacts.typed_insert(id, Arc::new(synthetic_typed_program(output_row)));
        return;
    }

    // ── Body typecheck ─────────────────────────────────────────────
    let body_typed = match typecheck_cxl(
        name,
        name,
        CxlSource {
            text: &config.cxl.source,

            authored: Authored::Program,
            body_file,
        },
        &merged_row,
        AggregateMode::Row,
        span,
        scoped_vars,
    ) {
        Ok(t) => t,
        Err(d) => {
            diags.extend(d);
            return;
        }
    };

    // Post-walk for E308 (unknown / 3-part qualified refs in body).
    let body_walk_cx = CombineWalkContext {
        merged_row: &merged_row,
        combine_name: name,
        err_code: "E308",
        context: "cxl body",
        combine_span: span,
        body_file,
    };
    for stmt in &body_typed.program.statements {
        walk_statement_exprs(stmt, body_walk_cx, diags);
    }

    if let Some(Statement::Distinct { field, .. }) = body_typed
        .program
        .statements
        .iter()
        .find(|stmt| matches!(stmt, Statement::Distinct { .. }))
    {
        diags.push(combine_distinct_in_body(name, field.as_deref(), span));
    }

    // E309: combine must produce at least one non-meta emit. Unlike
    // Transform (which has pass-through semantics), combine's output
    // row is defined entirely by its emits — zero emits means zero
    // output fields.
    let mut has_emit = false;
    cxl::ast::for_each_field_emit(&body_typed.program.statements, &mut |_, _| {
        has_emit = true;
    });
    if !has_emit {
        diags.push(combine_e309(name, span));
    }

    let driver_row = artifacts
        .combine_driving
        .get(&id)
        .and_then(|q| artifacts.combine_inputs.get(&id).and_then(|m| m.get(q)))
        .map(|input| input.row.clone());
    let driver_qualifier_for_row = artifacts.combine_driving.get(&id).cloned();
    let inputs_for_row = artifacts.combine_inputs.get(&id);
    let mut output_row = combine_output_row(
        &body_typed,
        driver_row.as_ref(),
        inputs_for_row,
        driver_qualifier_for_row.as_deref(),
        &config.propagate_ck,
        cxl_span,
    );
    // The output holds only the body's emits and the engine's columns: in a
    // composition body every one of them is the body's own.
    if inputs_in_body {
        output_row.enter_body_scope();
        let own: Vec<QualifiedField> = output_row.field_names().cloned().collect();
        for field in own {
            output_row.mark(field, ColumnMark::Own);
        }
    }
    schema_by_name.insert(name.to_string(), output_row.clone());
    let mut body_typed = body_typed;
    body_typed.output_row = output_row;

    // Resolve every qualified field reference in the body AND in the
    // where-clause into `(JoinSide, column-index)` against each input's
    // declared schema. The executor's
    // `CombineResolverMapping::from_pre_resolved` consumes this map so
    // probe-time field resolution is a direct `Vec<Value>` index read
    // rather than a name-keyed hash lookup. `combine_driving` is
    // `None` only when driver selection failed upstream (E306); in
    // that case every qualifier lands on `JoinSide::Build`, which is
    // harmless because the post-pass skips stamping the combine's
    // runtime fields and the executor never reaches it.
    let driver_qualifier = artifacts.combine_driving.get(&id).cloned();
    let inputs_for_resolve = artifacts
        .combine_inputs
        .get(&id)
        .expect("combine_inputs populated above");
    let mut resolved_map =
        resolve_combine_body_columns(&body_typed, inputs_for_resolve, driver_qualifier.as_deref());
    for stmt in &typed_where.program.statements {
        for sub in statement_exprs(stmt) {
            walk_expr_for_qualified_refs(
                Some(sub),
                inputs_for_resolve,
                driver_qualifier.as_deref(),
                &mut resolved_map,
            );
        }
    }
    artifacts
        .combine_resolved_columns
        .insert(id, Arc::new(resolved_map));

    artifacts.typed_insert(id, Arc::new(body_typed));
}

/// Walk every `Expr::QualifiedFieldRef { parts: [qualifier, name] }` in
/// `typed.program` and emit `(QualifiedField, (JoinSide, column-index))`
/// entries resolved against the combine's per-input declared rows.
///
/// Qualifiers that match `driver_qualifier` land on `JoinSide::Probe`;
/// all others land on `JoinSide::Build`. The column index is the
/// qualified field's position within that input's declared row —
/// exactly what the executor needs to pull the value out of the
/// positional `Vec<Value>` without a name-keyed hash lookup.
fn resolve_combine_body_columns(
    typed: &TypedProgram,
    inputs: &IndexMap<String, crate::plan::combine::CombineInput>,
    driver_qualifier: Option<&str>,
) -> HashMap<QualifiedField, (JoinSide, u32)> {
    let mut out: HashMap<QualifiedField, (JoinSide, u32)> = HashMap::new();
    for stmt in &typed.program.statements {
        for sub in statement_exprs(stmt) {
            walk_expr_for_qualified_refs(Some(sub), inputs, driver_qualifier, &mut out);
        }
    }
    out
}

/// Every top-level `Expr` sub-tree owned by a CXL statement. The outer
/// recursion in `walk_expr_for_qualified_refs` handles the descent;
/// this just surfaces the roots so statements with multiple expression
/// slots (trace guard + message) don't lose the guard.
fn statement_exprs(stmt: &Statement) -> Vec<&Expr> {
    match stmt {
        Statement::Let { expr, .. } => vec![expr],
        Statement::Emit { expr, .. } => vec![expr],
        Statement::Filter { predicate, .. } => vec![predicate],
        Statement::ExprStmt { expr, .. } => vec![expr],
        Statement::Trace { guard, message, .. } => {
            let mut v = vec![message];
            if let Some(g) = guard.as_deref() {
                v.push(g);
            }
            v
        }
        Statement::Distinct { .. } | Statement::UseStmt { .. } => Vec::new(),
        Statement::EmitEach { source, body, .. } | Statement::ExplodeOuter { source, body, .. } => {
            // Surface the source expression plus the expressions from
            // each body statement so qualified-ref walking covers the
            // entire fan-out block, not just the outer driver.
            let mut v = vec![source];
            for inner in body {
                v.extend(statement_exprs(inner));
            }
            v
        }
    }
}

/// Recursive descent over `Expr` emitting `(QualifiedField,
/// (JoinSide, idx))` entries for every 2-part qualified reference.
///
/// 3-part references (namespaces like `$pipeline.x.y`) are skipped —
/// they're accepted by the typechecker only for system namespaces
/// that the executor resolves elsewhere.
fn walk_expr_for_qualified_refs(
    expr: Option<&Expr>,
    inputs: &IndexMap<String, crate::plan::combine::CombineInput>,
    driver_qualifier: Option<&str>,
    out: &mut HashMap<QualifiedField, (JoinSide, u32)>,
) {
    let Some(expr) = expr else {
        return;
    };
    match expr {
        Expr::QualifiedFieldRef { parts, .. } => {
            if parts.len() == 2 {
                let qualifier = parts[0].as_ref();
                let field_name = parts[1].as_ref();
                if let Some(input) = inputs.get(qualifier)
                    && let Some(idx) = input
                        .row
                        .fields()
                        .position(|(qf, _)| qf.name.as_ref() == field_name)
                {
                    let side = match driver_qualifier {
                        Some(d) if d == qualifier => JoinSide::Probe,
                        _ => JoinSide::Build,
                    };
                    let qf = QualifiedField::qualified(qualifier, Arc::from(field_name));
                    out.insert(qf, (side, idx as u32));
                }
            }
        }
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            walk_expr_for_qualified_refs(Some(lhs), inputs, driver_qualifier, out);
            walk_expr_for_qualified_refs(Some(rhs), inputs, driver_qualifier, out);
        }
        Expr::Unary { operand, .. } => {
            walk_expr_for_qualified_refs(Some(operand), inputs, driver_qualifier, out);
        }
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                walk_expr_for_qualified_refs(Some(element), inputs, driver_qualifier, out);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    walk_expr_for_qualified_refs(Some(key), inputs, driver_qualifier, out);
                }
                walk_expr_for_qualified_refs(Some(&entry.value), inputs, driver_qualifier, out);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            walk_expr_for_qualified_refs(Some(source), inputs, driver_qualifier, out);
            walk_expr_for_qualified_refs(Some(item), inputs, driver_qualifier, out);
            if let Some(predicate) = predicate {
                walk_expr_for_qualified_refs(Some(predicate), inputs, driver_qualifier, out);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            walk_expr_for_qualified_refs(Some(receiver), inputs, driver_qualifier, out);
            for a in args {
                walk_expr_for_qualified_refs(Some(a), inputs, driver_qualifier, out);
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            walk_expr_for_qualified_refs(Some(condition), inputs, driver_qualifier, out);
            walk_expr_for_qualified_refs(Some(then_branch), inputs, driver_qualifier, out);
            if let Some(e) = else_branch.as_ref() {
                walk_expr_for_qualified_refs(Some(e), inputs, driver_qualifier, out);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject.as_deref() {
                walk_expr_for_qualified_refs(Some(s), inputs, driver_qualifier, out);
            }
            for arm in arms {
                walk_expr_for_qualified_refs(Some(&arm.pattern), inputs, driver_qualifier, out);
                walk_expr_for_qualified_refs(Some(&arm.body), inputs, driver_qualifier, out);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for a in args {
                walk_expr_for_qualified_refs(Some(a), inputs, driver_qualifier, out);
            }
        }
        _ => {}
    }
}

/// Typecheck a combine's `where:` source against the merged row,
/// returning a `TypedProgram` whose first statement is the Filter
/// carrying the predicate `Expr`.
///
/// Wraps the source as `"filter {where_src}"` so the CXL parser
/// produces a `Statement::Filter`. Routes diagnostics by category:
/// - Parse failures → E202
/// - Name-resolution failures → the resolver's own code when every failure
///   names the same one, else E203; see [`resolve_failure_diagnostic`]
/// - Typecheck errors in a composition body that come from a column an
///   input port declares `{ nullable: T }` and the predicate does not
///   handle being empty → the E200 naming the composition, the port and
///   the column, as for every other body program (see
///   [`possibly_empty_errors`])
/// - Typecheck "filter predicate must be type Bool" → E303
/// - Other typecheck errors → E200
fn typecheck_combine_where(
    combine_name: &str,
    where_src: &str,
    merged_row: &Row,
    span: Span,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
    body_file: Option<&str>,
) -> Result<TypedProgram, Vec<Diagnostic>> {
    let wrapped = format!("filter {where_src}");
    let parse_result = cxl::parser::Parser::parse(&wrapped);
    if !parse_result.errors.is_empty() {
        let msg = parse_result
            .errors
            .iter()
            .map(|e| e.message.clone())
            .collect::<Vec<_>>()
            .join("; ");
        return Err(vec![Diagnostic::error(
            "E202",
            format!("combine {combine_name:?} where-clause parse error: {msg}"),
            LabeledSpan::primary(span, String::new()),
        )]);
    }

    let context = format!("combine {combine_name:?} where-clause name resolution");
    let site = ResolveSite {
        node: combine_name,
        context: &context,
        span,
        body_file,
    };
    let no_modules = std::collections::HashMap::new();
    let resolved = resolve_against_row(
        site,
        parse_result.ast,
        parse_result.node_count,
        merged_row,
        &no_modules,
        scoped_vars,
    )?;
    let reads = if merged_row.in_body_scope() {
        BodyReads::collect(&resolved)
    } else {
        BodyReads::default()
    };
    let mode = cxl::typecheck::pass::AggregateMode::Row;
    // Typechecker's Filter-statement check emits a specific error message
    // when the predicate's type is neither Bool nor Any — that is exactly
    // E303 territory.
    let plain = |errors: &[&cxl::typecheck::TypeDiagnostic]| -> Vec<Diagnostic> {
        errors
            .iter()
            .map(|td| {
                if td.message.starts_with("filter predicate must be type Bool") {
                    Diagnostic::error(
                        "E303",
                        format!(
                            "combine {combine_name:?} where-clause is not boolean: {}",
                            td.message
                        ),
                        LabeledSpan::primary(span, String::new()),
                    )
                    .with_help(
                        "the `where:` predicate must return Bool — use a comparison \
                         (e.g. `a.id == b.id`)",
                    )
                } else {
                    Diagnostic::error(
                        "E200",
                        format!(
                            "combine {combine_name:?} where-clause type error: {}",
                            td.message
                        ),
                        LabeledSpan::primary(span, String::new()),
                    )
                }
            })
            .collect()
    };

    match cxl::typecheck::pass::type_check_returning_program(
        resolved,
        merged_row,
        mode.clone(),
        scoped_vars,
    ) {
        Ok(mut typed) => {
            fold_body_config(&mut typed, scoped_vars);
            Ok(typed.with_source(std::sync::Arc::from(wrapped.as_str())))
        }
        Err((type_diags, resolved)) => {
            let errors: Vec<cxl::typecheck::TypeDiagnostic> =
                type_diags.into_iter().filter(|d| !d.is_warning).collect();
            Err(body_type_errors(
                &FailedProgram {
                    recheck: Recheck {
                        site,
                        program: &resolved.program,
                        node_count: parse_result.node_count,
                        row: merged_row,
                        mode: &mode,
                        module_exports: &no_modules,
                        scoped_vars,
                    },
                    reads: &reads,
                    authored: Authored::Expression {
                        key: "where",
                        text: where_src,
                        at: "filter ".len(),
                    },
                    parsed: &wrapped,
                    text: ProgramText::AsParsed,
                },
                &errors,
                plain,
            ))
        }
    }
}

/// Immutable per-walk context shared by [`walk_for_unknown_refs`] and
/// [`walk_statement_exprs`]: the merged combine row to resolve qualified
/// refs against, plus the diagnostic-shaping fields (`combine_name`,
/// `err_code`, `context`, `combine_span`) that every emitted E304/E308
/// carries. `Copy` so the recursive walk threads it by value without a
/// per-node borrow; the mutable `diags` accumulator stays a separate
/// parameter because it cannot live in a `Copy` value.
#[derive(Clone, Copy)]
struct CombineWalkContext<'a> {
    merged_row: &'a Row,
    combine_name: &'a str,
    err_code: &'a str,
    context: &'a str,
    combine_span: Span,
    body_file: Option<&'a str>,
}

/// Emit E304/E308 for `QualifiedFieldRef`s that don't match the merged
/// row, or that have 3+ parts (unsupported in combine context).
///
/// Bare unqualified `FieldRef`s are handled by the typechecker itself
/// (which emits a loud `Ambiguous` error for multi-match bare refs in
/// a qualified merged row). This walker only visits the qualified-ref
/// forms.
fn walk_for_unknown_refs(expr: &Expr, cx: CombineWalkContext<'_>, diags: &mut Vec<Diagnostic>) {
    match expr {
        Expr::QualifiedFieldRef { parts, .. } => {
            if parts.len() > 2 {
                let joined: Vec<&str> = parts.iter().map(|s| s.as_ref()).collect();
                diags.push(
                    Diagnostic::error(
                        cx.err_code.to_string(),
                        format!(
                            "combine {:?} {} references {:?} ({} parts); \
                             combine supports only 2-part qualified references \
                             (`qualifier.field`)",
                            cx.combine_name,
                            cx.context,
                            joined.join("."),
                            parts.len()
                        ),
                        LabeledSpan::primary(cx.combine_span, String::new()),
                    )
                    .with_help(
                        "drop the extra path segment, or move multi-record logic into a \
                         Transform before the combine",
                    ),
                );
            } else if parts.len() == 2
                && let Some((_, carried)) = cx
                    .merged_row
                    .undeclared_carried_qualified(&parts[0], &parts[1])
            {
                // The input's composition port carries the column undeclared.
                let diag = undeclared_column_diagnostic(
                    cx.combine_name,
                    &parts[1],
                    carried,
                    cx.combine_span,
                    cx.body_file,
                );
                if !diags
                    .iter()
                    .any(|seen| seen.code == diag.code && seen.message == diag.message)
                {
                    diags.push(diag);
                }
            } else if parts.len() == 2
                && matches!(
                    cx.merged_row.lookup_qualified(&parts[0], &parts[1]),
                    ColumnLookup::Unknown
                )
            {
                diags.push(
                    Diagnostic::error(
                        cx.err_code.to_string(),
                        format!(
                            "combine {:?} {} references unknown field \
                             `{}.{}`",
                            cx.combine_name, cx.context, parts[0], parts[1]
                        ),
                        LabeledSpan::primary(cx.combine_span, String::new()),
                    )
                    .with_help(
                        "declare the field in the upstream source's `schema:` block, or \
                         fix the qualifier name",
                    ),
                );
            }
        }
        Expr::Binary { lhs, rhs, .. } => {
            walk_for_unknown_refs(lhs, cx, diags);
            walk_for_unknown_refs(rhs, cx, diags);
        }
        Expr::Unary { operand, .. } => walk_for_unknown_refs(operand, cx, diags),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                walk_for_unknown_refs(element, cx, diags);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    walk_for_unknown_refs(key, cx, diags);
                }
                walk_for_unknown_refs(&entry.value, cx, diags);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            walk_for_unknown_refs(source, cx, diags);
            walk_for_unknown_refs(item, cx, diags);
            if let Some(predicate) = predicate {
                walk_for_unknown_refs(predicate, cx, diags);
            }
        }
        Expr::Coalesce { lhs, rhs, .. } => {
            walk_for_unknown_refs(lhs, cx, diags);
            walk_for_unknown_refs(rhs, cx, diags);
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            walk_for_unknown_refs(condition, cx, diags);
            walk_for_unknown_refs(then_branch, cx, diags);
            if let Some(eb) = else_branch {
                walk_for_unknown_refs(eb, cx, diags);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject {
                walk_for_unknown_refs(s, cx, diags);
            }
            for arm in arms {
                walk_for_unknown_refs(&arm.pattern, cx, diags);
                walk_for_unknown_refs(&arm.body, cx, diags);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            walk_for_unknown_refs(receiver, cx, diags);
            for a in args {
                walk_for_unknown_refs(a, cx, diags);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for a in args {
                walk_for_unknown_refs(a, cx, diags);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            walk_for_unknown_refs(receiver, cx, diags);
            walk_for_unknown_refs(index, cx, diags);
        }
        Expr::Closure { body, .. } => {
            walk_for_unknown_refs(body, cx, diags);
        }
        Expr::FieldRef { .. }
        | Expr::Literal { .. }
        | Expr::PipelineAccess { .. }
        | Expr::VarsAccess { .. }
        | Expr::ConfigAccess { .. }
        | Expr::SourceAccess { .. }
        | Expr::QualifiedSourceAccess { .. }
        | Expr::RecordAccess { .. }
        | Expr::DocAccess { .. }
        | Expr::Now { .. }
        | Expr::Wildcard { .. }
        | Expr::AggSlot { .. }
        | Expr::GroupKey { .. } => {}
    }
}

/// Walk every `Expr` inside a `Statement` and apply the unknown-ref
/// check. Used for the body post-walk where statements may be Emit,
/// Let, ExprStmt, Filter, or Trace.
fn walk_statement_exprs(stmt: &Statement, cx: CombineWalkContext<'_>, diags: &mut Vec<Diagnostic>) {
    match stmt {
        Statement::Emit { expr, .. }
        | Statement::Let { expr, .. }
        | Statement::ExprStmt { expr, .. } => {
            walk_for_unknown_refs(expr, cx, diags);
        }
        Statement::Filter { predicate, .. } => {
            walk_for_unknown_refs(predicate, cx, diags);
        }
        Statement::Trace { guard, message, .. } => {
            if let Some(g) = guard {
                walk_for_unknown_refs(g, cx, diags);
            }
            walk_for_unknown_refs(message, cx, diags);
        }
        Statement::UseStmt { .. } | Statement::Distinct { .. } => {}
        Statement::EmitEach { source, body, .. } | Statement::ExplodeOuter { source, body, .. } => {
            walk_for_unknown_refs(source, cx, diags);
            for inner in body {
                walk_statement_exprs(inner, cx, diags);
            }
        }
    }
}

/// Build a combine's output row from its cxl body's emit statements.
///
/// Unlike `propagate_row` (Transform), combine's output is a FRESH
/// closed row — no pass-through of the merged row's qualified fields.
/// Emit LHS names are always unqualified (`QualifiedField::bare`).
///
/// The driver's `$ck.<field>` shadow columns always land on the output
/// row so the combined record carries the driver's frozen-identity
/// snapshot through the join boundary. `propagate_ck` selects whether
/// build-side source-CK (`$ck.<field>`) columns also land:
///
/// - `Driver` — only the driver's set propagates.
/// - `All` — every non-driver input's `$ck.*` columns also land.
/// - `Named(set)` — only the listed CK fields propagate (intersected
///   with what's actually present on the upstream rows).
///
/// Driver wins on a name collision: if both the driver and a build
/// input declare `$ck.<field>`, the column appears once on the output
/// schema and the runtime CK-copy step preserves the driver's value
/// (the build record's value is not written when a non-null driver
/// value is already in place).
///
/// Synthetic CK (`$ck.aggregate.<aggregate_name>`) is engine-managed
/// lineage from a relaxed aggregate to its source rows; the user did
/// not declare it, so `propagate_ck` does not gate it. Build-side
/// synthetic CK rides through every combine regardless of the spec.
/// Without this exemption, the detect-phase fan-out from a downstream
/// failure to the aggregator's per-group source-row table would lose
/// its bridge whenever a Combine sat between the relaxed aggregate
/// and the failing node.
fn combine_output_row(
    typed: &TypedProgram,
    driver_row: Option<&Row>,
    inputs: Option<&IndexMap<String, CombineInput>>,
    driver_qualifier: Option<&str>,
    propagate_ck: &PropagateCkSpec,
    span: cxl::lexer::Span,
) -> Row {
    let mut out: IndexMap<QualifiedField, Type> = IndexMap::new();
    // The executor's combine residual-filter eval rejects `EvalResult::EmitMany`
    // with `PipelineError::Internal` — `emit each` fan-out in a combine
    // body has no well-defined join semantic. The walker still recurses
    // so this typed output row stays coherent with every other
    // emit-name collector.
    cxl::ast::for_each_field_emit(&typed.program.statements, &mut |name, expr| {
        let emit_type = typed
            .types
            .get(expr.node_id().0 as usize)
            .and_then(|t| t.clone())
            .unwrap_or(Type::Any);
        out.insert(QualifiedField::bare(name), emit_type);
    });
    // Driver's engine-stamped tail always rides through. `widen_record_to_schema`
    // picks up the values from the driver record by name at runtime.
    //
    // Two driver-side engine-stamp shapes propagate:
    //
    // - `$ck.<field>` source-CK shadow columns. The driver carries the
    //   authoritative correlation identity for the joined output; the
    //   `widen_record_to_schema` name-lookup at runtime picks the
    //   driver's CK value for the output's CK slot.
    // - `$widened` `auto_widen` sidecar absorber. The driver's per-row
    //   undeclared-fields map carries through to the output's
    //   `$widened` slot. Build-side `$widened` is intentionally
    //   dropped — build records' undeclared fields are passthrough
    //   payload that the user did not ask the join to surface; users
    //   who need a build-side unmapped field on the joined output
    //   must declare it in the build source's `schema:` block (which
    //   makes it referenceable via `<build_qualifier>.<field>` in the
    //   combine body) or explicitly emit it via the body's CXL.
    //   Mirrors `propagate_ck: Driver` (the default) which suppresses
    //   build-side user-declared CK by the same rationale.
    if let Some(driver) = driver_row {
        for (qf, ty) in driver.fields() {
            if qf.name.starts_with("$ck.")
                || qf.name.as_ref() == crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN
            {
                let bare = QualifiedField::bare(qf.name.clone());
                out.entry(bare).or_insert_with(|| ty.clone());
            }
        }
    }
    // Synthetic CK from the build side rides through every combine
    // unconditionally. `$ck.aggregate.<name>` carries the engine
    // lineage from a relaxed aggregate to its source rows; the user
    // did not declare it, so `propagate_ck` (a user-facing knob over
    // source CK) has no semantic meaning over it. Dropping it would
    // sever the detect-phase fan-out bridge for any
    // `Aggregate (relaxed) → Combine → …` shape.
    if let Some(inputs) = inputs {
        for (qualifier, input) in inputs {
            if Some(qualifier.as_str()) == driver_qualifier {
                continue;
            }
            for (qf, ty) in input.row.fields() {
                if qf.name.starts_with("$ck.aggregate.") {
                    let bare = QualifiedField::bare(qf.name.clone());
                    out.entry(bare).or_insert_with(|| ty.clone());
                }
            }
        }
    }
    // Build-side source-CK propagation. Without these slots, the
    // runtime CK copy has nowhere to write; downstream collateral DLQ
    // traversal would lose the build inputs' contribution to the
    // joined row's identity.
    if let Some(inputs) = inputs
        && !matches!(propagate_ck, PropagateCkSpec::Driver)
    {
        for (qualifier, input) in inputs {
            if Some(qualifier.as_str()) == driver_qualifier {
                continue;
            }
            for (qf, ty) in input.row.fields() {
                // Synthetic CK was already covered by the unconditional
                // loop above; skip to avoid double-insert.
                if qf.name.starts_with("$ck.aggregate.") {
                    continue;
                }
                let Some(field_name) = qf.name.strip_prefix("$ck.") else {
                    continue;
                };
                let allowed = match propagate_ck {
                    PropagateCkSpec::Driver => false,
                    PropagateCkSpec::All => true,
                    PropagateCkSpec::Named(names) => names.contains(field_name),
                };
                if !allowed {
                    continue;
                }
                let bare = QualifiedField::bare(qf.name.clone());
                out.entry(bare).or_insert_with(|| ty.clone());
            }
        }
    }
    Row::closed(out, span)
}

// ─── Combine diagnostics (Phase Combine C.1.1 + C.1.2 + C.1.3) ──────

/// E300 — combine requires at least 2 declared inputs.
fn combine_e300(combine_name: &str, input_count: usize, span: Span) -> Diagnostic {
    Diagnostic::error(
        "E300",
        format!(
            "combine {combine_name:?} declares {input_count} input(s); combine requires at least 2"
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help(
        "add one or more upstream inputs under `input:`, e.g.\n  input:\n    orders: orders_source\n    products: products_source",
    )
}

/// E301 — combine input qualifier starts with `$`, colliding with CXL
/// system namespaces (`$pipeline`, `$window`, `$meta`).
fn combine_e301_reserved(combine_name: &str, qualifier: &str, span: Span) -> Diagnostic {
    Diagnostic::error(
        "E301",
        format!(
            "combine {combine_name:?} input qualifier {qualifier:?} starts with `$`, which is \
             reserved for CXL system namespaces (`$pipeline`, `$window`, `$meta`)"
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help("rename the qualifier to a plain identifier (e.g. `orders`, `products`)")
}

/// E301 — combine input qualifier contains `.`, which would alias a
/// genuine 3-part CXL reference (RESOLUTION EC-4).
fn combine_e301_dotted(combine_name: &str, qualifier: &str, span: Span) -> Diagnostic {
    Diagnostic::error(
        "E301",
        format!(
            "combine {combine_name:?} input qualifier {qualifier:?} contains `.`; dotted \
             qualifiers would be indistinguishable from 3-part field references in the \
             `where:` and `cxl:` bodies"
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help("rename the qualifier to avoid the `.` character")
}

/// E305 — combine where-clause has no cross-input comparisons. This
/// fires for same-input-only predicates (`a.x == a.y`), OR-only
/// predicates (which are always residual), literal-only predicates
/// (`true` — V-7-1), and mixed-qualifier predicates where no conjunct
/// is cleanly cross-input.
fn combine_e305(combine_name: &str, span: Span) -> Diagnostic {
    Diagnostic::error(
        "E305",
        format!(
            "combine {combine_name:?} where-clause has no cross-input comparisons; combine \
             requires at least one equality or range between two different inputs"
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help(
        "add a cross-input comparison (e.g. `a.id == b.id`); cross joins are not supported \
         — if all records should combine, use an explicit Merge node",
    )
}

/// E311 — `match: collect` rejects any non-empty `cxl:` body. The
/// Collect output row is auto-derived as `{ driver fields,
/// <build_qualifier>: Array }`; downstream Transform composes any
/// projection once CXL grows array primitives. Per Phase Combine R1.
fn combine_e311_collect_with_body(combine_name: &str, span: Span) -> Diagnostic {
    Diagnostic::error(
        "E311",
        format!(
            "combine {combine_name:?} has `match: collect` AND a non-empty `cxl:` body; \
             collect mode auto-derives the output row as \
             `{{ driver fields, <build_qualifier>: Array }}` and runs no body"
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help(
        "remove the `cxl:` body, or change `match:` to `first` / `all` to evaluate per-match \
         emit statements",
    )
}

/// E200 — `distinct` in a combine's cxl body. The body runs once per matched
/// pair, and a join strategy may evaluate it in several partitions, so no
/// evaluator sees every row a `distinct` would have to compare.
fn combine_distinct_in_body(combine_name: &str, field: Option<&str>, span: Span) -> Diagnostic {
    let statement = match field {
        Some(field) => format!("distinct by {field}"),
        None => "distinct".to_string(),
    };
    Diagnostic::error(
        "E200",
        format!(
            "combine {} uses `{statement}` in its `cxl:`, which shapes one matched pair at a \
             time and cannot compare rows with each other",
            combine_name.quoted_name()
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help(format!(
        "remove it, and add a Transform that reads this Combine with \
         `config: {{ cxl: \"{statement}\" }}`"
    ))
}

/// E309 — combine cxl body has no non-meta emit statements. Unlike
/// Transform (which has pass-through semantics on an Open row), combine
/// always produces a fresh closed row defined entirely by its emits.
fn combine_e309(combine_name: &str, span: Span) -> Diagnostic {
    Diagnostic::error(
        "E309",
        format!(
            "combine {combine_name:?} cxl body has no emit statements; combine requires at \
             least one emit to produce an output row"
        ),
        LabeledSpan::primary(span, String::new()),
    )
    .with_help(
        "add `emit field_name = expr;` statements — combine has no pass-through semantics, \
         so every output field must be emitted explicitly",
    )
}
