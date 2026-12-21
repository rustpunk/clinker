//! Envelope header/footer synthesis compilation and row-type propagation.

use super::schema_cxl::{Authored, CxlSource};
use super::schema_cxl::{input_target, typecheck_cxl};
use crate::config::node_header::CombineHeader;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan};
use cxl::ast::{Expr, Statement};
use cxl::typecheck::{AggregateMode, ColumnMark, QualifiedField, Row, Type, TypedProgram};
use indexmap::IndexMap;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Compile an Envelope node's declarative header/footer synthesis against the
/// body input `Row` (the Envelope's output row, since it does not widen).
///
/// Returns `Some(spec)` when at least one section compiled cleanly; `None` when
/// every declared section failed compilation (all errors already pushed onto
/// `diags`). A section that fails to compile is dropped and its diagnostic is
/// emitted, so a present spec carries only the sections the executor can run.
///
/// # Header sections
///
/// Each field is typechecked in [`AggregateMode::Row`] as a synthetic
/// `emit <field> = <expr>` program (all of a section's fields in one program,
/// so they share the typed side-tables). The header is emitted before any body
/// record streams, so a body-column reference is meaningless — any
/// [`Expr::FieldRef`] / [`Expr::QualifiedFieldRef`] in a header expression is
/// rejected with **E353**.
///
/// # Footer sections
///
/// Each field is typechecked in [`AggregateMode::GroupBy`] with an empty
/// group_by (the per-document grouping is external) and extracted via
/// [`cxl::plan::extract_aggregates`]. Every binding must be in the streaming
/// allow-list — `count` / `sum` / `avg` / `min` / `max`, the O(1)
/// distributive/algebraic set — with a bare-field or `*` argument; a holistic
/// aggregate (`collect`, `any`, `weighted_avg`) or a composed/two-arg argument
/// is rejected with **E354**. Holistic functions that are not CXL functions at
/// all (`median`, `mode`) already fail typechecking as unknown functions.
#[allow(clippy::result_large_err)]
pub(super) fn compile_envelope_synthesis(
    name: &str,
    config: &crate::config::pipeline_node::EnvelopeBody,
    body_row: &Row,
    span: Span,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
    body_file: Option<&str>,
    diags: &mut Vec<Diagnostic>,
) -> Option<crate::plan::envelope_synthesis::EnvelopeSynthesis> {
    use crate::plan::envelope_synthesis::{
        EnvelopeSynthesis, SynthesizedFooterSection, SynthesizedHeaderSection,
    };

    let mut header_sections: Vec<SynthesizedHeaderSection> = Vec::new();
    for (section, fields) in &config.header {
        if let Some(compiled) = compile_header_section(
            name,
            section,
            fields,
            body_row,
            span,
            scoped_vars,
            body_file,
            diags,
        ) {
            header_sections.push(compiled);
        }
    }

    let mut footer_sections: Vec<SynthesizedFooterSection> = Vec::new();
    for (section, fields) in &config.footer {
        if let Some(compiled) = compile_footer_section(
            name,
            section,
            fields,
            body_row,
            span,
            scoped_vars,
            body_file,
            diags,
        ) {
            footer_sections.push(compiled);
        }
    }

    let synthesis = EnvelopeSynthesis {
        header: header_sections,
        footer: footer_sections,
    };
    if synthesis.is_empty() {
        None
    } else {
        Some(synthesis)
    }
}

/// Compile one header section: typecheck all its fields together as a `Row`-mode
/// program, then reject any body-column reference with E353. Returns `None` (and
/// pushes a diagnostic) on a typecheck failure or an E353 rejection.
#[allow(clippy::result_large_err, clippy::too_many_arguments)]
fn compile_header_section(
    name: &str,
    section: &str,
    fields: &IndexMap<String, crate::yaml::CxlSource>,
    body_row: &Row,
    span: Span,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
    body_file: Option<&str>,
    diags: &mut Vec<Diagnostic>,
) -> Option<crate::plan::envelope_synthesis::SynthesizedHeaderSection> {
    use crate::plan::envelope_synthesis::SynthesizedHeaderSection;

    // One synthetic program per section: `emit <field> = <expr>` per field, in
    // declaration order, so they typecheck together and share side-tables.
    let mut program = String::new();
    for (field, expr) in fields {
        program.push_str("emit ");
        program.push_str(field);
        program.push_str(" = ");
        program.push_str(expr.as_ref());
        program.push('\n');
    }

    let typed = match typecheck_cxl(
        name,
        &format!("{name}:header.{section}"),
        CxlSource {
            text: &program,

            authored: Authored::Synthesized,
            body_file,
        },
        body_row,
        AggregateMode::Row,
        span,
        scoped_vars,
    ) {
        Ok(t) => t,
        Err(d) => {
            diags.extend(d);
            return None;
        }
    };

    // Pair each field's typed emit expression by output name. A header field
    // expression that references a body column is rejected: the header is
    // emitted before the body streams, so a body value is not yet knowable.
    let mut field_exprs: Vec<(Box<str>, Expr)> = Vec::new();
    let mut rejected = false;
    cxl::ast::for_each_field_emit(&typed.program.statements, &mut |field, expr| {
        if let Some(bad) = first_body_field_ref(expr) {
            diags.push(
                Diagnostic::error(
                    "E353",
                    format!(
                        "envelope {name:?} header section {section:?} field {field:?} references \
                         body column {bad:?} — the header is emitted before the body streams, so \
                         it may read only $vars / $source / $pipeline / $doc, never a body field"
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(
                    "compute the value from a document-open-knowable input ($vars / $source / \
                     $pipeline / $doc), or move a body-derived value into a footer aggregate",
                ),
            );
            rejected = true;
        }
        field_exprs.push((Box::from(field), expr.clone()));
    });

    if rejected {
        return None;
    }

    Some(SynthesizedHeaderSection {
        section: section.to_string(),
        typed: Arc::new(typed),
        fields: field_exprs,
    })
}

/// The name of the first body-column reference reachable from `expr`, or `None`
/// when the expression reads only document-open-knowable inputs ($-namespaces).
/// A bare [`Expr::FieldRef`] is a body column; a [`Expr::QualifiedFieldRef`]'s
/// dotted path is reported joined. `$source` / `$doc` / `$vars` / `$pipeline`
/// accesses are NOT field references and pass.
fn first_body_field_ref(expr: &Expr) -> Option<String> {
    match expr {
        Expr::FieldRef { name, .. } => Some(name.to_string()),
        Expr::QualifiedFieldRef { parts, .. } => Some(
            parts
                .iter()
                .map(|p| p.as_ref())
                .collect::<Vec<_>>()
                .join("."),
        ),
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            first_body_field_ref(lhs).or_else(|| first_body_field_ref(rhs))
        }
        Expr::Unary { operand, .. } => first_body_field_ref(operand),
        Expr::ArrayLiteral { elements, .. } => elements.iter().find_map(first_body_field_ref),
        Expr::MapLiteral { entries, .. } => entries.iter().find_map(|entry| {
            match &entry.key {
                cxl::ast::MapKey::Computed(key) => first_body_field_ref(key),
                cxl::ast::MapKey::Static(_) => None,
            }
            .or_else(|| first_body_field_ref(&entry.value))
        }),
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => first_body_field_ref(source)
            .or_else(|| first_body_field_ref(item))
            .or_else(|| predicate.as_deref().and_then(first_body_field_ref)),
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => first_body_field_ref(condition)
            .or_else(|| first_body_field_ref(then_branch))
            .or_else(|| else_branch.as_deref().and_then(first_body_field_ref)),
        Expr::IndexAccess {
            receiver, index, ..
        } => first_body_field_ref(receiver).or_else(|| first_body_field_ref(index)),
        Expr::MethodCall { receiver, args, .. } => {
            first_body_field_ref(receiver).or_else(|| args.iter().find_map(first_body_field_ref))
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            args.iter().find_map(first_body_field_ref)
        }
        Expr::Match { subject, arms, .. } => subject
            .as_deref()
            .and_then(first_body_field_ref)
            .or_else(|| {
                arms.iter().find_map(|arm| {
                    first_body_field_ref(&arm.pattern).or_else(|| first_body_field_ref(&arm.body))
                })
            }),
        Expr::Closure { body, .. } => first_body_field_ref(body),
        Expr::Literal { .. }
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
        | Expr::GroupKey { .. } => None,
    }
}

/// Compile one footer section: typecheck its fields as a `GroupBy`-mode program
/// with an empty group_by, extract the aggregates, then reject any binding
/// outside the streaming allow-list (or with a composed argument) with E354.
/// Returns `None` (and pushes a diagnostic) on any failure.
#[allow(clippy::result_large_err, clippy::too_many_arguments)]
fn compile_footer_section(
    name: &str,
    section: &str,
    fields: &IndexMap<String, crate::yaml::CxlSource>,
    body_row: &Row,
    span: Span,
    scoped_vars: &cxl::resolve::ScopedVarsRegistry,
    body_file: Option<&str>,
    diags: &mut Vec<Diagnostic>,
) -> Option<crate::plan::envelope_synthesis::SynthesizedFooterSection> {
    use clinker_record::accumulator::AggregateType;
    use cxl::plan::BindingArg;

    use crate::plan::envelope_synthesis::SynthesizedFooterSection;

    let mut program = String::new();
    for (field, expr) in fields {
        program.push_str("emit ");
        program.push_str(field);
        program.push_str(" = ");
        program.push_str(expr.as_ref());
        program.push('\n');
    }

    let typed = match typecheck_cxl(
        name,
        &format!("{name}:footer.{section}"),
        CxlSource {
            text: &program,

            authored: Authored::Synthesized,
            body_file,
        },
        body_row,
        AggregateMode::GroupBy {
            group_by_fields: HashSet::new(),
        },
        span,
        scoped_vars,
    ) {
        Ok(t) => t,
        Err(d) => {
            diags.extend(d);
            return None;
        }
    };

    let input_schema: Vec<String> = body_row
        .field_names()
        .map(|qf| qf.name.to_string())
        .collect();
    let compiled = match cxl::plan::extract_aggregates(&typed, &[], &input_schema) {
        Ok(c) => c,
        Err(errs) => {
            for e in errs {
                diags.push(Diagnostic::error(
                    "E354",
                    format!(
                        "envelope {name:?} footer section {section:?}: aggregate extraction \
                         failed: {}",
                        e.message
                    ),
                    LabeledSpan::primary(span, String::new()),
                ));
            }
            return None;
        }
    };

    // Every binding must be a streaming distributive/algebraic aggregate over a
    // bare field or `*`. Holistic / non-O(1) aggregates and composed (multi-arg
    // or expression) arguments are not supported by the streaming footer fold.
    let mut rejected = false;
    for binding in &compiled.bindings {
        let allowed_type = matches!(
            binding.acc_type,
            AggregateType::Count { .. }
                | AggregateType::Sum
                | AggregateType::Avg
                | AggregateType::Min
                | AggregateType::Max
        );
        if !allowed_type {
            diags.push(
                Diagnostic::error(
                    "E354",
                    format!(
                        "envelope {name:?} footer section {section:?} uses aggregate {} \
                         ({:?}), which is not a streaming footer aggregate — a footer fold \
                         supports only count / sum / avg / min / max",
                        binding.output_name, binding.acc_type
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(
                    "rewrite the footer with a count / sum / avg / min / max aggregate, or \
                     compute a holistic value in an upstream Aggregate node",
                ),
            );
            rejected = true;
            continue;
        }
        if !matches!(binding.arg, BindingArg::Field(_) | BindingArg::Wildcard) {
            diags.push(
                Diagnostic::error(
                    "E354",
                    format!(
                        "envelope {name:?} footer section {section:?} aggregate {} takes a \
                         composed or multi-argument expression — a footer fold supports only a \
                         bare field or `*` argument (count() / count(*) / sum(amount) / min(x))",
                        binding.output_name
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(
                    "project the composed value in an upstream Transform, then aggregate the \
                     resulting bare column in the footer",
                ),
            );
            rejected = true;
        }
    }

    if rejected {
        return None;
    }

    Some(SynthesizedFooterSection {
        section: section.to_string(),
        compiled: Arc::new(compiled),
    })
}

/// Propagate an upstream row through a Transform node: start with all
/// upstream fields, then append (or overwrite) one entry per `emit`
/// statement. Output field names come from the `emit name = expr` LHS
/// and are always bare (`QualifiedField::bare`). Preserves the upstream
/// tail (Closed / Open) so pass-through semantics propagate across
/// Transform boundaries. A column a composition port carried in keeps its
/// mark unless the Transform writes it, which makes it the body's own.
pub(super) fn propagate_row(upstream: &Row, typed: &TypedProgram) -> Row {
    let mut out = upstream.declared_map().clone();
    let mut written: Vec<QualifiedField> = Vec::new();
    cxl::ast::for_each_field_emit(&typed.program.statements, &mut |name, expr| {
        let emit_type = typed
            .types
            .get(expr.node_id().0 as usize)
            .and_then(|t| t.clone())
            .unwrap_or(Type::Any);
        out.insert(QualifiedField::bare(name), emit_type);
        written.push(QualifiedField::bare(name));
    });
    let mut row = Row::from_parts(out, upstream.declared_span, upstream.tail.clone());
    row.inherit_marks(upstream, |field| !written.contains(field));
    for field in written {
        row.mark(field, ColumnMark::Own);
    }
    row
}

/// Propagate the authored multi-value declaration through one Transform.
///
/// Transform evaluation starts from the incoming record and overwrites fields
/// named by `emit`. Only a direct field reference (or a chain of top-level
/// `let` aliases ending at one) preserves the declaration. Every expression
/// that constructs or computes a value revokes it, even when its inferred CXL
/// type is `array`: runtime type alone cannot distinguish an intentional
/// schema-declared repeated field from `match: collect`, an array literal, or
/// a value routed into the wrong column.
pub(super) fn propagate_transform_declared_multiple(
    incoming: &BTreeSet<String>,
    typed: &TypedProgram,
) -> BTreeSet<String> {
    fn is_direct_alias(
        expr: &Expr,
        incoming: &BTreeSet<String>,
        let_aliases: &[bool],
        typed: &TypedProgram,
    ) -> bool {
        let Expr::FieldRef { node_id, name, .. } = expr else {
            return false;
        };
        match typed
            .bindings
            .get(node_id.0 as usize)
            .and_then(Option::as_ref)
        {
            Some(cxl::resolve::ResolvedBinding::Field(_)) => incoming.contains(name.as_ref()),
            Some(cxl::resolve::ResolvedBinding::LetVar(index)) => {
                let_aliases.get(*index).copied().unwrap_or(false)
            }
            _ => false,
        }
    }

    fn revoke_nested_emits(statements: &[Statement], output: &mut BTreeSet<String>) {
        cxl::ast::for_each_field_emit(statements, &mut |name, _| {
            output.remove(name);
        });
    }

    let mut output = incoming.clone();
    let mut let_aliases = Vec::new();
    for statement in &typed.program.statements {
        match statement {
            Statement::Let { expr, .. } => {
                let_aliases.push(is_direct_alias(expr, incoming, &let_aliases, typed));
            }
            Statement::Emit {
                name,
                expr,
                target: cxl::ast::EmitTarget::Field,
                ..
            } => {
                if is_direct_alias(expr, incoming, &let_aliases, typed) {
                    output.insert(name.to_string());
                } else {
                    output.remove(name.as_ref());
                }
            }
            Statement::EmitEach { body, .. } | Statement::ExplodeOuter { body, .. } => {
                // Fan-out bindings change value identity and may overwrite an
                // otherwise pass-through field. Revoke every nested emit
                // rather than authorizing one from its inferred array type.
                revoke_nested_emits(body, &mut output);
            }
            _ => {}
        }
    }
    output
}

/// Propagate declarations through a Combine body without treating the
/// `match: collect` result or any computed array as schema authorization.
/// Combine outputs are projection-only, so unlike Transform this starts empty
/// and admits only direct qualified aliases from an input whose contract names
/// the referenced field.
pub(super) fn propagate_combine_declared_multiple(
    header: &CombineHeader,
    declared_multiple_by_name: &HashMap<String, BTreeSet<String>>,
    typed: &TypedProgram,
) -> BTreeSet<String> {
    fn is_direct_alias(
        expr: &Expr,
        header: &CombineHeader,
        declared_multiple_by_name: &HashMap<String, BTreeSet<String>>,
        let_aliases: &[bool],
        typed: &TypedProgram,
    ) -> bool {
        match expr {
            Expr::QualifiedFieldRef { parts, .. } if parts.len() == 2 => {
                let Some(input) = header.input.get(parts[0].as_ref()) else {
                    return false;
                };
                declared_multiple_by_name
                    .get(input_target(&input.value))
                    .is_some_and(|fields| fields.contains(parts[1].as_ref()))
            }
            Expr::FieldRef { node_id, .. } => match typed
                .bindings
                .get(node_id.0 as usize)
                .and_then(Option::as_ref)
            {
                Some(cxl::resolve::ResolvedBinding::LetVar(index)) => {
                    let_aliases.get(*index).copied().unwrap_or(false)
                }
                _ => false,
            },
            _ => false,
        }
    }

    let mut output = BTreeSet::new();
    let mut let_aliases = Vec::new();
    for statement in &typed.program.statements {
        match statement {
            Statement::Let { expr, .. } => let_aliases.push(is_direct_alias(
                expr,
                header,
                declared_multiple_by_name,
                &let_aliases,
                typed,
            )),
            Statement::Emit {
                name,
                expr,
                target: cxl::ast::EmitTarget::Field,
                ..
            } => {
                if is_direct_alias(expr, header, declared_multiple_by_name, &let_aliases, typed) {
                    output.insert(name.to_string());
                }
            }
            // Fan-out emits are not direct Combine aliases; they construct a
            // different record stream and therefore cannot authorize arrays.
            Statement::EmitEach { .. } | Statement::ExplodeOuter { .. } => {}
            _ => {}
        }
    }
    output
}

/// Propagate an upstream row through an Aggregate node: start with the
/// `group_by` fields (typed against upstream), then append one entry
/// per `emit` statement. All output fields are bare.
///
/// When the aggregate's `group_by` omits any source-CK field visible
/// upstream (relaxed mode), the row gains one synthetic
/// `$ck.aggregate.<aggregate_name>` column carrying the aggregator's
/// in-memory group index. The schema-widening pass at the planner
/// stage stamps the same column on the lowered `output_schema`; this
/// addition keeps bind_schema's typed output row in sync so
/// downstream Transform / Combine bind passes see the synthetic
/// column and propagate it forward.
pub(super) fn propagate_aggregate(
    aggregate_name: &str,
    group_by: &[String],
    upstream: &Row,
    typed: &TypedProgram,
) -> Row {
    let mut out: IndexMap<QualifiedField, Type> = IndexMap::new();
    for gb in group_by {
        let t = match upstream.lookup(gb) {
            cxl::typecheck::ColumnLookup::Declared(ty) => ty.clone(),
            _ => Type::Any,
        };
        out.insert(QualifiedField::bare(gb.as_str()), t);
    }
    // `extract_aggregates` rejects `emit each` inside an aggregate body
    // because finalize emits one record per group and a fan-out's
    // cardinality cannot collapse onto a single group key. The walker
    // here still recurses so the typed `output_row` stays coherent with
    // every other emit-name collector — the rejection diagnostic
    // supersedes whatever schema this produces.
    let mut written: Vec<QualifiedField> = Vec::new();
    cxl::ast::for_each_field_emit(&typed.program.statements, &mut |name, expr| {
        let emit_type = typed
            .types
            .get(expr.node_id().0 as usize)
            .and_then(|t| t.clone())
            .unwrap_or(Type::Any);
        out.insert(QualifiedField::bare(name), emit_type);
        written.push(QualifiedField::bare(name));
    });
    // Detect relaxed mode by walking the upstream row for `$ck.<field>`
    // shadow columns whose source field is missing from `group_by`.
    // Mirror the lattice rule the planner applies post-bind in
    // `compute_one`'s Aggregate arm — both must agree on which
    // aggregates are relaxed so the typed output row, the lowered
    // `output_schema`, and the runtime stamp stay coherent.
    let mut omits_any_source_ck = false;
    for (qf, _) in upstream.fields() {
        let col = qf.name.as_ref();
        if let Some(field) = col.strip_prefix("$ck.")
            && !field.starts_with("aggregate.")
            && !group_by.iter().any(|gb| gb == field)
        {
            omits_any_source_ck = true;
            break;
        }
    }
    if omits_any_source_ck {
        out.insert(
            QualifiedField::bare(format!("$ck.aggregate.{aggregate_name}").as_str()),
            Type::Int,
        );
    }
    // Carry the `$widened` sidecar column through aggregation when the
    // upstream row has it. The aggregator's `finalize_group_inner`
    // initializes values to `Value::Null` for any slot not covered by
    // group_by stamping or an emit, so the post-aggregate `$widened`
    // is always `Value::Null` — the per-row map payload has no
    // canonical reduction semantic, and unioning maps across N input
    // rows would produce arbitrary key collisions. Users who need an
    // unmapped field at the aggregate output should add it to
    // `group_by` or emit it explicitly via an aggregate function.
    // The slot itself stays on the schema (engine-stamped) so
    // downstream `include_unmapped: true` projections, dispatch
    // canonicalize invariants, and composition body propagation all
    // see a stable column shape across the aggregate boundary.
    if upstream.has_field(crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN) {
        out.insert(
            QualifiedField::bare(crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN),
            Type::Any,
        );
    }
    let mut row = Row::from_parts(out, upstream.declared_span, upstream.tail.clone());
    // A group key holds the caller's value; an emitted column and the
    // engine's own columns are the body's.
    row.inherit_marks(upstream, |field| {
        group_by.iter().any(|gb| gb == field.name.as_ref()) && !written.contains(field)
    });
    let own: Vec<QualifiedField> = row
        .field_names()
        .filter(|field| written.contains(field) || field.name.starts_with('$'))
        .cloned()
        .collect();
    for field in own {
        row.mark(field, ColumnMark::Own);
    }
    row
}

// ─── Combine arm (Phase Combine C.1.1 + C.1.2 + C.1.3) ──────────────
