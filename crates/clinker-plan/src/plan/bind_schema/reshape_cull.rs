//! Schema binding and CXL rule typechecking for `Reshape` and `Cull` nodes.

use super::CompileArtifacts;
use super::composition::refuse_undeclared_names;
use super::schema_cxl::{Authored, CxlSource, ProgramText};
use super::schema_cxl::{CxlTypecheckCtx, typecheck_cxl, typecheck_parsed_program};
use super::validation::synthetic_typed_program;
use crate::config::pipeline_node::{CopyFrom, CullBody, ReshapeBody};
use crate::config::sort::{OrderField, OrderingSite};
use crate::plan::PlanNodeId;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan, QuoteName};
use cxl::ast::{Expr, Statement};
use cxl::typecheck::{AggregateMode, ColumnMark, QualifiedField, Row, Type, TypedProgram};
use std::collections::HashMap;
use std::sync::Arc;

/// Borrowed inputs for binding one `PipelineNode::Reshape`.
///
/// Bundles the read-only node identity (name/config/upstream/span/vars)
/// so `bind_reshape` keeps only the mutable sinks (diags/artifacts/schema
/// map) as loose parameters, mirroring `CombineNodeBinding`.
pub(super) struct ReshapeNodeBinding<'a> {
    pub(super) name: &'a str,
    pub(super) config: &'a ReshapeBody,
    pub(super) upstream: &'a Row,
    pub(super) span: Span,
    pub(super) scoped_vars: &'a cxl::resolve::ScopedVarsRegistry,
    /// This reshape's stable [`PlanNodeId`], resolved from the bind walk's
    /// scope name→id map. Keys the `typed` table entry so a reshape named
    /// the same in two composition scopes does not collide.
    pub(super) id: PlanNodeId,
    /// Workspace-relative author path of the composition body being bound.
    pub(super) body_file: Option<&'a str>,
}

/// Bind a `PipelineNode::Reshape`: validate `partition_by` against the
/// upstream schema, typecheck each rule's `when` / `set` / `overrides`
/// CXL against that schema, enforce the group-identity and synthesis
/// invariants, and publish the audit-widened output row.
///
/// Validation enforced here (structural checks use code E200; a rule
/// expression's own CXL compilation uses E202/E203/E200 by failure class):
/// - every `partition_by` and `order_by` field exists upstream;
/// - no `order_by` field writes `null_order: drop` (the list only orders
///   the rows of a group); the validated placement-only list goes to
///   `artifacts.group_order_by`;
/// - each rule's `when` predicate and every `set` / `overrides` value
///   expression typechecks against the upstream row;
/// - `set` targets must already exist upstream (Reshape mutates, it does
///   not widen the user schema) and must not be a `partition_by` field or
///   an engine-stamped `$`-namespaced column — group identity must
///   survive Reshape;
/// - `overrides` targets must already exist upstream in both copy modes;
/// - `copy_from: none` requires every upstream column to appear in
///   `overrides`, so a synthesized row is never silently all-null;
/// - no rule fragment references `$doc` document context, which the
///   per-group spill round-trip cannot preserve.
///
/// `partition_by` carries no arity rule: an empty list is the degenerate
/// key every record shares, which groups the whole input at once.
pub(super) fn bind_reshape(
    node: &ReshapeNodeBinding<'_>,
    diags: &mut Vec<Diagnostic>,
    artifacts: &mut CompileArtifacts,
    schema_by_name: &mut HashMap<String, Row>,
) {
    let &ReshapeNodeBinding {
        name,
        config,
        upstream,
        span,
        scoped_vars,
        id,
        body_file,
    } = node;
    let mut ok = true;

    // Every column a Reshape names outside CXL must be one the body may name.
    // A `set` target and an override name count: both require the column to
    // exist, and every row the rule does not touch keeps the caller's value,
    // so a body writing one still depends on the caller having it.
    let mut named: Vec<&str> = Vec::new();
    named.extend(config.partition_by.iter().map(String::as_str));
    named.extend(config.order_by.iter().map(|sf| sf.field.as_str()));
    for rule in &config.rules {
        if let Some(mutate) = &rule.mutate {
            named.extend(mutate.set.keys().map(String::as_str));
        }
        if let Some(synth) = &rule.synthesize {
            named.extend(synth.overrides.keys().map(String::as_str));
        }
    }
    if refuse_undeclared_names(upstream, name, named, span, body_file, diags) {
        return;
    }

    // `partition_by` fields must exist upstream.
    for pk in &config.partition_by {
        if !upstream.has_field(pk) {
            diags.push(
                Diagnostic::error(
                    "E200",
                    format!(
                        "reshape {name:?}: partition_by field {pk:?} is not present in the \
                         upstream schema"
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(
                    "declare the column in the source's `schema:` block or emit it from an \
                     upstream transform",
                ),
            );
            ok = false;
        }
    }

    // `order_by` fields must exist upstream, and only place nulls.
    let mut order_by = Vec::with_capacity(config.order_by.len());
    for sf in &config.order_by {
        if !upstream.has_field(&sf.field) {
            diags.push(Diagnostic::error(
                "E200",
                format!(
                    "reshape {name:?}: order_by field {:?} is not present in the upstream schema",
                    sf.field
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            ok = false;
        }
        match OrderField::from_authored(sf.clone(), OrderingSite::GroupOrderBy) {
            Ok(field) => order_by.push(field),
            Err(refused) => {
                diags.push(Diagnostic::error(
                    "E200",
                    format!("reshape {}: {refused}", name.quoted_name()),
                    LabeledSpan::primary(span, String::new()),
                ));
                ok = false;
            }
        }
    }

    // Per-rule typechecked CXL programs, assembled into the on-node
    // `CompiledReshapeRule` set that lowering stamps onto the node. Built
    // only when every fragment typechecks (a single failure sets `ok =
    // false`); the partially-built vec is consumed only on the `ok` path
    // below, so the node is never lowered with a short rule set.
    let mut compiled_rules: Vec<crate::plan::execution::CompiledReshapeRule> =
        Vec::with_capacity(config.rules.len());
    // The same typed programs paired with a fragment label, retained so the
    // `$doc` envelope-reference guard below can walk them once every per-rule
    // typecheck has run. `label` names the rule fragment for the diagnostic.
    let mut guard_fragments: Vec<(String, Arc<TypedProgram>)> = Vec::new();

    // Per-rule predicate + assignment typechecks and invariants.
    for rule in &config.rules {
        // `when` predicate compiles as a row filter.
        let when_src = format!("filter {}", rule.when.source);
        let when_prog = match typecheck_cxl(
            name,
            &format!("{name}:{}:when", rule.name),
            CxlSource {
                text: &when_src,

                authored: Authored::Expression {
                    key: "when",
                    text: &rule.when.source,
                    at: "filter ".len(),
                },
                body_file,
            },
            upstream,
            AggregateMode::Row,
            span,
            scoped_vars,
        ) {
            Ok(typed) => {
                let prog = Arc::new(typed);
                guard_fragments.push((format!("rule {:?} `when`", rule.name), Arc::clone(&prog)));
                Some(prog)
            }
            Err(d) => {
                diags.extend(d);
                ok = false;
                None
            }
        };

        let mut set: Vec<(String, Arc<TypedProgram>)> = Vec::new();
        if let Some(mutate) = &rule.mutate {
            for (field, value) in &mutate.set {
                // Group identity must survive Reshape: a `set` cannot
                // target a partition key or an engine-stamped column.
                if config.partition_by.iter().any(|p| p == field) {
                    diags.push(
                        Diagnostic::error(
                            "E200",
                            format!(
                                "reshape {name:?} rule {:?}: mutate.set may not write \
                                 partition_by field {field:?} — group identity must survive \
                                 Reshape",
                                rule.name
                            ),
                            LabeledSpan::primary(span, String::new()),
                        )
                        .with_help("drop this assignment, or partition on a different field"),
                    );
                    ok = false;
                } else if field.starts_with('$') {
                    diags.push(Diagnostic::error(
                        "E200",
                        format!(
                            "reshape {name:?} rule {:?}: mutate.set may not write the \
                             engine-stamped column {field:?}",
                            rule.name
                        ),
                        LabeledSpan::primary(span, String::new()),
                    ));
                    ok = false;
                } else if !upstream.has_field(field) {
                    diags.push(
                        Diagnostic::error(
                            "E200",
                            format!(
                                "reshape {name:?} rule {:?}: mutate.set target {field:?} is not \
                                 present in the upstream schema — Reshape mutates existing \
                                 columns, it does not add new ones",
                                rule.name
                            ),
                            LabeledSpan::primary(span, String::new()),
                        )
                        .with_help("emit the column from an upstream transform first"),
                    );
                    ok = false;
                }
                let assignment = format!("emit {field} = ");
                match typecheck_cxl(
                    name,
                    &format!("{name}:{}:set.{field}", rule.name),
                    CxlSource {
                        text: &format!("{assignment}{}", value.source),

                        authored: Authored::Expression {
                            key: field,
                            text: &value.source,
                            at: assignment.len(),
                        },
                        body_file,
                    },
                    upstream,
                    AggregateMode::Row,
                    span,
                    scoped_vars,
                ) {
                    Ok(typed) => {
                        let prog = Arc::new(typed);
                        guard_fragments.push((
                            format!("rule {:?} `mutate.set.{field}`", rule.name),
                            Arc::clone(&prog),
                        ));
                        set.push((field.clone(), prog));
                    }
                    Err(d) => {
                        diags.extend(d);
                        ok = false;
                    }
                }
            }
        }

        let compiled_synth = if let Some(synth) = &rule.synthesize {
            // `copy_from: none` requires every upstream user column to be
            // supplied by `overrides`, so a synthesized row is never
            // silently all-null.
            if synth.copy_from == CopyFrom::None {
                for (qf, _) in upstream.fields() {
                    let col = qf.name.as_ref();
                    // Engine columns are the engine's to fill. A column a
                    // composition port carries undeclared is not the body's
                    // to name, so it cannot be overridden; a synthesized row
                    // leaves it empty, as it did before a body bound against
                    // the caller's row.
                    if col.starts_with('$') || upstream.undeclared_carried(col).is_some() {
                        continue;
                    }
                    if !synth.overrides.keys().any(|k| k == col) {
                        diags.push(
                            Diagnostic::error(
                                "E200",
                                format!(
                                    "reshape {name:?} rule {:?}: synthesize with \
                                     `copy_from: none` must override every column, but {col:?} \
                                     is missing from `overrides`",
                                    rule.name
                                ),
                                LabeledSpan::primary(span, String::new()),
                            )
                            .with_help(
                                "add the column to `overrides`, or use `copy_from: trigger` to \
                                 inherit the trigger row's values",
                            ),
                        );
                        ok = false;
                    }
                }
            }
            let mut overrides: Vec<(String, Arc<TypedProgram>)> = Vec::new();
            for (field, value) in &synth.overrides {
                // A standalone emit can introduce a field, but synthesized
                // rows have exactly the same slots as the original rows.
                if !upstream.has_field(field) {
                    diags.push(
                        Diagnostic::error(
                            "E200",
                            format!(
                                "reshape {name:?} rule {:?}: synthesize.overrides target {field:?} \
                                 must identify one column in the upstream schema",
                                rule.name
                            ),
                            LabeledSpan::primary(span, String::new()),
                        )
                        .with_help("emit the column from an upstream transform first"),
                    );
                    ok = false;
                    continue;
                }
                let assignment = format!("emit {field} = ");
                match typecheck_cxl(
                    name,
                    &format!("{name}:{}:override.{field}", rule.name),
                    CxlSource {
                        text: &format!("{assignment}{}", value.source),

                        authored: Authored::Expression {
                            key: field,
                            text: &value.source,
                            at: assignment.len(),
                        },
                        body_file,
                    },
                    upstream,
                    AggregateMode::Row,
                    span,
                    scoped_vars,
                ) {
                    Ok(typed) => {
                        let prog = Arc::new(typed);
                        guard_fragments.push((
                            format!("rule {:?} `synthesize.overrides.{field}`", rule.name),
                            Arc::clone(&prog),
                        ));
                        overrides.push((field.clone(), prog));
                    }
                    Err(d) => {
                        diags.extend(d);
                        ok = false;
                    }
                }
            }
            Some(crate::plan::execution::CompiledReshapeSynth {
                copy_from: synth.copy_from,
                overrides,
            })
        } else {
            None
        };

        // Assemble the rule only when its `when` typechecked. On any fragment
        // failure `ok` is already false, so a partial `compiled_rules` is
        // never consumed — the node is not lowered.
        if let Some(when) = when_prog {
            compiled_rules.push(crate::plan::execution::CompiledReshapeRule {
                name: rule.name.clone(),
                when,
                set,
                synth: compiled_synth,
            });
        }
    }

    // Reject `$doc` envelope references in any rule fragment. Reshape spills
    // its per-group input records to disk under memory pressure and re-runs
    // the rules on reload, but the spill envelope does not carry document
    // context — a reloaded record resolves `$doc.*` to null, so a rule that
    // reads `$doc` would produce output that depends on whether the group
    // spilled (i.e. on the memory budget). Rather than silently differ, fail
    // loud here until envelope context survives the spill round-trip.
    if ok {
        // Reshape rule fragments carry no scope ambiguity (they are
        // labels within one node's rule set), so attribute by the bare
        // label `String`.
        let programs: Vec<(String, &TypedProgram)> = guard_fragments
            .iter()
            .map(|(label, typed)| (label.clone(), typed.as_ref()))
            .collect();
        let doc_paths = cxl::analyzer::doc_paths::collect_doc_paths(&programs);
        // Any `$doc` reference disqualifies the rule — both statically-resolved
        // paths (`by_node`) and accesses whose index could not be resolved
        // (`unresolvable`, e.g. a computed index). The first fragment label, in
        // deterministic order, names the offender.
        let referencing_fragment = doc_paths
            .by_node
            .values()
            .flat_map(|labels| labels.iter())
            .map(String::as_str)
            .chain(
                doc_paths
                    .unresolvable
                    .iter()
                    .map(|(label, _)| label.as_str()),
            )
            .min();
        if let Some(first_label) = referencing_fragment {
            diags.push(
                Diagnostic::error(
                    "E200",
                    format!(
                        "reshape {name:?}: {first_label} references `$doc` document context, \
                         which Reshape rules cannot use yet — Reshape spills per-group state to \
                         disk under memory pressure and the spill round-trip does not preserve \
                         envelope context, so a `$doc` reference would resolve differently for a \
                         spilled group. This is a current limitation."
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(
                    "move the `$doc` lookup into an upstream Transform that copies the value into \
                     a record column, then reference that column in the Reshape rule",
                ),
            );
            ok = false;
        }
    }

    if !ok {
        return;
    }

    // Output row = upstream columns ++ the three `$meta.*` audit columns
    // Reshape stamps on every output record.
    let mut declared = upstream.declared_map().clone();
    use crate::config::pipeline_node::{
        RESHAPE_MUTATED_BY_COLUMN, RESHAPE_SYNTHESIZED_BY_COLUMN, RESHAPE_SYNTHETIC_COLUMN,
    };
    declared.insert(QualifiedField::bare(RESHAPE_SYNTHETIC_COLUMN), Type::Bool);
    declared.insert(
        QualifiedField::bare(RESHAPE_SYNTHESIZED_BY_COLUMN),
        Type::String,
    );
    declared.insert(
        QualifiedField::bare(RESHAPE_MUTATED_BY_COLUMN),
        Type::String,
    );
    let mut out = Row::from_parts(declared, upstream.declared_span, upstream.tail.clone());
    // A `set` or override keeps the caller's value on every row its rule does
    // not touch, so a carried column stays the caller's through Reshape. The
    // audit columns are the engine's.
    out.inherit_marks(upstream, |_| true);
    for audit in [
        RESHAPE_SYNTHETIC_COLUMN,
        RESHAPE_SYNTHESIZED_BY_COLUMN,
        RESHAPE_MUTATED_BY_COLUMN,
    ] {
        out.mark(QualifiedField::bare(audit), ColumnMark::Own);
    }
    schema_by_name.insert(name.to_string(), out.clone());
    // Bind→lowering handoff: lowering stamps these onto
    // `PlanNode::Reshape.compiled_rules`. Every rule is present here (each
    // rule's `when` typechecked, else `ok` was false and we returned above).
    artifacts
        .reshape_compiled
        .insert(id, Arc::new(compiled_rules));
    artifacts.group_order_by.insert(id, order_by);
    artifacts.typed_insert(id, Arc::new(synthetic_typed_program(out)));
}

/// Borrowed inputs for binding one `PipelineNode::Cull`.
///
/// Bundles the read-only node identity (name/config/upstream/span/vars)
/// so `bind_cull` keeps only the mutable sinks (diags/artifacts/schema
/// map) as loose parameters, mirroring `ReshapeNodeBinding`.
pub(super) struct CullNodeBinding<'a> {
    pub(super) name: &'a str,
    pub(super) config: &'a CullBody,
    pub(super) upstream: &'a Row,
    pub(super) span: Span,
    pub(super) scoped_vars: &'a cxl::resolve::ScopedVarsRegistry,
    /// This cull's stable [`PlanNodeId`], resolved from the bind walk's
    /// scope name→id map. Keys the `typed` table entry so a cull named the
    /// same in two composition scopes does not collide.
    pub(super) id: PlanNodeId,
    /// Workspace-relative author path of the composition body being bound.
    pub(super) body_file: Option<&'a str>,
}

/// Bind a `PipelineNode::Cull`: validate `partition_by` / `order_by`
/// against the upstream schema, typecheck each rule's `drop_group_when`
/// predicate in aggregate context, validate the `removed_to` port name,
/// and publish the (unchanged) upstream row as the node's output.
///
/// Validation enforced here (structural checks use code E200; a rule
/// predicate's own CXL compilation uses E202/E203/E200 by failure class):
/// - every `partition_by` and `order_by` field exists upstream;
/// - no `order_by` field writes `null_order: drop` (the list only orders
///   the rows of a group); the validated placement-only list goes to
///   `artifacts.group_order_by`;
/// - at least one removal rule is declared;
/// - each rule's `drop_group_when` predicate typechecks against the
///   upstream row in aggregate context (group-by = `partition_by`), so a
///   group-level predicate like `count(*) > 100` is well-formed;
/// - `removed_to` is non-empty and is not the node's own name (the main
///   output port), so the two output ports are distinguishable.
///
/// `partition_by` carries no arity rule: an empty list is the degenerate
/// key every record shares, which groups the whole input at once.
///
/// Cull does not widen: both the main and `removed_to` output ports carry
/// the unchanged upstream row, so the bound output schema equals upstream.
pub(super) fn bind_cull(
    node: &CullNodeBinding<'_>,
    diags: &mut Vec<Diagnostic>,
    artifacts: &mut CompileArtifacts,
    schema_by_name: &mut HashMap<String, Row>,
) {
    let &CullNodeBinding {
        name,
        config,
        upstream,
        span,
        scoped_vars,
        id,
        body_file,
    } = node;
    let mut ok = true;

    let named = config
        .partition_by
        .iter()
        .map(String::as_str)
        .chain(config.order_by.iter().map(|sf| sf.field.as_str()));
    if refuse_undeclared_names(upstream, name, named, span, body_file, diags) {
        return;
    }

    // `partition_by` fields must exist upstream.
    for pk in &config.partition_by {
        if !upstream.has_field(pk) {
            diags.push(
                Diagnostic::error(
                    "E200",
                    format!(
                        "cull {name:?}: partition_by field {pk:?} is not present in the \
                         upstream schema"
                    ),
                    LabeledSpan::primary(span, String::new()),
                )
                .with_help(
                    "declare the column in the source's `schema:` block or emit it from an \
                     upstream transform",
                ),
            );
            ok = false;
        }
    }

    // `order_by` fields must exist upstream, and only place nulls.
    let mut order_by = Vec::with_capacity(config.order_by.len());
    for sf in &config.order_by {
        if !upstream.has_field(&sf.field) {
            diags.push(Diagnostic::error(
                "E200",
                format!(
                    "cull {name:?}: order_by field {:?} is not present in the upstream schema",
                    sf.field
                ),
                LabeledSpan::primary(span, String::new()),
            ));
            ok = false;
        }
        match OrderField::from_authored(sf.clone(), OrderingSite::GroupOrderBy) {
            Ok(field) => order_by.push(field),
            Err(refused) => {
                diags.push(Diagnostic::error(
                    "E200",
                    format!("cull {}: {refused}", name.quoted_name()),
                    LabeledSpan::primary(span, String::new()),
                ));
                ok = false;
            }
        }
    }

    // `removed_to` names a distinct side-output port. An empty name has
    // no resolvable edge, and reusing the node's own name would collide
    // the side-output port with the main output, so both are rejected.
    if config.removed_to.trim().is_empty() {
        diags.push(
            Diagnostic::error(
                "E200",
                format!("cull {name:?}: removed_to must name a non-empty side-output port"),
                LabeledSpan::primary(span, String::new()),
            )
            .with_help(
                "set `removed_to:` to the port name downstream nodes draw removed rows from",
            ),
        );
        ok = false;
    } else if config.removed_to == name {
        diags.push(
            Diagnostic::error(
                "E200",
                format!(
                    "cull {name:?}: removed_to {:?} collides with the node's own name (the main \
                     output port) — the two output ports must be distinguishable",
                    config.removed_to
                ),
                LabeledSpan::primary(span, String::new()),
            )
            .with_help("rename `removed_to:` to a distinct port name"),
        );
        ok = false;
    }

    // A Cull with no removal rule never removes anything — it is a no-op
    // operator with two ports, almost certainly an authoring mistake. Reject
    // it rather than silently route every record to the main port.
    if config.rules.is_empty() {
        diags.push(
            Diagnostic::error(
                "E200",
                format!("cull {name:?}: rules must contain at least one removal rule"),
                LabeledSpan::primary(span, String::new()),
            )
            .with_help(
                "add a rule with a `drop_group_when:` predicate, or remove the Cull node entirely",
            ),
        );
        ok = false;
    }

    if !ok {
        return;
    }

    // Unlike `bind_reshape`, Cull has no `$doc` envelope-reference guard, and
    // that asymmetry is intentional: Cull folds the decision aggregate over
    // the live drained input at the START of dispatch — before any group-buffer
    // spill — with each record's intact document context, and never
    // re-evaluates the predicate after a spill. So a `$doc` reference in
    // `drop_group_when` resolves deterministically. (Reshape needs the guard
    // because it re-runs its rules at finalize, after a spill that drops `$doc`
    // context.) If Cull's decision aggregate is ever allowed to spill, mirror
    // Reshape's guard here.

    // Build the decision program the runtime evaluates per group: a group is
    // removed when ANY rule's `drop_group_when` holds, so the decision is the
    // OR of every rule's predicate emitted to `CULL_DROP_DECISION_COLUMN`. The
    // aggregates (`count`, `sum`, …) sit directly in the emit body, where
    // `extract_aggregates` folds them at lowering.
    //
    // Each rule is parsed on its own — as an `emit __cull_pred = <predicate>`
    // program — and the parsed predicate expressions are OR-combined at the
    // AST level rather than by joining rule source strings into one `(r1) or
    // (r2)` line. Per-rule parsing keeps a trailing `#` line-comment (which
    // runs to end-of-line) scoped to its own rule instead of swallowing the
    // following disjuncts and the closing paren, which a single joined source
    // line cannot do. Each rule's node ids are relocated into a dense,
    // collision-free span so the resolver/typechecker side-tables (indexed by
    // `NodeId`) stay consistent; the OR-chain and wrapping emit mint fresh ids
    // above every relocated rule. Each rule's byte-offset spans are likewise
    // rebased from its parse-wrapper coordinates into `decision_src` — the
    // reconstructed one-line source stamped on the typed program — so a
    // runtime eval-error caret (whose offsets are relative to that stamped
    // source) underlines the failing rule's text rather than an off-by-prefix
    // slice. Lowering runs `extract_aggregates` over the result and stamps it
    // onto `PlanNode::Cull.compiled`/`.typed`. `rules` is non-empty (rejected
    // above).
    let agg_mode = AggregateMode::GroupBy {
        group_by_fields: config.partition_by.iter().cloned().collect(),
    };

    // Build the decision source as the rules are parsed, so it is the single
    // coordinate space every predicate's spans rebase into. It is stamped as
    // the typed program's display source (eval-error / explain rendering) and
    // is never re-parsed, so a rule's `#` comment inside it is inert. Each
    // rule is parenthesized and joined by ` or `, matching the AST-level
    // OR-fold below.
    let mut decision_src = format!(
        "emit {} = ",
        crate::config::pipeline_node::CULL_DROP_DECISION_COLUMN
    );
    let mut disjuncts: Vec<Expr> = Vec::with_capacity(config.rules.len());
    let mut next_id: u32 = 0;
    let mut parse_failed = false;
    for (i, rule) in config.rules.iter().enumerate() {
        if i > 0 {
            decision_src.push_str(" or ");
        }
        decision_src.push('(');
        // Byte offset where this rule's source text begins in `decision_src`
        // (just past the opening paren) — the target coordinate the parsed
        // predicate's spans rebase onto.
        let source_start = decision_src.len() as u32;
        decision_src.push_str(&rule.drop_group_when.source);
        decision_src.push(')');

        match parse_cull_rule_predicate(
            &format!("{name}:{}:drop_group_when", rule.name),
            &rule.drop_group_when.source,
            next_id,
            span,
        ) {
            Ok((mut predicate, node_count)) => {
                // The predicate's spans are relative to a source beginning
                // right after `CULL_RULE_PARSE_PREFIX`; shift them so they
                // index `decision_src` instead. `source_start` is always past
                // that prefix (the decision prefix is strictly longer), so the
                // delta is non-negative.
                let delta = source_start - CULL_RULE_PARSE_PREFIX.len() as u32;
                cxl::ast::rebase_expr_spans(&mut predicate, delta);
                disjuncts.push(predicate);
                next_id += node_count;
            }
            Err(d) => {
                diags.push(d);
                parse_failed = true;
            }
        }
    }
    if parse_failed {
        return;
    }

    // OR-fold the parsed rule predicates left-to-right, minting one fresh
    // `NodeId` per inserted `or`. A single-rule Cull needs no `or`: its lone
    // predicate is the decision body.
    let body = disjuncts
        .into_iter()
        .reduce(|lhs, rhs| {
            let node_id = cxl::ast::NodeId(next_id);
            next_id += 1;
            let or_span = lhs.span();
            Expr::Binary {
                node_id,
                op: cxl::ast::BinOp::Or,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
                span: or_span,
            }
        })
        .expect("cull rules are non-empty");

    let body_span = body.span();
    let emit_id = cxl::ast::NodeId(next_id);
    next_id += 1;
    let node_count = next_id;
    let decision_program = cxl::ast::Program {
        statements: vec![Statement::Emit {
            node_id: emit_id,
            name: crate::config::pipeline_node::CULL_DROP_DECISION_COLUMN.into(),
            expr: body,
            target: cxl::ast::EmitTarget::Field,
            span: body_span,
        }],
        span: cxl::lexer::Span::default(),
    };

    // Typecheck the combined program first — the happy path needs only this
    // one pass. On failure, re-typecheck each rule on its own (same aggregate
    // mode, with `or false` forcing a boolean operand) purely to attribute the
    // diagnostic to the offending rule; fall back to the combined diagnostic
    // if no single rule reproduces it. Either way, skip lowering (the node is
    // absent from `cull_decision_typed`).
    let decision_label = format!("{name}:drop_group_when");
    let decision_ctx = CxlTypecheckCtx {
        node: name,
        node_name: &decision_label,
        schema: upstream,
        mode: &agg_mode,
        span,
        scoped_vars,
        authored: Authored::Synthesized,
        text: ProgramText::AsParsed,
        body_file,
    };
    match typecheck_parsed_program(
        &decision_ctx,
        decision_program,
        node_count,
        std::sync::Arc::from(decision_src.as_str()),
    ) {
        Ok(typed) => {
            artifacts.cull_decision_typed.insert(id, Arc::new(typed));
        }
        Err(combined) => {
            let mut attributed = false;
            for rule in &config.rules {
                let rule_label = format!("{name}:{}:drop_group_when", rule.name);
                let rule_ctx = CxlTypecheckCtx {
                    node: name,
                    node_name: &rule_label,
                    schema: upstream,
                    mode: &agg_mode,
                    span,
                    scoped_vars,
                    authored: Authored::Expression {
                        key: "drop_group_when",
                        text: &rule.drop_group_when.source,
                        at: CULL_RULE_PARSE_PREFIX.len(),
                    },
                    text: ProgramText::CullRule,
                    body_file,
                };
                if let Err(rule_diags) =
                    typecheck_cull_rule(&rule_ctx, &rule.drop_group_when.source)
                {
                    // Two rules naming one undeclared column are one fault.
                    for d in rule_diags {
                        if !diags
                            .iter()
                            .any(|seen| seen.code == d.code && seen.message == d.message)
                        {
                            diags.push(d);
                        }
                    }
                    attributed = true;
                }
            }
            if !attributed {
                diags.extend(combined);
            }
            return;
        }
    }

    // Cull does not widen: both output ports carry the unchanged upstream
    // row. Publish it as the node's output so downstream binding sees the
    // identical schema on the main and `removed_to` ports.
    //
    // This synthetic upstream-row program is kept in `typed` (distinct from
    // the decision program in `cull_decision_typed`) deliberately: lowering's
    // `schema_from_bound()` reads it to build the node's port `output_schema`
    // (the unchanged upstream row), whereas the decision program's own
    // output_row is the narrow `[partition_by, __cull_drop_decision__]` shape
    // — wrong for the ports. The two `id`-keyed entries serve different
    // consumers and must stay separate.
    let out = upstream.clone();
    schema_by_name.insert(name.to_string(), out.clone());
    artifacts.typed_insert(id, Arc::new(synthetic_typed_program(out)));
    artifacts.group_order_by.insert(id, order_by);
}

// ─── Internal recursive bind_schema ─────────────────────────────────

/// Wrapper a single Cull rule predicate is parsed inside. The rule source is
/// appended verbatim, so a parsed predicate's byte-offset spans are relative
/// to a source that begins immediately after this prefix. `bind_cull` shifts
/// those spans by the distance to where the rule's text lands in the
/// reconstructed decision source, so keep the two uses in lockstep.
pub(super) const CULL_RULE_PARSE_PREFIX: &str = "emit __cull_pred = ";

/// Parse one Cull rule's `drop_group_when` predicate into a stand-alone
/// expression, relocating its node ids past `base_id`.
///
/// The predicate is parsed as its own [`CULL_RULE_PARSE_PREFIX`]`<source>`
/// program, so a trailing `#` line-comment terminates at end-of-line
/// within this rule instead of swallowing later disjuncts. The single
/// emit's right-hand side is extracted and its node ids shifted by
/// `base_id`, so the caller can OR several rule predicates into one
/// dense-id-space decision program. The predicate's byte-offset spans
/// stay in this wrapper's coordinate space; the caller rebases them into
/// the reconstructed decision source via [`cxl::ast::rebase_expr_spans`].
/// Returns the relocated predicate and the rule program's node count (the
/// id span the caller must skip). `Err` is an E202 parse diagnostic
/// already attributed to `node_name`.
#[allow(clippy::result_large_err)]
fn parse_cull_rule_predicate(
    node_name: &str,
    source: &str,
    base_id: u32,
    span: Span,
) -> Result<(Expr, u32), Diagnostic> {
    let parsed = cxl::parser::Parser::parse(&format!("{CULL_RULE_PARSE_PREFIX}{source}"));
    if !parsed.errors.is_empty() {
        let messages: Vec<String> = parsed.errors.iter().map(|e| e.message.clone()).collect();
        return Err(Diagnostic::error(
            "E202",
            format!("CXL parse error in {node_name:?}: {}", messages.join("; ")),
            LabeledSpan::primary(span, String::new()),
        ));
    }
    // The wrapper is exactly one field emit of a single expression; a rule
    // source that parsed into anything else (extra statements, a scoped-state
    // emit) is not a group predicate.
    let mut statements = parsed.ast.statements;
    let single = (statements.len() == 1).then(|| statements.pop()).flatten();
    let mut predicate = match single {
        Some(Statement::Emit {
            expr,
            target: cxl::ast::EmitTarget::Field,
            ..
        }) => expr,
        _ => {
            return Err(Diagnostic::error(
                "E202",
                format!(
                    "CXL parse error in {node_name:?}: drop_group_when must be a single \
                     expression"
                ),
                LabeledSpan::primary(span, String::new()),
            ));
        }
    };
    cxl::ast::offset_node_ids(&mut predicate, base_id);
    Ok((predicate, parsed.node_count))
}

/// Typecheck one Cull rule's predicate in isolation, to attribute a
/// diagnostic to the offending rule when the OR-combined program failed.
///
/// The predicate is wrapped as `<predicate> or false` (built on the AST, so
/// a `#` comment stays scoped to the predicate) to force a boolean operand,
/// surfacing a non-boolean predicate as the same type error the combined
/// program raises. Returns `Ok` if this rule alone typechecks cleanly,
/// `Err` with the attributed diagnostic otherwise.
fn typecheck_cull_rule(
    ctx: &CxlTypecheckCtx<'_>,
    source: &str,
) -> Result<TypedProgram, Vec<Diagnostic>> {
    let (predicate, mut next_id) =
        parse_cull_rule_predicate(ctx.node_name, source, 0, ctx.span).map_err(|d| vec![d])?;
    let body_span = predicate.span();
    let false_id = cxl::ast::NodeId(next_id);
    next_id += 1;
    let or_id = cxl::ast::NodeId(next_id);
    next_id += 1;
    let emit_id = cxl::ast::NodeId(next_id);
    next_id += 1;
    let body = Expr::Binary {
        node_id: or_id,
        op: cxl::ast::BinOp::Or,
        lhs: Box::new(predicate),
        rhs: Box::new(Expr::Literal {
            node_id: false_id,
            value: cxl::ast::LiteralValue::Bool(false),
            span: body_span,
        }),
        span: body_span,
    };
    let program = cxl::ast::Program {
        statements: vec![Statement::Emit {
            node_id: emit_id,
            name: "__cull_pred".into(),
            expr: body,
            target: cxl::ast::EmitTarget::Field,
            span: body_span,
        }],
        span: cxl::lexer::Span::default(),
    };
    // The text the rule was parsed from, which the predicate's spans
    // address; the program is built from it as `ProgramText::CullRule` says.
    let display = format!("{CULL_RULE_PARSE_PREFIX}{source}");
    typecheck_parsed_program(
        ctx,
        program,
        next_id,
        std::sync::Arc::from(display.as_str()),
    )
}
