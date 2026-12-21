//! Recursive topological bind walk (`bind_schema_inner`).

use super::combine::{CombineNodeBinding, bind_combine};
use super::composition::{CompositionBindParams, bind_composition};
use super::envelope_and_propagate::{
    compile_envelope_synthesis, propagate_aggregate, propagate_combine_declared_multiple,
    propagate_row, propagate_transform_declared_multiple,
};
use super::reshape_cull::{CullNodeBinding, ReshapeNodeBinding, bind_cull, bind_reshape};
use super::schema_cxl::{
    authored_gate_statements, columns_from_decl, input_target, log_field_diagnostics,
    module_use_prelude, resolve_source_columns, typecheck_cxl, upstream_schema,
    upstream_target_name,
};
use super::validation::{
    authored_value_span, synthetic_typed_program, validate_output_mapping_columns,
};
use super::{BindContext, CompileArtifacts};
use crate::config::pipeline_node::PipelineNode;
use crate::config::sort::{OrderField, OrderingSite};
use crate::plan::PlanNodeId;
use crate::yaml::Spanned;
use clinker_core_types::span::Span;
use clinker_core_types::{Diagnostic, LabeledSpan, QuoteName};
use cxl::typecheck::{AggregateMode, Row, TypedProgram};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

/// Internal recursive bind_schema. Walks nodes in topological order,
/// seeds source schemas, typechecks CXL-bearing nodes, and recurses
/// into composition bodies via `bind_composition`.
///
/// `node_ids` maps each node name in THIS scope to its [`PlanNodeId`] —
/// for the top-level walk it is built from `top_level_node_ids`; for a
/// composition body it is the per-body map pre-minted by
/// `bind_composition` before this recursion. Names are unique within one
/// scope (config validation rejects duplicates), so the resolution is
/// unambiguous. Every per-node producer keys its side-table entry by the
/// id resolved here, so a node named the same across two scopes gets
/// distinct ids and cannot collide.
pub(super) fn bind_schema_inner(
    nodes: &[Spanned<PipelineNode>],
    node_ids: &HashMap<String, PlanNodeId>,
    diags: &mut Vec<Diagnostic>,
    bind_ctx: &mut BindContext<'_>,
    artifacts: &mut CompileArtifacts,
    schema_by_name: &mut HashMap<String, Row>,
    declared_multiple_by_name: &mut HashMap<String, BTreeSet<String>>,
) {
    let span_for = |spanned: &Spanned<PipelineNode>| -> Span {
        let line = spanned.referenced.line() as u32;
        if line > 0 {
            Span::line_only(line)
        } else {
            Span::SYNTHETIC
        }
    };

    // Per-node set of upstream-reachable Source names, plus a flag per
    // Source recording whether it declared `watermark.column`. Populated
    // as we walk in topological order; consumed by the time-windowed
    // aggregate guard (E156) below. A node's set is the union of its
    // input nodes' sets, so the check at an Aggregate sees every Source
    // that can deliver records to it through any path.
    //
    // `crate::config::pipeline::build_node_source_sets` is a parallel
    // source-attribution walk over the same DAG, sharing this walk's shape
    // (Source-seeds-self, declaration-order topo order, union of inputs).
    // It intentionally diverges where document context — not mere
    // reachability — matters: it narrows a `Combine` to its driving input
    // and resolves a `Composition` through its full `inputs:` port set.
    // Keep the shared shape in sync across both when either changes.
    let mut source_has_watermark: HashMap<String, bool> = HashMap::new();
    let mut upstream_sources: HashMap<String, HashSet<String>> = HashMap::new();

    for spanned in nodes {
        let node = &spanned.value;
        let name = node.name().to_string();
        let span = span_for(spanned);
        // The node's stable id for this scope. Pre-minted before the walk
        // (top-level vector zip, or body pre-mint), so every visited node
        // is present. A missing entry can only mean an internal pre-mint /
        // walk desync — fail loudly with an internal-error diagnostic
        // rather than mint a colliding fresh id or silently drop the node.
        let node_id = match node_ids.get(&name) {
            Some(&id) => id,
            None => {
                debug_assert!(
                    false,
                    "bind_schema_inner: node {name:?} has no pre-minted PlanNodeId \
                     (pre-mint/walk desync)"
                );
                diags.push(Diagnostic::error(
                    "E000",
                    format!(
                        "internal error: node {name:?} has no pre-minted PlanNodeId \
                         during schema binding"
                    ),
                    LabeledSpan::primary(span, String::new()),
                ));
                continue;
            }
        };

        // Compute the upstream-source set for this node BEFORE the
        // typecheck match — Aggregate's E156 guard reads it inside the
        // match arm. Source nodes seed the set with themselves; every
        // other variant unions its direct inputs' sets.
        let node_sources: HashSet<String> = match node {
            PipelineNode::Source { .. } => {
                let mut s = HashSet::new();
                s.insert(name.clone());
                s
            }
            // Every non-Source variant inherits the union of its direct
            // inputs' upstream-source sets.
            _ => node
                .direct_input_names()
                .into_iter()
                .filter_map(|n| upstream_sources.get(n))
                .flat_map(|s| s.iter().cloned())
                .collect(),
        };
        upstream_sources.insert(name.clone(), node_sources);

        match node {
            PipelineNode::Source { config, .. } => {
                if bind_ctx.depth == 0
                    && let Some(resource) = config.resource.as_ref()
                {
                    diags.push(
                        Diagnostic::error(
                            "E103",
                            format!(
                                "top-level source {name:?} declares `resource: {}` but top-level resource binding is not available",
                                resource.value
                            ),
                            LabeledSpan::primary(
                                authored_value_span(resource, span),
                                "resource slots are composition-body scoped",
                            ),
                        )
                        .with_help(
                            "remove `resource:` and set exactly one of `path`, `glob`, `regex`, or `paths`; use a composition body plus `_compose.resources_schema` and call-site `resources:` for a catalog-backed Source",
                        ),
                    );
                    continue;
                }
                // A `sort_order` only states the order records arrive in,
                // so `null_order: drop` is refused here, at the Source, under
                // the code every ordering-only field uses. The rest of the
                // ordering policy is checked when the source order compiles.
                for spec in config.source.sort_order.iter().flatten() {
                    if let Err(refused) = OrderField::from_authored(
                        spec.clone().into_sort_field(),
                        OrderingSite::SourceSortOrder,
                    ) {
                        diags.push(Diagnostic::error(
                            "E200",
                            crate::config::source::source_drop_message(&name, &refused),
                            LabeledSpan::primary(span, String::new()),
                        ));
                    }
                }
                // Resolve the unified `schema:` (single-record column list,
                // multi-record superset, external file, or engine-generated)
                // to the effective column list this source seeds its row from.
                let resolved_columns = resolve_source_columns(
                    &config.schema,
                    &config.source.format,
                    name.as_str(),
                    span,
                    diags,
                );
                let declared_multiple: BTreeSet<String> = resolved_columns
                    .iter()
                    .filter(|column| column.multiple.unwrap_or(false))
                    .map(|column| column.name.clone())
                    .collect();
                declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                artifacts
                    .declared_multiple
                    .insert(node_id, declared_multiple);
                let (columns, missing) = columns_from_decl(
                    &resolved_columns,
                    config.correlation_key.as_ref(),
                    &config.on_unmapped,
                );
                for missing_field in &missing {
                    diags.push(Diagnostic::error(
                        "E153",
                        format!(
                            "source {name:?} declares correlation_key field {missing_field:?} \
                             but the field is not present in this source's `schema:` block. \
                             Add the column to the source's schema, or remove the field from \
                             `correlation_key`."
                        ),
                        LabeledSpan::primary(span, String::new()),
                    ));
                }
                // Record whether this source declared `watermark.column`
                // so the downstream time-windowed aggregate guard (E156)
                // can verify every upstream-reachable Source has one.
                source_has_watermark.insert(name.clone(), config.source.watermark.is_some());
                // Watermark declaration: column must exist on the
                // source's declared schema AND have an event-time-
                // coercible CXL type (DateTime or Date).
                if let Some(wm) = config.source.watermark.as_ref() {
                    let declared = resolved_columns.iter().find(|c| c.name == wm.column);
                    match declared {
                        None => diags.push(
                            Diagnostic::error(
                                "E154",
                                format!(
                                    "source {name:?} declares watermark.column = {col:?} \
                                     but the column is not present in this source's \
                                     `schema:` block.",
                                    col = wm.column,
                                ),
                                LabeledSpan::primary(span, String::new()),
                            )
                            .with_help(
                                "add the watermark column to the source's `schema:` \
                                 block, or remove the `watermark:` declaration",
                            ),
                        ),
                        // `bound_type()`, not `ty`: on a `multiple: true`
                        // column `ty` describes each ELEMENT, and the column
                        // binds — and reaches the watermark extractor — as an
                        // array. Reading `ty` here would accept a multi-value
                        // date column and then hand the extractor an array,
                        // leaving event time frozen with no diagnostic.
                        Some(col)
                            if !matches!(
                                col.bound_type(),
                                cxl::typecheck::Type::DateTime | cxl::typecheck::Type::Date,
                            ) =>
                        {
                            diags.push(
                                Diagnostic::error(
                                    "E155",
                                    format!(
                                        "source {name:?} declares watermark.column = {col_name:?} \
                                         but its declared type {ty:?} is not event-time-coercible; \
                                         watermark columns must be `date_time` or `date`.",
                                        col_name = wm.column,
                                        ty = col.bound_type().display_name(),
                                    ),
                                    LabeledSpan::primary(span, String::new()),
                                )
                                .with_help(
                                    "change the column's declared `type:` to `date_time` \
                                     or `date`, or point `watermark.column` at a column \
                                     that already has one of those types; a `multiple: true` \
                                     column holds an array and cannot carry event time, so \
                                     drop the declaration if the watermark column is the one \
                                     that repeats",
                                ),
                            );
                        }
                        Some(_) => {}
                    }
                }
                let cxl_span = cxl::lexer::Span::new(span.start as usize, span.start as usize);
                let row = Row::closed(columns, cxl_span);
                schema_by_name.insert(name.clone(), row.clone());
                artifacts.typed_insert(node_id, Arc::new(synthetic_typed_program(row)));
            }
            PipelineNode::Transform { header, config } => {
                // A window `sort_by` only orders the rows of one partition,
                // so each field converts to its placement-only form and a
                // `null_order: drop` is refused at this Transform. The index
                // requests are built from the validated list.
                if let Some(window) = &config.analytic_window {
                    let mut sort_by = Vec::with_capacity(window.sort_by.len());
                    let mut refused_any = false;
                    for sf in &window.sort_by {
                        match OrderField::from_authored(sf.clone(), OrderingSite::WindowSortBy) {
                            Ok(field) => sort_by.push(field),
                            Err(refused) => {
                                diags.push(Diagnostic::error(
                                    "E200",
                                    format!("transform {}: {refused}", name.quoted_name()),
                                    LabeledSpan::primary(span, String::new()),
                                ));
                                refused_any = true;
                            }
                        }
                    }
                    if !refused_any {
                        artifacts.window_sort_by.insert(node_id, sort_by);
                    }
                }
                // E108: check for enclosing-scope reference BEFORE upstream lookup.
                if let Some(target) = upstream_target_name(&header.input.value)
                    && !schema_by_name.contains_key(target)
                    && bind_ctx.enclosing_scope_names.contains(target)
                {
                    diags.push(Diagnostic::error(
                        "E108",
                        format!(
                            "node {name:?} references {target:?} from the enclosing scope; \
                             composition bodies are isolated from the parent pipeline"
                        ),
                        LabeledSpan::primary(span, String::new()),
                    ));
                    continue;
                }
                let upstream = match upstream_schema(&header.input.value, schema_by_name) {
                    Some(s) => s.clone(),
                    None => continue,
                };
                match typecheck_cxl(
                    &name,
                    &config.cxl.source,
                    &upstream,
                    AggregateMode::Row,
                    span,
                    &bind_ctx.scoped_vars,
                ) {
                    Ok(mut typed) => {
                        let out = propagate_row(&upstream, &typed);
                        let incoming = declared_multiple_by_name
                            .get(input_target(&header.input.value))
                            .cloned()
                            .unwrap_or_default();
                        let declared_multiple =
                            propagate_transform_declared_multiple(&incoming, &typed);
                        declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                        artifacts
                            .declared_multiple
                            .insert(node_id, declared_multiple);
                        schema_by_name.insert(name.clone(), out.clone());
                        typed.output_row = out;
                        artifacts.typed_insert(node_id, Arc::new(typed));
                    }
                    Err(d) => diags.push(d),
                }
                // Log-directive gates typecheck against the INPUT row, not the
                // projected output: dispatch fires before the transform's own
                // program runs, so an authored condition sees the record as it
                // arrived. Wrapping in `filter` reuses the row-predicate
                // lowering Reshape's `when` uses, which is what makes a
                // non-boolean gate a normal type error instead of a runtime
                // surprise.
                if let Some(directives) = &config.log {
                    diags.extend(log_field_diagnostics(&name, directives, &upstream, span));
                    // A gate is compiled as its own program, so a module alias
                    // the transform declared is not in scope for it. Module-root
                    // discovery already walks conditions, so the closure is
                    // compiled and the alias is available — only the gate's own
                    // program was missing the declaration that binds it.
                    let use_prelude = module_use_prelude(&config.cxl.source);
                    let mut compiled: Vec<Option<Arc<TypedProgram>>> =
                        Vec::with_capacity(directives.len());
                    let mut every_condition_bound = true;
                    for (index, directive) in directives.iter().enumerate() {
                        let Some(condition) = &directive.condition else {
                            compiled.push(None);
                            continue;
                        };
                        match typecheck_cxl(
                            &format!("{name}:log[{index}]:condition"),
                            &format!("{}filter {}", use_prelude.source, condition.source),
                            &upstream,
                            AggregateMode::Row,
                            span,
                            &bind_ctx.scoped_vars,
                        ) {
                            // The condition is spliced into `filter <source>`, so a
                            // source carrying a statement separator compiles into
                            // statements the author never wrote into a gate — including
                            // ones the gate's evaluator is not allocated to run. A gate
                            // is one predicate; anything else is refused here rather
                            // than reaching the first record.
                            Ok(typed)
                                if authored_gate_statements(
                                    &typed.program.statements,
                                    &use_prelude,
                                ) == 1 =>
                            {
                                compiled.push(Some(Arc::new(typed)));
                            }
                            Ok(typed) => {
                                diags.push(Diagnostic::error(
                                    "E373",
                                    format!(
                                        "transform `{name}` log[{index}].condition must be one predicate, but it parses as {} statements; write the gate as a single expression, for example `condition: \"amount > 1 and region == 'eu'\"`",
                                        authored_gate_statements(
                                            &typed.program.statements,
                                            &use_prelude
                                        )
                                    ),
                                    LabeledSpan::primary(span, "log condition".to_string()),
                                ));
                                every_condition_bound = false;
                            }
                            Err(d) => {
                                diags.push(d);
                                every_condition_bound = false;
                            }
                        }
                    }
                    // Insert only on a complete set, so lowering's length guard
                    // can treat a missing entry as "bind rejected this node".
                    if every_condition_bound {
                        artifacts.transform_log_conditions.insert(node_id, compiled);
                    }
                }
            }
            PipelineNode::Aggregate { header, config } => {
                let upstream = match upstream_schema(&header.input.value, schema_by_name) {
                    Some(s) => s.clone(),
                    None => continue,
                };
                // E156 — a time-windowed aggregate's close decision
                // reads `min_across_sources` over the upstream-reachable
                // Source set. Every Source on every path into this
                // aggregate MUST declare `watermark.column` for the
                // close to ever fire; a single watermark-less Source on
                // any path holds the min at `None` forever, silently
                // suppressing all window emissions. Flink TVF / Spark
                // window do the same plan-time check.
                if config.time_window.is_some() {
                    let upstream_set = upstream_sources.get(&name).cloned().unwrap_or_default();
                    let mut missing_wm: Vec<&str> = upstream_set
                        .iter()
                        .filter(|s| !source_has_watermark.get(*s).copied().unwrap_or(false))
                        .map(|s| s.as_str())
                        .collect();
                    missing_wm.sort();
                    if !missing_wm.is_empty() {
                        let missing_list: Vec<String> =
                            missing_wm.iter().map(|s| format!("{s:?}")).collect();
                        diags.push(
                            Diagnostic::error(
                                "E156",
                                format!(
                                    "aggregate {name:?} declares `time_window:` but the \
                                     following upstream-reachable source(s) do not declare \
                                     `watermark.column`: {missing}. Without a watermark on \
                                     every upstream source, `min_across_sources` stays at \
                                     `None` and the window can never close.",
                                    missing = missing_list.join(", "),
                                ),
                                LabeledSpan::primary(span, String::new()),
                            )
                            .with_help(
                                "add `watermark: { column: <event-time-column> }` to each \
                                 listed source's config, or remove `time_window:` from this \
                                 aggregate",
                            ),
                        );
                        continue;
                    }
                }
                // Validate group_by fields exist in the upstream schema.
                let mut missing = Vec::new();
                for gb in &config.group_by {
                    if !upstream.has_field(gb) {
                        missing.push(gb.clone());
                    }
                }
                if !missing.is_empty() {
                    diags.push(
                        Diagnostic::error(
                            "E200",
                            format!(
                                "aggregate {name:?}: group_by field(s) {missing:?} \
                                 not present in upstream schema"
                            ),
                            LabeledSpan::primary(span, String::new()),
                        )
                        .with_help(
                            "declare the column in the source's `schema:` block \
                             or emit it from an upstream transform",
                        ),
                    );
                    continue;
                }
                let agg_mode = AggregateMode::GroupBy {
                    group_by_fields: config.group_by.iter().cloned().collect(),
                };
                match typecheck_cxl(
                    &name,
                    &config.cxl.source,
                    &upstream,
                    agg_mode,
                    span,
                    &bind_ctx.scoped_vars,
                ) {
                    Ok(mut typed) => {
                        let out = propagate_aggregate(&name, &config.group_by, &upstream, &typed);
                        let incoming = declared_multiple_by_name
                            .get(input_target(&header.input.value))
                            .cloned()
                            .unwrap_or_default();
                        let declared_multiple: BTreeSet<String> = config
                            .group_by
                            .iter()
                            .filter(|field| incoming.contains(field.as_str()))
                            .cloned()
                            .collect();
                        declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                        artifacts
                            .declared_multiple
                            .insert(node_id, declared_multiple);
                        schema_by_name.insert(name.clone(), out.clone());
                        typed.output_row = out;
                        artifacts.typed_insert(node_id, Arc::new(typed));
                    }
                    Err(d) => diags.push(d),
                }
            }
            PipelineNode::Route { header, config } => {
                if let Some(upstream) = upstream_schema(&header.input.value, schema_by_name) {
                    let cloned = upstream.clone();
                    if let Ok(mut empty) = typecheck_cxl(
                        &name,
                        "",
                        &cloned,
                        AggregateMode::Row,
                        span,
                        &bind_ctx.scoped_vars,
                    ) {
                        empty.output_row = cloned.clone();
                        artifacts.typed_insert(node_id, Arc::new(empty));
                    }
                    // Type-check each branch condition into its own program,
                    // in `conditions` declaration order. Each program is carried
                    // onto `PlanNode::Route.branch_programs` at lowering so route
                    // dispatch evaluates it off the node, and it also feeds the
                    // compile-time `$doc` walk (which reaches an envelope path
                    // referenced ONLY in a route predicate). The condition is a
                    // boolean expression; wrapping it in `filter` mirrors how the
                    // runtime evaluates it, giving a `Statement::Filter` whose
                    // predicate the `$doc` walk descends. A branch that fails to
                    // type-check is a hard compile error here — the executor does
                    // not re-compile route conditions at startup, so this is the
                    // sole place they are diagnosed — and on any failure the node
                    // is left without an entry so it is not lowered. A clean
                    // bind therefore records a full-length vec aligned 1:1 with
                    // `branches`.
                    let mut branch_programs: Vec<Arc<TypedProgram>> =
                        Vec::with_capacity(config.conditions.len());
                    for (branch_name, cond) in &config.conditions {
                        // Qualify the diagnostic node name with the branch so a
                        // type error in a multi-branch route points at the
                        // offending branch, not just the route node.
                        match typecheck_cxl(
                            &format!("{name} (branch {branch_name})"),
                            &format!("filter {}", cond.source),
                            &cloned,
                            AggregateMode::Row,
                            span,
                            &bind_ctx.scoped_vars,
                        ) {
                            Ok(typed) => branch_programs.push(Arc::new(typed)),
                            Err(d) => diags.push(d),
                        }
                    }
                    // Record the programs only when every branch typechecked: a
                    // short vec would not align 1:1 with `branches` at lowering.
                    // A failed branch has already pushed its diagnostic, which
                    // aborts the compile before lowering runs.
                    if branch_programs.len() == config.conditions.len() {
                        artifacts
                            .route_branch_typed
                            .insert(node_id, branch_programs);
                    }
                    let declared_multiple = declared_multiple_by_name
                        .get(input_target(&header.input.value))
                        .cloned()
                        .unwrap_or_default();
                    declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                    artifacts
                        .declared_multiple
                        .insert(node_id, declared_multiple);
                    schema_by_name.insert(name, cloned);
                }
            }
            PipelineNode::Merge { header, .. } => {
                // E315 — Merge inputs must agree on `$widened` sidecar
                // presence. The runtime concatenates streams positionally
                // against the merge's `output_schema` (taken from the
                // first input); if upstream A has `$widened` but
                // upstream B does not, the dispatcher's
                // `check_input_schema` raises E314 with a message that
                // names neither `$widened` nor the policy mismatch,
                // leaving the user to debug a column-count discrepancy
                // by hand. Detecting the disagreement at plan time
                // surfaces it with a focused message that names the
                // disagreeing inputs and points at each source's
                // `on_unmapped` policy.
                let widened_col = crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN;
                let mut presence: Vec<(String, bool)> = Vec::new();
                for input in &header.inputs {
                    let upstream_name = input_target(&input.value).to_string();
                    if let Some(row) = schema_by_name.get(upstream_name.as_str()) {
                        presence.push((upstream_name, row.has_field(widened_col)));
                    }
                }
                if !presence.is_empty()
                    && presence.iter().any(|(_, has)| *has)
                    && presence.iter().any(|(_, has)| !*has)
                {
                    let with_sidecar: Vec<&str> = presence
                        .iter()
                        .filter(|(_, has)| *has)
                        .map(|(n, _)| n.as_str())
                        .collect();
                    let without_sidecar: Vec<&str> = presence
                        .iter()
                        .filter(|(_, has)| !*has)
                        .map(|(n, _)| n.as_str())
                        .collect();
                    diags.push(
                        Diagnostic::error(
                            "E315",
                            format!(
                                "merge {name:?}: input schemas disagree on the `$widened` \
                                 auto_widen sidecar column. Inputs with sidecar: {with_sidecar:?}; \
                                 inputs without sidecar: {without_sidecar:?}. The runtime \
                                 concatenates streams positionally against the merge's output \
                                 schema (taken from the first input); a sidecar-present record \
                                 cannot be merged with sidecar-absent records without losing \
                                 either the unmapped fields or column-count alignment."
                            ),
                            LabeledSpan::primary(span, String::new()),
                        )
                        .with_help(
                            "set every merge upstream source to the same `on_unmapped` policy \
                             (all `auto_widen` to keep the sidecar, or all `drop`/`reject` to \
                             omit it). Per-source policy lives in the source's `config.on_unmapped` \
                             block; the engine-wide default is `auto_widen`.",
                        ),
                    );
                }
                if let Some(first) = header.inputs.first()
                    && let Some(upstream) = schema_by_name.get(input_target(&first.value))
                {
                    let mut inputs = header.inputs.iter().map(|input| {
                        declared_multiple_by_name
                            .get(input_target(&input.value))
                            .cloned()
                            .unwrap_or_default()
                    });
                    let declared_multiple = inputs.next().map_or_else(BTreeSet::new, |first| {
                        inputs.fold(first, |intersection, next| {
                            intersection.intersection(&next).cloned().collect()
                        })
                    });
                    declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                    artifacts
                        .declared_multiple
                        .insert(node_id, declared_multiple);
                    let row = upstream.clone();
                    schema_by_name.insert(name.clone(), row.clone());
                    artifacts.typed_insert(node_id, Arc::new(synthetic_typed_program(row)));
                }
            }
            PipelineNode::Sink { header, config } => {
                if let Some(upstream) = upstream_schema(&header.input.value, schema_by_name) {
                    let incoming = declared_multiple_by_name
                        .get(input_target(&header.input.value))
                        .cloned()
                        .unwrap_or_default();
                    let declared_multiple =
                        crate::config::multi_value::sink_output_multiple_columns(
                            &config.sink,
                            incoming,
                        );
                    declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                    artifacts
                        .declared_multiple
                        .insert(node_id, declared_multiple);
                    let row = upstream.clone();
                    validate_output_mapping_columns(&name, &config.sink, &row, span, diags);
                    schema_by_name.insert(name.clone(), row.clone());
                    artifacts.typed_insert(node_id, Arc::new(synthetic_typed_program(row)));
                }
            }
            PipelineNode::Reshape { header, config } => {
                if let Some(upstream) = upstream_schema(&header.input.value, schema_by_name) {
                    let declared_multiple = declared_multiple_by_name
                        .get(input_target(&header.input.value))
                        .cloned()
                        .unwrap_or_default();
                    declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                    artifacts
                        .declared_multiple
                        .insert(node_id, declared_multiple);
                    let upstream = upstream.clone();
                    bind_reshape(
                        &ReshapeNodeBinding {
                            name: &name,
                            config,
                            upstream: &upstream,
                            span,
                            scoped_vars: &bind_ctx.scoped_vars,
                            id: node_id,
                        },
                        diags,
                        artifacts,
                        schema_by_name,
                    );
                }
            }
            PipelineNode::Cull { header, config } => {
                if let Some(upstream) = upstream_schema(&header.input.value, schema_by_name) {
                    let declared_multiple = declared_multiple_by_name
                        .get(input_target(&header.input.value))
                        .cloned()
                        .unwrap_or_default();
                    declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                    artifacts
                        .declared_multiple
                        .insert(node_id, declared_multiple);
                    let upstream = upstream.clone();
                    bind_cull(
                        &CullNodeBinding {
                            name: &name,
                            config,
                            upstream: &upstream,
                            span,
                            scoped_vars: &bind_ctx.scoped_vars,
                            id: node_id,
                        },
                        diags,
                        artifacts,
                        schema_by_name,
                    );
                }
            }
            // Envelope adopts the body input's schema verbatim — neither
            // strategy widens it: `preserve` passes body records through
            // unchanged, and `concat` changes only the framing grain and the
            // ambient `$doc` view, not the record schema. A wired `header:` port
            // replaces the framing header (not the record schema), so binding
            // reads only the body input for the output row here.
            PipelineNode::Envelope { header, config } => {
                if let Some(upstream) = upstream_schema(&header.body.value, schema_by_name) {
                    let declared_multiple = declared_multiple_by_name
                        .get(input_target(&header.body.value))
                        .cloned()
                        .unwrap_or_default();
                    declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                    artifacts
                        .declared_multiple
                        .insert(node_id, declared_multiple);
                    let row = upstream.clone();
                    schema_by_name.insert(name.clone(), row.clone());
                    // Compile declarative header/footer synthesis against the
                    // body input `Row` (the Envelope's output row, since it does
                    // not widen). Header scalars typecheck in `Row` mode and may
                    // not reference a body column (E353); footer aggregates
                    // typecheck in `GroupBy` mode with an empty group_by and must
                    // be in the streaming allow-list (E354). Errors push onto
                    // `diags` and the node lowers without a synthesis spec.
                    if (!config.header.is_empty() || !config.footer.is_empty())
                        && let Some(synthesis) = compile_envelope_synthesis(
                            &name,
                            config,
                            &row,
                            span,
                            &bind_ctx.scoped_vars,
                            diags,
                        )
                    {
                        artifacts
                            .envelope_synthesis
                            .insert(node_id, Arc::new(synthesis));
                    }
                    artifacts.typed_insert(node_id, Arc::new(synthetic_typed_program(row)));
                }
            }
            // Phase Combine C.1.1 + C.1.2 + C.1.3 (single-pass arm).
            //
            // Combine compile runs as a single pass in `bind_combine`.
            // Every mature engine does merged-schema build, predicate
            // typecheck, body typecheck, and output-row publication as
            // a single bottom-up traversal. Splitting them into three
            // side-table handoffs is the pattern Spark SPIP-49834 is
            // actively migrating away from.
            PipelineNode::Combine { header, config } => {
                bind_combine(
                    &CombineNodeBinding {
                        name: &name,
                        header,
                        config,
                        span,
                        scoped_vars: &bind_ctx.scoped_vars,
                        id: node_id,
                    },
                    diags,
                    artifacts,
                    schema_by_name,
                );
                let declared_multiple = artifacts
                    .typed_get(node_id)
                    .map(|typed| {
                        propagate_combine_declared_multiple(
                            header,
                            declared_multiple_by_name,
                            typed,
                        )
                    })
                    .unwrap_or_default();
                declared_multiple_by_name.insert(name.clone(), declared_multiple.clone());
                artifacts
                    .declared_multiple
                    .insert(node_id, declared_multiple);
            }
            PipelineNode::Composition {
                r#use,
                inputs,
                config,
                resources,
                ..
            } => {
                bind_composition(
                    &CompositionBindParams {
                        node_name: &name,
                        node_id,
                        use_path: r#use,
                        call_inputs: inputs,
                        call_config: config,
                        call_resources: resources,
                        span,
                    },
                    diags,
                    bind_ctx,
                    artifacts,
                    schema_by_name,
                    declared_multiple_by_name,
                );
            }
        }
    }
}

// ─── Composition binding ────────────────────────────────────────────
