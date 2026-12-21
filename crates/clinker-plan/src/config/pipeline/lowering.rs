//! Lowering config AST nodes ([`PipelineNode`]) into execution plan DAG nodes ([`PlanNode`]).

use super::super::*;
use clinker_record::owned_storage::SharedStorage;

/// Cross-cutting inputs threaded into [`lower_node_to_plan_node`] for
/// variants that need derived fields (Transform, Aggregate).
///
/// Top-level callers in `compile_with_diagnostics` populate every field
/// from the already-computed analyzer report / window configs;
/// body-node callers in `bind_composition` use
/// [`LoweringCtx::default`] (all fields `None`/empty), which falls back
/// to minimal placeholder lowering suitable for drill-in
/// inspection. Body nodes are not executed directly — the top-level
/// DAG produced by `compile_with_diagnostics` is the single source of
/// truth for runtime planning.
///
/// `window_index` on Transform nodes is intentionally NOT derived here —
/// it requires the post-graph upstream `NodeIndex` for node-rooted
/// windows. The Stage-5 lowering pass mutates the field in place
/// after edges are wired and indices are deduplicated.
#[derive(Default)]
pub(crate) struct LoweringCtx<'a> {
    pub analysis: Option<&'a cxl::analyzer::TransformAnalysis>,
    pub window_config: Option<&'a AnalyticWindowSpec>,
    pub primary_source: &'a str,
}

/// Lower a single `PipelineNode` into its `PlanNode` counterpart.
///
/// Returns `None` for compositions whose binding failed (no body
/// assignment in `artifacts`) or Transforms whose typechecking failed
/// (no typed program in `artifacts.typed`). Called from
/// `PipelineConfig::compile_with_diagnostics` Stage 5 with a populated
/// `LoweringCtx` for top-level nodes, and from `bind_composition` with
/// `LoweringCtx::default()` for body nodes.
pub(crate) fn lower_node_to_plan_node(
    node: &PipelineNode,
    id: crate::plan::PlanNodeId,
    span: clinker_core_types::span::Span,
    artifacts: &crate::plan::bind_schema::CompileArtifacts,
    ctx: &LoweringCtx<'_>,
    diags: &mut Vec<clinker_core_types::Diagnostic>,
) -> Option<crate::plan::execution::PlanNode> {
    let name = node.name();
    use crate::plan::composition_body::CompositionBodyId;
    use crate::plan::execution::{
        NodeExecutionReqs, ParallelismClass, PartitionLookupKind, PlanNode, PlanSinkPayload,
        PlanSourcePayload, PlanTransformPayload, derive_parallelism_class, extract_has_distinct,
        extract_write_set,
    };
    use crate::plan::types::AggregateStrategy;
    use clinker_core_types::{Diagnostic, LabeledSpan};
    use clinker_record::{FieldMetadata, SchemaBuilder};
    use std::sync::Arc;

    // Build an `SharedStorage<Schema>` from the bound output row for this node.
    // Returns an empty sentinel if bind_schema didn't record one — the
    // caller skips lowering in every such case, so the sentinel never
    // reaches the executor.
    //
    // Columns whose name has the `$ck.` prefix carry engine-stamp
    // metadata. Two prefix shapes are recognized in priority order:
    //
    // - `$ck.aggregate.<aggregate_name>` — synthetic column emitted by
    //   a relaxed aggregate, stamped `AggregateGroupIndex`.
    // - `$ck.<field>` — source-CK shadow column, stamped
    //   `SourceCorrelation`.
    //
    // The aggregate prefix is checked first because `$ck.aggregate.x`
    // also matches the generic `$ck.` prefix; misordering would mis-
    // classify aggregate columns as source-CK shadows. The marker
    // travels with the column through the DAG: when a Transform /
    // Aggregate / Combine output row inherits a `$ck.*` column, its
    // own `SharedStorage<Schema>` recovers the same metadata here. The reserved
    // `$` prefix guarantees no user-declared column collides.
    let schema_from_bound = || -> SharedStorage<clinker_record::Schema> {
        match artifacts.typed_get(id) {
            Some(tp) => {
                let mut builder = SchemaBuilder::with_capacity(tp.output_row.field_count());
                for (qf, _) in tp.output_row.fields() {
                    let col = qf.name.as_ref();
                    builder = if let Some(aggregate_name) = col.strip_prefix("$ck.aggregate.") {
                        builder.with_field_meta(
                            col,
                            FieldMetadata::aggregate_group_index(aggregate_name),
                        )
                    } else if let Some(field) = col.strip_prefix("$ck.") {
                        builder.with_field_meta(col, FieldMetadata::source_correlation(field))
                    } else if col == crate::config::pipeline_node::WIDENED_SIDECAR_COLUMN {
                        builder.with_field_meta(col, FieldMetadata::widened_sidecar())
                    } else if col == crate::config::pipeline_node::SOURCE_FILE_COLUMN {
                        builder.with_field_meta(col, FieldMetadata::source_file())
                    } else if col == crate::config::pipeline_node::SOURCE_NAME_COLUMN {
                        builder.with_field_meta(col, FieldMetadata::source_name())
                    } else if col == crate::config::pipeline_node::SOURCE_EVENT_TIME_COLUMN {
                        builder.with_field_meta(col, FieldMetadata::source_event_time())
                    } else if col == crate::config::pipeline_node::RESHAPE_SYNTHETIC_COLUMN
                        || col == crate::config::pipeline_node::RESHAPE_SYNTHESIZED_BY_COLUMN
                        || col == crate::config::pipeline_node::RESHAPE_MUTATED_BY_COLUMN
                    {
                        builder.with_field_meta(col, FieldMetadata::reshape_audit())
                    } else {
                        builder.with_field(col)
                    };
                }
                builder.build()
            }
            None => SchemaBuilder::new().build(),
        }
    };

    match node {
        PipelineNode::Source { config, .. } => {
            // The `$doc` path set the reader extracts is stamped on the
            // Retain the complete resolved body. Top-level execution can still
            // read the same value from `PipelineConfig`; composition-body
            // execution has no top-level config entry and consumes this DAG
            // payload directly.
            let body = config.clone();
            let source = body.source.clone();
            Some(PlanNode::Source {
                name: name.to_string(),
                id,
                span,
                resolved: Some(Box::new(PlanSourcePayload {
                    body,
                    resource: None,
                    source,
                    validated_path: None,
                })),
                output_schema: schema_from_bound(),
            })
        }
        PipelineNode::Transform { config, .. } => {
            // Missing typed program means bind_schema hit a CXL error
            // (E108, E200, etc.) on this node — skip lowering.
            let typed = match artifacts.typed_get(id) {
                Some(t) => t.clone(),
                None => return None,
            };
            // When the caller supplied a populated `LoweringCtx` (top-level
            // compile path), derive every enrichment field from the
            // analyzer report + window config + dedup'd indices. Body-node
            // callers (`bind_composition`) pass the default ctx, which
            // collapses all of the below to the unified-diagnostic placeholder
            // shape — this is fine for drill-in inspection; body
            // nodes never execute through this DAG.
            let (parallelism_class, execution_reqs, window_index, partition_lookup) =
                if let Some(analysis) = ctx.analysis {
                    let pc = derive_parallelism_class(
                        analysis,
                        &ctx.window_config.cloned(),
                        ctx.primary_source,
                    );
                    let reqs = if ctx.window_config.is_some() {
                        NodeExecutionReqs::RequiresArena
                    } else {
                        NodeExecutionReqs::Streaming
                    };
                    // `window_index` is computed after the graph topology
                    // is known — `PlanIndexRoot::Node` for post-aggregate
                    // / post-combine windows requires the upstream
                    // operator's `NodeIndex`, which only exists once the
                    // graph is built. The Stage-5 lowering pass in
                    // `compile_with_diagnostics` mutates this field in
                    // place after edges are wired and indices are
                    // deduplicated. Lowering callers from
                    // `bind_composition` always pass `LoweringCtx::default()`
                    // (so `ctx.window_config` is `None`); body-internal
                    // windows are not yet rooted through this path.
                    let wi = None;
                    let pl = ctx.window_config.map(|wc| {
                        let source = wc
                            .source
                            .clone()
                            .unwrap_or_else(|| ctx.primary_source.to_string());
                        if source == ctx.primary_source && wc.on.is_none() {
                            PartitionLookupKind::SameSource
                        } else {
                            PartitionLookupKind::CrossSource {
                                on_expr: wc.on.clone(),
                            }
                        }
                    });
                    (pc, reqs, wi, pl)
                } else {
                    (
                        ParallelismClass::Stateless,
                        NodeExecutionReqs::Streaming,
                        None,
                        None,
                    )
                };
            let write_set = extract_write_set(&typed);
            let has_distinct = extract_has_distinct(&typed);
            let log = config.log.clone().unwrap_or_default();
            // The gate predicates bind_schema typechecked, one slot per
            // directive. An absent entry means bind rejected a condition (a
            // diagnostic was already pushed); a short one would silently
            // un-gate the tail directives, so both refuse to lower — the same
            // guard the Route and Reshape arms apply to their per-item
            // program sets.
            let log_conditions = if log.is_empty() {
                Vec::new()
            } else {
                let conditions = artifacts.transform_log_conditions.get(&id)?.clone();
                if conditions.len() != log.len() {
                    return None;
                }
                conditions
            };
            Some(PlanNode::Transform {
                name: name.to_string(),
                id,
                span,
                resolved: Some(Box::new(PlanTransformPayload {
                    analytic_window: config.analytic_window.clone(),
                    log,
                    log_conditions,
                    validations: config.validations.clone().unwrap_or_default(),
                    dlq_node: None,
                    typed,
                    declares: config.declares.clone(),
                    phase: config.phase,
                    max_expansion: config.max_expansion,
                })),
                parallelism_class,
                tier: 0,
                execution_reqs,
                window_index,
                partition_lookup,
                write_set,
                has_distinct,
                output_schema: schema_from_bound(),
            })
        }
        PipelineNode::Sink { config, .. } => {
            let mut sink = config.sink.clone();
            sink.declared_multiple = artifacts
                .declared_multiple_get(id)
                .cloned()
                .unwrap_or_default();
            Some(PlanNode::Sink {
                name: name.to_string(),
                id,
                span,
                resolved: Some(Box::new(PlanSinkPayload {
                    sink,
                    validated_path: None,
                    fan_out_per_source_file: false,
                })),
            })
        }
        PipelineNode::Route { config, .. } => {
            // One typed program per branch, in `conditions` declaration order —
            // the same order `branches` is collected in below — so route
            // dispatch pairs each program with its branch name positionally.
            let branch_programs = artifacts
                .route_branch_typed
                .get(&id)
                .cloned()
                .unwrap_or_default();
            // A Route lowers only when binding produced one program per branch.
            // A missing or short entry means bind_schema skipped the node
            // (upstream unresolved) or rejected a branch condition — a
            // diagnostic was pushed either way — so the node must not lower into
            // a runtime that would trip `CompiledRoute::from_node`'s 1:1
            // invariant. Mirrors the `typed_get(id)? => None` guard the other
            // operator arms use for a node bind_schema rejected.
            if branch_programs.len() != config.conditions.len() {
                return None;
            }
            Some(PlanNode::Route {
                name: name.to_string(),
                id,
                span,
                mode: config.mode,
                branches: config.conditions.keys().cloned().collect(),
                default: config.default.clone(),
                branch_programs,
            })
        }
        PipelineNode::Merge { header, config } => {
            // Carry mode + declaration order onto the node so a Merge inside a
            // composition body resolves them scope-correctly (the executor's
            // by-name lookup into the top-level config misses body nodes).
            let input_order = header
                .inputs
                .iter()
                .map(|ni| match &ni.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                })
                .collect();
            Some(PlanNode::Merge {
                name: name.to_string(),
                id,
                span,
                mode: config.mode,
                interleave_seed: config.interleave_seed,
                input_order,
                output_schema: schema_from_bound(),
            })
        }
        PipelineNode::Composition { .. } => {
            // Look up the body assigned by bind_composition. If binding
            // failed (E102–E108), there's no entry — omit the node from
            // this partial DAG. The binding errors are already in `diags`
            // and the post-lowering gate turns them into a compile
            // failure, so the omission is never observed by a run.
            let body_id = artifacts
                .composition_body_assignments
                .get(&id)
                .copied()
                .unwrap_or(CompositionBodyId::SENTINEL);
            if body_id == CompositionBodyId::SENTINEL {
                return None;
            }
            // Composition's output schema is the first declared
            // output port's row, not the call-site node name (which
            // has no entry in `artifacts.typed` — compositions don't
            // carry their own CXL body). The downstream
            // `expected_input_schema_in` walk uses this Arc to
            // schema-check records flowing out of the composition.
            let comp_output_schema = artifacts
                .composition_bodies
                .get(&body_id)
                .and_then(|body| body.output_port_rows.values().next())
                .map(|row| {
                    row.fields()
                        .map(|(qf, _)| qf.name.as_ref())
                        .collect::<SchemaBuilder>()
                        .build()
                })
                .unwrap_or_else(|| SchemaBuilder::new().build());
            // What a Sink with `include_unmapped: false` reading the call
            // writes: what the node behind the first output port emits.
            let emits = artifacts
                .composition_bodies
                .get(&body_id)
                .and_then(|body| {
                    let output = *body.output_port_to_node_idx.values().next()?;
                    Some(crate::plan::execution::call_emits(
                        &body.graph,
                        output,
                        &body.port_name_to_node_idx,
                    ))
                })
                .unwrap_or_default();
            Some(PlanNode::Composition {
                name: name.to_string(),
                id,
                span,
                body: body_id,
                output_schema: comp_output_schema,
                emits,
            })
        }
        PipelineNode::Aggregate {
            config: agg_body, ..
        } => {
            // Skip if bind_schema produced no typed program (CXL error).
            let typed = match artifacts.typed_get(id) {
                Some(t) => t.clone(),
                None => return None,
            };
            let agg_cfg = crate::config::AggregateConfig {
                group_by: agg_body.group_by.clone(),
                cxl: agg_body.cxl.source.as_str().to_string(),
                strategy: agg_body.strategy,
                time_window: agg_body.time_window.clone(),
                allowed_lateness: agg_body.allowed_lateness,
            };
            // `typed.field_types` is keyed and ordered by `bind_schema`'s
            // upstream `Row`, so iterating its keys yields the live
            // column layout the aggregator will project against — no
            // separate runtime-schema thread is needed.
            let input_schema: Vec<String> = typed
                .field_types
                .keys()
                .map(|qf| qf.name.to_string())
                .collect();
            let mut compiled_agg =
                match cxl::plan::extract_aggregates(&typed, &agg_cfg.group_by, &input_schema) {
                    Ok(c) => c,
                    Err(errs) => {
                        for e in errs {
                            diags.push(Diagnostic::error(
                                "E210",
                                format!("aggregate extraction failed for {name:?}: {}", e.message),
                                LabeledSpan::primary(span, String::new()),
                            ));
                        }
                        return None;
                    }
                };
            // Default to strict-collateral. The actual retraction-mode
            // flags are derived after `compute_node_properties` runs on
            // the full DAG: a downstream post-pass walks every
            // aggregate, compares its `group_by` against the parent's
            // `ck_set` lattice, and rewrites the flags via
            // `set_retraction_flags(true)` when the aggregate omits
            // any visible CK field. The strict default below is the
            // identity for `set_retraction_flags(false)` so a body
            // mini-DAG that the post-pass also walks stays consistent.
            compiled_agg.set_retraction_flags(false);
            // `schema_from_bound` reads the typed `output_row` produced
            // by `propagate_aggregate` (group-by columns first, then
            // emits) and stamps engine-stamp metadata on the
            // `$ck.<field>` shadow columns that propagate through. The
            // emit-only path used previously omitted any group-by
            // column the user could not cover with an explicit emit
            // (the CXL parser rejects `emit $ck.* = ...`), so engine-
            // stamped group-by columns silently dropped from the
            // aggregate's `output_schema` and the runtime
            // `finalize_group_inner` had no slot to populate from the
            // group key.
            let output_schema = schema_from_bound();
            // Carry the typed program and its distinct-ness on the node so the
            // executor builds its per-group evaluator off the node instead of a
            // separate startup table; `has_distinct` records whether the
            // typed program contains a `distinct` statement.
            let has_distinct = extract_has_distinct(&typed);
            Some(PlanNode::Aggregation {
                name: name.to_string(),
                id,
                span,
                config: agg_cfg,
                compiled: Arc::new(compiled_agg),
                typed,
                has_distinct,
                strategy: AggregateStrategy::Hash,
                output_schema,
                fallback_reason: None,
                skipped_streaming_available: false,
                qualified_sort_order: None,
            })
        }
        // Combine lowers to PlanNode::Combine. Inline fields here are
        // the ones the `ExecutionPlanDag` serializer (which does not see
        // `CompileArtifacts`) must emit for `--explain`:
        //   - `strategy` — planner default is `HashBuildProbe`; the
        //     `select_combine_strategies` post-pass may rewrite it.
        //   - `driving_input` / `build_inputs` — empty until that same
        //     post-pass selects the driver.
        //   - `predicate_summary` — filled here from
        //     `CompileArtifacts.combine_predicates[name]` (populated by
        //     `bind_schema` before lowering runs). Zero-valued when the
        //     combine failed predicate decomposition; the E3xx diagnostic
        //     is already emitted elsewhere in that case.
        //   - `decomposed_from` — non-`None` only on synthetic binary
        //     combines produced by N-ary decomposition; user-authored
        //     nodes lower with `None`.
        // The heavy decomposed programs and per-input schema rows stay
        // in `CompileArtifacts` — no duplication.
        PipelineNode::Combine { config, .. } => {
            use crate::plan::combine::{CombinePredicateSummary, CombineStrategy};
            let predicate_summary = artifacts
                .combine_predicates
                .get(&id)
                .map(CombinePredicateSummary::from_decomposed)
                .unwrap_or_default();
            let resolved_column_map = artifacts
                .combine_resolved_columns
                .get(&id)
                .cloned()
                .unwrap_or_else(|| Arc::new(std::collections::HashMap::new()));
            // Carry the typed `cxl:` body program on the node, mirroring the
            // Transform arm's read into `PlanTransformPayload.typed`. Body and
            // top-level combines both flow through this arm; the `typed` table
            // is keyed by `PlanNodeId`, so the read resolves this node
            // instance's own program even when a top-level and a body combine
            // share a name. `None` is legitimate here — a body-less combine
            // (e.g. `match: collect`) carries no program.
            let typed = artifacts.typed_get(id).cloned();
            // Carry the per-input metadata, decomposed `where:` predicate, and
            // bind-time driving qualifier on the node so combine strategy
            // selection and the executor read them by node instance. All three
            // side-tables are keyed by `PlanNodeId`, so the read resolves this
            // node's own entry even when a top-level and a body combine share a
            // name.
            let combine_inputs = artifacts.combine_inputs.get(&id).cloned();
            let decomposed_predicate = artifacts.combine_predicates.get(&id).cloned();
            let combine_driving = artifacts.combine_driving.get(&id).cloned();
            Some(crate::plan::execution::PlanNode::Combine {
                name: name.to_string(),
                id,
                span,
                strategy: CombineStrategy::HashBuildProbe,
                driving_input: String::new(),
                build_inputs: Vec::new(),
                driving_upstream: None,
                predicate_summary,
                match_mode: config.match_mode,
                on_miss: config.on_miss,
                max_output_rows: config.max_output_rows,
                propagate_ck: config.propagate_ck.clone(),
                decomposed_from: None,
                output_schema: schema_from_bound(),
                resolved_column_map,
                typed,
                combine_inputs,
                decomposed_predicate,
                combine_driving,
            })
        }
        // Reshape lowers to PlanNode::Reshape carrying the parsed config, the
        // audit-widened output schema, and the per-rule typechecked CXL
        // programs (`compiled_rules`) bind_reshape produced. The executor
        // rebuilds its per-rule evaluators off those at dispatch instead of
        // recompiling the rule source — mirroring Aggregation / Route.
        PipelineNode::Reshape { config, .. } => {
            // The per-rule typed programs bind_reshape stored. A missing entry
            // means bind rejected the node (E200 on a rule predicate /
            // assignment / `$doc` use) — skip lowering.
            let compiled_rules = artifacts.reshape_compiled.get(&id)?.clone();
            // bind_reshape inserts the entry only when every rule compiled, so
            // the count matches; guard defensively against a short set the way
            // the Route arm guards `branch_programs`.
            if compiled_rules.len() != config.rules.len() {
                return None;
            }
            // bind_reshape stores the validated order beside the rules on a
            // clean bind, so a missing entry is the same rejection.
            let order_by = artifacts.group_order_by.get(&id)?.clone();
            Some(crate::plan::execution::PlanNode::Reshape {
                name: name.to_string(),
                id,
                span,
                config: config.clone(),
                order_by,
                output_schema: schema_from_bound(),
                compiled_rules,
            })
        }
        // Cull lowers to PlanNode::Cull carrying the parsed config, the
        // (unchanged) upstream output schema, and the OR-combined
        // `drop_group_when` decision aggregate. The executor evaluates that
        // decision aggregate per group off the node — mirroring Aggregation —
        // instead of recompiling the predicate at dispatch.
        PipelineNode::Cull { config, .. } => {
            // The OR-combined decision program bind_cull stored. A missing
            // entry means bind rejected the node (E200 on a rule predicate /
            // removed_to) — skip lowering.
            let typed = artifacts.cull_decision_typed.get(&id)?.clone();
            // bind_cull stores the validated order only on a clean bind.
            let order_by = artifacts.group_order_by.get(&id)?.clone();
            // Extract the decision aggregate from the typed program (mirrors
            // the Aggregate arm). `typed.field_types` is keyed and ordered by
            // bind's upstream Row, so its keys are the live column layout the
            // aggregate projects against — no runtime schema thread needed.
            let input_schema: Vec<String> = typed
                .field_types
                .keys()
                .map(|qf| qf.name.to_string())
                .collect();
            let compiled =
                match cxl::plan::extract_aggregates(&typed, &config.partition_by, &input_schema) {
                    Ok(c) => c,
                    Err(errs) => {
                        for e in errs {
                            diags.push(Diagnostic::error(
                                "E210",
                                format!(
                                    "cull decision-aggregate extraction failed for {name:?}: {}",
                                    e.message
                                ),
                                LabeledSpan::primary(span, String::new()),
                            ));
                        }
                        return None;
                    }
                };
            Some(crate::plan::execution::PlanNode::Cull {
                name: name.to_string(),
                id,
                span,
                config: config.clone(),
                order_by,
                output_schema: schema_from_bound(),
                compiled: Arc::new(compiled),
                typed,
            })
        }
        // Envelope lowers carrying the framing strategy, the body's (unchanged)
        // output schema, and — when a `header:` port is wired — the producer
        // name of that header stream. The resolved `header_upstream` NodeIndex
        // stays `None` here because the DAG edges (and any spliced correlation
        // Sort) do not exist until after lowering; the
        // `resolve_envelope_header_upstreams` post-pass fills it. A missing
        // typed entry means bind_schema could not resolve the body input — skip.
        PipelineNode::Envelope { header, config } => {
            artifacts.typed_get(id)?;
            let header_input = header
                .header
                .as_ref()
                .map(|h| match &h.value {
                    crate::config::node_header::NodeInput::Single(s) => s.clone(),
                    crate::config::node_header::NodeInput::Port { node, port } => {
                        format!("{node}.{port}")
                    }
                })
                .unwrap_or_default();
            // The compiled header/footer synthesis (when the node declared a
            // `config.header:` / `config.footer:` map) was built during binding
            // against the body input row and stashed in `CompileArtifacts`;
            // attach it here. Absent → the node synthesizes nothing.
            let synthesis = artifacts.envelope_synthesis.get(&id).map(Arc::clone);
            Some(crate::plan::execution::PlanNode::Envelope {
                name: name.to_string(),
                id,
                span,
                strategy: config.strategy,
                header_input,
                header_upstream: None,
                output_schema: schema_from_bound(),
                synthesis,
            })
        }
    }
}
