//! Full pipeline compilation (`PipelineConfig::compile` and `compile_with_diagnostics`).

use super::super::*;
use super::PipelineConfig;
use super::lineage_and_doc::{
    DocSchema, build_node_source_sets, closed_doc_path_problem, doc_schema_for,
    first_non_concrete_column, generic_output_envelope, input_full_reference,
    resolve_producer_port, rest_doc_access_diagnostic, segment_positional_doc_path_problem,
};
use super::lowering::{LoweringCtx, lower_node_to_plan_node};
use super::shadow_group_by::{
    extend_aggregate_group_by_with_shadow, extend_aggregate_group_by_with_shadow_in_body,
};
use clinker_core_types::QuoteName;

impl PipelineConfig {
    /// Compile `self.nodes` into a [`crate::plan::CompiledPlan`].
    ///
    /// Walks the unified `nodes:` taxonomy and builds a
    /// [`crate::plan::CompiledPlan`] wrapping an
    /// [`crate::plan::execution::ExecutionPlanDag`] populated with
    /// enriched [`crate::plan::execution::PlanNode`] variants whose
    /// `span` fields point back into the originating YAML document and
    /// whose `resolved` payloads carry the fully-resolved per-variant
    /// configuration.
    ///
    /// On error, returns the accumulated diagnostics from the topology
    /// pre-pass plus any per-variant lowering errors. Composition binding
    /// errors (E102–E108) are fatal: an unresolvable `use:` or an
    /// ill-bound call site fails compile rather than dropping the
    /// composition node and letting the run write zero records with no
    /// diagnostic.
    pub fn compile(
        &self,
        ctx: &CompileContext,
    ) -> Result<crate::plan::CompiledPlan, Vec<clinker_core_types::Diagnostic>> {
        let (plan, _warnings) = self.compile_with_diagnostics(ctx)?;
        Ok(plan)
    }

    /// Like [`compile`], but also returns non-fatal diagnostics (warnings)
    /// that were collected during compilation. On error, all diagnostics
    /// (errors + warnings) are in the `Err` variant as before.
    pub fn compile_with_diagnostics(
        &self,
        ctx: &CompileContext,
    ) -> Result<
        (
            crate::plan::CompiledPlan,
            Vec<clinker_core_types::Diagnostic>,
        ),
        Vec<clinker_core_types::Diagnostic>,
    > {
        use crate::config::composition::scan_workspace_signatures;
        use crate::plan::CompiledPlan;
        use crate::plan::execution::{
            DependencyType, ExecutionPlanDag, ParallelismProfile, PlanEdge, PlanNode,
        };
        use clinker_core_types::span::Span;
        use clinker_core_types::{Diagnostic, LabeledSpan};
        use petgraph::graph::{DiGraph, NodeIndex};
        use std::collections::HashMap;

        // Stage 0: pre-compile structural overlay pass (channel/group system).
        //
        // When the compile context carries resolved overlay ops, splice them
        // into a working copy of the base AST and compile the EFFECTIVE plan
        // through the ordinary path below — so schema binding, typecheck, and
        // lowering all see the post-overlay DAG. The op stream is re-ordered by
        // the engine into fixed (layer-precedence, declaration) order, so the
        // result depends only on each op's layer identity, never on the order
        // the layers were concatenated in. A plain pipeline (no overlay ops)
        // skips this branch entirely and compiles byte-identically to before.
        //
        // Two failure surfaces stay anchored to the offending op, not the base
        // pipeline: a structural op that cannot apply (missing target, orphaning
        // remove, breaking schema patch) fails here with an op-spanned E114;
        // ill-typed CXL introduced by an op (a bad `set config.cxl`, a spliced
        // node whose body does not typecheck) is caught unchanged by the normal
        // `bind_schema` pass below, anchored to the op because the engine stamps
        // each injected / replaced node with the op's source location.
        if !ctx.overlay_ops.is_empty() {
            let (effective, schema_prov) = self.with_structural_overlay(&ctx.overlay_ops, ctx)?;
            let (mut plan, warnings) =
                effective.compile_with_diagnostics(&ctx.without_overlay_ops())?;
            // Lay the layered schema attribution recorded while the overlay ops
            // were applied over the Base-only seed the tail compile produced.
            plan.merge_schema_provenance(schema_prov);
            return Ok((plan, warnings));
        }

        // Stage 1-4: name/topology/path validation pre-pass.
        let mut diags = self.compile_topology_only(ctx);
        // Hard-error stop: stages 1-4 already collected; stage 5
        // refuses to lower if any error-severity diagnostic is present.
        let has_errors = diags
            .iter()
            .any(|d| matches!(d.severity, clinker_core_types::Severity::Error));
        if has_errors {
            return Err(diags);
        }

        // Stage 4.4: workspace composition scan.
        // If this pipeline has any composition nodes, scan the workspace
        // root resolved in `ctx` for `.comp.yaml` signatures and append
        // any scan-level diagnostics (E101) to the compile diagnostics
        // list. Pipelines without compositions skip the scan entirely so
        // non-composition tests and benches are not coupled to workspace
        // fixture validity.
        //
        // The resulting symbol table is built and dropped here — body
        // resolution carries it forward onto CompiledPlan.
        let has_compositions = self
            .nodes
            .iter()
            .any(|n| matches!(&n.value, PipelineNode::Composition { .. }));
        let symbol_table: crate::config::composition::CompositionSymbolTable = if has_compositions {
            match scan_workspace_signatures(ctx.workspace_root()) {
                Ok(table) => std::sync::Arc::try_unwrap(table).unwrap_or_else(|arc| (*arc).clone()),
                Err(mut scan_diags) => {
                    diags.append(&mut scan_diags);
                    let has_errors = diags
                        .iter()
                        .any(|d| matches!(d.severity, clinker_core_types::Severity::Error));
                    if has_errors {
                        return Err(diags);
                    }
                    indexmap::IndexMap::new()
                }
            }
        } else {
            indexmap::IndexMap::new()
        };

        // Stage 4.5: compile-time CXL typecheck.
        // Walks `self.nodes` in declaration order (topologically sound
        // per stage-3 validation), seeds each source's schema from its
        // author-declared `schema:` block, and typechecks every
        // CXL-bearing node against the propagated upstream schema.
        // CXL compile diagnostics (E202 parse / E203 name-resolution /
        // E200 type) surface here with per-node spans. Also recurses into
        // composition bodies via bind_composition, populating
        // CompileArtifacts.composition_bodies.
        let scoped_vars_registry =
            build_scoped_vars_registry(self.pipeline.vars.as_ref(), &self.nodes);
        // Channel `sources:` patches addressed at a source inside a composition
        // body were deferred by `apply_source_patches` (the body is expanded
        // only here). Thread them to `bind_composition` through the compile
        // context so each body binds in its patched form. A plain pipeline —
        // or a channel that only patches top-level sources — leaves the map
        // empty and reuses the incoming context untouched.
        let patched_ctx;
        let bind_ctx = if self.body_source_patches.is_empty() {
            ctx
        } else {
            let mut c = ctx.clone();
            c.body_source_patches = self.body_source_patches.clone();
            patched_ctx = c;
            &patched_ctx
        };
        let mut artifacts = crate::plan::bind_schema::bind_schema(
            &self.nodes,
            &mut diags,
            bind_ctx,
            &symbol_table,
            &ctx.pipeline_dir,
            scoped_vars_registry,
        );

        crate::plan::bind_schema::validate_dlq_per_source(
            self.error_handling.dlq.as_ref(),
            &self.nodes,
            &mut diags,
        );
        crate::plan::bind_schema::validate_output_path_collisions(
            &self.nodes,
            self.error_handling.dlq.as_ref(),
            &mut diags,
        );
        // After composition expansion, so a body transform and a top-level one
        // declaring one event name are finally compared against each other.
        crate::plan::bind_schema::validate_log_event_shapes(&self.nodes, &artifacts, &mut diags);

        // Early-abort optimization: CXL compile errors (parse E202,
        // name-resolution E203, type E200), source-schema errors (E201),
        // source-CK validation errors (E153), and DLQ/output-path errors
        // (E317/E318) make per-variant lowering meaningless, so stop here
        // rather than lowering a plan that cannot run. Every other
        // error-severity diagnostic — composition-binding errors
        // (E102–E108) included — is caught by the post-lowering gate,
        // which lets lowering accumulate the full diagnostic set first.
        let has_cxl_errors = diags.iter().any(|d| {
            matches!(d.severity, clinker_core_types::Severity::Error)
                && matches!(
                    d.code.as_str(),
                    "E200" | "E202" | "E203" | "E201" | "E153" | "E317" | "E318"
                )
        });
        if has_cxl_errors {
            return Err(diags);
        }

        // ── Stage 5: per-variant lowering + enrichment ─────────────
        //
        // The lowering step produces a structurally complete
        // `ExecutionPlanDag` that the executor can run without
        // re-compilation. Per-variant lowering gets its enrichment
        // inputs (analyzer report, window configs, dedup'd indices)
        // from the helpers below, all of which were previously only
        // exercised by the deleted
        // `ExecutionPlanDag::compile_with_runtime_schema` path — the
        // two compile sites have converged onto this one.
        let source_configs: Vec<crate::config::SourceConfig> =
            self.source_configs().cloned().collect();
        let sink_configs: Vec<crate::config::SinkConfig> = self.sink_configs().cloned().collect();
        let primary_source: String = source_configs
            .first()
            .map(|s| s.name.clone())
            .unwrap_or_default();

        // Harvest planner entries (name + analytic_window) directly off
        // Transform/Aggregate/Route nodes in declaration order. The
        // resulting `entries` array is parallel to `window_configs`;
        // its index is reused as the `transform_index` in raw index
        // requests built after the graph topology is known.
        // Source/Output/Merge/Composition/Combine variants do not
        // contribute (they don't carry `analytic_window` or CXL
        // programs the analyzer pass would consume).
        struct PlannerEntry {
            name: String,
            analytic_window: Option<AnalyticWindowSpec>,
        }
        let entries: Vec<PlannerEntry> = self
            .nodes
            .iter()
            .filter_map(|spanned| match &spanned.value {
                PipelineNode::Transform {
                    header,
                    config: body,
                } => Some(PlannerEntry {
                    name: header.name.clone(),
                    analytic_window: body.analytic_window.clone(),
                }),
                PipelineNode::Aggregate { header, .. } => Some(PlannerEntry {
                    name: header.name.clone(),
                    analytic_window: None,
                }),
                PipelineNode::Route { header, .. } => Some(PlannerEntry {
                    name: header.name.clone(),
                    analytic_window: None,
                }),
                PipelineNode::Source { .. }
                | PipelineNode::Sink { .. }
                | PipelineNode::Merge { .. }
                | PipelineNode::Reshape { .. }
                | PipelineNode::Cull { .. }
                | PipelineNode::Envelope { .. }
                | PipelineNode::Composition { .. }
                | PipelineNode::Combine { .. } => None,
            })
            .collect();
        let mut entries_by_name: HashMap<String, usize> = HashMap::new();
        for (i, e) in entries.iter().enumerate() {
            entries_by_name.insert(e.name.clone(), i);
        }
        // Top-level node-name → `PlanNodeId`. Consumers below that hold a
        // user-facing top-level name (the analyzer feed, the `$doc`
        // source-attribution walk, the E150e array-window guard) resolve
        // name → id → side-table through it.
        let top_level_ids: HashMap<&str, crate::plan::PlanNodeId> =
            artifacts.top_level_name_ids(&self.nodes);
        let compiled_refs: Vec<(&str, &cxl::typecheck::pass::TypedProgram)> = entries
            .iter()
            .filter_map(|e| {
                // `entries` is the top-level analytic node list; analysis is
                // top-level-only, so resolve each program by its id.
                top_level_ids
                    .get(e.name.as_str())
                    .and_then(|id| artifacts.typed_get(*id))
                    .map(|tp| (e.name.as_str(), tp.as_ref()))
            })
            .collect();
        let report = cxl::analyzer::analyze_all(&compiled_refs);

        // Collect the `$doc` envelope paths every program references, so
        // each lowered Source carries its declared document-path set for
        // the reader. The walk covers EVERY typed program in the compile
        // artifacts — not just the `entries` subset that feeds the
        // analyzer — because `$doc` is valid in Combine predicates /
        // residual filters / emit bodies and in composition-body
        // programs, all of which land in `artifacts.typed` under their
        // node name (body programs are inserted there by the recursive
        // bind_schema pass). Combine `where:` predicates and Route branch
        // conditions are typed into separate side-tables and chained in
        // below. Missing any of them would drop a referenced path from the
        // declared set.
        // Attribute `$doc` paths by each program's `PlanNodeId`, not its
        // bare name, so a node named the same at top level and inside a
        // composition body keeps its own `$doc` paths attributed to its own
        // scope's source(s). The id is `Copy` (`Ord + Clone` as the
        // collector needs), so the pairs carry it by value.
        let doc_refs: Vec<(crate::plan::PlanNodeId, &cxl::typecheck::pass::TypedProgram)> =
            artifacts
                .typed
                .iter()
                .map(|(id, tp)| (*id, tp.as_ref()))
                // A Combine's node-keyed `typed` entry holds only its `cxl:` body;
                // its `where:` predicate program lives in a separate side-table, so
                // include those too — a `$doc` access used only in a predicate
                // would otherwise be dropped.
                .chain(
                    artifacts
                        .combine_where_typed
                        .iter()
                        .map(|(id, tp)| (*id, tp.as_ref())),
                )
                // A Route's node-keyed `typed` entry is an empty body; its
                // branch-condition programs live in a separate side-table, one per
                // branch. Include each so a `$doc` access used only in a route
                // condition is still reachable.
                .chain(
                    artifacts
                        .route_branch_typed
                        .iter()
                        .flat_map(|(id, programs)| {
                            programs.iter().map(move |tp| (*id, tp.as_ref()))
                        }),
                )
                .collect();
        let doc_path_set = cxl::analyzer::doc_paths::collect_doc_paths(&doc_refs);
        // Anchor each `$doc` diagnostic at the offending node's source line,
        // keyed by `PlanNodeId`. Top-level node lines come from the
        // saphyr-captured YAML position (zip the minted ids with each
        // node's line); a composition-body node (not present in
        // `self.nodes`) has no entry and falls back to a synthetic span.
        // Shared by the E340 unresolvable-index pass and the E341
        // undeclared-path pass below.
        let doc_node_line: HashMap<crate::plan::PlanNodeId, u32> = self
            .nodes
            .iter()
            .zip(artifacts.top_level_node_ids.iter())
            .filter_map(|(sp, id)| {
                let line = sp.referenced.line();
                (line > 0).then_some((*id, line as u32))
            })
            .collect();
        // Top-level node-name → source line, for diagnostics keyed by a
        // user-facing source name rather than a node id (the REST-envelope
        // E349 pass below).
        let doc_node_line_by_name: HashMap<&str, u32> = self
            .nodes
            .iter()
            .filter_map(|sp| {
                let line = sp.referenced.line();
                (line > 0).then(|| (sp.value.name(), line as u32))
            })
            .collect();
        if !doc_path_set.unresolvable.is_empty() {
            for (node_id, d) in &doc_path_set.unresolvable {
                // doc_node_line is top-level-only; a body node has no entry
                // and falls back to SYNTHETIC.
                let primary = match doc_node_line.get(node_id) {
                    Some(&line) => Span::line_only(line),
                    None => Span::SYNTHETIC,
                };
                let mut diag = Diagnostic::error(
                    "E340",
                    d.message.clone(),
                    LabeledSpan::primary(primary, String::new()),
                );
                if let Some(help) = &d.help {
                    diag = diag.with_help(help.clone());
                }
                diags.push(diag);
            }
            return Err(diags);
        }
        // Attribute each collected `$doc` path to the source(s) it flows
        // from: trace every referencing node back through the DAG to its
        // upstream Source set and stamp the path onto only those sources.
        // A `$doc` access carries no source qualifier, so a multi-source
        // run must not stamp the pipeline-wide union onto every source —
        // a source would otherwise be told to extract envelope sections
        // its own document never declares.
        let node_sources = build_node_source_sets(&self.nodes, &top_level_ids, &artifacts);
        let mut doc_paths_by_source: HashMap<String, std::collections::BTreeSet<_>> =
            HashMap::new();
        for (doc_path, nodes) in &doc_path_set.by_node {
            for node_id in nodes {
                let Some(sources) = node_sources.get(node_id) else {
                    continue;
                };
                for source in sources {
                    doc_paths_by_source
                        .entry(source.clone())
                        .or_default()
                        .insert(doc_path.clone());
                }
            }
        }
        let mut declared_doc_paths: HashMap<String, Vec<cxl::analyzer::doc_paths::DocPath>> =
            doc_paths_by_source
                .into_iter()
                .map(|(source, paths)| (source, paths.into_iter().collect()))
                .collect();
        // Output-envelope reconstruction is a SECOND consumer of `$doc`
        // sections, beyond CXL `$doc.*` references: an Output's
        // `header_from_doc` / `footer_from_doc` echoes a whole section, but it
        // appears in no program, so the readers' path-pruned pre-scan would
        // not extract it. Register each enveloped section's declared fields as
        // doc paths against the source(s) feeding that Output, so the reader
        // retains the section. The reader extracts the whole declared section
        // once any of its fields is wanted, so one path per declared field is
        // sufficient.
        //
        // These registered paths drive the reader's path-pruned extraction
        // (consumed at the `declared_doc_paths` stamp below); they do NOT
        // flow through the `doc_schema_for` / E341/E348 validation pass,
        // which iterates `doc_path_set.by_node` (the CXL `$doc.*` refs) and
        // never sees this register map. A header/footer naming an undeclared
        // section is rejected separately by E346 below, so an absent section
        // here is fine.
        //
        // `source_by_name` is shared by this register block and the
        // E341/E348/E349 validation pass below — one index over the source
        // configs serves both.
        let source_by_name: HashMap<&str, &crate::config::SourceConfig> = source_configs
            .iter()
            .map(|s| (s.name.as_str(), s))
            .collect();
        for output in self.sink_configs() {
            if !output.reconstruct_envelope {
                continue;
            }
            let Some((env_cfg, _)) = generic_output_envelope(&output.format) else {
                continue;
            };
            let sections: Vec<&str> = [
                env_cfg.header_from_doc.as_deref(),
                env_cfg.footer_from_doc.as_deref(),
            ]
            .into_iter()
            .flatten()
            .collect();
            if sections.is_empty() {
                continue;
            }
            let Some(feeding) = top_level_ids
                .get(output.name.as_str())
                .and_then(|id| node_sources.get(id))
            else {
                continue;
            };
            for source_name in feeding {
                let Some(source) = source_by_name.get(source_name.as_str()) else {
                    continue;
                };
                let Some(envelope) = source.envelope.as_ref() else {
                    continue;
                };
                let paths = declared_doc_paths.entry(source_name.clone()).or_default();
                for section_name in &sections {
                    let Some(section) = envelope.sections.get(*section_name) else {
                        continue;
                    };
                    for field in section.fields.keys() {
                        let path = cxl::analyzer::doc_paths::DocPath {
                            section: Box::from(*section_name),
                            field: Box::from(field.as_str()),
                            indices: Vec::new(),
                        };
                        if !paths.contains(&path) {
                            paths.push(path);
                        }
                    }
                }
            }
        }
        // Cross-check every referenced `$doc.<section>.<field>` against the
        // schema the feeding source's reader will actually serve. Without
        // this a typo (`$doc.Summry.total` against a declared `Summary`)
        // compiles silently and resolves to `Value::Null` at run time; the
        // cxl typechecker cannot catch it because `$doc.*` types as `Any`
        // with no envelope context in scope. The schema differs by source:
        //
        // - REST transport (E349): a `rest` source buffers no document, so
        //   any `$doc` access against it can never resolve — rejected
        //   outright regardless of declared format.
        // - Closed (E341): XML/JSON readers serve exactly the declared
        //   `envelope:` sections/fields. The declaration is the
        //   authoritative closed schema, so an omitted path is a genuine
        //   typo.
        // - Segment/positional (E348): X12/EDIFACT/HL7 synthesize nested
        //   levels (`functional_group`/`transaction_set`/`batch`) keyed by
        //   positional `eNN`/`fNN` elements beyond the declared header. A
        //   path is checked against that known synthesized vocabulary plus
        //   any user-declared section/field, so a typo or out-of-range
        //   positional element is caught without false-positiving on a
        //   legitimate wire path.
        // - Closed (E341) for a multi-record CSV/fixed-width source: a
        //   `discriminator:` + `records:` schema exposes each `record_type`
        //   envelope section, and the reader serves exactly that section's
        //   declared `fields:` (coerced from the matched header record), so
        //   the same closed-schema check applies.
        // - Unvalidated: plain (single-record) CSV/fixed-width, SWIFT (see
        //   `doc_schema_for`).
        //
        // `doc_schema_for` is keyed once per source here, not rebuilt on
        // every (path × node × source) iteration of the loop below — a
        // `SegmentPositional` schema allocates its synthesized-section
        // vector, so recomputing it per reference would be wasteful. Keyed
        // off `source_bodies()` rather than `source_configs` because the
        // multi-record classification needs the resolved `SourceSchema`,
        // which lives on the body, not the format-layer `SourceConfig`.
        let doc_schema_by_source: HashMap<&str, DocSchema> = self
            .source_bodies()
            .map(|body| {
                (
                    body.source.name.as_str(),
                    doc_schema_for(&body.source, &body.schema),
                )
            })
            .collect();
        // E349 — a `rest` source that declares an `envelope:` block. The
        // declaration is always inert (a REST pull buffers no document), so
        // reject it even when no downstream node reads `$doc` from the
        // source. The per-`$doc`-access E349 below covers the complementary
        // case: a `$doc` read against a REST source that declared no
        // envelope.
        for source in &source_configs {
            if let SourceTransport::Rest(_) = source.transport
                && source.envelope.is_some()
            {
                let primary = doc_node_line_by_name
                    .get(source.name.as_str())
                    .map(|&line| Span::line_only(line))
                    .unwrap_or(Span::SYNTHETIC);
                diags.push(
                    Diagnostic::error(
                        "E349",
                        format!(
                            "the rest source {} declares an `envelope:` block, but a rest \
                             source pulls records page by page over HTTP and buffers no \
                             document — the declared sections are inert and every \
                             `$doc.<section>.<field>` against this source resolves to null",
                            source.name.quoted_name()
                        ),
                        LabeledSpan::primary(primary, String::new()),
                    )
                    .with_help(
                        "remove the `envelope:` block from this rest source; envelope \
                         sections are a file-document concept. Pull document-level metadata \
                         into record fields through the API's response shape (`record_path`, \
                         `split_to_rows`) instead"
                            .to_string(),
                    ),
                );
            }
        }
        // E356 — a plain single-schema CSV or fixed-width source that
        // declares an `envelope:` block. A plain flat file carries no
        // header/trailer structure to pre-scan, so the declared sections
        // are never populated and every `$doc.<section>.<field>` against
        // the source resolves to null. Reject it at plan time, mirroring
        // the E349 REST case above: both declare an envelope on a
        // shape/transport that buffers no document, so the declaration is
        // inert. Multi-record CSV/fixed-width sources (a `discriminator:` +
        // `records:` block) DO expose an extractable header record and
        // compile unaffected. The guard fires only on the resolved
        // single-record `Columns` shape — not the as-yet-unresolved
        // external `File` schema (which may itself be multi-record, so
        // rejecting it here would false-positive) nor the synthesized
        // `Generated` positional form. The transport guard keeps this off
        // REST sources, where the E349 pass above already owns the
        // rejection.
        for body in self.source_bodies() {
            let source = &body.source;
            if matches!(source.transport, SourceTransport::File)
                && matches!(
                    source.format,
                    InputFormat::Csv(_) | InputFormat::FixedWidth(_)
                )
                && matches!(body.schema, clinker_format::SourceSchema::Columns(_))
                && source.envelope.is_some()
            {
                let primary = doc_node_line_by_name
                    .get(source.name.as_str())
                    .map(|&line| Span::line_only(line))
                    .unwrap_or(Span::SYNTHETIC);
                let fmt = source.format.format_name();
                diags.push(
                    Diagnostic::error(
                        "E356",
                        format!(
                            "the {fmt} source {} declares an `envelope:` block, but a plain \
                             single-schema {fmt} source carries no header/trailer structure to \
                             extract — the declared sections are inert and every \
                             `$doc.<section>.<field>` against this source resolves to null",
                            source.name.quoted_name()
                        ),
                        LabeledSpan::primary(primary, String::new()),
                    )
                    .with_help(
                        "remove the `envelope:` block from this source, or declare a multi-record \
                         schema (a `discriminator:` + `records:` block) if the file carries \
                         header/trailer records; the `record_type` extract that exposes \
                         `$doc.<section>.<field>` sections applies only to a multi-record CSV / \
                         fixed-width source"
                            .to_string(),
                    ),
                );
            }
        }
        // Every per-source multi-value gate (E360, E361, E358), the
        // source-to-output E359 gate, and the E363 `record_path` grammar gate,
        // run over this pipeline's own nodes. The same passes run again inside
        // `bind_composition` over each composition body's node list, which never
        // appears here: the body file is re-read and bound separately, so a body
        // source gated only from this loop would be gated by nothing at all.
        for fault in crate::config::multi_value::source_node_faults(&self.nodes)
            .into_iter()
            .chain(crate::config::multi_value::sink_node_faults(&self.nodes))
            .chain(crate::config::record_path::record_path_faults(&self.nodes))
        {
            let primary = doc_node_line_by_name
                .get(self.nodes[fault.node_index].value.name())
                .map(|&line| Span::line_only(line))
                .unwrap_or(Span::SYNTHETIC);
            diags.push(
                Diagnostic::error(
                    fault.code,
                    fault.message,
                    LabeledSpan::primary(primary, String::new()),
                )
                .with_help(fault.help),
            );
        }
        for fault in crate::config::output_mapping::output_mapping_faults_spanned(&self.nodes) {
            let primary = fault
                .item_line
                .map(Span::line_only)
                .or_else(|| {
                    doc_node_line_by_name
                        .get(self.nodes[fault.node_index].value.name())
                        .map(|&line| Span::line_only(line))
                })
                .unwrap_or(Span::SYNTHETIC);
            diags.push(
                Diagnostic::error(
                    fault.code,
                    fault.message,
                    LabeledSpan::primary(primary, String::new()),
                )
                .with_help(fault.help),
            );
        }
        for (doc_path, ref_nodes) in &doc_path_set.by_node {
            for node_id in ref_nodes {
                let Some(sources) = node_sources.get(node_id) else {
                    continue;
                };
                for source_name in sources {
                    let Some(source) = source_by_name.get(source_name.as_str()) else {
                        continue;
                    };
                    let primary = match doc_node_line.get(node_id) {
                        Some(&line) => Span::line_only(line),
                        None => Span::SYNTHETIC,
                    };
                    // A REST source has no buffered document; a `$doc`
                    // access against it can never resolve. Reject before
                    // the format-shaped schema check, which does not model
                    // the transport.
                    if let SourceTransport::Rest(_) = source.transport {
                        diags.push(rest_doc_access_diagnostic(&source.name, doc_path, primary));
                        continue;
                    }
                    let problem = match doc_schema_by_source.get(source_name.as_str()) {
                        Some(DocSchema::Closed) => closed_doc_path_problem(source, doc_path),
                        Some(DocSchema::SegmentPositional(schema)) => {
                            segment_positional_doc_path_problem(source, schema, doc_path)
                        }
                        Some(DocSchema::Unvalidated) | None => None,
                    };
                    let Some(problem) = problem else {
                        continue;
                    };
                    diags.push(
                        Diagnostic::error(
                            problem.code,
                            problem.message,
                            LabeledSpan::primary(primary, String::new()),
                        )
                        .with_help(problem.help),
                    );
                }
            }
        }
        if diags
            .iter()
            .any(|d| d.code == "E341" || d.code == "E348" || d.code == "E349" || d.code == "E356")
        {
            return Err(diags);
        }
        // Keep an analysis-by-name index so we can surface the analysis
        // alongside its matching entry regardless of filter order.
        let mut analysis_by_name: HashMap<String, &cxl::analyzer::TransformAnalysis> =
            HashMap::new();
        for a in &report.transforms {
            analysis_by_name.insert(a.name.clone(), a);
        }
        let window_configs: Vec<Option<AnalyticWindowSpec>> =
            entries.iter().map(|e| e.analytic_window.clone()).collect();
        // Validate: if a transform uses window.* but has no analytic_window, error.
        for (i, analysis) in report.transforms.iter().enumerate() {
            if !analysis.window_calls.is_empty() {
                let entry_idx = entries_by_name.get(&analysis.name).copied().unwrap_or(i);
                if window_configs
                    .get(entry_idx)
                    .map(|w| w.is_none())
                    .unwrap_or(true)
                {
                    diags.push(Diagnostic::error(
                        "E003",
                        format!(
                            "transform {} uses window.* functions but declares no analytic_window",
                            analysis.name.quoted_name()
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                }
            }
        }
        // E003 — every cross-source `wc.source: <name>` must name a
        // declared source. The full `RawIndexRequest` set is built later
        // (after the DAG topology is known so node-rooted windows can
        // pin their `PlanIndexRoot::Node { upstream, .. }` to a real
        // NodeIndex), but the unknown-source diagnostic does not depend
        // on graph topology and runs first.
        for (i, wc_opt) in window_configs.iter().enumerate() {
            if let Some(wc) = wc_opt {
                let source = wc.source.clone().unwrap_or_else(|| primary_source.clone());
                if !source_configs.iter().any(|inp| inp.name == source) {
                    diags.push(Diagnostic::error(
                        "E003",
                        format!(
                            "transform {} references unknown source {} in analytic_window",
                            (entries[i].name).quoted_name(),
                            source.quoted_name()
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                }
            }
        }
        // Build source DAG + output projections.
        let source_dag = crate::plan::execution::build_source_dag(
            &source_configs,
            &window_configs,
            &primary_source,
        )
        .map_err(|e| {
            vec![Diagnostic::error(
                "E003",
                format!("source DAG construction failed: {e}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            )]
        })?;
        let output_projections: Vec<crate::plan::execution::OutputSpec> = sink_configs
            .iter()
            .map(|o| crate::plan::execution::OutputSpec {
                name: o.name.clone(),
                mapping: o
                    .mapping
                    .as_ref()
                    .map(|m| m.entries().to_vec())
                    .unwrap_or_default(),
                exclude: o.exclude.clone().unwrap_or_default(),
                include_unmapped: o.include_unmapped,
            })
            .collect();

        let mut graph = DiGraph::<PlanNode, PlanEdge>::new();
        let mut name_to_idx: HashMap<String, NodeIndex> = HashMap::new();

        // Phase 1: insert one PlanNode per spanned-PipelineNode.
        // Transform + Aggregate variants draw their enrichment from
        // the analyzer report / window configs; other variants ignore
        // the LoweringCtx fields. Window-bearing Transforms are
        // emitted with `window_index = None`; a post-edge-wiring pass
        // populates the deduplicated index list and backfills the
        // field once the upstream `NodeIndex` is known.
        for (position, spanned) in self.nodes.iter().enumerate() {
            // Thread the real source line number off the saphyr
            // `Spanned<PipelineNode>::referenced` Location.
            // (c) If saphyr did not capture a line (the documented
            // tagged-enum + flatten edge case), fall back to
            // `Span::SYNTHETIC`.
            let saphyr_line = spanned.referenced.line();
            let span = if saphyr_line > 0 {
                Span::line_only(saphyr_line as u32)
            } else {
                Span::SYNTHETIC
            };
            let node = &spanned.value;
            let name = node.name().to_string();
            let entry_idx = entries_by_name.get(&name).copied();
            let lowering_ctx = LoweringCtx {
                analysis: analysis_by_name.get(name.as_str()).copied(),
                window_config: entry_idx.and_then(|i| window_configs[i].as_ref()),
                primary_source: primary_source.as_str(),
            };
            // Stamp the id minted by `bind_schema` for this declaration
            // position. Indexing by ORIGINAL position (not lowered-node
            // count) keeps the pairing correct even when an earlier node
            // bound but did not lower (e.g. a failed-binding composition).
            let id = artifacts.top_level_node_ids[position];
            let plan_node =
                lower_node_to_plan_node(node, id, span, &artifacts, &lowering_ctx, &mut diags);
            if let Some(pn) = plan_node {
                let idx = graph.add_node(pn);
                name_to_idx.insert(name, idx);
            }
        }

        // Phase 2: wire edges from each consumer's input(s) to itself.
        // Undeclared producer references were already diagnosed by the
        // unified `resolve_all_input_references` pass at stage 3.5.
        // This loop only adds graph edges; missing producers are
        // silently skipped here because the diagnostic has already fired.
        fn strip_port_for_edge(r: &str) -> &str {
            r.split('.').next().unwrap_or(r)
        }
        for spanned in &self.nodes {
            let node = &spanned.value;
            let consumer_name = node.name().to_string();
            let Some(&consumer_idx) = name_to_idx.get(consumer_name.as_str()) else {
                continue;
            };
            let mut wire = |producer_full: &str, port: Option<String>| {
                let producer_key = strip_port_for_edge(producer_full);
                if let Some(&producer_idx) = name_to_idx.get(producer_key) {
                    // Tag the edge with the producer output port it draws
                    // from so the dispatcher routes Route branches off the
                    // live graph; `None` for single-output producers.
                    let producer_port = resolve_producer_port(
                        &graph[producer_idx],
                        producer_full,
                        producer_key,
                        &consumer_name,
                    );
                    graph.add_edge(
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
            match node {
                PipelineNode::Source { .. } => {}
                PipelineNode::Transform { header, .. }
                | PipelineNode::Aggregate { header, .. }
                | PipelineNode::Route { header, .. }
                | PipelineNode::Reshape { header, .. }
                | PipelineNode::Cull { header, .. }
                | PipelineNode::Sink { header, .. } => {
                    wire(&input_full_reference(&header.input.value), None);
                }
                PipelineNode::Composition {
                    inputs: call_inputs,
                    ..
                } => {
                    // Composition's named-port `inputs:` map is the
                    // authoritative call-site binding. Each entry
                    // produces one port-tagged incoming edge — the
                    // dispatcher walks live incoming edges and reads
                    // the tag at composition entry to harvest
                    // per-port records. `header.input:` is YAML-shape
                    // obligation on the shared `NodeHeader` struct
                    // and adds no information beyond what `inputs:`
                    // already covers (every required port is
                    // validated to be present in `inputs:` per E104),
                    // so it does not produce its own edge.
                    for (port_name, upstream) in call_inputs {
                        wire(upstream, Some(port_name.clone()));
                    }
                }
                PipelineNode::Merge { header, .. } => {
                    for inp in &header.inputs {
                        wire(&input_full_reference(&inp.value), None);
                    }
                }
                PipelineNode::Combine { header, .. } => {
                    for node_input in header.input.values() {
                        wire(&input_full_reference(&node_input.value), None);
                    }
                }
                PipelineNode::Envelope { header, .. } => {
                    // Wire the body spine plus any wired header / trailer port
                    // (a wired value is rejected at validation this release,
                    // but the edge is built unconditionally so the rejection
                    // diagnostic still resolves the reference).
                    wire(&input_full_reference(&header.body.value), None);
                    for inp in [&header.header, &header.trailer].into_iter().flatten() {
                        wire(&input_full_reference(&inp.value), None);
                    }
                }
            }
        }

        // Build index requests with full graph context. A window-bearing
        // transform's `IndexSpec.root` resolves to a real `NodeIndex`
        // for the upstream operator (after walking past pass-through
        // Sort/Route nodes), or to a declared source name for the
        // degenerate source-rooted case. Source-rooted is only
        // selected when the immediate predecessor is a `PlanNode::Source`
        // AND the user did not request a different source via
        // `wc.source: <other>`; the cross-source `wc.source` form
        // continues to lower to `PlanIndexRoot::Source(<name>)`.
        let mut raw_index_requests: Vec<crate::plan::index::RawIndexRequest> = Vec::new();
        let primary_source_str = primary_source.as_str();
        for (i, wc_opt) in window_configs.iter().enumerate() {
            let Some(wc) = wc_opt else { continue };
            let transform_name = entries[i].name.as_str();
            let Some(&transform_idx) = name_to_idx.get(transform_name) else {
                // Lowering produced no node for this transform (e.g. a
                // typecheck failure already surfaced its diagnostic);
                // skip — the missing-program diagnostic has already fired.
                continue;
            };
            // Schema binding validated this window's `sort_by`; a refused
            // `null_order: drop` stopped compilation before lowering.
            let Some(sort_by) = artifacts.window_sort_by.get(&graph[transform_idx].id()) else {
                diags.push(Diagnostic::error(
                    "E000",
                    format!(
                        "internal error: windowed transform '{transform_name}' reached index \
                         planning without a validated `sort_by`"
                    ),
                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                ));
                return Err(diags);
            };

            let mut arena_fields: std::collections::HashSet<String> =
                std::collections::HashSet::new();
            for gb in &wc.group_by {
                arena_fields.insert(gb.clone());
            }
            for sf in sort_by {
                arena_fields.insert(sf.field.clone());
            }
            for f in &report.transforms[i].accessed_fields {
                arena_fields.insert(f.clone());
            }
            // Sort arena_fields for deterministic order — the source
            // collection is a HashSet whose iteration order randomizes
            // run-to-run, which leaks into `--explain` output and into
            // any snapshot test that captures the explain block.
            let mut arena_fields_vec: Vec<String> = arena_fields.into_iter().collect();
            arena_fields_vec.sort();

            // Cross-source `wc.source: <other>` always roots at that
            // declared source. `wc.source: None` (or matching the
            // primary) defers to predecessor inspection: if the
            // immediate non-pass-through ancestor is a `PlanNode::Source`,
            // it is source-rooted; otherwise it is node-rooted on the
            // ancestor.
            let cross_source = wc
                .source
                .as_ref()
                .filter(|s| s.as_str() != primary_source_str)
                .cloned();

            // E150c — when a window declares a cross-source reference
            // (`wc.source: <other>`), the referenced source's ingestion
            // tier MUST be earlier than (or equal to) the tier of the
            // window-bearing transform's primary input source.
            // `build_source_dag` orders cross-source-referenced sources
            // into earlier tiers so their indices are populated before
            // any consumer reads them; an inverted-tier reference means
            // the engine would attempt to project against a not-yet-
            // ingested source.
            if let Some(other) = cross_source.as_deref() {
                let primary_for_transform =
                    crate::plan::execution::primary_input_source_for_transform(
                        &graph,
                        transform_idx,
                    )
                    .unwrap_or_else(|| primary_source_str.to_string());
                let other_tier = crate::plan::execution::source_tier_index(&source_dag, other);
                let primary_tier = crate::plan::execution::source_tier_index(
                    &source_dag,
                    primary_for_transform.as_str(),
                );
                if let (Some(other_tier), Some(primary_tier)) = (other_tier, primary_tier)
                    && other_tier > primary_tier
                {
                    diags.push(Diagnostic::error(
                        "E150c",
                        format!(
                            "cross-source window references source {other} whose \
                             ingestion tier is downstream of the window-bearing \
                             transform {transform_name} primary input source \
                             {primary_for_transform}; promote {other} to an \
                             earlier tier or remove the cross-source reference",
                            other = other.quoted_name(),
                            transform_name = transform_name.quoted_name(),
                            primary_for_transform = primary_for_transform.quoted_name()
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                }
            }

            let root = if let Some(other) = cross_source {
                // Cross-source window: resolve the referenced source's
                // `NodeIndex` in the same DAG. E150c (above) has already
                // guaranteed the referenced source is at an earlier
                // ingestion tier, so by topo order its node-rooted
                // arena is populated by its Source dispatch arm before
                // this window-bearing transform runs.
                let Some(&other_idx) = name_to_idx.get(other.as_str()) else {
                    diags.push(Diagnostic::error(
                        "E003",
                        format!(
                            "windowed transform {} references cross-source {} \
                             which is not a known node in the plan",
                            transform_name.quoted_name(),
                            other.quoted_name()
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                };
                let Some(anchor_schema) = graph[other_idx].stored_output_schema().cloned() else {
                    diags.push(Diagnostic::error(
                        "E003",
                        format!(
                            "windowed transform {} references cross-source {} \
                             whose Source node has no output schema",
                            transform_name.quoted_name(),
                            other.quoted_name()
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                };
                crate::plan::index::PlanIndexRoot::Node {
                    upstream: other_idx,
                    port: None,
                    anchor_schema,
                }
            } else {
                let pred_idx = match graph
                    .neighbors_directed(transform_idx, petgraph::Direction::Incoming)
                    .next()
                {
                    Some(p) => p,
                    None => {
                        diags.push(Diagnostic::error(
                            "E003",
                            format!(
                                "windowed transform {} has no upstream input; \
                                 analytic_window requires a predecessor in the DAG",
                                transform_name.quoted_name()
                            ),
                            LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                        ));
                        return Err(diags);
                    }
                };
                let rooted_idx =
                    crate::plan::execution::first_non_passthrough_ancestor(&graph, pred_idx);
                match &graph[rooted_idx] {
                    crate::plan::execution::PlanNode::Merge { .. } => {
                        diags.push(Diagnostic::error(
                            "E150d",
                            format!(
                                "windowed transform {} is rooted at a Merge node; \
                                 Merge concatenates streams without a single producer \
                                 identity, so a window cannot anchor to it",
                                transform_name.quoted_name()
                            ),
                            LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                        ));
                        return Err(diags);
                    }
                    other => {
                        let Some(anchor_schema) = other.stored_output_schema().cloned() else {
                            diags.push(Diagnostic::error(
                                "E003",
                                format!(
                                    "windowed transform {} rooted at upstream node \
                                     {} which has no output schema",
                                    transform_name.quoted_name(),
                                    other.name().quoted_name()
                                ),
                                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                            ));
                            return Err(diags);
                        };
                        // E150b — every arena field must be present in
                        // the upstream's output schema (group_by,
                        // sort_by, and any field the window builtins
                        // accessed). Schema membership is checked by
                        // name only at this stage.
                        for f in &arena_fields_vec {
                            if !anchor_schema.contains(f.as_str()) {
                                diags.push(Diagnostic::error(
                                    "E150b",
                                    format!(
                                        "windowed transform {} references field '{}' \
                                         that the upstream operator {} does not emit; \
                                         a node-rooted window can only see columns \
                                         produced by its rooted operator",
                                        transform_name.quoted_name(),
                                        f,
                                        other.name().quoted_name()
                                    ),
                                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                                ));
                                return Err(diags);
                            }
                        }
                        // E150e — windows over Combine emit columns
                        // cannot reference an array-typed field. The
                        // typed `output_row` lives in `artifacts.typed`
                        // keyed by the combine's `PlanNodeId` and carries
                        // the CXL `Type` per emitted column; a
                        // `match: collect` body emits `Type::Array` for
                        // every collected build-row column. Window
                        // builtins (sum/avg/min/max/lag/lead/...) do
                        // not handle `Value::Array`, so they would
                        // silently see Null at runtime. The live combine
                        // node is in hand, so resolve by its own id.
                        if let crate::plan::execution::PlanNode::Combine { .. } = other {
                            let combine_name = other.name();
                            if let Some(typed) = artifacts.typed_get(other.id()) {
                                for f in &report.transforms[i].accessed_fields {
                                    let is_array = typed
                                        .output_row
                                        .fields()
                                        .find(|(qf, _)| qf.name.as_ref() == f.as_str())
                                        .map(|(_, ty)| {
                                            matches!(
                                                ty.unwrap_nullable(),
                                                cxl::typecheck::Type::Array
                                            )
                                        })
                                        .unwrap_or(false);
                                    if is_array {
                                        diags.push(Diagnostic::error(
                                            "E150e",
                                            format!(
                                                "windowed transform {transform_name} \
                                                 references field '{f}' typed as Array; \
                                                 window builtin does not support \
                                                 array-typed field '{f}' from \
                                                 `match: collect` combine {combine_name}; \
                                                 flatten the array upstream or use \
                                                 `match: first | all`",
                                                transform_name = transform_name.quoted_name(),
                                                combine_name = combine_name.quoted_name()
                                            ),
                                            LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                                        ));
                                        return Err(diags);
                                    }
                                }
                            }
                        }
                        crate::plan::execution::window_input_root(
                            &graph,
                            transform_idx,
                            pred_idx,
                            anchor_schema,
                        )
                    }
                }
            };

            // Node-rooted / parent-node-rooted arenas have no
            // declared source ordering — partitions are sorted
            // post-build at the upstream-arm exit. The executor's
            // per-partition `sort_partition` call normalizes the
            // slice before window evaluation; declared
            // `sort_order:` on a Source no longer skips it because
            // Source-rooted arenas no longer exist as a runtime
            // category.
            let already_sorted = false;

            raw_index_requests.push(crate::plan::index::RawIndexRequest {
                root,
                group_by: wc.group_by.clone(),
                sort_by: sort_by.clone(),
                arena_fields: arena_fields_vec,
                already_sorted,
                transform_index: i,
                // Default false here; the buffer-recompute derivation
                // walks the DAG after lowering and overwrites the
                // flag on the resulting IndexSpec when a relaxed-CK
                // upstream aggregate's dropped CK fields overlap
                // this window's partition_by.
                requires_buffer_recompute: false,
            });
        }
        let indices = crate::plan::index::deduplicate_indices(raw_index_requests);

        // Backfill `window_index` and `partition_lookup` on each
        // window-bearing Transform node now that `indices` exists. The
        // initial lowering pass deferred these because `PlanIndexRoot`
        // for node-rooted windows requires the post-graph NodeIndex.
        for (i, wc_opt) in window_configs.iter().enumerate() {
            let Some(wc) = wc_opt else { continue };
            let transform_name = entries[i].name.as_str();
            let Some(&transform_idx) = name_to_idx.get(transform_name) else {
                continue;
            };
            // Recompute the same root used above. The duplicated walk is
            // intentional — sharing a side table would couple the
            // diagnostic-emitting and update passes via a structure
            // that adds no clarity over re-walking a small graph.
            let cross_source = wc
                .source
                .as_ref()
                .filter(|s| s.as_str() != primary_source_str)
                .cloned();
            let root = if let Some(other) = cross_source {
                let Some(&other_idx) = name_to_idx.get(other.as_str()) else {
                    continue;
                };
                let Some(anchor_schema) = graph[other_idx].stored_output_schema().cloned() else {
                    continue;
                };
                crate::plan::index::PlanIndexRoot::Node {
                    upstream: other_idx,
                    port: None,
                    anchor_schema,
                }
            } else {
                let pred_idx = match graph
                    .neighbors_directed(transform_idx, petgraph::Direction::Incoming)
                    .next()
                {
                    Some(p) => p,
                    None => continue,
                };
                let rooted_idx =
                    crate::plan::execution::first_non_passthrough_ancestor(&graph, pred_idx);
                let Some(anchor_schema) = graph[rooted_idx].stored_output_schema().cloned() else {
                    continue;
                };
                crate::plan::execution::window_input_root(
                    &graph,
                    transform_idx,
                    pred_idx,
                    anchor_schema,
                )
            };
            // Present for every transform the request pass above planned.
            let Some(sort_by) = artifacts.window_sort_by.get(&graph[transform_idx].id()) else {
                continue;
            };
            let new_window_index =
                crate::plan::index::find_index_for(&indices, &root, &wc.group_by, sort_by);
            if let crate::plan::execution::PlanNode::Transform {
                window_index,
                partition_lookup,
                ..
            } = &mut graph[transform_idx]
            {
                *window_index = new_window_index;
                // `partition_lookup` mirrors the cross-source vs
                // same-source distinction. Re-derive from `wc.source`
                // and `primary_source`, matching the lowering arm in
                // `lower_node_to_plan_node`.
                use crate::plan::execution::PartitionLookupKind;
                let source = wc
                    .source
                    .clone()
                    .unwrap_or_else(|| primary_source_str.to_string());
                *partition_lookup = if source == primary_source_str && wc.on.is_none() {
                    Some(PartitionLookupKind::SameSource)
                } else {
                    Some(PartitionLookupKind::CrossSource {
                        on_expr: wc.on.clone(),
                    })
                };
            }
        }

        // Topo sort. Cycles were already caught by stage 3 (E003) so
        // toposort here is expected to succeed; if it doesn't, surface
        // a generic E003 fallback.
        let topo_order = match petgraph::algo::toposort(&graph, None) {
            Ok(order) => order,
            Err(_) => {
                // (a) Whole-DAG fallback: stage-5 toposort failure
                // covers the whole graph; stage 3 should already have
                // caught cycles upstream with node-level spans.
                diags.push(Diagnostic::error(
                    "E003",
                    "cycle detected during stage-5 lowering (post-validate)".to_string(),
                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                ));
                return Err(diags);
            }
        };

        // Per-transform parallelism profile. Derived by walking the
        // topo order; Transform nodes contribute their `parallelism_class`,
        // everything else is skipped.
        let parallelism = ParallelismProfile {
            per_transform: topo_order
                .iter()
                .filter_map(|&idx| match &graph[idx] {
                    PlanNode::Transform {
                        parallelism_class, ..
                    } => Some(*parallelism_class),
                    _ => None,
                })
                .collect(),
            worker_threads: self
                .pipeline
                .concurrency
                .as_ref()
                .and_then(|c| c.threads)
                .unwrap_or(4),
        };

        let mut dag = ExecutionPlanDag::from_parts(
            graph,
            topo_order,
            source_dag,
            indices,
            output_projections,
            parallelism,
        );

        // ── Enrichment pipeline ─────────────────────────────────────
        let source_bodies: Vec<&crate::config::pipeline_node::SourceBody> =
            self.source_bodies().collect();
        let inputs_map: HashMap<String, &crate::config::pipeline_node::SourceBody> = source_bodies
            .iter()
            .map(|b| (b.source.name.clone(), *b))
            .collect();
        let format_inputs_map: HashMap<String, crate::config::SourceConfig> = source_configs
            .iter()
            .map(|i| (i.name.clone(), i.clone()))
            .collect();
        // Per-source correlation-sort injection runs before the
        // operator-level enforcer pass so the latter sees every
        // CK-driven sort already in place. No-op for sources that
        // declared no `correlation_key:`.
        if let Err(e) = dag.inject_correlation_sort(&source_bodies, &mut artifacts) {
            diags.push(Diagnostic::error(
                "E003",
                format!("correlation-sort injection failed: {e}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
            return Err(diags);
        }
        if let Err(e) = dag.insert_enforcer_sorts(&format_inputs_map, &mut artifacts) {
            diags.push(Diagnostic::error(
                "E003",
                format!("enforcer-sort insertion failed: {e}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
            return Err(diags);
        }
        dag.reroot_windows_at_inputs();
        // Enforcer insertion may have grown the graph; re-derive topo
        // + tiers before property derivation walks it.
        dag.topo_order = match petgraph::algo::toposort(&dag.graph, None) {
            Ok(order) => order,
            Err(cycle) => {
                let cycle_path =
                    crate::plan::execution::extract_cycle_path(&dag.graph, cycle.node_id());
                diags.push(Diagnostic::error(
                    "E003",
                    format!("cycle detected post-enforcer-insertion: {cycle_path}"),
                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                ));
                return Err(diags);
            }
        };
        // Correlation-sort + enforcer-sort passes grew the graph; refresh
        // the id→index bridge against the new node set.
        dag.rebuild_id_index();
        crate::plan::execution::assign_tiers(&mut dag.graph, &dag.topo_order);
        if let Err(e) = dag.compute_node_properties(&inputs_map) {
            diags.push(Diagnostic::error(
                "E003",
                format!("node property derivation failed: {e}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
            return Err(diags);
        }

        // Aggregate retraction-mode flags are derived once
        // `compute_node_properties` has stamped the per-node `ck_set`.
        // Walks every aggregate (top-level + body mini-DAG) and flips
        // the strict default to relaxed when its parent ck_set carries
        // a field the aggregate's `group_by` does not cover.
        crate::plan::execution::apply_retraction_flags(&mut dag);
        for body in artifacts.composition_bodies.values_mut() {
            crate::plan::execution::apply_retraction_flags_in_body(body);
        }

        // Window buffer-recompute derivation. Reads `node_properties.ck_set`
        // populated above; flags every IndexSpec whose downstream
        // window-bearing Transform sits under a relaxed-CK aggregate
        // that dropped CK fields the window's `partition_by`
        // references. The executor's window arm reads the flag at
        // runtime to choose between streaming-emit and buffered emit;
        // pipelines without a relaxed-CK aggregate keep every flag
        // false and the executor stays on its existing path.
        dag.derive_window_buffer_recompute_flags();

        // Composition body windows. `bind_composition` cannot stamp
        // `window_index` on body Transforms because body lowering
        // runs before the parent DAG's NodeIndex space is allocated.
        // This post-pass walks each body's mini-DAG, classifies each
        // body-local root, constructs the body's IndexSpec list and
        // exact runtime keys, and backfills `window_index` on each body
        // Transform. Input-port windows root at the body's synthetic
        // Source and never inherit a parent numeric slot. The pass only
        // short-circuits on errors it emits. Any E102-E109 from
        // bind_composition are already in
        // `diags` and are caught by the post-lowering gate below; this
        // pass only needs to surface the window-rooting errors it adds.
        let pre_pass_diag_count = diags.len();
        crate::plan::execution::resolve_composition_body_windows(&dag, &mut artifacts, &mut diags);
        if diags[pre_pass_diag_count..]
            .iter()
            .any(|d| matches!(d.severity, clinker_core_types::Severity::Error))
        {
            return Err(diags);
        }

        // Per-body buffer-recompute flag derivation. Mirrors the top-
        // level `derive_window_buffer_recompute_flags` walk above —
        // body-internal relaxed-CK aggregates engage the retraction
        // protocol the same way top-level relaxed-CK aggregates do, so
        // any body window whose `partition_by` does not cover the
        // visible CK set must flip to buffered emit. Without this
        // pass, body-window retraction would silently bypass the
        // commit-phase recompute path.
        for body in artifacts.composition_bodies.values_mut() {
            crate::plan::execution::derive_window_buffer_recompute_flags_in_body(body);
        }

        // Deferred-region detection. Runs after retraction flags and
        // window-buffer-recompute flags so each relaxed-CK Aggregate is
        // already classified. The walk returns top-level regions
        // (producer in `dag.graph`) separately from body-internal
        // regions (producer in some `BoundBody.graph`); we flatten each
        // bucket into a NodeIndex-keyed map at the right scope so
        // dispatcher arms can do O(1) lookup at every participating
        // node (producer, members, outputs). The two index spaces are
        // disjoint by scope — body-local NodeIndex values can
        // numerically collide with parent-graph indices, so they live
        // on `BoundBody.deferred_regions`, not on the parent map.
        let analysis = crate::plan::deferred_region::detect_deferred_regions(
            &dag.graph,
            &dag.node_properties,
            &artifacts,
            &dag.indices_to_build,
        );
        let mut region_map: HashMap<
            petgraph::graph::NodeIndex,
            crate::plan::deferred_region::DeferredRegion,
        > = HashMap::new();
        for region in analysis.top_level {
            let producer = region.producer;
            let members = region.members.clone();
            let outputs = region.outputs.clone();
            for k in std::iter::once(producer).chain(members).chain(outputs) {
                region_map.insert(k, region.clone());
            }
        }
        dag.deferred_regions = region_map;
        dag.parent_continuations = analysis.top_continuations;

        for (body_id, regions) in analysis.body_regions {
            let Some(body) = artifacts.composition_bodies.get_mut(&body_id) else {
                continue;
            };
            for region in regions {
                let producer = region.producer;
                let members = region.members.clone();
                let outputs = region.outputs.clone();
                for k in std::iter::once(producer).chain(members).chain(outputs) {
                    body.deferred_regions.insert(k, region.clone());
                }
            }
        }

        for (body_id, conts) in analysis.body_continuations {
            let Some(body) = artifacts.composition_bodies.get_mut(&body_id) else {
                continue;
            };
            for (idx, cont) in conts {
                body.parent_continuations.insert(idx, cont);
            }
        }

        // E15Y: an aggregate whose `group_by` omits any correlation-key
        // field cannot also use `strategy: streaming`. Streaming
        // aggregates emit at group-boundary close, before the terminal
        // CorrelationCommit, which defeats the rollback window the
        // retraction protocol needs. Runs before
        // `select_aggregation_strategies` so the post-pass's generic
        // "explicit Streaming on ineligible input" diagnostic does not
        // preempt the more specific E15Y message.
        let mut e15y_present = false;
        for idx in dag.graph.node_indices() {
            let crate::plan::execution::PlanNode::Aggregation { name, config, .. } =
                &dag.graph[idx]
            else {
                continue;
            };
            if !matches!(
                config.strategy,
                crate::config::AggregateStrategyHint::Streaming
            ) {
                continue;
            }
            let parent_ck = dag
                .graph
                .neighbors_directed(idx, petgraph::Direction::Incoming)
                .next()
                .and_then(|p| dag.node_properties.get(&p))
                .map(|p| p.ck_set.clone())
                .unwrap_or_default();
            if !crate::plan::execution::group_by_omits_any_ck_field(&config.group_by, &parent_ck) {
                continue;
            }
            diags.push(Diagnostic::error(
                "E15Y",
                format!(
                    "E15Y aggregate {} has `strategy: streaming` but its \
                     `group_by` omits at least one correlation-key field \
                     visible upstream, which routes it through the retraction \
                     protocol. Streaming aggregates emit per group-boundary \
                     close, before correlation-commit, which defeats the \
                     rollback window. Use `strategy: hash` (the default), or \
                     include every correlation-key field in `group_by` so the \
                     aggregate stays on the strict-collateral path.",
                    name.quoted_name()
                ),
                LabeledSpan::primary(dag.graph[idx].span(), String::new()),
            ));
            e15y_present = true;
        }
        // Mirror the top-level E15Y guard across every bound composition body:
        // `composition.rs` sets retraction flags on body aggregates using the
        // nearest upstream schema's `$ck.*` columns, so a relaxed
        // `strategy: streaming` aggregate inside a composition body must fail
        // here instead of reaching runtime `PipelineError::Internal`.
        for body in artifacts.composition_bodies.values() {
            for idx in body.graph.node_indices() {
                let crate::plan::execution::PlanNode::Aggregation { name, config, .. } =
                    &body.graph[idx]
                else {
                    continue;
                };
                if config.time_window.is_some()
                    || !matches!(
                        config.strategy,
                        crate::config::AggregateStrategyHint::Streaming
                    )
                {
                    continue;
                }
                let mut parent_ck: std::collections::BTreeSet<String> =
                    std::collections::BTreeSet::new();
                let mut cursor = idx;
                while let Some(upstream) = body
                    .graph
                    .neighbors_directed(cursor, petgraph::Direction::Incoming)
                    .next()
                {
                    if let Some(schema) = body.graph[upstream].stored_output_schema() {
                        for (i, col) in schema.columns().iter().enumerate() {
                            if matches!(
                                schema.field_metadata(i),
                                Some(clinker_record::FieldMetadata::SourceCorrelation { .. }),
                            ) && let Some(field) = col.strip_prefix("$ck.")
                            {
                                parent_ck.insert(field.to_string());
                            }
                        }
                        break;
                    }
                    cursor = upstream;
                }
                if !crate::plan::execution::group_by_omits_any_ck_field(
                    &config.group_by,
                    &parent_ck,
                ) {
                    continue;
                }
                diags.push(Diagnostic::error(
                    "E15Y",
                    format!(
                        "E15Y aggregate {} has `strategy: streaming` but its \
                         `group_by` omits at least one correlation-key field \
                         visible upstream, which routes it through the retraction \
                         protocol. Streaming aggregates emit per group-boundary \
                         close, before correlation-commit, which defeats the \
                         rollback window. Use `strategy: hash` (the default), or \
                         include every correlation-key field in `group_by` so the \
                         aggregate stays on the strict-collateral path.",
                        name.quoted_name()
                    ),
                    LabeledSpan::primary(body.graph[idx].span(), String::new()),
                ));
                e15y_present = true;
            }
        }
        if e15y_present {
            return Err(diags);
        }

        // Aggregation-strategy post-pass: resolves the user `strategy`
        // hint on each `PlanNode::Aggregation` against upstream
        // `OrderingProvenance` and rewrites the node's stored ordering
        // provenance accordingly. DataFusion `PhysicalOptimizerRule`
        // pattern: a frozen-plan walk that mutates only strategy +
        // side-table ordering, never the graph topology.
        if let Err(e) = dag.select_aggregation_strategies() {
            diags.push(Diagnostic::error(
                "E003",
                format!("aggregation strategy selection failed: {e}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
            return Err(diags);
        }

        // N-ary combine decomposition. Rewrites every `PlanNode::Combine`
        // with input count > 2 into a left-deep chain of binary combines
        // so the strategy pass below sees only N=2 nodes. Runs against
        // the fully-enriched DAG; emits E300 (input cap) and E305
        // (disconnected join graph). Mutates `artifacts` in place to
        // add per-step `combine_inputs` / `combine_predicates` /
        // `combine_driving` entries, and grows the graph with
        // (N-2) synthetic chain nodes per N-ary combine.
        crate::plan::combine::decompose_nary_combines(&mut dag, &mut artifacts, &mut diags);

        // Synthetic chain nodes pushed by `decompose_nary_combines`
        // are not in `dag.topo_order` — that vector was built from the
        // pre-decomposition graph. Re-derive the topological order so
        // the executor walks every chain step in dependency order.
        // The graph remains acyclic by construction (each step has
        // exactly two distinct upstream edges chosen from previously
        // placed nodes).
        dag.topo_order = match petgraph::algo::toposort(&dag.graph, None) {
            Ok(order) => order,
            Err(cycle) => {
                let cycle_path =
                    crate::plan::execution::extract_cycle_path(&dag.graph, cycle.node_id());
                diags.push(Diagnostic::error(
                    "E003",
                    format!("cycle detected post-combine-decomposition: {cycle_path}"),
                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                ));
                return Err(diags);
            }
        };
        // N-ary decomposition added the (N-2) synthetic chain steps;
        // refresh the bridge so their ids resolve and any reused-node
        // index shift is reflected.
        dag.rebuild_id_index();

        // Seed the statistics catalog's Plane A row counts from source
        // file metadata before the combine post-pass reads them. Uses the
        // same on-disk byte read the byte-volume estimates derive from,
        // divided by the shared average-record-bytes divisor — no second
        // data-reading pass. A build side's metadata-derived row count is
        // what lets the planner choose grace-hash over an in-memory hash
        // before a single record is read.
        dag.seed_statistics_row_counts(ctx, &mut artifacts.statistics);

        // Combine strategy + driving-input post-pass. Runs after the
        // DAG is fully enriched (so every PlanNode::Combine is present
        // and property derivation has stamped ordering provenance) and
        // after N-ary decomposition (so this pass only sees binary
        // nodes). The pass mutates PlanNode::Combine in place,
        // replacing construction-time placeholders for `strategy` and
        // `driving_input`.
        crate::plan::combine::select_combine_strategies(
            &mut dag,
            &artifacts,
            &mut diags,
            self.pipeline.memory.limit.as_deref(),
        );
        // Companion sweep over composition body mini-DAGs. Body
        // graphs hold their own `PlanNode::Combine` nodes that the
        // top-level pass above cannot reach, so without this call
        // body-context combines never get their strategy + driving
        // qualifier stamped and short-circuit at dispatch.
        crate::plan::combine::select_combine_strategies_in_bodies(
            &mut artifacts,
            &mut diags,
            self.pipeline.memory.limit.as_deref(),
        );

        // Envelope header-port resolution post-pass. Runs after every DAG edge
        // is built and correlation Sorts are spliced, so a wired `header:` port
        // resolves to its predecessor `NodeIndex` (the executor reads it to
        // drain the header stream separately from the body). Composition body
        // mini-DAGs hold their own Envelope nodes, so sweep them too.
        crate::plan::execution::resolve_envelope_header_upstreams(&mut dag);
        for body in artifacts.composition_bodies.values_mut() {
            crate::plan::execution::resolve_envelope_header_upstreams_in_graph(&mut body.graph);
        }

        // Per-node input-volume byte estimates. Runs last among the
        // property passes so the resolved aggregation/combine strategies
        // are visible (blocking-ness is read from the same arbitration
        // classifier `--explain` uses) and no later overwrite of an
        // Aggregation node's `NodeProperties` can clobber the volume
        // fields. Each Source reads its own resolved `SourceConfig` off the
        // plan node, so the seed is keyed by node identity rather than by a
        // separate name map; sizes resolve against the pipeline file's
        // directory and propagate forward in topo order. Pipelines whose
        // sources are unsized or multi-file keep every estimate at the `0`
        // "unknown" sentinel.
        dag.derive_volume_estimates(ctx);

        // Correlation-key planner passes. Run AFTER the DAG is fully
        // enriched so we see every Transform's `window_index` and every
        // Aggregate's resolved `group_by`.
        //
        // Auto-extension: for every Aggregate, transparently append
        // `$ck.<field>` shadow columns to the runtime `group_by`
        // whenever the user-declared CK field is already listed AND
        // the parent's `ck_set` carries that CK field. The user never
        // types the engine-internal namespace in YAML; the engine
        // routes frozen identity through the aggregation key by
        // construction. An aggregate whose `group_by` omits a CK field
        // activates the retraction protocol at runtime — it is not a
        // compile-time error.
        extend_aggregate_group_by_with_shadow(&mut dag);
        for body in artifacts.composition_bodies.values_mut() {
            extend_aggregate_group_by_with_shadow_in_body(body);
        }
        let pipeline_has_any_ck = self.any_source_has_correlation_key();
        if pipeline_has_any_ck {
            for node in dag.graph.node_weights() {
                if let crate::plan::execution::PlanNode::Transform {
                    name,
                    window_index: Some(idx_num),
                    ..
                } = node
                {
                    // Two disjoint reasons E150 lifts:
                    //
                    // 1. Window anchored at a non-Source upstream
                    //    (Aggregate, Combine, Transform, etc.) — the
                    //    arena materializes from that operator's emit
                    //    buffer, not from per-CK-group source rows,
                    //    so the per-group arena concern does not
                    //    apply. CK-aligned partitions fall here.
                    // 2. Window anchored at a Source in buffer-
                    //    recompute mode — the orchestrator's commit
                    //    phase reruns the window over surviving
                    //    partition rows after a CK group is
                    //    retracted, so anchoring at a CK-bearing
                    //    Source is still safe.
                    //
                    // The unsafe case is a window whose
                    // `PlanIndexRoot::Node { upstream, .. }` points
                    // at a Source whose `correlation_key:` is
                    // declared, without buffer-recompute.
                    let safe = dag
                        .indices_to_build
                        .get(*idx_num)
                        .map(|s| {
                            let upstream_is_correlated_source = match &s.root {
                                crate::plan::index::PlanIndexRoot::Node { upstream, .. } => {
                                    // A Route branch or a sorted stream of
                                    // a correlated Source is still that
                                    // Source's rows.
                                    let row_producer =
                                        crate::plan::execution::first_non_passthrough_ancestor(
                                            &dag.graph, *upstream,
                                        );
                                    let upstream_node = &dag.graph[row_producer];
                                    if let crate::plan::execution::PlanNode::Source {
                                        name: source_name,
                                        ..
                                    } = upstream_node
                                    {
                                        self.nodes.iter().any(|spanned| {
                                            matches!(
                                                &spanned.value,
                                                PipelineNode::Source { header, config }
                                                if header.name == *source_name
                                                    && config.correlation_key.is_some()
                                            )
                                        })
                                    } else {
                                        false
                                    }
                                }
                            };
                            !upstream_is_correlated_source || s.requires_buffer_recompute
                        })
                        .unwrap_or(false);
                    if safe {
                        continue;
                    }
                    let err = crate::plan::execution::PlanError::CorrelationKeyWithArena {
                        transform: name.clone(),
                    };
                    diags.push(Diagnostic::error(
                        "E150",
                        err.to_string(),
                        LabeledSpan::primary(node.span(), String::new()),
                    ));
                }
            }
        }

        // Inject the terminal correlation-commit node once the DAG is
        // otherwise frozen. Re-derive topo afterward because the
        // commit node and its incoming edges change the order. No-op
        // when no source declares a correlation key.
        let max_group_buffer = self.error_handling.max_group_buffer.unwrap_or(100_000);
        if let Err(e) =
            dag.inject_correlation_commit(&source_bodies, max_group_buffer, &mut artifacts)
        {
            diags.push(Diagnostic::error(
                "E003",
                format!("correlation-commit injection failed: {e}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
            return Err(diags);
        }
        if dag.graph.node_weights().any(|n| {
            matches!(
                n,
                crate::plan::execution::PlanNode::CorrelationCommit { .. }
            )
        }) {
            dag.topo_order = match petgraph::algo::toposort(&dag.graph, None) {
                Ok(order) => order,
                Err(cycle) => {
                    let cycle_path =
                        crate::plan::execution::extract_cycle_path(&dag.graph, cycle.node_id());
                    diags.push(Diagnostic::error(
                        "E003",
                        format!("cycle detected post-correlation-commit: {cycle_path}"),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                }
            };
            // The terminal commit node and its edges changed the graph;
            // this is the last structural mutation, so refresh the bridge
            // to its final state.
            dag.rebuild_id_index();
        }

        // Under `dlq_granularity: document` every Sink runs after every other
        // node, so each document's verdict is final before any Sink writes.
        // This follows the last structural mutation, so the order contract
        // and the Source activation seal below see the final order. The
        // executor activates its document state from the same predicate, so
        // the plan and the run read one fact.
        //
        // E378 — a Sink inside a composition body runs inside its
        // composition's dispatch, which this ordering cannot delay, so the
        // combination is refused. The fatal-error check after E152 returns
        // it. The diagnostic names the first document-granularity Source in
        // declaration order, as E344 does.
        if self.any_source_has_document_dlq() {
            let source = self
                .source_configs()
                .find(|s| s.dlq_granularity == DlqGranularity::Document)
                .map(|s| s.name.as_str())
                .unwrap_or_default();
            diags.extend(crate::plan::execution::diagnose_document_dlq_body_sinks(
                &dag,
                &artifacts,
                &symbol_table,
                source,
            ));
            if let Err(unreached) = crate::plan::execution::order_sinks_after_operators(&mut dag) {
                let cycle_path = crate::plan::execution::extract_cycle_path(&dag.graph, unreached);
                diags.push(Diagnostic::error(
                    "E003",
                    format!("cycle detected while ordering Sinks after operators: {cycle_path}"),
                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                ));
                return Err(diags);
            }
        }

        // E152 — every PlanNode::Composition's incoming edges must carry
        // a `PlanEdge.port` tag. Compile-time guard for the dispatcher's
        // collect_port_records invariant: a planner pass that splices an
        // intermediate node between a producer and a composition without
        // preserving the port tag would silently drop records at
        // dispatch. Runs after every edge-rewriting pass so the final
        // plan state is what's verified.
        diags.extend(crate::plan::execution::diagnose_untagged_composition_edges(
            &dag, &artifacts,
        ));

        // Any error-severity diagnostic accumulated through binding and
        // lowering is fatal, composition-binding errors (E102–E108)
        // included. An unresolvable `use:` or an ill-bound call site drops
        // the composition node from the lowered DAG above; letting compile
        // still succeed there produced a run that wrote zero records with
        // no diagnostic — indistinguishable from empty input. Warnings do
        // not block.
        let has_fatal_errors = diags
            .iter()
            .any(|d| matches!(d.severity, clinker_core_types::Severity::Error));
        if has_fatal_errors {
            return Err(diags);
        }

        // Freeze the complete order contract only after every structural
        // rewrite and property/strategy pass has reached its final shape.
        // Runtime consumers borrow this retained proof and never rebuild it
        // from the mutable/raw configuration surface.
        if let Err(error) = dag.freeze_order_contract(&inputs_map) {
            diags.push(Diagnostic::error(
                "E003",
                format!("order-contract finalization failed: {error}"),
                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
            ));
            return Err(diags);
        }

        // Seal the complete recursive Source activation inventory at the same
        // finalized-plan boundary. This reads only compiled topology and
        // secret-free logical resource requirements; runtime handles and
        // credential profiles remain outside `CompiledPlan`.
        if let Err(error) = dag.seal_source_activation(&artifacts.composition_bodies) {
            diags.push(Diagnostic::error(
                "E003",
                format!("source activation finalization failed: {}", error.message),
                LabeledSpan::primary(error.span, String::new()),
            ));
            return Err(diags);
        }

        // Stamp the runtime config's source bodies with their declared
        // `$doc.*` path set. The executor's ingest path reads source configs
        // from `PipelineConfig::source_configs` (the config nodes), so the
        // envelope pre-scan only learns which sections a downstream program
        // reads from this stamp. The attribution map is keyed by node
        // identity (`header.name`), which can differ from the nested
        // `config.name:`, so the lookup keys on `header.name` and writes onto
        // that node's source body. A source no program reads a `$doc` path
        // through keeps an empty set, which the reader treats as "skip the
        // pre-scan entirely".
        let mut runtime_config = self.clone();
        for (spanned, node_id) in runtime_config
            .nodes
            .iter_mut()
            .zip(artifacts.top_level_node_ids.iter().copied())
        {
            if let PipelineNode::Sink { config, .. } = &mut spanned.value {
                config.sink.declared_multiple = artifacts
                    .declared_multiple_get(node_id)
                    .cloned()
                    .unwrap_or_default();
            }
        }
        // Resolved unified `SourceSchema` per source, retained on the plan.
        let mut bound_schemas: indexmap::IndexMap<String, clinker_format::SourceSchema> =
            indexmap::IndexMap::new();
        for spanned in runtime_config.nodes.iter_mut() {
            if let PipelineNode::Source {
                header,
                config: body,
            } = &mut spanned.value
            {
                if let Some(paths) = declared_doc_paths.get(&header.name) {
                    body.source.declared_doc_paths = paths.clone();
                }
                // Resolve any external `.schema.yaml` (`SourceSchema::File`)
                // still present to its inline form. File-loaded pipelines
                // already resolved these at config-load time (folding the
                // content into `source_hash`); this covers an in-memory config
                // compiled without the file loader. Resolving here — and
                // retaining the result in `bound_schemas` — means the executor's
                // ingest path reads the schema from the plan and never re-reads
                // the file at runtime.
                if let clinker_format::SourceSchema::File(path) = &body.schema {
                    match crate::schema::load_source_schema(std::path::Path::new(path)) {
                        Ok(inline) => body.schema = inline,
                        Err(e) => {
                            diags.push(Diagnostic::error(
                                "E157",
                                format!(
                                    "source {:?} declares an external schema file {:?} that \
                                     failed to load: {e}",
                                    header.name, path
                                ),
                                LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                            ));
                            return Err(diags);
                        }
                    }
                }
                // A `generated` schema is engine-synthesized positional columns
                // for the EDI-family formats only; every other format has no
                // positional column model to generate, so pairing one with
                // `generated` is a config error rather than a silently empty
                // schema.
                if matches!(body.schema, clinker_format::SourceSchema::Generated(_))
                    && !matches!(
                        body.source.format,
                        crate::config::InputFormat::Edifact(_)
                            | crate::config::InputFormat::X12(_)
                            | crate::config::InputFormat::Hl7(_)
                            | crate::config::InputFormat::Swift(_)
                    )
                {
                    diags.push(Diagnostic::error(
                        "E159",
                        format!(
                            "source {:?} declares a `generated` schema, but its format {:?} has \
                             no engine-generated positional column model; `generated` is valid \
                             only for the EDI-family formats (edifact, x12, hl7, swift). Declare \
                             an explicit column list instead.",
                            header.name,
                            body.source.format.format_name(),
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                }
                // A resolved source column type must be concrete: `numeric` is
                // the inference-only Int|Float union and must resolve (via
                // authoring-time inference) or be rejected before it reaches the
                // compiled plan — it never carries into a bound schema.
                if let Some(col) = first_non_concrete_column(&body.schema) {
                    diags.push(Diagnostic::error(
                        "E158",
                        format!(
                            "source {:?} column {:?} has non-concrete type `numeric`; declare a \
                             concrete `int` or `float` (numeric is inference-only)",
                            header.name, col
                        ),
                        LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    ));
                    return Err(diags);
                }
                bound_schemas.insert(header.name.clone(), body.schema.clone());
            }
        }

        let plan = match CompiledPlan::from_compile(dag, runtime_config, bound_schemas, artifacts) {
            Ok(plan) => plan,
            Err(detail) => {
                diags.push(Diagnostic::error(
                    "E000",
                    format!("internal error: {detail}"),
                    LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                ));
                return Err(diags);
            }
        };
        Ok((plan, diags))
    }
}
