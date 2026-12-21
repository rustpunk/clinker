//! Read/write accessors, topology-only validation, and structural overlay application on [`PipelineConfig`].

use super::super::*;
use super::PipelineConfig;
use super::lineage_and_doc::resolve_all_input_references;
use super::validation::{
    dotted_node_name_diagnostic, validate_inert_metadata, validate_node_encoding,
};
use crate::yaml::Spanned;

impl PipelineConfig {
    /// Public iterator over source nodes.
    pub fn source_configs(&self) -> impl Iterator<Item = &SourceConfig> + '_ {
        self.nodes.iter().filter_map(|n| match &n.value {
            PipelineNode::Source { config: body, .. } => Some(&body.source),
            _ => None,
        })
    }

    /// Public iterator over source bodies. Each item carries the inline
    /// `schema:` declaration and the per-source `correlation_key:` (when
    /// declared) alongside the format-layer [`SourceConfig`].
    pub fn source_bodies(
        &self,
    ) -> impl Iterator<Item = &crate::config::pipeline_node::SourceBody> + '_ {
        self.nodes.iter().filter_map(|n| match &n.value {
            PipelineNode::Source { config: body, .. } => Some(body),
            _ => None,
        })
    }

    /// Whether any source declares a `correlation_key:`. Surfaces the
    /// "is grouped DLQ active anywhere in this pipeline" bit consumed
    /// by planner gates and the runtime correlation-buffer setup.
    pub fn any_source_has_correlation_key(&self) -> bool {
        self.source_bodies().any(|b| b.correlation_key.is_some())
    }

    /// Whether any source declares `dlq_granularity: document`. Drives the
    /// runtime document-DLQ buffer setup and gates the streaming fast-paths
    /// off pipeline-wide, mirroring `any_source_has_correlation_key` —
    /// per-document buffering at the Output arm needs the materialized
    /// `DocumentClose` punctuation the streaming-Output / streaming-ingest
    /// short-circuits would otherwise consume out of band.
    pub fn any_source_has_document_dlq(&self) -> bool {
        self.source_configs()
            .any(|s| s.dlq_granularity == DlqGranularity::Document)
    }

    /// Whether any Output declares `reconstruct_envelope: true`. Gates the
    /// fused streaming-writer fast path off pipeline-wide, mirroring
    /// `any_source_has_document_dlq`: the fused streaming consumer writes each
    /// record straight to disk with no per-document framing, so an
    /// envelope-reconstructing Output must take the materialized arm, which
    /// detects document boundaries from each record's context and fires the
    /// writer's `begin_document` / `end_document`.
    pub fn any_sink_reconstructs_envelope(&self) -> bool {
        self.sink_configs().any(|o| o.reconstruct_envelope)
    }

    /// Public iterator over Sink nodes.
    pub fn sink_configs(&self) -> impl Iterator<Item = &SinkConfig> + '_ {
        self.nodes.iter().filter_map(|n| match &n.value {
            PipelineNode::Sink { config: body, .. } => Some(&body.sink),
            _ => None,
        })
    }

    /// Public iterator over transform-like nodes (Transform + Aggregate +
    /// Route), yielding a lightweight [`TransformView`] with the minimum
    /// surface external tooling and schema validation need. Merge nodes are
    /// deliberately excluded — they have no CXL body or description.
    pub fn transform_views(&self) -> impl Iterator<Item = TransformView<'_>> + '_ {
        self.nodes.iter().filter_map(|n| match &n.value {
            PipelineNode::Transform {
                header,
                config: body,
            } => Some(TransformView {
                name: &header.name,
                description: header.description.as_deref(),
                cxl_source: body.cxl.as_ref(),
                notes: header.notes.as_ref(),
                kind: TransformViewKind::Transform,
            }),
            PipelineNode::Aggregate {
                header,
                config: body,
            } => Some(TransformView {
                name: &header.name,
                description: header.description.as_deref(),
                cxl_source: body.cxl.as_ref(),
                notes: header.notes.as_ref(),
                kind: TransformViewKind::Aggregate,
            }),
            PipelineNode::Route { header, .. } => Some(TransformView {
                name: &header.name,
                description: header.description.as_deref(),
                cxl_source: "",
                notes: header.notes.as_ref(),
                kind: TransformViewKind::Route,
            }),
            _ => None,
        })
    }

    /// Look up the `_notes` field for a stage by name, reading from
    /// whichever node variant hosts it. Returns `None` if no node with
    /// that name exists (or the node type has no notes slot).
    pub fn stage_notes(&self, stage_name: &str) -> Option<&serde_json::Value> {
        self.nodes.iter().find_map(|n| match &n.value {
            PipelineNode::Source { config: body, .. } if body.source.name == stage_name => {
                body.source.notes.as_ref()
            }
            PipelineNode::Sink { config: body, .. } if body.sink.name == stage_name => {
                body.sink.notes.as_ref()
            }
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
                if header.name == stage_name =>
            {
                header.notes.as_ref()
            }
            PipelineNode::Composition { header, .. } if header.name == stage_name => {
                header.notes.as_ref()
            }
            PipelineNode::Merge { header, .. } if header.name == stage_name => {
                header.notes.as_ref()
            }
            _ => None,
        })
    }

    /// Set the `_notes` field for a stage by name. No-op if no such
    /// stage exists.
    pub fn set_stage_notes(&mut self, stage_name: &str, notes: Option<serde_json::Value>) {
        for spanned in self.nodes.iter_mut() {
            match &mut spanned.value {
                PipelineNode::Source { config: body, .. } if body.source.name == stage_name => {
                    body.source.notes = notes;
                    return;
                }
                PipelineNode::Sink { config: body, .. } if body.sink.name == stage_name => {
                    body.sink.notes = notes;
                    return;
                }
                PipelineNode::Transform { header, .. }
                | PipelineNode::Aggregate { header, .. }
                | PipelineNode::Route { header, .. }
                    if header.name == stage_name =>
                {
                    header.notes = notes;
                    return;
                }
                PipelineNode::Composition { header, .. } if header.name == stage_name => {
                    header.notes = notes;
                    return;
                }
                PipelineNode::Merge { header, .. } if header.name == stage_name => {
                    header.notes = notes;
                    return;
                }
                _ => {}
            }
        }
    }

    /// Count of Transform-ish nodes (Transform + Aggregate + Route + Merge).
    pub fn transform_node_count(&self) -> usize {
        self.nodes
            .iter()
            .filter(|n| {
                matches!(
                    &n.value,
                    PipelineNode::Transform { .. }
                        | PipelineNode::Aggregate { .. }
                        | PipelineNode::Route { .. }
                        | PipelineNode::Merge { .. }
                )
            })
            .count()
    }

    /// Validation pre-pass over the unified `nodes:` taxonomy. Runs the
    /// four name/topology stages in fixed order, accumulating diagnostics:
    ///
    ///   1. Duplicate names (`E001` exact dup, `W002` case-only dup)
    ///   2. Self-loops (`E002`)
    ///   3. General cycles (`E003` via `tarjan_scc`)
    ///   4. Path validation (delegates to `security::validate_all_config_paths`)
    ///
    /// Stage 5 (per-variant lowering to `PlanNode`) is intentionally
    /// omitted here. This method returns either an empty diagnostics
    /// vector (the unified topology is consistent) or a populated one
    /// (caller decides whether to abort).
    ///
    /// Stages run to completion and append rather than short-circuit,
    /// matching the rustc `Session::has_errors` pattern. Self-loops
    /// are routed to the dedicated E002 check before general cycle
    /// detection so the diagnostic message is more actionable.
    pub fn compile_topology_only(
        &self,
        ctx: &CompileContext,
    ) -> Vec<clinker_core_types::Diagnostic> {
        use clinker_core_types::graph::NameGraph;
        use clinker_core_types::span::Span;
        use clinker_core_types::{Diagnostic, LabeledSpan};
        use std::collections::BTreeMap;

        let mut diags = validate_inert_metadata(self);
        // span_for(spanned) converts a per-node saphyr
        // `Spanned<PipelineNode>` into a `LabeledSpan` carrying a
        // `Span::line_only` synthetic span with the real source line.
        let span_for = |spanned: &Spanned<PipelineNode>| -> LabeledSpan {
            let line = spanned.referenced.line() as u32;
            let s = if line > 0 {
                Span::line_only(line)
            } else {
                // (c) serde-saphyr loses node-header location info
                // through `#[serde(tag)] + #[serde(flatten)]`; no
                // precise span is recoverable at this layer.
                Span::SYNTHETIC
            };
            LabeledSpan::primary(s, String::new())
        };
        // ── Stage 1: duplicate names ────────────────────────────────
        // Names are case-sensitive (matches Unix FS, Airflow, Beam).
        // Exact duplicates → E001 error. Case-only duplicates → W002.
        let mut seen_exact: BTreeMap<String, ()> = BTreeMap::new();
        let mut by_name_lower: BTreeMap<String, String> = BTreeMap::new();
        for spanned in &self.nodes {
            let node = &spanned.value;
            let name = node.name();
            if seen_exact.contains_key(name) {
                diags.push(Diagnostic::error(
                    "E001",
                    format!("duplicate node name: {name:?}"),
                    span_for(spanned),
                ));
                continue;
            }
            let lower = name.to_ascii_lowercase();
            if let Some(prev_name) = by_name_lower.get(&lower) {
                diags.push(Diagnostic::warning(
                    "W002",
                    format!(
                        "node names differ only in case ({prev_name:?} vs {name:?}); \
                         this is allowed but discouraged"
                    ),
                    span_for(spanned),
                ));
            } else {
                by_name_lower.insert(lower, name.to_string());
            }
            seen_exact.insert(name.to_string(), ());
        }

        // ── Stage 2: self-loops (E002) ──────────────────────────────
        for spanned in &self.nodes {
            let node = &spanned.value;
            let name = node.name();
            if node.direct_input_names().contains(&name) {
                diags.push(Diagnostic::error(
                    "E002",
                    format!("node {name:?} lists itself as an input"),
                    span_for(spanned),
                ));
            }
        }

        // ── Stage 3: general cycles (E003) ──────────────────────────
        let mut graph = NameGraph::new();
        for spanned in &self.nodes {
            graph.add_node(spanned.value.name());
        }
        for spanned in &self.nodes {
            let node = &spanned.value;
            let consumer = node.name();
            for producer in node.direct_input_names() {
                if producer != consumer && graph.index_of(producer).is_some() {
                    graph.add_edge(producer, consumer);
                }
            }
        }
        if let Some(cycle) = graph.detect_cycle() {
            let path = cycle.join(" → ");
            let cycle_span = cycle
                .first()
                .and_then(|name| self.nodes.iter().find(|node| node.value.name() == name))
                .map_or_else(
                    || LabeledSpan::primary(Span::SYNTHETIC, String::new()),
                    span_for,
                );
            diags.push(Diagnostic::error(
                "E003",
                format!("cycle detected: {path} → {}", cycle[0]),
                cycle_span,
            ));
        }

        // ── Stage 3.5: unified input-reference resolution (E004) ────
        // A single pass walks every node's declared input(s), looks them
        // up in the unified node-name table, and emits E004 with a
        // structured payload for each undeclared reference (covering
        // both standalone-node and combine-arm references with one code).
        //
        // This pass runs BEFORE bind_schema so undeclared-input
        // diagnostics surface even when a sibling node has a CXL
        // error that would otherwise short-circuit the compile.
        resolve_all_input_references(&self.nodes, &mut diags);

        // ── Stage 4: path validation ────────────────────────────────
        let cwd = std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("."));
        let allow_absolute =
            ctx.allow_absolute_paths || std::env::var("CLINKER_ALLOW_ABSOLUTE_PATHS").is_ok();
        diags.extend(crate::security::validate_all_config_paths(
            self,
            &cwd,
            allow_absolute,
        ));

        // ── Stage 5: D3b — dotted-name check ────────────────────────
        // Every node in the taxonomy, with no per-variant filter: the
        // reserved character is a property of a node name, not of the
        // kind of node wearing it, so a variant added later is covered
        // by walking `self.nodes` rather than by a match arm.
        for spanned in &self.nodes {
            if let Some(diag) = dotted_node_name_diagnostic(spanned.value.name(), span_for(spanned))
            {
                diags.push(diag);
            }
        }

        // ── Stage 6: D3b — log directive sanity ─────────────────────
        // Mirrors the `validate_config` pass but against the nodes:
        // taxonomy directly (so new-shape YAML is covered too).
        for spanned in &self.nodes {
            let (name, log) = match &spanned.value {
                PipelineNode::Transform { header, config } => {
                    (header.name.as_str(), config.log.as_ref())
                }
                _ => continue,
            };
            let Some(directives) = log else { continue };
            for error in transform::log_directive_set_validation_errors(directives) {
                diags.push(Diagnostic::error(
                    "E011",
                    format!("transform {name:?}: {error}"),
                    span_for(spanned),
                ));
            }
        }

        for spanned in &self.nodes {
            if let Err(message) = validate_node_encoding(&spanned.value) {
                diags.push(Diagnostic::error("E115", message, span_for(spanned)));
            }
        }

        diags
    }

    /// Apply resolved structural overlay ops to a working copy of this
    /// pipeline, returning the effective config to compile.
    ///
    /// The op engine folds the (layer-tagged) op stream over the node list in
    /// fixed layer-precedence order; a failure to apply an op is mapped to an
    /// `E114` diagnostic anchored to that op's source span, so the error points
    /// at the offending overlay op rather than the base pipeline. This is a
    /// pure transform on the AST — `config` / `vars` value clobber and the
    /// runtime `vars` that flow to the executor via `PipelineRunParams` are
    /// resolved on separate surfaces and never enter the AST here.
    pub(super) fn with_structural_overlay(
        &self,
        ops: &[crate::overlay_ops::LayeredOp],
        ctx: &CompileContext,
    ) -> Result<
        (
            PipelineConfig,
            crate::config::composition::SchemaProvenanceDb,
        ),
        Vec<clinker_core_types::Diagnostic>,
    > {
        use clinker_core_types::{Diagnostic, LabeledSpan};

        // Resolve each `add composition` op's declared input ports so the engine
        // binds the splice anchor to the composition's input port — the same
        // call-site `inputs:` binding a hand-authored composition node carries.
        // Without it an injected composition keeps an empty `inputs:` map, gets
        // no incoming edge, and sits dead in the data path (issue #768).
        let comp_ports = self.resolve_injected_composition_ports(ops, ctx);

        let mut effective = self.clone();
        let base_nodes = std::mem::take(&mut effective.nodes);
        let mut schema_prov = crate::config::composition::SchemaProvenanceDb::default();
        effective.nodes = crate::overlay_ops::apply_overlay_ops_recording(
            base_nodes,
            ops.to_vec(),
            &comp_ports,
            Some(&mut schema_prov),
        )
        .map_err(|err| {
            vec![Diagnostic::error(
                "E114",
                err.to_string(),
                LabeledSpan::primary(err.span(), String::new()),
            )]
        })?;
        Ok((effective, schema_prov))
    }

    /// Resolve the declared input-port names for every `add composition` op in
    /// the stream, keyed by the op's raw `composition:` path.
    ///
    /// Scans workspace composition signatures the same way the ordinary compile
    /// path does, resolving each op's `composition:` reference through the
    /// shared [`resolve_use_path`](crate::plan::bind_schema::resolve_use_path)
    /// (top-level `origin_dir` is the pipeline directory). Best-effort: a scan
    /// failure or unresolved reference yields no entry, leaving the injected
    /// node's `inputs:` empty so the real diagnostic surfaces later in
    /// `bind_schema`. Streams with no composition adds skip the scan entirely.
    fn resolve_injected_composition_ports(
        &self,
        ops: &[crate::overlay_ops::LayeredOp],
        ctx: &CompileContext,
    ) -> crate::overlay_ops::CompositionInputPorts {
        use crate::config::composition::scan_workspace_signatures;
        use crate::overlay_ops::OverlayOp;

        let comp_paths: Vec<std::path::PathBuf> = ops
            .iter()
            .filter_map(|layered| match &layered.op.value {
                OverlayOp::Add(add) => add.composition.clone(),
                _ => None,
            })
            .collect();
        if comp_paths.is_empty() {
            return crate::overlay_ops::CompositionInputPorts::new();
        }

        let table = match scan_workspace_signatures(ctx.workspace_root()) {
            Ok(table) => table,
            Err(_) => return crate::overlay_ops::CompositionInputPorts::new(),
        };

        let mut ports = crate::overlay_ops::CompositionInputPorts::new();
        for path in comp_paths {
            let key = crate::plan::bind_schema::resolve_use_path(
                &path,
                &ctx.pipeline_dir,
                ctx.workspace_root(),
                &table,
            );
            if let Some(sig) = table.get(&key) {
                ports.insert(path, sig.inputs.keys().cloned().collect());
            }
        }
        ports
    }
}
