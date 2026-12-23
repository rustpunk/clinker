//! Column-level lineage: walk a compiled plan back to its sources.
//!
//! [`column_lineage_external`] walks `compiled.dag()` in topological order and, for every
//! output (sink) dataset, computes two kinds of OpenLineage column lineage:
//!
//! - **DIRECT** (value-derivation): for each output column, the **Source**
//!   dataset columns its *value* is derived from, in
//!   [`ColumnLineageDatasetFacet::fields`].
//! - **INDIRECT** (influence): the Source columns that influence the dataset as a
//!   whole — filtering (Route / Cull / inline CXL), joining (Combine), grouping (Aggregation),
//!   sorting (Sort), conditional reshaping (Reshape `when:`) — collected once in
//!   [`ColumnLineageDatasetFacet::dataset`].
//!
//! External dataset identity comes from an explicit
//! [`LineageIdentityContext`].
//! The legacy path resolver is isolated to the local diagnostic entry point.
//! Value derivation and influence are read off each operator's retained
//! typed/compiled program. A **multi-record** flat-file source splits per record
//! type: each record type declares its own columns, so each becomes its own
//! logical dataset (`<base>#<id>`) inheriting the source's bound identity, and
//! column lineage is attributed per record type rather than to the one flat
//! superset dataset (see `seed_multi_record_source`).
//!
//! Because topo order processes every upstream node first, the working maps store
//! terminals already resolved back to a Source dataset column — never an
//! intermediate reference — so a rename (`emit full = name`) or a multi-hop chain
//! collapses naturally, and an upstream filter/join influence flows through every
//! downstream node to the sink.
//!
//! A **Composition** node is traversed precisely: the walk recurses into the bound
//! body, seeds each input-port Source from the parent producer feeding that port,
//! and harvests the body's first output port — so each composition output column
//! resolves to its true source columns, and a filter / join / group-by inside the
//! body surfaces as INDIRECT influence on the sink. Nested compositions recurse
//! the same way.
//!
//! ## Envelope (`$doc`) lineage
//!
//! An output column whose value derives from an envelope read
//! (`$doc.<section>.<field>`, bare / indexed / inside a larger expression)
//! gets a DIRECT terminal on the **originating Source** dataset with the rendered
//! `$doc.…` path as its `field`. A `$doc` access carries no source qualifier, so
//! each node's feeding source datasets are tracked alongside the lineage and
//! influence maps (`node_doc_sources`), mirroring the planner's own source
//! attribution: a Source seeds its own dataset, a Combine takes only its driving
//! input, a Composition unions its bound input-port sources, and every other node
//! unions its direct upstreams. The read then attributes only to those feeding
//! sources whose envelope actually declares the section (`declared_doc_sections`),
//! so a multi-source fan-in never emits a false edge to a source whose document
//! cannot carry it. The same DIRECT rule covers a `$doc` read inside an Aggregate
//! emit. A Route condition, a Cull decision or an inline Transform, Combine
//! or Aggregate filter contributes INDIRECT FILTER influence. A Combine
//! `where:` predicate contributes INDIRECT JOIN influence.
//!
//! ## Subtype model
//!
//! Each DIRECT input→output link carries one [`TransformationSubtype`]; along a
//! path the dominant subtype wins, ranked `IDENTITY < TRANSFORMATION <
//! AGGREGATION` (identity is transparent; an aggregate anywhere on the path
//! dominates). INDIRECT influences carry the per-node subtype (`FILTER` / `JOIN` /
//! `GROUP_BY` / `SORT` / `CONDITIONAL`) and accumulate downstream unchanged.
//!
//! ## Documented limitations
//!
//! - A column-grain `$doc` read is attributed (as DIRECT) in a Transform
//!   projection, a Combine body, a Composition body, and an Aggregate emit, and
//!   as INDIRECT influence in the predicates and filters listed above. Two
//!   `$doc` cases remain unattributed: a whole-section echo (`*_from_doc`) at
//!   document grain (no output column or CXL expression); and any `$doc` reference
//!   in a Reshape rule — the planner rejects those outright (`bind_reshape`'s E200
//!   guard, because Reshape re-runs its rules after a spill that drops envelope
//!   context), so no Reshape envelope read ever reaches this builder.
//! - A multi-record source **declared inside a composition body** is attributed
//!   to its container dataset rather than split per record type. The split reads
//!   the record types off [`CompiledPlan::bound_schemas`], which is built from
//!   the top-level `nodes:` list; a body node's resolved `SourceSchema` is not
//!   retained on the compiled plan, so there is nothing to split by. Top-level
//!   multi-record sources are unaffected.
//! - A `match: collect` combine (no projection body) is resolved coarsely.
//! - INDIRECT influence covers the predicate / grouping / sort surfaces above (for
//!   record columns and the supported envelope reads described above).
//! - Constant and `count(*)` columns (no source input) are omitted from `fields`.
//! - Engine-stamped columns (`$ck.*` / `$meta.*` / `$source.*` / `$widened`) are
//!   skipped, mirroring the default-writer strip.

pub(crate) mod variables;

use clinker_record::owned_storage::SharedStorage;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::Path;

use petgraph::Direction;
use petgraph::graph::NodeIndex;
use petgraph::visit::EdgeRef;

use clinker_plan::config::pipeline_node::MatchMode;
use clinker_plan::config::{RECORD_TYPE_COLUMN, RecordType, SourceSchema};
use clinker_plan::plan::combine::encode_chain_column;
use clinker_plan::plan::composition_body::BoundBody;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanEdge, PlanNode};
use clinker_plan::plan::{
    CompiledPlan, JoinSide, PlanNodeId, PredicateSupport, QualifiedField, predicate_support,
};
use clinker_record::Schema;
use cxl::analyzer::doc_paths::{DocIndex, DocPath, classify_doc_index_chain};
use cxl::ast::{EmitTarget, Expr, Program, Statement, for_each_field_emit, program_support_into};
use cxl::plan::BindingArg;

use crate::dataset::{DatasetId, dataset_identity};
use crate::logical_identity::{
    DatasetIdentityFacets, LineageIdentityContext, LineageIdentityError,
};
use crate::openlineage::{
    COLUMN_LINEAGE_FACET_SCHEMA_URL, ColumnLineageDatasetFacet, FieldLineage, InputField, PRODUCER,
    Transformation, TransformationSubtype, TransformationType,
};

/// DIRECT column-level lineage for a compiled plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanColumnLineage {
    /// Source (input) datasets, deduplicated, in first-seen order.
    pub inputs: Vec<DatasetId>,
    /// Standard subset/symlink identity facets keyed by input identity.
    pub input_identity_facets: BTreeMap<DatasetId, DatasetIdentityFacets>,
    /// Each Output (sink) dataset paired with its DIRECT column-lineage facet.
    pub outputs: Vec<OutputColumnLineage>,
}

/// One sink dataset and the column lineage of its columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutputColumnLineage {
    pub dataset: DatasetId,
    /// Standard subset/symlink facts authorized for this output identity.
    pub identity_facets: DatasetIdentityFacets,
    /// `facet.fields` carries per-column DIRECT (value-derivation) lineage;
    /// `facet.dataset` carries the whole-dataset INDIRECT influence lineage.
    pub facet: ColumnLineageDatasetFacet,
}

/// The result accumulators a scope walk fills: deduplicated input datasets and
/// per-sink output lineage. Shared by reference across the top-level walk and
/// every recursive composition-body walk, so a body's internal Sources and sinks
/// land in the same result as the parent scope.
#[derive(Default)]
struct ScopeSink {
    inputs: Vec<DatasetId>,
    seen_inputs: HashSet<DatasetId>,
    input_identity_facets: BTreeMap<DatasetId, DatasetIdentityFacets>,
    output_acc: Vec<OutputAcc>,
}

/// Per-node state a caller already resolved, pre-seeded into a scope walk. The
/// top-level walk seeds nothing; a Composition arm seeds each body input-port
/// Source from the parent producer feeding it, so those nodes are skipped rather
/// than resolving their placeholder identity into a phantom input.
#[derive(Default)]
struct ScopeSeed {
    lineage: HashMap<PlanNodeId, ColumnTerminals>,
    influence: HashMap<PlanNodeId, InfluenceMap>,
    doc_sources: HashMap<PlanNodeId, BTreeSet<DatasetId>>,
}

/// Build local-only lineage whose dataset identities are derived from declared
/// source and output paths.
///
/// This compatibility path is intentionally named at the API boundary so a
/// caller cannot mistake path-derived identities for external delivery
/// identities. External emission must use [`column_lineage_external`].
pub fn column_lineage_local_diagnostic_paths(
    compiled: &CompiledPlan,
    base_dir: &Path,
) -> PlanColumnLineage {
    build_column_lineage(
        compiled,
        &|node, _| Ok(dataset_identity(node, base_dir)),
        None,
    )
    .expect("local diagnostic path identity cannot fail")
}

/// Build lineage with an explicit, prevalidated external identity context.
///
/// This production path never receives a base directory. Every emitted source
/// and output needs one exact context binding keyed by its qualified node name.
/// See [`column_lineage_local_diagnostic_paths`] for local inspection.
pub fn column_lineage_external(
    compiled: &CompiledPlan,
    identities: &LineageIdentityContext,
) -> Result<PlanColumnLineage, LineageIdentityError> {
    // Enumerated over the same scopes the walk descends into, so a pipeline
    // whose composition body declares its own source is refused here — naming a
    // node the author can bind — rather than part-way through the walk, naming
    // one they cannot.
    let mut required = Vec::new();
    for_each_dataset_node(compiled, &mut |key, _| required.push(key.to_string()));
    identities.validate_required(required.iter().map(String::as_str))?;
    build_column_lineage(
        compiled,
        &|node, key| match node {
            PlanNode::Source { .. } | PlanNode::Sink { .. } => {
                Ok(Some(identities.require(key)?.dataset_id().clone()))
            }
            _ => Ok(None),
        },
        Some(identities),
    )
}

/// Resolve one dataset node's identity. `key` is the node's
/// [qualified name](qualified_node); the local diagnostic path ignores it and
/// reads the declared path off the node instead.
type DatasetResolver<'a> =
    dyn Fn(&PlanNode, &str) -> Result<Option<DatasetId>, LineageIdentityError> + 'a;

/// The identity key of one dataset node: its declared name, prefixed by the
/// composition call sites it sits under and joined with `.` — `enrich.ref` for
/// a source declared inside the body bound at node `enrich`.
///
/// A bare name cannot key a plan-wide identity table. Body node names live in
/// their own scope by design (a body node may legally share a name with a
/// top-level one), so two different datasets would answer to one binding and the
/// column edges of one would be attributed to the other. `<call site>.<name>` is
/// also the spelling a channel `sources:` patch already uses to reach a
/// body-declared source, and it is per call site — which matters, because two
/// call sites of one body can be patched to read different files.
///
/// The join is a key only if the separator cannot occur inside a component.
/// Configuration reserves `.` in every node name, so today it cannot — but it
/// once reserved the character in a Transform / Aggregate / Route name only,
/// and a top-level output named `enrich.ref` then flattened onto the body
/// source `ref` under composition `enrich`: one binding answered for both, and
/// the run emitted a single dataset as both its input and its output, each
/// carrying the other's column edges — silently, because nothing downstream can
/// tell a collision from a node that genuinely is both.
///
/// Each component is escaped before it is joined regardless
/// ([`escape_component`]), leaving a call-site join as the only unescaped `.` a
/// key contains: distinct `(scope, name)` pairs render to distinct keys, so the
/// mapping is injective on its own rather than by borrowing a naming rule
/// enforced a layer away. The key is what an author types in
/// `[[observability.lineage.dataset]]`, which is why this is escaping rather
/// than the length-prefixed opaque form a purely internal key would use — the
/// two nodes above would be `enrich.ref` and `enrich\.ref`, both writable by
/// hand.
fn qualified_node<'a>(scope: &str, name: &'a str) -> Cow<'a, str> {
    let escaped = escape_component(name);
    if scope.is_empty() {
        escaped
    } else {
        Cow::Owned(format!("{scope}.{escaped}"))
    }
}

/// One node name, escaped for the `.`-joined key: `\` becomes `\\` and `.`
/// becomes `\.`.
///
/// `\` is escaped as well, or the escaping would not itself be injective: a node
/// named `a\` under call site `x` and a node named `a` under a call site named
/// `x\` would both render `x.a\`.
fn escape_component(name: &str) -> Cow<'_, str> {
    if !name.contains(['.', '\\']) {
        return Cow::Borrowed(name);
    }
    let mut escaped = String::with_capacity(name.len() + 8);
    for ch in name.chars() {
        if matches!(ch, '.' | '\\') {
            escaped.push('\\');
        }
        escaped.push(ch);
    }
    Cow::Owned(escaped)
}

fn build_column_lineage(
    compiled: &CompiledPlan,
    resolve_dataset: &DatasetResolver<'_>,
    identities: Option<&LineageIdentityContext>,
) -> Result<PlanColumnLineage, LineageIdentityError> {
    let mut sink = ScopeSink::default();
    // Per-source declared envelope sections — the filter that keeps a `$doc`
    // read from attributing to a source whose document cannot carry the section.
    let declared_sections = declared_doc_sections(compiled, resolve_dataset)?;

    let ctx = WalkContext {
        compiled,
        resolve_dataset,
        identities,
        declared_sections: &declared_sections,
    };

    // Top-level scope: unqualified, and nothing pre-seeded.
    walk_scope(&ctx, compiled.dag(), "", ScopeSeed::default(), &mut sink)?;

    let outputs = sink
        .output_acc
        .into_iter()
        .map(OutputAcc::into_output)
        .collect();
    Ok(PlanColumnLineage {
        inputs: sink.inputs,
        input_identity_facets: sink.input_identity_facets,
        outputs,
    })
}

/// The read-only inputs one whole build shares, constant across every scope the
/// walk descends into: the plan, how a dataset node's identity is resolved, the
/// identity context those bindings came from (`None` on the local diagnostic
/// path), and the per-run envelope-section index that gates `$doc` attribution.
struct WalkContext<'a> {
    compiled: &'a CompiledPlan,
    resolve_dataset: &'a DatasetResolver<'a>,
    identities: Option<&'a LineageIdentityContext>,
    declared_sections: &'a HashMap<DatasetId, BTreeSet<String>>,
}

/// Per-node DIRECT terminal and INDIRECT influence maps produced by one scope
/// walk. A caller harvesting a composition body's output ports needs both.
type ScopeWalkMaps = (
    HashMap<PlanNodeId, ColumnTerminals>,
    HashMap<PlanNodeId, InfluenceMap>,
);

/// Walk one DAG scope — the top-level pipeline or a composition body — in
/// topological order, accumulating each node's DIRECT terminals and INDIRECT
/// influence, and recording every Output sink into `output_acc`. Source datasets
/// are deduplicated into `inputs`/`seen_inputs`. Returns the per-node terminal and
/// influence maps so a caller (the Composition arm) can harvest a body's output
/// ports.
///
/// `seed` pre-populates nodes whose state the caller already resolved — a
/// composition body's input-port Source nodes, seeded from the parent producers
/// feeding the call site. Those nodes are skipped so their placeholder Source
/// identity is never resolved (which would inject a phantom input). At the top
/// level the seed is empty, so this is a behavior-preserving extraction of the
/// original single-scope walk.
///
/// `scope` is the call-site path this DAG sits under — empty at the top level,
/// and the enclosing composition's [qualified name](qualified_node) inside a
/// body. Every identity lookup in this scope is keyed by it.
fn walk_scope(
    ctx: &WalkContext<'_>,
    dag: &ExecutionPlanDag,
    scope: &str,
    seed: ScopeSeed,
    sink: &mut ScopeSink,
) -> Result<ScopeWalkMaps, LineageIdentityError> {
    // Pre-seeded nodes keep their injected terminals/influence/doc-sources and are
    // not recomputed by the walk. Derived before the seeds move into the working
    // maps.
    let seeded: HashSet<PlanNodeId> = seed
        .lineage
        .keys()
        .chain(seed.influence.keys())
        .chain(seed.doc_sources.keys())
        .copied()
        .collect();
    // Per node, per output column, the resolved Source terminals it derives from.
    let mut lineage: HashMap<PlanNodeId, ColumnTerminals> = seed.lineage;
    // Per node, the whole-dataset INDIRECT influences accumulated from this node
    // and every upstream — flushed into each Output's facet `dataset[]`.
    let mut influence: HashMap<PlanNodeId, InfluenceMap> = seed.influence;
    // Per node, the Source datasets feeding it — the attribution target for a
    // `$doc` envelope read, which carries no source qualifier of its own.
    let mut doc_sources: HashMap<PlanNodeId, BTreeSet<DatasetId>> = seed.doc_sources;

    for &idx in &dag.topo_order {
        let node = &dag.graph[idx];
        let node_id = node.id();

        if seeded.contains(&node_id) {
            continue;
        }

        let node_key = qualified_node(scope, node.name());

        // The Source datasets this node draws from, resolved before the per-node
        // match so the emit-walkers can attribute a `$doc` read to them.
        let node_doc_srcs =
            node_doc_sources(node, dag, idx, &node_key, ctx.resolve_dataset, &doc_sources)?;

        // Set by the Composition arm to the body's output-port INDIRECT influence,
        // merged into this node's influence below.
        let mut comp_body_influence: Option<InfluenceMap> = None;
        // Structural reads inside nested constructors/comprehensions are
        // collected while their value terms are resolved, then merged with the
        // node's ordinary predicate influence below.
        let mut nested_influence = InfluenceMap::new();
        let cols: ColumnTerminals = match node {
            PlanNode::Source { .. } => {
                let mut cols = ColumnTerminals::new();
                // The source's own (base) dataset is exactly `node_doc_srcs`'
                // single element (computed above), so reuse it rather than
                // recomputing the string-allocating `dataset_identity` a second
                // time.
                if let Some(base) = node_doc_srcs.iter().next() {
                    // Registered before the per-schema split so the base
                    // collection leads `inputs`, ahead of any record-type
                    // dataset seeded below.
                    if sink.seen_inputs.insert(base.clone()) {
                        sink.inputs.push(base.clone());
                    }
                    if let Some(binding) = ctx
                        .identities
                        .and_then(|context| context.require(&node_key).ok())
                    {
                        // Unioned, not assigned: two Source nodes may be bound to
                        // one external dataset — two shards of one collection —
                        // and `inputs` holds that dataset once, so the entry has
                        // to carry every node's authorized facts rather than the
                        // last one walked.
                        sink.input_identity_facets
                            .entry(base.clone())
                            .or_default()
                            .merge(binding.facets());
                    }
                    // A multi-record flat file holds several record types, each
                    // with its own columns, in one physical container. Differing
                    // column sets make them distinct logical datasets rather
                    // than subsets of `base`.
                    //
                    // `bound_schemas` is built from the top-level `nodes:` list
                    // alone and keyed by the declared name exactly as written,
                    // so only a top-level source can be looked up in it. Keying
                    // a body source by its bare name would hand it the schema of
                    // a same-named top-level one and split it by record types
                    // that are not its own — naming datasets no source in the
                    // plan declares — and keying it by its escaped call-site
                    // path would both miss here and, for a top-level name that
                    // needed escaping, miss its own entry. A body-declared
                    // source therefore takes the flat arm, which is also why its
                    // own record types are not split (see the module's
                    // documented limitations).
                    let declared_schema = scope
                        .is_empty()
                        .then(|| ctx.compiled.bound_schemas().get(node.name()))
                        .flatten();
                    match declared_schema {
                        Some(SourceSchema::MultiRecord { record_types, .. }) => {
                            seed_multi_record_source(
                                node,
                                dag,
                                base,
                                record_types,
                                &mut cols,
                                sink,
                            );
                        }
                        _ => {
                            for (col_idx, col) in
                                node.output_schema_in(dag).columns().iter().enumerate()
                            {
                                if node.output_schema_in(dag).field_metadata(col_idx).is_some() {
                                    continue;
                                }
                                let mut terms = TermMap::new();
                                terms.insert(
                                    Terminal::new(&base.namespace, &base.name, col),
                                    Subtype::Identity,
                                );
                                cols.insert(col.to_string(), terms);
                            }
                        }
                    }
                }
                cols
            }

            PlanNode::Transform { resolved, .. } => {
                let up = single_upstream(dag, idx);
                // Explicit field emits, threading `let` and `emit each` scopes.
                let mut emitted: HashMap<String, TermMap> = HashMap::new();
                if let Some(payload) = resolved {
                    // A single-input operator reads upstream columns by name; a
                    // qualified leaf that is not an in-scope binding is a nested /
                    // struct access whose source is its base column (`address.city`
                    // → `address`), mirroring the aggregate and combine paths.
                    let resolve_unbound = |qf: &QualifiedField| -> Option<TermMap> {
                        let col = qf.qualifier.as_deref().unwrap_or(qf.name.as_ref());
                        upstream_col(&lineage, up, col).cloned()
                    };
                    let mut env = HashMap::new();
                    collect_field_emits(
                        &payload.typed.program.statements,
                        &mut env,
                        &mut emitted,
                        &mut nested_influence,
                        &resolve_unbound,
                        &node_doc_srcs,
                        ctx.declared_sections,
                    );
                }
                // Output schema = explicit emits + open-row passthrough of the rest.
                let mut cols = ColumnTerminals::new();
                for_each_output_col(node, dag, |col| {
                    if let Some(terms) = emitted.get(col) {
                        cols.insert_nonempty(col, terms.clone());
                    } else {
                        cols.insert_nonempty(col, passthrough(&lineage, up, col));
                    }
                });
                cols
            }

            PlanNode::Aggregation { compiled, .. } => {
                let up = single_upstream(dag, idx);
                let input_schema = node.expected_input_schema_in(dag).map(|s| &**s);
                let mut cols = ColumnTerminals::new();
                for emit in &compiled.emits {
                    if emit.output_name.starts_with('$') {
                        continue;
                    }
                    let mut terms = TermMap::new();
                    for (col, st) in aggregate_emit_sources(&emit.residual, compiled, input_schema)
                    {
                        merge_terminals(&mut terms, upstream_col(&lineage, up, &col), st);
                    }
                    for (col, role) in
                        aggregate_emit_influence(&emit.residual, compiled, input_schema)
                    {
                        add_upstream_influence(
                            &mut nested_influence,
                            upstream_col(&lineage, up, &col),
                            role,
                        );
                    }
                    // Envelope reads in this emit, attributed against the feeding
                    // sources. A `$doc` left in the residual (outside any aggregate
                    // call) survives as a passthrough leaf and keeps the emit's own
                    // subtype (bare = IDENTITY, in-expression = TRANSFORMATION). A
                    // `$doc` that `extract_aggregates` hoisted into an accumulator
                    // argument (e.g. `sum(amount * $doc.x)`) is gone from the
                    // residual and is an AGGREGATION input — recover it from the
                    // binding. Skipped wholesale when no envelope-bearing source
                    // feeds this node.
                    if !node_doc_srcs.is_empty() {
                        let mut residual_docs = Vec::new();
                        collect_doc_paths_with_role(
                            &emit.residual,
                            ExprRole::Direct,
                            &mut residual_docs,
                        );
                        for (path, role) in residual_docs {
                            match role {
                                ExprRole::Direct => merge_doc_read_terms(
                                    &mut terms,
                                    std::slice::from_ref(&path),
                                    field_ref_subtype(&emit.residual),
                                    &node_doc_srcs,
                                    ctx.declared_sections,
                                ),
                                ExprRole::Indirect(subtype) => add_doc_influence(
                                    &mut nested_influence,
                                    std::slice::from_ref(&path),
                                    &node_doc_srcs,
                                    ctx.declared_sections,
                                    subtype,
                                ),
                            }
                        }
                        let mut agg_docs = Vec::new();
                        aggregate_binding_doc_paths(&emit.residual, compiled, &mut agg_docs);
                        for (path, role) in agg_docs {
                            match role {
                                ExprRole::Direct => merge_doc_read_terms(
                                    &mut terms,
                                    std::slice::from_ref(&path),
                                    Subtype::Aggregation,
                                    &node_doc_srcs,
                                    ctx.declared_sections,
                                ),
                                ExprRole::Indirect(subtype) => add_doc_influence(
                                    &mut nested_influence,
                                    std::slice::from_ref(&path),
                                    &node_doc_srcs,
                                    ctx.declared_sections,
                                    subtype,
                                ),
                            }
                        }
                    }
                    cols.insert_nonempty(&emit.output_name, terms);
                }
                cols
            }

            PlanNode::Reshape { compiled_rules, .. } => {
                let up = single_upstream(dag, idx);
                // Base: every column is a conditional passthrough (non-matching
                // rows keep the original value).
                let mut cols = ColumnTerminals::new();
                for_each_output_col(node, dag, |col| {
                    cols.insert_nonempty(col, passthrough(&lineage, up, col));
                });
                // Then add each rule's mutate-set and synth-override derivations.
                for rule in compiled_rules.iter() {
                    let set_progs = rule
                        .set
                        .iter()
                        .chain(rule.synth.iter().flat_map(|synth| synth.overrides.iter()));
                    for (field, prog) in set_progs {
                        if field.starts_with('$') {
                            continue;
                        }
                        let local = program_field_ref_subtype(&prog.program);
                        let mut reads = HashSet::new();
                        program_support_into(&prog.program, &mut reads);
                        let slot = cols.0.entry(field.to_string()).or_default();
                        for r in &reads {
                            merge_terminals(slot, upstream_col(&lineage, up, r), local);
                        }
                        // A `$doc` read needs no handling here: the planner rejects
                        // any `$doc` reference in a Reshape rule (E200), because
                        // Reshape re-runs its rules after a per-group spill that
                        // drops envelope context. So a Reshape `set`/`overrides`
                        // program never carries one.
                    }
                }
                cols.prune_empty();
                cols
            }

            PlanNode::Combine {
                typed,
                resolved_column_map,
                driving_upstream,
                decomposed_from,
                match_mode,
                ..
            } => {
                let sides = combine_sides(dag, idx, resolved_column_map, *driving_upstream);
                let map = sides.map;
                let probe = sides.probe;
                let build = sides.build;
                let bare = sides.bare;

                let mut cols = ColumnTerminals::new();
                match typed {
                    Some(tp) => {
                        // A combine body reads `input.field` references resolved
                        // through the side map; `let` / `emit each` scopes thread the
                        // same way as a Transform.
                        let resolve_unbound = |qf: &QualifiedField| -> Option<TermMap> {
                            let (side, cidx) = resolve_side(qf, map, &bare)?;
                            let (up_id, schema) = match side {
                                JoinSide::Probe => probe.as_ref()?,
                                JoinSide::Build => build.as_ref()?,
                            };
                            let col = schema.column_name(cidx as usize)?;
                            lineage.get(up_id).and_then(|m| m.0.get(col)).cloned()
                        };
                        let mut env = HashMap::new();
                        let mut emitted: HashMap<String, TermMap> = HashMap::new();
                        collect_field_emits(
                            &tp.program.statements,
                            &mut env,
                            &mut emitted,
                            &mut nested_influence,
                            &resolve_unbound,
                            &node_doc_srcs,
                            ctx.declared_sections,
                        );
                        for (name, terms) in emitted {
                            cols.insert_nonempty(&name, terms);
                        }
                    }
                    // Intermediate step of an N-ary decomposition: a body-less inner
                    // join that carries every input column forward by IDENTITY. Its
                    // output columns are the flat-encoded `__{qualifier}__{field}`
                    // names, and `resolved_column_map` is a 1:1 cover of them keyed by
                    // the original `(qualifier, field)`. Keying the lineage entry by
                    // those encoded names lets the *final* decomposed step resolve its
                    // probe references straight through this map. A `match: collect`
                    // step (even when decomposed) has a real collected-array column,
                    // so it routes to the collect arm, not here.
                    None if decomposed_from.is_some()
                        && !matches!(match_mode, MatchMode::Collect) =>
                    {
                        for (qf, (side, cidx)) in map.iter() {
                            let resolved = match side {
                                JoinSide::Probe => probe.as_ref(),
                                JoinSide::Build => build.as_ref(),
                            };
                            if let Some((up_id, schema)) = resolved
                                && let Some(up_col) = schema.column_name(*cidx as usize)
                            {
                                let qualifier = qf.qualifier.as_deref().unwrap_or(qf.name.as_ref());
                                let out_name = encode_chain_column(qualifier, qf.name.as_ref());
                                let mut terms = TermMap::new();
                                merge_terminals(
                                    &mut terms,
                                    lineage.get(up_id).and_then(|m| m.0.get(up_col)),
                                    Subtype::Identity,
                                );
                                cols.insert_nonempty(&out_name, terms);
                            }
                        }
                    }
                    None => {
                        // `match: collect`: probe columns pass through by name; any
                        // remaining (collected) column derives coarsely from every
                        // build column.
                        let probe_names: HashSet<&str> = probe
                            .as_ref()
                            .map(|(_, s)| s.columns().iter().map(|c| c.as_ref()).collect())
                            .unwrap_or_default();
                        for_each_output_col(node, dag, |col| {
                            let mut terms = TermMap::new();
                            if probe_names.contains(col) {
                                if let Some((up_id, _)) = &probe {
                                    merge_terminals(
                                        &mut terms,
                                        lineage.get(up_id).and_then(|m| m.0.get(col)),
                                        Subtype::Identity,
                                    );
                                }
                            } else if let Some((up_id, _)) = &build
                                && let Some(m) = lineage.get(up_id)
                            {
                                for up_terms in m.0.values() {
                                    merge_terminals(
                                        &mut terms,
                                        Some(up_terms),
                                        Subtype::Transformation,
                                    );
                                }
                            }
                            cols.insert_nonempty(col, terms);
                        });
                    }
                }
                cols
            }

            PlanNode::Composition { body, .. } => {
                // Recurse into the bound body and stitch named ports. Each input
                // port is a real `Source` node in the body DAG (synthesized at bind
                // time), so seeding those Sources from the parent producers and
                // walking the body with the standard per-node rules resolves every
                // output column to its true upstream source columns — no coarse
                // all-to-all. `from_body` clones the body graph (O(body size),
                // negligible vs. record volume); nested compositions recurse
                // through this same arm.
                let mut cols = ColumnTerminals::new();
                if let Some(b) = ctx.compiled.body_of(*body) {
                    let body_dag = ExecutionPlanDag::from_body(b);
                    // Seed each bound input port's body Source from the parent
                    // producer feeding it (the composition's incoming port-tagged
                    // edge). Keyed by the port Source's globally-unique id, so the
                    // body walk skips it rather than resolving its placeholder
                    // identity into a phantom `clinker:<port>` input.
                    let mut seed = ScopeSeed::default();
                    for (body_src_idx, parent_idx) in bound_port_sources(&dag.graph, idx, b) {
                        let body_src_id = b.graph[body_src_idx].id();
                        let parent_id = dag.graph[parent_idx].id();
                        if let Some(terms) = lineage.get(&parent_id) {
                            seed.lineage.insert(body_src_id, terms.clone());
                        }
                        if let Some(inf) = influence.get(&parent_id) {
                            seed.influence.insert(body_src_id, inf.clone());
                        }
                        // Seed the port's body Source with the feeding parent's
                        // source datasets, so an in-body `$doc` read attributes to
                        // the real upstream source rather than the synthetic port.
                        if let Some(ds) = doc_sources.get(&parent_id) {
                            seed.doc_sources.insert(body_src_id, ds.clone());
                        }
                    }
                    let (body_lineage, mut body_influence) =
                        walk_scope(ctx, &body_dag, &node_key, seed, sink)?;
                    // Harvest the first declared output port — the records the
                    // composition surfaces, against the single `output_schema` the
                    // node carries — matching the runtime harvest.
                    if let Some((_, &out_idx)) = b.output_port_to_node_idx.iter().next() {
                        let out_id = b.graph[out_idx].id();
                        if let Some(body_out) = body_lineage.get(&out_id) {
                            for_each_output_col(node, dag, |col| {
                                cols.insert_nonempty(
                                    col,
                                    body_out.0.get(col).cloned().unwrap_or_default(),
                                );
                            });
                        }
                        comp_body_influence = body_influence.remove(&out_id);
                    }
                }
                cols
            }

            PlanNode::Envelope { .. } => {
                let body = envelope_body(dag, idx).map(|source| dag.graph[source].id());
                let mut cols = ColumnTerminals::new();
                for_each_output_col(node, dag, |col| {
                    cols.insert_nonempty(col, passthrough(&lineage, body, col));
                });
                cols
            }

            PlanNode::Merge { .. } => {
                // Row-preserving over N inputs of identical shape: union the
                // same-named column across every upstream.
                let ups = upstream_ids(dag, idx);
                let mut cols = ColumnTerminals::new();
                for_each_output_col(node, dag, |col| {
                    let mut terms = TermMap::new();
                    for up in &ups {
                        merge_terminals(
                            &mut terms,
                            lineage.get(up).and_then(|m| m.0.get(col)),
                            Subtype::Identity,
                        );
                    }
                    cols.insert_nonempty(col, terms);
                });
                cols
            }

            PlanNode::Sink { resolved, .. } => {
                let up = single_upstream(dag, idx);
                let mut cols = ColumnTerminals::new();
                let output = resolved.as_deref().map(|payload| &payload.sink);
                for_each_sink_column(node, dag, output, |source, target| {
                    cols.insert_nonempty(target, passthrough(&lineage, up, source));
                });
                cols
            }

            // Row-preserving single-input passthrough. Enumerated rather than a
            // catch-all so a future PlanNode variant forces a deliberate lineage
            // rule instead of silently defaulting to passthrough.
            PlanNode::Route { .. }
            | PlanNode::Sort { .. }
            | PlanNode::Cull { .. }
            | PlanNode::CorrelationCommit { .. } => {
                let up = single_upstream(dag, idx);
                let mut cols = ColumnTerminals::new();
                for_each_output_col(node, dag, |col| {
                    cols.insert_nonempty(col, passthrough(&lineage, up, col));
                });
                cols
            }
        };

        let mut node_influence = node_indirect_influence(
            node,
            dag,
            idx,
            &lineage,
            &influence,
            &node_doc_srcs,
            ctx.declared_sections,
        );
        merge_influence(&mut node_influence, nested_influence);
        // A composition's in-body INDIRECT influence (filters / joins / group-bys
        // inside the body), harvested at its output port, joins the inherited
        // upstream influence. Set-union, so the parent influence carried through
        // both paths is not double-counted.
        if let Some(body_inf) = comp_body_influence {
            for (terminal, subs) in body_inf {
                node_influence.entry(terminal).or_default().extend(subs);
            }
        }

        if let PlanNode::Sink { .. } = node
            && let Some(ds) = (ctx.resolve_dataset)(node, &node_key)?
        {
            let identity_facets = ctx
                .identities
                .and_then(|context| context.require(&node_key).ok())
                .map_or_else(DatasetIdentityFacets::default, |binding| binding.facets());
            record_output(
                &mut sink.output_acc,
                ds,
                identity_facets,
                &cols,
                &node_influence,
            );
        }

        lineage.insert(node_id, cols);
        influence.insert(node_id, node_influence);
        doc_sources.insert(node_id, node_doc_srcs);
    }

    Ok((lineage, influence))
}

/// Seed a multi-record flat-file source's DIRECT terminals, one logical dataset
/// per record type.
///
/// Record types differ in their *columns*, so each is its own logical dataset
/// (`<base>#<id>`, via [`DatasetId::record_type`]) declaring only its own
/// columns. They are not subsets of `base`: a subset condition selects rows from
/// one fixed schema and cannot express a differing column set, which is why the
/// standard subset facet cannot carry this attribution. Each record-type dataset
/// inherits `base`'s identity, so an externally bound source keeps its canonical
/// namespace and name and no worker path enters the identity.
///
/// The superset columns map as:
///
/// - A column exactly one record type declares → an IDENTITY terminal on that
///   record type's dataset.
/// - A column several record types declare (unified to one superset column) →
///   one IDENTITY terminal per owning record-type dataset, so a downstream
///   derivation traces to every record type it could have come from.
/// - A superset column no record type declares — the engine-stamped
///   `record_type` discriminator lead, chiefly — belongs to the container rather
///   than to any one record type and stays on `base`, so a `Route` on
///   `record_type` still names `{<base>, record_type}`.
///
/// Every record-type dataset is registered as a run input. That is load-bearing
/// rather than cosmetic: a conformant consumer resolves a `columnLineage`
/// input field only against datasets the run declared as inputs, so a
/// record-type dataset absent from `inputs` would have its column edges dropped
/// on ingest. `base` is registered by the caller, ahead of these.
///
/// A record type's `parent` / `join_key` express an intra-file hierarchy across
/// record types; no plan node performs that join, so emitting one would be
/// invented provenance.
fn seed_multi_record_source(
    node: &PlanNode,
    dag: &ExecutionPlanDag,
    base: &DatasetId,
    record_types: &[RecordType],
    cols: &mut ColumnTerminals,
    sink: &mut ScopeSink,
) {
    // Column name → the record-type datasets declaring it, in record-type
    // declaration order. A name shared by several record types lists each owner.
    // The reserved `record_type` discriminator lead is never owned by a record
    // type: `multi_record_superset` unifies any same-named column into that one
    // lead slot, so a (runtime-invalid) config declaring such a column must not
    // pull the discriminator onto a record-type dataset — keep it on the base.
    let mut owners: HashMap<&str, Vec<DatasetId>> = HashMap::new();
    for rt in record_types {
        let ds = DatasetId::record_type(base, &rt.id);
        for col in &rt.columns {
            if col.name == RECORD_TYPE_COLUMN {
                continue;
            }
            owners
                .entry(col.name.as_str())
                .or_default()
                .push(ds.clone());
        }
    }

    for (col_idx, col) in node.output_schema_in(dag).columns().iter().enumerate() {
        if node.output_schema_in(dag).field_metadata(col_idx).is_some() {
            continue;
        }
        let name: &str = col;
        let mut terms = TermMap::new();
        match owners.get(name) {
            Some(datasets) => {
                for ds in datasets {
                    terms.insert(
                        Terminal::new(&ds.namespace, &ds.name, name),
                        Subtype::Identity,
                    );
                }
            }
            None => {
                terms.insert(
                    Terminal::new(&base.namespace, &base.name, name),
                    Subtype::Identity,
                );
            }
        }
        cols.insert(name.to_string(), terms);
    }

    for rt in record_types {
        let ds = DatasetId::record_type(base, &rt.id);
        if sink.seen_inputs.insert(ds.clone()) {
            sink.inputs.push(ds);
        }
    }
}

// ---------------------------------------------------------------------------
// Working types
// ---------------------------------------------------------------------------

/// DIRECT subtype, ordered by dominance for path composition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Subtype {
    Identity,
    Transformation,
    Aggregation,
}

impl Subtype {
    fn to_openlineage(self) -> TransformationSubtype {
        match self {
            Subtype::Identity => TransformationSubtype::Identity,
            Subtype::Transformation => TransformationSubtype::Transformation,
            Subtype::Aggregation => TransformationSubtype::Aggregation,
        }
    }
}

/// INDIRECT influence subtype: how a column influences the dataset as a whole
/// (filtering, joining, grouping, sorting, conditionally reshaping) without its
/// value flowing into a specific output column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum IndirectSub {
    Filter,
    Join,
    GroupBy,
    Sort,
    Conditional,
}

/// How one expression child contributes to lineage. Value-producing reads stay
/// per-column DIRECT edges; children that choose membership or output structure
/// become whole-dataset INDIRECT influence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExprRole {
    Direct,
    Indirect(IndirectSub),
}

impl IndirectSub {
    fn to_openlineage(self) -> TransformationSubtype {
        match self {
            IndirectSub::Filter => TransformationSubtype::Filter,
            IndirectSub::Join => TransformationSubtype::Join,
            IndirectSub::GroupBy => TransformationSubtype::GroupBy,
            IndirectSub::Sort => TransformationSubtype::Sort,
            IndirectSub::Conditional => TransformationSubtype::Conditional,
        }
    }
}

/// The INDIRECT influences accumulated for a node: each Source terminal mapped
/// to the set of influence subtypes through which it reaches the dataset. The
/// `BTreeMap`/`BTreeSet` keep the emitted `dataset[]` order deterministic.
type InfluenceMap = BTreeMap<Terminal, BTreeSet<IndirectSub>>;

/// DIRECT terminals and INDIRECT influence retained for an expression or one
/// lexical binding. Keeping both in the lexical environment prevents a `let`
/// from losing structural influence when the binding is emitted later.
#[derive(Clone, Default)]
struct ResolvedExprLineage {
    terms: TermMap,
    influence: InfluenceMap,
}

/// One Source dataset column: the terminal of a DIRECT lineage path.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct Terminal {
    namespace: String,
    name: String,
    field: String,
}

impl Terminal {
    fn new(namespace: &str, name: &str, field: &str) -> Self {
        Self {
            namespace: namespace.to_string(),
            name: name.to_string(),
            field: field.to_string(),
        }
    }
}

/// The Source terminals one column derives from, keyed for dedup; `BTreeMap`
/// keeps the emitted `inputFields` order deterministic.
type TermMap = BTreeMap<Terminal, Subtype>;

/// All of one node's output columns mapped to their resolved terminals.
#[derive(Default, Clone)]
struct ColumnTerminals(HashMap<String, TermMap>);

impl ColumnTerminals {
    fn new() -> Self {
        Self(HashMap::new())
    }

    fn insert(&mut self, col: String, terms: TermMap) {
        self.0.insert(col, terms);
    }

    /// Insert only when the column actually resolves to a source — constants and
    /// `count(*)` (empty term sets) are omitted.
    fn insert_nonempty(&mut self, col: &str, terms: TermMap) {
        if !terms.is_empty() {
            self.0.insert(col.to_string(), terms);
        }
    }

    fn prune_empty(&mut self) {
        self.0.retain(|_, terms| !terms.is_empty());
    }
}

// ---------------------------------------------------------------------------
// Graph traversal helpers
// ---------------------------------------------------------------------------

/// The single upstream node id of a single-input node, if any.
fn single_upstream(dag: &ExecutionPlanDag, idx: NodeIndex) -> Option<PlanNodeId> {
    dag.graph
        .neighbors_directed(idx, Direction::Incoming)
        .next()
        .map(|n| dag.graph[n].id())
}

/// Envelope adopts its body's row schema. The optional header changes
/// document context only, even when it has identically named columns.
fn envelope_body(dag: &ExecutionPlanDag, idx: NodeIndex) -> Option<NodeIndex> {
    let PlanNode::Envelope {
        header_input,
        header_upstream,
        ..
    } = &dag.graph[idx]
    else {
        return None;
    };
    let mut inputs = dag.graph.neighbors_directed(idx, Direction::Incoming);
    let first = inputs.next()?;
    if header_input.is_empty() {
        return (header_upstream.is_none() && inputs.next().is_none()).then_some(first);
    }
    let second = inputs.next()?;
    if first == second || inputs.next().is_some() {
        return None;
    }
    match *header_upstream {
        Some(header) if header == first => Some(second),
        Some(header) if header == second => Some(first),
        _ => None,
    }
}

/// Every upstream node id (incoming neighbors).
fn upstream_ids(dag: &ExecutionPlanDag, idx: NodeIndex) -> Vec<PlanNodeId> {
    dag.graph
        .neighbors_directed(idx, Direction::Incoming)
        .map(|n| dag.graph[n].id())
        .collect()
}

/// The Source datasets whose document context feeds `node` — the candidate
/// targets for a `$doc` envelope read (which carries no source qualifier).
/// Mirrors the three rules of the planner's `build_node_source_sets`
/// (`clinker_plan::config::pipeline`): a Source seeds its own dataset; a Combine
/// carries only its driving input's document context; every other node
/// (Composition included — its incoming neighbors are exactly its bound
/// input-port producers) unions its direct upstreams. Upstreams are already
/// resolved because the walk is topological. Keep the three rules in sync with
/// that planner function.
///
/// This returns the sources whose document *could* carry the read; the final
/// per-section narrowing — attribute a `$doc.<section>` read only to sources
/// whose envelope declares `<section>` — happens at attribution time
/// (`resolve_expr_lineage`), so a multi-source fan-in never emits a false edge to
/// a source whose document lacks the section.
fn node_doc_sources(
    node: &PlanNode,
    dag: &ExecutionPlanDag,
    idx: NodeIndex,
    node_key: &str,
    resolve_dataset: &DatasetResolver<'_>,
    doc_sources: &HashMap<PlanNodeId, BTreeSet<DatasetId>>,
) -> Result<BTreeSet<DatasetId>, LineageIdentityError> {
    Ok(match node {
        PlanNode::Source { .. } => resolve_dataset(node, node_key)?.into_iter().collect(),
        PlanNode::Combine {
            driving_upstream, ..
        } => {
            // A joined record carries only the driving input's document context.
            // Each N-ary-decomposition step re-pins its driver to the prior
            // intermediate (a direct predecessor that carries the original
            // driver's context), so the driver stays pinnable through the chain.
            // If the planner ever cannot pin it (`driving_upstream == None`) the
            // document-context source is unidentifiable, so omit rather than union
            // every input — guessing the build side would assert false envelope
            // provenance, and omission is the honest degradation.
            match driving_upstream {
                Some(drv) => doc_sources
                    .get(&dag.graph[*drv].id())
                    .cloned()
                    .unwrap_or_default(),
                None => BTreeSet::new(),
            }
        }
        PlanNode::Transform { .. }
        | PlanNode::Route { .. }
        | PlanNode::Merge { .. }
        | PlanNode::Sink { .. }
        | PlanNode::Reshape { .. }
        | PlanNode::Cull { .. }
        | PlanNode::Envelope { .. }
        | PlanNode::Sort { .. }
        | PlanNode::Aggregation { .. }
        | PlanNode::Composition { .. }
        | PlanNode::CorrelationCommit { .. } => union_doc_sources(dag, idx, doc_sources),
    })
}

/// Union of the Source datasets feeding every direct upstream of `idx`.
fn union_doc_sources(
    dag: &ExecutionPlanDag,
    idx: NodeIndex,
    doc_sources: &HashMap<PlanNodeId, BTreeSet<DatasetId>>,
) -> BTreeSet<DatasetId> {
    let mut out = BTreeSet::new();
    for up in upstream_ids(dag, idx) {
        if let Some(srcs) = doc_sources.get(&up) {
            out.extend(srcs.iter().cloned());
        }
    }
    out
}

/// The body input-port Sources a Composition call site seeds, each paired with
/// the parent-scope producer feeding it.
///
/// An input port is a real `Source` node in the body DAG, synthesized at bind
/// time and reached from the call site's port-tagged incoming edges. Both the
/// walk (which seeds those nodes from the parent rather than resolving their
/// placeholder identity into a phantom input) and the identity enumeration
/// (which must skip exactly what the walk skips) read the pairing from here, so
/// the two cannot drift apart.
fn bound_port_sources<'a>(
    graph: &'a petgraph::graph::DiGraph<PlanNode, PlanEdge>,
    idx: NodeIndex,
    body: &'a BoundBody,
) -> impl Iterator<Item = (NodeIndex, NodeIndex)> + 'a {
    graph
        .edges_directed(idx, Direction::Incoming)
        .filter_map(move |edge| {
            let port = edge.weight().port.as_deref()?;
            Some((*body.port_name_to_node_idx.get(port)?, edge.source()))
        })
}

/// Visit every Source and Sink node the lineage walk resolves an identity for,
/// paired with its [qualified name](qualified_node): the top-level dataset nodes
/// plus those declared inside every composition body, minus each body's
/// input-port placeholders.
///
/// A composition body may declare its own `type: source` (the shape a channel
/// `sources:` patch addresses as `<call site>.<source>`), so the plan's dataset
/// nodes are not the top-level DAG's alone.
fn for_each_dataset_node<'a>(
    compiled: &'a CompiledPlan,
    visit: &mut impl FnMut(&str, &'a PlanNode),
) {
    let dag = compiled.dag();
    visit_scope_dataset_nodes(
        compiled,
        &dag.graph,
        &dag.topo_order,
        "",
        &HashSet::new(),
        visit,
    );
}

fn visit_scope_dataset_nodes<'a>(
    compiled: &'a CompiledPlan,
    graph: &'a petgraph::graph::DiGraph<PlanNode, PlanEdge>,
    topo: &'a [NodeIndex],
    scope: &str,
    skip: &HashSet<NodeIndex>,
    visit: &mut impl FnMut(&str, &'a PlanNode),
) {
    for &idx in topo {
        if skip.contains(&idx) {
            continue;
        }
        let node = &graph[idx];
        let key = qualified_node(scope, node.name());
        match node {
            PlanNode::Source { .. } | PlanNode::Sink { .. } => visit(&key, node),
            PlanNode::Composition { body, .. } => {
                let Some(b) = compiled.body_of(*body) else {
                    continue;
                };
                let seeded: HashSet<NodeIndex> = bound_port_sources(graph, idx, b)
                    .map(|(port_src, _)| port_src)
                    .collect();
                visit_scope_dataset_nodes(compiled, &b.graph, &b.topo_order, &key, &seeded, visit);
            }
            PlanNode::Transform { .. }
            | PlanNode::Route { .. }
            | PlanNode::Merge { .. }
            | PlanNode::Reshape { .. }
            | PlanNode::Cull { .. }
            | PlanNode::Envelope { .. }
            | PlanNode::Sort { .. }
            | PlanNode::Aggregation { .. }
            | PlanNode::CorrelationCommit { .. }
            | PlanNode::Combine { .. } => {}
        }
    }
}

/// Each Source dataset mapped to the envelope section names it declares — the
/// sections a `$doc.<section>.<field>` read may legitimately resolve against.
/// Covers every scope, because a composition body's own declared source is a
/// real envelope-bearing source even though its input ports are not. A source
/// with no `envelope:` block maps to the empty set, so a `$doc` read is never
/// attributed to a source whose document cannot carry the section.
///
/// This is the lineage-side counterpart to the planner's per-source E341/E348
/// section-declaration check: that check rejects an undeclared read against a
/// *validated* source at compile time, but lets it through for an *unvalidated*
/// one (CSV / fixed-width / SWIFT), where this filter prevents the false edge.
fn declared_doc_sections(
    compiled: &CompiledPlan,
    resolve_dataset: &DatasetResolver<'_>,
) -> Result<HashMap<DatasetId, BTreeSet<String>>, LineageIdentityError> {
    let mut dataset_nodes: Vec<(String, &PlanNode)> = Vec::new();
    for_each_dataset_node(compiled, &mut |key, node| {
        dataset_nodes.push((key.to_string(), node));
    });

    let mut out: HashMap<DatasetId, BTreeSet<String>> = HashMap::new();
    for (key, node) in dataset_nodes {
        // Only a source carries an envelope; a sink declares no sections.
        let PlanNode::Source { resolved, .. } = node else {
            continue;
        };
        if let Some(ds) = resolve_dataset(node, &key)? {
            let sections: BTreeSet<String> = resolved
                .as_ref()
                .and_then(|payload| payload.source.envelope.as_ref())
                .map(|env| env.sections.keys().map(|k| k.to_string()).collect())
                .unwrap_or_default();
            out.entry(ds).or_default().extend(sections);
        }
    }
    Ok(out)
}

/// Visit each non-engine-stamped output column name of `node` in schema order.
fn for_each_output_col(node: &PlanNode, dag: &ExecutionPlanDag, mut visit: impl FnMut(&str)) {
    let schema = node.output_schema_in(dag);
    for (i, col) in schema.columns().iter().enumerate() {
        if schema.field_metadata(i).is_some() {
            continue;
        }
        visit(col);
    }
}

/// Apply the same writer projection to dataset and authoring evidence. A
/// mapped output name also claims the slot of a same-named passthrough.
fn for_each_sink_column(
    node: &PlanNode,
    dag: &ExecutionPlanDag,
    output: Option<&clinker_plan::config::sink::SinkConfig>,
    mut visit: impl FnMut(&str, &str),
) {
    let excluded = |col: &str| {
        output
            .and_then(|output| output.exclude.as_ref())
            .is_some_and(|exclude| exclude.iter().any(|name| name == col))
    };
    let mapping = output.and_then(|output| output.mapping.as_ref());
    if let Some(mapping) = mapping {
        for entry in mapping.entries() {
            if !excluded(&entry.source) {
                visit(&entry.source, &entry.output);
            }
        }
        if !output.is_some_and(|output| output.include_unmapped) {
            return;
        }
    }
    for_each_output_col(node, dag, |col| {
        if !excluded(col) && !mapping.is_some_and(|m| m.claims_source(col) || m.claims_output(col))
        {
            visit(col, col);
        }
    });
}

/// The terminals of `col` on `up`, if present.
fn upstream_col<'a>(
    lineage: &'a HashMap<PlanNodeId, ColumnTerminals>,
    up: Option<PlanNodeId>,
    col: &str,
) -> Option<&'a TermMap> {
    lineage.get(&up?).and_then(|m| m.0.get(col))
}

/// IDENTITY passthrough of `col` from `up` (subtype composes transparently).
fn passthrough(
    lineage: &HashMap<PlanNodeId, ColumnTerminals>,
    up: Option<PlanNodeId>,
    col: &str,
) -> TermMap {
    upstream_col(lineage, up, col).cloned().unwrap_or_default()
}

/// Merge `upstream` terminals into `target`, composing each with `local`
/// (dominant-subtype = rank-max) and keeping the strongest per terminal.
fn merge_terminals(target: &mut TermMap, upstream: Option<&TermMap>, local: Subtype) {
    let Some(up) = upstream else { return };
    for (terminal, &up_subtype) in up {
        let composed = local.max(up_subtype);
        target
            .entry(terminal.clone())
            .and_modify(|existing| *existing = (*existing).max(composed))
            .or_insert(composed);
    }
}

// ---------------------------------------------------------------------------
// Expression / program inspection
// ---------------------------------------------------------------------------

/// IDENTITY when `expr` is a single copy of one leaf — a (bare or qualified)
/// field reference, a bare `$doc` envelope access, or a `$doc` access with only
/// literal index segments (`$doc.s.items[0]`) — otherwise TRANSFORMATION.
fn field_ref_subtype(expr: &Expr) -> Subtype {
    let is_bare_copy = matches!(
        expr,
        Expr::FieldRef { .. } | Expr::QualifiedFieldRef { .. } | Expr::DocAccess { .. }
    ) || matches!(classify_doc_index_chain(expr), Some(Ok(_)));
    if is_bare_copy {
        Subtype::Identity
    } else {
        Subtype::Transformation
    }
}

/// IDENTITY when `program` is a single `emit <field> = <bare field>` copy.
fn program_field_ref_subtype(program: &Program) -> Subtype {
    let mut count = 0usize;
    let mut subtype = Subtype::Transformation;
    for_each_field_emit(&program.statements, &mut |_, expr| {
        count += 1;
        subtype = field_ref_subtype(expr);
    });
    if count == 1 {
        subtype
    } else {
        Subtype::Transformation
    }
}

// ---------------------------------------------------------------------------
// Program-aware emit walker
// ---------------------------------------------------------------------------

/// Walk a CXL program's statements collecting, per field-emit target, the
/// resolved source terminals its value derives from.
///
/// `env` is one lexical binding scope holding both kinds of in-program name
/// that a per-emit read-set walk misses:
///
/// - **`let` bindings:** `let x = a + b; emit y = x` — `y` derives from `a`/`b`.
///   On each `Let`, the RHS is resolved (against the upstream and earlier
///   bindings) and stored, so a later reference to the binding name expands to
///   its terminals rather than resolving to nothing.
/// - **`emit each` loop bindings:** `emit each it in items { emit sku = it.sku }`
///   — `sku` derives from `items`. The loop binding is bound to the source
///   array's terminals (as a TRANSFORMATION — element extraction), so a body
///   reference to `it` / `it.field` resolves to the array column.
///
/// Both live in one map so the innermost binding of a name wins (a `let` may
/// shadow a loop variable). `emit each` / `explode` bodies are a lexical block:
/// the whole `env` is saved on entry and restored on exit, so a body-local
/// binding never leaks into the enclosing or a sibling scope.
///
/// `resolve_unbound` resolves a leaf that names no in-scope binding — an
/// operator-input column — and differs per node kind (upstream column for
/// Transform; `input.field` via the combine resolver for Combine). Duplicate
/// field emits are last-wins, matching the runtime.
///
/// `doc_sources` are the Source datasets feeding this node: an envelope read
/// (`$doc.<section>.<field>`) carries no source qualifier, so it attributes to
/// those of them whose envelope declares the section (`declared_sections`). A
/// `$doc` read inside a `let` is captured the same way — the resolved terminals
/// land in `env` and expand at the binding's use site.
fn collect_field_emits(
    statements: &[Statement],
    env: &mut HashMap<String, ResolvedExprLineage>,
    emitted: &mut HashMap<String, TermMap>,
    nested_influence: &mut InfluenceMap,
    resolve_unbound: &impl Fn(&QualifiedField) -> Option<TermMap>,
    doc_sources: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
) {
    for stmt in statements {
        match stmt {
            Statement::Let { name, expr, .. } => {
                let resolved = resolve_expr_lineage(
                    expr,
                    env,
                    resolve_unbound,
                    doc_sources,
                    declared_sections,
                );
                env.insert(name.to_string(), resolved);
            }
            Statement::Filter { predicate, .. } => {
                // Resolve in the same lexical environment as an emit, but
                // a predicate only determines which rows survive.
                let mut reads = ResolvedExprLineage::default();
                resolve_expr_role(
                    predicate,
                    ExprRole::Indirect(IndirectSub::Filter),
                    Subtype::Transformation,
                    env,
                    resolve_unbound,
                    doc_sources,
                    declared_sections,
                    &mut reads,
                );
                merge_influence(nested_influence, reads.influence);
            }
            Statement::Emit {
                name,
                expr,
                target: EmitTarget::Field,
                ..
            } => {
                if name.starts_with('$') {
                    continue;
                }
                let resolved = resolve_expr_lineage(
                    expr,
                    env,
                    resolve_unbound,
                    doc_sources,
                    declared_sections,
                );
                merge_influence(nested_influence, resolved.influence);
                emitted.insert(name.to_string(), resolved.terms);
            }
            Statement::EmitEach {
                binding,
                source,
                body,
                ..
            }
            | Statement::ExplodeOuter {
                binding,
                source,
                body,
                ..
            } => {
                let src = resolve_expr_lineage(
                    source,
                    env,
                    resolve_unbound,
                    doc_sources,
                    declared_sections,
                );
                let mut tagged = TermMap::new();
                merge_terminals(&mut tagged, Some(&src.terms), Subtype::Transformation);
                // The body is a lexical block: save the scope, bind the loop
                // variable, recurse, then restore — body-local `let`s and the
                // loop binding both fall out of scope here.
                let saved = env.clone();
                env.insert(
                    binding.to_string(),
                    ResolvedExprLineage {
                        terms: tagged,
                        influence: src.influence,
                    },
                );
                collect_field_emits(
                    body,
                    env,
                    emitted,
                    nested_influence,
                    resolve_unbound,
                    doc_sources,
                    declared_sections,
                );
                *env = saved;
            }
            _ => {}
        }
    }
}

/// Resolve one emit/let RHS into its value terminals and structural influence.
/// Array items and map values inherit DIRECT; a comprehension source/predicate
/// becomes FILTER influence and a computed map key becomes CONDITIONAL
/// influence. Once a subtree is already indirect, all of its children keep that
/// role. Static map keys are text, not expressions, and add no dependency.
fn resolve_expr_lineage(
    expr: &Expr,
    env: &HashMap<String, ResolvedExprLineage>,
    resolve_unbound: &impl Fn(&QualifiedField) -> Option<TermMap>,
    doc_sources: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
) -> ResolvedExprLineage {
    let local = field_ref_subtype(expr);
    let mut out = ResolvedExprLineage::default();
    resolve_expr_role(
        expr,
        ExprRole::Direct,
        local,
        env,
        resolve_unbound,
        doc_sources,
        declared_sections,
        &mut out,
    );
    out
}

#[allow(clippy::too_many_arguments)]
fn resolve_expr_role(
    expr: &Expr,
    role: ExprRole,
    local: Subtype,
    env: &HashMap<String, ResolvedExprLineage>,
    resolve_unbound: &impl Fn(&QualifiedField) -> Option<TermMap>,
    doc_sources: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
    out: &mut ResolvedExprLineage,
) {
    let recurse = |child: &Expr, child_role: ExprRole, out: &mut ResolvedExprLineage| {
        resolve_expr_role(
            child,
            child_role,
            local,
            env,
            resolve_unbound,
            doc_sources,
            declared_sections,
            out,
        );
    };

    if let Expr::IndexAccess { .. } = expr
        && let Some(Ok(path)) = classify_doc_index_chain(expr)
    {
        merge_doc_role(out, &path, role, local, doc_sources, declared_sections);
        return;
    }
    if let Expr::DocAccess { section, field, .. } = expr {
        merge_doc_role(
            out,
            &DocPath {
                section: section.clone(),
                field: field.clone(),
                indices: Vec::new(),
            },
            role,
            local,
            doc_sources,
            declared_sections,
        );
        return;
    }

    match expr {
        Expr::FieldRef { name, .. } if !name.starts_with('$') => {
            merge_leaf_role(
                out,
                &QualifiedField::bare(name.as_ref()),
                role,
                local,
                env,
                resolve_unbound,
            );
        }
        Expr::QualifiedFieldRef { parts, .. }
            if parts.first().is_some_and(|part| !part.starts_with('$')) =>
        {
            let qf = if parts.len() >= 2 {
                QualifiedField::qualified(parts[0].as_ref(), parts[1].as_ref())
            } else {
                QualifiedField::bare(parts[0].as_ref())
            };
            merge_leaf_role(out, &qf, role, local, env, resolve_unbound);
        }
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            recurse(lhs, role, out);
            recurse(rhs, role, out);
        }
        Expr::Unary { operand, .. } => recurse(operand, role, out),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                recurse(element, role, out);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    let key_role = match role {
                        ExprRole::Direct => ExprRole::Indirect(IndirectSub::Conditional),
                        indirect => indirect,
                    };
                    recurse(key, key_role, out);
                }
                recurse(&entry.value, role, out);
            }
        }
        Expr::ArrayComprehension {
            item,
            binding,
            source,
            predicate,
            ..
        } => {
            let structural_role = match role {
                ExprRole::Direct => ExprRole::Indirect(IndirectSub::Filter),
                indirect => indirect,
            };
            recurse(source, structural_role, out);

            // The lexical item binding represents values drawn from `source`.
            // Resolve the source once as a value solely to seed that binding;
            // its role-carrying walk above is the only contribution made by the
            // source expression itself.
            let source_value =
                resolve_expr_lineage(source, env, resolve_unbound, doc_sources, declared_sections);
            let mut binding_terms = TermMap::new();
            merge_terminals(
                &mut binding_terms,
                Some(&source_value.terms),
                Subtype::Transformation,
            );
            let mut nested_env = env.clone();
            nested_env.insert(
                binding.to_string(),
                ResolvedExprLineage {
                    terms: binding_terms,
                    influence: InfluenceMap::new(),
                },
            );
            resolve_expr_role(
                item,
                role,
                local,
                &nested_env,
                resolve_unbound,
                doc_sources,
                declared_sections,
                out,
            );
            if let Some(predicate) = predicate {
                resolve_expr_role(
                    predicate,
                    structural_role,
                    local,
                    &nested_env,
                    resolve_unbound,
                    doc_sources,
                    declared_sections,
                    out,
                );
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            recurse(condition, role, out);
            recurse(then_branch, role, out);
            if let Some(branch) = else_branch {
                recurse(branch, role, out);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(subject) = subject {
                recurse(subject, role, out);
            }
            for arm in arms {
                recurse(&arm.pattern, role, out);
                recurse(&arm.body, role, out);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            recurse(receiver, role, out);
            for argument in args {
                recurse(argument, role, out);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for argument in args {
                recurse(argument, role, out);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            recurse(receiver, role, out);
            recurse(index, role, out);
        }
        Expr::Closure { param, body, .. } => {
            // The receiver already contributes its lineage. The element
            // parameter can shadow an unrelated column of the same name.
            let mut inner = env.clone();
            inner.insert(param.to_string(), ResolvedExprLineage::default());
            resolve_expr_role(
                body,
                role,
                local,
                &inner,
                resolve_unbound,
                doc_sources,
                declared_sections,
                out,
            );
        }
        Expr::Literal { .. }
        | Expr::FieldRef { .. }
        | Expr::QualifiedFieldRef { .. }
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

fn merge_leaf_role(
    out: &mut ResolvedExprLineage,
    qf: &QualifiedField,
    role: ExprRole,
    local: Subtype,
    env: &HashMap<String, ResolvedExprLineage>,
    resolve_unbound: &impl Fn(&QualifiedField) -> Option<TermMap>,
) {
    let first = qf.qualifier.as_deref().unwrap_or(qf.name.as_ref());
    if let Some(binding) = env.get(first) {
        match role {
            ExprRole::Direct => {
                merge_terminals(&mut out.terms, Some(&binding.terms), local);
                merge_influence(&mut out.influence, binding.influence.clone());
            }
            ExprRole::Indirect(subtype) => {
                add_upstream_influence(&mut out.influence, Some(&binding.terms), subtype);
                merge_influence(&mut out.influence, binding.influence.clone());
            }
        }
        return;
    }
    let base = resolve_unbound(qf);
    match role {
        ExprRole::Direct => merge_terminals(&mut out.terms, base.as_ref(), local),
        ExprRole::Indirect(subtype) => {
            add_upstream_influence(&mut out.influence, base.as_ref(), subtype);
        }
    }
}

fn merge_doc_role(
    out: &mut ResolvedExprLineage,
    path: &DocPath,
    role: ExprRole,
    local: Subtype,
    doc_sources: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
) {
    match role {
        ExprRole::Direct => merge_doc_read_terms(
            &mut out.terms,
            std::slice::from_ref(path),
            local,
            doc_sources,
            declared_sections,
        ),
        ExprRole::Indirect(subtype) => add_doc_influence(
            &mut out.influence,
            std::slice::from_ref(path),
            doc_sources,
            declared_sections,
            subtype,
        ),
    }
}

/// Merge the DIRECT terminals a set of `$doc` envelope reads derives from into
/// `out`, each composed with `local`. A `$doc` read carries no source qualifier,
/// so it attributes to every feeding `doc_sources` dataset whose envelope
/// declares the read section (`declared_sections`) — never emitting a false edge
/// to a source whose document cannot carry the section — with the rendered
/// `$doc.<section>.<field>` path as its `field`. The seed subtype is IDENTITY (a
/// read is itself a verbatim copy of the envelope value); `local` then dominates
/// it, so a bare `$doc` emit stays IDENTITY while a `$doc` inside an expression
/// composes to TRANSFORMATION. Shared by the Transform/Combine body walk
/// (`resolve_expr_lineage`) and the Aggregate emit arm.
fn merge_doc_read_terms(
    out: &mut TermMap,
    doc_paths: &[DocPath],
    local: Subtype,
    doc_sources: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
) {
    for path in doc_paths {
        let mut base = TermMap::new();
        for terminal in doc_read_terminals(path, doc_sources, declared_sections) {
            base.insert(terminal, Subtype::Identity);
        }
        merge_terminals(out, Some(&base), local);
    }
}

/// The Source terminals one `$doc` read resolves to: for each feeding source
/// whose envelope declares the read's section, a terminal naming that source
/// with the rendered `$doc.<section>.<field>` path as its `field`. The single
/// home of the section-declaration gate that keeps a multi-source fan-in from
/// emitting a false envelope edge — shared by the DIRECT (`merge_doc_read_terms`)
/// and INDIRECT (`add_doc_influence`) attribution paths so the gate cannot drift
/// between them.
fn doc_read_terminals<'a>(
    path: &'a DocPath,
    doc_sources: &'a BTreeSet<DatasetId>,
    declared_sections: &'a HashMap<DatasetId, BTreeSet<String>>,
) -> impl Iterator<Item = Terminal> + 'a {
    let rendered = render_doc_path(path);
    doc_sources
        .iter()
        .filter(move |ds| {
            declared_sections
                .get(*ds)
                .is_some_and(|sections| sections.contains(path.section.as_ref()))
        })
        .map(move |ds| Terminal::new(&ds.namespace, &ds.name, &rendered))
}

/// The input column(s) and DIRECT subtype each contributing to one aggregate
/// output column, read off the post-extraction `residual`.
fn aggregate_emit_sources(
    residual: &Expr,
    compiled: &cxl::plan::CompiledAggregate,
    input_schema: Option<&Schema>,
) -> Vec<(String, Subtype)> {
    // A bare `GroupKey`/`AggSlot` is a pure passthrough/aggregate; once wrapped in
    // any expression the group-key contribution becomes a transformation.
    let bare_leaf = matches!(residual, Expr::GroupKey { .. } | Expr::AggSlot { .. });
    let mut leaves = Vec::new();
    collect_agg_leaves(residual, ExprRole::Direct, &mut leaves);

    let mut out = Vec::new();
    for read in leaves {
        if read.role != ExprRole::Direct {
            continue;
        }
        match read.leaf {
            AggLeaf::Group(slot) => {
                if let Some(name) = compiled.group_by_fields.get(slot as usize) {
                    let st = if bare_leaf {
                        Subtype::Identity
                    } else {
                        Subtype::Transformation
                    };
                    out.push((name.clone(), st));
                }
            }
            AggLeaf::Agg(slot) => {
                if let Some(binding) = compiled.bindings.get(slot as usize) {
                    for name in binding_arg_input_names(&binding.arg, input_schema) {
                        out.push((name, Subtype::Aggregation));
                    }
                }
            }
            AggLeaf::Field(name) => {
                let st = if bare_leaf {
                    Subtype::Identity
                } else {
                    Subtype::Transformation
                };
                out.push((name.to_string(), st));
            }
        }
    }
    out
}

/// Aggregate residual inputs that choose comprehension membership or computed
/// map structure. They affect the output dataset without becoming inputs to the
/// emitted column value.
fn aggregate_emit_influence(
    residual: &Expr,
    compiled: &cxl::plan::CompiledAggregate,
    input_schema: Option<&Schema>,
) -> Vec<(String, IndirectSub)> {
    let mut leaves = Vec::new();
    collect_agg_leaves(residual, ExprRole::Direct, &mut leaves);

    let mut out = Vec::new();
    for read in leaves {
        let ExprRole::Indirect(subtype) = read.role else {
            continue;
        };
        match read.leaf {
            AggLeaf::Group(slot) => {
                if let Some(name) = compiled.group_by_fields.get(slot as usize) {
                    out.push((name.clone(), subtype));
                }
            }
            AggLeaf::Agg(slot) => {
                if let Some(binding) = compiled.bindings.get(slot as usize) {
                    out.extend(
                        binding_arg_input_names(&binding.arg, input_schema)
                            .into_iter()
                            .map(|name| (name, subtype)),
                    );
                }
            }
            AggLeaf::Field(name) => out.push((name.to_string(), subtype)),
        }
    }
    out
}

/// Leaf of an aggregate emit residual that carries column provenance.
enum AggLeaf<'a> {
    /// `GroupKey { slot }` — passthrough of a group-by column.
    Group(u32),
    /// `AggSlot { slot }` — an accumulator over input column(s).
    Agg(u32),
    /// A residual bare field reference (defensive; post-extraction these are
    /// normally rewritten to `Group`/`Agg`).
    Field(&'a str),
}

struct AggRead<'a> {
    leaf: AggLeaf<'a>,
    role: ExprRole,
}

fn collect_agg_leaves<'a>(expr: &'a Expr, role: ExprRole, out: &mut Vec<AggRead<'a>>) {
    match expr {
        Expr::GroupKey { slot, .. } => out.push(AggRead {
            leaf: AggLeaf::Group(*slot),
            role,
        }),
        Expr::AggSlot { slot, .. } => out.push(AggRead {
            leaf: AggLeaf::Agg(*slot),
            role,
        }),
        Expr::FieldRef { name, .. } => {
            if !name.starts_with('$') {
                out.push(AggRead {
                    leaf: AggLeaf::Field(name),
                    role,
                });
            }
        }
        Expr::QualifiedFieldRef { parts, .. } => {
            // Aggregates are single-input; a qualified ref in a residual carries
            // its base column in the first segment.
            if let Some(first) = parts.first()
                && !first.starts_with('$')
            {
                out.push(AggRead {
                    leaf: AggLeaf::Field(first.as_ref()),
                    role,
                });
            }
        }
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            collect_agg_leaves(lhs, role, out);
            collect_agg_leaves(rhs, role, out);
        }
        Expr::Unary { operand, .. } => collect_agg_leaves(operand, role, out),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                collect_agg_leaves(element, role, out);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    let key_role = match role {
                        ExprRole::Direct => ExprRole::Indirect(IndirectSub::Conditional),
                        indirect => indirect,
                    };
                    collect_agg_leaves(key, key_role, out);
                }
                collect_agg_leaves(&entry.value, role, out);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            let structural_role = match role {
                ExprRole::Direct => ExprRole::Indirect(IndirectSub::Filter),
                indirect => indirect,
            };
            collect_agg_leaves(source, structural_role, out);
            collect_agg_leaves(item, role, out);
            if let Some(predicate) = predicate {
                collect_agg_leaves(predicate, structural_role, out);
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            collect_agg_leaves(condition, role, out);
            collect_agg_leaves(then_branch, role, out);
            if let Some(eb) = else_branch {
                collect_agg_leaves(eb, role, out);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject {
                collect_agg_leaves(s, role, out);
            }
            for arm in arms {
                collect_agg_leaves(&arm.pattern, role, out);
                collect_agg_leaves(&arm.body, role, out);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            collect_agg_leaves(receiver, role, out);
            for a in args {
                collect_agg_leaves(a, role, out);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for a in args {
                collect_agg_leaves(a, role, out);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            collect_agg_leaves(receiver, role, out);
            collect_agg_leaves(index, role, out);
        }
        Expr::Closure { body, .. } => collect_agg_leaves(body, role, out),
        _ => {}
    }
}

/// The input column name(s) a single aggregate argument reads.
fn binding_arg_input_names(arg: &BindingArg, schema: Option<&Schema>) -> Vec<String> {
    match arg {
        BindingArg::Field(idx) => schema
            .and_then(|s| s.column_name(*idx as usize))
            .map(|n| vec![n.to_string()])
            .unwrap_or_default(),
        BindingArg::Wildcard => Vec::new(),
        BindingArg::Expr(e) => {
            let mut reads = HashSet::new();
            e.support_into(&mut reads);
            reads.into_iter().collect()
        }
        BindingArg::Pair(a, b) => {
            let mut v = binding_arg_input_names(a, schema);
            v.extend(binding_arg_input_names(b, schema));
            v
        }
    }
}

/// `$doc` paths read inside the aggregate-function arguments referenced by
/// `residual`'s accumulator slots. `extract_aggregates` hoists an aggregated
/// expression (e.g. `sum(amount * $doc.Head.fx_rate)`) into a binding arg and
/// leaves only an `AggSlot` in the residual, so an envelope read there never
/// appears in the residual itself — recover it from the binding.
fn aggregate_binding_doc_paths(
    residual: &Expr,
    compiled: &cxl::plan::CompiledAggregate,
    out: &mut Vec<(DocPath, ExprRole)>,
) {
    let mut leaves = Vec::new();
    collect_agg_leaves(residual, ExprRole::Direct, &mut leaves);
    for read in leaves {
        if let AggLeaf::Agg(slot) = read.leaf
            && let Some(binding) = compiled.bindings.get(slot as usize)
        {
            binding_arg_doc_paths(&binding.arg, read.role, out);
        }
    }
}

/// `$doc` paths read by a single aggregate argument — the envelope analogue of
/// [`binding_arg_input_names`], which sees only record columns (`support_into`
/// excludes the `$doc` namespace).
fn binding_arg_doc_paths(arg: &BindingArg, role: ExprRole, out: &mut Vec<(DocPath, ExprRole)>) {
    match arg {
        BindingArg::Expr(e) => collect_doc_paths_with_role(e, role, out),
        BindingArg::Pair(a, b) => {
            binding_arg_doc_paths(a, role, out);
            binding_arg_doc_paths(b, role, out);
        }
        BindingArg::Field(_) | BindingArg::Wildcard => {}
    }
}

// ---------------------------------------------------------------------------
// Field-reference collection and resolution
// ---------------------------------------------------------------------------

/// Collect every field reference (as a [`QualifiedField`]) read by an
/// expression, skipping system (`$`) namespaces. A bare `FieldRef` yields a
/// bare `QualifiedField`; a `QualifiedFieldRef` yields the (qualifier, field)
/// pair — used both for combine `input.field` resolution and for detecting an
/// `emit each` loop-binding reference by its first segment.
fn collect_field_refs(expr: &Expr, out: &mut Vec<QualifiedField>) {
    match expr {
        Expr::FieldRef { name, .. } => {
            if !name.starts_with('$') {
                out.push(QualifiedField::bare(name.as_ref()));
            }
        }
        Expr::QualifiedFieldRef { parts, .. } => {
            if let Some(first) = parts.first() {
                if first.starts_with('$') {
                    return;
                }
                if parts.len() >= 2 {
                    out.push(QualifiedField::qualified(
                        parts[0].as_ref(),
                        parts[1].as_ref(),
                    ));
                } else {
                    out.push(QualifiedField::bare(parts[0].as_ref()));
                }
            }
        }
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            collect_field_refs(lhs, out);
            collect_field_refs(rhs, out);
        }
        Expr::Unary { operand, .. } => collect_field_refs(operand, out),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                collect_field_refs(element, out);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    collect_field_refs(key, out);
                }
                collect_field_refs(&entry.value, out);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            collect_field_refs(source, out);
            collect_field_refs(item, out);
            if let Some(predicate) = predicate {
                collect_field_refs(predicate, out);
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            collect_field_refs(condition, out);
            collect_field_refs(then_branch, out);
            if let Some(eb) = else_branch {
                collect_field_refs(eb, out);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject {
                collect_field_refs(s, out);
            }
            for arm in arms {
                collect_field_refs(&arm.pattern, out);
                collect_field_refs(&arm.body, out);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            collect_field_refs(receiver, out);
            for a in args {
                collect_field_refs(a, out);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for a in args {
                collect_field_refs(a, out);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            collect_field_refs(receiver, out);
            collect_field_refs(index, out);
        }
        Expr::Closure { body, .. } => collect_field_refs(body, out),
        _ => {}
    }
}

/// Collect every envelope (`$doc`) path an expression reads, as a resolved
/// [`DocPath`]. A bare `$doc.<section>.<field>` yields a two-level path; a `$doc`
/// access with trailing literal indices (`$doc.s.items[0]`) is classified as one
/// unit so its index expressions are not descended into as independent
/// references. The parallel of [`collect_field_refs`] for the off-schema `$doc`
/// namespace `collect_field_refs` deliberately skips.
///
/// Dynamic doc indices are a fail-fast compile error, so a compiled plan never
/// carries an unresolvable chain; the `Err` arm is descended defensively only so
/// a nested `$doc` is never silently lost.
fn collect_doc_paths_in_expr(expr: &Expr, out: &mut Vec<DocPath>) {
    let mut reads = Vec::new();
    collect_doc_paths_with_role(expr, ExprRole::Direct, &mut reads);
    out.extend(reads.into_iter().map(|(path, _)| path));
}

fn collect_doc_paths_with_role(expr: &Expr, role: ExprRole, out: &mut Vec<(DocPath, ExprRole)>) {
    // A `$doc` index chain is one path — classify before the generic descent so
    // its index expressions are not walked as separate references. Anything else
    // (a non-`$doc` index access, or an unreachable dynamic-index `Err`) falls
    // through to the generic descent, which still collects a `$doc` nested in the
    // index expression.
    if let Expr::IndexAccess { .. } = expr
        && let Some(Ok(path)) = classify_doc_index_chain(expr)
    {
        out.push((path, role));
        return;
    }
    if let Expr::DocAccess { section, field, .. } = expr {
        out.push((
            DocPath {
                section: section.clone(),
                field: field.clone(),
                indices: Vec::new(),
            },
            role,
        ));
        return;
    }
    match expr {
        Expr::Binary { lhs, rhs, .. } | Expr::Coalesce { lhs, rhs, .. } => {
            collect_doc_paths_with_role(lhs, role, out);
            collect_doc_paths_with_role(rhs, role, out);
        }
        Expr::Unary { operand, .. } => collect_doc_paths_with_role(operand, role, out),
        Expr::ArrayLiteral { elements, .. } => {
            for element in elements {
                collect_doc_paths_with_role(element, role, out);
            }
        }
        Expr::MapLiteral { entries, .. } => {
            for entry in entries {
                if let cxl::ast::MapKey::Computed(key) = &entry.key {
                    let key_role = match role {
                        ExprRole::Direct => ExprRole::Indirect(IndirectSub::Conditional),
                        indirect => indirect,
                    };
                    collect_doc_paths_with_role(key, key_role, out);
                }
                collect_doc_paths_with_role(&entry.value, role, out);
            }
        }
        Expr::ArrayComprehension {
            item,
            source,
            predicate,
            ..
        } => {
            let structural_role = match role {
                ExprRole::Direct => ExprRole::Indirect(IndirectSub::Filter),
                indirect => indirect,
            };
            collect_doc_paths_with_role(source, structural_role, out);
            collect_doc_paths_with_role(item, role, out);
            if let Some(predicate) = predicate {
                collect_doc_paths_with_role(predicate, structural_role, out);
            }
        }
        Expr::IfThenElse {
            condition,
            then_branch,
            else_branch,
            ..
        } => {
            collect_doc_paths_with_role(condition, role, out);
            collect_doc_paths_with_role(then_branch, role, out);
            if let Some(eb) = else_branch {
                collect_doc_paths_with_role(eb, role, out);
            }
        }
        Expr::Match { subject, arms, .. } => {
            if let Some(s) = subject {
                collect_doc_paths_with_role(s, role, out);
            }
            for arm in arms {
                collect_doc_paths_with_role(&arm.pattern, role, out);
                collect_doc_paths_with_role(&arm.body, role, out);
            }
        }
        Expr::MethodCall { receiver, args, .. } => {
            collect_doc_paths_with_role(receiver, role, out);
            for a in args {
                collect_doc_paths_with_role(a, role, out);
            }
        }
        Expr::WindowCall { args, .. } | Expr::AggCall { args, .. } => {
            for a in args {
                collect_doc_paths_with_role(a, role, out);
            }
        }
        Expr::IndexAccess {
            receiver, index, ..
        } => {
            collect_doc_paths_with_role(receiver, role, out);
            collect_doc_paths_with_role(index, role, out);
        }
        Expr::Closure { body, .. } => collect_doc_paths_with_role(body, role, out),
        _ => {}
    }
}

/// Render a resolved [`DocPath`] back to its CXL surface spelling
/// `$doc.<section>.<field>` with any literal index segments (`[0]` / `["key"]`).
/// This stable string is the `field` of the envelope terminal in the lineage
/// facet — the `$doc.` prefix marks an envelope-derived field and never collides
/// with a real column (record types may not declare `$`-prefixed columns).
///
/// A string-key index is emitted as a CXL string literal with `\` and `"`
/// escaped, so a key containing a quote (CXL string literals admit `\"`) renders
/// to an unambiguous, round-trippable field — and two distinct keys never
/// collapse to the same terminal.
fn render_doc_path(path: &DocPath) -> String {
    use std::fmt::Write as _;
    let mut s = format!("$doc.{}.{}", path.section, path.field);
    for idx in &path.indices {
        match idx {
            DocIndex::Int(n) => {
                let _ = write!(s, "[{n}]");
            }
            DocIndex::Key(k) => {
                let escaped = k.replace('\\', "\\\\").replace('"', "\\\"");
                let _ = write!(s, "[\"{escaped}\"]");
            }
        }
    }
    s
}

/// Collect every field reference read by a program's statements (`emit` / `let` /
/// `filter` predicates, and `emit each` source arrays + bodies). Used for the
/// combine `where:` residual program, whose conjunct columns still influence the
/// join even though they are neither an equality nor a range.
fn collect_stmt_field_refs(statements: &[Statement], out: &mut Vec<QualifiedField>) {
    for stmt in statements {
        match stmt {
            Statement::Emit { expr, .. }
            | Statement::Let { expr, .. }
            | Statement::ExprStmt { expr, .. } => collect_field_refs(expr, out),
            Statement::Filter { predicate, .. } => collect_field_refs(predicate, out),
            Statement::EmitEach { source, body, .. }
            | Statement::ExplodeOuter { source, body, .. } => {
                collect_field_refs(source, out);
                collect_stmt_field_refs(body, out);
            }
            _ => {}
        }
    }
}

/// Collect every envelope (`$doc`) path read by a program's statements — the
/// statement-level parallel of [`collect_doc_paths_in_expr`], mirroring
/// [`collect_stmt_field_refs`]. Used for the INDIRECT predicate surfaces whose
/// condition is a program rather than a bare expression: a Route branch
/// condition, a Cull group-drop decision, and a Combine `where:` residual.
/// (Reshape `when:` is deliberately absent — the planner rejects `$doc` in any
/// Reshape rule via `bind_reshape`'s E200 guard, so none reaches this builder.)
fn collect_doc_paths_in_stmts(statements: &[Statement], out: &mut Vec<DocPath>) {
    for stmt in statements {
        match stmt {
            Statement::Emit { expr, .. }
            | Statement::Let { expr, .. }
            | Statement::ExprStmt { expr, .. } => collect_doc_paths_in_expr(expr, out),
            Statement::Filter { predicate, .. } => collect_doc_paths_in_expr(predicate, out),
            Statement::EmitEach { source, body, .. }
            | Statement::ExplodeOuter { source, body, .. } => {
                collect_doc_paths_in_expr(source, out);
                collect_doc_paths_in_stmts(body, out);
            }
            _ => {}
        }
    }
}

/// The base (first dotted segment) of an input-column reference: a nested /
/// struct access (`address.city`) influences via its source column `address`.
/// Predicate read-sets keep qualified refs as the dotted path, but the upstream
/// lineage map is keyed by bare column name.
fn base_col(col: &str) -> &str {
    col.split('.').next().unwrap_or(col)
}

/// Map a bare field name to its `(side, index)` when it is unambiguous across the
/// combine's inputs — mirroring the executor's `bare_to_side` derivation.
fn bare_side_index(
    map: &HashMap<QualifiedField, (JoinSide, u32)>,
) -> HashMap<String, (JoinSide, u32)> {
    let mut counts: HashMap<&str, usize> = HashMap::new();
    for key in map.keys() {
        *counts.entry(key.name.as_ref()).or_default() += 1;
    }
    map.iter()
        .filter(|(key, _)| counts.get(key.name.as_ref()) == Some(&1))
        .map(|(key, v)| (key.name.to_string(), *v))
        .collect()
}

/// Resolve a combine body reference to `(side, column-index)`: qualified refs hit
/// the pre-resolved map; bare refs use the unambiguous-name index.
fn resolve_side(
    qf: &QualifiedField,
    map: &HashMap<QualifiedField, (JoinSide, u32)>,
    bare: &HashMap<String, (JoinSide, u32)>,
) -> Option<(JoinSide, u32)> {
    if qf.qualifier.is_some() {
        map.get(qf).copied()
    } else {
        bare.get(qf.name.as_ref()).copied()
    }
}

/// The probe / build side resolution context of a Combine node: the pre-resolved
/// `(side, index)` map, the unambiguous-bare-name index, and each side's upstream
/// `(id, schema)`. Shared by the DIRECT body resolution and the INDIRECT
/// JOIN-influence resolution.
struct CombineSides<'a> {
    map: &'a HashMap<QualifiedField, (JoinSide, u32)>,
    bare: HashMap<String, (JoinSide, u32)>,
    probe: Option<(PlanNodeId, &'a SharedStorage<Schema>)>,
    build: Option<(PlanNodeId, &'a SharedStorage<Schema>)>,
}

/// Resolve a Combine's probe / build sides. The build side is the incoming
/// neighbor that is not the probe; for a self-join (`input: {a: src, b: src}`)
/// both sides are the same physical predecessor, so it falls back to the probe
/// node — the side distinction is logical (`resolved_column_map`'s `JoinSide`),
/// not a distinct node.
fn combine_sides<'a>(
    dag: &'a ExecutionPlanDag,
    idx: NodeIndex,
    resolved_column_map: &'a HashMap<QualifiedField, (JoinSide, u32)>,
    driving_upstream: Option<NodeIndex>,
) -> CombineSides<'a> {
    let probe_idx = driving_upstream;
    let build_idx = dag
        .graph
        .neighbors_directed(idx, Direction::Incoming)
        .find(|n| Some(*n) != probe_idx)
        .or(probe_idx);
    CombineSides {
        map: resolved_column_map,
        bare: bare_side_index(resolved_column_map),
        probe: probe_idx.map(|n| (dag.graph[n].id(), dag.graph[n].output_schema_in(dag))),
        build: build_idx.map(|n| (dag.graph[n].id(), dag.graph[n].output_schema_in(dag))),
    }
}

// ---------------------------------------------------------------------------
// INDIRECT influence
// ---------------------------------------------------------------------------

/// The whole-dataset INDIRECT influences of `node`: every upstream node's
/// accumulated influence (flowed through unchanged) plus the columns this node
/// filters / joins / groups / sorts / conditionally reshapes on, each resolved
/// to its Source terminals via the upstream DIRECT `lineage`.
///
/// A predicate may also read the envelope (`$doc.<section>.<field>`); such a read
/// names a section/field, not a record column, so it resolves not through the
/// upstream lineage map but directly to each feeding `node_doc_srcs` dataset
/// whose envelope declares the section (`declared_sections`), mirroring the
/// DIRECT `$doc` attribution.
fn node_indirect_influence(
    node: &PlanNode,
    dag: &ExecutionPlanDag,
    idx: NodeIndex,
    lineage: &HashMap<PlanNodeId, ColumnTerminals>,
    influence: &HashMap<PlanNodeId, InfluenceMap>,
    node_doc_srcs: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
) -> InfluenceMap {
    let mut inf = InfluenceMap::new();

    // Inherited: a filter / join / group anywhere upstream taints every
    // downstream dataset, so each upstream's influence flows through unchanged.
    for up in upstream_ids(dag, idx) {
        if let Some(up_inf) = influence.get(&up) {
            for (terminal, subs) in up_inf {
                inf.entry(terminal.clone())
                    .or_default()
                    .extend(subs.iter().copied());
            }
        }
    }

    // Local: this node's own influence predicate columns.
    match node {
        PlanNode::Route {
            branch_programs, ..
        } => {
            if let Some(PredicateSupport::RouteBranches(branches)) = predicate_support(node) {
                let up = single_upstream(dag, idx);
                for cols in &branches {
                    for col in cols {
                        add_upstream_influence(
                            &mut inf,
                            upstream_col(lineage, up, base_col(col)),
                            IndirectSub::Filter,
                        );
                    }
                }
            }
            // A branch condition may filter on the envelope; the branch programs
            // retain `$doc` (`predicate_support` strips it), so collect it here.
            let mut doc_paths = Vec::new();
            for prog in branch_programs.iter() {
                collect_doc_paths_in_stmts(&prog.program.statements, &mut doc_paths);
            }
            add_doc_influence(
                &mut inf,
                &doc_paths,
                node_doc_srcs,
                declared_sections,
                IndirectSub::Filter,
            );
        }
        PlanNode::Cull {
            config,
            order_by,
            typed,
            ..
        } => {
            let up = single_upstream(dag, idx);
            if let Some(PredicateSupport::CullDrop(cols)) = predicate_support(node) {
                for col in &cols {
                    add_upstream_influence(
                        &mut inf,
                        upstream_col(lineage, up, base_col(col)),
                        IndirectSub::Filter,
                    );
                }
            }
            add_group_influence(&mut inf, lineage, up, &config.partition_by, order_by);
            // A `drop_group_when` predicate may read the envelope; the decision
            // program retains `$doc` (`predicate_support` strips it).
            let mut doc_paths = Vec::new();
            collect_doc_paths_in_stmts(&typed.program.statements, &mut doc_paths);
            add_doc_influence(
                &mut inf,
                &doc_paths,
                node_doc_srcs,
                declared_sections,
                IndirectSub::Filter,
            );
        }
        PlanNode::Aggregation { compiled, .. } => {
            let up = single_upstream(dag, idx);
            if let Some(filter) = &compiled.pre_agg_filter {
                for col in clinker_plan::plan::predicate_support::inline_filter_support(node) {
                    add_upstream_influence(
                        &mut inf,
                        upstream_col(lineage, up, &col),
                        IndirectSub::Filter,
                    );
                }
                // The column query deliberately excludes envelope reads.
                let mut paths = Vec::new();
                collect_doc_paths_in_expr(filter, &mut paths);
                add_doc_influence(
                    &mut inf,
                    &paths,
                    node_doc_srcs,
                    declared_sections,
                    IndirectSub::Filter,
                );
            }
            for col in &compiled.group_by_fields {
                add_upstream_influence(
                    &mut inf,
                    upstream_col(lineage, up, col),
                    IndirectSub::GroupBy,
                );
            }
        }
        PlanNode::Sort { sort_fields, .. } => {
            let up = single_upstream(dag, idx);
            for sf in sort_fields {
                add_upstream_influence(
                    &mut inf,
                    upstream_col(lineage, up, &sf.field),
                    IndirectSub::Sort,
                );
            }
        }
        PlanNode::Sink { resolved, .. } => {
            let up = single_upstream(dag, idx);
            if let Some(sort_fields) = resolved
                .as_deref()
                .and_then(|payload| payload.sink.sort_order.as_deref())
            {
                for sf in sort_fields {
                    let field = match sf {
                        clinker_plan::config::SortFieldSpec::Short(field) => field.as_str(),
                        clinker_plan::config::SortFieldSpec::Full(field) => field.field.as_str(),
                    };
                    add_upstream_influence(
                        &mut inf,
                        upstream_col(lineage, up, field),
                        IndirectSub::Sort,
                    );
                }
            }
        }
        PlanNode::Reshape {
            config,
            compiled_rules,
            order_by,
            ..
        } => {
            // A `when:` trigger cannot read `$doc`: the planner rejects any
            // envelope reference in a Reshape rule (E200, see `bind_reshape`), so
            // only record columns reach here.
            let up = single_upstream(dag, idx);
            for rule in compiled_rules.iter() {
                let mut reads = HashSet::new();
                program_support_into(&rule.when.program, &mut reads);
                for col in &reads {
                    add_upstream_influence(
                        &mut inf,
                        upstream_col(lineage, up, base_col(col)),
                        IndirectSub::Conditional,
                    );
                }
            }
            add_group_influence(&mut inf, lineage, up, &config.partition_by, order_by);
        }
        PlanNode::Combine {
            resolved_column_map,
            driving_upstream,
            decomposed_predicate: Some(dp),
            ..
        } => {
            let sides = combine_sides(dag, idx, resolved_column_map, *driving_upstream);
            let mut refs = Vec::new();
            let mut doc_paths = Vec::new();
            for eq in &dp.equalities {
                collect_field_refs(&eq.left_expr, &mut refs);
                collect_field_refs(&eq.right_expr, &mut refs);
                collect_doc_paths_in_expr(&eq.left_expr, &mut doc_paths);
                collect_doc_paths_in_expr(&eq.right_expr, &mut doc_paths);
            }
            for range in &dp.ranges {
                collect_field_refs(&range.left_expr, &mut refs);
                collect_field_refs(&range.right_expr, &mut refs);
                collect_doc_paths_in_expr(&range.left_expr, &mut doc_paths);
                collect_doc_paths_in_expr(&range.right_expr, &mut doc_paths);
            }
            // Non-equi / non-range conjuncts (`!=`, `or`, function predicates)
            // live in the residual program; their columns still influence the join.
            if let Some(residual) = &dp.residual {
                collect_stmt_field_refs(&residual.program.statements, &mut refs);
                collect_doc_paths_in_stmts(&residual.program.statements, &mut doc_paths);
            }
            for qf in &refs {
                let Some((side, cidx)) = resolve_side(qf, sides.map, &sides.bare) else {
                    continue;
                };
                let resolved = match side {
                    JoinSide::Probe => sides.probe.as_ref(),
                    JoinSide::Build => sides.build.as_ref(),
                };
                if let Some((up_id, schema)) = resolved
                    && let Some(col) = schema.column_name(cidx as usize)
                {
                    add_upstream_influence(
                        &mut inf,
                        lineage.get(up_id).and_then(|m| m.0.get(col)),
                        IndirectSub::Join,
                    );
                }
            }
            // A `$doc` read in the join predicate carries no source qualifier, so
            // it attributes to the combine's driving document context
            // (`node_doc_srcs`), mirroring the DIRECT combine-body `$doc` rule.
            add_doc_influence(
                &mut inf,
                &doc_paths,
                node_doc_srcs,
                declared_sections,
                IndirectSub::Join,
            );
        }
        PlanNode::Source { .. }
        | PlanNode::Transform { .. }
        | PlanNode::Merge { .. }
        | PlanNode::Envelope { .. }
        | PlanNode::Composition { .. }
        | PlanNode::CorrelationCommit { .. }
        | PlanNode::Combine {
            decomposed_predicate: None,
            ..
        } => {}
    }

    inf
}

/// Cull and Reshape observe the same groups. Partition keys determine
/// membership, while ordering keys only determine position within a group.
fn add_group_influence(
    inf: &mut InfluenceMap,
    lineage: &HashMap<PlanNodeId, ColumnTerminals>,
    up: Option<PlanNodeId>,
    partition_by: &[String],
    order_by: &[clinker_plan::config::OrderField],
) {
    for col in partition_by {
        add_upstream_influence(
            inf,
            upstream_col(lineage, up, base_col(col)),
            IndirectSub::GroupBy,
        );
    }
    for key in order_by {
        add_upstream_influence(
            inf,
            upstream_col(lineage, up, base_col(&key.field)),
            IndirectSub::Sort,
        );
    }
}

/// Add every Source terminal in `up_terms` to `inf` as an INDIRECT influence of
/// subtype `sub` (the DIRECT subtype of the upstream path is irrelevant — only
/// the source column identity matters for whole-dataset influence).
fn add_upstream_influence(inf: &mut InfluenceMap, up_terms: Option<&TermMap>, sub: IndirectSub) {
    if let Some(terms) = up_terms {
        for terminal in terms.keys() {
            inf.entry(terminal.clone()).or_default().insert(sub);
        }
    }
}

fn merge_influence(target: &mut InfluenceMap, source: InfluenceMap) {
    for (terminal, subtypes) in source {
        target.entry(terminal).or_default().extend(subtypes);
    }
}

/// Add each `$doc` envelope read in `doc_paths` to `inf` as an INDIRECT influence
/// of subtype `sub`. A `$doc` read names a section/field, not a record column, so
/// it resolves directly to each feeding `doc_srcs` dataset whose envelope
/// declares the read section (`declared_sections`) — never through the upstream
/// lineage map — with the rendered `$doc.<section>.<field>` path as its `field`.
/// The INDIRECT counterpart of [`merge_doc_read_terms`].
fn add_doc_influence(
    inf: &mut InfluenceMap,
    doc_paths: &[DocPath],
    doc_srcs: &BTreeSet<DatasetId>,
    declared_sections: &HashMap<DatasetId, BTreeSet<String>>,
    sub: IndirectSub,
) {
    for path in doc_paths {
        for terminal in doc_read_terminals(path, doc_srcs, declared_sections) {
            inf.entry(terminal).or_default().insert(sub);
        }
    }
}

// ---------------------------------------------------------------------------
// Output facet assembly
// ---------------------------------------------------------------------------

/// Accumulator for one sink dataset: its authorized identity facts, per-column
/// DIRECT terminals, and whole-dataset INDIRECT influences, merged across every
/// Sink node that resolves to the same dataset.
struct OutputAcc {
    dataset: DatasetId,
    identity_facets: DatasetIdentityFacets,
    fields: BTreeMap<String, TermMap>,
    influence: InfluenceMap,
}

impl OutputAcc {
    fn into_output(self) -> OutputColumnLineage {
        let fields = self
            .fields
            .iter()
            .filter(|(_, terms)| !terms.is_empty())
            .map(|(col, terms)| {
                (
                    col.clone(),
                    FieldLineage {
                        input_fields: input_fields(terms),
                    },
                )
            })
            .collect();
        OutputColumnLineage {
            dataset: self.dataset,
            identity_facets: self.identity_facets,
            facet: ColumnLineageDatasetFacet {
                producer: PRODUCER.to_string(),
                schema_url: COLUMN_LINEAGE_FACET_SCHEMA_URL.to_string(),
                fields,
                dataset: indirect_input_fields(&self.influence),
            },
        }
    }
}

/// Accumulate one Sink node's DIRECT columns, INDIRECT influences, and
/// authorized identity facts into the sink dataset's entry, unioning with any
/// prior Sink node naming it.
fn record_output(
    acc: &mut Vec<OutputAcc>,
    dataset: DatasetId,
    identity_facets: DatasetIdentityFacets,
    cols: &ColumnTerminals,
    influence: &InfluenceMap,
) {
    if let Some(existing) = acc.iter_mut().find(|o| o.dataset == dataset) {
        existing.identity_facets.merge(identity_facets);
        for (col, terms) in &cols.0 {
            if terms.is_empty() {
                continue;
            }
            let slot = existing.fields.entry(col.clone()).or_default();
            merge_terminals(slot, Some(terms), Subtype::Identity);
        }
        for (terminal, subs) in influence {
            existing
                .influence
                .entry(terminal.clone())
                .or_default()
                .extend(subs.iter().copied());
        }
        return;
    }
    let fields = cols
        .0
        .iter()
        .filter(|(_, terms)| !terms.is_empty())
        .map(|(col, terms)| (col.clone(), terms.clone()))
        .collect();
    acc.push(OutputAcc {
        dataset,
        identity_facets,
        fields,
        influence: influence.clone(),
    });
}

/// An [`InfluenceMap`] → the facet's whole-dataset INDIRECT `dataset[]`: one
/// `InputField` per Source terminal, carrying one INDIRECT transformation per
/// influence subtype.
fn indirect_input_fields(influence: &InfluenceMap) -> Vec<InputField> {
    influence
        .iter()
        .map(|(terminal, subs)| InputField {
            namespace: terminal.namespace.clone(),
            name: terminal.name.clone(),
            field: terminal.field.clone(),
            transformations: subs
                .iter()
                .map(|sub| Transformation {
                    transformation_type: TransformationType::Indirect,
                    subtype: Some(sub.to_openlineage()),
                    description: None,
                    masking: None,
                })
                .collect(),
        })
        .collect()
}

/// One terminal set → its OpenLineage `inputFields`, in `BTreeMap` (namespace,
/// name, field) order.
fn input_fields(terms: &TermMap) -> Vec<InputField> {
    terms
        .iter()
        .map(|(terminal, subtype)| InputField {
            namespace: terminal.namespace.clone(),
            name: terminal.name.clone(),
            field: terminal.field.clone(),
            transformations: vec![Transformation {
                transformation_type: TransformationType::Direct,
                subtype: Some(subtype.to_openlineage()),
                description: None,
                masking: None,
            }],
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    use clinker_plan::CompileContext;
    use clinker_plan::config::parse_config;

    /// Compile inline YAML to a `CompiledPlan` (the public test path).
    fn compile(yaml: &str) -> CompiledPlan {
        parse_config(yaml)
            .expect("parse_config")
            .compile(&CompileContext::default())
            .expect("compile should succeed")
    }

    /// Build for a `/w` workspace root, so a source `path: data/x.csv` resolves
    /// to the deterministic terminal name `/w/data/x.csv`.
    fn lineage_of(yaml: &str) -> PlanColumnLineage {
        column_lineage_local_diagnostic_paths(&compile(yaml), Path::new("/w"))
    }

    /// One DIRECT `file:`-namespaced input field.
    fn direct(name: &str, field: &str, subtype: TransformationSubtype) -> InputField {
        InputField {
            namespace: "file".to_string(),
            name: name.to_string(),
            field: field.to_string(),
            transformations: vec![Transformation {
                transformation_type: TransformationType::Direct,
                subtype: Some(subtype),
                description: None,
                masking: None,
            }],
        }
    }

    fn only_output(lineage: &PlanColumnLineage) -> &OutputColumnLineage {
        assert_eq!(
            lineage.outputs.len(),
            1,
            "expected exactly one output dataset"
        );
        &lineage.outputs[0]
    }

    /// The key the walk derives for a node reached through a chain of call
    /// sites, built the way the walk builds it: each scope is itself a key.
    fn key_of(path: &[&str]) -> String {
        let mut key = String::new();
        for name in path {
            key = qualified_node(&key, name).into_owned();
        }
        key
    }

    /// A separator that can occur inside a component is not a separator.
    /// Configuration reserves `.` in a transform, aggregate, and route name but
    /// not in a source, output, or composition one, so a top-level node named
    /// `enrich.ref` and a body source `ref` under composition `enrich` used to
    /// flatten to one key — one binding for two datasets, and the column edges
    /// of each attributed to the other with nothing to signal it.
    #[test]
    fn distinct_node_paths_get_distinct_identity_keys() {
        let paths: [&[&str]; 7] = [
            &["enrich.ref"],
            &["enrich", "ref"],
            &["a.b", "c"],
            &["a", "b.c"],
            &["a", "b", "c"],
            &["a.b.c"],
            &["a\\", "b"],
        ];
        let keys: Vec<String> = paths.iter().map(|path| key_of(path)).collect();
        let distinct: BTreeSet<&String> = keys.iter().collect();
        assert_eq!(
            distinct.len(),
            keys.len(),
            "every distinct node path keys a distinct binding: {keys:?}"
        );

        // The common spellings are unchanged: only a name carrying the
        // separator, or the escape, is written differently.
        assert_eq!(key_of(&["orders"]), "orders");
        assert_eq!(key_of(&["enrich", "ref"]), "enrich.ref");
        assert_eq!(key_of(&["enrich.ref"]), r"enrich\.ref");
    }

    fn assert_field(fields: &BTreeMap<String, FieldLineage>, col: &str, expected: &[InputField]) {
        let actual = fields
            .get(col)
            .unwrap_or_else(|| panic!("column {col:?} missing from lineage"));
        assert_eq!(actual.input_fields, expected, "lineage for column {col:?}");
    }

    /// One INDIRECT `file:`-namespaced input field carrying the given subtypes.
    fn indirect(name: &str, field: &str, subtypes: &[TransformationSubtype]) -> InputField {
        InputField {
            namespace: "file".to_string(),
            name: name.to_string(),
            field: field.to_string(),
            transformations: subtypes
                .iter()
                .map(|s| Transformation {
                    transformation_type: TransformationType::Indirect,
                    subtype: Some(*s),
                    description: None,
                    masking: None,
                })
                .collect(),
        }
    }

    /// The output dataset whose name contains `substr` (for multi-output plans).
    fn output_named<'a>(lineage: &'a PlanColumnLineage, substr: &str) -> &'a OutputColumnLineage {
        lineage
            .outputs
            .iter()
            .find(|o| o.dataset.name.contains(substr))
            .unwrap_or_else(|| panic!("no output dataset containing {substr:?}"))
    }

    // -- subtype composition --------------------------------------------------

    #[test]
    fn subtype_dominance_is_identity_lt_transformation_lt_aggregation() {
        assert!(Subtype::Identity < Subtype::Transformation);
        assert!(Subtype::Transformation < Subtype::Aggregation);
        assert_eq!(
            Subtype::Identity.max(Subtype::Aggregation),
            Subtype::Aggregation
        );
        assert_eq!(
            Subtype::Transformation.max(Subtype::Identity),
            Subtype::Transformation
        );
    }

    // -- Transform projection -------------------------------------------------

    #[test]
    fn transform_projection_maps_copy_rename_and_computed_columns() {
        let yaml = r#"
pipeline: { name: t }
nodes:
  - type: source
    name: emp
    config:
      name: emp
      type: csv
      path: data/emp.csv
      options: { has_header: true }
      schema:
        - { name: id, type: string }
        - { name: name, type: string }
        - { name: salary, type: string }
  - type: transform
    name: proj
    input: emp
    config:
      cxl: |
        emit id = id
        emit name = name
        emit salary = salary
        emit full = name
        emit tier = if salary.to_int() >= 90000 then "senior" else "junior"
  - type: sink
    name: out
    input: proj
    config: { name: out, type: csv, path: out/t.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/emp.csv";
        let fields = &only_output(&lineage).facet.fields;

        use TransformationSubtype::{Identity, Transformation};
        assert_field(fields, "id", &[direct(src, "id", Identity)]);
        assert_field(fields, "name", &[direct(src, "name", Identity)]);
        assert_field(fields, "salary", &[direct(src, "salary", Identity)]);
        // Rename carries the *source* column name, not the local output name.
        assert_field(fields, "full", &[direct(src, "name", Identity)]);
        // Computed column reads salary -> TRANSFORMATION.
        assert_field(fields, "tier", &[direct(src, "salary", Transformation)]);
        assert_eq!(fields.len(), 5, "no extra/omitted columns");

        // The lone source dataset is reported as an input.
        assert_eq!(
            lineage.inputs,
            vec![DatasetId {
                namespace: "file".to_string(),
                name: src.to_string(),
            }]
        );
    }

    #[test]
    fn transform_nested_constructor_dependencies_keep_value_and_selection_roles() {
        let yaml = r#"
pipeline: { name: nested_lineage }
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: csv
      path: data/rows.csv
      schema:
        - { name: dept, type: string }
        - { name: amount, type: int }
        - { name: score, type: int }
        - { name: region, type: string }
  - type: transform
    name: construct
    input: rows
    config:
      cxl: |
        emit payload = {
          dept: dept,
          values: [item + amount for item in [score] if region == "west"],
        }
  - type: sink
    name: out
    input: construct
    config: { name: out, type: json, path: out/nested.json, include_unmapped: false }
"#;
        let lineage = lineage_of(yaml);
        let source = "/w/data/rows.csv";
        let output = only_output(&lineage);
        let fields = &output.facet.fields;
        use TransformationSubtype::Transformation;
        assert_field(
            fields,
            "payload",
            &[
                direct(source, "amount", Transformation),
                direct(source, "dept", Transformation),
                direct(source, "score", Transformation),
            ],
        );
        use TransformationSubtype::Filter;
        assert_eq!(
            output.facet.dataset,
            vec![
                indirect(source, "region", &[Filter]),
                indirect(source, "score", &[Filter]),
            ],
        );
    }

    #[test]
    fn transform_constant_column_is_omitted() {
        let yaml = r#"
pipeline: { name: k }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: a, type: string }
  - type: transform
    name: t
    input: s
    config:
      cxl: |
        emit a = a
        emit k = "literal"
  - type: sink
    name: out
    input: t
    config: { name: out, type: csv, path: out/k.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert!(fields.contains_key("a"));
        assert!(!fields.contains_key("k"), "constant column must be omitted");
    }

    #[test]
    fn multi_hop_rename_resolves_to_original_source_column() {
        let yaml = r#"
pipeline: { name: chain }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: raw, type: string }
  - type: transform
    name: t1
    input: s
    config:
      cxl: |
        emit mid = raw
  - type: transform
    name: t2
    input: t1
    config:
      cxl: |
        emit final = mid
  - type: sink
    name: out
    input: t2
    config: { name: out, type: csv, path: out/chain.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "final",
            &[direct(
                "/w/data/s.csv",
                "raw",
                TransformationSubtype::Identity,
            )],
        );
    }

    // -- code-review regressions ----------------------------------------------

    #[test]
    fn transform_nested_ref_resolves_to_base_column() {
        // `emit city = addr.city` (struct/nested access) attributes to the base
        // source column `addr` instead of dropping the output column entirely.
        let yaml = r#"
pipeline: { name: tq }
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: json
      options: { format: ndjson }
      path: data/rows.ndjson
      schema:
        - { name: addr, type: any }
  - type: transform
    name: t
    input: rows
    config: { cxl: "emit city = addr.city" }
  - type: sink
    name: out
    input: t
    config:
      name: out
      type: json
      options: { format: ndjson }
      path: out/tq.ndjson
      include_unmapped: false
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "city",
            &[direct(
                "/w/data/rows.ndjson",
                "addr",
                TransformationSubtype::Identity,
            )],
        );
    }

    #[test]
    fn combine_residual_conjunct_columns_are_join_influence() {
        // A non-equi (`!=`) conjunct lands in the decomposed predicate's residual;
        // its columns still influence the join and must appear in `dataset[]`.
        let yaml = r#"
pipeline: { name: cr }
nodes:
  - type: source
    name: a
    config:
      name: a
      type: csv
      path: data/a.csv
      options: { has_header: true }
      schema:
        - { name: k, type: string }
        - { name: region, type: string }
  - type: source
    name: b
    config:
      name: b
      type: csv
      path: data/b.csv
      options: { has_header: true }
      schema:
        - { name: k, type: string }
        - { name: region, type: string }
  - type: combine
    name: j
    input: { a: a, b: b }
    config:
      where: "a.k == b.k and a.region != b.region"
      match: first
      on_miss: skip
      cxl: "emit out = a.k"
      propagate_ck: driver
  - type: sink
    name: out
    input: j
    config: { name: out, type: csv, path: out/cr.csv }
"#;
        let lineage = lineage_of(yaml);
        use TransformationSubtype::Join;
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect("/w/data/a.csv", "k", &[Join]),
                indirect("/w/data/a.csv", "region", &[Join]),
                indirect("/w/data/b.csv", "k", &[Join]),
                indirect("/w/data/b.csv", "region", &[Join]),
            ],
        );
    }

    #[test]
    fn let_in_emit_each_body_does_not_leak() {
        // A `let` inside an `emit each` body is block-scoped: it must not shadow
        // a same-named outer binding seen by a later statement. Here the body's
        // `let total = it` must not survive, so `emit out = total` resolves to the
        // outer `let total = base`, not the loop array.
        let yaml = r#"
pipeline: { name: ll }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: json
      options: { format: ndjson }
      path: data/s.ndjson
      schema:
        - { name: base, type: string }
        - { name: items, type: any }
  - type: transform
    name: t
    input: s
    config:
      cxl: |
        let total = base
        emit each it in items {
          let total = it
        }
        emit out = total
  - type: sink
    name: out
    input: t
    config:
      name: out
      type: json
      options: { format: ndjson }
      path: out/ll.ndjson
      include_unmapped: false
      exclude: [items]
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "out",
            &[direct(
                "/w/data/s.ndjson",
                "base",
                TransformationSubtype::Identity,
            )],
        );
    }

    // -- INDIRECT influence --------------------------------------------

    #[test]
    fn route_predicate_columns_are_filter_influence_not_per_column() {
        // A Route condition column influences every output port as FILTER, landing
        // in the top-level `dataset[]` — not duplicated into per-column lineage.
        let yaml = r#"
pipeline: { name: r }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: id, type: string }
        - { name: amount, type: int }
  - type: route
    name: split
    input: s
    config:
      mode: exclusive
      conditions: { high: "amount > 100" }
      default: low
  - type: sink
    name: hi
    input: split.high
    config: { name: hi, type: csv, path: out/hi.csv }
  - type: sink
    name: lo
    input: split.low
    config: { name: lo, type: csv, path: out/lo.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/s.csv";
        let hi = output_named(&lineage, "hi.csv");
        use TransformationSubtype::{Filter, Identity};
        assert_eq!(
            hi.facet.dataset,
            vec![indirect(src, "amount", &[Filter])],
            "route condition column is FILTER influence"
        );
        // The influence is NOT duplicated into the per-column DIRECT lineage:
        // `amount` still passes through as a plain DIRECT identity column.
        assert_field(
            &hi.facet.fields,
            "amount",
            &[direct(src, "amount", Identity)],
        );
        for fl in hi.facet.fields.values() {
            assert!(
                fl.input_fields
                    .iter()
                    .flat_map(|f| &f.transformations)
                    .all(|t| t.transformation_type == TransformationType::Direct),
                "per-column lineage must stay DIRECT-only"
            );
        }
    }

    #[test]
    fn cull_drop_predicate_columns_are_filter_influence() {
        let yaml = r#"
pipeline: { name: c }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: employee_id, type: string }
        - { name: amount, type: int }
  - type: cull
    name: trim
    input: s
    config:
      partition_by: [employee_id]
      removed_to: removed
      rules:
        - name: drop_big
          drop_group_when: "sum(amount) > 100"
  - type: sink
    name: out
    input: trim
    config: { name: out, type: csv, path: out/c.csv }
  - type: sink
    name: audit
    input: trim.removed
    config: { name: audit, type: csv, path: out/audit.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/s.csv";
        let out = output_named(&lineage, "c.csv");
        use TransformationSubtype::{Filter, GroupBy};
        // The drop predicate column is FILTER; the partition key is GROUP_BY
        // (it determines the per-group drop decision). Sorted by field name.
        assert_eq!(
            out.facet.dataset,
            vec![
                indirect(src, "amount", &[Filter]),
                indirect(src, "employee_id", &[GroupBy]),
            ],
        );
    }

    #[test]
    fn aggregation_group_by_columns_are_group_by_influence() {
        let yaml = r#"
pipeline: { name: a }
nodes:
  - type: source
    name: sales
    config:
      name: sales
      type: csv
      path: data/sales.csv
      options: { has_header: true }
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  - type: aggregate
    name: agg
    input: sales
    config:
      group_by: [region]
      cxl: |
        emit region = region
        emit total = sum(amount)
  - type: sink
    name: out
    input: agg
    config: { name: out, type: csv, path: out/a.csv }
"#;
        let lineage = lineage_of(yaml);
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![indirect(
                "/w/data/sales.csv",
                "region",
                &[TransformationSubtype::GroupBy]
            )],
        );
    }

    #[test]
    fn combine_join_keys_are_join_influence() {
        let yaml = r#"
pipeline: { name: c }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: data/orders.csv
      options: { has_header: true }
      schema:
        - { name: order_id, type: string }
        - { name: amount, type: float }
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: data/events.csv
      options: { has_header: true }
      schema:
        - { name: order_id, type: string }
        - { name: actor, type: string }
  - type: combine
    name: joined
    input:
      orders: orders
      events: events
    config:
      where: "orders.order_id == events.order_id"
      match: first
      on_miss: skip
      cxl: |
        emit order_id = orders.order_id
        emit actor = events.actor
      propagate_ck: driver
  - type: sink
    name: out
    input: joined
    config: { name: out, type: csv, path: out/c.csv }
"#;
        let lineage = lineage_of(yaml);
        use TransformationSubtype::Join;
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect("/w/data/events.csv", "order_id", &[Join]),
                indirect("/w/data/orders.csv", "order_id", &[Join]),
            ],
        );
    }

    #[test]
    fn reshape_when_guard_columns_are_conditional_influence() {
        let yaml = r#"
pipeline: { name: r }
nodes:
  - type: source
    name: plans
    config:
      name: plans
      type: csv
      path: data/plans.csv
      options: { has_header: true }
      schema:
        - { name: employee_id, type: string }
        - { name: plan_start, type: int }
        - { name: plan_end, type: int }
  - type: reshape
    name: backfill
    input: plans
    config:
      partition_by: [employee_id]
      order_by:
        - { field: plan_start, order: asc }
      rules:
        - name: split
          when: "plan_start - plan_end > 365"
          mutate:
            set:
              plan_end: "plan_start"
  - type: sink
    name: out
    input: backfill
    config: { name: out, type: csv, path: out/r.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/plans.csv";
        use TransformationSubtype::{Conditional, GroupBy, Sort};
        // `plan_start` is both the rule's guard and the group's ordering key.
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect(src, "employee_id", &[GroupBy]),
                indirect(src, "plan_end", &[Conditional]),
                indirect(src, "plan_start", &[Sort, Conditional]),
            ],
        );
    }

    #[test]
    fn cull_order_by_is_sort_influence() {
        let yaml = r#"
pipeline: { name: c }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: employee_id, type: string }
        - { name: amount, type: int }
        - { name: hired, type: date }
  - type: cull
    name: trim
    input: s
    config:
      partition_by: [employee_id]
      order_by: [hired]
      removed_to: removed
      rules:
        - name: drop_big
          drop_group_when: "sum(amount) > 100"
  - type: sink
    name: out
    input: trim
    config: { name: out, type: csv, path: out/c.csv }
  - type: sink
    name: audit
    input: trim.removed
    config: { name: audit, type: csv, path: out/audit.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/s.csv";
        let out = output_named(&lineage, "c.csv");
        use TransformationSubtype::{Filter, GroupBy, Sort};
        // `hired` only orders the rows inside a group, so it is SORT: it
        // decides which row comes first, never which rows survive.
        assert_eq!(
            out.facet.dataset,
            vec![
                indirect(src, "amount", &[Filter]),
                indirect(src, "employee_id", &[GroupBy]),
                indirect(src, "hired", &[Sort]),
            ],
        );
    }

    #[test]
    fn reshape_resolves_partition_and_order_through_renamed_keys() {
        let yaml = r#"
pipeline: { name: r }
nodes:
  - type: source
    name: plans
    config:
      name: plans
      type: csv
      path: data/plans.csv
      options: { has_header: true }
      schema:
        - { name: employee_id, type: string }
        - { name: plan_start, type: int }
        - { name: plan_end, type: int }
  - type: transform
    name: prepared
    input: plans
    config:
      cxl: |
        emit account = employee_id
        emit plan_start = plan_start
        emit plan_end = plan_end
  - type: reshape
    name: backfill
    input: prepared
    config:
      partition_by: [account, plan_start]
      order_by:
        - { field: plan_end, order: desc, null_order: first }
      rules:
        - name: split
          when: "plan_start > 365"
          mutate:
            set:
              plan_end: "plan_start"
  - type: sink
    name: out
    input: backfill
    config: { name: out, type: csv, path: out/r.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/plans.csv";
        use TransformationSubtype::{Conditional, GroupBy, Sort};
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect(src, "employee_id", &[GroupBy]),
                indirect(src, "plan_end", &[Sort]),
                indirect(src, "plan_start", &[GroupBy, Conditional]),
            ],
        );
    }

    #[test]
    fn correlation_sort_key_is_sort_influence() {
        // `PlanNode::Sort` is engine-synthesized only: a source `correlation_key`
        // makes the enforcer inject a `__correlation_sort_<src>` Sort whose sort
        // keys are the (real) correlation columns.
        let yaml = r#"
pipeline: { name: cs }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: data/orders.csv
      options: { has_header: true }
      correlation_key: [region]
      schema:
        - { name: region, type: string }
        - { name: order_id, type: string }
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: data/events.csv
      options: { has_header: true }
      correlation_key: [region]
      schema:
        - { name: region, type: string }
        - { name: order_id, type: string }
  - type: combine
    name: joined
    input: { orders: orders, events: events }
    config:
      where: "orders.order_id == events.order_id"
      match: first
      on_miss: skip
      cxl: |
        emit oid = orders.order_id
      propagate_ck: driver
  - type: sink
    name: out
    input: joined
    config: { name: out, type: csv, path: out/cs.csv }
"#;
        let lineage = lineage_of(yaml);
        use TransformationSubtype::{Join, Sort};
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect("/w/data/events.csv", "order_id", &[Join]),
                indirect("/w/data/events.csv", "region", &[Sort]),
                indirect("/w/data/orders.csv", "order_id", &[Join]),
                indirect("/w/data/orders.csv", "region", &[Sort]),
            ],
        );
    }

    #[test]
    fn indirect_influence_accumulates_downstream() {
        // A filter (Cull) upstream of a group-by (Aggregation) — both influences
        // reach the final output's `dataset[]`.
        let yaml = r#"
pipeline: { name: acc }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  - type: cull
    name: trim
    input: s
    config:
      partition_by: [region]
      removed_to: removed
      rules:
        - name: drop_big
          drop_group_when: "sum(amount) > 1000"
  - type: aggregate
    name: agg
    input: trim
    config:
      group_by: [region]
      cxl: |
        emit region = region
        emit total = sum(amount)
  - type: sink
    name: out
    input: agg
    config: { name: out, type: csv, path: out/acc.csv }
  - type: sink
    name: audit
    input: trim.removed
    config: { name: audit, type: csv, path: out/audit.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/s.csv";
        use TransformationSubtype::{Filter, GroupBy};
        // amount (cull filter) and region (group-by) both accumulate at the sink.
        assert_eq!(
            output_named(&lineage, "acc.csv").facet.dataset,
            vec![
                indirect(src, "amount", &[Filter]),
                indirect(src, "region", &[GroupBy]),
            ],
        );
    }

    // -- let / emit each / duplicate emit -------------------------------------

    #[test]
    fn let_bound_intermediate_resolves_to_its_source_reads() {
        // `let x = a + b; emit y = x` — `y` derives from `a` and `b` even though
        // the emit RHS names only the let binding.
        let yaml = r#"
pipeline: { name: letbind }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: a, type: int }
        - { name: b, type: int }
  - type: transform
    name: t
    input: s
    config:
      cxl: |
        let x = a + b
        emit y = x
  - type: sink
    name: out
    input: t
    config: { name: out, type: csv, path: out/letbind.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        let src = "/w/data/s.csv";
        use TransformationSubtype::Transformation;
        assert_field(
            fields,
            "y",
            &[
                direct(src, "a", Transformation),
                direct(src, "b", Transformation),
            ],
        );
    }

    #[test]
    fn emit_each_resolves_body_to_the_source_array_column() {
        // `emit each it in items { emit sku = it["sku"] }` — `sku` derives from the
        // `items` source array column, not from nothing.
        let yaml = r#"
pipeline: { name: explode }
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: json
      options: { format: ndjson }
      path: data/rows.ndjson
      schema:
        - { name: items, type: any }
  - type: transform
    name: explode
    input: rows
    config:
      cxl: |
        emit each it in items {
          emit sku = it["sku"]
        }
  - type: sink
    name: out
    input: explode
    config:
      name: out
      type: json
      options: { format: ndjson }
      path: out/explode.ndjson
      include_unmapped: false
      exclude: [items]
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "sku",
            &[direct(
                "/w/data/rows.ndjson",
                "items",
                TransformationSubtype::Transformation,
            )],
        );
    }

    #[test]
    fn duplicate_emit_is_last_wins() {
        // Two top-level emits to one column: only the last reaches the sink, so the
        // lineage lists only the last source (matching the runtime).
        let yaml = r#"
pipeline: { name: dup }
nodes:
  - type: source
    name: s
    config:
      name: s
      type: csv
      path: data/s.csv
      options: { has_header: true }
      schema:
        - { name: list_price, type: float }
        - { name: sale_price, type: float }
  - type: transform
    name: t
    input: s
    config:
      cxl: |
        emit price = list_price
        emit price = sale_price
  - type: sink
    name: out
    input: t
    config: { name: out, type: csv, path: out/dup.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "price",
            &[direct(
                "/w/data/s.csv",
                "sale_price",
                TransformationSubtype::Identity,
            )],
        );
    }

    // -- Aggregation ----------------------------------------------------------

    #[test]
    fn aggregation_marks_group_key_identity_and_sum_aggregation() {
        let yaml = r#"
pipeline: { name: a }
nodes:
  - type: source
    name: sales
    config:
      name: sales
      type: csv
      path: data/sales.csv
      options: { has_header: true }
      schema:
        - { name: region, type: string }
        - { name: amount, type: string }
  - type: aggregate
    name: agg
    input: sales
    config:
      group_by: [region]
      cxl: |
        emit region = region
        emit total = sum(amount.to_int())
        emit n = count(*)
  - type: sink
    name: out
    input: agg
    config: { name: out, type: csv, path: out/a.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        let src = "/w/data/sales.csv";
        assert_field(
            fields,
            "region",
            &[direct(src, "region", TransformationSubtype::Identity)],
        );
        assert_field(
            fields,
            "total",
            &[direct(src, "amount", TransformationSubtype::Aggregation)],
        );
        assert!(
            !fields.contains_key("n"),
            "count(*) has no DIRECT source column"
        );
    }

    #[test]
    fn agg_residual_qualified_ref_contributes_a_leaf() {
        // A qualified field ref in an aggregate residual (low-likelihood — an
        // aggregate is single-input) is no longer silently dropped: its base
        // column contributes a leaf instead of falling through the catch-all.
        use cxl::ast::NodeId;
        use cxl::lexer::Span;
        let expr = Expr::QualifiedFieldRef {
            node_id: NodeId(0),
            parts: vec!["amount".into(), "cents".into()].into(),
            span: Span::default(),
        };
        let mut leaves = Vec::new();
        collect_agg_leaves(&expr, ExprRole::Direct, &mut leaves);
        assert!(
            matches!(
                leaves.as_slice(),
                [AggRead {
                    leaf: AggLeaf::Field("amount"),
                    role: ExprRole::Direct,
                }]
            ),
            "qualified ref base column must contribute a leaf"
        );
    }

    // -- Reshape --------------------------------------------------------------

    #[test]
    fn reshape_mutate_unions_passthrough_and_mutation_source() {
        let yaml = r#"
pipeline: { name: r }
nodes:
  - type: source
    name: plans
    config:
      name: plans
      type: csv
      path: data/plans.csv
      options: { has_header: true }
      schema:
        - { name: employee_id, type: string }
        - { name: plan_start, type: int }
        - { name: plan_end, type: int }
        - { name: status, type: string }
  - type: reshape
    name: backfill
    input: plans
    config:
      partition_by: [employee_id]
      order_by:
        - { field: plan_start, order: asc }
      rules:
        - name: split
          when: "plan_start - plan_end > 365"
          mutate:
            set:
              plan_end: "plan_start"
  - type: sink
    name: out
    input: backfill
    config: { name: out, type: csv, path: out/r.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        let src = "/w/data/plans.csv";
        use TransformationSubtype::Identity;
        assert_field(
            fields,
            "employee_id",
            &[direct(src, "employee_id", Identity)],
        );
        assert_field(fields, "plan_start", &[direct(src, "plan_start", Identity)]);
        assert_field(fields, "status", &[direct(src, "status", Identity)]);
        // The mutated column unions its passthrough origin with the mutation
        // source (`plan_end := plan_start`), both IDENTITY copies. InputFields are
        // sorted by (namespace, name, field): plan_end before plan_start.
        assert_field(
            fields,
            "plan_end",
            &[
                direct(src, "plan_end", Identity),
                direct(src, "plan_start", Identity),
            ],
        );
        // No engine-stamped `$meta.*` audit column leaks into the lineage map.
        assert!(fields.keys().all(|k| !k.starts_with('$')));
    }

    // -- Combine --------------------------------------------------------------

    #[test]
    fn combine_resolves_each_column_to_its_own_source_across_the_join() {
        let yaml = r#"
pipeline: { name: c }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: data/orders.csv
      options: { has_header: true }
      schema:
        - { name: order_id, type: string }
        - { name: amount, type: float }
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: data/events.csv
      options: { has_header: true }
      schema:
        - { name: order_id, type: string }
        - { name: actor, type: string }
  - type: combine
    name: joined
    input:
      orders: orders
      events: events
    config:
      where: "orders.order_id == events.order_id"
      match: first
      on_miss: skip
      cxl: |
        emit order_id = orders.order_id
        emit amount = orders.amount
        emit actor = events.actor
      propagate_ck: driver
  - type: sink
    name: out
    input: joined
    config: { name: out, type: csv, path: out/c.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Identity;
        assert_field(
            fields,
            "order_id",
            &[direct("/w/data/orders.csv", "order_id", Identity)],
        );
        assert_field(
            fields,
            "amount",
            &[direct("/w/data/orders.csv", "amount", Identity)],
        );
        assert_field(
            fields,
            "actor",
            &[direct("/w/data/events.csv", "actor", Identity)],
        );

        // Both sources are reported as inputs, deduplicated.
        let mut input_names: Vec<&str> = lineage.inputs.iter().map(|d| d.name.as_str()).collect();
        input_names.sort_unstable();
        assert_eq!(
            input_names,
            vec!["/w/data/events.csv", "/w/data/orders.csv"]
        );
    }

    // -- N-ary / self-join combine --------------------------------------------

    #[test]
    fn nary_combine_resolves_each_column_through_decomposed_steps() {
        // A 3-input combine decomposes into two binary steps; columns sourced from
        // the all-but-last inputs (`order_id`, `product_name`) flow through the
        // body-less intermediate step. They must resolve by IDENTITY to their true
        // source, not get smeared as TRANSFORMATION against the last build input.
        let yaml = r#"
pipeline: { name: nary }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: data/orders.csv
      options: { has_header: true }
      schema:
        - { name: order_id, type: string }
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: data/products.csv
      options: { has_header: true }
      schema:
        - { name: product_id, type: string }
        - { name: product_name, type: string }
        - { name: category_id, type: string }
  - type: source
    name: categories
    config:
      name: categories
      type: csv
      path: data/categories.csv
      options: { has_header: true }
      schema:
        - { name: category_id, type: string }
        - { name: category_name, type: string }
  - type: combine
    name: enriched
    input:
      orders: orders
      products: products
      categories: categories
    config:
      where: "orders.product_id == products.product_id and products.category_id == categories.category_id"
      match: first
      on_miss: skip
      cxl: |
        emit order_id = orders.order_id
        emit product_name = products.product_name
        emit category_name = categories.category_name
      propagate_ck: driver
  - type: sink
    name: out
    input: enriched
    config: { name: out, type: csv, path: out/nary.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Identity;
        assert_field(
            fields,
            "order_id",
            &[direct("/w/data/orders.csv", "order_id", Identity)],
        );
        assert_field(
            fields,
            "product_name",
            &[direct("/w/data/products.csv", "product_name", Identity)],
        );
        assert_field(
            fields,
            "category_name",
            &[direct("/w/data/categories.csv", "category_name", Identity)],
        );

        // JOIN influence accumulates across both decomposed steps, each join key
        // resolved to its true source (not the intermediate encoded column).
        use TransformationSubtype::Join;
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect("/w/data/categories.csv", "category_id", &[Join]),
                indirect("/w/data/orders.csv", "product_id", &[Join]),
                indirect("/w/data/products.csv", "category_id", &[Join]),
                indirect("/w/data/products.csv", "product_id", &[Join]),
            ],
        );
    }

    #[test]
    fn four_input_combine_resolves_every_column_through_all_steps() {
        // A 4-input join decomposes into three binary steps; columns from the
        // earliest-joined inputs flow through two intermediate steps and must
        // still resolve to their true source by IDENTITY.
        let yaml = r#"
pipeline: { name: four }
nodes:
  - type: source
    name: a
    config: { name: a, type: csv, path: data/a.csv, options: { has_header: true }, schema: [ { name: id, type: string }, { name: a_val, type: string } ] }
  - type: source
    name: b
    config: { name: b, type: csv, path: data/b.csv, options: { has_header: true }, schema: [ { name: id, type: string }, { name: b_val, type: string } ] }
  - type: source
    name: c
    config: { name: c, type: csv, path: data/c.csv, options: { has_header: true }, schema: [ { name: id, type: string }, { name: c_val, type: string } ] }
  - type: source
    name: d
    config: { name: d, type: csv, path: data/d.csv, options: { has_header: true }, schema: [ { name: id, type: string }, { name: d_val, type: string } ] }
  - type: combine
    name: j
    input: { a: a, b: b, c: c, d: d }
    config:
      where: "a.id == b.id and b.id == c.id and c.id == d.id"
      match: first
      on_miss: skip
      cxl: |
        emit a_val = a.a_val
        emit b_val = b.b_val
        emit c_val = c.c_val
        emit d_val = d.d_val
      propagate_ck: driver
  - type: sink
    name: out
    input: j
    config: { name: out, type: csv, path: out/four.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Identity;
        assert_field(
            fields,
            "a_val",
            &[direct("/w/data/a.csv", "a_val", Identity)],
        );
        assert_field(
            fields,
            "b_val",
            &[direct("/w/data/b.csv", "b_val", Identity)],
        );
        assert_field(
            fields,
            "c_val",
            &[direct("/w/data/c.csv", "c_val", Identity)],
        );
        assert_field(
            fields,
            "d_val",
            &[direct("/w/data/d.csv", "d_val", Identity)],
        );
    }

    #[test]
    fn self_join_resolves_both_sides_to_the_same_source() {
        // `input: {e: emp, m: emp}` — both sides are the same physical predecessor.
        // The build side must still resolve (it previously dropped to no lineage
        // because the build neighbor lookup excluded the only incoming node).
        let yaml = r#"
pipeline: { name: selfjoin }
nodes:
  - type: source
    name: emp
    config:
      name: emp
      type: csv
      path: data/emp.csv
      options: { has_header: true }
      schema:
        - { name: id, type: string }
        - { name: name, type: string }
        - { name: manager_id, type: string }
  - type: combine
    name: pairs
    input:
      e: emp
      m: emp
    config:
      where: "e.manager_id == m.id"
      match: first
      on_miss: skip
      cxl: |
        emit emp_name = e.name
        emit mgr_name = m.name
      propagate_ck: driver
  - type: sink
    name: out
    input: pairs
    config: { name: out, type: csv, path: out/selfjoin.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Identity;
        assert_field(
            fields,
            "emp_name",
            &[direct("/w/data/emp.csv", "name", Identity)],
        );
        // The build side resolves to the same source dataset/column.
        assert_field(
            fields,
            "mgr_name",
            &[direct("/w/data/emp.csv", "name", Identity)],
        );
    }

    // -- Envelope ($doc) lineage ----------------------------------------------

    /// One XML source declaring `BatchInfo` (`batch_id`, `nval`) and `Summary`
    /// (`total`), feeding a `transform` whose `cxl` body is spliced in. The glob
    /// `data/*.xml` resolves to the directory dataset `/w/data`.
    fn envelope_pipeline(body_cxl: &str) -> String {
        let indented: String = body_cxl.lines().map(|l| format!("        {l}\n")).collect();
        format!(
            r#"
pipeline: {{ name: env }}
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: data/*.xml
      options: {{ record_path: doc/records/record }}
      envelope:
        sections:
          BatchInfo:
            extract: {{ xml_path: "/doc/BatchInfo" }}
            fields:
              batch_id: string
              nval: int
          Summary:
            extract: {{ xml_path: "/doc/Summary" }}
            fields:
              total: int
      schema:
        - {{ name: amount, type: int }}
  - type: transform
    name: tag
    input: payments
    config:
      cxl: |
{indented}  - type: sink
    name: out
    input: tag
    config: {{ name: out, type: csv, path: out/env.csv }}
"#
        )
    }

    #[test]
    fn bare_doc_access_is_direct_identity_on_the_source() {
        // A `$doc`-only column previously resolved to an empty term set and was
        // omitted; it now carries a DIRECT IDENTITY terminal naming the source
        // dataset and the rendered `$doc.<section>.<field>` path.
        let lineage = lineage_of(&envelope_pipeline(
            "emit amount = amount\nemit batch = $doc.BatchInfo.batch_id",
        ));
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Identity;
        assert_field(fields, "amount", &[direct(src, "amount", Identity)]);
        assert_field(
            fields,
            "batch",
            &[direct(src, "$doc.BatchInfo.batch_id", Identity)],
        );
        assert_eq!(fields.len(), 2, "no extra/omitted columns");
    }

    #[test]
    fn doc_access_inside_an_expression_is_transformation() {
        // A doc access that is one leaf of a larger expression is TRANSFORMATION,
        // alongside the record column the expression also reads. InputFields sort
        // by field name: `$` precedes `a`.
        let lineage = lineage_of(&envelope_pipeline(
            "emit amount = amount\nemit x = $doc.BatchInfo.nval + amount",
        ));
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Transformation;
        assert_field(
            fields,
            "x",
            &[
                direct(src, "$doc.BatchInfo.nval", Transformation),
                direct(src, "amount", Transformation),
            ],
        );
    }

    #[test]
    fn indexed_doc_access_renders_its_literal_index() {
        // A literal index segment is rendered into the `field` path verbatim, and
        // an indexed-but-whole-value doc read is still IDENTITY.
        let lineage = lineage_of(&envelope_pipeline(
            "emit amount = amount\nemit first = $doc.Summary.total[0]",
        ));
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "first",
            &[direct(
                src,
                "$doc.Summary.total[0]",
                TransformationSubtype::Identity,
            )],
        );
    }

    #[test]
    fn doc_access_through_a_let_binding_resolves_to_the_source() {
        // `let b = $doc...; emit batch = b` — the binding's terminals expand at
        // the use site, so the doc read survives the indirection as IDENTITY.
        let lineage = lineage_of(&envelope_pipeline(
            "emit amount = amount\nlet b = $doc.BatchInfo.batch_id\nemit batch = b",
        ));
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "batch",
            &[direct(
                src,
                "$doc.BatchInfo.batch_id",
                TransformationSubtype::Identity,
            )],
        );
    }

    #[test]
    fn combine_attributes_a_doc_read_to_the_driving_source_only() {
        // Both inputs declare `BatchInfo`, but a joined record carries only the
        // driving input's document context (the first-declared input absent row
        // stats). The body `$doc` read must attribute to the driver `drv` alone,
        // never the build side `bld`.
        let yaml = r#"
pipeline: { name: cdoc }
nodes:
  - type: source
    name: drv
    config:
      name: drv
      type: xml
      glob: data/drv/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          BatchInfo:
            extract: { xml_path: "/doc/BatchInfo" }
            fields:
              batch_id: string
      schema:
        - { name: k, type: string }
  - type: source
    name: bld
    config:
      name: bld
      type: xml
      glob: data/bld/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          BatchInfo:
            extract: { xml_path: "/doc/BatchInfo" }
            fields:
              batch_id: string
      schema:
        - { name: k, type: string }
  - type: combine
    name: j
    input: { drv: drv, bld: bld }
    config:
      where: "drv.k == bld.k"
      match: first
      on_miss: skip
      cxl: |
        emit k = drv.k
        emit batch = $doc.BatchInfo.batch_id
      propagate_ck: driver
  - type: sink
    name: out
    input: j
    config: { name: out, type: csv, path: out/cdoc.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        assert_field(
            fields,
            "batch",
            &[direct(
                "/w/data/drv",
                "$doc.BatchInfo.batch_id",
                TransformationSubtype::Identity,
            )],
        );
    }

    #[test]
    fn doc_section_and_index_names_render_verbatim() {
        // The renderer reproduces the CXL surface spelling for arbitrary (e.g.
        // EDI/HL7 engine-fixed) section names and both index kinds.
        assert_eq!(
            render_doc_path(&DocPath {
                section: "transaction_set".into(),
                field: "control_number".into(),
                indices: vec![],
            }),
            "$doc.transaction_set.control_number"
        );
        assert_eq!(
            render_doc_path(&DocPath {
                section: "summary".into(),
                field: "rows".into(),
                indices: vec![DocIndex::Int(2), DocIndex::Key("k".into())],
            }),
            "$doc.summary.rows[2][\"k\"]"
        );
        assert_eq!(
            render_doc_path(&DocPath {
                section: "summary".into(),
                field: "items".into(),
                indices: vec![DocIndex::Int(-1)],
            }),
            "$doc.summary.items[-1]"
        );
        // A string key containing a quote / backslash is escaped, so the field
        // is unambiguous and two distinct keys never render to the same string.
        assert_eq!(
            render_doc_path(&DocPath {
                section: "meta".into(),
                field: "props".into(),
                indices: vec![DocIndex::Key("a\"b\\c".into())],
            }),
            "$doc.meta.props[\"a\\\"b\\\\c\"]"
        );
    }

    #[test]
    fn doc_read_against_an_undeclared_section_is_omitted() {
        // A SWIFT source's envelope schema is unvalidated, so the planner's
        // section-declaration check does not reject a `$doc` read against a
        // section the source never declares. Lineage must still not invent a
        // provenance edge for it: a read of a declared section is attributed,
        // a read of an undeclared section is omitted (no false edge).
        let yaml = r#"
pipeline: { name: swiftdoc }
nodes:
  - type: source
    name: message
    config:
      name: message
      type: swift
      glob: data/*.swift
      envelope:
        sections:
          basic:
            extract: { segment: "1" }
          app:
            extract: { segment: "2" }
      schema:
        - { name: tag, type: string }
  - type: transform
    name: tag
    input: message
    config:
      cxl: |
        emit tag = tag
        emit declared = $doc.basic.body
        emit ghost = $doc.nope.body
  - type: sink
    name: out
    input: tag
    config: { name: out, type: csv, path: out/swiftdoc.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::Identity;
        // The declared section attributes to the source.
        assert_field(
            fields,
            "declared",
            &[direct(src, "$doc.basic.body", Identity)],
        );
        // The undeclared section is dropped — the source's document cannot carry
        // it, so emitting an edge would assert false provenance.
        assert!(
            !fields.contains_key("ghost"),
            "a `$doc` read of an undeclared section must not be attributed"
        );
    }

    #[test]
    fn nary_combine_doc_read_attributes_to_the_driving_source_only() {
        // A joined record carries only the driving input's document context, so an
        // N-ary `$doc` body read attributes to the driver `a` alone — never fanned
        // out across the build-side inputs b/c (which would be false envelope
        // provenance). Each decomposition step re-pins its driver to the prior
        // intermediate, which carries `a`'s context, so the driver stays pinnable
        // through the chain. Every input declares `Head` so the read compiles.
        let yaml = r#"
pipeline: { name: narydoc }
nodes:
  - type: source
    name: a
    config:
      name: a
      type: xml
      glob: data/a/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields: { x: string }
      schema:
        - { name: k, type: string }
  - type: source
    name: b
    config:
      name: b
      type: xml
      glob: data/b/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields: { x: string }
      schema:
        - { name: k, type: string }
  - type: source
    name: c
    config:
      name: c
      type: xml
      glob: data/c/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields: { x: string }
      schema:
        - { name: k, type: string }
  - type: combine
    name: j
    input: { a: a, b: b, c: c }
    config:
      where: "a.k == b.k and b.k == c.k"
      match: first
      on_miss: skip
      cxl: |
        emit k = a.k
        emit head = $doc.Head.x
      propagate_ck: driver
  - type: sink
    name: out
    input: j
    config: { name: out, type: csv, path: out/narydoc.csv }
"#;
        let lineage = lineage_of(yaml);
        let fields = &only_output(&lineage).facet.fields;
        // The envelope read resolves to the driver `a` only — no false edge to the
        // build-side sources `b` / `c`.
        assert_field(
            fields,
            "head",
            &[direct(
                "/w/data/a",
                "$doc.Head.x",
                TransformationSubtype::Identity,
            )],
        );
    }

    // -- Envelope ($doc) on aggregate / reshape / predicate surfaces ----------

    #[test]
    fn aggregate_emit_doc_read_is_direct_identity_on_the_source() {
        // A `$doc` read in an aggregate emit survives in the post-extraction
        // residual as a passthrough leaf (neither a group key nor an
        // accumulator); it carries a DIRECT IDENTITY terminal naming the source
        // and the rendered `$doc.…` path.
        let yaml = r#"
pipeline: { name: aggdoc }
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: data/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              batch_id: string
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  - type: aggregate
    name: agg
    input: payments
    config:
      group_by: [region]
      cxl: |
        emit region = region
        emit total = sum(amount)
        emit batch = $doc.Head.batch_id
  - type: sink
    name: out
    input: agg
    config: { name: out, type: csv, path: out/aggdoc.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::{Aggregation, Identity};
        assert_field(fields, "region", &[direct(src, "region", Identity)]);
        assert_field(fields, "total", &[direct(src, "amount", Aggregation)]);
        assert_field(
            fields,
            "batch",
            &[direct(src, "$doc.Head.batch_id", Identity)],
        );
    }

    #[test]
    fn aggregate_emit_doc_read_inside_agg_arg_is_attributed() {
        // A `$doc` read nested inside an aggregate function argument is hoisted
        // by `extract_aggregates` into the accumulator binding — the residual
        // keeps only an `AggSlot` — so it must be recovered from the binding and
        // attributed as an AGGREGATION input on the source, not silently dropped.
        let yaml = r#"
pipeline: { name: aggdocarg }
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: data/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              fx_rate: int
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  - type: aggregate
    name: agg
    input: payments
    config:
      group_by: [region]
      cxl: |
        emit region = region
        emit weighted = sum(amount * $doc.Head.fx_rate)
  - type: sink
    name: out
    input: agg
    config: { name: out, type: csv, path: out/aggdocarg.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data";
        let fields = &only_output(&lineage).facet.fields;
        use TransformationSubtype::{Aggregation, Identity};
        assert_field(fields, "region", &[direct(src, "region", Identity)]);
        // The record column and the envelope read both feed the accumulator, so
        // both are AGGREGATION inputs on the source.
        assert_field(
            fields,
            "weighted",
            &[
                direct(src, "$doc.Head.fx_rate", Aggregation),
                direct(src, "amount", Aggregation),
            ],
        );

        // The same envelope field can also decide which rows contribute.
        let filtered = lineage_of(&yaml.replace(
            "emit region = region",
            "filter $doc.Head.fx_rate > 0\n        emit region = region",
        ));
        let output = only_output(&filtered);
        assert_eq!(&output.facet.fields, fields);
        assert_eq!(
            output.facet.dataset,
            vec![
                indirect(src, "$doc.Head.fx_rate", &[TransformationSubtype::Filter]),
                indirect(src, "region", &[TransformationSubtype::GroupBy]),
            ]
        );
    }

    #[test]
    fn reshape_rule_rejects_doc_reference_at_compile_time() {
        // Reshape cannot read `$doc` in any rule fragment: it re-runs its rules
        // after a per-group spill that drops envelope context, so the planner
        // fails the compile (E200) rather than resolve `$doc` to null. There is
        // therefore no Reshape `$doc` surface for lineage to attribute — this
        // pins that contract so a future relaxation revisits the lineage arm.
        let yaml = r#"
pipeline: { name: rsdoc }
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: data/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              batch_id: string
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
        - { name: tag, type: string }
  - type: reshape
    name: tagit
    input: payments
    config:
      partition_by: [region]
      rules:
        - name: stamp
          when: "amount > 0"
          mutate:
            set:
              tag: "$doc.Head.batch_id"
  - type: sink
    name: out
    input: tagit
    config: { name: out, type: csv, path: out/rsdoc.csv }
"#;
        let err = parse_config(yaml)
            .expect("parse_config")
            .compile(&CompileContext::default())
            .expect_err("Reshape `$doc` reference must fail to compile");
        assert!(
            err.iter()
                .any(|d| d.code == "E200" && d.message.contains("references `$doc`")),
            "expected an E200 `$doc` rejection, got: {err:?}"
        );
    }

    #[test]
    fn route_predicate_doc_read_is_filter_influence() {
        // A Route condition that tests the envelope (`amount > $doc.Head.threshold`)
        // attributes BOTH the record column `amount` and the envelope read as
        // FILTER influence.
        let yaml = r#"
pipeline: { name: rtdoc }
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: data/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              threshold: int
      schema:
        - { name: id, type: string }
        - { name: amount, type: int }
  - type: route
    name: split
    input: payments
    config:
      mode: exclusive
      conditions: { high: "amount > $doc.Head.threshold" }
      default: low
  - type: sink
    name: hi
    input: split.high
    config: { name: hi, type: csv, path: out/hi.csv }
  - type: sink
    name: lo
    input: split.low
    config: { name: lo, type: csv, path: out/lo.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data";
        let hi = output_named(&lineage, "hi.csv");
        use TransformationSubtype::Filter;
        // Sorted by field: `$doc.Head.threshold` (leading `$`) before `amount`.
        assert_eq!(
            hi.facet.dataset,
            vec![
                indirect(src, "$doc.Head.threshold", &[Filter]),
                indirect(src, "amount", &[Filter]),
            ],
        );
    }

    #[test]
    fn combine_where_doc_read_is_join_influence() {
        // A `$doc` read in a combine `where:` residual attributes as JOIN
        // influence to the combine's driving document context only — never the
        // build side — mirroring the DIRECT combine-body `$doc` rule.
        let yaml = r#"
pipeline: { name: cjdoc }
nodes:
  - type: source
    name: drv
    config:
      name: drv
      type: xml
      glob: data/drv/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              threshold: int
      schema:
        - { name: k, type: string }
        - { name: amount, type: int }
  - type: source
    name: bld
    config:
      name: bld
      type: xml
      glob: data/bld/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              threshold: int
      schema:
        - { name: k, type: string }
  - type: combine
    name: j
    input: { drv: drv, bld: bld }
    config:
      where: "drv.k == bld.k and drv.amount > $doc.Head.threshold"
      match: first
      on_miss: skip
      cxl: |
        emit k = drv.k
      propagate_ck: driver
  - type: sink
    name: out
    input: j
    config: { name: out, type: csv, path: out/cjdoc.csv }
"#;
        let lineage = lineage_of(yaml);
        use TransformationSubtype::Join;
        // Sorted by (name, field): bld < drv; within drv `$doc.…` < `amount` < `k`.
        assert_eq!(
            only_output(&lineage).facet.dataset,
            vec![
                indirect("/w/data/bld", "k", &[Join]),
                indirect("/w/data/drv", "$doc.Head.threshold", &[Join]),
                indirect("/w/data/drv", "amount", &[Join]),
                indirect("/w/data/drv", "k", &[Join]),
            ],
        );
    }

    #[test]
    fn cull_drop_predicate_doc_read_is_filter_influence() {
        // A Cull `drop_group_when` predicate that tests the envelope attributes
        // the envelope read as FILTER influence alongside the record column.
        // Cull (unlike Reshape) folds its decision before any spill, so `$doc`
        // is supported there and reaches the lineage builder.
        let yaml = r#"
pipeline: { name: cudoc }
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: data/*.xml
      options: { record_path: doc/records/record }
      envelope:
        sections:
          Head:
            extract: { xml_path: "/doc/Head" }
            fields:
              threshold: int
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  - type: cull
    name: trim
    input: payments
    config:
      partition_by: [region]
      removed_to: removed
      rules:
        - name: drop_over_budget
          drop_group_when: "sum(amount) > $doc.Head.threshold"
  - type: sink
    name: out
    input: trim
    config: { name: out, type: csv, path: out/cudoc.csv }
  - type: sink
    name: audit
    input: trim.removed
    config: { name: audit, type: csv, path: out/audit.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data";
        let out = output_named(&lineage, "cudoc.csv");
        use TransformationSubtype::{Filter, GroupBy};
        // Sorted by (name, field): `$doc.Head.threshold` (leading `$`) < `amount`
        // < `region`. The partition key `region` is GROUP_BY; the predicate's
        // record column `amount` and envelope read are FILTER.
        assert_eq!(
            out.facet.dataset,
            vec![
                indirect(src, "$doc.Head.threshold", &[Filter]),
                indirect(src, "amount", &[Filter]),
                indirect(src, "region", &[GroupBy]),
            ],
        );
    }

    // -- multi-record per-record-type lineage ---------------------------------

    /// A file-namespaced dataset id from a plain name.
    fn file_ds(name: &str) -> DatasetId {
        DatasetId {
            namespace: "file".to_string(),
            name: name.to_string(),
        }
    }

    /// A multi-record flat file splits into one dataset per record type: each
    /// record type's columns are attributed to its own `<base>#<id>` dataset,
    /// and the engine-stamped `record_type` discriminator lead — owned by the
    /// container rather than by any record type — stays on the base dataset.
    #[test]
    fn multi_record_source_splits_columns_per_record_type() {
        let yaml = r#"
pipeline: { name: mr }
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: fixed_width
      path: data/payments.txt
      schema:
        discriminator: { start: 0, width: 1 }
        records:
          - id: header
            tag: H
            columns:
              - { name: batch_id, type: string, start: 1, width: 9 }
          - id: detail
            tag: D
            columns:
              - { name: id, type: int, start: 1, width: 5 }
              - { name: amount, type: int, start: 6, width: 4 }
  - type: transform
    name: project
    input: payments
    config:
      cxl: |
        emit kind = record_type
        emit batch_id = batch_id
        emit id = id
        emit amount = amount
  - type: sink
    name: out
    input: project
    config: { name: out, type: csv, path: out/out.csv }
"#;
        let lineage = lineage_of(yaml);
        let base = "/w/data/payments.txt";
        let header = format!("{base}#header");
        let detail = format!("{base}#detail");
        let out = only_output(&lineage);
        let fields = &out.facet.fields;

        use TransformationSubtype::Identity;
        // The discriminator lead belongs to the container, not a record type.
        assert_field(fields, "kind", &[direct(base, "record_type", Identity)]);
        // Header column → the header record-type dataset.
        assert_field(fields, "batch_id", &[direct(&header, "batch_id", Identity)]);
        // Detail columns → the detail record-type dataset (never the header).
        assert_field(fields, "id", &[direct(&detail, "id", Identity)]);
        assert_field(fields, "amount", &[direct(&detail, "amount", Identity)]);

        // Every record-type dataset is a declared input: a conformant consumer
        // resolves column-lineage input fields only against declared inputs, so
        // an undeclared one would have its column edges dropped on ingest.
        assert_eq!(
            lineage.inputs,
            vec![file_ds(base), file_ds(&header), file_ds(&detail)],
            "base + per-record-type datasets, in declaration order",
        );
    }

    /// A column several record types declare (unified to one superset column)
    /// lists every owning record-type dataset, so a downstream derivation traces
    /// to each record type it could have come from; a type-exclusive column
    /// lands only on its own record type.
    #[test]
    fn multi_record_shared_column_lists_every_owning_record_type() {
        let yaml = r#"
pipeline: { name: mr_shared }
nodes:
  - type: source
    name: src
    config:
      name: src
      type: fixed_width
      path: data/src.txt
      schema:
        discriminator: { start: 0, width: 1 }
        records:
          - id: alpha
            tag: A
            columns:
              - { name: seq, type: int, start: 1, width: 4 }
              - { name: a_only, type: string, start: 5, width: 3 }
          - id: beta
            tag: B
            columns:
              - { name: seq, type: int, start: 1, width: 4 }
              - { name: b_only, type: string, start: 5, width: 3 }
  - type: transform
    name: project
    input: src
    config:
      cxl: |
        emit seq = seq
        emit a_only = a_only
        emit b_only = b_only
  - type: sink
    name: out
    input: project
    config: { name: out, type: csv, path: out/out.csv }
"#;
        let lineage = lineage_of(yaml);
        let base = "/w/data/src.txt";
        let alpha = format!("{base}#alpha");
        let beta = format!("{base}#beta");
        let out = only_output(&lineage);
        let fields = &out.facet.fields;

        use TransformationSubtype::Identity;
        // `seq` is declared by BOTH record types → one terminal per owning
        // dataset, ordered by (namespace, name, field): `#alpha` < `#beta`.
        assert_field(
            fields,
            "seq",
            &[
                direct(&alpha, "seq", Identity),
                direct(&beta, "seq", Identity),
            ],
        );
        // Type-exclusive columns land only on their owning record type. These
        // were never ambiguous, so collapsing them onto the base would discard
        // attribution they had no reason to lose.
        assert_field(fields, "a_only", &[direct(&alpha, "a_only", Identity)]);
        assert_field(fields, "b_only", &[direct(&beta, "b_only", Identity)]);

        // No duplicate input for the shared `seq` column.
        assert_eq!(
            lineage.inputs,
            vec![file_ds(base), file_ds(&alpha), file_ds(&beta)],
        );
    }

    /// Regression: a single-record (`Columns`) source is unchanged — every
    /// column stays on the one flat `{file, <path>}` dataset with no `#<id>`
    /// fragment, and the sole input is that flat dataset.
    #[test]
    fn single_record_source_stays_one_flat_dataset() {
        let yaml = r#"
pipeline: { name: sr }
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: data/src.csv
      schema:
        - { name: id, type: int }
        - { name: name, type: string }
  - type: transform
    name: project
    input: src
    config:
      cxl: |
        emit id = id
        emit name = name
  - type: sink
    name: out
    input: project
    config: { name: out, type: csv, path: out/out.csv }
"#;
        let lineage = lineage_of(yaml);
        let src = "/w/data/src.csv";
        let out = only_output(&lineage);
        let fields = &out.facet.fields;

        use TransformationSubtype::Identity;
        assert_field(fields, "id", &[direct(src, "id", Identity)]);
        assert_field(fields, "name", &[direct(src, "name", Identity)]);
        assert_eq!(lineage.inputs, vec![file_ds(src)]);
    }

    #[test]
    fn physical_declared_columns_keep_direct_edges_and_dataset_identities() {
        for (format, schema, columns) in [
            (
                "fixed_width",
                "[{ name: label, type: string, start: 1, width: 2 }, { name: number, type: int, start: 4, width: 2 }]",
                vec!["label", "number"],
            ),
            (
                "swift",
                "[{ name: block, type: string }, { name: tag, type: string }, { name: value, type: string }]",
                vec!["block", "tag", "value"],
            ),
        ] {
            for source in ["path: data/input.dat", "glob: data/*.dat"] {
                let yaml = format!(
                    r#"pipeline: {{ name: physical_lineage }}
nodes:
  - type: source
    name: src
    config:
      name: src
      type: {format}
      {source}
      schema: {schema}
  - type: sink
    name: out
    input: src
    config: {{ name: out, type: json, path: out/output.json }}
"#
                );
                let lineage = lineage_of(&yaml);
                let input = if source.starts_with("path:") {
                    "/w/data/input.dat"
                } else {
                    "/w/data"
                };
                assert_eq!(lineage.inputs, vec![file_ds(input)], "{format}/{source}");
                let out = only_output(&lineage);
                assert_eq!(out.dataset, file_ds("/w/out/output.json"));
                assert_eq!(out.facet.fields.len(), columns.len());
                assert!(out.facet.dataset.is_empty());
                for column in &columns {
                    assert_field(
                        &out.facet.fields,
                        column,
                        &[direct(input, column, TransformationSubtype::Identity)],
                    );
                }
            }
        }
    }

    /// Regression: a `Generated` (engine-synthesized) source is not split — it
    /// keeps its single flat dataset identity with no `#<id>` fragment, going
    /// through the same path as a single-record `Columns` source.
    #[test]
    fn generated_schema_source_is_not_split() {
        let yaml = r#"
pipeline: { name: gen }
nodes:
  - type: source
    name: msgs
    config:
      name: msgs
      type: hl7
      path: msgs.hl7
      schema: { generated: {} }
  - type: transform
    name: project
    input: msgs
    config:
      cxl: |
        emit seg = seg_id
  - type: sink
    name: out
    input: project
    config: { name: out, type: csv, path: out/out.csv }
"#;
        let lineage = lineage_of(yaml);
        // The generated source is one flat dataset with no record-type fragment.
        assert_eq!(lineage.inputs, vec![file_ds("/w/msgs.hl7")]);
        for input in &lineage.inputs {
            assert!(
                !input.name.contains('#'),
                "a generated source must not split into per-record-type datasets: {input:?}"
            );
        }
    }

    /// A record type that declares a column literally named `record_type` (the
    /// reserved discriminator lead) must not pull the discriminator onto a
    /// record-type dataset: `multi_record_superset` unifies it into the single
    /// lead slot, and lineage keeps that lead on the base file dataset while a
    /// normal column still lands on its record type.
    #[test]
    fn record_type_named_column_stays_on_base_dataset() {
        let yaml = r#"
pipeline: { name: mr_reserved }
nodes:
  - type: source
    name: src
    config:
      name: src
      type: fixed_width
      path: data/src.txt
      schema:
        discriminator: { start: 0, width: 1 }
        records:
          - id: only
            tag: O
            columns:
              - { name: record_type, type: string, start: 1, width: 2 }
              - { name: payload, type: string, start: 3, width: 5 }
  - type: transform
    name: project
    input: src
    config:
      cxl: |
        emit rt = record_type
        emit payload = payload
  - type: sink
    name: out
    input: project
    config: { name: out, type: csv, path: out/out.csv }
"#;
        let lineage = lineage_of(yaml);
        let base = "/w/data/src.txt";
        let only = format!("{base}#only");
        let out = only_output(&lineage);
        let fields = &out.facet.fields;

        use TransformationSubtype::Identity;
        // The reserved discriminator lead stays on the base dataset even though a
        // record type declared a same-named column.
        assert_field(fields, "rt", &[direct(base, "record_type", Identity)]);
        // A normal column still lands on its own record type.
        assert_field(fields, "payload", &[direct(&only, "payload", Identity)]);
        assert_eq!(lineage.inputs, vec![file_ds(base), file_ds(&only)]);
    }
}
