//! Compile-time CXL typecheck + schema propagation (`bind_schema`).
//!
//! Walks the unified `nodes:` DAG in topological order, seeds each
//! source's schema from its author-declared `schema:` block, typechecks
//! every Transform/Aggregate/Route body against the upstream Row, and
//! propagates the output Row downstream. Result: a `CompileArtifacts`
//! map keyed by each node's `PlanNodeId` holding one `Arc<TypedProgram>`
//! per CXL-bearing node.
//!
//! For `PipelineNode::Composition` nodes, `bind_composition` recursively
//! binds the composition body at the call-site boundary using
//! row-polymorphic type propagation (Leijen 2005).
//!
//! A CXL body's own compilation surfaces one of three codes by failure
//! class: E202 (parse), E203 (name resolution), E200 (type check). Other
//! errors surface as E201 (missing source schema) and E102–E108 / W101
//! (composition binding).

mod bind_loop;
mod combine;
mod composition;
mod envelope_and_propagate;
mod reshape_cull;
mod schema_cxl;
mod validation;

#[cfg(test)]
mod tests;

pub(crate) use composition::author_path;
pub(crate) use schema_cxl::resolve_use_path;
pub(crate) use validation::{
    validate_dlq_per_source, validate_log_event_shapes, validate_output_path_collisions,
};

use crate::config::compile_context::CompileContext;
use crate::config::composition::{CompositionSymbolTable, ProvenanceDb};
use crate::config::pipeline_node::PipelineNode;
use crate::plan::PlanNodeId;
use crate::plan::combine::{CombineInput, DecomposedPredicate};
use crate::plan::composition_body::{BoundBody, CompositionBodyId};
use crate::plan::entity::EntityRef;
use crate::resources::WorkspaceCatalog;
use crate::yaml::Spanned;
use bind_loop::bind_schema_inner;
use clinker_core_types::span::{FileId, Span};
use clinker_core_types::{Diagnostic, LabeledSpan};
use composition::PassedContractCheck;
use cxl::typecheck::{Row, TypedProgram};
use indexmap::IndexMap;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use validation::{
    top_level_name_ids, validate_init_phase_isolation, validate_init_phase_terminals,
    validate_post_merge_source_reads, validate_read_after_write,
};

/// Maximum composition nesting depth.
///
/// Compile-time depth violations emit E107 from `bind_composition`.
/// The runtime composition-body executor reuses this same constant as
/// its recursion-depth guard and emits a distinct E112 on overflow,
/// so log-grep on either code finds exactly one emission site.
pub const MAX_COMPOSITION_DEPTH: u32 = 50;

/// Compile artifacts produced by `bind_schema` — one entry per node
/// whose CXL body successfully type-checked, plus per-node row types.
#[derive(Debug, Default, Clone)]
pub struct CompileArtifacts {
    /// Planning-resolved CXL module closure retained by `CompiledPlan`.
    pub cxl_modules: crate::resources::CompiledModuleRegistry,
    /// Per-node typed CXL program (transform/aggregate/combine-body plus
    /// the synthetic pass-through programs for Source/Merge/Output/etc.),
    /// keyed by the node's [`PlanNodeId`]. The id is the node's stable
    /// identity, distinct for every node in the compiled plan — so a node
    /// named the same in two composition scopes (or a top-level node
    /// sharing a name with a composition-body node) gets distinct ids and
    /// cannot collide in this shared table; bare-name keying let the last
    /// writer silently win. Acts as the bind → lowering handoff (lowering
    /// reads each node's program off its id to stamp the node) and as the
    /// compile-time `$doc` path-walk source.
    pub typed: HashMap<PlanNodeId, Arc<TypedProgram>>,
    /// Output-facing fields whose array shape is authorized by an authored
    /// `multiple: true` schema declaration, keyed by stable node identity.
    ///
    /// This is a bind-to-lowering contract, not author configuration. The
    /// schema walk preserves it only through operations that retain the same
    /// value (including direct CXL aliases), so an unrelated runtime array can
    /// never become writable merely because it reaches a CSV/XML Sink.
    pub declared_multiple: HashMap<PlanNodeId, BTreeSet<String>>,
    /// Per-Combine `where:` predicate typed programs, keyed by the
    /// combine node's [`PlanNodeId`]. The node-keyed `typed` map stores
    /// only a Combine's `cxl:` body; the `where:` predicate is decomposed
    /// into `combine_predicates` and otherwise discarded as a standalone
    /// program. This side-table retains it so a `$doc` access used ONLY
    /// in a predicate (e.g. `l.amount > $doc.Head.cutoff`) is still
    /// reachable by the compile-time `$doc` path walk. Compile-time-only:
    /// the runtime executor never reads it. The per-node id keeps a
    /// combine named the same in two composition scopes from colliding.
    pub combine_where_typed: HashMap<PlanNodeId, Arc<TypedProgram>>,
    /// Per-Route branch-condition typed programs, keyed by the Route
    /// node's [`PlanNodeId`] — one program per branch, in declaration
    /// order. A Route's node-keyed `typed` entry is an empty body (the
    /// node carries no `cxl:` projection); the branch conditions live
    /// here instead. This is the bind→lowering handoff: lowering stamps
    /// these onto `PlanNode::Route.branch_programs`, and the runtime
    /// builds its branch evaluators off that on-node copy — it never
    /// reads this side-table. The table also keeps a `$doc` access used
    /// ONLY in a route condition (e.g. `amount > $doc.Head.cutoff`)
    /// reachable by the compile-time `$doc` path walk and attributed to
    /// the Route's source(s). Compile-time-only. The per-node id keeps a
    /// route named the same in two composition scopes from colliding.
    pub route_branch_typed: HashMap<PlanNodeId, Vec<Arc<TypedProgram>>>,
    /// Per-Cull typed OR-combined `drop_group_when` decision program, keyed
    /// by the Cull node's [`PlanNodeId`]. `bind_cull` builds and typechecks
    /// the `emit <decision> = (rule_1) or (rule_2) …` program (after the
    /// per-rule diagnostic typechecks pass) and stores it here. This is the
    /// bind→lowering handoff: lowering runs `extract_aggregates` over it and
    /// stamps the result onto `PlanNode::Cull.compiled` / `.typed`; the
    /// runtime builds its decision evaluator off that on-node copy and never
    /// reads this side-table. The per-node id keeps a cull named the same in
    /// two composition scopes from colliding.
    pub cull_decision_typed: HashMap<PlanNodeId, Arc<TypedProgram>>,
    /// Per-Reshape typechecked rule programs, keyed by the Reshape node's
    /// [`PlanNodeId`] — one [`CompiledReshapeRule`](crate::plan::execution::CompiledReshapeRule)
    /// per `config.rules` entry, in declaration order. `bind_reshape` builds
    /// these from the per-fragment typechecks it already runs (previously
    /// discarded after the `$doc` guard). Bind→lowering handoff: lowering
    /// stamps them onto `PlanNode::Reshape.compiled_rules`; the runtime
    /// rebuilds its per-rule evaluators off that on-node copy and never reads
    /// this side-table. The per-node id keeps a reshape named the same in two
    /// composition scopes from colliding.
    pub reshape_compiled:
        HashMap<PlanNodeId, Arc<Vec<crate::plan::execution::CompiledReshapeRule>>>,
    /// Per-Cull and per-Reshape validated `order_by`, keyed by the node's
    /// [`PlanNodeId`]: each authored entry converted to its placement-only
    /// [`OrderField`](crate::config::OrderField), in declaration order.
    /// `bind_cull` / `bind_reshape` insert it only when the node binds
    /// cleanly, so no entry holds a refused `null_order: drop`.
    /// Bind→lowering handoff: lowering stamps it onto the node's
    /// `order_by`; the runtime never reads this side-table.
    pub group_order_by: HashMap<PlanNodeId, Vec<crate::config::OrderField>>,
    /// Per-Transform validated `analytic_window.sort_by`, keyed by the
    /// Transform's [`PlanNodeId`]: each authored entry converted to its
    /// placement-only [`OrderField`](crate::config::OrderField), in
    /// declaration order. Inserted for every Transform that declares an
    /// `analytic_window` whose `sort_by` holds no refused `null_order: drop`,
    /// top-level and composition-body alike. Bind→lowering handoff: the
    /// window index requests are built from it; the runtime reads only the
    /// resulting index specs.
    pub window_sort_by: HashMap<PlanNodeId, Vec<crate::config::OrderField>>,
    /// Per-Transform typechecked log-directive gate predicates, keyed by the
    /// Transform node's [`PlanNodeId`] — one entry per `config.log` directive,
    /// in declaration order, `None` where the directive declared no
    /// `condition`. Bind→lowering handoff: lowering zips these onto
    /// `PlanTransformPayload.log_conditions`; the runtime reads only that
    /// on-node copy. The entry is inserted only when every condition on the
    /// node typechecked, so a short vec cannot reach lowering.
    pub transform_log_conditions: HashMap<PlanNodeId, Vec<Option<Arc<TypedProgram>>>>,
    /// All bound composition bodies, keyed by `CompositionBodyId`. The
    /// top-level pipeline is NOT in this map — it lives on
    /// `CompiledPlan.dag()` directly. Only body scopes are here.
    pub composition_bodies: IndexMap<CompositionBodyId, BoundBody>,
    /// Monotonic counter for allocating fresh `CompositionBodyId`s.
    next_body_id: u32,
    /// Mapping from a composition call-site node's [`PlanNodeId`] to its
    /// assigned body ID. Populated by `bind_composition`; consumed by
    /// `compile()` Stage 5 to write the body ID back onto the
    /// `PipelineNode::Composition` variant (which was borrowed immutably
    /// during bind_schema). The per-node id keeps a composition node named
    /// the same in two composition scopes from colliding — bare-name keying
    /// let the last writer silently win.
    pub composition_body_assignments: HashMap<PlanNodeId, CompositionBodyId>,
    /// Monotonic counter for allocating fresh `FileId`s for body re-parses.
    next_file_id: u32,
    /// Side-table of provenance-tracked config values. Populated by
    /// `bind_composition` for each composition node's config params.
    pub provenance: ProvenanceDb,
    /// Decomposed `where:` predicates per combine node, keyed by the
    /// combine node's [`PlanNodeId`]. Populated by the
    /// predicate-decomposition pass; consumed by combine strategy
    /// selection.
    pub combine_predicates: HashMap<PlanNodeId, DecomposedPredicate>,
    /// Per-input metadata per combine node, keyed by the combine node's
    /// [`PlanNodeId`]. The inner `IndexMap` preserves declaration order of
    /// the inputs (matches `CombineHeader.input` iteration order).
    /// Populated during schema propagation.
    pub combine_inputs: HashMap<PlanNodeId, IndexMap<String, CombineInput>>,
    /// Planner-wide column-statistics catalog. The single facility every
    /// node consults for row counts, distinct counts, heavy hitters, and
    /// membership. Plane A row counts are seeded from source file metadata
    /// before combine-strategy selection; Plane B sketch results fold back
    /// in after a run. Combine strategy selection reads its row counts
    /// instead of a per-input cardinality field.
    pub statistics: crate::plan::statistics::StatisticsCatalog,
    /// Driving-input qualifier per combine node, keyed by the combine
    /// node's [`PlanNodeId`]; the value is the chosen driving input's
    /// qualifier string. Chosen at `bind_combine` time by
    /// [`select_driving_input`] (explicit `drive:` → cardinality →
    /// first-in-IndexMap default). The `select_combine_strategies`
    /// post-pass reads this to stamp the runtime
    /// `PlanNode::Combine.driving_input` field. Combines that fail driver
    /// selection (E306) are absent from this map and their post-pass
    /// entry is skipped.
    pub combine_driving: HashMap<PlanNodeId, String>,
    /// User-supplied [`CombineStrategyHint`] per combine node, keyed by
    /// the combine node's [`PlanNodeId`]. Populated from
    /// `CombineBody.strategy` during `bind_combine`. The
    /// `select_combine_strategies` post-pass reads this to override the
    /// planner's predicate-shape default — today only `GraceHash` on
    /// pure-equi predicates produces a non-default outcome. Combines
    /// absent from this map default to [`CombineStrategyHint::Auto`].
    pub combine_strategy_hints: HashMap<PlanNodeId, crate::config::CombineStrategyHint>,
    /// Per-combine pre-resolved column map produced by the CXL
    /// typechecker's combine-body walk. Keyed by the combine node's
    /// [`PlanNodeId`]; value is the `ResolvedColumnMap` shape expected by
    /// `CombineResolverMapping::from_pre_resolved`. Combines that fail
    /// body typecheck (or the collect-mode path, which has no body)
    /// surface an empty map here.
    pub combine_resolved_columns: HashMap<PlanNodeId, crate::plan::execution::ResolvedColumnMap>,
    /// Compiled declarative header/footer synthesis per Envelope node, keyed
    /// by the node's [`PlanNodeId`]. Populated during binding (where the body
    /// input `Row` is in scope) for every Envelope that declares a
    /// `config.header:` or `config.footer:` map; consumed at lowering to
    /// attach the spec to `PlanNode::Envelope.synthesis`. An Envelope
    /// declaring neither is absent from this map and lowers with
    /// `synthesis: None`. The per-node id keeps a top-level Envelope and a
    /// composition-body Envelope sharing a name (both declaring header/footer)
    /// from colliding — bare-name keying let the last writer silently win.
    pub envelope_synthesis:
        HashMap<PlanNodeId, Arc<crate::plan::envelope_synthesis::EnvelopeSynthesis>>,
    /// Monotonic counter for fresh tail-variable IDs allocated during
    /// row-polymorphic propagation (composition input-port binding).
    /// Threaded as `&mut u32` into `build_input_port_rows`; IDs are
    /// only comparable within a single `compile()` run.
    pub next_tail_var: u32,
    /// Monotonic counter minting fresh [`PlanNodeId`]s. ONE counter feeds
    /// top-level nodes, every composition body, and every planner-
    /// synthesized node, so two instantiations of one composition body
    /// get disjoint id sets by construction. Only comparable within a
    /// single `compile()` run.
    next_node_id: u32,
    /// Minted `PlanNodeId`s for the top-level pipeline nodes, in
    /// declaration order: index `i` is the id for `nodes[i]` as passed to
    /// [`bind_schema`]. Minted before any body recursion so the top-level
    /// ids occupy the low, stable range. Stage-5 lowering stamps each
    /// lowered top-level `PlanNode.id` from this vector by the node's
    /// original declaration position, which stays correct even when
    /// lowering omits a node `bind_schema` visited (e.g. a
    /// failed-binding composition).
    pub top_level_node_ids: Vec<PlanNodeId>,
    /// Typed output row of every top-level node that bound one, keyed by
    /// node name in declaration order — the top-level counterpart of
    /// [`BoundBody::body_rows`]. A node whose upstream failed to bind has no
    /// entry. Moved onto `CompiledPlan` and read by tooling; the executor
    /// never consults it.
    pub top_level_rows: IndexMap<String, Row>,
    /// How many times a composition body was bound during this compile,
    /// counting the check of a body against its ports' declared types and
    /// the bind that produces the call's rows separately. Read by tests
    /// that pin the cost of nesting; nothing else consults it.
    pub(crate) body_binds: u32,
}

impl CompileArtifacts {
    /// Empty artifacts whose id counters continue this one's, for a bind
    /// whose outcome is read from its diagnostics alone (a composition
    /// body's check against its ports' declared types).
    ///
    /// A body bind reads nothing from the artifacts it binds into: the
    /// module closure comes from the compile context, and a node reads only
    /// the entries the same bind wrote for the nodes before it. So the check
    /// needs none of this one's contents. Its counters continue from here
    /// so an id minted during the check never names an entry this one
    /// already holds.
    pub(crate) fn scratch(&self) -> Self {
        Self {
            next_body_id: self.next_body_id,
            next_file_id: self.next_file_id,
            next_tail_var: self.next_tail_var,
            next_node_id: self.next_node_id,
            ..Self::default()
        }
    }

    /// Look up a node's typed CXL program by its stable [`PlanNodeId`].
    /// The table is per-node and only read at compile time and executor
    /// startup, so this is not hot.
    pub fn typed_get(&self, id: PlanNodeId) -> Option<&Arc<TypedProgram>> {
        self.typed.get(&id)
    }

    /// Whether a typed program is recorded for `id`.
    pub fn typed_contains(&self, id: PlanNodeId) -> bool {
        self.typed.contains_key(&id)
    }

    /// Look up the compiled multi-value declaration contract for a node.
    pub fn declared_multiple_get(&self, id: PlanNodeId) -> Option<&BTreeSet<String>> {
        self.declared_multiple.get(&id)
    }

    /// Record a node's typed CXL program under its [`PlanNodeId`].
    pub fn typed_insert(&mut self, id: PlanNodeId, prog: Arc<TypedProgram>) {
        self.typed.insert(id, prog);
    }

    /// Allocate a fresh, unique `CompositionBodyId`.
    pub fn fresh_body_id(&mut self) -> CompositionBodyId {
        let id = CompositionBodyId(self.next_body_id);
        self.next_body_id += 1;
        id
    }

    /// Mint the next fresh [`PlanNodeId`] from the single per-`compile()`
    /// counter. Every node identity in a compiled plan — top-level, body,
    /// and planner-synthesized — flows through here, so ids never collide
    /// across scopes.
    pub fn fresh_node_id(&mut self) -> PlanNodeId {
        let id = PlanNodeId::new(self.next_node_id as usize);
        self.next_node_id += 1;
        id
    }

    /// Insert a bound body. Panics if the id is already present.
    pub fn insert_body(&mut self, id: CompositionBodyId, body: BoundBody) {
        let prev = self.composition_bodies.insert(id, body);
        assert!(
            prev.is_none(),
            "CompositionBodyId({}) already present in composition_bodies",
            id.0
        );
    }

    /// Look up a bound body by id.
    pub fn body_of(&self, id: CompositionBodyId) -> Option<&BoundBody> {
        self.composition_bodies.get(&id)
    }

    /// Correlate each top-level node's declared name with the
    /// [`PlanNodeId`] minted for it, by zipping `nodes` against
    /// `top_level_node_ids` (index `i` of the latter is the id for
    /// `nodes[i]`). Top-level node names are unique (config validation
    /// rejects duplicates), so the map is collision-free. The map covers
    /// only top-level nodes, never body scopes, so it cannot reintroduce
    /// the cross-scope name collision the per-node id keying removed.
    pub fn top_level_name_ids<'a>(
        &self,
        nodes: &'a [Spanned<PipelineNode>],
    ) -> HashMap<&'a str, PlanNodeId> {
        nodes
            .iter()
            .zip(self.top_level_node_ids.iter())
            .map(|(spanned, id)| (spanned.value.name(), *id))
            .collect()
    }

    /// Resolve a single top-level node's [`PlanNodeId`] by its declared
    /// name, scanning the `nodes` ↔ `top_level_node_ids` correlation. For
    /// repeated lookups prefer [`Self::top_level_name_ids`] and reuse the
    /// map; this convenience is for one-off resolutions.
    pub fn top_level_id(&self, nodes: &[Spanned<PipelineNode>], name: &str) -> Option<PlanNodeId> {
        nodes
            .iter()
            .zip(self.top_level_node_ids.iter())
            .find_map(|(spanned, id)| (spanned.value.name() == name).then_some(*id))
    }

    /// Allocate a fresh `FileId` for body re-parses.
    fn fresh_file_id(&mut self) -> FileId {
        self.next_file_id += 1;
        FileId::new(NonZeroU32::new(self.next_file_id).expect("file_id counter overflow at 0"))
    }
}

/// Per-recursion-level context for `bind_schema` + `bind_composition`.
pub(crate) struct BindContext<'a> {
    pub ctx: &'a CompileContext,
    pub symbol_table: &'a CompositionSymbolTable,
    /// Stack of use-paths for cycle detection. Each entry is the
    /// workspace-relative path of a composition currently being bound
    /// in an ancestor frame. Push before entering a body; pop after.
    pub use_path_stack: Vec<PathBuf>,
    /// Current recursion depth. Incremented at each `bind_composition` call.
    pub depth: u32,
    /// Node names visible in the enclosing scope. Body nodes that
    /// reference any of these names trigger E108 (IsolatedFromAbove).
    pub enclosing_scope_names: HashSet<String>,
    /// Workspace-relative directory of the file whose nodes are being
    /// bound. Used to resolve relative `use:` paths. For the top-level
    /// pipeline this is typically `"pipelines/"` or similar; for nested
    /// compositions it's the directory of the `.comp.yaml` file.
    pub origin_dir: PathBuf,
    /// User-declared `$pipeline.<key>` / `$source.<key>` / `$row.<key>`
    /// registry. Built once from `PipelineConfig.pipeline.vars` at the
    /// `bind_schema` entry and threaded into every CXL resolve / typecheck
    /// call site. Empty for compositions that don't propagate scoped vars
    ///.
    pub scoped_vars: cxl::resolve::ScopedVarsRegistry,
    /// Bounded typed workspace resources admitted before the bind walk.
    pub resource_catalog: &'a WorkspaceCatalog,
    /// Every composition body check against its ports' declared types that
    /// has already passed in this bind, so a later call with the same
    /// inputs can reuse it when its warnings are not needed.
    pub passed_contract_checks: Vec<PassedContractCheck>,
    /// Provided-type passes discard warnings, but still check errors for
    /// E000. Their nested calls may reuse successful warning-bearing checks.
    pub warnings_discarded: bool,
    /// True while binding a composition body's provided-type pass (PASS 2),
    /// whose nested calls were already contract-checked in PASS 1. Skipping
    /// nested PASS 1 avoids O(2^d) re-checking across chains of narrowed columns.
    pub in_provided_pass: bool,
    /// The body nodes the composition being bound names as its outputs;
    /// empty at the top level.
    pub body_outputs: HashSet<String>,
    /// The input ports the call being bound binds, in the order the
    /// composition declares them; empty at the top level.
    pub body_ports: Vec<String>,
    /// Whether this bind is a trial of an edit a help would print (see
    /// [`crate::plan::fix_offer`]). A trial only has to say whether the edit
    /// compiles, so the helps raised inside it are not checked in turn.
    pub verifying: bool,
}

// ─── Public entry point ─────────────────────────────────────────────

/// Top-level entry point for compile-time CXL typechecking + schema
/// propagation. Called from `PipelineConfig::compile()`.
///
/// `pipeline_dir` is the workspace-relative directory of the pipeline
/// file being compiled. Used to resolve relative `use:` paths on
/// `PipelineNode::Composition` nodes. Pass `""` if unknown.
///
/// Each `Source` node's declared schema is widened with one
/// `$ck.<field>` shadow column per field listed on that source's own
/// `correlation_key:`, tail-appended in declaration order. The shadow
/// columns preserve correlation-group identity through downstream
/// Transforms that may rewrite the user-declared field. Composition
/// body Sources inherit the parent caller's widening transparently —
/// the body's port-synthetic Source carries every column flowing in,
/// including any `$ck.*` shadows.
pub fn bind_schema(
    nodes: &[Spanned<PipelineNode>],
    diags: &mut Vec<Diagnostic>,
    ctx: &CompileContext,
    symbol_table: &CompositionSymbolTable,
    pipeline_dir: &Path,
    scoped_vars: cxl::resolve::ScopedVarsRegistry,
) -> CompileArtifacts {
    let mut artifacts = CompileArtifacts::default();
    artifacts.cxl_modules = ctx.cxl_modules.clone();
    // Mint one id per top-level node in declaration order BEFORE any body
    // recursion, so top-level ids occupy the low, stable id range and
    // `top_level_node_ids[i]` pairs with `nodes[i]`. Lowering stamps the
    // lowered node from this vector by original declaration position.
    artifacts.top_level_node_ids = nodes.iter().map(|_| artifacts.fresh_node_id()).collect();
    // Top-level name → id resolver, built from the just-minted ids zipped
    // with each node's declared name. Top-level node names are unique
    // (config validation rejects duplicates), so this is collision-free.
    // Threaded into the bind walk so every per-node producer keys its
    // side-table entry by the node's own id.
    let top_level_ids = top_level_name_ids(nodes, &artifacts);
    let mut schema_by_name: HashMap<String, Row> = HashMap::new();
    let mut declared_multiple_by_name: HashMap<String, BTreeSet<String>> = HashMap::new();
    let mut scoped_vars = scoped_vars;
    scoped_vars.module_exports = ctx.cxl_modules.module_exports();
    scoped_vars.runtime_modules = ctx.cxl_modules.runtime_modules();
    let resource_catalog =
        match crate::config::ClinkerToml::load_from_workspace(ctx.workspace_root())
            .map_err(|error| error.to_string())
            .and_then(|workspace| {
                WorkspaceCatalog::load(ctx.workspace_root(), &workspace.catalog)
                    .map_err(|error| error.to_string())
            }) {
            Ok(catalog) => catalog,
            Err(error) => {
                diags.push(
                    Diagnostic::error(
                        "E103",
                        format!("workspace resource catalog is invalid: {error}"),
                        LabeledSpan::primary(Span::SYNTHETIC, "invalid resource catalog"),
                    )
                    .with_help("correct `[catalog.resources]` in clinker.toml before compiling"),
                );
                return artifacts;
            }
        };
    let mut bind_ctx = BindContext {
        ctx,
        symbol_table,
        use_path_stack: Vec::new(),
        depth: 0,
        enclosing_scope_names: HashSet::new(),
        origin_dir: pipeline_dir.to_path_buf(),
        scoped_vars,
        resource_catalog: &resource_catalog,
        passed_contract_checks: Vec::new(),
        warnings_discarded: false,
        in_provided_pass: false,
        body_outputs: HashSet::new(),
        body_ports: Vec::new(),
        verifying: false,
    };
    bind_schema_inner(
        nodes,
        &top_level_ids,
        diags,
        &mut bind_ctx,
        &mut artifacts,
        &mut schema_by_name,
        &mut declared_multiple_by_name,
    );
    artifacts.top_level_rows = nodes
        .iter()
        .filter_map(|spanned| {
            let name = spanned.value.name();
            schema_by_name
                .remove(name)
                .map(|row| (name.to_string(), row))
        })
        .collect();

    // Cross-Transform duplicate `declares:` (the only path that
    // produced multi-writer for a `(scope, var)` pair) is now caught at
    // config-validation time by `validate_unique_scoped_declarations`,
    // so the previous compile-time E170 multi-writer check is dead.
    validate_init_phase_terminals(nodes, diags);
    validate_read_after_write(nodes, &top_level_ids, &artifacts, diags);
    validate_post_merge_source_reads(nodes, &top_level_ids, &artifacts, diags);
    validate_init_phase_isolation(nodes, &top_level_ids, &artifacts, diags);

    artifacts
}
