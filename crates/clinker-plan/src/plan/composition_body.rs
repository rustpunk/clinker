// Bound composition body types — populated by bind_schema when it
// recurses into a PipelineNode::Composition's body.

use std::collections::HashMap;
use std::path::PathBuf;

use cxl::typecheck::Row;
use indexmap::IndexMap;
use petgraph::graph::{DiGraph, NodeIndex};

use crate::config::composition::ResourceBinding;

use super::deferred_region::{DeferredRegion, ParentContinuation};
use super::execution::{CompiledSourceInstance, PlanEdge, PlanNode};

/// Per-call fingerprints for checked debugger replay after composition binding.
#[cfg(feature = "debugger")]
#[derive(Debug, Clone)]
pub struct ReplayMaterial {
    pub(crate) signature: [u8; 32],
    pub(crate) nodes: IndexMap<String, [u8; 32]>,
    pub(crate) field_roles:
        IndexMap<String, std::collections::BTreeMap<String, clinker_format::FieldRole>>,
}

/// Opaque handle into `CompileArtifacts.composition_bodies`. Each
/// `PipelineNode::Composition` in `CompiledPlan` carries one of these
/// pointing at its bound body.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct CompositionBodyId(pub u32);

impl CompositionBodyId {
    /// Sentinel value used as serde-default before `bind_composition`
    /// runs. Any consumer reading this before bind_schema completes
    /// gets a clear debug-panic. ID 0 is a legitimate fresh body, so
    /// the sentinel must be `u32::MAX`.
    pub const SENTINEL: Self = Self(u32::MAX);
}

impl Default for CompositionBodyId {
    fn default() -> Self {
        Self::SENTINEL
    }
}

/// Stable execution scope for one bound composition body.
///
/// This is deliberately distinct from [`CompositionBodyId`]: the former is
/// an artifact-registry handle, while this type is part of the runtime window
/// identity contract. The current binder derives it from the body id because
/// body ids are allocated deterministically per call site.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct BodyScopeId(pub u32);

impl BodyScopeId {
    pub const SENTINEL: Self = Self(u32::MAX);
}

impl From<CompositionBodyId> for BodyScopeId {
    fn from(value: CompositionBodyId) -> Self {
        Self(value.0)
    }
}

/// Exact identity for a composition-body window runtime.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, serde::Serialize, serde::Deserialize,
)]
pub struct WindowRuntimeKey {
    pub body_scope: BodyScopeId,
    pub window: crate::plan::PlanNodeId,
    pub input_root: crate::plan::PlanNodeId,
}

/// Compile-time handoff from a window Transform to its exact runtime key and
/// deduplicated IndexSpec slot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct BodyWindowBinding {
    pub key: WindowRuntimeKey,
    pub index: usize,
}

/// All bound composition bodies, keyed by `CompositionBodyId`. The
/// runtime-retained slice of the former `CompileArtifacts` — the
/// executor re-enters these mini-DAGs and nothing else from compile
/// scratch survives into `CompiledPlan`. Declaration-order preserving
/// (`IndexMap`) so body iteration is deterministic.
pub type CompositionBodies = IndexMap<CompositionBodyId, BoundBody>;

/// A bound composition body — one nested scope with its own NodeIndex
/// space inside `graph`, its own per-node row map, and its own nested
/// bodies (for composition-of-composition recursion).
///
/// The body is a fully-formed mini-DAG: `graph` holds the lowered
/// `PlanNode`s with their edges resolved from the body file's `input:`
/// references; `topo_order` is the executor walk order; `name_to_idx`
/// resolves body-internal node names; `port_name_to_node_idx` resolves
/// the signature's input port names to the body node(s) consuming them.
/// The two name tables are intentionally distinct — a port name can
/// legally collide with a body-internal node name because each lookup
/// is consulted in a separate context (port seeding consults the port
/// table; body-internal references consult the node table). NiFi uses
/// the same split between `findInputPort` and `findProcessor`; when
/// those tables were collapsed in older revisions, internal IDs
/// collided across nested process groups and the resolver picked
/// wrong, so the right fix is keeping the namespaces apart.
#[derive(Debug, Clone)]
pub struct BoundBody {
    /// Stable runtime scope derived from this call site's body identity.
    pub body_scope: BodyScopeId,

    /// The composition signature this body was bound against.
    /// Workspace-relative path used as the `CompositionSymbolTable` key.
    pub signature_path: PathBuf,

    /// User-facing `_compose.name`, retained without its physical path.
    pub semantic_name: String,

    /// BLAKE3 of this call site's bound composition — the typed contract
    /// and the typed body after channel patches and external schema files
    /// were folded in, excluding deployment-only locators. Two call sites
    /// of one file differ here when a channel patched one of them.
    pub semantic_digest: [u8; 32],

    /// Absent when the debugger cannot identify every authored operator.
    #[cfg(feature = "debugger")]
    pub replay_material: Option<Box<ReplayMaterial>>,

    /// Secret-free logical resource bindings for this call site.
    ///
    /// Each binding keeps all attempted overlay layers plus the winner so
    /// explain tooling can report how the body was configured without
    /// retaining a descriptor, credential choice, or opened handle.
    pub resource_bindings: IndexMap<String, ResourceBinding>,

    /// Scoped activation contracts for Sources authored in this body.
    ///
    /// Synthetic input-port roots are not entries: their records arrive from
    /// the parent body rather than from an external resource. Entries contain
    /// only logical, typed requirements and never physical locators, secrets,
    /// credentials, opened handles, or runtime state.
    pub source_instances: Vec<CompiledSourceInstance>,

    /// Body's mini-DAG of lowered `PlanNode`s. NodeIndices here live
    /// in their own space — they do not collide with NodeIndices in
    /// the parent scope or in sibling bodies.
    pub graph: DiGraph<PlanNode, PlanEdge>,

    /// Body nodes in topological order. Walked by the body executor
    /// in the same shape as the top-level walker walks
    /// `ExecutionPlanDag.topo_order`.
    pub topo_order: Vec<NodeIndex>,

    /// Body-internal node-name → NodeIndex. Used to wire edges during
    /// bind_composition and (later) to look up the body's terminal
    /// Sink node by name.
    pub name_to_idx: HashMap<String, NodeIndex>,

    /// Signature input-port-name → NodeIndex of the body node that
    /// references the port as its input. The body executor seeds
    /// records into this NodeIndex's buffer at composition entry.
    /// Distinct from `name_to_idx` because a port name and a
    /// body-internal node name can legally collide; each lookup
    /// happens in a separate context (port seeding vs
    /// body-internal reference resolution).
    pub port_name_to_node_idx: HashMap<String, NodeIndex>,

    /// Per-node output row inside this body scope. Keyed by node name.
    /// Body-scope rows are drill-in state reached through this `BoundBody`
    /// (itself looked up via `CompiledPlan::body_of`); top-level node rows
    /// live in the compile-time `CompileArtifacts.typed` table, keyed by
    /// `PlanNodeId`.
    pub body_rows: HashMap<String, Row>,

    /// Per-body-node original `input:` references in declaration
    /// order. Keyed by consumer node name; values are the raw
    /// reference strings (port-qualified for Route branches:
    /// `route_name.branch_name`). The body Route arm uses this to
    /// resolve `<route>.<branch>` references to body successor
    /// NodeIndices — equivalent to the top-level walker reading
    /// `ctx.config.nodes`, but scoped to a body. Empty for nodes
    /// without inputs (Sources).
    pub node_input_refs: HashMap<String, Vec<String>>,

    /// Output row types at the body's declared output ports, keyed
    /// by port name. These are what the parent scope sees as the
    /// composition node's output row(s).
    pub output_port_rows: IndexMap<String, Row>,

    /// Per-output-port: the body NodeIndex whose buffer carries the
    /// records the port surfaces back to the parent scope. Resolved
    /// at bind time from `signature.outputs[port].internal_ref` —
    /// the executor consults this to harvest body records at end of
    /// the body walk. Distinct from `output_port_rows` (which carries
    /// the typed Row): the row drives schema propagation; this map
    /// drives runtime record movement.
    pub output_port_to_node_idx: IndexMap<String, NodeIndex>,

    /// Original internal reference for each bound output in declaration order.
    /// Two aliases can share a producer and row type but select different
    /// groups (for example, `screen.main` and `screen.excluded`). This is
    /// authoring evidence, not a guarantee of runtime port delivery.
    pub output_port_refs: IndexMap<String, String>,

    /// Each input port's vocabulary: the columns its `schema:` declares,
    /// with their declared types, as `tail: Open(fresh_tail)`. Nothing binds
    /// against these rows; the body binds against the row its call feeds
    /// each port, where every other caller column passes through and cannot
    /// be named (E169).
    pub input_port_rows: IndexMap<String, Row>,

    /// Nested composition bodies (composition-of-composition). Keyed
    /// by CompositionBodyId assigned from the parent
    /// CompileArtifacts counter.
    pub nested_body_ids: Vec<CompositionBodyId>,

    /// Body-scope analytic-window IndexSpecs. Populated by the post-
    /// body-call-tree pass that runs after `bind_composition`. Every root
    /// remains in this body's local NodeIndex space; exact runtime identity
    /// lives in `window_bindings`. Empty for bodies whose
    /// transforms declare no `analytic_window:` config.
    pub body_indices_to_build: Vec<crate::plan::index::IndexSpec>,

    /// Exact runtime identity for every window-bearing Transform in this
    /// body, keyed by the Transform's stable node id.
    pub window_bindings: HashMap<crate::plan::PlanNodeId, BodyWindowBinding>,

    /// Per-Transform analytic-window configs captured at
    /// `bind_composition` time. Keyed by the body Transform's name;
    /// values are the typed `AnalyticWindowSpec` deserialized from the
    /// body file's `analytic_window:` block. Empty entries are
    /// omitted. Consumed by the post-parent-DAG-build body-window
    /// pass to construct `body_indices_to_build` and backfill
    /// `window_index` onto each body Transform.
    pub body_window_configs: HashMap<String, crate::plan::index::AnalyticWindowSpec>,

    /// Deferred-region metadata for relaxed-CK Aggregates that live
    /// inside this body. Keys are NodeIndex values in this body's
    /// local mini-DAG (`graph`), distinct from
    /// `ExecutionPlanDag.deferred_regions` whose keys live in the
    /// parent graph's NodeIndex space — the two spaces collide
    /// numerically because each graph numbers from zero, so the
    /// dispatcher consults the right map by which scope it is
    /// currently executing.
    ///
    /// Every NodeIndex participating in a body-internal region
    /// (producer + members + outputs) is keyed to a clone of the
    /// region so dispatcher arms get O(1) lookup. Empty for bodies
    /// without a relaxed-CK Aggregate.
    pub deferred_regions: HashMap<NodeIndex, DeferredRegion>,

    /// Parent-continuation metadata for nested Composition nodes whose
    /// inner body (transitively) carries a deferred region. Keyed by
    /// the outer-body NodeIndex of the nested Composition node;
    /// cloned into the transient body DAG by
    /// [`crate::plan::execution::ExecutionPlanDag::from_body`] so the
    /// commit-time dispatcher walking the outer body sees the same
    /// continuation surface as the parent dispatcher does. Empty for
    /// bodies that contain no nested Composition with a deferred
    /// region somewhere below.
    pub parent_continuations: HashMap<NodeIndex, ParentContinuation>,

    /// Bridge from stable [`crate::plan::PlanNodeId`] identity to the body
    /// node's storage position in `graph`. Identity survives re-indexing;
    /// the `NodeIndex` is a position in this body's own NodeIndex space.
    /// Rebuilt via [`BoundBody::rebuild_id_index`] once the body graph is
    /// structurally final. The default is `None`, so an id naming no live
    /// body node reads `None` rather than aliasing `NodeIndex(0)`.
    pub id_to_index: crate::plan::SecondaryMap<crate::plan::PlanNodeId, Option<NodeIndex>>,
}

impl BoundBody {
    /// Empty body keyed by `signature_path`. Used by the artifact-
    /// registry tests (and out-of-crate fixtures) that need a `BoundBody`
    /// shell without populating its mini-DAG; the bind path constructs a
    /// fully-populated body via `bind_composition` and never calls this.
    pub fn empty(signature_path: PathBuf) -> Self {
        Self {
            body_scope: BodyScopeId::SENTINEL,
            signature_path,
            semantic_name: String::new(),
            semantic_digest: [0; 32],
            #[cfg(feature = "debugger")]
            replay_material: None,
            resource_bindings: IndexMap::new(),
            source_instances: Vec::new(),
            graph: DiGraph::new(),
            topo_order: Vec::new(),
            name_to_idx: HashMap::new(),
            port_name_to_node_idx: HashMap::new(),
            body_rows: HashMap::new(),
            node_input_refs: HashMap::new(),
            output_port_rows: IndexMap::new(),
            output_port_to_node_idx: IndexMap::new(),
            output_port_refs: IndexMap::new(),
            input_port_rows: IndexMap::new(),
            nested_body_ids: Vec::new(),
            body_indices_to_build: Vec::new(),
            window_bindings: HashMap::new(),
            body_window_configs: HashMap::new(),
            deferred_regions: HashMap::new(),
            parent_continuations: HashMap::new(),
            id_to_index: crate::plan::SecondaryMap::with_default(None),
        }
    }

    /// Rebuild the [`crate::plan::PlanNodeId`] → [`NodeIndex`] bridge from
    /// this body's `graph`. Call once the body mini-DAG is structurally
    /// final (after toposort), so every live body node id resolves to its
    /// current storage position. Replaces the prior map wholesale; see
    /// [`super::execution::build_id_index`] for the coverage invariant.
    pub fn rebuild_id_index(&mut self) {
        self.id_to_index = super::execution::build_id_index(&self.graph);
    }
}

/// True when `body` carries a deferred region directly OR any nested
/// composition body reachable through its mini-DAG does.
///
/// Plan-time and commit-time gates both consult this: the
/// orchestrator's `is_relaxed_pipeline` check and the dispatcher's
/// composition-recursion gate must agree on whether a body warrants
/// the relaxed path. The plan-time continuation walker uses the same
/// predicate to decide whether a given Composition node has a
/// continuation worth recording. Centralized here so the three sites
/// stay synchronized; a divergent answer between plan and runtime
/// would silently strand commit-time work.
pub fn body_or_descendants_have_deferred_region(
    composition_bodies: &CompositionBodies,
    body: &BoundBody,
) -> bool {
    if !body.deferred_regions.is_empty() {
        return true;
    }
    body.graph.node_indices().any(|idx| {
        let PlanNode::Composition { body: nested, .. } = &body.graph[idx] else {
            return false;
        };
        composition_bodies
            .get(nested)
            .is_some_and(|b| body_or_descendants_have_deferred_region(composition_bodies, b))
    })
}
