//! # Composition Authoring Guide
//!
//! Compositions are reusable sub-plans that encapsulate a set of pipeline nodes
//! behind a typed contract. They are the primary mechanism for packaging common
//! patterns (customer enrichment, address normalization, DLQ shaping) as
//! first-class reusable units.
//!
//! ## When to use a composition
//!
//! Use a composition when the same subgraph appears in multiple pipelines or
//! when you want to test a subgraph in isolation. A plain pipeline is simpler
//! when the logic is unique to a single data flow.
//!
//! ## The `_compose:` header
//!
//! Every `.comp.yaml` file starts with a `_compose:` block declaring:
//!
//! - **`inputs:`** — named input ports with minimum-required schemas. Upstream
//!   rows must carry at least the declared columns, but may carry extras
//!   (pass-through).
//! - **`outputs:`** — named output ports that alias internal node references.
//!   Use the `ref:` long-form or the `port: node.channel` shorthand.
//! - **`config_schema:`** — declared configuration parameters with `type`,
//!   `required`, `default`, `enum`, and `range` constraints.
//! - **`resources_schema:`** — declared resource slots (separate axis from
//!   config).
//!
//! ## Port naming conventions
//!
//! Port names are role-based, not positional. Each input and output
//! port is a single stream (1:1). Fan-in is modeled via an internal `Merge`
//! node; fan-out via an internal `Route` node with multiple named outputs.
//!
//! ## IsolatedFromAbove sealing
//!
//! Composition bodies are sealed from the enclosing scope. Nodes inside the
//! body cannot reference names from the caller's pipeline — all data must
//! flow through declared input ports. This guarantee (modeled after MLIR's
//! region isolation) makes compositions safe to extract, inline, or rearrange
//! without ambient scope leaking through. Violations produce error E108.
//!
//! ## Pass-through columns
//!
//! A call behaves as its body written inline at the call site. Upstream rows
//! may carry additional columns beyond the declared port schema; the body
//! binds against the upstream row itself, so those extras reach every body
//! node in the upstream's position and pass through on the same row. The
//! port schema is the body's vocabulary: a body node that names an upstream
//! column the port does not declare is refused at bind time (E169). On name
//! collision between a pass-through column and a body-created column, the
//! body wins (warning W101). If the composition should narrow its output, add
//! an explicit projection node inside the body.
//!
//! ## File placement and `use:` paths
//!
//! `.comp.yaml` files may be placed anywhere in the workspace. No
//! `compositions/` directory is required. Call sites reference compositions via
//! workspace-relative `use:` paths. The workspace scanner discovers all
//! `.comp.yaml` files up to a budget of 50 per workspace.
//!
//! ---
//!
//! ## Module contents
//!
//! Core type definitions: [`CompositionSignature`], [`PortDecl`],
//! [`OutputAlias`], [`ParamDecl`], [`ParamType`], [`ResourceDecl`],
//! [`ResourceKind`], [`CompositionSymbolTable`], [`SourceMap`].
//!
//! Workspace scanner: [`scan_workspace_signatures`].
//!
//! Provenance tracking: [`ResolvedValue`], [`ProvenanceLayer`],
//! [`LayerKind`], [`ProvenanceDb`].

use crate::config::pipeline_node::PipelineNode;
use crate::yaml::{Spanned, YamlError};
use clinker_core_types::span::{FileId, Span};
use clinker_core_types::{Diagnostic, LabeledSpan, Severity};
use clinker_format::Column;
use indexmap::IndexMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

mod provenance;
mod raw;
mod resource;
mod schema_provenance;

#[cfg(feature = "debugger")]
pub use provenance::AuthoredNodeAddress;
pub use provenance::{
    LayerKind, ProvenanceDb, ProvenanceField, ProvenanceKey, ProvenanceLayer,
    ProvenanceLookupError, ProvenanceMatch, ProvenanceQuery, ProvenanceQueryParseError,
    ResolvedValue, ScopedNodeAddress, ScopedNodeAddressParseError, ScopedSchemaAddress,
    ScopedSchemaLeafAddress,
};
pub use resource::{
    Resource, ResourceBinding, ResourceCapability, ResourceLifetime, ResourceOpenerKind,
    is_reserved_credential_selector,
};
pub use schema_provenance::{
    PRESENCE_ATTR, SchemaAttr, SchemaLayer, SchemaProvRecorder, SchemaProvenanceDb,
    SchemaResolvedValue, column_attrs,
};

#[cfg(test)]
mod tests;

/// Workspace symbol table produced by the composition scanner.
///
/// Keyed by workspace-relative path (matches the way `use:` references in call
/// sites point at composition files). Iteration order preserved via
/// [`IndexMap`] so scan output is deterministic.
pub type CompositionSymbolTable = IndexMap<PathBuf, CompositionSignature>;

/// Field-path → [`Span`] map for signature-level diagnostics. Keys are
/// dotted-path strings into the `_compose:` block (e.g.
/// `"inputs.customers.required"`).
pub type SourceMap = IndexMap<String, Span>;

/// Port / param / resource / node-ref name types.
///
/// Kept as bare aliases. A newtype refactor is recommended but not
/// load-bearing at this scope.
pub type PortName = String;
pub type ParamName = String;
pub type ResourceName = String;
/// `"nodename.channel"` reference into a composition body.
pub type NodeRef = String;

/// A composition signature extracted from the `_compose:` block of a
/// `.comp.yaml` file.
///
/// The signature is the publicly-visible contract of a composition: what
/// inputs it accepts, what outputs it exposes, and what config / resources
/// it requires. Body nodes are held separately in [`CompositionFile`].
#[derive(Debug, Clone)]
pub struct CompositionSignature {
    /// User-facing composition name from `_compose.name`.
    pub name: String,
    /// Declared input ports; minimum-required schema per port.
    pub inputs: IndexMap<PortName, PortDecl>,
    /// Output port aliases — each points at an internal `"node.channel"`
    /// reference inside the body.
    pub outputs: IndexMap<PortName, OutputAlias>,
    /// Declared config params (two-slot split with `resources_schema`).
    pub config_schema: IndexMap<ParamName, ParamDecl>,
    /// Declared resource slots (two-slot split with `config_schema`).
    pub resources_schema: IndexMap<ResourceName, ResourceDecl>,
    /// Opt-in declarations of scoped variables a composition body may
    /// read from the parent scope.
    ///
    /// Composition bodies are sealed by default — the resolver sees an
    /// empty `ScopedVarsRegistry` and rejects every `$pipeline.<custom>`
    /// / `$source.<custom>` / `$record.<custom>` read with the standard
    /// "unknown member" diagnostic. To opt a specific name back in, the
    /// composition author lists it under `_compose.scoped_vars.<scope>:`
    /// in the `.comp.yaml` file. At binding time, `bind_composition`
    /// builds the body's scoped-vars registry from the intersection of
    /// the parent's declarations and this schema, ensuring the body
    /// only sees vars that are both (a) declared in the parent and
    /// (b) explicitly opted into here.
    ///
    /// Mirrors the YAML shape of `PipelineMeta.vars` (per-scope name →
    /// type maps) but without defaults — the body always inherits the
    /// runtime value parent producer Transforms wrote (or the parent's
    /// declaration default).
    pub scoped_vars_schema: ScopedVarsSchema,
    /// Absolute path to the `.comp.yaml` file that produced this signature.
    pub source_path: PathBuf,
    /// Field-path → span index used for signature-load diagnostics (E101, E104).
    pub source_spans: SourceMap,
}

/// Per-scope opt-in maps for composition `scoped_vars` inheritance.
/// Each entry's value is the type the parent must declare; at bind
/// time, the parent's declared type must match this entry's type or
/// an E174 mismatch fires.
#[derive(Debug, Clone, Default)]
pub struct ScopedVarsSchema {
    pub pipeline: IndexMap<String, crate::config::ScopedVarType>,
    pub source: IndexMap<String, crate::config::ScopedVarType>,
    pub record: IndexMap<String, crate::config::ScopedVarType>,
}

/// An input port declaration.
///
/// `schema` is the **minimum-required** column set: rows flowing through
/// the port must carry at least these columns, but may carry extras
/// (pass-through). It is also the body's vocabulary: the only upstream
/// columns a body node may name (E169). `None` means accept-any — the port
/// has no declared shape and the body names no upstream column.
///
/// The schema carries typed column declarations as a [`Column`] list — the
/// same `[{name, type}]` shape a single-record `SourceBody` schema uses. Types
/// drive composition-load-time type-checking.
#[derive(Debug, Clone)]
pub struct PortDecl {
    /// Minimum-required typed columns. `None` = accept any row shape.
    pub schema: Option<Vec<Column>>,
    /// 1-based line of this port's `schema:` block (or the port key when it
    /// has no `schema:`) inside the owning `.comp.yaml` file.
    pub schema_line: Option<u32>,
    pub description: Option<String>,
    pub required: bool,
}

/// An output port alias.
///
/// Either a string shorthand (`enriched: final_stage.out`) or a long-form
/// object with `ref:` and `description:`. Both shapes deserialize to this
/// struct.
#[derive(Debug, Clone)]
pub struct OutputAlias {
    /// Internal node-channel reference with its source span (e.g.
    /// `"final_stage.out"`). The span points at the string literal in
    /// `_compose.outputs.<port>` — or the `ref:` field in long-form.
    pub internal_ref: SpannedNodeRef,
    pub description: Option<String>,
}

/// A span-carrying [`NodeRef`]. Inlined here (rather than reusing the
/// serde-saphyr `Spanned<T>`) because the canonical span type is
/// [`clinker_core_types::span::Span`]; the serde-saphyr variant is converted at the
/// yaml boundary.
#[derive(Debug, Clone)]
pub struct SpannedNodeRef {
    pub value: NodeRef,
    pub span: Span,
}

/// A config-param declaration inside `_compose.config_schema`.
#[derive(Debug, Clone)]
pub struct ParamDecl {
    pub param_type: ParamType,
    pub required: bool,
    /// Default value as a serde-json [`Value`](serde_json::Value), matching
    /// the `Column.default` convention.
    pub default: Option<serde_json::Value>,
    /// Optional enum constraint (`enum: [a, b, c]`).
    pub enum_values: Option<Vec<serde_json::Value>>,
    /// Optional numeric range `(min, max)` for `int`/`float` params.
    pub range: Option<(f64, f64)>,
    pub description: Option<String>,
    /// Primary span for this param declaration.
    pub span: Span,
}

/// The permitted set of config-param types. YAML form is lowercase
/// (`"string" | "int" | "float" | "bool" | "path"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParamType {
    String,
    Int,
    Float,
    Bool,
    Path,
}

/// A resource-slot declaration inside `_compose.resources_schema`.
#[derive(Debug, Clone)]
pub struct ResourceDecl {
    pub kind: ResourceKind,
    pub required: bool,
    pub description: Option<String>,
    /// Primary span for this resource declaration.
    pub span: Span,
}

/// Payload-free tag enum for the [`ResourceDecl.kind`] field.
///
/// `File` is the only variant today; additional variants will be added
/// as the resource model grows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ResourceKind {
    File,
}

/// A fully-parsed `.comp.yaml` file: the [`CompositionSignature`] from the
/// `_compose:` block plus the body `nodes:`.
///
/// Parsed via [`CompositionFile::parse`]. Canonical [`Span`] values require
/// a [`FileId`], so the parse entry point takes one explicitly;
/// callers that haven't registered the file with a `SourceDb` yet may pass
/// a synthetic `FileId` — the span bytes still round-trip through
/// [`Span::from_saphyr`] and can be re-homed later.
#[derive(Debug)]
pub struct CompositionFile {
    pub signature: CompositionSignature,
    pub nodes: Vec<Spanned<PipelineNode>>,
    /// BLAKE3 of the exact composition source bytes read during planning.
    pub content_digest: [u8; 32],
}

impl CompositionFile {
    /// Parse a `.comp.yaml` YAML string into a [`CompositionFile`].
    ///
    /// `file_id` anchors every captured span to the same source file so
    /// [`Span::from_saphyr`] can produce canonical [`Span`] values. Pass
    /// [`PathBuf::new`] for `source_path` if the file has no on-disk origin
    /// (e.g. in-memory fixture).
    pub fn parse(
        yaml: &str,
        file_id: FileId,
        source_path: PathBuf,
    ) -> Result<CompositionFile, YamlError> {
        let raw: raw::RawCompositionFile = crate::yaml::from_str(yaml)?;
        Ok(raw.finalize(
            file_id,
            source_path,
            *blake3::hash(yaml.as_bytes()).as_bytes(),
        ))
    }

    // Debug replay needs to separate the edited operator from its enclosing
    // contract. Keep fingerprints and sparse role declarations, never another YAML tree.
    #[cfg(feature = "debugger")]
    pub(crate) fn replay_material(&self) -> Option<crate::plan::composition_body::ReplayMaterial> {
        let mut nodes = IndexMap::with_capacity(self.nodes.len());
        for node in &self.nodes {
            let mut value = serde_json::to_value(&node.value).ok()?;
            strip_node_deployment_locators(&mut value);
            let digest = hash_semantic_json(&value);
            if nodes.insert(node.value.name().to_owned(), digest).is_some() {
                return None;
            }
        }
        Some(crate::plan::composition_body::ReplayMaterial {
            signature: hash_semantic_json(&semantic_signature(&self.signature)),
            field_roles: self
                .nodes
                .iter()
                .filter_map(|node| {
                    let roles = node.value.field_roles();
                    (!roles.is_empty()).then(|| (node.value.name().to_owned(), roles))
                })
                .collect(),
            nodes,
        })
    }

    /// BLAKE3 of this composition's execution meaning: the typed contract
    /// and the typed body as they stand right now, excluding deployment
    /// locators, spans, and description text.
    ///
    /// Computed from the typed values rather than the authored bytes, and
    /// on demand rather than at parse, because the body a call site binds
    /// is not the body the file spelled: `bind_composition` applies channel
    /// `sources:` patches and folds external `.schema.yaml` files into the
    /// body nodes after parsing. A digest taken at parse time would report
    /// two differently-patched call sites of one body as identical. Working
    /// from typed values also means a default written out longhand, a
    /// float spelled as an integer, or a reworded `description:` reads as
    /// the same composition it deserializes to.
    #[must_use]
    pub fn semantic_digest(&self) -> [u8; 32] {
        let nodes = self
            .nodes
            .iter()
            .map(|node| {
                let mut value =
                    serde_json::to_value(&node.value).unwrap_or(serde_json::Value::Null);
                strip_node_deployment_locators(&mut value);
                value
            })
            .collect::<Vec<_>>();
        hash_semantic_json(&serde_json::json!({
            "compose": semantic_signature(&self.signature),
            "nodes": nodes,
        }))
    }
}

/// Reduce a composition contract to the part that decides what the body
/// computes: port shapes, output wiring, config and resource declarations,
/// and scoped-variable opt-ins. The file's own location, its span table,
/// and every `description:` are excluded — none of them can change a
/// record.
fn semantic_signature(signature: &CompositionSignature) -> serde_json::Value {
    let inputs = signature
        .inputs
        .iter()
        .map(|(port, decl)| {
            (
                port.clone(),
                serde_json::json!({
                    "schema": decl.schema,
                    "required": decl.required,
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let outputs = signature
        .outputs
        .iter()
        .map(|(port, alias)| {
            (
                port.clone(),
                serde_json::Value::String(alias.internal_ref.value.clone()),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let config_schema = signature
        .config_schema
        .iter()
        .map(|(param, decl)| {
            (
                param.clone(),
                serde_json::json!({
                    "type": param_type_label(decl.param_type),
                    "required": decl.required,
                    "default": decl.default,
                    "enum": decl.enum_values,
                    "range": decl.range.map(|(min, max)| serde_json::json!([min, max])),
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    let resources_schema = signature
        .resources_schema
        .iter()
        .map(|(resource, decl)| {
            (
                resource.clone(),
                serde_json::json!({
                    "kind": match decl.kind {
                        ResourceKind::File => "file",
                    },
                    "required": decl.required,
                }),
            )
        })
        .collect::<serde_json::Map<_, _>>();
    serde_json::json!({
        "name": signature.name,
        "inputs": inputs,
        "outputs": outputs,
        "config_schema": config_schema,
        "resources_schema": resources_schema,
        "scoped_vars": {
            "pipeline": signature.scoped_vars_schema.pipeline,
            "source": signature.scoped_vars_schema.source,
            "record": signature.scoped_vars_schema.record,
        },
    })
}

const fn param_type_label(param_type: ParamType) -> &'static str {
    match param_type {
        ParamType::String => "string",
        ParamType::Int => "int",
        ParamType::Float => "float",
        ParamType::Bool => "bool",
        ParamType::Path => "path",
    }
}

/// Remove the file locations a node names, leaving everything that decides
/// what it computes. Shared with the plan-level identity reduction so a
/// body node and a top-level node agree on what counts as deployment.
pub(crate) fn strip_node_deployment_locators(node: &mut serde_json::Value) {
    let Some(object) = node.as_object_mut() else {
        return;
    };
    match object.get("type").and_then(serde_json::Value::as_str) {
        Some("source") => {
            if let Some(config) = object
                .get_mut("config")
                .and_then(serde_json::Value::as_object_mut)
            {
                config.remove("path");
                config.remove("paths");
            }
        }
        Some("output") => {
            if let Some(config) = object
                .get_mut("config")
                .and_then(serde_json::Value::as_object_mut)
            {
                config.remove("path");
            }
        }
        Some("composition") => {
            object.remove("use");
        }
        _ => {}
    }
}

fn hash_semantic_json(value: &serde_json::Value) -> [u8; 32] {
    fn write_len(hasher: &mut blake3::Hasher, len: usize) {
        hasher.update(&(len as u64).to_le_bytes());
    }

    fn write_bytes(hasher: &mut blake3::Hasher, bytes: &[u8]) {
        write_len(hasher, bytes.len());
        hasher.update(bytes);
    }

    fn hash_value(hasher: &mut blake3::Hasher, value: &serde_json::Value) {
        match value {
            serde_json::Value::Null => {
                hasher.update(&[0]);
            }
            serde_json::Value::Bool(value) => {
                hasher.update(&[1, u8::from(*value)]);
            }
            serde_json::Value::Number(value) => {
                hasher.update(&[2]);
                if let Some(value) = value.as_i64() {
                    hasher.update(&[0]);
                    hasher.update(&value.to_le_bytes());
                } else if let Some(value) = value.as_u64() {
                    hasher.update(&[1]);
                    hasher.update(&value.to_le_bytes());
                } else if let Some(value) = value.as_f64() {
                    hasher.update(&[2]);
                    hasher.update(&value.to_bits().to_le_bytes());
                }
            }
            serde_json::Value::String(value) => {
                hasher.update(&[3]);
                write_bytes(hasher, value.as_bytes());
            }
            serde_json::Value::Array(values) => {
                hasher.update(&[4]);
                write_len(hasher, values.len());
                for value in values {
                    hash_value(hasher, value);
                }
            }
            serde_json::Value::Object(object) => {
                hasher.update(&[5]);
                write_len(hasher, object.len());
                let mut entries = object.iter().collect::<Vec<_>>();
                entries.sort_by(|(left, _), (right, _)| left.cmp(right));
                for (key, value) in entries {
                    write_bytes(hasher, key.as_bytes());
                    hash_value(hasher, value);
                }
            }
        }
    }

    let mut hasher = blake3::Hasher::new();
    hasher.update(b"clinker.composition.semantic-content.v2\0");
    hash_value(&mut hasher, value);
    *hasher.finalize().as_bytes()
}

// =========================================================================
// Workspace scanner
// =========================================================================

/// Maximum filesystem depth for workspace walks.
///
/// Bounds the blast radius of pathological directory trees.
const WORKSPACE_WALK_MAX_DEPTH: usize = 16;

/// Maximum number of `.comp.yaml` files permitted per workspace scan.
/// Enforced *during* the walk so depth-bombs and file-bombs cannot
/// exhaust resources before the budget fires.
pub const WORKSPACE_COMPOSITION_BUDGET: usize = 50;

/// Scan a workspace root for `.comp.yaml` files and build the composition
/// signature symbol table.
///
/// Walks `workspace_root` recursively with [`WORKSPACE_WALK_MAX_DEPTH`]
/// depth cap and [`WORKSPACE_COMPOSITION_BUDGET`] file count cap, parses
/// each `.comp.yaml` via [`CompositionFile::parse`], and returns a
/// workspace-relative [`CompositionSymbolTable`] wrapped in [`Arc`] for
/// parallel sharing across downstream compile stages.
///
/// Symlinks are **rejected** (not followed); symlink loops and depth-bombs
/// cannot exhaust resources.
///
/// ## Failure modes
///
/// Fail-fast per phase. On any of:
///   * YAML parse error → [`Diagnostic`] with code `E101`
///   * budget exceeded → [`Diagnostic`] with code `E101` (budget family)
///   * IO error reading a candidate file → [`Diagnostic`] with code `E101`
///
/// All collected diagnostics up to that point are returned as
/// `Err(Vec<Diagnostic>)`. Partial tables are never returned.
///
/// A workspace with **no** `.comp.yaml` files returns `Ok(Arc::new(empty))`.
/// A nonexistent workspace root returns `Ok(Arc::new(empty))` — the
/// production caller has already resolved the root.
pub fn scan_workspace_signatures(
    workspace_root: &Path,
) -> Result<Arc<CompositionSymbolTable>, Vec<Diagnostic>> {
    use std::num::NonZeroU32;
    use walkdir::WalkDir;

    // Early return for the no-workspace case — downstream callers pass
    // `CompileContext::default()` from tests where the CWD may or may
    // not contain a composition tree.
    if !workspace_root.exists() {
        return Ok(Arc::new(IndexMap::new()));
    }

    let mut table: CompositionSymbolTable = IndexMap::new();
    let mut diagnostics: Vec<Diagnostic> = Vec::new();
    let mut file_id_counter: u32 = 1;

    // .follow_links(false) prevents symlink-loop exhaustion, max_depth
    // caps depth-bomb attacks, budget enforced mid-walk so the cost of
    // a malicious tree never exceeds O(budget + max_depth).
    let walker = WalkDir::new(workspace_root)
        .follow_links(false)
        .max_depth(WORKSPACE_WALK_MAX_DEPTH)
        .into_iter();

    for entry in walker {
        let entry = match entry {
            Ok(e) => e,
            Err(err) => {
                // Broken symlink, permission denied, or similar. Record and
                // keep going — individual IO errors are not fatal to the
                // scan, only malformed YAML is.
                let ft = err.io_error().map(|io| io.kind());
                let _ = ft;
                continue;
            }
        };

        // Reject symlinks explicitly (belt-and-suspenders with
        // follow_links(false), which already skips crossing them).
        let file_type = entry.file_type();
        if file_type.is_symlink() {
            continue;
        }
        if !file_type.is_file() {
            continue;
        }

        let path = entry.path();
        if !is_comp_yaml(path) {
            continue;
        }

        // Enforce budget BEFORE admitting this file into the table. Budget
        // exceeded surfaces as a single E101 with a descriptive message,
        // and the scan halts.
        if table.len() >= WORKSPACE_COMPOSITION_BUDGET {
            diagnostics.push(budget_exceeded_diagnostic(workspace_root));
            return Err(diagnostics);
        }

        let yaml = match crate::yaml::read_bounded_to_string(path) {
            Ok(s) => s,
            Err(io_err) => {
                diagnostics.push(io_error_diagnostic(path, &io_err));
                return Err(diagnostics);
            }
        };

        let file_id =
            FileId::new(NonZeroU32::new(file_id_counter).expect("FileId counter starts at 1"));
        file_id_counter = file_id_counter.saturating_add(1);

        match CompositionFile::parse(&yaml, file_id, path.to_path_buf()) {
            Ok(comp_file) => {
                let key = path
                    .strip_prefix(workspace_root)
                    .unwrap_or(path)
                    .to_path_buf();
                table.insert(key, comp_file.signature);
            }
            Err(parse_err) => {
                diagnostics.push(parse_error_diagnostic(file_id, path, &parse_err));
                return Err(diagnostics);
            }
        }
    }

    // Signature-level validation over the loaded table (warnings only —
    // not blockers). Any emitted warnings become part of the diagnostics
    // list but do NOT cause the scan to fail.
    let mut warnings = validate_signatures(&table);
    diagnostics.append(&mut warnings);

    if diagnostics
        .iter()
        .any(|d| matches!(d.severity, Severity::Error))
    {
        return Err(diagnostics);
    }

    Ok(Arc::new(table))
}

/// Pure validation over a loaded symbol table. Emits W102 warnings for
/// contradictory or suspicious signature shapes (non-fatal):
///
/// * `ParamDecl { required: true, default: Some(_) }` — contradictory
///   (required-and-defaulted means the default is dead code).
/// * `PortDecl { required: false }` on an input with no declared schema —
///   the absence contract is resolved at call-site binding, so a port
///   that is both optional and shape-free is suspicious.
pub fn validate_signatures(table: &CompositionSymbolTable) -> Vec<Diagnostic> {
    use std::num::NonZeroU32;
    let synthetic = FileId::new(NonZeroU32::new(1).expect("1 is non-zero"));

    let mut out = Vec::new();
    for signature in table.values() {
        // Rule 1: required-and-defaulted param is contradictory.
        for (param_name, decl) in &signature.config_schema {
            if decl.required && decl.default.is_some() {
                out.push(
                    Diagnostic::warning(
                        "W102",
                        format!(
                            "config param `{}` in composition `{}` is `required: true` but also has a `default:` — the default is unreachable",
                            param_name, signature.name
                        ),
                        LabeledSpan::new(decl.span, Some("declared here".to_string())),
                    )
                    .with_help("remove `required: true` if the default is the fallback, or drop the default if the value must always be supplied by the caller")
                    .with_source_file(&signature.source_path),
                );
            }
        }
        // Rule 2: optional port with no declared schema is suspicious —
        // call-site binding cannot verify shape in its absence.
        for (port_name, decl) in &signature.inputs {
            if !decl.required && decl.schema.is_none() {
                out.push(
                    Diagnostic::warning(
                        "W102",
                        format!(
                            "input port `{}` in composition `{}` is optional and has no declared schema — call sites cannot verify shape",
                            port_name, signature.name
                        ),
                        LabeledSpan::new(
                            Span::point(synthetic, 0),
                            Some("consider `required: true` or adding a `schema:` block".to_string()),
                        ),
                    )
                    .with_source_file(&signature.source_path),
                );
            }
        }
    }
    out
}

fn is_comp_yaml(path: &Path) -> bool {
    // Match `*.comp.yaml` via the full file name; a bare `.yaml`
    // extension is not enough and `Path::extension` returns only `yaml`
    // which loses the `.comp` marker.
    match path.file_name().and_then(|s| s.to_str()) {
        Some(name) => name.ends_with(".comp.yaml"),
        None => false,
    }
}

fn budget_exceeded_diagnostic(workspace_root: &Path) -> Diagnostic {
    // Synthetic FileId for the workspace-level budget diagnostic (no
    // single source file caused it). Downstream rendering falls back to
    // the file-relative message when span.file is unknown.
    use std::num::NonZeroU32;
    let synthetic = FileId::new(NonZeroU32::new(1).expect("1 is non-zero"));
    Diagnostic::error(
        "E101",
        format!(
            "workspace composition budget exceeded: more than {} `.comp.yaml` files under {}",
            WORKSPACE_COMPOSITION_BUDGET,
            workspace_root.display()
        ),
        LabeledSpan::new(Span::point(synthetic, 0), None),
    )
    .with_help(format!(
        "the composition count cap is {}; consolidate compositions or split the workspace",
        WORKSPACE_COMPOSITION_BUDGET
    ))
}

fn io_error_diagnostic(path: &Path, err: &std::io::Error) -> Diagnostic {
    use std::num::NonZeroU32;
    let synthetic = FileId::new(NonZeroU32::new(1).expect("1 is non-zero"));
    Diagnostic::error(
        "E101",
        format!("failed to read composition file {}: {err}", path.display()),
        LabeledSpan::new(Span::point(synthetic, 0), None),
    )
}

fn parse_error_diagnostic(file_id: FileId, path: &Path, err: &YamlError) -> Diagnostic {
    Diagnostic::error(
        "E101",
        format!(
            "composition signature parse error in {}: {err}",
            path.display()
        ),
        LabeledSpan::new(Span::point(file_id, 0), None),
    )
    .with_source_file(path)
}
