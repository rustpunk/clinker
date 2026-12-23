//! Unified pipeline node enum.
//!
//! `PipelineNode` is an enum with peer variants for every node kind in
//! the unified `nodes:` topology. Each variant carries a header struct
//! (with `name`, optional `description`, `input` / `inputs`) and a
//! `config:` sub-block with the operator-specific fields.
//!
//! # Deserialization
//!
//! `PipelineNode` uses a hand-written [`Deserialize`] impl built around a
//! [`serde::de::Visitor::visit_map`] that peeks the `type:` discriminator
//! and dispatches to a per-variant serde-saphyr-native deserializer —
//! NOT through a `serde_json::Value` intermediate. This is the fourth
//! application of the key-presence-dispatch pattern in this codebase
//! (peers: [`crate::config::SortFieldSpec`], [`clinker_format::SourceSchema`],
//! [`crate::config::composition::raw::RawOutputAlias`]).
//!
//! What this preserves:
//! - The user-facing YAML shape (`{type: combine, name: ..., config: {...}}`).
//! - `deny_unknown_fields` semantics per variant — the visitor rejects
//!   unknown top-level keys with the offending name in the error message.
//! - Unknown-type-tag errors name the tag and list valid variants.
//! - Inner `#[serde(flatten)]` on `SourceBody` keeps working because
//!   variant deserialization is driven by serde-saphyr's native path.
//!
//! What this adds over a `serde_json::Value`-mediated dispatch:
//! - Field-level [`crate::yaml::Spanned`] at the three header input
//!   fields ([`NodeHeader::input`], [`MergeHeader::inputs`],
//!   [`CombineHeader::input`]). Spans survive because the native path
//!   never goes through serde's type-erased `Content` buffer. Undeclared-
//!   reference diagnostics and future per-input diagnostics can now
//!   pin-point the offending reference.
//!
//! Per-variant body structs use the `*Body` family suffix.

use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;

use indexmap::IndexMap;
use serde::de::{self, IntoDeserializer, MapAccess, Visitor};
use serde::{Deserialize, Deserializer, Serialize};

use crate::config::composition::ResourceBinding;
use crate::config::node_header::{
    CombineHeader, CompositionHeader, EnvelopeHeader, MergeHeader, NodeHeader, SourceHeader,
};
use crate::plan::index::AnalyticWindowSpec;
use crate::yaml::CxlSource;
use clinker_core_types::{Diagnostic, LabeledSpan, Span as DiagnosticSpan};

/// Unified pipeline node taxonomy. Every node in the YAML `nodes:` list
/// deserializes to a [`PipelineNode`] variant. The variant tag is the
/// YAML `type:` field; per-variant fields are split between a header
/// (flattened to top level) and a `config:` block.
///
/// # Deserialization
///
/// Uses a hand-written [`Deserialize`] impl with a
/// [`serde::de::Visitor::visit_map`] that peeks the `type:` discriminator
/// and dispatches each variant to a dedicated serde-saphyr-native
/// deserializer. This gives per-variant `deny_unknown_fields`, error
/// messages that include field names, no `#[serde(flatten)]` footprint on
/// the enum, AND field-level [`crate::yaml::Spanned`] preservation on
/// consumer headers (which a `serde_json::Value` intermediate always
/// erased).
///
/// The `Serialize` impl is still derived with `#[serde(tag = "type",
/// rename_all = "snake_case")]` — the YAML round-trip shape is unchanged,
/// only deserialization is re-architected.
#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
// Variant size is dominated by `SourceBody`/`SinkBody` (large wrapped
// config types) and by the `Locations` field in `Spanned<NodeInput>` on
// every consumer header. Boxing would force every consumer site to deref
// through the box — a pervasive ergonomics regression for a value that
// only lives for the lifetime of a pipeline compile (PipelineConfig is
// typically parsed once, then owned as a whole). The size cost is
// acceptable at config scale; the diagnostic quality gain is
// load-bearing.
#[allow(clippy::large_enum_variant)]
pub enum PipelineNode {
    Source {
        #[serde(flatten)]
        header: SourceHeader,
        config: SourceBody,
    },
    Transform {
        #[serde(flatten)]
        header: NodeHeader,
        config: TransformBody,
    },
    Aggregate {
        #[serde(flatten)]
        header: NodeHeader,
        config: AggregateBody,
    },
    Route {
        #[serde(flatten)]
        header: NodeHeader,
        config: RouteBody,
    },
    Merge {
        #[serde(flatten)]
        header: MergeHeader,
        #[serde(default)]
        config: MergeBody,
    },
    /// N-ary record combining with mixed predicates (equi + range + arbitrary
    /// CXL). Distinct from Merge (which concatenates records streamwise) and
    /// from Transform+lookup (which is 1×1-table only).
    Combine {
        #[serde(flatten)]
        header: CombineHeader,
        config: CombineBody,
    },
    Sink {
        #[serde(flatten)]
        header: NodeHeader,
        config: SinkBody,
    },
    /// Per-correlation-group record synthesis and trigger-row mutation.
    ///
    /// Groups records by `partition_by`, observes each group, and per
    /// declarative rule mutates the rows whose state caused the rule to
    /// fire and/or synthesizes new rows derived from those trigger rows.
    /// Distinct from Aggregate (which reduces a group to one row),
    /// Transform (0-or-1 record per input), and Combine (joins across
    /// sources): Reshape produces new records derived from a group's
    /// observed state while preserving the originals. Single output.
    Reshape {
        #[serde(flatten)]
        header: NodeHeader,
        config: ReshapeBody,
    },
    /// Per-correlation-group record removal with a side-output port.
    ///
    /// Groups records by `partition_by`, evaluates a group-level
    /// `drop_group_when` predicate over each whole group, and routes every
    /// record of a dropped group to the `removed_to` output port while
    /// untriggered groups flow to the main output port. Distinct from
    /// Route (which fans out per-record on a row predicate) and from
    /// Reshape (which mutates and synthesizes within a group): Cull removes
    /// whole correlation groups based on an aggregate property of the
    /// group, and emits the removed rows on a first-class producer-side
    /// port rather than discarding them or routing to the DLQ. Both ports
    /// carry the unchanged upstream schema — Cull does not widen.
    Cull {
        #[serde(flatten)]
        header: NodeHeader,
        config: CullBody,
    },
    /// Frames a body stream into per-document documents. A discrete,
    /// composable stage placeable after any operator (Transform / Merge /
    /// Combine / Aggregate), mirroring the message/EDI/XML envelope-wrapper
    /// prior art.
    ///
    /// The `preserve` strategy frames one document per body grain (byte-
    /// identical to per-document framing); `concat` collapses a multi-document
    /// body into one. A wired `header:` port replaces each body grain's ambient
    /// envelope with a grain-matched header record (transform-in-place header
    /// replacement); the `trailer:` port is accepted in config but rejected when
    /// wired at plan validation until a later release wires it.
    Envelope {
        #[serde(flatten)]
        header: EnvelopeHeader,
        config: EnvelopeBody,
    },
    /// Composition call-site node. Lowered to `PlanNode::Composition` in
    /// Stage 5; body nodes live in `CompileArtifacts.composition_bodies`
    /// keyed by the `body` handle.
    Composition {
        #[serde(flatten)]
        header: CompositionHeader,
        /// Path to the `.comp.yaml` file defining the composition.
        #[serde(rename = "use")]
        r#use: PathBuf,
        /// Port bindings: composition input port → upstream node ref.
        #[serde(default)]
        inputs: IndexMap<String, String>,
        /// Behavioural config param overrides.
        #[serde(default)]
        config: IndexMap<String, serde_json::Value>,
        /// Secret-free logical catalog bindings by declared slot.
        #[serde(default)]
        resources: IndexMap<String, ResourceBinding>,
        /// Populated by `bind_composition` at plan time. Serde-default to a
        /// sentinel; any consumer reading this before `bind_schema` runs
        /// gets a clear debug-panic.
        #[serde(skip)]
        body: crate::plan::composition_body::CompositionBodyId,
    },
}

/// Authored scope containing an executable CXL field.
///
/// The scope is retained with every field so module-admission diagnostics can
/// distinguish a top-level node from a node loaded through a composition body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CxlFieldScope {
    /// Field authored directly in the pipeline's `nodes:` list.
    TopLevel,
    /// Field authored in one reachable `.comp.yaml` body.
    CompositionBody { composition: PathBuf },
}

impl CxlFieldScope {
    /// A stable, user-facing label for diagnostics.
    pub fn label(&self) -> String {
        match self {
            Self::TopLevel => "top-level pipeline".to_string(),
            Self::CompositionBody { composition } => {
                format!("composition body `{}`", composition.display())
            }
        }
    }
}

/// One structurally admitted executable CXL source.
///
/// Instances can only be produced by [`PipelineNode::visit_cxl_fields`], so
/// ordinary descriptions, paths, messages, notes, templates, options, and
/// composition resource strings cannot cross the YAML-to-CXL trust boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CxlBearingField {
    /// Exact authored CXL source text.
    pub source: String,
    /// Node that owns the field.
    pub node_name: String,
    /// Stable config path within the owning node.
    pub surface: String,
    /// YAML span of the field, or the owning node for legacy string fields.
    pub authored_span: crate::yaml::Span,
    /// Top-level or composition-body origin.
    pub scope: CxlFieldScope,
}

// ---------------------------------------------------------------------
// Custom Deserialize impl for PipelineNode (pre-C.1)
//
// The visitor reads map entries one-at-a-time, looking for the `type:`
// discriminator. Entries encountered before `type:` (the non-canonical
// key order case) are buffered as `(String, serde_value::Value)` pairs
// — spans on those specific entries are unavoidably lost during the
// buffer step, but the canonical YAML convention (used by every fixture
// in this codebase) places `type:` first, so no buffering happens in
// practice and every entry's span survives.
//
// Once `type:` is known, a `DispatchMapAccess` replays buffered entries
// first (from the lossy buffer), then drains the remaining `MapAccess`
// (preserving spans for those). The per-variant payload struct is
// deserialized via `MapAccessDeserializer` over this replaying adapter —
// and because the remaining drain stays inside serde-saphyr's native
// driver, `Spanned<T>` fields (notably `Spanned<NodeInput>` at all three
// header-input positions) capture real locations end-to-end.
//
// Spike validation lives in
// `yaml::tests::test_spanned_survives_mapaccess_deserializer_dispatch` and
// `yaml::tests::test_spanned_at_indexmap_value_position_captures_real_spans`.
// ---------------------------------------------------------------------

impl<'de> Deserialize<'de> for PipelineNode {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct PipelineNodeVisitor;

        /// A MapAccess adapter that first yields buffered
        /// `(String, serde_json::Value)` pairs, then drains an
        /// underlying `MapAccess`. Used to implement the look-ahead for
        /// `type:` dispatch without losing spans on the post-`type:`
        /// tail. `serde_json::Value` is used for the pre-`type:` buffer
        /// because it is already a workspace dep and sufficient for
        /// config-time YAML scalars/maps; spans on those buffered
        /// entries are unavoidably lost (the ONLY span loss this
        /// refactor leaves behind, and only when users place non-
        /// canonical keys before `type:`).
        struct DispatchMapAccess<A> {
            buffered: std::vec::IntoIter<(String, serde_json::Value)>,
            tail: A,
            /// Set during a `next_key_seed` call that yielded a
            /// buffered key, so the follow-up `next_value_seed` can
            /// consume the pre-pulled Value.
            pending_value: Option<serde_json::Value>,
        }

        impl<'de, A> MapAccess<'de> for DispatchMapAccess<A>
        where
            A: MapAccess<'de>,
        {
            type Error = A::Error;

            fn next_key_seed<K>(&mut self, seed: K) -> Result<Option<K::Value>, Self::Error>
            where
                K: de::DeserializeSeed<'de>,
            {
                if let Some((key, value)) = self.buffered.next() {
                    self.pending_value = Some(value);
                    let key_de = serde::de::IntoDeserializer::<A::Error>::into_deserializer(key);
                    return seed.deserialize(key_de).map(Some);
                }
                self.tail.next_key_seed(seed)
            }

            fn next_value_seed<V>(&mut self, seed: V) -> Result<V::Value, Self::Error>
            where
                V: de::DeserializeSeed<'de>,
            {
                if let Some(value) = self.pending_value.take() {
                    // serde_json::Value implements Deserializer; route
                    // through an Error-adapting bridge so the seed
                    // error type matches `A::Error`.
                    return seed
                        .deserialize(value.into_deserializer())
                        .map_err(|e: serde_json::Error| de::Error::custom(e.to_string()));
                }
                self.tail.next_value_seed(seed)
            }

            fn size_hint(&self) -> Option<usize> {
                let hint = self.tail.size_hint().unwrap_or(0);
                Some(self.buffered.len() + hint)
            }
        }

        impl<'de> Visitor<'de> for PipelineNodeVisitor {
            type Value = PipelineNode;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str(
                    "a pipeline node mapping with a 'type' field and variant-specific fields",
                )
            }

            fn visit_map<A>(self, mut map: A) -> Result<PipelineNode, A::Error>
            where
                A: MapAccess<'de>,
            {
                // Look-ahead: read keys until we find `type:`. Any
                // entries that come first are buffered (lossy for
                // spans on just those entries) so we can replay them
                // after dispatch. Canonical fixtures put `type:` first,
                // so in practice nothing is buffered.
                let mut buffered: Vec<(String, serde_json::Value)> = Vec::new();
                let type_tag: String = loop {
                    let key: Option<String> = map.next_key()?;
                    match key {
                        Some(k) if k == "type" => break map.next_value::<String>()?,
                        Some(k) => {
                            let value: serde_json::Value = map.next_value()?;
                            buffered.push((k, value));
                        }
                        None => {
                            return Err(de::Error::custom(
                                "pipeline node must have a 'type' field",
                            ));
                        }
                    }
                };

                // Now build a replaying MapAccess: buffered entries
                // first (span-lossy), then the remaining tail (native
                // saphyr, span-preserving).
                let dispatch = DispatchMapAccess {
                    buffered: buffered.into_iter(),
                    tail: map,
                    pending_value: None,
                };

                // Dispatch each `type:` tag to a dedicated variant
                // payload struct. `MapAccessDeserializer` drives
                // struct deserialization; where the fields come from
                // the tail (i.e. authored after `type:`), spans survive
                // because the deserialization stays inside the native
                // saphyr driver.
                match type_tag.as_str() {
                    "source" => {
                        let payload = SourcePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Source { header, config })
                    }
                    "transform" => {
                        let payload = TransformPayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Transform { header, config })
                    }
                    "aggregate" => {
                        let payload = AggregatePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Aggregate { header, config })
                    }
                    "route" => {
                        let payload = RoutePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Route { header, config })
                    }
                    "merge" => {
                        let payload = MergePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Merge { header, config })
                    }
                    "combine" => {
                        let payload = CombinePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Combine { header, config })
                    }
                    "output" => {
                        let entry = clinker_core_types::diagnostic::registry_entry("E376")
                            .ok_or_else(|| {
                                de::Error::custom(
                                    "internal error: reserved E376 diagnostic is missing",
                                )
                            })?;
                        Err(de::Error::custom(format!(
                            "{}: {}. Correction: {}",
                            entry.code, entry.meaning, entry.correction
                        )))
                    }
                    "sink" => {
                        let payload = SinkPayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Sink { header, config })
                    }
                    "reshape" => {
                        let payload = ReshapePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Reshape { header, config })
                    }
                    "cull" => {
                        let payload = CullPayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Cull { header, config })
                    }
                    "envelope" => {
                        let payload = EnvelopePayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        let (header, config) = payload.into_variant_parts();
                        Ok(PipelineNode::Envelope { header, config })
                    }
                    "composition" => {
                        let payload = CompositionPayload::deserialize(
                            de::value::MapAccessDeserializer::new(dispatch),
                        )?;
                        payload.into_node().map_err(de::Error::custom)
                    }
                    other => Err(de::Error::unknown_variant(
                        other,
                        &[
                            "source",
                            "transform",
                            "aggregate",
                            "route",
                            "merge",
                            "combine",
                            "sink",
                            "reshape",
                            "cull",
                            "envelope",
                            "composition",
                        ],
                    )),
                }
            }
        }

        deserializer.deserialize_map(PipelineNodeVisitor)
    }
}

// Per-variant payload structs. Each enumerates every post-`type:` YAML
// key explicitly — no `#[serde(flatten)]`, because flatten + the
// type-erased Content buffer it requires would destroy `Spanned<T>`
// field-level locations inside the header structs (the bug C.0.1a's
// two-pass dispatch was originally meant to work around). Enumerating
// each field explicitly keeps the per-field path through serde-saphyr's
// native driver, preserving spans end-to-end.
//
// Each payload struct uses `#[serde(deny_unknown_fields)]` so typos in
// a variant's top-level fields surface as serde errors that name the
// offending field (the C.0.1a wording contract).
//
// The payload structs are then rebuilt into the variant's canonical
// `(header, config)` shape in the Visitor above.

// ---- Source ----------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SourcePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    config: SourceBody,
}

impl SourcePayload {
    fn into_variant_parts(self) -> (SourceHeader, SourceBody) {
        (
            SourceHeader {
                name: self.name,
                description: self.description,
                notes: self.notes,
            },
            self.config,
        )
    }
}

// ---- Transform / Aggregate / Route / Sink (consumer NodeHeader) ----

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct TransformPayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: TransformBody,
}

impl TransformPayload {
    fn into_variant_parts(self) -> (NodeHeader, TransformBody) {
        (
            NodeHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AggregatePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: AggregateBody,
}

impl AggregatePayload {
    fn into_variant_parts(self) -> (NodeHeader, AggregateBody) {
        (
            NodeHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RoutePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: RouteBody,
}

impl RoutePayload {
    fn into_variant_parts(self) -> (NodeHeader, RouteBody) {
        (
            NodeHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SinkPayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: SinkBody,
}

impl SinkPayload {
    fn into_variant_parts(self) -> (NodeHeader, SinkBody) {
        (
            NodeHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

// ---- Reshape ---------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReshapePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: ReshapeBody,
}

impl ReshapePayload {
    fn into_variant_parts(self) -> (NodeHeader, ReshapeBody) {
        (
            NodeHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

// ---- Cull ------------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CullPayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: CullBody,
}

impl CullPayload {
    fn into_variant_parts(self) -> (NodeHeader, CullBody) {
        (
            NodeHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

// ---- Envelope --------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EnvelopePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    body: crate::yaml::Spanned<crate::config::node_header::NodeInput>,
    #[serde(default)]
    header: Option<crate::yaml::Spanned<crate::config::node_header::NodeInput>>,
    #[serde(default)]
    trailer: Option<crate::yaml::Spanned<crate::config::node_header::NodeInput>>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: EnvelopeBody,
}

impl EnvelopePayload {
    fn into_variant_parts(self) -> (EnvelopeHeader, EnvelopeBody) {
        (
            EnvelopeHeader {
                name: self.name,
                description: self.description,
                body: self.body,
                header: self.header,
                trailer: self.trailer,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

// ---- Merge -----------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct MergePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    inputs: Vec<crate::yaml::Spanned<crate::config::node_header::NodeInput>>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    /// Optional on Merge — defaults to an empty `MergeBody`.
    #[serde(default)]
    config: Option<MergeBody>,
}

impl MergePayload {
    fn into_variant_parts(self) -> (MergeHeader, MergeBody) {
        (
            MergeHeader {
                name: self.name,
                description: self.description,
                inputs: self.inputs,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config.unwrap_or_default(),
        )
    }
}

// ---- Combine ---------------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CombinePayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    input: IndexMap<String, crate::yaml::Spanned<crate::config::node_header::NodeInput>>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    config: CombineBody,
}

impl CombinePayload {
    fn into_variant_parts(self) -> (CombineHeader, CombineBody) {
        (
            CombineHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            self.config,
        )
    }
}

// ---- Composition -----------------------------------------------------

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CompositionPayload {
    name: String,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    input: Option<crate::yaml::Spanned<crate::config::node_header::NodeInput>>,
    #[serde(default, rename = "_notes")]
    notes: Option<serde_json::Value>,
    #[serde(default)]
    field_roles: IndexMap<String, clinker_format::FieldRole>,
    #[serde(rename = "use")]
    r#use: PathBuf,
    #[serde(default)]
    alias: Option<crate::yaml::Spanned<serde_json::Value>>,
    #[serde(default)]
    inputs: IndexMap<String, String>,
    #[serde(default)]
    outputs: Option<crate::yaml::Spanned<serde_json::Value>>,
    #[serde(default)]
    config: IndexMap<String, serde_json::Value>,
    #[serde(default)]
    resources: IndexMap<String, ResourceBinding>,
}

impl CompositionPayload {
    fn into_node(self) -> Result<PipelineNode, String> {
        if let Some(alias) = self.alias {
            return Err(rejected_composition_call_field(
                "alias",
                alias.referenced.line() as u32,
                alias.referenced.column() as u32,
                "replace `alias: <namespace>` with `name: <namespace>` on this composition node; `add.alias` remains valid only inside an overlay `add` operation",
            ));
        }
        if let Some(outputs) = self.outputs {
            return Err(rejected_composition_call_field(
                "outputs",
                outputs.referenced.line() as u32,
                outputs.referenced.column() as u32,
                "declare the port under `_compose.outputs`, then reference it downstream as `<composition-node-name>.<port>`",
            ));
        }
        Ok(PipelineNode::Composition {
            header: CompositionHeader {
                name: self.name,
                description: self.description,
                input: self.input,
                notes: self.notes,
                field_roles: self.field_roles,
            },
            r#use: self.r#use,
            inputs: self.inputs,
            config: self.config,
            resources: self.resources,
            body: crate::plan::composition_body::CompositionBodyId::default(),
        })
    }
}

fn rejected_composition_call_field(
    field: &str,
    line: u32,
    column: u32,
    correction: &str,
) -> String {
    let span = if line == 0 {
        DiagnosticSpan::SYNTHETIC
    } else {
        DiagnosticSpan::line_only(line)
    };
    let diagnostic = Diagnostic::error(
        "E377",
        format!(
            "ordinary composition call field `{field}:` is rejected because it previously parsed without affecting planning or execution"
        ),
        LabeledSpan::primary(span, format!("remove `{field}:`")),
    )
    .with_help(correction);
    let authored = if line == 0 {
        String::new()
    } else if column == 0 {
        format!(" at line {line}")
    } else {
        format!(" at line {line}, column {column}")
    };
    format!(
        "[{}] {}{authored}; help: {}",
        diagnostic.code,
        diagnostic.message,
        diagnostic.help.as_deref().unwrap_or(correction)
    )
}

impl PipelineNode {
    /// Visit every authored field that the compiler or runtime interprets as
    /// CXL, in stable configuration order.
    ///
    /// This exhaustive match is the sole structural admission boundary for
    /// module-root discovery. `fallback_span` is used for the one legacy CXL
    /// surface still represented as a plain string (validation checks); all
    /// [`CxlSource`] fields retain their own authored span.
    pub fn visit_cxl_fields(
        &self,
        scope: CxlFieldScope,
        fallback_span: crate::yaml::Span,
        visitor: &mut impl FnMut(CxlBearingField),
    ) {
        let node_name = self.name().to_string();
        let mut emit = |source: &str, surface: String, span: crate::yaml::Span| {
            visitor(CxlBearingField {
                source: source.to_string(),
                node_name: node_name.clone(),
                surface,
                authored_span: span,
                scope: scope.clone(),
            });
        };

        match self {
            PipelineNode::Transform { config, .. } => {
                emit(
                    &config.cxl.source,
                    "config.cxl".to_string(),
                    config.cxl.span,
                );
                if let Some(validations) = &config.validations {
                    for (index, validation) in validations.iter().enumerate() {
                        emit(
                            &validation.check,
                            format!("config.validations[{index}].check"),
                            fallback_span,
                        );
                    }
                }
                if let Some(directives) = &config.log {
                    for (index, directive) in directives.iter().enumerate() {
                        if let Some(condition) = &directive.condition {
                            emit(
                                &condition.source,
                                format!("config.log[{index}].condition"),
                                condition.span,
                            );
                        }
                    }
                }
            }
            PipelineNode::Aggregate { config, .. } => {
                emit(
                    &config.cxl.source,
                    "config.cxl".to_string(),
                    config.cxl.span,
                );
            }
            PipelineNode::Route { config, .. } => {
                for (branch, condition) in &config.conditions {
                    emit(
                        &condition.source,
                        format!("config.conditions.{branch}"),
                        condition.span,
                    );
                }
            }
            PipelineNode::Combine { config, .. } => {
                emit(
                    &config.where_expr.source,
                    "config.where".to_string(),
                    config.where_expr.span,
                );
                emit(
                    &config.cxl.source,
                    "config.cxl".to_string(),
                    config.cxl.span,
                );
            }
            PipelineNode::Envelope { config, .. } => {
                for (section, fields) in &config.header {
                    for (field, source) in fields {
                        emit(
                            &source.source,
                            format!("config.header.{section}.{field}"),
                            source.span,
                        );
                    }
                }
                for (section, fields) in &config.footer {
                    for (field, source) in fields {
                        emit(
                            &source.source,
                            format!("config.footer.{section}.{field}"),
                            source.span,
                        );
                    }
                }
            }
            PipelineNode::Reshape { config, .. } => {
                for (rule_index, rule) in config.rules.iter().enumerate() {
                    emit(
                        &rule.when.source,
                        format!("config.rules[{rule_index}].when"),
                        rule.when.span,
                    );
                    if let Some(mutate) = &rule.mutate {
                        for (field, source) in &mutate.set {
                            emit(
                                &source.source,
                                format!("config.rules[{rule_index}].mutate.set.{field}"),
                                source.span,
                            );
                        }
                    }
                    if let Some(synthesize) = &rule.synthesize {
                        for (field, source) in &synthesize.overrides {
                            emit(
                                &source.source,
                                format!("config.rules[{rule_index}].synthesize.overrides.{field}"),
                                source.span,
                            );
                        }
                    }
                }
            }
            PipelineNode::Cull { config, .. } => {
                for (rule_index, rule) in config.rules.iter().enumerate() {
                    emit(
                        &rule.drop_group_when.source,
                        format!("config.rules[{rule_index}].drop_group_when"),
                        rule.drop_group_when.span,
                    );
                }
            }
            PipelineNode::Source { .. }
            | PipelineNode::Merge { .. }
            | PipelineNode::Sink { .. }
            | PipelineNode::Composition { .. } => {}
        }
    }

    /// The author-given node name (from the variant's header).
    pub fn name(&self) -> &str {
        match self {
            PipelineNode::Source { header, .. } => &header.name,
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Sink { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. } => &header.name,
            PipelineNode::Composition { header, .. } => &header.name,
            PipelineNode::Merge { header, .. } => &header.name,
            PipelineNode::Combine { header, .. } => &header.name,
            PipelineNode::Envelope { header, .. } => &header.name,
        }
    }

    /// Explicit field roles for profiling this stage. Resolve these once
    /// per schema, outside the row path. Lineage inheritance is separate.
    pub fn field_roles(&self) -> std::collections::BTreeMap<String, clinker_format::FieldRole> {
        let roles = match self {
            Self::Source { config, .. } => return config.schema.field_roles(),
            Self::Transform { header, .. }
            | Self::Aggregate { header, .. }
            | Self::Route { header, .. }
            | Self::Sink { header, .. }
            | Self::Reshape { header, .. }
            | Self::Cull { header, .. } => &header.field_roles,
            Self::Merge { header, .. } => &header.field_roles,
            Self::Combine { header, .. } => &header.field_roles,
            Self::Envelope { header, .. } => &header.field_roles,
            Self::Composition { header, .. } => &header.field_roles,
        };
        roles
            .iter()
            .map(|(field, role)| (field.clone(), *role))
            .collect()
    }

    /// Name of the upstream consumer-side input, when the variant has
    /// exactly one. Returns `None` for `Source` (no input), `Merge`
    /// and `Combine` (multiple inputs — caller must walk them
    /// individually), and `Composition` when `input:` is omitted.
    pub fn input_node_name(&self) -> Option<&str> {
        match self {
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Sink { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. } => Some(header.input.value.name()),
            PipelineNode::Composition { header, .. } => {
                header.input.as_ref().map(|i| i.value.name())
            }
            PipelineNode::Source { .. }
            | PipelineNode::Merge { .. }
            | PipelineNode::Combine { .. }
            | PipelineNode::Envelope { .. } => None,
        }
    }

    /// Names of every node this variant declares as a direct upstream
    /// input, in declaration order. Each entry is the producer's node
    /// name with any `.port` suffix stripped (the connectivity target,
    /// not the branch qualifier).
    ///
    /// `Source` has no inputs and yields an empty vector. The
    /// single-input consumer variants (`Transform`, `Aggregate`,
    /// `Route`, `Sink`, `Reshape`, `Cull`) yield their one `input:`.
    /// `Composition` yields its named `inputs:` values (stripped of any
    /// `.port` suffix), ignoring the optional `header.input`. The
    /// multi-input variants yield each entry of their input collection:
    /// `Merge` walks its ordered `inputs:` list, `Combine` walks its
    /// named `input:` map in insertion order.
    ///
    /// This is the connectivity view shared by the DAG-edge, cycle,
    /// self-loop, and source-reachability walks; it intentionally drops
    /// the per-input span and the Combine qualifier — callers needing
    /// those match the variant directly.
    pub fn direct_input_names(&self) -> Vec<&str> {
        match self {
            PipelineNode::Source { .. } => Vec::new(),
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Sink { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. } => vec![header.input.value.name()],
            PipelineNode::Composition { inputs, .. } => inputs
                .values()
                .map(|upstream| upstream.split('.').next().unwrap_or(upstream))
                .collect(),
            PipelineNode::Merge { header, .. } => {
                header.inputs.iter().map(|i| i.value.name()).collect()
            }
            PipelineNode::Combine { header, .. } => {
                header.input.values().map(|i| i.value.name()).collect()
            }
            // Body first so a lineage walk picks the body spine; the optional
            // header / trailer ports follow when wired (skipped when unset).
            PipelineNode::Envelope { header, .. } => {
                let mut inputs = vec![header.body.value.name()];
                inputs.extend(header.header.iter().map(|i| i.value.name()));
                inputs.extend(header.trailer.iter().map(|i| i.value.name()));
                inputs
            }
        }
    }

    /// Whether this variant carries a user-authored CXL body whose
    /// statements can read scoped variables (`$pipeline.*` / `$source.*`
    /// / `$record.*`). True for `Transform`, `Aggregate`, and `Combine`
    /// — the three variants whose `cxl:` source the read-after-write and
    /// post-merge-source-read validators walk for scope reads.
    ///
    /// `Route` and `Source` carry typed programs too, but those are
    /// engine-synthesized (an empty Route predicate program, a synthetic
    /// Source schema program) and never hold author scope reads, so they
    /// are excluded.
    pub fn reads_scope_vars_in_cxl(&self) -> bool {
        matches!(
            self,
            PipelineNode::Transform { .. }
                | PipelineNode::Aggregate { .. }
                | PipelineNode::Combine { .. }
        )
    }

    /// String tag of the variant for display.
    pub fn type_tag(&self) -> &'static str {
        match self {
            PipelineNode::Source { .. } => "source",
            PipelineNode::Transform { .. } => "transform",
            PipelineNode::Aggregate { .. } => "aggregate",
            PipelineNode::Route { .. } => "route",
            PipelineNode::Merge { .. } => "merge",
            PipelineNode::Combine { .. } => "combine",
            PipelineNode::Sink { .. } => "sink",
            PipelineNode::Reshape { .. } => "reshape",
            PipelineNode::Cull { .. } => "cull",
            PipelineNode::Envelope { .. } => "envelope",
            PipelineNode::Composition { .. } => "composition",
        }
    }

    /// The single upstream input reference for the single-input consumer
    /// variants (`Transform`, `Aggregate`, `Route`, `Sink`, `Reshape`,
    /// `Cull`, and `Composition` when `input:` is set). Returns `None` for
    /// `Source` (no input), `Composition` with omitted `input:`, and for
    /// the multi-input / multi-port variants (`Merge`, `Combine`, `Envelope`),
    /// whose wiring the caller must walk explicitly through their own input
    /// collections.
    ///
    /// This is the read counterpart to [`PipelineNode::set_primary_input`];
    /// the overlay op engine uses the pair to splice a stage into a linear
    /// edge without disturbing the input's original span.
    pub fn primary_input(&self) -> Option<&crate::config::node_header::NodeInput> {
        match self {
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Sink { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. } => Some(&header.input.value),
            PipelineNode::Composition { header, .. } => header.input.as_ref().map(|i| &i.value),
            PipelineNode::Source { .. }
            | PipelineNode::Merge { .. }
            | PipelineNode::Combine { .. }
            | PipelineNode::Envelope { .. } => None,
        }
    }

    /// Repoint the single upstream input of a single-input consumer variant,
    /// preserving the field's existing span. Returns `true` when the input was
    /// set; returns `false` (leaving the node unchanged) for variants without
    /// exactly one primary input — `Source`, `Merge`, `Combine`, `Envelope`,
    /// and `Composition` with omitted `input:` — whose wiring must be edited
    /// through their own multi-input collections instead.
    pub fn set_primary_input(&mut self, input: crate::config::node_header::NodeInput) -> bool {
        match self {
            PipelineNode::Transform { header, .. }
            | PipelineNode::Aggregate { header, .. }
            | PipelineNode::Route { header, .. }
            | PipelineNode::Sink { header, .. }
            | PipelineNode::Reshape { header, .. }
            | PipelineNode::Cull { header, .. } => {
                header.input.value = input;
                true
            }
            PipelineNode::Composition { header, .. } => {
                if let Some(existing) = header.input.as_mut() {
                    existing.value = input;
                    true
                } else {
                    false
                }
            }
            PipelineNode::Source { .. }
            | PipelineNode::Merge { .. }
            | PipelineNode::Combine { .. }
            | PipelineNode::Envelope { .. } => false,
        }
    }

    /// Replace the node's primary CXL body source, returning `true` when the
    /// variant carries one and `false` (leaving the node unchanged) otherwise.
    ///
    /// True for the three variants whose body exposes a primary `cxl:` field —
    /// `Transform`, `Aggregate`, and `Combine` (mirroring
    /// [`PipelineNode::reads_scope_vars_in_cxl`]). This is the mutation the
    /// overlay op engine's `set config.cxl` uses to replace a stage's logic
    /// wholesale; the supplied [`CxlSource`] carries the op's span so a later
    /// typecheck error anchors to the override, not the base pipeline. Every
    /// other variant (`Source`, `Route`, `Merge`, `Sink`, `Reshape`, `Cull`,
    /// `Envelope`, `Composition`) has no single primary `cxl:` field and is
    /// left unchanged.
    pub fn set_primary_cxl(&mut self, cxl: CxlSource) -> bool {
        match self {
            PipelineNode::Transform { config, .. } => {
                config.cxl = cxl;
                true
            }
            PipelineNode::Aggregate { config, .. } => {
                config.cxl = cxl;
                true
            }
            PipelineNode::Combine { config, .. } => {
                config.cxl = cxl;
                true
            }
            PipelineNode::Source { .. }
            | PipelineNode::Route { .. }
            | PipelineNode::Merge { .. }
            | PipelineNode::Sink { .. }
            | PipelineNode::Reshape { .. }
            | PipelineNode::Cull { .. }
            | PipelineNode::Envelope { .. }
            | PipelineNode::Composition { .. } => false,
        }
    }
}

// ---------------------------------------------------------------------
// Per-variant body structs (`*Body` family)
//
// The parse-time shape for the `nodes:` YAML taxonomy. These are the
// operator-facing config types; they carry the format, mapping, CXL
// source, etc. that the executor consumes.
// ---------------------------------------------------------------------

/// Source variant body. Wraps the existing source-format configuration
/// (formats, sort orders) — see `crate::config::SourceConfig` — and
/// carries a **required** `schema:` declaration of the source's
/// top-level columns with their CXL types. The schema drives
/// compile-time CXL typechecking in
/// [`crate::config::PipelineConfig::compile`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceBody {
    /// Composition resource slot that supplies this Source's external target.
    ///
    /// This field is valid only on a Source authored inside a composition
    /// body. The enclosing `_compose.resources_schema` must declare the slot,
    /// and each call site must bind it through `resources:`. Top-level Sources
    /// continue to use exactly one direct file matcher until they gain a
    /// separately designed binding surface.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resource: Option<crate::yaml::Spanned<String>>,
    /// The source's unified schema. Required — missing this field is a
    /// serde parse error routed to E201 via the diagnostic layer. A
    /// [`SourceSchema`](clinker_format::SourceSchema) carrying the declared
    /// single-record columns, a discriminator-driven multi-record layout, an
    /// engine-generated positional schema, or an external `.schema.yaml` file
    /// path. It drives BOTH compile-time CXL typechecking and byte-level
    /// parsing — one declaration, no separate `format_schema:`.
    pub schema: crate::config::SourceSchema,
    /// Per-source correlation key. When set, widens this source's
    /// schema with one `$ck.<field>` shadow column per listed field
    /// and triggers grouped DLQ for records sharing the key value.
    /// Independent per source — multi-source pipelines declare CK on
    /// each source separately (a missing field declaration means that
    /// source has no CK and DLQs per-record).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_key: Option<crate::config::CorrelationKey>,
    /// Policy for fields the reader discovers in input records that
    /// the declared `schema:` does not name. Default `auto_widen` with
    /// `probe_records: 1024`, `max_widened_fields: 256`,
    /// `on_late_unmapped: drop`. See [`OnUnmapped`] for the design
    /// rationale and citations.
    #[serde(default)]
    pub on_unmapped: OnUnmapped,
    #[serde(flatten)]
    pub source: crate::config::SourceConfig,
}

/// Policy for fields a reader discovers in an input record that the
/// declared `schema:` does not name.
///
/// - **`auto_widen`** (default): per-Source sidecar absorber column
///   `$widened` is appended to the source's plan-time schema (engine-
///   stamped, so the typechecker is blind to its contents — CXL
///   expressions cannot read or write it). Each input record's keys
///   that are not in the declaration land in a `Value::Map` payload
///   on that slot. The Sink node opts the contents back into
///   top-level columns via `include_unmapped: true` (the default).
///   Pattern precedent:
///   Databricks Auto Loader's `_rescued_data` (single sidecar JSON
///   column for unmatched fields) and ClickHouse's `JSON` data type
///   (single typed column absorbing arbitrary structure).
/// - **`drop`**: silently strip undeclared fields at read time.
///   Matches Snowflake's `MATCH_BY_COLUMN_NAME` with
///   `ERROR_ON_COLUMN_COUNT_MISMATCH=FALSE` and dbt's
///   `on_schema_change=ignore`.
/// - **`reject`**: fail the source on the first record carrying an
///   undeclared field. Strict; matches dlt's `freeze` mode and
///   Iceberg's column-ID-mismatch behavior.
///
/// YAML accepts the discriminated form. Omission of the field uses
/// `Default::default()` — `auto_widen`. The sidecar absorber design
/// avoids the silent-loss bug class documented across the schema-
/// drift literature (Polars #23190, Spark `mergeSchema`, Auto Loader
/// `_rescued_data` introduction): the runtime view never drifts from
/// the planner view because the planner already accounts for the
/// `$widened` slot.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum OnUnmapped {
    /// Sidecar absorber. Plan-time schema gains a `$widened` engine-
    /// stamped column carrying `Value::Map` of undeclared input
    /// fields per record.
    #[default]
    AutoWiden,
    /// Fail the source on any undeclared field. Use when input shape is
    /// a hard contract (regulated data, partner integration with a
    /// frozen schema).
    Reject,
    /// Silently strip undeclared fields at read time. Fields not in the
    /// declared schema do not reach the record.
    Drop,
}

impl OnUnmapped {
    /// Stable identifier for diagnostics and metrics.
    pub fn mode_name(&self) -> &'static str {
        match self {
            OnUnmapped::AutoWiden => "auto_widen",
            OnUnmapped::Reject => "reject",
            OnUnmapped::Drop => "drop",
        }
    }

    /// Whether this mode reserves the `$widened` sidecar slot on the
    /// source's plan-time schema. Only `AutoWiden` does.
    pub fn reserves_widened_sidecar(&self) -> bool {
        matches!(self, OnUnmapped::AutoWiden)
    }
}

/// Stable column name for the `auto_widen` sidecar absorber slot.
pub const WIDENED_SIDECAR_COLUMN: &str = "$widened";

/// Stable column name for the per-record source-file lineage stamp.
/// Every Source's bound schema carries one such tail-appended slot;
/// the dispatcher's Source arm stamps the originating file Arc at
/// ingest so `$source.file` / `$source.path` resolve per-record through
/// merges instead of via an external row-keyed array.
pub const SOURCE_FILE_COLUMN: &str = "$source.file";

/// Stable column name for the decoded physical row a source rejection
/// captures. Every source-rejection schema carries it after the reader
/// columns: Null for a declared-type failure, the raw row for an undeclared
/// discriminator or a fan-out ceiling breach. It is a dead-letter user column,
/// so the compiled DLQ header admits it wherever a Source can reject.
pub const SOURCE_RAW_RECORD_COLUMN: &str = "_cxl_dlq_source_record";

/// Stable column name for the per-record Source-node identity stamp.
/// Every Source's bound schema carries one such tail-appended slot;
/// ingest stamps a shared `Arc<str>` of the originating Source's name
/// so `$source.name` resolves per-record through merges — the case
/// schema identity alone cannot answer when peer Sources share a
/// column shape (the silent-corruption topology at the root of #47).
pub const SOURCE_NAME_COLUMN: &str = "$source.name";

/// Stable column name for the per-record delay-corrected event-time
/// stamp. Every Source's bound schema carries this tail-appended slot;
/// ingest stamps an `i64`-nanoseconds value derived from the source's
/// declared `WatermarkConfig.column` (with `delay` already subtracted),
/// or `Value::Null` when the source has no watermark declaration or the
/// per-record value did not parse. Read by the time-windowed aggregate
/// operator (https://github.com/rustpunk/clinker/issues/61) to assign
/// each record to its window(s) — the unified per-record event-time
/// column across heterogeneous sources whose declared event-time
/// column names may differ.
pub const SOURCE_EVENT_TIME_COLUMN: &str = "$source.event_time";

/// Transform variant body. The new shape: a mandatory `cxl:` field
/// carrying the CXL source as a `CxlSource` (so it captures its YAML
/// span where serde-saphyr can deliver one), plus the row-level
/// transform's optional sidebars.
///
/// The `analytic_window` field is the transform-level per-row window
/// spec. The CXL `$window.*` namespace is unrelated and is preserved
/// unchanged in the cxl crate.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransformBody {
    pub cxl: CxlSource,
    /// The transform-level analytic-window spec. Distinct from the
    /// CXL `$window.*` runtime binding, which is orthogonal.
    #[serde(default)]
    pub analytic_window: Option<AnalyticWindowSpec>,
    #[serde(
        default,
        deserialize_with = "crate::config::transform::deserialize_log_directives"
    )]
    pub log: Option<Vec<crate::config::LogDirective>>,
    #[serde(default)]
    pub validations: Option<Vec<crate::config::ValidationEntry>>,
    /// Producer-declared scoped variables this transform writes. Each
    /// entry's `name` becomes addressable downstream as
    /// `$<scope>.<name>`. The transform's CXL writes via
    /// `emit $<scope>.<name> = <expr>`. Empty list means the transform
    /// writes no scoped vars.
    #[serde(default)]
    pub declares: Vec<DeclareEntry>,
    /// `phase: init` runs the transform (and its transitive ancestors)
    /// to completion before any runtime-phase node sees a record. Used
    /// for pre-runtime population of `$pipeline.*` / `$source.*`
    /// values from a config source. Default is `Runtime`.
    #[serde(default)]
    pub phase: Phase,
    /// Cap on records produced per input by `emit each` fan-out blocks
    /// inside this transform's CXL body. When a per-record evaluation
    /// would exceed this count, the originating record is routed to
    /// DLQ with category `ExpansionLimitExceeded` rather than emit a
    /// truncated or unbounded fan-out. Default 10_000.
    #[serde(default = "default_max_expansion")]
    pub max_expansion: u64,
    /// Per-Transform override of `pipeline.batch_size` for this stage's
    /// streaming inter-stage handoff. `None` (omitted) inherits the
    /// pipeline-level value (or its default). An explicit `0` is rejected
    /// at config validation, matching the pipeline-level knob.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
}

fn default_max_expansion() -> u64 {
    10_000
}

/// One declaration of a producer-written scoped variable.
///
/// Lives on a Transform's `config.declares:` list. Each entry names a
/// scoped variable the transform's CXL writes via
/// `emit $<scope>.<name> = ...`, with the type the registry will hold
/// and an optional default for reads that fire before the writer
/// (typical case: an init-phase reader of a value the runtime walk
/// hasn't reached yet).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DeclareEntry {
    pub name: String,
    pub scope: VarScope,
    #[serde(rename = "type")]
    pub var_type: crate::config::ScopedVarType,
    #[serde(default)]
    pub default: Option<serde_json::Value>,
}

/// Miss handling for combine: how a driver record with no matching
/// build-side records is treated.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum OnMiss {
    /// Build-side fields resolve to null. Driver record is still emitted.
    #[default]
    NullFields,
    /// Driver record is silently skipped (not emitted).
    Skip,
    /// Pipeline errors on the first unmatched driver record.
    Error,
}

/// Match cardinality for combine enrichment.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum MatchMode {
    /// Return the first matching row (scalar enrichment, 1:1).
    #[default]
    First,
    /// Return all matching rows (fan-out, 1:N).
    All,
    /// Aggregate all matches into Value::Array. Empty array on miss.
    /// Per-group limit of 10K entries.
    Collect,
}

/// Event-time window declaration attached to an `Aggregate`. Distinct
/// from the positional analytic window on `Transform`: that one slices
/// records by ordinal position (lag / lead / sum_window); this one
/// assigns each record to one or more event-time buckets, driving the
/// close-decision against `min_across_sources`.
///
/// YAML form is externally tagged — the kind is the single map key:
///
/// ```yaml
/// time_window:
///   tumbling: { size: 1h }
///   # OR
///   hopping:  { size: 1h, slide: 5m }
///   # OR
///   session:  { gap: 5m }
/// ```
///
/// Mirrors Flink SQL Window TVF (TUMBLE / HOP / SESSION), Spark
/// Structured Streaming (window / session_window), and Beam
/// (FixedWindows / SlidingWindows / Sessions).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, rename_all = "snake_case")]
pub enum TimeWindowSpec {
    /// Non-overlapping fixed-size windows. Each record lands in exactly
    /// one window: `[floor(t / size) * size, floor(t / size) * size + size)`.
    Tumbling {
        #[serde(deserialize_with = "deserialize_duration_required")]
        #[serde(serialize_with = "serialize_duration_required")]
        size: std::time::Duration,
    },
    /// Overlapping fixed-size windows advanced by `slide`. Each record
    /// lands in up to `ceil(size / slide)` windows. `slide < size`
    /// produces overlap; `slide == size` degenerates to tumbling;
    /// `slide > size` produces gaps (records may fall in zero windows).
    Hopping {
        #[serde(deserialize_with = "deserialize_duration_required")]
        #[serde(serialize_with = "serialize_duration_required")]
        size: std::time::Duration,
        #[serde(deserialize_with = "deserialize_duration_required")]
        #[serde(serialize_with = "serialize_duration_required")]
        slide: std::time::Duration,
    },
    /// Per-key gap-bounded sessions. A new record extends its key's
    /// current session if its event-time is within `gap` of the
    /// session's last event-time; otherwise it starts a new session.
    /// A session closes once
    /// `min_across_sources >= last_event_time + gap + allowed_lateness`.
    Session {
        #[serde(deserialize_with = "deserialize_duration_required")]
        #[serde(serialize_with = "serialize_duration_required")]
        gap: std::time::Duration,
    },
}

fn deserialize_duration_required<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<std::time::Duration, D::Error> {
    use serde::Deserialize;
    let raw = String::deserialize(d)?;
    crate::config::parse_duration_with_suffix(&raw).ok_or_else(|| {
        serde::de::Error::custom(format!(
            "expected duration like \"500ms\"/\"30s\"/\"5m\"/\"2h\"/\"3d\"; got {raw:?}"
        ))
    })
}

fn serialize_duration_required<S: serde::Serializer>(
    v: &std::time::Duration,
    s: S,
) -> Result<S::Ok, S::Error> {
    // Round-trip as milliseconds — matches the duration writer used by
    // WatermarkConfig so a serialized pipeline reads back identically.
    s.serialize_str(&format!("{}ms", v.as_millis()))
}

/// Aggregate variant body. Peer to Transform (no longer nested).
///
/// Whether the engine routes this aggregate through retraction-aware
/// machinery is content-derived from `group_by` against the visible
/// upstream correlation-key set: aggregates whose `group_by` covers
/// every CK field flowing in stay on the strict-collateral two-phase
/// commit; aggregates that omit any visible CK field activate the
/// relaxed lattice and the five-phase commit. Authors do not configure
/// this — the engine inspects the configuration and selects the path.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AggregateBody {
    pub group_by: Vec<String>,
    pub cxl: CxlSource,
    #[serde(default)]
    pub strategy: crate::config::AggregateStrategyHint,
    /// Event-time window declaration. When set, the aggregate becomes
    /// a time-windowed operator: each record is assigned to its
    /// window(s) by `$source.event_time`, per-(group-by, window)
    /// state accumulates independently, and a window closes once
    /// `min_across_sources >= window_end + allowed_lateness`. Requires
    /// every upstream-reachable Source to declare `watermark.column`
    /// (enforced at plan time, E1xx).
    ///
    /// Absent (default): positional aggregate — all input reduces
    /// into the same group-by buckets and emits at end-of-input. No
    /// watermark dependency.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_window: Option<TimeWindowSpec>,
    /// Operator-side late-record tolerance. A window with `time_window`
    /// closes when `min_across_sources >= window_end + allowed_lateness`;
    /// records arriving after that route to the DLQ as `LateRecord`.
    /// Distinct from `WatermarkConfig.delay`, which is a source-system
    /// property and trails the source's effective watermark from its
    /// observed max event-time. `None` means no extra tolerance —
    /// windows close as soon as the watermark crosses their end.
    ///
    /// YAML form: same duration string as `WatermarkConfig.delay` /
    /// `idle_timeout`.
    #[serde(
        default,
        deserialize_with = "crate::config::pipeline_node::deserialize_optional_duration_body",
        serialize_with = "crate::config::pipeline_node::serialize_optional_duration_body",
        skip_serializing_if = "Option::is_none"
    )]
    pub allowed_lateness: Option<std::time::Duration>,
}

pub(crate) fn deserialize_optional_duration_body<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<Option<std::time::Duration>, D::Error> {
    use serde::Deserialize;
    let raw: Option<String> = Option::deserialize(d)?;
    raw.map(|s| {
        crate::config::parse_duration_with_suffix(&s).ok_or_else(|| {
            serde::de::Error::custom(format!(
                "expected duration like \"500ms\"/\"30s\"/\"5m\"/\"2h\"/\"3d\"; got {s:?}"
            ))
        })
    })
    .transpose()
}

pub(crate) fn serialize_optional_duration_body<S: serde::Serializer>(
    v: &Option<std::time::Duration>,
    s: S,
) -> Result<S::Ok, S::Error> {
    match v {
        Some(d) => s.serialize_str(&format!("{}ms", d.as_millis())),
        None => s.serialize_none(),
    }
}

/// Route variant body. `conditions:` is an [`IndexMap`] so that branch
/// declaration order is preserved — legacy `RouteConfig::branches` is a
/// `Vec<RouteBranch>` evaluated first-match-wins, and the unified
/// `nodes:` shape must honour the same ordering contract.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteBody {
    #[serde(default)]
    pub mode: crate::config::RouteMode,
    pub conditions: IndexMap<String, CxlSource>,
    pub default: String,
}

/// Envelope variant body. The `body:` / `header:` / `trailer:` input *ports*
/// live on [`EnvelopeHeader`], not here — this carries the framing strategy and
/// the optional declarative header/footer synthesis maps.
///
/// `header` / `footer` are **orthogonal** to `strategy`: the strategy is the
/// document-cardinality axis (`preserve` = one document per body grain,
/// `concat` = one consolidated document), while synthesis layers on top of
/// either. So `footer: { interchange: { record_count: count() } }` emits the
/// per-grain count under `preserve` and the single merged count under `concat`.
///
/// Both maps are keyed `section -> field -> CXL expression`. The section name is
/// user-defined (it is the `EnvelopeRecord` section a downstream writer renders
/// via `header_from_doc` / `footer_from_doc`); the inner [`IndexMap`] preserves
/// field declaration order, which is the rendered cell order. The inner `header`
/// field map here is distinct from the wired `header:` input port on
/// [`EnvelopeHeader`] — a different key at a different nesting level.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, default)]
pub struct EnvelopeBody {
    #[serde(default)]
    pub strategy: EnvelopeStrategy,
    /// Declarative header synthesis: `section -> field -> scalar CXL`. Each
    /// expression is evaluated once per output document at its open, over
    /// document-open-knowable inputs (`$vars` / `$source` / `$pipeline` / the
    /// ambient `$doc.*` envelope). Body-field references are rejected at compile
    /// time — the header is emitted before the body streams.
    #[serde(default)]
    pub header: IndexMap<String, IndexMap<String, CxlSource>>,
    /// Declarative footer synthesis: `section -> field -> aggregate CXL`. Each
    /// expression folds the document's body records as a streaming
    /// distributive/algebraic reduction (`count` / `sum` / `avg` / `min` /
    /// `max`), maintained as an O(1) accumulator per open grain and emitted at
    /// the grain's close. Holistic and non-O(1) reductions are rejected at
    /// compile time.
    #[serde(default)]
    pub footer: IndexMap<String, IndexMap<String, CxlSource>>,
}

/// Envelope framing strategy — the document-cardinality axis. Declarative
/// header/footer synthesis ([`EnvelopeBody::header`] / [`EnvelopeBody::footer`])
/// layers on top of either variant.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EnvelopeStrategy {
    /// One framed document per body grain — today's per-document framing,
    /// made an explicit, composable stage. Body records pass through with
    /// their document context and grain unchanged.
    #[default]
    Preserve,
    /// Collapse a multi-document body into ONE framed document: every body
    /// record is re-stamped onto a single consolidated document context, so
    /// the body opens and closes exactly once. The consolidated document
    /// carries the body's common envelope header when every header agrees
    /// (headerless documents coexist); two distinct non-empty headers under
    /// the one document is rejected at runtime rather than silently shadowed.
    Concat,
}

/// Merge variant body. `inputs:` lives on `MergeHeader`, not here.
///
/// `mode` selects between deterministic declaration-order concat (the
/// default, preserving today's behavior for every existing pipeline)
/// and live-channel interleave. `interleave_seed`, when set, seeds a
/// per-Merge `fastrand::Rng` so interleave-mode ordering is
/// reproducible across runs; absent, interleave arbitration follows
/// crossbeam `Select` channel-readiness and is non-deterministic.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct MergeBody {
    #[serde(default)]
    pub mode: crate::config::MergeMode,
    #[serde(default)]
    pub interleave_seed: Option<u64>,
}

/// Selects which correlation-key columns a Combine's output records carry.
///
/// `Driver` keeps today's behavior — output rows inherit only the driver
/// input's correlation identity. `All` widens the output to carry the
/// union of CK columns from every input. `Named` selects an explicit
/// subset of CK fields (used when only some upstream CK columns are
/// meaningful at this combine boundary).
///
/// YAML serializations:
/// - `propagate_ck: driver`
/// - `propagate_ck: all`
/// - `propagate_ck: { named: [order_id, customer_id] }`
///
/// `BTreeSet` for `Named` gives deterministic iteration order so the
/// downstream lattice and `--explain` output are reproducible regardless
/// of YAML key order.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PropagateCkSpec {
    /// Output rows inherit only the driver input's CK columns.
    Driver,
    /// Output rows carry the union of CK columns across all inputs.
    All,
    /// Output rows carry exactly the named CK fields, intersected with
    /// what's actually present upstream.
    Named(BTreeSet<String>),
}

/// Combine variant body. N-ary record combining with mixed predicates.
///
/// The `where:` CXL expression matches records across the named inputs
/// declared on [`CombineHeader`]; the `cxl:` body defines the output
/// schema via `emit` statements. See Phase Combine drill for the full
/// matching semantics (equi/range/arbitrary predicate decomposition).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CombineBody {
    /// CXL boolean predicate matching records across inputs.
    #[serde(rename = "where")]
    pub where_expr: CxlSource,
    /// Cardinality control.
    #[serde(default, rename = "match")]
    pub match_mode: MatchMode,
    /// Missing record handling.
    #[serde(default)]
    pub on_miss: OnMiss,
    /// CXL output body with emit statements defining the output schema.
    pub cxl: CxlSource,
    /// Optional explicit driving input name. When absent, the first entry
    /// in [`CombineHeader::input`] is used (IndexMap iteration order).
    #[serde(default)]
    pub drive: Option<String>,
    /// User-supplied execution strategy hint. Defaults to `Auto`.
    /// Resolved by the `select_combine_strategies` post-pass against
    /// predicate shape; an explicit hint that conflicts with the
    /// predicate (e.g. `grace_hash` on a pure-range predicate) is
    /// silently ignored — the planner picks the predicate-correct
    /// strategy instead. Mirrors `AggregateConfig::strategy`.
    #[serde(default)]
    pub strategy: crate::config::CombineStrategyHint,
    /// Selects which correlation-key columns this combine's output rows
    /// carry — driver-only, union of all inputs, or an explicit named
    /// subset. Required field with no default: every existing combine
    /// migrates to an explicit value at field introduction.
    pub propagate_ck: PropagateCkSpec,
    /// Optional override for the pipeline-level correlation fan-out
    /// policy. When `Some`, the Combine's output records carry this
    /// policy through the DLQ trigger walk; downstream Output overrides
    /// can then override it again. `None` falls through to whichever
    /// pipeline default is in effect, preserving today's "trigger fans
    /// out across the joined record set" semantics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_fanout_policy: Option<crate::config::CorrelationFanoutPolicy>,
    /// Optional opt-in runtime cap on the number of output rows this combine may
    /// emit. `None` (the default) is unlimited. When set, the runtime fails loud
    /// with E325 the moment the combine's emitted-row count would exceed the cap,
    /// rather than truncating — a runaway-output guard for a permissive join
    /// whose result blows up, independent of the memory budget (which spills).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_rows: Option<u64>,
}

/// Sink variant body. Wraps the terminal destination config.
#[derive(Debug, Clone, Serialize)]
pub struct SinkBody {
    #[serde(flatten)]
    pub sink: crate::config::SinkConfig,
}

impl<'de> Deserialize<'de> for SinkBody {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct SinkBodyVisitor;

        impl<'de> Visitor<'de> for SinkBodyVisitor {
            type Value = SinkBody;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a Sink configuration")
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                // `#[serde(flatten)]` buffers through ContentDeserializer and
                // loses nested item locations. Delegate the native map stream
                // directly so `OutputMapping` can retain each sequence item's
                // span for E364/E365.
                let sink = crate::config::SinkConfig::deserialize(
                    de::value::MapAccessDeserializer::new(map),
                )?;
                Ok(SinkBody { sink })
            }
        }

        deserializer.deserialize_map(SinkBodyVisitor)
    }
}

/// Engine-stamped audit column set `true` on every record a Reshape
/// rule synthesizes. Originals (including mutated trigger rows) carry
/// `false`. Reserved `$meta.` prefix guarantees no collision with a
/// user-declared column.
pub const RESHAPE_SYNTHETIC_COLUMN: &str = "$meta.synthetic";

/// Engine-stamped audit column naming the `<node>:<rule>` that
/// synthesized a record. Empty string on non-synthetic records.
pub const RESHAPE_SYNTHESIZED_BY_COLUMN: &str = "$meta.synthesized_by";

/// Engine-stamped audit column accumulating the `<node>:<rule>` labels
/// of every rule that mutated a record, comma-separated. Empty string
/// on records no rule mutated.
pub const RESHAPE_MUTATED_BY_COLUMN: &str = "$meta.mutated_by";

/// Synthetic output column the Cull decision aggregate emits the per-group
/// removal decision into. The compile-time binder builds the OR-combined
/// `emit <CULL_DROP_DECISION_COLUMN> = (rule_1) or (rule_2) …` decision
/// program with this emit target, and the executor reads the boolean back
/// out of each finalized group row by this name — so the two must agree on
/// one constant. A reserved `__cull_…__` identifier: the CXL parser rejects
/// an `emit` to a `$`-namespaced column, so the synthetic emit target must
/// be a plain identifier; the double-underscore bracketing keeps it out of
/// any realistic user column space.
pub const CULL_DROP_DECISION_COLUMN: &str = "__cull_drop_decision__";

/// Reshape variant body. A blocking grouping operator: it buffers each
/// correlation group (keyed by `partition_by`), observes the whole
/// group, then applies each rule's mutation and synthesis actions.
///
/// Rules see the **original** group state — later rules never observe
/// earlier rules' effects (the no-cascade contract). To sequence
/// dependent transformations, chain two Reshape nodes in the DAG.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReshapeBody {
    /// Correlation-key fields. Records are grouped by the tuple of these
    /// column values; every rule observes and acts within one group.
    pub partition_by: Vec<String>,
    /// Optional within-group ordering. When set, each group's rows are
    /// sorted by these keys before rules run, so `order_by`-dependent
    /// synthesis (e.g. copy-from-first) is deterministic. Each entry is a
    /// field name or a full sort field; binding validates the list into
    /// placement-only fields, refusing `null_order: drop`.
    #[serde(
        default,
        deserialize_with = "crate::config::sort::deserialize_sort_field_list"
    )]
    pub order_by: Vec<crate::config::SortField>,
    /// Declarative rules applied per group. Evaluated in declaration
    /// order, but all against the same original group snapshot.
    pub rules: Vec<ReshapeRule>,
}

/// One declarative Reshape rule: a row-trigger predicate plus optional
/// mutation and synthesis actions.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReshapeRule {
    /// Rule name, used in `$meta.*` audit stamps and mutation-conflict
    /// DLQ stage labels.
    pub name: String,
    /// CXL boolean predicate. A group row for which `when` evaluates
    /// truthy is a **trigger row**: the rule's `mutate` rewrites it and
    /// its `synthesize` derives new rows from it.
    pub when: CxlSource,
    /// Optional in-place mutation of trigger rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutate: Option<MutateAction>,
    /// Optional synthesis of new rows derived from trigger rows.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub synthesize: Option<SynthesizeAction>,
}

/// In-place mutation of trigger rows: assign each field its CXL-evaluated
/// new value.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MutateAction {
    /// Field → CXL scalar expression. Each expression evaluates against
    /// the original trigger row; the result overwrites that field on the
    /// row. Assigning a `partition_by` field is a compile error — group
    /// identity must survive Reshape.
    pub set: IndexMap<String, CxlSource>,
}

/// Synthesis of new rows derived from trigger rows.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SynthesizeAction {
    /// Where the synthesized row's base column values come from.
    pub copy_from: CopyFrom,
    /// Field → CXL scalar expression applied on top of the copied base.
    /// Evaluated against the trigger row. When `copy_from: none`, every
    /// output column must appear here (enforced at compile time).
    #[serde(default)]
    pub overrides: IndexMap<String, CxlSource>,
}

/// Base-value source for a synthesized row.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyFrom {
    /// Copy every column value from the trigger row, then apply
    /// `overrides`.
    Trigger,
    /// Start from an all-null row; `overrides` supplies every value.
    None,
}

/// Cull variant body. A blocking grouping operator: it buffers each
/// correlation group (keyed by `partition_by`), evaluates each rule's
/// group-level `drop_group_when` predicate over the whole group, and
/// routes every record of a triggered group to the `removed_to` side
/// output while untriggered groups flow to the main output.
///
/// Cull does not widen — both the main and `removed_to` ports carry the
/// unchanged upstream schema. The two ports are first-class producer-side
/// outputs (the Route fan-out seam): the main output is referenced as the
/// node name, the side output as `<cull>.<removed_to>`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CullBody {
    /// Correlation-key fields. Records are grouped by the tuple of these
    /// column values; every rule's predicate observes one whole group.
    pub partition_by: Vec<String>,
    /// Optional within-group ordering: orders the rows of each group as
    /// they are written. It does not change which groups are removed, since
    /// each `drop_group_when` is evaluated over the group in arrival order
    /// (#1264). Arrival order breaks ties. Each entry is a field name or a
    /// full sort field; binding validates the list into placement-only
    /// fields, refusing `null_order: drop`.
    #[serde(
        default,
        deserialize_with = "crate::config::sort::deserialize_sort_field_list"
    )]
    pub order_by: Vec<crate::config::SortField>,
    /// Declarative removal rules. A group is removed (routed to
    /// `removed_to`) when any rule's `drop_group_when` predicate holds.
    pub rules: Vec<CullRule>,
    /// Name of the side-output port that carries removed groups' records.
    /// Referenced downstream as `<cull>.<removed_to>`. Non-empty and
    /// distinct from the main output (enforced at compile time).
    pub removed_to: String,
}

/// One declarative Cull rule: a group-level removal predicate.
///
/// `drop_group_when` is a CXL boolean expression evaluated in **aggregate
/// context** over the whole correlation group (group-by = `partition_by`), so
/// it may use CXL's aggregate functions — `count(*)`, `sum(...)`, `min`/`max`,
/// `avg`. CXL has no bare `any()` aggregate, so "remove the group if any row
/// matches" is written `sum(if <cond> then 1 else 0) > 0`. When the predicate
/// holds for a group, every record of that group is routed to the `removed_to`
/// port.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CullRule {
    /// Rule name, used in diagnostics.
    pub name: String,
    /// CXL boolean predicate evaluated in aggregate context over the
    /// whole group. A group for which this holds is removed.
    pub drop_group_when: CxlSource,
}

/// The scope a Transform's `declares:` entry writes to. Each scope is
/// addressable via its own CXL read namespace (`$pipeline.<key>` /
/// `$source.<key>` / `$record.<key>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VarScope {
    Pipeline,
    Source,
    Record,
}

/// When a `state` node runs.
///
/// `Runtime` (default) interleaves with the rest of the DAG —
/// per-record evaluation. `Init` collects the transitive ancestor
/// sub-DAG and runs it to completion before any runtime-phase node
/// sees a record (Beam side-input / Vector enrichment-table
/// precedent). The executor partitions the topo order into init-only
/// and runtime-only sub-DAGs and walks each pass to completion.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Phase {
    #[default]
    Runtime,
    Init,
}

// ---------------------------------------------------------------------
// Custom-Deserialize gate tests (pre-C.1, supersedes C.0.1a)
//
// These tests were originally authored against the
// `#[serde(try_from = "serde_json::Value")]` path in C.0.1a. They
// continue to run against the new custom-Deserialize impl; the behaviours
// they assert are architectural contracts that must survive any future
// refactor:
//
//   - unknown top-level keys are rejected with the field name in the error
//   - every existing variant parses (regression gate)
//   - unknown `type:` tags produce a clear error naming the tag
//   - outer Spanned<PipelineNode> node-level location capture is preserved
//   - SourceBody inner `#[serde(flatten)]` on `SourceConfig` still works
//   - NEW: Spanned<NodeInput> at header-input field level captures real
//     locations (the whole point of the pre-C.1 refactor).
// ---------------------------------------------------------------------

#[cfg(test)]
mod two_pass_tests {
    use super::*;

    /// Verifies that unknown fields on a transform node are rejected.
    /// This was silently accepted before the two-pass refactor.
    #[test]
    fn test_reject_unknown_field_on_transform() {
        let yaml = r#"
pipeline:
  name: test
nodes:
  - type: source
    name: raw
    config:
      name: raw
      type: csv
      path: data.csv
      schema:
        - { name: id, type: string }
  - type: transform
    name: clean
    input: raw
    bogus_field: should_fail
    config:
      cxl: "emit id = id"
"#;
        let err = crate::yaml::from_str::<crate::config::PipelineConfig>(yaml)
            .expect_err("should reject unknown field");
        let msg = err.to_string();
        assert!(
            msg.contains("bogus_field"),
            "error should name the field, got: {msg}"
        );
    }

    /// Verifies all 7 existing variant types still parse correctly.
    /// Regression gate for the refactor. Inline fixture exercises
    /// Source, Transform, Aggregate, Route, Merge, Output, Composition
    /// in a single doc (composition points at a relative path; we only
    /// need parse success, not load success, here).
    #[test]
    fn test_all_existing_variants_parse() {
        let yaml = r#"
pipeline:
  name: all_variants
nodes:
  - type: source
    name: raw
    config:
      name: raw
      type: csv
      path: data.csv
      schema:
        - { name: id, type: string }
        - { name: amount, type: int }
        - { name: region, type: string }

  - type: transform
    name: clean
    input: raw
    config:
      cxl: |
        emit id = id
        emit amount = amount
        emit region = region

  - type: aggregate
    name: totals
    input: clean
    config:
      group_by: [region]
      cxl: "emit total = sum(amount)"

  - type: route
    name: split
    input: clean
    config:
      conditions:
        big: "amount > 1000"
      default: small

  - type: merge
    name: combined
    inputs: [split.big, split.small]

  - type: composition
    name: norm
    input: clean
    use: ./nonexistent_comp.yaml
    inputs:
      port_a: clean
    config:
      threshold: 42
    resources:
      db: shared.db

  - type: sink
    name: out
    input: totals
    config:
      name: out
      type: csv
      path: out.csv
"#;
        let doc: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml).expect("all 7 variants should parse");
        assert_eq!(doc.nodes.len(), 7);
        assert!(matches!(&doc.nodes[0].value, PipelineNode::Source { .. }));
        assert!(matches!(
            &doc.nodes[1].value,
            PipelineNode::Transform { .. }
        ));
        assert!(matches!(
            &doc.nodes[2].value,
            PipelineNode::Aggregate { .. }
        ));
        assert!(matches!(&doc.nodes[3].value, PipelineNode::Route { .. }));
        assert!(matches!(&doc.nodes[4].value, PipelineNode::Merge { .. }));
        assert!(matches!(
            &doc.nodes[5].value,
            PipelineNode::Composition { .. }
        ));
        assert!(matches!(&doc.nodes[6].value, PipelineNode::Sink { .. }));
    }

    /// Verifies unknown node types produce a clear error naming the tag.
    #[test]
    fn test_unknown_node_type_rejected() {
        let yaml = r#"
pipeline:
  name: test
nodes:
  - type: foobar
    name: bad
"#;
        let err = crate::yaml::from_str::<crate::config::PipelineConfig>(yaml)
            .expect_err("should reject unknown type");
        let msg = err.to_string();
        assert!(
            msg.contains("foobar"),
            "error should name the type, got: {msg}"
        );
    }

    /// Architectural gate test exercising ALL edge cases from the C.0.1a
    /// deep-dive PLUS the new span-preservation contract.
    ///
    /// Validates:
    /// - Composition variant parses with all optional fields.
    /// - Outer `Spanned<PipelineNode>` captures non-zero location.
    /// - NEW (pre-C.1): `NodeHeader.input: Spanned<NodeInput>` carries a
    ///   real location, not `Location::UNKNOWN` — this is the property
    ///   the C.0.1a two-pass approach erased.
    /// - `SourceBody` inner `#[serde(flatten)]` on `SourceConfig` keeps
    ///   working (the custom-Deserialize path drives serde-saphyr
    ///   natively, not through a `serde_json::Value` roundtrip).
    /// - Unknown top-level fields produce errors that name the field.
    #[test]
    fn test_two_pass_spike_all_edge_cases() {
        use crate::config::PipelineNode;
        use crate::yaml::Location;

        // 1. Composition with every accepted optional field
        let yaml_comp = r#"
pipeline:
  name: spike_comp
nodes:
  - type: composition
    name: my_comp
    input: upstream
    use: path/to/comp.yaml
    inputs:
      port_a: upstream_a
    config:
      threshold: 42
    resources:
      db: shared.db
"#;
        let doc: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml_comp).expect("composition should parse");
        assert!(matches!(
            &doc.nodes[0].value,
            PipelineNode::Composition { .. }
        ));

        // 2. Outer Spanned<PipelineNode> captures non-zero location.
        assert_ne!(
            doc.nodes[0].referenced,
            Location::UNKNOWN,
            "outer Spanned<PipelineNode> must capture location"
        );

        // 3. NEW (pre-C.1): field-level Spanned on Composition's header
        // input carries a real location when authored (CompositionHeader).
        if let PipelineNode::Composition { header, .. } = &doc.nodes[0].value {
            let input = header
                .input
                .as_ref()
                .expect("composition with authored input: must populate header.input");
            assert_ne!(
                input.referenced,
                Location::UNKNOWN,
                "CompositionHeader.input: Option<Spanned<NodeInput>> must carry a real location (pre-C.1)"
            );
            assert!(
                input.referenced.line() >= 1,
                "CompositionHeader.input line must be >= 1, got {}",
                input.referenced.line()
            );
        } else {
            panic!("expected composition variant");
        }

        // 4. Transform parses and SourceBody inner flatten still works.
        let yaml_transform = r#"
pipeline:
  name: spike_xform
nodes:
  - type: source
    name: raw
    config:
      name: raw
      type: csv
      path: data.csv
      schema:
        - { name: id, type: string }
  - type: transform
    name: clean
    input: raw
    config:
      cxl: "emit id = id"
"#;
        let doc2: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml_transform).expect("transform should parse");
        if let PipelineNode::Transform { header, config } = &doc2.nodes[1].value {
            assert_eq!(config.cxl.source, "emit id = id");
            // Transform header input also carries a real span.
            assert_ne!(
                header.input.referenced,
                Location::UNKNOWN,
                "Transform header input must carry a real span (pre-C.1)"
            );
        } else {
            panic!("expected transform");
        }

        // SourceBody inner flatten.
        if let PipelineNode::Source { config, .. } = &doc2.nodes[0].value {
            assert!(
                !config
                    .schema
                    .as_columns()
                    .expect("single-record")
                    .is_empty()
            );
        } else {
            panic!("expected source");
        }

        // 5. Unknown field includes field name in error
        let yaml_bad = r#"
pipeline:
  name: spike_bad
nodes:
  - type: source
    name: raw
    config:
      name: raw
      type: csv
      path: data.csv
      schema:
        - { name: id, type: string }
  - type: transform
    name: bad
    input: raw
    bogus: true
    config:
      cxl: "emit id = id"
"#;
        let err = crate::yaml::from_str::<crate::config::PipelineConfig>(yaml_bad)
            .expect_err("unknown field should fail");
        assert!(
            err.to_string().contains("bogus"),
            "error must name the field, got: {}",
            err
        );
    }
}

// ---------------------------------------------------------------------
// Task C.0.1: PipelineNode::Combine deserialization tests
//
// Validate that the `combine` arm in `TryFrom<serde_json::Value>`
// correctly parses the `CombineHeader` (IndexMap-based) and `CombineBody`
// (where_expr, match_mode, on_miss, cxl, drive). Exercises IndexMap
// insertion-order preservation, MatchMode::Collect, drive override, and
// unknown-field rejection on both the header and the body.
//
// The spanned fixtures in tests/fixtures/combine/ use a flat top-level
// `name:` (not `pipeline.name:`), so these tests use inline YAML with a
// proper `pipeline:` wrapper. The fixtures are separately exercised by
// tests/combine_test.rs.
// ---------------------------------------------------------------------

#[cfg(test)]
mod combine_deser_tests {
    use super::*;
    use crate::config::PipelineConfig;
    use crate::config::node_header::NodeInput;

    /// Parse a PipelineConfig and pull the Combine node named `node_name`.
    /// Panics if not found or not a Combine.
    fn parse_and_find_combine<'a>(
        doc: &'a PipelineConfig,
        node_name: &str,
    ) -> (&'a CombineHeader, &'a CombineBody) {
        for spanned in &doc.nodes {
            if let PipelineNode::Combine { header, config } = &spanned.value
                && header.name == node_name
            {
                return (header, config);
            }
        }
        panic!("combine node {node_name:?} not found in pipeline");
    }

    /// 2-input combine with equi predicate parses correctly. Verifies
    /// header name, input map keys and order, body where/cxl fields.
    #[test]
    fn test_combine_yaml_deser_two_input_equi() {
        let yaml = r#"
pipeline:
  name: combine_two_input_equi
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: enrich
    input:
      orders: orders
      products: products
    config:
      where: "orders.product_id == products.product_id"
      cxl: |
        emit order_id = orders.order_id
        emit product_name = products.name
      propagate_ck: driver
"#;
        let doc: PipelineConfig =
            crate::yaml::from_str(yaml).expect("two-input combine should parse");
        let (header, body) = parse_and_find_combine(&doc, "enrich");
        assert_eq!(header.name, "enrich");
        assert_eq!(header.description, None);
        assert_eq!(header.input.len(), 2);
        let keys: Vec<&str> = header.input.keys().map(String::as_str).collect();
        assert_eq!(keys, vec!["orders", "products"]);
        assert!(
            matches!(header.input.get("orders").map(|s| &s.value), Some(NodeInput::Single(s)) if s == "orders")
        );
        assert!(
            matches!(header.input.get("products").map(|s| &s.value), Some(NodeInput::Single(s)) if s == "products")
        );
        assert_eq!(
            body.where_expr.source,
            "orders.product_id == products.product_id"
        );
        assert!(body.cxl.source.contains("emit order_id = orders.order_id"));
        // Defaults stay defaults.
        assert_eq!(body.match_mode, MatchMode::First);
        assert_eq!(body.on_miss, OnMiss::NullFields);
        assert_eq!(body.drive, None);
        assert_eq!(
            body.max_output_rows, None,
            "max_output_rows defaults to None"
        );
    }

    /// The opt-in `max_output_rows` runaway cap parses onto the combine body.
    #[test]
    fn test_combine_yaml_deser_max_output_rows() {
        let yaml = r#"
pipeline:
  name: combine_capped
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: enrich
    input:
      orders: orders
      products: products
    config:
      where: "orders.product_id == products.product_id"
      cxl: |
        emit order_id = orders.order_id
      propagate_ck: driver
      max_output_rows: 5000
"#;
        let doc: PipelineConfig =
            crate::yaml::from_str(yaml).expect("combine with max_output_rows should parse");
        let (_, body) = parse_and_find_combine(&doc, "enrich");
        assert_eq!(body.max_output_rows, Some(5000));
    }

    /// 3-input combine; IndexMap preserves insertion order.
    #[test]
    fn test_combine_yaml_deser_three_input() {
        let yaml = r#"
pipeline:
  name: combine_three_input
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: categories
    config:
      name: categories
      type: csv
      path: categories.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: fully_enriched
    input:
      orders: orders
      products: products
      categories: categories
    config:
      where: "orders.product_id == products.product_id and products.product_id == categories.product_id"
      cxl: |
        emit order_id = orders.order_id
      propagate_ck: driver
"#;
        let doc: PipelineConfig =
            crate::yaml::from_str(yaml).expect("three-input combine should parse");
        let (header, _body) = parse_and_find_combine(&doc, "fully_enriched");
        assert_eq!(header.input.len(), 3);
        let keys: Vec<&str> = header.input.keys().map(String::as_str).collect();
        // IndexMap MUST preserve insertion order: orders, products, categories.
        assert_eq!(
            keys,
            vec!["orders", "products", "categories"],
            "IndexMap did not preserve insertion order"
        );
    }

    /// `match: collect` parses to `MatchMode::Collect`.
    #[test]
    fn test_combine_yaml_deser_match_collect() {
        let yaml = r#"
pipeline:
  name: combine_match_collect
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: collected
    input:
      orders: orders
      products: products
    config:
      where: "orders.product_id == products.product_id"
      match: collect
      cxl: |
        emit order_id = orders.order_id
        emit products_list = products
      propagate_ck: driver
"#;
        let doc: PipelineConfig = crate::yaml::from_str(yaml).expect("match: collect should parse");
        let (_header, body) = parse_and_find_combine(&doc, "collected");
        assert_eq!(body.match_mode, MatchMode::Collect);
    }

    /// `drive:` field parses correctly.
    #[test]
    fn test_combine_yaml_deser_drive_field() {
        let yaml = r#"
pipeline:
  name: combine_drive_hint
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: product_driven
    input:
      orders: orders
      products: products
    config:
      where: "orders.product_id == products.product_id"
      drive: products
      cxl: |
        emit product_id = products.product_id
      propagate_ck: driver
"#;
        let doc: PipelineConfig = crate::yaml::from_str(yaml).expect("drive: should parse");
        let (_header, body) = parse_and_find_combine(&doc, "product_driven");
        assert_eq!(body.drive.as_deref(), Some("products"));
    }

    /// `name()` returns header name; `type_tag()` returns `"combine"`.
    #[test]
    fn test_combine_name_and_type_tag() {
        use crate::yaml::Spanned;
        use indexmap::IndexMap;
        use serde_saphyr::Location;

        let mk_spanned = |ni: NodeInput| Spanned::new(ni, Location::UNKNOWN, Location::UNKNOWN);

        let mut input_map: IndexMap<String, Spanned<NodeInput>> = IndexMap::new();
        input_map.insert(
            "a".to_string(),
            mk_spanned(NodeInput::Single("src_a".to_string())),
        );
        input_map.insert(
            "b".to_string(),
            mk_spanned(NodeInput::Single("src_b".to_string())),
        );

        let header = CombineHeader {
            name: "my_combine".to_string(),
            description: None,
            input: input_map,
            notes: None,
            field_roles: IndexMap::new(),
        };
        let body = CombineBody {
            where_expr: CxlSource::unspanned("a.id == b.id"),
            match_mode: MatchMode::First,
            on_miss: OnMiss::NullFields,
            cxl: CxlSource::unspanned("emit id = a.id"),
            drive: None,
            strategy: crate::config::CombineStrategyHint::Auto,
            propagate_ck: PropagateCkSpec::Driver,
            correlation_fanout_policy: None,
            max_output_rows: None,
        };
        let node = PipelineNode::Combine {
            header,
            config: body,
        };

        assert_eq!(node.name(), "my_combine");
        assert_eq!(node.type_tag(), "combine");
    }

    /// Unknown fields in header or body produce serde errors with field names.
    #[test]
    fn test_combine_rejects_unknown_fields() {
        // (1) Unknown field at the node top-level (caught by reject_unknown
        // on the Combine arm — the expected-fields list names the field).
        let yaml_unknown_top = r#"
pipeline:
  name: combine_bad_top
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: bad
    input:
      orders: orders
      products: products
    bogus_header_field: oops
    config:
      where: "orders.product_id == products.product_id"
      cxl: "emit order_id = orders.order_id"
"#;
        let err = crate::yaml::from_str::<PipelineConfig>(yaml_unknown_top)
            .expect_err("unknown top-level field must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("bogus_header_field"),
            "error should name the unknown field, got: {msg}"
        );

        // (2) Unknown field inside `config:` body (caught by the
        // `#[serde(deny_unknown_fields)]` on CombineBody).
        let yaml_unknown_body = r#"
pipeline:
  name: combine_bad_body
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: product_id, type: string }
  - type: source
    name: products
    config:
      name: products
      type: csv
      path: products.csv
      schema:
        - { name: product_id, type: string }
  - type: combine
    name: bad_body
    input:
      orders: orders
      products: products
    config:
      where: "orders.product_id == products.product_id"
      cxl: "emit order_id = orders.order_id"
      bogus_body_field: oops
"#;
        let err = crate::yaml::from_str::<PipelineConfig>(yaml_unknown_body)
            .expect_err("unknown body field must fail");
        let msg = err.to_string();
        assert!(
            msg.contains("bogus_body_field"),
            "error should name the unknown body field, got: {msg}"
        );
    }
}

#[cfg(test)]
mod time_window_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn parses_tumbling() {
        let yaml = "tumbling:\n  size: 1h\n";
        let spec: TimeWindowSpec = crate::yaml::from_str(yaml).expect("tumbling parses");
        assert_eq!(
            spec,
            TimeWindowSpec::Tumbling {
                size: Duration::from_secs(60 * 60)
            }
        );
    }

    #[test]
    fn parses_hopping_with_mixed_unit_suffixes() {
        let yaml = "hopping:\n  size: 1h\n  slide: 500ms\n";
        let spec: TimeWindowSpec = crate::yaml::from_str(yaml).expect("hopping parses");
        assert_eq!(
            spec,
            TimeWindowSpec::Hopping {
                size: Duration::from_secs(60 * 60),
                slide: Duration::from_millis(500),
            }
        );
    }

    #[test]
    fn parses_session() {
        let yaml = "session:\n  gap: 5m\n";
        let spec: TimeWindowSpec = crate::yaml::from_str(yaml).expect("session parses");
        assert_eq!(
            spec,
            TimeWindowSpec::Session {
                gap: Duration::from_secs(5 * 60)
            }
        );
    }

    #[test]
    fn rejects_invalid_duration_suffix() {
        let yaml = "tumbling:\n  size: 1week\n";
        let err = crate::yaml::from_str::<TimeWindowSpec>(yaml)
            .expect_err("invalid duration suffix must fail");
        assert!(
            err.to_string().contains("duration"),
            "error mentions duration shape, got: {err}"
        );
    }

    #[test]
    fn rejects_unknown_field_inside_variant() {
        let yaml = "tumbling:\n  size: 1h\n  bogus: oops\n";
        let err = crate::yaml::from_str::<TimeWindowSpec>(yaml)
            .expect_err("unknown field inside variant must fail");
        assert!(
            err.to_string().contains("bogus"),
            "error names the unknown field, got: {err}"
        );
    }

    /// Parse a full PipelineConfig with an aggregate carrying
    /// `time_window:` + `allowed_lateness:` and confirm both surface on
    /// the body. Single-source path keeps the validation surface small;
    /// the plan-time E1xx guard (#61) covers the missing-watermark case.
    #[test]
    fn aggregate_body_carries_time_window_and_allowed_lateness() {
        let yaml = r#"
pipeline:
  name: time_window_demo
nodes:
  - type: source
    name: clicks
    config:
      name: clicks
      type: csv
      path: clicks.csv
      watermark:
        column: event_ts
        delay: 5s
      schema:
        - { name: user_id,  type: string }
        - { name: event_ts, type: date_time }
  - type: aggregate
    name: hourly_clicks
    input: clicks
    config:
      group_by: [user_id]
      time_window:
        tumbling: { size: 1h }
      allowed_lateness: 30s
      cxl: |
        emit user_id = user_id
        emit n = count(*)
"#;
        let doc: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml).expect("pipeline parses");
        let aggregate_body = doc
            .nodes
            .iter()
            .find_map(|spanned| match &spanned.value {
                PipelineNode::Aggregate { config, .. } => Some(config),
                _ => None,
            })
            .expect("aggregate node present");
        assert_eq!(
            aggregate_body.time_window.as_ref(),
            Some(&TimeWindowSpec::Tumbling {
                size: Duration::from_secs(60 * 60)
            })
        );
        assert_eq!(
            aggregate_body.allowed_lateness,
            Some(Duration::from_secs(30))
        );
    }

    /// Aggregates without `time_window:` (today's positional aggregate
    /// path) parse identically. Both new fields default to `None`.
    #[test]
    fn aggregate_body_without_time_window_defaults_to_none() {
        let yaml = r#"
pipeline:
  name: positional_only
nodes:
  - type: source
    name: clicks
    config:
      name: clicks
      type: csv
      path: clicks.csv
      schema:
        - { name: user_id, type: string }
  - type: aggregate
    name: by_user
    input: clicks
    config:
      group_by: [user_id]
      cxl: |
        emit user_id = user_id
        emit n = count(*)
"#;
        let doc: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml).expect("pipeline parses");
        let aggregate_body = doc
            .nodes
            .iter()
            .find_map(|spanned| match &spanned.value {
                PipelineNode::Aggregate { config, .. } => Some(config),
                _ => None,
            })
            .expect("aggregate node present");
        assert!(aggregate_body.time_window.is_none());
        assert!(aggregate_body.allowed_lateness.is_none());
    }

    /// Extract the declared columns of the first source node in a parsed
    /// pipeline document.
    fn source_columns(doc: &crate::config::PipelineConfig) -> &[clinker_format::Column] {
        doc.nodes
            .iter()
            .find_map(|spanned| match &spanned.value {
                PipelineNode::Source { config, .. } => Some(
                    config
                        .schema
                        .as_columns()
                        .expect("single-record source schema"),
                ),
                _ => None,
            })
            .expect("source node present")
    }

    /// The `long_unique` flag parses from the column declaration when present.
    #[test]
    fn column_decl_long_unique_flag_parses() {
        let yaml = r#"
pipeline:
  name: lu_parse
nodes:
  - type: source
    name: raw
    config:
      name: raw
      type: csv
      path: data.csv
      schema:
        - { name: uuid, type: string, long_unique: true }
        - { name: name, type: string }
"#;
        let doc: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml).expect("pipeline parses");
        let cols = source_columns(&doc);
        assert!(cols[0].is_long_unique(), "flagged column carries the hint");
        assert!(!cols[1].is_long_unique(), "unflagged column defaults false");
    }

    /// Omitting the flag defaults it to false — the pre-existing YAML shape is
    /// unchanged, so existing schemas keep parsing identically.
    #[test]
    fn column_decl_long_unique_defaults_false() {
        let yaml = r#"
pipeline:
  name: lu_default
nodes:
  - type: source
    name: raw
    config:
      name: raw
      type: csv
      path: data.csv
      schema:
        - { name: uuid, type: string }
"#;
        let doc: crate::config::PipelineConfig =
            crate::yaml::from_str(yaml).expect("pipeline parses");
        assert!(!source_columns(&doc)[0].is_long_unique());
    }

    /// A `false` flag serializes to byte-identical output as a column that
    /// never carried the key — the `skip_serializing_if` keeps un-tagged
    /// columns wire-identical to pre-flag schemas.
    #[test]
    fn column_decl_unflagged_serializes_without_key() {
        let plain = clinker_format::Column::bare("uuid", cxl::typecheck::Type::String);
        let json = serde_json::to_string(&plain).expect("serialize");
        assert!(
            !json.contains("long_unique"),
            "an unflagged column must not emit the long_unique key, got: {json}"
        );
        assert!(
            !json.contains("source_name"),
            "a column without an alias must not emit the source_name key, got: {json}"
        );

        let flagged = clinker_format::Column {
            long_unique: Some(true),
            ..clinker_format::Column::bare("uuid", cxl::typecheck::Type::String)
        };
        let json = serde_json::to_string(&flagged).expect("serialize");
        assert!(
            json.contains("long_unique"),
            "a flagged column must emit the key, got: {json}"
        );
    }
}

#[cfg(test)]
mod envelope_tests {
    use super::*;
    use crate::config::PipelineConfig;

    /// A minimal pipeline whose body Transform feeds an Envelope node. The
    /// `{envelope_block}` placeholder carries the node's config under test.
    fn pipeline_with_envelope(envelope_block: &str) -> String {
        format!(
            r#"
pipeline:
  name: envelope_cfg
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: id, type: int }}
  - type: transform
    name: body
    input: src
    config:
      cxl: "emit id = id"
{envelope_block}"#
        )
    }

    /// Locate the single Envelope node in a parsed config.
    fn envelope_of(config: &PipelineConfig) -> (&EnvelopeHeader, &EnvelopeBody) {
        config
            .nodes
            .iter()
            .find_map(|n| match &n.value {
                PipelineNode::Envelope { header, config } => Some((header, config)),
                _ => None,
            })
            .expect("config has an envelope node")
    }

    #[test]
    fn envelope_preserve_parses_with_body_and_strategy() {
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    \
             config: { strategy: preserve }\n",
        );
        let config: PipelineConfig = crate::yaml::from_str(&yaml).expect("parse envelope node");
        let (header, body) = envelope_of(&config);
        assert_eq!(header.name, "framed");
        assert_eq!(header.body.value.name(), "body");
        assert!(header.header.is_none(), "no header port wired");
        assert!(header.trailer.is_none(), "no trailer port wired");
        assert_eq!(body.strategy, EnvelopeStrategy::Preserve);
    }

    #[test]
    fn envelope_concat_parses_strategy() {
        // `strategy: concat` selects the consolidation strategy — distinct
        // from the `preserve` default — so a clash here would surface as the
        // wrong framing arm at runtime.
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    \
             config: { strategy: concat }\n",
        );
        let config: PipelineConfig =
            crate::yaml::from_str(&yaml).expect("parse concat-strategy envelope");
        let (_, body) = envelope_of(&config);
        assert_eq!(body.strategy, EnvelopeStrategy::Concat);
    }

    #[test]
    fn envelope_strategy_defaults_to_preserve() {
        // An empty `config: {}` selects the default strategy, which is the
        // only variant this slice ships.
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    config: {}\n",
        );
        let config: PipelineConfig =
            crate::yaml::from_str(&yaml).expect("parse default-strategy envelope");
        let (_, body) = envelope_of(&config);
        assert_eq!(
            body.strategy,
            EnvelopeStrategy::Preserve,
            "the default envelope strategy is `preserve`"
        );
        // And the standalone enum default agrees.
        assert_eq!(EnvelopeStrategy::default(), EnvelopeStrategy::Preserve);
    }

    #[test]
    fn envelope_node_round_trips_through_serialize() {
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    \
             config: { strategy: preserve }\n",
        );
        let config: PipelineConfig = crate::yaml::from_str(&yaml).expect("parse");
        let envelope = config
            .nodes
            .iter()
            .find(|n| matches!(n.value, PipelineNode::Envelope { .. }))
            .expect("envelope node present");
        // Serialize just the node and re-parse it — the hand-rolled
        // `EnvelopeHeader::Serialize` drops spans and the unset ports, so the
        // round-trip recovers an equal logical shape.
        let json = serde_json::to_value(&envelope.value).expect("serialize envelope node");
        let reparsed: PipelineNode =
            serde_json::from_value(json).expect("re-parse serialized envelope node");
        match reparsed {
            PipelineNode::Envelope { header, config } => {
                assert_eq!(header.name, "framed");
                assert_eq!(header.body.value.name(), "body");
                assert!(header.header.is_none());
                assert!(header.trailer.is_none());
                assert_eq!(config.strategy, EnvelopeStrategy::Preserve);
            }
            other => panic!("round-trip changed the variant: {other:?}"),
        }
    }

    #[test]
    fn envelope_rejects_unknown_field_under_config() {
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    \
             config: { strategy: preserve, bogus: 1 }\n",
        );
        let err = crate::yaml::from_str::<PipelineConfig>(&yaml)
            .expect_err("unknown config field must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("bogus"),
            "error should name the field, got: {msg}"
        );
    }

    #[test]
    fn envelope_requires_body_input() {
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    config: { strategy: preserve }\n",
        );
        let err = crate::yaml::from_str::<PipelineConfig>(&yaml)
            .expect_err("missing body input must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("body"),
            "error should name the missing `body`, got: {msg}"
        );
    }

    #[test]
    fn envelope_accepts_wired_header_port() {
        // A wired `header:` is now a real port — it replaces each body grain's
        // ambient envelope with a grain-matched header record — so validation
        // must accept it and the parsed `EnvelopeHeader` must carry the wired
        // reference. The header producer is a distinct transform off the source.
        let yaml = format!(
            r#"
pipeline:
  name: envelope_cfg
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: id, type: int }}
  - type: transform
    name: body
    input: src
    config:
      cxl: "emit id = id"
  - type: transform
    name: hdr
    input: src
    config:
      cxl: "emit id = id"
{}"#,
            "  - type: envelope\n    name: framed\n    body: body\n    header: hdr\n    \
             config: { strategy: preserve }\n"
        );
        let config = crate::config::parse_config(&yaml)
            .expect("a wired header port must pass validation now that it is a real port");
        let (header, _) = envelope_of(&config);
        assert!(
            matches!(&header.header, Some(h) if h.value.name() == "hdr"),
            "the wired header reference must survive parse as `hdr`"
        );
        assert!(
            header.trailer.is_none(),
            "no trailer was wired in this fixture"
        );
    }

    #[test]
    fn envelope_rejects_wired_trailer_port() {
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    trailer: body\n    \
             config: { strategy: preserve }\n",
        );
        let err = crate::config::parse_config(&yaml)
            .expect_err("a wired trailer port must be rejected at validation");
        let msg = err.to_string();
        assert!(
            msg.contains(r#"envelope node "framed""#)
                && msg.contains("`trailer`")
                && msg.contains("not yet supported"),
            "error must explain the not-yet-supported trailer wiring, got: {msg}"
        );
    }

    #[test]
    fn envelope_footer_synthesis_parses_section_keyed() {
        // A `footer:` map is section-keyed (section -> field -> aggregate CXL).
        // The inner IndexMap must preserve declaration order, which is the
        // rendered cell order.
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    config:\n      \
             strategy: concat\n      footer:\n        interchange:\n          \
             record_count: count()\n          total: sum(amount)\n",
        );
        let config: PipelineConfig =
            crate::yaml::from_str(&yaml).expect("parse footer-synthesis envelope");
        let (_, body) = envelope_of(&config);
        assert_eq!(body.strategy, EnvelopeStrategy::Concat);
        assert!(body.header.is_empty(), "no header synthesis declared");
        let interchange = body
            .footer
            .get("interchange")
            .expect("footer carries the `interchange` section");
        let fields: Vec<(&str, &str)> = interchange
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_ref()))
            .collect();
        assert_eq!(
            fields,
            vec![("record_count", "count()"), ("total", "sum(amount)")],
            "footer fields preserve declaration order as rendered cell order"
        );
    }

    #[test]
    fn envelope_header_synthesis_parses_section_keyed() {
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    config:\n      \
             strategy: preserve\n      header:\n        interchange:\n          \
             sender: $vars.sender_id\n",
        );
        let config: PipelineConfig =
            crate::yaml::from_str(&yaml).expect("parse header-synthesis envelope");
        let (_, body) = envelope_of(&config);
        assert!(body.footer.is_empty(), "no footer synthesis declared");
        let interchange = body
            .header
            .get("interchange")
            .expect("header carries the `interchange` section");
        assert_eq!(
            interchange.get("sender").map(|c| c.as_ref()),
            Some("$vars.sender_id"),
            "header field carries its scalar CXL source"
        );
    }

    #[test]
    fn envelope_synthesis_round_trips_through_serialize() {
        // The header/footer maps survive a serialize → re-parse round trip.
        let yaml = pipeline_with_envelope(
            "  - type: envelope\n    name: framed\n    body: body\n    config:\n      \
             strategy: concat\n      header:\n        head:\n          \
             who: $vars.sender_id\n      footer:\n        foot:\n          n: count()\n",
        );
        let config: PipelineConfig = crate::yaml::from_str(&yaml).expect("parse");
        let envelope = config
            .nodes
            .iter()
            .find(|n| matches!(n.value, PipelineNode::Envelope { .. }))
            .expect("envelope node present");
        let json = serde_json::to_value(&envelope.value).expect("serialize envelope node");
        let reparsed: PipelineNode =
            serde_json::from_value(json).expect("re-parse serialized envelope node");
        match reparsed {
            PipelineNode::Envelope { config, .. } => {
                assert_eq!(config.strategy, EnvelopeStrategy::Concat);
                assert_eq!(
                    config
                        .header
                        .get("head")
                        .and_then(|s| s.get("who"))
                        .map(|c| c.as_ref()),
                    Some("$vars.sender_id")
                );
                assert_eq!(
                    config
                        .footer
                        .get("foot")
                        .and_then(|s| s.get("n"))
                        .map(|c| c.as_ref()),
                    Some("count()")
                );
            }
            other => panic!("round-trip changed the variant: {other:?}"),
        }
    }
}

#[cfg(test)]
mod field_role_tests {
    use super::*;
    use clinker_format::FieldRole;

    #[test]
    fn field_role_roundtrip_and_closed_vocabulary() {
        let source = "type: source\nname: orders\nconfig: {name: orders, type: csv, path: orders.csv, schema: [{name: sku, type: int, role: identifier}]}";
        let stage = "type: transform\nname: enrich\ninput: orders\nfield_roles: {region: category, total: measure}\nconfig: {cxl: 'emit total = sku'}";
        for (text, field, role) in [
            (source, "sku", FieldRole::Identifier),
            (stage, "total", FieldRole::Measure),
            (stage, "region", FieldRole::Category),
        ] {
            let node: PipelineNode = crate::yaml::from_str(text).unwrap();
            assert_eq!(node.field_roles().get(field).copied(), Some(role));
            assert_eq!(node.field_roles().get("undeclared"), None);
            let json = serde_json::to_value(node).unwrap();
            let parsed: PipelineNode = serde_json::from_value(json).unwrap();
            assert_eq!(parsed.field_roles().get(field).copied(), Some(role));
        }
        for invalid in [
            source.replace("identifier", "histogram"),
            stage.replace("category", "histogram"),
        ] {
            assert!(crate::yaml::from_str::<PipelineNode>(&invalid).is_err());
        }
        for legacy in [
            source.replace(", role: identifier", ""),
            stage.replace("field_roles: {region: category, total: measure}\n", ""),
        ] {
            let parsed: PipelineNode = crate::yaml::from_str(&legacy).unwrap();
            assert!(!serde_json::to_string(&parsed).unwrap().contains("\"role"));
            assert!(
                serde_json::to_value(parsed)
                    .unwrap()
                    .get("field_roles")
                    .is_none()
            );
        }
    }
}
