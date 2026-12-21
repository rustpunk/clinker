//! Serde-derived raw shapes for `.comp.yaml` deserialization.
//!
//! Separated from the canonical public types in `mod.rs` because the canonical
//! [`crate::config::composition::CompositionSignature`] holds
//! [`clinker_core_types::span::Span`] values. serde-saphyr natively produces
//! [`serde_saphyr::Span`], so we deserialize into this raw layer, capture
//! saphyr spans via [`serde_saphyr::Spanned`], then convert to the canonical
//! form via [`Span::from_saphyr`] at the YAML chokepoint boundary.
//!
//! Nothing in this module is exported outside the `composition` module.

use super::{
    CompositionFile, CompositionSignature, OutputAlias, ParamDecl, ParamType, PortDecl, Resource,
    ResourceDecl, ResourceKind, SourceMap, SpannedNodeRef,
};
use crate::config::pipeline_node::PipelineNode;
use crate::yaml::Spanned;
use clinker_core_types::span::{FileId, Span};
use clinker_format::Column;
use indexmap::IndexMap;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawCompositionFile {
    #[serde(rename = "_compose")]
    pub compose: RawCompositionSignature,
    #[serde(default)]
    pub nodes: Vec<Spanned<PipelineNode>>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawCompositionSignature {
    pub name: String,
    #[serde(default)]
    pub inputs: IndexMap<String, Spanned<RawPortDecl>>,
    #[serde(default)]
    pub outputs: IndexMap<String, RawOutputAlias>,
    #[serde(default)]
    pub config_schema: IndexMap<String, RawParamDecl>,
    #[serde(default)]
    pub resources_schema: IndexMap<String, RawResourceDecl>,
    /// opt-in declarations of which parent scoped vars the composition
    /// body may read, partitioned by scope. The inner entry is just a
    /// typed declaration (no defaults — those live on the parent
    /// Transform's `declares:` entry). YAML form:
    ///     scoped_vars:
    ///       pipeline:
    ///         cutoff_date: { type: date }
    ///       source:
    ///         label: { type: string }
    #[serde(default)]
    pub scoped_vars: RawScopedVarsSchema,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub(super) struct RawScopedVarsSchema {
    pub pipeline: IndexMap<String, RawScopedVarTypeDecl>,
    pub source: IndexMap<String, RawScopedVarTypeDecl>,
    pub record: IndexMap<String, RawScopedVarTypeDecl>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawScopedVarTypeDecl {
    #[serde(rename = "type")]
    pub var_type: crate::config::ScopedVarType,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawPortDecl {
    /// Minimum-required column set. YAML form: a list of
    /// `{ name, type }` entries — the same single-record column-list shape a
    /// `SourceBody` schema uses. Absence means accept-any.
    #[serde(default)]
    pub schema: Option<Spanned<Vec<Column>>>,
    #[serde(default)]
    pub description: Option<String>,
    #[serde(default)]
    pub required: bool,
}

/// Port output alias — accepts either a string shorthand or an object form.
#[derive(Debug)]
pub(super) struct RawOutputAlias {
    pub internal_ref: Spanned<String>,
    pub description: Option<String>,
}

impl<'de> Deserialize<'de> for RawOutputAlias {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        struct RawOutputAliasVisitor;

        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct LongForm {
            #[serde(rename = "ref")]
            internal_ref: Spanned<String>,
            #[serde(default)]
            description: Option<String>,
        }

        impl<'de> Visitor<'de> for RawOutputAliasVisitor {
            type Value = RawOutputAlias;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str("a node-channel reference string or an object with 'ref' and optional 'description'")
            }

            fn visit_str<E>(self, v: &str) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                // Short form has no span hook at this layer; callers fall
                // back to the enclosing map span when emitting diagnostics.
                Ok(RawOutputAlias {
                    internal_ref: Spanned::new(
                        v.to_owned(),
                        serde_saphyr::Location::UNKNOWN,
                        serde_saphyr::Location::UNKNOWN,
                    ),
                    description: None,
                })
            }

            fn visit_string<E>(self, v: String) -> Result<Self::Value, E>
            where
                E: de::Error,
            {
                Ok(RawOutputAlias {
                    internal_ref: Spanned::new(
                        v,
                        serde_saphyr::Location::UNKNOWN,
                        serde_saphyr::Location::UNKNOWN,
                    ),
                    description: None,
                })
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let long = LongForm::deserialize(de::value::MapAccessDeserializer::new(map))?;
                Ok(RawOutputAlias {
                    internal_ref: long.internal_ref,
                    description: long.description,
                })
            }
        }

        deserializer.deserialize_any(RawOutputAliasVisitor)
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawParamDecl {
    #[serde(rename = "type")]
    pub param_type: Spanned<ParamType>,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub default: Option<serde_json::Value>,
    #[serde(default, rename = "enum")]
    pub enum_values: Option<Vec<serde_json::Value>>,
    #[serde(default)]
    pub range: Option<(f64, f64)>,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RawResourceDecl {
    pub kind: Spanned<ResourceKind>,
    #[serde(default)]
    pub required: bool,
    #[serde(default)]
    pub description: Option<String>,
}

// ---------------------------------------------------------------------
// Conversion (raw → canonical)
// ---------------------------------------------------------------------

impl RawCompositionFile {
    pub(super) fn finalize(
        self,
        file_id: FileId,
        source_path: std::path::PathBuf,
        content_digest: [u8; 32],
    ) -> CompositionFile {
        let signature = self.compose.finalize(file_id, source_path);
        CompositionFile {
            signature,
            nodes: self.nodes,
            content_digest,
        }
    }
}

impl RawCompositionSignature {
    fn finalize(self, file_id: FileId, source_path: std::path::PathBuf) -> CompositionSignature {
        let mut source_spans: SourceMap = IndexMap::new();

        let inputs = self
            .inputs
            .into_iter()
            .map(|(name, raw)| {
                let port_line = raw.referenced.line();
                (name, raw.value.finalize(port_line))
            })
            .collect();

        let outputs = self
            .outputs
            .into_iter()
            .map(|(name, raw)| {
                let alias = raw.finalize(file_id);
                source_spans.insert(format!("outputs.{name}"), alias.internal_ref.span);
                (name, alias)
            })
            .collect();

        let config_schema = self
            .config_schema
            .into_iter()
            .map(|(name, raw)| {
                let decl = raw.finalize(file_id);
                source_spans.insert(format!("config_schema.{name}"), decl.span);
                (name, decl)
            })
            .collect();

        let resources_schema = self
            .resources_schema
            .into_iter()
            .map(|(name, raw)| {
                let decl = raw.finalize(file_id);
                source_spans.insert(format!("resources_schema.{name}"), decl.span);
                (name, decl)
            })
            .collect();

        let scoped_vars_schema = super::ScopedVarsSchema {
            pipeline: self
                .scoped_vars
                .pipeline
                .into_iter()
                .map(|(k, v)| (k, v.var_type))
                .collect(),
            source: self
                .scoped_vars
                .source
                .into_iter()
                .map(|(k, v)| (k, v.var_type))
                .collect(),
            record: self
                .scoped_vars
                .record
                .into_iter()
                .map(|(k, v)| (k, v.var_type))
                .collect(),
        };

        CompositionSignature {
            name: self.name,
            inputs,
            outputs,
            config_schema,
            resources_schema,
            scoped_vars_schema,
            source_path,
            source_spans,
        }
    }
}

impl RawPortDecl {
    fn finalize(self, port_line: u64) -> PortDecl {
        let (schema, schema_line) = match self.schema {
            Some(spanned) => {
                let line = spanned.referenced.line();
                let line = if line > 0 { line } else { port_line };
                (
                    Some(spanned.value),
                    u32::try_from(line).ok().filter(|&l| l > 0),
                )
            }
            None => (None, u32::try_from(port_line).ok().filter(|&l| l > 0)),
        };
        PortDecl {
            schema,
            schema_line,
            description: self.description,
            required: self.required,
        }
    }
}

impl RawOutputAlias {
    fn finalize(self, file_id: FileId) -> OutputAlias {
        OutputAlias {
            internal_ref: SpannedNodeRef {
                span: Span::from_saphyr(file_id, self.internal_ref.referenced.span()),
                value: self.internal_ref.value,
            },
            description: self.description,
        }
    }
}

impl RawParamDecl {
    fn finalize(self, file_id: FileId) -> ParamDecl {
        ParamDecl {
            param_type: self.param_type.value,
            required: self.required,
            default: self.default,
            enum_values: self.enum_values,
            range: self.range,
            description: self.description,
            span: Span::from_saphyr(file_id, self.param_type.referenced.span()),
        }
    }
}

impl RawResourceDecl {
    fn finalize(self, file_id: FileId) -> ResourceDecl {
        ResourceDecl {
            kind: self.kind.value,
            required: self.required,
            description: self.description,
            span: Span::from_saphyr(file_id, self.kind.referenced.span()),
        }
    }
}

// ---------------------------------------------------------------------
// Deserialize impls for enum wrappers in the canonical types
// ---------------------------------------------------------------------

// ParamType and ResourceKind are defined in mod.rs; serde derives live here
// so the canonical types stay free of serde machinery. serde's orphan rules
// require a newtype or in-crate derive — the derive is in-crate, so it's fine.
//
// These `impl Deserialize` blocks duplicate the `#[serde(rename_all = ...)]`
// shape via a small shim to avoid putting derives on the canonical types.

impl<'de> Deserialize<'de> for ParamType {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "string" => Ok(ParamType::String),
            "int" => Ok(ParamType::Int),
            "float" => Ok(ParamType::Float),
            "bool" => Ok(ParamType::Bool),
            "path" => Ok(ParamType::Path),
            other => Err(de::Error::unknown_variant(
                other,
                &["string", "int", "float", "bool", "path"],
            )),
        }
    }
}

impl<'de> Deserialize<'de> for ResourceKind {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "file" => Ok(ResourceKind::File),
            other => Err(de::Error::unknown_variant(other, &["file"])),
        }
    }
}

/// Internally-tagged deserialization for [`Resource`].
///
/// Dispatches on the `kind:` field, then extracts variant-specific payload
/// fields. Follows the same manual-Visitor pattern used by [`RawOutputAlias`].
///
/// The resulting [`Span`] is synthetic (`Span::SYNTHETIC`) because the
/// real [`FileId`] is not available at deserialization time. Callers that
/// need anchored spans must re-set them via finalization, same as all other
/// raw types in this module.
impl<'de> Deserialize<'de> for Resource {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct FilePayload {
            kind: String,
            path: Spanned<String>,
        }

        struct ResourceVisitor;

        impl<'de> Visitor<'de> for ResourceVisitor {
            type Value = Resource;

            fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
                f.write_str(
                    "a map with 'kind' and variant-specific fields (e.g. kind: file, path: ...)",
                )
            }

            fn visit_map<A>(self, map: A) -> Result<Self::Value, A::Error>
            where
                A: MapAccess<'de>,
            {
                let payload = FilePayload::deserialize(de::value::MapAccessDeserializer::new(map))?;
                match payload.kind.as_str() {
                    "file" => Ok(Resource::File {
                        path: std::path::PathBuf::from(payload.path.value),
                        span: Span::SYNTHETIC,
                    }),
                    other => Err(de::Error::unknown_variant(other, &["file"])),
                }
            }
        }

        deserializer.deserialize_map(ResourceVisitor)
    }
}
