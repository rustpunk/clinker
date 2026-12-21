//! Config loading, env-var interpolation, and the [`ConfigError`] hierarchy.

use super::*;
use regex::Regex;
use std::sync::LazyLock;

/// Errors during config loading and parsing.
#[derive(Debug)]
pub enum ConfigError {
    Io(std::io::Error),
    Yaml(crate::yaml::YamlError),
    EnvVar { var_name: String, position: usize },
    Validation(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "config I/O error: {e}"),
            Self::Yaml(e) => write!(f, "YAML parse error: {e}"),
            Self::EnvVar { var_name, position } => {
                write!(
                    f,
                    "undefined environment variable ${{{var_name}}} at position {position}"
                )
            }
            Self::Validation(msg) => write!(f, "config validation error: {msg}"),
        }
    }
}

impl std::error::Error for ConfigError {}

impl From<std::io::Error> for ConfigError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<crate::yaml::YamlError> for ConfigError {
    fn from(e: crate::yaml::YamlError) -> Self {
        Self::Yaml(e)
    }
}

// Regex for ${VAR} and ${VAR:-default} interpolation (anchored at offset 0 so
// repeated bare '$' characters fail in O(1) instead of scanning to EOF).
static ENV_VAR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\$\{([A-Za-z_][A-Za-z0-9_]*)(?::-(.*?))?\}").unwrap());

/// The result of substituting `${VAR}` references into a config document.
///
/// Carries whether the substitution changed the document's line count, because
/// a caller holding both texts cannot otherwise tell whether a line number
/// taken from one addresses the same line in the other.
pub struct Interpolation {
    /// The document with every reference replaced by its value.
    ///
    /// Contains whatever the referenced variables held, so it must never be
    /// shown to a user: a `${SFTP_URL}` carrying a credential appears here in
    /// the clear. Anything user-facing quotes the raw document instead.
    pub text: String,
    /// Whether a substituted value introduced a YAML line break or the
    /// placeholder itself contained one that substitution removed.
    ///
    /// When false, `text` and the raw document have identical line numbering,
    /// so a line number resolved against one addresses the same line in the
    /// other. When true they have diverged and no such correspondence exists.
    pub shifted_lines: bool,
}

/// Pre-deserialize environment variable interpolation.
///
/// Replaces `${VAR}` with `env::var("VAR")` and `${VAR:-default}` with
/// the env value or the default. Bare text substitution — no YAML quoting
/// applied (industry standard: dbt, Docker Compose, Helm, envsubst).
///
/// `extra_vars` are checked before `std::env::var` — highest priority among
/// runtime vars. This allows channel variables to shadow system env vars.
///
/// `$${VAR}` produces literal `${VAR}` (escape, same as Docker Compose /
/// Kubernetes convention), handled in a single pass without sentinel bytes so
/// literal NUL bytes never panic or collide with `$`.
///
/// Missing var without default produces `ConfigError::EnvVar`.
pub fn interpolate_env_vars(
    yaml: &str,
    extra_vars: &[(&str, &str)],
) -> Result<String, ConfigError> {
    interpolate_env_vars_with_metadata(yaml, extra_vars).map(|interpolation| interpolation.text)
}

/// Pre-deserialize environment variable interpolation with line-shift metadata.
///
/// This is the metadata-bearing counterpart to [`interpolate_env_vars`]. It
/// exists for callers that retain the raw document and need to know whether a
/// source line resolved against the interpolated document can still be mapped
/// back to it safely.
pub fn interpolate_env_vars_with_metadata(
    yaml: &str,
    extra_vars: &[(&str, &str)],
) -> Result<Interpolation, ConfigError> {
    interpolate_env_vars_with_metadata_using(yaml, extra_vars, |name| std::env::var(name))
}

fn interpolate_env_vars_with_metadata_using(
    yaml: &str,
    extra_vars: &[(&str, &str)],
    mut env_var: impl FnMut(&str) -> Result<String, std::env::VarError>,
) -> Result<Interpolation, ConfigError> {
    let mut result = String::with_capacity(yaml.len());
    let mut pos = 0;
    // Tracked across every substitution source -- an override, the
    // environment, and an inline default can each carry a YAML line break.
    let mut shifted_lines = false;

    while let Some(rel) = yaml[pos..].find('$') {
        let dollar = pos + rel;
        result.push_str(&yaml[pos..dollar]);

        let rest = &yaml[dollar..];
        if rest.starts_with("$$") {
            result.push('$');
            pos = dollar + 2;
            continue;
        }

        let Some(caps) = ENV_VAR_RE.captures(rest) else {
            result.push('$');
            pos = dollar + 1;
            continue;
        };
        let full_match = caps.get(0).unwrap();

        let var_name = caps.get(1).unwrap().as_str();
        let default_value = caps.get(2).map(|m| m.as_str());

        // A placeholder can itself span YAML lines when an inline default
        // contains a lone CR. Replacing that default with a single-line CLI or
        // environment value removes a line break, which invalidates raw-source
        // line mapping just as surely as introducing one does.
        shifted_lines |= contains_yaml_line_break(full_match.as_str());

        // Validate env var name: must be UPPERCASE + underscores only
        if !var_name
            .chars()
            .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
            || var_name.starts_with(|c: char| c.is_ascii_digit())
            || var_name.is_empty()
        {
            return Err(ConfigError::Validation(format!(
                "invalid environment variable name '{}' at position {} — must match [A-Z_][A-Z0-9_]*",
                var_name, dollar
            )));
        }

        // Check extra_vars first, then system env
        if let Some(value) = extra_vars
            .iter()
            .find(|(k, _)| *k == var_name)
            .map(|(_, v)| *v)
        {
            shifted_lines |= contains_yaml_line_break(value);
            result.push_str(value);
        } else {
            match env_var(var_name) {
                Ok(value) => {
                    shifted_lines |= contains_yaml_line_break(&value);
                    result.push_str(&value);
                }
                Err(_) => match default_value {
                    Some(default) => {
                        let unescaped = default.replace("$$", "$");
                        shifted_lines |= contains_yaml_line_break(&unescaped);
                        result.push_str(&unescaped);
                    }
                    None => {
                        return Err(ConfigError::EnvVar {
                            var_name: var_name.to_string(),
                            position: dollar,
                        });
                    }
                },
            }
        }

        pos = dollar + full_match.end();
    }

    result.push_str(&yaml[pos..]);

    Ok(Interpolation {
        text: result,
        shifted_lines,
    })
}

/// YAML recognizes both LF and a lone CR as line breaks. A substitution that
/// introduces either changes the parser's line numbering relative to the raw
/// document, even if the number of LF bytes is unchanged.
fn contains_yaml_line_break(value: &str) -> bool {
    value.contains('\n') || value.contains('\r')
}

/// Parse a pipeline config from a YAML string (after interpolation).
///
/// All YAML parsing flows through `crate::yaml::from_str`, the single
/// chokepoint that owns the DoS-defense [`Budget`].
pub fn parse_config(yaml: &str) -> Result<PipelineConfig, ConfigError> {
    let interpolated = interpolate_env_vars(yaml, &[])?;
    let config: PipelineConfig = crate::yaml::from_str(&interpolated)?;
    validate_config(&config)?;
    Ok(config)
}

/// Parse and validate a pipeline config from a YAML string without reading
/// host environment variables.
///
/// Any `${VAR}` placeholder without an inline default fails with
/// [`ConfigError::EnvVar`] instead of consulting `std::env::var`, keeping
/// fuzzing and other untrusted-input callers deterministic and free of host
/// secret exposure.
pub fn parse_config_without_env(yaml: &str) -> Result<PipelineConfig, ConfigError> {
    let interpolated = interpolate_env_vars_with_metadata_using(yaml, &[], |_| {
        Err(std::env::VarError::NotPresent)
    })?
    .text;
    let config: PipelineConfig = crate::yaml::from_str(&interpolated)?;
    validate_config(&config)?;
    Ok(config)
}

/// Read, interpolate, and parse a pipeline config from a YAML file path
/// **without** running `validate_config`.
///
/// Stamps `config.source_hash` with the BLAKE3 of the post-env-var
/// interpolated YAML so the executor can resolve `{pipeline_hash}` tokens
/// and write provenance sidecars without retaining the source bytes.
///
/// Callers that need a fully-validated config use [`load_config_with_vars`].
/// This split exists so channel source-config patches can mutate the parsed
/// typed config before validation — the patched config is then the one
/// `validate_config` and `compile()` see (see [`load_config_with_vars_and_patches`]).
pub fn parse_config_with_vars(
    path: &std::path::Path,
    extra_vars: &[(&str, &str)],
) -> Result<PipelineConfig, ConfigError> {
    let yaml = crate::yaml::read_bounded_to_string(path)?;
    parse_config_source(&yaml, extra_vars)
}

/// Interpolate, parse, and external-schema-resolve a config from an
/// already-read YAML string, stamping `source_hash` — the file-independent core
/// of [`parse_config_with_vars`]. Callers that already hold the source bytes use
/// this to avoid re-reading (and re-`stat`-ing) the file.
fn parse_config_source(
    yaml: &str,
    extra_vars: &[(&str, &str)],
) -> Result<PipelineConfig, ConfigError> {
    let interpolated = interpolate_env_vars(yaml, extra_vars)?;
    let mut config: PipelineConfig = crate::yaml::from_str(&interpolated)?;
    config.source_hash = *blake3::hash(interpolated.as_bytes()).as_bytes();
    // Resolve any external `.schema.yaml` (`SourceSchema::File`) references to
    // their inline form and fold the resolved content into `source_hash`, so
    // the referenced file's content is part of the pipeline identity and the
    // resolved schema flows to `compile` and the runtime without a re-read.
    resolve_and_hash_external_schemas(&mut config)?;
    Ok(config)
}

/// Resolve every external `.schema.yaml` ([`SourceSchema::File`](crate::config::SourceSchema))
/// reference — on both `source` and `output` nodes — to its inline form, in
/// place, and fold each resolved schema's canonical content into
/// `config.source_hash`.
///
/// `source_hash` is otherwise BLAKE3 over the interpolated YAML text only, so a
/// referenced `.schema.yaml`'s content is absent from the pipeline identity and
/// editing it would silently reuse the same `{pipeline_hash}` — colliding
/// output paths and conflating lineage across schema revisions. Folding the
/// resolved content in (mirroring the channel-patch fold) closes that blind
/// spot. Resolving in place means the config that flows to `compile` and the
/// runtime carries inline columns, so no schema file is re-read downstream.
///
/// Output `schema:` references are resolved here for the same reason. The
/// executor's write boundary reads the output schema's inline columns directly —
/// fixed-width column widths and the declared-decimal `scale` rounding both go
/// through [`SourceSchema::as_columns`], which yields `None` for an unresolved
/// `File`. Resolving at load time means those passes see the declared columns
/// whether the schema was written inline or referenced as a file, instead of the
/// file form silently skipping the scale rounding.
///
/// A config with no external schemas leaves `source_hash` byte-identical.
fn resolve_and_hash_external_schemas(config: &mut PipelineConfig) -> Result<(), ConfigError> {
    // Pass 1: load each external schema file once (immutable walk), collecting
    // its resolved inline form and canonical bytes for the identity fold. Both a
    // source `schema:` and an output `schema:` (fixed-width column widths or a
    // declared-decimal `scale`) may name an external file.
    let mut resolved: Vec<(usize, crate::config::SourceSchema, Vec<u8>)> = Vec::new();
    for (idx, spanned) in config.nodes.iter().enumerate() {
        let (path, node_label) = match &spanned.value {
            crate::config::PipelineNode::Source {
                header,
                config: body,
            } => match &body.schema {
                crate::config::SourceSchema::File(path) => {
                    (path.clone(), format!("source {:?}", header.name))
                }
                _ => continue,
            },
            crate::config::PipelineNode::Sink {
                header,
                config: body,
            } => match &body.sink.schema {
                Some(crate::config::SourceSchema::File(path)) => {
                    (path.clone(), format!("output {:?}", header.name))
                }
                _ => continue,
            },
            _ => continue,
        };
        let inline =
            crate::schema::load_source_schema(std::path::Path::new(&path)).map_err(|e| {
                ConfigError::Validation(format!(
                    "{node_label}: failed to load schema file '{path}': {e}"
                ))
            })?;
        let serialized = serde_json::to_vec(&inline).map_err(|e| {
            ConfigError::Validation(format!(
                "internal: external schema identity hashing for {node_label}: {e}"
            ))
        })?;
        resolved.push((idx, inline, serialized));
    }
    if resolved.is_empty() {
        return Ok(());
    }
    // Pass 2: fold the resolved content into the identity hash and write the
    // inline schema back onto each node.
    let mut hasher = blake3::Hasher::new();
    hasher.update(&config.source_hash);
    for (idx, inline, serialized) in resolved {
        hasher.update(&serialized);
        match &mut config.nodes[idx].value {
            crate::config::PipelineNode::Source { config: body, .. } => {
                body.schema = inline;
            }
            crate::config::PipelineNode::Sink { config: body, .. } => {
                body.sink.schema = Some(inline);
            }
            _ => {}
        }
    }
    config.source_hash = *hasher.finalize().as_bytes();
    Ok(())
}

/// Load, parse, and validate a pipeline config from a YAML file path with
/// extra variables. `extra_vars` are checked before system env vars during
/// interpolation.
pub fn load_config_with_vars(
    path: &std::path::Path,
    extra_vars: &[(&str, &str)],
) -> Result<PipelineConfig, ConfigError> {
    let config = parse_config_with_vars(path, extra_vars)?;
    validate_config(&config)?;
    Ok(config)
}

/// Load and parse a pipeline config, apply channel source-config patches to
/// the parsed typed config, then validate.
///
/// The patches are applied after parse and before `validate_config`, so the
/// patched config is exactly what validation and `compile()` consume on every
/// run path. An empty patch map is a no-op equivalent to
/// [`load_config_with_vars`]. Unknown source names or ill-formed patch ops
/// surface as [`ConfigError::Validation`] before the pipeline compiles.
pub fn load_config_with_vars_and_patches(
    path: &std::path::Path,
    extra_vars: &[(&str, &str)],
    patches: &indexmap::IndexMap<String, crate::config::patch::SourceConfigPatch>,
) -> Result<PipelineConfig, ConfigError> {
    let mut config = parse_config_with_vars(path, extra_vars)?;
    crate::config::patch::apply_source_patches(&mut config, patches)?;
    // Fold the applied patches into the pipeline identity. `parse_config_with_vars`
    // stamped `source_hash` from the pre-patch source bytes, so without this a
    // channel-patched run would share the base pipeline's identity — colliding
    // `{pipeline_hash}` output paths and conflating lineage across the base and
    // its patched variants. An empty patch map contributes nothing, leaving the
    // hash byte-identical to a plain load; a non-empty map mixes a canonical
    // serialization of the patches in, so base-vs-patched and two-different-patch
    // runs get distinct hashes.
    if !patches.is_empty() {
        let serialized = serde_json::to_vec(patches).map_err(|e| {
            ConfigError::Validation(format!("internal: channel patch identity hashing: {e}"))
        })?;
        let mut hasher = blake3::Hasher::new();
        hasher.update(&config.source_hash);
        hasher.update(&serialized);
        config.source_hash = *hasher.finalize().as_bytes();
    }
    validate_config(&config)?;
    Ok(config)
}

/// Load and parse a pipeline config from a YAML file path.
pub fn load_config(path: &std::path::Path) -> Result<PipelineConfig, ConfigError> {
    load_config_with_vars(path, &[])
}

/// Load and validate a pipeline config from an already-read YAML string,
/// running the same interpolation, external-schema resolution, and validation
/// as [`load_config`].
///
/// Exists so a caller holding the source bytes — e.g. `clinker config
/// --resolved`, which both validates and then rewrites the same text — validates
/// without a second read of the file. Reading once removes the TOCTOU window in
/// which the file could change between validation and the rewrite.
pub fn load_config_from_str(yaml: &str) -> Result<PipelineConfig, ConfigError> {
    let config = parse_config_source(yaml, &[])?;
    validate_config(&config)?;
    Ok(config)
}

#[cfg(test)]
mod interpolation_tests {
    use super::*;

    #[test]
    fn legacy_interpolation_api_still_returns_the_interpolated_string() {
        let result: Result<String, ConfigError> =
            interpolate_env_vars("name: ${NAME}\n", &[("NAME", "orders")]);
        assert_eq!(result.unwrap(), "name: orders\n");
    }

    #[test]
    fn metadata_marks_lf_and_lone_cr_from_extra_vars_as_line_shifts() {
        for value in ["first\nsecond", "first\rsecond", "first\r\nsecond"] {
            let interpolation =
                interpolate_env_vars_with_metadata("# ${VALUE}\nnodes: []\n", &[("VALUE", value)])
                    .unwrap();
            assert!(
                interpolation.shifted_lines,
                "YAML line break in {value:?} must invalidate raw line mapping"
            );
        }
    }

    #[test]
    fn metadata_marks_lone_cr_from_a_default_as_a_line_shift() {
        // The interpolation grammar's `.` does not cross LF, but it does
        // accept CR in a default, and saphyr treats that CR as a line break.
        let yaml = "# ${MISSING:-first\rsecond}\n";
        let interpolation = interpolate_env_vars_with_metadata(yaml, &[]).unwrap();
        assert!(
            interpolation.shifted_lines,
            "YAML line break in default must invalidate raw line mapping"
        );
    }

    #[test]
    fn metadata_marks_lone_cr_default_removed_by_extra_var_as_a_line_shift() {
        let yaml = "# ${VALUE:-first\rsecond}\nnodes: []\n";
        let interpolation =
            interpolate_env_vars_with_metadata(yaml, &[("VALUE", "replacement")]).unwrap();
        assert_eq!(interpolation.text, "# replacement\nnodes: []\n");
        assert!(
            interpolation.shifted_lines,
            "removing a YAML line break from a placeholder must invalidate raw line mapping"
        );
    }

    #[test]
    fn metadata_marks_lone_cr_default_removed_by_environment_as_a_line_shift() {
        let yaml = "# ${VALUE:-first\rsecond}\nnodes: []\n";
        let interpolation = interpolate_env_vars_with_metadata_using(yaml, &[], |name| {
            assert_eq!(name, "VALUE");
            Ok("replacement".to_string())
        })
        .unwrap();
        assert_eq!(interpolation.text, "# replacement\nnodes: []\n");
        assert!(
            interpolation.shifted_lines,
            "an environment override that removes a YAML line break must invalidate raw line mapping"
        );
    }

    #[test]
    fn nul_bytes_do_not_panic_or_collide_with_dollar_escape() {
        let yaml = "pipeline:\n  name: \"a\0b\"\n  literal: $${FOO}\n";
        let interpolation = interpolate_env_vars_with_metadata(yaml, &[]).unwrap();
        assert_eq!(
            interpolation.text,
            "pipeline:\n  name: \"a\0b\"\n  literal: ${FOO}\n"
        );
        let err = parse_config("pipeline:\n  name: \0bad\n$$x\0");
        assert!(
            err.is_err(),
            "invalid NUL-bearing YAML should error cleanly without panicking"
        );
    }

    #[test]
    fn dollar_escape_forms_expand_deterministically() {
        let yaml = "a: $${VAR}\nb: $$${VAR}\nc: ${MISSING:-a$$b}\n";
        let out = interpolate_env_vars(yaml, &[("VAR", "val")]).unwrap();
        assert_eq!(out, "a: ${VAR}\nb: $val\nc: a$b\n");
    }

    #[test]
    fn parse_config_without_env_ignores_host_environment() {
        assert!(
            std::env::var_os("PATH").is_some(),
            "test precondition: PATH should be set in host environment"
        );
        let yaml = "pipeline:\n  name: ${PATH}\nnodes: []\n";
        let err = parse_config_without_env(yaml).expect_err("must not read host PATH");
        assert!(
            matches!(err, ConfigError::EnvVar { ref var_name, .. } if var_name == "PATH"),
            "expected ConfigError::EnvVar(PATH), got: {err:?}"
        );

        let with_default = "pipeline:\n  name: ${PATH:-fallback}\n\
            nodes:\n  - type: source\n    name: src\n    config:\n      \
            name: src\n      type: csv\n      path: input.csv\n      \
            schema:\n        - { name: id, type: int }\n  - type: sink\n    \
            name: out\n    input: src\n    config:\n      name: out\n      \
            type: csv\n      path: output.csv\n";
        let parsed = parse_config_without_env(with_default).expect("inline default should apply");
        assert_eq!(parsed.pipeline.name, "fallback");
    }
}

#[cfg(test)]
mod external_schema_tests {
    use super::*;

    fn source_schema(config: &PipelineConfig) -> &crate::config::SourceSchema {
        config
            .nodes
            .iter()
            .find_map(|n| match &n.value {
                crate::config::PipelineNode::Source { config, .. } => Some(&config.schema),
                _ => None,
            })
            .expect("source node present")
    }

    fn output_schema(config: &PipelineConfig) -> Option<&crate::config::SourceSchema> {
        config.nodes.iter().find_map(|n| match &n.value {
            crate::config::PipelineNode::Sink { config, .. } => config.sink.schema.as_ref(),
            _ => None,
        })
    }

    fn write_pipeline_referencing(
        dir: &std::path::Path,
        schema_path: &std::path::Path,
    ) -> std::path::PathBuf {
        let pipeline = format!(
            "pipeline:\n  name: ext_schema_test\n\
             nodes:\n  - type: source\n    name: src\n    config:\n      \
             name: src\n      type: csv\n      path: /tmp/in.csv\n      \
             schema: '{}'\n  - type: sink\n    name: out\n    input: src\n    \
             config:\n      name: out\n      type: csv\n      path: /tmp/out.csv\n",
            schema_path.display()
        );
        let p = dir.join("pipeline.yaml");
        std::fs::write(&p, pipeline).unwrap();
        p
    }

    /// A source's external `.schema.yaml` (`SourceSchema::File`) is resolved to
    /// its inline column list at config-load time, and editing that file
    /// changes `source_hash` even though the pipeline YAML text is unchanged.
    #[test]
    fn external_schema_file_resolves_inline_and_folds_hash() {
        let dir = tempfile::tempdir().unwrap();
        let schema_path = dir.path().join("cols.schema.yaml");
        std::fs::write(
            &schema_path,
            "- { name: amount, type: int }\n- { name: name, type: string }\n",
        )
        .unwrap();
        let pipeline_path = write_pipeline_referencing(dir.path(), &schema_path);

        // Resolution: the `File` reference is replaced by inline columns.
        let config = parse_config_with_vars(&pipeline_path, &[]).unwrap();
        let cols = source_schema(&config)
            .as_columns()
            .expect("external schema resolved to an inline column list");
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "amount");
        assert_eq!(cols[0].ty, cxl::typecheck::Type::Int);
        let hash_v1 = config.source_hash;

        // Hash fold: the pipeline YAML is byte-identical, but the referenced
        // schema content changed, so the pipeline identity must change too.
        std::fs::write(
            &schema_path,
            "- { name: amount, type: float }\n- { name: name, type: string }\n",
        )
        .unwrap();
        let config2 = parse_config_with_vars(&pipeline_path, &[]).unwrap();
        assert_ne!(
            config2.source_hash, hash_v1,
            "editing the external schema file must change source_hash"
        );
    }

    /// A Sink node's external `.schema.yaml` (`SourceSchema::File`) is
    /// resolved to its inline column list at config-load time, exactly like a
    /// source's. Without this the write-boundary passes that read the output
    /// schema through `as_columns()` — fixed-width column widths and the
    /// declared-decimal `scale` rounding — silently skip a file-referenced
    /// schema, diverging from the same schema written inline.
    #[test]
    fn external_output_schema_file_resolves_inline_and_folds_hash() {
        let dir = tempfile::tempdir().unwrap();
        let schema_path = dir.path().join("out_cols.schema.yaml");
        std::fs::write(
            &schema_path,
            "- { name: average, type: decimal, scale: 2 }\n- { name: name, type: string }\n",
        )
        .unwrap();
        // A source with an inline schema and an output referencing the external
        // schema file — isolating the output-node resolution path.
        let pipeline = format!(
            "pipeline:\n  name: ext_output_schema_test\n\
             nodes:\n  - type: source\n    name: src\n    config:\n      \
             name: src\n      type: csv\n      path: /tmp/in.csv\n      \
             schema:\n        - {{ name: average, type: decimal, scale: 2 }}\n        \
             - {{ name: name, type: string }}\n  - type: sink\n    name: out\n    \
             input: src\n    config:\n      name: out\n      type: csv\n      \
             path: /tmp/out.csv\n      schema: '{}'\n",
            schema_path.display()
        );
        let pipeline_path = dir.path().join("pipeline.yaml");
        std::fs::write(&pipeline_path, pipeline).unwrap();

        // Resolution: the output `File` reference is replaced by inline columns,
        // so `as_columns()` (which the write boundary calls) now returns them.
        let config = parse_config_with_vars(&pipeline_path, &[]).unwrap();
        let cols = output_schema(&config)
            .expect("output schema present")
            .as_columns()
            .expect("external output schema resolved to an inline column list");
        assert_eq!(cols.len(), 2);
        assert_eq!(cols[0].name, "average");
        assert_eq!(cols[0].ty, cxl::typecheck::Type::Decimal);
        assert_eq!(cols[0].scale, Some(2));
        let hash_v1 = config.source_hash;

        // Hash fold: editing the referenced output schema changes the pipeline
        // identity even though the pipeline YAML text is byte-identical.
        std::fs::write(
            &schema_path,
            "- { name: average, type: decimal, scale: 4 }\n- { name: name, type: string }\n",
        )
        .unwrap();
        let config2 = parse_config_with_vars(&pipeline_path, &[]).unwrap();
        assert_ne!(
            config2.source_hash, hash_v1,
            "editing the external output schema file must change source_hash"
        );
    }

    /// With no external schema, the fold contributes nothing: `source_hash`
    /// stays exactly the BLAKE3 of the interpolated YAML text.
    #[test]
    fn inline_schema_leaves_hash_untouched() {
        let dir = tempfile::tempdir().unwrap();
        let pipeline = "pipeline:\n  name: inline\n\
             nodes:\n  - type: source\n    name: src\n    config:\n      \
             name: src\n      type: csv\n      path: /tmp/in.csv\n      \
             schema:\n        - { name: amount, type: int }\n  - type: sink\n    \
             name: out\n    input: src\n    config:\n      name: out\n      \
             type: csv\n      path: /tmp/out.csv\n";
        let p = dir.path().join("pipeline.yaml");
        std::fs::write(&p, pipeline).unwrap();
        let config = parse_config_with_vars(&p, &[]).unwrap();
        let interpolated = interpolate_env_vars(pipeline, &[]).unwrap();
        assert_eq!(
            config.source_hash,
            *blake3::hash(interpolated.as_bytes()).as_bytes(),
            "an inline-schema config hashes to exactly the YAML-text BLAKE3"
        );
    }

    /// `load_config_from_str` validates the same YAML the path loader does,
    /// producing an identical config — the property that lets `config
    /// --resolved` validate the bytes it already read instead of re-reading the
    /// file (closing the TOCTOU window between validation and the rewrite).
    #[test]
    fn load_config_from_str_matches_path_loader_and_validates() {
        let yaml = "pipeline:\n  name: read_once\n\
             nodes:\n  - type: source\n    name: src\n    config:\n      \
             name: src\n      type: csv\n      path: /tmp/in.csv\n      \
             schema:\n        - { name: amount, type: int }\n  - type: sink\n    \
             name: out\n    input: src\n    config:\n      name: out\n      \
             type: csv\n      path: /tmp/out.csv\n";
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("pipeline.yaml");
        std::fs::write(&p, yaml).unwrap();

        let from_path = load_config(&p).expect("path loader");
        let from_str = load_config_from_str(yaml).expect("string loader");
        assert_eq!(
            from_path.source_hash, from_str.source_hash,
            "reading once must produce the same pipeline identity as the path loader"
        );
        assert_eq!(from_path.nodes.len(), from_str.nodes.len());

        // Validation still runs: a config that parses but is out of range is
        // rejected (here an out-of-band `resume_threshold`, [E324]).
        let invalid = "pipeline:\n  name: bad\n  memory:\n    resume_threshold: 2.0\n\
             nodes:\n  - type: source\n    name: src\n    config:\n      \
             name: src\n      type: csv\n      path: /tmp/in.csv\n      \
             schema:\n        - { name: amount, type: int }\n";
        assert!(
            matches!(
                load_config_from_str(invalid),
                Err(ConfigError::Validation(_))
            ),
            "load_config_from_str must run validate_config, not just parse"
        );
    }

    #[test]
    fn interpolate_env_vars_handles_many_bare_dollars_linearly() {
        let prefix = "$".repeat(50_000);
        let input = format!("{prefix}${{{}}}{prefix}", "FOO_TEST_VAR");
        let out =
            interpolate_env_vars_with_metadata_using(&input, &[("FOO_TEST_VAR", "ok")], |_| {
                Err(std::env::VarError::NotPresent)
            })
            .expect("interpolation should succeed");
        // Every pair of '$' collapses to one '$'.
        let half = "$".repeat(25_000);
        assert_eq!(out.text, format!("{half}ok{half}"));

        let spaced = "$ ".repeat(50_000);
        let input_spaced = format!("{spaced}${{FOO_TEST_VAR}}");
        let out_spaced = interpolate_env_vars_with_metadata_using(
            &input_spaced,
            &[("FOO_TEST_VAR", "ok")],
            |_| Err(std::env::VarError::NotPresent),
        )
        .expect("spaced bare '$' interpolation should succeed");
        assert_eq!(out_spaced.text, format!("{spaced}ok"));
    }
}
