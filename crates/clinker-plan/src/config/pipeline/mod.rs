//! Top-level pipeline configuration and the compile pipeline that lowers it to an execution plan.

mod accessors;
mod compile;
mod error_handling;
mod lineage_and_doc;
mod lowering;
mod shadow_group_by;
mod validation;

#[cfg(test)]
mod tests;

pub use error_handling::{
    DEFAULT_DLQ_MIN_RECORDS, DlqConfig, DlqPerSourceConfig, ErrorHandlingConfig, ErrorStrategy,
};
pub(crate) use lineage_and_doc::resolve_producer_port;
pub(crate) use lowering::{LoweringCtx, lower_node_to_plan_node};
pub(crate) use validation::{
    dotted_node_name_diagnostic, validate_config, validate_csv_byte_option, validate_node_configs,
};

use super::*;
use crate::yaml::Spanned;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

/// Origin of [`MemoryConfig::limit`] after CLI overrides are applied.
///
/// Deserialized configs default to [`MemoryLimitSource::Config`], so `--explain`
/// attributes an explicit `pipeline.memory.limit` to the pipeline YAML and an
/// omitted or empty value to the default unless the CLI sets
/// [`MemoryLimitSource::CliFlag`] when applying `--memory-limit`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum MemoryLimitSource {
    #[default]
    Config,
    CliFlag,
}

/// Top-level pipeline configuration, deserialized from YAML.
///
/// Only the unified `nodes:` YAML shape parses. Legacy top-level
/// `inputs:`/`outputs:`/`transformations:` sections are rejected by
/// serde at deserialization time.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineConfig {
    pub pipeline: PipelineMeta,
    /// Unified pipeline node taxonomy. Each node carries its
    /// YAML source span via the [`Spanned`] outer wrap.
    #[serde(skip_serializing)]
    pub nodes: Vec<Spanned<PipelineNode>>,
    #[serde(default)]
    pub error_handling: ErrorHandlingConfig,
    /// External tooling metadata: pipeline-level notes. Ignored by the engine.
    #[serde(default, rename = "_notes", skip_serializing_if = "Option::is_none")]
    pub notes: Option<serde_json::Value>,
    /// BLAKE3 hash of the post-env-var-interpolated source YAML bytes.
    /// Stamped by [`load_config_with_vars`]; zero array for in-memory
    /// configs that did not flow through a file load (e.g. tests).
    /// Threaded onto `CompiledPlan` at compile time so the executor can
    /// expand `{pipeline_hash}` template tokens and stamp provenance
    /// sidecars without needing to re-read the source.
    #[serde(skip)]
    pub source_hash: [u8; 32],
    /// Channel `sources:` patches whose qualified key (`<composition>.<source>`)
    /// addressed a source declared inside a composition body. Those bodies are
    /// not expanded into `nodes` at patch time, so `apply_source_patches`
    /// stashes them here for `bind_composition` to apply after re-reading each
    /// body. Empty for a plain pipeline or a channel that only patches
    /// top-level sources.
    #[serde(skip)]
    pub body_source_patches: crate::config::patch::BodySourcePatchMap,
    /// Origin of `pipeline.memory.limit` after CLI `--memory-limit` injection.
    #[serde(skip)]
    pub memory_limit_source: MemoryLimitSource,
}

/// Pipeline-level metadata and global settings.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PipelineMeta {
    pub name: String,
    /// Memory-arbitrator tuning. Whole block is optional; when omitted
    /// each field falls back to its default (512 MiB limit, `pause`
    /// backpressure policy).
    #[serde(default, skip_serializing_if = "MemoryConfig::is_default")]
    pub memory: MemoryConfig,
    /// Per-batch event count for streaming inter-stage handoff. Bounds
    /// how many records (plus document-boundary punctuations) a
    /// streaming-eligible stage accumulates before charging and handing
    /// off one batch, so peak inter-stage memory is one batch rather than
    /// the whole stage. `None` (omitted) falls back to the executor's
    /// default batch size; an explicit
    /// `0` is rejected at config validation (a zero batch never flushes).
    /// A per-Transform `batch_size` on `TransformBody` overrides this for
    /// that one stage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_size: Option<usize>,
    /// Static configuration knobs read via `$vars.<key>`. Flat top-level
    /// shape: `vars: { fuzzy_threshold: { type: float, default: 0.85 } }`.
    /// Channel-overridable, frozen at pipeline start. No producer; no
    /// DAG-descendant rule. Producer-written scoped state lives on
    /// individual Transforms via their `declares:` block.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub vars: Option<IndexMap<String, ScopedVarDecl>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_formats: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rules_path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<ConcurrencyConfig>,
    // Typed capture for rejected reserved fields. The value wrapper preserves
    // each authored occurrence's source location until plan validation emits
    // its field-specific diagnostic; no explicit value reaches execution.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub date_locale: Option<Spanned<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub log_rules: Option<Spanned<serde_json::Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_provenance: Option<Spanned<bool>>,
    /// Execution metrics spool configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<MetricsConfig>,
}

/// Memory-arbitrator tuning, nested under `pipeline.memory`.
///
/// `limit` accepts a byte-size suffix grammar: `"512M"`, `"2G"`,
/// `"1024K"`, or a raw integer byte count. When omitted, the
/// arbitrator falls back to a 512 MiB hard ceiling, resolved at
/// construction time by the memory subsystem rather than here.
///
/// `backpressure` selects the active arbitration policy. The
/// default `pause` installs `BackPressurePreferred -> Priority`:
/// prefer pausing a producer over forcing anyone to spill, falling
/// back to cheapest-to-spill-first when no consumer can be paused.
/// `spill` installs bare `Priority` for users who want react-only
/// behavior keyed on per-operator spill priority. `both` installs
/// `BackPressurePreferred -> LargestFirst`: pause when possible,
/// otherwise force the largest holder regardless of priority.
///
/// `resume_threshold` tunes the low watermark at which a paused producer
/// resumes under the pausing policies — the pause/resume hysteresis band
/// runs from `resume_threshold`·limit up to the 0.80·limit soft threshold.
/// Omitted → 0.70.
///
/// `PartialEq`/`Eq` derive over `Option<f64>` is sound here: the field is
/// only ever `None` or a plan-time-validated finite value in `(0, 0.80)`,
/// never `NaN`, so no `Eq`-violating float ever reaches the comparison.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct MemoryConfig {
    /// Hard memory limit for the arbitrator. `None` (omitted) →
    /// 512 MiB at construction time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<String>,
    /// Arbitration policy selector. Omitted → `pause` (the runtime
    /// default).
    #[serde(skip_serializing_if = "BackpressureKnob::is_default")]
    pub backpressure: BackpressureKnob,
    /// Fraction of the hard `limit` at which a producer paused under memory
    /// pressure resumes (the low watermark of the pause/resume hysteresis
    /// band). Must sit strictly below the soft/spill fraction (0.80) and
    /// above 0. `None` (omitted) → 0.70. Lower = a wider band (a paused
    /// producer stays paused longer, smoother but slower to re-open);
    /// higher = a narrower band (faster re-open, more thrash-prone).
    /// Validated at plan time (E324); resolved to its default by the
    /// arbitrator builder when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_threshold: Option<f64>,
}

impl MemoryConfig {
    /// True when every field matches its default. Used as the
    /// `skip_serializing_if` gate on `PipelineMeta.memory` so a
    /// pipeline with no memory opinions round-trips through serde
    /// without emitting an empty `memory: {}` block.
    pub fn is_default(&self) -> bool {
        self == &Self::default()
    }
}

/// Arbitration policy selector for `pipeline.memory.backpressure`.
///
/// Values are user-facing YAML strings: `spill`, `pause`, `both`.
/// `Pause` is the runtime default.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum BackpressureKnob {
    /// `Priority` only — never pause a producer. Equivalent to the
    /// post-#108 / pre-#157 react-only behavior, but with
    /// deterministic priority-based victim selection rather than
    /// "whichever operator polls next."
    Spill,
    /// `BackPressurePreferred -> Priority` — pause any
    /// back-pressureable consumer before forcing a spill; otherwise
    /// fall back to `Priority`. Default.
    #[default]
    Pause,
    /// `BackPressurePreferred -> LargestFirst` — pause when
    /// possible, otherwise force the largest holder to spill
    /// regardless of priority. Useful when one operator dominates
    /// the budget and a fairness override is wanted.
    Both,
}

impl BackpressureKnob {
    /// True when this knob equals the default (`Pause`). Used as
    /// the `skip_serializing_if` gate inside `MemoryConfig` so a
    /// `backpressure: pause` field is dropped from serde output
    /// rather than re-emitted as redundant noise.
    pub fn is_default(&self) -> bool {
        matches!(self, Self::Pause)
    }

    /// Whether this policy can park a producer on a pause that only a
    /// later `resume()` releases.
    ///
    /// `Pause` and `Both` both install a `BackPressurePreferred` front
    /// that prefers pausing a back-pressureable producer over forcing a
    /// spill; `Spill` (bare `Priority`) never pauses. The distinction is
    /// load-bearing for the unsatisfiable-budget startup check: a budget
    /// below the process baseline RSS deadlocks only under a pausing
    /// policy (the paused Source never resumes because RSS can never drop
    /// under the ceiling), whereas under `Spill` the same budget spills
    /// or aborts immediately and makes forward progress.
    pub fn pauses_producers(&self) -> bool {
        match self {
            Self::Spill => false,
            Self::Pause | Self::Both => true,
        }
    }

    /// Display name of the arbitration policy this knob selects.
    ///
    /// Matches the `policy_name()` the corresponding boxed policy reports
    /// at runtime, so the `--explain` plan-time renderer can label the
    /// policy without constructing the runtime arbitrator.
    pub fn policy_name(&self) -> &'static str {
        match self {
            Self::Spill => "Priority",
            Self::Pause => "BackPressurePreferred -> Priority",
            Self::Both => "BackPressurePreferred -> LargestFirst",
        }
    }
}

/// Execution metrics reporting configuration.
///
/// Clinker writes one JSON file per pipeline run to `spool_dir` using an
/// atomic write-then-rename strategy. A separate `clinker metrics collect`
/// command sweeps the spool and appends records to an NDJSON archive.
///
/// Config precedence (highest → lowest):
/// `--metrics-spool-dir` CLI flag > `CLINKER_METRICS_SPOOL_DIR` env var > this field.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MetricsConfig {
    /// Directory where per-execution JSON files are spooled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub spool_dir: Option<String>,
}

/// Concurrency settings for parallel chunk processing.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ConcurrencyConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub threads: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chunk_size: Option<usize>,
}

/// Reserved `$pipeline.*` member names that cannot be used as
/// `declares:` entry names with `scope: pipeline`. Mirrors
/// `crates/cxl/src/resolve/pass.rs::PIPELINE_MEMBERS`.
pub const RESERVED_PIPELINE_NAMES: &[&str] = &[
    "start_time",
    "name",
    "execution_id",
    "batch_id",
    "total_count",
    "ok_count",
    "dlq_count",
    "filtered_count",
    "distinct_count",
];

/// Reserved `$source.*` member names. Mirrors
/// `crates/cxl/src/resolve/pass.rs::SOURCE_MEMBERS`.
pub const RESERVED_SOURCE_NAMES: &[&str] = &[
    "file",
    "row",
    "path",
    "count",
    "batch",
    "ingestion_timestamp",
    "name",
];

/// Reserved `$record.*` member names. Empty today — issue #44 will add
/// `index` (record's positional index in its source) and `source` (a
/// back-reference to the originating source-node name) as builtin
/// members.
pub const RESERVED_RECORD_NAMES: &[&str] = &[];

/// Single source of truth for the reserved-name lookup by scope.
/// Used by `declares:` validation and channel-overlay validation.
pub fn reserved_names_for(scope: pipeline_node::VarScope) -> &'static [&'static str] {
    match scope {
        pipeline_node::VarScope::Pipeline => RESERVED_PIPELINE_NAMES,
        pipeline_node::VarScope::Source => RESERVED_SOURCE_NAMES,
        pipeline_node::VarScope::Record => RESERVED_RECORD_NAMES,
    }
}
