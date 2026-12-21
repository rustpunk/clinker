//! Error-handling strategy and DLQ configuration types.

use crate::config::CorrelationFanoutPolicy;
use serde::{Deserialize, Serialize};

fn default_max_group_buffer() -> Option<u64> {
    Some(100_000)
}

/// Error handling strategy and DLQ configuration.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ErrorHandlingConfig {
    #[serde(default = "default_strategy")]
    pub strategy: ErrorStrategy,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dlq: Option<DlqConfig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub type_error_threshold: Option<f64>,
    /// Maximum entries a correlation group may hold: one per Sink a row
    /// reaches plus one per failure, not distinct rows. A group that goes
    /// over this cap is DLQ'd whole at commit: its failures as their own
    /// triggers, its other rows under one `group_size_exceeded` trigger as
    /// collateral. Default: 100_000.
    #[serde(
        default = "default_max_group_buffer",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_group_buffer: Option<u64>,
    /// Pipeline-level default for collateral fan-out at correlation commit.
    /// Defaults to `Any` when any source has a correlation key; pipelines
    /// without any correlation key never observe this field. Per-Combine
    /// / per-Sink overrides win against this default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_fanout_policy: Option<CorrelationFanoutPolicy>,
}

impl Default for ErrorHandlingConfig {
    fn default() -> Self {
        Self {
            strategy: default_strategy(),
            dlq: None,
            type_error_threshold: None,
            max_group_buffer: None,
            correlation_fanout_policy: None,
        }
    }
}

/// Error handling strategy variants.
///
/// Two dispositions, and the runtime distinguishes exactly these two: abort
/// the run on the first record failure, or dead-letter the failing record and
/// keep going.
#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ErrorStrategy {
    FailFast,
    Continue,
}

/// The strategy spellings a pipeline may write, in the order the diagnostic
/// lists them.
pub(super) const ERROR_STRATEGY_VARIANTS: &[&str] = &["fail_fast", "continue"];

/// Hand-written so a pipeline still writing the removed `best_effort` gets a
/// migration diagnostic naming its replacement rather than a bare
/// unknown-variant list. `every_listed_strategy_parses` keeps the accepted
/// spellings and [`ERROR_STRATEGY_VARIANTS`] from drifting apart.
impl<'de> Deserialize<'de> for ErrorStrategy {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let s = String::deserialize(deserializer)?;
        match s.as_str() {
            "fail_fast" => Ok(Self::FailFast),
            "continue" => Ok(Self::Continue),
            "best_effort" => Err(serde::de::Error::custom(
                "`error_handling.strategy: best_effort` is not a strategy: it was \
                 removed because it behaved identically to `continue` — both routed \
                 the failing record to the dead-letter queue and kept the run going. \
                 Write `strategy: continue` instead",
            )),
            other => Err(serde::de::Error::unknown_variant(
                other,
                ERROR_STRATEGY_VARIANTS,
            )),
        }
    }
}

fn default_strategy() -> ErrorStrategy {
    ErrorStrategy::FailFast
}

/// Dead-letter queue configuration.
///
/// `max_rate` is a cumulative fraction in `(0.0, 1.0]` (E318 rejects zero
/// and anything above one). When set, the pipeline halts once
/// `dlq_count / rows_ingested >= max_rate` and
/// `rows_ingested >= min_records`, where `rows_ingested` counts the rows
/// read so far, not a total known ahead of the read. `min_records`
/// defaults to 100 to avoid 1/1 = 100% false positives on the first
/// failure.
///
/// A `per_source` `max_rate`, keyed by Source-node name, adds a check; it
/// does not replace the pipeline-wide one. After each dead letter the
/// source's own `max_rate` is checked first, over that source's dead
/// letters and rows (its `min_records` falls back to the pipeline-wide
/// value), and then the pipeline-wide `max_rate` over every source. Either
/// ceiling halts the run: E316 names the source, E315 is pipeline-wide, and
/// a row that crosses both reports E316. A per-source `path`, if set,
/// reroutes that source's dead-lettered rows to a separate file — those
/// rows do not appear in the pipeline-wide file.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DlqConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_reason: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_source_row: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_records: Option<u64>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub per_source: std::collections::BTreeMap<String, DlqPerSourceConfig>,
}

/// Per-source overrides for [`DlqConfig`].
///
/// Operators consulting `path` should grep both the pipeline-wide DLQ
/// file and every per-source file — rows with a `per_source` path
/// override do not duplicate into the pipeline-wide file.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DlqPerSourceConfig {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_rate: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub min_records: Option<u64>,
}

/// Default `min_records` floor used when neither pipeline-wide nor per-source
/// override is supplied.
pub const DEFAULT_DLQ_MIN_RECORDS: u64 = 100;
