//! Budgeted YAML parsing helper for the detached `release-policy` tool.
//!
//! Mirrors `crates/clinker-plan/src/yaml.rs` limits so workflow and Dependabot
//! YAML files never enter `serde_saphyr` without an explicit DoS budget.

use serde::de::DeserializeOwned;

use crate::limits::MAX_INPUT_BYTES;

fn budget_options() -> serde_saphyr::Options {
    serde_saphyr::options! {
        budget: serde_saphyr::budget! {
            max_reader_input_bytes: Some(MAX_INPUT_BYTES),
            max_depth: 256,
            max_inclusion_depth: 0,
            max_nodes: 100_000,
            enforce_alias_anchor_ratio: true,
        },
    }
}

/// Deserialize YAML with the canonical input, depth, node, inclusion, and alias budgets.
pub fn from_str<T: DeserializeOwned>(yaml: &str) -> Result<T, serde_saphyr::Error> {
    serde_saphyr::from_str_with_options(yaml, budget_options())
}
