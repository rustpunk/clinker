//! Plan-time validation for the Reshape node's `bind_schema` guards.
//!
//! Each guard rejects a malformed rule at compile time with an `E200`
//! diagnostic. Because every guard shares the `E200` code, these tests
//! pin the distinctive message substring each one produces, so a future
//! edit that swaps two messages — or drops a guard entirely — fails here
//! rather than letting a malformed pipeline plan silently.
//!
//! Guards covered (one negative path each):
//! - `partition_by` names a field absent from the upstream schema.
//! - `order_by` names a field absent from the upstream schema.
//! - `mutate.set` writes a `partition_by` field (group identity must
//!   survive Reshape).
//! - `mutate.set` writes an engine-stamped `$`-prefixed column.
//! - `mutate.set` targets a column absent from the upstream schema
//!   (Reshape mutates existing columns, never adds new ones).
//! - `synthesize.overrides` targets a missing column in either copy mode.
//! - `synthesize` with `copy_from: none` fails to override every column.
//!
//! One positive path is pinned alongside them: `partition_by: []` is the
//! degenerate whole-input key and must compile, so no guard here grows into
//! rejecting a supported configuration.

use crate::config::{CompileContext, parse_config};

/// Compile `yaml`, expecting failure, and return `(code, message)` pairs.
fn compile_diagnostics(yaml: &str) -> Vec<(String, String)> {
    let config = parse_config(yaml).expect("parse_config");
    let diags = config
        .compile(&CompileContext::default())
        .expect_err("compile should fail");
    diags
        .iter()
        .map(|d| (d.code.clone(), d.message.clone()))
        .collect()
}

/// Assert that some emitted `E200` carries every substring in `needles`.
fn assert_e200_contains(diags: &[(String, String)], needles: &[&str]) {
    let found = diags
        .iter()
        .filter(|(code, _)| code == "E200")
        .any(|(_, msg)| needles.iter().all(|n| msg.contains(n)));
    assert!(
        found,
        "expected an E200 containing all of {needles:?}, got {diags:?}"
    );
}

/// Wrap a reshape `config:` block in a source → reshape → output pipeline
/// whose upstream schema is `id: string, amount: int, label: string` and
/// whose partition key is `id`.
fn pipeline_with_reshape_config(reshape_config: &str) -> String {
    format!(
        r#"
pipeline:
  name: reshape_validation
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: id, type: string }}
        - {{ name: amount, type: int }}
        - {{ name: label, type: string }}
  - type: reshape
    name: rs
    input: src
    config:
{reshape_config}
  - type: sink
    name: out
    input: rs
    config:
      name: out
      type: csv
      path: out.csv
"#
    )
}

// `partition_by: []` is the degenerate correlation key: every record keys to
// the same empty tuple, so the whole input forms one group and the rules apply
// across the entire dataset. It is a supported configuration, not a malformed
// one — a bind-time arity rule here would delete that capability, so this test
// pins the compile.
#[test]
fn empty_partition_by_groups_the_whole_input() {
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: []
      rules:
        - name: r
          when: "amount > 0"
          mutate:
            set:
              label: "'x'""#,
    );
    let config = parse_config(&yaml).expect("parse_config");
    config
        .compile(&CompileContext::default())
        .expect("`partition_by: []` groups the whole input and must compile");
}

#[test]
fn partition_by_unknown_field_rejected() {
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: [nonexistent]
      rules:
        - name: r
          when: "amount > 0"
          mutate:
            set:
              label: "'x'""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(
        &diags,
        &[
            "partition_by field",
            "nonexistent",
            "not present in the upstream schema",
        ],
    );
}

#[test]
fn order_by_unknown_field_rejected() {
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: [id]
      order_by:
        - { field: nonexistent, order: asc }
      rules:
        - name: r
          when: "amount > 0"
          mutate:
            set:
              label: "'x'""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(
        &diags,
        &[
            "order_by field",
            "nonexistent",
            "not present in the upstream schema",
        ],
    );
}

#[test]
fn mutate_set_partition_key_rejected() {
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: [id]
      rules:
        - name: r
          when: "amount > 0"
          mutate:
            set:
              id: "'reassigned'""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(
        &diags,
        &[
            "mutate.set may not write",
            "partition_by field",
            "group identity must survive",
        ],
    );
}

#[test]
fn mutate_set_engine_stamped_column_rejected() {
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: [id]
      rules:
        - name: r
          when: "amount > 0"
          mutate:
            set:
              $meta.synthetic: "true""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(
        &diags,
        &["mutate.set may not write the engine-stamped column"],
    );
}

#[test]
fn mutate_set_unknown_target_rejected() {
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: [id]
      rules:
        - name: r
          when: "amount > 0"
          mutate:
            set:
              nonexistent: "'x'""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(
        &diags,
        &["mutate.set target", "nonexistent", "does not add new ones"],
    );
}

#[test]
fn synthesize_unknown_override_target_rejected() {
    for mode in ["trigger", "none"] {
        let yaml = pipeline_with_reshape_config(&format!(
            r#"      partition_by: [id]
      rules:
        - name: r
          when: "amount > 0"
          synthesize:
            copy_from: {mode}
            overrides:
              id: "id"
              amount: "amount"
              label: "label"
              nonexistent: "amount + 1""#,
        ));
        assert_e200_contains(
            &compile_diagnostics(&yaml),
            &[
                "synthesize.overrides target",
                "nonexistent",
                "upstream schema",
            ],
        );
    }
}

#[test]
fn synthesize_copy_from_none_missing_override_rejected() {
    // `copy_from: none` starts all-null, so every user column (`amount`,
    // `label`) must appear in `overrides`. Here only `amount` is supplied,
    // so `label` is reported missing.
    let yaml = pipeline_with_reshape_config(
        r#"      partition_by: [id]
      rules:
        - name: r
          when: "amount > 0"
          synthesize:
            copy_from: none
            overrides:
              id: "id"
              amount: "amount""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(
        &diags,
        &["copy_from: none", "must override every column", "label"],
    );
}

/// Wrap a reshape `rules:` block in a pipeline whose source declares an XML
/// envelope (`$doc.BatchInfo.batch_id` type-resolves), so the `$doc` guard
/// fires on a resolved reference rather than a parse or unknown-section
/// error. The upstream schema is `account: string, amount: int, note:
/// string`; the partition key is `account`.
fn pipeline_with_envelope_reshape_rules(rules: &str) -> String {
    format!(
        r#"
pipeline:
  name: reshape_doc_guard
nodes:
  - type: source
    name: payments
    config:
      name: payments
      type: xml
      glob: ./*.xml
      options:
        record_path: doc/records/record
      envelope:
        sections:
          BatchInfo:
            extract: {{ xml_path: "/doc/BatchInfo" }}
            fields:
              batch_id: string
      schema:
        - {{ name: account, type: string }}
        - {{ name: amount, type: int }}
        - {{ name: note, type: string }}
  - type: reshape
    name: rs
    input: payments
    config:
      partition_by: [account]
      rules:
{rules}
  - type: sink
    name: out
    input: rs
    config:
      name: out
      type: csv
      path: out.csv
"#
    )
}

/// The substrings every `$doc`-guard diagnostic must carry, regardless of
/// which rule fragment triggered it.
const DOC_GUARD_NEEDLES: &[&str] = &[
    "references `$doc` document context",
    "Reshape spills per-group state",
    "current limitation",
];

#[test]
fn doc_context_reference_in_mutate_set_rejected() {
    // Reshape spills per-group input records to disk under memory pressure and
    // re-runs the rules on reload, but the spill round-trip does not carry
    // document envelope context, so a `$doc` reference would resolve to null
    // for a spilled group and to the real envelope for a resident one —
    // output that depends on the memory budget. The guard scans every rule
    // fragment; this pins the `mutate.set` site.
    let yaml = pipeline_with_envelope_reshape_rules(
        r#"        - name: stamp_batch
          when: "amount > 0"
          mutate:
            set:
              note: "$doc.BatchInfo.batch_id""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(&diags, DOC_GUARD_NEEDLES);
}

#[test]
fn doc_context_reference_in_when_rejected() {
    // The guard must also fire on a `$doc` reference in the `when` predicate,
    // not just an assignment fragment.
    let yaml = pipeline_with_envelope_reshape_rules(
        r#"        - name: stamp_batch
          when: "$doc.BatchInfo.batch_id == note"
          mutate:
            set:
              note: "'x'""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(&diags, DOC_GUARD_NEEDLES);
}

#[test]
fn doc_context_reference_in_synthesize_override_rejected() {
    // And on a `$doc` reference in a `synthesize.overrides` expression.
    let yaml = pipeline_with_envelope_reshape_rules(
        r#"        - name: emit_batch_row
          when: "amount > 0"
          synthesize:
            copy_from: none
            overrides:
              account: "account"
              amount: "amount"
              note: "$doc.BatchInfo.batch_id""#,
    );
    let diags = compile_diagnostics(&yaml);
    assert_e200_contains(&diags, DOC_GUARD_NEEDLES);
}
