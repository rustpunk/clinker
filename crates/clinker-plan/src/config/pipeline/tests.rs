#[cfg(test)]
mod encoding_policy_tests {
    use super::super::*;

    #[test]
    fn composition_body_encoding_gate_rejects_typed_source_and_sink_options() {
        let yaml = "pipeline: { name: charset_gate }\nnodes:\n  - type: source\n    name: src\n    config: { name: src, path: input.csv, type: csv, schema: [{ name: value, type: string }] }\n  - type: sink\n    name: dest\n    input: src\n    config: { name: dest, path: output.csv, type: csv }\n";
        let mut config = parse_config(yaml).unwrap();
        for node in &mut config.nodes {
            match &mut node.value {
                PipelineNode::Source { config, .. } => {
                    config.source.format = InputFormat::X12(Some(X12InputOptions {
                        encoding: Some("windows-1252".into()),
                        ..Default::default()
                    }));
                }
                PipelineNode::Sink { config, .. } => {
                    config.sink.format = OutputFormat::Csv(Some(CsvOutputOptions {
                        encoding: Some("shift_jis".into()),
                        ..Default::default()
                    }));
                }
                _ => {}
            }
        }
        // Composition binding calls this same node-local admission boundary.
        let violations = validate_node_configs(&config.nodes);
        assert_eq!(violations.len(), 2);
        assert_eq!(violations[0].node_index, 0);
        assert!(violations[0].message.contains("windows-1252"));
        assert_eq!(violations[1].node_index, 1);
        assert!(violations[1].message.contains("shift_jis"));
    }
}

#[cfg(test)]
mod csv_byte_option_validation_tests {
    use crate::config::parse_config;

    /// Minimal single-source, single-output CSV pipeline whose *source* carries
    /// a caller-supplied `options:` body (each line indented eight spaces to sit
    /// under the node's `options:` key).
    fn source_options_pipeline(options_body: &str) -> String {
        format!(
            r#"
pipeline:
  name: csv_byte_option
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: a, type: string }}
      options:
{options_body}
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: out.csv
"#
        )
    }

    /// Same shape, but the caller-supplied `options:` body lives on the
    /// *output* node so the output-side delimiter check is exercised.
    fn output_options_pipeline(options_body: &str) -> String {
        format!(
            r#"
pipeline:
  name: csv_byte_option
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: a, type: string }}
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: out.csv
      options:
{options_body}
"#
        )
    }

    #[test]
    fn source_delimiter_empty_rejected() {
        let err = parse_config(&source_options_pipeline("        delimiter: \"\""))
            .expect_err("empty delimiter must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("delimiter") && msg.contains("one ASCII byte"),
            "msg: {msg}"
        );
    }

    #[test]
    fn source_delimiter_multichar_rejected() {
        let err = parse_config(&source_options_pipeline("        delimiter: \"||\""))
            .expect_err("multi-character delimiter must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("\"||\"") && msg.contains("one ASCII byte"),
            "msg must name the offending value: {msg}"
        );
    }

    #[test]
    fn source_delimiter_non_ascii_rejected() {
        let err = parse_config(&source_options_pipeline("        delimiter: \"→\""))
            .expect_err("non-ASCII delimiter must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("delimiter") && msg.contains("one ASCII byte"),
            "msg: {msg}"
        );
    }

    #[test]
    fn source_delimiter_single_ascii_accepted() {
        parse_config(&source_options_pipeline("        delimiter: \"|\""))
            .expect("a single-byte pipe delimiter is valid");
    }

    #[test]
    fn source_delimiter_tab_accepted() {
        // A YAML double-quoted `"\t"` decodes to one tab byte (0x09) — a valid
        // single-byte ASCII delimiter that must pass.
        parse_config(&source_options_pipeline("        delimiter: \"\\t\""))
            .expect("a tab delimiter is valid");
    }

    #[test]
    fn source_quote_char_non_ascii_rejected() {
        let err = parse_config(&source_options_pipeline("        quote_char: \"→\""))
            .expect_err("non-ASCII quote_char must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("quote_char") && msg.contains("one ASCII byte"),
            "msg: {msg}"
        );
    }

    #[test]
    fn source_quote_char_single_ascii_accepted() {
        parse_config(&source_options_pipeline("        quote_char: \"'\""))
            .expect("a single-byte quote char is valid");
    }

    #[test]
    fn output_delimiter_multichar_rejected() {
        let err = parse_config(&output_options_pipeline("        delimiter: \"||\""))
            .expect_err("multi-character output delimiter must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains(r#"output "out""#) && msg.contains("one ASCII byte"),
            "msg must name the output and the requirement: {msg}"
        );
    }

    #[test]
    fn output_delimiter_single_ascii_accepted() {
        parse_config(&output_options_pipeline("        delimiter: \"|\""))
            .expect("a single-byte output delimiter is valid");
    }
}

#[cfg(test)]
mod memory_config_resume_threshold_tests {
    use super::super::MemoryConfig;
    use crate::config::parse_config;

    /// Minimal pipeline whose `pipeline.memory` block carries a
    /// caller-supplied body (each line indented four spaces to sit under the
    /// `memory:` key).
    fn memory_pipeline(memory_body: &str) -> String {
        format!(
            r#"
pipeline:
  name: resume_threshold
  memory:
{memory_body}
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: a, type: string }}
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: out.csv
"#
        )
    }

    #[test]
    fn omitted_resume_threshold_keeps_memory_config_default() {
        // An unset knob leaves the whole `memory` block at its default, so
        // `is_default()` stays truthful and no empty block is emitted.
        let cfg = MemoryConfig::default();
        assert!(cfg.resume_threshold.is_none());
        assert!(cfg.is_default());
    }

    #[test]
    fn set_resume_threshold_survives_serde_round_trip_and_unset_is_omitted() {
        let set = MemoryConfig {
            resume_threshold: Some(0.6),
            ..Default::default()
        };
        let json = serde_json::to_string(&set).expect("serialize");
        let back: MemoryConfig = serde_json::from_str(&json).expect("deserialize");
        assert_eq!(back.resume_threshold, Some(0.6));
        assert_eq!(back, set);

        // An unset value is omitted from serialized output (the
        // `skip_serializing_if = "Option::is_none"` gate) so a pipeline with
        // no memory opinions round-trips byte-identically.
        let unset = MemoryConfig::default();
        let json = serde_json::to_string(&unset).expect("serialize default");
        assert!(
            !json.contains("resume_threshold"),
            "an unset resume_threshold must not appear in serialized output: {json}"
        );
    }

    #[test]
    fn in_band_resume_threshold_accepted_at_plan_time() {
        parse_config(&memory_pipeline("    resume_threshold: 0.6"))
            .expect("a resume_threshold strictly inside (0, 0.80) is valid");
    }

    #[test]
    fn out_of_range_resume_threshold_rejected_at_plan_time() {
        // Each of these violates `0 < resume < 0.80`; all must be rejected
        // with the E324 range diagnostic before any executor construction.
        for bad in ["0.9", "0.8", "0.0", "-0.1", "1.5"] {
            let body = format!("    resume_threshold: {bad}");
            let err = parse_config(&memory_pipeline(&body))
                .expect_err(&format!("resume_threshold {bad} must be rejected"));
            let msg = err.to_string();
            assert!(
                msg.contains("E324") && msg.contains("resume_threshold"),
                "rejection must name E324 and the knob for {bad}: {msg}"
            );
        }
    }

    #[test]
    fn misspelled_resume_threshold_key_rejected_as_unknown_field() {
        // `deny_unknown_fields` on `MemoryConfig` still rejects a typo'd key
        // — the new knob does not loosen the strict memory block.
        let err = parse_config(&memory_pipeline("    resume_treshold: 0.7"))
            .expect_err("a misspelled memory key must be rejected");
        let msg = err.to_string();
        assert!(
            msg.contains("resume_treshold") || msg.contains("unknown field"),
            "rejection must flag the unknown field: {msg}"
        );
    }
}

#[cfg(test)]
mod inert_metadata_tests {
    use super::super::validation::validate_inert_metadata;
    use super::super::*;
    use crate::config::parse_config;

    fn pipeline(metadata: &str) -> String {
        format!(
            "pipeline:\n  name: inert_metadata\n{metadata}nodes:\n  - type: source\n    name: src\n    config:\n      name: src\n      type: csv\n      path: in.csv\n      schema: [{{ name: id, type: int }}]\n  - type: sink\n    name: out\n    input: src\n    config: {{ name: out, type: csv, path: out.csv }}\n"
        )
    }

    #[test]
    fn inert_metadata_omission_is_accepted_and_explicit_values_are_rejected() {
        let omitted = parse_config(&pipeline("")).expect("omission parses");
        assert!(validate_inert_metadata(&omitted).is_empty());
        omitted
            .compile(&CompileContext::default())
            .expect("omission produces an accepted plan");

        for (field, value, code) in [
            ("date_locale", "\"\"", "E119"),
            ("log_rules", "{}", "E124"),
            ("include_provenance", "false", "E125"),
        ] {
            let config = parse_config(&pipeline(&format!("  {field}: {value}\n")))
                .expect("typed inert field must survive parsing for validation");
            let diagnostics = validate_inert_metadata(&config);
            assert_eq!(diagnostics.len(), 1, "{field}: {diagnostics:?}");
            assert_eq!(diagnostics[0].code, code);
            assert!(diagnostics[0].message.contains(field));
            assert!(
                diagnostics[0]
                    .help
                    .as_deref()
                    .is_some_and(|help| help.contains(field)),
                "{field} diagnostic needs a paste-ready correction",
            );
            let compile_diagnostics = config
                .compile(&CompileContext::default())
                .expect_err("no explicit inert metadata may enter a compiled plan");
            assert!(
                compile_diagnostics
                    .iter()
                    .any(|diagnostic| diagnostic.code == code)
            );
        }
    }

    #[test]
    fn inert_metadata_adjacent_fields_keep_distinct_authored_spans() {
        let config = parse_config(&pipeline(
            "  date_locale: en-US\n  log_rules: {}\n  include_provenance: false\n",
        ))
        .expect("typed inert fields parse");
        let diagnostics = validate_inert_metadata(&config);
        let lines: Vec<_> = diagnostics
            .iter()
            .map(|diagnostic| diagnostic.primary.span.synthetic_line_number())
            .collect();
        assert_eq!(lines, vec![Some(3), Some(4), Some(5)]);
        assert_eq!(
            diagnostics
                .iter()
                .map(|diagnostic| diagnostic.code.as_str())
                .collect::<Vec<_>>(),
            vec!["E119", "E124", "E125"],
        );
    }

    #[test]
    fn inert_metadata_diagnostics_follow_source_order_with_field_specific_help() {
        let config = parse_config(&pipeline(
            "  include_provenance: false\n  date_locale: \"\"\n  log_rules: {}\n",
        ))
        .expect("typed inert fields parse");
        let diagnostics = validate_inert_metadata(&config);
        assert_eq!(
            diagnostics
                .iter()
                .map(|diagnostic| diagnostic.code.as_str())
                .collect::<Vec<_>>(),
            vec!["E125", "E119", "E124"],
        );
        assert!(
            diagnostics[0]
                .help
                .as_deref()
                .unwrap()
                .contains("write_meta")
        );
        assert!(
            diagnostics[1]
                .help
                .as_deref()
                .unwrap()
                .contains("date_locale")
        );
        assert!(
            diagnostics[2]
                .help
                .as_deref()
                .unwrap()
                .contains("log_rules")
        );
    }
}

#[cfg(test)]
mod error_strategy_tests {
    use super::super::ErrorStrategy;
    use crate::config::parse_config;

    fn strategy_pipeline(strategy: &str) -> String {
        format!(
            r#"
pipeline:
  name: error_strategy
error_handling:
  strategy: {strategy}
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - {{ name: a, type: string }}
  - type: sink
    name: out
    input: src
    config:
      name: out
      type: csv
      path: out.csv
"#
        )
    }

    #[test]
    fn both_strategies_parse() {
        let fail_fast = parse_config(&strategy_pipeline("fail_fast")).expect("fail_fast is valid");
        assert_eq!(fail_fast.error_handling.strategy, ErrorStrategy::FailFast);
        let cont = parse_config(&strategy_pipeline("continue")).expect("continue is valid");
        assert_eq!(cont.error_handling.strategy, ErrorStrategy::Continue);
    }

    #[test]
    fn every_listed_strategy_parses() {
        for spelling in super::super::error_handling::ERROR_STRATEGY_VARIANTS {
            parse_config(&strategy_pipeline(spelling))
                .unwrap_or_else(|e| panic!("advertised strategy {spelling:?} must parse: {e}"));
        }
    }

    #[test]
    fn omitted_strategy_defaults_to_fail_fast() {
        let yaml =
            strategy_pipeline("fail_fast").replace("error_handling:\n  strategy: fail_fast\n", "");
        let cfg = parse_config(&yaml).expect("an omitted error_handling block is valid");
        assert_eq!(cfg.error_handling.strategy, ErrorStrategy::FailFast);
    }

    #[test]
    fn removed_best_effort_rejected_with_a_migration_diagnostic() {
        let err = parse_config(&strategy_pipeline("best_effort"))
            .expect_err("`best_effort` is no longer a strategy");
        let msg = err.to_string();
        for expected in ["best_effort", "is not a strategy", "strategy: continue"] {
            assert!(
                msg.contains(expected),
                "the best_effort rejection must contain {expected:?}: {msg}"
            );
        }
    }

    #[test]
    fn an_unrelated_unknown_strategy_lists_the_two_real_ones() {
        let err =
            parse_config(&strategy_pipeline("lenient")).expect_err("`lenient` is not a strategy");
        let msg = err.to_string();
        assert!(
            msg.contains("lenient") && msg.contains("fail_fast") && msg.contains("continue"),
            "an unknown strategy must name the input and both accepted spellings: {msg}"
        );
    }
}

#[cfg(test)]
mod window_sort_by_null_order_tests {
    use super::super::*;
    use clinker_core_types::Diagnostic;
    use clinker_core_types::span::Span;

    /// A window `sort_by` only orders the rows of one partition, so an
    /// authored `null_order: drop` there is refused before the pipeline
    /// runs, at the Transform, with the upstream `filter` that does remove
    /// null-keyed rows.
    #[test]
    fn window_sort_by_drop_is_rejected_with_the_fix() {
        let yaml = r#"
pipeline:
  name: window_sort_by_drop
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - { name: dept, type: string }
        - { name: amount, type: { nullable: int } }
  - type: transform
    name: running
    input: src
    config:
      analytic_window:
        group_by: [dept]
        sort_by:
          - { field: amount, null_order: drop }
      cxl: |
        emit dept = dept
        emit total = $window.sum(amount)
  - type: sink
    name: out
    input: running
    config:
      name: out
      type: csv
      path: out.csv
"#;
        let config = parse_config(yaml).expect("fixture must parse as YAML");
        let transform_line = config
            .nodes
            .iter()
            .find(|node| node.value.name() == "running")
            .map(|node| node.referenced.line() as u32)
            .expect("the Transform is declared");
        let diags = config
            .compile(&CompileContext::default())
            .expect_err("a window sort_by with null_order: drop must not compile");
        let drops: Vec<&Diagnostic> = diags
            .iter()
            .filter(|d| d.message.contains("null_order: drop"))
            .collect();
        assert_eq!(
            drops.len(),
            1,
            "expected exactly one `null_order: drop` diagnostic, got {diags:?}"
        );
        let diag = drops[0];
        assert_eq!(diag.code, "E200", "wrong code for {:?}", diag.message);
        assert_eq!(
            diag.message,
            "transform \"running\": `null_order: drop` is not allowed on \
             `analytic_window.sort_by` for field \"amount\": `sort_by` only orders the rows of a \
             window partition, placing nulls `first` or `last`, and cannot remove a row. To \
             remove the rows whose \"amount\" is null, delete `null_order: drop` and add a \
             Transform before this node with `config: { cxl: \"filter not amount.is_null()\" }`."
        );
        assert_eq!(diag.primary.span, Span::line_only(transform_line));
    }
}
