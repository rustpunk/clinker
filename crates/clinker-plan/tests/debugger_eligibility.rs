#![cfg(feature = "debugger")]

use clinker_plan::config::{CompileContext, parse_config};
use clinker_plan::plan::CompiledPlan;
use clinker_plan::plan::debugger::{
    ReplayEligibility::{self, ExactRecord, PreviewOnly, Unsupported},
    ReplayRequirement as Needs,
};

const SOURCE: &str = r#"
pipeline:
  name: replay
  vars:
    threshold: { type: int, default: 10 }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: orders.csv
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
"#;

fn pipeline(nodes: &str, output: &str) -> String {
    format!(
        r#"{SOURCE}{nodes}
  - type: sink
    name: report
    input: {output}
    config: {{ name: report, type: csv, path: report.csv }}
"#
    )
}

fn compile(nodes: &str, output: &str) -> CompiledPlan {
    parse_config(&pipeline(nodes, output))
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap()
}

fn eligibility(plan: &CompiledPlan, name: &str) -> ReplayEligibility {
    plan.debug_boundaries()
        .into_iter()
        .find(|node| node.address.node_name() == name)
        .unwrap_or_else(|| panic!("missing authored node {name}"))
        .replay
}

fn transform(program: &str) -> CompiledPlan {
    let body = program.replace('\n', "\n        ");
    compile(
        &format!(
            r#"  - type: transform
    name: shape
    input: orders
    config:
      cxl: |
        {body}"#
        ),
        "shape",
    )
}

#[test]
fn independent_transform_is_exact_only_at_the_record_boundary() {
    for program in [
        "emit total = amount + 1",
        "emit marker = 42",
        "emit area = region.trim()",
        "emit size = region.trim().lower().upper().length()",
        "emit literal = \"now\"",
        "filter amount > 0\nemit total = amount",
        "let doubled = amount * 2\nemit total = doubled",
        "emit large = amount > $vars.threshold",
    ] {
        let plan = transform(program);
        assert_eq!(eligibility(&plan, "shape"), ExactRecord, "{program}");
        assert_eq!(
            eligibility(&plan, "orders"),
            PreviewOnly(Needs::VirtualInput)
        );
        assert_eq!(
            eligibility(&plan, "report"),
            Unsupported(Needs::IsolatedOutput)
        );
    }
}

#[test]
fn state_effects_and_unproven_expressions_prevent_record_replay() {
    for (program, reason) in [
        ("emit source = $source.row", Needs::RunContext),
        (
            "emit stamp = if amount > 0 then now else now",
            Needs::RunContext,
        ),
        ("distinct by region\nemit total = amount", Needs::FullInput),
        ("trace \"processing\"\nemit total = amount", Needs::Effect),
        (
            "emit total = amount\nemit processed_at = now",
            Needs::RunContext,
        ),
        (
            "emit local = region.starts_with(\"w\")",
            Needs::UnverifiedFunction,
        ),
    ] {
        assert_eq!(
            eligibility(&transform(program), "shape"),
            Unsupported(reason),
            "{program}"
        );
    }
}

#[test]
fn route_checks_even_later_unconsumed_branches_in_both_modes() {
    for mode in ["inclusive", "exclusive"] {
        for (condition, expected) in [
            ("amount > $vars.threshold", ExactRecord),
            (
                "region.starts_with(\"w\")",
                Unsupported(Needs::UnverifiedFunction),
            ),
        ] {
            let plan = compile(
                &format!(
                    r#"  - type: route
    name: split
    input: orders
    config:
      mode: {mode}
      conditions:
        positive: 'amount > 0'
        other: '{condition}'
      default: fallback"#
                ),
                "split.positive",
            );
            assert_eq!(eligibility(&plan, "split"), expected, "{mode} {condition}");
        }
    }
}

#[test]
fn a_windowed_transform_requires_the_complete_ordered_partition() {
    let plan = compile(
        r#"  - type: transform
    name: ranked
    input: orders
    config:
      analytic_window:
        group_by: [region]
        sort_by: [{ field: amount, order: desc }]
      cxl: emit position = $window.row_number()"#,
        "ranked",
    );
    assert_eq!(
        eligibility(&plan, "ranked"),
        Unsupported(Needs::CompletePartition)
    );
}

#[test]
fn grouped_operators_need_closure_even_with_simple_expressions() {
    let plan = compile(
        r#"  - type: reshape
    name: repair
    input: orders
    config:
      partition_by: [region]
      rules:
        - name: clamp
          when: "amount < 0"
          mutate:
            set: { amount: "0" }
  - type: cull
    name: limit
    input: repair
    config:
      partition_by: [region]
      removed_to: review
      rules:
        - name: too_many
          drop_group_when: "count(*) > 3"
  - type: aggregate
    name: totals
    input: limit
    config:
      group_by: [region]
      cxl: emit total = sum(amount)"#,
        "totals",
    );
    for name in ["repair", "limit"] {
        assert_eq!(
            eligibility(&plan, name),
            Unsupported(Needs::CompletePartition)
        );
    }
    assert_eq!(
        eligibility(&plan, "totals"),
        Unsupported(Needs::CompleteGroup)
    );
}

#[test]
fn multi_input_operators_require_every_arm() {
    let other = r#"  - type: source
    name: returns
    config:
      name: returns
      type: csv
      path: returns.csv
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
"#;
    for node in [
        r#"  - type: merge
    name: combined
    inputs: [orders, returns]
    config: {}"#,
        r#"  - type: combine
    name: combined
    input: { orders: orders, returns: returns }
    config:
      where: "orders.region == returns.region"
      propagate_ck: all
      match: first
      on_miss: null_fields
      cxl: emit total = orders.amount"#,
    ] {
        let plan = compile(&format!("{other}{node}"), "combined");
        assert_eq!(eligibility(&plan, "combined"), Unsupported(Needs::AllArms));
    }
}

#[test]
fn composition_requires_its_scope_even_when_the_body_is_row_local() {
    let workspace = tempfile::tempdir().unwrap();
    let root = workspace.path();
    std::fs::write(
        root.join("shape.comp.yaml"),
        r#"_compose:
  name: shape
  inputs:
    inp:
      schema:
        - { name: region, type: string }
        - { name: amount, type: int }
  outputs: { out: project }
  config_schema: {}
nodes:
  - type: transform
    name: project
    input: inp
    config:
      cxl: emit total = amount"#,
    )
    .unwrap();
    let yaml = pipeline(
        r#"  - type: composition
    name: invoke
    input: orders
    use: ./shape.comp.yaml
    inputs: { inp: orders }"#,
        "invoke",
    );
    let plan = parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root, "."))
        .unwrap();
    assert_eq!(eligibility(&plan, "project"), ExactRecord);
    assert_eq!(
        eligibility(&plan, "invoke"),
        Unsupported(Needs::NestedScope)
    );
}

#[test]
fn non_expression_effects_and_document_boundaries_are_visible() {
    let plan = compile(
        r#"  - type: transform
    name: observed
    input: orders
    config:
      cxl: emit gross = amount
      log:
        - name: audit
          level: info
          when: per_record
          every: 1
          condition: "amount > 0"
          message: "private message"
  - type: envelope
    name: framed
    body: observed
    config:
      strategy: concat
      footer:
        interchange:
          n: count()"#,
        "framed",
    );
    let log = eligibility(&plan, "observed");
    assert_eq!(log, Unsupported(Needs::Effect));
    assert_eq!(eligibility(&plan, "framed"), Unsupported(Needs::Document));
    assert_eq!(
        serde_json::to_value(log).unwrap(),
        serde_json::json!({"kind":"unsupported","requirement":"effect"})
    );
    assert_eq!(
        serde_json::to_value(ExactRecord).unwrap(),
        serde_json::json!({"kind":"exact_record"})
    );
}

#[test]
fn a_supported_method_does_not_mask_a_run_specific_receiver() {
    let plan = transform("emit normalized = ($source.file).trim()");
    assert_eq!(eligibility(&plan, "shape"), Unsupported(Needs::RunContext));
}

#[test]
fn an_http_source_is_not_a_virtual_reader() {
    let yaml = pipeline("", "orders").replace(
        "type: csv\n      path: orders.csv",
        "type: json\n      transport:\n        kind: rest\n        url: https://example.invalid/orders\n        max_pages: 1\n      options: { record_path: records }",
    );
    let plan = parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::default())
        .unwrap();
    assert_eq!(
        eligibility(&plan, "orders"),
        Unsupported(Needs::ExternalRead)
    );
}

#[test]
fn fanout_checks_every_child_expression() {
    for (expr, expected) in [("it", ExactRecord), ("now", Unsupported(Needs::RunContext))] {
        let plan = transform(&format!(
            "emit each it in [amount, amount] {{\n  emit item = {expr}\n}}"
        ));
        assert_eq!(eligibility(&plan, "shape"), expected);
    }
}

#[test]
fn formatted_identifiers_require_local_receivers_and_fixed_bounded_padding() {
    for expr in [
        r#"region.to_string().pad_left(3, "0")"#,
        "amount.to_string()",
        "region.pad_left(4)",
    ] {
        assert_eq!(
            eligibility(&transform(&format!("emit code = {expr}")), "shape"),
            ExactRecord,
            "{expr}"
        );
    }
    for expr in [
        "region.pad_left(amount)",
        "region.pad_left(1073741824)",
        r#"region.pad_left(3, "😀")"#,
        r#"region.pad_left(3, "ab")"#,
        "region.pad_left(3, region)",
    ] {
        assert_eq!(
            eligibility(&transform(&format!("emit code = {expr}")), "shape"),
            Unsupported(Needs::UnverifiedFunction),
            "{expr}"
        );
    }
    assert_eq!(
        eligibility(
            &transform("emit code = ($source.file).pad_left(3)"),
            "shape"
        ),
        Unsupported(Needs::RunContext)
    );
}
