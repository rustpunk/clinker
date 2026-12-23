//! Authoring evidence is separate from both event paths.
use clinker_lineage::{
    Job, RunLifecycleFacts, RunLifecycleStartFacts, RunLifecycleTerminalFacts, Terminal,
    VariableImpact, VariableLineage,
    VariableRole::{self, Control, Value},
    column_lineage_local_diagnostic_paths, run_events, start_event, terminal_event,
    variable_lineage,
};
use clinker_plan::{
    CompileContext,
    config::{parse_config, scoped_var::ScopedVarType},
    plan::CompiledPlan,
};
use std::path::PathBuf;

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures")
}

fn compile(yaml: &str) -> CompiledPlan {
    parse_config(yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root(), "pipelines"))
        .unwrap()
}

const HEADER: &str = r#"
pipeline:
  name: orders
  vars:
    threshold: { type: int, default: 5151234 }
    surcharge: { type: float, default: 5.99 }
    unused: { type: int, default: 7 }
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: data/a.csv
      schema:
        - { name: k, type: int }
        - { name: amount, type: float }
        - { name: priority, type: string }
"#;
const COMBINE: &str = r#"
  - type: source
    name: catalog
    config:
      name: catalog
      type: csv
      path: data/b.csv
      schema:
        - { name: k, type: int }
  - type: combine
    name: priced
    input: { orders: src, products: catalog }
    config:
      where: "orders.k == products.k and orders.k > $vars.threshold"
      match: first
      on_miss: skip
      propagate_ck: driver
      cxl: |
        emit is_high_value = orders.amount >= $vars.threshold
        emit shipping_cost = if orders.priority == "urgent" then orders.amount * 0.1 + $vars.surcharge else orders.amount * 0.1
  - type: sink
    name: out
    input: priced
    config: { name: out, type: csv, path: out/combined.csv }
"#;

fn deps<'a>(
    q: &'a VariableLineage,
    node: &str,
    port: Option<&str>,
    field: Option<&str>,
) -> Vec<(&'a str, VariableRole, bool)> {
    q.impacts
        .get(&VariableImpact {
            node: node.into(),
            port: port.map(str::to_owned),
            field: field.map(str::to_owned),
        })
        .into_iter()
        .flatten()
        .map(|dep| (q.reads[dep.read].key.as_str(), dep.role, dep.in_branch))
        .collect()
}

#[test]
fn combine_reports_three_distinct_uses_and_no_default_values() {
    let plan = compile(&format!("{HEADER}{COMBINE}"));
    let q = variable_lineage(&plan);
    assert_eq!(q, variable_lineage(&plan));
    assert!(q.incomplete.is_empty(), "{q:?}");
    let columns = column_lineage_local_diagnostic_paths(&plan, &root());
    let inputs = &columns.outputs[0].facet.fields["is_high_value"].input_fields;
    assert_eq!(inputs.len(), 1);
    assert_eq!(inputs[0].field, "amount");
    assert_eq!(q.reads[0].role, Control);
    assert_eq!(q.reads[1].role, Value);
    assert!(q.reads[2].in_branch);
    assert_eq!(q.declarations["unused"], ScopedVarType::Int);
    assert_eq!(q.reads.len(), 3);
    assert_eq!(q.reads[0].slot, "config.where");
    assert_eq!(q.reads[0].field, None);
    assert_eq!(q.reads[1].slot, "config.cxl");
    assert_eq!(q.reads[1].field.as_deref(), Some("is_high_value"));
    assert_eq!(
        deps(&q, "priced", None, None),
        [("threshold", Control, false)]
    );
    assert_eq!(
        deps(&q, "priced", None, Some("is_high_value")),
        [("threshold", Value, false)]
    );
    assert_eq!(
        deps(&q, "priced", None, Some("shipping_cost")),
        [("surcharge", Value, true)]
    );
    assert!(!format!("{q:?}").contains("5151234"));
}

const TRANSFORM: &str = r#"
  - type: transform
    name: score
    input: src
    config:
      cxl: |
        # Étiquette $vars.unused
        emit note = "$vars.unused"
        let limit = $vars.threshold
        emit tier = if k > limit then "gold" else "standard"
        emit result = match limit { 3 => limit, _ => $vars.threshold }
        emit amount = amount + $vars.surcharge
  - type: transform
    name: copy
    input: score
    config:
      cxl: |
        emit charge = amount
        emit tier = "fixed"
  - type: sink
    name: out
    input: copy
    config: { name: out, type: csv, path: out/summary.csv }
"#;

#[test]
fn lexical_read_provenance_survives_locals_and_stops_at_replacement() {
    let plan = compile(&format!("{HEADER}{TRANSFORM}"));
    let q = variable_lineage(&plan);
    assert!(q.incomplete.is_empty(), "{q:?}");
    assert_eq!(q.reads.len(), 3);
    assert_eq!(q.reads[0].field, None);
    assert_eq!(
        deps(&q, "score", None, Some("tier")),
        [("threshold", Control, false)]
    );
    assert_eq!(
        deps(&q, "score", None, Some("result")),
        [
            ("threshold", Value, true),
            ("threshold", Control, false),
            ("threshold", Value, true)
        ]
    );
    assert_eq!(
        deps(&q, "copy", None, Some("charge")),
        [("surcharge", Value, false)]
    );
    assert!(deps(&q, "copy", None, Some("tier")).is_empty());
    assert_eq!(
        deps(&q, "out", None, Some("charge")),
        [("surcharge", Value, false)]
    );
    let text = TRANSFORM
        .split("      cxl: |\n")
        .nth(1)
        .unwrap()
        .lines()
        .take(6)
        .map(|s| s.trim_start())
        .collect::<Vec<_>>()
        .join("\n");
    for read in &q.reads {
        assert_eq!(
            &text[read.span.start as usize..read.span.end as usize],
            format!("$vars.{}", read.key)
        );
    }
}

fn wire(plan: &CompiledPlan) -> Vec<u8> {
    let columns = column_lineage_local_diagnostic_paths(plan, &root());
    let job = Job {
        namespace: "clinker".to_string(),
        name: "test".to_string(),
        facets: None,
    };
    let facts = RunLifecycleFacts {
        start: RunLifecycleStartFacts {
            batch_id: "batch-1".into(),
            execution_id: "0190b7e0-0000-7000-8000-000000000000".into(),
            plan_fingerprint_algorithm: "blake3".into(),
            plan_fingerprint_version: 1,
            plan_fingerprint_digest: "ab".repeat(32),
            event_time: "2020-02-22T22:42:42Z".into(),
        },
        terminal: RunLifecycleTerminalFacts {
            event_time: "2020-02-22T22:43:00Z".into(),
            outcome: Terminal::Complete,
            stats: None,
        },
    };
    serde_json::to_vec(&(
        run_events(&columns, job.clone(), &facts),
        start_event(&columns, job.clone(), &facts.start),
        terminal_event(&columns, job, &facts),
    ))
    .unwrap()
}

#[test]
fn query_does_not_change_static_or_live_events() {
    for body in [COMBINE, TRANSFORM] {
        let plan = compile(&format!("{HEADER}{body}"));
        let before = wire(&plan);
        assert_eq!(variable_lineage(&plan).reads.len(), 3);
        let after = wire(&plan);
        assert_eq!(before, after);
        let text = String::from_utf8(after).unwrap();
        assert!(text.contains("amount"));
        for secret in ["threshold", "surcharge", "5151234", "$vars"] {
            assert!(!text.contains(secret));
        }
    }
}

#[test]
fn calls_are_isolated_and_parameters_are_not_pipeline_reads() {
    let mut yaml = HEADER.to_string();
    for (name, offset) in [("one", 2), ("two", 3)] {
        yaml.push_str(&format!(
            r#"
  - type: transform
    name: prep_{name}
    input: src
    config:
      cxl: emit k = k + $vars.threshold
  - type: composition
    name: {name}
    input: prep_{name}
    use: ../compositions/variable.comp.yaml
    inputs: {{ inp: prep_{name} }}
    config: {{ offset: {offset} }}
  - type: sink
    name: out_{name}
    input: {name}
    config: {{ name: out_{name}, type: csv, path: out/{name}.csv }}
"#
        ));
    }
    yaml.push_str(
        r#"
  - type: transform
    name: inline
    input: src
    config:
      cxl: emit score = k + $vars.threshold + 2
  - type: sink
    name: out_inline
    input: inline
    config: { name: out_inline, type: csv, path: out/inline.csv }
"#,
    );
    let q = variable_lineage(&compile(&yaml));
    assert!(q.incomplete.is_empty(), "{q:?}");
    assert_eq!(q.reads.len(), 3);
    for name in ["one", "two", "inline"] {
        let port = (name != "inline").then_some("result");
        assert_eq!(
            deps(&q, name, port, Some("score")),
            [("threshold", Value, false)]
        );
        if port.is_some() {
            assert_eq!(
                deps(&q, &format!("{name}.calc"), None, Some("score")),
                [("threshold", Value, false)]
            );
        }
        let target = VariableImpact {
            node: format!("out_{name}"),
            port: None,
            field: Some("score".into()),
        };
        let read = &q.reads[q.impacts[&target].first().unwrap().read];
        assert_eq!(
            read.node,
            if port.is_some() {
                format!("prep_{name}")
            } else {
                name.into()
            }
        );
    }
}

#[test]
fn effective_channel_replaces_consumers() {
    use clinker_plan::{
        overlay_ops::{LayeredOp, OverlayLayer, OverlayOp, SetOp, apply_overlay_ops},
        plan::ChannelIdentity,
        yaml::Spanned,
    };
    let yaml = format!("{HEADER}{TRANSFORM}");
    let base = variable_lineage(&compile(&yaml));
    let mut config = parse_config(&yaml).unwrap();
    let loc = config.nodes[1].referenced;
    let op = OverlayOp::Set(SetOp {
        target: "score".into(),
        field: "config.cxl".into(),
        value: "emit tier = k > $vars.unused".into(),
    });
    config.nodes = apply_overlay_ops(
        config.nodes,
        vec![LayeredOp::new(
            OverlayLayer::ChannelPerTarget,
            Spanned::new(op, loc, loc),
        )],
    )
    .unwrap();
    let mut plan = config
        .compile(&CompileContext::with_pipeline_dir(root(), "pipelines"))
        .unwrap();
    plan.set_channel_identity(ChannelIdentity::from_layers(Some("demo".into()), vec![]));
    let q = variable_lineage(&plan);
    assert_ne!(q.channel_hash, base.channel_hash);
    assert!(q.incomplete.is_empty());
    assert_eq!(q.reads.len(), 1);
    assert_eq!(q.reads[0].key, "unused");
    assert!(deps(&q, "copy", None, Some("charge")).is_empty());
}

#[test]
fn unknown_key_is_a_compile_diagnostic() {
    let yaml = format!("{HEADER}{TRANSFORM}").replace("$vars.threshold", "$vars.missing");
    let err = parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root(), "pipelines"))
        .unwrap_err();
    assert!(format!("{err:?}").contains("missing"));
}

#[test]
fn duplicate_emits_keep_all_reads_but_only_last_result_and_exclude_scoped_state() {
    let yaml = format!(
        r#"{HEADER}
  - type: transform
    name: score
    input: src
    config:
      declares: [{{ name: threshold, scope: record, type: int, default: 1 }}]
      cxl: |
        emit $record.threshold = k
        emit cost = $vars.threshold
        emit cost = $vars.unused
  - type: transform
    name: copy
    input: score
    config:
      cxl: |
        let threshold = $record.threshold
        emit local = threshold
        emit global = $vars.threshold
  - type: sink
    name: out
    input: copy
    config: {{ name: out, type: csv, path: out/dup.csv }}
"#
    );
    let q = variable_lineage(&compile(&yaml));
    assert!(q.incomplete.is_empty());
    assert_eq!(q.reads.len(), 3);
    assert_eq!(
        deps(&q, "out", None, Some("cost")),
        [("unused", Value, false)]
    );
    assert_eq!(
        deps(&q, "out", None, Some("global")),
        [("threshold", Value, false)]
    );
    assert!(deps(&q, "out", None, Some("local")).is_empty());
}

#[test]
fn aggregate_separates_membership_from_measure_inputs() {
    let header = HEADER.replace(
        "    unused:",
        "    flag: { type: string, default: urgent }\n    unused:",
    );
    let fixture = include_str!("fixtures/compositions/variable_aggregate.comp.yaml");
    let flat = fixture
        .split_once("nodes:\n")
        .unwrap()
        .1
        .replace("input: inp", "input: prep");
    let nested = r#"
  - type: composition
    name: grouped
    input: prep
    use: ../compositions/variable_aggregate.comp.yaml
    inputs: {inp: prep}
"#;
    for (body, step, output) in [
        (nested, "grouped.totals", "grouped"),
        (flat.as_str(), "totals", "totals"),
    ] {
        let plan = compile(&format!(
            r#"{header}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit k = k + $vars.threshold
        emit amount = amount + $vars.surcharge
        emit priority = $vars.flag
        emit label = $vars.unused.to_string()
{body}
  - type: sink
    name: out
    input: {output}
    config: {{ name: out, type: csv, path: out/out.csv }}
"#
        ));
        let before = wire(&plan);
        let q = variable_lineage(&plan);
        assert_eq!(before, wire(&plan));
        assert_eq!(
            deps(&q, step, None, None),
            [("threshold", Control, false), ("flag", Control, false)]
        );
        for stage in [step, "out"] {
            assert_eq!(
                deps(&q, stage, None, Some("bucket")),
                [("threshold", Value, false)]
            );
            assert_eq!(
                deps(&q, stage, None, Some("total")),
                [("surcharge", Value, false)]
            );
            assert_eq!(
                deps(&q, stage, None, Some("urgent")),
                [("surcharge", Value, true), ("flag", Control, false)]
            );
            assert!(deps(&q, stage, None, Some("rows")).is_empty());
        }
        assert!(q.incomplete.is_empty(), "{q:?}");
    }
}

#[test]
fn aggregate_ignores_overwritten_group_dependencies() {
    let yaml = format!("{HEADER}{TRANSFORM}")
        .replace(
            "  - type: sink",
            r#"  - type: aggregate
    name: agg
    input: copy
    config:
      group_by: [tier]
      cxl: |
        emit tier = tier
        emit total = sum(charge)
  - type: sink"#,
        )
        .replace("name: out\n    input: copy", "name: out\n    input: agg");
    let q = variable_lineage(&compile(&yaml));
    assert!(q.incomplete.is_empty());
    assert!(deps(&q, "agg", None, None).is_empty());
    assert_eq!(
        deps(&q, "out", None, Some("total")),
        [("surcharge", Value, false)]
    );
}

#[test]
fn illegal_lexical_shadowing_is_diagnosed_before_analysis() {
    let yaml = format!("{HEADER}{TRANSFORM}").replace(
        "emit result = match limit { 3 => limit, _ => $vars.threshold }",
        "emit result = [limit for limit in [k]]",
    );
    let err = parse_config(&yaml)
        .unwrap()
        .compile(&CompileContext::with_pipeline_dir(root(), "pipelines"))
        .unwrap_err();
    assert!(format!("{err:?}").contains("shadows"), "{err:?}");
}

#[test]
fn direct_selector_controls_an_output_and_is_not_a_string_value() {
    let yaml = format!("{HEADER}{TRANSFORM}")
        .replace("if k > limit", "if priority.to_int() > $vars.threshold");
    let q = variable_lineage(&compile(&yaml));
    let read = q
        .reads
        .iter()
        .find(|r| r.field.as_deref() == Some("tier"))
        .unwrap();
    assert_eq!(read.role, Control);
    assert_eq!(
        deps(&q, "score", None, Some("tier")),
        [("threshold", Control, false)]
    );
}

#[test]
fn combine_resolves_provenance_only_for_the_referenced_side() {
    let yaml = format!("{HEADER}{COMBINE}")
        .replace(
            "  - type: combine",
            r#"  - type: transform
    name: adjust
    input: src
    config:
      cxl: |
        emit amount = amount + $vars.surcharge
        emit k = k + $vars.unused
  - type: combine"#,
        )
        .replace("orders: src", "orders: adjust")
        .replace(
            "emit is_high_value",
            "emit pk = products.k\n        emit is_high_value",
        );
    let q = variable_lineage(&compile(&yaml));
    assert!(q.incomplete.is_empty(), "{q:?}");
    assert_eq!(
        deps(&q, "priced", None, Some("is_high_value")),
        [("surcharge", Value, false), ("threshold", Value, false)]
    );
    assert!(deps(&q, "priced", None, Some("pk")).is_empty());
    assert_eq!(
        deps(&q, "priced", None, None),
        [("unused", Control, false), ("threshold", Control, false)]
    );
}

#[test]
fn sink_projection_respects_exclusions_renames_and_unmapped_columns() {
    for (projection, shipping, high) in [
        ("exclude: [shipping_cost]", None, true),
        (
            "mapping: [{ freight: shipping_cost }], include_unmapped: false",
            Some("freight"),
            false,
        ),
        (
            "mapping: [{ freight: shipping_cost }], include_unmapped: true",
            Some("freight"),
            true,
        ),
        (
            "mapping: [{ is_high_value: shipping_cost }], exclude: [is_high_value], include_unmapped: true",
            Some("is_high_value"),
            false,
        ),
    ] {
        let yaml = format!("{HEADER}{COMBINE}").replace(
            "path: out/combined.csv",
            &format!("path: out/combined.csv, {projection}"),
        );
        let plan = compile(&yaml);
        let q = variable_lineage(&plan);
        assert!(q.incomplete.is_empty());
        let columns = column_lineage_local_diagnostic_paths(&plan, &root());
        let fields = &columns.outputs[0].facet.fields;
        assert_eq!(
            deps(&q, "priced", None, Some("shipping_cost")),
            [("surcharge", Value, true)]
        );
        assert!(
            deps(&q, "out", None, Some("shipping_cost")).is_empty(),
            "{projection}"
        );
        assert!(!fields.contains_key("shipping_cost"));
        if let Some(name) = shipping {
            assert!(fields.contains_key(name));
            assert_eq!(
                deps(&q, "out", None, Some(name)),
                [("surcharge", Value, true)]
            );
        }
        if high {
            assert_eq!(
                deps(&q, "out", None, Some("is_high_value")),
                [("threshold", Value, false)]
            );
        } else if shipping != Some("is_high_value") {
            assert!(deps(&q, "out", None, Some("is_high_value")).is_empty());
        }
    }
}

#[test]
fn selection_closures_control_membership_and_projections_supply_results() {
    for (method, role) in [
        ("filter(it => it > $vars.threshold).length()", Control),
        ("find(it => it > $vars.threshold)", Control),
        ("map(it => it + $vars.threshold).find(it => true)", Value),
        (
            "flat_map(it => [it, $vars.threshold]).find(it => true)",
            Value,
        ),
        ("any(it => it > $vars.threshold)", Value),
    ] {
        let yaml = format!("{HEADER}{TRANSFORM}").replace(
            "if k > limit then \"gold\" else \"standard\"",
            &format!("[1, 2].{method}"),
        );
        let q = variable_lineage(&compile(&yaml));
        let read = q
            .reads
            .iter()
            .find(|r| r.field.as_deref() == Some("tier"))
            .unwrap();
        assert_eq!(read.role, role, "{method}");
        assert_eq!(
            deps(&q, "score", None, Some("tier")),
            [("threshold", role, false)]
        );
    }
}

#[test]
fn composition_outputs_with_the_same_name_keep_port_specific_provenance() {
    let yaml = format!(
        r#"{HEADER}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit k = k + $vars.threshold
        emit amount = amount + $vars.surcharge
  - type: composition
    name: split
    input: prep
    use: ../compositions/variable_ports.comp.yaml
    inputs: {{ inp: prep }}
  - type: sink
    name: one
    input: split.first
    config: {{ name: one, type: csv, path: out/first.csv }}
  - type: sink
    name: two
    input: split.second
    config: {{ name: two, type: csv, path: out/second.csv }}
"#
    );
    let plan = compile(&yaml);
    let before = wire(&plan);
    let q = variable_lineage(&plan);
    assert_eq!(before, wire(&plan));
    // Composition edges lack producer port tags and execution harvests only
    // the first output. Preserve port-level evidence without guessing which
    // declaration reaches an untagged sink.
    assert_eq!(q.incomplete, ["one".into(), "two".into()].into());
    for (port, sink, key) in [
        ("first", "one", "threshold"),
        ("second", "two", "surcharge"),
    ] {
        assert_eq!(
            deps(&q, "split", Some(port), Some("score")),
            [(key, Value, false)]
        );
        assert!(deps(&q, sink, None, Some("score")).is_empty());
    }
}

#[test]
fn reshape_assignments_use_original_inputs_and_reach_framed_body_rows() {
    let plan = compile(&format!(
        r#"{HEADER}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit k = k
        emit amount = amount + $vars.surcharge
        emit priority = priority
  - type: reshape
    name: adjusted
    input: prep
    config:
      partition_by: [k]
      rules:
        - name: change
          when: "k > $vars.threshold"
          mutate:
            set:
              amount: "$vars.surcharge"
          synthesize:
            copy_from: trigger
            overrides:
              priority: "if amount > 0.0 then 'large' else 'small'"
        - name: extra
          when: "k > 0"
          synthesize:
            copy_from: none
            overrides:
              k: "$vars.unused"
              amount: "0.0"
              priority: "'extra'"
  - type: envelope
    name: framed
    body: adjusted
    config: {{ strategy: preserve }}
  - type: sink
    name: out
    input: framed
    config: {{ name: out, type: csv, path: out/body.csv }}
"#
    ));
    let q = variable_lineage(&plan);
    assert!(q.incomplete.is_empty(), "{q:?}");
    assert_eq!(q.reads.len(), 4);
    assert_eq!(q.reads[2].slot, "config.rules[0].mutate.set.amount");
    assert_eq!(q.reads[3].slot, "config.rules[1].synthesize.overrides.k");
    assert_eq!(
        deps(&q, "adjusted", None, None),
        [("threshold", Control, false)]
    );
    for node in ["adjusted", "framed", "out"] {
        assert_eq!(
            deps(&q, node, None, Some("amount")),
            [("surcharge", Value, false), ("surcharge", Value, true)]
        );
        assert_eq!(
            deps(&q, node, None, Some("priority")),
            [("surcharge", Control, true)]
        );
        assert_eq!(deps(&q, node, None, Some("k")), [("unused", Value, true)]);
    }
}

#[test]
fn envelope_header_cannot_supply_a_same_named_body_column() {
    let plan = compile(&format!(
        r#"{HEADER}
  - type: source
    name: header_src
    config:
      name: header_src
      type: csv
      path: data/header.csv
      schema:
        - {{ name: k, type: int }}
  - type: transform
    name: body_rows
    input: src
    config:
      cxl: "emit k = k + $vars.threshold"
  - type: transform
    name: headings
    input: header_src
    config:
      cxl: "emit k = k + $vars.unused"
  - type: envelope
    name: framed
    body: body_rows
    header: headings
    config: {{ strategy: preserve }}
  - type: sink
    name: out
    input: framed
    config: {{ name: out, type: csv, path: out/body.csv }}
"#
    ));
    let lineage = column_lineage_local_diagnostic_paths(&plan, &root());
    let fields = &lineage.outputs[0].facet.fields["k"].input_fields;
    assert_eq!(fields.len(), 1, "{fields:?}");
    assert!(fields[0].name.ends_with("/data/a.csv"));
    let q = variable_lineage(&plan);
    for node in ["framed", "out"] {
        assert_eq!(
            deps(&q, node, None, Some("k")),
            [("threshold", Value, false)]
        );
    }
    assert!(q.incomplete.contains("framed"));
}

#[test]
fn reused_body_rules_preserve_each_call_and_control_role() {
    let mut yaml = HEADER.replace("  vars:", "  vars:\n    flag: { type: int, default: 1 }");
    for (alias, key) in [("left", "threshold"), ("right", "unused")] {
        yaml.push_str(&format!(
            r#"
  - type: transform
    name: prep_{alias}
    input: src
    config:
      cxl: |
        emit k = k + $vars.{key}
        emit amount = amount + $vars.surcharge
        emit priority = if $vars.flag > 0 then 'urgent' else priority
  - type: composition
    name: {alias}
    input: prep_{alias}
    use: ../compositions/variable_reshape.comp.yaml
    inputs: {{ inp: prep_{alias} }}
  - type: sink
    name: out_{alias}
    input: {alias}
    config: {{ name: out_{alias}, type: csv, path: out/{alias}.csv }}
"#
        ));
    }
    let q = variable_lineage(&compile(&yaml));
    assert!(q.incomplete.is_empty(), "{q:?}");
    assert_eq!(q.reads.len(), 6);
    for (alias, key) in [("left", "threshold"), ("right", "unused")] {
        assert_eq!(
            deps(&q, &format!("{alias}.adjust"), None, None),
            [
                (key, Control, false),
                ("surcharge", Control, false),
                ("flag", Control, false)
            ]
        );
        for node in [
            format!("{alias}.adjust"),
            format!("{alias}.framed"),
            format!("out_{alias}"),
        ] {
            assert_eq!(
                deps(&q, &node, None, Some("priority")),
                [(key, Control, true), ("flag", Control, false)]
            );
            assert_eq!(
                deps(&q, &node, None, Some("amount")),
                [("surcharge", Value, false), ("surcharge", Value, true)]
            );
        }
    }
}

#[test]
fn plain_caller_uses_first_declared_composition_output_for_variable_provenance() {
    let yaml = format!(
        r#"{HEADER}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit k = k + $vars.threshold
        emit amount = amount + $vars.surcharge
  - type: composition
    name: split
    input: prep
    use: ../compositions/variable_ports.comp.yaml
    inputs: {{ inp: prep }}
  - type: sink
    name: out
    input: split
    config: {{ name: out, type: csv, path: out/out.csv }}
"#
    );
    for (fixture, port, key) in [
        ("variable_ports.comp.yaml", "first", "threshold"),
        ("variable_ports_nested.comp.yaml", "result", "threshold"),
        ("variable_ports_chain.comp.yaml", "result", "threshold"),
        ("variable_ports_reversed.comp.yaml", "second", "surcharge"),
    ] {
        let plan = compile(&yaml.replace("variable_ports.comp.yaml", fixture));
        let before = wire(&plan);
        let q = variable_lineage(&plan);
        assert_eq!(before, wire(&plan));
        assert_eq!(
            deps(&q, "split", Some(port), Some("score")),
            [(key, Value, false)]
        );
        assert_eq!(deps(&q, "out", None, Some("score")), [(key, Value, false)]);
        assert!(!q.incomplete.contains("out"));
        if fixture == "variable_ports_chain.comp.yaml" {
            assert!(q.incomplete.is_empty(), "{q:?}");
            for (stage, port) in [
                ("split.next_score", Some("result")),
                ("split.next_score.relay", None),
                ("split.final_score", None),
            ] {
                assert_eq!(deps(&q, stage, port, Some("score")), [(key, Value, false)]);
            }
            // The other port uses surcharge. Only the first feeds the relay.
            assert_eq!(
                deps(&q, "split.inner", Some("second"), Some("score")),
                [("surcharge", Value, false)]
            );
            let columns = column_lineage_local_diagnostic_paths(&plan, &root());
            let inputs = &columns.outputs[0].facet.fields["score"].input_fields;
            assert_eq!(inputs.len(), 1);
            assert_eq!(inputs[0].field, "k");
        }
    }
}

#[test]
fn cull_output_keeps_local_variable_evidence_without_claiming_removed_rows_reach_the_caller() {
    for (case, kept) in [
        ("collision", false),
        ("removed", false),
        ("main", true),
        ("bare", true),
    ] {
        let plan = compile(&format!(
            r#"{HEADER}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit amount = amount + $vars.surcharge
  - type: composition
    name: split
    input: prep
    use: ../compositions/variable_cull_{case}.comp.yaml
    inputs: {{ inp: prep }}
  - type: sink
    name: out
    input: split
    config: {{ name: out, type: csv, path: out/out.csv }}
"#
        ));
        let before = wire(&plan);
        let q = variable_lineage(&plan);
        assert_eq!(before, wire(&plan));
        assert_eq!(
            deps(&q, "split", Some("result"), Some("amount")),
            [("surcharge", Value, false)]
        );
        let received = deps(&q, "out", None, Some("amount"));
        if kept {
            assert_eq!(received, [("surcharge", Value, false)]);
            assert!(!q.incomplete.contains("out"));
        } else {
            assert!(received.is_empty(), "{received:?}");
            assert!(q.incomplete.contains("out"));
        }
    }
}

#[test]
fn route_output_preserves_local_evidence_but_requires_a_collectable_terminal() {
    for (case, delivered) in [
        ("selected", false),
        ("default", false),
        ("both", false),
        ("via", true),
        ("unused", true),
    ] {
        let plan = compile(&format!(
            r#"{HEADER}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit k = k + $vars.threshold
        emit amount = amount + $vars.surcharge
  - type: composition
    name: split
    input: prep
    use: ../compositions/variable_route_{case}.comp.yaml
    inputs: {{ inp: prep }}
  - type: sink
    name: out
    input: split
    config: {{ name: out, type: csv, path: out/out.csv }}
"#
        ));
        let before = wire(&plan);
        let q = variable_lineage(&plan);
        assert_eq!(before, wire(&plan));
        let mut controls = vec![("threshold", Control, false)];
        if case == "via" {
            controls.push(("surcharge", Control, false));
        }
        assert_eq!(deps(&q, "split.screen", None, None), controls, "{case}");
        assert!(!q.incomplete.contains("split.screen"), "{case}");
        assert_eq!(
            deps(&q, "split.screen", None, Some("k")),
            [("threshold", Value, false)]
        );
        let local = deps(&q, "split", Some("result"), Some("amount"));
        assert_eq!(local, [("surcharge", Value, false)], "{case}");
        let received = deps(&q, "out", None, Some("amount"));
        if delivered {
            assert_eq!(received, local, "{case}");
        } else {
            assert!(received.is_empty(), "{case}: {received:?}");
        }
        assert_eq!(q.incomplete.contains("out"), !delivered, "{case}");
    }
}

#[test]
fn cull_controls_come_from_group_order_and_extracted_arguments() {
    let header = HEADER.replace(
        "    unused:",
        "    priority_flag: { type: string, default: urgent }\n    tag: { type: string, default: plain }\n    rank_offset:",
    );
    let prep = format!(
        r#"{header}
  - type: transform
    name: prep
    input: src
    config:
      cxl: |
        emit k = k + $vars.threshold
        emit amount = amount + $vars.surcharge
        emit rank_key = k + $vars.rank_offset
        emit priority = $vars.priority_flag
        emit label = $vars.tag
"#
    );
    let nested = r#"
  - type: composition
    name: reviewed
    input: prep
    use: ../compositions/variable_cull_controls.comp.yaml
    inputs: {inp: prep}
"#;
    let fixture = include_str!("fixtures/compositions/variable_cull_controls.comp.yaml");
    let flat = fixture
        .split_once("nodes:\n")
        .unwrap()
        .1
        .replace("input: inp", "input: prep");
    for (body, step, output) in [
        (nested, "reviewed.screen", "reviewed"),
        (flat.as_str(), "screen", "keep"),
    ] {
        let plan = compile(&format!(
            r#"{prep}{body}
  - type: sink
    name: out
    input: {output}
    config: {{ name: out, type: csv, path: out/out.csv }}
"#
        ));
        let before = wire(&plan);
        let q = variable_lineage(&plan);
        assert_eq!(before, wire(&plan));
        assert_eq!(
            deps(&q, step, None, None),
            [
                ("threshold", Control, false),
                ("surcharge", Control, false),
                ("rank_offset", Control, false),
                ("priority_flag", Control, false),
            ],
            "{step}"
        );
        assert!(!q.incomplete.contains(step));
        assert_eq!(q.reads.len(), 5);
        assert_eq!(
            deps(&q, "out", None, Some("label")),
            [("tag", Value, false)]
        );
        assert_eq!(
            deps(&q, step, None, Some("rank_key")),
            [("rank_offset", Value, false)]
        );
        assert_eq!(
            deps(&q, "out", None, Some("amount")),
            [("surcharge", Value, false)]
        );
    }
}

#[test]
fn distinct_keys_control_participation_without_changing_emitted_values() {
    for (key, expected) in [
        ("distinct by bucket", vec!["threshold"]),
        ("distinct by charge", vec!["surcharge"]),
        ("distinct by amount", vec![]),
        ("distinct", vec!["surcharge"]),
    ] {
        let plan = compile(&format!(
            r#"{HEADER}
  - type: transform
    name: priced
    input: src
    config:
      cxl: |
        emit charge = amount + $vars.surcharge
        emit amount = amount
        emit k = k
  - type: transform
    name: unique_rows
    input: priced
    config:
      cxl: |
        let bucket = k > $vars.threshold
        {key}
        emit amount = amount
  - type: sink
    name: out
    input: unique_rows
    config: {{ name: out, type: csv, path: out/distinct.csv }}
"#
        ));
        let q = variable_lineage(&plan);
        assert!(q.incomplete.is_empty(), "{key}: {q:?}");
        assert_eq!(
            deps(&q, "unique_rows", None, None),
            expected
                .into_iter()
                .map(|name| (name, Control, false))
                .collect::<Vec<_>>(),
            "{key}"
        );
        assert!(deps(&q, "out", None, Some("amount")).is_empty());
    }
}

#[test]
fn window_partition_controls_the_step_but_row_attribution_is_incomplete() {
    let plan = compile(&format!(
        r#"{HEADER}
  - type: transform
    name: priced
    input: src
    config:
      cxl: |
        emit bucket = k + $vars.threshold
        emit amount = amount
  - type: transform
    name: totals
    input: priced
    config:
      analytic_window:
        group_by: [bucket]
      cxl: |
        emit total = $window.sum(amount)
  - type: sink
    name: out
    input: totals
    config: {{ name: out, type: csv, path: out/window.csv }}
"#
    ));
    let q = variable_lineage(&plan);
    assert!(q.incomplete.contains("totals"));
    assert_eq!(
        deps(&q, "totals", None, None),
        [("threshold", Control, false)]
    );
    assert!(deps(&q, "totals", None, Some("total")).is_empty());
}
