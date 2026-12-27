//! Plan-time `IndexSpec.root` assignment for windowed Transforms.
//!
//! The lowering pass roots each window at the edge its Transform reads: a
//! `PlanIndexRoot::Node { upstream, port, anchor_schema }` anchored at the
//! operator directly upstream and the output port the Transform draws from.
//! Source and non-Source operators share the same node-rooted geometry, with
//! arena materialization happening at each operator's dispatch-arm emit.
//!
//! These tests pin the rooting decision behind a Source, an Aggregate, two
//! branches of a Route, and a Route fed by a correlated Source.

use crate::config::{CompileContext, parse_config};
use crate::plan::execution::PlanNode;
use crate::plan::index::PlanIndexRoot;

#[test]
fn source_then_window_roots_at_source() {
    let yaml = r#"
pipeline:
  name: source_window_root
error_handling:
  strategy: continue
nodes:
- type: source
  name: src
  config:
    name: src
    path: input.csv
    type: csv
    schema:
      - { name: department, type: string }
      - { name: amount, type: int }
- type: transform
  name: windowed
  input: src
  config:
    cxl: |
      emit department = department
      emit amount = amount
      emit running_amount = $window.sum(amount)
    analytic_window:
      group_by: [department]
- type: sink
  name: out
  input: windowed
  config:
    name: out
    path: out.csv
    type: csv
    include_unmapped: true
"#;
    let config = parse_config(yaml).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let dag = plan.dag();

    let window_idx_num = dag
        .graph
        .node_indices()
        .find_map(|i| match &dag.graph[i] {
            PlanNode::Transform {
                name, window_index, ..
            } if name == "windowed" => *window_index,
            _ => None,
        })
        .expect("windowed has window_index");
    let src_idx = dag
        .graph
        .node_indices()
        .find(|i| dag.graph[*i].name() == "src")
        .expect("src present");
    let spec = &dag.indices_to_build[window_idx_num];
    let PlanIndexRoot::Node {
        upstream,
        port: None,
        anchor_schema,
    } = &spec.root
    else {
        panic!("a Source or an Aggregate has one output")
    };
    assert_eq!(
        *upstream, src_idx,
        "Source-anchored window must root at the Source's NodeIndex"
    );
    assert!(
        anchor_schema.contains("department"),
        "anchor schema must carry the source's department column"
    );
    assert!(
        anchor_schema.contains("amount"),
        "anchor schema must carry the source's amount column"
    );
}

#[test]
fn source_then_aggregate_then_window_roots_at_aggregate_node() {
    let yaml = r#"
pipeline:
  name: post_aggregate_root
error_handling:
  strategy: continue
nodes:
- type: source
  name: src
  config:
    name: src
    path: input.csv
    type: csv
    schema:
      - { name: department, type: string }
      - { name: amount, type: int }
- type: aggregate
  name: dept_totals
  input: src
  config:
    group_by: [department]
    cxl: |
      emit department = department
      emit total = sum(amount)
- type: transform
  name: running
  input: dept_totals
  config:
    cxl: |
      emit department = department
      emit total = total
      emit running_total = $window.sum(total)
    analytic_window:
      group_by: [department]
- type: sink
  name: out
  input: running
  config:
    name: out
    path: out.csv
    type: csv
    include_unmapped: true
"#;
    let config = parse_config(yaml).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let dag = plan.dag();

    let agg_idx = dag
        .graph
        .node_indices()
        .find(|i| dag.graph[*i].name() == "dept_totals")
        .expect("aggregate present");
    let window_idx_num = dag
        .graph
        .node_indices()
        .find_map(|i| match &dag.graph[i] {
            PlanNode::Transform {
                name, window_index, ..
            } if name == "running" => *window_index,
            _ => None,
        })
        .expect("running has window_index");
    let spec = &dag.indices_to_build[window_idx_num];
    let PlanIndexRoot::Node {
        upstream,
        port: None,
        anchor_schema,
    } = &spec.root
    else {
        panic!("a Source or an Aggregate has one output")
    };
    assert_eq!(
        *upstream, agg_idx,
        "Aggregate ancestor must be the rooted node, not the upstream Source"
    );
    assert!(
        anchor_schema.contains("department"),
        "anchor schema must carry the aggregate's emitted department column"
    );
    assert!(
        anchor_schema.contains("total"),
        "anchor schema must carry the aggregate's emitted total column \
         (this is the column the previous source-rooted geometry could not see)"
    );
}

/// Two windows behind one Route, on the branches `low` and `high`.
fn windows_behind_a_route(source_extra: &str) -> String {
    format!(
        r#"
pipeline: {{ name: route_root }}
nodes:
- type: source
  name: src
  config:
    name: src
    path: input.csv
    type: csv
    {source_extra}
    schema:
      - {{ name: department, type: string }}
      - {{ name: amount, type: int }}
- type: route
  name: split
  input: src
  config: {{ mode: exclusive, conditions: {{ low: "amount < 10" }}, default: high }}
- type: transform
  name: low_total
  input: split.low
  config:
    analytic_window: {{ group_by: [department] }}
    cxl: "emit total = $window.sum(amount)"
- type: transform
  name: high_total
  input: split.high
  config:
    analytic_window: {{ group_by: [department] }}
    cxl: "emit total = $window.sum(amount)"
- type: sink
  name: low_out
  input: low_total
  config: {{ name: low_out, path: low.csv, type: csv }}
- type: sink
  name: high_out
  input: high_total
  config: {{ name: high_out, path: high.csv, type: csv }}
"#
    )
}

#[test]
fn a_window_behind_a_route_roots_at_the_branch_it_reads() {
    let config = parse_config(&windows_behind_a_route("")).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let dag = plan.dag();
    let node = |name: &str| {
        dag.graph
            .node_indices()
            .find(|idx| dag.graph[*idx].name() == name)
            .expect("node present")
    };
    assert_eq!(dag.indices_to_build.len(), 2, "one index per branch");
    let explain = dag.explain_text(&config);
    for (transform, branch) in [("low_total", "low"), ("high_total", "high")] {
        let PlanNode::Transform {
            window_index: Some(index),
            ..
        } = &dag.graph[node(transform)]
        else {
            panic!("{transform} has a window")
        };
        let PlanIndexRoot::Node { upstream, port, .. } = &dag.indices_to_build[*index].root;
        assert_eq!(*upstream, node("split"));
        assert_eq!(port.as_deref(), Some(branch));
        let root = format!("Root: node({}).{branch}", upstream.index());
        assert!(explain.contains(&root), "no `{root}` in\n{explain}");
    }
}

/// A Route branch of a correlated Source is still that Source's own rows, so
/// the window is refused as it is directly behind the Source.
#[test]
fn a_window_behind_a_route_of_a_correlated_source_is_refused() {
    let errors = parse_config(&windows_behind_a_route("correlation_key: department"))
        .expect("parse")
        .compile(&CompileContext::default())
        .expect_err("a window over a correlated Source's rows");
    assert!(
        errors.iter().any(|error| error.code == "E150"),
        "{errors:?}"
    );
}
