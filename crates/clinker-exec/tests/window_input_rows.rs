//! A windowed Transform reads exactly the rows of its own input.
//!
//! Each test computes a window behind a step that splits or rewrites its
//! rows, writes the same step's rows out without a window, and computes the
//! window again over those rows read from a file. The two must agree for
//! every `$window` function: the file has no other rows a window could reach.

#![cfg(feature = "test-utils")]

use std::collections::{BTreeMap, HashMap};
use std::io::{Cursor, Write};
use std::path::Path;

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{MemoryTestOverrides, PipelineExecutor, PipelineRunParams};
use clinker_plan::config::{CompileContext, parse_config};

/// Every `$window` function, over an ordered window.
const EVERY_FUNCTION: &str = r#"        emit row_number = $window.row_number()
        emit rank = $window.rank()
        emit dense_rank = $window.dense_rank()
        emit count = $window.count()
        emit sum = $window.sum(x)
        emit avg = $window.avg(x)
        emit min = $window.min(x)
        emit max = $window.max(x)
        emit running = $window.cumulative_sum(x)
        emit first_value = $window.first_value(id)
        emit last_value = $window.last_value(id)
        emit first = $window.first().id
        emit last = $window.last().id
        emit before = $window.lag(1).id
        emit behind = $window.lead(1).id
        emit any = $window.any(x > 90)
        emit every = $window.every(x > 5)
        emit exists = $window.exists(x > 90)
        emit not_exists = $window.not_exists(x > 90)
        emit collected = $window.collect(id)
"#;

const SCHEMA: &str = "[{ name: id, type: int }, { name: g, type: string }, { name: x, type: { nullable: int } }, { name: pad, type: string }]";

fn window(name: &str, input: &str) -> String {
    format!(
        "  - type: transform\n    name: {name}\n    input: {input}\n    config:\n      analytic_window: {{ group_by: [g], sort_by: [{{ field: x }}] }}\n      cxl: |\n{EVERY_FUNCTION}"
    )
}

fn sink(name: &str, input: &str, format: &str) -> String {
    format!(
        "  - type: sink\n    name: {name}\n    input: {input}\n    config: {{ name: {name}, type: {format}, path: {name}.{format} }}\n"
    )
}

fn rows(count: usize) -> String {
    let mut csv = String::from("id,g,x,pad\n");
    for id in 0..count {
        let x = if id % 11 == 0 {
            String::new()
        } else {
            ((id * 37) % 101).to_string()
        };
        csv.push_str(&format!(
            "{id},group {},{x},{}\n",
            (id * 7) % 13,
            "p".repeat(id % 40)
        ));
    }
    csv
}

struct Run {
    outputs: BTreeMap<String, String>,
    spilled: u64,
}

/// Run `nodes` behind a CSV Source `rows` in the workspace `root`, holding
/// the run to `capacity` bytes when one is given.
fn run(root: &Path, nodes: &str, csv: &str, sinks: &[&str], capacity: Option<u64>) -> Run {
    run_from(root, "", nodes, csv, sinks, capacity)
}

/// [`run`], with `source_extra` lines in the Source's `config:`.
fn run_from(
    root: &Path,
    source_extra: &str,
    nodes: &str,
    csv: &str,
    sinks: &[&str],
    capacity: Option<u64>,
) -> Run {
    let yaml = format!(
        "pipeline:\n  name: window_input\n  memory: {{ limit: \"512M\", backpressure: spill }}\nnodes:\n  - type: source\n    name: rows\n    config:\n      name: rows\n      type: csv\n      path: rows.csv\n{source_extra}      schema: {SCHEMA}\n{nodes}"
    );
    let context = || CompileContext::with_pipeline_dir(root, "pipelines");
    let config = parse_config(&yaml).expect("parse");
    let plan = config
        .compile(&context())
        .unwrap_or_else(|errors| panic!("{errors:?}\n{yaml}"));
    let readers = HashMap::from([(
        "rows".to_string(),
        clinker_exec::executor::single_file_reader(
            "rows.csv",
            Box::new(Cursor::new(csv.as_bytes().to_vec())),
        ),
    )]);
    let held: Vec<(String, SharedBuffer)> = sinks
        .iter()
        .map(|name| (name.to_string(), SharedBuffer::new()))
        .collect();
    let writers = held
        .iter()
        .map(|(name, buffer)| {
            let writer: Box<dyn Write + Send> = Box::new(buffer.clone());
            (name.clone(), writer)
        })
        .collect::<HashMap<_, _>>();
    // Only what the run charges counts: the test process holds other tests'
    // memory too.
    let mut memory_test = MemoryTestOverrides::default().with_no_process_memory();
    if let Some(bytes) = capacity {
        memory_test = memory_test.with_ledger_capacity(bytes);
    }
    let report = PipelineExecutor::run_plan_with_readers_writers_in_context(
        &plan,
        readers,
        writers,
        &PipelineRunParams {
            memory_test,
            ..Default::default()
        },
        context(),
    )
    .unwrap_or_else(|error| panic!("{error}\n{yaml}"));
    Run {
        outputs: held
            .into_iter()
            .map(|(name, buffer)| (name, buffer.as_string()))
            .collect(),
        spilled: report.cumulative_spill_bytes,
    }
}

/// Check a window over the rows `port` hands on.
///
/// `nodes` makes those rows, and `windowed` computes the window over them as
/// the node or call `w`. The run is repeated, with ample memory and with so
/// little that it spills.
fn assert_window_reads(root: &Path, nodes: &str, port: &str, windowed: &str) {
    let csv = rows(3000);
    let handed_on = run(
        root,
        &format!("{nodes}{}", sink("handed_on", port, "csv")),
        &csv,
        &["handed_on"],
        None,
    );
    let handed_on = &handed_on.outputs["handed_on"];
    let count = handed_on.lines().count() - 1;
    assert!(count > 100, "the port hands on enough rows: {count}");

    let from_file = run(
        root,
        &format!("{}{}", window("w", "rows"), sink("out", "w", "json")),
        handed_on,
        &["out"],
        None,
    );
    let expected = &from_file.outputs["out"];

    let nodes = format!("{nodes}{windowed}{}", sink("out", "w", "json"));
    let check = |behind: &Run, capacity: Option<u64>| {
        assert!(
            &behind.outputs["out"] == expected,
            "window over {port} at {capacity:?}: {}",
            first_difference(&behind.outputs["out"], expected)
        );
    };
    for _ in 0..2 {
        let behind = run(root, &nodes, &csv, &["out"], None);
        assert_eq!(behind.spilled, 0, "ample memory writes nothing to disk");
        check(&behind, None);
    }

    // The largest capacity, in steps of a thirtieth, that makes the run spill.
    let mut capacity = 6 << 20;
    loop {
        let behind = run(root, &nodes, &csv, &["out"], Some(capacity));
        check(&behind, Some(capacity));
        if behind.spilled > 0 {
            break;
        }
        capacity -= capacity / 30;
    }
    check(
        &run(root, &nodes, &csv, &["out"], Some(capacity)),
        Some(capacity),
    );
}

fn first_difference(got: &str, expected: &str) -> String {
    got.lines()
        .zip(expected.lines())
        .find(|(got, expected)| got != expected)
        .map(|(got, expected)| format!("got {got}\nexpected {expected}"))
        .unwrap_or_else(|| {
            format!(
                "{} lines, expected {}",
                got.lines().count(),
                expected.lines().count()
            )
        })
}

fn route(mode: &str) -> String {
    format!(
        "  - type: route\n    name: split\n    input: rows\n    config:\n      mode: {mode}\n      conditions:\n        low: \"(x ?? 0) < 40\"\n        even: \"id % 2 == 0\"\n      default: rest\n"
    )
}

const CULL: &str = r#"  - type: cull
    name: split
    input: rows
    config:
      partition_by: [g]
      removed_to: dropped
      rules:
        - name: some_groups
          drop_group_when: "sum(x) > 10500"
"#;

#[test]
fn a_window_behind_an_exclusive_route_reads_its_branch_only() {
    let root = tempfile::tempdir().expect("workspace");
    for port in ["split.low", "split.even", "split.rest"] {
        assert_window_reads(root.path(), &route("exclusive"), port, &window("w", port));
    }
}

#[test]
fn a_window_behind_an_inclusive_route_reads_its_branch_only() {
    let root = tempfile::tempdir().expect("workspace");
    for port in ["split.low", "split.even", "split.rest"] {
        assert_window_reads(root.path(), &route("inclusive"), port, &window("w", port));
    }
}

/// Windows over several ports of one Route in one run keep apart, and two
/// over the same port agree.
#[test]
fn windows_over_every_branch_of_one_route_keep_apart() {
    let root = tempfile::tempdir().expect("workspace");
    let csv = rows(3000);
    let ports = [("a", "low"), ("b", "even"), ("c", "rest"), ("d", "low")];
    let nodes: String = ports
        .iter()
        .map(|(name, port)| {
            format!(
                "{}{}",
                window(&format!("w_{name}"), &format!("split.{port}")),
                sink(name, &format!("w_{name}"), "json")
            )
        })
        .collect();
    let together = run(
        root.path(),
        &format!("{}{nodes}", route("inclusive")),
        &csv,
        &["a", "b", "c", "d"],
        None,
    );
    for (name, port) in ports {
        let alone = run(
            root.path(),
            &format!(
                "{}{}{}",
                route("inclusive"),
                window("w", &format!("split.{port}")),
                sink("out", "w", "json")
            ),
            &csv,
            &["out"],
            None,
        );
        assert!(
            together.outputs[name] == alone.outputs["out"],
            "window over {port}: {}",
            first_difference(&together.outputs[name], &alone.outputs["out"])
        );
    }
}

#[test]
fn a_window_behind_a_cull_reads_the_kept_or_the_removed_rows() {
    let root = tempfile::tempdir().expect("workspace");
    for port in ["split", "split.dropped"] {
        assert_window_reads(root.path(), CULL, port, &window("w", port));
    }
}

/// The rule rewrites one row in ten and adds a row for it, so the rows and
/// their order differ from what the Reshape was given.
#[test]
fn a_window_behind_a_reshape_reads_the_reshaped_rows() {
    let root = tempfile::tempdir().expect("workspace");
    let reshape = r#"  - type: reshape
    name: split
    input: rows
    config:
      partition_by: [g]
      order_by: [{ field: id, order: desc }]
      rules:
        - name: high
          when: "(x ?? 0) > 90"
          mutate: { set: { x: "0" } }
          synthesize: { copy_from: trigger, overrides: { id: "id + 100000" } }
"#;
    assert_window_reads(root.path(), reshape, "split", &window("w", "split"));
}

#[test]
fn a_window_behind_an_envelope_reads_its_rows() {
    let root = tempfile::tempdir().expect("workspace");
    let envelope =
        "  - type: envelope\n    name: split\n    body: rows\n    config: { strategy: preserve }\n";
    assert_window_reads(root.path(), envelope, "split", &window("w", "split"));
}

#[test]
fn a_window_inside_a_composition_reads_its_port_only() {
    let root = tempfile::tempdir().expect("workspace");
    std::fs::create_dir_all(root.path().join("compositions")).expect("compositions");
    let cases = [
        (route("exclusive"), "split.low"),
        (route("inclusive"), "split.rest"),
        (CULL.to_string(), "split"),
        (CULL.to_string(), "split.dropped"),
    ];
    for (step, port) in cases {
        std::fs::write(
            root.path().join("compositions/part.comp.yaml"),
            format!(
                "_compose:\n  name: part\n  inputs:\n    rows:\n      schema: {SCHEMA}\n  outputs:\n    out: inner\n  config_schema: {{}}\nnodes:\n{step}{}",
                window("inner", port)
            ),
        )
        .expect("composition");
        let call = "  - type: composition\n    name: w\n    input: rows\n    use: ../compositions/part.comp.yaml\n    inputs: { rows: rows }\n";
        assert_window_reads(root.path(), &step, port, call);
    }
}

/// A Source with a `correlation_key` hands its rows on through a sort by that
/// key, so a window behind it must find its rows in the sorted order.
#[test]
fn a_window_behind_a_correlated_source_finds_its_own_rows() {
    let root = tempfile::tempdir().expect("workspace");
    let csv = rows(3000);
    let nodes = format!(
        "  - type: transform\n    name: w\n    input: rows\n    config:\n      analytic_window: {{ group_by: [g], sort_by: [{{ field: id }}] }}\n      cxl: |\n        emit at = $window.row_number()\n        emit before = $window.lag(1).id\n        emit running = $window.cumulative_sum(x)\n  - type: aggregate\n    name: each\n    input: w\n    config: {{ group_by: [id, at, before, running], cxl: \"emit n = count(*)\" }}\n{}",
        sink("out", "each", "csv")
    );
    let sorted = |source_extra: &str| {
        let out = run_from(root.path(), source_extra, &nodes, &csv, &["out"], None);
        let mut lines: Vec<String> = out.outputs["out"].lines().map(String::from).collect();
        lines.sort();
        lines
    };
    let plain = sorted("");
    for _ in 0..2 {
        assert_eq!(sorted("      correlation_key: pad\n"), plain);
    }
}
