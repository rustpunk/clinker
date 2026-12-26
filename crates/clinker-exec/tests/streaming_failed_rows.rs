//! Rows an Aggregate or a Combine rejects while its input is still arriving
//! wait for the walk to write them. Every row can fail, so they wait in a
//! bounded part of memory and on disk, and reach the dead-letter output as
//! they do when the step reads a kept input.

#![cfg(feature = "test-utils")]

#[path = "common/dlq_sink.rs"]
mod dlq_sink;

use std::collections::HashMap;
use std::io::{Cursor, Write};

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{
    ExecutionReport, PipelineExecutor, PipelineRunParams, SourceReaders, single_file_reader,
};
use clinker_plan::config::{CompileContext, parse_config};
use clinker_plan::error::PipelineError;
use dlq_sink::DlqRow;

const ROWS: u64 = 40_000;

const ORDERS: &str = r#"
pipeline: { name: streaming_failed_rows, memory: { limit: 4G } }
error_handling: { strategy: continue, dlq: { path: ./dlq.csv } }
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: ./orders.csv
      schema:
        - { name: id, type: int }
        - { name: dept, type: string }
        - { name: amount, type: string }
        - { name: note, type: string }
"#;

const AGGREGATE: &str = r#"
  - type: aggregate
    name: step
    input: orders
    config:
      group_by: [dept]
      cxl: |
        emit dept = dept
        emit total = sum(amount.to_int())
"#;

const COMBINE: &str = r#"
  - type: source
    name: depts
    config:
      name: depts
      type: csv
      path: ./depts.csv
      schema:
        - { name: dept, type: string }
        - { name: title, type: string }
  - type: combine
    name: step
    input: { orders: orders, depts: depts }
    config:
      where: "orders.dept == depts.dept"
      match: first
      on_miss: null_fields
      drive: orders
      cxl: |
        emit id = orders.id
        emit amount = orders.amount.to_int()
        emit title = depts.title
      propagate_ck: driver
"#;

const SINK: &str = r#"
  - type: sink
    name: out
    input: step
    config: { name: out, type: csv, path: ./out.csv }
"#;

/// A second reader of the Source, which makes it keep its rows.
const SECOND_READER: &str = r#"
  - type: sink
    name: copy
    input: orders
    config: { name: copy, type: csv, path: ./copy.csv }
"#;

struct Run {
    result: Result<ExecutionReport, PipelineError>,
    output: String,
    dead_letters: Vec<DlqRow>,
}

/// Run `yaml` over an input where nine rows in ten fail in the step.
fn run(yaml: &str) -> Run {
    let note = "n".repeat(300);
    let mut orders = String::from("id,dept,amount,note\n");
    for id in 0..ROWS {
        let amount = if id % 10 < 5 && id % 5 == id / 10 % 5 {
            "7"
        } else {
            "none"
        };
        // One row in five has no department to match.
        orders.push_str(&format!("{id},d{},{amount},{note}\n", id % 5));
    }
    let plan = parse_config(yaml)
        .expect("parse")
        .compile(&CompileContext::default())
        .expect("compile");
    let reader = |file: &str, text: String| {
        single_file_reader(file, Box::new(Cursor::new(text.into_bytes())))
    };
    let mut readers: SourceReaders =
        HashMap::from([("orders".to_string(), reader("orders.csv", orders))]);
    if yaml.contains("name: depts") {
        let depts = "dept,title\nd0,Zero\nd1,One\nd2,Two\nd3,Three\n".to_string();
        readers.insert("depts".to_string(), reader("depts.csv", depts));
    }
    let output = SharedBuffer::new();
    let mut writers: HashMap<String, Box<dyn Write + Send>> =
        HashMap::from([("out".to_string(), Box::new(output.clone()) as _)]);
    if yaml.contains("name: copy") {
        writers.insert("copy".to_string(), Box::new(SharedBuffer::new()));
    }
    let sink = dlq_sink::CollectingDlqSink::new();
    let result = PipelineExecutor::run_plan_with_readers_writers(
        &plan,
        readers,
        dlq_sink::registry(writers, &sink),
        &PipelineRunParams {
            execution_id: "failed-rows".to_string(),
            batch_id: "batch".to_string(),
            ..Default::default()
        },
    );
    Run {
        result,
        output: output.as_string(),
        dead_letters: sink.rows(),
    }
}

/// A dead letter without its ids and time, which differ from run to run.
fn comparable(row: &DlqRow) -> Vec<(&String, Option<&str>)> {
    row.columns()
        .iter()
        .filter(|column| {
            !matches!(
                column.as_str(),
                "_cxl_dlq_id" | "_cxl_dlq_trigger_id" | "_cxl_dlq_timestamp"
            )
        })
        .map(|column| (column, row.field(column)))
        .collect()
}

fn check(step: &str, letters: u64) {
    let yaml = format!("{ORDERS}{step}{SINK}");
    let streamed = run(&yaml);
    let kept = run(&format!("{yaml}{SECOND_READER}"));
    let report = streamed.result.expect("the streamed run finishes");
    kept.result.expect("the kept run finishes");

    assert!(
        report.per_stage_spill_bytes_written.get("step").copied() > Some(0),
        "failed rows past the store's bound go to disk"
    );
    // A hash Aggregate emits its groups in no fixed order.
    let lines = |output: &str| {
        let mut lines: Vec<String> = output.lines().map(str::to_string).collect();
        lines.sort();
        lines
    };
    assert_eq!(lines(&streamed.output), lines(&kept.output));
    assert_eq!(streamed.dead_letters.len() as u64, letters);
    assert!(
        streamed
            .dead_letters
            .iter()
            .map(comparable)
            .eq(kept.dead_letters.iter().map(comparable)),
        "the same dead letters in the same order"
    );
}

#[test]
fn an_aggregate_whose_rows_mostly_fail_stays_in_bounded_memory() {
    check(AGGREGATE, ROWS * 9 / 10);
}

#[test]
fn a_combine_whose_rows_mostly_fail_stays_in_bounded_memory() {
    // Each failure on a matched row writes its department's row too.
    let failed = ROWS * 9 / 10;
    check(COMBINE, failed + failed * 4 / 5);
}
