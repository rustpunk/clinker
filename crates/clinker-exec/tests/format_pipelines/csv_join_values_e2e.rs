//! End-to-end proof, in the shared format-pipeline harness, that a CSV sink
//! joins a `multiple:` field into one
//! delimited cell, and that a `join_values` `on_conflict: error` collision
//! dead-letters the offending record (naming the field and value) instead of
//! aborting the run — the central acceptance criterion of #917.
//!
//! The join logic and the collision error are unit-tested in `clinker-format`;
//! this guards the executor wiring the unit tests cannot see: the writer factory
//! threading `join_values`, and the Output dispatch arms routing the collision
//! error to the DLQ under `Continue`. Both the buffered arm (source → output)
//! and the streaming fused arm (source → transform → output) are exercised.

use crate::dlq_sink::{self, DlqRow};

use std::collections::HashMap;

use clinker_bench_support::io::SharedBuffer;
use clinker_core_types::dlq::DlqErrorCategory;
use clinker_exec::executor::{ExecutionReport, PipelineRunParams, SourceReaders};
use clinker_plan::error::PipelineError;

fn params() -> PipelineRunParams {
    PipelineRunParams {
        execution_id: "test-exec".to_string(),
        batch_id: "test-batch".to_string(),
        pipeline_vars: indexmap::IndexMap::new(),
        shutdown_token: None,
        ..Default::default()
    }
}

/// A JSON source (native arrays) feeding a CSV sink. Row 1's `tags` array holds
/// a value containing the join delimiter `;`; row 2 is clean.
const JSON_INPUT: &str = r#"[
  {"order_id":"1","tags":["a;b","c"],"optional":"rejected-only","displaced":"rejected-only"},
  {"order_id":"2","tags":["x","y"]}
]"#;

fn json_reader() -> SourceReaders {
    HashMap::from([(
        "orders".to_string(),
        clinker_exec::executor::single_file_reader(
            "in.json",
            Box::new(std::io::Cursor::new(JSON_INPUT.as_bytes().to_vec())),
        ),
    )])
}

fn run_input(
    pipeline: &str,
    source: &str,
    filename: &str,
    input: &[u8],
) -> (
    Result<(ExecutionReport, Vec<DlqRow>), PipelineError>,
    SharedBuffer,
) {
    let config = clinker_plan::config::parse_config(pipeline).expect("pipeline parses");
    let readers = HashMap::from([(
        source.to_string(),
        clinker_exec::executor::single_file_reader(
            filename,
            Box::new(std::io::Cursor::new(input.to_vec())),
        ),
    )]);
    let output = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(output.clone()) as Box<dyn std::io::Write + Send>,
    )]);
    (
        dlq_sink::run_config_with_dlq(&config, readers, writers, &params()),
        output,
    )
}

#[test]
fn csv_declared_multiple_read_write_round_trip() {
    const PIPELINE: &str = r#"
pipeline:
  name: csv_multi_value_round_trip
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: csv
      path: ./in.csv
      split_values:
        - tags
      schema:
        - { name: order_id, type: string }
        - { name: tags, type: string, multiple: true }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: ./out.csv
"#;
    const INPUT: &[u8] = b"order_id,tags\n1,a;b\n2,x;y;z\n";
    let (result, output) = run_input(PIPELINE, "orders", "in.csv", INPUT);
    result.expect("declared multi-value CSV round-trip succeeds");
    assert_eq!(output.contents(), INPUT);
}

#[test]
fn csv_undeclared_array_fails_on_buffered_output() {
    const PIPELINE: &str = r#"
pipeline:
  name: csv_array_backstop_buffered
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: ./in.json
      schema:
        - { name: payload, type: any }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: ./out.csv
"#;
    let (result, output) = run_input(PIPELINE, "orders", "in.json", br#"[{"payload":["a","b"]}]"#);
    let error = result.expect_err("an undeclared array must fail the CSV write");
    let message = error.to_string();
    assert!(
        message.contains("CSV") && message.contains("payload"),
        "{message}"
    );
    assert_eq!(
        output.as_string(),
        "",
        "the automatic header and rejected body are one uncommitted operation"
    );
}

#[test]
fn csv_undeclared_array_fails_on_streaming_output() {
    const PIPELINE: &str = r#"
pipeline:
  name: csv_array_backstop_streaming
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: ./in.json
      schema:
        - { name: order_id, type: string }
  - type: transform
    name: collect
    input: orders
    config:
      cxl: |
        emit payload = [order_id]
  - type: sink
    name: out
    input: collect
    config:
      name: out
      type: csv
      path: ./out.csv
"#;
    let (result, _output) = run_input(PIPELINE, "orders", "in.json", br#"[{"order_id":"1"}]"#);
    let error = result.expect_err("an undeclared array must fail the fused CSV write");
    let message = error.to_string();
    assert!(
        message.contains("CSV") && message.contains("payload"),
        "{message}"
    );
}

/// The buffered Output arm (a bare `source → output` chain is not streaming
/// fused): the clean record is joined and written; the colliding record is
/// dead-lettered with the field and value attached, and the run still succeeds.
#[test]
fn csv_join_values_collision_dead_letters_on_buffered_arm() {
    const PIPELINE: &str = r#"
pipeline:
  name: csv_join_values_buffered
error_handling:
  strategy: continue
  dlq:
    path: rejected.csv
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: ./in.json
      schema:
        - { name: order_id, type: string }
        - { name: tags, type: string, multiple: true }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: ./out.csv
      mapping:
        - order_id
        - tags
        - optional_copy: optional
        - displaced: order_id
"#;
    let config = clinker_plan::config::parse_config(PIPELINE).expect("pipeline parses");
    let buf = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(buf.clone()) as Box<dyn std::io::Write + Send>,
    )]);

    let (report, rows) = dlq_sink::run_config_with_dlq(&config, json_reader(), writers, &params())
        .expect("run succeeds — the collision dead-letters, it does not abort");

    // Only the clean record reached the CSV; the colliding record did not.
    let output = String::from_utf8(buf.contents()).expect("utf-8 output");
    assert_eq!(
        output, "order_id,tags,optional_copy,displaced\n2,x;y,,2\n",
        "got: {output}"
    );

    assert_join_collision_entry(&rows);
    assert_rejected_row_did_not_affect_mapping_advisories(&report.advisories);
    // The colliding record is counted once (as DLQ), not as both written and
    // dead-lettered: one row written/ok (row 2), one row dead-lettered (row 1).
    assert_eq!(report.counters.records_written, 1, "only row 2 was written");
    assert_eq!(report.counters.ok_count, 1, "only row 2 is ok");
    assert_eq!(report.counters.dlq_count, 1, "row 1 collided");
}

/// The streaming fused Output arm (a `source → transform → output` chain fuses
/// the passthrough transform onto the streaming writer): the collision must
/// dead-letter there too, drained to the DLQ at thread-join.
#[test]
fn csv_join_values_collision_dead_letters_on_streaming_arm() {
    const PIPELINE: &str = r#"
pipeline:
  name: csv_join_values_streaming
error_handling:
  strategy: continue
  dlq:
    path: rejected.csv
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: ./in.json
      schema:
        - { name: order_id, type: string }
        - { name: tags, type: string, multiple: true }
  - type: transform
    name: passthrough
    input: orders
    config:
      cxl: |
        emit order_id = order_id
        emit tags = tags
  - type: sink
    name: out
    input: passthrough
    config:
      name: out
      type: csv
      path: ./out.csv
      mapping:
        - order_id
        - tags
        - optional_copy: optional
        - displaced: order_id
"#;
    let config = clinker_plan::config::parse_config(PIPELINE).expect("pipeline parses");
    let buf = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(buf.clone()) as Box<dyn std::io::Write + Send>,
    )]);

    let (report, rows) = dlq_sink::run_config_with_dlq(&config, json_reader(), writers, &params())
        .expect("run succeeds — the streaming collision dead-letters, it does not abort");

    let output = String::from_utf8(buf.contents()).expect("utf-8 output");
    assert_eq!(
        output, "order_id,tags,optional_copy,displaced\n2,x;y,,2\n",
        "got: {output}"
    );

    assert_join_collision_entry(&rows);
    assert_rejected_row_did_not_affect_mapping_advisories(&report.advisories);
    assert_eq!(report.counters.records_written, 1, "only row 2 was written");
    assert_eq!(report.counters.ok_count, 1, "only row 2 is ok");
    assert_eq!(report.counters.dlq_count, 1, "row 1 collided");
}

/// A streaming Sink holds its collisions until the walk joins it. However many
/// there are, the run finishes and every one is dead-lettered in input order;
/// past what the Sink keeps in memory they wait on disk.
#[test]
fn csv_join_values_collisions_past_the_memory_bound_all_dead_letter_in_order() {
    const PIPELINE: &str = r#"
pipeline:
  name: csv_join_values_many
error_handling:
  strategy: continue
  dlq:
    path: rejected.csv
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: ./in.json
      on_unmapped: { mode: drop }
      options: { format: ndjson }
      schema:
        - { name: order_id, type: string }
        - { name: tags, type: string, multiple: true }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: ./out.csv
"#;
    // Over 65,536 collisions, and over the bytes kept in memory.
    const ROWS: usize = 70_000;
    let filler = "x".repeat(300);
    let mut input = String::new();
    for id in 0..ROWS {
        input.push_str(&format!(
            "{{\"order_id\":\"{id}\",\"tags\":[\"a;{id}\",\"{filler}\"]}}\n"
        ));
    }
    let (result, buf) = run_input(PIPELINE, "orders", "in.json", input.as_bytes());
    let (report, rows) = result.expect("collisions dead-letter, they do not abort");

    assert_eq!(buf.contents(), b"", "no row could be written");
    assert_eq!(report.counters.dlq_count, ROWS as u64);
    assert!(
        report.per_stage_spill_bytes_written.contains_key("out"),
        "the collisions passed the memory bound"
    );
    assert_eq!(rows.len(), ROWS);
    let mut ids = std::collections::HashSet::new();
    for (id, row) in rows.iter().enumerate() {
        assert_eq!(
            row.category(),
            Some(DlqErrorCategory::MultiValueJoinCollision.as_str())
        );
        assert_eq!(row.stage(), Some("output:out"));
        assert_eq!(row.field("order_id"), Some(id.to_string().as_str()));
        assert_eq!(row.triggering_field(), Some("tags"));
        assert_eq!(row.triggering_value(), Some(format!("a;{id}").as_str()));
        let row_id = row.field("_cxl_dlq_id").expect("every row has an id");
        assert_eq!(row.field("_cxl_dlq_trigger_id"), Some(row_id));
        assert!(ids.insert(row_id.to_string()), "row {id} repeats an id");
    }
}

/// The colliding row is the only one carrying `optional` and the passthrough
/// `displaced`. Because it was dead-lettered, it neither resolves the empty
/// mapped column nor creates a displaced-column warning for the written file.
fn assert_rejected_row_did_not_affect_mapping_advisories(advisories: &[String]) {
    assert_eq!(advisories.len(), 1, "{advisories:?}");
    assert!(advisories[0].contains("W365"), "{}", advisories[0]);
    assert!(advisories[0].contains("'optional'"), "{}", advisories[0]);
    assert!(
        !advisories.iter().any(|advisory| advisory.contains("W366")),
        "a passthrough present only on the rejected row was not displaced in the file: \
         {advisories:?}"
    );
}

/// Exactly one `MultiValueJoinCollision` row, naming the `tags` field and the
/// offending `a;b` value, stamped with the `output:out` sink stage.
fn assert_join_collision_entry(rows: &[DlqRow]) {
    let collisions: Vec<_> = rows
        .iter()
        .filter(|row| row.category() == Some(DlqErrorCategory::MultiValueJoinCollision.as_str()))
        .collect();
    assert_eq!(
        collisions.len(),
        1,
        "one collision entry expected, got {:?}",
        rows.iter().map(DlqRow::category).collect::<Vec<_>>()
    );
    let entry = collisions[0];
    assert_eq!(
        entry.triggering_field(),
        Some("tags"),
        "the entry names the offending field"
    );
    assert_eq!(
        entry.triggering_value(),
        Some("a;b"),
        "the entry carries the offending value"
    );
    assert_eq!(
        entry.stage(),
        Some("output:out"),
        "the entry is stamped with the sink-write stage"
    );
    assert!(entry.trigger(), "the failing record is its own trigger");
}

#[test]
fn csv_join_collision_resolves_evidence_after_projection_reorders_fields() {
    let pipeline = r#"
pipeline:
  name: csv_reordered_collision
error_handling:
  strategy: continue
  dlq:
    path: rejected.csv
nodes:
  - type: source
    name: orders
    config:
      name: orders
      type: json
      path: in.json
      schema:
        - { name: order_id, type: string }
        - { name: tags, type: string, multiple: true }
  - type: sink
    name: out
    input: orders
    config:
      name: out
      type: csv
      path: out.csv
      mapping: [tags, order_id]
"#;
    let (result, output) = run_input(
        pipeline,
        "orders",
        "in.json",
        br#"[{"order_id":"1","tags":["ok","a;b"]},{"order_id":"2","tags":["x","y"]}]"#,
    );
    let (report, rows) = result.unwrap();
    assert_join_collision_entry(&rows);
    assert_eq!(output.as_string(), "tags,order_id\nx;y,2\n");
    assert_eq!(report.counters.records_written, 1);
    assert_eq!(report.counters.dlq_count, 1);
}
