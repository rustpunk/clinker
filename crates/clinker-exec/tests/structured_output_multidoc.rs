//! Structured output writers must not silently merge multiple documents into
//! one envelope.

use std::collections::HashMap;
use std::io::Cursor;
use std::path::PathBuf;

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{PipelineExecutor, PipelineRunParams, SourceReaders};
use clinker_exec::source::multi_file::FileSlot;
use clinker_plan::config::{CompileContext, parse_config};

fn run_params() -> PipelineRunParams {
    PipelineRunParams {
        execution_id: "e".to_string(),
        batch_id: "b".to_string(),
        pipeline_vars: indexmap::IndexMap::new(),
        shutdown_token: None,
        ..Default::default()
    }
}

fn slot(name: &str, csv: &str) -> FileSlot {
    FileSlot::new(
        PathBuf::from(format!("{name}.csv")),
        Box::new(Cursor::new(csv.as_bytes().to_vec())),
    )
}

fn run_yaml(yaml: &str, readers: SourceReaders) -> Result<String, String> {
    let config = parse_config(yaml).map_err(|e| format!("parse: {e:?}"))?;
    let plan = config
        .compile(&CompileContext::default())
        .map_err(|e| format!("compile: {e:?}"))?;

    let buf = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(buf) as Box<dyn std::io::Write + Send>,
    )]);

    PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &run_params())
        .map(|_| "ok".to_string())
        .map_err(|e| format!("{e}"))
}

/// The body's columns: a segment tag and its first element where the writer
/// maps only its own names, and any two for the other writers.
fn body_columns(output_format: &str) -> [&'static str; 2] {
    match output_format {
        "x12" | "edifact" => ["seg_id", "e01"],
        "hl7" => ["seg_id", "f01"],
        _ => ["id", "tag"],
    }
}

fn single_source_yaml(output_format: &str) -> String {
    // The Sink meets the first file's rows before the second file opens, so
    // each writer needs what one document needs for the document count to be
    // what it refuses.
    let options = match output_format {
        "x12" => {
            r#"      options:
        interchange:
          ["00", "          ", "00", "          ", "ZZ", "SENDER         ",
           "ZZ", "RECEIVER       ", "240101", "1200", "U", "00401",
           "000000001", "0", "P", ":"]
        group_header: ["PO", "SENDER", "RECEIVER", "20240101", "1200", "1", "X", "004010"]
        set_type: "850"
"#
        }
        "edifact" => {
            r#"      options:
        interchange: ["UNOA:1", "SENDER", "RECEIVER", "240101:1200", "REF1"]
        message_type: "ORDERS:D:96A:UN"
"#
        }
        _ => "",
    };
    let [tag_column, value_column] = body_columns(output_format);
    format!(
        r#"
pipeline:
  name: structured_output_multidoc
nodes:
  - type: source
    name: body
    config:
      name: body
      type: csv
      glob: ./*.csv
      schema:
        - {{ name: {tag_column}, type: string }}
        - {{ name: {value_column}, type: string }}
  - type: sink
    name: out
    input: body
    config:
      name: out
      type: {output_format}
      path: out.{output_format}
{options}"#
    )
}

#[test]
fn structured_single_writer_outputs_reject_multi_file_bodies() {
    for output_format in ["swift", "x12", "edifact", "hl7"] {
        let header = body_columns(output_format).join(",");
        let readers: SourceReaders = HashMap::from([(
            "body".to_string(),
            clinker_exec::executor::SourceInput::Files(vec![
                slot("a", &format!("{header}\nBEG,A\n")),
                slot("b", &format!("{header}\nPO1,B\n")),
            ]),
        )]);

        let err = run_yaml(&single_source_yaml(output_format), readers)
            .expect_err("structured output must reject multi-document body");
        assert!(
            err.contains("multi-document body"),
            "{output_format} error should explain document-cardinality violation: {err}"
        );
        assert!(
            err.contains("out"),
            "{output_format} error should name the output: {err}"
        );
    }
}

fn streaming_merge_yaml() -> &'static str {
    r#"
pipeline:
  name: structured_output_streaming_multidoc
nodes:
  - type: source
    name: left
    config:
      name: left
      type: csv
      path: left.csv
      schema:
        - { name: id, type: int }
        - { name: tag, type: string }
  - type: source
    name: right
    config:
      name: right
      type: csv
      path: right.csv
      schema:
        - { name: id, type: int }
        - { name: tag, type: string }
  - type: merge
    name: merged
    inputs: [left, right]
    config:
      mode: interleave
  - type: sink
    name: out
    input: merged
    config:
      name: out
      type: swift
      path: out.swift
"#
}

#[test]
fn streaming_structured_output_rejects_multi_document_merge_body() {
    let readers: SourceReaders = HashMap::from([
        (
            "left".to_string(),
            clinker_exec::executor::SourceInput::Files(vec![slot("left", "id,tag\n1,L\n")]),
        ),
        (
            "right".to_string(),
            clinker_exec::executor::SourceInput::Files(vec![slot("right", "id,tag\n2,R\n")]),
        ),
    ]);

    // A >=2-input Merge is a shape-provable multi-document body, so the E355
    // plan-time cardinality gate (#570) now rejects this at `parse_config`,
    // ahead of the runtime guard. (The glob/multi-file body in the test above
    // is content-dependent and still reaches the runtime guard.)
    let err = run_yaml(streaming_merge_yaml(), readers)
        .expect_err("merge into a single-document output must be rejected");
    assert!(
        err.contains("E355"),
        "expected the E355 plan-time cardinality gate: {err}"
    );
}
