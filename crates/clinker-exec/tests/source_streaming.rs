//! A Source with one reader hands its rows on as they are read.
//!
//! The Source reports `buffer: streaming` and admits no `node_buffer` slot
//! when its one reader is a Sink, a strict Aggregate or a hash Combine's
//! driver side. It keeps a materialized slot when several nodes read it, when
//! a window is rooted on it, when its reader's own expressions read
//! `$source.count`, or when its reader is a CSV Sink whose header depends on
//! every record. Both are known only once the Source has ended. Either way
//! the rows and totals a run produces are the same.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::time::{Duration, Instant};

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{PipelineExecutor, PipelineRunParams, SourceReaders};
use clinker_plan::config::{CompileContext, parse_config};

const ORDERS: &str = r#"
pipeline:
  name: source_streaming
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
"#;

const TO_SINK: &str = r#"
  - type: sink
    name: out
    input: orders
    config: { name: out, type: csv, path: ./out.csv }
"#;

const TO_AGGREGATE: &str = r#"
  - type: aggregate
    name: totals
    input: orders
    config:
      group_by: [dept]
      cxl: |
        emit dept = dept
        emit total = sum(id)
  - type: sink
    name: out
    input: totals
    config: { name: out, type: csv, path: ./out.csv }
"#;

const TO_COMBINE: &str = r#"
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
    name: named
    input: { orders: orders, depts: depts }
    config:
      where: "orders.dept == depts.dept"
      match: first
      on_miss: skip
      drive: orders
      cxl: |
        emit id = orders.id
        emit title = depts.title
      propagate_ck: driver
  - type: sink
    name: out
    input: named
    config: { name: out, type: csv, path: ./out.csv }
"#;

/// A second reader of the Source, which makes it keep its rows.
const SECOND_READER: &str = r#"
  - type: sink
    name: copy
    input: orders
    config: { name: copy, type: csv, path: ./copy.csv }
"#;

/// A Source of its own, written by a Sink that rebuilds document envelopes.
const ENVELOPE_SINK: &str = r#"
  - type: source
    name: docs
    config:
      name: docs
      type: csv
      path: ./docs.csv
      schema:
        - { name: id, type: int }
  - type: sink
    name: rebuilt
    input: docs
    config: { name: rebuilt, type: json, path: ./rebuilt.json, reconstruct_envelope: true }
"#;

fn buffer_class(yaml: &str) -> String {
    let config = parse_config(yaml).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let (dag, _) = PipelineExecutor::explain_plan_dag(&plan).expect("explain");
    dag.explain_text(&config)
        .lines()
        .skip_while(|line| line.trim_start() != "source.orders:")
        .skip(1)
        .take_while(|line| !line.trim().is_empty())
        .find_map(|line| line.trim().strip_prefix("buffer: ").map(str::to_owned))
        .expect("the Source reports its buffer class")
}

/// Run `yaml` over `orders` with the `out` Sink writing to `out`, returning
/// the run's count of ok rows.
fn run(
    yaml: &str,
    orders: Box<dyn Read + Send>,
    out: &SharedBuffer,
) -> Result<u64, clinker_plan::error::PipelineError> {
    let config = parse_config(yaml).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let mut readers: SourceReaders = HashMap::from([(
        "orders".to_string(),
        clinker_exec::executor::single_file_reader("orders.csv", orders),
    )]);
    if yaml.contains("name: depts") {
        readers.insert(
            "depts".to_string(),
            clinker_exec::executor::single_file_reader(
                "depts.csv",
                Box::new(io::Cursor::new("dept,title\nd0,Zero\nd1,One\n")),
            ),
        );
    }
    let mut writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(out.clone()) as Box<dyn Write + Send>,
    )]);
    if yaml.contains("name: copy") {
        writers.insert("copy".to_string(), Box::new(SharedBuffer::new()));
    }
    let params = PipelineRunParams {
        execution_id: "e".to_string(),
        batch_id: "b".to_string(),
        ..Default::default()
    };
    PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .map(|report| report.counters.ok_count)
}

fn orders_csv(rows: usize) -> String {
    let mut csv = String::from("id,dept\n");
    for id in 1..=rows {
        csv.push_str(&format!("{id},d{}\n", id % 3));
    }
    csv
}

#[test]
fn one_reader_streams_and_produces_what_a_kept_source_does() {
    // More rows than every queue between the reader and the writer holds.
    let csv = orders_csv(5_000);
    for (reader, consumer) in [
        ("sink", TO_SINK),
        ("aggregate", TO_AGGREGATE),
        ("combine", TO_COMBINE),
    ] {
        let streamed = format!("{ORDERS}{consumer}");
        let kept = format!("{streamed}{SECOND_READER}");
        assert_eq!(buffer_class(&streamed), "streaming", "{reader}");
        assert_eq!(buffer_class(&kept), "materialized", "{reader}");

        let outputs = [&streamed, &kept].map(|yaml| {
            let out = SharedBuffer::new();
            run(yaml, Box::new(io::Cursor::new(csv.clone())), &out).expect("run");
            let mut lines: Vec<String> = out.as_string().lines().map(str::to_owned).collect();
            if reader == "aggregate" {
                // Group order is unspecified for a hash Aggregate.
                lines.sort();
            }
            lines
        });
        assert_eq!(outputs[0], outputs[1], "{reader}");
        let rows = match reader {
            "sink" => 5_000,
            "aggregate" => 3,
            // Departments d0 and d1 match; d2 has no title.
            _ => 3_333,
        };
        assert_eq!(outputs[0].len() - 1, rows, "{reader}");
    }
}

#[test]
fn a_reader_of_the_source_count_still_sees_the_final_count() {
    let yaml = format!(
        "{ORDERS}{}",
        TO_AGGREGATE.replace("sum(id)", "max($source.count)")
    );
    assert_eq!(buffer_class(&yaml), "materialized");
    let out = SharedBuffer::new();
    run(&yaml, Box::new(io::Cursor::new(orders_csv(300))), &out).expect("run");
    let mut lines: Vec<String> = out.as_string().lines().skip(1).map(str::to_owned).collect();
    lines.sort();
    assert_eq!(lines, ["d0,300", "d1,300", "d2,300"]);
}

/// Yields its bytes, then fails.
struct FailsAtEnd(io::Cursor<String>);

impl Read for FailsAtEnd {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.0.read(buf)? {
            0 => Err(io::Error::other("the disk went away")),
            read => Ok(read),
        }
    }
}

#[test]
fn a_source_that_fails_midway_fails_the_run_after_the_rows_it_read() {
    let csv = orders_csv(5_000);
    let out = SharedBuffer::new();
    let error = run(
        &format!("{ORDERS}{TO_SINK}"),
        Box::new(FailsAtEnd(io::Cursor::new(csv.clone()))),
        &out,
    )
    .expect_err("a Source that cannot finish fails the run");
    assert!(error.to_string().contains("the disk went away"), "{error}");
    let written = out.as_string();
    assert!(
        !written.is_empty(),
        "rows read before the failure are written"
    );
    assert!(csv.starts_with(&written), "only whole input rows, in order");
    assert!(written.ends_with('\n'), "no row is cut short");
}

/// Yields one row at a time, slowly, and waits to see the row before the last
/// one written before yielding the next.
struct WaitsForOutput {
    chunks: std::vec::IntoIter<&'static str>,
    /// What is left of the chunk being read.
    chunk: &'static str,
    last: Option<&'static str>,
    before_last: Option<&'static str>,
    out: SharedBuffer,
}

impl Read for WaitsForOutput {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.chunk.is_empty() {
            if let Some(row) = self.before_last {
                let deadline = Instant::now() + Duration::from_secs(30);
                while !self.out.as_string().ends_with(row) {
                    if Instant::now() > deadline {
                        return Err(io::Error::other(format!("{row:?} was never written")));
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
            // Slow enough for the row to be sent without waiting for others.
            std::thread::sleep(Duration::from_millis(3));
            let Some(chunk) = self.chunks.next() else {
                return Ok(0);
            };
            self.chunk = chunk;
            if chunk != "id,dept\n" {
                self.before_last = self.last.replace(chunk);
            }
        }
        let read = self.chunk.len().min(buf.len());
        let (head, rest) = self.chunk.split_at(read);
        buf[..read].copy_from_slice(head.as_bytes());
        self.chunk = rest;
        Ok(read)
    }
}

#[test]
fn a_slow_source_has_its_rows_written_as_they_arrive() {
    let out = SharedBuffer::new();
    let input = WaitsForOutput {
        chunks: vec!["id,dept\n", "1,d1\n", "2,d2\n", "3,d0\n"].into_iter(),
        chunk: "",
        last: None,
        before_last: None,
        out: out.clone(),
    };
    // A stage hands on a full batch when the next row arrives, so with one
    // row to a batch each row trails the one after it.
    let yaml = format!("{ORDERS}{TO_SINK}").replace(
        "name: source_streaming",
        "name: source_streaming\n  batch_size: 1",
    );
    let ok = run(&yaml, Box::new(input), &out)
        .expect("a slow Source does not hold back the rows it has read");
    assert_eq!(ok, 3);
    assert_eq!(out.as_string(), "id,dept\n1,d1\n2,d2\n3,d0\n");
}

#[test]
fn a_csv_sink_still_gets_the_columns_that_only_later_records_carry() {
    let yaml = format!("{ORDERS}{TO_SINK}")
        .replacen("type: csv", "type: json", 1)
        .replace(
            "path: ./orders.csv",
            "path: ./orders.ndjson\n      options: { format: ndjson }",
        );
    let records = "{\"id\":1,\"dept\":\"d0\",\"region\":\"east\"}\n\
                   {\"id\":2,\"dept\":\"d1\",\"category\":\"toys\"}\n";
    let written = |yaml: &str| {
        let out = SharedBuffer::new();
        run(yaml, Box::new(io::Cursor::new(records)), &out).expect("run");
        out.as_string()
    };

    assert_eq!(buffer_class(&yaml), "materialized");
    assert_eq!(
        written(&yaml),
        "id,dept,region,category\n1,d0,east,\n2,d1,,toys\n"
    );

    // Without columns to discover, the first record settles the header.
    for setting in [
        "on_unmapped: { mode: drop }",
        "on_unmapped: { mode: reject }",
    ] {
        let fixed = yaml.replacen(
            "      schema:",
            &format!("      {setting}\n      schema:"),
            1,
        );
        assert_eq!(buffer_class(&fixed), "streaming", "{setting}");
    }
    let stripped = yaml.replace(
        "path: ./out.csv",
        "path: ./out.csv, include_unmapped: false",
    );
    assert_eq!(buffer_class(&stripped), "streaming");
    assert_eq!(written(&stripped), "id,dept\n1,d0\n2,d1\n");
}

#[test]
fn a_sink_that_rebuilds_envelopes_keeps_the_source_it_reads() {
    let json = format!("{ORDERS}{TO_SINK}")
        .replace("type: csv, path: ./out.csv", "type: json, path: ./out.json");
    assert_eq!(buffer_class(&json), "streaming");
    let rebuilt = json.replace(
        "path: ./out.json",
        "path: ./out.json, reconstruct_envelope: true",
    );
    assert_eq!(buffer_class(&rebuilt), "materialized");

    // Only streaming into Sinks is off, so an Aggregate still reads its
    // Source directly.
    let through_aggregate = format!("{ORDERS}{TO_AGGREGATE}{ENVELOPE_SINK}");
    assert_eq!(buffer_class(&through_aggregate), "streaming");
}

/// Rows collected for a buffer can be spilled only once they are in it, so
/// the undeclared fields they carry must not count against the reader until
/// then.
#[cfg(feature = "test-utils")]
#[test]
fn a_kept_source_with_undeclared_fields_spills_instead_of_running_out_of_memory() {
    use clinker_exec::executor::MemoryTestOverrides;

    const CAPACITY: u64 = 6 * 1024 * 1024;
    let yaml = format!("{ORDERS}{TO_SINK}{SECOND_READER}");
    assert_eq!(buffer_class(&yaml), "materialized");
    let mut orders = String::from("id,dept,note\n");
    for id in 0..20_000 {
        orders.push_str(&format!("{id},d{},{}{id}\n", id % 3, "x".repeat(60)));
    }
    let config = parse_config(&yaml).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let report = |memory_test: MemoryTestOverrides| {
        let out = SharedBuffer::new();
        let readers: SourceReaders = HashMap::from([(
            "orders".to_string(),
            clinker_exec::executor::single_file_reader(
                "orders.csv",
                Box::new(io::Cursor::new(orders.clone())),
            ),
        )]);
        let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([
            (
                "out".to_string(),
                Box::new(out.clone()) as Box<dyn Write + Send>,
            ),
            ("copy".to_string(), Box::new(SharedBuffer::new())),
        ]);
        let params = PipelineRunParams {
            execution_id: "e".to_string(),
            batch_id: "b".to_string(),
            memory_test,
            ..Default::default()
        };
        let report =
            PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
                .expect("a buffered Source spills when its rows do not fit");
        (report, out.as_string())
    };

    let (ample, expected) = report(MemoryTestOverrides::default());
    assert_eq!(expected, orders);
    assert!(
        ample
            .per_stage_spill_bytes_written
            .values()
            .all(|bytes| *bytes == 0)
    );
    let (tight, written) = report(MemoryTestOverrides::default().with_ledger_capacity(CAPACITY));
    assert_eq!(written, expected);
    assert!(
        tight
            .per_stage_spill_bytes_written
            .values()
            .any(|bytes| *bytes > 0)
    );
}
