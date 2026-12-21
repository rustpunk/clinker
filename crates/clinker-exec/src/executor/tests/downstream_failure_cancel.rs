//! Regression tests for Issue #1420: downstream failure trips `FailureStop` so
//! upstream readers and producers stop promptly without mutating the caller's
//! `ShutdownToken`, without altering the reported cause, and without leaking
//! memory consumer charges.

use super::*;
use crate::pipeline::memory::{MemoryArbitrator, NoOpPolicy};
use crate::pipeline::shutdown::ShutdownToken;
use crate::source::{RecordSource, SourceInput};
use clinker_bench_support::io::SharedBuffer;
use clinker_format::FormatError;
use clinker_record::owned_storage::SharedStorage;
use clinker_record::{Record, Schema, SchemaBuilder, Value};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const LARGE_ROWS: usize = 200_000;
const HEALTHY_ROWS: usize = 20_000;
/// Upper bound well below `LARGE_ROWS` (covers batch_size=2048 + channel caps
/// 1024+256 + modest thread-scheduling slack).
const BOUNDED_READ_CEILING: usize = 20_000;

const SINK_FAILURE: &str = "downstream sink write failed";
const BAD_ID: &str = "not-an-integer";

#[derive(Clone)]
struct ReadCounter(Arc<AtomicUsize>);

impl ReadCounter {
    fn new() -> Self {
        Self(Arc::new(AtomicUsize::new(0)))
    }

    fn get(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }

    fn bump(&self) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

struct CountingRows {
    total: usize,
    emitted: usize,
    bad_id_at: Option<usize>,
    /// When set, emit `file_1` for rows `<= split_at` and `file_2` afterward
    /// so ordered-source tests release file 1 while file 2 is still reading.
    split_file_after: Option<usize>,
    file_1: Arc<str>,
    file_2: Arc<str>,
    schema: SharedStorage<Schema>,
    counter: ReadCounter,
    reader_token: Option<ShutdownToken>,
    captured_reader_token: Option<Arc<std::sync::Mutex<Option<ShutdownToken>>>>,
    eof_on_reader_token: bool,
}

impl CountingRows {
    fn new(total: usize, counter: ReadCounter) -> Self {
        Self {
            total,
            emitted: 0,
            bad_id_at: None,
            split_file_after: None,
            file_1: Arc::from("part1.csv"),
            file_2: Arc::from("part2.csv"),
            schema: SchemaBuilder::new()
                .with_field("grp")
                .with_field("id")
                .with_field("v")
                .build(),
            counter,
            reader_token: None,
            captured_reader_token: None,
            eof_on_reader_token: false,
        }
    }

    fn bad_id_at(mut self, row: usize) -> Self {
        self.bad_id_at = Some(row);
        self
    }

    fn split_file_after(mut self, row: usize) -> Self {
        self.split_file_after = Some(row);
        self
    }

    fn capture_reader_token(
        mut self,
        slot: Arc<std::sync::Mutex<Option<ShutdownToken>>>,
        eof_on_stop: bool,
    ) -> Self {
        self.captured_reader_token = Some(slot);
        self.eof_on_reader_token = eof_on_stop;
        self
    }
}

impl RecordSource for CountingRows {
    fn schema(&mut self) -> Result<SharedStorage<Schema>, FormatError> {
        Ok(self.schema.clone())
    }

    fn current_source_file(&self) -> Option<&Arc<str>> {
        self.split_file_after.map(|split| {
            if self.emitted <= split {
                &self.file_1
            } else {
                &self.file_2
            }
        })
    }

    fn set_shutdown_token(&mut self, token: ShutdownToken) {
        if let Some(slot) = &self.captured_reader_token {
            *slot.lock().expect("reader token slot") = Some(token.clone());
        }
        self.reader_token = Some(token);
    }

    fn next_record(&mut self) -> Result<Option<Record>, FormatError> {
        if self.eof_on_reader_token
            && self
                .reader_token
                .as_ref()
                .is_some_and(ShutdownToken::is_requested)
        {
            return Ok(None);
        }
        if self.emitted >= self.total {
            return Ok(None);
        }
        self.emitted += 1;
        self.counter.bump();
        let id = if self.bad_id_at == Some(self.emitted) {
            BAD_ID.to_string()
        } else {
            self.emitted.to_string()
        };
        Ok(Some(Record::new(
            self.schema.clone(),
            vec![
                Value::from("g0"),
                Value::from(id.as_str()),
                Value::from("1"),
            ],
        )))
    }
}

struct RefusingWriter(&'static str);

impl std::io::Write for RefusingWriter {
    fn write(&mut self, _buf: &[u8]) -> std::io::Result<usize> {
        Err(std::io::Error::other(self.0))
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn new_arbitrator() -> Arc<MemoryArbitrator> {
    let arb = Arc::new(MemoryArbitrator::with_policy(
        256 * 1024 * 1024,
        0.9,
        0.8,
        Box::new(NoOpPolicy),
    ));
    // `run_with_readers_writers_with_arbitrator` does not apply
    // `params.memory_test` to an externally constructed arbitrator, so disable
    // process-RSS checks directly to avoid parallel test-binary RSS flakiness.
    arb.read_no_process_memory();
    arb
}

fn run_with_arb(
    yaml: &str,
    readers: SourceReaders,
    writers: HashMap<String, Box<dyn std::io::Write + Send>>,
    token: &ShutdownToken,
    arb: &Arc<MemoryArbitrator>,
) -> Result<ExecutionReport, PipelineError> {
    let config = clinker_plan::config::parse_config(yaml).expect("parse pipeline YAML");
    let params = PipelineRunParams {
        execution_id: "downstream-failure-cancel-1420".to_string(),
        batch_id: "batch-0".to_string(),
        shutdown_token: Some(token.clone()),
        memory_test: MemoryTestOverrides::default().with_no_process_memory(),
        ..PipelineRunParams::default()
    };
    PipelineExecutor::run_with_readers_writers_with_arbitrator(
        &config,
        readers,
        WriterRegistry::from(writers),
        &params,
        clinker_plan::config::CompileContext::default(),
        Arc::clone(arb),
    )
}

fn single_writer(
    name: &str,
    writer: Box<dyn std::io::Write + Send>,
) -> HashMap<String, Box<dyn std::io::Write + Send>> {
    HashMap::from([(name.to_string(), writer)])
}

fn source_yaml(name: &str, extra: &str) -> String {
    format!(
        r#"
- type: source
  name: {name}
  config:
    name: {name}
    type: csv
    path: {name}.csv
{extra}    schema:
      - {{ name: grp, type: string }}
      - {{ name: id, type: string }}
      - {{ name: v, type: string }}
"#
    )
}

#[test]
fn streaming_sink_failure_stops_upstream_reader_promptly() {
    let yaml = format!(
        "pipeline:\n  name: sink_stop\nnodes:{}{}",
        source_yaml("src", ""),
        r#"
- type: transform
  name: pass
  input: src
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
- type: sink
  name: out
  input: pass
  config:
    name: out
    type: csv
    path: out.csv
"#
    );
    let read_count = ReadCounter::new();
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    let readers = HashMap::from([(
        "src".to_string(),
        SourceInput::Records(Box::new(CountingRows::new(LARGE_ROWS, read_count.clone()))),
    )]);
    let err = run_with_arb(
        &yaml,
        readers,
        single_writer("out", Box::new(RefusingWriter(SINK_FAILURE))),
        &token,
        &arb,
    )
    .expect_err("streaming sink failure must fail the run");

    assert!(
        err.to_string().contains(SINK_FAILURE),
        "expected exact sink error, got: {err}"
    );
    assert!(
        !token.is_requested(),
        "downstream failure must never mutate caller shutdown token"
    );
    assert!(
        !matches!(err, PipelineError::Interrupted),
        "downstream failure must not become Interrupted"
    );
    assert!(
        read_count.get() < BOUNDED_READ_CEILING,
        "reader kept running: read {} of {LARGE_ROWS} rows",
        read_count.get()
    );
    assert_eq!(arb.sum_consumer_usage(), 0);
}

#[test]
fn streaming_aggregate_failure_stops_upstream_reader_promptly_and_wakes_linked_token() {
    let yaml = format!(
        "pipeline:\n  name: agg_stop\nnodes:{}{}",
        source_yaml("src", ""),
        r#"
- type: transform
  name: pass
  input: src
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
- type: aggregate
  name: totals
  input: pass
  config:
    group_by: [grp]
    cxl: |
      emit grp = grp
      emit total = sum(id.to_int())
- type: sink
  name: out
  input: totals
  config:
    name: out
    type: csv
    path: out.csv
"#
    );
    let read_count = ReadCounter::new();
    let captured_token = Arc::new(std::sync::Mutex::new(None));
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    let reader = CountingRows::new(LARGE_ROWS, read_count.clone())
        .bad_id_at(1)
        .capture_reader_token(Arc::clone(&captured_token), true);
    let readers = HashMap::from([("src".to_string(), SourceInput::Records(Box::new(reader)))]);
    let err = run_with_arb(
        &yaml,
        readers,
        single_writer("out", Box::new(SharedBuffer::new())),
        &token,
        &arb,
    )
    .expect_err("aggregate failure must fail the run");

    assert!(
        err.to_string().contains(BAD_ID),
        "expected exact aggregate conversion error, got: {err}"
    );
    assert!(
        !token.is_requested(),
        "caller shutdown token must remain unrequested"
    );
    let reader_token = captured_token
        .lock()
        .expect("reader token slot")
        .clone()
        .expect("reader must receive a linked shutdown token");
    assert!(
        reader_token.is_requested(),
        "linked reader token must observe failure stop"
    );
    assert!(
        read_count.get() < BOUNDED_READ_CEILING,
        "reader kept running: read {} of {LARGE_ROWS} rows",
        read_count.get()
    );
    assert_eq!(arb.sum_consumer_usage(), 0);
}

#[test]
fn streaming_combine_failure_stops_upstream_reader_promptly() {
    let yaml = format!(
        "pipeline:\n  name: combine_stop\nnodes:{}{}{}",
        source_yaml("driver", ""),
        r#"
- type: source
  name: lookup
  config:
    name: lookup
    type: csv
    path: lookup.csv
    schema:
      - { name: grp, type: string }
      - { name: label, type: string }
- type: transform
  name: pass
  input: driver
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
"#,
        r#"
- type: combine
  name: joined
  input:
    pass: pass
    lookup: lookup
  config:
    where: "pass.grp == lookup.grp"
    match: first
    on_miss: skip
    drive: pass
    cxl: |
      emit grp = pass.grp
      emit id_num = pass.id.to_int()
      emit label = lookup.label
    propagate_ck: driver
- type: sink
  name: out
  input: joined
  config:
    name: out
    type: csv
    path: out.csv
"#
    );
    let read_count = ReadCounter::new();
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    let readers = HashMap::from([
        (
            "driver".to_string(),
            SourceInput::Records(Box::new(
                CountingRows::new(LARGE_ROWS, read_count.clone()).bad_id_at(1),
            )),
        ),
        (
            "lookup".to_string(),
            crate::executor::single_file_reader(
                "lookup.csv",
                Box::new(std::io::Cursor::new(b"grp,label\ng0,alpha\n".to_vec())),
            ),
        ),
    ]);
    let err = run_with_arb(
        &yaml,
        readers,
        single_writer("out", Box::new(SharedBuffer::new())),
        &token,
        &arb,
    )
    .expect_err("combine failure must fail the run");

    assert!(
        err.to_string().contains(BAD_ID),
        "expected exact combine error, got: {err}"
    );
    assert!(!token.is_requested());
    assert!(
        read_count.get() < BOUNDED_READ_CEILING,
        "driver reader kept running: read {} of {LARGE_ROWS} rows",
        read_count.get()
    );
    assert_eq!(arb.sum_consumer_usage(), 0);
}

#[test]
fn fused_merge_sink_failure_stops_both_upstream_readers_promptly() {
    let yaml = format!(
        "pipeline:\n  name: merge_stop\nnodes:{}{}{}",
        source_yaml("left", ""),
        source_yaml("right", ""),
        r#"
- type: merge
  name: m
  inputs: [left, right]
  config:
    mode: interleave
- type: sink
  name: out
  input: m
  config:
    name: out
    type: csv
    path: out.csv
"#
    );
    let left_count = ReadCounter::new();
    let right_count = ReadCounter::new();
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    let readers = HashMap::from([
        (
            "left".to_string(),
            SourceInput::Records(Box::new(CountingRows::new(LARGE_ROWS, left_count.clone()))),
        ),
        (
            "right".to_string(),
            SourceInput::Records(Box::new(CountingRows::new(LARGE_ROWS, right_count.clone()))),
        ),
    ]);
    let err = run_with_arb(
        &yaml,
        readers,
        single_writer("out", Box::new(RefusingWriter(SINK_FAILURE))),
        &token,
        &arb,
    )
    .expect_err("sink failure downstream of fused merge must fail");

    assert!(
        err.to_string().contains(SINK_FAILURE),
        "expected exact sink error, got: {err}"
    );
    assert!(!token.is_requested());
    assert!(
        left_count.get() < BOUNDED_READ_CEILING && right_count.get() < BOUNDED_READ_CEILING,
        "merge readers kept running: left={}, right={} (of {LARGE_ROWS})",
        left_count.get(),
        right_count.get()
    );
    assert_eq!(arb.sum_consumer_usage(), 0);
}

#[test]
fn ordered_source_stops_promptly_on_downstream_failure() {
    let yaml = format!(
        "pipeline:\n  name: ordered_stop\nnodes:{}{}",
        source_yaml("src", "    sort_order: [grp]\n"),
        r#"
- type: transform
  name: pass
  input: src
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
- type: aggregate
  name: totals
  input: pass
  config:
    group_by: [grp]
    cxl: |
      emit grp = grp
      emit total = sum(id.to_int())
- type: sink
  name: out
  input: totals
  config:
    name: out
    type: csv
    path: out.csv
"#
    );
    let read_count = ReadCounter::new();
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    // File 1 has 2050 rows (> DEFAULT_BATCH_SIZE = 2048) with row 1 failing;
    // when row 2051 opens file 2, the order barrier releases file 1 so
    // Transform flushes batch 1 and Aggregate fails while file 2 is still
    // being read into the barrier.
    let reader = CountingRows::new(LARGE_ROWS, read_count.clone())
        .bad_id_at(1)
        .split_file_after(2050);
    let readers = HashMap::from([("src".to_string(), SourceInput::Records(Box::new(reader)))]);
    let err = run_with_arb(
        &yaml,
        readers,
        single_writer("out", Box::new(SharedBuffer::new())),
        &token,
        &arb,
    )
    .expect_err("aggregate failure downstream of ordered source must fail");

    assert!(
        err.to_string().contains(BAD_ID),
        "expected exact aggregate error, got: {err}"
    );
    assert!(!token.is_requested());
    assert!(
        read_count.get() < BOUNDED_READ_CEILING,
        "ordered source kept reading: read {} of {LARGE_ROWS} rows",
        read_count.get()
    );
    assert_eq!(arb.sum_consumer_usage(), 0);
}

#[test]
fn multi_source_failure_stops_sibling_reader_promptly() {
    let yaml = format!(
        "pipeline:\n  name: multi_source_stop\nnodes:{}{}{}",
        source_yaml("a", ""),
        source_yaml("b", ""),
        r#"
- type: transform
  name: pass_a
  input: a
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
- type: aggregate
  name: totals_a
  input: pass_a
  config:
    group_by: [grp]
    cxl: |
      emit grp = grp
      emit total = sum(id.to_int())
- type: sink
  name: out_a
  input: totals_a
  config:
    name: out_a
    type: csv
    path: out_a.csv
- type: transform
  name: pass_b
  input: b
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
- type: aggregate
  name: totals_b
  input: pass_b
  config:
    group_by: [grp]
    cxl: |
      emit grp = grp
      emit total = sum(id.to_int())
- type: sink
  name: out_b
  input: totals_b
  config:
    name: out_b
    type: csv
    path: out_b.csv
"#
    );
    let a_count = ReadCounter::new();
    let b_count = ReadCounter::new();
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    let readers = HashMap::from([
        (
            "a".to_string(),
            SourceInput::Records(Box::new(CountingRows::new(LARGE_ROWS, a_count.clone()))),
        ),
        (
            "b".to_string(),
            SourceInput::Records(Box::new(
                CountingRows::new(LARGE_ROWS, b_count.clone()).bad_id_at(1),
            )),
        ),
    ]);
    let writers = HashMap::from([
        (
            "out_a".to_string(),
            Box::new(SharedBuffer::new()) as Box<dyn std::io::Write + Send>,
        ),
        (
            "out_b".to_string(),
            Box::new(SharedBuffer::new()) as Box<dyn std::io::Write + Send>,
        ),
    ]);
    let err = run_with_arb(&yaml, readers, writers, &token, &arb)
        .expect_err("failure on source a must fail the run");

    assert!(
        err.to_string().contains(BAD_ID),
        "expected exact aggregate error from a, got: {err}"
    );
    assert!(!token.is_requested());
    assert!(
        a_count.get() < BOUNDED_READ_CEILING && b_count.get() < BOUNDED_READ_CEILING,
        "multi-source readers kept running: a={}, b={} (of {LARGE_ROWS})",
        a_count.get(),
        b_count.get()
    );
    assert_eq!(arb.sum_consumer_usage(), 0);
}

#[test]
fn healthy_pipeline_reads_all_twenty_thousand_rows() {
    let yaml = format!(
        "pipeline:\n  name: healthy_control\nnodes:{}{}",
        source_yaml("src", ""),
        r#"
- type: transform
  name: pass
  input: src
  config:
    cxl: |
      emit grp = grp
      emit id = id
      emit v = v
- type: aggregate
  name: totals
  input: pass
  config:
    group_by: [grp]
    cxl: |
      emit grp = grp
      emit total = sum(id.to_int())
- type: sink
  name: out
  input: totals
  config:
    name: out
    type: csv
    path: out.csv
"#
    );
    let read_count = ReadCounter::new();
    let token = ShutdownToken::detached();
    let arb = new_arbitrator();
    let out = SharedBuffer::new();
    let readers = HashMap::from([(
        "src".to_string(),
        SourceInput::Records(Box::new(CountingRows::new(
            HEALTHY_ROWS,
            read_count.clone(),
        ))),
    )]);
    let report = run_with_arb(
        &yaml,
        readers,
        single_writer("out", Box::new(out.clone())),
        &token,
        &arb,
    )
    .expect("healthy pipeline must succeed");

    assert!(!report.interrupted);
    assert!(!token.is_requested());
    assert_eq!(read_count.get(), HEALTHY_ROWS);
    assert_eq!(arb.sum_consumer_usage(), 0);
    let expected_sum: u64 = (1..=HEALTHY_ROWS as u64).sum();
    assert!(
        out.as_string().contains(&expected_sum.to_string()),
        "expected sum {expected_sum} in output, got: {}",
        out.as_string()
    );
}
