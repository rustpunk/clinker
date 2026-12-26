//! Aggregate spill failures are run failures, including under `continue`.
//!
//! The failure is injected at the first aggregate entry write in this run's
//! private spill directory, so Source/node-buffer spills cannot consume it.
//! A matching healthy run checks all group keys and counts after a real spill.

use std::collections::{HashMap, HashSet};
use std::io::Write;

use clinker_bench_support::io::SharedBuffer;
use clinker_plan::SpillError;
use clinker_plan::config::{CompileContext, parse_config};
use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{
    compute_streaming_aggregate_ingest_edges, compute_transform_fused_sources,
};

use crate::executor::{ExecutionReport, MemoryTestOverrides, PipelineExecutor, PipelineRunParams};

const ROWS: usize = 4_000;
const CAPACITY: u64 = 2 * 1024 * 1024;

fn pipeline(streaming: bool) -> String {
    let transform = if streaming {
        "  - type: transform\n    name: pass\n    input: events\n    config:\n      cxl: 'emit k = k'\n"
    } else {
        ""
    };
    let input = if streaming { "pass" } else { "events" };
    // `$source.count` is known only once the Source has ended, so an
    // Aggregate reading it takes its input as a finished buffer.
    let total = if streaming {
        ""
    } else {
        "        emit total = max($source.count)\n"
    };
    format!(
        r#"
pipeline:
  name: aggregate_spill_failure
  memory: {{ limit: "512M", backpressure: spill }}
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: events.csv
      schema:
        - {{ name: k, type: int }}
{transform}  - type: aggregate
    name: by_key
    input: {input}
    config:
      group_by: [k]
      cxl: |
        emit k = k
        emit n = count(*)
        emit checksum = sum(1) + sum(2) + sum(3) + sum(4) + sum(5) + sum(6) + sum(7) + sum(8)
{total}  - type: sink
    name: out
    input: by_key
    config:
      name: out
      type: csv
      path: out.csv
"#
    )
}

fn run(
    streaming: bool,
    fail_kind: Option<std::io::ErrorKind>,
    capacity: Option<u64>,
) -> (Result<ExecutionReport, PipelineError>, String) {
    let root = tempfile::tempdir().unwrap();
    let config = parse_config(&pipeline(streaming)).unwrap();
    let context = CompileContext::default();
    let plan = config.compile(&context).unwrap();
    let (_, fused) = compute_transform_fused_sources(plan.dag(), &HashSet::new(), &HashSet::new());
    let edges = compute_streaming_aggregate_ingest_edges(plan.dag(), &fused, &HashSet::new());
    assert_eq!(
        edges.len(),
        usize::from(streaming),
        "exercise the intended ingest path"
    );

    // The additional independent sums grow the hash table while its input
    // stays one small integer column. This leaves the materialized input
    // inside the same capacity as the streaming control, and reaches the
    // Aggregate's own add-record spill threshold before EOF on both paths.
    let csv = format!(
        "k\n{}",
        (0..ROWS).map(|i| format!("{i}\n")).collect::<String>()
    );
    let readers =
        crate::test_support::predecoded_csv_readers(&config, &context, &[("events", &csv)]);
    let output = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn Write + Send>> = HashMap::from([(
        "out".into(),
        Box::new(output.clone()) as Box<dyn Write + Send>,
    )]);
    let memory_test = MemoryTestOverrides::default().with_no_process_memory();
    let memory_test = match capacity {
        Some(bytes) => memory_test.with_ledger_capacity(bytes),
        None => memory_test,
    };
    let params = PipelineRunParams {
        execution_id: "aggregate-spill-failure".into(),
        batch_id: "batch-0".into(),
        spill_root_dir: Some(root.path().to_path_buf()),
        memory_test,
        ..Default::default()
    };
    let fault = fail_kind.map(|kind| {
        crate::aggregation::fail_next_spill_write_with_kind_for_test(
            root.path().to_path_buf(),
            kind,
        )
    });
    let result = PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params);
    if let Some(fault) = fault {
        assert!(fault.fired(), "the run must reach an Aggregate spill write");
    }
    (result, output.as_string())
}

fn assert_failed_spill_is_fatal(streaming: bool) {
    let (result, output) = run(
        streaming,
        Some(std::io::ErrorKind::StorageFull),
        Some(CAPACITY),
    );
    match result {
        Err(PipelineError::Spill(SpillError::DiskFull { .. })) => {}
        Err(error) => panic!("the failed spill must remain a storage failure: {error:?}"),
        Ok(report) => panic!(
            "Aggregate lost groups but reported success under continue: {} input rows, {} output groups (expected {ROWS}), {} dead-letter rows",
            report.counters.total_count,
            output.lines().count().saturating_sub(1),
            report.counters.dlq_count,
        ),
    }
}

#[test]
fn walk_aggregate_spill_failure_under_continue_is_fatal() {
    assert_failed_spill_is_fatal(false);
}

#[test]
fn streaming_aggregate_spill_failure_under_continue_is_fatal() {
    assert_failed_spill_is_fatal(true);
}

#[test]
fn aggregate_spill_dir_unavailable_under_continue_is_fatal() {
    for streaming in [false, true] {
        let (result, output) = run(
            streaming,
            Some(std::io::ErrorKind::PermissionDenied),
            Some(CAPACITY),
        );
        match result {
            Err(PipelineError::Spill(SpillError::DirUnavailable { .. })) => {}
            Err(error) => {
                panic!("the failed spill must remain a DirUnavailable storage failure: {error:?}")
            }
            Ok(report) => panic!(
                "Aggregate lost groups after DirUnavailable under continue: {} input rows, {} output groups (expected {ROWS}), {} dead-letter rows",
                report.counters.total_count,
                output.lines().count().saturating_sub(1),
                report.counters.dlq_count,
            ),
        }
    }
}

#[test]
fn successful_aggregate_spills_keep_every_group_on_both_ingest_paths() {
    for streaming in [false, true] {
        let (result, output) = run(streaming, None, Some(CAPACITY));
        let report = result.expect("a healthy Aggregate spill completes");
        let (ample, ample_output) = run(streaming, None, None);
        let ample = ample.expect("the same workload completes with ample memory");
        assert_eq!(
            ample
                .per_stage_spill_bytes
                .get("by_key")
                .copied()
                .unwrap_or(0),
            0
        );
        assert!(
            report
                .per_stage_spill_bytes
                .get("by_key")
                .copied()
                .unwrap_or(0)
                > 0,
            "the Aggregate must really spill"
        );
        assert_eq!(report.counters.total_count as usize, ROWS);
        assert_eq!(report.counters.dlq_count, 0);
        let (header, body) = output.split_once('\n').unwrap();
        let total = if streaming { "" } else { ",4000" };
        let total_column = if streaming { "" } else { ",total" };
        assert_eq!(header, format!("k,n,checksum{total_column}"));
        let mut actual: Vec<_> = body.lines().collect();
        actual.sort_unstable();
        let mut expected: Vec<_> = (0..ROWS).map(|i| format!("{i},1,36{total}")).collect();
        expected.sort_unstable();
        assert_eq!(actual, expected, "each accepted key appears exactly once");
        let mut ample_rows: Vec<_> = ample_output.lines().skip(1).collect();
        ample_rows.sort_unstable();
        assert_eq!(actual, ample_rows, "spilling preserves the resident result");
    }
}
