//! End-to-end effects of source-scoped row identity on terminal accounting.

#[path = "common/pipeline_resource_fixtures.rs"]
mod resource_fixtures;

#[cfg(feature = "test-utils")]
#[path = "common/memory_pressure.rs"]
mod memory_pressure;

use std::collections::HashMap;
use std::io::Cursor;
use std::path::PathBuf;

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{
    ExecutionReport, MemoryTestOverrides, PipelineExecutor, PipelineRunParams, SourceInput,
    SourceReaders,
};
use clinker_exec::source::multi_file::FileSlot;
use clinker_plan::config::{CompileContext, parse_config};
use clinker_plan::plan::CompiledPlan;

fn slot(path: &str, body: &str) -> FileSlot {
    FileSlot::new(
        PathBuf::from(path),
        Box::new(Cursor::new(body.as_bytes().to_vec())),
    )
}

fn params() -> PipelineRunParams {
    PipelineRunParams {
        execution_id: "source-row-identity-effects".to_string(),
        batch_id: "batch".to_string(),
        pipeline_vars: indexmap::IndexMap::new(),
        shutdown_token: None,
        ..Default::default()
    }
}

fn compile(yaml: &str) -> CompiledPlan {
    parse_config(yaml)
        .expect("identity-effects fixture parses")
        .compile(&CompileContext::default())
        .expect("identity-effects fixture compiles")
}

fn run(
    plan: &CompiledPlan,
    readers: SourceReaders,
    output_names: &[&str],
) -> (ExecutionReport, HashMap<String, String>) {
    run_with(plan, readers, output_names, MemoryTestOverrides::default())
}

/// [`run`] with the run's memory test levers.
fn run_with(
    plan: &CompiledPlan,
    readers: SourceReaders,
    output_names: &[&str],
    memory_test: MemoryTestOverrides,
) -> (ExecutionReport, HashMap<String, String>) {
    let buffers: HashMap<String, SharedBuffer> = output_names
        .iter()
        .map(|name| ((*name).to_string(), SharedBuffer::new()))
        .collect();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = buffers
        .iter()
        .map(|(name, buffer)| {
            (
                name.clone(),
                Box::new(buffer.clone()) as Box<dyn std::io::Write + Send>,
            )
        })
        .collect();
    let params = PipelineRunParams {
        memory_test,
        ..params()
    };
    let report = PipelineExecutor::run_plan_with_readers_writers(plan, readers, writers, &params)
        .expect("identity-effects fixture executes");
    let outputs = buffers
        .into_iter()
        .map(|(name, buffer)| (name, buffer.as_string()))
        .collect();
    (report, outputs)
}

fn two_csv_readers() -> SourceReaders {
    HashMap::from([
        (
            "src_a".to_string(),
            SourceInput::Files(vec![slot("a.csv", "id,value\na1,10\n")]),
        ),
        (
            "src_b".to_string(),
            SourceInput::Files(vec![slot("b.csv", "id,value\nb1,20\n")]),
        ),
    ])
}

#[test]
fn success_state_counts_same_ordinal_sources_and_deduplicates_route_fanout() {
    let plan = compile(
        r#"
pipeline:
  name: success_identity_fanout
nodes:
  - type: source
    name: src_a
    config:
      name: src_a
      type: csv
      path: a.csv
      schema:
        - { name: id, type: string }
        - { name: value, type: int }
  - type: source
    name: src_b
    config:
      name: src_b
      type: csv
      path: b.csv
      schema:
        - { name: id, type: string }
        - { name: value, type: int }
  - type: merge
    name: merged
    inputs: [src_a, src_b]
  - type: route
    name: fanout
    input: merged
    config:
      mode: inclusive
      conditions:
        audit: value > 0
        report: value > 0
      default: audit
  - type: sink
    name: audit
    input: fanout
    config:
      name: audit
      type: csv
      path: audit.csv
      include_unmapped: true
  - type: sink
    name: report
    input: fanout
    config:
      name: report
      type: csv
      path: report.csv
      include_unmapped: true
"#,
    );

    let (report, outputs) = run(&plan, two_csv_readers(), &["audit", "report"]);

    assert_eq!(
        report.counters.ok_count, 2,
        "same ordinal from two Sources counts twice, while two deliveries per row count once"
    );
    assert_eq!(report.counters.records_written, 4);
    for output in outputs.values() {
        assert!(output.contains("a1,10"));
        assert!(output.contains("b1,20"));
    }
}

#[test]
fn success_state_keeps_null_correlation_fallback_rows_source_scoped() {
    let plan = compile(
        r#"
pipeline:
  name: null_correlation_identity
error_handling:
  strategy: continue
  max_group_buffer: 1
nodes:
  - type: source
    name: src_a
    config:
      name: src_a
      type: json
      path: a.json
      options: { format: ndjson }
      correlation_key: id
      schema:
        - { name: id, type: { nullable: string } }
        - { name: value, type: int }
  - type: source
    name: src_b
    config:
      name: src_b
      type: json
      path: b.json
      options: { format: ndjson }
      correlation_key: id
      schema:
        - { name: id, type: { nullable: string } }
        - { name: value, type: int }
  - type: merge
    name: merged
    inputs: [src_a, src_b]
  - type: sink
    name: out
    input: merged
    config:
      name: out
      type: csv
      path: out.csv
      include_unmapped: true
"#,
    );
    let readers = HashMap::from([
        (
            "src_a".to_string(),
            SourceInput::Files(vec![slot("a.json", "{\"id\":null,\"value\":10}\n")]),
        ),
        (
            "src_b".to_string(),
            SourceInput::Files(vec![slot("b.json", "{\"id\":null,\"value\":20}\n")]),
        ),
    ]);

    let (report, outputs) = run(&plan, readers, &["out"]);

    assert_eq!(report.counters.ok_count, 2);
    assert_eq!(report.counters.dlq_count, 0);
    assert_eq!(report.counters.records_written, 2);
    assert_eq!(outputs["out"].lines().skip(1).count(), 2);
}

#[test]
fn attempt_reset_reuses_compiled_plan_with_fresh_success_membership() {
    let plan = compile(
        r#"
pipeline:
  name: success_identity_attempt_reset
nodes:
  - type: source
    name: src_a
    config:
      name: src_a
      type: csv
      path: a.csv
      schema:
        - { name: id, type: string }
        - { name: value, type: int }
  - type: source
    name: src_b
    config:
      name: src_b
      type: csv
      path: b.csv
      schema:
        - { name: id, type: string }
        - { name: value, type: int }
  - type: merge
    name: merged
    inputs: [src_a, src_b]
  - type: sink
    name: out
    input: merged
    config:
      name: out
      type: csv
      path: out.csv
      include_unmapped: true
"#,
    );

    for attempt in 1..=2 {
        let (report, outputs) = run(&plan, two_csv_readers(), &["out"]);
        assert_eq!(report.counters.ok_count, 2, "attempt {attempt}");
        assert_eq!(report.counters.records_written, 2, "attempt {attempt}");
        assert_eq!(
            outputs["out"].lines().skip(1).count(),
            2,
            "attempt {attempt}"
        );
    }
}

#[cfg(feature = "test-utils")]
fn fanout_plan(memory_limit: &str) -> CompiledPlan {
    let payload = "x".repeat(4 * 1024);
    let yaml = format!(
        r#"
pipeline:
  name: delivery_identity_spill
  memory: {{ limit: "{memory_limit}", backpressure: spill }}
nodes:
  - type: source
    name: src_a
    config:
      name: src_a
      type: csv
      path: a.csv
      schema:
        - {{ name: id, type: string }}
  - type: source
    name: src_b
    config:
      name: src_b
      type: csv
      path: b.csv
      schema:
        - {{ name: id, type: string }}
  - type: transform
    name: expand_a
    input: src_a
    config:
      cxl: |
        emit id = id
        emit payload = "".concat("{payload}")
  - type: transform
    name: expand_b
    input: src_b
    config:
      cxl: |
        emit id = id
        emit payload = "".concat("{payload}")
  - type: merge
    name: merged
    inputs: [expand_a, expand_b]
  - type: route
    name: fanout
    input: merged
    config:
      mode: inclusive
      conditions:
        audit: id != ""
        report: id != ""
      default: audit
  - type: sink
    name: audit
    input: fanout
    config:
      name: audit
      type: csv
      path: audit.csv
      include_unmapped: true
  - type: sink
    name: report
    input: fanout
    config:
      name: report
      type: csv
      path: report.csv
      include_unmapped: true
"#,
    );
    let mut config = parse_config(&yaml).expect("fanout fixture parses");
    resource_fixtures::add_csv_workspace(&mut config, &CompileContext::default());
    config
        .compile(&CompileContext::default())
        .expect("fanout fixture compiles")
}

#[cfg(feature = "test-utils")]
fn large_csv(prefix: &str) -> String {
    // Source queues carry only identity. Independent payload allocations are
    // created by the fused transforms to pressure downstream fan-out storage.
    let mut csv = String::from("id\n");
    for ordinal in 1..=48 {
        csv.push_str(&format!("{prefix}{ordinal}\n"));
    }
    csv
}

#[cfg(feature = "test-utils")]
fn large_readers(plan: &CompiledPlan) -> SourceReaders {
    resource_fixtures::predecoded_csv_readers(
        plan.config(),
        &CompileContext::default(),
        &[("src_a", &large_csv("a")), ("src_b", &large_csv("b"))],
    )
}

/// The ledger capacity the forced-spill fan-out run is held to: 80 KiB. The
/// run completes at 70,000 bytes (at 60,000 the CSV readers' 16 KiB
/// admissions fall short), and the same input with ample memory charges
/// 96,072 bytes at its peak. The limit the test ran under before capacity
/// existed, 64K plus the CSV writer workspace (196,608 bytes), lies above
/// that peak, so the capacity is taken inside the window, with margin to both
/// ends.
#[cfg(feature = "test-utils")]
const FANOUT_SPILL_CAPACITY: u64 = 80 * 1024;

#[cfg(feature = "test-utils")]
#[test]
fn deliveries_match_across_resident_and_forced_spill_fanout() {
    use memory_pressure::{assert_capacity_below_ample_peak, assert_spill_engaged};

    let old_limit = clinker_plan::config::utils::parse_memory_limit_bytes(
        fanout_plan("64K").config().pipeline.memory.limit.as_deref(),
    )
    .expect("parse the old limit");
    assert!(
        FANOUT_SPILL_CAPACITY <= old_limit,
        "the capacity never exceeds the limit the test ran under before capacity existed"
    );
    let plan = fanout_plan("1G");
    let resident = run(&plan, large_readers(&plan), &["audit", "report"]);
    let spilled = run_with(
        &plan,
        large_readers(&plan),
        &["audit", "report"],
        MemoryTestOverrides::default().with_ledger_capacity(FANOUT_SPILL_CAPACITY),
    );
    assert_spill_engaged(&spilled.0);
    assert_capacity_below_ample_peak(FANOUT_SPILL_CAPACITY, &resident.0);
    assert!(
        spilled.0.cumulative_spill_bytes > 0,
        "fanout must exercise spill"
    );

    let mut expected = (1..=48)
        .flat_map(|ordinal| {
            ["a", "b"].map(|prefix| format!("{prefix}{ordinal},{}", "x".repeat(4 * 1024)))
        })
        .collect::<Vec<_>>();
    expected.sort();

    for (label, (report, outputs)) in [("resident", resident), ("spilled", spilled)] {
        assert_eq!(report.counters.ok_count, 96, "{label}");
        assert_eq!(report.counters.records_written, 192, "{label}");
        assert_eq!(report.counters.dlq_count, 0, "{label}");
        assert_eq!(outputs["audit"].lines().skip(1).count(), 96, "{label}");
        assert_eq!(outputs["report"].lines().skip(1).count(), 96, "{label}");
        for output in ["audit", "report"] {
            assert_eq!(
                outputs[output].lines().next(),
                Some("id,payload"),
                "{label}"
            );
            let mut actual = outputs[output].lines().skip(1).collect::<Vec<_>>();
            actual.sort();
            assert_eq!(
                actual,
                expected.iter().map(String::as_str).collect::<Vec<_>>(),
                "{label} {output} preserves every source identity and complete payload"
            );
        }
    }
}

#[test]
fn deliveries_state_retains_row_and_terminal_consumer_identity() {
    let compact = |source: &str| source.split_whitespace().collect::<String>();
    let dispatch = compact(include_str!("../src/executor/dispatch/context.rs"));
    let streaming = compact(include_str!("../src/executor/streaming.rs"));
    let output = compact(include_str!("../src/executor/sink_dispatch.rs"));
    let correlation = compact(include_str!("../src/executor/correlation_dispatch.rs"));

    assert!(
        dispatch.contains("ok_deliveries:HashSet<crate::executor::stream_event::OutputDeliveryId>"),
        "ExecutorContext must retain typed per-consumer delivery evidence"
    );
    for (name, source) in [
        ("streaming", &streaming),
        ("buffered", &output),
        ("correlation", &correlation),
    ] {
        assert!(
            source.contains("OutputDeliveryId::new("),
            "{name} terminal success must record row plus consumer identity"
        );
    }
    assert!(
        correlation.contains("ifctx.ok_source_rows.insert(slot.row_num)"),
        "correlation success remains row-deduplicated after delivery evidence is recorded"
    );
}
