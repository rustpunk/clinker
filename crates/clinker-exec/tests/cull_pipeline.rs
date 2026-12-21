//! Cull node integration tests.
//!
//! Exercises the per-correlation-group record removal arm end-to-end against
//! in-memory CSV readers/writers: the group-level `drop_group_when`
//! predicate, the kept/removed split across the main and `removed_to`
//! producer-side ports, the unchanged (unwidened) schema on both ports,
//! bounded-memory spill under pressure, and idempotent re-run byte-equality.
//!
//! The memory-pressure tests hold their runs to a small ledger capacity under
//! an ample `memory.limit`, so the startup check judges a realistic limit.

#![cfg(feature = "test-utils")]

#[path = "common/pipeline_resource_fixtures.rs"]
mod resource_fixtures;

#[path = "common/memory_pressure.rs"]
mod memory_pressure;

use std::collections::HashMap;

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{
    ExecutionReport, MemoryTestOverrides, PipelineExecutor, PipelineRunParams,
};
use clinker_plan::config::{CompileContext, parse_config};

/// The two rendered output streams of a Cull run: the main port (`main`) and
/// the `removed_to` side-output port (`removed`), plus the run's cumulative
/// on-disk spill volume and its whole report.
#[derive(Debug)]
struct CullOutputs {
    main: String,
    removed: String,
    cumulative_spill_bytes: u64,
    dlq_count: u64,
    report: ExecutionReport,
}

/// Run a single-source → cull → (main output + audit output) pipeline over
/// `csv_input`, returning both rendered output streams. Panics on run failure;
/// use [`run_cull_result`] when the run is expected to error.
fn run_cull(yaml: &str, csv_input: &str) -> CullOutputs {
    run_cull_result(yaml, csv_input, false).expect("cull run")
}

/// Result-returning variant of [`run_cull`]: surfaces the run error instead of
/// panicking, so a test can assert on a typed [`clinker_plan::error::PipelineError`]
/// (for example the drop-decision memory-budget gate). Pressure cases decode
/// during setup so CSV admission cannot preempt the Cull-specific refusal.
fn run_cull_result(
    yaml: &str,
    csv_input: &str,
    predecoded: bool,
) -> Result<CullOutputs, clinker_plan::error::PipelineError> {
    run_cull_with(yaml, csv_input, predecoded, MemoryTestOverrides::default())
}

/// [`run_cull_result`] with the given test memory figures.
fn run_cull_with(
    yaml: &str,
    csv_input: &str,
    predecoded: bool,
    memory_test: MemoryTestOverrides,
) -> Result<CullOutputs, clinker_plan::error::PipelineError> {
    let config = parse_config(yaml).expect("fixture pipeline must parse");
    let plan = config
        .compile(&CompileContext::default())
        .expect("fixture pipeline must compile");

    let primary = config.source_configs().next().unwrap().name.clone();
    let source = if predecoded {
        resource_fixtures::predecoded_csv_source(
            &config,
            &CompileContext::default(),
            &primary,
            &[("test.csv", csv_input)],
        )
    } else {
        clinker_exec::executor::single_file_reader(
            "test.csv",
            Box::new(std::io::Cursor::new(csv_input.as_bytes().to_vec())),
        )
    };
    let readers = HashMap::from([(primary, source)]);

    let main_buf = SharedBuffer::new();
    let removed_buf = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([
        (
            "out".to_string(),
            Box::new(main_buf.clone()) as Box<dyn std::io::Write + Send>,
        ),
        (
            "audit".to_string(),
            Box::new(removed_buf.clone()) as Box<dyn std::io::Write + Send>,
        ),
    ]);

    let params = PipelineRunParams {
        execution_id: "cull-test".to_string(),
        batch_id: "cull-test".to_string(),
        pipeline_vars: indexmap::IndexMap::new(),
        shutdown_token: None,
        memory_test,
        ..Default::default()
    };
    let report = PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)?;
    Ok(CullOutputs {
        main: main_buf.as_string(),
        removed: removed_buf.as_string(),
        cumulative_spill_bytes: report.cumulative_spill_bytes,
        dlq_count: report.counters.dlq_count,
        report,
    })
}

/// Group-error cull: per account, a group containing any row whose status is
/// `error` is removed (routed to the audit side output); clean groups flow to
/// the main output. `sum(if status == 'error' then 1 else 0) > 0` is the
/// group-level "any row is an error" predicate — CXL's bare aggregates are
/// `sum/count/min/max/avg/collect`, so the disjunction is expressed via a
/// summed indicator rather than a non-existent bare `any()`.
const ERROR_CULL_PIPELINE: &str = r#"
pipeline:
  name: cull_errors
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - { name: account, type: string }
        - { name: amount, type: int }
        - { name: status, type: string }
  - type: cull
    name: drop_bad
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: drop_error_groups
          drop_group_when: "sum(if status == 'error' then 1 else 0) > 0"
  - type: sink
    name: out
    input: drop_bad
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_bad.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#;

/// Whole-input Cull: `partition_by: []` is the degenerate correlation key, so
/// every record keys to the same empty tuple and `drop_group_when` decides the
/// entire input at once — keep everything or remove everything.
const WHOLE_INPUT_CULL_PIPELINE: &str = r#"
pipeline:
  name: cull_whole_input
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - { name: account, type: string }
        - { name: amount, type: int }
        - { name: status, type: string }
  - type: cull
    name: drop_bad
    input: events
    config:
      partition_by: []
      removed_to: removed
      rules:
        - name: drop_any_error
          drop_group_when: "sum(if status == 'error' then 1 else 0) > 0"
  - type: sink
    name: out
    input: drop_bad
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_bad.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#;

#[test]
fn empty_partition_by_decides_the_whole_input() {
    // `partition_by: []` applies the removal rule across the entire dataset. It
    // is a supported configuration, not a malformed one — a bind-time arity
    // rule would delete the capability, so this pins the runtime behaviour end
    // to end rather than only the compile.
    //
    // The same input under `partition_by: [account]` removes only account A
    // (see `error_group_routed_to_removed_clean_group_to_main`). Under
    // whole-input grouping the one error row condemns every record, including
    // account B's — which is exactly what distinguishes the two shapes.
    let csv = "account,amount,status\n\
               A,100,ok\n\
               A,200,error\n\
               B,300,ok\n\
               B,400,ok\n";
    let out = run_cull(WHOLE_INPUT_CULL_PIPELINE, csv);

    assert_eq!(out.dlq_count, 0, "removed rows are not DLQ entries");

    let main_data: Vec<&str> = out.main.lines().skip(1).filter(|l| !l.is_empty()).collect();
    assert!(
        main_data.is_empty(),
        "one whole-input group carrying an error routes every record away from main: {}",
        out.main
    );
    let removed_data: Vec<&str> = out
        .removed
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .collect();
    assert_eq!(
        removed_data,
        vec!["A,100,ok", "A,200,error", "B,300,ok", "B,400,ok"],
        "every record of the single whole-input group is removed: {}",
        out.removed
    );
}

#[test]
fn error_group_routed_to_removed_clean_group_to_main() {
    // Account A has one `error` row → the whole A group is removed. Account B
    // is clean → it flows to the main output.
    let csv = "account,amount,status\n\
               A,100,ok\n\
               A,200,error\n\
               B,300,ok\n\
               B,400,ok\n";
    let out = run_cull(ERROR_CULL_PIPELINE, csv);

    assert_eq!(out.dlq_count, 0, "removed rows are not DLQ entries");

    // Main output: only account B's two rows, none of A's.
    let main_data: Vec<&str> = out.main.lines().skip(1).filter(|l| !l.is_empty()).collect();
    assert_eq!(
        main_data.len(),
        2,
        "main carries B's two rows: {}",
        out.main
    );
    assert!(out.main.contains("B,300,ok"));
    assert!(out.main.contains("B,400,ok"));
    assert!(
        !out.main.contains("A,"),
        "the error group must not reach the main output: {}",
        out.main
    );

    // Removed output: both of account A's rows (including the clean one — the
    // WHOLE group is removed when the predicate holds).
    let removed_data: Vec<&str> = out
        .removed
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .collect();
    assert_eq!(
        removed_data.len(),
        2,
        "removed carries both of A's rows: {}",
        out.removed
    );
    assert!(out.removed.contains("A,100,ok"));
    assert!(out.removed.contains("A,200,error"));
    assert!(
        !out.removed.contains("B,"),
        "clean group B must not reach the removed output: {}",
        out.removed
    );
}

#[test]
fn no_trigger_all_to_main_removed_empty() {
    // No group contains an error → every row flows to the main output and the
    // removed side output gets only a header (no data rows).
    let csv = "account,amount,status\n\
               A,100,ok\n\
               B,200,ok\n";
    let out = run_cull(ERROR_CULL_PIPELINE, csv);

    assert_eq!(out.dlq_count, 0);
    let main_data: Vec<&str> = out.main.lines().skip(1).filter(|l| !l.is_empty()).collect();
    assert_eq!(main_data.len(), 2, "all rows flow to main: {}", out.main);
    let removed_data: Vec<&str> = out
        .removed
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .collect();
    assert!(
        removed_data.is_empty(),
        "no group removed, so the removed output carries no data rows: {}",
        out.removed
    );
}

#[test]
fn removed_port_carries_unwidened_schema() {
    // Cull does not widen: the removed output's columns are exactly the input
    // columns (account, amount, status) — no `$meta.*` or other engine
    // column leaks onto either port.
    let csv = "account,amount,status\n\
               A,100,error\n";
    let out = run_cull(ERROR_CULL_PIPELINE, csv);

    let removed_header = out.removed.lines().next().unwrap_or("");
    assert_eq!(
        removed_header, "account,amount,status",
        "the removed port carries the unchanged input schema: {removed_header:?}"
    );
    assert!(
        !out.removed.contains("$"),
        "no engine-stamped column may leak onto the removed port: {}",
        out.removed
    );
}

/// The single-rule error cull with a trailing `#` line-comment on its
/// `drop_group_when`. Comments run to end-of-line and were once rejected at
/// compile time; each rule is now parsed independently, so the comment is
/// scoped to its own rule. Behaviour must match [`ERROR_CULL_PIPELINE`]
/// exactly — the comment is inert.
const ERROR_CULL_PIPELINE_COMMENTED: &str = r#"
pipeline:
  name: cull_errors
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - { name: account, type: string }
        - { name: amount, type: int }
        - { name: status, type: string }
  - type: cull
    name: drop_bad
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: drop_error_groups
          drop_group_when: "sum(if status == 'error' then 1 else 0) > 0  # any error row in the group"
  - type: sink
    name: out
    input: drop_bad
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_bad.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#;

#[test]
fn comment_in_predicate_behaves_identically() {
    // A `#`-commented predicate produces output byte-identical to the same
    // predicate without the comment — the comment affects only source text,
    // never the compiled decision.
    let csv = "account,amount,status\n\
               A,100,ok\n\
               A,200,error\n\
               B,300,ok\n\
               B,400,ok\n";
    let plain = run_cull(ERROR_CULL_PIPELINE, csv);
    let commented = run_cull(ERROR_CULL_PIPELINE_COMMENTED, csv);

    assert_eq!(
        commented.main, plain.main,
        "commented predicate must yield the same main output"
    );
    assert_eq!(
        commented.removed, plain.removed,
        "commented predicate must yield the same removed output"
    );
    assert_eq!(commented.dlq_count, plain.dlq_count);
    // Sanity: the shared expectation is that account A (one error row) is
    // removed and account B flows to main.
    assert!(commented.main.contains("B,300,ok"));
    assert!(!commented.main.contains("A,"));
    assert!(commented.removed.contains("A,100,ok"));
    assert!(commented.removed.contains("A,200,error"));
}

/// A two-rule cull where one rule's predicate carries a trailing `#`
/// comment. The rules OR-combine: a group is removed if it holds an error
/// row (commented rule) OR its summed amount exceeds a threshold (plain
/// rule). Each rule contributes independently.
const MULTI_RULE_COMMENTED_PIPELINE: &str = r#"
pipeline:
  name: cull_multi_rule
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - { name: account, type: string }
        - { name: amount, type: int }
        - { name: status, type: string }
  - type: cull
    name: drop_bad
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: drop_error_groups
          drop_group_when: "sum(if status == 'error' then 1 else 0) > 0  # any error row"
        - name: drop_big_groups
          drop_group_when: "sum(amount) > 500"
  - type: sink
    name: out
    input: drop_bad
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_bad.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#;

#[test]
fn multi_rule_one_commented_or_combines() {
    // A: has an error row -> removed by the commented rule (sum amount 300,
    //    below the 500 threshold, so only the error rule fires).
    // B: clean, summed amount 900 > 500 -> removed by the plain rule.
    // C: clean, summed amount 100 -> kept (neither rule fires).
    let csv = "account,amount,status\n\
               A,100,ok\n\
               A,200,error\n\
               B,500,ok\n\
               B,400,ok\n\
               C,100,ok\n";
    let out = run_cull(MULTI_RULE_COMMENTED_PIPELINE, csv);

    assert_eq!(out.dlq_count, 0);

    // Only account C survives to the main output.
    let main_data: Vec<&str> = out.main.lines().skip(1).filter(|l| !l.is_empty()).collect();
    assert_eq!(main_data, vec!["C,100,ok"], "main output: {}", out.main);

    // A (error rule) and B (threshold rule) are both removed — four rows.
    let mut removed_data: Vec<&str> = out
        .removed
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .collect();
    removed_data.sort_unstable();
    assert_eq!(
        removed_data,
        vec!["A,100,ok", "A,200,error", "B,400,ok", "B,500,ok"],
        "removed output: {}",
        out.removed
    );
}

/// Count-threshold cull parameterized on the memory limit, with the `spill`
/// backpressure policy; a pressure run holds it to a small ledger capacity so
/// it takes the disk path. A group is removed when it holds more than 100
/// rows.
fn count_cull_pipeline(memory_limit: &str) -> String {
    format!(
        r#"
pipeline:
  name: cull_count_spill
  memory: {{ limit: "{memory_limit}", backpressure: spill }}
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - {{ name: account, type: string }}
        - {{ name: seq, type: int }}
        - {{ name: payload, type: string }}
  - type: cull
    name: drop_big
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: drop_large_groups
          drop_group_when: "count(*) > 100"
  - type: sink
    name: out
    input: drop_big
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_big.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#
    )
}

/// Build a wide input: `small_groups` accounts with a handful of rows each,
/// plus one "big" account with `big_rows` rows that trips the `count(*) > 100`
/// removal predicate.
fn count_input(small_groups: usize, big_rows: usize) -> String {
    let mut csv = String::from("account,seq,payload\n");
    for g in 0..small_groups {
        for r in 0..3 {
            csv.push_str(&format!("small-{g:05},{r},x\n"));
        }
    }
    for r in 0..big_rows {
        csv.push_str(&format!("BIG,{r},x\n"));
    }
    csv
}

/// The ledger capacity the Cull pressure run is held to: 448 KiB.
///
/// The test ran under `memory.limit: 512K` (524,288 bytes) before capacity
/// existed, which is above what the same input charges with ample memory
/// (462,600 bytes at its peak), so that figure could not force a spill on
/// its own. 448 KiB lies below that peak and above what cannot spill: the
/// 306,000-byte input scan plus the drop-decision state, which fails with
/// E310 naming the decision state at 295,000 bytes and fits at 300,000.
const CULL_PRESSURE_CAPACITY: u64 = 448 * 1024;

#[test]
fn cull_spills_under_memory_pressure() {
    use memory_pressure::{assert_capacity_below_ample_peak, assert_spill_engaged};

    // Many small groups plus one big group (150 rows) that trips the
    // `count(*) > 100` removal predicate. The capacity admits the exact
    // 306,000-byte spill-backed input scan while leaving little enough
    // headroom that the cross-group resident peak evicts small groups to disk.
    // Every single group — including the big one — still fits the finalize
    // reload (so this is the spill success path, not the fail-loud
    // single-giant-group case). The output must be byte-identical to the same
    // input run with an ample budget (spill is a memory strategy, never a data
    // transform) AND the run must report on-disk spill volume.
    let csv = count_input(200, 150);

    let spilled = run_cull_with(
        &count_cull_pipeline("512M"),
        &csv,
        false,
        MemoryTestOverrides::default().with_ledger_capacity(CULL_PRESSURE_CAPACITY),
    )
    .expect("cull run");
    let in_memory = run_cull(&count_cull_pipeline("512M"), &csv);
    assert_spill_engaged(&spilled.report);
    assert_capacity_below_ample_peak(CULL_PRESSURE_CAPACITY, &in_memory.report);

    assert_eq!(spilled.dlq_count, 0, "spilling run produces no DLQ entries");
    assert!(
        spilled.cumulative_spill_bytes > 0,
        "the calibrated budget must force the disk spill path"
    );
    assert_eq!(
        in_memory.cumulative_spill_bytes, 0,
        "the 512M budget keeps everything in memory"
    );

    // Spill is transparent: identical split regardless of budget. Compare
    // sorted line sets so any reordering across the spill round-trip is caught.
    let mut spilled_main: Vec<&str> = spilled.main.lines().collect();
    let mut memory_main: Vec<&str> = in_memory.main.lines().collect();
    spilled_main.sort_unstable();
    memory_main.sort_unstable();
    assert_eq!(
        spilled_main, memory_main,
        "spilled main output must match the in-memory run"
    );

    let mut spilled_removed: Vec<&str> = spilled.removed.lines().collect();
    let mut memory_removed: Vec<&str> = in_memory.removed.lines().collect();
    spilled_removed.sort_unstable();
    memory_removed.sort_unstable();
    assert_eq!(
        spilled_removed, memory_removed,
        "spilled removed output must match the in-memory run"
    );

    // The BIG group (150 rows > 100) is removed; the 200 small groups (3 rows
    // each = 600 rows) survive to the main output.
    let main_data = spilled
        .main
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .count();
    assert_eq!(main_data, 600, "all 600 small-group rows survive to main");
    let removed_data = spilled
        .removed
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .count();
    assert_eq!(removed_data, 150, "the 150-row BIG group is removed");
    assert!(
        !spilled.main.contains("BIG,"),
        "the removed BIG group must not reach the main output"
    );
}

/// Build `groups` single-row partition groups: a huge partition cardinality
/// over tiny raw records. The raw-record buffer stays small per group (one row
/// each) and spills freely under a small budget, isolating the
/// O(groups) drop-decision aggregate as the state under test.
fn distinct_group_input(groups: usize) -> String {
    let mut csv = String::from("account\n");
    for g in 0..groups {
        csv.push_str(&format!("acct-{g:06}\n"));
    }
    csv
}

/// One-column variant makes the input's exact scan charge deterministic while
/// isolating the additional O(groups) decision state built beside it.
fn decision_state_cull_pipeline(memory_limit: &str) -> String {
    format!(
        r#"
pipeline:
  name: cull_decision_state
  memory: {{ limit: "{memory_limit}", backpressure: spill }}
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - {{ name: account, type: string }}
  - type: cull
    name: drop_big
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: drop_large_groups
          drop_group_when: "count(*) > 100"
  - type: sink
    name: out
    input: drop_big
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_big.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#
    )
}

#[test]
fn cull_decision_state_fails_loud_when_group_cardinality_exceeds_budget() {
    // 20_000 single-row groups. The run is held to 5 MiB of ledger capacity
    // under an ample `memory.limit`. 5 MiB admits the input's exact
    // 4,320,000-byte scan materialization, but not that input plus the
    // additional O(distinct groups) drop-decision aggregate. The decision
    // state runs in-memory and can neither spill nor back-pressure, so the
    // combined overrun must surface a typed memory-budget error naming that
    // state — not an OOM crash or truncated result. (`count(*) > 100` never
    // fires for one-row groups.)
    let csv = distinct_group_input(20_000);
    let err = run_cull_with(
        &decision_state_cull_pipeline("512M"),
        &csv,
        true,
        MemoryTestOverrides::default().with_ledger_capacity(5 * 1024 * 1024),
    )
    .expect_err("an O(groups) decision state above the budget must fail loud");
    match &err {
        clinker_plan::error::PipelineError::MemoryBudgetExceeded { report } => {
            assert_eq!(
                report.requester,
                Some(clinker_plan::runtime_error::ConsumerLabel {
                    node: "drop_big".to_string(),
                    surface: clinker_plan::runtime_error::MemorySurface::DecisionState,
                }),
                "the error must name the Cull node and its drop-decision state, not the raw \
                 buffer",
            );
            assert!(
                report.charged_bytes + report.requested_bytes > report.limit.bytes(),
                "reported use ({} charged + {} requested) must exceed the limit ({})",
                report.charged_bytes,
                report.requested_bytes,
                report.limit.bytes()
            );
            assert!(
                report.reclaim.is_some(),
                "Cull decision-state refusal must attempt a walk reclaim round before failing: {report:?}",
            );
            let rendered = err.to_string();
            assert!(
                !rendered.contains("reclaim: none attempted"),
                "E310 message must not say reclaim was skipped:\n{rendered}",
            );
        }
        other => panic!("expected MemoryBudgetExceeded for the decision state; got {other:?}"),
    }
}

/// Build one partition group of `rows` records, each carrying a fixed-width
/// payload in `account` so the single group's buffered footprint is large and
/// predictable. The inverse shape of [`distinct_group_input`]: tiny group
/// cardinality, one very large group.
fn single_giant_group_input(rows: usize) -> String {
    let payload = "x".repeat(1024);
    let mut csv = String::from("account,seq,payload\n");
    for r in 0..rows {
        csv.push_str(&format!("BIG,{r},{payload}\n"));
    }
    csv
}

#[test]
fn cull_giant_group_exceeds_budget_fails_loud() {
    // One correlation group larger than the finalize budget. `drop_group_when`
    // is evaluated against the whole group at once, so ingest-time spilling
    // bounds the resident peak but the finalize reload still needs the group
    // whole — there is no in-budget representation, and the run must fail
    // loud rather than OOM.
    //
    // The failure must arrive as the STANDARD memory diagnostic. Group
    // cardinality here is 1, so the O(groups) drop-decision state is trivially
    // small and cannot be what trips: this isolates the single-giant-group
    // reload gate. An internal error would misreport an ordinary configured-
    // limit overrun as an engine invariant violation.
    let csv = single_giant_group_input(2_000);
    // 1 MiB of ledger capacity, under an ample `memory.limit`, admits the
    // input's exact 816,000-byte fixed-width scan, but the Cull buffer's
    // heap-aware accounting includes the repeated 1 KiB payload and rejects
    // the complete group on reload.
    let err = run_cull_with(
        &count_cull_pipeline("512M"),
        &csv,
        true,
        MemoryTestOverrides::default().with_ledger_capacity(1024 * 1024),
    )
    .expect_err("a single group larger than the budget must fail loud, not OOM");

    match &err {
        clinker_plan::error::PipelineError::MemoryBudgetExceeded { report } => {
            // Distinguishable from the sibling decision-state overrun, which
            // shares the E310 code but reports a different surface.
            assert_eq!(
                report.requester,
                Some(clinker_plan::runtime_error::ConsumerLabel {
                    node: "drop_big".to_string(),
                    surface: clinker_plan::runtime_error::MemorySurface::CullGroups,
                }),
                "the diagnostic must name the Cull node and its held group rows"
            );
            assert!(
                report.oversized && report.requested_bytes > report.limit.bytes(),
                "the reported group footprint ({}) must exceed the budget ({})",
                report.requested_bytes,
                report.limit.bytes()
            );
            // Names the offending group by the Source and row number of its
            // first row, the numbering the dead-letter output uses, without
            // printing its key.
            assert_eq!(
                report.group_first_row,
                Some(clinker_plan::runtime_error::RowPosition {
                    source: "events".to_string(),
                    row: 1,
                }),
                "the diagnostic must identify the offending group"
            );
        }
        other => panic!(
            "a giant correlation group is a memory-budget condition and must surface E310, \
             not an internal error; got {other:?}"
        ),
    }

    let rendered = err.to_string();
    assert!(
        rendered.starts_with("E310 \"drop_big\":"),
        "the rendered diagnostic must lead with the E310 code and the node: {rendered}"
    );
    assert!(
        !rendered.contains("internal error"),
        "a configured-limit overrun must never read as an engine bug: {rendered}"
    );
    assert!(
        rendered.contains("\n  group: the one whose first row is row 1 of source \"events\"\n"),
        "the rendered diagnostic must name the group by its first row: {rendered}"
    );
    assert!(
        !rendered.contains("BIG"),
        "the group's key is a record value and must not be printed: {rendered}"
    );
    assert!(
        rendered.contains("see \"Rows held for Cull groups\" in clinker explain --code E310"),
        "the diagnostic must route to the remedy for a Cull group: {rendered}"
    );

    // The remedy the report routes to explains why one group must fit and
    // offers only fixes whose consequence it states.
    let page = clinker_plan::plan::explain_provenance::explain_code("E310")
        .expect("the E310 page is registered")
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    let remedy = &page[page
        .find("#### Rows held for Cull groups")
        .expect("the page covers Cull groups")..];
    let remedy = &remedy[..remedy[5..].find("#### ").map_or(remedy.len(), |at| at + 5)];
    assert!(
        remedy.contains("drop_group_when"),
        "the remedy must explain why one group must fit the budget: {remedy}"
    );
    assert!(
        remedy.contains("memory.limit")
            && remedy.contains("only fix that leaves your output unchanged"),
        "the remedy must name raising the budget as the one output-preserving fix: {remedy}"
    );
    // The column-dropping remedy is offered, so it must carry its
    // consequence: this node writes every input column through, so dropped
    // columns leave the written output as well.
    assert!(
        remedy.contains("upstream Transform") && remedy.contains("leave the output too"),
        "offering the column-drop remedy requires disclosing that it changes which columns \
         are written: {remedy}"
    );
    // This pipeline's rule is `count(*) > 100`. Splitting `account` across a
    // finer key drops each per-group count below the threshold, so the run
    // would succeed and stop removing accounts it should remove. The engine
    // must never suggest that.
    assert!(
        !remedy.contains("add a finer `partition_by`"),
        "the remediation must not recommend narrowing partition_by: {remedy}"
    );
    assert!(
        remedy.contains("Narrowing `partition_by`")
            && remedy.contains("changes which rows are removed"),
        "the remedy must warn that narrowing partition_by changes the result set: {remedy}"
    );
}

#[test]
fn idempotent_rerun_is_byte_stable() {
    // Re-running Cull over its own main output must be a fixed point: the main
    // output of run 1 contains only kept groups, none of which trip the
    // removal predicate, so run 2 keeps all of them and removes nothing.
    let csv = "account,amount,status\n\
               A,100,ok\n\
               A,200,error\n\
               B,300,ok\n";
    let first = run_cull(ERROR_CULL_PIPELINE, csv);
    // Feed the first run's main output back in.
    let second = run_cull(ERROR_CULL_PIPELINE, &first.main);
    assert_eq!(
        second.main, first.main,
        "re-running over kept groups is a fixed point: {} vs {}",
        first.main, second.main
    );
    let second_removed: Vec<&str> = second
        .removed
        .lines()
        .skip(1)
        .filter(|l| !l.is_empty())
        .collect();
    assert!(
        second_removed.is_empty(),
        "no group is removed on the second pass: {}",
        second.removed
    );
}

/// A Cull whose `drop_group_when` uses ordered comparisons over non-numeric
/// and nullable aggregates: a string `max(name) > 'M'`, a date
/// `max(hired) >= '2020-01-01'`, and a group whose comparison operand is null.
/// These exercise the aggregate residual evaluator's ordered comparison over
/// String / Date / Null operands — the path that previously hard-errored.
const TYPED_COMPARE_PIPELINE: &str = r#"
pipeline:
  name: cull_typed_compare
error_handling:
  strategy: continue
nodes:
  - type: source
    name: people
    config:
      name: people
      type: csv
      path: test.csv
      schema:
        - { name: team, type: string }
        - { name: name, type: string }
        - { name: hired, type: { nullable: date } }
  - type: cull
    name: drop_recent_or_late
    input: people
    config:
      partition_by: [team]
      removed_to: removed
      rules:
        # String ordering: a team whose lexically-greatest name sorts after 'M'.
        - name: late_alphabet
          drop_group_when: "max(name) > 'M'"
        # Date ordering: a team whose most recent hire is in 2020 or later.
        # `#YYYY-MM-DD#` is the CXL date-literal syntax, so both sides of the
        # comparison are Dates (a string literal would be a type error).
        - name: recent_hire
          drop_group_when: "max(hired) >= #2020-01-01#"
  - type: sink
    name: out
    input: drop_recent_or_late
    config:
      name: out
      type: csv
      path: out.csv
  - type: sink
    name: audit
    input: drop_recent_or_late.removed
    config:
      name: audit
      type: csv
      path: audit.csv
"#;

#[test]
fn ordered_comparison_over_string_date_and_null_operands() {
    // team alpha: names Alice/Bob (max 'Bob' < 'M'), hires 2018/2019 (max
    // < 2020) → kept. team zeta: name Zoe (> 'M') → removed by the string
    // rule. team gamma: name Ann (< 'M') but hire 2021 (>= 2020) → removed by
    // the date rule. team nullteam: a single row whose date is empty (null);
    // `max(hired)` over the group is null, so `max(hired) >= '2020-01-01'`
    // compares against null → false (three-valued), and `max(name) = 'Kit'`
    // < 'M' → false, so the group is KEPT (a null aggregate operand must not
    // hard-error and must not remove the group).
    let csv = "team,name,hired\n\
               alpha,Alice,2018-03-01\n\
               alpha,Bob,2019-06-01\n\
               zeta,Zoe,2017-01-01\n\
               gamma,Ann,2021-09-01\n\
               nullteam,Kit,\n";
    let out = run_cull(TYPED_COMPARE_PIPELINE, csv);

    assert_eq!(
        out.dlq_count, 0,
        "no null/typed comparison may DLQ or error"
    );

    // alpha and nullteam kept; zeta and gamma removed.
    assert!(out.main.contains("alpha,Alice"), "alpha kept: {}", out.main);
    assert!(
        out.main.contains("nullteam,Kit"),
        "the null-aggregate group is kept, not errored: {}",
        out.main
    );
    assert!(
        !out.main.contains("zeta,") && !out.main.contains("gamma,"),
        "removed groups must not reach main: {}",
        out.main
    );
    assert!(
        out.removed.contains("zeta,Zoe"),
        "zeta removed by the string `max(name) > 'M'` rule: {}",
        out.removed
    );
    assert!(
        out.removed.contains("gamma,Ann"),
        "gamma removed by the date `max(hired) >= '2020-01-01'` rule: {}",
        out.removed
    );
    assert!(
        !out.removed.contains("nullteam,"),
        "the null-aggregate group must not be removed: {}",
        out.removed
    );
}

/// A Cull partitioned on a JSON column that carries BOTH empty-string and null
/// values. The dispatch buffer and the decision aggregate must key these as
/// two distinct groups (not collapse both to null), and each group must get
/// its own deterministic decision. JSON is used because a CSV empty cell is an
/// empty string, never a true null — JSON distinguishes `""` from `null`.
const EMPTY_NULL_PARTITION_PIPELINE: &str = r#"
pipeline:
  name: cull_empty_null_partition
error_handling:
  strategy: continue
nodes:
  - type: source
    name: rows
    config:
      name: rows
      type: json
      path: test.json
      schema:
        - { name: account, type: { nullable: string } }
        - { name: status, type: string }
  - type: cull
    name: drop_errors
    input: rows
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: any_error
          drop_group_when: "sum(if status == 'error' then 1 else 0) > 0"
  - type: sink
    name: out
    input: drop_errors
    config:
      name: out
      type: json
      path: out.json
  - type: sink
    name: audit
    input: drop_errors.removed
    config:
      name: audit
      type: json
      path: audit.json
"#;

#[test]
fn empty_string_and_null_partitions_are_distinct_deterministic_groups() {
    // Three distinct partition groups:
    //   account=""    → one row, status=error      → REMOVED
    //   account=null  → one row, status=ok          → KEPT
    //   account="A"   → one row, status=ok          → KEPT
    // The empty-string and null groups MUST be treated separately: collapsing
    // them (the divergence bug) would route both by one nondeterministic
    // decision. Their decisions here differ, so a wrong merge is observable.
    let json = r#"[
        {"account": "", "status": "error"},
        {"account": null, "status": "ok"},
        {"account": "A", "status": "ok"}
    ]"#;

    let config = parse_config(EMPTY_NULL_PARTITION_PIPELINE).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let readers: clinker_exec::executor::SourceReaders = HashMap::from([(
        "rows".to_string(),
        clinker_exec::executor::single_file_reader(
            "test.json",
            Box::new(std::io::Cursor::new(json.as_bytes().to_vec())),
        ),
    )]);
    let main_buf = SharedBuffer::new();
    let removed_buf = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([
        (
            "out".to_string(),
            Box::new(main_buf.clone()) as Box<dyn std::io::Write + Send>,
        ),
        (
            "audit".to_string(),
            Box::new(removed_buf.clone()) as Box<dyn std::io::Write + Send>,
        ),
    ]);
    let params = PipelineRunParams {
        execution_id: "cull-empty-null".to_string(),
        batch_id: "cull-empty-null".to_string(),
        pipeline_vars: indexmap::IndexMap::new(),
        shutdown_token: None,
        ..Default::default()
    };
    let report = PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .expect("empty/null partition cull run");
    assert_eq!(report.counters.dlq_count, 0, "no DLQ entries");

    let main = main_buf.as_string();
    let removed = removed_buf.as_string();

    // The null and "A" groups are kept; the empty-string group is removed.
    // The empty-string error row must NOT leak into main (which the
    // empty↔null merge bug could cause by routing the merged group as "keep").
    assert!(
        removed.contains("\"error\""),
        "the empty-string group (status=error) must be removed: removed={removed}"
    );
    assert!(
        !main.contains("\"error\""),
        "the error row must not reach main: main={main}"
    );
    // The null and "A" groups (both ok) are kept. Two kept rows total.
    let ok_count = main.matches("\"ok\"").count();
    assert_eq!(
        ok_count, 2,
        "the null-account and \"A\" groups are both kept: main={main}"
    );
}

/// A single downstream node that draws from BOTH Cull ports must receive the
/// union of kept + removed records. Here a Merge consumes `drop_bad`
/// (main/kept) and `drop_bad.removed` (side/removed); the merged output must
/// contain every input row exactly once. Before the per-successor
/// accumulation fix, the second port's admission overwrote the first's, losing
/// one port's records.
const BOTH_PORTS_TO_ONE_SUCCESSOR_PIPELINE: &str = r#"
pipeline:
  name: cull_both_ports_one_successor
error_handling:
  strategy: continue
nodes:
  - type: source
    name: events
    config:
      name: events
      type: csv
      path: test.csv
      schema:
        - { name: account, type: string }
        - { name: status, type: string }
  - type: cull
    name: drop_bad
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: any_error
          drop_group_when: "sum(if status == 'error' then 1 else 0) > 0"
  - type: merge
    name: recombined
    inputs: [drop_bad, drop_bad.removed]
  - type: sink
    name: out
    input: recombined
    config:
      name: out
      type: csv
      path: out.csv
"#;

#[test]
fn one_successor_drawing_both_ports_receives_the_union() {
    // Account A has an error → removed; account B is clean → kept. A Merge
    // draws both Cull ports, so its output must carry all FOUR rows (both of
    // A's removed rows + both of B's kept rows), each exactly once.
    let csv = "account,status\n\
               A,ok\n\
               A,error\n\
               B,ok\n\
               B,ok\n";
    let config = parse_config(BOTH_PORTS_TO_ONE_SUCCESSOR_PIPELINE).expect("parse");
    let plan = config.compile(&CompileContext::default()).expect("compile");
    let readers: clinker_exec::executor::SourceReaders = HashMap::from([(
        "events".to_string(),
        clinker_exec::executor::single_file_reader(
            "test.csv",
            Box::new(std::io::Cursor::new(csv.as_bytes().to_vec())),
        ),
    )]);
    let out_buf = SharedBuffer::new();
    let writers: HashMap<String, Box<dyn std::io::Write + Send>> = HashMap::from([(
        "out".to_string(),
        Box::new(out_buf.clone()) as Box<dyn std::io::Write + Send>,
    )]);
    let params = PipelineRunParams {
        execution_id: "cull-both-ports".to_string(),
        batch_id: "cull-both-ports".to_string(),
        pipeline_vars: indexmap::IndexMap::new(),
        shutdown_token: None,
        ..Default::default()
    };
    let report = PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .expect("both-ports merge run");
    assert_eq!(report.counters.dlq_count, 0, "no DLQ entries");

    let out = out_buf.as_string();
    let data: Vec<&str> = out.lines().skip(1).filter(|l| !l.is_empty()).collect();
    assert_eq!(
        data.len(),
        4,
        "the Merge of both Cull ports must carry all four rows (2 removed + 2 kept), \
         not lose one port to an overwrite: {out}"
    );
    // Both A's (removed-port) rows AND both B's (main-port) rows are present.
    assert_eq!(
        out.matches("A,").count(),
        2,
        "both removed-port rows (account A) survive: {out}"
    );
    assert_eq!(
        out.matches("B,").count(),
        2,
        "both main-port rows (account B) survive: {out}"
    );
}
