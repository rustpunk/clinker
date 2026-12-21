//! Cull decision-state checks reclaim other walk-owned state before refusing.

#![cfg(feature = "test-utils")]

#[path = "common/memory_pressure.rs"]
mod memory_pressure;

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{
    ExecutionReport, MemoryTestOverrides, PipelineExecutor, PipelineRunParams,
};
use clinker_plan::config::{CompileContext, PipelineConfig};
use memory_pressure::assert_spill_engaged;
use std::collections::HashMap;
use std::io::Write;

const CULL_RECLAIM_YAML: &str = r#"
pipeline:
  name: cull_decision_reclaim
  memory: { limit: "512M", backpressure: spill }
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
        - { name: account, type: string }
  - type: source
    name: others
    config:
      name: others
      type: csv
      path: others.csv
      dlq_granularity: document
      schema:
        - { name: id, type: string }
        - { name: payload, type: string }
  - type: cull
    name: drop_big
    input: events
    config:
      partition_by: [account]
      removed_to: removed
      rules:
        - name: drop_large_groups
          drop_group_when: "count(*) > 1"
  - type: sink
    name: out
    input: drop_big
    config: { name: out, type: csv, path: out.csv }
  - type: sink
    name: audit
    input: drop_big.removed
    config: { name: audit, type: csv, path: audit.csv }
  - type: sink
    name: out_others
    input: others
    config: { name: out_others, type: csv, path: out_others.csv }
"#;

const DISTINCT_GROUPS: usize = 8_000;
const OTHER_ROWS: usize = 1_500;
const OUTPUTS: [&str; 3] = ["out", "audit", "out_others"];

fn events_csv() -> String {
    let mut csv = String::from("account\n");
    for g in 0..DISTINCT_GROUPS {
        csv.push_str(&format!("acct-{g:06}\n"));
    }
    // Repeat one group so `count(*) > 1` routes rows to both `out` and `audit`.
    csv.push_str("acct-000000\n");
    csv
}

fn others_csv() -> String {
    let pad = "p".repeat(600);
    let mut csv = String::from("id,payload\n");
    for row in 0..OTHER_ROWS {
        csv.push_str(&format!("o{row:05},{pad}-{row:05}\n"));
    }
    csv
}

fn run_cull_reclaim(capacity: Option<u64>) -> (ExecutionReport, Vec<u8>) {
    let config: PipelineConfig =
        clinker_plan::yaml::from_str(CULL_RECLAIM_YAML).expect("fixture parses");
    let plan = config
        .compile(&CompileContext::default())
        .expect("fixture compiles");
    let readers: clinker_exec::executor::SourceReaders = HashMap::from([
        (
            "events".to_string(),
            clinker_exec::executor::single_file_reader(
                "events.csv",
                Box::new(std::io::Cursor::new(events_csv().into_bytes())),
            ),
        ),
        (
            "others".to_string(),
            clinker_exec::executor::single_file_reader(
                "others.csv",
                Box::new(std::io::Cursor::new(others_csv().into_bytes())),
            ),
        ),
    ]);
    let buffers: Vec<SharedBuffer> = OUTPUTS.iter().map(|_| SharedBuffer::new()).collect();
    let writers: HashMap<String, Box<dyn Write + Send>> = OUTPUTS
        .iter()
        .zip(&buffers)
        .map(|(name, buffer)| {
            (
                name.to_string(),
                Box::new(buffer.clone()) as Box<dyn Write + Send>,
            )
        })
        .collect();
    let memory_test = match capacity {
        Some(bytes) => MemoryTestOverrides::default()
            .with_ledger_capacity(bytes)
            .with_no_process_memory(),
        None => MemoryTestOverrides::default().with_no_process_memory(),
    };
    let params = PipelineRunParams {
        execution_id: "cull-decision-reclaim".to_string(),
        batch_id: "batch-0".to_string(),
        memory_test,
        ..Default::default()
    };
    let report = PipelineExecutor::run_plan_with_readers_writers(&plan, readers, writers, &params)
        .expect("cull decision reclaim fixture completes");
    let mut output = Vec::new();
    for (name, buffer) in OUTPUTS.iter().zip(&buffers) {
        let rendered = buffer.as_string();
        assert!(
            rendered.lines().count() > 1,
            "sink `{name}` must emit at least one data row"
        );
        output.extend_from_slice(name.as_bytes());
        output.push(b'\n');
        output.extend_from_slice(rendered.as_bytes());
    }
    (report, output)
}

/// Above the ample-run charged peak divided by 0.8 so no soft-threshold poll
/// can spill `others` on its own, yet below `events + others + decision` so
/// `compute_drop_decisions`'s `reclaim_before_abort` must spill `others` for
/// the decision state to fit.
const RECLAIM_CAPACITY: u64 = 6_700_000;

#[test]
fn cull_decision_state_reclaims_other_slot_before_refusing() {
    let (ample, ample_output) = run_cull_reclaim(None);
    let (low, low_output) = run_cull_reclaim(Some(RECLAIM_CAPACITY));
    let soft_threshold = RECLAIM_CAPACITY * 8 / 10;
    assert!(
        ample.peak_consumer_usage_bytes < soft_threshold,
        "ample charged peak ({}) must stay below the 80% soft threshold ({soft_threshold}) so \
         only Cull's decision-state reclaim can spill `others`",
        ample.peak_consumer_usage_bytes
    );
    assert_spill_engaged(&low);
    assert!(
        low.per_stage_spill_bytes_written
            .get("others")
            .is_some_and(|&bytes| bytes > 0),
        "the resident `others` slot must spill to make room for Cull's decision state: {:?}",
        low.per_stage_spill_bytes_written
    );
    assert!(
        ample.per_stage_spill_bytes_written.is_empty(),
        "ample memory spills nothing: {:?}",
        ample.per_stage_spill_bytes_written
    );
    assert!(
        low_output == ample_output,
        "spilling `others` for Cull's decision state must not change any Output's bytes"
    );
}
