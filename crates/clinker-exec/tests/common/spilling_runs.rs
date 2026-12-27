//! Run one pipeline over in-memory inputs with ample memory, or with so
//! little that it spills, and compare what it writes.
//!
//! Include it with `#[path = "common/spilling_runs.rs"] mod spilling_runs;`.

use std::collections::{BTreeMap, HashMap};
use std::io::{Cursor, Write};
use std::path::Path;

use clinker_bench_support::io::SharedBuffer;
use clinker_exec::executor::{
    MemoryTestOverrides, PipelineExecutor, PipelineRunParams, single_file_reader,
};
use clinker_plan::config::{CompileContext, parse_config};

/// What one run wrote.
pub struct Run {
    /// Each Sink's output, by the Sink's name.
    pub outputs: BTreeMap<String, String>,
    /// Bytes the run wrote to spill files.
    pub spilled: u64,
}

/// Run `yaml` in the workspace `root` over `inputs`, the CSV text of each
/// Source by name, holding the run to `capacity` bytes when one is given.
pub fn run(
    root: &Path,
    yaml: &str,
    inputs: &[(&str, &str)],
    sinks: &[&str],
    capacity: Option<u64>,
) -> Run {
    let context = || CompileContext::with_pipeline_dir(root, "pipelines");
    let plan = parse_config(yaml)
        .expect("parse")
        .compile(&context())
        .unwrap_or_else(|errors| panic!("{errors:?}\n{yaml}"));
    let readers = inputs
        .iter()
        .map(|(source, csv)| {
            let text = Cursor::new(csv.as_bytes().to_vec());
            (
                source.to_string(),
                single_file_reader(format!("{source}.csv"), Box::new(text)),
            )
        })
        .collect::<HashMap<_, _>>();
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

/// Run `yaml` with ever less memory until it spills. Returns the capacity
/// that made it spill and that run.
///
/// Panics when a run is refused before any smaller one spilled.
pub fn spill(root: &Path, yaml: &str, inputs: &[(&str, &str)], sinks: &[&str]) -> (u64, Run) {
    let mut capacity = 6 << 20;
    loop {
        let spilled = run(root, yaml, inputs, sinks, Some(capacity));
        if spilled.spilled > 0 {
            return (capacity, spilled);
        }
        capacity -= capacity / 30;
    }
}
