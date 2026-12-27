//! What a [`StepObserver`] is told of the steps of a run.

#[path = "common/dlq_sink.rs"]
mod dlq_sink;

use std::collections::{BTreeMap, HashMap};
use std::io::{self, Cursor, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use clinker_exec::executor::{
    ExecutionReport, PipelineExecutor, PipelineRunParams, Step, StepEmit, StepObserver, StepState,
    single_file_reader,
};
use clinker_exec::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::{CompileContext, parse_config};

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<u8>>>);

impl Write for Buffer {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().unwrap().write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A destination that takes nothing.
struct Full;

impl Write for Full {
    fn write(&mut self, _: &[u8]) -> io::Result<usize> {
        Err(io::Error::other("the disk is full"))
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Everything a run told: the ids each step inside a composition handed on, by
/// its full name and port, and each step's states in the order they came.
#[derive(Default)]
struct Seen {
    rows: Mutex<BTreeMap<String, Vec<String>>>,
    /// The preceding report, when a commit replaced it.
    replaced: Mutex<BTreeMap<String, Vec<String>>>,
    states: Mutex<Vec<(String, StepState)>>,
    /// Cancels the run when the named step starts.
    cancel: Option<(&'static str, ShutdownToken)>,
}

fn full_name(step: Step<'_>) -> String {
    let mut name = step.calls.join(".");
    if !name.is_empty() {
        name.push('.');
    }
    name.push_str(step.name);
    if step.kind == "source" && !step.calls.is_empty() {
        name.push_str(" (in)");
    }
    name
}

impl StepObserver for Seen {
    fn state(&self, step: Step<'_>, state: StepState) {
        let name = full_name(step);
        if let Some((at, token)) = &self.cancel
            && *at == name
        {
            token.request();
        }
        self.states.lock().unwrap().push((name, state));
    }

    fn emitted(&self, emit: StepEmit<'_>) {
        let mut name = full_name(emit.step);
        if let Some(port) = emit.port {
            name = format!("{name}:{port}");
        }
        let ids = emit.rows.iter().map(|(record, _)| {
            let id = ["id", "team", "low"]
                .into_iter()
                .find_map(|key| record.get(key))
                .expect("every row keeps what names it");
            id.to_string()
        });
        let before = self
            .rows
            .lock()
            .unwrap()
            .insert(name.clone(), ids.collect());
        if let Some(previous) = before {
            assert!(emit.again, "{name} was reported twice");
            self.replaced.lock().unwrap().insert(name, previous);
        }
    }
}

impl Seen {
    /// Every step the run named, with its last state. Fails when a step ended
    /// without starting, or was left running.
    fn ends(&self) -> BTreeMap<String, StepState> {
        let mut ends = BTreeMap::new();
        for (name, state) in self.states.lock().unwrap().iter() {
            let before = ends.insert(name.clone(), *state);
            let running = before == Some(StepState::Started);
            assert_eq!(running, *state != StepState::Started, "{name}: {state:?}");
        }
        for (name, state) in &ends {
            assert_ne!(*state, StepState::Started, "{name} never ended");
        }
        ends
    }

    fn told(&self) -> Vec<String> {
        self.ends()
            .iter()
            .map(|(name, state)| format!("{name} {state:?}"))
            .collect()
    }
}

const INNER: &str = "\
_compose:
  name: tidy
  inputs: { rows: { schema: [{ name: id, type: string }, { name: amount, type: int }] } }
  outputs: { out: positive }
  config_schema: {}
nodes:
  - { type: transform, name: positive, input: rows, config: { cxl: \"filter amount > 0\" } }
";

const OUTER: &str = "\
_compose:
  name: score
  inputs: { rows: { schema: [{ name: id, type: string }, { name: amount, type: int }] } }
  outputs: { out: joined }
  config_schema: {}
nodes:
  - { type: composition, name: tidy, input: rows, use: ./tidy.comp.yaml, inputs: { rows: rows } }
  - type: route
    name: size
    input: tidy
    config: { mode: exclusive, conditions: { big: \"amount >= 100\" }, default: small }
  - { type: transform, name: mark_big, input: size.big, config: { cxl: 'emit tier = \"big\"' } }
  - { type: transform, name: mark_small, input: size.small, config: { cxl: 'emit tier = \"small\"' } }
  - { type: merge, name: joined, inputs: [mark_big, mark_small], config: { mode: concat } }
";

/// Fails on a row whose amount is zero.
const FAILING: &str = "\
_compose:
  name: share
  inputs: { rows: { schema: [{ name: id, type: string }, { name: amount, type: int }] } }
  outputs: { out: rounded }
  config_schema: {}
nodes:
  - { type: transform, name: kept, input: rows, config: { cxl: \"filter amount >= 0\" } }
  - { type: transform, name: divided, input: kept, config: { cxl: \"emit part = 100 / amount\" } }
  - { type: transform, name: rounded, input: divided, config: { cxl: \"emit whole = part\" } }
";

/// Under a correlation key that `total` drops, `share` runs in the commit, and
/// again once it has failed on a team.
const TOTALS: &str = "\
_compose:
  name: totals
  inputs: { rows: { schema: [{ name: id, type: string }, { name: team, type: string }, { name: amount, type: int }] } }
  outputs: { out: share }
  config_schema: {}
nodes:
  - { type: aggregate, name: total, input: rows, config: { group_by: [team], cxl: \"emit team = team\\nemit total = sum(amount)\" } }
  - { type: transform, name: share, input: total, config: { cxl: \"emit team = team\\nemit part = 100 / total\" } }
";

/// An inequality join, whose output can go to disk.
const RANGES: &str = "\
_compose:
  name: ranges
  inputs:
    rows: { schema: [{ name: id, type: string }, { name: amount, type: int }] }
    limits: { schema: [{ name: low, type: int }, { name: high, type: int }] }
  outputs: { out: named }
  config_schema: {}
nodes:
  - type: combine
    name: within
    input: { r: rows, l: limits }
    config:
      where: \"r.amount >= l.low and r.amount < l.high\"
      match: all
      on_miss: skip
      cxl: \"emit id = r.id\\nemit low = l.low\"
      propagate_ck: driver
  - { type: transform, name: named, input: within, config: { cxl: 'emit id = id' } }
";

const PIPELINE: &str = "\
pipeline: { name: observed }
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{ name: id, type: string }, { name: amount, type: int }] }
  - { type: composition, name: first, input: orders, use: ./score.comp.yaml, inputs: { rows: orders } }
  - { type: transform, name: large, input: first, config: { cxl: 'filter tier == \"big\"' } }
  - { type: composition, name: second, input: large, use: ./score.comp.yaml, inputs: { rows: large } }
  - { type: sink, name: out, input: second, config: { name: out, type: csv, path: out.csv } }
";

const ORDERS: &str = "
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{ name: id, type: string }, { name: amount, type: int }] }
";

const ROWS: &str = "id,amount\na,5\nb,-1\nc,100\nd,250\n";

type Writers = HashMap<String, Box<dyn Write + Send>>;

/// Run `pipeline` over `inputs`, with the two compositions beside it.
fn run_with(
    pipeline: &str,
    inputs: &[(&str, &str)],
    writers: Writers,
    seen: Option<Arc<Seen>>,
) -> Result<ExecutionReport, String> {
    let folder = tempfile::tempdir().unwrap();
    std::fs::write(folder.path().join("tidy.comp.yaml"), INNER).unwrap();
    std::fs::write(folder.path().join("score.comp.yaml"), OUTER).unwrap();
    std::fs::write(folder.path().join("share.comp.yaml"), FAILING).unwrap();
    std::fs::write(folder.path().join("totals.comp.yaml"), TOTALS).unwrap();
    std::fs::write(folder.path().join("ranges.comp.yaml"), RANGES).unwrap();
    let config = parse_config(pipeline).expect("pipeline parses");
    let plan = config
        .compile(&CompileContext::with_pipeline_dir(
            folder.path(),
            PathBuf::from("."),
        ))
        .expect("pipeline compiles");
    let readers = inputs
        .iter()
        .map(|(name, rows)| {
            let rows: Box<dyn Read + Send> = Box::new(Cursor::new(rows.as_bytes().to_vec()));
            (
                name.to_string(),
                single_file_reader(format!("{name}.csv"), rows),
            )
        })
        .collect();
    let shutdown_token = seen
        .as_ref()
        .and_then(|seen| seen.cancel.as_ref())
        .map(|(_, token)| token.clone());
    PipelineExecutor::run_plan_with_readers_writers(
        &plan,
        readers,
        dlq_sink::registry(writers, &dlq_sink::CollectingDlqSink::new()),
        &PipelineRunParams {
            execution_id: "observed".into(),
            batch_id: "observed".into(),
            step_observer: seen.map(|seen| seen as Arc<dyn StepObserver>),
            shutdown_token,
            ..Default::default()
        },
    )
    .map_err(|error| error.to_string())
}

fn sink(name: &str) -> (Writers, Buffer) {
    let out = Buffer::default();
    let writers = HashMap::from([(name.to_string(), Box::new(out.clone()) as _)]);
    (writers, out)
}

/// Run a pipeline of `nodes` after one Source, writing to the Sink `out`.
fn observe(nodes: &str, rows: &str) -> (Arc<Seen>, Result<ExecutionReport, String>) {
    let seen = Arc::new(Seen::default());
    let pipeline = format!("pipeline: {{ name: observed }}\nnodes:\n{ORDERS}{nodes}");
    let (writers, _) = sink("out");
    let result = run_with(&pipeline, &[("orders", rows)], writers, Some(seen.clone()));
    (seen, result)
}

fn run(seen: Option<Arc<Seen>>) -> String {
    let (writers, out) = sink("out");
    run_with(PIPELINE, &[("orders", ROWS)], writers, seen).expect("pipeline runs");
    let bytes = out.0.lock().unwrap().clone();
    String::from_utf8(bytes).unwrap()
}

#[test]
fn every_step_of_every_call_is_reported_once_with_its_own_records() {
    let seen = Arc::new(Seen::default());
    run(Some(seen.clone()));
    let seen = seen.rows.lock().unwrap();
    let told: Vec<String> = seen
        .iter()
        .map(|(step, ids)| format!("{step} = {}", ids.join(" ")))
        .collect();
    assert_eq!(
        told,
        [
            "first.joined = c d a",
            "first.mark_big = c d",
            "first.mark_small = a",
            "first.rows (in) = a b c d",
            "first.size:big = c d",
            "first.size:small = a",
            "first.tidy = a c d",
            "first.tidy.positive = a c d",
            "first.tidy.rows (in) = a b c d",
            "second.joined = c d",
            "second.mark_big = c d",
            "second.mark_small = ",
            "second.rows (in) = c d",
            "second.size:big = c d",
            "second.size:small = ",
            "second.tidy = c d",
            "second.tidy.positive = c d",
            "second.tidy.rows (in) = c d",
        ]
    );
}

#[test]
fn watching_a_run_does_not_change_what_it_writes() {
    assert_eq!(run(None), run(Some(Arc::new(Seen::default()))));
}

#[test]
fn a_run_that_succeeds_finishes_every_step() {
    let seen = Arc::new(Seen::default());
    run(Some(seen.clone()));
    let ends = seen.ends();
    assert!(ends.values().all(|state| *state == StepState::Finished));
    let top: Vec<&str> = ends
        .keys()
        .map(String::as_str)
        .filter(|name| !name.contains('.'))
        .collect();
    assert_eq!(top, ["first", "large", "orders", "out", "second"]);
    assert!(ends.contains_key("second.tidy.positive"));
}

#[test]
fn a_failure_inside_a_composition_names_the_step_and_leaves_the_rest_unnamed() {
    let nodes = "
  - { type: transform, name: seen, input: orders, config: { cxl: 'emit id = id' } }
  - { type: composition, name: share, input: seen, use: ./share.comp.yaml, inputs: { rows: seen } }
  - { type: transform, name: after, input: share, config: { cxl: 'emit id = id' } }
  - { type: sink, name: out, input: after, config: { name: out, type: csv, path: out.csv } }
";
    let (seen, result) = observe(nodes, "id,amount\na,5\nb,0\n");
    result.expect_err("a row divides by zero");
    assert_eq!(
        seen.told(),
        [
            "orders Finished",
            "seen Finished",
            "share Failed",
            "share.divided Failed",
            "share.kept Finished",
            "share.rows (in) Finished",
        ],
        "share.rounded, after and out were never reached"
    );
}

/// `orders` read directly by each kind of step that can, so the reader's
/// failure reaches the walk through that step.
#[test]
fn a_source_that_cannot_be_read_fails_and_the_steps_it_feeds_stop() {
    let bad = "id,amount\na,5\nb,many\n";
    let sink = "  - { type: sink, name: out, input: step, config: { name: out, type: csv, path: out.csv } }\n";
    let transform =
        "  - { type: transform, name: step, input: orders, config: { cxl: 'emit id = id' } }\n";
    let aggregate = "  - { type: aggregate, name: step, input: orders, config: { group_by: [id], cxl: 'emit total = sum(amount)' } }\n";
    let (seen, result) = observe(&format!("{transform}{sink}"), bad);
    result.expect_err("an amount is not a number");
    assert_eq!(
        seen.told(),
        ["orders Failed", "out Stopped", "step Stopped"]
    );
    let (seen, result) = observe(&format!("{aggregate}{sink}"), bad);
    result.expect_err("an amount is not a number");
    assert_eq!(seen.told(), ["orders Failed", "step Stopped"]);
}

#[test]
fn a_step_that_fails_stops_the_step_feeding_it() {
    let nodes = "
  - { type: aggregate, name: step, input: orders, config: { group_by: [id], cxl: 'emit total = sum(100 / amount)' } }
  - { type: sink, name: out, input: step, config: { name: out, type: csv, path: out.csv } }
";
    let rows: String = (0..5000).map(|id| format!("{id},{id}\n")).collect();
    let (seen, result) = observe(nodes, &format!("id,amount\n{rows}"));
    result.expect_err("the first row divides by zero");
    let ends = seen.ends();
    assert_eq!(ends["step"], StepState::Failed);
    assert_ne!(ends["orders"], StepState::Failed);
    assert!(!ends.contains_key("out"));
}

#[test]
fn sources_read_together_each_end_on_their_own() {
    let pipeline = "\
pipeline: { name: observed }
nodes:
  - type: source
    name: north
    config: { name: north, type: csv, path: north.csv, schema: [{ name: id, type: string }] }
  - type: source
    name: south
    config: { name: south, type: csv, path: south.csv, schema: [{ name: id, type: string }] }
  - { type: merge, name: both, inputs: [north, south], config: { mode: interleave } }
  - { type: sink, name: out, input: both, config: { name: out, type: csv, path: out.csv } }
";
    let seen = Arc::new(Seen::default());
    let inputs = [("north", "id\na\n"), ("south", "id\n")];
    run_with(pipeline, &inputs, sink("out").0, Some(seen.clone())).expect("pipeline runs");
    assert_eq!(
        seen.told(),
        [
            "both Finished",
            "north Finished",
            "out Finished",
            "south Finished"
        ]
    );
}

#[test]
fn a_sink_that_cannot_write_fails_alone() {
    let nodes = "
  - { type: transform, name: step, input: orders, config: { cxl: 'emit id = id' } }
  - { type: sink, name: out, input: step, config: { name: out, type: csv, path: out.csv } }
";
    let pipeline = format!("pipeline: {{ name: observed }}\nnodes:\n{ORDERS}{nodes}");
    let seen = Arc::new(Seen::default());
    let writers: Writers = HashMap::from([("out".to_string(), Box::new(Full) as _)]);
    run_with(&pipeline, &[("orders", ROWS)], writers, Some(seen.clone()))
        .expect_err("nothing can be written");
    let ends = seen.ends();
    assert_eq!(ends["out"], StepState::Failed);
    assert_ne!(ends["step"], StepState::Failed);
    assert_ne!(ends["orders"], StepState::Failed);
}

#[test]
fn a_cancelled_run_stops_the_running_step_and_starts_no_other() {
    let nodes = "
  - { type: transform, name: step, input: orders, config: { cxl: 'emit id = id' } }
  - { type: aggregate, name: sorted, input: step, config: { group_by: [id], cxl: 'emit n = count(*)' } }
  - { type: sink, name: out, input: sorted, config: { name: out, type: csv, path: out.csv } }
";
    let pipeline = format!("pipeline: {{ name: observed }}\nnodes:\n{ORDERS}{nodes}");
    let seen = Arc::new(Seen {
        cancel: Some(("step", ShutdownToken::detached())),
        ..Default::default()
    });
    let rows: String = (0..5000).map(|id| format!("{id},{id}\n")).collect();
    let rows = format!("id,amount\n{rows}");
    let _ = run_with(
        &pipeline,
        &[("orders", &rows)],
        sink("out").0,
        Some(seen.clone()),
    );
    let ends = seen.ends();
    assert_eq!(ends["step"], StepState::Stopped);
    assert!(!ends.contains_key("out"), "{ends:?}");
}

/// Run `TOTALS` under a correlation key over `rows`.
fn observe_commit(
    rows: &str,
    writer: Box<dyn Write + Send>,
) -> (Arc<Seen>, Result<ExecutionReport, String>) {
    let pipeline = "\
pipeline: { name: observed }
error_handling: { strategy: continue, dlq: { path: rejected.csv } }
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, correlation_key: id, schema: [{ name: id, type: string }, { name: team, type: string }, { name: amount, type: int }] }
  - { type: composition, name: totals, input: orders, use: ./totals.comp.yaml, inputs: { rows: orders } }
  - { type: sink, name: out, input: totals, config: { name: out, type: csv, path: out.csv } }
";
    let seen = Arc::new(Seen::default());
    let writers = HashMap::from([("out".to_string(), writer)]);
    let rows = format!("id,team,amount\n{rows}");
    let result = run_with(pipeline, &[("orders", &rows)], writers, Some(seen.clone()));
    (seen, result)
}

#[test]
fn a_step_that_runs_again_in_the_commit_replaces_what_it_reported() {
    let out = Buffer::default();
    let (seen, result) = observe_commit("1,red,5\n2,blue,0\n3,red,20\n", Box::new(out.clone()));
    let report = result.expect("the failing team is rejected and the run goes on");
    assert_eq!(report.counters.retraction.iterations, 2);
    let written = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
    assert_eq!(written, "team,total,part\nred,25,4\n");

    let rows = seen.rows.lock().unwrap();
    // Both teams reached the first commit. Once share rejected blue,
    // the Aggregate itself had only red left to hand on.
    let replaced = seen.replaced.lock().unwrap();
    assert_eq!(replaced["totals.total"], ["blue", "red"]);
    assert_eq!(replaced["totals.share"], ["red"]);
    assert_eq!(rows["totals.total"], ["red"]);
    assert_eq!(rows["totals.share"], ["red"], "blue failed here");
    let ends = seen.ends();
    assert!(
        ends.values().all(|state| *state == StepState::Finished),
        "{ends:?}"
    );
    assert!(ends.contains_key("out"));
}

#[test]
fn a_sink_that_waits_for_its_groups_fails_when_the_commit_cannot_write_it() {
    let (seen, result) = observe_commit("1,red,5\n", Box::new(Full));
    result.expect_err("nothing can be written");
    let ends = seen.ends();
    assert_eq!(ends["out"], StepState::Failed);
    assert_eq!(ends["totals.share"], StepState::Finished);
}

#[test]
fn a_join_whose_output_went_to_disk_is_reported_whole() {
    let pipeline = "\
pipeline: { name: observed, memory: { limit: 3M, backpressure: spill } }
nodes:
  - type: source
    name: orders
    config: { name: orders, type: csv, path: orders.csv, schema: [{ name: id, type: string }, { name: amount, type: int }] }
  - type: source
    name: limits
    config: { name: limits, type: csv, path: limits.csv, schema: [{ name: low, type: int }, { name: high, type: int }] }
  - { type: composition, name: ranges, input: orders, use: ./ranges.comp.yaml, inputs: { rows: orders, limits: limits } }
  - { type: sink, name: out, input: ranges, config: { name: out, type: csv, path: out.csv, include_unmapped: false } }
";
    let orders: String = (0..3000).map(|id| format!("{id},{id}\n")).collect();
    let limits: String = (0..1000)
        .map(|at| format!("{},{}\n", at * 3, at * 3 + 9))
        .collect();
    let orders = format!("id,amount\n{orders}");
    let limits = format!("low,high\n{limits}");
    let run = |seen| {
        let (writers, out) = sink("out");
        let inputs = [("orders", orders.as_str()), ("limits", limits.as_str())];
        let report = run_with(pipeline, &inputs, writers, seen).expect("pipeline runs");
        let written = String::from_utf8(out.0.lock().unwrap().clone()).unwrap();
        (report, written)
    };
    let (report, unwatched) = run(None);
    assert!(report.cumulative_spill_bytes > 0, "the join spilled");
    let seen = Arc::new(Seen::default());
    let (_, watched) = run(Some(seen.clone()));
    assert_eq!(watched, unwatched);
    let written: Vec<&str> = watched
        .lines()
        .skip(1)
        .map(|line| line.split(',').next().unwrap())
        .collect();
    assert_eq!(seen.rows.lock().unwrap()["ranges.within"], written);
}
