//! Pipeline-stable evaluation-context construction: the once-per-run
//! `StableEvalContext` and the static/source-scoped var maps it carries.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use clinker_record::{PipelineCounters, Value};
use indexmap::IndexMap;

use clinker_plan::config::PipelineConfig;
use cxl::eval::{StableEvalContext, WallClock};

use super::{PreviewPolicy, RunPolicy};

/// One run's shared Source limiter and preview policy.
///
/// Requiring this pair at Source activation and top-level ingestion keeps the
/// same limiter and preview decision on every real Source work path.
#[derive(Clone)]
pub(crate) struct SourceRuntimePolicy {
    work: SourceWorkCapacity,
    preview: PreviewPolicy,
}

impl SourceRuntimePolicy {
    pub(super) fn new(run_policy: RunPolicy) -> Self {
        Self {
            work: SourceWorkCapacity::new(run_policy.thread_capacity()),
            preview: run_policy.preview(),
        }
    }

    pub(super) const fn preview(&self) -> PreviewPolicy {
        self.preview
    }

    pub(super) fn acquire(
        &self,
        shutdown: Option<&crate::pipeline::shutdown::ShutdownToken>,
        failure_stop: Option<&crate::pipeline::shutdown::FailureStop>,
    ) -> Option<SourceWorkPermit> {
        self.work.acquire(shutdown, failure_stop)
    }
}

/// Run-scoped permit pool for actual Source read work.
///
/// Source threads remain independently owned so bounded channel backpressure
/// and deterministic drain order are unchanged. A permit is held only across
/// `RecordSource::schema` or `RecordSource::next_record`, never across a
/// channel send, which prevents a full later-source channel from blocking an
/// earlier source from acquiring capacity. The pool stores two counters
/// regardless of the configured limit; it retains no input-sized state.
#[derive(Clone)]
struct SourceWorkCapacity {
    state: Arc<SourceWorkState>,
}

struct SourceWorkState {
    permits: Mutex<SourcePermits>,
    wake: Condvar,
}

struct SourcePermits {
    available: usize,
    /// Threads parked on `wake`. Waking a condvar is a system call even when
    /// nobody waits, and a permit is released once per record.
    waiting: usize,
}

impl SourceWorkCapacity {
    pub(super) fn new(capacity: NonZeroUsize) -> Self {
        Self {
            state: Arc::new(SourceWorkState {
                permits: Mutex::new(SourcePermits {
                    available: capacity.get(),
                    waiting: 0,
                }),
                wake: Condvar::new(),
            }),
        }
    }

    pub(super) fn acquire(
        &self,
        shutdown: Option<&crate::pipeline::shutdown::ShutdownToken>,
        failure_stop: Option<&crate::pipeline::shutdown::FailureStop>,
    ) -> Option<SourceWorkPermit> {
        let mut permits = self
            .state
            .permits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        loop {
            if shutdown.is_some_and(crate::pipeline::shutdown::ShutdownToken::is_requested)
                || failure_stop.is_some_and(crate::pipeline::shutdown::FailureStop::is_stopped)
            {
                return None;
            }
            if permits.available > 0 {
                permits.available -= 1;
                return Some(SourceWorkPermit {
                    state: Arc::clone(&self.state),
                });
            }
            permits.waiting += 1;
            let (next, _) = self
                .state
                .wake
                .wait_timeout(permits, Duration::from_millis(25))
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            permits = next;
            permits.waiting -= 1;
        }
    }
}

pub(super) struct SourceWorkPermit {
    state: Arc<SourceWorkState>,
}

impl Drop for SourceWorkPermit {
    fn drop(&mut self) {
        let mut permits = self
            .state
            .permits
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        permits.available = permits.available.saturating_add(1);
        let wake = permits.waiting > 0;
        drop(permits);
        if wake {
            self.state.wake.notify_one();
        }
    }
}

/// Build the pipeline-stable evaluation context.
///
/// Called ONCE per pipeline run at the top of `execute_dag_branching`. The
/// returned `StableEvalContext` is reused (via borrow) at every per-record
/// dispatch site, killing the prior `String::clone` + `IndexMap::clone`
/// per-record allocation profile. `pipeline_start_time` must be frozen at
/// pipeline start so `$pipeline.start_time` is deterministic within a run.
/// The `now` keyword uses `ctx.stable.clock.now()` (wall-clock) and is
/// intentionally non-deterministic.
pub(super) fn build_stable_eval_context(
    config: &PipelineConfig,
    pipeline_start_time: chrono::NaiveDateTime,
    execution_id: &str,
    batch_id: &str,
    pipeline_vars: &IndexMap<String, Value>,
    static_vars_overrides: &IndexMap<String, Value>,
) -> StableEvalContext {
    // Seed pipeline-scope vars with declared defaults from every
    // Transform's `declares:` entries; runtime injections (channel
    // overrides, test seeds) overlay on top.
    let mut seeded = clinker_plan::config::collect_pipeline_var_defaults(&config.nodes);
    for (k, v) in pipeline_vars {
        seeded.insert(k.clone(), v.clone());
    }
    StableEvalContext {
        clock: Box::new(WallClock),
        pipeline_start_time,
        pipeline_name: Arc::from(config.pipeline.name.as_str()),
        pipeline_execution_id: Arc::from(execution_id),
        pipeline_batch_id: Arc::from(batch_id),
        pipeline_counters: PipelineCounters::default(),
        pipeline_vars: Arc::new(std::sync::RwLock::new(seeded)),
        source_vars: Arc::new(std::sync::RwLock::new(std::collections::HashMap::new())),
        source_input_arcs: Arc::new(compute_source_input_arcs(config)),
        static_vars: Arc::new(build_static_vars(config, static_vars_overrides)),
    }
}

/// Build the `$vars.*` runtime value map from the pipeline's `vars:`
/// block, with `overrides` (channel-supplied) layered on top. Channel
/// adds extend the map; channel overrides replace.
fn build_static_vars(
    config: &PipelineConfig,
    overrides: &IndexMap<String, Value>,
) -> IndexMap<String, Value> {
    let mut out = config
        .pipeline
        .vars
        .as_ref()
        .map(clinker_plan::config::convert_vars)
        .unwrap_or_default();
    for (k, v) in overrides {
        out.insert(k.clone(), v.clone());
    }
    out
}

/// Walk the YAML config to map every `Merge` / `Combine` named input to
/// the source-file `Arc<str>`s of the upstream `Source` node(s) it
/// transitively reads from. Used by `Expr::QualifiedSourceAccess` eval
/// to look up `source_vars` entries written by upstream source-scope
/// Transform writers (qualified post-merge `$source.<input>.<key>` reads).
///
/// For Merge, each entry in `inputs:` becomes its own input name (the
/// referenced node name itself, since Merge does not rename). For
/// Combine, the IndexMap key is the input name. Walk-back follows the
/// consumer-side `input:` field through Transform/Aggregate/Route nodes
/// until a Source is reached; nested Merges fan out, collecting every
/// reachable Source's path Arc.
fn compute_source_input_arcs(
    config: &PipelineConfig,
) -> std::collections::HashMap<String, Vec<Arc<str>>> {
    use clinker_plan::config::pipeline_node::PipelineNode;
    let mut by_name: HashMap<&str, &PipelineNode> = HashMap::new();
    for node in &config.nodes {
        by_name.insert(node.value.name(), &node.value);
    }
    let mut out: std::collections::HashMap<String, Vec<Arc<str>>> =
        std::collections::HashMap::new();
    for node in &config.nodes {
        match &node.value {
            PipelineNode::Combine { header, .. } => {
                for (input_name, upstream) in header.input.iter() {
                    let arcs = arcs_reachable_from(&by_name, upstream.value.name());
                    if !arcs.is_empty() {
                        out.entry(input_name.clone()).or_default().extend(arcs);
                    }
                }
            }
            PipelineNode::Merge { header, .. } => {
                for upstream in &header.inputs {
                    let upstream_name = upstream.value.name();
                    let arcs = arcs_reachable_from(&by_name, upstream_name);
                    if !arcs.is_empty() {
                        out.entry(upstream_name.to_string())
                            .or_default()
                            .extend(arcs);
                    }
                }
            }
            _ => {}
        }
    }
    for arcs in out.values_mut() {
        arcs.sort();
        arcs.dedup();
    }
    out
}

/// Collect every source-file `Arc<str>` reachable upstream from `start`
/// by walking the consumer-side `input:` chain back to its Source roots,
/// fanning out through nested Merge / Combine inputs.
fn arcs_reachable_from(
    by_name: &HashMap<&str, &clinker_plan::config::pipeline_node::PipelineNode>,
    start: &str,
) -> Vec<Arc<str>> {
    use clinker_plan::config::pipeline_node::PipelineNode;
    let mut out = Vec::new();
    let mut stack = vec![start.to_string()];
    let mut seen: HashSet<String> = HashSet::new();
    while let Some(name) = stack.pop() {
        if !seen.insert(name.clone()) {
            continue;
        }
        let Some(node) = by_name.get(name.as_str()) else {
            continue;
        };
        match node {
            PipelineNode::Source { config: body, .. } => {
                let path = body.source.path_str();
                if !path.is_empty() {
                    out.push(Arc::from(path));
                }
            }
            PipelineNode::Merge { header, .. } => {
                for upstream in &header.inputs {
                    stack.push(upstream.value.name().to_string());
                }
            }
            PipelineNode::Combine { header, .. } => {
                for upstream in header.input.values() {
                    stack.push(upstream.value.name().to_string());
                }
            }
            PipelineNode::Envelope { header, .. } => {
                stack.push(header.body.value.name().to_string());
                for inp in [&header.header, &header.trailer].into_iter().flatten() {
                    stack.push(inp.value.name().to_string());
                }
            }
            other => {
                if let Some(input) = other.input_node_name() {
                    stack.push(input.to_string());
                }
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_work_capacity_one_blocks_a_second_and_two_admits_it() {
        let capacity = SourceWorkCapacity::new(NonZeroUsize::MIN);
        let first = capacity.acquire(None, None).expect("first permit");

        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (acquired_tx, acquired_rx) = std::sync::mpsc::channel();
        let contender = capacity.clone();
        let worker = std::thread::spawn(move || {
            started_tx.send(()).expect("announce acquire");
            let permit = contender.acquire(None, None).expect("third permit");
            acquired_tx.send(()).expect("announce permit");
            permit
        });

        started_rx.recv().expect("contender started");
        assert!(
            acquired_rx.recv_timeout(Duration::from_millis(50)).is_err(),
            "a second Source work unit must wait at capacity one"
        );
        drop(first);
        acquired_rx
            .recv_timeout(Duration::from_secs(1))
            .expect("released capacity wakes one waiter");
        drop(worker.join().expect("join contender"));

        let capacity = SourceWorkCapacity::new(NonZeroUsize::new(2).unwrap());
        let first = capacity.acquire(None, None).expect("first of two permits");
        let second = capacity.acquire(None, None).expect("second of two permits");
        drop((first, second));
    }

    /// Pipeline `src(in.csv) -> body(transform) -> framed(envelope) -> m(merge)`.
    /// The Merge consumes the Envelope's output. The qualified-source arc map
    /// keys the Merge input by the upstream node name (`framed`) and must
    /// resolve it to the body source's path — which requires the arc walk to
    /// descend *through* the Envelope to its body, then to the Source. With the
    /// Envelope arm absent the walk stops at `framed` (its `input_node_name()`
    /// is `None`, a multi-port node) and yields no arcs, leaving `framed`
    /// absent from the map entirely.
    #[test]
    fn arc_walk_descends_through_envelope_to_body_source() {
        let yaml = r#"
pipeline:
  name: envelope_arc_walk
nodes:
  - type: source
    name: src
    config:
      name: src
      type: csv
      path: in.csv
      schema:
        - { name: id, type: int }
  - type: transform
    name: body
    input: src
    config:
      cxl: "emit id = id"
  - type: envelope
    name: framed
    body: body
    config: { strategy: preserve }
  - type: merge
    name: m
    inputs: [framed]
"#;
        let config: PipelineConfig =
            clinker_plan::yaml::from_str(yaml).expect("parse envelope arc-walk pipeline");

        let arcs = compute_source_input_arcs(&config);
        let merge_input = arcs
            .get("framed")
            .expect("Merge input `framed` must resolve through the Envelope to a source path");
        let paths: Vec<&str> = merge_input.iter().map(|a| a.as_ref()).collect();
        assert_eq!(
            paths,
            vec!["in.csv"],
            "arc walk must descend through the Envelope to the body source `in.csv`"
        );
    }
}
