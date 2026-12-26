//! Tells the program running a pipeline what became of each step, and what the
//! steps inside its compositions handed on.
//!
//! A run that fails returns one error, which can name a composition and not the
//! step inside it, and says nothing of the steps the run never reached. A
//! caller can attach a Sink to any top-level step to see its records, but not
//! to a step inside a composition: a body is reached only through its call.
//! A run given a [`StepObserver`] reports both while it goes on.
//!
//! Observing adds no reader to a step, so the run plans, orders and buffers its
//! records as it would without. The one exception is noted on
//! [`StepObserver::emitted`].
//!
//! Most steps run in their own turn of the walk, and [`begin_turn`] and
//! [`end_turn`] report those. Three kinds of step do not, and are reported
//! where their work is really done:
//!
//! - a Source its one reader reads directly starts with that reader, and
//!   finishes when its input ends;
//! - a Sink writing on its own thread starts with the step that feeds it, and
//!   ends when the walk joins it;
//! - a Sink whose rows wait for their correlation groups starts in its turn,
//!   and ends when the commit has written them.

use std::sync::Arc;

use clinker_plan::error::PipelineError;
use clinker_plan::plan::execution::{ExecutionPlanDag, PlanNode};
use clinker_record::Record;
use petgraph::Direction;
use petgraph::graph::NodeIndex;

use super::dispatch::ExecutorContext;
use super::preparation::is_explicit_cancellation;
use super::stream_event::SourceRowId;

/// Receives what a run tells about its steps.
///
/// Both methods are called on the walk thread, which waits for them.
pub trait StepObserver: Send + Sync {
    /// `step` started or ended. The walk ends every step it started, so once
    /// the run has returned, a step that was never named here never started.
    ///
    /// A step under a correlation key can start again after it ended, when the
    /// run takes records back; its last state is the one that holds. A failed
    /// step inside a composition also fails the calls around it.
    fn state(&self, step: Step<'_>, state: StepState);

    /// One step inside a composition handed on `emit.rows`. A step that handed
    /// on nothing is reported with no rows.
    ///
    /// The rows are borrowed: an observer that keeps them owns the copy and its
    /// memory, which the run does not charge. While a run is observed, an
    /// inequality join in a composition whose output went to disk reads it back
    /// into memory once instead of handing on the files.
    fn emitted(&self, emit: StepEmit<'_>);
}

/// One step of the plan.
#[derive(Clone, Copy, Debug)]
pub struct Step<'a> {
    /// Names of the composition calls around the step, outermost first; empty
    /// at the top level. The only thing that tells the same step of two calls
    /// of one composition apart.
    pub calls: &'a [String],
    /// The step's name in its own file. For `kind == "source"` inside a
    /// composition this can be an input port, whose rows the call passed in.
    pub name: &'a str,
    /// The kind of plan node, as `--explain` spells it. Includes sorts and
    /// commits the planner added, which no author wrote.
    pub kind: &'static str,
}

/// What became of a step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StepState {
    /// The step began its work.
    Started,
    /// The step did all its work. Records it rejected under `continue` do not
    /// change that. A finished Sink wrote its rows, which are published only
    /// if the whole run succeeds.
    Finished,
    /// The step's own failure ended it.
    Failed,
    /// The step was cut short by another step's failure or by cancellation.
    Stopped,
}

/// The records one step inside a composition handed on through one port.
#[derive(Clone, Copy)]
pub struct StepEmit<'a> {
    pub step: Step<'a>,
    /// The branch of a Route or the removed side of a Cull.
    pub port: Option<&'a str>,
    pub rows: &'a [(Record, SourceRowId)],
    /// The rows come from the commit of a correlation key, which can run a step
    /// more than once: they replace any reported for the step before.
    pub again: bool,
}

/// What the walk holds to report steps. Grows with the plan, not the input.
pub(crate) struct StepReports {
    observer: Option<Arc<dyn StepObserver>>,
    /// Steps that started and have not ended.
    open: Vec<OpenStep>,
    /// The failure the current turn is about to return belongs to the step
    /// feeding it. Taken by [`ending`].
    pub(crate) failed_upstream: bool,
}

struct OpenStep {
    calls: Vec<String>,
    name: String,
    kind: &'static str,
}

impl StepReports {
    pub(crate) fn new(observer: Option<Arc<dyn StepObserver>>) -> Self {
        Self {
            observer,
            open: Vec::new(),
            failed_upstream: false,
        }
    }

    fn close(&mut self, at: usize, state: StepState) {
        let step = self.open.remove(at);
        if let Some(observer) = &self.observer {
            observer.state(
                Step {
                    calls: &step.calls,
                    name: &step.name,
                    kind: step.kind,
                },
                state,
            );
        }
    }

    fn position(&self, calls: &[String], name: &str) -> Option<usize> {
        self.open
            .iter()
            .position(|open| open.name == name && open.calls == calls)
    }
}

/// Report that the step `name` of the current scope started, unless it is
/// already running.
pub(crate) fn begin(ctx: &mut ExecutorContext<'_>, name: &str, kind: &'static str) {
    let calls = &ctx.composition_call_sites;
    let Some(observer) = &ctx.steps.observer else {
        return;
    };
    if ctx.steps.position(calls, name).is_some() {
        return;
    }
    observer.state(Step { calls, name, kind }, StepState::Started);
    ctx.steps.open.push(OpenStep {
        calls: calls.clone(),
        name: name.to_string(),
        kind,
    });
}

/// Report how the running step `name` of the current scope ended. The first
/// report wins, so a place that knows more can speak before the turn does.
pub(crate) fn end(ctx: &mut ExecutorContext<'_>, name: &str, state: StepState) {
    if let Some(at) = ctx.steps.position(&ctx.composition_call_sites, name) {
        ctx.steps.close(at, state);
    }
}

/// How a step that returned `result` ended.
pub(crate) fn ending(
    ctx: &mut ExecutorContext<'_>,
    result: &Result<(), PipelineError>,
) -> StepState {
    let failed_upstream = std::mem::take(&mut ctx.steps.failed_upstream);
    match result {
        // A step that sees the run's failure stop returns `Ok` early.
        Ok(()) if ctx.failure_stop.is_stopped() => StepState::Stopped,
        Ok(()) => StepState::Finished,
        Err(error) if failed_upstream || is_explicit_cancellation(error) => StepState::Stopped,
        Err(_) => StepState::Failed,
    }
}

/// A turn being reported.
pub(crate) struct Turn {
    /// Sink errors the run had collected before the turn.
    errors_before: usize,
}

/// Report the steps whose work starts with the turn of `node_idx`: the node,
/// the Sources it reads directly, and the Sink writing beside it. `None` when
/// the run is not observed or the node's work is done elsewhere.
pub(crate) fn begin_turn(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
) -> Option<Turn> {
    ctx.steps.observer.as_ref()?;
    let node = &current_dag.graph[node_idx];
    let top_level = ctx.composition_call_sites.is_empty();
    let elsewhere = match node {
        PlanNode::Source { name, .. } => top_level && ctx.source_is_read_by_its_reader(name),
        PlanNode::Sink { .. } => top_level && ctx.streaming_sink_nodes.contains(&node_idx),
        _ => false,
    };
    if elsewhere || ctx.runs_outside_its_turn(current_dag, node_idx) {
        return None;
    }
    for source in sources_read_directly(ctx, current_dag, node_idx) {
        begin(ctx, &source, "source");
    }
    begin(ctx, node.name(), node.kind_name());
    if top_level {
        let sink = ctx
            .streaming_output_tasks
            .iter()
            .find(|sink| sink.producer == node_idx)
            .map(|sink| sink.sink.clone());
        if let Some(sink) = sink {
            begin(ctx, &sink, "sink");
        }
    }
    Some(Turn {
        errors_before: ctx.output_errors.len(),
    })
}

/// Report how the turn of `node_idx` ended.
pub(crate) fn end_turn(
    ctx: &mut ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
    turn: Turn,
    result: &Result<(), PipelineError>,
) {
    let node = &current_dag.graph[node_idx];
    let state = ending(ctx, result);
    if matches!(node, PlanNode::Sink { .. }) {
        // A Sink's errors are collected, not returned.
        sink_errors(ctx, node.name(), turn.errors_before);
        if state == StepState::Finished && ctx.correlation_buffers.is_some() {
            return;
        }
    }
    end(ctx, node.name(), state);
    for source in sources_read_directly(ctx, current_dag, node_idx) {
        end(ctx, &source, StepState::Stopped);
    }
    if matches!(node, PlanNode::CorrelationCommit { .. }) && state == StepState::Finished {
        // Every Sink that waited for its groups has now written them.
        while let Some(at) = ctx.steps.open.iter().position(|open| open.kind == "sink") {
            ctx.steps.close(at, StepState::Finished);
        }
    }
}

/// Report the Sink `name` as ended when the run collected an error since it
/// held `errors_before`.
pub(crate) fn sink_errors(ctx: &mut ExecutorContext<'_>, name: &str, errors_before: usize) {
    let new = &ctx.output_errors[errors_before..];
    let state = match new.iter().all(is_explicit_cancellation) {
        _ if new.is_empty() => return,
        true => StepState::Stopped,
        false => StepState::Failed,
    };
    end(ctx, name, state);
}

/// The Source `name` reached the end of its input. Ends it only where another
/// step reads it; elsewhere its own turn still has work to do.
pub(crate) fn source_ended(ctx: &mut ExecutorContext<'_>, name: &str) {
    if ctx.composition_call_sites.is_empty() && ctx.source_is_read_by_its_reader(name) {
        end(ctx, name, StepState::Finished);
    }
}

/// Reading the Source `name` failed or was cancelled. Where another step reads
/// it, that step returns the error and did not fail itself.
pub(crate) fn source_failed(ctx: &mut ExecutorContext<'_>, name: &str, error: &PipelineError) {
    if ctx.composition_call_sites.is_empty() && ctx.source_is_read_by_its_reader(name) {
        let state = if is_explicit_cancellation(error) {
            StepState::Stopped
        } else {
            StepState::Failed
        };
        end(ctx, name, state);
        ctx.steps.failed_upstream = true;
    }
}

/// Report every step still running once the walk is over as stopped: Sinks
/// whose correlation groups were never committed.
pub(crate) fn end_walk(ctx: &mut ExecutorContext<'_>) {
    while !ctx.steps.open.is_empty() {
        ctx.steps.close(0, StepState::Stopped);
    }
}

fn sources_read_directly(
    ctx: &ExecutorContext<'_>,
    current_dag: &ExecutionPlanDag,
    node_idx: NodeIndex,
) -> Vec<String> {
    if !ctx.composition_call_sites.is_empty() || ctx.fused_sources.is_empty() {
        return Vec::new();
    }
    current_dag
        .graph
        .neighbors_directed(node_idx, Direction::Incoming)
        .filter_map(|feeding| match &current_dag.graph[feeding] {
            PlanNode::Source { name, .. } if ctx.source_is_read_by_its_reader(name) => {
                Some(name.clone())
            }
            _ => None,
        })
        .collect()
}

/// Report `rows` when the walk is inside a body and the run is observed.
pub(crate) fn report(
    ctx: &ExecutorContext<'_>,
    node: &PlanNode,
    port: Option<&str>,
    rows: &[(Record, SourceRowId)],
) {
    report_rows(ctx, node, port, rows, ctx.in_deferred_dispatch);
}

/// [`report`] for rows the commit computed anew outside the step's turn.
pub(crate) fn report_again(
    ctx: &ExecutorContext<'_>,
    node: &PlanNode,
    rows: &[(Record, SourceRowId)],
) {
    report_rows(ctx, node, None, rows, true);
}

fn report_rows(
    ctx: &ExecutorContext<'_>,
    node: &PlanNode,
    port: Option<&str>,
    rows: &[(Record, SourceRowId)],
    again: bool,
) {
    let Some(observer) = &ctx.steps.observer else {
        return;
    };
    if ctx.composition_call_sites.is_empty() {
        return;
    }
    observer.emitted(StepEmit {
        step: Step {
            calls: &ctx.composition_call_sites,
            name: node.name(),
            kind: node.kind_name(),
        },
        port,
        rows,
        again,
    });
}

/// Whether the walk is inside a body whose steps are being reported.
pub(crate) fn observed(ctx: &ExecutorContext<'_>) -> bool {
    ctx.steps.observer.is_some() && !ctx.composition_call_sites.is_empty()
}
