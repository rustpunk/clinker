//! Drive an admitted virtual source and the compiled row dispatcher. The
//! capture terminal has no source opener, successor graph or output registry.
mod ancestors;
#[cfg(test)]
mod replay_tests;
use super::{
    Cut, Error, Event, Observations, Operation, PlanNode, Recorder, Resources, RunPolicy, Snapshot,
};
use crate::executor::{
    EmittedLayout,
    route_dispatch::RouteDispatch,
    schema_check::check_input_schema,
    transform::{TransformOutput, bind_transform, evaluate_single_transform},
};
use ancestors::Ancestors;
use clinker_plan::config::ErrorStrategy;
use clinker_record::{Record, Schema, owned_storage::SharedStorage};
use cxl::eval::{EvalContext, FixedClock, StableEvalContext};
use cxl::eval::{ProgramEvaluator, SkipReason};
use std::{borrow::Cow, sync::Arc};

/// Completed execution of a planner-selected virtual cut. Only the
/// executor can construct this. It does not establish baseline equality.
pub struct Execution(Observations);

impl Execution {
    /// Transfer the complete, private result to the session handoff.
    pub fn into_observations(self) -> Observations {
        self.0
    }
}

impl RunPolicy {
    /// Run a record capture along a planner-bound Route or Transform path on an authorized
    /// virtual snapshot. Requires the compiled source layout and metadata.
    /// A before selection ends at the target input and never binds the target.
    /// The host validates field types, source identity and snapshot order.
    /// No authored I/O, DLQ, telemetry or publishing capability is supplied.
    pub fn dispatch_virtual_cut(
        self,
        cut: Cut<'_>,
        input: Snapshot<'_>,
        resources: Resources<'_>,
        scratch: &mut [u8],
    ) -> Result<Execution, Error> {
        let result = Recorder::bind(self, cut, super::Input::Snapshot(input), resources)
            .and_then(|recorder| recorder.dispatch(scratch));
        scratch.fill(0);
        result
    }
}

// The planner excludes clock, document and run-context reads. Supply only
// the effective static values used by the admitted typed programs.
fn context(cut: &Cut<'_>) -> StableEvalContext {
    let epoch = chrono::DateTime::UNIX_EPOCH.naive_utc();
    StableEvalContext {
        clock: Box::new(FixedClock(epoch)),
        pipeline_start_time: epoch,
        pipeline_name: Arc::from(""),
        pipeline_execution_id: Arc::from(""),
        pipeline_batch_id: Arc::from(""),
        pipeline_counters: Default::default(),
        pipeline_vars: Default::default(),
        source_vars: Default::default(),
        source_input_arcs: Default::default(),
        static_vars: Arc::new(
            cut.static_inputs()
                .map(|(name, value)| (name.to_owned(), value.clone()))
                .collect(),
        ),
    }
}

enum Operator<'a> {
    Captured(&'a SharedStorage<Schema>),
    CaptureInput,
    Route(RouteDispatch<'a>),
    Transform {
        name: &'a str,
        schema: &'a SharedStorage<Schema>,
        evaluator: Box<ProgramEvaluator>,
        layout: EmittedLayout,
    },
}

fn same_layout(actual: &Schema, expected: &Schema) -> bool {
    actual.columns() == expected.columns()
        && (0..expected.column_count())
            .all(|i| expected.field_metadata(i) == actual.field_metadata(i))
}

enum Work<'a> {
    Apply(usize, u64, Cow<'a, Record>),
    Emit(usize, u64, std::vec::IntoIter<TransformOutput>),
}

struct Walk<'a> {
    schema: &'a SharedStorage<Schema>,
    strategy: ErrorStrategy,
    stable: StableEvalContext,
    operators: Vec<Operator<'a>>,
    empty: Arc<str>,
}

// A replay can only be driven by the executor's private retained stream.
pub(in crate::executor::debugger) struct Replay<'a> {
    recorder: Recorder<'a, 'static>,
    walk: Walk<'a>,
    ancestors: Option<Ancestors>,
}

impl<'a> Replay<'a> {
    pub(in crate::executor::debugger) fn new(
        policy: RunPolicy,
        cut: Cut<'a>,
        revision: [u8; 32],
        resources: Resources<'_>,
    ) -> Result<Self, Error> {
        let recorder = Recorder::bind(policy, cut, super::Input::Retained(revision), resources)?;
        let walk = recorder.bind_walk(false)?;
        Ok(Self {
            recorder,
            walk,
            ancestors: None,
        })
    }

    pub(in crate::executor::debugger) fn edited(
        policy: RunPolicy,
        fragment: clinker_plan::plan::debugger::cut::ReplayFragment<'a>,
        revision: [u8; 32],
        resources: Resources<'_>,
    ) -> Result<Self, Error> {
        let outputs = fragment.original_outputs();
        Self::target(policy, fragment.into_cut(), revision, resources, outputs)
    }

    // Called only after replay_fragment admits the pair. Reproduce the
    // original target at the exact boundary the edit will consume.
    pub(in crate::executor::debugger) fn original_target(
        policy: RunPolicy,
        cut: Cut<'a>,
        revision: [u8; 32],
        resources: Resources<'_>,
    ) -> Result<Self, Error> {
        let outputs = cut.terminals().len();
        Self::target(policy, cut, revision, resources, outputs)
    }

    fn target(
        policy: RunPolicy,
        cut: Cut<'a>,
        revision: [u8; 32],
        resources: Resources<'_>,
        outputs: usize,
    ) -> Result<Self, Error> {
        let recorder = Recorder::bind(policy, cut, super::Input::Retained(revision), resources)?;
        let walk = recorder.bind_walk(true)?;
        let ancestors = Some(Ancestors::new(outputs, recorder.manifest.stages.len()));
        Ok(Self {
            recorder,
            walk,
            ancestors,
        })
    }

    pub(in crate::executor::debugger) fn frame(
        &mut self,
        frame: &[u8],
        atoms: usize,
        scratch: &mut [u8],
    ) -> Result<(), Error> {
        use super::transcript;
        let (pos, event) = transcript::decode(frame).map_err(Error::Encoding)?;
        if pos.parent.is_some() {
            if let Some(ancestors) = &mut self.ancestors {
                return ancestors.forward(
                    &mut self.recorder,
                    &mut self.walk,
                    pos,
                    event,
                    atoms,
                    scratch,
                );
            }
            return Ok(());
        }
        let transcript::View::Row(origin, row) = event else {
            return Err(Error::Coverage);
        };
        let recorder = &mut self.recorder;
        let mut store = recorder.store.take().ok_or(Error::Coverage)?;
        store.charge_read(recorder.id)?;
        recorder.manifest.reads += 1;
        if pos.port != 0
            || origin.source != 0
            || origin.ordinal != recorder.manifest.reads
            // The original sequence includes the original output fan-out.
            // An edit can change it. Source ordinals must still be contiguous.
            || (self.ancestors.is_none() && pos.sequence != recorder.manifest.events)
        {
            return Err(Error::Coverage);
        }
        let record =
            transcript::restore_input(row, self.walk.schema, atoms).map_err(Error::Encoding)?;
        recorder.append(&mut store, None, 0, Event::Row(origin, &record), scratch)?;
        recorder.store = Some(store);
        if let Some(ancestors) = &mut self.ancestors {
            ancestors.source(pos.sequence, recorder.manifest.events - 1)?;
        }
        if self.ancestors.is_none() || recorder.manifest.stages.is_empty() {
            recorder.apply(&mut self.walk, origin.ordinal, &record, scratch)?;
        }
        recorder.manifest.inputs += 1;
        Ok(())
    }

    pub(in crate::executor::debugger) fn finish(mut self) -> Result<Execution, Error> {
        if let Some(ancestors) = &self.ancestors {
            ancestors.complete()?;
        }
        let recorder = &mut self.recorder;
        recorder
            .store
            .as_mut()
            .ok_or(Error::Coverage)?
            .charge_read(recorder.id)?;
        recorder.manifest.reads += 1;
        recorder.eof = true;
        self.recorder.seal().map(Execution)
    }
}

impl<'plan> Recorder<'plan, '_> {
    fn bind_walk(&self, target_only: bool) -> Result<Walk<'plan>, Error> {
        let cut = self.store.as_ref().ok_or(Error::Coverage)?.cut();
        // Only caller-supplied top-level sources can seed a body. Never
        // activate authored readers or substitute a synthetic port by name.
        if !cut.steps()[0].boundary.address.call_path().is_empty() {
            return Err(Error::Unsupported);
        }
        let schema = cut.steps()[0]
            .direct_record_schema
            .ok_or(Error::Unsupported)?;
        let strategy = cut.error_strategy();
        let stable = context(cut);
        let mut operators = Vec::new();
        let mut layout = schema;
        for (index, step) in cut.steps()[1..].iter().enumerate() {
            let Operation::Dispatch(node, _) = step.operation else {
                return Err(Error::Unsupported);
            };
            if target_only && index < self.manifest.stages.len() {
                match node {
                    PlanNode::Transform { output_schema, .. } => layout = output_schema,
                    PlanNode::Route { .. } => {}
                    _ => return Err(Error::Unsupported),
                }
                operators.push(Operator::Captured(layout));
                continue;
            }
            operators.push(match node {
                PlanNode::Route { .. } => {
                    Operator::Route(RouteDispatch::bind(node).map_err(|_| Error::Unsupported)?)
                }
                PlanNode::Transform {
                    name,
                    resolved: Some(payload),
                    output_schema,
                    has_distinct: false,
                    ..
                } => Operator::Transform {
                    name,
                    schema: output_schema,
                    evaluator: Box::new(bind_transform(payload, false)),
                    layout: EmittedLayout::default(),
                },
                _ => return Err(Error::Unsupported),
            });
        }
        if self.manifest.operator == super::Operator::Input {
            operators.push(Operator::CaptureInput);
        }
        let empty = Arc::<str>::from("");
        Ok(Walk {
            schema,
            strategy,
            stable,
            operators,
            empty,
        })
    }

    fn dispatch(mut self, scratch: &mut [u8]) -> Result<Execution, Error> {
        let mut walk = self.bind_walk(false)?;
        while let Some((ordinal, record)) = self.next_input(scratch)? {
            self.apply(&mut walk, ordinal, record, scratch)?;
            self.pending = None;
            self.manifest.inputs += 1;
        }
        self.seal().map(Execution)
    }

    fn apply(
        &mut self,
        walk: &mut Walk<'plan>,
        ordinal: u64,
        record: &Record,
        scratch: &mut [u8],
    ) -> Result<(), Error> {
        if !same_layout(record.schema(), walk.schema) {
            return Err(Error::Schema);
        }
        self.apply_at(walk, ordinal, record, scratch, 0, self.manifest.events - 1)
    }

    fn apply_at(
        &mut self,
        walk: &mut Walk<'plan>,
        ordinal: u64,
        record: &Record,
        scratch: &mut [u8],
        index: usize,
        parent: u64,
    ) -> Result<(), Error> {
        let Walk {
            schema: _,
            strategy,
            stable,
            operators,
            empty,
        } = walk;
        let strategy = *strategy;
        let mut work = Vec::new();
        work.push(Work::Apply(index, parent, Cow::Borrowed(record)));
        while let Some(task) = work.pop() {
            // Keep only unfinished production iterators along the current
            // path. Never collect the Cartesian product of expansions.
            let (index, parent, record) = match task {
                Work::Apply(index, parent, row) => (index, parent, row),
                Work::Emit(index, parent, mut outputs) => {
                    let Some((row, status)) = outputs.next() else {
                        continue;
                    };
                    let Operator::Transform { schema, .. } = &operators[index] else {
                        return Err(Error::Unsupported);
                    };
                    if status.is_err() {
                        return Err(Error::Unsupported);
                    }
                    if !same_layout(row.schema(), schema) {
                        return Err(Error::Schema);
                    }
                    if outputs.len() != 0 {
                        work.push(Work::Emit(index, parent, outputs));
                    }
                    let seq = self.record_event(
                        index,
                        parent,
                        0,
                        Event::Row(self.origin(), &row),
                        scratch,
                    )?;
                    if index + 1 < operators.len() {
                        work.push(Work::Apply(index + 1, seq, Cow::Owned(row)));
                    }
                    continue;
                }
            };
            // The planner resolves synthetic ports to the exact caller
            // edge. Production seeds each body with unchanged records.
            let cut = self.store.as_ref().ok_or(Error::Coverage)?.cut();
            let (consumer, layouts) = match cut.steps().get(index + 1) {
                Some(step) => (&step.boundary.address, &step.input_layouts),
                None => (
                    &cut.request().target.address,
                    &cut.terminals()[0].input_layouts,
                ),
            };
            for expected in layouts {
                check_input_schema(
                    expected,
                    record.schema(),
                    consumer.node_name(),
                    "composition",
                    cut.steps()[index].boundary.address.node_name(),
                )
                .map_err(|_| Error::Schema)?;
            }
            let ctx = EvalContext {
                stable,
                source_file: empty,
                source_row: ordinal,
                source_path: empty,
                source_count: None,
                source_batch: empty,
                ingestion_timestamp: stable.pipeline_start_time,
                source_name: empty,
                doc_ctx: record.doc_ctx(),
            };
            #[cfg(test)]
            replay_tests::record(index + 1 == operators.len());
            let error = match &mut operators[index] {
                Operator::Captured(_) => return Err(Error::Unsupported),
                Operator::CaptureInput => {
                    self.record_event(
                        index,
                        parent,
                        0,
                        Event::Row(self.origin(), &record),
                        scratch,
                    )?;
                    continue;
                }
                Operator::Route(route) => match route
                    .dispatch(&record, &ctx, strategy)
                    .map_err(|_| Error::FailFast)?
                {
                    Ok(names) => {
                        let mut next = None;
                        if names.is_empty() {
                            return Err(Error::Port);
                        }
                        let mut start = 0;
                        for name in names {
                            let stage = self.manifest.stages.get(index);
                            let ports = stage.map_or(&self.manifest.ports, |s| &s.ports);
                            let port = ports
                                .iter()
                                .enumerate()
                                .skip(start)
                                .find(|(_, p)| p.name.as_ref() == Some(&name))
                                .map(|(index, _)| index)
                                .ok_or(Error::Port)?;
                            start = port + 1;
                            let forward = stage.is_some_and(|s| s.forward == port);
                            let seq = self.record_event(
                                index,
                                parent,
                                port,
                                Event::Row(self.origin(), &record),
                                scratch,
                            )?;
                            if forward {
                                next = Some(seq);
                            }
                        }
                        if let Some(seq) = next {
                            work.push(Work::Apply(index + 1, seq, record));
                        }
                        continue;
                    }
                    Err(error) => error,
                },
                Operator::Transform {
                    name,
                    evaluator,
                    layout,
                    ..
                } => match evaluate_single_transform(&record, name, evaluator, &ctx, layout) {
                    Ok(outputs) => {
                        if matches!(outputs.as_slice(), [(_, Err(SkipReason::Filtered))]) {
                            self.record_event(
                                index,
                                parent,
                                0,
                                Event::Dropped(self.origin()),
                                scratch,
                            )?;
                        } else if outputs.is_empty() {
                            return Err(Error::Coverage);
                        } else {
                            work.push(Work::Emit(index, parent, outputs.into_iter()));
                        }
                        continue;
                    }
                    Err(_) if strategy == ErrorStrategy::FailFast => {
                        return Err(Error::FailFast);
                    }
                    Err((_, error)) => error,
                },
            };
            let mut buffer = [0u8; 4096];
            let message = diagnostic(&error, &mut buffer)?;
            self.record_event(
                index,
                parent,
                0,
                Event::Rejected(
                    self.origin(),
                    super::transcript::RejectCause::classify(&error),
                    message,
                ),
                scratch,
            )?;
        }
        Ok(())
    }
    fn record_event(
        &mut self,
        index: usize,
        parent: u64,
        port: usize,
        event: Event<'_>,
        scratch: &mut [u8],
    ) -> Result<u64, Error> {
        let m = &mut self.manifest;
        let seq = m.events;
        let (offset, ports, dropped, rejected) = match m.stages.get_mut(index) {
            Some(stage) => (
                stage.offset,
                &mut stage.ports,
                &mut stage.dropped,
                &mut stage.rejected,
            ),
            None => (0, &mut m.ports, &mut m.dropped, &mut m.rejected),
        };
        let output = ports.get_mut(port).ok_or(Error::Port)?;
        match event {
            Event::Row(..) => output.rows += 1,
            Event::Dropped(_) => *dropped += 1,
            Event::Rejected(..) => *rejected += 1,
            _ => return Err(Error::Unsupported),
        }
        let mut store = self.store.take().ok_or(Error::Coverage)?;
        self.append(&mut store, Some(parent), offset + port, event, scratch)?;
        self.store = Some(store);
        Ok(seq)
    }
}

// Keep private errors bounded. A truncated message cannot establish
// equality between two rejected inputs.
fn diagnostic<'a>(error: &cxl::eval::EvalError, buffer: &'a mut [u8]) -> Result<&'a str, Error> {
    use std::io::Write;
    let mut writer = &mut buffer[..];
    write!(writer, "{error}").map_err(|_| Error::Encoding(super::transcript::Error::Capacity))?;
    let remaining = writer.len();
    std::str::from_utf8(&buffer[..buffer.len() - remaining]).map_err(|_| Error::Manifest)
}

#[test]
fn oversized_private_diagnostic_is_never_truncated() {
    let error =
        cxl::eval::EvalError::conversion_failed("x".repeat(4096), "int", Default::default());
    assert_eq!(
        diagnostic(&error, &mut [0; 4096]),
        Err(Error::Encoding(super::transcript::Error::Capacity))
    );
    let full = error.to_string();
    let mut slot = vec![0; full.len()];
    assert_eq!(diagnostic(&error, &mut slot), Ok(full.as_str()));
}
