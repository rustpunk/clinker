//! Finite, non-publishing dispatch of an admitted multi-input graph.
//! All work is bounded by the same ledger, row and frame limits. No
//! projection crosses the worker boundary until the whole run succeeds.
#[cfg(all(test, feature = "bench-alloc"))]
#[global_allocator]
pub(crate) static TEST_HEAP: clinker_bench_support::alloc::AccountingAlloc =
    clinker_bench_support::alloc::AccountingAlloc::new();

mod partition;
use super::store::BatchPages;
use super::transcript::{self, Event, Origin, Position};
use crate::{
    executor::{
        EmittedLayout, SourceRowId, combine_dispatch, merge_dispatch,
        route_dispatch::RouteDispatch,
        transform::{bind_transform, evaluate_single_transform},
    },
    pipeline::memory::{
        MemoryArbitrator,
        ledger::{Grant, Requester},
    },
    preview::{Error, Limits, Snapshot},
};
use clinker_plan::plan::{
    PlanNodeId,
    debugger::cut::{BatchEdge, BatchStep},
    execution::PlanNode,
};
use clinker_record::Record;
use combine_dispatch::preview::{Build, Decisions, Observation, ProbeDecision};
use cxl::eval::{EvalContext, FixedClock, SkipReason, StableEvalContext};
use std::{collections::HashMap, rc::Rc, sync::Arc};

type Item = (Record, SourceRowId);
type Streams<'p> = HashMap<(PlanNodeId, Option<&'p str>), Rows>;
// Keep only the compiled layout alongside the private frames. No second
// input-sized index or Vec<Record> is needed to follow a data edge.
struct Rows {
    pages: BatchPages,
    schema: Option<clinker_record::owned_storage::SharedStorage<clinker_record::Schema>>,
}

impl Rows {
    fn visit(
        &self,
        batch: &Batch<'_>,
        mut apply: impl FnMut(Record, SourceRowId, u64) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.visit_frames(
            batch,
            |_, _| Ok(()),
            |record, id, seq, _| apply(record, id, seq),
        )
    }

    fn visit_frames(
        &self,
        batch: &Batch<'_>,
        mut before_restore: impl FnMut(&transcript::Row<'_>, usize) -> Result<(), Error>,
        mut apply: impl FnMut(Record, SourceRowId, u64, &[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.pages.visit(|frame| {
            (batch.poll)()?;
            let (position, transcript::View::Row(origin, row)) =
                transcript::decode(frame).map_err(|_| Error::Incompatible)?
            else {
                return Err(Error::Incompatible);
            };
            let input = batch
                .inputs
                .get(origin.source as usize)
                .ok_or(Error::Incompatible)?;
            let node = batch
                .steps
                .iter()
                .find(|s| &s.address == input.source)
                .ok_or(Error::Incompatible)?;
            before_restore(&row, frame.len())?;
            let record = transcript::restore_input(
                row,
                self.schema.as_ref().ok_or(Error::Incomplete)?,
                batch.atoms,
            )
            .map_err(|e| {
                if e == transcript::Error::Capacity {
                    Error::Budget
                } else {
                    Error::Incompatible
                }
            })?;
            apply(
                record,
                SourceRowId::new(node.node.id(), origin.ordinal),
                position.sequence,
                frame,
            )
        })
    }

    // The live hash kernel needs its build arm together. Materialize only
    // this side and keep its charge until the probe finishes.
    fn build(&self, batch: &Batch<'_>) -> Result<Build, Error> {
        let count = self.pages.len()?;
        let bytes = count
            .checked_mul(std::mem::size_of::<Item>())
            .ok_or(Error::Budget)?;
        let mut charge = batch
            .budget
            .reserve(bytes as u64, Requester::governed())
            .map_err(|_| Error::Budget)?;
        // Two rows with identical source identities may be distinct emissions
        // of an earlier join. Keep their exact positions in hash insertion order.
        let sequence_charge = batch
            .budget
            .reserve(
                count
                    .checked_mul(std::mem::size_of::<u64>())
                    .ok_or(Error::Budget)? as u64,
                Requester::governed(),
            )
            .map_err(|_| Error::Budget)?;
        let mut sequences = Vec::new();
        sequences
            .try_reserve_exact(count)
            .map_err(|_| Error::Budget)?;
        let mut rows = Vec::new();
        rows.try_reserve_exact(count).map_err(|_| Error::Budget)?;
        self.visit(batch, |record, id, sequence| {
            sequences.push(sequence);
            charge
                .try_grow(record.estimated_heap_size() as u64)
                .map_err(|_| Error::Budget)?;
            rows.push((record, id));
            Ok(())
        })?;
        Ok(Build {
            items: rows,
            sequences,
            sequence_charge,
            charge,
        })
    }
}

pub(crate) struct Batch<'a> {
    pub strategy: clinker_plan::config::ErrorStrategy,
    pub steps: &'a [BatchStep<'a>],
    pub inputs: &'a [&'a Snapshot<'a>],
    pub vars: indexmap::IndexMap<String, clinker_record::Value>,
    pub budget: &'a Arc<MemoryArbitrator>,
    pub root: &'a std::path::Path,
    pub revoked: crate::pipeline::shutdown::ShutdownToken,
    pub retain: bool,
    pub atoms: usize,
    pub limits: Limits,
    pub poll: &'a dyn Fn() -> Result<(), Error>,
}

// Each alias owns one handle. A shared producer retains one sealed spool
// and its metadata charge regardless of the number of aliases.
struct Ingress {
    arms: Vec<Rc<(BatchPages, Grant)>>,
    decisions: Option<Decisions>,
    _handles: Grant,
}

pub(crate) struct Output {
    ingress: Option<Ingress>,
    pages: Option<BatchPages>,
    pub digest: blake3::Hash,
    pub events: u64,
    pub frame_bytes: u64,
}

impl Output {
    pub(crate) fn join_decisions(&self) -> Result<Option<&Decisions>, Error> {
        Ok(self
            .ingress
            .as_ref()
            .ok_or(Error::Denied)?
            .decisions
            .as_ref())
    }

    pub(crate) fn join_sizes(&self) -> Result<([usize; 2], usize), Error> {
        let [left, right] = self.ingress.as_ref().ok_or(Error::Denied)?.arms.as_slice() else {
            return Err(Error::Incompatible);
        };
        Ok((
            [left.0.len()?, right.0.len()?],
            self.pages.as_ref().ok_or(Error::Incomplete)?.len()?,
        ))
    }

    pub(crate) fn visit_input(
        &self,
        index: usize,
        visit: impl FnMut(&[u8]) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.ingress
            .as_ref()
            .and_then(|i| i.arms.get(index))
            .ok_or(Error::Denied)?
            .0
            .visit(visit)
    }
    pub(crate) fn visit(&self, visit: impl FnMut(&[u8]) -> Result<(), Error>) -> Result<(), Error> {
        self.pages.as_ref().ok_or(Error::Incomplete)?.visit(visit)
    }
    pub(crate) fn usage(&self) -> Result<crate::preview::MultiStorageReport, Error> {
        Ok(self.pages.as_ref().ok_or(Error::Incomplete)?.usage())
    }
}

struct Meter<'a> {
    target: u32,
    sources: HashMap<clinker_plan::plan::PlanNodeId, u32>,
    retain: bool,
    scratch: &'a mut [u8],
    left: u64,
    events: u64,
    limits: Limits,
    hash: blake3::Hasher,
    poll: &'a dyn Fn() -> Result<(), Error>,
}

impl Meter<'_> {
    fn push(
        &mut self,
        rows: &mut Rows,
        slot: u32,
        item: Item,
        parent: Option<u64>,
    ) -> Result<(), Error> {
        self.push_to(rows, slot, 0, item, parent, None)
    }

    fn push_to(
        &mut self,
        rows: &mut Rows,
        slot: u32,
        terminal: u32,
        item: Item,
        parent: Option<u64>,
        lookup: Option<(SourceRowId, u64)>,
    ) -> Result<(), Error> {
        let (record, id) = &item;
        let origin = self.origin(*id)?;
        let event = match lookup {
            None => Event::Row(origin, record),
            Some((source, sequence)) => {
                Event::Joined(origin, self.origin(source)?, sequence, record)
            }
        };
        let size = self.write(slot, terminal, parent, event)?;
        if slot != self.target || self.retain {
            rows.schema.get_or_insert_with(|| record.schema().clone());
            rows.pages.append(&self.scratch[..size])?;
        }
        Ok(())
    }

    fn origin(&self, id: SourceRowId) -> Result<Origin, Error> {
        Ok(Origin {
            source: *self.sources.get(&id.source()).ok_or(Error::Incomplete)?,
            ordinal: id.ordinal(),
        })
    }

    fn stopped(
        &mut self,
        rows: &mut Rows,
        slot: u32,
        id: SourceRowId,
        parent: u64,
        cause: Option<transcript::RejectCause>,
    ) -> Result<(), Error> {
        let origin = self.origin(id)?;
        // Only keep the closed reason. Diagnostics may contain input values.
        let event = match cause {
            None => Event::Dropped(origin),
            Some(reason) => Event::Rejected(origin, reason, ""),
        };
        let size = self.write(slot, 0, Some(parent), event)?;
        // Stops count toward replay and quotas but never enter a consumer stream.
        if slot == self.target && self.retain {
            rows.pages.append(&self.scratch[..size])?;
        }
        Ok(())
    }

    fn write(
        &mut self,
        slot: u32,
        terminal: u32,
        parent: Option<u64>,
        event: Event<'_>,
    ) -> Result<usize, Error> {
        (self.poll)()?;
        if self.events >= self.limits.rows.get() {
            return Err(Error::Budget);
        }
        let pos = Position {
            sequence: self.events,
            // The final spool interleaves every terminal in dispatch order.
            // Intermediate streams are already partitioned by producer port.
            port: if slot == self.target { terminal } else { slot },
            // The immediate input event stays distinct from both the driving
            // source ordinal and any matched lookup source.
            parent,
        };
        let size = transcript::encode(self.scratch, pos, event).map_err(|_| Error::Budget)?;
        self.left = self.left.checked_sub(size as u64).ok_or(Error::Budget)?;
        self.hash.update(&self.scratch[..size]);
        self.events += 1;
        Ok(size)
    }
}

impl<'a> Batch<'a> {
    pub fn run(
        mut self,
        scratch: &mut [u8],
        keep_inputs: bool,
        mut watch: Option<&mut combine_dispatch::preview::Watch>,
    ) -> Result<Output, Error> {
        let epoch = chrono::DateTime::UNIX_EPOCH.naive_utc();
        let empty = Arc::<str>::from("");
        let stable = StableEvalContext {
            clock: Box::new(FixedClock(epoch)),
            pipeline_start_time: epoch,
            pipeline_name: empty.clone(),
            pipeline_execution_id: empty.clone(),
            pipeline_batch_id: empty.clone(),
            pipeline_counters: Default::default(),
            pipeline_vars: Default::default(),
            source_vars: Default::default(),
            source_input_arcs: Default::default(),
            static_vars: Arc::new(std::mem::take(&mut self.vars)),
        };
        let mut meter = Meter {
            sources: HashMap::new(),
            target: u32::try_from(self.steps.len().checked_sub(1).ok_or(Error::Incomplete)?)
                .map_err(|_| Error::Budget)?,
            retain: self.retain,
            scratch,
            left: self.limits.bytes.get(),
            events: 0,
            limits: self.limits,
            hash: blake3::Hasher::new(),
            poll: self.poll,
        };
        let new_rows = || -> Result<Rows, Error> {
            Ok(Rows {
                pages: BatchPages::new(self.budget.clone(), self.root, self.revoked.clone())?,
                schema: None,
            })
        };
        // A bare Cull reference and its explicit main alias consume the
        // same pages. Use the same key for lookup and last-reader release.
        let stream_key = |arm: &BatchEdge<'a>| {
            let port = arm
                .port
                .filter(|p| *p != "main" || !matches!(arm.producer, PlanNode::Cull { .. }));
            (arm.producer.id(), port)
        };
        let mut streams = Streams::new();
        let mut ingress = None;
        let mut decisions = None;
        let mut readers = HashMap::new();
        for arm in self.steps.iter().flat_map(|step| &step.inputs) {
            *readers.entry(stream_key(arm)).or_insert(0usize) += 1;
        }
        for (index, step) in self.steps.iter().enumerate() {
            let node = step.node;
            (self.poll)()?;
            let slot = u32::try_from(index).map_err(|_| Error::Budget)?;
            let name = node.name();
            let arms = &step.inputs;
            let stream = |arm: &BatchEdge<'a>| -> Result<&Rows, Error> {
                let rows = streams.get(&stream_key(arm)).ok_or(Error::Incomplete)?;
                // Restoring a frame checks it against the sealed stream layout.
                // Every crossed port must accept that same unchanged layout.
                if let Some(schema) = &rows.schema {
                    for crossing in &arm.crossings {
                        crate::executor::schema_check::check_input_schema(
                            crossing.layout,
                            schema,
                            name,
                            "composition",
                            arm.producer.name(),
                        )
                        .map_err(|_| Error::Incompatible)?;
                    }
                }
                Ok(rows)
            };
            let mut rows = new_rows()?;
            let mut branches = HashMap::new();
            let base = EvalContext {
                stable: &stable,
                source_file: &empty,
                source_path: &empty,
                source_row: 0,
                source_count: None,
                source_batch: &empty,
                source_name: &empty,
                ingestion_timestamp: epoch,
                doc_ctx: clinker_record::synthetic_document_context_ref(),
            };
            match node {
                PlanNode::Source { .. } => {
                    let (manifest_index, input) = self
                        .inputs
                        .iter()
                        .enumerate()
                        .find(|(_, s)| s.source == &step.address)
                        .ok_or(Error::Incomplete)?;
                    meter.sources.insert(
                        node.id(),
                        u32::try_from(manifest_index).map_err(|_| Error::Budget)?,
                    );
                    for (i, row) in input.rows.iter().enumerate() {
                        meter.push(
                            &mut rows,
                            slot,
                            (row.clone(), SourceRowId::new(node.id(), i as u64 + 1)),
                            None,
                        )?;
                    }
                }
                PlanNode::Merge { output_schema, .. } => {
                    for arm in arms {
                        stream(arm)?.visit(&self, |row, id, parent| {
                            let merged = merge_dispatch::canonical_record(
                                output_schema,
                                row,
                                name,
                                arm.local,
                            )
                            .map_err(|_| Error::Incompatible)?;
                            meter.push(&mut rows, slot, (merged, id), Some(parent))
                        })?;
                    }
                }
                PlanNode::Combine {
                    driving_input,
                    combine_inputs: Some(inputs),
                    build_inputs,
                    ..
                } => {
                    let [build] = build_inputs.as_slice() else {
                        return Err(Error::Unsupported);
                    };
                    let side = |alias: &str| {
                        stream(
                            inputs
                                .get_index_of(alias)
                                .and_then(|i| arms.get(i))
                                .ok_or(Error::Incomplete)?,
                        )
                    };
                    let driver = side(driving_input)?;
                    let build = side(build)?.build(&self)?;
                    let observation = if slot != meter.target {
                        None
                    } else if keep_inputs && build.items.len() <= 100 && driver.pages.len()? <= 100
                    {
                        Some(Observation::Retained(
                            decisions.insert([ProbeDecision::default(); 100]),
                        ))
                    } else {
                        watch.take().map(Observation::Driver)
                    };
                    combine_dispatch::preview::probe(
                        node,
                        |apply| driver.visit(&self, apply),
                        build,
                        &base,
                        self.budget,
                        observation,
                        |item| match item {
                            None => (self.poll)(),
                            Some((item, parent, lookup)) => {
                                meter.push_to(&mut rows, slot, 0, item, Some(parent), lookup)
                            }
                        },
                    )?;
                }
                PlanNode::Cull { .. } => {
                    let [arm] = arms.as_slice() else {
                        return Err(Error::Incomplete);
                    };
                    let ports = node.output_ports().ok_or(Error::Incomplete)?;
                    if slot != meter.target {
                        for &port in &ports {
                            branches.insert(port, new_rows()?);
                        }
                    }
                    partition::dispatch(
                        node,
                        stream(arm)?,
                        &self,
                        &base,
                        |record, id, parent, removed| {
                            let port = ports[usize::from(removed)];
                            meter.hash.update(&(port.len() as u64).to_le_bytes());
                            meter.hash.update(port.as_bytes());
                            if slot == meter.target {
                                meter.push_to(
                                    &mut rows,
                                    slot,
                                    u32::from(removed),
                                    (record, id),
                                    parent,
                                    None,
                                )
                            } else {
                                meter.push(
                                    branches.get_mut(port).ok_or(Error::Incomplete)?,
                                    slot,
                                    (record, id),
                                    parent,
                                )
                            }
                        },
                    )?;
                }
                PlanNode::Reshape { .. } => {
                    // Only an explicitly selected complete partition reaches this arm.
                    let [arm] = arms.as_slice() else {
                        return Err(Error::Incomplete);
                    };
                    partition::dispatch(
                        node,
                        stream(arm)?,
                        &self,
                        &base,
                        |record, id, parent, _| meter.push(&mut rows, slot, (record, id), parent),
                    )?;
                }
                PlanNode::Transform {
                    resolved: Some(payload),
                    ..
                } => {
                    let [arm] = arms.as_slice() else {
                        return Err(Error::Incomplete);
                    };
                    let mut evaluator = bind_transform(payload, false);
                    let mut layout = EmittedLayout::default();
                    stream(arm)?.visit(&self, |row, id, parent| {
                        (self.poll)()?;
                        let ctx = EvalContext {
                            doc_ctx: row.doc_ctx(),
                            source_row: id.ordinal(),
                            ..base
                        };
                        let outputs = match evaluate_single_transform(
                            &row,
                            name,
                            &mut evaluator,
                            &ctx,
                            &mut layout,
                        ) {
                            Ok(outputs) => outputs,
                            Err((_, error))
                                if self.strategy
                                    == clinker_plan::config::ErrorStrategy::Continue =>
                            {
                                return meter.stopped(
                                    &mut rows,
                                    slot,
                                    id,
                                    parent,
                                    Some(transcript::RejectCause::classify(&error)),
                                );
                            }
                            Err(_) => return Err(Error::Execution),
                        };
                        for (record, status) in outputs {
                            match status {
                                Ok(()) => {
                                    meter.push(&mut rows, slot, (record, id), Some(parent))?
                                }
                                Err(SkipReason::Filtered) => {
                                    meter.stopped(&mut rows, slot, id, parent, None)?
                                }
                                _ => return Err(Error::Unsupported),
                            }
                        }
                        Ok(())
                    })?;
                }
                PlanNode::Route { .. } => {
                    let [arm] = arms.as_slice() else {
                        return Err(Error::Incomplete);
                    };
                    let mut route = RouteDispatch::bind(node).map_err(|_| Error::Unsupported)?;
                    let ports = node.output_ports().ok_or(Error::Incomplete)?;
                    if slot != meter.target {
                        for &port in &ports {
                            branches.insert(port, new_rows()?);
                        }
                    }
                    stream(arm)?.visit(&self, |row, id, parent| {
                        let ctx = EvalContext {
                            doc_ctx: row.doc_ctx(),
                            source_row: id.ordinal(),
                            ..base
                        };
                        let names = match route
                            .dispatch(&row, &ctx, self.strategy)
                            .map_err(|_| Error::Execution)?
                        {
                            Ok(names) => names,
                            // Dispatch is atomic even when a later inclusive predicate fails.
                            Err(error) => {
                                return meter.stopped(
                                    &mut rows,
                                    slot,
                                    id,
                                    parent,
                                    Some(transcript::RejectCause::classify(&error)),
                                );
                            }
                        };
                        for port in names {
                            meter.hash.update(&(port.len() as u64).to_le_bytes());
                            meter.hash.update(port.as_bytes());
                            if slot == meter.target {
                                let index = ports
                                    .iter()
                                    .position(|&name| name == port)
                                    .ok_or(Error::Incomplete)?;
                                meter.push_to(
                                    &mut rows,
                                    slot,
                                    u32::try_from(index).map_err(|_| Error::Budget)?,
                                    (row.clone(), id),
                                    Some(parent),
                                    None,
                                )?;
                            } else {
                                meter.push(
                                    branches.get_mut(port.as_str()).ok_or(Error::Incomplete)?,
                                    slot,
                                    (row.clone(), id),
                                    Some(parent),
                                )?;
                            }
                        }
                        Ok(())
                    })?;
                }
                _ => return Err(Error::Unsupported),
            }
            if keep_inputs && slot == meter.target {
                let reserve = |bytes: usize| {
                    self.budget
                        .reserve(bytes as u64, Requester::governed())
                        .map_err(|_| Error::Budget)
                };
                let handles = reserve(
                    arms.len()
                        .checked_mul(size_of::<Rc<(BatchPages, Grant)>>())
                        .ok_or(Error::Budget)?,
                )?;
                let mut saved = Vec::new();
                saved
                    .try_reserve_exact(arms.len())
                    .map_err(|_| Error::Budget)?;
                for (i, arm) in arms.iter().enumerate() {
                    (self.poll)()?;
                    let key = stream_key(arm);
                    let pages = if let Some(rows) = streams.remove(&key) {
                        let charge = reserve(
                            size_of::<(BatchPages, Grant)>()
                                + 2 * size_of::<usize>()
                                + BatchPages::indirect_bytes(self.root),
                        )?;
                        Rc::new((rows.pages, charge))
                    } else {
                        let prior = arms[..i]
                            .iter()
                            .position(|other| stream_key(other) == key)
                            .ok_or(Error::Incomplete)?;
                        Rc::clone(&saved[prior])
                    };
                    saved.push(pages);
                }
                ingress = Some(Ingress {
                    arms: saved,
                    decisions: decisions.take(),
                    _handles: handles,
                });
            }
            // Drop each stream and its charge immediately after its last
            // consumer, including repeated aliases of a shared producer.
            for arm in arms {
                let key = stream_key(arm);
                let count = readers.get_mut(&key).ok_or(Error::Incomplete)?;
                *count -= 1;
                if *count == 0 {
                    streams.remove(&key);
                }
            }
            if branches.is_empty() {
                rows.pages.seal()?;
                streams.insert((node.id(), None), rows);
            } else {
                for (port, branch) in branches {
                    let implicit = matches!(node, PlanNode::Cull { .. }) && port == "main";
                    let key = (node.id(), (!implicit).then_some(port));
                    if readers.contains_key(&key) {
                        branch.pages.seal()?;
                        streams.insert(key, branch);
                    }
                }
            }
        }
        (self.poll)()?;
        let target = self.steps.last().ok_or(Error::Incomplete)?.node.id();
        let output = streams.remove(&(target, None)).ok_or(Error::Incomplete)?;
        Ok(Output {
            ingress,
            pages: self.retain.then_some(output.pages),
            digest: meter.hash.finalize(),
            events: meter.events,
            frame_bytes: meter.limits.bytes.get() - meter.left,
        })
    }
}
