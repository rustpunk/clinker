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
        SourceRowId, combine_dispatch, merge_dispatch,
        route_dispatch::RouteDispatch,
        transform::{bind_transform, evaluate_single_transform},
    },
    pipeline::memory::{MemoryArbitrator, ledger::Requester},
    preview::{Arm, Error, Limits, Snapshot},
};
use clinker_plan::plan::execution::PlanNode;
use clinker_record::Record;
use combine_dispatch::preview::Build;
use cxl::eval::{EvalContext, FixedClock, SkipReason, StableEvalContext};
use std::{collections::HashMap, sync::Arc};

type Item = (Record, SourceRowId);
type Streams<'p> = HashMap<(&'p str, Option<&'p str>), Rows>;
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
                .nodes
                .iter()
                .find(|n| n.name() == input.source.node_name())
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
                SourceRowId::new(node.id(), origin.ordinal),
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
        let mut rows = Vec::new();
        rows.try_reserve_exact(count).map_err(|_| Error::Budget)?;
        self.visit(batch, |record, id, _| {
            charge
                .try_grow(record.estimated_heap_size() as u64)
                .map_err(|_| Error::Budget)?;
            rows.push((record, id));
            Ok(())
        })?;
        Ok(Build {
            items: rows,
            charge,
        })
    }
}

pub(crate) struct Batch<'a> {
    pub nodes: &'a [&'a PlanNode],
    pub arms: &'a [Arm<'a>],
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

pub(crate) struct Output {
    pages: Option<BatchPages>,
    pub digest: blake3::Hash,
}

impl Output {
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
        lookup: Option<SourceRowId>,
    ) -> Result<(), Error> {
        (self.poll)()?;
        if self.events >= self.limits.rows.get() {
            return Err(Error::Budget);
        }
        let (record, id) = &item;
        let origin = Origin {
            source: *self.sources.get(&id.source()).ok_or(Error::Incomplete)?,
            ordinal: id.ordinal(),
        };
        let pos = Position {
            sequence: self.events,
            // The final spool interleaves every terminal in dispatch order.
            // Intermediate streams are already partitioned by producer port.
            port: if slot == self.target { terminal } else { slot },
            // The immediate input event stays distinct from both the driving
            // source ordinal and any matched lookup source.
            parent,
        };
        let event = match lookup {
            None => Event::Row(origin, record),
            Some(parent) => Event::Joined(
                origin,
                Origin {
                    source: *self
                        .sources
                        .get(&parent.source())
                        .ok_or(Error::Incomplete)?,
                    ordinal: parent.ordinal(),
                },
                record,
            ),
        };
        let size = transcript::encode(self.scratch, pos, event).map_err(|_| Error::Budget)?;
        self.left = self.left.checked_sub(size as u64).ok_or(Error::Budget)?;
        self.hash.update(&self.scratch[..size]);
        self.events += 1;
        if slot != self.target || self.retain {
            rows.schema.get_or_insert_with(|| record.schema().clone());
            rows.pages.append(&self.scratch[..size])?;
        }
        Ok(())
    }
}

impl<'a> Batch<'a> {
    pub fn run(mut self, scratch: &mut [u8]) -> Result<Output, Error> {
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
            target: u32::try_from(self.nodes.len().checked_sub(1).ok_or(Error::Incomplete)?)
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
        let stream_key = |arm: &Arm<'a>| {
            let port = arm.port.filter(|p| {
                *p != "main"
                    || !self
                        .nodes
                        .iter()
                        .any(|n| matches!(n, PlanNode::Cull { .. }) && n.name() == arm.producer)
            });
            (arm.producer, port)
        };
        let mut streams = Streams::new();
        let mut readers = HashMap::new();
        for arm in self.arms {
            *readers.entry(stream_key(arm)).or_insert(0usize) += 1;
        }
        for (index, node) in self.nodes.iter().copied().enumerate() {
            (self.poll)()?;
            let slot = u32::try_from(index).map_err(|_| Error::Budget)?;
            let name = node.name();
            let arms = self
                .arms
                .iter()
                .filter(|arm| arm.consumer == name)
                .collect::<Vec<_>>();
            let stream = |arm: &Arm<'a>| streams.get(&stream_key(arm)).ok_or(Error::Incomplete);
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
                        .find(|(_, s)| s.source.node_name() == name)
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
                    for arm in &arms {
                        stream(arm)?.visit(&self, |row, id, parent| {
                            let merged = merge_dispatch::canonical_record(
                                output_schema,
                                row,
                                name,
                                arm.producer,
                            )
                            .map_err(|_| Error::Incompatible)?;
                            meter.push(&mut rows, slot, (merged, id), Some(parent))
                        })?;
                    }
                }
                PlanNode::Combine {
                    driving_input,
                    build_inputs,
                    ..
                } => {
                    let [build] = build_inputs.as_slice() else {
                        return Err(Error::Unsupported);
                    };
                    let side = |alias: &str| {
                        stream(
                            arms.iter()
                                .find(|a| a.qualifier == Some(alias))
                                .ok_or(Error::Incomplete)?,
                        )
                    };
                    let build = side(build)?.build(&self)?;
                    combine_dispatch::preview::probe(
                        node,
                        |apply| side(driving_input)?.visit(&self, apply),
                        build,
                        &base,
                        self.budget,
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
                    output_schema,
                    ..
                } => {
                    let [arm] = arms.as_slice() else {
                        return Err(Error::Incomplete);
                    };
                    let mut evaluator = bind_transform(payload, false);
                    stream(arm)?.visit(&self, |row, id, parent| {
                        (self.poll)()?;
                        let ctx = EvalContext {
                            doc_ctx: row.doc_ctx(),
                            source_row: id.ordinal(),
                            ..base
                        };
                        for (record, status) in evaluate_single_transform(
                            &row,
                            name,
                            &mut evaluator,
                            &ctx,
                            output_schema,
                        )
                        .map_err(|_| Error::Execution)?
                        {
                            match status {
                                Ok(()) => {
                                    meter.push(&mut rows, slot, (record, id), Some(parent))?
                                }
                                Err(SkipReason::Filtered) => {}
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
                        let names = route
                            .dispatch(&row, &ctx, clinker_plan::config::ErrorStrategy::FailFast)
                            .map_err(|_| Error::Execution)?
                            .map_err(|_| Error::Execution)?;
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
                streams.insert((name, None), rows);
            } else {
                for (port, branch) in branches {
                    let implicit = matches!(node, PlanNode::Cull { .. }) && port == "main";
                    let key = (name, (!implicit).then_some(port));
                    if readers.contains_key(&key) {
                        branch.pages.seal()?;
                        streams.insert(key, branch);
                    }
                }
            }
        }
        (self.poll)()?;
        let target = self.nodes.last().ok_or(Error::Incomplete)?.name();
        let output = streams.remove(&(target, None)).ok_or(Error::Incomplete)?;
        Ok(Output {
            pages: self.retain.then_some(output.pages),
            digest: meter.hash.finalize(),
        })
    }
}
