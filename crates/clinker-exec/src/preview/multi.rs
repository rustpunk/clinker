//! Resolve a closed set of virtual inputs without opening any reader.
//! Arm order is compiled operator order. Snapshot arrival order has no
//! semantic meaning, and a shared source is charged only once.
use super::*;
use crate::executor::debugger::transcript::{self, Event, Origin, Position};
use clinker_plan::plan::execution::PlanNode;
use clinker_record::{Schema, owned_storage::SharedStorage};

/// One input of an operator in a finite preview. A producer can occur more
/// than once, including under distinct aliases or on separate Route ports.
#[derive(Debug, PartialEq, Eq)]
pub struct Arm<'a> {
    /// Local consumer name. Use scoped_arms for a nested selection.
    pub consumer: &'a str,
    /// Combine qualifier, absent for positional inputs.
    pub qualifier: Option<&'a str>,
    /// Direct producer, not necessarily a source.
    pub producer: &'a str,
    /// Named upstream output, if present.
    pub port: Option<&'a str>,
}

struct Input {
    address: AuthoredNodeAddress,
    schema: SharedStorage<Schema>,
}

/// Required source instances and ordered arms for one compiled target.
/// Discovery is not execution authority. The host authorizes the complete
/// source set again before supplying any records.
pub struct MultiSelection<'a> {
    host: &'a Preview<'a>,
    program: &'a Program,
    steps: Vec<cut::BatchStep<'a>>,
    sources: Vec<Input>,
    terminals: Vec<Option<&'a str>>,
    arms: Vec<Arm<'a>>,
}

impl Preview<'_> {
    /// Discover inputs for a Transform, Route, Merge or Combine.
    /// Only data dependencies with fully resolved virtual sources qualify.
    pub fn multi_inputs<'a>(
        &'a self,
        program: &'a Program,
        target: &AuthoredNodeAddress,
    ) -> Result<MultiSelection<'a>, Error> {
        self.select_batch(program, target, false)
    }

    /// Discover the complete virtual input set for a deterministic grouped
    /// boundary or a downstream target. Requires at least one supported
    /// Reshape or Cull in the selected ancestry. A successful selection is
    /// not proof of a complete capture. The host must authorize every input,
    /// supply its full immutable contents and confirm EOF during binding.
    ///
    /// Only grant the three Reshape audit fields explicitly on an authorized
    /// grouped terminal. A driving ordinal is not a unique emission identity.
    pub fn partition_inputs<'a>(
        &'a self,
        program: &'a Program,
        target: &AuthoredNodeAddress,
    ) -> Result<MultiSelection<'a>, Error> {
        self.select_batch(program, target, true)
    }

    fn select_batch<'a>(
        &'a self,
        program: &'a Program,
        target: &AuthoredNodeAddress,
        complete_partitions: bool,
    ) -> Result<MultiSelection<'a>, Error> {
        if self.revoked.0.is_requested() || !Arc::ptr_eq(&self.identity, &program.identity) {
            return Err(Error::Denied);
        }
        if complete_partitions && !target.call_path().is_empty() {
            return Err(Error::Requirement(ReplayRequirement::NestedScope));
        }
        let plan = &program.plan;
        let boundary = plan
            .recheck_debug_boundary(
                &Selector {
                    address: target.clone(),
                    port: None,
                },
                &program.observed,
                &program.variables,
            )
            .map_err(Error::Resolve)?;
        let setup = match plan.debug_batch_setup(target) {
            Err(cut::CutError::Unsupported(_, ReplayRequirement::IsolatedOutput)) => {
                return Err(Error::Unsupported);
            }
            result => result?,
        };
        if setup.requires_partition() != complete_partitions {
            return Err(Error::Unsupported);
        }
        let mut steps = setup.into_steps();
        let mut sources = Vec::new();
        let mut arms = Vec::new();
        for step in &mut steps {
            let node = step.node;
            let address = step.address.clone();
            let consumer = node.name();
            let edges = &mut step.inputs;
            let mut next = 0;
            // Join and merge dispatch use operator order. Match the spelling
            // inside the body before following the resolved caller binding.
            let mut take = |qualifier, producer: &str, port: Option<&str>| -> Result<(), Error> {
                let i = edges[next..]
                    .iter()
                    .position(|edge| (edge.local, edge.local_port) == (producer, port))
                    .ok_or(Error::Incomplete)?;
                edges.swap(next, next + i);
                let edge = &edges[next];
                next += 1;
                arms.push(Arm {
                    consumer,
                    qualifier,
                    producer: edge.producer.name(),
                    port: edge.port,
                });
                Ok(())
            };
            match node {
                PlanNode::Source { .. } => {
                    if sources.len() as u64 >= self.budget.limits.sources.get() {
                        return Err(Error::Budget);
                    }
                    let policy = Policy {
                        virtual_inputs: vec![address.clone()],
                    };
                    let cut = plan.preview_cut(cut::Request {
                        target: Selector {
                            address: address.clone(),
                            port: None,
                        },
                        phase: Phase::After,
                        observed: &program.observed,
                        variables: &program.variables,
                        policy: &policy,
                        limits: self.budget.limits,
                        capture: cut::Capture::Sample,
                    })?;
                    let schema = cut
                        .steps()
                        .first()
                        .and_then(|s| s.direct_record_schema)
                        .ok_or(Error::Unsupported)?;
                    sources.push(Input {
                        address,
                        schema: schema.clone(),
                    });
                }
                PlanNode::Merge {
                    input_order,
                    mode: clinker_plan::config::MergeMode::Concat,
                    ..
                } => {
                    for name in input_order {
                        let (producer, port) = name
                            .split_once('.')
                            .map_or((name.as_str(), None), |(n, p)| (n, Some(p)));
                        take(None, producer, port)?;
                    }
                }
                PlanNode::Combine {
                    combine_inputs: Some(inputs),
                    decomposed_from: None,
                    ..
                } => {
                    for (alias, input) in inputs {
                        take(
                            Some(alias.as_str()),
                            &input.upstream_name,
                            input.producer_port.as_deref(),
                        )?;
                    }
                }
                PlanNode::Transform { .. }
                | PlanNode::Route { .. }
                | PlanNode::Reshape { .. }
                | PlanNode::Cull { .. } => {
                    match node {
                        PlanNode::Reshape { .. } => {
                            crate::executor::reshape_dispatch::preview::cache_bytes(node)?;
                        }
                        PlanNode::Cull { compiled, .. } => {
                            crate::executor::cull_dispatch::preview::check(compiled)?;
                        }
                        _ => {}
                    }
                    if edges.len() != 1 {
                        return Err(Error::Unsupported);
                    }
                    let edge = &edges[0];
                    arms.push(Arm {
                        consumer,
                        qualifier: None,
                        producer: edge.producer.name(),
                        port: edge.port,
                    });
                    next = 1;
                }
                _ => return Err(Error::Unsupported),
            }
            if next != edges.len() {
                return Err(Error::Incomplete);
            }
        }
        if sources.is_empty() || steps.last().is_none_or(|s| s.address != *target) {
            return Err(Error::Incomplete);
        }
        Ok(MultiSelection {
            host: self,
            program,
            steps,
            terminals: boundary.outputs.iter().map(|port| port.name).collect(),
            sources,
            arms,
        })
    }
}

/// Immutable, exact-set binding in compiled source order. Borrowed records
/// stay in the host's admitted storage. No row payloads are copied.
pub struct InputSet<'a> {
    inputs: Vec<&'a Snapshot<'a>>,
    selection: &'a MultiSelection<'a>,
    bytes: u64,
    digests: Vec<blake3::Hash>,
}

impl InputSet<'_> {
    /// Source rows encoded as private frames, excluding any output.
    pub fn input_bytes(&self) -> u64 {
        self.bytes
    }

    /// Exact dependency ordering for this binding.
    pub fn arms(&self) -> &[Arm<'_>] {
        self.selection.arms()
    }

    /// Direct inputs to the selected invocation, in terminal order. Never
    /// match by local name alone when a caller can reuse a body stage name.
    pub fn target_arms(
        &self,
    ) -> impl ExactSizeIterator<Item = (&Arm<'_>, &AuthoredNodeAddress)> + Clone {
        let selection = self.selection;
        let edges = selection
            .steps
            .last()
            .map_or(&[][..], |s| s.inputs.as_slice());
        let start = selection.arms.len() - edges.len();
        selection.arms[start..]
            .iter()
            .zip(edges)
            .map(|(arm, edge)| (arm, &selection.steps[edge.producer_index].address))
    }

    /// Direct edges that carry source row identity, grouped by consumer
    /// in execution order. A Merge can have several driving edges. A
    /// Combine carries the probe identity only, even on a lookup hit.
    /// These are possible paths. Inspect observed events to establish
    /// actual membership and multiplicity.
    pub fn driving_arms(&self) -> impl Iterator<Item = &Arm<'_>> {
        self.scoped_driving_arms().map(|(_, arm, _)| arm)
    }

    /// As driving_arms, but preserve both call paths when tracing a driver
    /// through a composition. A local stage name alone is not a history key.
    pub fn scoped_driving_arms(
        &self,
    ) -> impl Iterator<Item = (&AuthoredNodeAddress, &Arm<'_>, &AuthoredNodeAddress)> {
        self.selection
            .steps
            .iter()
            .flat_map(|s| s.inputs.iter().map(move |_| s.node))
            .zip(self.selection.scoped_arms())
            .filter_map(|(node, edge)| match node {
                PlanNode::Combine { driving_input, .. }
                    if edge.1.qualifier != Some(driving_input.as_str()) =>
                {
                    None
                }
                _ => Some(edge),
            })
    }

    /// Visit each distinct source and its own revision once in plan order.
    pub fn revisions(&self) -> impl Iterator<Item = (&AuthoredNodeAddress, [u8; 32])> {
        self.inputs.iter().map(|s| (s.source, s.revision))
    }
}

fn same_row(left: &clinker_plan::plan::Row, right: &clinker_plan::plan::Row) -> bool {
    left.tail == right.tail
        && left.fields().eq(right.fields())
        && left
            .field_names()
            .all(|name| left.is_nameable(name) == right.is_nameable(name))
}

impl MultiSelection<'_> {
    /// Additional classes needed to capture this selected ancestry, once per
    /// class. Optional inspection, retention and replay are separate choices.
    pub fn required_capabilities(&self) -> impl Iterator<Item = BatchCapability> {
        use BatchCapability::*;
        let mut merge = false;
        let mut join = false;
        let mut scoped = false;
        let mut partition = false;
        for step in &self.steps {
            scoped |= !step.address.call_path().is_empty();
            match step.node {
                PlanNode::Merge { .. } => merge = true,
                PlanNode::Combine { .. } => join = true,
                PlanNode::Reshape { .. } | PlanNode::Cull { .. } => partition = true,
                _ => {}
            }
        }
        [
            Some(VirtualInputs),
            merge.then_some(ConcatMerge),
            join.then_some(BinaryHashCombine),
            scoped.then_some(ScopedCalls),
            partition.then_some(CompletePartition),
        ]
        .into_iter()
        .flatten()
    }

    fn same_target(&self, other: &Self) -> bool {
        let Some((old, new)) = self.steps.last().zip(other.steps.last()) else {
            return false;
        };
        if old.address != new.address || old.node.kind_name() != new.node.kind_name() {
            return false;
        }
        if old.address.call_path().is_empty() {
            return true;
        }
        // Never reuse an invocation across a rewired call, even when both
        // versions reference the same set of snapshots and local names.
        self.arms == other.arms
            && self.steps.len() == other.steps.len()
            && self.steps.iter().zip(&other.steps).all(|(a, b)| {
                if let (
                    PlanNode::Combine {
                        driving_input: l, ..
                    },
                    PlanNode::Combine {
                        driving_input: r, ..
                    },
                ) = (a.node, b.node)
                    && l != r
                {
                    return false;
                }
                a.address == b.address
                    && a.node.kind_name() == b.node.kind_name()
                    && a.inputs.len() == b.inputs.len()
                    && a.inputs.iter().zip(&b.inputs).all(|(l, r)| {
                        let (Some(left), Some(right)) = (l.row, r.row) else {
                            return false;
                        };
                        same_row(left, right)
                            && l.producer_index == r.producer_index
                            && l.local == r.local
                            && l.local_port == r.local_port
                            && l.crossings.len() == r.crossings.len()
                            && l.crossings.iter().zip(&r.crossings).all(|(x, y)| {
                                x.port == y.port
                                    && x.layout.columns() == y.layout.columns()
                                    && same_row(x.row, y.row)
                            })
                    })
            })
    }

    /// Distinct sources required for capture, in compiled dependency order.
    pub fn sources(&self) -> impl Iterator<Item = &AuthoredNodeAddress> {
        self.sources.iter().map(|s| &s.address)
    }
    /// Ordered input edges grouped by operator in dependency order.
    pub fn arms(&self) -> &[Arm<'_>] {
        &self.arms
    }
    /// Ordered edges with both endpoints scoped to this compilation's
    /// authored call chain. Synthetic input ports are not execution stages.
    pub fn scoped_arms(
        &self,
    ) -> impl Iterator<Item = (&AuthoredNodeAddress, &Arm<'_>, &AuthoredNodeAddress)> {
        self.steps
            .iter()
            .flat_map(|step| step.inputs.iter().map(move |edge| (&step.address, edge)))
            .zip(&self.arms)
            .map(|((consumer, edge), arm)| {
                (consumer, arm, &self.steps[edge.producer_index].address)
            })
    }

    /// Create a record using the exact compiled source layout.
    pub fn empty_row(&self, address: &AuthoredNodeAddress) -> Result<Record, Error> {
        let schema = &self
            .sources
            .iter()
            .find(|s| s.address == *address)
            .ok_or(Error::Denied)?
            .schema;
        Ok(Record::new(
            schema.clone(),
            vec![Value::Null; schema.column_count()],
        ))
    }
    /// Check a host-authorized revision for every source before handing any
    /// records to execution. A partial list or an unconfirmed EOF fails the
    /// whole set. Every row and terminal read shares one scan allowance.
    /// Scratch must hold the largest single private frame. It is cleared on
    /// every return. Record types and revision digests are host-validated.
    pub fn bind<'a>(
        &'a self,
        grants: &[(&AuthoredNodeAddress, [u8; 32])],
        snapshots: &'a [Snapshot<'a>],
        cancel: &Cancel,
        scratch: &mut [u8],
    ) -> Result<InputSet<'a>, Error> {
        let result = self.check_inputs(grants, snapshots, cancel, scratch);
        scratch.fill(0);
        result
    }

    fn check_inputs<'a>(
        &'a self,
        grants: &[(&AuthoredNodeAddress, [u8; 32])],
        snapshots: &'a [Snapshot<'a>],
        cancel: &Cancel,
        scratch: &mut [u8],
    ) -> Result<InputSet<'a>, Error> {
        if self.host.revoked.0.is_requested() || grants.len() != self.sources.len() {
            return Err(Error::Denied);
        }
        if snapshots.len() != self.sources.len() {
            return Err(Error::Incomplete);
        }
        let mut remaining = self.host.budget.limits.scan.get();
        let mut inputs = Vec::with_capacity(self.sources.len());
        let limits = self.host.budget.limits;
        let mut bytes = 0_u64;
        let mut sequence = 0;
        let mut digests = Vec::new();
        for source in &self.sources {
            if cancel.0.is_requested() {
                return Err(Error::Cancelled);
            }
            let (_, revision) = grants
                .iter()
                .find(|(id, _)| **id == source.address)
                .ok_or(Error::Denied)?;
            let snapshot = snapshots
                .iter()
                .find(|s| *s.source == source.address)
                .ok_or(Error::Incomplete)?;
            if *revision != snapshot.revision {
                return Err(Error::Incompatible);
            }
            remaining = remaining
                .checked_sub(snapshot.rows.len() as u64)
                .and_then(|n| n.checked_sub(1))
                .ok_or(Error::Budget)?;
            if snapshot.completion.is_err() {
                return Err(Error::Incomplete);
            }
            // Fingerprint each input independently of its compiled slot.
            // A draft can change source traversal order without changing data.
            let mut hash = blake3::Hasher::new();
            for (index, row) in snapshot.rows.iter().enumerate() {
                if self.host.revoked.0.is_requested() {
                    return Err(Error::Denied);
                }
                if cancel.0.is_requested() {
                    return Err(Error::Cancelled);
                }
                if !SharedStorage::ptr_eq(row.schema(), &source.schema)
                    || row.doc_ctx().id() != clinker_record::DocumentId::SYNTHETIC
                {
                    return Err(Error::Incompatible);
                }
                if sequence >= limits.rows.get() {
                    return Err(Error::Budget);
                }
                let position = Position {
                    sequence: index as u64,
                    port: 0,
                    parent: None,
                };
                let origin = Origin {
                    source: 0,
                    ordinal: index as u64 + 1,
                };
                let size = transcript::encode(scratch, position, Event::Row(origin, row)).map_err(
                    |e| {
                        if e == transcript::Error::Capacity {
                            Error::Budget
                        } else {
                            Error::Unsupported
                        }
                    },
                )?;
                hash.update(&scratch[..size]);
                bytes = bytes
                    .checked_add(size as u64)
                    .filter(|b| *b <= limits.bytes.get())
                    .ok_or(Error::Budget)?;
                sequence += 1;
            }
            digests.push(hash.finalize());
            inputs.push(snapshot);
        }
        Ok(InputSet {
            inputs,
            selection: self,
            digests,
            bytes,
        })
    }
}

mod run;
pub use run::{
    BatchOperation, JoinLinks, JoinStops, MultiCapture, MultiStorageReport, MultiSummary,
};
