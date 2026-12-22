//! Resolve a closed set of virtual inputs without opening any reader.
//! Arm order is compiled operator order. Snapshot arrival order has no
//! semantic meaning, and a shared source is charged only once.
use super::*;
use crate::executor::debugger::transcript::{self, Event, Origin, Position};
use clinker_plan::plan::execution::{DependencyType, PlanNode};
use clinker_record::{Schema, owned_storage::SharedStorage};
use petgraph::{Incoming, visit::EdgeRef};
use std::collections::HashSet;

/// One input of an operator in a finite preview. A producer can occur more
/// than once, including under distinct aliases or on separate Route ports.
#[derive(Debug, PartialEq, Eq)]
pub struct Arm<'a> {
    /// Authored consumer in this top-level plan.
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
    nodes: Vec<&'a PlanNode>,
    sources: Vec<Input>,
    terminals: Vec<Option<&'a str>>,
    arms: Vec<Arm<'a>>,
}

impl Preview<'_> {
    /// Discover inputs for a top-level Transform, Route, Merge or Combine.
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
        let selection = self.select_batch(program, target, true)?;
        if !selection
            .nodes
            .iter()
            .any(|node| matches!(node, PlanNode::Reshape { .. } | PlanNode::Cull { .. }))
        {
            return Err(Error::Unsupported);
        }
        Ok(selection)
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
        if !target.call_path().is_empty() {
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
        let dag = plan.dag();
        let graph = &dag.graph;
        let selected = dag
            .topo_order
            .iter()
            .copied()
            .find(|&i| graph[i].id() == boundary.id)
            .ok_or(Error::Incomplete)?;
        let mut required = HashSet::from([selected]);
        let mut groups = Vec::new();
        let mut nodes = Vec::new();
        let mut sources = Vec::new();
        for &index in dag.topo_order.iter().rev() {
            if !required.remove(&index) {
                continue;
            }
            let node = &graph[index];
            nodes.push(node);
            let mut edges = Vec::new();
            for edge in graph.edges_directed(index, Incoming) {
                if !matches!(edge.weight().dependency_type, DependencyType::Data) {
                    return Err(Error::Unsupported);
                }
                required.insert(edge.source());
                edges.push((
                    graph[edge.source()].name(),
                    edge.weight().producer_port.as_deref(),
                ));
            }
            let consumer = node.name();
            let address = AuthoredNodeAddress::new(&[], consumer);
            let mut arms = Vec::new();
            let mut take =
                |qualifier, producer: &'a str, port: Option<&'a str>| -> Result<(), Error> {
                    let i = edges
                        .iter()
                        .position(|e| *e == (producer, port))
                        .ok_or(Error::Incomplete)?;
                    edges.swap_remove(i);
                    arms.push(Arm {
                        consumer,
                        qualifier,
                        producer,
                        port,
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
                    let b = plan
                        .resolve_debug_boundary(&Selector {
                            address,
                            port: None,
                        })
                        .map_err(Error::Resolve)?;
                    let required_scope = match node {
                        PlanNode::Reshape { .. } if complete_partitions => {
                            crate::executor::reshape_dispatch::preview::cache_bytes(node)?;
                            ReplayEligibility::Unsupported(ReplayRequirement::CompletePartition)
                        }
                        PlanNode::Cull { compiled, .. } if complete_partitions => {
                            crate::executor::cull_dispatch::preview::check(compiled)?;
                            ReplayEligibility::Unsupported(ReplayRequirement::CompletePartition)
                        }
                        PlanNode::Reshape { .. } | PlanNode::Cull { .. } => {
                            return Err(Error::Unsupported);
                        }
                        _ => ReplayEligibility::ExactRecord,
                    };
                    if b.replay != required_scope || edges.len() != 1 {
                        return Err(Error::Unsupported);
                    }
                    let (producer, port) = edges.pop().ok_or(Error::Incomplete)?;
                    arms.push(Arm {
                        consumer,
                        qualifier: None,
                        producer,
                        port,
                    });
                }
                _ => return Err(Error::Unsupported),
            }
            if !edges.is_empty() {
                return Err(Error::Incomplete);
            }
            groups.push(arms);
        }
        if !required.is_empty() || sources.is_empty() {
            return Err(Error::Incomplete);
        }
        sources.reverse();
        nodes.reverse();
        Ok(MultiSelection {
            host: self,
            program,
            nodes,
            terminals: boundary.outputs.iter().map(|port| port.name).collect(),
            sources,
            arms: groups.into_iter().rev().flatten().collect(),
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

    /// Direct edges that carry source row identity, grouped by consumer
    /// in execution order. A Merge can have several driving edges. A
    /// Combine carries the probe identity only, even on a lookup hit.
    /// These are possible paths. Inspect observed events to establish
    /// actual membership and multiplicity.
    pub fn driving_arms(&self) -> impl Iterator<Item = &Arm<'_>> {
        let mut nodes = self.selection.nodes.iter().copied().peekable();
        self.arms().iter().filter(move |arm| {
            while nodes.peek().is_some_and(|node| node.name() != arm.consumer) {
                nodes.next();
            }
            match nodes.peek() {
                Some(PlanNode::Combine { driving_input, .. }) => {
                    arm.qualifier == Some(driving_input.as_str())
                }
                Some(_) => true,
                None => false,
            }
        })
    }

    /// Visit each distinct source and its own revision once in plan order.
    pub fn revisions(&self) -> impl Iterator<Item = (&AuthoredNodeAddress, [u8; 32])> {
        self.inputs.iter().map(|s| (s.source, s.revision))
    }
}

impl MultiSelection<'_> {
    /// Distinct sources required for capture, in compiled dependency order.
    pub fn sources(&self) -> impl Iterator<Item = &AuthoredNodeAddress> {
        self.sources.iter().map(|s| &s.address)
    }
    /// Ordered input edges grouped by operator in dependency order.
    pub fn arms(&self) -> &[Arm<'_>] {
        &self.arms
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
pub use run::{MultiCapture, MultiStorageReport};
