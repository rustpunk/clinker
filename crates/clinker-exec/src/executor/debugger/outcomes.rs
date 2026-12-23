//! Ordered private evidence for a single direct virtual input and its
//! Transform or Route outcomes. The recorder validates coverage and order.
//! It cannot establish that a producer ran the compiled operator. Never
//! use observations as replay authorization, telemetry, lineage, DLQ or
//! restart data.

mod dispatch;
pub use dispatch::Execution;
pub(super) use dispatch::Replay;

use super::{
    DigestWriter, RunPolicy, Stop,
    ingress::{self, Resources, StaticValue},
    sample::Snapshot,
    store::{self, Sealed, Store},
    transcript::{self, Event, Origin, Position},
};
use clinker_plan::{
    config::{RouteMode, composition::AuthoredNodeAddress},
    plan::{
        SemanticFingerprint,
        debugger::{
            Selector,
            cut::{Capture, Cut, Operation, Phase},
        },
        execution::{CompiledSourceInstanceId, PlanNode},
    },
};
use clinker_record::{DocumentId, Record};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Unframed observations with private intermediate port ranges.
pub const VERSION: u16 = 3;

/// Private outputs from a stage on the path to the target. Port indices
/// follow all target terminals, then previous stages in source order.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Stage {
    /// Compiled producer.
    pub address: AuthoredNodeAddress,
    /// Global frame port of the first output.
    pub offset: usize,
    /// Local index consumed by the next step.
    pub forward: usize,
    /// Shared row contract across this stage's outputs.
    pub schema: Schema,
    /// All outputs including unconnected and empty branches.
    pub ports: Vec<Port>,
    /// Inputs filtered by this stage.
    pub dropped: u64,
    /// Inputs rejected by this stage.
    pub rejected: u64,
}

/// The complete result for one source ordinal. A route emits the original
/// input unchanged. Each branch name refers to its compiled output port.
pub enum Outcome<'a> {
    /// All emitted records in evaluation order. Use Dropped for zero rows.
    Transformed(&'a [Record]),
    /// All matching routes in declaration order or the default alone.
    Routed(&'a [String]),
    /// No rows survived the transform.
    Dropped,
    /// Evaluation failed before publishing any output.
    Rejected(&'a str),
}

/// Capture failures invalidate every earlier observation in this batch.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// The compiled failure strategy aborted evaluation. No capture survived.
    FailFast,
    /// The selection cannot be captured by this path.
    Unsupported,
    /// Missing input, missing outcome or invalid order.
    Coverage,
    /// A required compiled column is absent from a recorded row.
    Schema,
    /// Wrong route, unsupported branch combination or wrong outcome kind.
    Port,
    /// Memory, quota, cancellation or retained event limit.
    Storage(store::Error),
    /// The host scratch slot or record encoding was invalid.
    Encoding(transcript::Error),
    /// Invalid snapshot binding or static input.
    Input(ingress::Failure),
    /// Metadata could not be encoded.
    Manifest,
}
impl From<store::Error> for Error {
    fn from(e: store::Error) -> Self {
        Self::Storage(e)
    }
}

/// All ports are present in compiled order, including unused branches.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Port {
    /// The producer port, if named.
    pub name: Option<String>,
    /// Focus affects presentation only.
    pub visible: bool,
    /// Emitted copies on this port.
    pub rows: u64,
}

/// Describes the output contract independently of the displayed selection.
#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Operator {
    /// Synthetic capture of the selected input before target dispatch.
    Input,
    /// A transform can emit zero or more rows.
    Transform,
    /// Exactly one target on success.
    Exclusive,
    /// One or more targets on success.
    Inclusive,
}

/// Ordered compiler schema, present even if the port produced no events.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Schema {
    /// Whether the compiler allows additional fields.
    pub open: bool,
    /// Declared fields in compiled order.
    pub fields: Vec<Field>,
}

/// Name, type and visibility of one compiled field.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Field {
    /// Scope qualifier when supplied.
    pub qualifier: Option<String>,
    /// Declared name.
    pub name: String,
    /// Compiled CXL type.
    pub ty: cxl::typecheck::Type,
    /// Whether expressions in this scope can address the field.
    pub nameable: bool,
}

impl Schema {
    fn from_row(row: &clinker_plan::plan::Row) -> Self {
        Self {
            open: !matches!(row.tail, clinker_plan::plan::RowTail::Closed),
            fields: row
                .fields()
                .map(|(field, ty)| Field {
                    qualifier: field.qualifier.as_deref().map(str::to_owned),
                    name: field.name.to_string(),
                    ty: ty.clone(),
                    nameable: row.is_nameable(field),
                })
                .collect(),
        }
    }
}

/// Private record of a completed traversal. Parentless frames are inputs
/// on terminal zero. Children point to the immediate input frame. Drops
/// and rejections use the first port of their stage as a placeholder.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Observation format.
    pub version: u16,
    /// Event format.
    pub frame_version: u16,
    /// Engine package version.
    pub engine: String,
    /// Compiler fingerprint schema.
    pub fingerprint_version: u32,
    /// Effective plan.
    pub plan: [u8; 32],
    /// Producer closure.
    pub upstream: [u8; 32],
    /// Selected operator semantics.
    pub target: [u8; 32],
    /// Authored target and optional output selection.
    pub selector: Selector,
    /// Virtual producer supplying terminal zero.
    pub source: AuthoredNodeAddress,
    /// Host-authorized immutable input revision.
    pub revision: [u8; 32],
    /// Private frozen values read by the compiled programs.
    pub static_inputs: BTreeMap<String, StaticValue>,
    /// Expected routing behavior.
    pub operator: Operator,
    /// Compiled upper bound on emitted rows for one input.
    pub max_emissions: u64,
    /// Whether the program can filter out a transform input.
    pub may_drop: bool,
    /// Intermediate stages in production order, excluding the target.
    pub stages: Vec<Stage>,
    /// Input contract for the virtual source.
    pub input_schema: Schema,
    /// Contract at the selected boundary, shared by all route copies.
    pub output_schema: Schema,
    /// Every compiled output. The default route is last.
    pub ports: Vec<Port>,
    /// Read attempts, including the charged EOF probe.
    pub reads: u64,
    /// Source records with a closed outcome group.
    pub inputs: u64,
    /// Inputs without surviving transform output.
    pub dropped: u64,
    /// Inputs rejected before emission.
    pub rejected: u64,
    /// Input frames plus every emitted copy, drop and rejection.
    pub events: u64,
    /// Ordered frame bytes.
    pub bytes: u64,
    /// Maximum aggregate reads.
    pub scan_limit: u64,
    /// Maximum reads of this source.
    pub source_limit: u64,
    /// Budget shared across inputs and outcomes.
    pub event_limit: u64,
    /// Includes compact metadata and seal.
    pub byte_limit: u64,
    /// Digest of the ordered stream.
    pub frames: [u8; 32],
}

impl Manifest {
    fn digest(&self) -> Result<[u8; 32], Error> {
        let mut hash = blake3::Hasher::new();
        hash.update(b"clinker.observations.eof.v3\0");
        let prefix = hash.count();
        serde_json::to_writer(DigestWriter(&mut hash), self).map_err(|_| Error::Manifest)?;
        let metadata = hash.count() - prefix + 32;
        if self
            .bytes
            .checked_add(metadata)
            .is_none_or(|total| total > self.byte_limit)
        {
            return Err(store::Error::Stopped(Stop::Bytes).into());
        }
        Ok(*hash.finalize().as_bytes())
    }

    /// Check the ordered digest and metadata against the trusted seal.
    /// No execution or authorization claim follows from matching hashes.
    pub fn verify(&self, frames: [u8; 32], seal: [u8; 32]) -> bool {
        let total = self.ports.iter().map(|p| u128::from(p.rows)).sum::<u128>()
            + self
                .stages
                .iter()
                .map(|stage| {
                    stage.ports.iter().map(|p| u128::from(p.rows)).sum::<u128>()
                        + u128::from(stage.dropped)
                        + u128::from(stage.rejected)
                })
                .sum::<u128>()
            + u128::from(self.inputs)
            + u128::from(self.dropped)
            + u128::from(self.rejected);
        self.version == VERSION
            && self.frame_version == transcript::VERSION
            && self.engine == env!("CARGO_PKG_VERSION")
            && self.fingerprint_version == SemanticFingerprint::VERSION
            && self.inputs.checked_add(1) == Some(self.reads)
            && self.reads <= self.source_limit
            && self.reads <= self.scan_limit
            && total == u128::from(self.events)
            && self.events <= self.event_limit
            && self.frames == frames
            && self.digest() == Ok(seal)
    }
}

/// Run-bound, sealed observations. Transfer privately before run teardown.
pub struct Observations {
    pub(super) manifest: Manifest,
    pub(super) seal: [u8; 32],
    pub(super) stream: Sealed,
}
impl Observations {
    /// Inspect all port counts and the trusted seal.
    pub fn evidence(&self) -> (&Manifest, [u8; 32]) {
        (&self.manifest, self.seal)
    }
}

enum Input<'a> {
    Snapshot(Snapshot<'a>),
    Retained([u8; 32]),
}

/// Single direct capture. Each input must be followed by one complete
/// outcome before the next read. Every error discards the private spool.
pub struct Recorder<'plan, 'data> {
    store: Option<Store<'plan>>,
    manifest: Manifest,
    id: CompiledSourceInstanceId,
    input: Option<super::sample::Records<'data>>,
    pending: Option<&'data Record>,
    eof: bool,
}

impl<'plan, 'data> Recorder<'plan, 'data> {
    /// The host validates source identity, order and schema. The recorder
    /// opens no authored source and publishes no output.
    pub fn new(
        policy: RunPolicy,
        cut: Cut<'plan>,
        snapshot: Snapshot<'data>,
        resources: Resources<'_>,
    ) -> Result<Self, Error> {
        if cut.request().phase != Phase::After || cut.steps().len() != 2 {
            return Err(Error::Unsupported);
        }
        Self::bind(policy, cut, Input::Snapshot(snapshot), resources)
    }

    fn bind(
        policy: RunPolicy,
        cut: Cut<'plan>,
        input: Input<'data>,
        resources: Resources<'_>,
    ) -> Result<Self, Error> {
        let admission = policy.admit_debug_cut(cut).map_err(store::Error::Stopped)?;
        let cut = admission.cut();
        let request = cut.request();
        let steps = cut.steps();
        let source = steps.first().ok_or(Error::Unsupported)?;
        let Operation::Virtual(id) = &source.operation else {
            return Err(Error::Unsupported);
        };
        let (revision, input) = match input {
            Input::Snapshot(input) if input.source == &source.boundary.address => {
                (input.revision, Some(input.records()))
            }
            Input::Retained(revision) => (revision, None),
            _ => return Err(Error::Unsupported),
        };
        if request.capture != Capture::Record {
            return Err(Error::Unsupported);
        }
        let terminals = cut.terminals();
        // A before cut ends at the selected producer. The target is absent
        // from the planner's executable steps, even when directly connected.
        let node = match request.phase {
            Phase::Before => {
                if terminals.len() != 1
                    || !terminals[0].visible
                    || steps
                        .iter()
                        .any(|step| step.boundary.address == request.target.address)
                {
                    return Err(Error::Unsupported);
                }
                None
            }
            Phase::After => {
                let target = steps.last().ok_or(Error::Unsupported)?;
                let Operation::Dispatch(node, _) = target.operation else {
                    return Err(Error::Unsupported);
                };
                if target.boundary.address != request.target.address {
                    return Err(Error::Unsupported);
                }
                Some(node)
            }
        };
        let mut stages = Vec::new();
        let mut offset = terminals.len();
        for (index, step) in steps.iter().enumerate() {
            let previous = &step.boundary;
            let producer = match steps.get(index + 1) {
                Some(next) => {
                    let Operation::Dispatch(_, producer) = &next.operation else {
                        return Err(Error::Unsupported);
                    };
                    if next.boundary.inputs.len() != 1 {
                        return Err(Error::Unsupported);
                    }
                    producer
                }
                None if node.is_none() => &terminals[0].producer,
                None => break,
            };
            if producer.address != previous.address {
                return Err(Error::Unsupported);
            }
            if index == 0 {
                if producer.port.is_some() {
                    return Err(Error::Unsupported);
                }
                continue;
            }
            let forward = previous
                .outputs
                .iter()
                .position(|p| p.name == producer.port.as_deref())
                .ok_or(Error::Port)?;
            let schema = Schema::from_row(previous.outputs[forward].row.ok_or(Error::Unsupported)?);
            for port in &previous.outputs {
                if Schema::from_row(port.row.ok_or(Error::Unsupported)?) != schema {
                    return Err(Error::Unsupported);
                }
            }
            stages.push(Stage {
                schema,
                address: previous.address.clone(),
                offset,
                forward,
                ports: previous
                    .outputs
                    .iter()
                    .map(|p| Port {
                        name: p.name.map(str::to_owned),
                        visible: false,
                        rows: 0,
                    })
                    .collect(),
                dropped: 0,
                rejected: 0,
            });
            offset = offset
                .checked_add(previous.outputs.len())
                .ok_or(Error::Port)?;
        }
        let (operator, max_emissions, may_drop) = match node {
            None => (Operator::Input, 1, false),
            Some(PlanNode::Transform {
                resolved: Some(payload),
                ..
            }) if terminals.len() == 1 && terminals[0].producer.port.is_none() => {
                use cxl::ast::Statement;
                let program = &payload.typed.program.statements;
                let expands = program.iter().any(|s| {
                    matches!(
                        s,
                        Statement::EmitEach { .. } | Statement::ExplodeOuter { .. }
                    )
                });
                let filters = program
                    .iter()
                    .any(|s| matches!(s, Statement::Filter { .. }));
                (
                    Operator::Transform,
                    if expands {
                        payload.max_expansion.max(1)
                    } else {
                        1
                    },
                    // An empty fan-out returns EvalResult::Emit. Only an explicit
                    // filter can skip a row in the admitted stateless subset.
                    filters,
                )
            }
            Some(PlanNode::Route {
                mode,
                branches,
                default,
                ..
            }) if terminals
                .iter()
                .map(|t| t.producer.port.as_ref())
                .eq(branches.iter().chain(std::iter::once(default)).map(Some)) =>
            {
                match mode {
                    RouteMode::Exclusive => (Operator::Exclusive, 1, false),
                    RouteMode::Inclusive => {
                        (Operator::Inclusive, branches.len().max(1) as u64, false)
                    }
                }
            }
            _ => return Err(Error::Unsupported),
        };
        let output_schema = Schema::from_row(terminals.first().ok_or(Error::Unsupported)?.row);
        let input_schema = match steps.get(1) {
            Some(first) => {
                Schema::from_row(first.boundary.inputs[0].row.ok_or(Error::Unsupported)?)
            }
            None => Schema::from_row(terminals[0].row),
        };
        if terminals
            .iter()
            .skip(1)
            .any(|port| Schema::from_row(port.row) != output_schema)
        {
            return Err(Error::Unsupported);
        }
        let identity = cut.identity();
        let manifest = Manifest {
            version: VERSION,
            frame_version: transcript::VERSION,
            engine: env!("CARGO_PKG_VERSION").into(),
            fingerprint_version: identity.plan.version(),
            plan: identity.plan.digest(),
            upstream: identity.upstream.digest(),
            target: identity.target.digest(),
            selector: request.target.clone(),
            source: source.boundary.address.clone(),
            revision,
            static_inputs: ingress::bindings(cut).map_err(Error::Input)?,
            operator,
            max_emissions,
            may_drop,
            stages,
            input_schema,
            output_schema,
            ports: terminals
                .iter()
                .map(|t| Port {
                    name: t.producer.port.clone(),
                    visible: t.visible,
                    rows: 0,
                })
                .collect(),
            reads: 0,
            inputs: 0,
            dropped: 0,
            rejected: 0,
            events: 0,
            bytes: 0,
            scan_limit: request.limits.scan.get(),
            source_limit: policy
                .preview()
                .records_per_source()
                .ok_or(Error::Unsupported)?
                .get(),
            event_limit: request.limits.rows.get(),
            byte_limit: request.limits.bytes.get(),
            frames: [0; 32],
        };
        let id = *id;
        let store = Store::new(
            admission,
            resources.budget,
            resources.root,
            resources.cancel,
        )?;
        Ok(Self {
            store: Some(store),
            manifest,
            id,
            input,
            pending: None,
            eof: false,
        })
    }

    /// Charge the attempt, retain the original input and return its ordinal
    /// and record. Only a successful None establishes end of input.
    pub fn next_input(
        &mut self,
        scratch: &mut [u8],
    ) -> Result<Option<(u64, &'data Record)>, Error> {
        let mut store = self.store.take().ok_or(Error::Coverage)?;
        if self.pending.is_some() || self.eof {
            return Err(Error::Coverage);
        }
        store.charge_read(self.id)?;
        self.manifest.reads += 1;
        self.pending = self
            .input
            .as_mut()
            .ok_or(Error::Coverage)?
            .read()
            .map_err(|failure| Error::Input(ingress::Failure::Read(failure)))?;
        if let Some(row) = self.pending {
            self.append(&mut store, None, 0, Event::Row(self.origin(), row), scratch)?;
        } else {
            self.eof = true;
        }
        self.store = Some(store);
        Ok(self.pending.map(|row| (self.manifest.reads, row)))
    }

    fn origin(&self) -> Origin {
        Origin {
            source: 0,
            ordinal: self.manifest.reads,
        }
    }

    fn append(
        &mut self,
        store: &mut Store<'_>,
        parent: Option<u64>,
        port: usize,
        event: Event<'_>,
        scratch: &mut [u8],
    ) -> Result<(), Error> {
        let intermediate = if port < self.manifest.ports.len() {
            None
        } else {
            let end = self.manifest.stages.partition_point(|s| s.offset <= port);
            Some(self.manifest.stages[..end].last().ok_or(Error::Port)?)
        };
        if let Event::Row(_, row) = &event {
            if row.doc_ctx().id() != DocumentId::SYNTHETIC {
                return Err(Error::Unsupported);
            }
            let schema = if parent.is_none() {
                &self.manifest.input_schema
            } else if let Some(stage) = intermediate {
                &stage.schema
            } else {
                &self.manifest.output_schema
            };
            if schema
                .fields
                .iter()
                .any(|field| row.get(&field.name).is_none())
            {
                return Err(Error::Schema);
            }
        }
        let pos = Position {
            sequence: self.manifest.events,
            parent,
            port: port.try_into().map_err(|_| Error::Port)?,
        };
        let n = transcript::encode(scratch, pos, event).map_err(Error::Encoding)?;
        let result = if let Some(stage) = intermediate {
            store.push_in(
                &scratch[..n],
                stage.offset..stage.offset + stage.ports.len(),
            )
        } else {
            store.push(&scratch[..n])
        };
        scratch[..n].fill(0);
        result?;
        self.manifest.events += 1;
        self.manifest.bytes += n as u64;
        Ok(())
    }

    fn begin_group(&mut self, ordinal: u64) -> Result<(Store<'plan>, &'data Record), Error> {
        let store = self.store.take().ok_or(Error::Coverage)?;
        let input = self.pending.take().ok_or(Error::Coverage)?;
        if ordinal != self.manifest.reads {
            return Err(Error::Coverage);
        }
        Ok((store, input))
    }

    // Borrow emitted rows directly from the production output vector. A
    // failed append drops the whole store, including earlier siblings.
    fn finish_rows<'r>(
        &mut self,
        ordinal: u64,
        rows: impl ExactSizeIterator<Item = &'r Record>,
        scratch: &mut [u8],
    ) -> Result<(), Error> {
        let (mut store, _) = self.begin_group(ordinal)?;
        if self.manifest.operator != Operator::Transform
            || rows.len() == 0
            || rows.len() as u64 > self.manifest.max_emissions
        {
            return Err(Error::Port);
        }
        let parent = Some(self.manifest.events - 1);
        let origin = self.origin();
        for row in rows {
            self.append(&mut store, parent, 0, Event::Row(origin, row), scratch)?;
            self.manifest.ports[0].rows += 1;
        }
        self.manifest.inputs += 1;
        self.store = Some(store);
        Ok(())
    }

    /// Retain an entire outcome group. Call once per input, including
    /// filtered or rejected inputs and matches outside the selected port.
    pub fn finish_input(
        &mut self,
        ordinal: u64,
        outcome: Outcome<'_>,
        scratch: &mut [u8],
    ) -> Result<(), Error> {
        if let Outcome::Transformed(rows) = outcome {
            return self.finish_rows(ordinal, rows.iter(), scratch);
        }
        let (mut store, input) = self.begin_group(ordinal)?;
        let parent = Some(self.manifest.events - 1);
        let origin = self.origin();
        match outcome {
            Outcome::Routed(names)
                if self.manifest.operator != Operator::Transform && !names.is_empty() =>
            {
                let mut start = 0;
                for name in names {
                    let port = self
                        .manifest
                        .ports
                        .iter()
                        .enumerate()
                        .skip(start)
                        .find(|(_, p)| p.name.as_ref() == Some(name))
                        .ok_or(Error::Port)?
                        .0;
                    if names.len() > 1
                        && (self.manifest.operator == Operator::Exclusive
                            || port + 1 == self.manifest.ports.len())
                    {
                        return Err(Error::Port);
                    }
                    self.append(&mut store, parent, port, Event::Row(origin, input), scratch)?;
                    self.manifest.ports[port].rows += 1;
                    start = port + 1;
                }
            }
            Outcome::Dropped if self.manifest.may_drop => {
                self.append(&mut store, parent, 0, Event::Dropped(origin), scratch)?;
                self.manifest.dropped += 1;
            }
            Outcome::Rejected(message) => {
                self.append(
                    &mut store,
                    parent,
                    0,
                    Event::Rejected(origin, transcript::RejectCause::Evaluation, message),
                    scratch,
                )?;
                self.manifest.rejected += 1;
            }
            _ => return Err(Error::Port),
        }
        self.manifest.inputs += 1;
        self.store = Some(store);
        Ok(())
    }

    /// Require all source groups and a charged EOF. The final seal includes
    /// the full port inventory, original frames and all recorded outcomes.
    pub fn seal(mut self) -> Result<Observations, Error> {
        if !self.eof || self.pending.is_some() {
            return Err(Error::Coverage);
        }
        let stream = self.store.take().ok_or(Error::Coverage)?.seal()?;
        self.manifest.frames = stream.checksum();
        let seal = self.manifest.digest()?;
        if stream.cancellation()?.is_requested() {
            return Err(store::Error::Cancelled.into());
        }
        Ok(Observations {
            manifest: self.manifest,
            seal,
            stream,
        })
    }
}
