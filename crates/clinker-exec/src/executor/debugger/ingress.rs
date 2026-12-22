//! Evidence of traversal from the start through EOF of a single host-owned
//! virtual input. No operator outcomes, session storage or replay authority.
//! Never send private data to telemetry, OpenLineage, DLQ or restart storage.

use super::{
    DigestWriter, RunPolicy,
    sample::Snapshot,
    store::{self, Sealed, Store},
    transcript::{self, Event, Origin, Position},
};
use crate::pipeline::{memory::MemoryArbitrator, shutdown::ShutdownToken};
use clinker_plan::{
    config::composition::AuthoredNodeAddress,
    plan::{
        SemanticFingerprint,
        debugger::{
            Selector,
            cut::{Capture, Cut, Operation, Phase},
        },
    },
};
use clinker_record::DocumentId;
use serde::{Deserialize, Serialize};
use std::{path::Path, sync::Arc};

/// This version describes a pre-dispatch, single-port, unframed row stream.
pub const VERSION: u16 = 2;

/// Run resources for capturing an admitted input. Use the existing run
/// arbitrator, private spill directory and cancellation token.
pub struct Resources<'a> {
    /// Shared with every other consumer in this run.
    pub budget: Arc<MemoryArbitrator>,
    /// Vetted run directory.
    pub root: &'a Path,
    /// The run's cooperative shutdown signal.
    pub cancel: ShutdownToken,
}

/// No prefix is returned after an error, even if the last row fit.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    /// The authorized source ended without a confirmed EOF.
    Read(super::sample::ReadFailure),
    /// Not a single direct virtual record input before a target.
    Unsupported,
    /// Snapshot does not match the selected producer.
    Binding,
    /// Admission, retention, spill or cancellation error.
    Storage(store::Error),
    /// Insufficient scratch or unsupported event.
    Encoding(transcript::Error),
    /// Manifest could not be encoded.
    Manifest,
}

impl From<store::Error> for Failure {
    fn from(error: store::Error) -> Self {
        Self::Storage(error)
    }
}

/// Private representation of a static CXL value. No text formatting or
/// JSON numeric conversion can change float bits or timestamp precision.
#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StaticValue {
    /// Absent or explicitly null.
    Null,
    /// Boolean value.
    Bool(bool),
    /// Signed integer.
    Integer(i64),
    /// IEEE 754 bits.
    Float(u64),
    /// Exact string, including textual date defaults.
    String(String),
    /// Days from CE.
    Date(i32),
    /// UTC seconds and subsecond nanoseconds.
    DateTime(i64, u32),
}

impl TryFrom<&clinker_record::Value> for StaticValue {
    type Error = Failure;
    fn try_from(value: &clinker_record::Value) -> Result<Self, Failure> {
        use chrono::Datelike;
        use clinker_record::Value;
        Ok(match value {
            Value::Null => Self::Null,
            Value::Bool(v) => Self::Bool(*v),
            Value::Integer(v) => Self::Integer(*v),
            Value::Float(v) => Self::Float(v.to_bits()),
            Value::String(v) => Self::String(v.as_str().to_owned()),
            Value::Date(v) => Self::Date(v.num_days_from_ce()),
            Value::DateTime(v) => Self::DateTime(
                v.and_utc().timestamp(),
                v.and_utc().timestamp_subsec_nanos(),
            ),
            Value::Array(_) | Value::Map(_) | Value::Decimal(_) => {
                return Err(Failure::Unsupported);
            }
        })
    }
}

/// Evidence for one complete virtual snapshot, with an explicit final read.
/// The snapshot revision and source binding are asserted by the trusted host.
/// No completeness claim is made about an external file or a target's outputs.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Ingress format.
    pub version: u16,
    /// Private frame schema.
    pub frame_version: u16,
    /// Producing engine.
    pub engine: String,
    /// Compiler identity schema.
    pub fingerprint_version: u32,
    /// Full plan and effective variables.
    pub plan: [u8; 32],
    /// Producer closure.
    pub upstream: [u8; 32],
    /// Selected operator.
    pub target: [u8; 32],
    /// Address and port before dispatch.
    pub selector: Selector,
    /// The one input at terminal zero.
    pub source: AuthoredNodeAddress,
    /// Host-owned immutable revision.
    pub revision: [u8; 32],
    /// Effective static keys read by the admitted program, in name order.
    pub static_inputs: std::collections::BTreeMap<String, StaticValue>,
    /// Attempt count including the final EOF check.
    pub reads: u64,
    /// Complete rows observed and retained, starting at ordinal one.
    pub rows: u64,
    /// Total frame bytes.
    pub bytes: u64,
    /// Aggregate scan allowance.
    pub scan_limit: u64,
    /// Per-source read allowance.
    pub source_reads: u64,
    /// Retained row allowance.
    pub row_limit: u64,
    /// Combined allowance for frames, the compact JSON manifest and its seal.
    pub byte_limit: u64,
    /// Digest of every frame in order.
    pub frames: [u8; 32],
}

impl Manifest {
    fn digest(&self) -> Result<[u8; 32], Failure> {
        let mut hash = blake3::Hasher::new();
        hash.update(b"clinker.ingress.before.eof.v2\0");
        let prefix = hash.count();
        serde_json::to_writer(DigestWriter(&mut hash), self).map_err(|_| Failure::Manifest)?;
        let metadata = hash.count() - prefix + 32;
        if self
            .bytes
            .checked_add(metadata)
            .is_none_or(|total| total > self.byte_limit)
        {
            return Err(store::Error::Stopped(super::Stop::Bytes).into());
        }
        Ok(*hash.finalize().as_bytes())
    }

    /// Verify format, counts and binding to a trusted seal. Recompute the
    /// frame digest while draining. This check does not authorize replay.
    pub fn verify(&self, frames: [u8; 32], seal: [u8; 32]) -> bool {
        self.version == VERSION
            && self.frame_version == transcript::VERSION
            && self.engine == env!("CARGO_PKG_VERSION")
            && self.fingerprint_version == SemanticFingerprint::VERSION
            && self.frames == frames
            && self.rows.checked_add(1) == Some(self.reads)
            && self.reads <= self.scan_limit
            && self.reads <= self.source_reads
            && self.rows <= self.row_limit
            && self.bytes <= self.byte_limit
            && self.digest() == Ok(seal)
    }
}

/// A private run-bound stream that has passed a charged EOF probe.
pub struct Ingress {
    manifest: Manifest,
    seal: [u8; 32],
    stream: Sealed,
}

impl Ingress {
    /// Inspect the evidence and its trusted checksum before draining the stream.
    pub fn evidence(&self) -> (&Manifest, [u8; 32]) {
        (&self.manifest, self.seal)
    }
    /// Consume once inside the run. Release all bytes on failure or EOF.
    pub fn into_parts(self) -> (Manifest, [u8; 32], Sealed) {
        (self.manifest, self.seal, self.stream)
    }
}

impl RunPolicy {
    /// Traverse an authorized, unredacted snapshot of unframed records in
    /// source order. The host budgets the scratch slot and validates the
    /// supplied source schema. The slot is cleared on return.
    pub fn capture_virtual_input(
        self,
        cut: Cut<'_>,
        input: Snapshot<'_>,
        resources: Resources<'_>,
        scratch: &mut [u8],
    ) -> Result<Ingress, Failure> {
        let result = capture(self, cut, input, resources, scratch);
        scratch.fill(0);
        result
    }
}

fn capture(
    policy: RunPolicy,
    cut: Cut<'_>,
    input: Snapshot<'_>,
    resources: Resources<'_>,
    scratch: &mut [u8],
) -> Result<Ingress, Failure> {
    let admission = policy.admit_debug_cut(cut).map_err(store::Error::Stopped)?;
    let cut = admission.cut();
    let ([step], [terminal]) = (cut.steps(), cut.terminals()) else {
        return Err(Failure::Unsupported);
    };
    let Operation::Virtual(id) = step.operation else {
        return Err(Failure::Unsupported);
    };
    let request = cut.request();
    if request.capture != Capture::Record
        || request.phase != Phase::Before
        || !terminal.visible
        || terminal.ordinal != 0
        || terminal.producer.port.is_some()
        || terminal.producer.address != step.boundary.address
    {
        return Err(Failure::Unsupported);
    }
    if input.source != &terminal.producer.address {
        return Err(Failure::Binding);
    }
    let static_inputs = bindings(cut)?;
    let identity = cut.identity();
    let mut manifest = Manifest {
        version: VERSION,
        frame_version: transcript::VERSION,
        engine: env!("CARGO_PKG_VERSION").into(),
        fingerprint_version: identity.plan.version(),
        plan: identity.plan.digest(),
        upstream: identity.upstream.digest(),
        target: identity.target.digest(),
        selector: request.target.clone(),
        source: input.source.clone(),
        revision: input.revision,
        static_inputs,
        reads: 0,
        rows: 0,
        bytes: 0,
        scan_limit: request.limits.scan.get(),
        source_reads: policy
            .preview()
            .records_per_source()
            .ok_or(Failure::Unsupported)?
            .get(),
        row_limit: request.limits.rows.get(),
        byte_limit: request.limits.bytes.get(),
        frames: [0; 32],
    };
    let mut store = Store::new(
        admission,
        resources.budget,
        resources.root,
        resources.cancel.clone(),
    )?;
    let mut records = input.records();
    loop {
        store.charge_read(id)?;
        manifest.reads += 1;
        let Some(record) = records.read().map_err(Failure::Read)? else {
            break;
        };
        if record.doc_ctx().id() != DocumentId::SYNTHETIC {
            return Err(Failure::Unsupported);
        }
        let size = transcript::encode(
            scratch,
            Position {
                sequence: manifest.rows,
                port: 0,
                parent: None,
            },
            Event::Row(
                Origin {
                    source: 0,
                    ordinal: manifest.reads,
                },
                record,
            ),
        )
        .map_err(Failure::Encoding)?;
        store.push(&scratch[..size])?;
        manifest.rows += 1;
        manifest.bytes += size as u64;
    }
    let stream = store.seal()?;
    manifest.frames = stream.checksum();
    let seal = manifest.digest()?;
    if resources.cancel.is_requested() {
        return Err(store::Error::Cancelled.into());
    }
    Ok(Ingress {
        manifest,
        seal,
        stream,
    })
}

pub(super) fn bindings(
    cut: &Cut<'_>,
) -> Result<std::collections::BTreeMap<String, StaticValue>, Failure> {
    // Refuse a channel string larger than the available logical capture
    // space before copying it. The seal checks the exact JSON cost later.
    let mut remaining = cut.request().limits.bytes.get();
    let mut static_inputs = std::collections::BTreeMap::new();
    for (key, value) in cut.static_inputs() {
        let size = match value {
            clinker_record::Value::String(text) => text.as_str().len() as u64,
            _ => 1,
        };
        remaining = remaining
            .checked_sub(key.len() as u64)
            .and_then(|n| n.checked_sub(size))
            .ok_or(store::Error::Stopped(super::Stop::Bytes))?;
        static_inputs.insert(key.to_owned(), StaticValue::try_from(value)?);
    }
    Ok(static_inputs)
}
