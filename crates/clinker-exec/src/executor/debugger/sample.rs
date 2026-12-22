//! Finite diagnostic batches over host-owned virtual records. This is a
//! display format only. It is not an executable capsule, restart log,
//! OpenLineage event, telemetry signal or dead-letter artifact.

use super::display::{DisplayError, Grant, SAMPLE_VERSION};
use super::{Admission, DigestWriter, RunPolicy, Stop};
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::composition::AuthoredNodeAddress;
use clinker_plan::plan::debugger::{
    Selector,
    cut::{Capture, Cut, Operation, Phase},
};
use clinker_record::Record;
use serde::{Deserialize, Serialize};

/// Display batch manifest version, independent of row and capsule encodings.
pub const VERSION: u16 = 1;

/// Immutable records supplied by the host in the cut's terminal order.
/// The host authorizes the binding and computes a stable revision before use.
pub struct Snapshot<'a> {
    /// Exact producer, including the enclosing call chain.
    pub source: &'a AuthoredNodeAddress,
    /// Opaque snapshot digest. Do not put locators or credentials here.
    pub revision: [u8; 32],
    /// Already admitted host storage. This API never opens a source.
    pub rows: &'a [Record],
    /// Supply Ok only for a confirmed EOF. A failed or interrupted host
    /// read must carry its error even when no records were delivered.
    pub completion: Result<(), ReadFailure>,
}

/// Why a host-supplied stream ended without EOF. Never include private
/// diagnostics, source paths or payloads in this status.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadFailure {
    /// The host could not read or decode the next record.
    Source,
    /// The host stopped collecting records before establishing EOF.
    Incomplete,
}

pub(super) struct Records<'a> {
    rows: std::slice::Iter<'a, Record>,
    completion: Result<(), ReadFailure>,
}

impl<'a> Snapshot<'a> {
    pub(super) fn records(&self) -> Records<'a> {
        Records {
            rows: self.rows.iter(),
            completion: self.completion,
        }
    }
}

impl<'a> Records<'a> {
    // The caller must charge a read before every poll, including the
    // terminal status. A failed read can never become EOF on retry.
    pub(super) fn read(&mut self) -> Result<Option<&'a Record>, ReadFailure> {
        match self.rows.next() {
            Some(row) => Ok(Some(row)),
            None => self.completion.map(|()| None),
        }
    }
}

/// Why the display prefix ended. Only the first case saw every virtual EOF.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum End {
    /// Every supplied snapshot returned end of input on a charged read.
    SnapshotsExhausted,
    /// The next attempted read exceeded the shared scan budget.
    ScanLimit,
    /// The next attempted read exceeded this input's allowance.
    SourceLimit,
    /// The maximum retained row count was reached.
    RowLimit,
    /// Another complete framed row would exceed the byte budget.
    ByteLimit,
    /// Caller-owned output space was exhausted before the logical limit.
    BufferLimit,
}

/// No display batch is returned on these failures.
#[derive(Debug, PartialEq, Eq)]
pub enum Failure {
    /// A virtual input failed before its end could be established.
    Read(ReadFailure),
    /// Executor policy did not allow this preview.
    Policy(Stop),
    /// Record capture, hidden terminals, repeated sources or dispatch required.
    Unsupported,
    /// An input is missing, out of order or belongs to a different producer.
    Binding,
    /// Cooperative cancellation before completion.
    Cancelled,
    /// A checked descriptor could not be encoded.
    Encoding,
}

/// The display prefix is grouped by terminal ordinal. This order carries no
/// claim about interleaving during a production run.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Schema version of this manifest.
    pub version: u16,
    /// Schema version of each newline-delimited JSON record.
    pub row_version: u16,
    /// Producing library version.
    pub engine: String,
    /// Semantic fingerprint version.
    pub fingerprint_version: u32,
    /// Whole effective plan digest.
    pub plan: [u8; 32],
    /// Required input closure.
    pub upstream: [u8; 32],
    /// Selected operator.
    pub target: [u8; 32],
    /// Address and optional directed port.
    pub selector: Selector,
    /// True for an observation before dispatch.
    pub before: bool,
    /// Digest of the ordered producer identities and supplied revisions.
    pub snapshots: [u8; 32],
    /// Total number of admitted snapshot inputs.
    pub inputs: usize,
    /// Number of leading terminal ordinals with an observed EOF.
    pub exhausted: usize,
    /// Read attempts, including the ones that established EOF.
    pub reads: u64,
    /// Rows encountered before projection, including a row too large to retain.
    pub observed: u64,
    /// Complete encoded rows.
    pub retained: u64,
    /// Encoded row bytes including one newline per row.
    pub bytes: u64,
    /// At least one retained row masked a field or omitted a container.
    pub restricted: bool,
    /// Configured maximum number of sources.
    pub source_limit: u64,
    /// Caller scratch capacity, independent of the logical byte ceiling.
    pub buffer_limit: u64,
    /// Aggregate scan limit.
    pub scan_limit: u64,
    /// Read limit for each source.
    pub per_source_limit: u64,
    /// Maximum retained rows.
    pub row_limit: u64,
    /// Maximum retained payload bytes.
    pub byte_limit: u64,
    /// Coverage of this prefix only.
    pub end: End,
}

/// Immutable, private view of a finished display prefix. Its lifetime is
/// bounded by the host's scratch borrow. Do not expose unused scratch bytes.
///
/// Display rows cannot substitute for authenticated execution evidence.
/// ```compile_fail,E0308
/// use clinker_exec::executor::debugger::{sample::Sample, session::inspection::RetainedExecution};
/// fn replay_input(display: Sample<'_>) -> RetainedExecution {
///     display
/// }
/// ```
pub struct Sample<'a> {
    manifest: Manifest,
    data: &'a [u8],
    checksum: [u8; 32],
}

impl Sample<'_> {
    /// Read the coverage summary before displaying the data.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }
    /// Complete JSON rows separated by newlines. Each cell carries its status.
    pub fn rows(&self) -> &[u8] {
        self.data
    }
    /// Integrity check for trusted storage. Not an authentication credential.
    pub fn checksum(&self) -> [u8; 32] {
        self.checksum
    }
}

impl Manifest {
    /// Verify a stored payload against this manifest and a trusted checksum.
    /// Unknown versions and incompatible builds fail before processing rows.
    pub fn verify(&self, data: &[u8], expected: [u8; 32]) -> bool {
        self.version == VERSION
            && self.row_version == SAMPLE_VERSION
            && self.engine == env!("CARGO_PKG_VERSION")
            && self.fingerprint_version == clinker_plan::plan::SemanticFingerprint::VERSION
            && self.bytes == data.len() as u64
            && self.digest(data) == Ok(expected)
    }

    fn digest(&self, data: &[u8]) -> Result<[u8; 32], Failure> {
        let mut hash = blake3::Hasher::new();
        hash.update(b"clinker.display.v1\0");
        serde_json::to_writer(DigestWriter(&mut hash), self).map_err(|_| Failure::Encoding)?;
        hash.update(b"\0");
        hash.update(data);
        Ok(*hash.finalize().as_bytes())
    }
}

impl RunPolicy {
    /// Sample direct virtual boundaries only. Never skip an intervening
    /// operator. A cap reached at the last row is still a limit, not EOF.
    /// The caller owns authorization, storage and retention of the result.
    pub fn sample_virtual_inputs<'b>(
        self,
        cut: Cut<'_>,
        inputs: &[Snapshot<'_>],
        grants: &[Grant<'_>],
        scratch: &'b mut [u8],
        cancel: &ShutdownToken,
    ) -> Result<Sample<'b>, Failure> {
        if cancel.is_requested() {
            return Err(Failure::Cancelled);
        }
        let mut admission = self.admit_debug_cut(cut).map_err(Failure::Policy)?;
        let cut = admission.cut();
        if cut.request().capture != Capture::Sample || cut.steps().len() != cut.terminals().len() {
            return Err(Failure::Unsupported);
        }
        if inputs.len() != cut.terminals().len() {
            return Err(Failure::Binding);
        }
        let mut bindings = blake3::Hasher::new();
        bindings.update(b"clinker.display.inputs.v1\0");
        for ((step, point), input) in cut.steps().iter().zip(cut.terminals()).zip(inputs) {
            if !matches!(step.operation, Operation::Virtual(_))
                || !point.visible
                || point.producer.address != step.boundary.address
                || point.producer.port.is_some()
            {
                return Err(Failure::Unsupported);
            }
            if input.source != &point.producer.address {
                return Err(Failure::Binding);
            }
            serde_json::to_writer(DigestWriter(&mut bindings), input.source)
                .map_err(|_| Failure::Encoding)?;
            bindings.update(&input.revision);
        }
        let limits = cut.request().limits;
        let identity = cut.identity();
        let mut manifest = Manifest {
            version: VERSION,
            row_version: SAMPLE_VERSION,
            engine: env!("CARGO_PKG_VERSION").into(),
            fingerprint_version: identity.plan.version(),
            plan: identity.plan.digest(),
            upstream: identity.upstream.digest(),
            target: identity.target.digest(),
            selector: cut.request().target.clone(),
            before: cut.request().phase == Phase::Before,
            snapshots: *bindings.finalize().as_bytes(),
            inputs: inputs.len(),
            exhausted: 0,
            reads: 0,
            observed: 0,
            retained: 0,
            bytes: 0,
            restricted: false,
            source_limit: limits.sources.get(),
            buffer_limit: scratch.len() as u64,
            scan_limit: limits.scan.get(),
            per_source_limit: self
                .preview()
                .records_per_source()
                .ok_or(Failure::Unsupported)?
                .get(),
            row_limit: limits.rows.get(),
            byte_limit: limits.bytes.get(),
            end: End::SnapshotsExhausted,
        };
        let result = admission
            .fill(&mut manifest, inputs, grants, scratch, cancel)
            .and_then(|end| {
                manifest.end = end;
                manifest.digest(&scratch[..manifest.bytes as usize])
            });
        match result {
            Ok(checksum) if !cancel.is_requested() => {
                let data = &scratch[..manifest.bytes as usize];
                Ok(Sample {
                    manifest,
                    data,
                    checksum,
                })
            }
            other => {
                scratch[..manifest.bytes as usize].fill(0);
                Err(other.err().unwrap_or(Failure::Cancelled))
            }
        }
    }
}

impl Admission<'_> {
    fn fill(
        &mut self,
        manifest: &mut Manifest,
        inputs: &[Snapshot<'_>],
        grants: &[Grant<'_>],
        scratch: &mut [u8],
        cancel: &ShutdownToken,
    ) -> Result<End, Failure> {
        for (ordinal, input) in inputs.iter().enumerate() {
            let Operation::Virtual(source) = self.cut.steps()[ordinal].operation else {
                return Err(Failure::Unsupported);
            };
            let mut records = input.records();
            loop {
                if cancel.is_requested() {
                    return Err(Failure::Cancelled);
                }
                if self.rows == 0 {
                    return Ok(End::RowLimit);
                }
                if self.bytes <= 1 {
                    return Ok(End::ByteLimit);
                }
                let offset = manifest.bytes as usize;
                if scratch.len() - offset <= 1 {
                    return Ok(End::BufferLimit);
                }
                match self.charge_read(source) {
                    Ok(()) => manifest.reads += 1,
                    Err(Stop::Scan) => return Ok(End::ScanLimit),
                    Err(Stop::Source) => return Ok(End::SourceLimit),
                    Err(reason) => return Err(Failure::Policy(reason)),
                }
                let Some(record) = records.read().map_err(Failure::Read)? else {
                    manifest.exhausted += 1;
                    break;
                };
                manifest.observed += 1;
                // Reserve the delimiter in both budgets before writing the row.
                self.bytes -= 1;
                let last = scratch.len() - 1;
                let len = match self.project_sample(
                    ordinal,
                    record,
                    grants,
                    &mut scratch[offset..last],
                ) {
                    Ok(row) => {
                        manifest.restricted |= row.restricted();
                        row.json().len()
                    }
                    Err(DisplayError::Buffer) => return Ok(End::BufferLimit),
                    Err(DisplayError::Stopped(Stop::Bytes)) => return Ok(End::ByteLimit),
                    Err(DisplayError::Stopped(reason)) => return Err(Failure::Policy(reason)),
                    Err(DisplayError::Unavailable) => return Err(Failure::Unsupported),
                };
                scratch[offset + len] = b'\n';
                manifest.bytes += (len + 1) as u64;
                manifest.retained += 1;
            }
        }
        Ok(End::SnapshotsExhausted)
    }
}
