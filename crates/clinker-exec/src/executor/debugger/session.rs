//! Private, process-local retention of verified input and outcome evidence.
//! No replay authority or external output. Never expose bytes as display data,
//! telemetry, OpenLineage events, dead letters or restart state.

pub mod inspection;

use super::{
    ingress::{self, Ingress},
    outcomes,
    sample::Snapshot,
    store, transcript,
};
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::composition::AuthoredNodeAddress;
use std::{
    fs::File,
    io::{Read, Seek, Write},
    num::NonZeroU64,
    path::Path,
    time::{Duration, Instant},
};

/// Authenticated host identities. Use opaque identifiers, never credentials.
/// The host must derive these from current access on every visit.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Scope {
    /// User principal.
    pub user: [u8; 32],
    /// Authorized workspace.
    pub workspace: [u8; 32],
    /// Unique host session.
    pub session: [u8; 32],
}

/// One host quota reservation for one capture. Keep the reservation until
/// release. The host owns and separately budgets the temporary scratch slot.
pub struct Lease<'a> {
    /// Private storage directory independent of run spill cleanup.
    pub root: &'a Path,
    /// Hard ceiling for frames, compact manifest and seal.
    pub bytes: NonZeroU64,
    /// Monotonic lifetime measured from the beginning of handoff.
    pub lifetime: Duration,
    /// Signal on authorization loss or host session termination.
    pub revoked: ShutdownToken,
}

/// Private bytes for an authorized engine consumer. A complete visit begins
/// with the corresponding manifest and includes each frame in order.
pub enum Part<'a> {
    /// Compact JSON in the corresponding input or outcome manifest version.
    Manifest(&'a [u8]),
    /// One complete validated event.
    Frame(&'a [u8]),
}

/// Failures contain no paths, payloads or identities.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// A different principal, workspace or session attempted access.
    Denied,
    /// The original authorization was withdrawn.
    Revoked,
    /// The retention deadline was reached or unrepresentable.
    Expired,
    /// The operation was cancelled.
    Cancelled,
    /// The logical artifact exceeds the reserved quota.
    Quota,
    /// The host slot cannot hold the manifest or largest frame.
    Capacity,
    /// The run could not supply complete evidence.
    Capture(store::Error),
    /// Private storage failed.
    Io,
    /// Evidence changed or could not be verified.
    Invalid,
    /// The handle no longer owns any data.
    Released,
}

// A host may catch a consumer panic at its request boundary.
struct Scratch<'a>(&'a mut [u8]);
impl Drop for Scratch<'_> {
    fn drop(&mut self) {
        self.0.fill(0);
    }
}

struct Access {
    scope: Scope,
    expires: Instant,
    revoked: ShutdownToken,
}

impl Access {
    fn check(&self) -> Result<(), Error> {
        if self.revoked.is_requested() {
            return Err(Error::Revoked);
        }
        if Instant::now() >= self.expires {
            return Err(Error::Expired);
        }
        Ok(())
    }
    fn poll(&self, cancel: &ShutdownToken) -> Result<(), Error> {
        self.check()?;
        if cancel.is_requested() {
            return Err(Error::Cancelled);
        }
        Ok(())
    }
}

// Bind the typed producer and immutable host revision while the verified
// manifest is still available. Avoid parsing private JSON on every check.
fn binding(source: &AuthoredNodeAddress, revision: &[u8; 32]) -> blake3::Hash {
    let mut hash = blake3::Hasher::new();
    hash.update(b"clinker.session.source.v1\0");
    hash.update(revision);
    for segment in source
        .call_path()
        .iter()
        .map(String::as_str)
        .chain(std::iter::once(source.node_name()))
    {
        hash.update(&(segment.len() as u64).to_le_bytes());
        hash.update(segment.as_bytes());
    }
    hash.finalize()
}

/// Private accounting for a verified capture. These totals include hidden
/// outcomes. Never expose them as a display projection or a replay token.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StorageReport {
    /// Complete frames, including source rows and intermediate events.
    pub events: u64,
    /// Logical encoded frame bytes.
    pub frame_bytes: u64,
    /// Total session storage including the manifest and seal.
    pub retained_bytes: u64,
    /// Bytes written to this capture's temporary run spill file.
    pub spill_bytes: u64,
    /// Peak charged frame pages, excluding host and operator memory.
    pub peak_page_bytes: u64,
}

struct Artifact {
    source: blake3::Hash,
    observations: bool,
    usage: store::Usage,
    file: File,
    metadata: usize,
    rows: u64,
    bytes: u64,
    digest: blake3::Hash,
}

impl Artifact {
    fn report(&self) -> StorageReport {
        StorageReport {
            events: self.rows,
            frame_bytes: self.bytes - self.metadata as u64 - 32,
            retained_bytes: self.bytes,
            spill_bytes: self.usage.spill_bytes,
            peak_page_bytes: self.usage.peak_page_bytes,
        }
    }

    // Verify the stored copy before committing and before any callback.
    fn verify(&mut self, access: &Access, cancel: &ShutdownToken) -> Result<(), Error> {
        access.poll(cancel)?;
        self.file.rewind().map_err(|_| Error::Io)?;
        let mut hash = blake3::Hasher::new();
        let mut block = [0; 8192];
        loop {
            access.poll(cancel)?;
            let n = self.file.read(&mut block).map_err(|_| Error::Io)?;
            if n == 0 {
                break;
            }
            hash.update(&block[..n]);
            if hash.count() > self.bytes {
                return Err(Error::Invalid);
            }
        }
        if hash.count() != self.bytes || hash.finalize() != self.digest {
            return Err(Error::Invalid);
        }
        self.file.rewind().map_err(|_| Error::Io)?;
        access.poll(cancel)
    }

    fn visit(
        &mut self,
        access: &Access,
        cancel: &ShutdownToken,
        scratch: &mut [u8],
        mut accept: impl FnMut(Part<'_>),
    ) -> Result<(), Error> {
        self.verify(access, cancel)?;
        let mut hash = blake3::Hasher::new();
        let metadata = scratch.get_mut(..self.metadata).ok_or(Error::Capacity)?;
        self.file.read_exact(metadata).map_err(|_| Error::Io)?;
        hash.update(metadata);
        access.poll(cancel)?;
        accept(Part::Manifest(metadata));
        let mut seal = [0; 32];
        self.file.read_exact(&mut seal).map_err(|_| Error::Io)?;
        hash.update(&seal);
        for sequence in 0..self.rows {
            access.poll(cancel)?;
            let header = scratch
                .get_mut(..transcript::HEADER)
                .ok_or(Error::Capacity)?;
            self.file.read_exact(header).map_err(|_| Error::Io)?;
            let size = transcript::frame_size(header).map_err(|_| Error::Invalid)?;
            let frame = scratch.get_mut(..size).ok_or(Error::Capacity)?;
            self.file
                .read_exact(&mut frame[transcript::HEADER..])
                .map_err(|_| Error::Io)?;
            let (pos, _) = transcript::decode(frame).map_err(|_| Error::Invalid)?;
            if pos.sequence != sequence {
                return Err(Error::Invalid);
            }
            hash.update(frame);
            access.poll(cancel)?;
            accept(Part::Frame(frame));
        }
        if hash.finalize() != self.digest {
            return Err(Error::Invalid);
        }
        access.poll(cancel)
    }
}

trait Evidence: serde::Serialize {
    const OBSERVATIONS: bool;
    fn binding(&self) -> blake3::Hash;
    fn events(&self) -> u64;
    fn bytes(&self) -> u64;
    fn verify_stream(&self, frames: [u8; 32], seal: [u8; 32]) -> bool;
}

impl Evidence for ingress::Manifest {
    const OBSERVATIONS: bool = false;
    fn binding(&self) -> blake3::Hash {
        binding(&self.source, &self.revision)
    }
    fn events(&self) -> u64 {
        self.rows
    }
    fn bytes(&self) -> u64 {
        self.bytes
    }
    fn verify_stream(&self, frames: [u8; 32], seal: [u8; 32]) -> bool {
        self.verify(frames, seal)
    }
}

impl Evidence for outcomes::Manifest {
    const OBSERVATIONS: bool = true;
    fn binding(&self) -> blake3::Hash {
        binding(&self.source, &self.revision)
    }
    fn events(&self) -> u64 {
        self.events
    }
    fn bytes(&self) -> u64 {
        self.bytes
    }
    fn verify_stream(&self, frames: [u8; 32], seal: [u8; 32]) -> bool {
        self.verify(frames, seal)
    }
}

/// Opaque single-capture handle. The anonymous file closes on drop. The
/// host must sweep idle handles with `Session::sweep` and release its quota.
/// No run arbitrator, source, worker or spill lease survives the handoff.
pub struct Session {
    access: Access,
    artifact: Option<Artifact>,
}

impl Session {
    /// Transfer a complete input under the original run's cancellation token.
    /// No handle escapes until run storage is gone and readback succeeds.
    pub fn commit(
        scope: Scope,
        lease: Lease<'_>,
        input: Ingress,
        scratch: &mut [u8],
    ) -> Result<Self, Error> {
        let slot = Scratch(scratch);
        Self::stage(scope, lease, input.into_parts(), slot.0)
    }

    /// Store ordered input and outcome evidence under the same private
    /// retention rules. This confers no permission to execute a replay.
    pub fn commit_observations(
        scope: Scope,
        lease: Lease<'_>,
        observations: outcomes::Observations,
        scratch: &mut [u8],
    ) -> Result<Self, Error> {
        let slot = Scratch(scratch);
        Self::stage(
            scope,
            lease,
            (
                observations.manifest,
                observations.seal,
                observations.stream,
            ),
            slot.0,
        )
    }

    fn stage<M: Evidence>(
        scope: Scope,
        lease: Lease<'_>,
        input: (M, [u8; 32], store::Sealed),
        scratch: &mut [u8],
    ) -> Result<Self, Error> {
        let access = Access {
            scope,
            expires: Instant::now()
                .checked_add(lease.lifetime)
                .ok_or(Error::Expired)?,
            revoked: lease.revoked,
        };
        let (manifest, seal, mut stream) = input;
        let cancel = stream.cancellation().map_err(Error::Capture)?;
        access.poll(&cancel)?;
        let capacity = scratch.len();
        let mut remaining = &mut scratch[..];
        serde_json::to_writer(&mut remaining, &manifest).map_err(|_| Error::Capacity)?;
        let metadata = capacity - remaining.len();
        let bytes = manifest
            .bytes()
            .checked_add(metadata as u64)
            .and_then(|v| v.checked_add(32))
            .filter(|v| *v <= lease.bytes.get())
            .ok_or(Error::Quota)?;
        let mut file = tempfile::tempfile_in(lease.root).map_err(|_| Error::Io)?;
        let mut hash = blake3::Hasher::new();
        let mut write = |data: &[u8]| -> Result<(), Error> {
            access.poll(&cancel)?;
            if data.len() as u64 > bytes - hash.count() {
                return Err(Error::Invalid);
            }
            file.write_all(data).map_err(|_| Error::Io)?;
            hash.update(data);
            Ok(())
        };
        write(&scratch[..metadata])?;
        write(&seal)?;
        let mut frames = blake3::Hasher::new();
        let mut rows = 0;
        loop {
            access.poll(&cancel)?;
            let Some(frame) = stream.read_frame(scratch).map_err(|error| match error {
                store::Error::Capacity => Error::Capacity,
                store::Error::Cancelled => Error::Cancelled,
                other => Error::Capture(other),
            })?
            else {
                break;
            };
            write(frame)?;
            frames.update(frame);
            rows += 1;
        }
        if rows != manifest.events()
            || hash.count() != bytes
            || !manifest.verify_stream(*frames.finalize().as_bytes(), seal)
        {
            return Err(Error::Invalid);
        }
        let usage = stream.completed_usage().map_err(Error::Capture)?;
        if usage.spill_bytes > manifest.bytes() {
            return Err(Error::Invalid);
        }
        file.sync_data().map_err(|_| Error::Io)?;
        let mut artifact = Artifact {
            source: manifest.binding(),
            observations: M::OBSERVATIONS,
            usage: *usage,
            file,
            metadata,
            bytes,
            rows,
            digest: hash.finalize(),
        };
        artifact.verify(&access, &cancel)?;
        Ok(Self {
            access,
            artifact: Some(artifact),
        })
    }

    /// Compare a host snapshot with every retained input, in order. The
    /// host budgets separate read and encoding slots. No outputs are
    /// substituted for inputs, even if row values or origins coincide.
    /// Equality establishes input identity only, never replay permission.
    pub fn matches_snapshot(
        &mut self,
        scope: Scope,
        cancel: &ShutdownToken,
        snapshot: Snapshot<'_>,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<bool, Error> {
        let encoded = Scratch(encode);
        let mut index = 0;
        let mut same = Ok(true);
        self.visit(scope, cancel, read, |part| {
            let Part::Frame(frame) = part else { return };
            if same != Ok(true) {
                return;
            }
            same = (|| {
                let (pos, event) = transcript::decode(frame).map_err(|_| Error::Invalid)?;
                if pos.parent.is_some() {
                    return Ok(true);
                }
                let transcript::View::Row(origin, _) = event else {
                    return Err(Error::Invalid);
                };
                if pos.port != 0 || origin.source != 0 || origin.ordinal != index as u64 + 1 {
                    return Err(Error::Invalid);
                }
                let Some(row) = snapshot.rows.get(index) else {
                    return Ok(false);
                };
                index += 1;
                let size = transcript::encode(encoded.0, pos, transcript::Event::Row(origin, row))
                    .map_err(|err| match err {
                        transcript::Error::Capacity => Error::Capacity,
                        _ => Error::Invalid,
                    })?;
                Ok(frame == &encoded.0[..size])
            })();
        })?;
        let artifact = self.artifact.as_ref().ok_or(Error::Released)?;
        Ok(same?
            && snapshot.completion.is_ok()
            && index == snapshot.rows.len()
            && artifact.source == binding(snapshot.source, &snapshot.revision))
    }

    /// Strict equality of two independently retained observations.
    /// Includes selection, plan, limits, all hidden outcomes and ordering.
    /// Both sessions must belong to the caller and survive readback.
    /// The caller still has to establish actual production dispatch.
    pub fn same_observations(
        &mut self,
        scope: Scope,
        cancel: &ShutdownToken,
        other: &mut Session,
    ) -> Result<bool, Error> {
        if self.access.scope != scope || other.access.scope != scope {
            return Err(Error::Denied);
        }
        let left = self.checked_observations(cancel)?;
        let right = other.checked_observations(cancel)?;
        self.sweep()?;
        other.sweep()?;
        Ok(left == right)
    }

    fn checked_observations(&mut self, cancel: &ShutdownToken) -> Result<blake3::Hash, Error> {
        let artifact = self.verified(cancel)?;
        if !artifact.observations {
            return Err(Error::Invalid);
        }
        Ok(artifact.digest)
    }

    fn verified(&mut self, cancel: &ShutdownToken) -> Result<&Artifact, Error> {
        let mut artifact = self.artifact.take().ok_or(Error::Released)?;
        artifact.verify(&self.access, cancel)?;
        Ok(self.artifact.insert(artifact))
    }

    /// Recheck the whole artifact before reporting private host accounting.
    /// Storage placement has no effect on observation equality.
    pub fn storage_report(
        &mut self,
        scope: Scope,
        cancel: &ShutdownToken,
    ) -> Result<StorageReport, Error> {
        if self.access.scope != scope {
            return Err(Error::Denied);
        }
        Ok(self.verified(cancel)?.report())
    }

    /// Invalidate expired or revoked storage even when no reads occur.
    pub fn sweep(&mut self) -> Result<(), Error> {
        if self.artifact.is_none() {
            return Err(Error::Released);
        }
        self.access.check().inspect_err(|_| self.release())
    }

    /// Explicitly close storage. Repeated release is harmless.
    pub fn release(&mut self) {
        self.artifact = None;
    }

    /// Recheck current authority and stream to a private, non-publishing
    /// consumer. Discard all provisional results unless the visit succeeds.
    /// A foreign request cannot consume or invalidate another owner's data.
    pub fn visit(
        &mut self,
        scope: Scope,
        cancel: &ShutdownToken,
        scratch: &mut [u8],
        accept: impl FnMut(Part<'_>),
    ) -> Result<(), Error> {
        let slot = Scratch(scratch);
        if scope != self.access.scope {
            return Err(Error::Denied);
        }
        let mut artifact = self.artifact.take().ok_or(Error::Released)?;
        artifact.visit(&self.access, cancel, slot.0, accept)?;
        self.artifact = Some(artifact);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> Session {
        let mut file = tempfile::tempfile().unwrap();
        let data = [1; 36];
        file.write_all(&data).unwrap();
        Session {
            access: Access {
                scope: Scope {
                    user: [1; 32],
                    workspace: [2; 32],
                    session: [3; 32],
                },
                expires: Instant::now() + Duration::from_secs(60),
                revoked: ShutdownToken::detached(),
            },
            artifact: Some(Artifact {
                source: blake3::hash(&[]),
                observations: true,
                usage: store::Usage {
                    spill_bytes: 0,
                    peak_page_bytes: 0,
                },
                file,
                metadata: 4,
                rows: 0,
                bytes: 36,
                digest: blake3::hash(&data),
            }),
        }
    }
    #[test]
    fn observation_equality_rechecks_both_files() {
        let mut left = fixture();
        let mut right = fixture();
        let scope = left.access.scope;
        let cancel = ShutdownToken::detached();
        let artifact = right.artifact.as_mut().unwrap();
        artifact.file.rewind().unwrap();
        artifact.file.write_all(&[0]).unwrap();
        assert_eq!(
            left.same_observations(scope, &cancel, &mut right),
            Err(Error::Invalid)
        );
        assert_eq!(right.sweep(), Err(Error::Released));
        assert_eq!(left.sweep(), Ok(()));
    }

    #[test]
    fn damaged_artifact_cannot_disclose_accounting() {
        let mut handle = fixture();
        let scope = handle.access.scope;
        handle.artifact.as_mut().unwrap().file.set_len(0).unwrap();
        assert_eq!(
            handle.storage_report(scope, &ShutdownToken::detached()),
            Err(Error::Invalid)
        );
        assert_eq!(handle.sweep(), Err(Error::Released));
    }

    #[test]
    fn damaged_copy_fails_before_first_callback() {
        let mut handle = fixture();
        let artifact = handle.artifact.as_mut().unwrap();
        artifact.file.rewind().unwrap();
        artifact.file.write_all(&[0]).unwrap();
        let mut slot = [9; 64];
        assert_eq!(
            handle.visit(
                handle.access.scope,
                &ShutdownToken::detached(),
                &mut slot,
                |_| panic!()
            ),
            Err(Error::Invalid)
        );
        assert_eq!(slot, [0; 64]);
        assert_eq!(handle.sweep(), Err(Error::Released));
    }
    #[test]
    fn sweep_closes_idle_files() {
        let mut handle = fixture();
        handle.access.expires = Instant::now();
        assert_eq!(handle.sweep(), Err(Error::Expired));
        assert_eq!(handle.sweep(), Err(Error::Released));
        let mut handle = fixture();
        handle.access.revoked.request();
        assert_eq!(handle.sweep(), Err(Error::Revoked));
        assert_eq!(handle.sweep(), Err(Error::Released));
    }
    #[test]
    fn unwinding_consumer_clears_private_slot() {
        let mut handle = fixture();
        let mut slot = [9; 64];
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            handle.visit(
                handle.access.scope,
                &ShutdownToken::detached(),
                &mut slot,
                |_| panic!("consumer stopped"),
            )
        }));
        assert!(result.is_err());
        assert_eq!(slot, [0; 64]);
        assert_eq!(handle.sweep(), Err(Error::Released));
    }
}
