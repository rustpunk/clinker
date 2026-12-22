//! Private run-scoped retention for validated frames. Sealing checks stored
//! bytes and ordering, not semantic completeness. A sealed stream must still
//! pass capsule validation before any replay or session handoff.

use super::{
    Admission, CompiledSourceInstanceId, Stop,
    transcript::{self, View},
};
use crate::pipeline::memory::walk::{
    OwnedSpillResult, ThreadRole, WalkOwnedRegistration, WalkOwnedSpill, register_walk_owned,
    thread_role,
};
use crate::pipeline::memory::{
    ConsumerHandle, ConsumerId, ConsumerSpillError, MemoryArbitrator, MemoryConsumer,
};
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::debugger::cut::Capture;
use clinker_plan::runtime_error::{ConsumerLabel, MemorySurface};
use std::{
    cell::RefCell,
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    num::NonZeroU64,
    path::{Path, PathBuf},
    rc::Rc,
    sync::Arc,
};

const LABEL: &str = "$debugger";
const BLOCK: usize = 4080;
const CHARGE: u64 = size_of::<Page>() as u64;

/// No private payload or physical location appears in errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// Only an admitted record selection can retain private frames.
    Policy,
    /// Capture policy stopped the run.
    Stopped(Stop),
    /// Malformed frame, invalid source, wrong ordinal or broken seal.
    Invalid,
    /// The caller's read slot is too small.
    Capacity,
    /// Run cancellation won before the next operation.
    Cancelled,
    /// Run-owned spill capacity exhausted.
    Quota,
    /// Private storage could not be written or read.
    Io,
    /// The run could not register or charge capture memory.
    Memory,
    /// A prior failure already invalidated this stream.
    Failed,
}

struct CaptureConsumer(Arc<ConsumerHandle>);
impl MemoryConsumer for CaptureConsumer {
    fn current_usage(&self) -> u64 {
        self.0.bytes()
    }
    fn peak_charged_bytes(&self) -> Option<u64> {
        Some(self.0.peak_bytes())
    }
    fn spill_priority(&self) -> i32 {
        0
    }
    fn can_back_pressure(&self) -> bool {
        false
    }
    fn try_spill(&self, target: u64) -> Result<u64, ConsumerSpillError> {
        self.0.request_spill();
        // The walk releases the charge later, when the owner polls.
        let freed = 0;
        if freed < target {
            Err(ConsumerSpillError::BelowTarget { target, freed })
        } else {
            Ok(freed)
        }
    }
}

// A linked stack avoids a second, unbounded allocation for a page index.
// Unlink iteratively on every exit, including a failed spill.
struct Page {
    next: Option<Box<Page>>,
    used: usize,
    bytes: [u8; BLOCK],
}

struct Buffer {
    cancel: ShutdownToken,
    handle: Arc<ConsumerHandle>,
    root: PathBuf,
    file: Option<File>,
    disk: u64,
    offset: u64,
    pages: Option<Box<Page>>,
    skip: usize,
    reading: bool,
    failure: Option<Error>,
}

impl Buffer {
    fn reverse(&mut self) {
        let mut rest = self.pages.take();
        while let Some(mut page) = rest {
            rest = page.next.take();
            page.next = self.pages.take();
            self.pages = Some(page);
        }
    }
    fn pop(&mut self) {
        if let Some(mut page) = self.pages.take() {
            self.pages = page.next.take();
            drop(page);
            self.handle.sub_bytes(CHARGE);
        }
        self.skip = 0;
    }
    fn release(&mut self, budget: &MemoryArbitrator) {
        while self.pages.is_some() {
            self.pop();
        }
        // The anonymous file is unlinked by the OS on close.
        drop(self.file.take());
        budget.release_spill_bytes(LABEL, std::mem::take(&mut self.disk));
    }
    fn check(&self) -> Result<(), Error> {
        self.failure.map_or(Ok(()), Err)
    }
    fn spill(&mut self, budget: &MemoryArbitrator) -> Result<(), PipelineError> {
        if self.pages.is_none() {
            return Ok(());
        }
        if self.failure.is_some() {
            return Err(PipelineError::Io(std::io::Error::other(
                "capture already failed",
            )));
        }
        if !self.reading {
            self.reverse();
        }
        let result = self.write_pages(budget);
        if let Err(error) = &result {
            self.failure = Some(match error {
                PipelineError::Interrupted => Error::Cancelled,
                PipelineError::SpillCapExceeded { .. } => Error::Quota,
                _ => Error::Io,
            });
        }
        result
    }
    fn write_pages(&mut self, budget: &MemoryArbitrator) -> Result<(), PipelineError> {
        if self.file.is_none() {
            self.file = Some(tempfile::tempfile_in(&self.root).map_err(PipelineError::Io)?);
        }
        let file = self
            .file
            .as_mut()
            .ok_or_else(|| PipelineError::Io(std::io::Error::other("missing capture file")))?;
        file.seek(SeekFrom::End(0)).map_err(PipelineError::Io)?;
        while let Some(page) = &self.pages {
            if self.cancel.is_requested() {
                return Err(PipelineError::Interrupted);
            }
            let data = &page.bytes[self.skip..page.used];
            let n = data.len() as u64;
            if budget.try_reserve_spill_bytes(LABEL, n) {
                return Err(PipelineError::spill_cap_exceeded(
                    LABEL,
                    budget.max_spill_bytes(),
                    n,
                    budget.cumulative_spill_bytes(),
                ));
            }
            self.disk += n;
            self.file
                .as_mut()
                .ok_or_else(|| PipelineError::Io(std::io::Error::other("missing capture file")))?
                .write_all(data)
                .map_err(PipelineError::Io)?;
            self.pop();
        }
        Ok(())
    }
    fn verify(&mut self, digest: blake3::Hash, cancel: &ShutdownToken) -> Result<(), Error> {
        self.check()?;
        self.reverse();
        self.reading = true;
        let mut hash = blake3::Hasher::new();
        if let Some(file) = &mut self.file {
            file.flush().map_err(|_| Error::Io)?;
            file.rewind().map_err(|_| Error::Io)?;
            let mut scratch = [0; 8192];
            loop {
                if cancel.is_requested() {
                    return Err(Error::Cancelled);
                }
                let n = file.read(&mut scratch).map_err(|_| Error::Io)?;
                if n == 0 {
                    break;
                }
                hash.update(&scratch[..n]);
            }
        }
        let mut next = self.pages.as_deref();
        while let Some(page) = next {
            if cancel.is_requested() {
                return Err(Error::Cancelled);
            }
            hash.update(&page.bytes[..page.used]);
            next = page.next.as_deref();
        }
        if hash.finalize() != digest {
            return Err(Error::Invalid);
        }
        Ok(())
    }
    fn read(&mut self, mut output: &mut [u8]) -> Result<(), Error> {
        self.check()?;
        if self.offset < self.disk {
            let n = (self.disk - self.offset).min(output.len() as u64) as usize;
            let file = self.file.as_mut().ok_or(Error::Io)?;
            file.seek(SeekFrom::Start(self.offset))
                .map_err(|_| Error::Io)?;
            file.read_exact(&mut output[..n]).map_err(|_| Error::Io)?;
            self.offset += n as u64;
            output = &mut output[n..];
        }
        while !output.is_empty() {
            if self.cancel.is_requested() {
                return Err(Error::Cancelled);
            }
            let page = self.pages.as_ref().ok_or(Error::Invalid)?;
            let n = output.len().min(page.used - self.skip);
            output[..n].copy_from_slice(&page.bytes[self.skip..self.skip + n]);
            output = &mut output[n..];
            self.skip += n;
            if self.skip == page.used {
                self.pop();
            }
        }
        Ok(())
    }
}

impl WalkOwnedSpill for Buffer {
    fn spill_owned(
        &mut self,
        _id: ConsumerId,
        budget: &MemoryArbitrator,
    ) -> Result<OwnedSpillResult, PipelineError> {
        if self.pages.is_none() {
            return Ok(OwnedSpillResult::NothingToWrite);
        }
        self.spill(budget)?;
        Ok(OwnedSpillResult::Wrote)
    }
}

struct Storage {
    budget: Arc<MemoryArbitrator>,
    handle: Arc<ConsumerHandle>,
    id: ConsumerId,
    buffer: Rc<RefCell<Buffer>>,
    registration: Option<WalkOwnedRegistration>,
    cancel: ShutdownToken,
}
impl Drop for Storage {
    fn drop(&mut self) {
        drop(self.registration.take());
        self.buffer.borrow_mut().release(&self.budget);
        self.budget.unregister_consumer(self.id);
    }
}

impl Storage {
    fn new(
        budget: Arc<MemoryArbitrator>,
        spill_root: &Path,
        cancel: ShutdownToken,
    ) -> Result<Self, Error> {
        let handle = ConsumerHandle::new();
        let id = budget
            .register_consumer(
                Arc::new(CaptureConsumer(handle.clone())),
                handle.clone(),
                ConsumerLabel {
                    node: LABEL.into(),
                    surface: MemorySurface::OutputStaging,
                },
            )
            .map_err(|_| Error::Memory)?;
        let buffer = Rc::new(RefCell::new(Buffer {
            cancel: cancel.clone(),
            handle: handle.clone(),
            root: spill_root.to_owned(),
            file: None,
            disk: 0,
            offset: 0,
            pages: None,
            skip: 0,
            reading: false,
            failure: None,
        }));
        let mut storage = Storage {
            budget,
            handle,
            id,
            buffer,
            registration: None,
            cancel,
        };
        storage.registration = Some(
            register_walk_owned(&storage.budget, id, &storage.handle, &storage.buffer)
                .map_err(|_| Error::Memory)?,
        );
        Ok(storage)
    }
    fn poll(&self) -> Result<(), Error> {
        if self.cancel.is_requested() {
            return Err(Error::Cancelled);
        }
        self.buffer.borrow().check()?;
        if self.handle.take_spill_request() {
            self.spill()?;
        }
        Ok(())
    }
    fn spill(&self) -> Result<(), Error> {
        let mut buffer = self.buffer.borrow_mut();
        buffer
            .spill(&self.budget)
            .map_err(|_| buffer.failure.unwrap_or(Error::Io))
    }
    fn grow(&self) -> Result<(), Error> {
        // Do not hold the walk cell while charging. This request may itself
        // elect and spill our previously filled pages.
        if let Err(short) = self.handle.try_grow(CHARGE) {
            self.buffer.borrow().check()?;
            if short.is_closed() || short.oversized || thread_role(&self.budget) == ThreadRole::Walk
            {
                return Err(Error::Memory);
            }
            self.spill()?;
            self.handle.try_grow(CHARGE).map_err(|_| Error::Memory)?;
        }
        let mut buffer = self.buffer.borrow_mut();
        buffer.pages = Some(Box::new(Page {
            next: buffer.pages.take(),
            used: 0,
            bytes: [0; BLOCK],
        }));
        Ok(())
    }
    fn append(&self, mut data: &[u8]) -> Result<(), Error> {
        while !data.is_empty() {
            self.poll()?;
            if self
                .buffer
                .borrow()
                .pages
                .as_ref()
                .is_none_or(|p| p.used == BLOCK)
            {
                self.grow()?;
            }
            let mut buffer = self.buffer.borrow_mut();
            let page = buffer.pages.as_mut().ok_or(Error::Memory)?;
            let n = data.len().min(BLOCK - page.used);
            page.bytes[page.used..page.used + n].copy_from_slice(&data[..n]);
            page.used += n;
            data = &data[n..];
        }
        Ok(())
    }
}

/// A run-owned frame spool. Failure invalidates the complete stream and
/// releases its ledger and disk charges. This type cannot outlive the walk
/// thread or publish a session artifact.
pub struct Store<'a> {
    admission: Admission<'a>,
    storage: Option<Storage>,
    count: u64,
    hash: blake3::Hasher,
}

impl<'a> Store<'a> {
    pub(super) fn cut(&self) -> &super::Cut<'a> {
        self.admission.cut()
    }
    /// Use the run's arbitrator and vetted private spill root. No configured
    /// input or output is opened. The frame producer owns its scratch slot.
    pub fn new(
        admission: Admission<'a>,
        budget: Arc<MemoryArbitrator>,
        spill_root: &Path,
        cancel: ShutdownToken,
    ) -> Result<Self, Error> {
        if cancel.is_requested() {
            return Err(Error::Cancelled);
        }
        if admission.cut.request().capture != Capture::Record || admission.stopped().is_some() {
            return Err(Error::Policy);
        }
        let storage = Storage::new(budget, spill_root, cancel)?;
        Ok(Self {
            admission,
            storage: Some(storage),
            count: 0,
            hash: blake3::Hasher::new(),
        })
    }
    /// Charge before each virtual input read, including a probe for EOF.
    pub fn charge_read(&mut self, input: CompiledSourceInstanceId) -> Result<(), Error> {
        let storage = self.storage.take().ok_or(Error::Failed)?;
        storage.poll()?;
        self.admission.charge_read(input).map_err(Error::Stopped)?;
        self.storage = Some(storage);
        Ok(())
    }
    /// Highest resident page charge so far.
    pub fn peak_bytes(&self) -> u64 {
        self.storage.as_ref().map_or(0, |s| s.handle.peak_bytes())
    }
    /// Charge and retain one complete frame, in sequence.
    pub fn push(&mut self, frame: &[u8]) -> Result<(), Error> {
        self.push_in(frame, 0..self.admission.cut.terminals().len())
    }

    // Private intermediate output ranges are assigned by the dispatcher.
    // Public callers can still submit only actual cut terminals.
    pub(super) fn push_in(
        &mut self,
        frame: &[u8],
        ports: std::ops::Range<usize>,
    ) -> Result<(), Error> {
        let storage = self.storage.take().ok_or(Error::Failed)?;
        storage.poll()?;
        let (pos, event) = transcript::decode(frame).map_err(|_| Error::Invalid)?;
        if pos.sequence != self.count || !ports.contains(&(pos.port as usize)) {
            return Err(Error::Invalid);
        }
        let origin = match event {
            View::Row(origin, _)
            | View::StructuralReject(_, origin, _, _)
            | View::Rejected(origin, _)
            | View::Dropped(origin) => Some(origin),
            View::Open(_) | View::Close(_) => None,
        };
        if origin.is_some_and(|origin| origin.source as usize >= self.admission.reads.len()) {
            return Err(Error::Invalid);
        }
        self.admission
            .charge_event(NonZeroU64::new(frame.len() as u64).ok_or(Error::Invalid)?)
            .map_err(Error::Stopped)?;
        storage.append(frame)?;
        self.hash.update(frame);
        self.count += 1;
        self.storage = Some(storage);
        Ok(())
    }
    /// Verify every retained byte before exposing a one-pass private reader.
    /// This proves storage integrity only, never end-of-input or replay scope.
    pub fn seal(mut self) -> Result<Sealed, Error> {
        let storage = self.storage.take().ok_or(Error::Failed)?;
        storage.poll()?;
        let digest = self.hash.finalize();
        storage
            .buffer
            .borrow_mut()
            .verify(digest, &storage.cancel)?;
        storage.poll()?;
        Ok(Sealed {
            storage: Some(storage),
            count: self.count,
            completed: None,
            next: 0,
            digest,
        })
    }
}

/// Private, one-pass reader. All storage is released on EOF, error or drop.
pub struct Sealed {
    storage: Option<Storage>,
    count: u64,
    next: u64,
    completed: Option<Usage>,
    digest: blake3::Hash,
}

#[derive(Clone, Copy)]
pub(super) struct Usage {
    pub(super) spill_bytes: u64,
    pub(super) peak_page_bytes: u64,
}

impl Sealed {
    pub(super) fn completed_usage(&self) -> Result<&Usage, Error> {
        self.completed.as_ref().ok_or(Error::Failed)
    }

    pub(super) fn cancellation(&self) -> Result<ShutdownToken, Error> {
        Ok(self.storage.as_ref().ok_or(Error::Failed)?.cancel.clone())
    }
    /// Digest of the concatenated, ordered frames.
    pub fn checksum(&self) -> [u8; 32] {
        *self.digest.as_bytes()
    }
    /// Read one fully validated frame. Errors clear the supplied slot and
    /// abort the stream. The caller must clear a successful slot after use.
    pub fn read_frame<'b>(&mut self, scratch: &'b mut [u8]) -> Result<Option<&'b [u8]>, Error> {
        match self.read(scratch) {
            Ok(Some(size)) => Ok(Some(&scratch[..size])),
            Ok(None) => Ok(None),
            Err(error) => {
                scratch.fill(0);
                Err(error)
            }
        }
    }
    fn read(&mut self, scratch: &mut [u8]) -> Result<Option<usize>, Error> {
        let storage = self.storage.take().ok_or(Error::Failed)?;
        storage.poll()?;
        if self.next == self.count {
            // Pressure can spill an unread tail during handoff. Measure
            // this consumer at EOF before dropping its spill reservation.
            self.completed = Some(Usage {
                spill_bytes: storage.buffer.borrow().disk,
                peak_page_bytes: storage.handle.peak_bytes(),
            });
            return Ok(None);
        }
        let mut buffer = storage.buffer.borrow_mut();
        let header = scratch
            .get_mut(..transcript::HEADER)
            .ok_or(Error::Capacity)?;
        buffer.read(header)?;
        let size = transcript::frame_size(header).map_err(|_| Error::Invalid)?;
        let frame = scratch.get_mut(..size).ok_or(Error::Capacity)?;
        buffer.read(&mut frame[transcript::HEADER..])?;
        drop(buffer);
        let (pos, _) = transcript::decode(frame).map_err(|_| Error::Invalid)?;
        if pos.sequence != self.next {
            return Err(Error::Invalid);
        }
        storage.poll()?;
        self.next += 1;
        self.storage = Some(storage);
        Ok(Some(size))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::memory::{
        Priority,
        walk::{WalkContextGuard, WalkReclaimSet, WalkSpillSettings},
    };
    use clinker_plan::config::CompressMode;

    fn budget() -> Arc<MemoryArbitrator> {
        Arc::new(MemoryArbitrator::with_policy(
            4 * CHARGE,
            0.8,
            0.6,
            Box::new(Priority),
        ))
    }

    #[test]
    fn usage_includes_only_the_unread_tail_when_spill_starts_during_handoff() {
        use transcript::{Event, Origin, Position};
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let storage = Storage::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
        let mut scratch = [0; 512];
        let mut hash = blake3::Hasher::new();
        let mut last = 0;
        for sequence in 0..2 {
            last = transcript::encode(
                &mut scratch,
                Position {
                    sequence,
                    port: 0,
                    parent: None,
                },
                Event::Dropped(Origin {
                    source: 0,
                    ordinal: sequence + 1,
                }),
            )
            .unwrap();
            hash.update(&scratch[..last]);
            storage.append(&scratch[..last]).unwrap();
        }
        let digest = hash.finalize();
        storage
            .buffer
            .borrow_mut()
            .verify(digest, &storage.cancel)
            .unwrap();
        let handle = storage.handle.clone();
        let mut stream = Sealed {
            storage: Some(storage),
            count: 2,
            next: 0,
            completed: None,
            digest,
        };
        assert!(stream.read_frame(&mut scratch).unwrap().is_some());
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        handle.request_spill();
        assert!(stream.read_frame(&mut scratch).unwrap().is_some());
        assert_eq!(budget.cumulative_spill_bytes(), last as u64);
        assert!(stream.completed_usage().is_err());
        assert!(stream.read_frame(&mut scratch).unwrap().is_none());
        let usage = stream.completed_usage().unwrap();
        assert_eq!(usage.spill_bytes, last as u64);
        assert_eq!(usage.peak_page_bytes, CHARGE);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert_eq!(budget.consumer_count(), 0);
    }

    #[test]
    fn walk_reclaims_full_pages_and_only_unread_tail() {
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let set = Rc::new(RefCell::new(WalkReclaimSet::new(WalkSpillSettings {
            spill_root: Arc::from(root.path()),
            spill_compress: CompressMode::Auto,
            batch_size: 1024,
        })));
        let _walk = WalkContextGuard::install(&budget, set);
        let storage = Storage::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
        let data: Vec<_> = (0..BLOCK * 10 + 71).map(|i| (i % 251) as u8).collect();
        storage.append(&data).unwrap();
        assert!(budget.reclaim_rounds() > 0);
        let mut buffer = storage.buffer.borrow_mut();
        buffer.verify(blake3::hash(&data), &storage.cancel).unwrap();
        let split = buffer.disk as usize + 7;
        let mut out = vec![0; data.len()];
        buffer.read(&mut out[..split]).unwrap();
        drop(buffer);
        storage.handle.request_spill();
        storage.poll().unwrap();
        assert_eq!(budget.sum_consumer_usage(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), data.len() as u64 - 7);
        storage.buffer.borrow_mut().read(&mut out[split..]).unwrap();
        assert_eq!(out, data);
        drop(storage);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert_eq!(budget.consumer_count(), 0);
    }

    #[test]
    fn walk_spill_honors_cancellation_even_without_owner_poll() {
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let cancel = ShutdownToken::detached();
        let storage = Storage::new(budget.clone(), root.path(), cancel.clone()).unwrap();
        storage.append(b"already spilled").unwrap();
        storage.spill().unwrap();
        let prior = budget.cumulative_spill_bytes();
        assert!(prior > 0);
        storage.append(&[1; BLOCK + 1]).unwrap();
        cancel.request();
        let mut buffer = storage.buffer.borrow_mut();
        assert!(matches!(
            buffer.spill_owned(storage.id, &budget),
            Err(PipelineError::Interrupted)
        ));
        assert_eq!(buffer.check(), Err(Error::Cancelled));
        assert_eq!(budget.cumulative_spill_bytes(), prior);
        drop(buffer);
        drop(storage);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert_eq!(budget.sum_consumer_usage(), 0);
    }

    #[test]
    fn second_page_quota_failure_invalidates_the_written_prefix() {
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        budget.set_max_spill_bytes(BLOCK as u64).unwrap();
        let storage = Storage::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
        storage.append(&[7; BLOCK + 1]).unwrap();
        assert_eq!(storage.spill(), Err(Error::Quota));
        assert_eq!(budget.cumulative_spill_bytes(), BLOCK as u64);
        assert_eq!(budget.sum_consumer_usage(), CHARGE);
        assert_eq!(storage.poll(), Err(Error::Quota));
        assert_eq!(
            storage
                .buffer
                .borrow_mut()
                .verify(blake3::hash(&[7; BLOCK]), &storage.cancel),
            Err(Error::Quota)
        );
        drop(storage);
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(budget.sum_consumer_usage(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert!(root.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn corrupted_file_fails_seal() {
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let storage = Storage::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
        storage.append(b"payload").unwrap();
        storage.spill().unwrap();
        let mut buffer = storage.buffer.borrow_mut();
        buffer.file.as_mut().unwrap().set_len(3).unwrap();
        assert_eq!(
            buffer.verify(blake3::hash(b"payload"), &storage.cancel),
            Err(Error::Invalid)
        );
        drop(buffer);
        drop(storage);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
    }

    #[test]
    fn unavailable_spill_root_invalidates_buffer() {
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let storage = Storage::new(
            budget.clone(),
            &root.path().join("missing"),
            ShutdownToken::detached(),
        )
        .unwrap();
        storage.append(b"payload").unwrap();
        assert_eq!(storage.spill(), Err(Error::Io));
        assert_eq!(storage.poll(), Err(Error::Io));
        drop(storage);
        assert_eq!(budget.sum_consumer_usage(), 0);
    }
}
