//! Private run-scoped retention for validated frames. Sealing checks stored
//! bytes and ordering, not semantic completeness. A sealed stream must still
//! pass capsule validation before any replay or session handoff.

mod partition;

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
    partition: Option<partition::Stream>,
    disk: u64,
    offset: u64,
    pages: Option<Box<Page>>,
    visited: Option<Box<Page>>,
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
    // Repeated reads move complete pages to a reverse list without
    // changing their charge. Reassemble before any spill or new scan.
    fn rewind_pages(&mut self) {
        while let Some(mut page) = self.visited.take() {
            self.visited = page.next.take();
            page.next = self.pages.take();
            self.pages = Some(page);
        }
    }
    fn release(&mut self, budget: &MemoryArbitrator) {
        self.rewind_pages();
        while self.pages.is_some() {
            self.pop();
        }
        // The anonymous file is unlinked by the OS on close.
        drop(self.file.take());
        if self.partition.is_none() {
            budget.release_spill_bytes(LABEL, std::mem::take(&mut self.disk));
        }
    }
    fn check(&self) -> Result<(), Error> {
        self.failure.map_or(Ok(()), Err)
    }
    fn spill(&mut self, budget: &MemoryArbitrator) -> Result<(), PipelineError> {
        self.rewind_pages();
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
        if self.partition.is_some() {
            while let Some(page) = &self.pages {
                if self.cancel.is_requested() {
                    return Err(PipelineError::Interrupted);
                }
                let data = &page.bytes[self.skip..page.used];
                if !data.is_empty() {
                    if let Some(stream) = &mut self.partition {
                        stream.append(&self.root, data)?;
                    }
                    self.disk += data.len() as u64;
                }
                self.pop();
            }
            return Ok(());
        }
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
        if let Some(stream) = &self.partition {
            stream.check_size()?;
            let mut reader = partition::Reader::default();
            let mut scratch = [0; BLOCK];
            let mut offset = 0;
            while offset < self.disk {
                if cancel.is_requested() {
                    return Err(Error::Cancelled);
                }
                let n = (self.disk - offset).min(BLOCK as u64) as usize;
                reader.read(stream, offset, &mut scratch[..n])?;
                hash.update(&scratch[..n]);
                offset += n as u64;
            }
        }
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

// The arbitrator publishes a new registry snapshot per consumer. Keep
// that registration alive until its last walk-owned buffer is released.
struct Registration {
    budget: Arc<MemoryArbitrator>,
    id: ConsumerId,
    handle: Arc<ConsumerHandle>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.budget.unregister_consumer(self.id);
    }
}

struct Storage {
    owner: Rc<Registration>,
    buffer: Rc<RefCell<Buffer>>,
    registration: Option<WalkOwnedRegistration>,
    cancel: ShutdownToken,
}
impl Drop for Storage {
    fn drop(&mut self) {
        drop(self.registration.take());
        self.buffer.borrow_mut().release(&self.owner.budget);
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
        Self::with_owner(
            Rc::new(Registration { budget, id, handle }),
            spill_root,
            cancel,
        )
    }

    fn with_owner(
        owner: Rc<Registration>,
        spill_root: &Path,
        cancel: ShutdownToken,
    ) -> Result<Self, Error> {
        let buffer = Rc::new(RefCell::new(Buffer {
            cancel: cancel.clone(),
            handle: owner.handle.clone(),
            root: spill_root.to_owned(),
            file: None,
            partition: None,
            disk: 0,
            offset: 0,
            pages: None,
            visited: None,
            skip: 0,
            reading: false,
            failure: None,
        }));
        let mut storage = Storage {
            owner,
            buffer,
            registration: None,
            cancel,
        };
        storage.registration = Some(
            register_walk_owned(
                &storage.owner.budget,
                storage.owner.id,
                &storage.owner.handle,
                &storage.buffer,
            )
            .map_err(|_| Error::Memory)?,
        );
        Ok(storage)
    }
    fn poll(&self) -> Result<(), Error> {
        if self.cancel.is_requested() {
            return Err(Error::Cancelled);
        }
        self.buffer.borrow().check()?;
        if self.owner.handle.take_spill_request() {
            self.spill()?;
        }
        Ok(())
    }
    fn spill(&self) -> Result<(), Error> {
        let mut buffer = self.buffer.borrow_mut();
        buffer
            .spill(&self.owner.budget)
            .map_err(|_| buffer.failure.unwrap_or(Error::Io))
    }
    fn grow(&self) -> Result<(), Error> {
        // Do not hold the walk cell while charging. This request may itself
        // elect and spill our previously filled pages.
        if let Err(short) = self.owner.handle.try_grow(CHARGE) {
            self.buffer.borrow().check()?;
            if short.is_closed()
                || short.oversized
                || thread_role(&self.owner.budget) == ThreadRole::Walk
            {
                return Err(Error::Memory);
            }
            self.spill()?;
            self.owner
                .handle
                .try_grow(CHARGE)
                .map_err(|_| Error::Memory)?;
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

// No borrow of the walk-owned buffer may cross an operator callback.
// A spill between frames moves all resident pages to the end of the
// file. Resume at the absolute byte offset, including any partial page.
struct Cursor<'a> {
    buffer: &'a RefCell<Buffer>,
    reader: partition::Reader,
    offset: u64,
    skip: usize,
}

impl Drop for Cursor<'_> {
    fn drop(&mut self) {
        self.buffer.borrow_mut().rewind_pages();
    }
}

impl Cursor<'_> {
    fn read(&mut self, mut dst: &mut [u8]) -> Result<(), Error> {
        let mut buffer = self.buffer.borrow_mut();
        buffer.check()?;
        if self.offset < buffer.disk {
            let count = (buffer.disk - self.offset).min(dst.len() as u64) as usize;
            if let Some(stream) = &buffer.partition {
                self.reader.read(stream, self.offset, &mut dst[..count])?;
            } else {
                let file = buffer.file.as_mut().ok_or(Error::Invalid)?;
                file.seek(SeekFrom::Start(self.offset))
                    .map_err(|_| Error::Io)?;
                file.read_exact(&mut dst[..count]).map_err(|_| Error::Io)?;
            }
            self.offset += count as u64;
            self.skip = 0;
            dst = &mut dst[count..];
        }
        while !dst.is_empty() {
            let page = buffer.pages.as_ref().ok_or(Error::Invalid)?;
            if self.skip == page.used {
                let mut old = buffer.pages.take().ok_or(Error::Invalid)?;
                buffer.pages = old.next.take();
                old.next = buffer.visited.take();
                buffer.visited = Some(old);
                self.skip = 0;
                continue;
            }
            let count = (page.used - self.skip).min(dst.len());
            dst[..count].copy_from_slice(&page.bytes[self.skip..self.skip + count]);
            self.offset += count as u64;
            self.skip += count;
            dst = &mut dst[count..];
        }
        Ok(())
    }
}

/// Repeatable private output for a finite multi-input selection. The same
/// consumer, allocation path and spill quota apply as for one-pass frames.
pub(super) struct BatchPages {
    storage: Storage,
    hash: blake3::Hasher,
    count: u64,
    max_frame: usize,
}

impl BatchPages {
    // Bound the number of walk cells sharing one registration. The
    // arbitrator copies the consumer list on registration, while the walk
    // scans siblings on removal and can spill them together. Each group
    // still owns its own seal, cursor and pages in the shared spill file.
    pub(super) const PARTITION_FILE_BYTES: usize = partition::Stream::INDIRECT;
    pub(super) const PARTITIONS_PER_CONSUMER: usize = 64;

    pub(super) fn first_partition(
        budget: Arc<MemoryArbitrator>,
        root: &Path,
        cancel: ShutdownToken,
    ) -> Result<Self, Error> {
        let pages = Self::new(budget.clone(), root, cancel)?;
        pages.storage.buffer.borrow_mut().partition = Some(partition::Stream::new(budget));
        Ok(pages)
    }

    pub(super) fn sibling_partition(&self, root: &Path, new_consumer: bool) -> Result<Self, Error> {
        let previous = self.storage.buffer.borrow();
        let stream = previous.partition.as_ref().ok_or(Error::Invalid)?.sibling();
        drop(previous);
        let storage = if new_consumer {
            Storage::new(
                self.storage.owner.budget.clone(),
                root,
                self.storage.cancel.clone(),
            )?
        } else {
            Storage::with_owner(
                self.storage.owner.clone(),
                root,
                self.storage.cancel.clone(),
            )?
        };
        storage.buffer.borrow_mut().partition = Some(stream);
        Ok(Self::empty(storage))
    }

    // Per-spool state outside the individually charged pages. Include the
    // walk registration, shared handle and private spill root.
    pub(super) fn indirect_bytes(root: &Path) -> usize {
        size_of::<Buffer>()
            + size_of::<Registration>()
            + size_of::<ConsumerHandle>()
            + size_of::<CaptureConsumer>()
            + size_of::<WalkOwnedRegistration>()
            + root.as_os_str().len()
            + 16 * size_of::<usize>()
    }

    pub(super) fn new(
        budget: Arc<MemoryArbitrator>,
        root: &Path,
        revoked: ShutdownToken,
    ) -> Result<Self, Error> {
        Ok(Self::empty(Storage::new(budget, root, revoked)?))
    }
    fn empty(storage: Storage) -> Self {
        Self {
            storage,
            hash: blake3::Hasher::new(),
            count: 0,
            max_frame: 0,
        }
    }

    pub(super) fn append(&mut self, frame: &[u8]) -> Result<(), Error> {
        self.storage.append(frame)?;
        self.hash.update(frame);
        self.count += 1;
        self.max_frame = self.max_frame.max(frame.len());
        Ok(())
    }

    pub(super) fn seal(&self) -> Result<(), Error> {
        self.storage.poll()?;
        self.storage
            .buffer
            .borrow_mut()
            .verify(self.hash.finalize(), &self.storage.cancel)
    }

    pub(super) fn len(&self) -> Result<usize, Error> {
        usize::try_from(self.count).map_err(|_| Error::Capacity)
    }

    pub(super) fn usage(&self) -> crate::preview::MultiStorageReport {
        crate::preview::MultiStorageReport {
            limit_bytes: self.storage.owner.budget.limit(),
            resident_bytes: self.storage.owner.handle.bytes(),
            peak_page_bytes: self.storage.owner.handle.peak_bytes(),
            spill_bytes: self.storage.buffer.borrow().disk,
            charged_bytes: self.storage.owner.budget.charged_bytes(),
            live_spill_bytes: self.storage.owner.budget.cumulative_spill_bytes(),
            written_bytes: self
                .storage
                .owner
                .budget
                .per_stage_spill_bytes_written()
                .get(LABEL)
                .copied()
                .unwrap_or(0),
        }
    }

    // Reserve the read slot before borrowing pages. Reclaim can move any
    // resident prefix to disk. Never pop pages on a repeated inspection.
    pub(super) fn visit(
        &self,
        mut visit: impl FnMut(&[u8]) -> Result<(), crate::preview::Error>,
    ) -> Result<(), crate::preview::Error> {
        let _charge = self
            .storage
            .owner
            .budget
            .reserve(
                self.max_frame as u64,
                crate::pipeline::memory::ledger::Requester::governed(),
            )
            .map_err(|_| Error::Memory)?;
        let mut scratch = vec![0u8; self.max_frame];
        self.storage.poll()?;
        {
            let buffer = self.storage.buffer.borrow();
            if let Some(stream) = &buffer.partition {
                stream.check_size()?;
            }
            if let Some(file) = buffer.file.as_ref()
                && file.metadata().map_err(|_| Error::Io)?.len() != buffer.disk
            {
                return Err(Error::Invalid.into());
            }
        }
        let mut cursor = Cursor {
            buffer: &self.storage.buffer,
            reader: partition::Reader::default(),
            offset: 0,
            skip: 0,
        };
        let mut hash = blake3::Hasher::new();
        for _ in 0..self.count {
            self.storage.poll()?;
            cursor.read(&mut scratch[..transcript::HEADER])?;
            let size = transcript::frame_size(&scratch[..transcript::HEADER])
                .map_err(|_| Error::Invalid)?;
            let frame = scratch.get_mut(..size).ok_or(Error::Invalid)?;
            cursor.read(&mut frame[transcript::HEADER..])?;
            hash.update(frame);
            visit(frame)?;
        }
        if hash.finalize() != self.hash.finalize() {
            return Err(Error::Invalid.into());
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
        self.storage
            .as_ref()
            .map_or(0, |s| s.owner.handle.peak_bytes())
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
                peak_page_bytes: storage.owner.handle.peak_bytes(),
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

/// Exercise the same sealed pages with resident and forced-disk reads.
/// The operator fixture supplies its own expected identities and values.
#[cfg(test)]
pub(in crate::executor) fn check_spilled_rows(
    frames: &[Vec<u8>],
    schema: &clinker_record::owned_storage::SharedStorage<clinker_record::Schema>,
    mut check: impl FnMut(
        usize,
        transcript::Position,
        transcript::Origin,
        transcript::Entries<'_>,
        clinker_record::Record,
    ),
) {
    let root = tempfile::tempdir().unwrap();
    let budget = tests::budget();
    let mut pages =
        BatchPages::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
    for frame in frames {
        pages.append(frame).unwrap();
    }
    pages.seal().unwrap();
    assert_eq!(pages.usage().spill_bytes, 0);
    for spill in [false, true] {
        if spill {
            pages.storage.owner.handle.request_spill();
        }
        let mut seen = 0;
        pages
            .visit(|frame| {
                assert_eq!(frame, frames[seen]);
                let (pos, View::Row(origin, row)) = transcript::decode(frame).unwrap() else {
                    panic!()
                };
                let fields = row.fields.clone();
                let record = transcript::restore_input(row, schema, 128).unwrap();
                check(seen, pos, origin, fields, record);
                seen += 1;
                Ok(())
            })
            .unwrap();
        assert_eq!(seen, frames.len());
    }
    assert_eq!(
        pages.usage().spill_bytes,
        frames.iter().map(|v| v.len() as u64).sum::<u64>()
    );
    drop(pages);
    assert_eq!(budget.charged_bytes(), 0);
    assert_eq!(budget.cumulative_spill_bytes(), 0);
    assert!(root.path().read_dir().unwrap().next().is_none());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::memory::{
        Priority,
        walk::{WalkContextGuard, WalkReclaimSet, WalkSpillSettings},
    };
    use clinker_plan::config::CompressMode;

    pub(super) fn budget() -> Arc<MemoryArbitrator> {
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
        let handle = storage.owner.handle.clone();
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
        storage.owner.handle.request_spill();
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
            buffer.spill_owned(storage.owner.id, &budget),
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
    fn shared_partition_registration_outlives_first_spool_and_spills_remaining_cells() {
        use crate::pipeline::memory::ledger::Requester;
        use transcript::{Event, Origin, Position};
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let set = Rc::new(RefCell::new(WalkReclaimSet::new(WalkSpillSettings {
            spill_root: Arc::from(root.path()),
            spill_compress: CompressMode::Auto,
            batch_size: 1,
        })));
        let _walk = WalkContextGuard::install(&budget, set.clone());
        let first =
            BatchPages::first_partition(budget.clone(), root.path(), ShutdownToken::detached())
                .unwrap();
        let id = first.storage.owner.id;
        let second = first.sibling_partition(root.path(), false).unwrap();
        let third = second.sibling_partition(root.path(), false).unwrap();
        let mut streams = [first, second, third];
        let mut scratch = [0; 512];
        let mut expected = Vec::new();
        for (i, pages) in streams.iter_mut().enumerate() {
            let sequence = i as u64;
            let n = transcript::encode(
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
            expected.push(scratch[..n].to_vec());
            pages.append(&scratch[..n]).unwrap();
            pages.seal().unwrap();
        }
        assert_eq!(budget.consumer_count(), 1);
        assert_eq!(set.borrow().owned_cell_count(id), 3);
        assert_eq!(budget.sum_consumer_usage(), 3 * CHARGE);
        let [first, second, third] = streams;
        drop(first);
        assert_eq!(set.borrow().owned_cell_count(id), 2);
        assert_eq!(budget.sum_consumer_usage(), 2 * CHARGE);
        let charge = budget.reserve(3 * CHARGE, Requester::governed()).unwrap();
        assert_eq!(budget.charged_bytes(), charge.bytes());
        assert_eq!(second.storage.owner.handle.bytes(), 0);
        for (i, pages) in [(2, third), (1, second)] {
            assert_eq!(pages.usage().spill_bytes, expected[i].len() as u64);
            pages
                .visit(|frame| {
                    assert_eq!(frame, expected[i]);
                    Ok(())
                })
                .unwrap();
        }
        drop(charge);
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(set.borrow().owned_cell_count(id), 0);
        assert_eq!(budget.charged_bytes(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
        assert!(root.path().read_dir().unwrap().next().is_none());
    }

    #[test]
    fn active_input_can_spill_during_downstream_growth() {
        use crate::pipeline::memory::ledger::Requester;
        use transcript::{Event, Origin, Position};
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let set = Rc::new(RefCell::new(WalkReclaimSet::new(WalkSpillSettings {
            spill_root: Arc::from(root.path()),
            spill_compress: CompressMode::Auto,
            batch_size: 1,
        })));
        let _walk = WalkContextGuard::install(&budget, set);
        let mut pages =
            BatchPages::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
        let mut scratch = [0; 512];
        let mut expected = Vec::new();
        for sequence in 0..120 {
            let n = transcript::encode(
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
            pages.append(&scratch[..n]).unwrap();
            expected.push(scratch[..n].to_vec());
        }
        pages.seal().unwrap();
        assert_eq!(pages.usage().spill_bytes, 0);
        let mut seen = 0;
        for pass in 0..2 {
            pages
                .visit(|frame| {
                    assert_eq!(frame, expected[seen % expected.len()]);
                    if pass == 0 && seen == 90 {
                        assert!(pages.storage.buffer.borrow().visited.is_some());
                        let _downstream =
                            budget.reserve(3 * CHARGE, Requester::governed()).unwrap();
                        assert_eq!(pages.usage().resident_bytes, 0);
                        assert!(pages.usage().spill_bytes > 0);
                    }
                    seen += 1;
                    Ok(())
                })
                .unwrap();
        }
        assert_eq!(seen, 240);
        drop(pages);
        assert_eq!(budget.charged_bytes(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
    }

    #[test]
    fn repeatable_pages_reject_modified_spill_and_release_all_charges() {
        use transcript::{Event, Origin, Position};
        let root = tempfile::tempdir().unwrap();
        let budget = budget();
        let mut pages =
            BatchPages::new(budget.clone(), root.path(), ShutdownToken::detached()).unwrap();
        let mut scratch = [0; 512];
        let n = transcript::encode(
            &mut scratch,
            Position {
                sequence: 0,
                port: 0,
                parent: None,
            },
            Event::Dropped(Origin {
                source: 0,
                ordinal: 1,
            }),
        )
        .unwrap();
        pages.append(&scratch[..n]).unwrap();
        pages.seal().unwrap();
        pages.storage.owner.handle.request_spill();
        pages
            .visit(|frame| {
                assert_eq!(frame, &scratch[..n]);
                Ok(())
            })
            .unwrap();
        assert_eq!(pages.usage().spill_bytes, n as u64);
        {
            let mut buffer = pages.storage.buffer.borrow_mut();
            let file = buffer.file.as_mut().unwrap();
            file.seek(SeekFrom::End(-1)).unwrap();
            file.write_all(&[scratch[n - 1] ^ 1]).unwrap();
        }
        assert!(matches!(
            pages.visit(|_| Ok(())),
            Err(crate::preview::Error::Incompatible)
        ));
        drop(pages);
        assert_eq!(budget.consumer_count(), 0);
        assert_eq!(budget.charged_bytes(), 0);
        assert_eq!(budget.cumulative_spill_bytes(), 0);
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
