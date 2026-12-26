//! Executor-backed writer admission and raw-byte spill stages.
//!
//! The run owns one consumer. Grants outlive handles as needed, so teardown
//! cannot unregister live allocations. Residual disk debt is never reclaimed
//! merely because a temporary-file destructor ran.

use super::storage_validate::ResolvedStorage;
use crate::telemetry::{
    MetricKey, SpanFact, SpanName, SpanStatus, TelemetryProducer, unix_nanos_now,
};

/// Recognize cancellation from its typed evidence, independently of a shutdown
/// request racing with a real failure. Callers retain the original error.
pub(super) fn is_explicit_cancellation(error: &clinker_plan::error::PipelineError) -> bool {
    matches!(
        error,
        clinker_plan::error::PipelineError::Interrupted
            | clinker_plan::error::PipelineError::Format(clinker_format::FormatError::Interrupted)
            | clinker_plan::error::PipelineError::Format(clinker_format::FormatError::Resource(
                ResourceError {
                    kind: ResourceErrorKind::Cancelled,
                    ..
                }
            ))
    )
}

#[derive(Clone, Copy)]
enum ResourceWork {
    Admission,
    Stage,
    Spill,
    Cleanup,
}
impl ResourceWork {
    fn vocabulary(self) -> (SpanName, &'static str, [MetricKey; 4]) {
        use MetricKey::*;
        match self {
            Self::Admission => (
                SpanName::WriterAdmission,
                "writer.admission",
                [
                    WriterAdmissionStarted,
                    WriterAdmissionCompleted,
                    WriterAdmissionFailed,
                    WriterAdmissionInterrupted,
                ],
            ),
            Self::Stage => (
                SpanName::WriterStage,
                "writer.stage",
                [
                    WriterStageStarted,
                    WriterStageCompleted,
                    WriterStageFailed,
                    WriterStageInterrupted,
                ],
            ),
            Self::Spill => (
                SpanName::WriterSpill,
                "writer.spill",
                [
                    WriterSpillStarted,
                    WriterSpillCompleted,
                    WriterSpillFailed,
                    WriterSpillInterrupted,
                ],
            ),
            Self::Cleanup => (
                SpanName::WriterCleanup,
                "writer.cleanup",
                [
                    WriterCleanupStarted,
                    WriterCleanupCompleted,
                    WriterCleanupFailed,
                    WriterCleanupInterrupted,
                ],
            ),
        }
    }
}

// Inline observation. Producer clones share the already reserved telemetry
// arena/counters and allocate nothing; stage metadata admits this value too.
struct ResourceSignal {
    producer: Option<TelemetryProducer>,
    work: ResourceWork,
    started: u64,
    closed: bool,
}
impl ResourceSignal {
    fn new(producer: Option<TelemetryProducer>, work: ResourceWork) -> Self {
        if let Some(producer) = &producer {
            producer.record_metric(work.vocabulary().2[0], 1);
        }
        Self {
            started: if producer.is_some() {
                unix_nanos_now()
            } else {
                0
            },
            producer,
            work,
            closed: false,
        }
    }
    fn finish(&mut self, result: Result<(), ResourceError>) {
        let (_, _, keys) = self.work.vocabulary();
        let (key, status) = match result {
            Ok(()) => (keys[1], SpanStatus::Ok),
            Err(error) if error.kind == ResourceErrorKind::Cancelled => {
                (keys[3], SpanStatus::Unset)
            }
            Err(_) => (keys[2], SpanStatus::Error),
        };
        self.close(key, status);
    }
    fn close(&mut self, key: MetricKey, status: SpanStatus) {
        if self.closed {
            return;
        }
        self.closed = true;
        if let Some(producer) = &self.producer {
            producer.record_metric(key, 1);
            let (name, logical_node, _) = self.work.vocabulary();
            let _ = producer.emit_span(SpanFact {
                name,
                status,
                logical_node,
                started_at_unix_nanos: self.started,
                ended_at_unix_nanos: unix_nanos_now().max(self.started),
            });
        }
    }
}

struct ObservedStorage<S: StageStorage> {
    storage: S,
    signal: ResourceSignal,
}
impl<S: StageStorage> Write for ObservedStorage<S> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.storage.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.storage.flush()
    }
}
impl<S: StageStorage> Read for ObservedStorage<S> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.storage.read(bytes)
    }
}
impl<S: StageStorage> StageStorage for ObservedStorage<S> {
    fn failure(&self) -> Option<ResourceError> {
        self.storage.failure()
    }
    fn sealed_bytes(&self) -> Option<&[u8]> {
        self.storage.sealed_bytes()
    }
    fn consume(&mut self, n: usize) {
        self.storage.consume(n);
    }
    fn resource_failed(&mut self, error: ResourceError) {
        self.storage.resource_failed(error);
        self.signal.finish(Err(error));
    }
    fn seal(&mut self) -> Result<u64, ResourceError> {
        let result = self.storage.seal();
        if let Err(error) = result {
            self.signal.finish(Err(error));
        }
        result
    }
    fn complete(&mut self) -> Result<(), ResourceError> {
        let result = self.storage.complete();
        self.signal.finish(result);
        result
    }
}
impl<S: StageStorage> Drop for ObservedStorage<S> {
    fn drop(&mut self) {
        // No terminal storage result was established. A concurrently requested
        // shutdown does not establish why a caller abandoned these bytes.
        // Destination failures belong to Sink telemetry, not this owner.
        self.signal
            .close(MetricKey::WriterStageDropped, SpanStatus::Unset);
    }
}

#[cfg(test)]
thread_local! {
    static WRITE_FAULT: std::cell::Cell<Option<io::ErrorKind>> = const { std::cell::Cell::new(None) };
    static CLOSE_FAULT: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
    static CLOSE_CALLS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    static SHORT_WRITE: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

// Consuming File transfers the sole handle; no File destructor may close it
// again. In particular, an interrupted close must never retry a possibly reused
// descriptor. Linux releases the descriptor before reporting late close errors;
// other platforms retain conservative ownership debt when release is uncertain.
struct CloseFailure {
    uncertain: bool,
}
fn close_temporary(file: File) -> Result<(), CloseFailure> {
    #[cfg(unix)]
    let result = {
        use std::os::fd::IntoRawFd;
        let fd = file.into_raw_fd();
        // SAFETY: fd is the uniquely owned live descriptor consumed above.
        let closed = unsafe { libc::close(fd) } == 0;
        if closed {
            Ok(())
        } else {
            Err(CloseFailure {
                uncertain: !cfg!(target_os = "linux"),
            })
        }
    };
    #[cfg(windows)]
    let result = {
        use std::os::windows::io::IntoRawHandle;
        let handle = file.into_raw_handle();
        // SAFETY: handle is uniquely owned by the consumed File.
        let closed = unsafe { windows_sys::Win32::Foundation::CloseHandle(handle) } != 0;
        if closed {
            Ok(())
        } else {
            Err(CloseFailure { uncertain: true })
        }
    };
    #[cfg(test)]
    {
        CLOSE_CALLS.with(|calls| calls.set(calls.get() + 1));
        if let Some(uncertain) = CLOSE_FAULT.with(|fault| fault.take()) {
            // Exercise error ownership after the real native close. The
            // uncertain case intentionally retains a conservative quota debt.
            result?;
            return Err(CloseFailure { uncertain });
        }
    }
    result
}

fn write_temporary(file: &mut File, bytes: &[u8]) -> io::Result<usize> {
    #[cfg(test)]
    {
        if let Some(kind) = WRITE_FAULT.with(|fault| fault.take()) {
            return Err(kind.into());
        }
        if SHORT_WRITE.with(|short| short.get()) {
            return file.write(&bytes[..bytes.len().min(37)]);
        }
    }
    file.write(bytes)
}
use crate::pipeline::{
    memory::{
        ConsumerHandle, ConsumerId, ConsumerSpillError, MemoryArbitrator, MemoryConsumer,
        ledger::Requester,
    },
    shutdown::ShutdownToken,
};
use clinker_format::{
    FormatError,
    preparation::{
        AllocationAuthority, AllocationLease, AllocationResources, MemoryStorage, OperationStage,
        OwnerId, ResourceAuthority, ResourceError, ResourceErrorKind, StageStorage, StorageStage,
        WriterResources, WriterScope, io_resource,
    },
    reserved::ReservedVec,
};
use std::{
    alloc::Layout,
    fs::File,
    io::{self, Read, Seek, SeekFrom, Write},
    num::NonZeroUsize,
    path::PathBuf,
    sync::Arc,
};

/// Explicit finite executor resource capability. Configured storage is optional;
/// an absent spill root always means memory-only, never the OS temporary folder.
pub struct ExecutorResources {
    authority: Arc<ExecutorAuthority>,
}
struct ExecutorAuthority {
    arbitrator: Arc<MemoryArbitrator>,
    admission: Arc<AdmissionAuthority>,
    storage: Option<Arc<StorageCapability>>,
}
struct AdmissionAuthority {
    arbitrator: AdmissionLink,
    release: Arc<ReleaseAuthority>,
    /// The release side of the walk requester's grants, kept while the
    /// requester stays the same so each walk allocation reuses it.
    walk_release: std::sync::Mutex<Option<Arc<AttributedRelease>>>,
    handle: Arc<ConsumerHandle>,
    shutdown: ShutdownToken,
    telemetry: Option<TelemetryProducer>,
}

struct ReleaseAuthority {
    state: Arc<crate::pipeline::memory::reservation::ReservationState>,
    arbitrator: std::sync::Weak<MemoryArbitrator>,
    id: ConsumerId,
}
impl AllocationAuthority for ReleaseAuthority {
    fn identity(&self) -> usize {
        Arc::as_ptr(&self.state) as usize
    }
    fn try_reserve(
        self: Arc<Self>,
        _: OwnerId,
        _: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        // Only live admission providers can create new reservations.
        Err(ResourceError::new(ResourceErrorKind::Authority, 0, 0))
    }
    fn release(&self, _: OwnerId, bytes: usize) {
        self.state.release_writer_memory(bytes, None);
    }
    fn check_cancelled(&self) -> Result<(), ResourceError> {
        self.state.check_open()
    }
}
impl Drop for ReleaseAuthority {
    fn drop(&mut self) {
        if let Some(arb) = self.arbitrator.upgrade() {
            arb.detach_writer_handle(self.id);
        }
    }
}

/// The release side of an attributed allocation view: a lease admitted in a
/// consumer's name returns its bytes in that consumer's name, on whatever
/// thread it drops, so the consumer's charged figure falls with it. Holds
/// only the ledger's synchronized state, never the run.
struct AttributedRelease {
    state: Arc<crate::pipeline::memory::reservation::ReservationState>,
    attribution: Option<ConsumerId>,
}
impl AllocationAuthority for AttributedRelease {
    fn identity(&self) -> usize {
        Arc::as_ptr(&self.state) as usize
    }
    fn try_reserve(
        self: Arc<Self>,
        _: OwnerId,
        _: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        // Only live admission providers can create new reservations.
        Err(ResourceError::new(ResourceErrorKind::Authority, 0, 0))
    }
    fn release(&self, _: OwnerId, bytes: usize) {
        self.state.release_writer_memory(bytes, self.attribution);
    }
    fn check_cancelled(&self) -> Result<(), ResourceError> {
        self.state.check_open()
    }
}

/// An allocation view over the run's admission that charges every
/// allocation in one requester's name. It is the run's ledger: its identity
/// is the run admission's, so a lease it issues is accounted by the run's
/// resources exactly as a lease the shared view issues.
struct AttributedAdmission {
    admission: Arc<AdmissionAuthority>,
    requester: Requester,
    release: Arc<AttributedRelease>,
}
impl AllocationAuthority for AttributedAdmission {
    fn identity(&self) -> usize {
        self.admission.identity()
    }
    fn try_reserve(
        self: Arc<Self>,
        owner: OwnerId,
        layout: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        self.admission
            .admit(owner, layout, self.requester, self.release.clone(), false)
    }
    fn try_reserve_if_free(
        self: Arc<Self>,
        owner: OwnerId,
        layout: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        self.admission
            .admit(owner, layout, self.requester, self.release.clone(), true)
    }
    fn release(&self, owner: OwnerId, bytes: usize) {
        self.release.release(owner, bytes);
    }
    fn check_cancelled(&self) -> Result<(), ResourceError> {
        self.admission.check_cancelled()
    }
}

/// Builds allocation views over the run's admission that charge in one
/// consumer's name. Cloning shares the run's admission; a view holds the
/// run only weakly, like the shared view.
#[derive(Clone)]
pub(crate) struct AllocationAttribution(Arc<AdmissionAuthority>);
impl AllocationAttribution {
    /// The run's shared view, attributing nothing.
    pub(crate) fn shared(&self) -> AllocationResources {
        AllocationResources::new(self.0.clone())
    }
    /// A view whose allocations are charged in `requester`'s name and whose
    /// leases release in that name.
    pub(crate) fn attributed_allocation(&self, requester: Requester) -> AllocationResources {
        let release = Arc::new(AttributedRelease {
            state: self.0.release.state.clone(),
            attribution: requester.consumer(),
        });
        AllocationResources::new(Arc::new(AttributedAdmission {
            admission: self.0.clone(),
            requester,
            release,
        }))
    }
}

// Debt owners may be retained by the arbitrator itself. Their grant release
// links are weak to avoid a run -> debt -> grant -> run reference cycle.
struct AdmissionLink(std::sync::Weak<MemoryArbitrator>);
impl AdmissionLink {
    fn live(&self) -> Result<Arc<MemoryArbitrator>, ResourceError> {
        self.0
            .upgrade()
            .ok_or_else(|| ResourceError::new(ResourceErrorKind::Authority, 0, 0))
    }
    fn admit_writer_memory(
        &self,
        bytes: usize,
        requester: Requester,
        if_free: bool,
    ) -> Result<(), ResourceError> {
        let run = self.live()?;
        if if_free {
            run.admit_writer_memory_if_free(bytes, requester)
        } else {
            run.admit_writer_memory(bytes, requester)
        }
    }
    fn admit_writer_disk(&self, bytes: u64) -> Result<(), ResourceError> {
        self.live()?.admit_writer_disk(bytes)
    }
    fn admit_writer_descriptor(&self, limit: usize) -> Result<(), ResourceError> {
        self.live()?.admit_writer_descriptor(limit)
    }
    /// The consumer a governed allocation by the calling thread is charged
    /// to: the run's walk requester on its walk, none elsewhere or once the
    /// run is gone.
    fn walk_requester(&self) -> Option<ConsumerId> {
        self.0.upgrade().and_then(|arb| arb.walk_requester())
    }
}

impl Drop for ExecutorAuthority {
    fn drop(&mut self) {
        if let Some(storage) = self.storage.take() {
            storage
                .active_owner
                .store(false, std::sync::atomic::Ordering::Release);
            drop(storage);
        }
        self.arbitrator.retry_writer_cleanup();
    }
}
/// The run's writer resources: output staging, a fixed tail per writer
/// that is a working floor, not reclaimable state. No reclaim pass or
/// victim policy elects it (`reclaimable_bytes` is 0): the walk cannot spill
/// a writer's staging, and no pass may wait for a writer to act.
struct WriterResourceConsumer {
    handle: Arc<ConsumerHandle>,
}

impl MemoryConsumer for WriterResourceConsumer {
    fn current_usage(&self) -> u64 {
        self.handle.bytes()
    }

    fn reclaimable_bytes(&self) -> u64 {
        0
    }

    fn peak_charged_bytes(&self) -> Option<u64> {
        Some(self.handle.peak_bytes())
    }
    fn spill_priority(&self) -> i32 {
        0
    }
    fn try_spill(&self, _: u64) -> Result<u64, ConsumerSpillError> {
        self.handle.request_spill();
        Ok(0)
    }
    fn can_back_pressure(&self) -> bool {
        false
    }
}
/// Register the writer's output staging consumer over `handle`, then make
/// `handle` the run's writer handle, bound to that consumer. The handle is
/// attached only once its consumer is registered, and a refused attachment
/// unregisters the consumer, so a failure at either step leaves neither
/// behind.
fn establish_writer_consumer(
    arbitrator: &MemoryArbitrator,
    handle: &Arc<ConsumerHandle>,
) -> Result<ConsumerId, ResourceError> {
    // A refused registration is a second binding of the writer's handle,
    // the same authority conflict a second attachment reports.
    let id = arbitrator
        .register_consumer(
            Arc::new(WriterResourceConsumer {
                handle: handle.clone(),
            }),
            handle.clone(),
            clinker_plan::runtime_error::ConsumerLabel {
                node: "output".to_string(),
                surface: clinker_plan::runtime_error::MemorySurface::OutputStaging,
            },
        )
        .map_err(|_| ResourceError::new(ResourceErrorKind::Authority, 1, 0))?;
    if let Err(error) = arbitrator.attach_writer_handle(handle.clone()) {
        arbitrator.unregister_consumer(id);
        return Err(error);
    }
    arbitrator.bind_writer_consumer(id)?;
    Ok(id)
}

impl ExecutorResources {
    /// Establish one run consumer. The control blocks are fixed run-startup
    /// allowances; storage inventory/path allocations are admitted separately.
    /// The optional producer shares its existing arena and cannot change grant
    /// admission, storage results or cancellation. No CLI wiring is implied.
    pub fn new(
        arbitrator: Arc<MemoryArbitrator>,
        shutdown: ShutdownToken,
        storage: Option<&ResolvedStorage>,
        descriptors: NonZeroUsize,
        telemetry: Option<TelemetryProducer>,
    ) -> Result<Self, ResourceError> {
        Self::with_spill_root(
            arbitrator,
            shutdown,
            storage.and_then(|storage| storage.spill_root_dir.as_deref()),
            descriptors,
            telemetry,
        )
    }

    /// Borrow the runtime's already-resolved root without constructing a second
    /// owned storage config. Root retention remains admitted by the provider.
    /// The optional producer uses the same arena as the run's other work.
    pub fn with_spill_root(
        arbitrator: Arc<MemoryArbitrator>,
        shutdown: ShutdownToken,
        spill_root: Option<&std::path::Path>,
        descriptors: NonZeroUsize,
        telemetry: Option<TelemetryProducer>,
    ) -> Result<Self, ResourceError> {
        let handle = ConsumerHandle::new();
        let id = establish_writer_consumer(&arbitrator, &handle)?;
        let release = Arc::new(ReleaseAuthority {
            state: arbitrator.writer_reservation_state(),
            arbitrator: Arc::downgrade(&arbitrator),
            id,
        });
        let admission = Arc::new(AdmissionAuthority {
            arbitrator: AdmissionLink(Arc::downgrade(&arbitrator)),
            release,
            walk_release: std::sync::Mutex::new(None),
            handle,
            shutdown,
            telemetry,
        });
        let storage = match spill_root {
            Some(root) => Some(StorageCapability::new(
                admission.clone(),
                root,
                descriptors,
            )?),
            None => None,
        };
        if let Some(storage) = &storage {
            arbitrator.retain_writer_cleanup(storage.clone());
        }
        Ok(Self {
            authority: Arc::new(ExecutorAuthority {
                arbitrator,
                admission,
                storage,
            }),
        })
    }
    pub fn resources(&self) -> WriterResources {
        WriterResources::new(self.authority.clone())
    }
    /// Allocation-only capability with a weak run link. Returned leases retain
    /// only release state, never staging, telemetry or the executor itself.
    pub fn allocation(&self) -> AllocationResources {
        self.attribution().shared()
    }
    /// An allocation view over the run's admission whose allocations are
    /// charged in `requester`'s name, raising that consumer's charged figure
    /// and mark, and whose leases release in that name on whatever thread
    /// they drop. Same ledger identity as [`Self::allocation`], so its leases
    /// are accounted by the run's resources. Holds the run weakly.
    pub fn attributed_allocation(&self, requester: Requester) -> AllocationResources {
        self.attribution().attributed_allocation(requester)
    }
    /// The builder of attributed views, for code that holds no provider.
    pub(crate) fn attribution(&self) -> AllocationAttribution {
        AllocationAttribution(self.authority.admission.clone())
    }
    /// Retry each debt slot once; filesystem calls run outside admission locks.
    pub fn cleanup(&self) {
        if let Some(storage) = &self.authority.storage {
            storage.cleanup();
        }
    }
    pub fn cleanup_debt_count(&self) -> usize {
        self.authority.storage.as_ref().map_or(0, |storage| {
            storage
                .slots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_slice()
                .iter()
                .filter(|slot| matches!(slot, Slot::Debt(_)))
                .count()
        })
    }
}
impl AdmissionAuthority {
    /// Admit `layout` for `requester` and issue a lease that releases through
    /// `release`. With `if_free`, the bytes are admitted only if they fit
    /// now, with no reclaim.
    fn admit(
        &self,
        owner: OwnerId,
        layout: Layout,
        requester: Requester,
        release: Arc<dyn AllocationAuthority>,
        if_free: bool,
    ) -> Result<AllocationLease, ResourceError> {
        let mut signal = ResourceSignal::new(self.telemetry.clone(), ResourceWork::Admission);
        let result = self
            .check_cancelled()
            .and_then(|()| {
                self.arbitrator
                    .admit_writer_memory(layout.size(), requester, if_free)
            })
            .and_then(|()| AllocationLease::admitted(release, owner, layout.size()));
        signal.finish(result.as_ref().map(|_| ()).map_err(|error| *error));
        result
    }

    /// Admit `layout` in the name this thread's allocations are charged to:
    /// the walk requester on the run's walk, no consumer elsewhere.
    fn admit_on_this_thread(
        &self,
        owner: OwnerId,
        layout: Layout,
        if_free: bool,
    ) -> Result<AllocationLease, ResourceError> {
        match self.arbitrator.walk_requester() {
            Some(consumer) => {
                let release = self.walk_release(consumer);
                self.admit(
                    owner,
                    layout,
                    Requester::for_consumer(consumer),
                    release,
                    if_free,
                )
            }
            None => self.admit(
                owner,
                layout,
                Requester::governed(),
                self.release.clone(),
                if_free,
            ),
        }
    }

    /// The release authority for grants made in `consumer`'s name, reused
    /// while the walk requester stays `consumer`.
    fn walk_release(&self, consumer: ConsumerId) -> Arc<AttributedRelease> {
        let mut cached = self.walk_release.lock().unwrap_or_else(|e| e.into_inner());
        match cached.as_ref() {
            Some(release) if release.attribution == Some(consumer) => Arc::clone(release),
            _ => {
                let release = Arc::new(AttributedRelease {
                    state: self.release.state.clone(),
                    attribution: Some(consumer),
                });
                *cached = Some(Arc::clone(&release));
                release
            }
        }
    }
}
impl AllocationAuthority for AdmissionAuthority {
    fn identity(&self) -> usize {
        self.release.identity()
    }
    /// On the run's walk, an allocation made while a walk requester is
    /// named is a grant in that consumer's name, and its lease releases in
    /// that name whatever the walk requester is when it drops. Anywhere
    /// else it is charged to no consumer.
    fn try_reserve(
        self: Arc<Self>,
        owner: OwnerId,
        layout: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        self.admit_on_this_thread(owner, layout, false)
    }
    /// Admitted only if it fits now: never a reclaim, on the walk or off it.
    fn try_reserve_if_free(
        self: Arc<Self>,
        owner: OwnerId,
        layout: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        self.admit_on_this_thread(owner, layout, true)
    }
    fn release(&self, _: OwnerId, bytes: usize) {
        self.release.state.release_writer_memory(bytes, None);
    }
    fn check_cancelled(&self) -> Result<(), ResourceError> {
        self.release.state.check_open()?;
        if self.shutdown.is_requested() {
            Err(ResourceError::new(ResourceErrorKind::Cancelled, 0, 0))
        } else {
            Ok(())
        }
    }
}
impl ResourceAuthority for AdmissionAuthority {
    fn create_stage(self: Arc<Self>, scope: WriterScope) -> Result<OperationStage, FormatError> {
        let signal = ResourceSignal::new(self.telemetry.clone(), ResourceWork::Stage);
        StorageStage::create(
            scope.clone(),
            ObservedStorage {
                storage: MemoryStorage::new(scope),
                signal,
            },
        )
    }
}
impl AllocationAuthority for ExecutorAuthority {
    fn identity(&self) -> usize {
        self.admission.identity()
    }
    fn try_reserve(
        self: Arc<Self>,
        owner: OwnerId,
        layout: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        self.admission.clone().try_reserve(owner, layout)
    }
    fn try_reserve_if_free(
        self: Arc<Self>,
        owner: OwnerId,
        layout: Layout,
    ) -> Result<AllocationLease, ResourceError> {
        self.admission.clone().try_reserve_if_free(owner, layout)
    }
    fn release(&self, owner: OwnerId, bytes: usize) {
        self.admission.release(owner, bytes);
    }
    fn check_cancelled(&self) -> Result<(), ResourceError> {
        self.admission.check_cancelled()
    }
}
impl ResourceAuthority for ExecutorAuthority {
    fn create_stage(self: Arc<Self>, scope: WriterScope) -> Result<OperationStage, FormatError> {
        let mut signal = ResourceSignal::new(self.admission.telemetry.clone(), ResourceWork::Stage);
        match &self.storage {
            None => StorageStage::create(
                scope.clone(),
                ObservedStorage {
                    storage: MemoryStorage::new(scope),
                    signal,
                },
            ),
            Some(storage) => {
                // Reserve the future spill descriptor/metadata at operation
                // start so pressure cannot strand a full memory stage.
                let slot = storage.claim().inspect_err(|&error| {
                    signal.finish(Err(error));
                })?;
                let metadata = match scope.reserve(storage.file_layout) {
                    Ok(g) => g,
                    Err(e) => {
                        storage.release_slot(slot);
                        signal.finish(Err(e));
                        return Err(e.into());
                    }
                };
                let state = SpillStorage {
                    memory: Some(MemoryStorage::new(scope.clone())),
                    file: None,
                    storage: storage.clone(),
                    slot: Some(slot),
                    metadata: Some(metadata),
                    bytes: 0,
                    failed: None,
                    admission: self.admission.clone(),
                };
                StorageStage::create(
                    scope,
                    ObservedStorage {
                        storage: state,
                        signal,
                    },
                )
            }
        }
    }
}

enum Slot {
    Free,
    Active,
    Debt(Debt),
}
struct Debt {
    close_uncertain: bool,
    path: tempfile::TempPath,
    bytes: u64,
    _metadata: AllocationLease,
}
struct StorageCapability {
    active_owner: std::sync::atomic::AtomicBool,
    root: PathBuf,
    slots: std::sync::Mutex<ReservedVec<Slot>>,
    admission: Arc<AdmissionAuthority>,
    descriptor_limit: usize,
    file_layout: Layout,
    _root: AllocationLease,
}

const TEMP_PREFIX: &str = "writer-";
const TEMP_RANDOM_BYTES: usize = 6;

fn checked_sum(parts: &[usize]) -> Result<usize, ResourceError> {
    parts.iter().try_fold(0usize, |total, part| {
        total
            .checked_add(*part)
            .ok_or_else(|| ResourceError::new(ResourceErrorKind::Layout, usize::MAX, 0))
    })
}

/// Requested-layout envelope audited against tempfile 3.27.0 and Rust 1.91.
/// Sum distinct allocations (including replacements), rather than multiplying
/// the path length by an unexplained safety factor. Re-audit on toolchain bumps.
fn path_join_envelope(
    base: &std::path::Path,
    child_bytes: usize,
    child_components: usize,
) -> Result<usize, ResourceError> {
    let root = base.as_os_str().len();
    let joined = checked_sum(&[root, 1, child_bytes])?;
    // PathBuf::_join clones root; _push may grow first for a separator and then
    // for the child. RawVec::grow_amortized requests max(2*old, needed, 8).
    let separator_capacity = checked_sum(&[root, root])?
        .max(checked_sum(&[root, 1])?)
        .max(8);
    let joined_capacity = checked_sum(&[separator_capacity, separator_capacity])?
        .max(joined)
        .max(8);
    let ordinary = checked_sum(&[root, separator_capacity, joined_capacity])?;
    #[cfg(windows)]
    let verbatim = {
        // Verbatim _push collects Components then rebuilds OsString. Upper
        // capacities follow RawVec doubling; include old+new at both peaks.
        let count = checked_sum(&[base.components().count(), child_components])?;
        let component_capacity = checked_sum(&[count, count])?.max(4);
        let component_peak = checked_sum(&[component_capacity, count.max(4)])?;
        let components = Layout::array::<std::path::Component<'_>>(component_peak)
            .map_err(|_| ResourceError::new(ResourceErrorKind::Layout, component_peak, 0))?
            .size();
        let string_capacity = checked_sum(&[joined, joined])?.max(8);
        checked_sum(&[root, components, string_capacity, joined.max(8)])?
    };
    #[cfg(not(windows))]
    let verbatim = {
        let _ = child_components;
        0
    };
    Ok(ordinary.max(verbatim))
}

fn temporary_file_layout(root: &std::path::Path) -> Result<Layout, ResourceError> {
    let name = checked_sum(&[TEMP_PREFIX.len(), TEMP_RANDOM_BYTES])?;
    let path = checked_sum(&[root.as_os_str().len(), 1, name])?;
    let join = path_join_envelope(root, name, 1)?;
    // tmpname's OsString, joined path (including growth), boxed-path shrink,
    // and create_named's failure-only path clone. No failed attempt is retained
    // across tempfile's bounded collision retry loop.
    let path_allocations = checked_sum(&[name, join, path, path])?;
    // tempfile PathError contains PathBuf + io::Error; io::Error::new boxes
    // that value and its kind/trait-object carrier. Layout padding is included.
    let error_allocations = checked_sum(&[
        Layout::new::<(PathBuf, io::Error)>().size(),
        Layout::new::<(io::ErrorKind, Box<dyn std::error::Error + Send + Sync>)>().size(),
    ])?;
    #[cfg(not(windows))]
    let native = checked_sum(&[path, 1])?; // CString::new(&[u8]): capacity len+1.
    #[cfg(windows)]
    let native = {
        // to_u16s initially reserves encoded bytes+1 u16 slots (UTF-16 never
        // needs more code units than the path's encoded byte count). For long
        // absolute paths GetFullPathNameW removes relative segments and does
        // not expand short names: its required output fits that same bound.
        // fill_utf16_buf may double an insufficient buffer; include both old
        // and new allocations. get_long_path then reserves the longest added
        // prefix (\\?\UNC\, eight units) plus absolute bytes and terminator.
        let original = checked_sum(&[path, 1])?;
        let native_old = original;
        let native_new = checked_sum(&[original, original])?;
        let prefixed = checked_sum(&[path, 8, 1])?;
        let slots = checked_sum(&[original, native_old, native_new, prefixed])?;
        Layout::array::<u16>(slots)
            .map_err(|_| ResourceError::new(ResourceErrorKind::Layout, slots, 0))?
            .size()
    };
    let bytes = checked_sum(&[path_allocations, error_allocations, native])?;
    Layout::array::<u8>(bytes).map_err(|_| ResourceError::new(ResourceErrorKind::Layout, bytes, 0))
}

impl StorageCapability {
    fn new(
        admission: Arc<AdmissionAuthority>,
        root: &std::path::Path,
        descriptors: NonZeroUsize,
    ) -> Result<Arc<Self>, ResourceError> {
        // Exactly one environment/path lookup, only for relative configured
        // roots. Its transient native workspace is a run-startup allowance,
        // independent of records or writer multiplicity. On Windows absolute()
        // also preserves drive-relative semantics. The retained clone below is
        // admitted before allocation; this temporary lookup result is then freed.
        let scope = AllocationResources::new(admission.clone()).scope()?;
        let mut startup_grant = None;
        let startup_root = if root.is_absolute() {
            None
        } else {
            #[cfg(not(windows))]
            let resolved = {
                let cwd = std::env::current_dir()
                    .map_err(|error| io_resource(&error, ResourceErrorKind::Storage))?;
                let bytes =
                    path_join_envelope(&cwd, root.as_os_str().len(), root.components().count())?;
                startup_grant = Some(
                    scope
                        .reserve(Layout::array::<u8>(bytes).map_err(|_| {
                            ResourceError::new(ResourceErrorKind::Layout, bytes, 0)
                        })?)?,
                );
                cwd.join(root)
            };
            #[cfg(windows)]
            let resolved =
                {
                    // The native call also resolves drive-relative roots. Reserve
                    // the known authored-path contribution before invoking it:
                    // input UTF-16, old/new native result buffers, then WTF-8 output
                    // including its replacement peak. Only the environment-derived
                    // current-directory contribution remains a startup allowance.
                    let n = checked_sum(&[root.as_os_str().len(), 1])?;
                    let input_utf16 = Layout::array::<u16>(n)
                        .map_err(|_| ResourceError::new(ResourceErrorKind::Layout, n, 0))?
                        .size();
                    let native_peak = checked_sum(&[input_utf16, input_utf16, input_utf16])?;
                    let output_peak = checked_sum(&[n, n, n])?;
                    let bytes = checked_sum(&[input_utf16, native_peak, output_peak])?;
                    startup_grant =
                        Some(scope.reserve(Layout::array::<u8>(bytes).map_err(|_| {
                            ResourceError::new(ResourceErrorKind::Layout, bytes, 0)
                        })?)?);
                    std::path::absolute(root)
                        .map_err(|error| io_resource(&error, ResourceErrorKind::Storage))?
                };
            Some(resolved)
        };
        let root = startup_root.as_deref().unwrap_or(root);
        let path_bytes = root.as_os_str().len();
        let root_grant = scope.reserve(
            Layout::array::<u8>(path_bytes)
                .map_err(|_| ResourceError::new(ResourceErrorKind::Layout, path_bytes, 0))?,
        )?;
        let mut slots = ReservedVec::new(scope);
        slots.reserve_exact(descriptors.get())?;
        for _ in 0..descriptors.get() {
            slots.push(Slot::Free)?;
        }
        let file_layout = temporary_file_layout(root)?;
        let storage = Arc::new(Self {
            active_owner: std::sync::atomic::AtomicBool::new(true),
            root: root.to_path_buf(),
            slots: std::sync::Mutex::new(slots),
            admission,
            descriptor_limit: descriptors.get(),
            file_layout,
            _root: root_grant,
        });
        // Native mutex initialization may allocate once. It belongs to the
        // fixed storage control-block allowance, never the first stage claim.
        drop(storage.slots.lock().unwrap_or_else(|e| e.into_inner()));
        drop(startup_root);
        drop(startup_grant);
        Ok(storage)
    }
    fn claim(&self) -> Result<usize, ResourceError> {
        self.admission
            .arbitrator
            .admit_writer_descriptor(self.descriptor_limit)?;
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((index, slot)) = slots
            .as_mut_slice()
            .iter_mut()
            .enumerate()
            .find(|(_, slot)| matches!(slot, Slot::Free))
        {
            *slot = Slot::Active;
            Ok(index)
        } else {
            self.admission.release.state.release_writer_descriptor();
            Err(ResourceError::new(ResourceErrorKind::DescriptorQuota, 1, 0))
        }
    }
    fn release_slot(&self, index: usize) {
        self.slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_mut_slice()[index] = Slot::Free;
        self.admission.release.state.release_writer_descriptor();
    }
    fn cleanup(&self) {
        for index in 0..self.descriptor_limit {
            let mut debt = {
                let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
                if !matches!(slots.as_slice()[index], Slot::Debt(_)) {
                    continue;
                }
                match std::mem::replace(&mut slots.as_mut_slice()[index], Slot::Active) {
                    Slot::Debt(debt) => debt,
                    _ => unreachable!(),
                }
            };
            let mut signal =
                ResourceSignal::new(self.admission.telemetry.clone(), ResourceWork::Cleanup);
            if debt.close_uncertain {
                // Unlink cannot prove disk release while the handle may still
                // be open. Never retry a raw handle whose identity is lost.
                self.slots
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_mut_slice()[index] = Slot::Debt(debt);
                signal.finish(Err(ResourceError::new(ResourceErrorKind::Storage, 0, 0)));
                continue;
            }
            match std::fs::remove_file(&debt.path) {
                Ok(()) => {
                    debt.path.disable_cleanup(true);
                    self.admission.release.state.release_writer_disk(debt.bytes);
                    self.release_slot(index);
                    signal.finish(Ok(()));
                }
                Err(_) => {
                    signal.finish(Err(ResourceError::new(ResourceErrorKind::Storage, 0, 0)));
                    self.slots
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .as_mut_slice()[index] = Slot::Debt(debt);
                }
            }
        }
    }
}
impl Drop for StorageCapability {
    fn drop(&mut self) {
        self.cleanup();
        // End-of-run unlink failures retain disk charges in the arbitrator.
        // Disarm tempfile's implicit retry: a hidden successful retry would
        // make the observed debt disagree with the filesystem.
        let slots = self.slots.get_mut().unwrap_or_else(|e| e.into_inner());
        for slot in slots.as_mut_slice() {
            if let Slot::Debt(mut debt) = std::mem::replace(slot, Slot::Free) {
                debt.path.disable_cleanup(true);
                if !debt.close_uncertain {
                    self.admission.release.state.release_writer_descriptor();
                }
            }
        }
    }
}

impl crate::pipeline::memory::reservation::WriterCleanup for StorageCapability {
    fn cleanup(&self) {
        StorageCapability::cleanup(self);
    }
    fn idle(&self) -> bool {
        !self.active_owner.load(std::sync::atomic::Ordering::Acquire)
            && self
                .slots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_slice()
                .iter()
                .all(|slot| matches!(slot, Slot::Free))
    }
    fn debts(&self) -> usize {
        self.slots
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_slice()
            .iter()
            .filter(|slot| matches!(slot, Slot::Debt(_)))
            .count()
    }
}

struct SpillStorage {
    memory: Option<MemoryStorage>,
    file: Option<(File, tempfile::TempPath)>,
    storage: Arc<StorageCapability>,
    slot: Option<usize>,
    metadata: Option<AllocationLease>,
    bytes: u64,
    failed: Option<ResourceError>,
    admission: Arc<AdmissionAuthority>,
}
impl SpillStorage {
    fn spill(&mut self) -> Result<(), ResourceError> {
        let mut signal = ResourceSignal::new(self.admission.telemetry.clone(), ResourceWork::Spill);
        let result = self.spill_bytes();
        signal.finish(result);
        result
    }
    fn spill_bytes(&mut self) -> Result<(), ResourceError> {
        let temp = tempfile::Builder::new()
            .prefix(TEMP_PREFIX)
            .rand_bytes(TEMP_RANDOM_BYTES)
            .tempfile_in(&self.storage.root)
            .map_err(|error| io_resource(&error, ResourceErrorKind::Storage))?;
        self.file = Some(temp.into_parts());
        if let Some(memory) = self.memory.take() {
            for chunk in memory.chunks() {
                let mut remaining = chunk;
                while !remaining.is_empty() {
                    let n = self.write_bytes(remaining)?;
                    if n == 0 {
                        return Err(ResourceError::new(
                            ResourceErrorKind::Storage,
                            remaining.len(),
                            0,
                        ));
                    }
                    remaining = &remaining[n..];
                }
            }
        }
        Ok(())
    }
    fn write_bytes(&mut self, bytes: &[u8]) -> Result<usize, ResourceError> {
        self.admission.check_cancelled()?;
        if bytes.is_empty() {
            return Ok(0);
        }
        let spill_requested = self.admission.handle.take_spill_request();
        // This consumer is never paused. Consulting the handle cannot park the
        // synchronous walk thread waiting for its own progress.
        self.admission.handle.wait_while_paused();
        if let Some(memory) = &mut self.memory {
            if !spill_requested && memory.len() < 64 * 1024 {
                match memory.write(bytes) {
                    Ok(n) => return Ok(n),
                    Err(error)
                        if memory
                            .resource_error(&error, ResourceErrorKind::Storage)
                            .kind
                            == ResourceErrorKind::Budget => {}
                    Err(error) => {
                        return Err(memory.resource_error(&error, ResourceErrorKind::Storage));
                    }
                }
            }
            self.spill()?;
        }
        let amount = bytes.len().min(8 * 1024);
        self.admission.arbitrator.admit_writer_disk(amount as u64)?;
        let result = write_temporary(
            &mut self
                .file
                .as_mut()
                .ok_or_else(|| ResourceError::new(ResourceErrorKind::Storage, 0, 0))?
                .0,
            &bytes[..amount],
        );
        let written = result.as_ref().copied().unwrap_or(0);
        self.admission
            .release
            .state
            .release_writer_disk((amount - written) as u64);
        self.bytes += written as u64;
        if let Some(producer) = &self.admission.telemetry {
            producer.record_metric(MetricKey::WriterSpillBytes, written as u64);
        }
        result.map_err(|error| io_resource(&error, ResourceErrorKind::Storage))
    }
}
impl Write for SpillStorage {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if self.failed.is_some() {
            return Err(io::ErrorKind::Other.into());
        }
        self.write_bytes(bytes).map_err(|error| {
            self.failed = Some(error);
            io::ErrorKind::Other.into()
        })
    }
    fn flush(&mut self) -> io::Result<()> {
        if self.failed.is_some() {
            return Err(io::ErrorKind::Other.into());
        }
        if let Some((file, _)) = &mut self.file {
            file.flush()?;
        }
        Ok(())
    }
}
impl Read for SpillStorage {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        if self.failed.is_some() {
            return Err(io::ErrorKind::Other.into());
        }
        if let Err(error) = self.admission.check_cancelled() {
            self.failed = Some(error);
            return Err(io::ErrorKind::Other.into());
        }
        if let Some(memory) = &mut self.memory {
            memory.read(bytes)
        } else {
            self.file
                .as_mut()
                .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?
                .0
                .read(bytes)
        }
    }
}
impl StageStorage for SpillStorage {
    fn failure(&self) -> Option<ResourceError> {
        self.failed
            .or_else(|| self.memory.as_ref().and_then(StageStorage::failure))
    }
    fn sealed_bytes(&self) -> Option<&[u8]> {
        self.memory.as_ref().and_then(StageStorage::sealed_bytes)
    }
    fn consume(&mut self, n: usize) {
        if let Some(memory) = &mut self.memory {
            memory.consume(n);
        }
    }
    fn complete(&mut self) -> Result<(), ResourceError> {
        self.close_and_remove()
    }
    fn seal(&mut self) -> Result<u64, ResourceError> {
        if let Some(error) = self.failure() {
            return Err(error);
        }
        self.admission.check_cancelled()?;
        if let Some(memory) = &mut self.memory {
            memory.seal()
        } else {
            self.flush()
                .map_err(|e| io_resource(&e, ResourceErrorKind::Storage))?;
            self.file
                .as_mut()
                .ok_or_else(|| ResourceError::new(ResourceErrorKind::Readback, 0, 0))?
                .0
                .seek(SeekFrom::Start(0))
                .map_err(|e| io_resource(&e, ResourceErrorKind::Readback))?;
            Ok(self.bytes)
        }
    }
}
impl SpillStorage {
    fn close_and_remove(&mut self) -> Result<(), ResourceError> {
        if self.slot.is_none() {
            return Ok(());
        }
        let mut signal =
            ResourceSignal::new(self.admission.telemetry.clone(), ResourceWork::Cleanup);
        let result = self.release_storage();
        signal.finish(result);
        result
    }
    fn release_storage(&mut self) -> Result<(), ResourceError> {
        let Some(slot) = self.slot.take() else {
            return Ok(());
        };
        let Some((file, mut path)) = self.file.take() else {
            self.storage.release_slot(slot);
            return Ok(());
        };
        let close = close_temporary(file);
        let uncertain = close.as_ref().is_err_and(|error| error.uncertain);
        if !uncertain && std::fs::remove_file(&path).is_ok() {
            path.disable_cleanup(true);
            self.admission.release.state.release_writer_disk(self.bytes);
            self.storage.release_slot(slot);
            return close.map_err(|_| ResourceError::new(ResourceErrorKind::Storage, 0, 0));
        }
        // The slot and metadata were admitted before creation; transferring
        // debt allocates nothing and preserves disk/descriptor ownership.
        if let Some(metadata) = self.metadata.take() {
            self.storage
                .slots
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_mut_slice()[slot] = Slot::Debt(Debt {
                close_uncertain: uncertain,
                path,
                bytes: self.bytes,
                _metadata: metadata,
            });
        }
        Err(ResourceError::new(ResourceErrorKind::Storage, 0, 0))
    }
}
impl Drop for SpillStorage {
    fn drop(&mut self) {
        let _ = self.close_and_remove();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::memory::NoOpPolicy;

    /// A writer registration the ledger refuses leaves no writer handle
    /// attached, so the run can still establish its writer consumer.
    #[test]
    fn a_refused_writer_registration_leaves_no_writer_handle_attached() {
        let arb = Arc::new(MemoryArbitrator::with_policy(
            1024 * 1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        // A handle already bound to a consumer cannot be registered again.
        let bound = ConsumerHandle::new();
        let first = arb
            .register_consumer(
                Arc::new(WriterResourceConsumer {
                    handle: bound.clone(),
                }),
                bound.clone(),
                clinker_plan::runtime_error::ConsumerLabel {
                    node: "output".to_string(),
                    surface: clinker_plan::runtime_error::MemorySurface::OutputStaging,
                },
            )
            .expect("a fresh handle registers");
        let refusal = establish_writer_consumer(&arb, &bound)
            .expect_err("a second binding of the handle is refused");
        assert_eq!(
            refusal.kind,
            ResourceErrorKind::Authority,
            "a second binding is the writer handle's authority conflict, not a capacity refusal"
        );
        assert_eq!(arb.consumer_count(), 1, "the refusal registered nothing");
        arb.unregister_consumer(first);

        let provider = ExecutorResources::new(
            arb.clone(),
            ShutdownToken::detached(),
            None,
            NonZeroUsize::new(1).unwrap(),
            None,
        );
        assert!(
            provider.is_ok(),
            "the refused registration left no writer handle attached: {:?}",
            provider.err()
        );
    }

    #[test]
    fn allocation_lease_drops_live_control_before_final_release() {
        let arb = Arc::new(MemoryArbitrator::with_policy(
            1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let observer = arb.writer_resource_observer();
        let provider = ExecutorResources::new(
            arb.clone(),
            ShutdownToken::detached(),
            None,
            NonZeroUsize::new(1).unwrap(),
            None,
        )
        .unwrap();
        let admission = Arc::downgrade(&provider.authority.admission);
        let run = Arc::downgrade(&arb);
        let scope = provider.allocation().scope().unwrap();
        let lease = scope.reserve(Layout::new::<[u8; 64]>()).unwrap();
        drop(scope);
        drop(provider);
        assert!(
            admission.upgrade().is_none(),
            "a lease must not retain admission signals or stage control"
        );
        assert_eq!(
            arb.consumer_count(),
            1,
            "live storage still owns managed registration"
        );
        drop(arb);
        assert!(run.upgrade().is_none());
        assert_eq!(observer.usage().memory, 64);
        drop(lease);
        assert_eq!(observer.usage().memory, 0);
    }

    #[test]
    fn writer_staging_is_counted_once() {
        const KIB: u64 = 1024;
        let arb = Arc::new(MemoryArbitrator::with_policy(
            4 * 1024 * KIB,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let provider = ExecutorResources::new(
            arb.clone(),
            ShutdownToken::detached(),
            None,
            NonZeroUsize::new(1).unwrap(),
            None,
        )
        .unwrap();
        let records = provider
            .allocation()
            .scope()
            .unwrap()
            .reserve(Layout::array::<u8>(1024 * KIB as usize).unwrap())
            .unwrap();
        assert_eq!(arb.charged_bytes(), 1024 * KIB);

        let mut stage = provider.resources().scope().unwrap().stage().unwrap();
        let opened = arb.charged_bytes();
        stage.write_all(&vec![5; 64 * KIB as usize]).unwrap();
        let staging = arb.charged_bytes() - opened;
        assert!(
            staging >= 64 * KIB
                && staging < 64 * KIB + clinker_format::preparation::STAGE_CHUNK_BYTES as u64,
            "the staged bytes are charged once, with their chunk list: {staging}"
        );
        assert_eq!(
            provider.authority.admission.handle.bytes(),
            0,
            "the writer consumer's handle charges nothing"
        );
        assert_eq!(
            arb.charged_bytes(),
            arb.writer_resource_usage().memory,
            "every charged byte is a governed grant; no consumer handle adds to it"
        );
        drop(stage);
        drop(records);
        assert_eq!(arb.charged_bytes(), 0);
    }

    #[test]
    fn stage_cancellation_bypasses_an_already_paused_handle() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = ResolvedStorage {
            spill_root_dir: Some(dir.path().to_owned()),
            free_space_warning: None,
            cap_headroom_warning: None,
        };
        let arb = Arc::new(MemoryArbitrator::with_policy(
            128 * 1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let token = ShutdownToken::detached();
        let provider = ExecutorResources::new(
            arb.clone(),
            token.clone(),
            Some(&resolved),
            NonZeroUsize::new(1).unwrap(),
            None,
        )
        .unwrap();
        let baseline = arb.writer_resource_usage().memory;
        let mut stage = provider.resources().scope().unwrap().stage().unwrap();
        // Production arbitration never pauses this consumer. Even an already
        // paused handle must not block cancellation before the next chunk.
        provider.authority.admission.handle.pause();
        token.request();
        assert!(stage.write_all(b"cancelled").is_err());
        assert_eq!(stage.failure().unwrap().kind, ResourceErrorKind::Cancelled);
        assert!(stage.finish().is_err());
        assert_eq!(arb.writer_resource_usage().memory, baseline);
        assert_eq!(arb.writer_resource_usage().descriptors, 0);
    }

    #[test]
    fn stage_close_failure_prevents_commit_and_never_retries_handles() {
        use clinker_format::preparation::{FormatEncoder, OutputOperation, PreparedWriter};
        struct Encoder {
            commits: usize,
        }
        impl FormatEncoder for Encoder {
            type Pending = ();
            fn prepare(
                &self,
                _: OutputOperation<'_>,
                stage: &mut dyn Write,
                _: &WriterScope,
            ) -> Result<(), FormatError> {
                for _ in 0..100 {
                    stage.write_all(&[7; 1024])?;
                }
                Ok(())
            }
            fn commit(&mut self, _: ()) {
                self.commits += 1;
            }
        }
        for uncertain in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let resolved = ResolvedStorage {
                spill_root_dir: Some(dir.path().to_owned()),
                free_space_warning: None,
                cap_headroom_warning: None,
            };
            let arb = Arc::new(MemoryArbitrator::with_policy(
                256 * 1024,
                0.8,
                0.7,
                Box::new(NoOpPolicy),
            ));
            let provider = ExecutorResources::new(
                arb.clone(),
                ShutdownToken::detached(),
                Some(&resolved),
                NonZeroUsize::new(1).unwrap(),
                None,
            )
            .unwrap();
            let mut writer =
                PreparedWriter::new(Vec::new(), Encoder { commits: 0 }, provider.resources())
                    .unwrap();
            let observer = arb.writer_resource_observer();
            let lease = provider
                .allocation()
                .scope()
                .unwrap()
                .reserve(Layout::new::<[u8; 64]>())
                .unwrap();
            CLOSE_CALLS.with(|calls| calls.set(0));
            CLOSE_FAULT.with(|fault| fault.set(Some(uncertain)));
            assert!(writer.write_operation(OutputOperation::Finalize).is_err());
            assert_eq!(writer.destination().len(), 100 * 1024);
            assert_eq!(writer.encoder().commits, 0);
            assert!(writer.write_operation(OutputOperation::Finalize).is_err());
            assert_eq!(writer.destination().len(), 100 * 1024);
            drop(writer);
            provider.cleanup();
            assert_eq!(CLOSE_CALLS.with(|calls| calls.get()), 1);
            assert_eq!(provider.cleanup_debt_count(), usize::from(uncertain));
            assert_eq!(
                arb.writer_resource_usage().descriptors,
                usize::from(uncertain)
            );
            assert_eq!(
                arb.writer_resource_usage().disk,
                if uncertain { 100 * 1024 } else { 0 }
            );
            if uncertain {
                assert!(provider.resources().scope().unwrap().stage().is_err());
                drop(provider);
                assert_eq!(arb.retry_writer_cleanup(), 1);
                assert_eq!(CLOSE_CALLS.with(|calls| calls.get()), 1);
                assert_eq!(arb.writer_resource_usage().descriptors, 1);
            } else {
                drop(provider);
            }
            drop(arb);
            assert!(observer.is_closed());
            assert!(!observer.has_managed_handle());
            assert_eq!(observer.usage().memory, 64);
            assert_eq!(observer.usage().descriptors, usize::from(uncertain));
            assert_eq!(
                observer.usage().disk,
                if uncertain { 100 * 1024 } else { 0 }
            );
            assert_eq!(CLOSE_CALLS.with(|calls| calls.get()), 1);
            drop(lease);
            assert_eq!(observer.usage().memory, 0);
        }
    }

    #[test]
    fn stage_short_writes_charge_actual_lengths_and_deliver_every_byte() {
        let dir = tempfile::tempdir().unwrap();
        let resolved = ResolvedStorage {
            spill_root_dir: Some(dir.path().to_owned()),
            free_space_warning: None,
            cap_headroom_warning: None,
        };
        let arb = Arc::new(MemoryArbitrator::with_policy(
            128 * 1024,
            0.8,
            0.7,
            Box::new(NoOpPolicy),
        ));
        let provider = ExecutorResources::new(
            arb.clone(),
            ShutdownToken::detached(),
            Some(&resolved),
            NonZeroUsize::new(1).unwrap(),
            None,
        )
        .unwrap();
        let mut stage = provider.resources().scope().unwrap().stage().unwrap();
        SHORT_WRITE.with(|short| short.set(true));
        let input = vec![23; 100 * 1024];
        let result = stage.write_all(&input);
        SHORT_WRITE.with(|short| short.set(false));
        result.unwrap();
        assert_eq!(arb.writer_resource_usage().disk, input.len() as u64);
        let mut output = Vec::new();
        stage.finish().unwrap().deliver(&mut output).unwrap();
        assert_eq!(output, input);
        assert_eq!(arb.writer_resource_usage().disk, 0);
    }

    #[test]
    fn stage_disk_full_and_permission_errors_release_unused_quota() {
        for kind in [io::ErrorKind::StorageFull, io::ErrorKind::PermissionDenied] {
            let dir = tempfile::tempdir().unwrap();
            let resolved = ResolvedStorage {
                spill_root_dir: Some(dir.path().to_owned()),
                free_space_warning: None,
                cap_headroom_warning: None,
            };
            let arb = Arc::new(MemoryArbitrator::with_policy(
                128 * 1024,
                0.8,
                0.7,
                Box::new(NoOpPolicy),
            ));
            let provider = ExecutorResources::new(
                arb.clone(),
                ShutdownToken::detached(),
                Some(&resolved),
                NonZeroUsize::new(1).unwrap(),
                None,
            )
            .unwrap();
            let baseline = arb.writer_resource_usage().memory;
            let mut stage = provider.resources().scope().unwrap().stage().unwrap();
            WRITE_FAULT.with(|fault| fault.set(Some(kind)));
            assert!(stage.write_all(&vec![1; 100 * 1024]).is_err());
            assert!(stage.finish().is_err());
            assert_eq!(arb.writer_resource_usage().disk, 0);
            assert_eq!(arb.writer_resource_usage().memory, baseline);
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        }
    }

    /// A writer's output staging is a fixed tail no spill frees on demand,
    /// and no pass may wait for the writer to act: the writer's consumer
    /// reports nothing reclaimable, and a pass at a full ledger elects the
    /// spillable slot beside it, never the writer, even when the slot alone
    /// does not cover what the pass aims to free.
    #[test]
    fn writer_staging_is_never_elected() {
        use crate::pipeline::memory::ledger::{PassKind, Requester};
        use crate::pipeline::memory::walk::{VictimOutcome, WalkReclaim};
        use crate::pipeline::memory::{ConsumerId, ConsumerSpillError, Priority};
        use clinker_plan::runtime_error::{ConsumerLabel, MemorySurface};

        const KIB: u64 = 1024;
        const MIB: u64 = 1024 * KIB;

        /// A spillable slot whose every charged byte a spill frees.
        struct Slot(Arc<ConsumerHandle>);
        impl MemoryConsumer for Slot {
            fn current_usage(&self) -> u64 {
                self.0.bytes()
            }
            fn spill_priority(&self) -> i32 {
                0
            }
            fn try_spill(&self, _: u64) -> Result<u64, ConsumerSpillError> {
                Ok(0)
            }
            fn can_back_pressure(&self) -> bool {
                false
            }
        }

        /// Records every consumer the pass elects; spills only the slot.
        struct Recorder {
            elected: Vec<ConsumerId>,
            slot: (ConsumerId, Arc<ConsumerHandle>),
        }
        impl WalkReclaim for Recorder {
            fn spill_victim(
                &mut self,
                id: ConsumerId,
                _: &MemoryArbitrator,
            ) -> Result<VictimOutcome, clinker_plan::error::PipelineError> {
                self.elected.push(id);
                if id == self.slot.0 {
                    self.slot.1.shrink(self.slot.1.bytes());
                    Ok(VictimOutcome::Spilled)
                } else {
                    Ok(VictimOutcome::NotOwned)
                }
            }
        }

        let arbitrator =
            MemoryArbitrator::with_policy(MIB + 64 * KIB, 0.8, 0.7, Box::new(Priority));
        let writer_handle = ConsumerHandle::new();
        let writer = Arc::new(WriterResourceConsumer {
            handle: writer_handle.clone(),
        });
        arbitrator
            .register_consumer(
                writer.clone(),
                writer_handle.clone(),
                ConsumerLabel {
                    node: "output".to_string(),
                    surface: MemorySurface::OutputStaging,
                },
            )
            .expect("a fresh handle registers");
        writer_handle.set_bytes(64 * KIB);
        let slot_handle = ConsumerHandle::new();
        let slot = arbitrator
            .register_node_consumer(
                Arc::new(Slot(slot_handle.clone())),
                slot_handle.clone(),
                ConsumerLabel {
                    node: "rows".to_string(),
                    surface: MemorySurface::BufferedRows {
                        from: "rows".to_string(),
                        to: clinker_plan::runtime_error::NonEmptyReaders::one("output".to_string()),
                    },
                },
            )
            .expect("a fresh handle registers");
        slot_handle.set_bytes(MIB);
        assert_eq!(
            arbitrator.charged_bytes(),
            MIB + 64 * KIB,
            "the ledger is full"
        );

        assert_eq!(writer.reclaimable_bytes(), 0);
        assert_eq!(writer.current_usage(), 64 * KIB);
        let mut recorder = Recorder {
            elected: Vec::new(),
            slot: (slot, slot_handle.clone()),
        };
        let outcome = arbitrator
            .reclaim_pass(
                MIB,
                Requester::governed(),
                &mut recorder,
                PassKind::Ordinary,
            )
            .expect("the pass runs");
        assert_eq!(
            recorder.elected,
            vec![slot],
            "only the slot is elected, though the pass aims past its bytes"
        );
        assert_eq!(outcome.freed, MIB);
        assert_eq!(
            arbitrator.charged_bytes(),
            64 * KIB,
            "the staging tail stays charged"
        );
    }
}
