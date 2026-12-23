//! Cross-platform RSS tracking and the central memory arbitrator.
//!
//! `rss_bytes()` returns the memory the current process is accountable
//! for via platform-native APIs. The per-platform quantity is chosen to
//! match "memory this process is responsible for", not whatever each OS
//! labels "resident":
//! - Linux: `/proc/self/statm` (resident pages × page size) — a true RSS.
//! - macOS: `phys_footprint` via `proc_pid_rusage` (pure Rust FFI) — the
//!   figure Apple's tooling reports, correct under memory compression
//!   where Mach `resident_size` both under- and over-counts.
//! - Windows: `PrivateUsage` (commit charge) from
//!   `PROCESS_MEMORY_COUNTERS_EX` via `windows-sys` (pure Rust FFI), not
//!   `WorkingSetSize`, which the memory manager trims under pressure and
//!   so reads low exactly when committed memory is highest.
//! - Unsupported: returns `None`
//!
//! `MemoryArbitrator` is the single seat that governs every spill / abort
//! decision in the executor. Each spill-capable operator (Aggregate, sort,
//! grace-hash, sort-merge join, IEJoin, inter-stage `node_buffers`) charges
//! the same arbitrator instance, spills when it asks (a reclaim pass on the
//! walk, a spill request, or the `should_spill` soft-threshold poll), and is
//! refused only by it: a shortfall from a reservation or a handle's growth,
//! the one hard-limit backstop, `check_hard_limit`, which reclaims on the
//! walk before it refuses, or the local checks that refuse one piece larger
//! than the whole limit (the IEJoin's loaded block pair among them; the
//! engine's memory-arbitration page lists them). The trait surface (`MemoryConsumer`,
//! `ArbitrationPolicy`) lets policies pick a victim across operators
//! instead of reacting independently. Production paths install a policy
//! chosen by the pipeline-level `memory.backpressure` knob:
//! `pause` (default) installs `BackPressurePreferred -> Priority`,
//! `spill` installs bare `Priority`, `both` installs
//! `BackPressurePreferred -> LargestFirst`. Tests that want the older
//! react-only behavior pass `Box::new(NoOpPolicy)` explicitly.

use arc_swap::ArcSwap;
pub mod ledger;
pub(crate) mod protocol;
pub mod reservation;
pub(crate) mod walk;

/// The synchronization primitives the ledger core locks through, kept behind
/// one path so the core can be compiled against a model checker's primitives
/// instead.
pub(crate) mod sync {
    pub(crate) use std::sync::{Mutex, MutexGuard};
    pub(crate) use std::thread::ThreadId;

    std::thread_local! {
        static CURRENT: ThreadId = std::thread::current().id();
    }

    /// The calling thread's id, or `None` while its thread-local storage is
    /// being torn down, when no thread can be named.
    pub(crate) fn current_thread() -> Option<ThreadId> {
        CURRENT.try_with(|id| *id).ok()
    }
}
use clinker_format::preparation::{ResourceError, ResourceErrorKind};
use clinker_plan::plan::scheduling_hint::SchedulingHint;
use clinker_plan::runtime_error::ConsumerLabel;
use petgraph::graph::NodeIndex;
use std::borrow::Cow;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

/// Cross-platform RSS measurement. Returns `None` on unsupported platforms.
pub fn rss_bytes() -> Option<u64> {
    rss_bytes_impl()
}

#[cfg(target_os = "linux")]
fn rss_bytes_impl() -> Option<u64> {
    use std::io::Read;
    use std::sync::OnceLock;

    static PAGE_SIZE: OnceLock<Option<u64>> = OnceLock::new();
    let page_size = (*PAGE_SIZE.get_or_init(|| {
        // SAFETY: `sysconf(_SC_PAGESIZE)` is thread-safe and takes no pointers.
        let raw = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        u64::try_from(raw).ok().filter(|&v| v > 0)
    }))?;

    let mut file = std::fs::File::open("/proc/self/statm").ok()?;
    let mut buf = [0u8; 128];
    let n = file.read(&mut buf).ok()?;
    let statm = std::str::from_utf8(&buf[..n]).ok()?;
    let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
    resident_pages.checked_mul(page_size)
}

#[cfg(target_os = "macos")]
fn rss_bytes_impl() -> Option<u64> {
    // `phys_footprint` (via `proc_pid_rusage`) is the figure Apple's own
    // tooling treats as the memory a process is accountable for. Mach
    // `resident_size` from `MACH_TASK_BASIC_INFO` is wrong for a memory
    // budget under macOS memory compression: it excludes
    // compressed-but-still-owned anonymous pages (under-counting toward an
    // OOM the budget should have prevented) and includes shared framework
    // pages (over-counting toward spurious spills).
    super::sysstats::phys_footprint_bytes()
}

#[cfg(target_os = "windows")]
fn rss_bytes_impl() -> Option<u64> {
    use std::mem;
    use windows_sys::Win32::System::ProcessStatus::{
        K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS, PROCESS_MEMORY_COUNTERS_EX,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    // `PrivateUsage` (commit charge) from `PROCESS_MEMORY_COUNTERS_EX` is
    // the right gate for a memory budget: it is the private, committed
    // memory the process is accountable for. `WorkingSetSize` (physical
    // resident pages) is aggressively trimmed by the Windows memory manager
    // under system pressure, so it reads low — e.g. 300 MB while the
    // process holds gigabytes of committed private memory — and fails to
    // spill exactly when memory is exhausted.
    //
    // `K32GetProcessMemoryInfo` writes as many bytes as `cb` permits. The
    // extended struct begins with the same fields as the base
    // `PROCESS_MEMORY_COUNTERS` and appends the pagefile / `PrivateUsage`
    // fields; passing the EX struct cast to the base pointer with `cb` set
    // to the EX size is the documented idiom for reading `PrivateUsage`.
    //
    // SAFETY: FFI call to Win32 API. `GetCurrentProcess()` returns a
    // pseudo-handle constant (-1) that is always valid and requires no
    // `CloseHandle`. The pointer cast is sound: `PROCESS_MEMORY_COUNTERS_EX`
    // is `#[repr(C)]` and layout-compatible with `PROCESS_MEMORY_COUNTERS`
    // for the leading fields, and `cb` is the EX size so the kernel writes
    // the full EX struct.
    unsafe {
        let handle = GetCurrentProcess();
        let mut pmc: PROCESS_MEMORY_COUNTERS_EX = mem::zeroed();
        pmc.cb = mem::size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32;
        let ok = K32GetProcessMemoryInfo(
            handle,
            &mut pmc as *mut PROCESS_MEMORY_COUNTERS_EX as *mut PROCESS_MEMORY_COUNTERS,
            mem::size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32,
        );
        if ok != 0 {
            Some(pmc.PrivateUsage as u64)
        } else {
            None
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn rss_bytes_impl() -> Option<u64> {
    None
}

/// Peak resident memory the process has ever held — the lifetime
/// high-water mark of [`rss_bytes`], not the live figure. Returns `None`
/// on unsupported platforms.
///
/// Unlike [`rss_bytes`] (a *current* reading that a `free()` can lower),
/// this is a monotonic non-decreasing watermark the OS maintains: it only
/// rises. That makes a `peak_after >= peak_before` comparison immune to a
/// sibling thread's churn between the two samples — the property a
/// bounded-memory proof needs.
///
/// **Unit invariant — every arm returns BYTES.** Linux `VmHWM` from
/// `/proc/self/status` is reported in **kB**, so this multiplies by 1024;
/// macOS `ri_lifetime_max_phys_footprint` and Windows `PeakWorkingSetSize`
/// are already in bytes and pass through unconverted. A future editor must
/// not "normalize" the Linux ×1024 away — the kB→bytes conversion is the
/// one place the three arms differ.
pub fn peak_rss_bytes() -> Option<u64> {
    peak_rss_bytes_impl()
}

#[cfg(target_os = "linux")]
fn peak_rss_bytes_impl() -> Option<u64> {
    // `VmHWM:` is the peak resident set size — the high-water mark of the
    // `VmRSS` figure `rss_bytes` reads. It is reported in kB, so multiply
    // by 1024 to return BYTES (the unit invariant the other arms already
    // satisfy without conversion).
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    for line in status.lines() {
        if let Some(rest) = line.strip_prefix("VmHWM:") {
            let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
            return Some(kb * 1024);
        }
    }
    None
}

#[cfg(target_os = "macos")]
fn peak_rss_bytes_impl() -> Option<u64> {
    // `ri_lifetime_max_phys_footprint` is the peak of the same
    // `phys_footprint` figure `rss_bytes` samples live — already in BYTES,
    // no conversion. Mirrors `rss_bytes_impl`'s delegation to
    // `phys_footprint_bytes`.
    super::sysstats::lifetime_max_phys_footprint_bytes()
}

#[cfg(target_os = "windows")]
fn peak_rss_bytes_impl() -> Option<u64> {
    use std::mem;
    use windows_sys::Win32::System::ProcessStatus::{
        K32GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS, PROCESS_MEMORY_COUNTERS_EX,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    // `PeakWorkingSetSize` is the high-water mark of the process's working
    // set — already in BYTES, no conversion. It lives in the leading base
    // `PROCESS_MEMORY_COUNTERS` fields, so the same EX-struct-cast-to-base
    // idiom `rss_bytes_impl` uses to read `PrivateUsage` reads it here with
    // no extra `windows-sys` feature.
    //
    // SAFETY: identical to `rss_bytes_impl`. `GetCurrentProcess()` returns
    // the always-valid pseudo-handle (-1) needing no `CloseHandle`; the
    // pointer cast is sound because `PROCESS_MEMORY_COUNTERS_EX` is
    // `#[repr(C)]` and layout-compatible with `PROCESS_MEMORY_COUNTERS` for
    // the leading fields, and `cb` is the EX size so the kernel writes the
    // full struct.
    unsafe {
        let handle = GetCurrentProcess();
        let mut pmc: PROCESS_MEMORY_COUNTERS_EX = mem::zeroed();
        pmc.cb = mem::size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32;
        let ok = K32GetProcessMemoryInfo(
            handle,
            &mut pmc as *mut PROCESS_MEMORY_COUNTERS_EX as *mut PROCESS_MEMORY_COUNTERS,
            mem::size_of::<PROCESS_MEMORY_COUNTERS_EX>() as u32,
        );
        if ok != 0 {
            Some(pmc.PeakWorkingSetSize as u64)
        } else {
            None
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn peak_rss_bytes_impl() -> Option<u64> {
    None
}

/// Reject an unsatisfiable memory budget at startup, before any
/// source-ingest thread spawns.
///
/// A `memory.limit` below the process's live baseline RSS is
/// unsatisfiable: the process already exceeds the ceiling with an empty
/// pipeline, so no amount of spilling operator state or pausing producers
/// can ever bring RSS under it. Under a producer-pausing policy (`pause`,
/// the default, and `both`) the run cannot make useful progress against
/// such a budget — the arbitration round pauses producers on every poll
/// (current pressure never recedes below the resume watermark, since even
/// an empty pipeline sits above the limit), so the run only thrashes
/// pause / resume / spill without ever getting under budget. Rejecting it
/// up front as an immediate [`PipelineError::UnsatisfiableMemoryBudget`]
/// (E312) lets the operator fix the config rather than watch the run churn.
/// (The resume controller and its liveness backstop guarantee the walk
/// still completes rather than deadlocking, so this is a fail-fast on an
/// unsatisfiable config, not a deadlock-avoidance guard.)
///
/// Hard-limit-only by design: the gate does not extend up into the
/// `[soft_limit, hard_limit)` pressure band. A budget there — at or above
/// baseline but below `baseline / spill_threshold_pct`, so the process opens
/// past the soft threshold — is intentionally accepted, pausing policies
/// included. It is satisfiable: it sits above the empty-process floor, and
/// `activate_source_for_drain` resumes and active-exempts each source as the
/// walk reaches its drain turn, so a source the arbitrator paused under soft
/// pressure never stalls the walk. Such a budget spills from the first
/// pressure crossing or aborts fast through the hard-limit path, never
/// hanging — rejecting the band would refuse budgets that complete.
///
/// Scoped to producer-pausing policies on purpose: under `spill` (bare
/// `Priority`) a sub-baseline budget never pauses, so it spills or aborts
/// fast and makes forward progress — that path is a legitimate way to
/// force aggressive spilling and is left alone.
///
/// `baseline_rss` is the process's baseline resident memory: the run start
/// passes an injected figure when a test supplies one, else a fresh
/// `rss_bytes()` reading. `None` (no reading on this platform) skips the
/// check: with no baseline to compare against, the budget cannot be judged
/// unsatisfiable, and the run proceeds to surface any overflow through the
/// normal runtime path.
///
/// # Errors
///
/// Returns [`PipelineError::UnsatisfiableMemoryBudget`] when the policy
/// pauses producers and `limit` is below the baseline.
pub fn reject_unsatisfiable_budget(
    limit: u64,
    knob: clinker_plan::config::BackpressureKnob,
    baseline_rss: Option<u64>,
) -> Result<(), clinker_plan::error::PipelineError> {
    if !knob.pauses_producers() {
        return Ok(());
    }
    let Some(baseline_rss) = baseline_rss else {
        return Ok(());
    };
    if limit < baseline_rss {
        return Err(
            clinker_plan::error::PipelineError::UnsatisfiableMemoryBudget {
                limit,
                baseline_rss,
            },
        );
    }
    Ok(())
}

/// Stable identifier for a memory consumer registered with the
/// arbitrator. Assigned by `MemoryArbitrator` at registration time and
/// referenced by every subsequent arbitration decision.
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct ConsumerId(u32);

/// Node attribution for [`MemoryArbitrator::per_node_peak_charged_bytes`]:
/// the owning node of every live node consumer, and the largest mark each
/// node's already-unregistered consumers reached.
#[derive(Default)]
struct ConsumerOwners {
    /// Owning node name of each registered node consumer.
    live: std::collections::HashMap<ConsumerId, String>,
    /// Per node, the largest [`MemoryConsumer::peak_charged_bytes`] among its
    /// consumers that were unregistered or replaced.
    retired_peaks: std::collections::BTreeMap<String, u64>,
    /// The handle each registered consumer charges through.
    handles: std::collections::HashMap<ConsumerId, Arc<ConsumerHandle>>,
}

impl ConsumerOwners {
    /// Fold `consumer`'s mark into its node's retired peak when `id` is a
    /// node consumer. The attribution itself stays; the caller removes it on
    /// unregister.
    fn retain_peak(&mut self, id: ConsumerId, consumer: &dyn MemoryConsumer) {
        if let Some(node) = self.live.get(&id)
            && let Some(peak) = consumer.peak_charged_bytes()
        {
            let entry = self.retired_peaks.entry(node.clone()).or_insert(0);
            *entry = (*entry).max(peak);
        }
    }
}

/// Reason a `MemoryConsumer::try_spill` call could not free the
/// requested number of bytes.
///
/// Distinct from [`clinker_plan::SpillError`], which models disk-write
/// and serialization failures. `ConsumerSpillError` is the
/// arbitrator-facing signal that a victim either failed to write or
/// could not free enough state to satisfy the target.
#[derive(Debug)]
pub enum ConsumerSpillError {
    /// Underlying spill medium (disk, OS) returned an I/O error.
    Io(std::io::Error),
    /// Consumer ran spill to completion but freed fewer bytes than the
    /// arbitrator requested — the caller may need to select another
    /// victim or escalate to a hard abort.
    BelowTarget { target: u64, freed: u64 },
}

impl std::fmt::Display for ConsumerSpillError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "consumer spill I/O failure: {e}"),
            Self::BelowTarget { target, freed } => write!(
                f,
                "consumer freed {freed} bytes; arbitrator requested {target}"
            ),
        }
    }
}

impl std::error::Error for ConsumerSpillError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::BelowTarget { .. } => None,
        }
    }
}

/// Producer / consumer pause coordination primitive.
///
/// Pairs an `AtomicBool` pause flag with a `Mutex<()>` + `Condvar` so
/// producer hot loops can BLOCK until resumed rather than busy-spin.
/// The atomic flag is the fast path — `is_paused()` is lock-free, so
/// the common unblocked case stays uncontended.
///
/// Concurrency-substrate agnostic: a dedicated source thread parks on
/// `Condvar::wait`, and a Rayon worker parks the same way. No new crate
/// dependencies — `Condvar` and `Mutex` are `std`.
pub struct PauseSignal {
    paused: AtomicBool,
    mu: Mutex<()>,
    cv: Condvar,
}

impl PauseSignal {
    /// Construct an unblocked signal.
    pub fn new() -> Self {
        Self {
            paused: AtomicBool::new(false),
            mu: Mutex::new(()),
            cv: Condvar::new(),
        }
    }

    /// Whether the signal is currently in the paused state. Lock-free.
    pub fn is_paused(&self) -> bool {
        self.paused.load(Ordering::Acquire)
    }

    /// Flip to paused. Subsequent `wait_while_paused()` calls block
    /// until `resume()` lands.
    pub fn pause(&self) {
        self.paused.store(true, Ordering::Release);
    }

    /// Flip to resumed and wake every parked waiter. Producers
    /// re-check the flag inside the `wait` loop so a spurious wake
    /// stays a no-op.
    ///
    /// The flag is cleared while holding the mutex that
    /// `wait_while_paused` checks it under. A waiter that has read
    /// `paused` but not yet parked still holds that mutex, so this
    /// resume cannot land in the gap and lose its notification.
    pub fn resume(&self) {
        let _guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        self.paused.store(false, Ordering::Release);
        self.cv.notify_all();
    }

    /// Block the calling thread until the signal is not paused.
    /// Returns immediately when the fast path (`is_paused() == false`)
    /// holds, so the unpaused case never acquires the mutex.
    pub fn wait_while_paused(&self) {
        if !self.is_paused() {
            return;
        }
        let mut guard = self.mu.lock().unwrap_or_else(|e| e.into_inner());
        while self.is_paused() {
            guard = self.cv.wait(guard).unwrap_or_else(|e| e.into_inner());
        }
    }
}

impl Default for PauseSignal {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared state between an operator and the `MemoryConsumer`
/// wrapper that the arbitrator registers on its behalf.
///
/// The operator owns one end of the `Arc<ConsumerHandle>` and charges its
/// resident bytes through it on every admit / spill transition; the consumer
/// wrapper owns the other end and reads them from inside
/// `MemoryConsumer::current_usage`.
///
/// Registration binds the handle to the run's one memory ledger under its
/// consumer's id: from then until the consumer unregisters, every charge
/// through the handle is a charge on that ledger, made under the ledger's
/// lock, so the handle's bytes and every governed allocation are one total.
/// [`Self::try_grow`] and [`Self::try_resize`] check growth against the
/// limit; [`Self::set_bytes`], [`Self::add_bytes`] and [`Self::sub_bytes`]
/// charge unchecked. [`Self::bytes`] is a lock-free read of the handle's
/// current charge. A handle never registered charges only its own counter.
///
/// `spill_requested` is the arbitrator's nudge to the operator. The
/// consumer wrapper's `try_spill` flips this flag; the operator's hot
/// loop reads it at batch boundaries via `take_spill_request()` and
/// performs the actual spill in-thread (the existing per-operator
/// spill path). This avoids the deadlock that would arise from a
/// reentrant `Mutex` around operator state when the arbitrator polls
/// from the same thread that holds the operator's live state.
///
/// `pause_signal` mirrors the `MemoryConsumer::pause` / `resume` signal
/// for back-pressureable consumers — Sources, the only class the
/// arbitrator pauses instead of spilling. Producer hot loops call
/// `wait_while_paused()` at batch boundaries; the call blocks on a
/// `Condvar` until the arbitrator's `resume` notifies. The fast path
/// (not paused) is lock-free.
pub struct ConsumerHandle {
    /// The handle's current charge. Written only while `binding` is locked,
    /// so for a bound handle it always equals the ledger's figure for it.
    bytes: AtomicU64,
    /// Highest value `bytes` has held while the handle was not bound. A
    /// bound handle's mark is the ledger's; unbinding raises this to it, so
    /// the mark survives the consumer's unregistration.
    peak: AtomicU64,
    /// The ledger this handle charges while its consumer is registered.
    /// Locked before the ledger, never after it.
    binding: Mutex<Option<HandleBinding>>,
    /// What a spill of the owner's state would free now, set by the owner
    /// for a consumer whose resident state differs from its charge (a
    /// node-buffer slot's rows carry a payload charged to whoever allocated
    /// it). Ranking only: never charged, never summed into the ledger.
    reclaimable: AtomicU64,
    spill_requested: AtomicBool,
    pause_signal: PauseSignal,
    /// Set while the walk thread is actively draining this consumer's
    /// channel. A Source the walk is draining is exempt from the resume
    /// controller's pause step: pausing the producer feeding the `recv()`
    /// the walk is blocked on would starve that `recv()` and deadlock the
    /// single-threaded walk. Written only by the walk thread (drain-arm
    /// entry / exit); read only by the walk thread (`reconcile_backpressure`),
    /// so `Acquire`/`Release` is ample and no stronger ordering is needed.
    active: AtomicBool,
}

/// The ledger a registered handle charges and the consumer it charges for.
struct HandleBinding {
    state: Arc<reservation::ReservationState>,
    id: ConsumerId,
}

impl ConsumerHandle {
    /// Construct an empty handle. Operators and consumer wrappers
    /// share `Arc<ConsumerHandle>` clones of the same instance.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            bytes: AtomicU64::new(0),
            peak: AtomicU64::new(0),
            binding: Mutex::new(None),
            reclaimable: AtomicU64::new(0),
            spill_requested: AtomicBool::new(false),
            pause_signal: PauseSignal::new(),
            active: AtomicBool::new(false),
        })
    }

    fn binding(&self) -> std::sync::MutexGuard<'_, Option<HandleBinding>> {
        self.binding.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The requester a check made for this handle's owner names: the
    /// consumer it is registered under, or the run as a whole when it is not
    /// registered. Takes the binding lock.
    pub(crate) fn requester(&self) -> ledger::Requester {
        match &*self.binding() {
            Some(binding) => ledger::Requester::for_consumer(binding.id),
            None => ledger::Requester::governed(),
        }
    }

    /// The handle's current charge. Lock-free read.
    pub fn bytes(&self) -> u64 {
        self.bytes.load(Ordering::Relaxed)
    }

    /// The consumer's charged high-water mark. While its consumer is
    /// registered this is the ledger's mark for it: the largest sum, at one
    /// instant, of this handle's charge and the governed bytes granted in the
    /// consumer's name, raised by every charge to either. Unregistered, it is
    /// the mark the handle kept, which unregistration raised to the ledger's
    /// final one. A discharge never lowers it. Takes the binding and ledger
    /// locks while bound.
    pub fn peak_bytes(&self) -> u64 {
        match &*self.binding() {
            Some(binding) => binding
                .state
                .ledger
                .lock()
                .consumer_mark(binding.id.0)
                .unwrap_or(0),
            None => self.peak.load(Ordering::Relaxed),
        }
    }

    /// Raise the unbound high-water mark to `n` when `n` exceeds it. The
    /// plain load first keeps a charge below the mark to one uncontended read.
    fn raise_peak(&self, n: u64) {
        if n > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(n, Ordering::Relaxed);
        }
    }

    /// Replace the charge with `next` of the current one, unchecked. Bound,
    /// the new figure is set on the ledger under its lock; a rise raises the
    /// mark and a fall is a release.
    fn charge_unchecked(&self, next: impl FnOnce(u64) -> u64) {
        let binding = self.binding();
        match &*binding {
            Some(binding) => {
                let mut ledger = binding.state.ledger.lock();
                let bytes = next(ledger.handle_bytes(binding.id.0));
                ledger.set_handle(binding.id.0, bytes);
                self.bytes.store(bytes, Ordering::Relaxed);
            }
            None => {
                let bytes = next(self.bytes.load(Ordering::Relaxed));
                self.bytes.store(bytes, Ordering::Relaxed);
                self.raise_peak(bytes);
            }
        }
    }

    /// Absolute set, unchecked: replaces the charge with `n` and raises the
    /// high-water mark to it. Use when the operator already maintains a
    /// `usize` byte tally and just mirrors it into the handle at batch
    /// boundaries.
    pub fn set_bytes(&self, n: u64) {
        self.charge_unchecked(|_| n);
    }

    /// Saturating add, unchecked; raises the high-water mark to the new
    /// total. Use on per-record admissions when the operator tracks deltas
    /// instead of an absolute total.
    pub fn add_bytes(&self, n: u64) {
        self.charge_unchecked(|current| current.saturating_add(n));
    }

    /// Saturating subtract. Use on consumer drains to keep the charge aligned
    /// with what is still live in the operator.
    pub fn sub_bytes(&self, n: u64) {
        self.charge_unchecked(|current| current.saturating_sub(n));
    }

    /// Grow the charge by `n` bytes, checked against the limit under the
    /// ledger's lock together with every other charge; on a shortfall
    /// nothing is charged. A growth raises the mark. A handle never
    /// registered has no limit to check and always grows.
    ///
    /// On the run's walk a growth that does not fit first runs reclaim
    /// passes with this handle's consumer as the requester (elected last),
    /// as [`MemoryArbitrator::reserve`] does, and is refused only by their
    /// failure rule. The handle's locks are not held while a pass spills.
    pub fn try_grow(&self, n: u64) -> Result<(), ledger::Shortfall> {
        self.charge_or_reclaim(n, || self.try_grow_now(n))
    }

    /// Run `attempt`, a checked charge of `need` bytes to this handle; on
    /// the walk of the run the handle is bound to, reclaim before accepting
    /// its shortfall.
    fn charge_or_reclaim(
        &self,
        need: u64,
        mut attempt: impl FnMut() -> Result<(), ledger::Shortfall>,
    ) -> Result<(), ledger::Shortfall> {
        let first = match attempt() {
            Ok(()) => return Ok(()),
            Err(shortfall) => shortfall,
        };
        let bound = self
            .binding()
            .as_ref()
            .map(|binding| (Arc::clone(&binding.state), binding.id));
        match bound.and_then(|(state, id)| walk::walk_arbitrator(&state).map(|arb| (arb, id))) {
            Some((arbitrator, id)) => arbitrator.reclaim_until_granted(
                need,
                ledger::Requester::for_consumer(id),
                first,
                attempt,
            ),
            None => Err(first),
        }
    }

    fn try_grow_now(&self, n: u64) -> Result<(), ledger::Shortfall> {
        let binding = self.binding();
        match &*binding {
            Some(binding) => {
                let mut ledger = binding.state.ledger.lock();
                if let Err(refusal) = ledger.try_charge_handle(binding.id.0, n) {
                    return Err(ledger::shortfall(&ledger, n, Some(binding.id), refusal));
                }
                self.bytes
                    .store(ledger.handle_bytes(binding.id.0), Ordering::Relaxed);
                Ok(())
            }
            None => {
                drop(binding);
                self.add_bytes(n);
                Ok(())
            }
        }
    }

    /// Set the charge to exactly `total` bytes: a growth is checked (and on
    /// the walk reclaimed for) as [`Self::try_grow`] does it, a reduction is
    /// a release. On a shortfall the charge is unchanged.
    pub fn try_resize(&self, total: u64) -> Result<(), ledger::Shortfall> {
        let growth = total.saturating_sub(self.bytes());
        self.charge_or_reclaim(growth, || self.try_resize_now(total))
    }

    fn try_resize_now(&self, total: u64) -> Result<(), ledger::Shortfall> {
        let binding = self.binding();
        match &*binding {
            Some(binding) => {
                let mut ledger = binding.state.ledger.lock();
                let current = ledger.handle_bytes(binding.id.0);
                if total > current {
                    let growth = total - current;
                    if let Err(refusal) = ledger.try_charge_handle(binding.id.0, growth) {
                        return Err(ledger::shortfall(
                            &ledger,
                            growth,
                            Some(binding.id),
                            refusal,
                        ));
                    }
                } else {
                    ledger.set_handle(binding.id.0, total);
                }
                self.bytes.store(total, Ordering::Relaxed);
                Ok(())
            }
            None => {
                drop(binding);
                self.set_bytes(total);
                Ok(())
            }
        }
    }

    /// Release `n` of the charged bytes (all of them when `n` exceeds the
    /// charge). Never lowers the mark.
    pub fn shrink(&self, n: u64) {
        self.sub_bytes(n);
    }

    /// Take ownership of state `from` charged: release `released` of
    /// `from`'s bytes and charge `bytes` to this handle, unchecked. When both
    /// handles charge the same ledger this is one ledger step, so the moved
    /// bytes are neither charged twice nor to nobody at any instant; the
    /// total moves by `bytes - released`. Otherwise the new charge is made
    /// before the old one is released.
    pub(crate) fn take_over(&self, from: &ConsumerHandle, released: u64, bytes: u64) {
        if std::ptr::eq(self, from) {
            self.charge_unchecked(|current| current.saturating_sub(released).saturating_add(bytes));
            return;
        }
        // Two bindings are always locked in address order, so two hand-offs
        // in opposite directions cannot deadlock.
        let self_first = std::ptr::from_ref(self) < std::ptr::from_ref(from);
        let (first, second) = if self_first {
            (self, from)
        } else {
            (from, self)
        };
        let first_binding = first.binding();
        let second_binding = second.binding();
        let (to_binding, from_binding) = if self_first {
            (&*first_binding, &*second_binding)
        } else {
            (&*second_binding, &*first_binding)
        };
        if let (Some(to_binding), Some(from_binding)) = (to_binding, from_binding)
            && Arc::ptr_eq(&to_binding.state, &from_binding.state)
        {
            let mut ledger = to_binding.state.ledger.lock();
            let from_bytes = ledger
                .handle_bytes(from_binding.id.0)
                .saturating_sub(released);
            let to_bytes = ledger.handle_bytes(to_binding.id.0).saturating_add(bytes);
            ledger.move_handle_charge(from_binding.id.0, from_bytes, to_binding.id.0, to_bytes);
            from.bytes.store(from_bytes, Ordering::Relaxed);
            self.bytes.store(to_bytes, Ordering::Relaxed);
            return;
        }
        drop(second_binding);
        drop(first_binding);
        self.add_bytes(bytes);
        from.sub_bytes(released);
    }

    /// Bind this handle to `state`'s ledger for consumer `id` under `label`,
    /// charging the bytes it already holds. When the handle is already
    /// bound, changes nothing and returns the consumer it charges for.
    fn bind(
        &self,
        state: Arc<reservation::ReservationState>,
        id: ConsumerId,
        label: ConsumerLabel,
    ) -> Result<(), ConsumerId> {
        let mut binding = self.binding();
        if let Some(bound) = &*binding {
            return Err(bound.id);
        }
        state
            .ledger
            .lock()
            .bind_handle(id.0, label, self.bytes.load(Ordering::Relaxed));
        *binding = Some(HandleBinding { state, id });
        Ok(())
    }

    /// End consumer `id`'s binding: release the handle's remaining charge,
    /// remove the consumer's ledger entry, and keep its final mark as the
    /// handle's own. A no-op when the handle is not bound for `id`.
    ///
    /// `departure` says whether the consumer was a Source. A Source's bytes
    /// still granted in its name are the rows it read: they stay
    /// identifiable as a finished Source's until their grants release them,
    /// and are never re-charged.
    fn unbind(&self, id: ConsumerId, departure: protocol::Departure) {
        let mut binding = self.binding();
        if binding.as_ref().is_none_or(|binding| binding.id != id) {
            return;
        }
        if let Some(binding) = binding.take()
            && let Some(mark) = binding.state.ledger.lock().remove_consumer(id.0, departure)
        {
            self.raise_peak(mark);
        }
    }

    /// Record what a spill of the owner's state would free now. The owner
    /// sets it where that state becomes resident and where it spills or
    /// leaves; a consumer that reads it reports it as its
    /// [`MemoryConsumer::reclaimable_bytes`]. Lock-free.
    pub(crate) fn set_reclaimable(&self, bytes: u64) {
        self.reclaimable.store(bytes, Ordering::Relaxed);
    }

    /// The figure [`Self::set_reclaimable`] last recorded; 0 until then.
    /// Lock-free.
    pub(crate) fn reclaimable(&self) -> u64 {
        self.reclaimable.load(Ordering::Relaxed)
    }

    /// Flip the spill-request flag to `true`. Called by the consumer
    /// wrapper's `try_spill`; the operator's hot loop reads via
    /// `take_spill_request` and reacts on its next batch boundary.
    pub fn request_spill(&self) {
        self.spill_requested.store(true, Ordering::Release);
    }

    /// Read-and-clear the spill-request flag. Returns `true` exactly
    /// once per `request_spill` call (until the next request); the
    /// operator's hot loop polls this at batch boundaries.
    pub fn take_spill_request(&self) -> bool {
        self.spill_requested.swap(false, Ordering::Acquire)
    }

    /// Whether the consumer is currently paused. Lock-free; producers
    /// that want to actually block until resumed use
    /// `wait_while_paused()` instead.
    pub fn is_paused(&self) -> bool {
        self.pause_signal.is_paused()
    }

    /// Flip the pause flag to `true`. Called by the consumer
    /// wrapper's `pause` for back-pressureable consumers.
    pub fn pause(&self) {
        self.pause_signal.pause();
    }

    /// Flip the pause flag to `false` and wake every parked
    /// `wait_while_paused()` caller. Called by the consumer wrapper's
    /// `resume`.
    pub fn resume(&self) {
        self.pause_signal.resume();
    }

    /// Block the calling producer thread until the signal is not
    /// paused. Returns immediately when the fast path holds, so the
    /// unpaused case stays uncontended.
    pub fn wait_while_paused(&self) {
        self.pause_signal.wait_while_paused();
    }

    /// Mark this consumer as actively drained by the walk. The resume
    /// controller's pause step skips an active consumer, so the Source the
    /// walk is currently blocked on is never paused out from under its own
    /// `recv()`. Set at drain-arm entry by the walk thread.
    pub fn set_active(&self) {
        self.active.store(true, Ordering::Release);
    }

    /// Clear the active-drain exemption once the walk leaves the drain arm.
    pub fn clear_active(&self) {
        self.active.store(false, Ordering::Release);
    }

    /// Whether the walk is currently draining this consumer.
    pub fn is_active(&self) -> bool {
        self.active.load(Ordering::Acquire)
    }
}

/// Memory-consuming operator that the arbitrator can interrogate and,
/// when a policy elects it, ask to give up memory.
///
/// Contract for a new consumer (the full checklist is the Memory budget
/// section of `docs/ai/32_NODE_OBLIGATIONS.md`): register node-owned state
/// through `MemoryArbitrator::register_node_consumer` with its handle and a
/// label whose `node` is the owning node's name (run-scoped state through
/// `MemoryArbitrator::register_consumer`) and unregister on every exit path,
/// including error, cancellation and drop;
/// report true resident bytes, collection overhead included, charging
/// growth through the consumer's [`ConsumerHandle`] with
/// [`ConsumerHandle::try_grow`] / [`ConsumerHandle::try_resize`] no later
/// than the batch boundary where the operator next polls the arbitrator;
/// spill only when the arbitrator asks, which today means a reclaim pass on
/// the walk that elects the consumer and spills its state there, the
/// consumer's own growth falling short, the spill request `try_spill` posts
/// (read with [`ConsumerHandle::take_spill_request`] at a batch boundary),
/// or `should_spill` / `should_spill_self` reporting the soft threshold
/// crossed at a batch boundary, never on a byte, row or count threshold or
/// an RSS reading of its own. [`MemoryArbitrator::spill_reclaimable`], which
/// runs before a paused Source resumes, runs the reclaim round: on the walk
/// it spills walk-owned victims now; with no walk frame it raises their
/// spill requests. Refuse growth only
/// through the arbitrator: a shortfall from [`MemoryArbitrator::reserve`],
/// `try_grow` or `try_resize`, or, for a hard-limit backstop, the one check
/// [`MemoryArbitrator::check_hard_limit`] given the bytes the site is about
/// to hold that no consumer has charged yet. Never pair `should_abort` with
/// a refusal of the consumer's own, and never refuse on its own RSS reading
/// or a limit of its own. A growth charged on the
/// walk through `reserve`, `try_grow` or `try_resize` runs a reclaim pass
/// before it is refused: the walk spills the state the pass elects, the
/// requesting consumer last, and retries, and a refusal comes only after a
/// pass that freed nothing with no release during it, followed by a final
/// pass that also freed nothing. Take `spill_priority` and
/// `can_back_pressure` from the per-operator arbitration-parameters table in
/// `docs/engine/src/memory-arbitration.md`, adding a row there when none
/// fits. A consumer whose `try_spill`
/// frees nothing needs the maintainer's recorded approval and is listed as
/// charged-only in `crates/clinker-exec/tests/memory_consumer_inventory.rs`;
/// the existing charged-only consumers are approved exceptions, not
/// templates, and existing consumers that spill on a threshold of their own
/// are not templates either.
///
/// Implementations live with their operator (Aggregate, sort,
/// grace-hash, sort-merge join, IEJoin, inter-stage buffers). The
/// arbitrator holds them as `Arc<dyn MemoryConsumer>` in a copy-on-write
/// snapshot and reads `current_usage` / `reclaimable_bytes` /
/// `spill_priority` / `can_back_pressure` on every arbitration round;
/// `pause` / `resume` / `try_spill` fire only when a policy selects the
/// consumer as a victim.
///
/// All methods take `&self`: the arbitrator drives them from a shared
/// snapshot read, and every implementation routes its mutable state
/// through a shared `Arc<ConsumerHandle>` of atomics, so no exclusive
/// access is required.
///
/// `Send + Sync` so the arbitrator can be shared across worker threads
/// without compromising the existing pipeline-context concurrency
/// posture.
pub trait MemoryConsumer: Send + Sync {
    /// Live bytes the consumer currently holds. Victims are ranked by
    /// [`Self::reclaimable_bytes`], not by this figure. Read every
    /// arbitration round; must be cheap. The charged total the
    /// limit is checked against is the ledger's, which a handle-backed
    /// consumer's handle charges; this figure is not summed into it.
    fn current_usage(&self) -> u64;

    /// An estimate of what a spill of this consumer would free now. Used
    /// only to rank victims: a reclaim pass and the victim policies order
    /// candidates by it, and a consumer reporting 0 is never elected,
    /// however much it has charged. A pass counts what each spill actually
    /// releases, not this figure, toward its target. The default is
    /// [`Self::current_usage`], for a consumer whose every charged byte a
    /// spill releases. A consumer whose charge a spill cannot free
    /// (charged-only state, a pause-only producer, a fixed staging floor)
    /// reports 0; one that can free only part of it reports that part. A row
    /// holder counts its rows' own charge and leaves out text a Source read
    /// and is charged for, even when the spill would drop that text's last
    /// copy, so its figure can understate what the spill frees (open
    /// question 92). It can overstate it too: text a clone shares with
    /// another holder is counted in full, though spilling one holder frees
    /// none of it. Read every arbitration round; must be cheap.
    fn reclaimable_bytes(&self) -> u64 {
        self.current_usage()
    }

    /// The most bytes this consumer has held charged, when it keeps an exact
    /// high-water mark. A consumer backed by a [`ConsumerHandle`] returns
    /// [`ConsumerHandle::peak_bytes`]: the ledger's mark over its handle's
    /// charge plus the governed bytes granted in its name, which every charge
    /// to either raises.
    /// The default `None` means the consumer keeps no mark; the arbitrator
    /// then reports no peak for it rather than a guessed one. Read when the
    /// consumer is unregistered and when the run's report is assembled.
    fn peak_charged_bytes(&self) -> Option<u64> {
        None
    }

    /// Relative spill cost. Lower = spill first. The arbitrator's
    /// policy uses this when comparing victims of similar size. Each
    /// consumer takes its value from its row of the per-operator
    /// arbitration-parameters table in `docs/engine/src/memory-arbitration.md`.
    fn spill_priority(&self) -> i32;

    /// Best-effort attempt to release `target_bytes` of live state to
    /// disk. Returns the actual number of bytes freed, which may be
    /// less than `target_bytes` (the policy then re-selects).
    ///
    /// Takes `&self`: production consumers route the spill request
    /// through a shared `Arc<ConsumerHandle>` whose atomics need no
    /// exclusive access, which lets the arbitrator drive the callback
    /// from a lock-free snapshot read rather than a mutable registry.
    fn try_spill(&self, target_bytes: u64) -> Result<u64, ConsumerSpillError>;

    /// Whether the arbitrator can pause the consumer's producer at its
    /// inbound channel instead of forcing a spill. True for Sources,
    /// whose ingest thread parks on the pause signal. A materialized
    /// `node_buffers` slot returns false: it is filled synchronously by
    /// the walk thread with no separate producer to park, so its only
    /// relief is spill. The streaming handoff (a separate writer thread
    /// behind a bounded channel) also returns false — that channel, not
    /// an arbitrator pause, paces its producer at the transport layer.
    fn can_back_pressure(&self) -> bool;

    /// Pause the consumer's inbound channel. Default body is a no-op:
    /// consumers that return `false` from `can_back_pressure` (blocking
    /// operators and every materialized `node_buffers` slot) inherit the
    /// default and do not need to override. Only Sources override with a
    /// real `PauseSignal::pause()` call. Takes `&self` because the pause
    /// flag lives behind a shared handle's atomic.
    fn pause(&self) {}

    /// Resume a previously paused consumer. Default body is a no-op,
    /// mirroring `pause`.
    fn resume(&self) {}

    /// Whether the consumer is currently paused. Default `false`:
    /// consumers that return `false` from `can_back_pressure` are never
    /// pause victims, so they inherit the default. Back-pressureable
    /// consumers (Sources) override to route to their handle's pause flag
    /// so the resume controller resumes only actually-paused victims.
    fn is_paused(&self) -> bool {
        false
    }

    /// Whether the walk thread is currently draining this consumer.
    /// Default `false`; back-pressureable consumers override to route to
    /// their handle's active flag so the resume controller's pause step
    /// skips a consumer the walk is blocked on (active-exemption).
    fn is_active(&self) -> bool {
        false
    }
}

/// Policy that selects which `MemoryConsumer` gives up memory when
/// the arbitrator reports pressure.
///
/// Returning `None` is a vote to take no action (e.g. `NoOpPolicy`,
/// or a real policy that decides current pressure is transient).
pub trait ArbitrationPolicy: Send + Sync {
    /// Pick a victim from the candidates the arbitrator currently
    /// has registered. `pressure_bytes` is the gap between observed
    /// RSS and the soft limit at the moment the arbitrator polled.
    fn select_victim(
        &self,
        consumers: &[(ConsumerId, &dyn MemoryConsumer)],
        pressure_bytes: u64,
    ) -> Option<ConsumerId>;

    /// Short identifier for diagnostics surfaces (`--explain`).
    /// Composing wrappers (`BackPressurePreferred`) recurse to spell
    /// out their inner policy, e.g. `BackPressurePreferred -> Priority`.
    fn policy_name(&self) -> Cow<'static, str>;

    /// Whether this policy pauses back-pressureable producers under
    /// pressure. The resume controller (`reconcile_backpressure`) only
    /// pauses/resumes producers when this is true, so the `spill` knob
    /// (bare `Priority`) keeps its documented react-only, never-pause
    /// semantics — pressure sheds reclaimable state via spill, never by
    /// parking a producer. Default `false`; only `BackPressurePreferred`
    /// overrides to `true` (it is what the `pause` / `both` knobs install).
    fn prefers_backpressure(&self) -> bool {
        false
    }

    /// The order a reclaim pass asks `candidates` to spill in, first to spill
    /// first. Each candidate's figures were read once, when the pass began,
    /// and are taken to hold for the whole pass. `consumers` are the same
    /// candidates' live consumers, in the same order; `candidates` arrive in
    /// ascending id order.
    ///
    /// The default asks [`Self::select_victim`] over `consumers` for one
    /// victim at a time among those still unordered, once in id order and
    /// once reversed, and takes the lower id of the two, so a tie goes to the
    /// older consumer whichever way the policy breaks it. It stops at the
    /// first round the policy elects nothing. Each selection reads the
    /// consumers' figures again, so a policy whose choice is a fixed ranking
    /// overrides it with one sort over `candidates` and reads nothing more.
    fn order_candidates(
        &self,
        _candidates: &[ReclaimCandidate],
        consumers: &[(ConsumerId, &dyn MemoryConsumer)],
    ) -> Vec<ConsumerId> {
        order_by_selection(self, consumers)
    }
}

/// One consumer's figures as a reclaim pass read them, once, when it began:
/// what [`ArbitrationPolicy::order_candidates`] ranks it by.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReclaimCandidate {
    /// The consumer.
    pub id: ConsumerId,
    /// [`MemoryConsumer::reclaimable_bytes`] as read.
    pub reclaimable_bytes: u64,
    /// [`MemoryConsumer::spill_priority`] as read.
    pub spill_priority: i32,
    /// [`MemoryConsumer::can_back_pressure`] as read.
    pub can_back_pressure: bool,
}

/// [`ArbitrationPolicy::order_candidates`]'s default: `policy`'s
/// [`ArbitrationPolicy::select_victim`] asked once per pick, forwards and
/// reversed, over `consumers`.
fn order_by_selection<P: ArbitrationPolicy + ?Sized>(
    policy: &P,
    consumers: &[(ConsumerId, &dyn MemoryConsumer)],
) -> Vec<ConsumerId> {
    let mut others = consumers.to_vec();
    others.sort_by_key(|(id, _)| id.0);
    let mut order = Vec::with_capacity(others.len());
    while !others.is_empty() {
        let forward = policy.select_victim(&others, 0);
        let reversed: Vec<(ConsumerId, &dyn MemoryConsumer)> =
            others.iter().rev().copied().collect();
        let backward = policy.select_victim(&reversed, 0);
        let pick = match (forward, backward) {
            (Some(a), Some(b)) => {
                if a.0 <= b.0 {
                    a
                } else {
                    b
                }
            }
            (Some(only), None) | (None, Some(only)) => only,
            (None, None) => break,
        };
        order.push(pick);
        others.retain(|(id, _)| *id != pick);
    }
    order
}

/// Policy that selects no victim under any pressure.
///
/// Used by tests that want to exercise the RSS-driven react-only
/// path without arbitration interference. Production paths always
/// install a real policy via `MemoryArbitrator::default_policy()`
/// or the `memory.backpressure` knob; this type exists so that
/// pre-policy behavior is reachable as an explicit choice rather
/// than a hidden default.
pub struct NoOpPolicy;

impl ArbitrationPolicy for NoOpPolicy {
    fn select_victim(
        &self,
        _consumers: &[(ConsumerId, &dyn MemoryConsumer)],
        _pressure_bytes: u64,
    ) -> Option<ConsumerId> {
        None
    }

    fn policy_name(&self) -> Cow<'static, str> {
        Cow::Borrowed("NoOp")
    }
}

/// Policy that elects whichever consumer a spill would free the most
/// bytes from now ([`MemoryConsumer::reclaimable_bytes`]). On a tie, the
/// last equally-maximum entry in the
/// snapshot wins (per `std`'s `max_by_key` contract); the snapshot
/// preserves registration order, so the tie-break is deterministic
/// within a single arbitrator instance for a given `consumers`
/// membership.
///
/// Mirrors Spark's `TaskMemoryManager` largest-acquired-first
/// strategy: freeing the biggest holder yields the most headroom
/// per spill call.
pub struct LargestFirst;

impl ArbitrationPolicy for LargestFirst {
    fn select_victim(
        &self,
        consumers: &[(ConsumerId, &dyn MemoryConsumer)],
        _pressure_bytes: u64,
    ) -> Option<ConsumerId> {
        consumers
            .iter()
            .max_by_key(|(_, c)| c.reclaimable_bytes())
            .map(|(id, _)| *id)
    }

    fn policy_name(&self) -> Cow<'static, str> {
        Cow::Borrowed("LargestFirst")
    }

    /// Most reclaimable bytes first, the older consumer first on a tie: one
    /// sort giving exactly the order repeated selection gives.
    fn order_candidates(
        &self,
        candidates: &[ReclaimCandidate],
        _consumers: &[(ConsumerId, &dyn MemoryConsumer)],
    ) -> Vec<ConsumerId> {
        let mut ranked = candidates.to_vec();
        ranked.sort_by_key(|candidate| {
            (
                std::cmp::Reverse(candidate.reclaimable_bytes),
                candidate.id.0,
            )
        });
        ranked.into_iter().map(|candidate| candidate.id).collect()
    }
}

/// Policy that elects the consumer with the lowest
/// `spill_priority()` value (lower = spill first). Ties broken by
/// `reclaimable_bytes()` (largest first) so that two equally-priority
/// consumers still produce deterministic, headroom-maximizing
/// selection.
///
/// Suits the cheapest-to-spill-first heuristic. Each operator's
/// `MemoryConsumer` impl sets its priority from the per-operator
/// arbitration-parameters table in `docs/engine/src/memory-arbitration.md`.
pub struct Priority;

impl ArbitrationPolicy for Priority {
    fn select_victim(
        &self,
        consumers: &[(ConsumerId, &dyn MemoryConsumer)],
        _pressure_bytes: u64,
    ) -> Option<ConsumerId> {
        consumers
            .iter()
            .min_by(|(_, a), (_, b)| {
                a.spill_priority()
                    .cmp(&b.spill_priority())
                    .then_with(|| b.reclaimable_bytes().cmp(&a.reclaimable_bytes()))
            })
            .map(|(id, _)| *id)
    }

    fn policy_name(&self) -> Cow<'static, str> {
        Cow::Borrowed("Priority")
    }

    /// Lowest priority first, then most reclaimable bytes, then the older
    /// consumer: one sort giving exactly the order repeated selection gives.
    fn order_candidates(
        &self,
        candidates: &[ReclaimCandidate],
        _consumers: &[(ConsumerId, &dyn MemoryConsumer)],
    ) -> Vec<ConsumerId> {
        let mut ranked = candidates.to_vec();
        ranked.sort_by_key(|candidate| {
            (
                candidate.spill_priority,
                std::cmp::Reverse(candidate.reclaimable_bytes),
                candidate.id.0,
            )
        });
        ranked.into_iter().map(|candidate| candidate.id).collect()
    }
}

/// Policy wrapper that prefers pausing a back-pressureable consumer
/// over forcing anyone to spill. Falls back to the wrapped policy
/// when no consumer reports `can_back_pressure() == true`.
///
/// Spill incurs disk I/O for no benefit when the downstream will
/// drain in finite time — pausing the producer is strictly cheaper.
/// This is the runtime default: `BackPressurePreferred::wrapping(
/// Priority)` (see `MemoryArbitrator::default_policy`).
pub struct BackPressurePreferred {
    fallback: Box<dyn ArbitrationPolicy>,
}

impl BackPressurePreferred {
    /// Wrap `p` so any back-pressureable consumer is preferred over
    /// what `p` would have picked.
    pub fn wrapping<P: ArbitrationPolicy + 'static>(p: P) -> Self {
        Self {
            fallback: Box::new(p),
        }
    }
}

impl ArbitrationPolicy for BackPressurePreferred {
    fn select_victim(
        &self,
        consumers: &[(ConsumerId, &dyn MemoryConsumer)],
        pressure_bytes: u64,
    ) -> Option<ConsumerId> {
        consumers
            .iter()
            .find(|(_, c)| c.can_back_pressure())
            .map(|(id, _)| *id)
            .or_else(|| self.fallback.select_victim(consumers, pressure_bytes))
    }

    fn policy_name(&self) -> Cow<'static, str> {
        Cow::Owned(format!(
            "BackPressurePreferred -> {}",
            self.fallback.policy_name()
        ))
    }

    fn prefers_backpressure(&self) -> bool {
        true
    }

    /// A reclaim pass never lists a candidate able to back-pressure (pausing
    /// is the resume controller's, not a pass's), so every selection would
    /// fall to the wrapped policy: its order is the pass's.
    fn order_candidates(
        &self,
        candidates: &[ReclaimCandidate],
        consumers: &[(ConsumerId, &dyn MemoryConsumer)],
    ) -> Vec<ConsumerId> {
        self.fallback.order_candidates(candidates, consumers)
    }
}

/// Build the boxed [`ArbitrationPolicy`] a `pipeline.memory.backpressure`
/// knob selects.
///
/// Keeps the concrete policy types ([`Priority`], [`LargestFirst`],
/// [`BackPressurePreferred`]) and their wiring inside the memory
/// subsystem: the config layer carries only the plain
/// [`BackpressureKnob`](clinker_plan::config::BackpressureKnob) selector and
/// never names a policy type. Called by every production path that turns
/// parsed config into a live arbitrator.
///
/// - `spill` → bare [`Priority`]: react-only, cheapest-to-spill-first.
/// - `pause` → [`MemoryArbitrator::default_policy`]
///   (`BackPressurePreferred -> Priority`): prefer pausing a producer,
///   otherwise spill cheapest first. This is the runtime default.
/// - `both` → `BackPressurePreferred -> LargestFirst`: prefer pausing,
///   otherwise force the largest holder regardless of priority.
pub fn build_policy(knob: clinker_plan::config::BackpressureKnob) -> Box<dyn ArbitrationPolicy> {
    use clinker_plan::config::BackpressureKnob;
    match knob {
        BackpressureKnob::Spill => Box::new(Priority),
        BackpressureKnob::Pause => MemoryArbitrator::default_policy(),
        BackpressureKnob::Both => Box::new(BackPressurePreferred::wrapping(LargestFirst)),
    }
}

/// Central memory arbitrator. Owns the RSS hard / soft limits, the
/// per-category byte counters (arena, node-buffer, disk spill), and
/// the policy + consumer registry used to elect spill victims.
///
/// Interior-mutable so a single arbitrator can be shared as
/// `Arc<MemoryArbitrator>` across every dispatch arm and operator
/// worker thread without per-arm reconstruction. Counters are
/// `AtomicU64` (lock-free fetch_update / fetch_max); every charged byte,
/// consumer handle charges and governed allocations alike, is on the one
/// mutex-guarded ledger (`admission`); the consumer registry is a
/// copy-on-write `ArcSwap<Vec<..>>` snapshot — policy readers
/// (`poll_arbitration`, `reconcile_backpressure`) load the current
/// immutable Vec with no lock, and the rare register / unregister
/// clones-and-swaps a fresh Vec. `policy` is constructor-set and
/// immutable thereafter.
///
/// `should_spill` is the single polling entry used by every spill-
/// capable operator. It updates `peak_rss`, consults the registered
/// `ArbitrationPolicy`, and reports whether the soft threshold has
/// been crossed. A hard-limit backstop goes through
/// [`Self::check_hard_limit`], which reclaims on the walk before it
/// refuses; `should_abort` only mirrors the soft check against the hard
/// `limit` and refuses nothing.
///
/// `max_spill_bytes` is a disk-spill quota distinct from the RSS
/// envelope: even when RSS is fine, an unbounded stream of spill
/// files can still exhaust local disk. Operators poll
/// `record_spill_bytes` after each commit; on overflow the operator
/// surfaces E310 with a partition + spill-bytes diagnostic instead
/// of continuing to fill the disk.
pub struct MemoryArbitrator {
    admission: Arc<reservation::ReservationState>,
    writer_cleanup: Mutex<Option<Arc<dyn reservation::WriterCleanup>>>,
    /// Total memory limit in bytes (the hard limit). Default: 512MB.
    /// `AtomicU64` for `&self` access; production sets this once at
    /// construction. Tests reconfigure via `set_limit`. This is the runtime
    /// limit: every threshold and operator budget derives from it. It equals
    /// `configured_limit` unless a test held the run to a smaller ledger
    /// capacity.
    limit: AtomicU64,
    /// The `memory.limit` the run was configured with. The startup check
    /// judges this figure; nothing at runtime reads it.
    configured_limit: AtomicU64,
    /// Fraction of limit at which proactive spill triggers (the soft
    /// limit). Default: 0.80. Dual-threshold model: 80% soft / 100%
    /// hard / 20% spike allowance — OTel Memory Limiter consensus.
    /// Plain `f64`: constructor-set, never reconfigured at runtime;
    /// `std` has no atomic for it and a `Mutex` would be overkill.
    spill_threshold_pct: f64,
    /// Fraction of limit at which a producer paused under memory pressure
    /// resumes — the low watermark of the pause/resume hysteresis band
    /// (default 0.70). Sits strictly below `spill_threshold_pct` so the
    /// dead zone between the two damps thrash. Same treatment as
    /// `spill_threshold_pct`: constructor-set, never mutated at runtime.
    resume_threshold_pct: f64,
    /// Peak RSS observed across all `observe()` / `should_spill()`
    /// calls. Sentinel `0` = never observed; the `peak_rss()` getter
    /// maps `0` back to `None` so a platform without RSS support reads
    /// as no sample. RSS is never legitimately 0 on
    /// Linux / macOS / Windows for a live process so the sentinel is
    /// unambiguous.
    peak_rss: AtomicU64,
    /// Stride counter used by `observe_throttled` on `should_spill()` /
    /// `should_spill_self()` hot loops so `/proc/self/statm` is sampled on
    /// entry and every 64th poll (or immediately whenever charged usage
    /// exceeds the soft threshold) rather than on every poll call.
    rss_poll_tick: AtomicU64,
    /// Optional disk-spill quota in bytes. `u64::MAX` = unlimited.
    /// Polled by spill operators alongside `should_spill()`. When
    /// cumulative spill bytes exceed this value the operator emits
    /// E310 with a partition + spill-bytes diagnostic.
    max_spill_bytes: AtomicU64,
    cumulative_spill_bytes: AtomicU64,
    /// Per-stage on-disk spill totals, keyed by the spilling node's name.
    /// The pipeline-wide `cumulative_spill_bytes` is the sum of these, but
    /// the calibration loop #176 exists for needs the per-stage breakdown:
    /// an operator compares each stage's *actual* spilled volume against the
    /// pre-run `--explain` *estimate* for that same stage. Spill is off the
    /// per-record hot path (it fires only when a blocking operator's state
    /// trips the memory budget), so a `Mutex<BTreeMap>` here costs nothing
    /// observable while keeping the breakdown allocation-stable and ordered.
    per_stage_spill_bytes: Mutex<std::collections::BTreeMap<String, u64>>,
    /// Bytes each stage has written to spill files over the whole run, keyed
    /// by the spilling node's name. Every [`Self::record_spill_bytes`] charge
    /// adds to it and nothing subtracts from it, so unlinking a run (a merged
    /// sort input, a dropped merger, a drained order barrier) leaves it
    /// unchanged. [`Self::per_stage_spill_bytes`] is the on-disk figure, which
    /// falls back as runs are unlinked; this is the figure that says whether a
    /// stage spilled at all. Updated under the same lock as the on-disk map.
    per_stage_spill_bytes_written: Mutex<std::collections::BTreeMap<String, u64>>,
    /// Which node owns each consumer registered through
    /// [`Self::register_node_consumer`], the high-water marks of the node
    /// consumers already unregistered, and the handle each registered
    /// consumer charges through. Read by
    /// [`Self::per_node_peak_charged_bytes`]. Touched only on register,
    /// unregister, replace and report assembly, never on a charge. Locked
    /// before any handle's binding and before the ledger, never after them.
    consumer_owners: Mutex<ConsumerOwners>,
    /// Registry of operator wrappers the arbitrator polls for
    /// per-operator `current_usage()` and routes `pause` / `resume` /
    /// `try_spill` callbacks to. A copy-on-write snapshot: hot read
    /// paths load the current immutable Vec lock-free and iterate it;
    /// register / unregister (rare, once per operator lifetime) clone
    /// the Vec, mutate the clone, and atomically store it. Elements are
    /// `Arc` so an in-flight reader holding the old snapshot keeps its
    /// wrappers alive even as a concurrent unregister swaps them out.
    consumers: ArcSwap<Vec<(ConsumerId, Arc<dyn MemoryConsumer>)>>,
    /// Source of fresh `ConsumerId` values handed out by
    /// `register_consumer`. Monotonic; never reused even across
    /// `unregister_consumer`, so a stale `ConsumerId` cannot collide
    /// with a later registration.
    next_consumer_id: AtomicU32,
    /// Constructor-set; immutable thereafter.
    policy: Box<dyn ArbitrationPolicy>,
    /// Reclaim passes run so far this run, of every kind.
    reclaim_rounds: AtomicU64,
    /// The consumer governed allocations made on the walk are charged to,
    /// as its raw id, or [`NO_WALK_REQUESTER`]. Written and read only on the
    /// walk.
    walk_requester: AtomicU64,
    /// The first spill a reclaim pass could not complete (an I/O failure or
    /// the disk quota passed). The request that ran the pass sees only a
    /// shortfall, so the walk takes this at its next dispatch boundary and
    /// fails the run with it.
    reclaim_failure: Mutex<Option<clinker_plan::error::PipelineError>>,
    /// A test run reads no process memory, as on a target where
    /// [`rss_bytes`] is `None`: every reading the arbitrator takes of the
    /// process is absent, so only the charged total can trip a limit. Set
    /// once, before the run, by
    /// [`crate::executor::MemoryTestOverrides::with_no_process_memory`].
    #[cfg(any(test, feature = "test-utils"))]
    process_memory_unread: std::sync::atomic::AtomicBool,
    /// Where [`Self::check_hard_limit`] records each check that runs a
    /// reclaim round, when a test asked for it. Set once, before the run, by
    /// [`crate::executor::MemoryTestOverrides::with_hard_limit_reclaims`].
    #[cfg(any(test, feature = "test-utils"))]
    hard_limit_reclaims: Mutex<Option<crate::executor::HardLimitReclaims>>,
    /// Where [`Self::note_source_drain`] records each drained Source's
    /// charge, when a test asked for it. Set once, before the run, by
    /// [`crate::executor::MemoryTestOverrides::with_source_drain_charges`].
    #[cfg(any(test, feature = "test-utils"))]
    source_drain_charges: Mutex<Option<crate::executor::SourceDrainCharges>>,
}

/// [`MemoryArbitrator::walk_requester`]'s "no consumer" value.
const NO_WALK_REQUESTER: u64 = u64::MAX;

impl Drop for MemoryArbitrator {
    fn drop(&mut self) {
        // The run, not an escaped allocation authority, owns terminal closure.
        // Cleanup can still release memory/disk/descriptors through shared state
        // while a weak run link can no longer be upgraded.
        self.close_writer_resources();
    }
}

impl MemoryArbitrator {
    /// Build an arbitrator with `limit` bytes hard ceiling,
    /// `spill_threshold_pct` soft-limit fraction, and an explicit
    /// `ArbitrationPolicy`. Ships with no registered consumers.
    ///
    /// Production paths construct via this constructor with the
    /// policy chosen by `memory.backpressure` (see [`build_policy`]).
    /// Tests that want pre-policy react-only behavior pass
    /// `Box::new(NoOpPolicy)`; tests that want the production
    /// default pass `Self::default_policy()`.
    pub fn with_policy(
        limit: u64,
        spill_threshold_pct: f64,
        resume_threshold_pct: f64,
        policy: Box<dyn ArbitrationPolicy>,
    ) -> Self {
        // The resume watermark must sit inside `(0, spill_threshold_pct)` so
        // it forms a hysteresis band below the pause threshold. Production
        // values are range-checked at plan time (E324), so this documents
        // the invariant for test callers without a runtime branch on the
        // release path.
        debug_assert!(
            resume_threshold_pct > 0.0 && resume_threshold_pct < spill_threshold_pct,
            "resume_threshold_pct ({resume_threshold_pct}) must sit in \
             (0, spill_threshold_pct={spill_threshold_pct})"
        );
        let writer_cleanup = Mutex::new(None);
        // Terminal close consults cleanup even for a memory-only run. Establish
        // its platform mutex at startup instead of allocating during teardown.
        drop(writer_cleanup.lock().unwrap_or_else(|e| e.into_inner()));
        Self {
            limit: AtomicU64::new(limit),
            configured_limit: AtomicU64::new(limit),
            admission: Arc::new(reservation::ReservationState::new(limit)),
            writer_cleanup,
            spill_threshold_pct,
            resume_threshold_pct,
            peak_rss: AtomicU64::new(0),
            rss_poll_tick: AtomicU64::new(0),
            max_spill_bytes: AtomicU64::new(u64::MAX),
            cumulative_spill_bytes: AtomicU64::new(0),
            per_stage_spill_bytes: Mutex::new(std::collections::BTreeMap::new()),
            per_stage_spill_bytes_written: Mutex::new(std::collections::BTreeMap::new()),
            consumer_owners: Mutex::new(ConsumerOwners::default()),
            consumers: ArcSwap::from_pointee(Vec::new()),
            next_consumer_id: AtomicU32::new(0),
            policy,
            reclaim_rounds: AtomicU64::new(0),
            walk_requester: AtomicU64::new(NO_WALK_REQUESTER),
            reclaim_failure: Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            process_memory_unread: std::sync::atomic::AtomicBool::new(false),
            #[cfg(any(test, feature = "test-utils"))]
            hard_limit_reclaims: Mutex::new(None),
            #[cfg(any(test, feature = "test-utils"))]
            source_drain_charges: Mutex::new(None),
        }
    }

    /// Runtime default policy: prefer pausing a back-pressureable
    /// consumer over forcing anyone to spill, falling back to
    /// `Priority` (cheapest-to-spill first) when no consumer can
    /// be paused. Returned as a fresh `Box` so each arbitrator gets
    /// its own policy instance.
    pub fn default_policy() -> Box<dyn ArbitrationPolicy> {
        Box::new(BackPressurePreferred::wrapping(Priority))
    }

    /// Read access to the active policy. Used by `--explain` to
    /// render the `arbitration:` annotation in the plan header.
    pub fn policy(&self) -> &dyn ArbitrationPolicy {
        self.policy.as_ref()
    }

    /// Poll current RSS and update `peak_rss` if it exceeds the
    /// recorded peak. Called from `should_spill()`, `should_spill_self()`,
    /// `should_abort()` and [`Self::check_hard_limit`]. Lock-free
    /// `fetch_max`.
    pub fn observe(&self) {
        if let Some(rss) = self.process_resident_bytes() {
            self.peak_rss.fetch_max(rss, Ordering::Relaxed);
        }
    }

    /// Sample RSS on the first poll, whenever charged usage already exceeds
    /// the soft limit, or every 64th poll. Cuts `/proc/self/statm` syscalls
    /// inside hot per-batch loops while keeping explicit [`Self::observe`] and
    /// [`Self::check_hard_limit`] immediate.
    fn observe_throttled(&self) {
        if self.peak_rss.load(Ordering::Relaxed) == 0
            || self.sum_consumer_usage() > self.soft_limit()
            || self.rss_poll_tick.fetch_add(1, Ordering::Relaxed) & 63 == 0
        {
            self.observe();
        }
    }

    /// The process's resident memory as this run reads it: [`rss_bytes`],
    /// or none when a test run was set to read no process memory. Every
    /// decision the arbitrator takes on the process's memory reads it here.
    fn process_resident_bytes(&self) -> Option<u64> {
        #[cfg(any(test, feature = "test-utils"))]
        if self.process_memory_unread.load(Ordering::Relaxed) {
            return None;
        }
        rss_bytes()
    }

    /// Read no process memory for the rest of this run, as on a target
    /// where [`rss_bytes`] is `None`, so the charged total is the only
    /// reading that can trip a limit. An in-process test shares its process
    /// with the harness and every sibling test, whose resident memory would
    /// otherwise trip a small test capacity before any charge could.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn read_no_process_memory(&self) {
        self.process_memory_unread.store(true, Ordering::Relaxed);
    }

    /// Record in `record`, for the rest of this run, every hard-limit check
    /// that runs a reclaim round.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn record_hard_limit_reclaims(&self, record: crate::executor::HardLimitReclaims) {
        *self
            .hard_limit_reclaims
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(record);
    }

    /// Record in `record`, for the rest of this run, each Source's charge
    /// once the walk has drained its input.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn record_source_drain_charges(&self, record: crate::executor::SourceDrainCharges) {
        *self
            .source_drain_charges
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = Some(record);
    }

    /// Note the charge of Source `node`, registered as `id`, if a test asked
    /// for the record: the bytes granted in its name and its handle's charge,
    /// read in one ledger step. The caller has seen the Source's channel
    /// report that its reader finished and has not yet released the
    /// registration.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn note_source_drain(&self, node: &str, id: ConsumerId) {
        let record = self
            .source_drain_charges
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(record) = record.as_ref() {
            let (charged, handle) = {
                let ledger = self.admission.ledger.lock();
                (ledger.consumer_charged(id.0), ledger.handle_bytes(id.0))
            };
            record.record(crate::executor::SourceDrainCharge {
                node: node.to_string(),
                granted: charged.saturating_sub(handle),
                handle,
            });
        }
    }

    /// Note that the hard-limit check naming `node` and `surface` with
    /// `uncharged` bytes ran a reclaim round, if a test asked for the record.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) fn note_hard_limit_reclaim(
        &self,
        node: &str,
        surface: &clinker_plan::runtime_error::MemorySurface,
        uncharged: u64,
    ) {
        let record = self
            .hard_limit_reclaims
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(record) = record.as_ref() {
            record.record(crate::executor::HardLimitReclaim {
                node: node.to_string(),
                surface: surface.clone(),
                uncharged,
            });
        }
    }

    /// True when EITHER current RSS or the pull-mode charged-byte sum
    /// exceeds the soft spill threshold. Also updates `peak_rss` as a
    /// side-effect and runs one arbitration round; the round is a no-op
    /// when no consumers are registered.
    ///
    /// The charged-byte arm is the RSS-independent backstop: when
    /// `rss_bytes()` returns `None` (unsupported target, the wasm build,
    /// or a transient platform-API failure) `peak_rss` stays at the
    /// sentinel `0`, so an RSS-only gate would be permanently false and
    /// the budget would silently become a no-op that OOMs instead of
    /// spilling. Summing the registered consumers' live bytes keeps the
    /// budget degrading to a heuristic ceiling rather than to nothing —
    /// grace-hash partitions and inter-stage `node_buffers` slots mirror
    /// their footprint into a registered handle, so their growth trips
    /// this arm even with no RSS reading.
    pub fn should_spill(&self) -> bool {
        self.observe_throttled();
        let soft = self.soft_limit();
        let tripped =
            self.peak_rss.load(Ordering::Relaxed) > soft || self.sum_consumer_usage() > soft;
        if tripped {
            // Two cooperating drivers, split by which pressure signal is
            // sound for each. `reconcile_backpressure` pauses/resumes
            // back-pressureable producers against CURRENT pressure with a
            // hysteresis band — reading current (not the monotonic
            // `peak_rss`) is what lets a paused producer ever resume.
            // `poll_arbitration` then drives the spill arm for
            // non-back-pressureable victims, keeping its monotone-safe
            // peak-based trip; `try_spill` flips the victim's
            // `spill_requested` flag, which the operator's hot loop reads
            // via `take_spill_request` and reacts to in-thread.
            self.reconcile_backpressure();
            self.poll_arbitration();
        }
        tripped
    }

    /// True when current RSS exceeds the soft spill threshold, without
    /// running an arbitration round. Updates `peak_rss` as a side effect
    /// but never elects a victim, so it never calls `pause()` on a
    /// registered consumer.
    ///
    /// A streaming stage spills *its own* in-flight batch when this trips
    /// (it owns the batch and discharges it through disk in-thread). It
    /// must not drive the pausing round `should_spill` runs: that round
    /// can elect the live Source consumer and `pause()` its ingest thread,
    /// which has no production resume hook — the Source channel then stops
    /// refilling, the dispatch loop blocks on `recv`, and the pipeline
    /// deadlocks. The streaming path's back-pressure is the bounded
    /// inter-stage channel, not a pause signal.
    ///
    /// Trips on EITHER RSS or the pull-mode charged-byte sum crossing the
    /// soft limit, so a streaming stage still spills its in-flight batch
    /// when `rss_bytes()` is unavailable (see [`Self::should_spill`] for
    /// why the charged-byte arm is the RSS-independent backstop).
    pub fn should_spill_self(&self) -> bool {
        self.observe_throttled();
        let soft = self.soft_limit();
        self.peak_rss.load(Ordering::Relaxed) > soft || self.sum_consumer_usage() > soft
    }

    /// Soft spill threshold in absolute bytes.
    pub fn spill_threshold_bytes(&self) -> u64 {
        self.soft_limit()
    }

    /// Soft limit: point at which proactive spill begins. Equals
    /// `limit * spill_threshold_pct` (default 0.80).
    pub fn soft_limit(&self) -> u64 {
        (self.limit.load(Ordering::Relaxed) as f64 * self.spill_threshold_pct) as u64
    }

    /// Hard limit: the absolute budget. RSS above this = abort.
    pub fn hard_limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }

    /// The runtime memory limit in bytes (the hard limit): `memory.limit`,
    /// or a smaller test capacity the run was held to. Every runtime reader
    /// of the limit (thresholds, operator budgets) takes it from here.
    pub fn limit(&self) -> u64 {
        self.limit.load(Ordering::Relaxed)
    }

    /// The `memory.limit` the arbitrator was built with, before any test
    /// capacity. Only the startup check judges it.
    pub fn configured_limit(&self) -> u64 {
        self.configured_limit.load(Ordering::Relaxed)
    }

    /// The bytes [`Self::reserve`] grants against: the ledger's own copy of
    /// the limit, read under the ledger lock.
    pub fn ledger_capacity(&self) -> u64 {
        self.admission.ledger.lock().limit()
    }

    /// Reconfigure the hard limit, as if `memory.limit` had been `n`.
    /// Production paths set this only at construction; integration tests
    /// use this to drive deterministic overflow scenarios without spawning
    /// processes of the requested RSS size.
    pub fn set_limit(&self, n: u64) -> Result<(), ResourceError> {
        self.set_runtime_limit(n, false)?;
        self.configured_limit.store(n, Ordering::Relaxed);
        Ok(())
    }

    /// Hold the runtime limit to `capacity`, never above the configured
    /// limit. Refused, leaving the limit unchanged, when more than the new
    /// limit is already charged.
    ///
    /// Records which of the two the run then enforces, for the E310 report
    /// to name: the test capacity when it is below `memory.limit`, else
    /// `memory.limit`, which a capacity at or above it leaves in force.
    pub(crate) fn cap_runtime_limit(&self, capacity: u64) -> Result<(), ResourceError> {
        let configured = self.configured_limit();
        if capacity < configured {
            self.set_runtime_limit(capacity, true)
        } else {
            self.set_runtime_limit(configured, false)
        }
    }

    /// Install `n` as the runtime limit, recording under the ledger lock
    /// whether it is a test capacity (`test_capacity`) or `memory.limit`.
    fn set_runtime_limit(&self, n: u64, test_capacity: bool) -> Result<(), ResourceError> {
        let mut ledger = self.admission.ledger.lock();
        if let Err(charged) = ledger.set_limit(n) {
            return Err(ResourceError::new(
                ResourceErrorKind::Budget,
                charged as usize,
                n as usize,
            ));
        }
        ledger.attachment.test_capacity = test_capacity;
        self.limit.store(n, Ordering::Relaxed);
        Ok(())
    }

    /// Hold this arbitrator's runtime limit to `bytes` (never above its
    /// configured limit), as a run built with a test ledger capacity is.
    ///
    /// # Panics
    ///
    /// When more than the new limit is already charged.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn set_test_capacity(&self, bytes: u64) {
        if let Err(error) = self.cap_runtime_limit(bytes) {
            panic!("test capacity {bytes} is below the bytes already charged: {error}");
        }
    }

    /// Soft-limit fraction (constructor-set; default 0.80).
    pub fn spill_threshold_pct(&self) -> f64 {
        self.spill_threshold_pct
    }

    /// Resume watermark in absolute bytes: the low edge of the
    /// pause/resume hysteresis band. A producer paused under memory
    /// pressure resumes once the charged total recedes below this.
    /// Equals `limit * resume_threshold_pct` (default 0.70·limit).
    pub fn resume_limit(&self) -> u64 {
        (self.limit.load(Ordering::Relaxed) as f64 * self.resume_threshold_pct) as u64
    }

    /// Resume-watermark fraction (constructor-set; default 0.70).
    pub fn resume_threshold_pct(&self) -> f64 {
        self.resume_threshold_pct
    }

    /// Current memory pressure in bytes: the fresh, non-monotonic RSS
    /// reading maxed with the pull-mode charged-byte sum.
    ///
    /// Unlike `peak_rss` (monotonic — `observe()`'s `fetch_max` only ever
    /// raises it, so a `free()` never lowers it), `rss_bytes()` falls when
    /// memory is released — the property a resume decision needs, since a
    /// resume keyed on the monotonic peak could never fire.
    /// `.max(sum_consumer_usage())` keeps the RSS-independent backstop the
    /// arbitrator already relies on: the signal still works on targets
    /// where `rss_bytes()` is `None`, and tests can drive it
    /// deterministically through registered-consumer bytes.
    pub fn current_pressure(&self) -> u64 {
        self.process_resident_bytes()
            .unwrap_or(0)
            .max(self.sum_consumer_usage())
    }

    /// Spike allowance between soft and hard limits (default 20%).
    pub fn spike_allowance(&self) -> u64 {
        self.hard_limit() - self.soft_limit()
    }

    /// True when EITHER the process's peak resident reading or the
    /// pull-mode charged-byte sum exceeds the hard limit: the soft poll's
    /// mirror against the hard `limit`.
    ///
    /// It reclaims nothing and builds no report, so it is not a hard-limit
    /// backstop: an operator that must stop at the limit checks through
    /// [`Self::check_hard_limit`], which reclaims on the walk before it
    /// refuses and reports the reading that tripped. Never pair this with a
    /// refusal of the caller's own.
    pub fn should_abort(&self) -> bool {
        self.observe();
        let hard = self.limit.load(Ordering::Relaxed);
        self.peak_rss.load(Ordering::Relaxed) > hard || self.sum_consumer_usage() > hard
    }

    /// Peak RSS observed so far, or `None` on platforms where
    /// `rss_bytes()` cannot measure (no `observe()` call has ever
    /// produced a non-zero sample).
    pub fn peak_rss(&self) -> Option<u64> {
        match self.peak_rss.load(Ordering::Relaxed) {
            0 => None,
            n => Some(n),
        }
    }

    /// Seed the peak RSS counter to a deterministic value. Production
    /// paths never call this; integration tests use it to drive the
    /// arbitration loop without faking the OS RSS reading.
    pub fn set_peak_rss_for_test(&self, n: u64) {
        self.peak_rss.store(n, Ordering::Relaxed);
    }

    /// Configured disk-spill quota in bytes. `u64::MAX` = unlimited.
    pub fn max_spill_bytes(&self) -> u64 {
        self.max_spill_bytes.load(Ordering::Relaxed)
    }

    /// Reconfigure the disk-spill quota. Production sets this at
    /// construction; integration tests use it to drive E310
    /// overshoot scenarios.
    pub fn set_max_spill_bytes(&self, n: u64) -> Result<(), ResourceError> {
        let ledger = self.admission.ledger.lock();
        let occupied = ledger.disk.saturating_add(self.cumulative_spill_bytes());
        if n < occupied {
            return Err(ResourceError::new(
                ResourceErrorKind::DiskQuota,
                occupied.min(usize::MAX as u64) as usize,
                n as usize,
            ));
        }
        self.max_spill_bytes.store(n, Ordering::Relaxed);
        Ok(())
    }

    /// Bytes currently on disk across every spill operator polling this
    /// arbitrator: the sum of every [`Self::record_spill_bytes`] charge minus
    /// every [`Self::release_spill_bytes`] release. Equals the sum of every
    /// entry in [`Self::per_stage_spill_bytes`]. It falls as runs are
    /// unlinked (merged sort inputs, dropped mergers, drained order barriers),
    /// so a run can end at zero after spilling; whether a stage spilled at all
    /// is [`Self::per_stage_spill_bytes_written`].
    pub fn cumulative_spill_bytes(&self) -> u64 {
        self.cumulative_spill_bytes.load(Ordering::Relaxed)
    }

    /// Snapshot of the per-stage on-disk spill totals, keyed by the
    /// spilling node's name. The sum of the values equals
    /// [`Self::cumulative_spill_bytes`]. Read once at run completion to
    /// populate [`crate::executor::ExecutionReport::per_stage_spill_bytes`]
    /// so an operator can compare each stage's actual spilled volume
    /// against its pre-run `--explain` estimate.
    pub fn per_stage_spill_bytes(&self) -> std::collections::BTreeMap<String, u64> {
        self.per_stage_spill_bytes
            .lock()
            .expect("per_stage_spill_bytes mutex poisoned")
            .clone()
    }

    /// Snapshot of the bytes each stage has written to spill files over the
    /// run so far, keyed by the spilling node's name. Unlike
    /// [`Self::per_stage_spill_bytes`], a release never lowers an entry: a
    /// stage whose runs were all merged and unlinked before the run ended
    /// still reads as having written them. A stage that never charged a spill
    /// has no entry. Copies the map under its lock; read once at run
    /// completion to populate
    /// [`crate::executor::ExecutionReport::per_stage_spill_bytes_written`].
    pub fn per_stage_spill_bytes_written(&self) -> std::collections::BTreeMap<String, u64> {
        self.per_stage_spill_bytes_written
            .lock()
            .expect("per_stage_spill_bytes_written mutex poisoned")
            .clone()
    }

    /// Charge `n` spilled bytes against the named stage and the
    /// pipeline-wide cumulative total. Returns `true` when the running
    /// cumulative total has exceeded `max_spill_bytes` — the operator's
    /// signal to surface the spill-cap diagnostic (E320) instead of
    /// continuing to write.
    ///
    /// `node` is the spilling operator's node name, so the per-stage
    /// breakdown attributes the bytes to the exact stage that wrote them.
    /// Saturating-add via `fetch_update` keeps an overflowing pipeline
    /// from wrapping back below the quota silently.
    ///
    /// The disk cap bounds *concurrent* on-disk spill (how much a run holds at
    /// once), so a caller that later unlinks a run it charged here releases the
    /// bytes with [`Self::release_spill_bytes`]; the counter then tracks current
    /// on-disk usage. Cascaded merges release consumed inputs, and authored
    /// sorts release their surviving runs when the eager merger or lazy stream
    /// drops. The same `n` is added to the stage's written total
    /// ([`Self::per_stage_spill_bytes_written`]), which no release lowers.
    pub fn record_spill_bytes(&self, node: &str, n: u64) -> bool {
        let ledger = self.admission.ledger.lock();
        let mut cur = self.cumulative_spill_bytes.load(Ordering::Relaxed);
        let new_cumulative = loop {
            let next = cur.saturating_add(n);
            match self.cumulative_spill_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break next,
                Err(observed) => cur = observed,
            }
        };
        {
            let mut per_stage = self
                .per_stage_spill_bytes
                .lock()
                .expect("per_stage_spill_bytes mutex poisoned");
            let entry = per_stage.entry(node.to_string()).or_insert(0);
            *entry = entry.saturating_add(n);
        }
        {
            let mut written = self
                .per_stage_spill_bytes_written
                .lock()
                .expect("per_stage_spill_bytes_written mutex poisoned");
            let entry = written.entry(node.to_string()).or_insert(0);
            *entry = entry.saturating_add(n);
        }
        new_cumulative.saturating_add(ledger.disk) > self.max_spill_bytes.load(Ordering::Relaxed)
    }

    /// Pre-write reservation counterpart to [`Self::record_spill_bytes`].
    ///
    /// Checks whether charging `n` bytes would exceed `max_spill_bytes`
    /// *before* mutating any counter. Returns `true` (cap exceeded) with all
    /// counters unchanged when the reservation does not fit; otherwise charges
    /// `n` atomically and returns `false`.
    pub fn try_reserve_spill_bytes(&self, node: &str, n: u64) -> bool {
        self.try_charge_spill(node, n, true)
    }

    /// Hold a whole sealed buffer before moving its read cursor. A refusal
    /// returns true. The caller reports actual writes and refunds unused bytes.
    #[cfg(feature = "debugger")]
    pub(crate) fn try_reserve_spill_capacity(&self, node: &str, n: u64) -> bool {
        self.try_charge_spill(node, n, false)
    }

    fn try_charge_spill(&self, node: &str, n: u64, count_write: bool) -> bool {
        let ledger = self.admission.ledger.lock();
        let cap = self.max_spill_bytes.load(Ordering::Relaxed);
        let mut cur = self.cumulative_spill_bytes.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_add(n);
            if next.saturating_add(ledger.disk) > cap {
                return true;
            }
            match self.cumulative_spill_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => cur = observed,
            }
        }
        {
            let mut per_stage = self
                .per_stage_spill_bytes
                .lock()
                .expect("per_stage_spill_bytes mutex poisoned");
            let entry = per_stage.entry(node.to_string()).or_insert(0);
            *entry = entry.saturating_add(n);
        }
        if count_write {
            self.record_reserved_spill_write(node, n);
        }
        false
    }

    /// Count bytes written against capacity already held by this stage.
    pub(crate) fn record_reserved_spill_write(&self, node: &str, n: u64) {
        let mut written = self
            .per_stage_spill_bytes_written
            .lock()
            .expect("per_stage_spill_bytes_written mutex poisoned");
        let entry = written.entry(node.to_string()).or_insert(0);
        *entry = entry.saturating_add(n);
    }

    /// Release `n` bytes previously charged via [`Self::record_spill_bytes`] for
    /// `node`, because a run that held those bytes was unlinked from disk. The
    /// pipeline-wide cumulative total and the stage's entry both drop by `n`, so
    /// the disk-cap counter reflects the bytes still on disk rather than every
    /// byte ever written. The stage's written total
    /// ([`Self::per_stage_spill_bytes_written`]) is left unchanged.
    ///
    /// Cascaded k-way spill merges call this when they unlink consumed inputs;
    /// authored-sort charge guards call it when the final eager merger or lazy
    /// stream drops. No cap check here — releasing bytes can only move the total
    /// further under the cap.
    /// Saturating-sub floors at zero, so an over-release (a run whose bytes were
    /// never charged to this node) cannot wrap the counter below other stages'
    /// live charges.
    pub fn release_spill_bytes(&self, node: &str, n: u64) {
        let _ledger = self.admission.ledger.lock();
        if n == 0 {
            return;
        }
        let released = {
            let mut per_stage = self
                .per_stage_spill_bytes
                .lock()
                .expect("per_stage_spill_bytes mutex poisoned");
            let Some(entry) = per_stage.get_mut(node) else {
                return;
            };
            let released = n.min(*entry);
            *entry -= released;
            released
        };
        if released == 0 {
            return;
        }
        let mut cur = self.cumulative_spill_bytes.load(Ordering::Relaxed);
        loop {
            let next = cur.saturating_sub(released);
            match self.cumulative_spill_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(observed) => cur = observed,
            }
        }
    }

    /// Register a consumer that no single node owns with the arbitrator,
    /// charging through `handle`, the handle the consumer reports from, and
    /// labelled `label` in a shortfall's holders. From here until
    /// [`Self::unregister_consumer`] the handle's bytes, including those it
    /// already holds, are charges on the run's one ledger. Returns a fresh
    /// `ConsumerId` the operator records for later `unregister_consumer`
    /// calls. Together with
    /// [`Self::register_node_consumer`], the only path that adds a
    /// contributor to the arbitrator's policy registry. A consumer registered
    /// here is arbitrated like any other but has no entry in
    /// [`Self::per_node_peak_charged_bytes`]; node-owned state registers
    /// through [`Self::register_node_consumer`].
    ///
    /// Clones the current snapshot Vec, appends the new entry, and
    /// atomically swaps it in. `O(N)` in the registry size, but
    /// registration is a once-per-operator-lifetime event, so the cost
    /// is off the per-batch hot path readers traverse.
    ///
    /// # Errors
    ///
    /// [`PipelineError::Internal`](clinker_plan::error::PipelineError::Internal)
    /// when `handle` already charges for a registered consumer: a handle
    /// charges for one consumer at a time. Nothing is registered and the
    /// handle stays with its consumer.
    pub fn register_consumer(
        &self,
        consumer: Arc<dyn MemoryConsumer>,
        handle: Arc<ConsumerHandle>,
        label: ConsumerLabel,
    ) -> Result<ConsumerId, clinker_plan::error::PipelineError> {
        self.register_owned_consumer(false, consumer, handle, label)
    }

    /// The consumer registered as `id`, while it is registered.
    #[cfg(test)]
    pub(crate) fn registered_consumer(&self, id: ConsumerId) -> Option<Arc<dyn MemoryConsumer>> {
        self.consumers
            .load()
            .iter()
            .find(|(registered, _)| *registered == id)
            .map(|(_, consumer)| Arc::clone(consumer))
    }

    /// Register a consumer that holds the retained state of the node named
    /// `label.node`, so the run's report can say how much that node held
    /// charged. `label.node` is the one spelling of the owner.
    ///
    /// Behaves exactly like [`Self::register_consumer`] for arbitration and
    /// charging; in
    /// addition, [`Self::per_node_peak_charged_bytes`] reports the consumer's
    /// [`MemoryConsumer::peak_charged_bytes`] under `label.node`, while it is
    /// registered and after it is unregistered. `label.node` is the same name
    /// the node's spill is recorded under in [`Self::record_spill_bytes`]. Use
    /// [`Self::register_consumer`] only for state no single node owns (writer
    /// output staging, the credential registry, the document dead-letter
    /// state).
    ///
    /// # Errors
    ///
    /// As [`Self::register_consumer`].
    pub fn register_node_consumer(
        &self,
        consumer: Arc<dyn MemoryConsumer>,
        handle: Arc<ConsumerHandle>,
        label: ConsumerLabel,
    ) -> Result<ConsumerId, clinker_plan::error::PipelineError> {
        self.register_owned_consumer(true, consumer, handle, label)
    }

    /// Shared body of [`Self::register_consumer`] and
    /// [`Self::register_node_consumer`]. The owner is recorded before the
    /// consumer enters the snapshot, so a report assembled concurrently never
    /// sees a registered node consumer without its node.
    fn register_owned_consumer(
        &self,
        node_owned: bool,
        consumer: Arc<dyn MemoryConsumer>,
        handle: Arc<ConsumerHandle>,
        label: ConsumerLabel,
    ) -> Result<ConsumerId, clinker_plan::error::PipelineError> {
        let id = ConsumerId(self.next_consumer_id.fetch_add(1, Ordering::Relaxed));
        {
            let mut owners = self
                .consumer_owners
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let node = label.node.clone();
            // Bound before the consumer enters the snapshot, so its bytes are
            // charged by the time any reader can see it. A handle charges for
            // one consumer: a second binding would leave this consumer's
            // charges with the first and its unregistration releasing none of
            // them, so it registers nothing. The owner lock is held across the
            // bind, so no reader sees the binding before the owner.
            if let Err(bound_to) = handle.bind(Arc::clone(&self.admission), id, label) {
                return Err(clinker_plan::error::PipelineError::Internal {
                    op: "memory consumer registration",
                    node,
                    detail: format!(
                        "its handle already charges for consumer {}; a handle charges for one \
                         registered consumer at a time",
                        bound_to.0
                    ),
                });
            }
            if node_owned {
                owners.live.insert(id, node);
            }
            owners.handles.insert(id, handle);
        }
        self.consumers.rcu(|current| {
            let mut next = Vec::with_capacity(current.len() + 1);
            next.extend(current.iter().cloned());
            next.push((id, Arc::clone(&consumer)));
            next
        });
        Ok(id)
    }

    /// Atomically replace the wrapper stored under an existing consumer id.
    ///
    /// The ArcSwap registry moves from one complete snapshot to another, so a
    /// concurrent reader observes either the old wrapper or the replacement —
    /// never a missing id and never both wrappers. Used when a composition's
    /// transient scan materialization becomes an ordinary spill-aware body
    /// node-buffer slot without an unregister/register accounting gap.
    pub(crate) fn replace_consumer(
        &self,
        id: ConsumerId,
        consumer: Arc<dyn MemoryConsumer>,
    ) -> Option<Arc<dyn MemoryConsumer>> {
        let mut replaced = None;
        self.consumers.rcu(|current| {
            // ArcSwap may retry the closure after a concurrent writer wins the
            // compare-and-swap. Do not carry a match from an abandoned
            // snapshot into the final result.
            replaced = None;
            let mut next = Vec::with_capacity(current.len());
            for (current_id, current_consumer) in current.iter() {
                if *current_id == id {
                    replaced = Some(Arc::clone(current_consumer));
                    next.push((*current_id, Arc::clone(&consumer)));
                } else {
                    next.push((*current_id, Arc::clone(current_consumer)));
                }
            }
            next
        });
        if let Some(previous) = &replaced {
            self.consumer_owners
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .retain_peak(id, previous.as_ref());
        }
        replaced
    }

    /// Remove a previously-registered consumer from the policy
    /// registry. Returns the consumer if `id` was registered, `None`
    /// otherwise. Operators call this at teardown when their state has
    /// been fully drained and the wrapper is no longer a meaningful
    /// spill victim.
    ///
    /// The consumer's mark is folded into its node's figure first; then its
    /// handle's remaining charge is released (advancing the ledger's release
    /// epoch when nonzero), its ledger entry is removed and its handle keeps
    /// the final mark. Bytes still granted in its name stay charged until
    /// their grants release them. When the consumer is a Source (it can be
    /// paused, [`MemoryConsumer::can_back_pressure`], read once here) those
    /// bytes are the rows it read: they stay identifiable as a finished
    /// Source's until the last of them drops, so a memory report never counts
    /// them as state that cannot spill. A Source must therefore unregister
    /// here while the handle it registered with is still bound to the ledger,
    /// since only that path marks its entry. Lock order is unchanged: the
    /// owner map, then the ledger. When the walk requester names the
    /// consumer, it is cleared: the walk's later governed allocations are
    /// charged to no consumer, never to one that has left.
    ///
    /// Clones the snapshot minus the removed entry and swaps it in.
    /// The `id` lookup is a linear scan, acceptable because the
    /// registry stays small (one entry per spill-capable operator) and
    /// unregister is a rare teardown event.
    pub fn unregister_consumer(&self, id: ConsumerId) -> Option<Arc<dyn MemoryConsumer>> {
        let mut removed = None;
        self.consumers.rcu(|current| {
            removed = current
                .iter()
                .find(|(cid, _)| *cid == id)
                .map(|(_, c)| Arc::clone(c));
            current
                .iter()
                .filter(|(cid, _)| *cid != id)
                .cloned()
                .collect::<Vec<_>>()
        });
        if let Some(consumer) = &removed {
            let departure = if consumer.can_back_pressure() {
                protocol::Departure::Source
            } else {
                protocol::Departure::Other
            };
            let mut owners = self
                .consumer_owners
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            owners.retain_peak(id, consumer.as_ref());
            owners.live.remove(&id);
            if let Some(handle) = owners.handles.remove(&id) {
                handle.unbind(id, departure);
            }
            // A consumer that has left requests nothing more on the walk: the
            // rest of its arm charges no consumer. Otherwise a finished
            // Source would go on naming every later walk allocation, and
            // each would join its rows instead of the memory that cannot
            // spill.
            let _ = self.walk_requester.compare_exchange(
                u64::from(id.0),
                NO_WALK_REQUESTER,
                Ordering::Relaxed,
                Ordering::Relaxed,
            );
        }
        removed
    }

    /// The earliest-registered consumer still registered through
    /// [`Self::register_node_consumer`] for the node named `node`, if any.
    /// Takes the owner map's lock.
    pub(crate) fn first_node_consumer(&self, node: &str) -> Option<ConsumerId> {
        self.consumer_owners
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .live
            .iter()
            .filter(|(_, owner)| owner.as_str() == node)
            .map(|(id, _)| *id)
            .min_by_key(|id| id.0)
    }

    /// Number of consumers currently registered. Diagnostics surface
    /// for `--explain` and integration tests; per-consumer charges are
    /// read from the ledger under its lock.
    pub fn consumer_count(&self) -> usize {
        self.consumers.load().len()
    }

    /// Number of registered producer-side consumers that can be paused.
    /// Test-only lifecycle probe used to distinguish Source registrations
    /// from synchronous materialization reservations.
    #[cfg(test)]
    pub(crate) fn backpressureable_consumer_count(&self) -> usize {
        self.consumers
            .load()
            .iter()
            .filter(|(_, consumer)| consumer.can_back_pressure())
            .count()
    }

    /// Bytes charged to the run's one ledger now: every registered
    /// consumer's handle charge plus every live governed allocation. The same
    /// figure as [`Self::charged_bytes`]. Takes the ledger lock.
    pub fn sum_consumer_usage(&self) -> u64 {
        self.charged_bytes()
    }

    /// Highest [`Self::sum_consumer_usage`] the ledger has held this run:
    /// raised by every charge, never sampled, so it is the most memory the
    /// run held charged at one instant. The same figure as
    /// [`Self::peak_charged_bytes`]. Takes the ledger lock.
    pub fn peak_consumer_usage(&self) -> u64 {
        self.peak_charged_bytes()
    }

    /// For each node that registered state through
    /// [`Self::register_node_consumer`], the highest number of bytes any one
    /// of its consumers held charged, keyed by node name.
    ///
    /// Each consumer's mark is the ledger's, over its handle's charge plus
    /// the governed bytes granted in its name at one instant; every charge to
    /// either raises it (see [`ConsumerHandle::peak_bytes`]), and it belongs
    /// to that consumer alone, so another node's charges never raise this
    /// node's figure. A node with
    /// several consumers, at once or one after another, reports the largest
    /// single consumer's mark, not their sum. Consumers registered through
    /// [`Self::register_consumer`], and consumers whose
    /// [`MemoryConsumer::peak_charged_bytes`] is `None`, contribute nothing.
    /// Covers consumers still registered and those already unregistered;
    /// copies a small map under a lock. Read once at run completion to
    /// populate [`crate::executor::ExecutionReport::per_node_peak_charged_bytes`].
    pub fn per_node_peak_charged_bytes(&self) -> std::collections::BTreeMap<String, u64> {
        let owners = self
            .consumer_owners
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut peaks = owners.retired_peaks.clone();
        for (id, consumer) in self.consumers.load().iter() {
            if let Some(node) = owners.live.get(id)
                && let Some(peak) = consumer.peak_charged_bytes()
            {
                let entry = peaks.entry(node.clone()).or_insert(0);
                *entry = (*entry).max(peak);
            }
        }
        peaks
    }

    /// Choose which of several currently-runnable nodes to dispatch next,
    /// preferring the node whose predicted peak fits the remaining
    /// headroom under the soft limit so a run stays inside its budget
    /// instead of forcing a spill.
    ///
    /// `runnable` is the set of nodes with no unsatisfied dependencies;
    /// `hint` supplies each node's predicted bytes plus its stable
    /// topological position. The slice is borrowed read-only — the
    /// method never reorders or mutates it.
    ///
    /// Selection order (each tier breaks the previous tier's ties):
    ///
    /// 1. **Headroom fit.** Compute `remaining = soft_limit() -
    ///    sum_consumer_usage()`, clamped at `0`. A candidate "fits" when
    ///    its `predicted_peak_bytes <= remaining`. Fitting candidates are
    ///    preferred over non-fitting ones. If NONE fit, every candidate
    ///    stays eligible — the method always returns a node, never
    ///    nothing, because the executor must make progress even when the
    ///    cheapest runnable node already overflows the budget (it will
    ///    spill, which is correct behavior, not a reason to stall).
    /// 2. **Largest freed-on-complete.** Among the preferred set, pick the
    ///    node predicted to release the most memory when it drains, since
    ///    finishing it soonest reclaims the most headroom downstream.
    /// 3. **Stable index.** Remaining ties break to the lowest
    ///    `hint.stable_index(id)` — the node's position in the plan's
    ///    topological order. This is the deterministic floor: when every
    ///    candidate's `predicted_peak_bytes` is `0` (no volume estimates),
    ///    tiers 1 and 2 are all-equal, so the lowest-stable-index node
    ///    wins, which is exactly the node a plain front-to-back topo walk
    ///    would dispatch first. That is the "no-estimates == today's
    ///    order" invariant: absent statistics, scheduling order is
    ///    byte-for-byte today's order.
    ///
    /// Headroom is recomputed fresh on every call (never cached) because
    /// `sum_consumer_usage()` reads the ledger total under its mutex, and a
    /// concurrent charge, register or unregister can move it between calls
    /// — the same benign race `poll_arbitration` already tolerates.
    ///
    /// # Panics
    ///
    /// Panics if `runnable` is empty. The caller dispatches only when at
    /// least one node is runnable, so an empty set is a caller bug, not a
    /// reachable runtime state.
    pub fn next_runnable(&self, runnable: &[NodeIndex], hint: &dyn SchedulingHint) -> NodeIndex {
        assert!(
            !runnable.is_empty(),
            "next_runnable called with an empty runnable set"
        );

        let remaining_headroom = self.soft_limit().saturating_sub(self.sum_consumer_usage());

        // Rank key per candidate, smaller is better:
        //   (0 if fits else 1, -immediate_freed, -subtree_reclaim, stable_index)
        // `Reverse` on each freed term flips max-freed to a min on the sort
        // key so the whole comparison is a single ascending min over a tuple.
        // `predicted_peak_bytes == 0` (unknown) is always <= headroom, so
        // an unknown node fits — it never trips the filter and falls
        // straight through to the stable-index floor, preserving today's
        // order when no estimates exist.
        //
        // The two freed terms are ordered immediate-before-subtree on
        // purpose: a node that reclaims headroom the instant it completes
        // (a ready blocking operator) is always taken over one that only
        // unlocks an eventual reclaim (a fresh Source whose downstream
        // Aggregate will drain later). Draining the ready operator first is
        // the peak-minimizing greedy choice; the subtree term then breaks
        // ties only among candidates with equal immediate reclaim — the
        // fresh Sources of independent chains — front-loading the chain
        // whose completion frees the most. With no estimates both terms are
        // `0` for every candidate, so selection still collapses to the
        // stable-index floor.
        runnable
            .iter()
            .copied()
            .min_by_key(|&id| {
                let fits = hint.predicted_peak_bytes(id) <= remaining_headroom;
                (
                    u8::from(!fits),
                    std::cmp::Reverse(hint.predicted_freed_bytes_on_complete(id)),
                    std::cmp::Reverse(hint.predicted_subtree_reclaim_bytes(id)),
                    hint.stable_index(id),
                )
            })
            // `runnable` is non-empty (asserted above), so `min_by_key`
            // always yields a node.
            .expect("non-empty runnable set yields a selection")
    }

    /// Run one arbitration round and return the elected victim, if
    /// any. Used internally by `should_spill`. Loads the current
    /// consumer snapshot lock-free, computes the policy decision, and
    /// emits a `tracing::warn` when peak RSS and the sum of registered
    /// consumer usages disagree by more than 10% of the configured
    /// limit — useful signal that allocator overhead or fragmentation
    /// is meaningful, never a failure.
    ///
    /// Warning is suppressed when the consumer registry is empty: no
    /// pull-mode attribution means no signal to compare against and
    /// the disagreement is structurally guaranteed.
    fn poll_arbitration(&self) -> Option<ConsumerId> {
        let peak_rss = self.peak_rss.load(Ordering::Relaxed);
        let pressure = peak_rss.saturating_sub(self.soft_limit());
        let limit = self.limit.load(Ordering::Relaxed);
        // The loaded guard pins the snapshot Vec for the whole round,
        // so the elected victim's `Arc` stays alive even if a
        // concurrent unregister swaps in a new snapshot mid-round.
        let consumers = self.consumers.load();
        if consumers.is_empty() {
            return self.policy.select_victim(&[], pressure);
        }
        // A consumer a spill frees nothing from is never a spill victim; a
        // back-pressureable one stays a candidate, because electing it is
        // how `BackPressurePreferred` chooses pausing over spilling.
        let snapshot: Vec<(ConsumerId, &dyn MemoryConsumer)> = consumers
            .iter()
            .filter(|(_, consumer)| {
                consumer.can_back_pressure() || consumer.reclaimable_bytes() > 0
            })
            .map(|(id, consumer)| (*id, consumer.as_ref()))
            .collect();
        let charged_sum = self.sum_consumer_usage();
        let tenth = limit / 10;
        if tenth > 0 && peak_rss.abs_diff(charged_sum) > tenth {
            tracing::warn!(
                peak_rss = peak_rss,
                charged_sum = charged_sum,
                limit = limit,
                "memory arbitrator: RSS and pull-mode charged bytes disagree by more than 10% of limit"
            );
        }
        let victim = self.policy.select_victim(&snapshot, pressure);
        // Spill arm only. Pausing a back-pressureable producer is owned by
        // `reconcile_backpressure` (charged bytes + hysteresis), so here
        // the elected victim is asked to spill only when it is
        // non-back-pressureable. The policy may still elect a
        // back-pressureable consumer (`BackPressurePreferred` prefers one) —
        // in that case no one spills, preserving the pause-over-spill
        // posture the `pause`/`both` knobs mean, exactly as before this
        // split (the pause it used to issue here now happens in
        // `reconcile_backpressure` on the charged total, which falls as state
        // is released).
        // The action routes through the shared `&` the snapshot provides;
        // every consumer mutates through atomics behind a shared handle, so
        // no exclusive access is needed.
        if let Some(id) = victim
            && let Some((_, consumer)) = consumers.iter().find(|(cid, _)| *cid == id)
            && !consumer.can_back_pressure()
        {
            let _ = consumer.try_spill(pressure);
        }
        victim
    }

    /// Pause/resume back-pressureable producers against the bytes charged
    /// to the ledger now, with a hysteresis band — the resume controller.
    /// Runs on the walk thread inside `should_spill`'s tripped branch. It
    /// only pauses and resumes; it never spills.
    ///
    /// - Above the soft limit: pause the first back-pressureable consumer
    ///   the walk is NOT currently draining. Skipping an `is_active`
    ///   consumer is load-bearing: pausing the Source feeding the `recv()`
    ///   the single-threaded walk is blocked on would starve that `recv()`
    ///   and deadlock. First-registered order matches the single-victim
    ///   pause `BackPressurePreferred` has always applied.
    /// - Below the resume watermark: resume every paused back-pressureable
    ///   consumer (Fluent Bit / NiFi resume once downstream drains below the
    ///   low watermark).
    /// - In the dead zone `[resume_limit, soft_limit]`: no state change, so
    ///   a single admit/discharge swing cannot cross both thresholds and
    ///   thrash pause/resume every poll.
    ///
    /// Reads the charged bytes, never a reading of the process's memory:
    /// the charged total falls as state is released, which a resume
    /// decision needs, and it moves only with what the run itself holds, so
    /// memory the process holds for other reasons never pauses a Source.
    /// The spill arm (`poll_arbitration`) keeps its peak-based trip —
    /// spilling is monotone-safe and never deadlocks. Iterates the small
    /// lock-free consumer snapshot and mutates only shared atomics, so it
    /// stays cheap inside the already-guarded tripped branch.
    ///
    /// A no-op under a non-pausing policy (`spill` / bare `Priority`), so a
    /// `spill`-knob run never parks a producer — its pressure is shed
    /// entirely through `poll_arbitration`'s spill arm.
    pub(crate) fn reconcile_backpressure(&self) {
        if !self.policy.prefers_backpressure() {
            return;
        }
        let cur = self.charged_bytes();
        let soft = self.soft_limit();
        let consumers = self.consumers.load();
        if cur > soft {
            for (_, consumer) in consumers.iter() {
                if consumer.can_back_pressure() && !consumer.is_active() {
                    consumer.pause();
                    break;
                }
            }
        } else if cur < self.resume_limit() {
            for (_, consumer) in consumers.iter() {
                if consumer.can_back_pressure() && consumer.is_paused() {
                    consumer.resume();
                }
            }
        }
    }
}

/// Shared oracle for the disk-spill-cap (E320) overflow surface, so every
/// spill site that charges files against the arbitrator's disk quota proves
/// the identical invariants against one assertion.
///
/// Given the `Result` a spill call returned, the arbitrator it charged, and
/// the configured spill root it wrote into, this checks that:
/// - the error carries the [`PipelineError::SpillCapExceeded`] shape naming
///   the spilling operator, with a positive `attempted` flush size and a
///   `current` total past the `cap` (kept distinct from an out-of-memory
///   E310);
/// - the error's `current` mirrors the arbitrator's own
///   `cumulative_spill_bytes`, which exceeds the cap and is attributed to the
///   operator's node in the per-stage breakdown that `--explain` reads back;
/// - the abort reclaims the overflowing flush's temp file, leaving no spill
///   file orphaned under the configured spill root.
#[cfg(test)]
pub(crate) fn assert_spill_cap_overflow(
    result: Result<(), clinker_plan::error::PipelineError>,
    arbitrator: &MemoryArbitrator,
    expected_node: &str,
    expected_cap: u64,
    spill_root: &std::path::Path,
) {
    use clinker_plan::error::PipelineError;

    let err = result.expect_err("a flush past the disk cap must abort the run");
    let PipelineError::SpillCapExceeded {
        node,
        cap,
        attempted,
        current,
    } = &err
    else {
        panic!("disk-cap overflow must surface SpillCapExceeded; got {err:?}");
    };
    assert_eq!(
        node, expected_node,
        "the aborting error names the spilling operator"
    );
    assert_eq!(
        *cap, expected_cap,
        "the reported cap equals the configured quota"
    );
    assert!(
        *attempted > 0,
        "the overflowing flush reports its on-disk byte size"
    );
    assert!(
        *current > *cap,
        "cumulative spilled ({current}) must exceed the cap ({cap})"
    );

    assert_eq!(
        *current,
        arbitrator.cumulative_spill_bytes(),
        "the error's current mirrors the arbitrator's cumulative total"
    );
    assert!(
        arbitrator.cumulative_spill_bytes() > expected_cap,
        "the arbitrator's cumulative total reflects the overflowing flush"
    );
    assert!(
        arbitrator
            .per_stage_spill_bytes()
            .get(expected_node)
            .is_some_and(|&bytes| bytes > 0),
        "the overflowing flush is charged to the spilling operator's stage"
    );

    let leaked = std::fs::read_dir(spill_root)
        .expect("the configured spill root is readable")
        .count();
    assert_eq!(
        leaked, 0,
        "the disk-cap abort leaves no spill file orphaned under the spill root"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pause_signal_fast_path_when_not_paused() {
        let signal = PauseSignal::new();
        assert!(!signal.is_paused());
        // Should return immediately without acquiring the mutex.
        signal.wait_while_paused();
    }

    #[test]
    fn pause_signal_blocks_until_resume() {
        let signal = Arc::new(PauseSignal::new());
        signal.pause();
        assert!(signal.is_paused());

        let producer = signal.clone();
        let handle = std::thread::spawn(move || {
            // Block until the main thread calls resume.
            producer.wait_while_paused();
        });

        // Wait briefly to ensure the producer has parked on the Condvar.
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!handle.is_finished(), "producer should still be parked");

        signal.resume();
        // Producer should wake within reasonable time and finish.
        handle.join().expect("producer thread should join cleanly");
        assert!(!signal.is_paused());
    }

    #[test]
    fn pause_signal_resume_between_check_and_park_still_wakes_the_waiter() {
        // Hold the waiter's window open: the flag has been read as paused
        // under the mutex, but the waiter has not yet parked on the
        // condvar. A resume that lands in this window must still wake it.
        let signal = Arc::new(PauseSignal::new());
        signal.pause();
        let guard = signal.mu.lock().unwrap();
        assert!(signal.is_paused());

        let (resumed_tx, resumed_rx) = std::sync::mpsc::channel();
        let resumer = {
            let signal = signal.clone();
            std::thread::spawn(move || {
                signal.resume();
                let _ = resumed_tx.send(());
            })
        };
        // A resume that bypasses the mutex returns while this thread still
        // holds it, so its notification has fired before the park below.
        // A resume that takes the mutex cannot return yet; the timeout
        // lets this thread go on to park and release it.
        let _ = resumed_rx.recv_timeout(std::time::Duration::from_secs(1));

        // Park without re-checking the flag first, exactly as the waiter
        // does once it has seen `paused`.
        let (guard, wait) = signal
            .cv
            .wait_timeout(guard, std::time::Duration::from_secs(2))
            .unwrap();
        assert!(
            !wait.timed_out(),
            "a resume between the waiter's check and its park was lost"
        );
        drop(guard);
        resumer.join().expect("resumer thread should join cleanly");
        assert!(!signal.is_paused());
    }

    #[test]
    fn consumer_handle_pause_routes_through_pause_signal() {
        let handle = ConsumerHandle::new();
        assert!(!handle.is_paused());
        handle.pause();
        assert!(handle.is_paused());
        handle.resume();
        assert!(!handle.is_paused());
    }

    /// RSS measurement must return a real positive figure on every
    /// first-class target — Linux, macOS, and Windows — all of which CI now
    /// executes. A regression to `None` or `0` in any platform FFI path
    /// fails this test on that platform's runner rather than passing
    /// vacuously. The whole `fn` is gated to the supported targets so an
    /// unsupported-target build (where `rss_bytes()` is `None` by design)
    /// excludes the test at compile time instead of early-returning out of
    /// the body — a `cfg` gate, never a mid-body skip.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn test_rss_bytes_returns_some() {
        let rss = rss_bytes();
        assert!(
            rss.is_some(),
            "rss_bytes() must return Some on a first-class target"
        );
        assert!(rss.unwrap() > 0, "RSS must be positive for a live process");
    }

    /// A 64 MiB touched allocation must never lower this process's reported
    /// memory on any first-class target. The samples run in an isolated child
    /// because RSS is process-global and sibling tests can free more memory
    /// than this probe commits between its two reads.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn test_rss_bytes_increases_after_alloc() {
        run_isolated(
            "pipeline::memory::tests::test_rss_bytes_increases_after_alloc",
            || {
                let before =
                    rss_bytes().expect("rss_bytes() must be readable on a first-class target");
                // Allocate 64 MiB and touch every page so the pages are resident.
                // A delta threshold is intentionally avoided because platform
                // allocators and resident-set accounting need not expose every
                // committed byte immediately.
                let mut big_vec: Vec<u8> = vec![0u8; 64 * 1024 * 1024];
                let page = 4096;
                let mut i = 0;
                while i < big_vec.len() {
                    big_vec[i] = 1;
                    i += page;
                }
                std::hint::black_box(&big_vec);
                let after =
                    rss_bytes().expect("rss_bytes() must be readable on a first-class target");
                assert!(
                    after >= before,
                    "a 64 MiB touched allocation must not lower process RSS, got before={before} after={after}"
                );
            },
        );
    }

    /// `peak_rss_bytes()` reports a monotonic high-water mark that never
    /// decreases, so a touched 64 MiB allocation can only raise it.
    ///
    /// Unlike the `phys_footprint` / `PrivateUsage` probes — which read a
    /// *current* figure a sibling thread's `free()` can lower between two
    /// samples, forcing the `run_isolated` subprocess harness (issue #394) —
    /// `VmHWM` / `PeakWorkingSetSize` / `ri_lifetime_max_phys_footprint` are
    /// lifetime watermarks: they only rise. A `peak_after >= peak_before`
    /// assertion is therefore inherently immune to sibling churn and needs
    /// no process isolation. Gated to the first-class targets where
    /// `peak_rss_bytes()` is defined.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn peak_rss_bytes_is_a_monotonic_high_water_mark() {
        let before =
            peak_rss_bytes().expect("peak_rss_bytes() must be readable on a first-class target");
        assert!(before > 0, "peak RSS must be positive for a live process");

        // On Linux the high-water mark must be on the same order as the
        // current RSS — a cheap catch for a dropped `* 1024`, which would
        // make `peak_rss_bytes` ~1024x smaller than `rss_bytes`. The exact
        // `>= current` relation does NOT hold instant-to-instant: `VmHWM`
        // here comes from `/proc/self/status` while `rss_bytes` reads
        // `/proc/self/statm` (resident pages x page size), and the two
        // kernel sources can disagree by a few pages at a sample boundary.
        // Asserting `peak >= current / 2` tolerates that skew while still
        // failing a 1024x unit error by a wide margin.
        #[cfg(target_os = "linux")]
        {
            let current = rss_bytes().expect("rss_bytes() must be readable on Linux");
            assert!(
                before >= current / 2,
                "peak RSS ({before}) must be on the order of current RSS ({current}); \
                 a peak ~1024x smaller signals a missing kB->bytes conversion"
            );
        }

        let buf = touch_pages(64 * 1024 * 1024);
        let after =
            peak_rss_bytes().expect("peak_rss_bytes() must be readable on a first-class target");
        assert!(
            after >= before,
            "a high-water mark can only rise; before={before} after={after}"
        );
        drop(buf);
    }

    /// Touch every page of a heap buffer so the pages are committed and
    /// resident, then keep the buffer alive across the read. Returns the
    /// buffer so the caller controls its drop point.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    fn touch_pages(bytes: usize) -> Vec<u8> {
        let mut v: Vec<u8> = vec![0u8; bytes];
        let page = 4096;
        let mut i = 0;
        while i < v.len() {
            v[i] = 1;
            i += page;
        }
        std::hint::black_box(&v);
        v
    }

    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    use crate::test_support::run_isolated;

    /// On macOS, `rss_bytes()` reports `phys_footprint`, which rises when a
    /// large allocation is touched. A delta-threshold assertion would flake
    /// under harness churn (a sibling test thread can free more than this
    /// probe commits between samples), so the direction-of-change check is
    /// `after_alloc >= before` — a touched 64 MiB allocation never lowers
    /// the footprint.
    ///
    /// The probe runs in a child process via [`run_isolated`] so the two
    /// samples bracket only its own allocation: `phys_footprint` is
    /// process-global, and concurrent test threads freeing memory between
    /// the samples would otherwise flake the assertion (issue #394). Runs on
    /// the macOS CI runner.
    #[cfg(target_os = "macos")]
    #[test]
    fn macos_phys_footprint_rises_after_touched_alloc() {
        run_isolated(
            "pipeline::memory::tests::macos_phys_footprint_rises_after_touched_alloc",
            || {
                let before = rss_bytes().expect("phys_footprint must be readable on macOS");
                assert!(
                    before > 0,
                    "phys_footprint must be positive for a live process"
                );
                let buf = touch_pages(64 * 1024 * 1024);
                let after_alloc = rss_bytes().expect("phys_footprint must be readable on macOS");
                assert!(
                    after_alloc >= before,
                    "a touched 64 MiB allocation must not lower phys_footprint, \
                     before={before} after_alloc={after_alloc}"
                );
                drop(buf);
            },
        );
    }

    /// On Windows, `rss_bytes()` reports `PrivateUsage` (commit charge).
    /// Committing and touching a large private allocation raises commit
    /// charge; freeing it lowers commit charge — unlike `WorkingSetSize`,
    /// which the memory manager can trim independently of the allocation's
    /// lifetime. The assertion checks `after_alloc >= before` (commit
    /// charge never drops on a fresh touched allocation) and
    /// `after_free <= after_alloc` (releasing committed pages cannot raise
    /// commit charge).
    ///
    /// The probe runs in a child process via [`run_isolated`] so the three
    /// samples bracket only its own allocation and free: `PrivateUsage` is
    /// process-global, and concurrent test threads committing or freeing
    /// memory between the samples would otherwise flake the assertions
    /// (issue #394). Runs on the Windows CI runner.
    #[cfg(target_os = "windows")]
    #[test]
    fn windows_private_usage_tracks_commit_charge() {
        run_isolated(
            "pipeline::memory::tests::windows_private_usage_tracks_commit_charge",
            || {
                let before = rss_bytes().expect("PrivateUsage must be readable on Windows");
                assert!(
                    before > 0,
                    "PrivateUsage must be positive for a live process"
                );
                let buf = touch_pages(64 * 1024 * 1024);
                let after_alloc = rss_bytes().expect("PrivateUsage must be readable on Windows");
                assert!(
                    after_alloc >= before,
                    "a touched 64 MiB private allocation must raise commit charge, \
                     before={before} after_alloc={after_alloc}"
                );
                drop(buf);
                let after_free = rss_bytes().expect("PrivateUsage must be readable on Windows");
                assert!(
                    after_free <= after_alloc,
                    "freeing committed pages must not raise commit charge, \
                     after_alloc={after_alloc} after_free={after_free}"
                );
            },
        );
    }

    /// This test samples `rss_bytes()` as `baseline`, then
    /// each `reject_unsatisfiable_budget` call is handed a fresh `rss_bytes()`
    /// reading as `baseline_rss` and the test asserts `baseline_rss >= baseline`. Both
    /// reads are of the process-global *current* RSS, so a sibling test
    /// thread freeing memory between them lowers RSS and trips the
    /// assertion under the multi-threaded harness — the same churn that
    /// flakes the `phys_footprint` / `PrivateUsage` probes (issue #394).
    /// Running it as the sole test in a child process via [`run_isolated`]
    /// removes the sibling churn, so the two reads are stable and the
    /// assertion holds without weakening it.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn reject_unsatisfiable_budget_pins_both_policies() {
        run_isolated(
            "pipeline::memory::tests::reject_unsatisfiable_budget_pins_both_policies",
            || {
                use clinker_plan::config::BackpressureKnob;
                use clinker_plan::error::PipelineError;

                // No baseline to compare against → cannot judge; never rejects.
                let Some(baseline) = rss_bytes() else {
                    assert!(
                        reject_unsatisfiable_budget(1, BackpressureKnob::Pause, rss_bytes())
                            .is_ok()
                    );
                    return;
                };

                // A 1-byte budget is below baseline RSS. Under the producer-pausing
                // policies (pause/both) it would deadlock, so it is rejected at
                // startup with the configured limit and the measured baseline.
                for knob in [BackpressureKnob::Pause, BackpressureKnob::Both] {
                    match reject_unsatisfiable_budget(1, knob, rss_bytes()) {
                        Err(PipelineError::UnsatisfiableMemoryBudget {
                            limit,
                            baseline_rss,
                        }) => {
                            assert_eq!(limit, 1);
                            assert!(baseline_rss >= baseline, "baseline must be the live RSS");
                        }
                        other => {
                            panic!(
                                "pausing policy must reject a sub-baseline budget; got {other:?}"
                            )
                        }
                    }
                }

                // Under spill the same sub-baseline budget never pauses, so it is
                // NOT rejected — it spills/aborts via the runtime admission path.
                assert!(
                    reject_unsatisfiable_budget(1, BackpressureKnob::Spill, rss_bytes()).is_ok(),
                    "spill policy must not reject a sub-baseline budget at startup"
                );

                // A budget well above baseline is satisfiable under every policy.
                let generous = baseline.saturating_mul(4).max(512 * 1024 * 1024);
                for knob in [
                    BackpressureKnob::Pause,
                    BackpressureKnob::Both,
                    BackpressureKnob::Spill,
                ] {
                    assert!(
                        reject_unsatisfiable_budget(generous, knob, rss_bytes()).is_ok(),
                        "a budget above baseline must be satisfiable under {knob:?}"
                    );
                }
            },
        );
    }

    /// Pins that the startup gate accepts a budget in the soft-pressure band
    /// `[baseline_rss, baseline_rss / DEFAULT_SPILL_THRESHOLD)` — above the
    /// process baseline yet low enough to open past the soft threshold — under
    /// the producer-pausing policies (`pause` and `both`). Guards against a
    /// future edit re-introducing soft-band rejection: a soft-limit comparison
    /// would reject the whole band, so a mid-band probe catches that. See
    /// [`reject_unsatisfiable_budget`] for why a band budget is satisfiable and
    /// deliberately admitted. `spill` short-circuits before the band comparison
    /// (non-pausing policies never reach it), so its non-rejection is pinned by
    /// the sibling `reject_unsatisfiable_budget_pins_both_policies` test rather
    /// than looped here.
    ///
    /// Runs in a child process via [`run_isolated`] so no sibling test thread
    /// churns process-global RSS between the reads. Each gate call is handed a
    /// fresh `rss_bytes()` reading as its baseline, so the probe is built to
    /// survive that re-read rather than assume it equals an earlier sample:
    ///
    /// - The budget is derived from a baseline sampled immediately before each
    ///   gate call, holding the sample-to-re-sample window to a single
    ///   function call so live RSS cannot creep past the probe within it.
    /// - The probe sits at the MIDDLE of the band — the
    ///   `baseline / DEFAULT_SPILL_THRESHOLD` ceiling folded halfway back to
    ///   baseline (~12.5% above baseline at the 0.80 default). That symmetric
    ///   headroom absorbs page-level drift in both directions: it stays above
    ///   baseline for the accept side and below the ceiling for the in-band
    ///   requirement, so residual drift cannot flip the probe onto the reject
    ///   side of the strict `<`.
    /// - A bounded retry re-samples a fresh baseline and re-probes on the rare
    ///   read where RSS pages in between the sample and the gate's re-read.
    ///   Every attempt re-derives the probe from its own baseline, so a
    ///   genuine soft-band rejection (which rejects a mid-band budget against
    ///   any baseline) still fails all of them — the retry tolerates timing
    ///   jitter without weakening the guard.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn reject_unsatisfiable_budget_accepts_soft_pressure_band() {
        run_isolated(
            "pipeline::memory::tests::reject_unsatisfiable_budget_accepts_soft_pressure_band",
            || {
                use clinker_plan::config::BackpressureKnob;
                use clinker_plan::config::utils::DEFAULT_SPILL_THRESHOLD;

                // Warm the RSS-read path before probing: `rss_bytes()` reads
                // `/proc/self/statm` into a fresh String, and the first such
                // reads can fault in allocator pages that nudge process RSS
                // upward. Exercising the path up front pages that machinery in,
                // so the gate call's re-read faults nothing new relative to
                // the sample each probe is built from. `None` → the gate is
                // skipped on this platform; there is no band to pin.
                for _ in 0..256 {
                    if rss_bytes().is_none() {
                        return;
                    }
                }

                // Proactive pressure begins at `limit * DEFAULT_SPILL_THRESHOLD`,
                // so a process whose baseline RSS is `b` opens above the soft
                // threshold for any budget in the half-open band
                // `[b, ceil(b / DEFAULT_SPILL_THRESHOLD))`: at or above baseline
                // (so the hard gate accepts it) yet under the ceiling (so a
                // soft-limit comparison — the rejected direction this guards
                // against — would reject it). Because each gate call re-samples RSS
                // itself, the budget is derived from a baseline read immediately
                // before each call and placed at the middle of the band, with a
                // bounded retry to re-sample if RSS still crept past it. Every
                // attempt re-derives the probe, so a real soft-band rejection
                // fails all of them and the guard holds.
                for knob in [BackpressureKnob::Pause, BackpressureKnob::Both] {
                    let mut accepted = false;
                    let mut last = String::new();
                    for _ in 0..8 {
                        let baseline = match rss_bytes() {
                            Some(x) => x,
                            None => return,
                        };
                        let band_ceiling =
                            (baseline as f64 / DEFAULT_SPILL_THRESHOLD).ceil() as u64;
                        let mid_band = baseline + (band_ceiling - baseline) / 2;
                        assert!(
                            baseline < mid_band && mid_band < band_ceiling,
                            "mid-band probe must sit strictly inside \
                             [{baseline}, {band_ceiling}): mid={mid_band}"
                        );
                        if reject_unsatisfiable_budget(mid_band, knob, rss_bytes()).is_ok() {
                            accepted = true;
                            break;
                        }
                        last = format!(
                            "limit={mid_band}, baseline={baseline}, band_ceiling={band_ceiling}"
                        );
                    }
                    assert!(
                        accepted,
                        "a soft-pressure-band budget ({last}) must be accepted under {knob:?}: \
                         the startup gate is hard-limit-only and must not reject the soft band"
                    );
                }
            },
        );
    }

    #[test]
    fn should_spill_trips_on_charged_bytes_without_rss() {
        // RSS-independent backstop. A 100 GiB hard limit puts the soft
        // threshold (80 GiB) far above any real test-process RSS, so the
        // RSS arm of `should_spill` can never trip — whatever `observe()`
        // samples stays below the soft limit. That isolates the
        // charged-byte arm: it is the faithful Linux proxy for a platform
        // where `rss_bytes()` returns `None` (there the RSS arm is also
        // permanently below-threshold, just for a different reason). A
        // registered consumer holding more than the soft limit must trip
        // the gate through that arm alone.
        let arbitrator = MemoryArbitrator::with_policy(
            100 * 1024 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(NoOpPolicy),
        );
        let soft = arbitrator.soft_limit();
        assert!(!arbitrator.should_spill(), "empty registry must not trip");
        // Whatever RSS `observe()` just sampled is below the soft limit, so
        // only the charged-byte arm can be responsible for any trip below.
        assert!(
            arbitrator.peak_rss().is_none_or(|rss| rss < soft),
            "test invariant: real RSS must stay under the soft limit so the RSS arm is inert"
        );
        register_charged(&arbitrator, Arc::new(MockConsumer::new(soft + 1, 0, 0)));
        assert!(
            arbitrator.should_spill(),
            "charged bytes over the soft limit must trip should_spill via the RSS-independent arm"
        );
    }

    #[test]
    fn should_abort_trips_on_charged_bytes_without_rss() {
        // Same RSS-independent backstop for the hard-abort gate; the 100
        // GiB hard limit keeps the RSS arm inert (see the sibling
        // should_spill test for why this isolates the charged-byte arm).
        let arbitrator = MemoryArbitrator::with_policy(
            100 * 1024 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(NoOpPolicy),
        );
        let hard = arbitrator.hard_limit();
        assert!(!arbitrator.should_abort(), "empty registry must not abort");
        assert!(
            arbitrator.peak_rss().is_none_or(|rss| rss < hard),
            "test invariant: real RSS must stay under the hard limit so the RSS arm is inert"
        );
        register_charged(&arbitrator, Arc::new(MockConsumer::new(hard + 1, 0, 0)));
        assert!(
            arbitrator.should_abort(),
            "charged bytes over the hard limit must trip should_abort via the RSS-independent arm"
        );
    }

    #[test]
    fn should_spill_self_trips_on_charged_bytes_without_rss() {
        // The streaming-stage variant carries the same backstop so a
        // streaming batch still spills itself when RSS is unavailable. The
        // 100 GiB limit keeps the RSS arm inert.
        let arbitrator = MemoryArbitrator::with_policy(
            100 * 1024 * 1024 * 1024,
            0.80,
            0.70,
            Box::new(NoOpPolicy),
        );
        let soft = arbitrator.soft_limit();
        assert!(!arbitrator.should_spill_self());
        assert!(
            arbitrator.peak_rss().is_none_or(|rss| rss < soft),
            "test invariant: real RSS must stay under the soft limit so the RSS arm is inert"
        );
        register_charged(&arbitrator, Arc::new(MockConsumer::new(soft + 1, 0, 0)));
        assert!(arbitrator.should_spill_self());
    }

    /// Below-threshold behavior: `should_spill` must stay false with no
    /// consumers registered when the budget sits above the process footprint.
    /// The RSS arm reads the REAL process RSS, so the fixture budget must
    /// exceed the whole parallel test harness's peak — a 512 MiB budget's
    /// 410 MiB soft threshold proved reachable by the workspace test binary
    /// on CI runners. 8 GiB keeps the premise true on every first-class
    /// runner; pinning the comparison independent of ambient RSS needs an
    /// injectable RSS source instead of a bigger constant.
    /// Gated to the supported targets so the assertion runs unconditionally
    /// on each runner.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn test_memory_arbitrator_below_threshold() {
        let arbitrator =
            MemoryArbitrator::with_policy(8 * 1024 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        assert!(!arbitrator.should_spill());
    }

    /// Above-threshold behavior: a 1 MiB budget is below any live process's
    /// reported memory on every first-class target, so the RSS arm of
    /// `should_spill` must trip. Gated to the supported targets so the
    /// assertion runs unconditionally on each runner.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn test_memory_arbitrator_above_threshold() {
        let arbitrator =
            MemoryArbitrator::with_policy(1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        assert!(arbitrator.should_spill());
    }

    /// `observe()` must seed and non-decreasingly raise `peak_rss` on
    /// every first-class target. Gated to the supported targets so the
    /// assertions run unconditionally on each runner instead of
    /// early-returning when RSS is unavailable.
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    #[test]
    fn test_memory_arbitrator_peak_rss_tracked() {
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.observe();
        assert!(
            arbitrator.peak_rss().is_some(),
            "peak_rss must be set after observe() on a first-class target"
        );
        let first_peak = arbitrator.peak_rss().unwrap();
        arbitrator.observe();
        // Peak must be non-decreasing
        assert!(arbitrator.peak_rss().unwrap() >= first_peak);
    }

    #[test]
    fn test_parse_memory_limit_default_512mb() {
        let limit = clinker_plan::config::utils::parse_memory_limit_bytes(None)
            .unwrap_or(clinker_plan::config::utils::DEFAULT_MEMORY_LIMIT_BYTES);
        let arbitrator = MemoryArbitrator::with_policy(limit, 0.80, 0.70, Box::new(NoOpPolicy));
        assert_eq!(arbitrator.limit(), 512 * 1024 * 1024);
        assert!((arbitrator.spill_threshold_pct() - 0.80).abs() < f64::EPSILON);
    }

    #[test]
    fn test_max_spill_bytes_default_unlimited() {
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        assert_eq!(arbitrator.max_spill_bytes(), u64::MAX);
        assert_eq!(arbitrator.cumulative_spill_bytes(), 0);
    }

    #[test]
    fn test_record_spill_bytes_under_quota() {
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.set_max_spill_bytes(1024).unwrap();
        assert!(!arbitrator.record_spill_bytes("sort", 256));
        assert_eq!(arbitrator.cumulative_spill_bytes(), 256);
        assert!(!arbitrator.record_spill_bytes("sort", 512));
        assert_eq!(arbitrator.cumulative_spill_bytes(), 768);
    }

    #[test]
    fn test_record_spill_bytes_overflows_quota() {
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.set_max_spill_bytes(1024).unwrap();
        assert!(!arbitrator.record_spill_bytes("sort", 1024));
        assert!(arbitrator.record_spill_bytes("sort", 1));
        assert_eq!(arbitrator.cumulative_spill_bytes(), 1025);
    }

    #[test]
    fn test_try_reserve_spill_bytes_rejects_without_mutation() {
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.set_max_spill_bytes(1024).unwrap();
        assert!(!arbitrator.try_reserve_spill_bytes("sort", 768));
        assert_eq!(arbitrator.cumulative_spill_bytes(), 768);
        assert!(arbitrator.try_reserve_spill_bytes("sort", 257));
        assert_eq!(arbitrator.cumulative_spill_bytes(), 768);
        assert_eq!(arbitrator.per_stage_spill_bytes().get("sort"), Some(&768));
        assert_eq!(
            arbitrator.per_stage_spill_bytes_written().get("sort"),
            Some(&768)
        );
        assert!(!arbitrator.try_reserve_spill_bytes("sort", 256));
        assert_eq!(arbitrator.cumulative_spill_bytes(), 1024);
    }

    #[test]
    fn test_record_spill_bytes_saturates_on_overflow() {
        // Saturating-add on a u64 counter: even an absurdly large
        // accumulation cannot wrap below the configured quota and
        // silently disable the gate.
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.set_max_spill_bytes(1024).unwrap();
        arbitrator
            .cumulative_spill_bytes
            .store(u64::MAX - 10, Ordering::Relaxed);
        assert!(arbitrator.record_spill_bytes("sort", 100));
        assert_eq!(arbitrator.cumulative_spill_bytes(), u64::MAX);
    }

    #[test]
    fn test_record_spill_bytes_attributes_per_stage() {
        // Two stages spill; the per-stage breakdown keeps their totals
        // distinct and the cumulative total equals their sum.
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.record_spill_bytes("sort_by_amount", 256);
        arbitrator.record_spill_bytes("dept_totals", 512);
        arbitrator.record_spill_bytes("sort_by_amount", 128);
        let per_stage = arbitrator.per_stage_spill_bytes();
        assert_eq!(per_stage.get("sort_by_amount"), Some(&384));
        assert_eq!(per_stage.get("dept_totals"), Some(&512));
        assert_eq!(
            per_stage.values().sum::<u64>(),
            arbitrator.cumulative_spill_bytes(),
            "the per-stage totals must sum to the pipeline-wide cumulative total"
        );
    }

    #[test]
    fn test_release_spill_bytes_tracks_current_on_disk() {
        // Charge two runs, then release one (as the cascade does when it unlinks
        // a consumed run): the cumulative total and the stage entry both drop by
        // the released bytes, so the counter reflects what is still on disk.
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.record_spill_bytes("merge", 1000);
        arbitrator.record_spill_bytes("merge", 400);
        assert_eq!(arbitrator.cumulative_spill_bytes(), 1400);
        arbitrator.release_spill_bytes("merge", 1000);
        assert_eq!(arbitrator.cumulative_spill_bytes(), 400);
        assert_eq!(
            arbitrator.per_stage_spill_bytes().get("merge"),
            Some(&400),
            "the stage entry drops with the pipeline-wide total"
        );
    }

    #[test]
    fn spill_bytes_written_is_not_lowered_by_a_release() {
        // A sort writes two runs, merges them and unlinks both inputs: the
        // on-disk figures fall back to zero, but the written figures keep every
        // byte each stage wrote, so a finished run still shows it spilled.
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.record_spill_bytes("sort_by_amount", 1000);
        arbitrator.record_spill_bytes("sort_by_amount", 400);
        arbitrator.record_spill_bytes("dept_totals", 64);
        arbitrator.release_spill_bytes("sort_by_amount", 1400);
        arbitrator.release_spill_bytes("dept_totals", 64);
        assert_eq!(arbitrator.cumulative_spill_bytes(), 0);
        assert_eq!(
            arbitrator.per_stage_spill_bytes().get("sort_by_amount"),
            Some(&0)
        );
        let written = arbitrator.per_stage_spill_bytes_written();
        assert_eq!(written.get("sort_by_amount"), Some(&1400));
        assert_eq!(written.get("dept_totals"), Some(&64));
        assert_eq!(written.len(), 2, "only stages that wrote appear");
        // A release for a stage that never wrote adds no entry.
        arbitrator.release_spill_bytes("never_spilled", 10);
        assert!(
            !arbitrator
                .per_stage_spill_bytes_written()
                .contains_key("never_spilled")
        );
    }

    #[test]
    fn consumer_handle_peak_rises_on_every_charge_and_survives_a_discharge() {
        let handle = ConsumerHandle::new();
        assert_eq!(handle.peak_bytes(), 0);
        handle.set_bytes(10);
        handle.add_bytes(30);
        assert_eq!(handle.peak_bytes(), 40);
        handle.sub_bytes(35);
        handle.set_bytes(5);
        assert_eq!(handle.bytes(), 5);
        assert_eq!(
            handle.peak_bytes(),
            40,
            "a discharge or a lower absolute set never lowers the mark"
        );
        handle.add_bytes(50);
        assert_eq!(handle.peak_bytes(), 55);
    }

    /// A handle charges for one registered consumer at a time. Registering a
    /// second consumer through a handle still bound to the first is an
    /// internal error that registers nothing: the second consumer never
    /// enters the registry or the node attribution, and the handle's charge
    /// stays the first consumer's, released when that one leaves.
    #[test]
    fn registering_a_second_consumer_through_a_bound_handle_is_an_internal_error() {
        use crate::pipeline::arena::ArenaConsumer;
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        let handle = ConsumerHandle::new();
        let first = arbitrator
            .register_node_consumer(
                Arc::new(ArenaConsumer::new(handle.clone())),
                handle.clone(),
                test_label("first"),
            )
            .expect("a fresh handle registers");
        handle.set_bytes(4_096);
        let registered_before = arbitrator.consumers.load().len();

        let second = arbitrator.register_node_consumer(
            Arc::new(ArenaConsumer::new(handle.clone())),
            handle.clone(),
            test_label("second"),
        );

        match second {
            Err(clinker_plan::error::PipelineError::Internal { node, detail, .. }) => {
                assert_eq!(node, "second", "the error names the refused consumer");
                assert!(
                    detail.contains("one registered consumer at a time"),
                    "the error names the invariant: {detail}"
                );
            }
            other => panic!("a second binding of one handle must be refused: {other:?}"),
        }
        assert_eq!(
            arbitrator.consumers.load().len(),
            registered_before,
            "the refused consumer never enters the registry"
        );
        assert!(
            !arbitrator
                .per_node_peak_charged_bytes()
                .contains_key("second"),
            "the refused consumer is attributed to no node"
        );
        assert_eq!(arbitrator.charged_bytes(), 4_096);
        handle.set_bytes(0);
        arbitrator.unregister_consumer(first);
        handle.set_bytes(1_024);
        assert_eq!(
            arbitrator.charged_bytes(),
            0,
            "the handle was the first consumer's alone, so it charges nothing once that one leaves"
        );
    }

    #[test]
    fn node_peak_is_each_nodes_own_high_water_mark() {
        use crate::pipeline::arena::ArenaConsumer;
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));

        // Two nodes hold state at the same time; each node's mark is its own
        // consumer's, never the sum across nodes.
        let small = ConsumerHandle::new();
        let large = ConsumerHandle::new();
        let small_id = arbitrator
            .register_node_consumer(
                Arc::new(ArenaConsumer::new(small.clone())),
                small.clone(),
                test_label("sort_by_amount"),
            )
            .expect("a fresh handle registers");
        let large_id = arbitrator
            .register_node_consumer(
                Arc::new(ArenaConsumer::new(large.clone())),
                large.clone(),
                test_label("dept_totals"),
            )
            .expect("a fresh handle registers");
        small.set_bytes(100);
        large.set_bytes(900);
        small.set_bytes(20);

        // A consumer no node owns is charged but attributed to no node.
        let run_scoped = ConsumerHandle::new();
        run_scoped.set_bytes(5_000);
        let run_scoped_id = arbitrator
            .register_consumer(
                Arc::new(ArenaConsumer::new(run_scoped.clone())),
                run_scoped.clone(),
                test_label("run"),
            )
            .expect("a fresh handle registers");

        let peaks = arbitrator.per_node_peak_charged_bytes();
        assert_eq!(peaks.get("sort_by_amount"), Some(&100));
        assert_eq!(peaks.get("dept_totals"), Some(&900));
        assert_eq!(peaks.len(), 2, "the run-scoped consumer has no node entry");

        // Unregistering keeps the mark: a node that already finished still
        // reports what it held.
        large.set_bytes(0);
        arbitrator.unregister_consumer(large_id);
        assert_eq!(
            arbitrator.per_node_peak_charged_bytes().get("dept_totals"),
            Some(&900)
        );

        // A node that registers again later reports the larger of its two
        // consumers' marks, not their sum.
        let again = ConsumerHandle::new();
        let again_id = arbitrator
            .register_node_consumer(
                Arc::new(ArenaConsumer::new(again.clone())),
                again.clone(),
                test_label("dept_totals"),
            )
            .expect("a fresh handle registers");
        again.set_bytes(300);
        assert_eq!(
            arbitrator.per_node_peak_charged_bytes().get("dept_totals"),
            Some(&900)
        );
        again.set_bytes(1_200);
        assert_eq!(
            arbitrator.per_node_peak_charged_bytes().get("dept_totals"),
            Some(&1_200)
        );

        // Replacing a node's wrapper keeps its attribution.
        let replacement = ConsumerHandle::new();
        replacement.set_bytes(150);
        assert!(
            arbitrator
                .replace_consumer(small_id, Arc::new(ArenaConsumer::new(replacement)))
                .is_some()
        );
        assert_eq!(
            arbitrator
                .per_node_peak_charged_bytes()
                .get("sort_by_amount"),
            Some(&150)
        );
        arbitrator.unregister_consumer(small_id);
        arbitrator.unregister_consumer(again_id);
        arbitrator.unregister_consumer(run_scoped_id);
        let peaks = arbitrator.per_node_peak_charged_bytes();
        assert_eq!(peaks.get("sort_by_amount"), Some(&150));
        assert_eq!(peaks.get("dept_totals"), Some(&1_200));
        assert_eq!(peaks.len(), 2);
    }

    #[test]
    fn test_release_spill_bytes_saturates_at_zero() {
        // Releasing more than was charged (a run whose bytes were not charged to
        // this node) floors at zero rather than wrapping the counter under other
        // stages' live charges.
        let arbitrator =
            MemoryArbitrator::with_policy(512 * 1024 * 1024, 0.80, 0.70, Box::new(NoOpPolicy));
        arbitrator.record_spill_bytes("a", 200);
        arbitrator.record_spill_bytes("b", 300);
        arbitrator.release_spill_bytes("a", 10_000);
        assert_eq!(
            arbitrator.per_stage_spill_bytes().get("a"),
            Some(&0),
            "an over-release floors the stage entry at zero"
        );
        assert_eq!(
            arbitrator.cumulative_spill_bytes(),
            300,
            "an over-release for one stage cannot consume another stage's live charge"
        );
    }

    /// A label for a test registration, naming `node`.
    fn test_label(node: &str) -> ConsumerLabel {
        ConsumerLabel {
            node: node.to_string(),
            surface: clinker_plan::runtime_error::MemorySurface::GroupState,
        }
    }

    /// Register `consumer` run-scoped through a fresh handle already charged
    /// with the bytes the consumer reports, so the charge it applies is the
    /// figure it reports.
    fn register_charged(
        arbitrator: &MemoryArbitrator,
        consumer: Arc<dyn MemoryConsumer>,
    ) -> ConsumerId {
        let handle = ConsumerHandle::new();
        handle.set_bytes(consumer.current_usage());
        arbitrator
            .register_consumer(consumer, handle, test_label("test"))
            .expect("a fresh handle registers")
    }

    /// Minimal `MemoryConsumer` used to exercise the trait surface
    /// from inside the crate. Mirrors the production wrappers' interior
    /// mutability — `usage` and `paused` live behind atomics so the
    /// `&self` trait methods can mutate them without exclusive access.
    struct MockConsumer {
        usage: AtomicU64,
        priority: i32,
        paused: AtomicBool,
        spill_response: u64,
    }

    impl MockConsumer {
        fn new(usage: u64, priority: i32, spill_response: u64) -> Self {
            Self {
                usage: AtomicU64::new(usage),
                priority,
                paused: AtomicBool::new(false),
                spill_response,
            }
        }

        fn is_paused(&self) -> bool {
            self.paused.load(Ordering::Acquire)
        }
    }

    impl MemoryConsumer for MockConsumer {
        fn current_usage(&self) -> u64 {
            self.usage.load(Ordering::Acquire)
        }
        fn spill_priority(&self) -> i32 {
            self.priority
        }
        fn try_spill(&self, target_bytes: u64) -> Result<u64, ConsumerSpillError> {
            let freed = self.spill_response.min(target_bytes);
            self.usage.fetch_sub(
                freed.min(self.usage.load(Ordering::Acquire)),
                Ordering::AcqRel,
            );
            if freed == target_bytes {
                Ok(freed)
            } else {
                Err(ConsumerSpillError::BelowTarget {
                    target: target_bytes,
                    freed,
                })
            }
        }
        fn can_back_pressure(&self) -> bool {
            true
        }
        fn pause(&self) {
            self.paused.store(true, Ordering::Release);
        }
        fn resume(&self) {
            self.paused.store(false, Ordering::Release);
        }
    }

    /// Reclaimable, non-back-pressureable consumer that records whether the
    /// arbitrator's spill arm reached it. Mirrors a grace-hash / aggregate
    /// slot: it spills on demand and can never be paused, so it is the shape
    /// `poll_arbitration` acts on.
    struct ReclaimableMock {
        usage: u64,
        priority: i32,
        spilled: AtomicBool,
    }

    impl ReclaimableMock {
        fn new(usage: u64, priority: i32) -> Self {
            Self {
                usage,
                priority,
                spilled: AtomicBool::new(false),
            }
        }
        fn was_spilled(&self) -> bool {
            self.spilled.load(Ordering::Acquire)
        }
    }

    impl MemoryConsumer for ReclaimableMock {
        fn current_usage(&self) -> u64 {
            self.usage
        }
        fn spill_priority(&self) -> i32 {
            self.priority
        }
        fn try_spill(&self, target_bytes: u64) -> Result<u64, ConsumerSpillError> {
            self.spilled.store(true, Ordering::Release);
            Ok(target_bytes)
        }
        fn can_back_pressure(&self) -> bool {
            false
        }
    }

    #[test]
    fn test_noop_policy_select_victim_returns_none_empty() {
        let policy = NoOpPolicy;
        assert!(policy.select_victim(&[], 0).is_none());
        assert!(policy.select_victim(&[], 4096).is_none());
    }

    #[test]
    fn test_noop_policy_select_victim_returns_none_with_candidates() {
        let policy = NoOpPolicy;
        let consumer = MockConsumer::new(4096, 0, 4096);
        let id = ConsumerId(0);
        let consumer_ref: &dyn MemoryConsumer = &consumer;
        assert!(policy.select_victim(&[(id, consumer_ref)], 1024).is_none());
        // Touch every other trait method so the mock is fully exercised.
        assert_eq!(consumer.current_usage(), 4096);
        assert_eq!(consumer.spill_priority(), 0);
        assert!(consumer.can_back_pressure());
        consumer.pause();
        assert!(consumer.is_paused());
        consumer.resume();
        assert!(!consumer.is_paused());
        assert!(consumer.try_spill(4096).is_ok());
        let short = MockConsumer::new(1024, 10, 100);
        assert!(matches!(
            short.try_spill(500),
            Err(ConsumerSpillError::BelowTarget {
                target: 500,
                freed: 100
            })
        ));
    }

    #[test]
    fn test_with_policy_installs_chosen_policy() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        // poll_arbitration is private — exercise it through the
        // public `should_spill` path with a deliberately tiny
        // limit so the soft-threshold gate trips.
        arbitrator.set_limit(1).unwrap();
        arbitrator.set_peak_rss_for_test(100);
        // NoOpPolicy yields no victim, so should_spill still returns
        // true (RSS-based) and no consumer state changes.
        assert!(arbitrator.should_spill());
        assert_eq!(arbitrator.consumer_count(), 0);
        assert_eq!(arbitrator.policy().policy_name(), "NoOp");
    }

    #[test]
    fn test_register_consumer_assigns_monotonic_ids() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        let id_a = register_charged(&arbitrator, Arc::new(MockConsumer::new(10, 0, 0)));
        let id_b = register_charged(&arbitrator, Arc::new(MockConsumer::new(20, 0, 0)));
        let id_c = register_charged(&arbitrator, Arc::new(MockConsumer::new(30, 0, 0)));
        assert_ne!(id_a, id_b);
        assert_ne!(id_b, id_c);
        assert_ne!(id_a, id_c);
        assert_eq!(arbitrator.consumer_count(), 3);
    }

    #[test]
    fn test_unregister_consumer_returns_removed() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        let id = register_charged(&arbitrator, Arc::new(MockConsumer::new(100, 0, 0)));
        assert_eq!(arbitrator.consumer_count(), 1);
        let removed = arbitrator.unregister_consumer(id);
        assert!(removed.is_some());
        assert_eq!(arbitrator.consumer_count(), 0);
        // Second unregister with the same id returns None — stale ids
        // are not silently re-bound to a later registration.
        assert!(arbitrator.unregister_consumer(id).is_none());
    }

    #[test]
    fn replace_consumer_preserves_registry_cardinality_and_updates_usage() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        let handle = ConsumerHandle::new();
        handle.set_bytes(100);
        let id = arbitrator
            .register_consumer(
                Arc::new(MockConsumer::new(100, 40, 0)),
                handle.clone(),
                test_label("test"),
            )
            .expect("a fresh handle registers");
        assert_eq!(arbitrator.consumer_count(), 1);
        assert_eq!(arbitrator.sum_consumer_usage(), 100);

        let replaced = arbitrator.replace_consumer(id, Arc::new(MockConsumer::new(250, 0, 0)));
        handle.set_bytes(250);
        assert!(replaced.is_some());
        assert_eq!(arbitrator.consumer_count(), 1);
        assert_eq!(arbitrator.sum_consumer_usage(), 250);
        assert!(arbitrator.unregister_consumer(id).is_some());
        assert_eq!(arbitrator.consumer_count(), 0);
    }

    #[test]
    fn replace_consumer_missing_id_leaves_registry_unchanged() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        let id = register_charged(&arbitrator, Arc::new(MockConsumer::new(100, 40, 0)));
        let missing = ConsumerId(id.0 + 1);

        assert!(
            arbitrator
                .replace_consumer(missing, Arc::new(MockConsumer::new(250, 0, 0)))
                .is_none()
        );
        assert_eq!(arbitrator.consumer_count(), 1);
        assert_eq!(arbitrator.sum_consumer_usage(), 100);
    }

    #[test]
    fn test_sum_consumer_usage_aggregates_registered() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        assert_eq!(arbitrator.sum_consumer_usage(), 0);
        register_charged(&arbitrator, Arc::new(MockConsumer::new(1024, 0, 0)));
        register_charged(&arbitrator, Arc::new(MockConsumer::new(4096, 0, 0)));
        register_charged(&arbitrator, Arc::new(MockConsumer::new(100, 0, 0)));
        assert_eq!(arbitrator.sum_consumer_usage(), 1024 + 4096 + 100);
    }

    #[test]
    fn arena_consumer_contributes_to_sum_and_silences_disagreement_warning() {
        use crate::pipeline::arena::ArenaConsumer;

        // A window arena holding ~8 MiB. The arbitrator's RSS reflects
        // exactly that allocation (idealized — no harness slack).
        const ARENA_BYTES: u64 = 8 * 1024 * 1024;
        // 100 GiB hard limit so real-process RSS cannot push peak_rss
        // above the test-seeded value via `observe()`'s `fetch_max`.
        let arbitrator = MemoryArbitrator::with_policy(
            100 * 1024 * 1024 * 1024,
            0.50,
            0.40,
            Box::new(NoOpPolicy),
        );
        arbitrator.set_peak_rss_for_test(ARENA_BYTES);

        // Before registration the arena contributes nothing, so the
        // pull-mode picture disagrees with RSS by the full arena size —
        // exactly the false-positive the registration closes.
        assert_eq!(arbitrator.sum_consumer_usage(), 0);
        let tenth = arbitrator.limit() / 10;
        assert!(
            ARENA_BYTES.abs_diff(arbitrator.sum_consumer_usage()) <= tenth,
            "sanity: 8 MiB is within 10% of a 100 GiB limit even unregistered"
        );

        // Register the arena exactly as `finalize_node_rooted_windows`
        // does: a fresh handle seeded to the arena's measured bytes.
        let handle = ConsumerHandle::new();
        handle.set_bytes(ARENA_BYTES);
        let id = arbitrator
            .register_consumer(
                Arc::new(ArenaConsumer::new(handle.clone())),
                handle.clone(),
                test_label("rolling"),
            )
            .expect("a fresh handle registers");

        // Attribution: the arena's bytes now flow through pull-mode.
        assert_eq!(arbitrator.sum_consumer_usage(), ARENA_BYTES);
        assert_eq!(arbitrator.consumer_count(), 1);

        // Disagreement-warning silence: the charged sum reaches parity
        // with peak RSS, so `peak_rss.abs_diff(charged_sum)` is zero —
        // far under the 10%-of-limit threshold `poll_arbitration` warns
        // on. The arena is the only sizable in-memory state.
        let charged_sum = arbitrator.sum_consumer_usage();
        let peak_rss = arbitrator.peak_rss().unwrap();
        assert_eq!(
            peak_rss.abs_diff(charged_sum),
            0,
            "registered arena makes charged bytes match RSS — no disagreement"
        );

        // Teardown leaves the registry empty (the executor's top-scope
        // and body-scope drains unregister exactly this way).
        arbitrator.unregister_consumer(id);
        assert_eq!(arbitrator.consumer_count(), 0);
        assert_eq!(arbitrator.sum_consumer_usage(), 0);
    }

    #[test]
    fn arena_consumer_ranks_last_among_spill_victims() {
        use crate::pipeline::arena::ArenaConsumer;

        // A non-actionable arena (can't pause, can't free) must never be
        // preferred over a spillable consumer. Under `Priority`, lower
        // spill_priority wins; the arena's `i32::MAX - 1` sits behind a
        // grace-hash-shaped consumer at priority 10, so the policy elects
        // the spillable. `should_spill` drives the round and `poll_arbitration`
        // asks the elected (non-back-pressureable) victim to spill — the
        // observable proof it (not the arena) was elected. `Priority` never
        // pauses, so `reconcile_backpressure` is a no-op here.
        // 100 GiB hard limit so real-process RSS cannot push peak_rss
        // above the test-seeded value via `observe()`'s `fetch_max`.
        let arbitrator =
            MemoryArbitrator::with_policy(100 * 1024 * 1024 * 1024, 0.50, 0.40, Box::new(Priority));
        let arena_handle = ConsumerHandle::new();
        arena_handle.set_bytes(512 * 1024 * 1024);
        // The arena is far larger than the spillable; only the priority
        // ordering keeps it from being elected, which is the point.
        arbitrator
            .register_consumer(
                Arc::new(ArenaConsumer::new(arena_handle.clone())),
                arena_handle,
                test_label("rolling"),
            )
            .expect("a fresh handle registers");
        let spillable = Arc::new(ReclaimableMock::new(1024, 10));
        register_charged(&arbitrator, spillable.clone());

        arbitrator.set_peak_rss_for_test(75 * 1024 * 1024 * 1024);
        assert!(arbitrator.should_spill());
        assert!(
            spillable.was_spilled(),
            "Priority must elect the spillable consumer, never the non-actionable arena"
        );
    }

    #[test]
    fn test_consumer_ids_are_never_reused_after_unregister() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        let id_a = register_charged(&arbitrator, Arc::new(MockConsumer::new(1, 0, 0)));
        arbitrator.unregister_consumer(id_a);
        let id_b = register_charged(&arbitrator, Arc::new(MockConsumer::new(1, 0, 0)));
        // Monotonic allocator: even after unregister, the next id is
        // strictly above the previous one — stale ConsumerId references
        // cannot collide with a later registration.
        assert_ne!(id_a, id_b);
    }

    #[test]
    fn test_register_then_unregister_leaves_empty_snapshot() {
        let arbitrator = MemoryArbitrator::with_policy(u64::MAX, 0.80, 0.70, Box::new(NoOpPolicy));
        let id = register_charged(&arbitrator, Arc::new(MockConsumer::new(512, 0, 0)));
        assert_eq!(arbitrator.consumer_count(), 1);
        assert_eq!(arbitrator.sum_consumer_usage(), 512);
        let removed = arbitrator.unregister_consumer(id);
        assert!(removed.is_some());
        // The copy-on-write swap leaves an empty Vec behind, not a
        // tombstoned slot: both the count and the pull-mode sum read
        // zero from the fresh snapshot.
        assert_eq!(arbitrator.consumer_count(), 0);
        assert_eq!(arbitrator.sum_consumer_usage(), 0);
    }

    #[test]
    fn test_concurrent_register_during_read_never_tears_snapshot() {
        use std::sync::Barrier;
        use std::thread;

        // A reader thread hammers `sum_consumer_usage` while a writer
        // thread registers fresh consumers. The copy-on-write snapshot
        // guarantees each read observes one complete immutable Vec —
        // never a Vec mid-mutation — so every observed sum is a multiple
        // of the per-consumer usage and no read panics on a torn entry.
        const PER_CONSUMER: u64 = 1024;
        const WRITES: usize = 64;

        let arbitrator = Arc::new(MemoryArbitrator::with_policy(
            u64::MAX,
            0.80,
            0.70,
            Box::new(NoOpPolicy),
        ));
        let start = Arc::new(Barrier::new(2));

        let reader = {
            let arbitrator = Arc::clone(&arbitrator);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                for _ in 0..10_000 {
                    let sum = arbitrator.sum_consumer_usage();
                    // A torn read would surface as a sum that is not an
                    // exact multiple of the per-consumer charge.
                    assert_eq!(sum % PER_CONSUMER, 0);
                }
            })
        };

        let writer = {
            let arbitrator = Arc::clone(&arbitrator);
            let start = Arc::clone(&start);
            thread::spawn(move || {
                start.wait();
                for _ in 0..WRITES {
                    register_charged(&arbitrator, Arc::new(MockConsumer::new(PER_CONSUMER, 0, 0)));
                }
            })
        };

        reader.join().unwrap();
        writer.join().unwrap();
        assert_eq!(arbitrator.consumer_count(), WRITES);
        assert_eq!(
            arbitrator.sum_consumer_usage(),
            PER_CONSUMER * WRITES as u64
        );
    }

    /// Operator that intentionally does NOT override the default
    /// `pause` / `resume` trait bodies — exercises the default no-op
    /// implementations added alongside register_consumer.
    struct DefaultPauseConsumer {
        usage: u64,
    }
    impl MemoryConsumer for DefaultPauseConsumer {
        fn current_usage(&self) -> u64 {
            self.usage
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
        // No pause / resume override — defaults must compile and be
        // callable without panic.
    }

    #[test]
    fn test_consumer_handle_set_add_sub_bytes_round_trip() {
        let h = ConsumerHandle::new();
        assert_eq!(h.bytes(), 0);
        h.set_bytes(1024);
        assert_eq!(h.bytes(), 1024);
        h.add_bytes(512);
        assert_eq!(h.bytes(), 1536);
        h.sub_bytes(256);
        assert_eq!(h.bytes(), 1280);
        // Saturating-sub: discharge past zero clamps to zero, never
        // wraps to a huge positive value that would silently disable
        // downstream pressure gates.
        h.sub_bytes(9999);
        assert_eq!(h.bytes(), 0);
    }

    #[test]
    fn test_consumer_handle_saturating_add_clamps_at_u64_max() {
        let h = ConsumerHandle::new();
        h.set_bytes(u64::MAX - 10);
        h.add_bytes(100);
        // Saturates at u64::MAX rather than wrapping below the limit.
        assert_eq!(h.bytes(), u64::MAX);
    }

    #[test]
    fn test_consumer_handle_request_and_take_spill_round_trip() {
        let h = ConsumerHandle::new();
        assert!(!h.take_spill_request());
        h.request_spill();
        // First `take` after a `request` sees `true`.
        assert!(h.take_spill_request());
        // Subsequent `take` calls without a fresh `request` see `false`.
        assert!(!h.take_spill_request());
    }

    #[test]
    fn test_consumer_handle_pause_resume_round_trip() {
        let h = ConsumerHandle::new();
        assert!(!h.is_paused());
        h.pause();
        assert!(h.is_paused());
        h.resume();
        assert!(!h.is_paused());
    }

    #[test]
    fn test_default_pause_resume_are_callable_noops() {
        let consumer = DefaultPauseConsumer { usage: 42 };
        // Both default bodies are no-ops; they must not panic and
        // must leave the consumer's observable state unchanged.
        consumer.pause();
        assert_eq!(consumer.current_usage(), 42);
        consumer.resume();
        assert_eq!(consumer.current_usage(), 42);
    }

    #[test]
    fn test_largest_first_picks_largest() {
        let small = MockConsumer::new(10, 0, 0);
        let big = MockConsumer::new(50, 0, 0);
        let mid = MockConsumer::new(30, 0, 0);
        let consumers: Vec<(ConsumerId, &dyn MemoryConsumer)> = vec![
            (ConsumerId(0), &small),
            (ConsumerId(1), &big),
            (ConsumerId(2), &mid),
        ];
        let policy = LargestFirst;
        assert_eq!(policy.select_victim(&consumers, 100), Some(ConsumerId(1)));
        assert_eq!(policy.policy_name(), "LargestFirst");
    }

    #[test]
    fn test_largest_first_ties_broken_by_slice_order() {
        let a = MockConsumer::new(100, 0, 0);
        let b = MockConsumer::new(100, 0, 0);
        let consumers: Vec<(ConsumerId, &dyn MemoryConsumer)> =
            vec![(ConsumerId(0), &a), (ConsumerId(1), &b)];
        // `max_by_key` returns the last equally-maximum element; the
        // policy inherits that contract. The arbitrator's snapshot
        // preserves registration order, so insertion order isn't
        // load-bearing here — what matters is the selection is
        // deterministic given a fixed input slice.
        assert_eq!(
            LargestFirst.select_victim(&consumers, 0),
            Some(ConsumerId(1))
        );
    }

    #[test]
    fn test_largest_first_empty_returns_none() {
        assert!(LargestFirst.select_victim(&[], 1024).is_none());
    }

    #[test]
    fn test_priority_picks_lowest_priority_value() {
        let high = MockConsumer::new(100, 10, 0);
        let low = MockConsumer::new(100, 1, 0);
        let mid = MockConsumer::new(100, 5, 0);
        let consumers: Vec<(ConsumerId, &dyn MemoryConsumer)> = vec![
            (ConsumerId(0), &high),
            (ConsumerId(1), &low),
            (ConsumerId(2), &mid),
        ];
        assert_eq!(Priority.select_victim(&consumers, 0), Some(ConsumerId(1)));
        assert_eq!(Priority.policy_name(), "Priority");
    }

    #[test]
    fn test_priority_ties_broken_by_usage_largest_first() {
        let small = MockConsumer::new(10, 5, 0);
        let big = MockConsumer::new(90, 5, 0);
        let consumers: Vec<(ConsumerId, &dyn MemoryConsumer)> =
            vec![(ConsumerId(0), &small), (ConsumerId(1), &big)];
        assert_eq!(Priority.select_victim(&consumers, 0), Some(ConsumerId(1)));
    }

    #[test]
    fn test_priority_empty_returns_none() {
        assert!(Priority.select_victim(&[], 1024).is_none());
    }

    /// Consumer whose `can_back_pressure()` returns false. Used to
    /// confirm `BackPressurePreferred` falls back to the wrapped
    /// policy when no consumer can be paused.
    struct UnpausableConsumer {
        usage: u64,
        priority: i32,
    }
    impl MemoryConsumer for UnpausableConsumer {
        fn current_usage(&self) -> u64 {
            self.usage
        }
        fn spill_priority(&self) -> i32 {
            self.priority
        }
        fn try_spill(&self, _: u64) -> Result<u64, ConsumerSpillError> {
            Ok(0)
        }
        fn can_back_pressure(&self) -> bool {
            false
        }
        fn pause(&self) {}
        fn resume(&self) {}
    }

    #[test]
    fn test_back_pressure_preferred_picks_back_pressureable() {
        let unpausable = UnpausableConsumer {
            usage: 1000,
            priority: 0,
        };
        // MockConsumer.can_back_pressure() returns true.
        let pausable = MockConsumer::new(10, 99, 0);
        let consumers: Vec<(ConsumerId, &dyn MemoryConsumer)> =
            vec![(ConsumerId(0), &unpausable), (ConsumerId(1), &pausable)];
        let policy = BackPressurePreferred::wrapping(Priority);
        // Even though `unpausable` would win on Priority (priority 0 < 99),
        // the back-pressureable consumer is preferred.
        assert_eq!(policy.select_victim(&consumers, 0), Some(ConsumerId(1)));
    }

    #[test]
    fn test_back_pressure_preferred_falls_back_when_none() {
        let a = UnpausableConsumer {
            usage: 100,
            priority: 10,
        };
        let b = UnpausableConsumer {
            usage: 100,
            priority: 1,
        };
        let consumers: Vec<(ConsumerId, &dyn MemoryConsumer)> =
            vec![(ConsumerId(0), &a), (ConsumerId(1), &b)];
        let policy = BackPressurePreferred::wrapping(Priority);
        // No back-pressureable consumer → delegate to Priority, which
        // picks the lower priority value (b, id 1).
        assert_eq!(policy.select_victim(&consumers, 0), Some(ConsumerId(1)));
    }

    #[test]
    fn test_back_pressure_preferred_empty_returns_none() {
        let policy = BackPressurePreferred::wrapping(Priority);
        assert!(policy.select_victim(&[], 0).is_none());
    }

    #[test]
    fn test_default_policy_name_is_composed() {
        let policy = MemoryArbitrator::default_policy();
        assert_eq!(policy.policy_name(), "BackPressurePreferred -> Priority");
    }

    #[test]
    fn test_back_pressure_preferred_wrapping_largest_first_name() {
        let policy = BackPressurePreferred::wrapping(LargestFirst);
        assert_eq!(
            policy.policy_name(),
            "BackPressurePreferred -> LargestFirst"
        );
    }

    #[test]
    fn test_consumer_spill_error_displays_io_and_below_target() {
        let io = ConsumerSpillError::Io(std::io::Error::other("disk full"));
        assert!(format!("{io}").contains("disk full"));
        let short = ConsumerSpillError::BelowTarget {
            target: 1024,
            freed: 256,
        };
        let msg = format!("{short}");
        assert!(msg.contains("256"));
        assert!(msg.contains("1024"));
    }

    /// In-memory [`SchedulingHint`] for the `next_runnable` gate tests.
    /// Each `NodeIndex` maps to `(predicted_peak, predicted_freed,
    /// predicted_subtree_reclaim, stable_index)`. An index absent from the
    /// map answers `(0, 0, 0, usize::MAX)`, mirroring how the production
    /// `ExecutionPlanDag` impl treats a node missing from `node_properties`
    /// / `topo_order`.
    struct MockHint {
        entries: std::collections::HashMap<NodeIndex, (u64, u64, u64, usize)>,
    }

    impl MockHint {
        fn new(entries: &[(NodeIndex, u64, u64, u64, usize)]) -> Self {
            Self {
                entries: entries
                    .iter()
                    .map(|&(id, peak, freed, subtree, idx)| (id, (peak, freed, subtree, idx)))
                    .collect(),
            }
        }
    }

    impl SchedulingHint for MockHint {
        fn predicted_peak_bytes(&self, id: NodeIndex) -> u64 {
            self.entries.get(&id).map(|&(p, _, _, _)| p).unwrap_or(0)
        }
        fn predicted_freed_bytes_on_complete(&self, id: NodeIndex) -> u64 {
            self.entries.get(&id).map(|&(_, f, _, _)| f).unwrap_or(0)
        }
        fn predicted_subtree_reclaim_bytes(&self, id: NodeIndex) -> u64 {
            self.entries.get(&id).map(|&(_, _, s, _)| s).unwrap_or(0)
        }
        fn stable_index(&self, id: NodeIndex) -> usize {
            self.entries
                .get(&id)
                .map(|&(_, _, _, s)| s)
                .unwrap_or(usize::MAX)
        }
    }

    /// Arbitrator whose soft limit is exactly `soft` bytes (hard limit
    /// `soft / 0.80`) and whose current consumer usage is exactly `used`
    /// bytes, so `next_runnable`'s remaining headroom is `soft - used`.
    /// `NoOpPolicy` because `next_runnable` never consults the
    /// arbitration policy.
    fn arbitrator_with_headroom(soft: u64, used: u64) -> MemoryArbitrator {
        // soft_limit() = limit * 0.80, so set limit = soft / 0.80.
        let limit = (soft as f64 / 0.80) as u64;
        let arb = MemoryArbitrator::with_policy(limit, 0.80, 0.70, Box::new(NoOpPolicy));
        assert_eq!(arb.soft_limit(), soft, "soft limit setup");
        if used > 0 {
            register_charged(&arb, Arc::new(MockConsumer::new(used, 0, 0)));
        }
        assert_eq!(arb.sum_consumer_usage(), used, "usage setup");
        arb
    }

    #[test]
    fn next_runnable_prefers_headroom_fit_over_larger_freed() {
        // Soft limit 800, 300 already used => remaining headroom 500.
        let arb = arbitrator_with_headroom(800, 300);
        let fits = NodeIndex::new(0);
        let overflows = NodeIndex::new(1);
        // `overflows` would free far more, but its peak (600) exceeds the
        // 500 headroom; `fits` (peak 400) fits. Tier 1 must win over the
        // tier-2 freed-bytes pull.
        let hint = MockHint::new(&[(fits, 400, 0, 0, 0), (overflows, 600, 10_000, 0, 1)]);
        let chosen = arb.next_runnable(&[fits, overflows], &hint);
        assert_eq!(chosen, fits, "fitting node must beat a non-fitting one");
        // Order-independent: same result when the slice lists them reversed.
        let chosen_rev = arb.next_runnable(&[overflows, fits], &hint);
        assert_eq!(chosen_rev, fits);
    }

    #[test]
    fn next_runnable_breaks_fit_tie_by_largest_freed() {
        // Remaining headroom 500; both candidates fit (peaks 100 / 200).
        let arb = arbitrator_with_headroom(800, 300);
        let small_freed = NodeIndex::new(0);
        let big_freed = NodeIndex::new(1);
        let hint = MockHint::new(&[(small_freed, 100, 50, 0, 0), (big_freed, 200, 400, 0, 1)]);
        let chosen = arb.next_runnable(&[small_freed, big_freed], &hint);
        assert_eq!(
            chosen, big_freed,
            "among fitting candidates, the larger freed-on-complete wins"
        );
        let chosen_rev = arb.next_runnable(&[big_freed, small_freed], &hint);
        assert_eq!(chosen_rev, big_freed);
    }

    #[test]
    fn next_runnable_breaks_freed_tie_by_larger_subtree_reclaim() {
        // Remaining headroom 500; both candidates fit and free nothing the
        // instant they complete (immediate freed 0 — the shape of two fresh
        // Sources feeding independent blocking chains). Only the downstream
        // subtree reclaim distinguishes them: the candidate whose chain
        // unlocks the larger eventual reclaim must win, so the scheduler
        // front-loads the heavier chain.
        let arb = arbitrator_with_headroom(800, 300);
        let light_chain_src = NodeIndex::new(0);
        let heavy_chain_src = NodeIndex::new(1);
        // light has the LOWER stable index, so a subtree-blind selection
        // would take it; the heavier subtree reclaim must override that.
        let hint = MockHint::new(&[
            (light_chain_src, 100, 0, 1_000, 0),
            (heavy_chain_src, 200, 0, 9_000, 1),
        ]);
        let chosen = arb.next_runnable(&[light_chain_src, heavy_chain_src], &hint);
        assert_eq!(
            chosen, heavy_chain_src,
            "with equal immediate freed, the larger downstream subtree reclaim wins, \
             front-loading the heavier independent chain even though it sorts later"
        );
        let chosen_rev = arb.next_runnable(&[heavy_chain_src, light_chain_src], &hint);
        assert_eq!(chosen_rev, heavy_chain_src);
    }

    #[test]
    fn next_runnable_prefers_immediate_freed_over_larger_subtree_reclaim() {
        // A ready blocking operator (immediate freed > 0) competes against a
        // fresh Source whose chain unlocks a far larger eventual reclaim
        // (subtree reclaim 50_000, immediate 0). Draining the ready operator
        // reclaims headroom NOW, which is the peak-minimizing choice; the
        // larger-but-eventual subtree reclaim must not pull selection toward
        // the fresh Source. This is the tier ordering that keeps the
        // "drain a ready aggregate before charging the next source" behavior
        // intact once subtree reclaim is propagated up to Sources.
        let arb = arbitrator_with_headroom(800, 300);
        let ready_blocking = NodeIndex::new(0);
        let fresh_source = NodeIndex::new(1);
        let hint = MockHint::new(&[
            (ready_blocking, 100, 400, 400, 0),
            (fresh_source, 200, 0, 50_000, 1),
        ]);
        let chosen = arb.next_runnable(&[ready_blocking, fresh_source], &hint);
        assert_eq!(
            chosen, ready_blocking,
            "immediate freed (drain-now reclaim) must outrank a larger eventual subtree reclaim"
        );
        let chosen_rev = arb.next_runnable(&[fresh_source, ready_blocking], &hint);
        assert_eq!(chosen_rev, ready_blocking);
    }

    #[test]
    fn next_runnable_breaks_remaining_tie_by_stable_index() {
        // Remaining headroom 500; all three fit and free the same amount,
        // so only the stable index distinguishes them.
        let arb = arbitrator_with_headroom(800, 300);
        let low = NodeIndex::new(7);
        let mid = NodeIndex::new(3);
        let high = NodeIndex::new(5);
        // stable_index ordering (low=2, mid=4, high=9) is deliberately
        // unrelated to the NodeIndex values, proving the tiebreak keys off
        // the hint's stable index (topo position) and not the raw index.
        let hint = MockHint::new(&[
            (low, 100, 200, 0, 2),
            (mid, 100, 200, 0, 4),
            (high, 100, 200, 0, 9),
        ]);
        let chosen = arb.next_runnable(&[high, mid, low], &hint);
        assert_eq!(
            chosen, low,
            "equal fit + equal freed must break to the lowest stable index"
        );
        // Slice order does not change the answer.
        let chosen_alt = arb.next_runnable(&[low, mid, high], &hint);
        assert_eq!(chosen_alt, low);
    }

    #[test]
    fn next_runnable_all_zero_estimates_returns_lowest_stable_index() {
        // No volume estimates: every candidate predicts peak 0 / freed 0.
        // The method must reproduce today's lowest-index / topo order
        // exactly — the load-bearing "no statistics == unchanged behavior"
        // invariant. Headroom value is irrelevant because peak 0 always
        // fits; use a tight headroom to prove it.
        let arb = arbitrator_with_headroom(800, 790);
        let a = NodeIndex::new(11);
        let b = NodeIndex::new(2);
        let c = NodeIndex::new(8);
        // stable_index = topo position; a is first (0), c second (1),
        // b last (2).
        let hint = MockHint::new(&[(a, 0, 0, 0, 0), (c, 0, 0, 0, 1), (b, 0, 0, 0, 2)]);
        // Pass the slice in an order that does NOT match topo position to
        // prove the result is the lowest stable index, not the first slot.
        let chosen = arb.next_runnable(&[b, c, a], &hint);
        assert_eq!(
            chosen, a,
            "with all-zero estimates the lowest stable index (topo position 0) wins"
        );
        let chosen_again = arb.next_runnable(&[c, a, b], &hint);
        assert_eq!(chosen_again, a, "selection is independent of slice order");
    }

    #[test]
    fn reconcile_backpressure_hysteresis_band_bounds_transitions() {
        use crate::executor::source_stream::SourceConsumer;
        // hard 100 GiB, spill 0.50 (soft = 50 GiB), resume 0.40
        // (resume_limit = 40 GiB). A single registered Source drives current
        // pressure through the `sum_consumer_usage` arm of
        // `current_pressure()`; real RSS stays far below 40 GiB, so the band
        // is exercised deterministically. `reconcile_backpressure` is driven
        // directly so the dead-zone branch (called, no state change) is
        // reached even though `should_spill` would not trip inside the band.
        let gib = 1024u64 * 1024 * 1024;
        let arb = MemoryArbitrator::with_policy(
            100 * gib,
            0.50,
            0.40,
            Box::new(BackPressurePreferred::wrapping(Priority)),
        );
        let handle = ConsumerHandle::new();
        arb.register_consumer(
            Arc::new(SourceConsumer::new(handle.clone())),
            handle.clone(),
            test_label("orders"),
        )
        .expect("a fresh handle registers");

        // Above soft: pause. Repeated polls stay paused (single victim,
        // idempotent) — no per-poll thrash.
        handle.set_bytes(60 * gib);
        for _ in 0..8 {
            arb.reconcile_backpressure();
            assert!(
                handle.is_paused(),
                "current > soft must pause and stay paused"
            );
        }
        // Dead zone [resume_limit, soft] = [40, 50] GiB: reconcile is a no-op,
        // so the pause state is unchanged.
        handle.set_bytes(45 * gib);
        for _ in 0..8 {
            arb.reconcile_backpressure();
            assert!(handle.is_paused(), "dead zone must not resume");
        }
        // Below resume_limit: resume. Repeated polls stay resumed.
        handle.set_bytes(30 * gib);
        for _ in 0..8 {
            arb.reconcile_backpressure();
            assert!(!handle.is_paused(), "current < resume_limit must resume");
        }
        // Dead zone approached from below: no re-pause.
        handle.set_bytes(45 * gib);
        for _ in 0..8 {
            arb.reconcile_backpressure();
            assert!(!handle.is_paused(), "dead zone must not re-pause");
        }
        // Re-crossing soft: re-pause. The pause/resume state only ever
        // changes at a threshold crossing, never per poll within a band.
        handle.set_bytes(60 * gib);
        arb.reconcile_backpressure();
        assert!(handle.is_paused(), "re-crossing soft must re-pause");
    }

    #[test]
    fn sources_pause_on_charged_bytes_without_the_poll() {
        use crate::executor::node_buffer::NodeBufferConsumer;
        use crate::executor::source_stream::SourceConsumer;
        // A 1 MiB limit: the test process's own memory is far above it, so a
        // decision read from the process's memory would pause at once. The
        // resume controller decides on charged bytes alone.
        let mib = 1024u64 * 1024;
        let arb = MemoryArbitrator::with_policy(
            mib,
            0.80,
            0.70,
            Box::new(BackPressurePreferred::wrapping(Priority)),
        );
        assert!(
            rss_bytes().is_none_or(|rss| rss > 4 * mib),
            "the premise: the process holds far more than the limit"
        );
        let source = ConsumerHandle::new();
        arb.register_consumer(
            Arc::new(SourceConsumer::new(source.clone())),
            source.clone(),
            test_label("orders"),
        )
        .expect("a fresh handle registers");
        let slot = ConsumerHandle::new();
        arb.register_node_consumer(
            Arc::new(NodeBufferConsumer::new(slot.clone())),
            slot.clone(),
            test_label("orders_slot"),
        )
        .expect("a fresh handle registers");

        slot.set_bytes(mib / 2);
        arb.reconcile_backpressure();
        assert!(
            !source.is_paused(),
            "charged bytes below the soft limit pause nothing, however much the process holds"
        );

        slot.set_bytes(mib * 9 / 10);
        arb.reconcile_backpressure();
        assert!(
            source.is_paused(),
            "charged bytes above 0.80 of the limit pause"
        );

        slot.set_bytes(mib / 2);
        arb.reconcile_backpressure();
        assert!(
            !source.is_paused(),
            "charged bytes below the resume watermark resume"
        );

        assert!(
            !slot.take_spill_request(),
            "reconciling pauses and resumes only; it asks nothing to spill"
        );
        assert!(arb.per_stage_spill_bytes_written().is_empty());
    }

    #[test]
    fn reconcile_backpressure_exempts_the_actively_drained_source() {
        use crate::executor::source_stream::SourceConsumer;
        // A Source the walk is currently draining (active) is never paused,
        // even above the soft limit: pausing the producer feeding the
        // `recv()` the single-threaded walk is blocked on would deadlock.
        let gib = 1024u64 * 1024 * 1024;
        let arb = MemoryArbitrator::with_policy(
            100 * gib,
            0.50,
            0.40,
            Box::new(BackPressurePreferred::wrapping(Priority)),
        );
        let handle = ConsumerHandle::new();
        arb.register_consumer(
            Arc::new(SourceConsumer::new(handle.clone())),
            handle.clone(),
            test_label("orders"),
        )
        .expect("a fresh handle registers");

        handle.set_active();
        handle.set_bytes(60 * gib); // above soft
        arb.reconcile_backpressure();
        assert!(
            !handle.is_paused(),
            "an active source is exempt from the pause step"
        );
        // Once the drain arm clears the exemption, the same pressure pauses it.
        handle.clear_active();
        arb.reconcile_backpressure();
        assert!(
            handle.is_paused(),
            "a non-active source above soft is paused"
        );
    }

    #[test]
    fn poll_arbitration_spills_reclaimable_but_never_pauses() {
        use crate::executor::source_stream::SourceConsumer;
        // After the pause/spill split, `poll_arbitration` drives spill only:
        // it asks a non-back-pressureable victim to spill and never pauses a
        // producer (pausing is `reconcile_backpressure`'s job on current
        // pressure). Under bare `Priority` the reclaimable (priority 0) is
        // elected over the Source (priority i32::MAX), so the Source is never
        // touched.
        let gib = 1024u64 * 1024 * 1024;
        let arb = MemoryArbitrator::with_policy(100 * gib, 0.50, 0.40, Box::new(Priority));
        let source_handle = ConsumerHandle::new();
        arb.register_consumer(
            Arc::new(SourceConsumer::new(source_handle.clone())),
            source_handle.clone(),
            test_label("orders"),
        )
        .expect("a fresh handle registers");
        let reclaimable = Arc::new(ReclaimableMock::new(60 * gib, 0));
        register_charged(&arb, reclaimable.clone());

        arb.set_peak_rss_for_test(60 * gib); // trip the peak-based spill arm
        arb.poll_arbitration();
        assert!(
            reclaimable.was_spilled(),
            "poll_arbitration must spill the elected non-back-pressureable victim"
        );
        assert!(
            !source_handle.is_paused(),
            "poll_arbitration must never pause a back-pressureable producer"
        );
    }

    #[test]
    fn spill_reclaimable_sheds_non_back_pressureable_in_priority_order() {
        use crate::executor::source_stream::SourceConsumer;
        // The spill-nudge targets only reclaimable (non-back-pressureable)
        // consumers and never a Source, so a resumed producer does not
        // immediately re-trip. A zero target is a no-op.
        let arb = MemoryArbitrator::with_policy(
            u64::MAX,
            0.80,
            0.70,
            Box::new(BackPressurePreferred::wrapping(Priority)),
        );
        let source_handle = ConsumerHandle::new();
        arb.register_consumer(
            Arc::new(SourceConsumer::new(source_handle.clone())),
            source_handle.clone(),
            test_label("orders"),
        )
        .expect("a fresh handle registers");
        let reclaimable = Arc::new(ReclaimableMock::new(4096, 0));
        register_charged(&arb, reclaimable.clone());

        arb.spill_reclaimable(0);
        assert!(!reclaimable.was_spilled(), "a zero target must be a no-op");

        arb.spill_reclaimable(4096);
        assert!(
            reclaimable.was_spilled(),
            "the reclaimable consumer must be asked to spill"
        );
        assert!(
            !source_handle.is_paused(),
            "the spill-nudge must never touch a back-pressureable Source"
        );
    }
}
