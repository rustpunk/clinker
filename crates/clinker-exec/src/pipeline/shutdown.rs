//! Per-executor shutdown signaling for graceful SIGINT/SIGTERM handling.
//!
//! Each `PipelineExecutor` run owns a [`ShutdownToken`] that the executor
//! checks at operator chunk boundaries during dispatch and inside
//! `Arena::build`.
//! Tokens are cheap atomic state handles. Cancellation and publication race at
//! one compare-and-swap point, so either cancellation wins before the first
//! final rename or publication owns the bounded commit to completion.
//!
//! `install_signal_handler()` installs a process-wide `ctrlc` handler that
//! broadcasts shutdown to every live token via a `Weak` registry. This keeps
//! production SIGINT handling intact while eliminating the global mutable
//! state that previously caused tests to race against each other.

use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex, OnceLock, Weak};

/// A handle to a per-execution shutdown flag. Cheap to clone — clones share
/// the same underlying atomic state. The token is checked at chunk boundaries
/// and inside `Arena::build`.
#[derive(Clone, Debug)]
pub struct ShutdownToken {
    state: Arc<AtomicU8>,
    /// Optional secondary stop flag linked ONLY on reader-facing clones
    /// (handed to `RecordSource::set_shutdown_token`) so a downstream failure
    /// can wake network readers between pages without mutating `state` on the
    /// caller's token.
    secondary_stop: Option<Arc<AtomicBool>>,
}

const ACTIVE: u8 = 0;
const CANCELLED: u8 = 1;
const PUBLISHING: u8 = 2;

impl Default for ShutdownToken {
    fn default() -> Self {
        Self::new()
    }
}

impl ShutdownToken {
    /// Create a fresh, un-signaled token registered with the process-wide
    /// signal handler. SIGINT/SIGTERM (when `install_signal_handler` has been
    /// called) will trip every live token.
    pub fn new() -> Self {
        let state = Arc::new(AtomicU8::new(ACTIVE));
        register(&state);
        Self {
            state,
            secondary_stop: None,
        }
    }

    /// Create a token that is NOT registered with the signal handler. Useful
    /// for tests that want isolation from the process-wide SIGINT broadcast.
    pub fn detached() -> Self {
        Self {
            state: Arc::new(AtomicU8::new(ACTIVE)),
            secondary_stop: None,
        }
    }

    /// Return a clone sharing the same caller cancellation `state` while also
    /// reporting requested when `stop` is tripped. The receiver (`self`) and
    /// all prior clones are unaffected by `stop`.
    pub(crate) fn with_secondary_stop(&self, stop: Arc<AtomicBool>) -> Self {
        Self {
            state: Arc::clone(&self.state),
            secondary_stop: Some(stop),
        }
    }

    /// Programmatically request shutdown on this token (and any clones).
    pub fn request(&self) {
        let _ = self
            .state
            .compare_exchange(ACTIVE, CANCELLED, Ordering::SeqCst, Ordering::SeqCst);
    }

    /// Check whether shutdown has been requested on this token.
    ///
    /// A single load and no write. Every operator chunk boundary on every
    /// worker thread polls this, and all clones share one cache line, so a
    /// read-modify-write here would turn a read-only predicate into
    /// cross-core coherence traffic in the engine's hottest poll. Run
    /// liveness is reported on the progress worker's own clock and is never
    /// derived from how often this predicate is called — a run wedged inside
    /// one long operation polls nothing and is still alive.
    pub fn is_requested(&self) -> bool {
        self.state.load(Ordering::SeqCst) == CANCELLED
            || self
                .secondary_stop
                .as_ref()
                .is_some_and(|stop| stop.load(Ordering::Acquire))
    }

    /// Atomically cross the point of no return immediately before publication.
    /// Returns `false` when cancellation won first. Once this returns `true`, a
    /// later signal cannot interrupt the bounded destination commit.
    #[must_use]
    pub fn try_begin_publication(&self) -> bool {
        match self
            .state
            .compare_exchange(ACTIVE, PUBLISHING, Ordering::SeqCst, Ordering::SeqCst)
        {
            Ok(_) => true,
            Err(PUBLISHING) => true,
            Err(_) => false,
        }
    }
}

/// Per-run cooperative stop flag tripped on downstream step failure so
/// upstream readers and producers stop reading promptly without mutating the
/// caller's [`ShutdownToken`] (which would turn errors into
/// `PipelineError::Interrupted`).
#[derive(Clone, Debug, Default)]
pub(crate) struct FailureStop(Arc<AtomicBool>);

impl FailureStop {
    /// Create a fresh, un-tripped failure stop flag for one run.
    pub(crate) fn new() -> Self {
        Self(Arc::new(AtomicBool::new(false)))
    }

    /// Signal upstream readers and producers to stop promptly. Idempotent.
    pub(crate) fn trip(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Return whether a downstream step has tripped this run's failure stop.
    pub(crate) fn is_stopped(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }

    /// Clone the underlying atomic for a reader-facing [`ShutdownToken`].
    pub(crate) fn handle(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0)
    }
}

/// Process-wide registry of weak handles to live shutdown flags. The signal
/// handler walks this list and stores `true` into every live entry. Dead
/// `Weak`s are pruned lazily on each insert.
fn registry() -> &'static Mutex<Vec<Weak<AtomicU8>>> {
    static REGISTRY: OnceLock<Mutex<Vec<Weak<AtomicU8>>>> = OnceLock::new();
    REGISTRY.get_or_init(|| Mutex::new(Vec::new()))
}

fn register(state: &Arc<AtomicU8>) {
    let mut guard = registry().lock().expect("shutdown registry poisoned");
    guard.retain(|w| w.strong_count() > 0);
    guard.push(Arc::downgrade(state));
}

#[cfg(not(target_arch = "wasm32"))]
fn cached_signal_handler_installation(
    cache: &OnceLock<Result<(), String>>,
    install: impl FnOnce() -> Result<(), String>,
) -> Result<(), String> {
    cache.get_or_init(install).clone()
}

#[cfg(not(target_arch = "wasm32"))]
fn install_process_signal_handler() -> Result<(), String> {
    #[cfg(debug_assertions)]
    if std::env::var_os("CLINKER_TEST_SIGNAL_HANDLER_FAILURE").as_deref()
        == Some(std::ffi::OsStr::new("1"))
    {
        return Err("injected signal-handler installation failure".to_owned());
    }

    // A subprocess test needs to know when the signal has been handled, not
    // only sent, before it changes what the cancelled run is blocked on;
    // the file this names is created once every registered run is
    // cancelled. Release builds compile none of it.
    #[cfg(debug_assertions)]
    let shutdown_marker = std::env::var_os("CLINKER_TEST_SHUTDOWN_MARKER");

    // ctrlc with "termination" feature handles both SIGINT and SIGTERM. The
    // handler runs on ctrlc's own thread, not in signal context.
    ctrlc::set_handler(move || {
        {
            let guard = registry().lock().expect("shutdown registry poisoned");
            for weak in guard.iter() {
                if let Some(state) = weak.upgrade() {
                    let _ = state.compare_exchange(
                        ACTIVE,
                        CANCELLED,
                        Ordering::SeqCst,
                        Ordering::SeqCst,
                    );
                }
            }
        }
        #[cfg(debug_assertions)]
        if let Some(marker) = &shutdown_marker {
            let _ = std::fs::File::create(marker);
        }
    })
    .map_err(|error| error.to_string())
}

/// Install the SIGINT + SIGTERM handler. Safe to call multiple times: every
/// caller observes the complete result of the first installation attempt.
/// The handler walks the live-token registry and trips every flag.
#[cfg(not(target_arch = "wasm32"))]
pub fn install_signal_handler() -> Result<(), String> {
    static INSTALLATION: OnceLock<Result<(), String>> = OnceLock::new();
    cached_signal_handler_installation(&INSTALLATION, install_process_signal_handler)
}

/// No-op on wasm32: the web build has no process to signal, so there is no
/// OS signal handler to install. Shutdown remains driveable through a token's
/// programmatic `request()`.
#[cfg(target_arch = "wasm32")]
pub fn install_signal_handler() -> Result<(), String> {
    Ok(())
}

/// Send SIGTERM to a live direct child owned by the caller.
///
/// This helper exists only for Linux test-support consumers. It deliberately
/// accepts a [`std::process::Child`] rather than a raw PID so callers cannot
/// use it for process groups, descendants, or unrelated processes.
#[cfg(all(target_os = "linux", feature = "test-utils"))]
pub fn request_direct_child_sigterm(child: &mut std::process::Child) -> std::io::Result<()> {
    if child.try_wait()?.is_some() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "direct child exited before SIGTERM",
        ));
    }
    let pid = i32::try_from(child.id()).map_err(|_| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "direct child PID does not fit the platform pid type",
        )
    })?;
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(pid),
        nix::sys::signal::Signal::SIGTERM,
    )
    .map_err(std::io::Error::from)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_token_flag_round_trip() {
        let t = ShutdownToken::detached();
        assert!(!t.is_requested());
        t.request();
        assert!(t.is_requested());
    }

    #[test]
    fn test_clones_share_flag() {
        let a = ShutdownToken::detached();
        let b = a.clone();
        assert!(!b.is_requested());
        a.request();
        assert!(b.is_requested());
    }

    #[test]
    fn test_independent_tokens_do_not_interfere() {
        let a = ShutdownToken::detached();
        let b = ShutdownToken::detached();
        a.request();
        assert!(a.is_requested());
        assert!(!b.is_requested());
    }

    #[test]
    fn cancellation_and_publication_have_one_point_of_no_return() {
        let cancelled = ShutdownToken::detached();
        cancelled.request();
        assert!(!cancelled.try_begin_publication());

        let publishing = ShutdownToken::detached();
        assert!(publishing.try_begin_publication());
        publishing.request();
        assert!(!publishing.is_requested());
        assert!(publishing.try_begin_publication());
    }

    #[test]
    fn polling_the_predicate_never_moves_the_state_machine() {
        let token = ShutdownToken::detached();
        for _ in 0..64 {
            assert!(!token.is_requested());
        }
        assert!(token.try_begin_publication());
        for _ in 0..64 {
            assert!(!token.is_requested());
        }
        token.request();
        assert!(!token.is_requested());
        assert!(token.try_begin_publication());
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn failed_signal_installation_is_cached_for_every_caller() {
        use std::sync::atomic::AtomicUsize;

        let cache = OnceLock::new();
        let attempts = AtomicUsize::new(0);
        let first = cached_signal_handler_installation(&cache, || {
            attempts.fetch_add(1, Ordering::SeqCst);
            Err("original installation failure".to_owned())
        });
        let second = cached_signal_handler_installation(&cache, || {
            attempts.fetch_add(1, Ordering::SeqCst);
            Ok(())
        });

        assert_eq!(first, Err("original installation failure".to_owned()));
        assert_eq!(second, first);
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn failure_stop_wakes_only_linked_reader_token() {
        let caller = ShutdownToken::detached();
        let stop = FailureStop::new();
        let reader = caller.with_secondary_stop(stop.handle());
        assert!(!caller.is_requested());
        assert!(!reader.is_requested());
        assert!(!stop.is_stopped());

        stop.trip();
        assert!(stop.is_stopped());
        assert!(reader.is_requested());
        assert!(!caller.is_requested(), "caller token must stay untouched");
        assert!(
            caller.try_begin_publication(),
            "secondary stop must not alter caller publication CAS"
        );

        let caller2 = ShutdownToken::detached();
        let stop2 = FailureStop::new();
        let reader2 = caller2.with_secondary_stop(stop2.handle());
        caller2.request();
        assert!(caller2.is_requested());
        assert!(reader2.is_requested());
        assert!(!stop2.is_stopped());
    }

    #[test]
    fn test_exit_codes_documented() {
        use crate::exit_codes::*;
        assert_eq!(EXIT_SUCCESS, 0);
        assert_eq!(EXIT_CONFIG_ERROR, 1);
        assert_eq!(EXIT_PARTIAL_DLQ, 2);
        assert_eq!(EXIT_FATAL_DATA, 3);
        assert_eq!(EXIT_IO_ERROR, 4);
        assert_eq!(EXIT_INTERRUPTED, 130);
    }
}
