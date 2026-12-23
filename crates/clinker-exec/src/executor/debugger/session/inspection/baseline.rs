//! Reproduce an executor-issued capture under the original contract.
use super::super::{Scratch, StorageReport};
use super::{Cut, Lease, Part, RetainedExecution, Scope, ShutdownToken};
use crate::executor::{
    RunPolicy,
    debugger::{ingress::Resources, outcomes, sample::Snapshot},
};

/// A single fresh execution. The host must authorize the complete snapshot,
/// including hidden branches, and reserve separate temporary storage.
pub struct Baseline<'a> {
    /// Current principal, workspace and session.
    pub scope: Scope,
    /// Finite preview policy matching the original source allowance.
    pub policy: RunPolicy,
    /// Newly resolved original selection.
    pub cut: Cut<'a>,
    /// Immutable inputs used for both verification and dispatch.
    pub snapshot: Snapshot<'a>,
    /// Fresh run budget and cancellation signal.
    pub resources: Resources<'a>,
    /// Independent quota for the temporary comparison artifact.
    pub lease: Lease<'a>,
}

/// Reproduce the original cut from private evidence alone. The host
/// authorizes all outcomes and reserves space for one decoded input in
/// addition to the two scratch slots and normal operator working memory.
pub struct RetainedBaseline<'a> {
    /// Current principal, workspace and host session.
    pub scope: Scope,
    /// Original finite execution policy.
    pub policy: RunPolicy,
    /// Freshly resolved original selection.
    pub cut: Cut<'a>,
    /// Currently authorized snapshot revision.
    pub revision: [u8; 32],
    /// Per-input bound on decoded value tokens, including map keys.
    /// The read slot bounds aggregate text and field name bytes.
    pub max_atoms: std::num::NonZeroUsize,
    /// Fresh run budget and cancellation signal.
    pub resources: Resources<'a>,
    /// Separate quota for temporary comparison evidence.
    pub lease: Lease<'a>,
}

/// Failures never expose input values, branch names or diagnostics.
#[derive(Debug, PartialEq, Eq)]
pub enum Error {
    /// The planner could not bind the edited target to the original inputs.
    Fragment(clinker_plan::plan::debugger::cut::ReplayRefusal),
    /// The host supplied the same run budget twice.
    SharedBudget,
    /// Authorization, retention or integrity failure.
    Session(super::Error),
    /// The preview allowances differ or preview is disabled.
    Policy,
    /// The supplied input differs from the complete captured stream.
    Input,
    /// The original target did not complete.
    Dispatch(outcomes::Error),
    /// Complete outcomes did not reproduce the original evidence.
    Diverged,
}

impl From<super::Error> for Error {
    fn from(error: super::Error) -> Self {
        Self::Session(error)
    }
}

enum Verification {
    FullPath,
    TargetOnly,
}

pub(super) struct Limits {
    scan: u64,
    source: u64,
    events: u64,
    bytes: u64,
}

impl Limits {
    pub(super) fn from_manifest(m: &outcomes::Manifest) -> Self {
        Self {
            scan: m.scan_limit,
            source: m.source_limit,
            events: m.event_limit,
            bytes: m.byte_limit,
        }
    }

    fn matches(&self, cut: &Cut<'_>, policy: RunPolicy) -> bool {
        let limits = cut.request().limits;
        limits.scan.get() == self.scan
            && limits.rows.get() == self.events
            && limits.bytes.get() == self.bytes
            && policy
                .preview()
                .records_per_source()
                .is_some_and(|n| n.get() == self.source)
    }
}

impl RetainedExecution {
    /// Verify one baseline, including hidden outcomes. Both host slots are
    /// cleared on return. The returned private report describes the fresh
    /// run before cleanup. Success creates no reusable replay permission.
    pub fn verify_baseline(
        &mut self,
        request: Baseline<'_>,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<StorageReport, Error> {
        let read = Scratch(read);
        let encode = Scratch(encode);
        let Baseline {
            scope,
            policy,
            cut,
            snapshot,
            resources,
            lease,
        } = request;
        self.authorize(scope, &cut, snapshot.revision)?;
        if !self.limits.matches(&cut, policy) {
            return Err(Error::Policy);
        }
        let cancel = resources.cancel.clone();
        if !self.session.matches_snapshot(
            scope,
            &cancel,
            Snapshot { ..snapshot },
            read.0,
            encode.0,
        )? {
            return Err(Error::Input);
        }
        let candidate = policy.dispatch_virtual_cut(cut, snapshot, resources, encode.0);
        self.compare_run(scope, lease, cancel, candidate, read.0)
    }

    /// Verify an original execution without a host row slice or source I/O.
    /// Never publish provisional rows. Only successful complete readback
    /// permits the fresh run to seal and compare its full private evidence.
    pub fn verify_retained(
        &mut self,
        request: RetainedBaseline<'_>,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<StorageReport, Error> {
        self.reproduce(request, Verification::FullPath, read, encode)
    }

    fn reproduce(
        &mut self,
        request: RetainedBaseline<'_>,
        verification: Verification,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<StorageReport, Error> {
        let read = Scratch(read);
        let encode = Scratch(encode);
        let RetainedBaseline {
            scope,
            policy,
            cut,
            revision,
            max_atoms,
            resources,
            lease,
        } = request;
        self.authorize(scope, &cut, revision)?;
        if !self.limits.matches(&cut, policy) {
            return Err(Error::Policy);
        }
        let cancel = resources.cancel.clone();
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        let replay = match verification {
            Verification::FullPath => outcomes::Replay::new(policy, cut, revision, resources),
            Verification::TargetOnly => {
                outcomes::Replay::original_target(policy, cut, revision, resources)
            }
        }
        .map_err(Error::Dispatch)?;
        let candidate = self.feed(replay, scope, &cancel, max_atoms, read.0, encode.0)?;
        self.compare_run(scope, lease, cancel, Ok(candidate), read.0)
    }

    fn feed(
        &mut self,
        mut replay: outcomes::Replay<'_>,
        scope: Scope,
        cancel: &ShutdownToken,
        max_atoms: std::num::NonZeroUsize,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<outcomes::Execution, Error> {
        let mut status = Ok(());
        self.session.visit(scope, cancel, read, |part| {
            if let Part::Frame(frame) = part
                && status.is_ok()
            {
                status = replay.frame(frame, max_atoms.get(), encode);
            }
        })?;
        status.map_err(Error::Dispatch)?;
        replay.finish().map_err(Error::Dispatch)
    }

    fn compare_run(
        &mut self,
        scope: Scope,
        lease: Lease<'_>,
        cancel: ShutdownToken,
        candidate: Result<outcomes::Execution, outcomes::Error>,
        scratch: &mut [u8],
    ) -> Result<StorageReport, Error> {
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        let candidate = candidate
            .map_err(Error::Dispatch)?
            .retain(scope, lease, scratch);
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        let mut candidate = candidate?;
        let same = self
            .session
            .same_observations(scope, &cancel, &mut candidate.session);
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        if !same? {
            return Err(Error::Diverged);
        }
        // Equality already reverified both artifacts and their access.
        Ok(candidate
            .session
            .artifact
            .as_ref()
            .ok_or(super::Error::Released)?
            .report())
    }
}

/// Fresh resources for the edited operator. The resulting evidence inherits
/// the original scope, revocation signal and absolute expiry.
pub struct Edit<'a> {
    /// After selection from a newly compiled pipeline.
    pub cut: Cut<'a>,
    /// Independent run budget, spill root and cancellation signal.
    pub resources: Resources<'a>,
    /// Private session storage reserved by the host.
    pub root: &'a std::path::Path,
    /// Host quota for the new evidence.
    pub bytes: std::num::NonZeroU64,
}

impl RetainedExecution {
    /// Authenticate the capture and reproduce its target before applying one isolated
    /// edit. No result escapes a failed comparison or incomplete capture.
    /// Inspect the returned handle with the edited selection and fresh grants.
    /// For chains, reserve one extra decoded row for a selected input held
    /// while the remaining sibling outputs are copied to private storage.
    pub fn replay_edit(
        &mut self,
        original: RetainedBaseline<'_>,
        edit: Edit<'_>,
        read: &mut [u8],
        encode: &mut [u8],
    ) -> Result<Self, Error> {
        self.replay_target(original, edit, read, encode, false)
    }

    pub(crate) fn replay_target(
        &mut self,
        original: RetainedBaseline<'_>,
        edit: Edit<'_>,
        read: &mut [u8],
        encode: &mut [u8],
        allow_unchanged: bool,
    ) -> Result<Self, Error> {
        let read = Scratch(read);
        let encode = Scratch(encode);
        let RetainedBaseline {
            scope,
            revision,
            policy,
            max_atoms,
            ..
        } = original;
        self.authorize(scope, &original.cut, revision)?;
        let fragment = if allow_unchanged {
            edit.cut.comparison_fragment(&original.cut)
        } else {
            edit.cut.replay_fragment(&original.cut)
        }
        .map_err(Error::Fragment)?;
        if std::sync::Arc::ptr_eq(&original.resources.budget, &edit.resources.budget) {
            return Err(Error::SharedBudget);
        }
        let cancel = edit.resources.cancel.clone();
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        // Both passes consume the same authenticated predecessor frames.
        // Compare all original outcomes before dispatching the edited target.
        self.reproduce(original, Verification::TargetOnly, read.0, encode.0)?;
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        let replay = outcomes::Replay::edited(policy, fragment, revision, edit.resources)
            .map_err(Error::Dispatch)?;
        let candidate = self.feed(replay, scope, &cancel, max_atoms, read.0, encode.0)?;
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        let access = &self.session.access;
        let lease = Lease {
            root: edit.root,
            bytes: edit.bytes,
            lifetime: access
                .expires
                .saturating_duration_since(std::time::Instant::now()),
            revoked: access.revoked.clone(),
        };
        let mut result = candidate.retain(scope, lease, read.0)?;
        result.session.access.expires = access.expires;
        self.session
            .access
            .poll(&cancel)
            .inspect_err(|_| self.release())?;
        Ok(result)
    }
}
