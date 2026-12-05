//! Bounded attempt listing, inspection, and purge queries.

use super::ADMISSION_LOCK_LEAF;
use super::ATTEMPT_NAMESPACE_LEAF;
use super::AttemptContinuation;
use super::AttemptError;
use super::AttemptInspection;
use super::AttemptList;
use super::AttemptListEntry;
use super::AttemptManifest;
use super::AttemptQueryBounds;
use super::AttemptRoot;
use super::CONTINUATION_SCHEMA;
use super::CleanupDebt;
use super::CleanupDebtKind;
use super::MANIFEST_MAX_ARTIFACTS;
use super::OWNER_METADATA_CURSOR;
use super::OwnedAttemptRoot;
use super::PurgeDisposition;
use super::PurgePreview;
use super::PurgeReport;
use super::PurgeRequest;
use super::PurgeSelector;
use super::QueryBudget;
use super::containment_kind;
use super::read_manifest_bytes_from_anchor;
use super::reconcile::AdmissionLocks;
use super::reconcile::cleanup_eligible;
use super::reconcile::continuation_binding;
use super::reconcile::inspect_owned_attempt;
use super::reconcile::is_budget_debt;
use super::reconcile::manifest_cleanup_debt;
use super::reconcile::owned_root_identifier;
use super::reconcile::purge_selector_name;
use super::reconcile::try_lock_admission_namespace;
use super::reconcile::validate_continuation;
use super::validate_execution_id;
use crate::output::containment::AnchoredDirectory;
use crate::output::containment::ContainedEntryKind;
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::PUBLICATION_MAX_RETAINED_ATTEMPTS;
use clinker_plan::config::ResolvedPublicationPolicy;
use clinker_plan::plan::CompiledPlan;
use clinker_plan::security::ValidatedPath;
use fs4::FileExt;
use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Instant;

/// Compiled-plan-bound entry point for retained-attempt operations.
#[derive(Debug)]
pub struct AttemptQuery {
    plan_hash: [u8; 32],
    policy: ResolvedPublicationPolicy,
    roots: Vec<OwnedAttemptRoot>,
    consumed_continuations: Mutex<std::collections::BTreeSet<String>>,
}

impl AttemptQuery {
    pub(super) fn for_admission(
        policy: &ResolvedPublicationPolicy,
        destination_roots: Vec<ValidatedPath>,
    ) -> Result<Self, AttemptError> {
        if destination_roots.is_empty() {
            return Err(AttemptError::AggregateAdmissionUnproven(
                "admission has no owned roots",
            ));
        }
        let mut roots = destination_roots
            .into_iter()
            .map(|destination| OwnedAttemptRoot {
                identifier: owned_root_identifier(destination.as_path()),
                destination,
            })
            .collect::<Vec<_>>();
        roots.sort_by(|left, right| left.identifier.cmp(&right.identifier));
        roots.dedup_by(|left, right| left.identifier == right.identifier);
        Ok(Self {
            plan_hash: *blake3::hash(b"clinker-retained-attempt-admission/v1").as_bytes(),
            policy: policy.clone(),
            roots,
            consumed_continuations: Mutex::new(std::collections::BTreeSet::new()),
        })
    }

    /// Bind retained-attempt operations to one freshly compiled plan, one
    /// resolved publication policy, and a finite set of validated roots.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when no root is supplied or two roots collapse
    /// to the same path-free ownership identifier.
    pub fn new(
        plan: &CompiledPlan,
        policy: &ResolvedPublicationPolicy,
        destination_roots: Vec<ValidatedPath>,
    ) -> Result<Self, AttemptError> {
        if destination_roots.is_empty() {
            return Err(AttemptError::InvalidQuery(
                "at least one owned root is required",
            ));
        }
        let mut roots = destination_roots
            .into_iter()
            .map(|destination| OwnedAttemptRoot {
                identifier: owned_root_identifier(destination.as_path()),
                destination,
            })
            .collect::<Vec<_>>();
        roots.sort_by(|left, right| left.identifier.cmp(&right.identifier));
        if roots
            .windows(2)
            .any(|pair| pair[0].identifier == pair[1].identifier)
        {
            return Err(AttemptError::InvalidQuery(
                "owned destination roots must be distinct",
            ));
        }
        Ok(Self {
            plan_hash: *plan.pipeline_hash(),
            policy: policy.clone(),
            roots,
            consumed_continuations: Mutex::new(std::collections::BTreeSet::new()),
        })
    }

    /// Path-free identifiers for the finite roots admitted by this query.
    pub fn owned_root_ids(&self) -> Vec<&str> {
        self.roots
            .iter()
            .map(|root| root.identifier.as_str())
            .collect()
    }

    /// Enumerate a bounded page using a process monotonic clock.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] for an invalid root or continuation binding.
    pub fn list(
        &self,
        root_identifier: &str,
        observed_unix_ms: u64,
        continuation: Option<&AttemptContinuation>,
    ) -> Result<AttemptList, AttemptError> {
        let started = Instant::now();
        self.list_with_elapsed(root_identifier, observed_unix_ms, continuation, || {
            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// Deterministic monotonic-clock form used by embedders and boundary tests.
    /// Each returned value is elapsed milliseconds since this query began.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] for an invalid root or continuation binding.
    #[doc(hidden)]
    pub fn list_with_elapsed<F>(
        &self,
        root_identifier: &str,
        observed_unix_ms: u64,
        continuation: Option<&AttemptContinuation>,
        mut elapsed_ms: F,
    ) -> Result<AttemptList, AttemptError>
    where
        F: FnMut() -> u64,
    {
        let root = self.root(root_identifier)?;
        let cursor = self.validate_selector_continuation(root_identifier, "list", continuation)?;
        let mut budget = QueryBudget::new(&self.policy);
        budget.observe_time(elapsed_ms())?;
        let mut list = AttemptList {
            entries: Vec::new(),
            continuation: None,
            cleanup_debt: Vec::new(),
            bounds: AttemptQueryBounds::default(),
        };

        let destination = match AnchoredDirectory::open(&root.destination) {
            Ok(destination) => destination,
            Err(_) => {
                list.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "owned root could not be opened through retained handles",
                ));
                list.bounds = budget.bounds();
                return Ok(list);
            }
        };
        let namespace = match destination.open_child(ATTEMPT_NAMESPACE_LEAF) {
            Ok(namespace) => namespace,
            Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {
                list.bounds = budget.bounds();
                return Ok(list);
            }
            Err(_) => {
                list.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::UnsafeEntry,
                    "attempt namespace failed handle-relative confinement checks",
                ));
                list.bounds = budget.bounds();
                return Ok(list);
            }
        };
        let configured_limit =
            usize::try_from(self.policy.retained_attempt_limit()).unwrap_or(usize::MAX);
        let namespace_limit = usize::try_from(PUBLICATION_MAX_RETAINED_ATTEMPTS)
            .unwrap_or(usize::MAX)
            .saturating_add(1);
        let mut namespace_entries = match namespace.bounded_entries(namespace_limit) {
            Ok(entries) => entries,
            Err(_) => {
                list.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "attempt namespace enumeration failed",
                ));
                list.bounds = budget.bounds();
                return Ok(list);
            }
        };
        let retained_entries = namespace_entries
            .entries
            .iter()
            .filter(|entry| {
                entry.kind == ContainedEntryKind::Directory
                    && entry
                        .name
                        .to_str()
                        .is_some_and(|name| validate_execution_id(name).is_ok())
            })
            .count();
        if retained_entries > configured_limit {
            list.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::EntryBudget,
                "attempt namespace exceeds the configured retained-attempt limit",
            ));
        }
        if !namespace_entries.complete {
            list.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::EntryBudget,
                "attempt namespace exceeds the hard retained-attempt inventory bound",
            ));
        }
        namespace_entries
            .entries
            .sort_by(|left, right| left.name.cmp(&right.name));
        let mut last_cursor = cursor.clone();
        for entry in namespace_entries.entries {
            let Ok(name) = entry.name.into_string() else {
                list.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::InvalidOwnership,
                    "attempt namespace contains a non-UTF-8 child",
                ));
                continue;
            };
            if name == ADMISSION_LOCK_LEAF && entry.kind == ContainedEntryKind::File {
                continue;
            }
            if cursor.as_ref().is_some_and(|cursor| name <= *cursor) {
                continue;
            }
            if let Err(debt) = budget.visit(entry.kind, entry.size_bytes, elapsed_ms()) {
                list.cleanup_debt.push(debt);
                list.continuation = Some(self.continuation(root_identifier, "list", last_cursor));
                list.bounds = budget.bounds();
                return Ok(list);
            }
            last_cursor = Some(name.clone());
            if entry.kind != ContainedEntryKind::Directory || validate_execution_id(&name).is_err()
            {
                list.cleanup_debt.push(CleanupDebt::new(
                    if matches!(entry.kind, ContainedEntryKind::LinkOrReparse) {
                        CleanupDebtKind::UnsafeEntry
                    } else {
                        CleanupDebtKind::InvalidOwnership
                    },
                    "attempt namespace child is not a supported execution directory",
                ));
                continue;
            }
            let inspection =
                inspect_owned_attempt(root, &name, observed_unix_ms, &self.policy, &mut budget);
            if inspection
                .cleanup_debt
                .iter()
                .any(|debt| is_budget_debt(debt.kind))
            {
                list.cleanup_debt.extend(
                    inspection
                        .cleanup_debt
                        .iter()
                        .filter(|debt| is_budget_debt(debt.kind))
                        .cloned(),
                );
                list.continuation =
                    Some(self.continuation(root_identifier, "list", Some(name.clone())));
            }
            if inspection.state.is_some() || inspection.owner_metadata_only {
                list.entries.push(AttemptListEntry { inspection });
            } else {
                for debt in inspection.cleanup_debt {
                    if !list.cleanup_debt.contains(&debt) {
                        list.cleanup_debt.push(debt);
                    }
                }
            }
            if let Err(debt) = budget.check_time(elapsed_ms()) {
                list.cleanup_debt.push(debt);
                list.continuation =
                    Some(self.continuation(root_identifier, "list", Some(name.clone())));
            }
            if list.continuation.is_some() {
                break;
            }
        }
        list.bounds = budget.bounds();
        Ok(list)
    }

    /// Inspect one logical execution without mutating its files.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when the root or execution selector is invalid.
    pub fn inspect(
        &self,
        root_identifier: &str,
        execution_id: &str,
        observed_unix_ms: u64,
    ) -> Result<AttemptInspection, AttemptError> {
        validate_execution_id(execution_id)?;
        let root = self.root(root_identifier)?;
        let started = Instant::now();
        let elapsed = || u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let mut budget = QueryBudget::new(&self.policy);
        budget.observe_time(elapsed())?;
        budget
            .visit(ContainedEntryKind::Directory, None, elapsed())
            .map_err(|_| {
                AttemptError::InvalidQuery(
                    "entry or time budget cannot admit the execution selector",
                )
            })?;
        Ok(inspect_owned_attempt(
            root,
            execution_id,
            observed_unix_ms,
            &self.policy,
            &mut budget,
        ))
    }

    /// Create a compiled-plan-bound selector for one logical execution.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when the root or execution identity is invalid.
    pub fn purge_execution(
        &self,
        root_identifier: &str,
        execution_id: &str,
    ) -> Result<PurgeRequest, AttemptError> {
        self.root(root_identifier)?;
        validate_execution_id(execution_id)?;
        Ok(PurgeRequest {
            plan_hash: self.plan_hash,
            root_identifier: root_identifier.to_owned(),
            selector: PurgeSelector::Execution(execution_id.to_owned()),
        })
    }

    /// Create a compiled-plan-bound selector for all policy-expired attempts.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when the root is not owned by this query.
    pub fn purge_expired(&self, root_identifier: &str) -> Result<PurgeRequest, AttemptError> {
        self.root(root_identifier)?;
        Ok(PurgeRequest {
            plan_hash: self.plan_hash,
            root_identifier: root_identifier.to_owned(),
            selector: PurgeSelector::Expired,
        })
    }

    /// Select purge candidates with the same bounds as execution and no writes.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] for a request or continuation not bound to this query.
    pub fn preview(
        &self,
        request: &PurgeRequest,
        observed_unix_ms: u64,
        continuation: Option<&AttemptContinuation>,
    ) -> Result<PurgePreview, AttemptError> {
        self.validate_request(request)?;
        let selector = purge_selector_name(&request.selector);
        let cursor =
            self.validate_selector_continuation(&request.root_identifier, &selector, continuation)?;
        match &request.selector {
            PurgeSelector::Execution(execution_id) => {
                if cursor.is_some() {
                    return Err(AttemptError::InvalidContinuation(
                        "completed execution preview has no continuation cursor",
                    ));
                }
                let inspection =
                    self.inspect(&request.root_identifier, execution_id, observed_unix_ms)?;
                let selected_execution_ids = if inspection.is_eligible() {
                    vec![execution_id.clone()]
                } else {
                    Vec::new()
                };
                Ok(PurgePreview {
                    cleanup_debt: inspection.cleanup_debt.clone(),
                    bounds: inspection.bounds,
                    inspections: vec![inspection],
                    selected_execution_ids,
                    continuation: None,
                })
            }
            PurgeSelector::Expired => {
                let list_continuation = continuation.map(|continuation| AttemptContinuation {
                    schema: CONTINUATION_SCHEMA.to_owned(),
                    plan_hash: continuation.plan_hash,
                    root_identifier: continuation.root_identifier.clone(),
                    selector: "list".to_owned(),
                    cursor: continuation.cursor.clone(),
                    binding: continuation_binding(
                        &continuation.plan_hash,
                        &continuation.root_identifier,
                        "list",
                        continuation.cursor.as_deref(),
                    ),
                });
                let list = self.list(
                    &request.root_identifier,
                    observed_unix_ms,
                    list_continuation.as_ref(),
                )?;
                let inspections = list
                    .entries
                    .into_iter()
                    .map(|entry| entry.inspection)
                    .collect::<Vec<_>>();
                let selected_execution_ids = inspections
                    .iter()
                    .filter(|inspection| inspection.is_eligible())
                    .map(|inspection| inspection.execution_id.clone())
                    .collect();
                let next = list.continuation.map(|continuation| {
                    self.continuation(&request.root_identifier, &selector, continuation.cursor)
                });
                Ok(PurgePreview {
                    selected_execution_ids,
                    inspections,
                    continuation: next,
                    cleanup_debt: list.cleanup_debt,
                    bounds: list.bounds,
                })
            }
        }
    }

    /// Execute bounded metadata-last cleanup with a process monotonic clock.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] for a request or continuation not bound to this query.
    pub fn execute(
        &self,
        request: &PurgeRequest,
        observed_unix_ms: u64,
        continuation: Option<&AttemptContinuation>,
        shutdown: &ShutdownToken,
    ) -> Result<PurgeReport, AttemptError> {
        let started = Instant::now();
        self.execute_with_elapsed(request, observed_unix_ms, continuation, shutdown, || {
            u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
        })
    }

    /// Deterministic monotonic-clock form of [`Self::execute`].
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] for a request or continuation not bound to this query.
    #[doc(hidden)]
    pub fn execute_with_elapsed<F>(
        &self,
        request: &PurgeRequest,
        observed_unix_ms: u64,
        continuation: Option<&AttemptContinuation>,
        shutdown: &ShutdownToken,
        elapsed_ms: F,
    ) -> Result<PurgeReport, AttemptError>
    where
        F: FnMut() -> u64,
    {
        self.execute_with_elapsed_inner(
            request,
            observed_unix_ms,
            continuation,
            shutdown,
            elapsed_ms,
            None,
        )
    }

    // Admission already holds every root lock, in canonical order. Its purge
    // must share that transaction instead of attempting to lock a root twice.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn execute_with_elapsed_inner<F>(
        &self,
        request: &PurgeRequest,
        observed_unix_ms: u64,
        continuation: Option<&AttemptContinuation>,
        shutdown: &ShutdownToken,
        mut elapsed_ms: F,
        admission_locks: Option<&AdmissionLocks>,
    ) -> Result<PurgeReport, AttemptError>
    where
        F: FnMut() -> u64,
    {
        self.validate_request(request)?;
        match &request.selector {
            PurgeSelector::Execution(execution_id) => {
                let selector_name = purge_selector_name(&request.selector);
                let cursor = self.validate_selector_continuation(
                    &request.root_identifier,
                    &selector_name,
                    continuation,
                )?;
                self.execute_one(
                    request,
                    execution_id,
                    observed_unix_ms,
                    cursor,
                    shutdown,
                    &mut elapsed_ms,
                    AttemptQueryBounds::default(),
                    admission_locks,
                )
            }
            PurgeSelector::Expired => {
                let retry_cursor =
                    continuation.and_then(|continuation| continuation.cursor.clone());
                let preview = self.preview(request, observed_unix_ms, continuation)?;
                if preview.selected_execution_ids.is_empty() {
                    return Ok(PurgeReport {
                        disposition: if preview.continuation.is_some() {
                            PurgeDisposition::Partial
                        } else {
                            PurgeDisposition::Kept
                        },
                        selected_execution_ids: Vec::new(),
                        removed_execution_ids: Vec::new(),
                        kept_execution_ids: Vec::new(),
                        removed_artifact_count: 0,
                        continuation: preview.continuation,
                        cleanup_debt: preview.cleanup_debt,
                        bounds: preview.bounds,
                    });
                }
                // Expired sweeps remain finite. Each selected execution is
                // independently revalidated and locked immediately before mutation.
                let mut report = PurgeReport {
                    disposition: if preview.continuation.is_some() {
                        PurgeDisposition::Partial
                    } else {
                        PurgeDisposition::Removed
                    },
                    selected_execution_ids: preview.selected_execution_ids.clone(),
                    removed_execution_ids: Vec::new(),
                    kept_execution_ids: preview.selected_execution_ids.clone(),
                    removed_artifact_count: 0,
                    continuation: preview.continuation,
                    cleanup_debt: preview.cleanup_debt,
                    bounds: preview.bounds,
                };
                for execution_id in preview.selected_execution_ids {
                    let exact = self.purge_execution(&request.root_identifier, &execution_id)?;
                    let child = self.execute_one(
                        &exact,
                        &execution_id,
                        observed_unix_ms,
                        None,
                        shutdown,
                        &mut elapsed_ms,
                        report.bounds,
                        admission_locks,
                    )?;
                    report.removed_artifact_count = report
                        .removed_artifact_count
                        .checked_add(child.removed_artifact_count)
                        .ok_or(AttemptError::InvalidQuery(
                            "purge artifact accounting overflowed",
                        ))?;
                    report
                        .removed_execution_ids
                        .extend(child.removed_execution_ids);
                    let removed = report
                        .removed_execution_ids
                        .iter()
                        .cloned()
                        .collect::<std::collections::BTreeSet<_>>();
                    report
                        .kept_execution_ids
                        .retain(|kept| !removed.contains(kept));
                    report.cleanup_debt.extend(child.cleanup_debt);
                    report.bounds = child.bounds;
                    if child.disposition != PurgeDisposition::Removed {
                        report.disposition = child.disposition;
                        report.continuation = Some(self.continuation(
                            &request.root_identifier,
                            &purge_selector_name(&request.selector),
                            retry_cursor.clone(),
                        ));
                        break;
                    }
                }
                Ok(report)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_one<F>(
        &self,
        request: &PurgeRequest,
        execution_id: &str,
        observed_unix_ms: u64,
        cursor: Option<String>,
        shutdown: &ShutdownToken,
        elapsed_ms: &mut F,
        initial_bounds: AttemptQueryBounds,
        admission_locks: Option<&AdmissionLocks>,
    ) -> Result<PurgeReport, AttemptError>
    where
        F: FnMut() -> u64,
    {
        let root = self.root(&request.root_identifier)?;
        let selector_name = purge_selector_name(&request.selector);
        let mut report = PurgeReport {
            disposition: PurgeDisposition::Kept,
            selected_execution_ids: vec![execution_id.to_owned()],
            removed_execution_ids: Vec::new(),
            kept_execution_ids: vec![execution_id.to_owned()],
            removed_artifact_count: 0,
            continuation: None,
            cleanup_debt: Vec::new(),
            bounds: AttemptQueryBounds::default(),
        };
        let mut budget = QueryBudget::resume(&self.policy, initial_bounds);
        budget.observe_time(elapsed_ms())?;
        if let Err(debt) = budget.visit(ContainedEntryKind::Directory, None, elapsed_ms()) {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(debt);
            report.continuation =
                Some(self.continuation(&request.root_identifier, &selector_name, cursor));
            report.bounds = budget.bounds();
            return Ok(report);
        }
        let Some(attempt_root) = (match AttemptRoot::open(&root.destination, execution_id) {
            Ok(attempt_root) => attempt_root,
            Err(_) => {
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::UnsafeEntry,
                    "execution directory failed handle-relative confinement checks",
                ));
                report.bounds = budget.bounds();
                return Ok(report);
            }
        }) else {
            report.disposition = PurgeDisposition::AlreadyAbsent;
            report.kept_execution_ids.clear();
            report.bounds = budget.bounds();
            return Ok(report);
        };

        let _root_lock = if admission_locks.is_some() {
            None
        } else {
            match try_lock_admission_namespace(&attempt_root.namespace) {
                Ok(Some(lock)) => Some(lock),
                result => {
                    if cursor.as_deref() == Some(OWNER_METADATA_CURSOR) {
                        report.disposition = PurgeDisposition::Partial;
                        report.continuation = Some(self.continuation(
                            &request.root_identifier,
                            &selector_name,
                            Some(OWNER_METADATA_CURSOR.to_owned()),
                        ));
                    }
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::Operational,
                        if result.is_ok() {
                            "owned root inventory is being changed by another operation"
                        } else {
                            "owned root inventory lock could not be opened"
                        },
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
            }
        };

        if cursor.as_deref() == Some(OWNER_METADATA_CURSOR) {
            let entries = match attempt_root.directory.bounded_entries(2) {
                Ok(entries) => entries,
                Err(_) => {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::Operational,
                        "owner-metadata retry enumeration failed",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
            };
            if !entries.complete {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::EntryBudget,
                    "owner-metadata retry found more than its two terminal children",
                ));
                report.continuation = Some(self.continuation(
                    &request.root_identifier,
                    &selector_name,
                    Some(OWNER_METADATA_CURSOR.to_owned()),
                ));
                report.bounds = budget.bounds();
                return Ok(report);
            }
            let mut names = std::collections::BTreeSet::new();
            for entry in entries.entries {
                let Ok(name) = entry.name.into_string() else {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::InvalidOwnership,
                        "owner-metadata retry found a non-UTF-8 child",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                };
                if entry.kind != ContainedEntryKind::File {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::UnsafeEntry,
                        "owner-metadata retry found an unsafe filesystem entry",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
                names.insert(name);
            }
            if names.is_empty() {
                if attempt_root.remove_empty().is_err() {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::Operational,
                        "empty attempt root could not be removed last",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
            } else if names == ["live.lock".to_owned()].into_iter().collect() {
                let lock = match attempt_root.directory.open_file("live.lock") {
                    Ok(lock) => lock,
                    Err(_) => {
                        report.disposition = PurgeDisposition::Partial;
                        report.cleanup_debt.push(CleanupDebt::new(
                            CleanupDebtKind::Operational,
                            "owner-metadata retry could not open the liveness guard",
                        ));
                        report.continuation = Some(self.continuation(
                            &request.root_identifier,
                            &selector_name,
                            Some(OWNER_METADATA_CURSOR.to_owned()),
                        ));
                        report.bounds = budget.bounds();
                        return Ok(report);
                    }
                };
                if FileExt::try_lock(&lock).is_err() {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::LiveAttempt,
                        "owner-metadata retry found a live writer",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
                if attempt_root.directory.remove_file("live.lock").is_err()
                    || attempt_root.directory.sync().is_err()
                {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::Operational,
                        "owner metadata or empty attempt root could not be removed last",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
                let _ = FileExt::unlock(&lock);
                drop(lock);
                if attempt_root.remove_empty().is_err() {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::Operational,
                        "empty attempt root could not be removed after owner metadata",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        Some(OWNER_METADATA_CURSOR.to_owned()),
                    ));
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
            } else {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::UnknownChild,
                    "owner-metadata retry found unrelated attempt contents",
                ));
                report.continuation = Some(self.continuation(
                    &request.root_identifier,
                    &selector_name,
                    Some(OWNER_METADATA_CURSOR.to_owned()),
                ));
                report.bounds = budget.bounds();
                return Ok(report);
            }
            report.disposition = PurgeDisposition::Removed;
            report.removed_execution_ids.push(execution_id.to_owned());
            report.kept_execution_ids.clear();
            report.bounds = budget.bounds();
            return Ok(report);
        }

        let lock = match attempt_root.directory.open_file("live.lock") {
            Ok(lock) => lock,
            Err(_) => {
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::InvalidOwnership,
                    "attempt liveness metadata could not be opened",
                ));
                report.bounds = budget.bounds();
                return Ok(report);
            }
        };
        if FileExt::try_lock(&lock).is_err() {
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::LiveAttempt,
                "attempt liveness lock is held by a writer",
            ));
            report.bounds = budget.bounds();
            return Ok(report);
        }

        let mut entries = match attempt_root
            .directory
            .bounded_entries(MANIFEST_MAX_ARTIFACTS.saturating_add(3))
        {
            Ok(entries) => entries,
            Err(_) => {
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "attempt directory enumeration failed",
                ));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
        };
        entries
            .entries
            .sort_by(|left, right| left.name.cmp(&right.name));
        let mut observed = BTreeMap::new();
        for entry in entries.entries {
            let Ok(name) = entry.name.into_string() else {
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::InvalidOwnership,
                    "attempt contains a non-UTF-8 child",
                ));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            };
            observed.insert(name, entry.kind);
        }
        if !entries.complete {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::EntryBudget,
                "attempt exceeds the bounded manifest ownership inventory",
            ));
            report.continuation =
                Some(self.continuation(&request.root_identifier, &selector_name, cursor));
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        if observed.len() == 1 && observed.get("live.lock") == Some(&ContainedEntryKind::File) {
            if attempt_root.directory.remove_file("live.lock").is_err()
                || attempt_root.directory.sync().is_err()
            {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "terminal owner metadata could not be removed while locked",
                ));
                report.continuation = Some(self.continuation(
                    &request.root_identifier,
                    &selector_name,
                    Some(OWNER_METADATA_CURSOR.to_owned()),
                ));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
            let _ = FileExt::unlock(&lock);
            drop(lock);
            if attempt_root.remove_empty().is_err() {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "empty attempt root could not be removed after terminal owner metadata",
                ));
                report.continuation = Some(self.continuation(
                    &request.root_identifier,
                    &selector_name,
                    Some(OWNER_METADATA_CURSOR.to_owned()),
                ));
                report.bounds = budget.bounds();
                return Ok(report);
            }
            report.disposition = PurgeDisposition::Removed;
            report.removed_execution_ids.push(execution_id.to_owned());
            report.kept_execution_ids.clear();
            report.bounds = budget.bounds();
            return Ok(report);
        }
        if observed.get("live.lock") != Some(&ContainedEntryKind::File)
            || observed.get("manifest.json") != Some(&ContainedEntryKind::File)
        {
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::InvalidOwnership,
                "attempt ownership metadata is missing or invalid",
            ));
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        let manifest_bytes = match read_manifest_bytes_from_anchor(&attempt_root.directory) {
            Ok(bytes) => bytes,
            Err(error) => {
                report.cleanup_debt.push(manifest_cleanup_debt(&error));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
        };
        if let Err(debt) = budget.consume_bytes(manifest_bytes.len()) {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(debt);
            report.continuation =
                Some(self.continuation(&request.root_identifier, &selector_name, cursor));
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        let manifest = match AttemptManifest::from_bytes(&manifest_bytes, observed_unix_ms) {
            Ok(manifest) => manifest,
            Err(error) => {
                report.cleanup_debt.push(manifest_cleanup_debt(&error));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
        };
        let expected = manifest
            .artifacts
            .iter()
            .map(|artifact| artifact.artifact_id.as_str())
            .chain(["live.lock", "manifest.json"])
            .collect::<std::collections::BTreeSet<_>>();
        let refusal = if manifest.execution_id != execution_id {
            Some(CleanupDebt::new(
                CleanupDebtKind::InvalidOwnership,
                "manifest execution identity does not match the typed selector",
            ))
        } else if observed
            .keys()
            .any(|name| !expected.contains(name.as_str()))
        {
            Some(CleanupDebt::new(
                CleanupDebtKind::UnknownChild,
                "attempt contains a child not named by its ownership manifest",
            ))
        } else if observed.iter().any(|(name, kind)| {
            name != "live.lock" && name != "manifest.json" && *kind != ContainedEntryKind::File
        }) {
            Some(CleanupDebt::new(
                CleanupDebtKind::UnsafeEntry,
                "manifest-owned artifact is a link, reparse point, or unsupported entry",
            ))
        } else {
            None
        };
        if let Some(debt) = refusal {
            report.cleanup_debt.push(debt);
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        match cleanup_eligible(&manifest, observed_unix_ms, &self.policy) {
            Ok(true) => {}
            Ok(false) => {
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
            Err(debt) => {
                report.cleanup_debt.push(debt);
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
        }

        let mut last_removed = cursor;
        for artifact in &manifest.artifacts {
            if last_removed
                .as_ref()
                .is_some_and(|cursor| artifact.artifact_id <= *cursor)
            {
                continue;
            }
            if shutdown.is_requested() {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Interrupted,
                    "cleanup was interrupted with ownership metadata retained",
                ));
                report.continuation =
                    Some(self.continuation(&request.root_identifier, &selector_name, last_removed));
                let _ = attempt_root.directory.sync();
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
            if let Err(debt) = budget.check_time(elapsed_ms()) {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(debt);
                report.continuation =
                    Some(self.continuation(&request.root_identifier, &selector_name, last_removed));
                let _ = attempt_root.directory.sync();
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
            if let Err(debt) = budget.visit(ContainedEntryKind::File, None, elapsed_ms()) {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(debt);
                report.continuation =
                    Some(self.continuation(&request.root_identifier, &selector_name, last_removed));
                let _ = attempt_root.directory.sync();
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
            if observed.contains_key(&artifact.artifact_id) {
                if attempt_root
                    .directory
                    .remove_file(&artifact.artifact_id)
                    .is_err()
                {
                    report.disposition = PurgeDisposition::Partial;
                    report.cleanup_debt.push(CleanupDebt::new(
                        CleanupDebtKind::Operational,
                        "owned artifact removal failed with owner metadata retained",
                    ));
                    report.continuation = Some(self.continuation(
                        &request.root_identifier,
                        &selector_name,
                        last_removed,
                    ));
                    let _ = attempt_root.directory.sync();
                    let _ = FileExt::unlock(&lock);
                    report.bounds = budget.bounds();
                    return Ok(report);
                }
                report.removed_artifact_count += 1;
            }
            last_removed = Some(artifact.artifact_id.clone());
        }
        if shutdown.is_requested() {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Interrupted,
                "cleanup was interrupted with ownership metadata retained",
            ));
            report.continuation =
                Some(self.continuation(&request.root_identifier, &selector_name, last_removed));
            let _ = attempt_root.directory.sync();
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        let final_entries = match attempt_root.directory.bounded_entries(2) {
            Ok(entries) => entries,
            Err(_) => {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "final owner-metadata revalidation failed",
                ));
                report.continuation =
                    Some(self.continuation(&request.root_identifier, &selector_name, last_removed));
                let _ = attempt_root.directory.sync();
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
        };
        let final_complete = final_entries.complete;
        let mut final_names = std::collections::BTreeSet::new();
        for entry in final_entries.entries {
            let Ok(name) = entry.name.into_string() else {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::InvalidOwnership,
                    "final owner metadata contains a non-UTF-8 child",
                ));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            };
            if entry.kind != ContainedEntryKind::File {
                report.disposition = PurgeDisposition::Partial;
                report.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::UnsafeEntry,
                    "final owner metadata contains an unsafe filesystem entry",
                ));
                let _ = FileExt::unlock(&lock);
                report.bounds = budget.bounds();
                return Ok(report);
            }
            final_names.insert(name);
        }
        if !final_complete
            || final_names
                != ["live.lock".to_owned(), "manifest.json".to_owned()]
                    .into_iter()
                    .collect()
        {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::UnknownChild,
                "attempt contents changed before owner metadata removal",
            ));
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        if attempt_root.directory.sync().is_err()
            || attempt_root.directory.remove_file("manifest.json").is_err()
        {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "artifact cleanup completed but manifest removal failed",
            ));
            report.continuation =
                Some(self.continuation(&request.root_identifier, &selector_name, last_removed));
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        if attempt_root.directory.sync().is_err() {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "manifest removal completed but its directory sync was uncertain",
            ));
            report.continuation = Some(self.continuation(
                &request.root_identifier,
                &selector_name,
                Some(OWNER_METADATA_CURSOR.to_owned()),
            ));
            let _ = FileExt::unlock(&lock);
            report.bounds = budget.bounds();
            return Ok(report);
        }
        if attempt_root.directory.remove_file("live.lock").is_err()
            || attempt_root.directory.sync().is_err()
        {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "owner metadata or empty attempt root could not be removed last",
            ));
            report.continuation = Some(self.continuation(
                &request.root_identifier,
                &selector_name,
                Some(OWNER_METADATA_CURSOR.to_owned()),
            ));
            report.bounds = budget.bounds();
            return Ok(report);
        }
        let _ = FileExt::unlock(&lock);
        drop(lock);
        if attempt_root.remove_empty().is_err() {
            report.disposition = PurgeDisposition::Partial;
            report.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "empty attempt root could not be removed after owner metadata",
            ));
            report.continuation = Some(self.continuation(
                &request.root_identifier,
                &selector_name,
                Some(OWNER_METADATA_CURSOR.to_owned()),
            ));
            report.bounds = budget.bounds();
            return Ok(report);
        }
        report.disposition = PurgeDisposition::Removed;
        report.removed_execution_ids.push(execution_id.to_owned());
        report.kept_execution_ids.clear();
        report.bounds = budget.bounds();
        Ok(report)
    }

    fn validate_request(&self, request: &PurgeRequest) -> Result<(), AttemptError> {
        self.root(&request.root_identifier)?;
        if request.plan_hash != self.plan_hash {
            return Err(AttemptError::InvalidQuery(
                "purge request is not bound to this compiled plan",
            ));
        }
        if let PurgeSelector::Execution(execution_id) = &request.selector {
            validate_execution_id(execution_id)?;
        }
        Ok(())
    }

    fn root(&self, root_identifier: &str) -> Result<&OwnedAttemptRoot, AttemptError> {
        self.roots
            .iter()
            .find(|root| root.identifier == root_identifier)
            .ok_or(AttemptError::InvalidQuery(
                "root identifier is not owned by the compiled query",
            ))
    }

    pub(super) fn continuation(
        &self,
        root_identifier: &str,
        selector: &str,
        cursor: Option<String>,
    ) -> AttemptContinuation {
        let binding = continuation_binding(
            &self.plan_hash,
            root_identifier,
            selector,
            cursor.as_deref(),
        );
        AttemptContinuation {
            schema: CONTINUATION_SCHEMA.to_owned(),
            plan_hash: self.plan_hash,
            root_identifier: root_identifier.to_owned(),
            selector: selector.to_owned(),
            cursor,
            binding,
        }
    }

    fn validate_selector_continuation(
        &self,
        root_identifier: &str,
        selector: &str,
        continuation: Option<&AttemptContinuation>,
    ) -> Result<Option<String>, AttemptError> {
        let Some(continuation) = continuation else {
            return Ok(None);
        };
        validate_continuation(continuation)?;
        if continuation.plan_hash != self.plan_hash
            || continuation.root_identifier != root_identifier
            || continuation.selector != selector
        {
            return Err(AttemptError::InvalidContinuation(
                "continuation is not bound to this compiled plan, root, and selector",
            ));
        }
        let token = blake3::hash(&continuation.to_bytes()?).to_hex().to_string();
        let mut consumed = self
            .consumed_continuations
            .lock()
            .map_err(|_| AttemptError::InvalidContinuation("continuation replay guard failed"))?;
        if !consumed.insert(token) {
            return Err(AttemptError::InvalidContinuation(
                "continuation selector was already consumed",
            ));
        }
        Ok(continuation.cursor.clone())
    }
}
