//! Retained-attempt admission locks, inventory, and artifact reconciliation.

use super::ADMISSION_LOCK_LEAF;
use super::ATTEMPT_NAMESPACE_LEAF;
use super::ArtifactManifest;
use super::ArtifactState;
use super::AttemptContinuation;
use super::AttemptError;
use super::AttemptInspection;
use super::AttemptManifest;
use super::AttemptQueryBounds;
use super::AttemptRoot;
use super::AttemptState;
use super::CONTINUATION_SCHEMA;
use super::CleanupDebt;
use super::CleanupDebtKind;
use super::CleanupDisposition;
use super::MANIFEST_MAX_ARTIFACTS;
use super::OwnedAttemptRoot;
use super::PurgeDisposition;
use super::PurgeSelector;
use super::QueryBudget;
use super::RetainedInventoryEntry;
use super::containment_kind;
use super::destination_root_key;
use super::digest_file;
use super::query::AttemptQuery;
use super::read_manifest_bytes_from_anchor;
use crate::output::containment::AnchoredDirectory;
use crate::output::containment::ContainedEntryKind;
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::ResolvedPublicationPolicy;
use clinker_plan::security::ValidatedPath;
use fs4::FileExt;
use std::collections::BTreeMap;
use std::fs::File;
use std::path::Path;
use std::time::Instant;

pub(super) fn enforce_retained_attempt_admission(
    policy: &ResolvedPublicationPolicy,
    roots: Vec<ValidatedPath>,
    observed_unix_ms: u64,
    admission_locks: &AdmissionLocks,
) -> Result<(), AttemptError> {
    let query = AttemptQuery::for_admission(policy, roots.clone())?;
    let mut retained_by_execution = BTreeMap::new();
    for entry in collect_retained_inventory(&query, observed_unix_ms)? {
        retained_by_execution
            .entry(entry.execution_id.clone())
            .or_insert_with(Vec::new)
            .push(entry);
    }
    for entries in retained_by_execution.values() {
        if !entries.iter().all(|entry| entry.eligible) {
            continue;
        }
        for entry in entries {
            let request = query.purge_execution(&entry.root_identifier, &entry.execution_id)?;
            let mut continuation = None;
            let mut seen = std::collections::BTreeSet::new();
            loop {
                let started = Instant::now();
                let report = query.execute_with_elapsed_inner(
                    &request,
                    observed_unix_ms,
                    continuation.as_ref(),
                    &ShutdownToken::detached(),
                    || u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                    Some(admission_locks),
                )?;
                if matches!(
                    report.disposition(),
                    PurgeDisposition::Removed | PurgeDisposition::AlreadyAbsent
                ) {
                    break;
                }
                let Some(next) = report.continuation().cloned() else {
                    return Err(AttemptError::AggregateAdmissionUnproven(
                        "eligible retained attempt could not be removed",
                    ));
                };
                if !seen.insert(next.to_bytes()?) {
                    return Err(AttemptError::AggregateAdmissionUnproven(
                        "retained cleanup continuation did not advance",
                    ));
                }
                continuation = Some(next);
            }
        }
    }

    let inventory = collect_retained_inventory(
        &AttemptQuery::for_admission(policy, roots)?,
        observed_unix_ms,
    )?;
    let mut retained = BTreeMap::new();
    for entry in inventory {
        let usage = retained.entry(entry.execution_id).or_insert((0_u64, 0_u64));
        usage.0 = usage.0.checked_add(entry.retained_bytes).ok_or(
            AttemptError::AggregateAdmissionUnproven(
                "retained byte accounting overflowed across owned roots",
            ),
        )?;
        usage.1 = usage.1.max(entry.admitted_bytes);
    }
    let retained_count = u64::try_from(retained.len()).map_err(|_| {
        AttemptError::AggregateAdmissionUnproven("retained attempt count overflowed")
    })?;
    if retained_count >= policy.retained_attempt_limit() {
        return Err(AttemptError::RetainedAttemptLimitExceeded {
            retained: retained_count,
            limit: policy.retained_attempt_limit(),
        });
    }
    let retained_bytes = retained.values().try_fold(0_u64, |total, usage| {
        total
            .checked_add(usage.0.max(usage.1))
            .ok_or(AttemptError::AggregateAdmissionUnproven(
                "retained byte accounting overflowed",
            ))
    })?;
    let admission_bytes = policy.explain().estimated_attempt_bytes;
    if retained_bytes
        .checked_add(admission_bytes)
        .is_none_or(|total| total > policy.retained_byte_limit())
    {
        return Err(AttemptError::RetainedByteLimitExceeded {
            retained_bytes,
            admission_bytes,
            limit: policy.retained_byte_limit(),
        });
    }
    Ok(())
}

#[derive(Debug)]
pub(super) struct AdmissionLocks {
    pub(super) _files: Vec<File>,
}

pub(super) fn lock_admission_roots(
    roots: &[ValidatedPath],
) -> Result<AdmissionLocks, AttemptError> {
    let mut canonical_roots = BTreeMap::new();
    for root in roots {
        canonical_roots
            .entry(destination_root_key(root.as_path()))
            .or_insert_with(|| root.clone());
    }
    let mut files = Vec::with_capacity(canonical_roots.len());
    for root in canonical_roots.into_values() {
        let directory = AnchoredDirectory::open(&root)?;
        let namespace = match directory.create_child(ATTEMPT_NAMESPACE_LEAF) {
            Ok(namespace) => namespace,
            Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::AlreadyExists) => {
                directory.open_child(ATTEMPT_NAMESPACE_LEAF)?
            }
            Err(error) => return Err(error.into()),
        };
        files.push(lock_admission_namespace(&namespace)?);
    }
    Ok(AdmissionLocks { _files: files })
}

fn open_admission_lock(namespace: &AnchoredDirectory) -> Result<File, AttemptError> {
    Ok(match namespace.create_file(ADMISSION_LOCK_LEAF) {
        Ok(file) => file,
        Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::AlreadyExists) => {
            namespace.open_file(ADMISSION_LOCK_LEAF)?
        }
        Err(error) => return Err(error.into()),
    })
}

pub(super) fn lock_admission_namespace(
    namespace: &AnchoredDirectory,
) -> Result<File, AttemptError> {
    let file = open_admission_lock(namespace)?;
    FileExt::lock(&file).map_err(|source| AttemptError::Io {
        operation: "lock retained-attempt admission root",
        path: namespace.path().join(ADMISSION_LOCK_LEAF),
        source,
    })?;
    Ok(file)
}

pub(super) fn try_lock_admission_namespace(
    namespace: &AnchoredDirectory,
) -> Result<Option<File>, AttemptError> {
    let file = open_admission_lock(namespace)?;
    match FileExt::try_lock(&file) {
        Ok(()) => Ok(Some(file)),
        Err(fs4::TryLockError::WouldBlock) => Ok(None),
        Err(error) => Err(AttemptError::Io {
            operation: "lock retained-attempt inventory for cleanup",
            path: namespace.path().join(ADMISSION_LOCK_LEAF),
            source: error.into(),
        }),
    }
}

fn collect_retained_inventory(
    query: &AttemptQuery,
    observed_unix_ms: u64,
) -> Result<Vec<RetainedInventoryEntry>, AttemptError> {
    let root_ids = query
        .owned_root_ids()
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    let mut inventory = Vec::new();
    for root_identifier in root_ids {
        let mut continuation = None;
        let mut seen = std::collections::BTreeSet::new();
        loop {
            let page = query.list(&root_identifier, observed_unix_ms, continuation.as_ref())?;
            let bounded_stop = page.cleanup_debt().iter().all(|debt| {
                matches!(
                    debt.kind(),
                    CleanupDebtKind::EntryBudget | CleanupDebtKind::TimeBudget
                )
            });
            if !page.cleanup_debt().is_empty() && (!bounded_stop || page.continuation().is_none()) {
                return Err(AttemptError::AggregateAdmissionUnproven(
                    "retained inventory contains ambiguous cleanup debt",
                ));
            }
            for entry in page.entries() {
                let inspection = entry.inspection();
                let retained_bytes =
                    inspection
                        .retained_bytes()
                        .ok_or(AttemptError::AggregateAdmissionUnproven(
                            "retained physical byte ownership could not be established",
                        ))?;
                inventory.push(RetainedInventoryEntry {
                    root_identifier: root_identifier.clone(),
                    execution_id: inspection.execution_id().to_owned(),
                    retained_bytes,
                    admitted_bytes: inspection.admitted_bytes,
                    eligible: inspection.is_eligible(),
                });
            }
            let Some(next) = page.continuation().cloned() else {
                break;
            };
            if !seen.insert(next.to_bytes()?) {
                return Err(AttemptError::AggregateAdmissionUnproven(
                    "retained inventory continuation did not advance",
                ));
            }
            continuation = Some(next);
        }
    }
    Ok(inventory)
}

pub(super) fn inspect_owned_attempt(
    root: &OwnedAttemptRoot,
    execution_id: &str,
    observed_unix_ms: u64,
    policy: &ResolvedPublicationPolicy,
    budget: &mut QueryBudget,
) -> AttemptInspection {
    let mut inspection = AttemptInspection {
        execution_id: execution_id.to_owned(),
        disposition: CleanupDisposition::Kept,
        state: None,
        created_unix_ms: None,
        eligible_after_unix_ms: None,
        retained_bytes: None,
        admitted_bytes: 0,
        artifact_ids: Vec::new(),
        artifact_states: Vec::new(),
        cleanup_debt: Vec::new(),
        bounds: budget.bounds(),
        physical_path: None,
        eligible: false,
        owner_metadata_only: false,
    };
    let attempt_root = match AttemptRoot::open(&root.destination, execution_id) {
        Ok(Some(attempt_root)) => attempt_root,
        Ok(None) => {
            inspection.disposition = CleanupDisposition::AlreadyAbsent;
            inspection.bounds = budget.bounds();
            return inspection;
        }
        Err(_) => {
            inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::UnsafeEntry,
                "execution directory failed handle-relative confinement checks",
            ));
            inspection.bounds = budget.bounds();
            return inspection;
        }
    };
    inspection.physical_path = Some(attempt_root.path.clone());
    let mut entries = match attempt_root
        .directory
        .bounded_entries(MANIFEST_MAX_ARTIFACTS.saturating_add(3))
    {
        Ok(entries) => entries,
        Err(_) => {
            inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "attempt directory enumeration failed",
            ));
            inspection.bounds = budget.bounds();
            return inspection;
        }
    };
    entries
        .entries
        .sort_by(|left, right| left.name.cmp(&right.name));
    let mut observed = BTreeMap::new();
    for entry in entries.entries {
        let Ok(name) = entry.name.into_string() else {
            inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::InvalidOwnership,
                "attempt contains a non-UTF-8 child",
            ));
            continue;
        };
        if observed
            .insert(name, (entry.kind, entry.size_bytes))
            .is_some()
        {
            inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::InvalidOwnership,
                "attempt contains duplicate child identities",
            ));
        }
    }
    if !entries.complete {
        inspection.cleanup_debt.push(CleanupDebt::new(
            CleanupDebtKind::EntryBudget,
            "attempt exceeds the bounded manifest ownership inventory",
        ));
        inspection.bounds = budget.bounds();
        return inspection;
    }
    if observed.len() == 1
        && observed
            .get("live.lock")
            .is_some_and(|(kind, _)| *kind == ContainedEntryKind::File)
    {
        match attempt_root.directory.open_file("live.lock") {
            Ok(lock) if FileExt::try_lock(&lock).is_ok() => {
                let _ = FileExt::unlock(&lock);
                inspection.owner_metadata_only = true;
                inspection.eligible = true;
                inspection.retained_bytes = Some(0);
            }
            Ok(_) => inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::LiveAttempt,
                "terminal owner metadata is still locked by a live writer",
            )),
            Err(_) => inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "terminal owner metadata could not be reopened through its retained handle",
            )),
        }
        inspection.bounds = budget.bounds();
        return inspection;
    }
    if !observed
        .get("live.lock")
        .is_some_and(|(kind, _)| *kind == ContainedEntryKind::File)
        || !observed
            .get("manifest.json")
            .is_some_and(|(kind, _)| *kind == ContainedEntryKind::File)
    {
        inspection.cleanup_debt.push(CleanupDebt::new(
            CleanupDebtKind::InvalidOwnership,
            "attempt ownership metadata is missing or not a regular file",
        ));
        inspection.bounds = budget.bounds();
        return inspection;
    }
    if observed.values().any(|(kind, _)| {
        matches!(
            kind,
            ContainedEntryKind::LinkOrReparse
                | ContainedEntryKind::Directory
                | ContainedEntryKind::Other
        )
    }) {
        inspection.cleanup_debt.push(CleanupDebt::new(
            CleanupDebtKind::UnsafeEntry,
            "attempt contains a link, reparse point, directory, or unsupported entry",
        ));
    }

    let manifest_bytes = match read_manifest_bytes_from_anchor(&attempt_root.directory) {
        Ok(bytes) => bytes,
        Err(error) => {
            inspection.cleanup_debt.push(manifest_cleanup_debt(&error));
            inspection.bounds = budget.bounds();
            return inspection;
        }
    };
    if let Err(debt) = budget.consume_bytes(manifest_bytes.len()) {
        inspection.cleanup_debt.push(debt);
        inspection.bounds = budget.bounds();
        return inspection;
    }
    let manifest = match AttemptManifest::from_bytes(&manifest_bytes, observed_unix_ms) {
        Ok(manifest) => manifest,
        Err(error) => {
            inspection.cleanup_debt.push(manifest_cleanup_debt(&error));
            inspection.bounds = budget.bounds();
            return inspection;
        }
    };
    if manifest.execution_id != execution_id {
        inspection.cleanup_debt.push(CleanupDebt::new(
            CleanupDebtKind::InvalidOwnership,
            "manifest execution identity does not match the typed selector",
        ));
    }
    inspection.state = Some(manifest.state);
    inspection.created_unix_ms = Some(manifest.created_unix_ms);
    inspection.eligible_after_unix_ms = Some(manifest.eligible_after_unix_ms);
    inspection.admitted_bytes = manifest.admitted_bytes;
    let mut retained_bytes = Some(0_u64);
    let expected = manifest
        .artifacts
        .iter()
        .map(|artifact| {
            if artifact.destination_root_id.as_deref() == Some(root.identifier.as_str()) {
                artifact
                    .quarantine_leaf
                    .as_deref()
                    .unwrap_or(artifact.artifact_id.as_str())
            } else {
                artifact.artifact_id.as_str()
            }
        })
        .chain(["live.lock", "manifest.json"])
        .collect::<std::collections::BTreeSet<_>>();
    if observed
        .keys()
        .any(|name| !expected.contains(name.as_str()))
    {
        inspection.cleanup_debt.push(CleanupDebt::new(
            CleanupDebtKind::UnknownChild,
            "attempt contains a child not named by its ownership manifest",
        ));
    }
    for artifact in &manifest.artifacts {
        let quarantine_leaf =
            if artifact.destination_root_id.as_deref() == Some(root.identifier.as_str()) {
                artifact
                    .quarantine_leaf
                    .as_deref()
                    .unwrap_or(artifact.artifact_id.as_str())
            } else {
                artifact.artifact_id.as_str()
            };
        match observed.get(quarantine_leaf) {
            Some((ContainedEntryKind::File, size_bytes)) => {
                inspection.artifact_ids.push(artifact.artifact_id.clone());
                match attempt_root.directory.open_file(quarantine_leaf) {
                    Ok(_) => match size_bytes {
                        Some(size_bytes) => {
                            if let Some(total) = retained_bytes {
                                retained_bytes = total.checked_add(*size_bytes);
                                if retained_bytes.is_none() {
                                    inspection.cleanup_debt.push(CleanupDebt::new(
                                        CleanupDebtKind::Operational,
                                        "owned artifact byte accounting overflowed",
                                    ));
                                }
                            }
                            if artifact.state != ArtifactState::Promoting {
                                match usize::try_from(*size_bytes) {
                                    Ok(size) => {
                                        if let Err(debt) = budget.consume_bytes(size) {
                                            inspection.cleanup_debt.push(debt);
                                        }
                                    }
                                    Err(_) => {
                                        inspection.cleanup_debt.push(CleanupDebt::new(
                                            CleanupDebtKind::ByteBudget,
                                            "owned artifact exceeds the addressable byte budget",
                                        ));
                                        retained_bytes = None;
                                    }
                                }
                            }
                        }
                        None => {
                            retained_bytes = None;
                            inspection.cleanup_debt.push(CleanupDebt::new(
                                CleanupDebtKind::Operational,
                                "owned artifact size could not be established handle-relatively",
                            ));
                        }
                    },
                    Err(_) => {
                        retained_bytes = None;
                        inspection.cleanup_debt.push(CleanupDebt::new(
                            CleanupDebtKind::Operational,
                            "owned artifact could not be opened through its retained handle",
                        ));
                    }
                }
            }
            None => {}
            Some(_) => inspection.cleanup_debt.push(CleanupDebt::new(
                CleanupDebtKind::UnsafeEntry,
                "manifest-owned artifact is not a regular file",
            )),
        }
        let reconciled = match reconcile_promoting_artifact(root, &attempt_root, artifact, budget) {
            Ok(state) => state,
            Err(debt) => {
                inspection.cleanup_debt.push(debt);
                artifact.state
            }
        };
        inspection
            .artifact_states
            .push((artifact.artifact_id.clone(), reconciled));
    }
    inspection.retained_bytes = retained_bytes;

    match attempt_root.directory.open_file("live.lock") {
        Ok(lock) => {
            if FileExt::try_lock(&lock).is_err() {
                inspection.cleanup_debt.push(CleanupDebt::new(
                    CleanupDebtKind::LiveAttempt,
                    "attempt liveness lock is held by a writer",
                ));
            } else {
                let _ = FileExt::unlock(&lock);
            }
        }
        Err(_) => inspection.cleanup_debt.push(CleanupDebt::new(
            CleanupDebtKind::InvalidOwnership,
            "attempt liveness metadata could not be opened",
        )),
    }

    inspection.eligible = match cleanup_eligible(&manifest, observed_unix_ms, policy) {
        Ok(eligible) => eligible,
        Err(debt) => {
            inspection.cleanup_debt.push(debt);
            false
        }
    } && !inspection.cleanup_debt.iter().any(|debt| {
        matches!(
            debt.kind,
            CleanupDebtKind::LiveAttempt
                | CleanupDebtKind::InvalidOwnership
                | CleanupDebtKind::InvalidManifest
                | CleanupDebtKind::UnknownChild
                | CleanupDebtKind::UnsafeEntry
                | CleanupDebtKind::ClockAmbiguous
        )
    });
    inspection.bounds = budget.bounds();
    inspection
}

fn reconcile_promoting_artifact(
    root: &OwnedAttemptRoot,
    attempt_root: &AttemptRoot,
    artifact: &ArtifactManifest,
    budget: &mut QueryBudget,
) -> Result<ArtifactState, CleanupDebt> {
    if artifact.state != ArtifactState::Promoting
        || artifact.destination_root_id.as_deref() != Some(root.identifier.as_str())
    {
        return Ok(artifact.state);
    }
    let final_leaf = artifact.final_leaf.as_deref().ok_or_else(|| {
        CleanupDebt::new(
            CleanupDebtKind::InvalidManifest,
            "promotion intent is missing its final leaf",
        )
    })?;
    let quarantine_leaf = artifact.quarantine_leaf.as_deref().ok_or_else(|| {
        CleanupDebt::new(
            CleanupDebtKind::InvalidManifest,
            "promotion intent is missing its quarantine leaf",
        )
    })?;
    let destination = AnchoredDirectory::open(&root.destination).map_err(|_| {
        CleanupDebt::new(
            CleanupDebtKind::Operational,
            "promotion destination could not be opened through its retained root",
        )
    })?;
    match attempt_root.directory.open_file(quarantine_leaf) {
        Ok(mut quarantine) => {
            consume_reconciliation_bytes(&quarantine, budget)?;
            let (size, digest) =
                digest_file(&mut quarantine, &attempt_root.path.join(quarantine_leaf)).map_err(
                    |_| {
                        CleanupDebt::new(
                            CleanupDebtKind::Operational,
                            "quarantine promotion evidence could not be digested",
                        )
                    },
                )?;
            if size == artifact.size_bytes && digest == artifact.blake3_hex {
                return Ok(ArtifactState::Unpublished);
            }
            return Err(CleanupDebt::new(
                CleanupDebtKind::InvalidOwnership,
                "quarantine promotion evidence does not match durable intent",
            ));
        }
        Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {}
        Err(_) => {
            return Err(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "quarantine promotion evidence could not be inspected handle-relatively",
            ));
        }
    }

    match destination.open_file(final_leaf) {
        Ok(mut final_file) => {
            consume_reconciliation_bytes(&final_file, budget)?;
            let (size, digest) = digest_file(
                &mut final_file,
                &root.destination.as_path().join(final_leaf),
            )
            .map_err(|_| {
                CleanupDebt::new(
                    CleanupDebtKind::Operational,
                    "visible promotion evidence could not be digested",
                )
            })?;
            if size == artifact.size_bytes && digest == artifact.blake3_hex {
                Ok(ArtifactState::VisibleUnsynchronized)
            } else {
                Err(CleanupDebt::new(
                    CleanupDebtKind::InvalidOwnership,
                    "visible promotion evidence does not match durable intent",
                ))
            }
        }
        Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {
            Err(CleanupDebt::new(
                CleanupDebtKind::Operational,
                "neither final nor quarantine promotion evidence could be reopened",
            ))
        }
        Err(_) => Err(CleanupDebt::new(
            CleanupDebtKind::Operational,
            "promotion destination could not be inspected handle-relatively",
        )),
    }
}

fn consume_reconciliation_bytes(file: &File, budget: &mut QueryBudget) -> Result<(), CleanupDebt> {
    let size = file.metadata().map_err(|_| {
        CleanupDebt::new(
            CleanupDebtKind::Operational,
            "promotion evidence size could not be inspected",
        )
    })?;
    let size = usize::try_from(size.len()).map_err(|_| {
        CleanupDebt::new(
            CleanupDebtKind::ByteBudget,
            "promotion evidence exceeds the addressable byte budget",
        )
    })?;
    budget.consume_bytes(size)
}

pub(super) fn cleanup_eligible(
    manifest: &AttemptManifest,
    observed_unix_ms: u64,
    policy: &ResolvedPublicationPolicy,
) -> Result<bool, CleanupDebt> {
    if manifest.created_unix_ms > observed_unix_ms
        || manifest.eligible_after_unix_ms < manifest.created_unix_ms
    {
        return Err(CleanupDebt::new(
            CleanupDebtKind::ClockAmbiguous,
            "durable attempt timestamps are inconsistent with the observation clock",
        ));
    }
    let eligible_after = match manifest.state {
        AttemptState::Complete => manifest.created_unix_ms,
        AttemptState::Incomplete | AttemptState::Abandoned => {
            let retention_ms = policy
                .failed_retention_seconds()
                .checked_mul(1_000)
                .ok_or_else(|| {
                    CleanupDebt::new(
                        CleanupDebtKind::ClockAmbiguous,
                        "failed-attempt retention overflows the durable clock",
                    )
                })?;
            manifest
                .created_unix_ms
                .checked_add(retention_ms)
                .ok_or_else(|| {
                    CleanupDebt::new(
                        CleanupDebtKind::ClockAmbiguous,
                        "failed-attempt eligibility overflows the durable clock",
                    )
                })?
        }
        AttemptState::Staging | AttemptState::Ready | AttemptState::Publishing => {
            manifest.eligible_after_unix_ms
        }
    };
    Ok(eligible_after <= observed_unix_ms)
}

pub(super) fn manifest_cleanup_debt(error: &AttemptError) -> CleanupDebt {
    match error {
        AttemptError::InvalidManifest(
            "eligible clock precedes attempt creation"
            | "attempt creation clock is later than observation clock",
        ) => CleanupDebt::new(
            CleanupDebtKind::ClockAmbiguous,
            "durable attempt timestamps are inconsistent with the observation clock",
        ),
        _ => CleanupDebt::new(
            CleanupDebtKind::InvalidManifest,
            "attempt manifest is malformed, unsupported, or unreadable",
        ),
    }
}

pub(super) fn is_budget_debt(kind: CleanupDebtKind) -> bool {
    matches!(
        kind,
        CleanupDebtKind::EntryBudget
            | CleanupDebtKind::ByteBudget
            | CleanupDebtKind::TimeBudget
            | CleanupDebtKind::MonotonicClock
    )
}

pub(super) fn purge_selector_name(selector: &PurgeSelector) -> String {
    match selector {
        PurgeSelector::Execution(execution_id) => format!("purge-execution:{execution_id}"),
        PurgeSelector::Expired => "purge-expired".to_owned(),
    }
}

pub(super) fn validate_continuation(
    continuation: &AttemptContinuation,
) -> Result<(), AttemptError> {
    if continuation.schema != CONTINUATION_SCHEMA {
        return Err(AttemptError::InvalidContinuation(
            "unsupported attempt continuation schema",
        ));
    }
    if continuation.root_identifier.len() != 64
        || !continuation
            .root_identifier
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        return Err(AttemptError::InvalidContinuation(
            "continuation root identifier is invalid",
        ));
    }
    if continuation.selector != "list"
        && !continuation.selector.starts_with("purge-execution:")
        && continuation.selector != "purge-expired"
    {
        return Err(AttemptError::InvalidContinuation(
            "continuation selector is unsupported",
        ));
    }
    if continuation.cursor.as_ref().is_some_and(|cursor| {
        cursor.len() > 128 || cursor.is_empty() || cursor.contains(['/', '\\'])
    }) {
        return Err(AttemptError::InvalidContinuation(
            "continuation cursor is invalid",
        ));
    }
    if continuation.binding
        != continuation_binding(
            &continuation.plan_hash,
            &continuation.root_identifier,
            &continuation.selector,
            continuation.cursor.as_deref(),
        )
    {
        return Err(AttemptError::InvalidContinuation(
            "continuation binding does not match its selector and cursor",
        ));
    }
    Ok(())
}

pub(super) fn validate_root_identifier(identifier: &str) -> Result<(), AttemptError> {
    if identifier.len() == 64
        && identifier
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
    {
        Ok(())
    } else {
        Err(AttemptError::InvalidManifest(
            "destination_root_id must be 64 lowercase hexadecimal characters",
        ))
    }
}

pub(super) fn continuation_binding(
    plan_hash: &[u8; 32],
    root_identifier: &str,
    selector: &str,
    cursor: Option<&str>,
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(CONTINUATION_SCHEMA.as_bytes());
    hasher.update(&[0]);
    hasher.update(plan_hash);
    hasher.update(&[0]);
    hasher.update(root_identifier.as_bytes());
    hasher.update(&[0]);
    hasher.update(selector.as_bytes());
    hasher.update(&[0]);
    if let Some(cursor) = cursor {
        hasher.update(cursor.as_bytes());
    }
    *hasher.finalize().as_bytes()
}

pub(super) fn owned_root_identifier(path: &Path) -> String {
    blake3::hash(destination_root_key(path).as_bytes())
        .to_hex()
        .to_string()
}

pub(super) fn legacy_inspection(
    execution_id: &str,
    disposition: CleanupDisposition,
) -> AttemptInspection {
    AttemptInspection {
        execution_id: execution_id.to_owned(),
        disposition,
        state: None,
        created_unix_ms: None,
        eligible_after_unix_ms: None,
        retained_bytes: None,
        admitted_bytes: 0,
        artifact_ids: Vec::new(),
        artifact_states: Vec::new(),
        cleanup_debt: Vec::new(),
        bounds: AttemptQueryBounds::default(),
        physical_path: None,
        eligible: disposition == CleanupDisposition::Removed,
        owner_metadata_only: false,
    }
}
