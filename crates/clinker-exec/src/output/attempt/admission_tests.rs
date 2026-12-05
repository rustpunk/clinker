//! Forced schedules at the retained-inventory boundary, without timing races.

use super::ADMISSION_LOCK_LEAF;
use super::ATTEMPT_NAMESPACE_LEAF;
use super::ArtifactKind;
use super::ArtifactRegistration;
use super::AttemptArtifactWriter;
use super::AttemptError;
use super::AttemptFault;
use super::CleanupDebtKind;
use super::CleanupDisposition;
use super::OWNER_METADATA_CURSOR;
use super::PurgeDisposition;
use super::PurgeSelector;
use super::destination_root_key;
use super::publication::AttemptPublication;
use super::query::AttemptQuery;
use super::reconcile::AdmissionLocks;
use super::reconcile::enforce_retained_attempt_admission;
use super::reconcile::lock_admission_roots;
use super::reconcile::purge_selector_name;
use crate::output::containment::PromotionDisposition;
use crate::output::staging::OutputStagingRegistry;
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::ClinkerToml;
use clinker_plan::config::ResolvedPublicationPolicy;
use clinker_plan::security::ValidatedPath;
use clinker_plan::security::validate_path;
use fs4::FileExt;
use std::cell::RefCell;
use std::fs::File;
use std::io::Write;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;

const EXECUTION: &str = "018f47a2-9a41-7a27-b4d6-4f7137e3c159";

thread_local! {
    static CLEANUP_BOUNDARY: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

pub(super) fn during_completed_metadata_removal() {
    let hook = CLEANUP_BOUNDARY.with(|hook| hook.borrow_mut().take());
    if let Some(hook) = hook {
        hook();
    }
}

fn validated(root: &Path, leaf: &str) -> ValidatedPath {
    validate_path(Path::new(leaf), root, false).expect("fixture path")
}

fn policy(root: &Path, bytes: u64) -> ResolvedPublicationPolicy {
    ClinkerToml::parse(&format!(
        "[storage.publication]\nmax_attempt_bytes = \"100B\"\nretained_byte_limit = \"{bytes}B\"\nmin_free_bytes = \"1B\"\n"
    ))
    .expect("fixture config")
    .storage
    .publication
    .resolve(root, 100, 8_000_000_000)
    .expect("fixture policy")
}

fn staging_attempt(
    root: &Path,
    policy: ResolvedPublicationPolicy,
) -> (
    AttemptPublication,
    AttemptArtifactWriter,
    OutputStagingRegistry,
) {
    let registry = OutputStagingRegistry::default();
    let (attempt, mut writers) = AttemptPublication::create_run(
        policy,
        &registry,
        EXECUTION,
        1_000,
        u64::MAX,
        vec![
            ArtifactRegistration::new(
                ArtifactKind::Primary,
                "output",
                "result.bin",
                validated(root, "result.bin"),
                PromotionDisposition::Replace,
            )
            .expect("registration"),
        ],
    )
    .expect("first admission");
    (attempt, writers.remove(0), registry)
}

fn admit(
    policy: &ResolvedPublicationPolicy,
    roots: Vec<ValidatedPath>,
) -> Result<(), AttemptError> {
    let locks = lock_admission_roots(&roots)?;
    enforce_retained_attempt_admission(policy, roots, 1_000, &locks)
}

#[test]
fn admission_never_observes_completed_metadata_removal() {
    let root = tempfile::tempdir().expect("destination");
    let destination = validated(root.path(), ".");
    let policy = policy(root.path(), 1_000);
    let registry = OutputStagingRegistry::default();
    let (mut attempt, mut writers) = AttemptPublication::create_run(
        policy.clone(),
        &registry,
        EXECUTION,
        1_000,
        301_000,
        vec![
            ArtifactRegistration::new(
                ArtifactKind::Primary,
                "output",
                "result.bin",
                validated(root.path(), "result.bin"),
                PromotionDisposition::Replace,
            )
            .expect("registration"),
        ],
    )
    .expect("first admission");
    writers[0].file_mut().write_all(b"artifact").expect("write");
    attempt.mark_ready(writers[0].artifact_id()).expect("ready");
    drop(writers);

    let observed = Rc::new(RefCell::new(None));
    let hook_observed = observed.clone();
    let hook_root = destination.clone();
    let hook_policy = policy.clone();
    CLEANUP_BOUNDARY.with(|hook| {
        *hook.borrow_mut() = Some(Box::new(move || {
            // This is the actual metadata-last gap: the execution directory
            // and live.lock still exist, but manifest.json has been removed.
            // A competing process either owns the root mutex and inventories
            // this gap, or must defer its inventory until cleanup completes.
            let lock = File::open(
                hook_root
                    .as_path()
                    .join(ATTEMPT_NAMESPACE_LEAF)
                    .join(ADMISSION_LOCK_LEAF),
            )
            .expect("independent root lock handle");
            let result = match FileExt::try_lock(&lock) {
                Ok(()) => enforce_retained_attempt_admission(
                    &hook_policy,
                    vec![hook_root],
                    1_000,
                    &AdmissionLocks { _files: vec![lock] },
                ),
                Err(fs4::TryLockError::WouldBlock) => Ok(()),
                Err(error) => panic!("root lock probe failed: {error}"),
            };
            *hook_observed.borrow_mut() = Some(result);
        }));
    });
    assert!(
        attempt
            .publish(&registry, &ShutdownToken::detached())
            .expect("publication")
            .expect("publication gate")
            .is_complete()
    );
    observed
        .borrow_mut()
        .take()
        .expect("cleanup boundary reached")
        .expect("a sibling admission must never inspect partial owner metadata");
    let _locks =
        lock_admission_roots(std::slice::from_ref(&destination)).expect("root lock released");
    enforce_retained_attempt_admission(&policy, vec![destination], 1_000, &_locks)
        .expect("admission succeeds after cleanup");
}

#[test]
fn live_writers_remain_admissible_and_charge_physical_bytes_beyond_reservation() {
    let root = tempfile::tempdir().expect("destination");
    let policy = policy(root.path(), 250);
    let (attempt, mut writer, _registry) = staging_attempt(root.path(), policy.clone());
    writer.file_mut().write_all(&[1; 140]).expect("write");
    // Keeping both the writer and its live owner open must not retain the
    // admission mutex for the whole pipeline.
    admit(&policy, vec![validated(root.path(), ".")]).expect("live sibling has capacity");
    writer
        .file_mut()
        .write_all(&[1; 11])
        .expect("exceed reservation");
    let error = admit(&policy, vec![validated(root.path(), ".")]).expect_err("physical cap");
    assert!(matches!(
        error,
        AttemptError::RetainedByteLimitExceeded {
            retained_bytes: 151,
            admission_bytes: 100,
            limit: 250,
        }
    ));
    drop(writer);
    drop(attempt);
    let error = admit(&policy, vec![validated(root.path(), ".")]).expect_err("crashed owner cap");
    assert!(matches!(
        error,
        AttemptError::RetainedByteLimitExceeded {
            retained_bytes: 151,
            ..
        }
    ));
}

#[test]
fn live_local_copy_counts_both_roots_and_successful_copy_releases_source_charge() {
    let destination = tempfile::tempdir().expect("destination");
    let spool = tempfile::tempdir().expect("spool");
    let policy = ClinkerToml::parse(&format!(
        "[storage.publication]\nmode = \"local_then_publish\"\nlocal_spool_dir = {:?}\nmax_attempt_bytes = \"100B\"\nretained_byte_limit = \"250B\"\nmin_free_bytes = \"1B\"\n",
        spool.path().to_str().expect("spool path"),
    ))
    .expect("local-copy config")
    .storage.publication.resolve(destination.path(), 100, 8_000_000_000)
    .expect("local-copy policy");
    let (mut attempt, mut writer, _registry) = staging_attempt(destination.path(), policy.clone());
    writer.file_mut().write_all(&[1; 80]).expect("local source");
    let artifact_id = writer.artifact_id().to_owned();
    drop(writer);
    let destination_key = destination_root_key(destination.path());
    attempt.set_fault_for_testing(AttemptFault::DestinationFileSync);
    attempt
        .mark_ready(&artifact_id)
        .expect_err("failed destination synchronization retains both copies");
    let roots = vec![
        validated(destination.path(), "."),
        validated(spool.path(), "."),
    ];
    let error = admit(&policy, roots.clone()).expect_err("both physical copies exceed headroom");
    assert!(matches!(
        error,
        AttemptError::RetainedByteLimitExceeded {
            retained_bytes: 160,
            ..
        }
    ));
    attempt
        .remove_artifact_in_root(&destination_key, &artifact_id)
        .expect("reset copy seam");
    attempt.fault = None;
    attempt
        .mark_ready(&artifact_id)
        .expect("successful verified copy");
    admit(&policy, roots).expect("only destination bytes remain charged");
}

#[test]
fn malformed_live_and_crashed_manifests_still_fail_admission() {
    for crashed in [false, true] {
        let root = tempfile::tempdir().expect("destination");
        let policy = policy(root.path(), 1_000);
        let (attempt, writer, _registry) = staging_attempt(root.path(), policy.clone());
        std::fs::write(attempt.manifest_path(), b"malformed manifest").expect("damage manifest");
        let owner = if crashed {
            drop(writer);
            drop(attempt);
            None
        } else {
            Some((attempt, writer))
        };
        assert!(matches!(
            admit(&policy, vec![validated(root.path(), ".")]),
            Err(AttemptError::AggregateAdmissionUnproven(_))
        ));
        drop(owner);
    }
}

#[test]
fn public_purge_defers_contended_inventory_then_removes_the_attempt() {
    let root = tempfile::tempdir().expect("destination");
    let destination = validated(root.path(), ".");
    let policy = policy(root.path(), 1_000);
    let attempt = AttemptPublication::create(destination.clone(), EXECUTION, 1_000, 1_001)
        .expect("orphan fixture");
    let path = attempt.attempt_root().to_path_buf();
    drop(attempt);
    let query = AttemptQuery::for_admission(&policy, vec![destination.clone()]).expect("query");
    let request = query
        .purge_execution(query.owned_root_ids()[0], EXECUTION)
        .expect("request");
    let locks =
        lock_admission_roots(std::slice::from_ref(&destination)).expect("competing inventory");
    let report = query
        .execute(&request, 2_000, None, &ShutdownToken::detached())
        .expect("bounded purge");
    assert_eq!(report.disposition(), PurgeDisposition::Kept);
    assert!(
        report
            .cleanup_debt()
            .iter()
            .any(|debt| debt.kind() == CleanupDebtKind::Operational)
    );
    assert!(path.exists());
    assert_eq!(
        AttemptPublication::cleanup(destination, EXECUTION, 2_000)
            .expect("legacy cleanup defers")
            .disposition(),
        CleanupDisposition::Kept
    );
    drop(locks);
    let report = query
        .execute(&request, 2_000, None, &ShutdownToken::detached())
        .expect("retry purge");
    assert_eq!(report.disposition(), PurgeDisposition::Removed);
    assert!(!path.exists());
}

#[test]
fn owner_metadata_retry_preserves_continuation_on_contended_inventory() {
    let root = tempfile::tempdir().expect("destination");
    let destination = validated(root.path(), ".");
    let policy = policy(root.path(), 1_000);
    let attempt = AttemptPublication::create(destination.clone(), EXECUTION, 1_000, 1_001)
        .expect("orphan fixture");
    let path = attempt.attempt_root().to_path_buf();
    std::fs::remove_file(attempt.manifest_path()).expect("simulate metadata-last state");
    drop(attempt);
    let query = AttemptQuery::for_admission(&policy, vec![destination.clone()]).expect("query");
    let root_id = query.owned_root_ids()[0];
    let request = query.purge_execution(root_id, EXECUTION).expect("request");
    let selector = purge_selector_name(&PurgeSelector::Execution(EXECUTION.to_owned()));
    let continuation =
        query.continuation(root_id, &selector, Some(OWNER_METADATA_CURSOR.to_owned()));
    let locks =
        lock_admission_roots(std::slice::from_ref(&destination)).expect("competing inventory");
    let report = query
        .execute(
            &request,
            2_000,
            Some(&continuation),
            &ShutdownToken::detached(),
        )
        .expect("bounded owner-metadata retry");
    assert_eq!(report.disposition(), PurgeDisposition::Partial);
    assert!(
        report
            .cleanup_debt()
            .iter()
            .any(|debt| debt.kind() == CleanupDebtKind::Operational)
    );
    let next = report
        .continuation()
        .cloned()
        .expect("owner-metadata cursor must be preserved on contention");
    assert_eq!(next.cursor.as_deref(), Some(OWNER_METADATA_CURSOR));
    assert!(path.exists());
    drop(locks);
    let retry_query = AttemptQuery::for_admission(&policy, vec![destination]).expect("retry query");
    let retry_request = retry_query
        .purge_execution(retry_query.owned_root_ids()[0], EXECUTION)
        .expect("retry request");
    let report = retry_query
        .execute(
            &retry_request,
            2_000,
            Some(&next),
            &ShutdownToken::detached(),
        )
        .expect("retry owner-metadata purge");
    assert_eq!(report.disposition(), PurgeDisposition::Removed);
    assert!(!path.exists());
}

#[test]
fn purging_an_absent_attempt_does_not_create_an_internal_namespace() {
    let root = tempfile::tempdir().expect("destination");
    let destination = validated(root.path(), ".");
    let query = AttemptQuery::for_admission(&policy(root.path(), 1_000), vec![destination.clone()])
        .expect("query");
    let request = query
        .purge_execution(query.owned_root_ids()[0], EXECUTION)
        .expect("request");
    let report = query
        .execute(&request, 2_000, None, &ShutdownToken::detached())
        .expect("absent purge");
    assert_eq!(report.disposition(), PurgeDisposition::AlreadyAbsent);
    assert_eq!(
        AttemptPublication::cleanup(destination, EXECUTION, 2_000)
            .expect("legacy absent cleanup")
            .disposition(),
        CleanupDisposition::AlreadyAbsent
    );
    assert!(!root.path().join(ATTEMPT_NAMESPACE_LEAF).exists());
}

#[test]
fn opposite_root_order_attempts_can_write_and_publish_concurrently() {
    let first = tempfile::tempdir().expect("first destination");
    let second = tempfile::tempdir().expect("second destination");
    let barrier = Arc::new(std::sync::Barrier::new(2));
    let (completed, results) = std::sync::mpsc::channel();
    let handles = (0..2)
        .map(|index| {
            let first = first.path().to_path_buf();
            let second = second.path().to_path_buf();
            let barrier = barrier.clone();
            let completed = completed.clone();
            std::thread::spawn(move || {
                let registry = OutputStagingRegistry::default();
                let roots = if index == 0 {
                    [&first, &second]
                } else {
                    [&second, &first]
                };
                let execution = format!("018f47a2-9a41-7a27-b4d6-4f7137e3c16{index}");
                let registrations = roots
                    .into_iter()
                    .enumerate()
                    .map(|(position, root)| {
                        let leaf = format!("output-{index}-{position}.bin");
                        ArtifactRegistration::new(
                            ArtifactKind::Primary,
                            &leaf,
                            &leaf,
                            validated(root, &leaf),
                            PromotionDisposition::Replace,
                        )
                        .expect("registration")
                    })
                    .collect();
                let (mut attempt, mut writers) = AttemptPublication::create_run(
                    policy(&first, 1_000),
                    &registry,
                    &execution,
                    1_000,
                    u64::MAX,
                    registrations,
                )
                .expect("concurrent admission");
                for writer in &mut writers {
                    writer.file_mut().write_all(b"artifact").expect("write");
                }
                barrier.wait();
                for writer in &writers {
                    attempt.mark_ready(writer.artifact_id()).expect("ready");
                }
                drop(writers);
                let outcome = attempt
                    .publish(&registry, &ShutdownToken::detached())
                    .expect("publish")
                    .expect("publication gate");
                completed.send(outcome.is_complete()).expect("completion");
            })
        })
        .collect::<Vec<_>>();
    for _ in 0..2 {
        assert!(
            results
                .recv_timeout(std::time::Duration::from_secs(30))
                .expect("opposite root orders must not deadlock")
        );
    }
    for handle in handles {
        handle.join().expect("publication thread");
    }
}
