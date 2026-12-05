//! Attempt publication lifecycle and run-scoped root coordination.

use std::io::Seek;

use super::ArtifactKind;
use super::ArtifactManifest;
use super::ArtifactPhysicalPaths;
use super::ArtifactPublicationResult;
use super::ArtifactRegistration;
use super::ArtifactState;
use super::AttemptArtifactWriter;
use super::AttemptError;
use super::AttemptFault;
use super::AttemptInspection;
use super::AttemptManifest;
use super::AttemptPublicationFailure;
use super::AttemptPublicationOutcome;
use super::AttemptRoot;
use super::AttemptState;
use super::AttemptTestEvent;
use super::AttemptTestStage;
use super::CleanupDisposition;
use super::HistoricalSourceIdentity;
use super::MANIFEST_MAX_ARTIFACTS;
use super::ManifestRootReceipt;
use super::PUBLICATION_COPY_BUFFER_BYTES;
#[cfg(target_os = "linux")]
use super::QualificationStageControl;
use super::SanitizedPathOptIn;
use super::containment_profile;
use super::destination_leaf;
use super::destination_parent;
use super::destination_root_key;
use super::digest_file;
use super::persist_manifest_in_root;
use super::read_manifest_from_anchor;
use super::reconcile::AdmissionLocks;
use super::reconcile::enforce_retained_attempt_admission;
use super::reconcile::legacy_inspection;
use super::reconcile::lock_admission_namespace;
use super::reconcile::lock_admission_roots;
use super::reconcile::owned_root_identifier;
use super::reconcile::try_lock_admission_namespace;
use super::validate_execution_id;
use crate::output::containment::ContainedEntryKind;
use crate::output::containment::OutputContainment;
use crate::output::containment::PromotionDisposition;
use crate::output::staging::AttemptCommitStage;
use crate::output::staging::CommittedVisibility;
use crate::output::staging::OutputStagingRegistry;
use crate::output::staging::PublicationOutcome;
use crate::pipeline::shutdown::ShutdownToken;
use clinker_plan::config::DestinationProfile;
use clinker_plan::config::PublicationMode;
use clinker_plan::config::ResolvedPublicationPolicy;
use clinker_plan::plan::CompiledPlan;
use clinker_plan::security::ValidatedPath;
use clinker_plan::security::validate_path;
use fs4::FileExt;
use std::collections::BTreeMap;
use std::fs::File;
use std::io::Read;
use std::io::Write;
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
#[cfg(target_os = "linux")]
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

#[derive(Debug)]
struct ArtifactRuntime {
    kind: ArtifactKind,
    artifact_id: String,
    logical_leaf: String,
    final_path: PathBuf,
    local_source: ValidatedPath,
    publication_source: ValidatedPath,
    publication_root_key: String,
    copied_from_local: bool,
}

#[derive(Debug)]
struct AdditionalAttemptRoot {
    root: AttemptRoot,
    profile: DestinationProfile,
    lock_file: Option<File>,
}

/// One destination-owned execution attempt.
pub struct AttemptPublication {
    execution_id: String,
    attempt_root: Option<AttemptRoot>,
    owner_root_key: String,
    owner_profile: DestinationProfile,
    additional_roots: BTreeMap<String, AdditionalAttemptRoot>,
    destination_root_keys: Vec<String>,
    manifest_path: PathBuf,
    lock_file: Option<File>,
    manifest: AttemptManifest,
    artifacts: Vec<ArtifactRuntime>,
    policy: Option<ResolvedPublicationPolicy>,
    terminal: bool,
    pub(super) fault: Option<AttemptFault>,
    test_hook: Option<Box<dyn FnOnce(AttemptTestEvent) + Send>>,
    #[cfg(target_os = "linux")]
    qualification_stage_control: Option<QualificationStageControl>,
}

/// Cloneable run edge that keeps one [`AttemptPublication`] shared by the CLI
/// and lazy executor-owned split writers.
#[derive(Clone, Debug)]
pub struct RunAttemptPublication {
    inner: Arc<Mutex<AttemptPublication>>,
}

struct RootReceiptInput {
    receipt_root: ValidatedPath,
    plan_hash: [u8; 32],
    historical_sources: Vec<HistoricalSourceIdentity>,
}

#[derive(Clone, Copy)]
enum AdmissionObservation {
    #[cfg(feature = "test-utils")]
    Provided,
    SystemClock,
}

impl AdmissionObservation {
    fn after_lock(self, created_unix_ms: u64) -> Result<u64, AttemptError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Provided => Ok(created_unix_ms),
            Self::SystemClock => {
                let observed = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|_| {
                        AttemptError::AggregateAdmissionUnproven(
                            "system clock precedes the durable attempt epoch",
                        )
                    })?
                    .as_millis()
                    .try_into()
                    .map_err(|_| {
                        AttemptError::AggregateAdmissionUnproven(
                            "system clock exceeds the durable attempt range",
                        )
                    })?;
                if observed < created_unix_ms {
                    return Err(AttemptError::AggregateAdmissionUnproven(
                        "system clock moved backwards during retained-attempt admission",
                    ));
                }
                Ok(observed)
            }
        }
    }
}

impl RunAttemptPublication {
    /// Create one empty run-owned attempt over a finite set of compiled
    /// destination-parent roots.
    pub fn create(
        policy: ResolvedPublicationPolicy,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        destination_roots: Vec<ValidatedPath>,
    ) -> Result<Self, AttemptError> {
        AttemptPublication::create_dynamic_run(
            policy,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            destination_roots,
            None,
            AdmissionObservation::SystemClock,
        )
        .map(|attempt| Self {
            inner: Arc::new(Mutex::new(attempt)),
        })
    }

    /// Deterministic admission seam for tests that use synthetic timestamps.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn create_for_testing(
        policy: ResolvedPublicationPolicy,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        destination_roots: Vec<ValidatedPath>,
    ) -> Result<Self, AttemptError> {
        AttemptPublication::create_dynamic_run(
            policy,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            destination_roots,
            None,
            AdmissionObservation::Provided,
        )
        .map(|attempt| Self {
            inner: Arc::new(Mutex::new(attempt)),
        })
    }

    /// Create one run-owned attempt with a plan-bound historical root receipt
    /// replicated into a stable pipeline-root control copy.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when the receipt or any destination root is
    /// invalid, admission cannot be proven, or durable metadata creation
    /// fails.
    #[allow(clippy::too_many_arguments)]
    pub fn create_with_root_receipt(
        policy: ResolvedPublicationPolicy,
        plan: &CompiledPlan,
        receipt_root: ValidatedPath,
        historical_sources: Vec<HistoricalSourceIdentity>,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        destination_roots: Vec<ValidatedPath>,
    ) -> Result<Self, AttemptError> {
        AttemptPublication::create_dynamic_run(
            policy,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            destination_roots,
            Some(RootReceiptInput {
                receipt_root,
                plan_hash: *plan.pipeline_hash(),
                historical_sources,
            }),
            AdmissionObservation::SystemClock,
        )
        .map(|attempt| Self {
            inner: Arc::new(Mutex::new(attempt)),
        })
    }

    pub(crate) fn stage(
        &self,
        registry: &OutputStagingRegistry,
        registration: ArtifactRegistration,
    ) -> Result<AttemptArtifactWriter, AttemptError> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .stage_registered(registry, registration)
    }

    /// Synchronize every closed writer and persist the attempt as ready.
    pub fn mark_all_ready(&self) -> Result<(), AttemptError> {
        let mut attempt = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let artifact_ids = attempt
            .artifacts
            .iter()
            .map(|artifact| artifact.artifact_id.clone())
            .collect::<Vec<_>>();
        if artifact_ids.is_empty() {
            let mut ready = attempt.manifest.clone();
            ready.state = AttemptState::Ready;
            ready.admitted_bytes = 0;
            return attempt.persist_replacement(ready, false);
        }
        for artifact_id in artifact_ids {
            attempt.mark_ready(&artifact_id)?;
        }
        Ok(())
    }

    /// Persist a terminal non-publication state without deleting owned bytes.
    pub fn abandon(&self) -> Result<(), AttemptError> {
        let mut attempt = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if attempt.terminal {
            return Ok(());
        }
        if matches!(
            attempt.manifest.state,
            AttemptState::Publishing | AttemptState::Complete | AttemptState::Incomplete
        ) {
            return Err(AttemptError::InvalidTransition(
                "attempt can no longer be abandoned",
            ));
        }
        let mut abandoned = attempt.manifest.clone();
        abandoned.state = AttemptState::Abandoned;
        for artifact in &mut abandoned.artifacts {
            if artifact.state != ArtifactState::Published {
                artifact.state = ArtifactState::Unpublished;
            }
        }
        attempt.persist_replacement(abandoned, false)?;
        attempt.terminal = true;
        Ok(())
    }

    /// Publish through the existing cancellation gate and return path-free
    /// per-artifact truth.
    pub fn publish_run(
        &self,
        registry: &OutputStagingRegistry,
        shutdown: &ShutdownToken,
    ) -> Result<Option<AttemptPublicationOutcome>, AttemptPublicationFailure> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .publish_run(registry, shutdown)
    }
}

impl std::fmt::Debug for AttemptPublication {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AttemptPublication")
            .field("execution_id", &self.execution_id)
            .field(
                "attempt_root",
                &self.attempt_root.as_ref().map(|root| root.path.as_path()),
            )
            .field("manifest", &self.manifest)
            .field("destination_root_count", &self.destination_root_keys.len())
            .field("terminal", &self.terminal)
            .finish_non_exhaustive()
    }
}

impl AttemptPublication {
    pub fn create(
        destination_root: ValidatedPath,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
    ) -> Result<Self, AttemptError> {
        validate_execution_id(execution_id)?;
        let _admission_locks = lock_admission_roots(std::slice::from_ref(&destination_root))?;
        Self::create_with_owner_profile(
            destination_root,
            DestinationProfile::Local,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            0,
            None,
        )
    }

    fn create_with_owner_profile(
        destination_root: ValidatedPath,
        owner_profile: DestinationProfile,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        admitted_bytes: u64,
        root_receipt: Option<ManifestRootReceipt>,
    ) -> Result<Self, AttemptError> {
        validate_execution_id(execution_id)?;
        let owner_root_key = destination_root_key(destination_root.as_path());
        let attempt_root = AttemptRoot::create(&destination_root, execution_id)?;
        let lock_path = attempt_root.path.join("live.lock");
        let lock_file = attempt_root.directory.create_file("live.lock")?;
        FileExt::try_lock(&lock_file).map_err(|source| AttemptError::Io {
            operation: "lock live attempt",
            path: lock_path.clone(),
            source: source.into(),
        })?;
        let manifest = AttemptManifest::new(
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            AttemptState::Staging,
            Vec::new(),
        )?
        .with_admitted_bytes(admitted_bytes)?
        .with_root_receipt(root_receipt)?;
        let mut publication = Self {
            execution_id: execution_id.to_owned(),
            manifest_path: attempt_root.path.join("manifest.json"),
            lock_file: Some(lock_file),
            attempt_root: Some(attempt_root),
            owner_root_key: owner_root_key.clone(),
            owner_profile,
            additional_roots: BTreeMap::new(),
            destination_root_keys: vec![owner_root_key],
            manifest,
            artifacts: Vec::new(),
            policy: None,
            terminal: false,
            fault: None,
            test_hook: None,
            #[cfg(target_os = "linux")]
            qualification_stage_control: None,
        };
        publication.persist_manifest(false)?;
        Ok(publication)
    }

    /// Create one run-owned attempt for a complete, pre-registered artifact
    /// set.
    ///
    /// Duplicate destinations and over-limit registrations are rejected before
    /// `.clinker-attempts` is created. Direct mode owns quarantine in each
    /// destination parent. Local-then-publish owns its writer files in the
    /// configured local spool and compiles a bounded destination-root map for
    /// the verified copy step.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] for invalid registration cardinality,
    /// collisions, path validation, contained root creation, manifest writes,
    /// or artifact admission failures.
    pub fn create_run(
        policy: ResolvedPublicationPolicy,
        registry: &OutputStagingRegistry,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        registrations: Vec<ArtifactRegistration>,
    ) -> Result<(Self, Vec<AttemptArtifactWriter>), AttemptError> {
        Self::create_run_with_observation(
            policy,
            registry,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            registrations,
            AdmissionObservation::SystemClock,
        )
    }

    /// Deterministic admission seam for tests that use synthetic timestamps.
    #[cfg(feature = "test-utils")]
    #[doc(hidden)]
    pub fn create_run_for_testing(
        policy: ResolvedPublicationPolicy,
        registry: &OutputStagingRegistry,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        registrations: Vec<ArtifactRegistration>,
    ) -> Result<(Self, Vec<AttemptArtifactWriter>), AttemptError> {
        Self::create_run_with_observation(
            policy,
            registry,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            registrations,
            AdmissionObservation::Provided,
        )
    }

    fn create_run_with_observation(
        policy: ResolvedPublicationPolicy,
        registry: &OutputStagingRegistry,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        registrations: Vec<ArtifactRegistration>,
        admission_observation: AdmissionObservation,
    ) -> Result<(Self, Vec<AttemptArtifactWriter>), AttemptError> {
        validate_execution_id(execution_id)?;
        if registrations.is_empty() || registrations.len() > MANIFEST_MAX_ARTIFACTS {
            return Err(AttemptError::InvalidManifest(
                "run registration count is outside the bounded artifact range",
            ));
        }

        let mut claims = BTreeMap::new();
        let mut destination_roots = BTreeMap::new();
        for registration in &registrations {
            // The same identity the destination roots below are keyed on, so
            // two registrations naming one file through different spellings
            // are one claim rather than two admitted side by side.
            let destination_key =
                clinker_plan::config::destination_identity(registration.destination.as_path());
            if let Some(first) =
                claims.insert(destination_key, registration.producer_label.as_str())
            {
                return Err(AttemptError::RegistrationCollision {
                    first: first.to_owned(),
                    second: registration.producer_label.clone(),
                });
            }
            let parent = destination_parent(&registration.destination)?;
            destination_roots
                .entry(destination_root_key(parent.as_path()))
                .or_insert(parent);
        }

        let mut attempt = Self::create_dynamic_run(
            policy,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            destination_roots.into_values().collect(),
            None,
            admission_observation,
        )?;

        let mut writers = Vec::with_capacity(registrations.len());
        for registration in registrations {
            writers.push(attempt.stage_registered(registry, registration)?);
        }
        Ok((attempt, writers))
    }

    fn create_dynamic_run(
        policy: ResolvedPublicationPolicy,
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        destination_roots: Vec<ValidatedPath>,
        receipt_input: Option<RootReceiptInput>,
        admission_observation: AdmissionObservation,
    ) -> Result<Self, AttemptError> {
        validate_execution_id(execution_id)?;
        if destination_roots.is_empty() || destination_roots.len() > MANIFEST_MAX_ARTIFACTS {
            return Err(AttemptError::InvalidManifest(
                "run destination-root count is outside the bounded range",
            ));
        }
        let mut roots = BTreeMap::new();
        for root in destination_roots {
            roots
                .entry(destination_root_key(root.as_path()))
                .or_insert(root);
        }

        // Verify every compiled root through the exact qualified containment
        // profile before creating any attempt directory.
        for root in roots.values() {
            let probe = validate_path(
                Path::new(".clinker-publication-probe"),
                root.as_path(),
                false,
            )
            .map_err(|_| AttemptError::InvalidManifest("destination root failed validation"))?;
            OutputContainment::for_profile(
                probe,
                containment_profile(policy.destination_profile()),
            )?;
        }

        let owner_root = match policy.mode() {
            PublicationMode::Direct => roots
                .first_key_value()
                .map(|(_, root)| root.clone())
                .ok_or(AttemptError::InvalidManifest("run has no destination root"))?,
            PublicationMode::LocalThenPublish => {
                let spool = policy
                    .local_spool_dir()
                    .ok_or(AttemptError::InvalidTransition(
                        "resolved policy is missing local spool",
                    ))?;
                validate_path(Path::new("."), spool, false).map_err(|_| {
                    AttemptError::InvalidManifest("local spool path failed validation")
                })?
            }
        };
        if policy.mode() == PublicationMode::LocalThenPublish
            && roots.contains_key(&destination_root_key(owner_root.as_path()))
        {
            return Err(AttemptError::InvalidManifest(
                "local spool and destination parent must be distinct",
            ));
        }
        let mut admission_roots = roots.values().cloned().collect::<Vec<_>>();
        if !admission_roots.iter().any(|root| {
            destination_root_key(root.as_path()) == destination_root_key(owner_root.as_path())
        }) {
            admission_roots.push(owner_root.clone());
        }
        let owned_root_ids = admission_roots
            .iter()
            .map(|root| owned_root_identifier(root.as_path()))
            .collect::<Vec<_>>();
        if let Some(input) = &receipt_input
            && !admission_roots.iter().any(|root| {
                destination_root_key(root.as_path())
                    == destination_root_key(input.receipt_root.as_path())
            })
        {
            admission_roots.push(input.receipt_root.clone());
        }
        let root_receipt = receipt_input
            .as_ref()
            .map(|input| {
                ManifestRootReceipt::new_from_hash(
                    &input.plan_hash,
                    input.historical_sources.clone(),
                    owned_root_ids,
                )
            })
            .transpose()?;
        let admission_locks = lock_admission_roots(&admission_roots)?;
        let admission_observed_unix_ms = admission_observation.after_lock(created_unix_ms)?;
        enforce_retained_attempt_admission(
            &policy,
            admission_roots.clone(),
            admission_observed_unix_ms,
            &admission_locks,
        )?;
        let owner_profile = match policy.mode() {
            PublicationMode::Direct => policy.destination_profile(),
            PublicationMode::LocalThenPublish => DestinationProfile::Local,
        };
        let mut attempt = Self::create_with_owner_profile(
            owner_root,
            owner_profile,
            execution_id,
            created_unix_ms,
            eligible_after_unix_ms,
            policy.explain().estimated_attempt_bytes,
            root_receipt,
        )?;
        attempt.policy = Some(policy);
        attempt.destination_root_keys.clear();
        for (key, root) in roots {
            attempt.ensure_destination_root(key.clone(), root)?;
            attempt.destination_root_keys.push(key);
        }
        if let Some(input) = receipt_input {
            let key = destination_root_key(input.receipt_root.as_path());
            attempt.ensure_additional_root(key, input.receipt_root, DestinationProfile::Local)?;
        }
        attempt.destination_root_keys.sort();
        drop(admission_locks);
        Ok(attempt)
    }

    /// Existing execution identity shared by every managed artifact.
    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    /// Number of distinct compiled destination-parent roots in this run.
    pub fn destination_root_count(&self) -> usize {
        self.destination_root_keys.len()
    }

    /// Artifact roles in deterministic registration order.
    pub fn registered_kinds(&self) -> Vec<ArtifactKind> {
        self.artifacts
            .iter()
            .map(|artifact| artifact.kind)
            .collect()
    }

    /// Return physical paths only for a caller that explicitly opts into a
    /// sanitized rendering path. Default run outcomes never contain them.
    pub fn physical_paths_for_sanitized_output(
        &self,
        _opt_in: SanitizedPathOptIn,
    ) -> Vec<ArtifactPhysicalPaths> {
        self.artifacts
            .iter()
            .map(|artifact| ArtifactPhysicalPaths {
                artifact_id: artifact.artifact_id.clone(),
                final_path: artifact.final_path.clone(),
                quarantine_path: artifact.publication_source.as_path().to_path_buf(),
            })
            .collect()
    }

    fn ensure_destination_root(
        &mut self,
        key: String,
        destination_root: ValidatedPath,
    ) -> Result<(), AttemptError> {
        let profile = self
            .policy
            .as_ref()
            .ok_or(AttemptError::InvalidTransition(
                "run attempt has no resolved publication policy",
            ))?
            .destination_profile();
        self.ensure_additional_root(key, destination_root, profile)
    }

    fn ensure_additional_root(
        &mut self,
        key: String,
        destination_root: ValidatedPath,
        profile: DestinationProfile,
    ) -> Result<(), AttemptError> {
        if key == self.owner_root_key || self.additional_roots.contains_key(&key) {
            return Ok(());
        }
        if self.additional_roots.len() >= MANIFEST_MAX_ARTIFACTS {
            return Err(AttemptError::InvalidManifest(
                "destination root map exceeds its bound",
            ));
        }
        let root = AttemptRoot::create(&destination_root, &self.execution_id)?;
        let lock_path = root.path.join("live.lock");
        let lock_file = root.directory.create_file("live.lock")?;
        FileExt::try_lock(&lock_file).map_err(|source| AttemptError::Io {
            operation: "lock destination attempt root",
            path: lock_path,
            source: source.into(),
        })?;
        if let Err(error) = persist_manifest_in_root(&root, profile, &self.manifest, false) {
            let _ = FileExt::unlock(&lock_file);
            drop(lock_file);
            let _ = root.directory.remove_file("live.lock");
            let _ = root.remove_empty();
            return Err(error);
        }
        self.additional_roots.insert(
            key,
            AdditionalAttemptRoot {
                root,
                profile,
                lock_file: Some(lock_file),
            },
        );
        Ok(())
    }

    fn stage_registered(
        &mut self,
        registry: &OutputStagingRegistry,
        registration: ArtifactRegistration,
    ) -> Result<AttemptArtifactWriter, AttemptError> {
        if self.terminal || self.manifest.state != AttemptState::Staging {
            return Err(AttemptError::InvalidTransition(
                "attempt no longer accepts artifacts",
            ));
        }
        let policy = self.policy.as_ref().ok_or(AttemptError::InvalidTransition(
            "run attempt has no resolved publication policy",
        ))?;
        let mode = policy.mode();
        let profile = policy.destination_profile();
        let artifact_id = format!("artifact-{:08x}", self.artifacts.len() + 1);
        let destination_root = destination_parent(&registration.destination)?;
        let publication_root_key = destination_root_key(destination_root.as_path());
        if self
            .destination_root_keys
            .binary_search(&publication_root_key)
            .is_err()
        {
            return Err(AttemptError::InvalidManifest(
                "artifact destination is outside the compiled run roots",
            ));
        }
        registry.ensure_destination_available(
            &registration.producer_label,
            registration.destination.as_path(),
        )?;

        let publication_leaf = if mode == PublicationMode::LocalThenPublish
            && publication_root_key == self.owner_root_key
        {
            format!("{artifact_id}.destination")
        } else {
            artifact_id.clone()
        };
        let publication_source =
            self.validated_artifact_in_root(&publication_root_key, &publication_leaf)?;
        let final_leaf = destination_leaf(&registration.destination)?;
        let entry = ArtifactManifest::new(
            &artifact_id,
            &registration.producer_label,
            &registration.logical_leaf,
            0,
            &"0".repeat(64),
            ArtifactState::Staging,
        )?
        .with_destination(
            owned_root_identifier(destination_root.as_path()),
            final_leaf,
            publication_leaf.clone(),
        )?;
        let previous = self.manifest.clone();
        let mut next = previous.clone();
        next.artifacts.push(entry);
        next.artifact_count = next.artifacts.len();
        self.persist_replacement(next, self.fault == Some(AttemptFault::ManifestReplace))?;
        let destination_boundary = OutputContainment::for_profile(
            registration.destination.clone(),
            containment_profile(profile),
        )?;
        let reservation = match destination_boundary.reserve_for_attempt(registration.disposition) {
            Ok(reservation) => reservation,
            Err(error) => {
                // Unique-suffix publication retries destination collisions. Remove
                // the intent that belongs to the rejected candidate before the
                // caller allocates a new artifact identifier. If rollback cannot
                // be persisted, fail with that error so the candidate is not
                // retried against ambiguous durable state.
                self.persist_replacement(previous, false)?;
                return Err(error.into());
            }
        };
        let (local_source, file, copied_from_local) = match mode {
            PublicationMode::Direct => {
                let file =
                    self.create_artifact_in_root(&publication_root_key, &publication_leaf)?;
                (publication_source.clone(), file, false)
            }
            PublicationMode::LocalThenPublish => {
                let source = self.validated_artifact_in_root(&self.owner_root_key, &artifact_id)?;
                let file = self.create_artifact_in_root(&self.owner_root_key, &artifact_id)?;
                (source, file, true)
            }
        };

        if let Err(error) = registry.register_attempt_output(
            registration.producer_label.clone(),
            registration.destination.as_path().to_path_buf(),
            reservation,
            publication_source.clone(),
        ) {
            let source_key = if copied_from_local {
                &self.owner_root_key
            } else {
                &publication_root_key
            };
            let source_leaf = if copied_from_local {
                artifact_id.as_str()
            } else {
                publication_leaf.as_str()
            };
            drop(file);
            let _ = self.remove_artifact_in_root(source_key, source_leaf);
            return Err(error.into());
        }
        self.artifacts.push(ArtifactRuntime {
            kind: registration.kind,
            artifact_id: artifact_id.clone(),
            logical_leaf: registration.logical_leaf,
            final_path: registration.destination.as_path().to_path_buf(),
            local_source,
            publication_source,
            publication_root_key,
            copied_from_local,
        });
        Ok(AttemptArtifactWriter {
            execution_id: self.execution_id.clone(),
            artifact_id,
            kind: registration.kind,
            file,
        })
    }

    fn create_artifact_in_root(&self, root_key: &str, leaf: &str) -> Result<File, AttemptError> {
        if root_key == self.owner_root_key {
            return self
                .attempt_root
                .as_ref()
                .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?
                .directory
                .create_file(leaf)
                .map_err(AttemptError::from);
        }
        self.additional_roots
            .get(root_key)
            .ok_or(AttemptError::InvalidTransition(
                "destination attempt root is missing",
            ))?
            .root
            .directory
            .create_file(leaf)
            .map_err(AttemptError::from)
    }

    fn open_artifact_in_root(&self, root_key: &str, leaf: &str) -> Result<File, AttemptError> {
        if root_key == self.owner_root_key {
            return self
                .attempt_root
                .as_ref()
                .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?
                .directory
                .open_file(leaf)
                .map_err(AttemptError::from);
        }
        self.additional_roots
            .get(root_key)
            .ok_or(AttemptError::InvalidTransition(
                "destination attempt root is missing",
            ))?
            .root
            .directory
            .open_file(leaf)
            .map_err(AttemptError::from)
    }

    pub(super) fn remove_artifact_in_root(
        &self,
        root_key: &str,
        leaf: &str,
    ) -> Result<(), AttemptError> {
        let _admission_locks = self.lock_inventory()?;
        if root_key == self.owner_root_key {
            return self
                .attempt_root
                .as_ref()
                .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?
                .directory
                .remove_file(leaf)
                .map_err(AttemptError::from);
        }
        self.additional_roots
            .get(root_key)
            .ok_or(AttemptError::InvalidTransition(
                "destination attempt root is missing",
            ))?
            .root
            .directory
            .remove_file(leaf)
            .map_err(AttemptError::from)
    }

    fn validated_artifact_in_root(
        &self,
        root_key: &str,
        leaf: &str,
    ) -> Result<ValidatedPath, AttemptError> {
        let root_path = if root_key == self.owner_root_key {
            &self
                .attempt_root
                .as_ref()
                .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?
                .path
        } else {
            &self
                .additional_roots
                .get(root_key)
                .ok_or(AttemptError::InvalidTransition(
                    "destination attempt root is missing",
                ))?
                .root
                .path
        };
        validate_path(Path::new(leaf), root_path, false)
            .map_err(|_| AttemptError::InvalidManifest("artifact path failed validation"))
    }

    pub fn manifest_path(&self) -> &Path {
        &self.manifest_path
    }

    pub fn attempt_root(&self) -> &Path {
        &self
            .attempt_root
            .as_ref()
            .expect("attempt root exists until successful cleanup")
            .path
    }

    pub fn stage_direct(
        &mut self,
        registry: &OutputStagingRegistry,
        destination: ValidatedPath,
        producer_label: &str,
        logical_leaf: &str,
        disposition: PromotionDisposition,
    ) -> Result<(String, File), AttemptError> {
        if self.terminal || self.manifest.state != AttemptState::Staging {
            return Err(AttemptError::InvalidTransition(
                "attempt no longer accepts artifacts",
            ));
        }
        let artifact_id = format!("artifact-{:08x}", self.artifacts.len() + 1);
        let source = self.validated_artifact_in_root(&self.owner_root_key, &artifact_id)?;
        registry.ensure_destination_available(producer_label, destination.as_path())?;
        let destination_root = destination_parent(&destination)?;
        let final_leaf = destination_leaf(&destination)?;
        let entry = ArtifactManifest::new(
            &artifact_id,
            producer_label,
            logical_leaf,
            0,
            &"0".repeat(64),
            ArtifactState::Staging,
        )?
        .with_destination(
            owned_root_identifier(destination_root.as_path()),
            final_leaf,
            artifact_id.clone(),
        )?;
        let mut next = self.manifest.clone();
        next.artifacts.push(entry);
        next.artifact_count = next.artifacts.len();
        self.persist_replacement(next, self.fault == Some(AttemptFault::ManifestReplace))?;
        let destination_boundary =
            OutputContainment::for_profile(destination.clone(), "local-filesystem")?;
        let reservation = destination_boundary.reserve_for_attempt(disposition)?;
        let file = self.create_artifact_in_root(&self.owner_root_key, &artifact_id)?;
        if let Err(error) = registry.register_attempt_output(
            producer_label.to_owned(),
            destination.as_path().to_path_buf(),
            reservation,
            source.clone(),
        ) {
            drop(file);
            let _ = self.remove_artifact_in_root(&self.owner_root_key, &artifact_id);
            return Err(error.into());
        }
        self.artifacts.push(ArtifactRuntime {
            kind: ArtifactKind::Primary,
            artifact_id: artifact_id.clone(),
            logical_leaf: logical_leaf.to_owned(),
            final_path: destination.as_path().to_path_buf(),
            local_source: source.clone(),
            publication_source: source,
            publication_root_key: self.owner_root_key.clone(),
            copied_from_local: false,
        });
        Ok((artifact_id, file))
    }

    /// Synchronize one closed writer and mark its artifact ready.
    ///
    /// Callers must drop the corresponding [`AttemptArtifactWriter`] before
    /// invoking this method. In `local_then_publish` mode, removing the local
    /// spool copy uses delete-on-close semantics on Windows; an open writer
    /// handle leaves the entry visible in a delete-pending state that cannot be
    /// reopened during retained-inventory reconciliation.
    pub fn mark_ready(&mut self, artifact_id: &str) -> Result<(), AttemptError> {
        if self.fault == Some(AttemptFault::Write) {
            return Err(AttemptError::Injected("artifact write"));
        }
        let runtime = self
            .artifacts
            .iter()
            .find(|artifact| artifact.artifact_id == artifact_id)
            .ok_or(AttemptError::InvalidTransition(
                "artifact is not registered",
            ))?;
        let local_source = runtime.local_source.clone();
        let publication_source = runtime.publication_source.clone();
        let publication_root_key = runtime.publication_root_key.clone();
        let copied_from_local = runtime.copied_from_local;

        let local_path = local_source.as_path();
        #[cfg(unix)]
        if self.fault == Some(AttemptFault::Quota) {
            return Err(AttemptError::Io {
                operation: "sync staged artifact",
                path: local_path.to_path_buf(),
                source: std::io::Error::from_raw_os_error(libc::EDQUOT),
            });
        }
        let local_leaf = local_source
            .as_path()
            .file_name()
            .and_then(|leaf| leaf.to_str())
            .ok_or(AttemptError::InvalidManifest(
                "local artifact leaf is not UTF-8",
            ))?;
        let local_root_key = if copied_from_local {
            self.owner_root_key.as_str()
        } else {
            publication_root_key.as_str()
        };
        let mut local_file = self.open_artifact_in_root(local_root_key, local_leaf)?;
        if !copied_from_local {
            self.await_qualification_release(artifact_id, AttemptTestStage::FileSynchronization)?;
        }
        if self.fault == Some(AttemptFault::FileSync) {
            return Err(AttemptError::Injected("artifact file sync"));
        }
        local_file.sync_all().map_err(|source| AttemptError::Io {
            operation: "sync staged artifact",
            path: local_path.to_path_buf(),
            source,
        })?;
        let local_size = local_file
            .metadata()
            .map_err(|source| AttemptError::Io {
                operation: "inspect staged artifact",
                path: local_path.to_path_buf(),
                source,
            })?
            .len();
        let (size_bytes, digest) = if copied_from_local {
            self.await_qualification_release(artifact_id, AttemptTestStage::Copy)?;
            if self.fault == Some(AttemptFault::Copy) {
                return Err(AttemptError::Injected("artifact copy"));
            }
            local_file.rewind().map_err(|source| AttemptError::Io {
                operation: "rewind local artifact",
                path: local_path.to_path_buf(),
                source,
            })?;
            let publication_leaf = publication_source
                .as_path()
                .file_name()
                .and_then(|leaf| leaf.to_str())
                .ok_or(AttemptError::InvalidManifest(
                    "publication artifact leaf is not UTF-8",
                ))?;
            let mut destination_file =
                self.create_artifact_in_root(&publication_root_key, publication_leaf)?;
            let mut source_hasher = blake3::Hasher::new();
            let mut copied = 0_u64;
            let mut buffer = vec![0_u8; PUBLICATION_COPY_BUFFER_BYTES];
            loop {
                let read = local_file
                    .read(&mut buffer)
                    .map_err(|source| AttemptError::Io {
                        operation: "read local publication artifact",
                        path: local_path.to_path_buf(),
                        source,
                    })?;
                if read == 0 {
                    break;
                }
                copied = copied
                    .checked_add(read as u64)
                    .ok_or(AttemptError::InvalidManifest(
                        "copied artifact byte count overflows u64",
                    ))?;
                source_hasher.update(&buffer[..read]);
                destination_file
                    .write_all(&buffer[..read])
                    .map_err(|source| AttemptError::Io {
                        operation: "copy artifact into destination quarantine",
                        path: publication_source.as_path().to_path_buf(),
                        source,
                    })?;
            }
            self.await_qualification_release(artifact_id, AttemptTestStage::FileSynchronization)?;
            if self.fault == Some(AttemptFault::DestinationFileSync) {
                return Err(AttemptError::Injected(
                    "destination quarantine artifact sync",
                ));
            }
            destination_file
                .sync_all()
                .map_err(|source| AttemptError::Io {
                    operation: "sync destination quarantine artifact",
                    path: publication_source.as_path().to_path_buf(),
                    source,
                })?;
            if self.fault == Some(AttemptFault::Digest) {
                return Err(AttemptError::Injected("destination artifact digest"));
            }
            drop(destination_file);
            let mut destination_file =
                self.open_artifact_in_root(&publication_root_key, publication_leaf)?;
            let (destination_size, destination_digest) =
                digest_file(&mut destination_file, publication_source.as_path())?;
            let source_digest = source_hasher.finalize().to_hex().to_string();
            if copied != local_size
                || destination_size != local_size
                || destination_digest != source_digest
            {
                return Err(AttemptError::IntegrityMismatch {
                    expected_bytes: local_size,
                    observed_bytes: destination_size,
                });
            }
            (destination_size, destination_digest)
        } else {
            if self.fault == Some(AttemptFault::Digest) {
                return Err(AttemptError::Injected("artifact digest"));
            }
            digest_file(&mut local_file, local_path)?
        };
        drop(local_file);
        let mut next = self.manifest.clone();
        let entry = next
            .artifacts
            .iter_mut()
            .find(|artifact| artifact.artifact_id == artifact_id)
            .ok_or(AttemptError::InvalidTransition(
                "artifact receipt is missing",
            ))?;
        entry.size_bytes = size_bytes;
        entry.blake3_hex = digest;
        entry.state = ArtifactState::Ready;
        next.total_bytes = next.artifacts.iter().try_fold(0_u64, |total, artifact| {
            total
                .checked_add(artifact.size_bytes)
                .ok_or(AttemptError::InvalidManifest(
                    "artifact byte total overflows u64",
                ))
        })?;
        if let Some(policy) = &self.policy {
            let admitted_estimate = policy.explain().estimated_attempt_bytes;
            if next.total_bytes > policy.max_attempt_bytes() || next.total_bytes > admitted_estimate
            {
                return Err(AttemptError::AttemptByteLimitExceeded {
                    actual_bytes: next.total_bytes,
                    admitted_bytes: admitted_estimate.min(policy.max_attempt_bytes()),
                });
            }
        }
        if next
            .artifacts
            .iter()
            .all(|artifact| artifact.state == ArtifactState::Ready)
        {
            next.state = AttemptState::Ready;
            next.admitted_bytes = 0;
        }
        let admission_locks = self.lock_inventory()?;
        self.persist_replacement_locked(
            next,
            self.fault == Some(AttemptFault::ManifestReplace),
            &admission_locks,
        )?;

        if copied_from_local {
            let owner = self
                .attempt_root
                .as_ref()
                .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?;
            owner.directory.remove_file(artifact_id)?;
            owner.directory.sync()?;
        }
        Ok(())
    }

    pub fn publish(
        &mut self,
        registry: &OutputStagingRegistry,
        shutdown: &ShutdownToken,
    ) -> Result<Option<PublicationOutcome>, AttemptError> {
        if self.terminal || self.manifest.state != AttemptState::Ready {
            return Err(AttemptError::InvalidTransition(
                "attempt is not eligible for publication",
            ));
        }
        let admission_locks = self.lock_inventory()?;
        if !shutdown.try_begin_publication() {
            let mut abandoned = self.manifest.clone();
            abandoned.state = AttemptState::Abandoned;
            self.persist_replacement_locked(abandoned, false, &admission_locks)?;
            self.terminal = true;
            return Ok(None);
        }
        let mut publishing = self.manifest.clone();
        publishing.state = AttemptState::Publishing;
        self.persist_replacement_locked(publishing, false, &admission_locks)?;
        let mode = self.publication_mode();
        let artifact_ids = self
            .artifacts
            .iter()
            .map(|artifact| artifact.artifact_id.clone())
            .collect::<Vec<_>>();
        let fault = self.fault;
        let mut barrier = |index: usize, stage: AttemptCommitStage| {
            let artifact_id = artifact_ids.get(index).ok_or_else(|| {
                std::io::Error::other("publication stage referenced an unknown artifact")
            })?;
            if stage == AttemptCommitStage::Rename {
                let mut intent = self.manifest.clone();
                let artifact = intent.artifacts.get_mut(index).ok_or_else(|| {
                    std::io::Error::other("publication intent referenced an unknown artifact")
                })?;
                artifact.state = ArtifactState::Promoting;
                self.persist_replacement_locked(intent, false, &admission_locks)
                    .map_err(|error| std::io::Error::other(error.to_string()))?;
                if fault == Some(AttemptFault::PromotionInterrupted)
                    || (matches!(
                        fault,
                        Some(
                            AttemptFault::PromotionInterruptedAfterFirst
                                | AttemptFault::CleanupThenPromotionInterrupted
                        )
                    ) && index == 1)
                {
                    return Err(std::io::Error::other(
                        "injected interruption after durable promotion intent",
                    ));
                }
            }
            let stage = match stage {
                AttemptCommitStage::Rename => AttemptTestStage::Rename,
                AttemptCommitStage::ParentDirectorySynchronization => {
                    AttemptTestStage::ParentDirectorySynchronization
                }
            };
            self.await_qualification_release(artifact_id, stage)
                .map_err(|error| std::io::Error::other(error.to_string()))
        };
        let outcome_result = match fault {
            Some(AttemptFault::BeforeRename) => {
                registry.commit_all_inner(Some(0), None, None, Some(&mut barrier))
            }
            Some(AttemptFault::DirectorySync | AttemptFault::DirectorySyncThenManifestReplace) => {
                registry.commit_all_inner(None, Some(0), None, Some(&mut barrier))
            }
            Some(AttemptFault::CleanupThenPromotionInterrupted) => {
                registry.commit_all_inner(None, None, Some(0), Some(&mut barrier))
            }
            _ => registry.commit_all_with_stage_control(&mut barrier),
        };
        let outcome = match outcome_result {
            Ok(outcome) => outcome,
            Err(error) => {
                let mut incomplete = self.manifest.clone();
                incomplete.state = AttemptState::Incomplete;
                for (manifest, runtime) in
                    incomplete.artifacts.iter_mut().zip(self.artifacts.iter())
                {
                    // A committed ledger entry is definitive, and a rename that
                    // outlived its parent-directory synchronization is visible
                    // without being durable. Otherwise retain durable promotion
                    // intent so a fresh handle-relative query can reconcile
                    // whether the rename became visible.
                    match registry.committed_visibility(&runtime.final_path) {
                        Some(CommittedVisibility::Published) => {
                            manifest.state = ArtifactState::Published;
                        }
                        Some(CommittedVisibility::VisibleUnsynchronized) => {
                            manifest.state = ArtifactState::VisibleUnsynchronized;
                        }
                        None => {}
                    }
                }
                self.persist_replacement_locked(incomplete, false, &admission_locks)?;
                self.terminal = true;
                return Err(error.into());
            }
        };
        let mut finished = self.manifest.clone();
        match &outcome {
            PublicationOutcome::Complete { .. } => {
                finished.state = AttemptState::Complete;
                for artifact in &mut finished.artifacts {
                    artifact.state = ArtifactState::Published;
                }
            }
            PublicationOutcome::Incomplete {
                published,
                visible_unsynchronized,
                unpublished,
                ..
            } => {
                finished.state = AttemptState::Incomplete;
                for (index, artifact) in finished.artifacts.iter_mut().enumerate() {
                    if index < published.len() {
                        artifact.state = ArtifactState::Published;
                    } else if index < published.len() + visible_unsynchronized.len() {
                        artifact.state = ArtifactState::VisibleUnsynchronized;
                    } else if !unpublished.is_empty() {
                        artifact.state = ArtifactState::Unpublished;
                    }
                }
            }
        }
        self.persist_replacement_locked(
            finished,
            fault == Some(AttemptFault::DirectorySyncThenManifestReplace),
            &admission_locks,
        )?;
        self.terminal = true;
        drop(admission_locks);
        if outcome.is_complete() {
            for artifact_id in artifact_ids {
                self.await_qualification_release(
                    &artifact_id,
                    AttemptTestStage::CompleteBeforeCleanup,
                )?;
            }
            if let Some(hook) = self.test_hook.take() {
                hook(AttemptTestEvent {
                    execution_id: self.execution_id.clone(),
                    artifact_id: self
                        .artifacts
                        .first()
                        .map_or_else(String::new, |artifact| artifact.artifact_id.clone()),
                    publication_mode: mode,
                    stage: AttemptTestStage::CompleteBeforeCleanup,
                });
            }
            self.remove_completed_attempt()?;
        }
        Ok(Some(outcome))
    }

    /// Publish a pre-registered run and return path-free logical truth.
    ///
    /// Cancellation before the publication gate returns `None` after the
    /// durable abandoned transition. Physical path disclosure remains outside
    /// this default result type.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptPublicationFailure`] for invalid transitions, manifest
    /// persistence, containment, or publication failures. The failure always
    /// includes the exact path-free visibility observed at the boundary.
    pub fn publish_run(
        &mut self,
        registry: &OutputStagingRegistry,
        shutdown: &ShutdownToken,
    ) -> Result<Option<AttemptPublicationOutcome>, AttemptPublicationFailure> {
        let outcome = match self.publish(registry, shutdown) {
            Ok(Some(outcome)) => outcome,
            Ok(None) => return Ok(None),
            Err(source) => {
                let artifacts = self
                    .artifacts
                    .iter()
                    .map(|runtime| ArtifactPublicationResult {
                        artifact_id: runtime.artifact_id.clone(),
                        kind: runtime.kind,
                        logical_leaf: runtime.logical_leaf.clone(),
                        state: match registry.committed_visibility(&runtime.final_path) {
                            Some(CommittedVisibility::Published) => ArtifactState::Published,
                            Some(CommittedVisibility::VisibleUnsynchronized) => {
                                ArtifactState::VisibleUnsynchronized
                            }
                            None => ArtifactState::Unpublished,
                        },
                    })
                    .collect();
                return Err(AttemptPublicationFailure {
                    source: Box::new(source),
                    outcome: AttemptPublicationOutcome::Incomplete {
                        execution_id: self.execution_id.clone(),
                        artifacts,
                        // Promotions that already leaked a staged file owe
                        // reclamation whether or not publication finished.
                        cleanup_debt_count: registry.recorded_cleanup_debt_count(),
                    },
                });
            }
        };
        let cleanup_debt_count = outcome.cleanup_debt().len();
        let artifacts = self
            .artifacts
            .iter()
            .map(|runtime| {
                let state = self
                    .manifest
                    .artifacts
                    .iter()
                    .find(|entry| entry.artifact_id == runtime.artifact_id)
                    .map_or(ArtifactState::Unpublished, |entry| entry.state);
                ArtifactPublicationResult {
                    artifact_id: runtime.artifact_id.clone(),
                    kind: runtime.kind,
                    logical_leaf: runtime.logical_leaf.clone(),
                    state,
                }
            })
            .collect();
        let logical = if outcome.is_complete() {
            AttemptPublicationOutcome::Complete {
                execution_id: self.execution_id.clone(),
                artifacts,
                cleanup_debt_count,
            }
        } else {
            AttemptPublicationOutcome::Incomplete {
                execution_id: self.execution_id.clone(),
                artifacts,
                cleanup_debt_count,
            }
        };
        Ok(Some(logical))
    }

    /// Inspect and, only with exact ownership proof, remove one orphaned attempt.
    pub fn cleanup(
        destination_root: ValidatedPath,
        execution_id: &str,
        observed_unix_ms: u64,
    ) -> Result<AttemptInspection, AttemptError> {
        validate_execution_id(execution_id)?;
        let kept = || legacy_inspection(execution_id, CleanupDisposition::Kept);
        let Some(attempt_root) = (match AttemptRoot::open(&destination_root, execution_id) {
            Ok(root) => root,
            Err(_) => return Ok(kept()),
        }) else {
            return Ok(legacy_inspection(
                execution_id,
                CleanupDisposition::AlreadyAbsent,
            ));
        };

        let _admission_lock = match try_lock_admission_namespace(&attempt_root.namespace) {
            Ok(Some(lock)) => lock,
            _ => return Ok(kept()),
        };

        let lock = match attempt_root.directory.open_file("live.lock") {
            Ok(lock) => lock,
            Err(_) => return Ok(kept()),
        };
        if FileExt::try_lock(&lock).is_err() {
            return Ok(kept());
        }

        let entries = match attempt_root.directory.entries(MANIFEST_MAX_ARTIFACTS + 3) {
            Ok(entries) => entries,
            Err(_) => return Ok(kept()),
        };
        let mut observed = BTreeMap::new();
        for entry in entries {
            let Ok(name) = entry.name.into_string() else {
                return Ok(kept());
            };
            if observed.insert(name, entry.kind).is_some() {
                return Ok(kept());
            }
        }
        if observed.get("live.lock") != Some(&ContainedEntryKind::File)
            || observed.get("manifest.json") != Some(&ContainedEntryKind::File)
        {
            return Ok(kept());
        }

        let manifest = match read_manifest_from_anchor(&attempt_root.directory, observed_unix_ms) {
            Ok(manifest) => manifest,
            Err(_) => return Ok(kept()),
        };
        if manifest.execution_id != execution_id
            || manifest.eligible_after_unix_ms > observed_unix_ms
        {
            return Ok(kept());
        }
        let expected = manifest
            .artifacts
            .iter()
            .map(|artifact| artifact.artifact_id.as_str())
            .chain(["live.lock", "manifest.json"])
            .collect::<std::collections::BTreeSet<_>>();
        if observed
            .keys()
            .any(|name| !expected.contains(name.as_str()))
        {
            return Ok(kept());
        }
        for artifact in &manifest.artifacts {
            match observed.get(&artifact.artifact_id) {
                Some(ContainedEntryKind::File) => {
                    if attempt_root
                        .directory
                        .open_file(&artifact.artifact_id)
                        .is_err()
                    {
                        return Ok(kept());
                    }
                }
                None => {}
                Some(_) => return Ok(kept()),
            }
        }

        for artifact in &manifest.artifacts {
            if observed.contains_key(&artifact.artifact_id)
                && attempt_root
                    .directory
                    .remove_file(&artifact.artifact_id)
                    .is_err()
            {
                return Ok(kept());
            }
        }
        if attempt_root.directory.sync().is_err()
            || attempt_root.directory.remove_file("manifest.json").is_err()
            || attempt_root.directory.sync().is_err()
        {
            return Ok(kept());
        }
        let _ = FileExt::unlock(&lock);
        drop(lock);
        if attempt_root.directory.remove_file("live.lock").is_err() {
            return Ok(kept());
        }
        if attempt_root.remove_empty().is_err() {
            return Ok(kept());
        }
        Ok(legacy_inspection(execution_id, CleanupDisposition::Removed))
    }

    pub fn set_fault_for_testing(&mut self, fault: AttemptFault) {
        self.fault = Some(fault);
    }

    pub fn install_test_hook<F>(&mut self, hook: F)
    where
        F: FnOnce(AttemptTestEvent) + Send + 'static,
    {
        self.test_hook = Some(Box::new(hook));
    }

    /// Install the Linux-local qualification endpoint used by the mounted
    /// filesystem harness. Ordinary CLI and pipeline configuration have no
    /// route to this explicit test-support API.
    #[cfg(target_os = "linux")]
    #[doc(hidden)]
    pub fn install_qualification_stage_control(
        &mut self,
        stream: UnixStream,
        timeout: Duration,
    ) -> Result<(), AttemptError> {
        if self.qualification_stage_control.is_some() {
            return Err(AttemptError::QualificationControl(
                "qualification control is already installed",
            ));
        }
        self.qualification_stage_control = Some(QualificationStageControl::new(stream, timeout)?);
        Ok(())
    }

    fn publication_mode(&self) -> PublicationMode {
        self.policy
            .as_ref()
            .map_or(PublicationMode::Direct, ResolvedPublicationPolicy::mode)
    }

    fn await_qualification_release(
        &mut self,
        artifact_id: &str,
        stage: AttemptTestStage,
    ) -> Result<(), AttemptError> {
        #[cfg(target_os = "linux")]
        if self.qualification_stage_control.is_some() {
            let publication_mode = self.publication_mode();
            let control = self
                .qualification_stage_control
                .as_mut()
                .expect("control presence was checked");
            return control.await_release(AttemptTestEvent {
                execution_id: self.execution_id.clone(),
                artifact_id: artifact_id.to_owned(),
                publication_mode,
                stage,
            });
        }
        let _ = (artifact_id, stage);
        Ok(())
    }

    fn persist_replacement(
        &mut self,
        manifest: AttemptManifest,
        inject_replace_failure: bool,
    ) -> Result<(), AttemptError> {
        let admission_locks = self.lock_inventory()?;
        self.persist_replacement_locked(manifest, inject_replace_failure, &admission_locks)
    }

    fn persist_replacement_locked(
        &mut self,
        manifest: AttemptManifest,
        inject_replace_failure: bool,
        _admission_locks: &AdmissionLocks,
    ) -> Result<(), AttemptError> {
        manifest.validate(None)?;
        let old = std::mem::replace(&mut self.manifest, manifest);
        if let Err(error) = self.persist_manifest(inject_replace_failure) {
            self.manifest = old;
            let _ = self.persist_manifest(false);
            return Err(error);
        }
        Ok(())
    }

    fn persist_manifest(&mut self, inject_replace_failure: bool) -> Result<(), AttemptError> {
        let attempt_root = self
            .attempt_root
            .as_ref()
            .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?;
        persist_manifest_in_root(
            attempt_root,
            self.owner_profile,
            &self.manifest,
            inject_replace_failure,
        )?;
        for additional in self.additional_roots.values() {
            persist_manifest_in_root(&additional.root, additional.profile, &self.manifest, false)?;
        }
        Ok(())
    }

    fn remove_completed_attempt(&mut self) -> Result<(), AttemptError> {
        let _admission_locks = self.lock_inventory()?;
        let additional_roots = std::mem::take(&mut self.additional_roots);
        for (_, mut additional) in additional_roots {
            additional.root.directory.remove_file("manifest.json")?;
            additional.root.directory.sync()?;
            additional.root.directory.remove_file("live.lock")?;
            additional.root.directory.sync()?;
            if let Some(lock) = additional.lock_file.take() {
                let _ = FileExt::unlock(&lock);
                drop(lock);
            }
            additional.root.remove_empty()?;
        }
        let attempt_root = self
            .attempt_root
            .as_ref()
            .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?;
        attempt_root.directory.remove_file("manifest.json")?;
        #[cfg(test)]
        super::admission_tests::during_completed_metadata_removal();
        attempt_root.directory.sync()?;
        attempt_root.directory.remove_file("live.lock")?;
        attempt_root.directory.sync()?;
        if let Some(lock) = self.lock_file.take() {
            let _ = FileExt::unlock(&lock);
            drop(lock);
        }
        let attempt_root = self
            .attempt_root
            .take()
            .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?;
        attempt_root.remove_empty()
    }

    // Use the same canonical order as admission, but retain the already-open
    // namespace capabilities. Only ownership transitions take these locks;
    // pipeline writes and local-to-destination copying remain concurrent.
    fn lock_inventory(&self) -> Result<AdmissionLocks, AttemptError> {
        let owner = self
            .attempt_root
            .as_ref()
            .ok_or(AttemptError::InvalidTransition("attempt root was removed"))?;
        let mut roots = BTreeMap::new();
        roots.insert(&self.owner_root_key, &owner.namespace);
        for (key, additional) in &self.additional_roots {
            roots.insert(key, &additional.root.namespace);
        }
        let files = roots
            .into_values()
            .map(lock_admission_namespace)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(AdmissionLocks { _files: files })
    }
}
