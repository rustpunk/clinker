//! Destination-owned attempt manifests and finite artifact publication.

use crate::output::containment::AnchoredDirectory;
use crate::output::containment::ContainedEntryKind;
use crate::output::containment::ContainmentError;
use crate::output::containment::OutputContainment;
use crate::output::containment::PromotionDisposition;
use clinker_plan::config::DestinationProfile;
use clinker_plan::config::PUBLICATION_MANIFEST_MAX_BYTES;
use clinker_plan::config::PUBLICATION_MAX_RETAINED_ATTEMPTS;
use clinker_plan::config::PublicationMode;
use clinker_plan::config::ResolvedPublicationPolicy;
use clinker_plan::error::PipelineError;
use clinker_plan::plan::CompiledPlan;
use clinker_plan::security::ValidatedPath;
use clinker_plan::security::validate_path;
use reconcile::owned_root_identifier;
use reconcile::validate_continuation;
use reconcile::validate_root_identifier;
use serde::Deserialize;
use serde::Serialize;
#[cfg(target_os = "linux")]
use std::collections::BTreeSet;
use std::fs::File;
#[cfg(target_os = "linux")]
use std::io::BufReader;
use std::io::Read;
use std::io::Seek;
use std::io::Write;
#[cfg(target_os = "linux")]
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::path::PathBuf;
#[cfg(target_os = "linux")]
use std::time::Duration;
use thiserror::Error;

mod publication;
mod query;
mod reconcile;

pub use publication::AttemptPublication;
pub use publication::RunAttemptPublication;
pub use query::AttemptQuery;

const MANIFEST_SCHEMA: &str = "clinker.attempt-manifest/v1";
const CONTINUATION_SCHEMA: &str = "clinker.attempt-continuation/v1";
const OWNER_METADATA_CURSOR: &str = "owner-metadata-last";
const ATTEMPT_NAMESPACE_LEAF: &str = ".clinker-attempts";
const ADMISSION_LOCK_LEAF: &str = ".admission.lock";
const PRODUCER_MAX_CHARS: usize = 96;
const PRODUCER_MAX_ENCODED_BYTES: usize = 192;
const LOGICAL_MAX_CHARS: usize = 384;
const LOGICAL_MAX_ENCODED_BYTES: usize = 512;
const HISTORICAL_SOURCE_NAME_MAX_CHARS: usize = 128;
const HISTORICAL_SOURCE_NAME_MAX_ENCODED_BYTES: usize = 256;
const HISTORICAL_SOURCE_PATH_MAX_CHARS: usize = 4096;
const HISTORICAL_SOURCE_PATH_MAX_ENCODED_BYTES: usize = 8192;
pub const ARTIFACT_MAX_ENCODED_BYTES: usize = 992;
pub const MANIFEST_MAX_ARTIFACTS: usize = 4096;
pub const MANIFEST_MAX_BYTES: usize = PUBLICATION_MANIFEST_MAX_BYTES as usize;
pub const PUBLICATION_COPY_BUFFER_BYTES: usize = 1024 * 1024;

/// Observe destination free space at publication admission without reserving
/// capacity.
pub fn observed_available_space(path: &Path) -> Result<u64, AttemptError> {
    fs4::available_space(path).map_err(|source| AttemptError::Io {
        operation: "observe publication free space",
        path: path.to_path_buf(),
        source,
    })
}

/// Discover bounded, plan-bound historical root receipts from the stable
/// pipeline-root control copy. Missing receipt metadata is an empty result;
/// malformed ownership metadata fails closed.
///
/// # Errors
///
/// Returns [`AttemptError`] for invalid selectors, unsafe namespace entries,
/// over-budget enumeration, or malformed retained manifests.
pub fn discover_retained_root_receipts(
    plan: &CompiledPlan,
    receipt_root: &ValidatedPath,
    execution_id: Option<&str>,
    observed_unix_ms: u64,
) -> Result<Vec<RetainedRootReceipt>, AttemptError> {
    if let Some(execution_id) = execution_id {
        validate_execution_id(execution_id)?;
    }
    let destination = AnchoredDirectory::open(receipt_root)?;
    let namespace = match destination.open_child(ATTEMPT_NAMESPACE_LEAF) {
        Ok(namespace) => namespace,
        Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {
            return Ok(Vec::new());
        }
        Err(error) => return Err(error.into()),
    };
    let execution_ids = if let Some(execution_id) = execution_id {
        vec![execution_id.to_owned()]
    } else {
        let entries = namespace.bounded_entries(
            usize::try_from(PUBLICATION_MAX_RETAINED_ATTEMPTS)
                .unwrap_or(usize::MAX)
                .saturating_add(2),
        )?;
        if !entries.complete {
            return Err(AttemptError::InvalidQuery(
                "historical receipt namespace exceeds its bounded entry limit",
            ));
        }
        let mut execution_ids = Vec::new();
        for entry in entries.entries {
            let name = entry.name.into_string().map_err(|_| {
                AttemptError::InvalidQuery(
                    "historical receipt namespace contains a non-UTF-8 entry",
                )
            })?;
            if name == ADMISSION_LOCK_LEAF && entry.kind == ContainedEntryKind::File {
                continue;
            }
            if entry.kind != ContainedEntryKind::Directory {
                return Err(AttemptError::InvalidQuery(
                    "historical receipt namespace contains an unsafe entry",
                ));
            }
            validate_execution_id(&name)?;
            execution_ids.push(name);
        }
        execution_ids.sort();
        execution_ids
    };

    let mut receipts = Vec::new();
    for execution_id in execution_ids {
        let Some(attempt_root) = AttemptRoot::open(receipt_root, &execution_id)? else {
            continue;
        };
        let manifest = read_manifest_from_anchor(&attempt_root.directory, observed_unix_ms)?;
        if manifest.execution_id != execution_id {
            return Err(AttemptError::InvalidManifest(
                "receipt manifest execution identity does not match its directory",
            ));
        }
        let Some(receipt) = manifest.root_receipt else {
            continue;
        };
        if !receipt.matches_plan(plan) {
            continue;
        }
        receipts.push(RetainedRootReceipt {
            execution_id,
            historical_sources: receipt.historical_sources,
            owned_root_ids: receipt.owned_root_ids,
        });
    }
    Ok(receipts)
}

/// Exact cross-platform outcome vocabulary preserved by publication and cleanup.
pub const ATTEMPT_EDGE_OUTCOME_TAXONOMY: [&str; 6] = [
    "cancellation_no_final",
    "cleanup_liveness",
    "confinement",
    "cross_filesystem_no_copy",
    "rename_visibility",
    "sync_durability",
];

/// Shared publication and cleanup prohibitions kept as an executable contract.
pub const ATTEMPT_PUBLICATION_PROHIBITIONS: [&str; 5] = [
    "no_visible_final_copy_fallback",
    "no_automatic_publication_mode_fallback",
    "no_cross_artifact_set_atomicity_claim",
    "no_cross_run_staging_sharing",
    "no_destructive_cleanup_by_raw_path",
];

/// Managed artifact role within one run-owned publication attempt.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum ArtifactKind {
    /// Ordinary output file.
    Primary,
    /// Per-source fan-out output.
    FanOut,
    /// Split output segment.
    Split,
    /// Dead-letter output.
    Dlq,
    /// Metadata sidecar associated with a data output.
    Sidecar,
}

/// One artifact registered before a run-owned attempt creates any files.
#[derive(Clone, Debug)]
pub struct ArtifactRegistration {
    kind: ArtifactKind,
    producer_label: String,
    logical_leaf: String,
    destination: ValidatedPath,
    disposition: PromotionDisposition,
}

/// Bounded logical source identity retained solely to reconstruct authored
/// fan-out templates after the source file is no longer discoverable.
#[derive(Clone, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(deny_unknown_fields)]
pub struct HistoricalSourceIdentity {
    source_name: String,
    source_path: String,
}

impl HistoricalSourceIdentity {
    /// Validate one source name and the exact logical path used by runtime
    /// template rendering.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when either value is empty or exceeds its
    /// bounded character or encoded-byte limit.
    pub fn new(
        source_name: impl Into<String>,
        source_path: impl Into<String>,
    ) -> Result<Self, AttemptError> {
        let source_name = source_name.into();
        let source_path = source_path.into();
        validate_bounded_text(
            &source_name,
            HISTORICAL_SOURCE_NAME_MAX_CHARS,
            HISTORICAL_SOURCE_NAME_MAX_ENCODED_BYTES,
            "historical source name exceeds its character or encoded byte limit",
        )?;
        validate_bounded_text(
            &source_path,
            HISTORICAL_SOURCE_PATH_MAX_CHARS,
            HISTORICAL_SOURCE_PATH_MAX_ENCODED_BYTES,
            "historical source path exceeds its character or encoded byte limit",
        )?;
        Ok(Self {
            source_name,
            source_path,
        })
    }

    /// Compiled source node name used to select the authored fan-out edge.
    pub fn source_name(&self) -> &str {
        &self.source_name
    }

    /// Exact logical source path passed to the authored path template.
    pub fn source_path(&self) -> &str {
        &self.source_path
    }
}

/// Plan-bound, path-free root receipt discovered from retained attempt
/// metadata.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RetainedRootReceipt {
    execution_id: String,
    historical_sources: Vec<HistoricalSourceIdentity>,
    owned_root_ids: Vec<String>,
}

impl RetainedRootReceipt {
    /// Execution whose retained roots this receipt authenticates.
    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    /// Historical source identities needed by authored fan-out templates.
    pub fn historical_sources(&self) -> &[HistoricalSourceIdentity] {
        &self.historical_sources
    }

    /// Sorted path-free identifiers for every output or spool root owned by
    /// the execution.
    pub fn owned_root_ids(&self) -> &[String] {
        &self.owned_root_ids
    }

    /// Verify that freshly rendered, validated roots match the path-free set
    /// retained by this execution.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when the reconstructed root set is empty,
    /// contains duplicates, or differs from the receipt.
    pub fn authenticate_roots(&self, roots: &[ValidatedPath]) -> Result<(), AttemptError> {
        if roots.is_empty() {
            return Err(AttemptError::InvalidQuery(
                "historical receipt reconstructed no owned roots",
            ));
        }
        let mut observed = roots
            .iter()
            .map(|root| owned_root_identifier(root.as_path()))
            .collect::<Vec<_>>();
        observed.sort();
        observed.dedup();
        if observed == self.owned_root_ids {
            Ok(())
        } else {
            Err(AttemptError::InvalidQuery(
                "historical receipt does not match reconstructed owned roots",
            ))
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
struct ManifestRootReceipt {
    pipeline_hash: String,
    historical_sources: Vec<HistoricalSourceIdentity>,
    owned_root_ids: Vec<String>,
}

impl ManifestRootReceipt {
    fn new_from_hash(
        pipeline_hash: &[u8; 32],
        mut historical_sources: Vec<HistoricalSourceIdentity>,
        mut owned_root_ids: Vec<String>,
    ) -> Result<Self, AttemptError> {
        historical_sources.sort();
        historical_sources.dedup();
        owned_root_ids.sort();
        owned_root_ids.dedup();
        let receipt = Self {
            pipeline_hash: blake3::Hash::from_bytes(*pipeline_hash)
                .to_hex()
                .to_string(),
            historical_sources,
            owned_root_ids,
        };
        receipt.validate()?;
        Ok(receipt)
    }

    fn validate(&self) -> Result<(), AttemptError> {
        validate_root_identifier(&self.pipeline_hash)?;
        if self.historical_sources.len() > MANIFEST_MAX_ARTIFACTS
            || self.owned_root_ids.is_empty()
            || self.owned_root_ids.len() > MANIFEST_MAX_ARTIFACTS
        {
            return Err(AttemptError::InvalidManifest(
                "root receipt is outside its bounded cardinality",
            ));
        }
        let mut previous_source = None;
        for source in &self.historical_sources {
            HistoricalSourceIdentity::new(source.source_name.clone(), source.source_path.clone())?;
            if previous_source.is_some_and(|previous: &HistoricalSourceIdentity| previous >= source)
            {
                return Err(AttemptError::InvalidManifest(
                    "historical source identities must be strictly ordered",
                ));
            }
            previous_source = Some(source);
        }
        let mut previous_root = None;
        for root_id in &self.owned_root_ids {
            validate_root_identifier(root_id)?;
            if previous_root.is_some_and(|previous: &str| previous >= root_id.as_str()) {
                return Err(AttemptError::InvalidManifest(
                    "receipt root identifiers must be strictly ordered",
                ));
            }
            previous_root = Some(root_id);
        }
        Ok(())
    }

    fn matches_plan(&self, plan: &CompiledPlan) -> bool {
        self.pipeline_hash
            == blake3::Hash::from_bytes(*plan.pipeline_hash())
                .to_hex()
                .as_str()
    }
}

impl ArtifactRegistration {
    /// Build and validate a bounded logical artifact registration.
    ///
    /// # Errors
    ///
    /// Returns [`AttemptError`] when the producer label or logical leaf is
    /// oversized, empty, or not a single relative path component.
    pub fn new(
        kind: ArtifactKind,
        producer_label: impl Into<String>,
        logical_leaf: impl Into<String>,
        destination: ValidatedPath,
        disposition: PromotionDisposition,
    ) -> Result<Self, AttemptError> {
        let producer_label = producer_label.into();
        let logical_leaf = logical_leaf.into();
        validate_text(
            "producer_label",
            &producer_label,
            PRODUCER_MAX_CHARS,
            PRODUCER_MAX_ENCODED_BYTES,
        )?;
        validate_text(
            "logical_leaf",
            &logical_leaf,
            LOGICAL_MAX_CHARS,
            LOGICAL_MAX_ENCODED_BYTES,
        )?;
        if Path::new(&logical_leaf).is_absolute()
            || Path::new(&logical_leaf).components().count() != 1
        {
            return Err(AttemptError::InvalidManifest(
                "logical_leaf must be one relative path component",
            ));
        }
        Ok(Self {
            kind,
            producer_label,
            logical_leaf,
            destination,
            disposition,
        })
    }
}

/// Writable artifact returned by [`AttemptPublication::create_run`].
#[derive(Debug)]
pub struct AttemptArtifactWriter {
    execution_id: String,
    artifact_id: String,
    kind: ArtifactKind,
    file: File,
}

/// Logical per-artifact result returned by run-owned publication.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArtifactPublicationResult {
    artifact_id: String,
    kind: ArtifactKind,
    logical_leaf: String,
    state: ArtifactState,
}

impl ArtifactPublicationResult {
    /// Stable artifact identity within the execution.
    pub fn artifact_id(&self) -> &str {
        &self.artifact_id
    }

    /// Managed artifact role.
    pub fn kind(&self) -> ArtifactKind {
        self.kind
    }

    /// Logical leaf without a physical directory prefix.
    pub fn logical_leaf(&self) -> &str {
        &self.logical_leaf
    }

    /// Exact terminal artifact state.
    pub fn state(&self) -> ArtifactState {
        self.state
    }
}

/// Path-free publication result for a run-owned artifact set.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttemptPublicationOutcome {
    /// Every artifact is visible and synchronized.
    Complete {
        /// Existing execution identity.
        execution_id: String,
        /// Exact logical result for every registered artifact.
        artifacts: Vec<ArtifactPublicationResult>,
        /// Number of post-publication cleanup-debt entries.
        cleanup_debt_count: usize,
    },
    /// At least one artifact is unpublished or durability is uncertain.
    Incomplete {
        /// Existing execution identity.
        execution_id: String,
        /// Exact logical result for every registered artifact.
        artifacts: Vec<ArtifactPublicationResult>,
        /// Number of post-publication cleanup-debt entries.
        cleanup_debt_count: usize,
    },
}

impl AttemptPublicationOutcome {
    /// Whether every artifact reached synchronized-visible state.
    pub fn is_complete(&self) -> bool {
        matches!(self, Self::Complete { .. })
    }

    /// Exact logical artifact results without physical paths.
    pub fn artifacts(&self) -> &[ArtifactPublicationResult] {
        match self {
            Self::Complete { artifacts, .. } | Self::Incomplete { artifacts, .. } => artifacts,
        }
    }
}

/// Publication error paired with the exact path-free visibility observed at
/// the failure boundary.
#[derive(Debug)]
pub struct AttemptPublicationFailure {
    source: Box<AttemptError>,
    outcome: AttemptPublicationOutcome,
}

impl AttemptPublicationFailure {
    /// Underlying publication failure.
    pub fn source_error(&self) -> &AttemptError {
        self.source.as_ref()
    }

    /// Per-artifact visibility after the failed publication attempt.
    pub fn outcome(&self) -> &AttemptPublicationOutcome {
        &self.outcome
    }
}

impl std::fmt::Display for AttemptPublicationFailure {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.source.fmt(formatter)
    }
}

impl std::error::Error for AttemptPublicationFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.source.as_ref())
    }
}

/// Explicit capability token for callers that sanitize physical paths before
/// rendering them outside trusted diagnostics.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct SanitizedPathOptIn;

/// Physical path view available only through explicit sanitized-output opt-in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ArtifactPhysicalPaths {
    /// Stable artifact identity.
    pub artifact_id: String,
    /// Physical final path.
    pub final_path: PathBuf,
    /// Physical destination quarantine path.
    pub quarantine_path: PathBuf,
}

impl AttemptArtifactWriter {
    /// Existing execution identity shared by every writer in this run.
    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    /// Stable bounded artifact identity.
    pub fn artifact_id(&self) -> &str {
        &self.artifact_id
    }

    /// Managed role of this artifact.
    pub fn kind(&self) -> ArtifactKind {
        self.kind
    }

    /// Borrow the restrictive file handle used by the format writer.
    pub fn file_mut(&mut self) -> &mut File {
        &mut self.file
    }

    /// Transfer the restrictive artifact handle to an existing format writer.
    pub(crate) fn into_file(self) -> File {
        self.file
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptState {
    Staging,
    Ready,
    Publishing,
    Complete,
    Incomplete,
    Abandoned,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ArtifactState {
    Staging,
    Ready,
    Promoting,
    Published,
    VisibleUnsynchronized,
    Unpublished,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactManifest {
    artifact_id: String,
    producer_label: String,
    logical_leaf: String,
    size_bytes: u64,
    blake3_hex: String,
    state: ArtifactState,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    destination_root_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    final_leaf: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quarantine_leaf: Option<String>,
}

impl ArtifactManifest {
    pub fn new(
        artifact_id: &str,
        producer_label: &str,
        logical_leaf: &str,
        size_bytes: u64,
        blake3_hex: &str,
        state: ArtifactState,
    ) -> Result<Self, AttemptError> {
        let artifact = Self {
            artifact_id: artifact_id.to_owned(),
            producer_label: producer_label.to_owned(),
            logical_leaf: logical_leaf.to_owned(),
            size_bytes,
            blake3_hex: blake3_hex.to_owned(),
            state,
            destination_root_id: None,
            final_leaf: None,
            quarantine_leaf: None,
        };
        artifact.validate()?;
        Ok(artifact)
    }

    pub fn artifact_id(&self) -> &str {
        &self.artifact_id
    }

    pub fn state(&self) -> ArtifactState {
        self.state
    }

    fn with_destination(
        mut self,
        destination_root_id: String,
        final_leaf: String,
        quarantine_leaf: String,
    ) -> Result<Self, AttemptError> {
        self.destination_root_id = Some(destination_root_id);
        self.final_leaf = Some(final_leaf);
        self.quarantine_leaf = Some(quarantine_leaf);
        self.validate()?;
        Ok(self)
    }

    pub fn encoded_len(&self) -> Result<usize, AttemptError> {
        Ok(serde_json::to_vec(self)
            .map_err(AttemptError::Serialize)?
            .len())
    }

    fn validate(&self) -> Result<(), AttemptError> {
        validate_artifact_id(&self.artifact_id)?;
        validate_text(
            "producer_label",
            &self.producer_label,
            PRODUCER_MAX_CHARS,
            PRODUCER_MAX_ENCODED_BYTES,
        )?;
        validate_text(
            "logical_leaf",
            &self.logical_leaf,
            LOGICAL_MAX_CHARS,
            LOGICAL_MAX_ENCODED_BYTES,
        )?;
        if Path::new(&self.logical_leaf).is_absolute()
            || Path::new(&self.logical_leaf).components().count() != 1
        {
            return Err(AttemptError::InvalidManifest(
                "logical_leaf must be one relative path component",
            ));
        }
        match (
            &self.destination_root_id,
            &self.final_leaf,
            &self.quarantine_leaf,
        ) {
            (Some(root_id), Some(final_leaf), Some(quarantine_leaf)) => {
                validate_root_identifier(root_id)?;
                if Path::new(final_leaf).is_absolute()
                    || Path::new(final_leaf).components().count() != 1
                {
                    return Err(AttemptError::InvalidManifest(
                        "final_leaf must be one relative path component",
                    ));
                }
                validate_artifact_leaf(quarantine_leaf)?;
            }
            (None, None, None) => {}
            _ => {
                return Err(AttemptError::InvalidManifest(
                    "artifact destination identity must be complete",
                ));
            }
        }
        if self.state == ArtifactState::Promoting && self.destination_root_id.is_none() {
            return Err(AttemptError::InvalidManifest(
                "promoting artifact is missing destination identity",
            ));
        }
        if self.blake3_hex.len() != 64
            || !self
                .blake3_hex
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(AttemptError::InvalidManifest(
                "blake3_hex must be 64 lowercase hexadecimal characters",
            ));
        }
        if self.encoded_len()? > ARTIFACT_MAX_ENCODED_BYTES {
            return Err(AttemptError::InvalidManifest(
                "artifact entry exceeds its encoded byte limit",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptManifest {
    schema: String,
    execution_id: String,
    created_unix_ms: u64,
    eligible_after_unix_ms: u64,
    state: AttemptState,
    artifact_count: usize,
    total_bytes: u64,
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    admitted_bytes: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    root_receipt: Option<ManifestRootReceipt>,
    artifacts: Vec<ArtifactManifest>,
}

impl AttemptManifest {
    pub fn new(
        execution_id: &str,
        created_unix_ms: u64,
        eligible_after_unix_ms: u64,
        state: AttemptState,
        artifacts: Vec<ArtifactManifest>,
    ) -> Result<Self, AttemptError> {
        let total_bytes = artifacts.iter().try_fold(0_u64, |total, artifact| {
            total
                .checked_add(artifact.size_bytes)
                .ok_or(AttemptError::InvalidManifest(
                    "artifact byte total overflows u64",
                ))
        })?;
        let manifest = Self {
            schema: MANIFEST_SCHEMA.to_owned(),
            execution_id: execution_id.to_owned(),
            created_unix_ms,
            eligible_after_unix_ms,
            state,
            artifact_count: artifacts.len(),
            total_bytes,
            admitted_bytes: 0,
            root_receipt: None,
            artifacts,
        };
        manifest.validate(None)?;
        Ok(manifest)
    }

    pub fn read(path: &Path, observed_unix_ms: u64) -> Result<Self, AttemptError> {
        let mut file = File::open(path).map_err(|source| AttemptError::Io {
            operation: "open attempt manifest",
            path: path.to_path_buf(),
            source,
        })?;
        let mut bytes = Vec::new();
        std::io::Read::by_ref(&mut file)
            .take((MANIFEST_MAX_BYTES + 1) as u64)
            .read_to_end(&mut bytes)
            .map_err(|source| AttemptError::Io {
                operation: "read attempt manifest",
                path: path.to_path_buf(),
                source,
            })?;
        Self::from_bytes(&bytes, observed_unix_ms)
    }

    pub fn from_bytes(bytes: &[u8], observed_unix_ms: u64) -> Result<Self, AttemptError> {
        if bytes.len() > MANIFEST_MAX_BYTES {
            return Err(AttemptError::InvalidManifest(
                "attempt manifest exceeds its byte limit",
            ));
        }
        let manifest: Self = serde_json::from_slice(bytes).map_err(AttemptError::Deserialize)?;
        manifest.validate(Some(observed_unix_ms))?;
        if manifest.to_bytes()?.as_slice() != bytes {
            return Err(AttemptError::InvalidManifest(
                "attempt manifest is not in canonical compact form",
            ));
        }
        Ok(manifest)
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>, AttemptError> {
        self.validate(None)?;
        let bytes = serde_json::to_vec(self).map_err(AttemptError::Serialize)?;
        if bytes.len() > MANIFEST_MAX_BYTES {
            return Err(AttemptError::InvalidManifest(
                "attempt manifest exceeds its byte limit",
            ));
        }
        Ok(bytes)
    }

    pub fn state(&self) -> AttemptState {
        self.state
    }

    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    pub fn artifact_count(&self) -> usize {
        self.artifact_count
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }

    /// Durable aggregate byte reservation held while physical ownership is
    /// not yet exact.
    pub fn admitted_bytes(&self) -> u64 {
        self.admitted_bytes
    }

    pub fn artifacts(&self) -> &[ArtifactManifest] {
        &self.artifacts
    }

    fn with_admitted_bytes(mut self, admitted_bytes: u64) -> Result<Self, AttemptError> {
        self.admitted_bytes = admitted_bytes;
        self.validate(None)?;
        Ok(self)
    }

    fn with_root_receipt(
        mut self,
        root_receipt: Option<ManifestRootReceipt>,
    ) -> Result<Self, AttemptError> {
        self.root_receipt = root_receipt;
        self.validate(None)?;
        Ok(self)
    }

    fn validate(&self, observed_unix_ms: Option<u64>) -> Result<(), AttemptError> {
        if self.schema != MANIFEST_SCHEMA {
            return Err(AttemptError::InvalidManifest(
                "unsupported attempt manifest schema",
            ));
        }
        validate_execution_id(&self.execution_id)?;
        if self.eligible_after_unix_ms < self.created_unix_ms {
            return Err(AttemptError::InvalidManifest(
                "eligible clock precedes attempt creation",
            ));
        }
        if observed_unix_ms.is_some_and(|observed| self.created_unix_ms > observed) {
            return Err(AttemptError::InvalidManifest(
                "attempt creation clock is later than observation clock",
            ));
        }
        if self.artifacts.len() > MANIFEST_MAX_ARTIFACTS
            || self.artifact_count != self.artifacts.len()
        {
            return Err(AttemptError::InvalidManifest("artifact count is invalid"));
        }
        let mut total_bytes = 0_u64;
        let mut previous = None;
        for artifact in &self.artifacts {
            artifact.validate()?;
            if previous.is_some_and(|id: &str| id >= artifact.artifact_id.as_str()) {
                return Err(AttemptError::InvalidManifest(
                    "artifacts must be strictly ordered by artifact_id",
                ));
            }
            previous = Some(artifact.artifact_id.as_str());
            total_bytes = total_bytes.checked_add(artifact.size_bytes).ok_or(
                AttemptError::InvalidManifest("artifact byte total overflows u64"),
            )?;
        }
        if total_bytes != self.total_bytes {
            return Err(AttemptError::InvalidManifest(
                "artifact byte total does not match entries",
            ));
        }
        if let Some(receipt) = &self.root_receipt {
            receipt.validate()?;
        }
        if self.state == AttemptState::Complete
            && self
                .artifacts
                .iter()
                .any(|artifact| artifact.state != ArtifactState::Published)
        {
            return Err(AttemptError::InvalidManifest(
                "complete attempt contains a non-published artifact",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AttemptFault {
    Write,
    Quota,
    Copy,
    FileSync,
    DestinationFileSync,
    Digest,
    ManifestReplace,
    PromotionInterrupted,
    PromotionInterruptedAfterFirst,
    BeforeRename,
    DirectorySync,
    /// First artifact becomes visible without its parent-directory
    /// synchronization, then the terminal manifest write fails.
    DirectorySyncThenManifestReplace,
    /// First artifact publishes but leaks its staged file, then promotion of
    /// the second artifact is interrupted.
    CleanupThenPromotionInterrupted,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AttemptTestStage {
    Copy,
    FileSynchronization,
    Rename,
    ParentDirectorySynchronization,
    CompleteBeforeCleanup,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttemptTestEvent {
    pub execution_id: String,
    pub artifact_id: String,
    pub publication_mode: PublicationMode,
    pub stage: AttemptTestStage,
}

#[cfg(target_os = "linux")]
#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct AttemptControlMessage {
    schema: String,
    action: String,
    execution_id: String,
    artifact_id: String,
    publication_mode: PublicationMode,
    stage: AttemptTestStage,
}

#[cfg(target_os = "linux")]
struct QualificationStageControl {
    writer: UnixStream,
    reader: BufReader<UnixStream>,
    seen: BTreeSet<(String, AttemptTestStage)>,
}

#[cfg(target_os = "linux")]
impl QualificationStageControl {
    fn new(stream: UnixStream, timeout: Duration) -> Result<Self, AttemptError> {
        if timeout.is_zero() || timeout > Duration::from_secs(30) {
            return Err(AttemptError::QualificationControl(
                "qualification control timeout is outside its bound",
            ));
        }
        stream
            .set_read_timeout(Some(timeout))
            .and_then(|()| stream.set_write_timeout(Some(timeout)))
            .map_err(|_| {
                AttemptError::QualificationControl("qualification control timeout setup failed")
            })?;
        let reader = BufReader::new(stream.try_clone().map_err(|_| {
            AttemptError::QualificationControl("qualification control endpoint clone failed")
        })?);
        Ok(Self {
            writer: stream,
            reader,
            seen: BTreeSet::new(),
        })
    }

    fn await_release(&mut self, event: AttemptTestEvent) -> Result<(), AttemptError> {
        if !self.seen.insert((event.artifact_id.clone(), event.stage)) {
            return Err(AttemptError::QualificationControl(
                "qualification control stage was emitted more than once",
            ));
        }
        let ready = AttemptControlMessage {
            schema: "clinker.attempt-stage-control/v1".to_owned(),
            action: "stage_ready".to_owned(),
            execution_id: event.execution_id.clone(),
            artifact_id: event.artifact_id.clone(),
            publication_mode: event.publication_mode,
            stage: event.stage,
        };
        serde_json::to_writer(&mut self.writer, &ready).map_err(|_| {
            AttemptError::QualificationControl("qualification stage-ready encoding failed")
        })?;
        self.writer
            .write_all(b"\n")
            .and_then(|()| self.writer.flush())
            .map_err(|_| {
                AttemptError::QualificationControl("qualification stage-ready delivery failed")
            })?;

        let mut encoded = Vec::new();
        loop {
            if encoded.len() == 4_096 {
                return Err(AttemptError::QualificationControl(
                    "qualification release exceeds its byte bound",
                ));
            }
            let mut byte = [0_u8; 1];
            self.reader.read_exact(&mut byte).map_err(|_| {
                AttemptError::QualificationControl(
                    "qualification release was missing or exceeded its deadline",
                )
            })?;
            if byte[0] == b'\n' {
                break;
            }
            encoded.push(byte[0]);
        }
        let release: AttemptControlMessage = serde_json::from_slice(&encoded).map_err(|_| {
            AttemptError::QualificationControl("qualification release is malformed")
        })?;
        if release.schema != ready.schema
            || release.action != "release"
            || release.execution_id != ready.execution_id
            || release.artifact_id != ready.artifact_id
            || release.publication_mode != ready.publication_mode
            || release.stage != ready.stage
        {
            return Err(AttemptError::QualificationControl(
                "qualification release does not match the exact stage identity",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CleanupDisposition {
    Removed,
    AlreadyAbsent,
    Kept,
}

/// Stable reason an attempt remains retained or a bounded query stops.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CleanupDebtKind {
    /// The entry budget was consumed exactly.
    EntryBudget,
    /// The considered-byte budget would be exceeded by the next regular file.
    ByteBudget,
    /// The monotonic elapsed-time budget was consumed exactly.
    TimeBudget,
    /// The supplied monotonic clock moved backwards.
    MonotonicClock,
    /// A live owner still holds the attempt lock.
    LiveAttempt,
    /// Ownership metadata was missing or inconsistent.
    InvalidOwnership,
    /// The durable manifest was malformed, unsupported, or unreadable.
    InvalidManifest,
    /// The attempt contained a child not named by its ownership manifest.
    UnknownChild,
    /// A link, reparse point, or other unsupported filesystem object was observed.
    UnsafeEntry,
    /// Durable wall-clock evidence was ambiguous.
    ClockAmbiguous,
    /// A contained filesystem operation failed conservatively.
    Operational,
    /// Cleanup was interrupted after making bounded progress.
    Interrupted,
}

/// Path-free, bounded cleanup debt suitable for operator diagnostics.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CleanupDebt {
    kind: CleanupDebtKind,
    detail: &'static str,
}

impl CleanupDebt {
    fn new(kind: CleanupDebtKind, detail: &'static str) -> Self {
        Self { kind, detail }
    }

    /// Stable debt category.
    pub fn kind(&self) -> CleanupDebtKind {
        self.kind
    }

    /// Bounded path-free explanation.
    pub fn detail(&self) -> &'static str {
        self.detail
    }
}

/// Versioned opaque cursor for a single bounded selector.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AttemptContinuation {
    schema: String,
    plan_hash: [u8; 32],
    root_identifier: String,
    selector: String,
    cursor: Option<String>,
    binding: [u8; 32],
}

impl AttemptContinuation {
    /// Encode a canonical compact continuation.
    pub fn to_bytes(&self) -> Result<Vec<u8>, AttemptError> {
        validate_continuation(self)?;
        serde_json::to_vec(self).map_err(AttemptError::Serialize)
    }

    /// Decode and validate a versioned canonical continuation.
    pub fn from_bytes(bytes: &[u8]) -> Result<Self, AttemptError> {
        if bytes.len() > 2_048 {
            return Err(AttemptError::InvalidContinuation(
                "continuation exceeds its encoded byte limit",
            ));
        }
        let continuation: Self =
            serde_json::from_slice(bytes).map_err(AttemptError::Deserialize)?;
        validate_continuation(&continuation)?;
        if continuation.to_bytes()?.as_slice() != bytes {
            return Err(AttemptError::InvalidContinuation(
                "continuation is not in canonical compact form",
            ));
        }
        Ok(continuation)
    }
}

/// Exact query bounds consumed by a list, inspection, preview, or purge.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct AttemptQueryBounds {
    considered_entries: u64,
    considered_bytes: u64,
    elapsed_ms: u64,
}

impl AttemptQueryBounds {
    /// Directory entries visited through retained handles.
    pub fn considered_entries(&self) -> u64 {
        self.considered_entries
    }

    /// Regular-file sizes admitted into the considered-byte budget.
    pub fn considered_bytes(&self) -> u64 {
        self.considered_bytes
    }

    /// Last observed monotonic elapsed time.
    pub fn elapsed_ms(&self) -> u64 {
        self.elapsed_ms
    }
}

#[derive(Clone, Eq, PartialEq)]
pub struct AttemptInspection {
    execution_id: String,
    disposition: CleanupDisposition,
    state: Option<AttemptState>,
    created_unix_ms: Option<u64>,
    eligible_after_unix_ms: Option<u64>,
    retained_bytes: Option<u64>,
    admitted_bytes: u64,
    artifact_ids: Vec<String>,
    artifact_states: Vec<(String, ArtifactState)>,
    cleanup_debt: Vec<CleanupDebt>,
    bounds: AttemptQueryBounds,
    physical_path: Option<PathBuf>,
    eligible: bool,
    owner_metadata_only: bool,
}

impl std::fmt::Debug for AttemptInspection {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("AttemptInspection")
            .field("execution_id", &self.execution_id)
            .field("disposition", &self.disposition)
            .field("state", &self.state)
            .field("created_unix_ms", &self.created_unix_ms)
            .field("eligible_after_unix_ms", &self.eligible_after_unix_ms)
            .field("artifact_ids", &self.artifact_ids)
            .field("cleanup_debt", &self.cleanup_debt)
            .field("bounds", &self.bounds)
            .field("eligible", &self.eligible)
            .finish()
    }
}

impl AttemptInspection {
    pub fn execution_id(&self) -> &str {
        &self.execution_id
    }

    pub fn disposition(&self) -> CleanupDisposition {
        self.disposition
    }

    /// Durable attempt lifecycle state, when ownership parsed successfully.
    pub fn state(&self) -> Option<AttemptState> {
        self.state
    }

    /// Persisted creation timestamp, when ownership parsed successfully.
    pub fn created_unix_ms(&self) -> Option<u64> {
        self.created_unix_ms
    }

    /// Persisted creation-grace timestamp, when ownership parsed successfully.
    pub fn eligible_after_unix_ms(&self) -> Option<u64> {
        self.eligible_after_unix_ms
    }

    /// Durable logical artifact bytes owned by this attempt.
    pub fn retained_bytes(&self) -> Option<u64> {
        self.retained_bytes
    }

    /// Stable logical artifact identities physically observed in this root and
    /// named by the durable manifest.
    pub fn artifact_ids(&self) -> &[String] {
        &self.artifact_ids
    }

    /// Reconciled per-artifact state from durable intent and handle-relative
    /// final/quarantine observations.
    pub fn artifact_states(&self) -> &[(String, ArtifactState)] {
        &self.artifact_states
    }

    /// Conservative reasons this attempt remains retained.
    pub fn cleanup_debt(&self) -> &[CleanupDebt] {
        &self.cleanup_debt
    }

    /// Exact bounds consumed while producing this inspection.
    pub fn bounds(&self) -> AttemptQueryBounds {
        self.bounds
    }

    /// Whether durable state and the configured policy make this attempt eligible.
    pub fn is_eligible(&self) -> bool {
        self.eligible
    }

    /// Whether metadata-last cleanup reached the exact terminal live-lock-only
    /// form and can be resumed without a continuation token.
    pub fn is_owner_metadata_cleanup(&self) -> bool {
        self.owner_metadata_only
    }

    /// Physical attempt path behind explicit sanitized-output opt-in.
    pub fn physical_path_for_sanitized_output(&self, _opt_in: SanitizedPathOptIn) -> Option<&Path> {
        self.physical_path.as_deref()
    }
}

/// Path-free list entry for one positively identified attempt.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttemptListEntry {
    inspection: AttemptInspection,
}

impl AttemptListEntry {
    /// Logical execution identity from a supported manifest.
    pub fn execution_id(&self) -> &str {
        self.inspection.execution_id()
    }

    /// Full path-free inspection truth.
    pub fn inspection(&self) -> &AttemptInspection {
        &self.inspection
    }
}

/// One bounded page of owned attempts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AttemptList {
    entries: Vec<AttemptListEntry>,
    continuation: Option<AttemptContinuation>,
    cleanup_debt: Vec<CleanupDebt>,
    bounds: AttemptQueryBounds,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PurgeSelector {
    Execution(String),
    Expired,
}

/// Typed purge selector bound to a compiled plan and owned root.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PurgeRequest {
    plan_hash: [u8; 32],
    root_identifier: String,
    selector: PurgeSelector,
}

/// Exact terminal state of one purge invocation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PurgeDisposition {
    /// The selected attempt and its owner metadata were removed.
    Removed,
    /// The selected attempt was already absent.
    AlreadyAbsent,
    /// Safety or eligibility evidence required retaining the attempt.
    Kept,
    /// Bounded work stopped after zero or more safe mutations.
    Partial,
}

/// Non-mutating bounded purge selection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PurgePreview {
    selected_execution_ids: Vec<String>,
    inspections: Vec<AttemptInspection>,
    continuation: Option<AttemptContinuation>,
    cleanup_debt: Vec<CleanupDebt>,
    bounds: AttemptQueryBounds,
}

impl PurgePreview {
    /// Eligible logical executions selected without filesystem mutation.
    pub fn selected_execution_ids(&self) -> &[String] {
        &self.selected_execution_ids
    }

    /// Path-free inspection evidence behind the selection.
    pub fn inspections(&self) -> &[AttemptInspection] {
        &self.inspections
    }

    /// Cursor for the next bounded preview page.
    pub fn continuation(&self) -> Option<&AttemptContinuation> {
        self.continuation.as_ref()
    }

    /// Budget and ambiguity debt encountered during preview.
    pub fn cleanup_debt(&self) -> &[CleanupDebt] {
        &self.cleanup_debt
    }

    /// Exact bounds consumed by preview.
    pub fn bounds(&self) -> AttemptQueryBounds {
        self.bounds
    }
}

/// Exact bounded result of purge execution.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PurgeReport {
    disposition: PurgeDisposition,
    selected_execution_ids: Vec<String>,
    removed_execution_ids: Vec<String>,
    kept_execution_ids: Vec<String>,
    removed_artifact_count: usize,
    continuation: Option<AttemptContinuation>,
    cleanup_debt: Vec<CleanupDebt>,
    bounds: AttemptQueryBounds,
}

impl PurgeReport {
    /// Terminal state of this bounded invocation.
    pub fn disposition(&self) -> PurgeDisposition {
        self.disposition
    }

    /// Logical executions selected by the request.
    pub fn selected_execution_ids(&self) -> &[String] {
        &self.selected_execution_ids
    }

    /// Logical executions fully removed by this invocation.
    pub fn removed_execution_ids(&self) -> &[String] {
        &self.removed_execution_ids
    }

    /// Logical executions retained after this invocation.
    pub fn kept_execution_ids(&self) -> &[String] {
        &self.kept_execution_ids
    }

    /// Owned artifact files removed by this invocation.
    pub fn removed_artifact_count(&self) -> usize {
        self.removed_artifact_count
    }

    /// Cursor required to resume partial bounded cleanup.
    pub fn continuation(&self) -> Option<&AttemptContinuation> {
        self.continuation.as_ref()
    }

    /// Exact retryable cleanup debt.
    pub fn cleanup_debt(&self) -> &[CleanupDebt] {
        &self.cleanup_debt
    }

    /// Exact bounds consumed by execution.
    pub fn bounds(&self) -> AttemptQueryBounds {
        self.bounds
    }
}

impl AttemptList {
    /// Positively identified attempts in deterministic logical order.
    pub fn entries(&self) -> &[AttemptListEntry] {
        &self.entries
    }

    /// Cursor for the next bounded page, if traversal stopped early.
    pub fn continuation(&self) -> Option<&AttemptContinuation> {
        self.continuation.as_ref()
    }

    /// Query-level budget or ambiguity debt.
    pub fn cleanup_debt(&self) -> &[CleanupDebt] {
        &self.cleanup_debt
    }

    /// Directory entries visited through retained handles.
    pub fn considered_entries(&self) -> u64 {
        self.bounds.considered_entries()
    }

    /// Regular-file metadata bytes admitted by the query.
    pub fn considered_bytes(&self) -> u64 {
        self.bounds.considered_bytes()
    }

    /// Last monotonic elapsed time observed by the query.
    pub fn elapsed_ms(&self) -> u64 {
        self.bounds.elapsed_ms()
    }
}

#[derive(Clone, Debug)]
struct OwnedAttemptRoot {
    identifier: String,
    destination: ValidatedPath,
}

#[derive(Clone, Debug)]
struct RetainedInventoryEntry {
    root_identifier: String,
    execution_id: String,
    retained_bytes: u64,
    admitted_bytes: u64,
    eligible: bool,
}

#[derive(Debug)]
struct QueryBudget {
    entry_limit: u64,
    byte_limit: u64,
    time_limit_ms: u64,
    bounds: AttemptQueryBounds,
    last_elapsed_ms: Option<u64>,
}

impl QueryBudget {
    fn new(policy: &ResolvedPublicationPolicy) -> Self {
        Self {
            entry_limit: policy.sweep_entry_limit(),
            byte_limit: policy.sweep_byte_limit(),
            time_limit_ms: policy.sweep_time_limit_ms(),
            bounds: AttemptQueryBounds::default(),
            last_elapsed_ms: None,
        }
    }

    fn resume(policy: &ResolvedPublicationPolicy, bounds: AttemptQueryBounds) -> Self {
        Self {
            entry_limit: policy.sweep_entry_limit(),
            byte_limit: policy.sweep_byte_limit(),
            time_limit_ms: policy.sweep_time_limit_ms(),
            bounds,
            last_elapsed_ms: None,
        }
    }

    fn observe_time(&mut self, elapsed_ms: u64) -> Result<(), AttemptError> {
        if self
            .last_elapsed_ms
            .is_some_and(|previous| elapsed_ms < previous)
        {
            return Err(AttemptError::InvalidQuery(
                "monotonic elapsed time moved backwards",
            ));
        }
        self.last_elapsed_ms = Some(elapsed_ms);
        self.bounds.elapsed_ms = elapsed_ms;
        Ok(())
    }

    fn visit(
        &mut self,
        _kind: ContainedEntryKind,
        _size_bytes: Option<u64>,
        elapsed_ms: u64,
    ) -> Result<(), CleanupDebt> {
        if self
            .last_elapsed_ms
            .is_some_and(|previous| elapsed_ms < previous)
        {
            return Err(CleanupDebt::new(
                CleanupDebtKind::MonotonicClock,
                "monotonic elapsed time moved backwards",
            ));
        }
        self.last_elapsed_ms = Some(elapsed_ms);
        self.bounds.elapsed_ms = elapsed_ms;
        if elapsed_ms >= self.time_limit_ms {
            return Err(CleanupDebt::new(
                CleanupDebtKind::TimeBudget,
                "monotonic time budget stopped the query",
            ));
        }
        if self.bounds.considered_entries == self.entry_limit {
            return Err(CleanupDebt::new(
                CleanupDebtKind::EntryBudget,
                "entry budget stopped the query",
            ));
        }
        self.bounds.considered_entries =
            self.bounds
                .considered_entries
                .checked_add(1)
                .ok_or_else(|| {
                    CleanupDebt::new(
                        CleanupDebtKind::EntryBudget,
                        "entry accounting overflow stopped the query",
                    )
                })?;
        Ok(())
    }

    fn consume_bytes(&mut self, bytes: usize) -> Result<(), CleanupDebt> {
        let bytes = u64::try_from(bytes).map_err(|_| {
            CleanupDebt::new(
                CleanupDebtKind::ByteBudget,
                "considered-byte accounting overflow stopped the query",
            )
        })?;
        let next = self
            .bounds
            .considered_bytes
            .checked_add(bytes)
            .ok_or_else(|| {
                CleanupDebt::new(
                    CleanupDebtKind::ByteBudget,
                    "considered-byte accounting overflow stopped the query",
                )
            })?;
        if next > self.byte_limit {
            return Err(CleanupDebt::new(
                CleanupDebtKind::ByteBudget,
                "considered-byte budget stopped the query",
            ));
        }
        self.bounds.considered_bytes = next;
        Ok(())
    }

    fn check_time(&mut self, elapsed_ms: u64) -> Result<(), CleanupDebt> {
        if self
            .last_elapsed_ms
            .is_some_and(|previous| elapsed_ms < previous)
        {
            return Err(CleanupDebt::new(
                CleanupDebtKind::MonotonicClock,
                "monotonic elapsed time moved backwards",
            ));
        }
        self.last_elapsed_ms = Some(elapsed_ms);
        self.bounds.elapsed_ms = elapsed_ms;
        if elapsed_ms >= self.time_limit_ms {
            Err(CleanupDebt::new(
                CleanupDebtKind::TimeBudget,
                "monotonic time budget stopped cleanup",
            ))
        } else {
            Ok(())
        }
    }

    fn bounds(&self) -> AttemptQueryBounds {
        self.bounds
    }
}

/// Retained ownership boundary for one execution directory.
#[derive(Debug)]
pub struct AttemptRoot {
    destination: AnchoredDirectory,
    namespace: AnchoredDirectory,
    directory: AnchoredDirectory,
    execution_id: String,
    path: PathBuf,
}

impl AttemptRoot {
    fn create(destination_root: &ValidatedPath, execution_id: &str) -> Result<Self, AttemptError> {
        let destination = AnchoredDirectory::open(destination_root)?;
        let namespace = match destination.create_child(ATTEMPT_NAMESPACE_LEAF) {
            Ok(namespace) => namespace,
            Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::AlreadyExists) => {
                destination.open_child(ATTEMPT_NAMESPACE_LEAF)?
            }
            Err(error) => return Err(error.into()),
        };
        let directory = namespace.create_child(execution_id)?;
        let path = directory.path().to_path_buf();
        Ok(Self {
            destination,
            namespace,
            directory,
            execution_id: execution_id.to_owned(),
            path,
        })
    }

    fn open(
        destination_root: &ValidatedPath,
        execution_id: &str,
    ) -> Result<Option<Self>, AttemptError> {
        let destination = AnchoredDirectory::open(destination_root)?;
        let namespace = match destination.open_child(ATTEMPT_NAMESPACE_LEAF) {
            Ok(namespace) => namespace,
            Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let directory = match namespace.open_child(execution_id) {
            Ok(directory) => directory,
            Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let path = directory.path().to_path_buf();
        Ok(Some(Self {
            destination,
            namespace,
            directory,
            execution_id: execution_id.to_owned(),
            path,
        }))
    }

    fn remove_empty(self) -> Result<(), AttemptError> {
        let Self {
            destination,
            namespace,
            directory,
            execution_id,
            ..
        } = self;
        drop(directory);
        namespace.remove_child(&execution_id)?;
        namespace.sync()?;
        drop(namespace);
        match destination.remove_child(ATTEMPT_NAMESPACE_LEAF) {
            Ok(()) => destination.sync().map_err(AttemptError::from),
            Err(error)
                if matches!(
                    containment_kind(&error),
                    Some(std::io::ErrorKind::DirectoryNotEmpty | std::io::ErrorKind::NotFound)
                ) =>
            {
                Ok(())
            }
            Err(error) => Err(error.into()),
        }
    }
}

#[derive(Debug, Error)]
pub enum AttemptError {
    #[error("invalid attempt manifest: {0}")]
    InvalidManifest(&'static str),
    #[error("invalid attempt transition: {0}")]
    InvalidTransition(&'static str),
    #[error("invalid attempt query: {0}")]
    InvalidQuery(&'static str),
    #[error("invalid attempt continuation: {0}")]
    InvalidContinuation(&'static str),
    #[error("injected attempt publication failure at {0}")]
    Injected(&'static str),
    #[error("qualification publication control failed: {0}")]
    QualificationControl(&'static str),
    #[error("artifact destination collision between producers {first:?} and {second:?}")]
    RegistrationCollision { first: String, second: String },
    #[error(
        "destination artifact integrity mismatch: expected {expected_bytes} bytes, observed {observed_bytes} bytes"
    )]
    IntegrityMismatch {
        expected_bytes: u64,
        observed_bytes: u64,
    },
    #[error(
        "attempt artifacts total {actual_bytes} bytes exceeds the admitted bound {admitted_bytes} bytes"
    )]
    AttemptByteLimitExceeded {
        actual_bytes: u64,
        admitted_bytes: u64,
    },
    #[error("retained-attempt admission could not be proven: {0}")]
    AggregateAdmissionUnproven(&'static str),
    #[error("retained attempt count {retained} reaches the configured limit {limit}")]
    RetainedAttemptLimitExceeded { retained: u64, limit: u64 },
    #[error(
        "retained attempt bytes {retained_bytes} plus admission {admission_bytes} exceed the configured limit {limit}"
    )]
    RetainedByteLimitExceeded {
        retained_bytes: u64,
        admission_bytes: u64,
        limit: u64,
    },
    #[error("attempt manifest serialization failed: {0}")]
    Serialize(serde_json::Error),
    #[error("attempt manifest parsing failed: {0}")]
    Deserialize(serde_json::Error),
    #[error("{operation} failed for {path}: {source}", path = path.display())]
    Io {
        operation: &'static str,
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error(transparent)]
    Containment(#[from] ContainmentError),
    #[error(transparent)]
    Pipeline(#[from] PipelineError),
}

fn destination_parent(destination: &ValidatedPath) -> Result<ValidatedPath, AttemptError> {
    let parent = destination
        .as_path()
        .parent()
        .ok_or(AttemptError::InvalidManifest(
            "artifact destination has no parent",
        ))?;
    validate_path(Path::new("."), parent, false)
        .map_err(|_| AttemptError::InvalidManifest("destination parent failed validation"))
}

fn destination_leaf(destination: &ValidatedPath) -> Result<String, AttemptError> {
    destination
        .as_path()
        .file_name()
        .and_then(|leaf| leaf.to_str())
        .map(str::to_owned)
        .ok_or(AttemptError::InvalidManifest(
            "artifact destination leaf is not valid UTF-8",
        ))
}

/// A stable key for a destination root.
///
/// Through the shared destination identity, so a root and an output
/// destination inside it are reduced the same way: one physical location has
/// one key wherever it is asked about.
fn destination_root_key(path: &Path) -> String {
    clinker_plan::config::destination_identity(path)
}

fn persist_manifest_in_root(
    attempt_root: &AttemptRoot,
    profile: DestinationProfile,
    manifest: &AttemptManifest,
    inject_replace_failure: bool,
) -> Result<(), AttemptError> {
    let next_path = attempt_root.path.join("manifest.next");
    match attempt_root.directory.remove_file("manifest.next") {
        Ok(()) => {}
        Err(error) if containment_kind(&error) == Some(std::io::ErrorKind::NotFound) => {}
        Err(error) => return Err(error.into()),
    }
    let mut next = attempt_root.directory.create_file("manifest.next")?;
    next.write_all(&manifest.to_bytes()?)
        .and_then(|()| next.sync_all())
        .map_err(|source| AttemptError::Io {
            operation: "write attempt manifest replacement",
            path: next_path,
            source,
        })?;
    drop(next);
    if inject_replace_failure {
        return Err(AttemptError::Injected("manifest replacement"));
    }
    let source = validate_path(Path::new("manifest.next"), &attempt_root.path, false)
        .map_err(|_| AttemptError::InvalidManifest("manifest source failed validation"))?;
    let destination = validate_path(Path::new("manifest.json"), &attempt_root.path, false)
        .map_err(|_| AttemptError::InvalidManifest("manifest destination failed validation"))?;
    OutputContainment::for_profile(destination, containment_profile(profile))?
        .promote_from(source, PromotionDisposition::Replace)?;
    Ok(())
}

fn containment_profile(profile: DestinationProfile) -> &'static str {
    match profile {
        DestinationProfile::Local => "local-filesystem",
        DestinationProfile::NfsV4_1 => "linux-nfsv4.1-loopback-ci",
        DestinationProfile::Smb3_1_1 => "linux-smb3.1.1-loopback-ci",
    }
}

fn digest_file(file: &mut File, path: &Path) -> Result<(u64, String), AttemptError> {
    file.rewind().map_err(|source| AttemptError::Io {
        operation: "rewind artifact for digest",
        path: path.to_path_buf(),
        source,
    })?;
    let mut size = 0_u64;
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0_u8; PUBLICATION_COPY_BUFFER_BYTES];
    loop {
        let read = file.read(&mut buffer).map_err(|source| AttemptError::Io {
            operation: "digest staged artifact",
            path: path.to_path_buf(),
            source,
        })?;
        if read == 0 {
            break;
        }
        size = size
            .checked_add(read as u64)
            .ok_or(AttemptError::InvalidManifest(
                "artifact digest byte count overflows u64",
            ))?;
        hasher.update(&buffer[..read]);
    }
    Ok((size, hasher.finalize().to_hex().to_string()))
}

fn validate_execution_id(execution_id: &str) -> Result<(), AttemptError> {
    let parsed = uuid::Uuid::parse_str(execution_id)
        .map_err(|_| AttemptError::InvalidManifest("execution_id must be a UUID"))?;
    if parsed.hyphenated().to_string() != execution_id {
        return Err(AttemptError::InvalidManifest(
            "execution_id must be a lowercase hyphenated UUID",
        ));
    }
    Ok(())
}

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn read_manifest_from_anchor(
    directory: &AnchoredDirectory,
    observed_unix_ms: u64,
) -> Result<AttemptManifest, AttemptError> {
    let bytes = read_manifest_bytes_from_anchor(directory)?;
    AttemptManifest::from_bytes(&bytes, observed_unix_ms)
}

fn read_manifest_bytes_from_anchor(directory: &AnchoredDirectory) -> Result<Vec<u8>, AttemptError> {
    let mut file = directory.open_file("manifest.json")?;
    let mut bytes = Vec::new();
    std::io::Read::by_ref(&mut file)
        .take((MANIFEST_MAX_BYTES + 1) as u64)
        .read_to_end(&mut bytes)
        .map_err(|source| AttemptError::Io {
            operation: "read anchored attempt manifest",
            path: directory.path().join("manifest.json"),
            source,
        })?;
    Ok(bytes)
}

fn containment_kind(error: &ContainmentError) -> Option<std::io::ErrorKind> {
    match error {
        ContainmentError::Io { source, .. }
        | ContainmentError::VisibleButUnsynced { source, .. } => Some(source.kind()),
        ContainmentError::PublishedCleanup { .. }
        | ContainmentError::SecurityPolicy { .. }
        | ContainmentError::PolicyRequired { .. } => None,
    }
}

fn validate_artifact_id(artifact_id: &str) -> Result<(), AttemptError> {
    if artifact_id.len() != 17
        || !artifact_id.starts_with("artifact-")
        || !artifact_id[9..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        return Err(AttemptError::InvalidManifest(
            "artifact_id must be artifact- followed by eight lowercase hexadecimal characters",
        ));
    }
    Ok(())
}

fn validate_artifact_leaf(leaf: &str) -> Result<(), AttemptError> {
    if !leaf.is_empty()
        && leaf.len() <= 64
        && !Path::new(leaf).is_absolute()
        && Path::new(leaf).components().count() == 1
    {
        Ok(())
    } else {
        Err(AttemptError::InvalidManifest(
            "quarantine_leaf must be one bounded relative path component",
        ))
    }
}

fn validate_text(
    field: &'static str,
    value: &str,
    max_chars: usize,
    max_encoded_bytes: usize,
) -> Result<(), AttemptError> {
    if value.is_empty()
        || value.chars().count() > max_chars
        || serde_json::to_string(value)
            .map_err(AttemptError::Serialize)?
            .len()
            .saturating_sub(2)
            > max_encoded_bytes
    {
        return Err(match field {
            "producer_label" => AttemptError::InvalidManifest(
                "producer_label exceeds its character or encoded byte limit",
            ),
            _ => AttemptError::InvalidManifest(
                "logical_leaf exceeds its character or encoded byte limit",
            ),
        });
    }
    Ok(())
}

fn validate_bounded_text(
    value: &str,
    max_chars: usize,
    max_encoded_bytes: usize,
    message: &'static str,
) -> Result<(), AttemptError> {
    if value.is_empty()
        || value.chars().count() > max_chars
        || serde_json::to_string(value)
            .map_err(AttemptError::Serialize)?
            .len()
            .saturating_sub(2)
            > max_encoded_bytes
    {
        return Err(AttemptError::InvalidManifest(message));
    }
    Ok(())
}

#[cfg(test)]
mod admission_tests;

#[cfg(test)]
mod destination_root_key_tests {
    use super::destination_root_key;

    /// One directory has one key, however the path reached it and whether or
    /// not it exists yet. The key decides whether two roots are the same root,
    /// so a second spelling becomes a second root that tries to create the
    /// attempt directory a second time, and a key that changes once the
    /// directory appears stops matching the root it was registered under.
    ///
    /// The same identity answers for an output destination, so a root and a
    /// file inside it cannot disagree about which physical location they mean.
    #[test]
    fn one_directory_has_one_key() {
        let root = tempfile::tempdir().expect("temporary destination");
        let direct = root.path().join("out");
        let indirect = root.path().join(".").join("out");
        let roundabout = root.path().join("out").join("..").join("out");

        assert_eq!(
            destination_root_key(&indirect),
            destination_root_key(&direct),
            "a `.` component names the same directory whether or not it exists"
        );
        // `..` over a component that does not exist yet is deliberately left
        // to the platform: on a system where a name can become a symlink,
        // cancelling it in the text would name a different file than the one
        // that gets opened, while Win32 reduces it before the filesystem sees
        // it at all. Either answer is correct there, so nothing is asserted
        // about it until the path exists and one answer is available.

        std::fs::create_dir(&direct).expect("create the destination");
        for (name, path) in [
            ("direct", &direct),
            ("indirect", &indirect),
            ("roundabout", &roundabout),
        ] {
            assert_eq!(
                destination_root_key(path),
                destination_root_key(&direct),
                "{name} names it once the filesystem can answer"
            );
        }
    }
}
