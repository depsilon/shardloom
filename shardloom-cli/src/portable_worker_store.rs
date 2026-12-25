//! Durable prepared-source, attempt-isolation, atomic commit fencing, and
//! retained-owner lease store for short-lived portable native workers (`RFC 0047`).

#[path = "portable_worker_publication.rs"]
mod publication;

use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use shardloom_core::{FloatPolicy, RecursionLimit, Result, ShardLoomError};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::{
    collections::BTreeSet,
    fmt::Write as _,
    fs::{self, File},
    io::Read as _,
    path::{Path, PathBuf},
    sync::atomic::AtomicU64,
};

pub const DURABLE_PREPARED_SOURCE_SCHEMA_VERSION: &str = "shardloom.durable_prepared_source.v2";
pub const DURABLE_RESULT_MANIFEST_SCHEMA_VERSION: &str = "shardloom.durable_result_manifest.v2";
pub const PROVIDER_VORTEX_VERSION: &str = shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION;
pub const PROVIDER_ARROW_VERSION: &str = shardloom_vortex::UPSTREAM_ARROW_PROVIDER_VERSION;
pub const RUNTIME_VERSION: &str = env!("CARGO_PKG_VERSION");

const STREAM_CHUNK_BYTES: usize = 64 * 1024;
static TEMP_NONCE: AtomicU64 = AtomicU64::new(0);

fn store_error(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "portable durable store: {reason}; no fallback execution was attempted"
    ))
}

/// Validate a portable identifier used as a path segment or manifest key.
/// Rejects empty strings, lengths above 128 bytes, path separators, `..`,
/// and leading dots so persisted manifests can never escape their root.
///
/// # Errors
/// Returns an explicit store validation error if `id` violates naming rules.
pub fn validate_safe_id(label: &str, id: &str) -> Result<()> {
    if id.is_empty() || id.len() > 128 {
        return Err(store_error(&format!("{label} must be 1..=128 ASCII bytes")));
    }
    if id.starts_with('.') || id.contains("..") {
        return Err(store_error(&format!(
            "{label} contains forbidden dot segments"
        )));
    }
    if !id
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
    {
        return Err(store_error(&format!(
            "{label} may contain only ASCII [A-Za-z0-9._-]"
        )));
    }
    Ok(())
}

/// Reject secret-looking content from job metadata and scope identifiers so
/// raw credentials never enter persisted manifests or worker evidence.
///
/// # Errors
/// Returns an explicit store error when secret markers or inline credentials
/// are detected.
pub fn reject_secret_material(label: &str, value: &str) -> Result<()> {
    let lower = value.to_ascii_lowercase();
    for marker in [
        "password=",
        "secret=",
        "token=",
        "api_key=",
        "apikey=",
        "authorization:",
        "bearer ",
        "-----begin ",
        "aws_secret_access_key",
        "aws_session_token",
    ] {
        if lower.contains(marker) {
            return Err(store_error(&format!(
                "{label} appears to embed credential/secret material ({marker}); pass scoped authorization reference ids only"
            )));
        }
    }
    Ok(())
}

/// Compute lowercase hex SHA-256 and exact byte count by streaming in bounded
/// 64 KiB chunks.
///
/// # Errors
/// Fails if `path` cannot be opened as a regular file or read cleanly.
pub fn sha256_file(path: &Path) -> Result<(String, u64)> {
    publication::stream(path, &CancellationToken::default(), None, std::io::sink())
}

pub(super) fn hex_digest(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Validate and deterministically canonicalize optional projected-column names
/// for selective-column durable preparation.
///
/// # Errors
/// Rejects empty column slices, secret-looking strings, or non-SQL ASCII identifiers.
pub fn normalize_projected_columns(cols: Option<&[String]>) -> Result<Option<Vec<String>>> {
    let Some(cols) = cols else {
        return Ok(None);
    };
    if cols.is_empty() {
        return Err(store_error(
            "projected_columns must specify at least one column when provided",
        ));
    }
    let mut unique = BTreeSet::new();
    for raw in cols {
        reject_secret_material("projected_column", raw)?;
        validate_sql_column_id(raw)?;
        unique.insert(raw.clone());
    }
    Ok(Some(unique.into_iter().collect()))
}

fn validate_sql_column_id(name: &str) -> Result<()> {
    let bytes = name.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return Err(store_error(
            "projected column name must be 1..=128 ASCII bytes",
        ));
    }
    if !(bytes[0].is_ascii_alphabetic() || bytes[0] == b'_')
        || !bytes[1..]
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || *b == b'_')
    {
        return Err(store_error(&format!(
            "projected column '{name}' must match ASCII SQL identifier [A-Za-z_][A-Za-z0-9_]*"
        )));
    }
    Ok(())
}

/// Full identity binding source bytes, format, semantics, runtime/provider
/// versions, optional projected-column subset, and caller authorization scope
/// for reusable durable preparation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurablePreparedSourceIdentity {
    pub source_sha256: String,
    pub source_size_bytes: u64,
    pub source_format: String,
    pub source_schema_sha256: Option<String>,
    pub float_policy: String,
    pub recursion_limit: u64,
    pub runtime_version: String,
    pub provider_vortex_version: String,
    pub provider_arrow_version: String,
    pub authorization_scope_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub projected_columns: Option<Vec<String>>,
}

impl DurablePreparedSourceIdentity {
    /// Construct a pinned identity using current workspace runtime and provider versions.
    ///
    /// # Errors
    /// Validates `authorization_scope_id` for safe filename/metadata use and secret absence.
    pub fn current(
        source_sha256: String,
        source_size_bytes: u64,
        source_format: String,
        float_policy: FloatPolicy,
        recursion_limit: RecursionLimit,
        authorization_scope_id: String,
    ) -> Result<Self> {
        validate_safe_id("authorization_scope_id", &authorization_scope_id)?;
        reject_secret_material("authorization_scope_id", &authorization_scope_id)?;
        Ok(Self {
            source_sha256,
            source_size_bytes,
            source_format,
            source_schema_sha256: None,
            float_policy: match float_policy {
                FloatPolicy::Strict => "strict".to_string(),
                FloatPolicy::Extended => "extended".to_string(),
            },
            recursion_limit: recursion_limit.get(),
            runtime_version: RUNTIME_VERSION.to_string(),
            provider_vortex_version: PROVIDER_VORTEX_VERSION.to_string(),
            provider_arrow_version: PROVIDER_ARROW_VERSION.to_string(),
            authorization_scope_id,
            projected_columns: None,
        })
    }

    /// Bind the exact text interpretation without retaining schema contents.
    #[must_use]
    pub fn with_source_schema(mut self, schema: Option<&str>) -> Self {
        self.source_schema_sha256 = schema.map(|raw| hex_digest(&Sha256::digest(raw.as_bytes())));
        self
    }

    /// Return a copy of this identity scoped to a canonicalized subset of projected columns.
    ///
    /// # Errors
    /// Rejects empty column lists, secret markers, or non-SQL column identifiers.
    pub fn with_projected_columns(mut self, cols: Option<&[String]>) -> Result<Self> {
        self.projected_columns = normalize_projected_columns(cols)?;
        Ok(self)
    }

    /// Deterministic SHA-256 content+policy key used for store lookup.
    ///
    /// # Errors
    /// Rejects a noncanonical, stale or unsupported identity before store access.
    pub fn artifact_id(&self) -> Result<String> {
        validate_digest(&self.source_sha256)?;
        if let Some(digest) = &self.source_schema_sha256 {
            validate_digest(digest)?;
        }
        validate_safe_id("authorization_scope_id", &self.authorization_scope_id)?;
        reject_secret_material("authorization_scope_id", &self.authorization_scope_id)?;
        super::super::resident_relational::validate_file_schema(
            &self.source_format,
            self.source_schema_sha256.is_some(),
        )?;
        if self.runtime_version != RUNTIME_VERSION
            || self.provider_vortex_version != PROVIDER_VORTEX_VERSION
            || self.provider_arrow_version != PROVIDER_ARROW_VERSION
            || !(self.source_format == "vortex"
                || super::super::is_local_file_format(&self.source_format))
            || !matches!(self.float_policy.as_str(), "strict" | "extended")
            || self.recursion_limit == 0
            || normalize_projected_columns(self.projected_columns.as_deref())?
                != self.projected_columns
        {
            return Err(store_error("incompatible prepared source identity"));
        }
        let canonical = serde_json::to_vec(self)
            .map_err(|err| store_error(&format!("identity encode failed: {err}")))?;
        let digest = Sha256::digest(&canonical);
        Ok(hex_digest(digest.as_slice()))
    }
}

/// Persisted metadata binding a committed `.vortex` artifact to its exact
/// source generation and execution semantics.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurablePreparedSourceManifest {
    pub schema_version: String,
    pub artifact_id: String,
    pub identity: DurablePreparedSourceIdentity,
    pub artifact_rel_path: String,
    pub artifact_sha256: String,
    pub artifact_bytes: u64,
    pub rows: u64,
}

/// Persisted manifest created atomically for the winning attempt of a request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DurableResultManifest {
    pub schema_version: String,
    pub request_id: String,
    pub request_sha256: String,
    pub winning_attempt_id: String,
    pub output_format: String,
    pub output_rel_path: String,
    pub output_sha256: String,
    /// Digest of the original native writer's vortex.dtype.serde.v1 declaration.
    pub result_schema_sha256: String,
    pub output_bytes: u64,
    pub rows: u64,
    pub route_selected: String,
    pub prepared_artifact_ids: Vec<String>,
    pub runtime_version: String,
    pub provider_vortex_version: String,
    pub provider_arrow_version: String,
    pub fallback_attempted: bool,
    pub external_engine_invoked: bool,
    pub claim_gate_status: String,
}

/// Validated open handle to a reusable durable prepared `.vortex` artifact.
#[derive(Debug)]
pub struct ValidatedPreparedArtifact {
    pub manifest: DurablePreparedSourceManifest,
    pub vortex_path: PathBuf,
    pub(super) lease: DurableArtifactLease,
}

/// Inputs to the commit fence. The identity covers logical inputs and SQL,
/// independently of the physical files selected for the current attempt.
pub struct StagedResult<'a> {
    pub request_id: &'a str,
    pub request_sha256: &'a str,
    pub attempt_id: &'a str,
    pub staged_output_path: &'a Path,
    pub output_format: &'a str,
    pub result_schema_json: &'a str,
    pub rows: u64,
    pub route_selected: String,
    pub prepared_artifact_ids: Vec<String>,
}

/// Outcome of an atomic host commit fence attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum CommitOutcome {
    Committed {
        manifest: DurableResultManifest,
    },
    FencedAlreadyCommitted {
        winning_attempt_id: String,
        manifest: DurableResultManifest,
    },
}

/// Artifact namespace protected against premature expiration while owners hold leases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArtifactKind {
    Prepared,
    Committed,
}

impl ArtifactKind {
    const fn dir_name(self) -> &'static str {
        match self {
            Self::Prepared => "prepared",
            Self::Committed => "committed",
        }
    }
}

/// Outcome of requesting storage reclamation on a durable artifact or request result.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReclaimOutcome {
    Reclaimed,
    Absent,
    ProtectedByRetainedOwners { owner_count: usize },
}

/// Active RAII scratch/spill workspace scoped strictly to one attempt.
/// Dropping never removes committed request outputs or prepared artifacts.
pub struct AttemptWorkspaceGuard {
    attempt_dir: PathBuf,
    spill_dir: PathBuf,
    _owner: DurableArtifactLease,
}

impl AttemptWorkspaceGuard {
    /// Directory dedicated to this attempt's uncommitted intermediate files.
    #[must_use]
    pub fn attempt_dir(&self) -> &Path {
        &self.attempt_dir
    }

    /// Spill directory inside the attempt workspace.
    #[must_use]
    pub fn spill_dir(&self) -> &Path {
        &self.spill_dir
    }
}

impl Drop for AttemptWorkspaceGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.attempt_dir);
    }
}

/// Retained owner lease file protecting a prepared or committed artifact from
/// background reclamation until dropped.
#[derive(Debug)]
pub struct DurableArtifactLease {
    lease_path: PathBuf,
    file: File,
}

impl Drop for DurableArtifactLease {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.lease_path);
    }
}

/// Host-managed local durable store root for portable serverless workers.
#[derive(Clone, Debug)]
pub struct DurableArtifactStore {
    root: PathBuf,
    cancel: CancellationToken,
    memory: Option<LiveMemoryPool>,
}

impl DurableArtifactStore {
    /// Construct a handle for a local durable store root directory.
    #[must_use]
    pub fn new(root: PathBuf) -> Self {
        Self {
            root,
            cancel: CancellationToken::default(),
            memory: None,
        }
    }

    pub(super) fn for_worker(
        root: PathBuf,
        memory: LiveMemoryPool,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            root,
            memory: Some(memory),
            cancel,
        }
    }

    /// Resolve a safe path relative to store root while rejecting traversal segments.
    ///
    /// # Errors
    /// Rejects non-relative or parent-traversing relative paths.
    pub fn resolve_rel_path(&self, rel: &str) -> Result<PathBuf> {
        let candidate = Path::new(rel);
        if candidate.is_absolute()
            || candidate
                .components()
                .any(|c| matches!(c, std::path::Component::ParentDir))
        {
            return Err(store_error(&format!(
                "manifest relative path '{rel}' escapes store root"
            )));
        }
        Ok(self.root.join(candidate))
    }

    /// Create an isolated uncommitted scratch/spill directory for one `(request_id, attempt_id)`.
    ///
    /// # Errors
    /// Rejects unsafe identifiers or duplicate active attempt directories.
    pub fn begin_attempt(
        &self,
        request_id: &str,
        attempt_id: &str,
    ) -> Result<AttemptWorkspaceGuard> {
        validate_safe_id("request_id", request_id)?;
        validate_safe_id("attempt_id", attempt_id)?;
        let _fence = self.fence("attempts", request_id)?;
        let req_attempts_dir = self.ensure_dir(&["attempts", request_id])?;
        let attempt_dir = req_attempts_dir.join(attempt_id);
        let owner = self
            .ensure_dir(&["owners", "attempts", request_id])?
            .join(format!("{attempt_id}.lease"));
        let (lease, abandoned) = self.claim(owner)?;
        if abandoned && publication::exists(&attempt_dir)? {
            fs::remove_dir_all(&attempt_dir)
                .map_err(|e| store_error(&format!("cannot clear interrupted attempt: {e}")))?;
        }
        fs::create_dir(&attempt_dir).map_err(|err| {
            store_error(&format!(
                "cannot isolate attempt workspace '{}': {err}",
                attempt_dir.display()
            ))
        })?;
        let spill_dir = attempt_dir.join("spill");
        fs::create_dir(&spill_dir).map_err(|err| {
            let _ = fs::remove_dir_all(&attempt_dir);
            store_error(&format!("cannot create attempt spill directory: {err}"))
        })?;
        Ok(AttemptWorkspaceGuard {
            attempt_dir,
            spill_dir,
            _owner: lease,
        })
    }

    /// Validate and pin a prepared artifact through the lifetime of the handle.
    ///
    /// # Errors
    /// Fails closed on a changed identity, incompatible manifest or damaged bytes.
    pub fn open_validated_prepared(
        &self,
        expected: &DurablePreparedSourceIdentity,
    ) -> Result<Option<ValidatedPreparedArtifact>> {
        let artifact_id = expected.artifact_id()?;
        self.prepared(&artifact_id, expected, None)
    }

    /// Open only the exact artifact authorized by the expected identity.
    ///
    /// # Errors
    /// Rejects a different key, stale metadata, or missing or corrupt bytes.
    pub fn open_validated_prepared_by_id(
        &self,
        artifact_id: &str,
        expected: &DurablePreparedSourceIdentity,
    ) -> Result<Option<ValidatedPreparedArtifact>> {
        if artifact_id != expected.artifact_id()? {
            return Err(store_error(
                "incompatible or unauthorized prepared artifact",
            ));
        }
        self.prepared(artifact_id, expected, None)
    }

    /// Publish and pin a staged Vortex file. If a peer won, return its
    /// validated artifact without touching the losing attempt's workspace.
    ///
    /// # Errors
    /// Propagates staging, publication or validation failures.
    pub fn publish_prepared_vortex(
        &self,
        staged_vortex_path: &Path,
        identity: &DurablePreparedSourceIdentity,
        rows: u64,
    ) -> Result<ValidatedPreparedArtifact> {
        self.prepared(
            &identity.artifact_id()?,
            identity,
            Some((staged_vortex_path, rows)),
        )?
        .ok_or_else(|| store_error("prepared publication did not produce an artifact"))
    }

    fn prepared(
        &self,
        artifact_id: &str,
        expected: &DurablePreparedSourceIdentity,
        staged: Option<(&Path, u64)>,
    ) -> Result<Option<ValidatedPreparedArtifact>> {
        let entry = self.entry(ArtifactKind::Prepared, artifact_id)?;
        let rel_path = format!("prepared/{artifact_id}/data.vortex");
        let vortex_path = entry.path.join("data.vortex");
        let existing = entry.present()?;
        let manifest = if existing {
            let manifest: DurablePreparedSourceManifest =
                self.read_manifest(&entry.path.join("manifest.json"))?;
            if manifest.schema_version != DURABLE_PREPARED_SOURCE_SCHEMA_VERSION
                || manifest.artifact_id != artifact_id
                || manifest.identity != *expected
                || manifest.artifact_rel_path != rel_path
            {
                return Err(store_error(&format!(
                    "stale, incompatible, or unauthorized prepared artifact '{artifact_id}'"
                )));
            }
            manifest
        } else if let Some((source, rows)) = staged {
            entry.publish(
                source,
                Path::new("data.vortex"),
                |artifact_sha256, artifact_bytes| DurablePreparedSourceManifest {
                    schema_version: DURABLE_PREPARED_SOURCE_SCHEMA_VERSION.into(),
                    artifact_id: artifact_id.into(),
                    identity: expected.clone(),
                    artifact_rel_path: rel_path,
                    artifact_sha256,
                    artifact_bytes,
                    rows,
                },
            )?
        } else {
            return Ok(None);
        };
        let lease = entry.pin(None)?;
        drop(entry);
        // The read lease excludes reclamation while peers validate in parallel.
        if existing {
            let (actual_sha, actual_bytes) = self.hash_file(&vortex_path)?;
            if actual_bytes != manifest.artifact_bytes || actual_sha != manifest.artifact_sha256 {
                return Err(store_error(&format!(
                    "corrupted prepared artifact '{artifact_id}'"
                )));
            }
        }
        Ok(Some(ValidatedPreparedArtifact {
            manifest,
            vortex_path,
            lease,
        }))
    }

    /// Claim a request for exactly one semantic identity. A retry reads the
    /// original bytes under the same fence, including when attempt IDs match.
    ///
    /// # Errors
    /// Fails on incompatible retries, corrupted winners or publication errors.
    pub fn commit_attempt_output(
        &self,
        staged: StagedResult<'_>,
        inline_max_bytes: u64,
    ) -> Result<(CommitOutcome, Option<Vec<u8>>)> {
        let StagedResult {
            request_id,
            request_sha256,
            attempt_id,
            staged_output_path,
            output_format,
            result_schema_json,
            rows,
            route_selected,
            prepared_artifact_ids,
        } = staged;
        validate_safe_id("attempt_id", attempt_id)?;
        validate_safe_id("output_format", output_format)?;
        validate_digest(request_sha256)?;
        if result_schema_json.is_empty() {
            return Err(store_error("missing native writer schema"));
        }
        let result_schema_sha256 = hex_digest(&Sha256::digest(result_schema_json.as_bytes()));
        let entry = self.entry(ArtifactKind::Committed, request_id)?;
        if entry.present()? {
            let manifest = self.result_manifest(&entry.path, request_id)?;
            if manifest.request_sha256 != request_sha256
                || manifest.output_format != output_format
                || manifest.rows != rows
                || manifest.result_schema_sha256 != result_schema_sha256
            {
                return Err(store_error(
                    "request identity mismatch for committed result",
                ));
            }
            let _lease = entry.pin(None)?;
            drop(entry);
            let inline = self.verify_output(&manifest, inline_max_bytes)?;
            return Ok((
                CommitOutcome::FencedAlreadyCommitted {
                    winning_attempt_id: manifest.winning_attempt_id.clone(),
                    manifest,
                },
                inline,
            ));
        }
        let relative = format!("artifacts/{attempt_id}.{output_format}");
        let output_rel_path = format!("committed/{request_id}/{relative}");
        let manifest = entry.publish(
            staged_output_path,
            Path::new(&relative),
            |output_sha256, output_bytes| DurableResultManifest {
                schema_version: DURABLE_RESULT_MANIFEST_SCHEMA_VERSION.into(),
                request_id: request_id.into(),
                request_sha256: request_sha256.into(),
                winning_attempt_id: attempt_id.into(),
                output_format: output_format.into(),
                output_rel_path,
                output_sha256,
                result_schema_sha256,
                output_bytes,
                rows,
                route_selected,
                prepared_artifact_ids,
                runtime_version: RUNTIME_VERSION.into(),
                provider_vortex_version: PROVIDER_VORTEX_VERSION.into(),
                provider_arrow_version: PROVIDER_ARROW_VERSION.into(),
                fallback_attempted: false,
                external_engine_invoked: false,
                claim_gate_status: "not_claim_grade".into(),
            },
        )?;
        // The publication stream already checked the full output. Read back
        // only small results requested by the caller.
        let inline = if manifest.output_bytes <= inline_max_bytes && inline_max_bytes > 0 {
            let _lease = entry.pin(None)?;
            drop(entry);
            self.verify_output(&manifest, inline_max_bytes)?
        } else {
            None
        };
        Ok((CommitOutcome::Committed { manifest }, inline))
    }

    /// Read an already committed request and verify its output checksum.
    ///
    /// # Errors
    /// Fails on a missing, incompatible or damaged publication.
    pub fn read_committed_manifest(&self, request_id: &str) -> Result<DurableResultManifest> {
        let entry = self.entry(ArtifactKind::Committed, request_id)?;
        let manifest = self.result_manifest(&entry.path, request_id)?;
        let _lease = entry.pin(None)?;
        drop(entry);
        self.verify_output(&manifest, 0)?;
        Ok(manifest)
    }

    fn result_manifest(&self, path: &Path, request_id: &str) -> Result<DurableResultManifest> {
        let manifest: DurableResultManifest = self.read_manifest(&path.join("manifest.json"))?;
        validate_safe_id("winning_attempt_id", &manifest.winning_attempt_id)?;
        validate_safe_id("output_format", &manifest.output_format)?;
        validate_digest(&manifest.request_sha256)?;
        validate_digest(&manifest.result_schema_sha256)?;
        validate_digest(&manifest.output_sha256)?;
        let expected = format!(
            "committed/{request_id}/artifacts/{}.{}",
            manifest.winning_attempt_id, manifest.output_format
        );
        if manifest.schema_version != DURABLE_RESULT_MANIFEST_SCHEMA_VERSION
            || manifest.request_id != request_id
            || manifest.output_rel_path != expected
            || manifest.runtime_version != RUNTIME_VERSION
            || manifest.provider_vortex_version != PROVIDER_VORTEX_VERSION
            || manifest.provider_arrow_version != PROVIDER_ARROW_VERSION
            || manifest.fallback_attempted
            || manifest.external_engine_invoked
            || manifest.claim_gate_status != "not_claim_grade"
            || !publication::exists(&path.join("artifacts"))?
        {
            return Err(store_error(
                "incompatible or invalid committed result manifest",
            ));
        }
        Ok(manifest)
    }

    fn verify_output(
        &self,
        manifest: &DurableResultManifest,
        inline_max_bytes: u64,
    ) -> Result<Option<Vec<u8>>> {
        let path = self.resolve_rel_path(&manifest.output_rel_path)?;
        let bytes = manifest.output_bytes;
        if !path
            .symlink_metadata()
            .is_ok_and(|m| m.is_file() && m.len() == bytes)
        {
            return Err(store_error("corrupted committed output length or location"));
        }
        let mut inline = None;
        let mut credit = None;
        if bytes <= inline_max_bytes && inline_max_bytes > 0 {
            if let Some(memory) = &self.memory {
                credit = memory.try_reserve(bytes)?;
            }
            if (self.memory.is_none() || credit.is_some())
                && let Ok(size) = usize::try_from(bytes)
            {
                let mut value = Vec::new();
                if value.try_reserve_exact(size).is_ok() {
                    inline = Some(value);
                }
            }
        }
        let (sha, actual) = if let Some(buffer) = &mut inline {
            self.cancel.check()?;
            let (mut file, len) = publication::open_regular(&path)?;
            if len != bytes {
                return Err(store_error("corrupted committed output length"));
            }
            let mut hash = Sha256::new();
            buffer.resize(
                usize::try_from(bytes).map_err(|_| store_error("invalid inline output length"))?,
                0,
            );
            for chunk in buffer.chunks_mut(STREAM_CHUNK_BYTES) {
                self.cancel.check()?;
                file.read_exact(chunk)
                    .map_err(|e| store_error(&format!("cannot read inline output: {e}")))?;
                hash.update(chunk);
            }
            self.cancel.check()?;
            if file
                .read(&mut [0])
                .map_err(|e| store_error(&format!("cannot verify inline output: {e}")))?
                != 0
            {
                return Err(store_error("committed output grew during read"));
            }
            (hex_digest(&hash.finalize()), len)
        } else {
            self.hash_file(&path)?
        };
        if actual != bytes || sha != manifest.output_sha256 {
            return Err(store_error("corrupted committed output"));
        }
        drop(credit);
        Ok(inline)
    }

    /// Pin a published entry until drop. A worker exit also releases the
    /// operating system lock, so a stale marker cannot block every retry.
    ///
    /// # Errors
    /// Rejects unsafe IDs, absent entries or an already active owner.
    pub fn acquire_lease(
        &self,
        kind: ArtifactKind,
        artifact_or_request_id: &str,
        owner_id: &str,
    ) -> Result<DurableArtifactLease> {
        validate_safe_id("owner_id", owner_id)?;
        let entry = self.entry(kind, artifact_or_request_id)?;
        entry.validate_key()?;
        entry.pin(Some(owner_id))
    }

    /// Reclaim a prepared source when no active owner retains it.
    ///
    /// # Errors
    /// Fails on an unsafe ID or a filesystem error.
    pub fn reclaim_prepared(&self, artifact_id: &str) -> Result<ReclaimOutcome> {
        self.entry(ArtifactKind::Prepared, artifact_id)?.reclaim()
    }

    /// Reclaim a committed request when no active owner retains it.
    ///
    /// # Errors
    /// Fails on an unsafe ID or a filesystem error.
    pub fn reclaim_committed(&self, request_id: &str) -> Result<ReclaimOutcome> {
        self.entry(ArtifactKind::Committed, request_id)?.reclaim()
    }
}

fn validate_digest(value: &str) -> Result<()> {
    if value.len() != 64
        || !value
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    {
        return Err(store_error("invalid SHA-256 digest"));
    }
    Ok(())
}
