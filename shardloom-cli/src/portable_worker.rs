//! Headless portable serverless native worker entrypoint (`RFC 0047`).
//!
//! Wraps the existing admitted resident SQL/native pipeline in a short-lived
//! worker execution boundary with validated durable preparation/publication,
//! isolated per-attempt scratch cleanup, explicit stage timing, and fail-closed
//! non-fallback diagnostics.

use super::{
    NativeRelationDeclaration, PreparedNativeOperation, SqlSource, SqlSourceBinding,
    portable_worker_store::{
        AttemptWorkspaceGuard, CommitOutcome, DurableArtifactLease, DurableArtifactStore,
        DurablePreparedSourceIdentity, PROVIDER_ARROW_VERSION, PROVIDER_VORTEX_VERSION,
        RUNTIME_VERSION, StagedResult, ValidatedPreparedArtifact, reject_secret_material,
        validate_safe_id,
    },
};
use serde::{Deserialize, Serialize};
use shardloom_core::{
    ExecutionResourceLimits, ExecutionResourceOrigin, ExecutionResources, FloatPolicy,
    RecursionLimit, Result, ShardLoomError,
};
use shardloom_exec::compute_pool::CancellationToken;
use shardloom_vortex::{
    VortexLocalPrimitiveRowExportFormat, resident_session::ResidentVortexSession,
};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, atomic::AtomicBool},
    time::{Duration, Instant},
};

#[path = "portable_worker_bindings.rs"]
mod bindings;
use bindings::Statement;

pub const PORTABLE_WORKER_JOB_SCHEMA_VERSION: &str = "shardloom.portable_worker_job.v1";
pub const PORTABLE_WORKER_EVIDENCE_SCHEMA_VERSION: &str = "shardloom.portable_worker_evidence.v2";

fn worker_error(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "portable native worker: {reason}; no fallback execution was attempted"
    ))
}

/// Explicit source routing policy permitted for one portable worker execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkerRoutingPolicy {
    DirectOnly,
    ReuseIfCompatible,
    PrepareAndReuse,
    PrepareIfReuseJustifies {
        expected_reuse_count: u32,
        max_source_bytes: u64,
    },
    RequirePrepared,
}

/// One authorized local input file staged by the host for this worker.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerInputSpec {
    pub reference: String,
    pub path: PathBuf,
    pub format: String,
    pub schema: Option<String>,
    pub expected_sha256: Option<String>,
    pub expected_size_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prepare_columns: Option<Vec<String>>,
}

/// Resource bounds, semantics, and optional spill/deadline settings for one worker attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerResourceLimits {
    pub memory_bytes: u64,
    pub max_parallelism: usize,
    pub float_policy: FloatPolicy,
    pub recursion_limit: RecursionLimit,
    pub deadline_ms: Option<u64>,
    pub spill_buffer_bytes: Option<u64>,
    pub deployment_limits: Option<ExecutionResourceLimits>,
}

/// Output format, inline size cutoff, and host durable store root for publication.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerOutputSpec {
    pub format: String,
    pub inline_max_bytes: u64,
    pub durable_root: PathBuf,
}

/// Versioned job contract passed to a headless portable native worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortableWorkerJob {
    pub schema_version: String,
    pub request_id: String,
    pub attempt_id: String,
    pub authorization_scope_id: String,
    pub sql: String,
    pub inputs: Vec<WorkerInputSpec>,
    pub resources: WorkerResourceLimits,
    pub output: WorkerOutputSpec,
    pub routing_policy: WorkerRoutingPolicy,
    pub allow_cross_request_result_reuse: bool,
}

/// Non-overlapping monotonic stage durations (ns) alongside enclosing wall duration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerStageDurations {
    pub worker_startup_nanos: u64,
    pub input_validation_nanos: u64,
    pub preparation_or_artifact_open_nanos: u64,
    pub binding_planning_nanos: u64,
    pub engine_execution_nanos: u64,
    pub output_publication_nanos: u64,
    pub complete_request_nanos: u64,
}

/// Complete machine-readable evidence and publication handle returned by one attempt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_excessive_bools)]
pub struct PortableWorkerReport {
    pub schema_version: String,
    pub request_id: String,
    pub attempt_id: String,
    pub commit_outcome: CommitOutcome,
    pub route_selected: String,
    pub route_reason: String,
    pub prepared_artifact_ids: Vec<String>,
    pub inline_payload_bytes: Option<Vec<u8>>,
    pub stage_durations: WorkerStageDurations,
    pub written_fields: Vec<(String, String)>,
    pub runtime_version: String,
    pub provider_vortex_version: String,
    pub provider_arrow_version: String,
    pub session_peak_reserved_bytes: u64,
    pub session_final_reserved_bytes: u64,
    pub live_host_verified: bool,
    pub billed_usage_available: bool,
    pub routing_uncertainty_note: String,
    pub fallback_attempted: bool,
    pub external_engine_invoked: bool,
    pub claim_gate_status: String,
}

struct ValidatedInput<'a> {
    spec: &'a WorkerInputSpec,
    identity: DurablePreparedSourceIdentity,
    artifact_id: String,
}

struct ResolvedInput {
    resolved_path: PathBuf,
    effective_format: String,
    effective_schema: Option<String>,
    _lease: Option<DurableArtifactLease>,
}

impl ResolvedInput {
    fn prepared(resolved_path: PathBuf, lease: Option<DurableArtifactLease>) -> Self {
        Self {
            resolved_path,
            effective_format: "vortex".into(),
            effective_schema: None,
            _lease: lease,
        }
    }
}

struct ResolvedBatch {
    inputs: Vec<ResolvedInput>,
    route_selected: String,
    route_reason: String,
    prepared_artifact_ids: Vec<String>,
}

/// Headless short-lived Rust worker executing one admitted native SQL job.
pub struct PortableWorker;

impl PortableWorker {
    /// Validate `job`, enforce declared bounds and deadline cancellation,
    /// reuse or create durable prepared inputs per `routing_policy`, execute on
    /// a fresh `ResidentVortexSession`, atomically commit the output manifest,
    /// and clean up attempt scratch files before returning.
    ///
    /// # Errors
    /// Fails deterministically on malformed jobs, embedded credentials, stale or
    /// corrupted inputs/artifacts, missing required prepared artifacts, memory or
    /// cancellation limits, unsupported SQL/outputs, or post-execution leaks.
    pub fn execute(
        job: &PortableWorkerJob,
        caller_cancel: &CancellationToken,
    ) -> Result<PortableWorkerReport> {
        let total_started = Instant::now();
        let stage_started = Instant::now();
        let (resources, output_format, output_ext) = validate_job_contract(job)?;
        let cancel = job_cancellation_token(job.resources.deadline_ms, caller_cancel)?;
        cancel.check()?;
        let session = ResidentVortexSession::new_with_policies(
            resources.memory_bytes(),
            resources.max_parallelism(),
            job.resources.float_policy,
            job.resources.recursion_limit,
        )?;
        let worker_startup_nanos = elapsed_nanos(stage_started);

        let stage_started = Instant::now();
        let statement = Statement::admit(job, &session, &cancel)?;
        let declaration_nanos = elapsed_nanos(stage_started);
        let stage_started = Instant::now();
        let store = DurableArtifactStore::for_worker(
            job.output.durable_root.clone(),
            session.shared_memory_pool(),
            cancel.clone(),
        );
        let validated = validate_inputs(job, &statement.formats, &session, &store, &cancel)?;
        let request_sha256 = statement.request_identity(job, &validated, output_ext);
        let input_validation_nanos = elapsed_nanos(stage_started);

        let stage_started = Instant::now();
        let attempt = store.begin_attempt(&job.request_id, &job.attempt_id)?;
        let resolved = resolve_or_prepare_inputs(
            job, &store, &attempt, resources, &session, &validated, &statement, &cancel,
        )?;
        let preparation_or_artifact_open_nanos = elapsed_nanos(stage_started);

        let executed = plan_and_execute_sql(
            job,
            statement,
            &resolved,
            &attempt,
            resources,
            output_format,
            output_ext,
            &session,
            &cancel,
        )?;

        let stage_started = Instant::now();
        verify_inputs_unchanged(&validated, &store)?;
        cancel.check()?;
        let rows = parse_output_rows(&executed.written_fields)?;
        let result_schema_json = writer_schema(&executed.written_fields)?;
        released_memory(&session)?;
        let (commit_outcome, inline_payload_bytes) = store.commit_attempt_output(
            StagedResult {
                request_id: &job.request_id,
                request_sha256: &request_sha256,
                attempt_id: &job.attempt_id,
                staged_output_path: &executed.staged_output,
                output_format: output_ext,
                result_schema_json,
                rows,
                route_selected: resolved.route_selected.clone(),
                prepared_artifact_ids: resolved.prepared_artifact_ids.clone(),
            },
            job.output.inline_max_bytes,
        )?;
        let output_publication_nanos = elapsed_nanos(stage_started);

        let memory = released_memory(&session)?;
        drop(attempt);
        drop(session);

        Ok(PortableWorkerReport {
            schema_version: PORTABLE_WORKER_EVIDENCE_SCHEMA_VERSION.to_string(),
            request_id: job.request_id.clone(),
            attempt_id: job.attempt_id.clone(),
            commit_outcome,
            route_selected: resolved.route_selected,
            route_reason: resolved.route_reason,
            prepared_artifact_ids: resolved.prepared_artifact_ids,
            inline_payload_bytes,
            stage_durations: WorkerStageDurations {
                worker_startup_nanos,
                input_validation_nanos,
                preparation_or_artifact_open_nanos,
                binding_planning_nanos: declaration_nanos
                    .saturating_add(executed.binding_planning_nanos),
                engine_execution_nanos: executed.engine_execution_nanos,
                output_publication_nanos,
                complete_request_nanos: elapsed_nanos(total_started),
            },
            written_fields: executed.written_fields,
            runtime_version: RUNTIME_VERSION.to_string(),
            provider_vortex_version: PROVIDER_VORTEX_VERSION.to_string(),
            provider_arrow_version: PROVIDER_ARROW_VERSION.to_string(),
            session_peak_reserved_bytes: memory.peak_reserved_bytes,
            session_final_reserved_bytes: memory.reserved_bytes,
            live_host_verified: false,
            billed_usage_available: false,
            routing_uncertainty_note: routing_uncertainty_note(job.routing_policy),
            fallback_attempted: false,
            external_engine_invoked: false,
            claim_gate_status: "not_claim_grade".to_string(),
        })
    }
}

fn released_memory(
    session: &ResidentVortexSession,
) -> Result<shardloom_exec::live_memory::LiveMemorySnapshot> {
    session.reclaim_optional_memory();
    let memory = session.snapshot().memory;
    if memory.reserved_bytes != 0 {
        return Err(worker_error(
            "worker retained session reservations after the action",
        ));
    }
    Ok(memory)
}

fn routing_uncertainty_note(policy: WorkerRoutingPolicy) -> String {
    match policy {
        WorkerRoutingPolicy::PrepareIfReuseJustifies {
            expected_reuse_count,
            max_source_bytes,
        } => format!(
            "local worker only (live_host_verified=false, billed_usage_available=false); routing evaluated declared expected_reuse_count={expected_reuse_count}, max_source_bytes={max_source_bytes} without live host cold/warm billing or remote network telemetry"
        ),
        _ => "local worker only (live_host_verified=false, billed_usage_available=false); static caller routing_policy without live host cold/warm billing or remote network telemetry".to_string(),
    }
}

struct ExecutedSqlStage {
    binding_planning_nanos: u64,
    engine_execution_nanos: u64,
    staged_output: PathBuf,
    written_fields: Vec<(String, String)>,
}

fn job_cancellation_token(
    deadline_ms: Option<u64>,
    caller_cancel: &CancellationToken,
) -> Result<CancellationToken> {
    match deadline_ms {
        Some(ms) => {
            let deadline = Instant::now()
                .checked_add(Duration::from_millis(ms))
                .ok_or_else(|| worker_error("deadline_ms exceeds representable clock"))?;
            Ok(caller_cancel.with_deadline(deadline))
        }
        None => Ok(CancellationToken::from_shared_flag_with_parent(
            Arc::new(AtomicBool::new(false)),
            caller_cancel,
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn plan_and_execute_sql(
    job: &PortableWorkerJob,
    statement: Statement,
    resolved: &ResolvedBatch,
    attempt: &AttemptWorkspaceGuard,
    resources: ExecutionResources,
    output_format: VortexLocalPrimitiveRowExportFormat,
    output_ext: &str,
    session: &ResidentVortexSession,
    cancel: &CancellationToken,
) -> Result<ExecutedSqlStage> {
    let stage_started = Instant::now();
    let (declaration, admission) = statement.resolve(&resolved.inputs)?;
    let bindings = build_sql_bindings(&resolved.inputs)?;
    let spill_spec = build_spill_spec(attempt, resources, job.resources.spill_buffer_bytes)?;
    let (operation, reusable) = declaration.prepare_admitted(
        resources,
        session,
        &bindings,
        spill_spec.as_deref(),
        cancel,
        admission,
    )?;
    let operation = PreparedNativeOperation::relational(operation, resources).with_reuse(reusable);
    let binding_planning_nanos = elapsed_nanos(stage_started);

    let stage_started = Instant::now();
    let staged_output = attempt
        .attempt_dir()
        .join(format!("staged_output.{output_ext}"));
    let written_fields = operation.write_fields(
        &staged_output,
        output_format,
        false,
        cancel,
        None,
        !resolved.prepared_artifact_ids.is_empty(),
    )?;
    drop(operation);
    let engine_execution_nanos = elapsed_nanos(stage_started);

    Ok(ExecutedSqlStage {
        binding_planning_nanos,
        engine_execution_nanos,
        staged_output,
        written_fields,
    })
}

fn elapsed_nanos(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

fn validate_job_contract(
    job: &PortableWorkerJob,
) -> Result<(
    ExecutionResources,
    VortexLocalPrimitiveRowExportFormat,
    &'static str,
)> {
    if job.schema_version != PORTABLE_WORKER_JOB_SCHEMA_VERSION {
        return Err(worker_error(&format!(
            "unsupported job schema_version '{}'",
            job.schema_version
        )));
    }
    validate_safe_id("request_id", &job.request_id)?;
    validate_safe_id("attempt_id", &job.attempt_id)?;
    validate_safe_id("authorization_scope_id", &job.authorization_scope_id)?;
    reject_secret_material("request_id", &job.request_id)?;
    reject_secret_material("attempt_id", &job.attempt_id)?;
    reject_secret_material("authorization_scope_id", &job.authorization_scope_id)?;
    if job.allow_cross_request_result_reuse {
        return Err(worker_error(
            "cross-request completed result caching is disabled in v1; use durable prepared sources or idempotent request manifests",
        ));
    }
    if job.sql.trim().is_empty() {
        return Err(worker_error("job sql must not be empty"));
    }
    if job.inputs.is_empty() {
        return Err(worker_error("job must declare at least one input binding"));
    }
    let output_format = resolve_worker_output_format(&job.output.format)?;
    let output_ext = format_extension(output_format);
    let resources = ExecutionResources::from_declaration(
        job.resources.memory_bytes,
        job.resources.max_parallelism,
        ExecutionResourceOrigin::ExecutionCall,
        ExecutionResourceOrigin::ExecutionCall,
        job.resources.deployment_limits,
    )?;
    Ok((resources, output_format, output_ext))
}

fn resolve_worker_output_format(name: &str) -> Result<VortexLocalPrimitiveRowExportFormat> {
    let normalized = name.trim().to_ascii_lowercase();
    let mapped = match normalized.as_str() {
        "json" => "write_json",
        "jsonl" => "write_jsonl",
        "csv" => "write_csv",
        "vortex" => "write_vortex",
        "parquet" => "write_parquet",
        "arrow-ipc" | "arrow_ipc" | "ipc" => "write_arrow_ipc",
        "avro" => "write_avro",
        "orc" => "write_orc",
        other => other,
    };
    super::output_format(mapped)
}

const fn format_extension(format: VortexLocalPrimitiveRowExportFormat) -> &'static str {
    match format {
        VortexLocalPrimitiveRowExportFormat::Vortex => "vortex",
        VortexLocalPrimitiveRowExportFormat::Parquet => "parquet",
        VortexLocalPrimitiveRowExportFormat::ArrowIpc => "arrow",
        VortexLocalPrimitiveRowExportFormat::Json => "json",
        VortexLocalPrimitiveRowExportFormat::Jsonl => "jsonl",
        VortexLocalPrimitiveRowExportFormat::Csv => "csv",
        VortexLocalPrimitiveRowExportFormat::Avro => "avro",
        VortexLocalPrimitiveRowExportFormat::Orc => "orc",
    }
}

fn validate_inputs<'a>(
    job: &'a PortableWorkerJob,
    formats: &[String],
    session: &ResidentVortexSession,
    store: &DurableArtifactStore,
    cancel: &CancellationToken,
) -> Result<Vec<ValidatedInput<'a>>> {
    let mut out = Vec::with_capacity(job.inputs.len());
    let mut seen = BTreeMap::new();
    for (input, norm_format) in job.inputs.iter().zip(formats) {
        cancel.check()?;
        let is_collection = if norm_format == "vortex" {
            super::super::input_binding::is_collection(
                input
                    .path
                    .to_str()
                    .ok_or_else(|| worker_error("input path must be valid UTF-8"))?,
                &session.shared_memory_pool(),
                cancel,
            )?
        } else {
            crate::sql_local_source_runtime::is_local_collection(&input.path)
        };
        if is_collection {
            return Err(worker_error(
                "a worker input authorizes one regular file. Declare each collection member explicitly",
            ));
        }
        let (sha256, size_bytes) = input_fingerprint(&mut seen, input, store)?;
        if let Some(expected_size) = input.expected_size_bytes
            && expected_size != size_bytes
        {
            return Err(worker_error(&format!(
                "input '{}' byte length changed: expected {expected_size}, got {size_bytes}",
                input.reference
            )));
        }
        if let Some(expected_sha) = &input.expected_sha256
            && expected_sha != &sha256
        {
            return Err(worker_error(&format!(
                "input '{}' content sha256 changed: expected {expected_sha}, got {sha256}",
                input.reference
            )));
        }
        let identity = DurablePreparedSourceIdentity::current(
            sha256,
            size_bytes,
            norm_format.clone(),
            job.resources.float_policy,
            job.resources.recursion_limit,
            job.authorization_scope_id.clone(),
        )?
        .with_source_schema(input.schema.as_deref())
        .with_projected_columns(input.prepare_columns.as_deref())?;
        let artifact_id = identity.artifact_id()?;
        out.push(ValidatedInput {
            spec: input,
            identity,
            artifact_id,
        });
    }
    Ok(out)
}

// Aliases share a physical read, while each declaration must still match
// its expected generation. Nothing survives the verification boundary.
fn input_fingerprint<'a>(
    seen: &mut BTreeMap<&'a std::path::Path, (String, u64)>,
    input: &'a WorkerInputSpec,
    store: &DurableArtifactStore,
) -> Result<(String, u64)> {
    use std::collections::btree_map::Entry;
    let fingerprint = match seen.entry(&input.path) {
        Entry::Vacant(entry) => entry.insert(store.hash_file(&input.path)?),
        Entry::Occupied(entry) => entry.into_mut(),
    };
    Ok(fingerprint.clone())
}

fn verify_inputs_unchanged(
    validated: &[ValidatedInput<'_>],
    store: &DurableArtifactStore,
) -> Result<()> {
    let mut seen = BTreeMap::new();
    for input in validated {
        let (sha256, size_bytes) = input_fingerprint(&mut seen, input.spec, store)?;
        if sha256 != input.identity.source_sha256 || size_bytes != input.identity.source_size_bytes
        {
            return Err(worker_error(&format!(
                "input '{}' changed on disk during worker execution",
                input.spec.reference
            )));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn resolve_or_prepare_inputs(
    job: &PortableWorkerJob,
    store: &DurableArtifactStore,
    attempt: &AttemptWorkspaceGuard,
    resources: ExecutionResources,
    session: &ResidentVortexSession,
    validated: &[ValidatedInput<'_>],
    statement: &Statement,
    cancel: &CancellationToken,
) -> Result<ResolvedBatch> {
    let mut resolved = Vec::<ResolvedInput>::with_capacity(validated.len());
    // Each slot lives through consumption and commit. Only the first slot
    // for a prepared identity needs to verify and pin the durable payload.
    let mut prepared_slots = BTreeMap::<&str, usize>::new();
    let mut prepared_ids = Vec::new();
    let mut hit_count = 0_usize;
    let mut built_count = 0_usize;
    let mut declined_prep_count = 0_usize;

    for (idx, input) in validated.iter().enumerate() {
        cancel.check()?;
        if job.routing_policy == WorkerRoutingPolicy::DirectOnly {
            resolved.push(direct_resolved(input));
            continue;
        }
        if let Some(&first) = prepared_slots.get(input.artifact_id.as_str()) {
            if validated[first].identity != input.identity {
                return Err(worker_error(
                    "conflicting identities for one prepared artifact",
                ));
            }
            statement.check_projection(idx)?;
            hit_count += 1;
            prepared_ids.push(input.artifact_id.clone());
            resolved.push(ResolvedInput::prepared(
                resolved[first].resolved_path.clone(),
                None,
            ));
            continue;
        }
        let artifact = if let Some(found) = store.open_validated_prepared(&input.identity)? {
            statement.check_projection(idx)?;
            hit_count += 1;
            found
        } else {
            let prepare = match job.routing_policy {
                WorkerRoutingPolicy::RequirePrepared => {
                    return Err(worker_error(&format!(
                        "required durable prepared artifact missing for input '{}'",
                        input.spec.reference
                    )));
                }
                WorkerRoutingPolicy::PrepareIfReuseJustifies {
                    expected_reuse_count,
                    max_source_bytes,
                } => {
                    let accepted = expected_reuse_count >= 2
                        && input.identity.source_size_bytes <= max_source_bytes;
                    declined_prep_count += usize::from(!accepted);
                    accepted
                }
                WorkerRoutingPolicy::PrepareAndReuse => true,
                WorkerRoutingPolicy::ReuseIfCompatible | WorkerRoutingPolicy::DirectOnly => false,
            };
            if !prepare {
                resolved.push(direct_resolved(input));
                continue;
            }
            statement.check_projection(idx)?;
            let prepared =
                prepare_and_publish_input(idx, input, store, attempt, resources, session, cancel)?;
            built_count += 1;
            prepared
        };
        if validated.len() > 1 {
            prepared_slots.insert(&input.artifact_id, idx);
        }
        prepared_ids.push(artifact.manifest.artifact_id);
        resolved.push(ResolvedInput::prepared(
            artifact.vortex_path,
            Some(artifact.lease),
        ));
    }

    let (route_selected, route_reason) = summarize_route(
        job.routing_policy,
        validated.len(),
        hit_count,
        built_count,
        declined_prep_count,
    );
    Ok(ResolvedBatch {
        inputs: resolved,
        route_selected,
        route_reason,
        prepared_artifact_ids: prepared_ids,
    })
}

fn direct_resolved(input: &ValidatedInput<'_>) -> ResolvedInput {
    ResolvedInput {
        _lease: None,
        resolved_path: input.spec.path.clone(),
        effective_format: input.identity.source_format.clone(),
        effective_schema: input.spec.schema.clone(),
    }
}

fn summarize_route(
    policy: WorkerRoutingPolicy,
    inputs: usize,
    hits: usize,
    builds: usize,
    declined_prep: usize,
) -> (String, String) {
    match policy {
        WorkerRoutingPolicy::DirectOnly => (
            "direct_source".to_string(),
            "routing_policy=direct_only bypassed durable preparation".to_string(),
        ),
        WorkerRoutingPolicy::PrepareIfReuseJustifies {
            expected_reuse_count,
            max_source_bytes,
        } if declined_prep > 0 && hits == 0 && builds == 0 => (
            "direct_source_policy_declined_prep".to_string(),
            format!(
                "expected_reuse_count={expected_reuse_count} / max_source_bytes={max_source_bytes} declined durable preparation; executed directly"
            ),
        ),
        _ if hits == inputs && inputs > 0 => (
            "reused_durable_prepared_vortex".to_string(),
            format!("all {hits} inputs validated against durable .vortex artifacts"),
        ),
        _ if builds > 0 && hits + builds == inputs => (
            "prepared_and_executed_vortex".to_string(),
            format!("materialized {builds} inputs and reused {hits} durable .vortex artifacts"),
        ),
        _ if builds > 0 || hits > 0 => (
            "mixed_prepared_and_direct".to_string(),
            format!(
                "hits={hits}, builds={builds}, declined_prep={declined_prep}, total_inputs={inputs}"
            ),
        ),
        _ => (
            "direct_source_cache_miss".to_string(),
            "compatible prepared artifacts absent under reuse_if_compatible".to_string(),
        ),
    }
}

fn prepare_and_publish_input(
    idx: usize,
    input: &ValidatedInput<'_>,
    store: &DurableArtifactStore,
    attempt: &AttemptWorkspaceGuard,
    resources: ExecutionResources,
    session: &ResidentVortexSession,
    cancel: &CancellationToken,
) -> Result<ValidatedPreparedArtifact> {
    let identity = &input.identity;
    let raw_path = input
        .spec
        .path
        .to_str()
        .ok_or_else(|| worker_error("input path must be valid UTF-8"))?;
    let projection = match identity.projected_columns.as_deref() {
        Some(cols) => shardloom_plan::ProjectionRequest::Columns(
            cols.iter()
                .map(shardloom_core::ColumnRef::new)
                .collect::<Result<_>>()?,
        ),
        None => shardloom_plan::ProjectionRequest::All,
    };
    let declaration = NativeRelationDeclaration::scan_projected(raw_path, projection)?;
    let bindings = [SqlSourceBinding {
        reference: raw_path.to_string(),
        source: SqlSource::File {
            format: input.identity.source_format.clone(),
            schema: input.spec.schema.clone(),
        },
    }];
    let (operation, reusable) = declaration.prepare(resources, session, &bindings, None, cancel)?;
    let operation = PreparedNativeOperation::relational(operation, resources).with_reuse(reusable);
    let staged_prep = attempt.attempt_dir().join(format!("prep_{idx}.vortex"));
    let written = operation.write_fields(
        &staged_prep,
        VortexLocalPrimitiveRowExportFormat::Vortex,
        false,
        cancel,
        None,
        false,
    )?;
    drop(operation);
    let rows = parse_output_rows(&written)?;
    verify_inputs_unchanged(std::slice::from_ref(input), store)?;
    store.publish_prepared_vortex(&staged_prep, identity, rows)
}

fn build_sql_bindings(resolved: &[ResolvedInput]) -> Result<Vec<SqlSourceBinding>> {
    let mut by_path: BTreeMap<String, (String, Option<String>)> = BTreeMap::new();
    for item in resolved {
        let path_str = item
            .resolved_path
            .to_str()
            .ok_or_else(|| worker_error("resolved source path must be valid UTF-8"))?
            .to_string();
        if let Some((prev_fmt, prev_schema)) = by_path.get(&path_str) {
            if prev_fmt != &item.effective_format || prev_schema != &item.effective_schema {
                return Err(worker_error(&format!(
                    "conflicting formats/schemas bound to resolved path '{path_str}'"
                )));
            }
            continue;
        }
        by_path.insert(
            path_str,
            (item.effective_format.clone(), item.effective_schema.clone()),
        );
    }
    Ok(by_path
        .into_iter()
        .map(|(reference, (format, schema))| SqlSourceBinding {
            reference,
            source: SqlSource::File { format, schema },
        })
        .collect())
}

fn build_spill_spec(
    attempt: &AttemptWorkspaceGuard,
    resources: ExecutionResources,
    spill_buffer_bytes: Option<u64>,
) -> Result<Option<String>> {
    let Some(buffer_bytes) = spill_buffer_bytes else {
        return Ok(None);
    };
    let spec = serde_json::json!({
        "workspace": attempt.spill_dir(),
        "quota_bytes": resources.memory_bytes(),
        "buffer_bytes": buffer_bytes,
    });
    serde_json::to_string(&spec)
        .map(Some)
        .map_err(|err| worker_error(&format!("cannot encode spill policy: {err}")))
}

fn writer_field<'a>(fields: &'a [(String, String)], key: &str) -> Result<&'a str> {
    fields
        .iter()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.as_str())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| worker_error(&format!("writer evidence omitted {key}")))
}

fn writer_schema(fields: &[(String, String)]) -> Result<&str> {
    if writer_field(fields, "result_schema_format")? != "vortex.dtype.serde.v1" {
        return Err(worker_error(
            "unsupported native writer result schema format",
        ));
    }
    writer_field(fields, "result_schema_json")
}

fn parse_output_rows(written_fields: &[(String, String)]) -> Result<u64> {
    let raw = writer_field(written_fields, "output_row_count")?;
    raw.parse::<u64>()
        .map_err(|err| worker_error(&format!("invalid output_row_count '{raw}': {err}")))
}

#[cfg(test)]
#[path = "portable_worker_tests.rs"]
mod tests;
