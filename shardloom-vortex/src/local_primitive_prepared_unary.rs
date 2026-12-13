//! Retained unary plans with fresh, reserved state and synchronous native results.

use super::{
    LocalVortexScan, LocalVortexScanPlan, MaterializedPredicateEvaluator, Result, ShardLoomError,
    StatValue, VortexDuplicateKeepPolicy, VortexLocalPrimitiveExecutionPolicy,
    VortexLocalPrimitiveExecutionReport, VortexLocalPrimitivePhysicalPolicyReport,
    VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest, vortex_error,
};
use crate::resident_session::{
    NativeExecutionContext, OwnedVortexResultBatch, PreparedVortexSource, ResidentSessionSnapshot,
    ResidentVortexSession,
};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::MemoryLease};
#[cfg(all(test, feature = "vortex-write"))]
use vortex::array::VortexSessionExecute as _;
use vortex::array::{
    ArrayRef,
    dtype::{DType, Nullability},
};

use super::result_batch::Value;
use memory::ReservedVec;
pub(super) use pivot::{CompletedPivot, SpillReport as PivotSpillReport};
use values::NativeBatch;

#[cfg(all(feature = "vortex-write", unix))]
#[path = "local_primitive_unary_membership_spill.rs"]
mod membership_spill;
#[cfg(all(feature = "vortex-write", unix))]
pub(super) use membership_spill::Report as MembershipSpillReport;

#[cfg(all(feature = "vortex-write", unix))]
#[path = "local_primitive_unary_sampling_spill.rs"]
mod sampling_spill;
#[cfg(all(test, feature = "vortex-write", unix))]
pub(super) use sampling_spill::BEFORE_POPULATION_CACHE_HIT;
#[cfg(all(feature = "vortex-write", unix))]
pub(super) use sampling_spill::Report as SamplingSpillReport;

#[path = "local_primitive_unary_explode.rs"]
mod explode;
#[path = "local_primitive_unary_expression.rs"]
mod expression;
#[path = "local_primitive_unary_melt.rs"]
mod melt;
#[path = "local_primitive_unary_memory.rs"]
mod memory;
#[path = "local_primitive_unary_pivot.rs"]
mod pivot;
#[path = "local_primitive_unary_report.rs"]
mod report;
pub(super) use report::{Completion, StateUsage};
#[path = "local_primitive_unary_rolling.rs"]
mod rolling;
#[path = "local_primitive_unary_sample.rs"]
mod sample;
#[cfg(test)]
#[path = "local_primitive_unary_sample_observation.rs"]
pub(crate) mod sample_observation;
#[path = "local_primitive_unary_sample_preparation.rs"]
pub(super) mod sample_preparation;
#[path = "local_primitive_unary_scalar.rs"]
mod scalar;
#[path = "local_primitive_unary_schema.rs"]
mod schema;
#[path = "local_primitive_unary_select.rs"]
mod select;
#[path = "local_primitive_unary_values.rs"]
pub(in crate::local_primitives) mod values;

const BATCH_ROWS: usize = 2048;

fn failed(reason: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "prepared native unary: {reason}; no fallback execution was attempted"
    ))
}

/// Report and certificate from the same execution that produced the payload.
pub struct ExecutedVortexUnary {
    pub report: VortexLocalPrimitiveExecutionReport,
    pub native_io_certificate: shardloom_core::NativeIoCertificate,
    pub runtime: ResidentSessionSnapshot,
    _evidence: EvidenceOwners,
}

/// Complete native result; retained buffers keep their original memory credits.
pub struct ExecutedOwnedVortexUnary {
    pub execution: ExecutedVortexUnary,
    pub result: OwnedVortexResultBatch,
}

/// Complete bounded rows for a public text boundary, from the certified execution.
pub struct CollectedVortexUnary {
    pub timing: super::query_timing::QueryTiming,
    pub execution: ExecutedVortexUnary,
    pub result_jsonl: shardloom_exec::live_memory::Budgeted<String>,
    pub result_schema_json: shardloom_exec::live_memory::Budgeted<String>,
}

/// Immutable source identity, request and lowering. No result or operator state is cached.
pub struct PreparedVortexUnary {
    policy: VortexLocalPrimitiveExecutionPolicy,
    physical_policy: VortexLocalPrimitivePhysicalPolicyReport,
    source: PreparedVortexSource,
    session: ResidentVortexSession,
    plan: LocalVortexScanPlan,
    bound: BoundUnary,
}

/// Schema and operation metadata shared by file and composed native kernels.
/// Populations remain execution-local; only the immutable relational root binder
/// can admit scalar sampling calibration across executions.
pub(super) struct BoundUnary {
    request: VortexQueryPrimitiveRequest,
    columns: Vec<String>,
    output_columns: Vec<String>,
    output_indices: Vec<usize>,
    key_indices: Vec<usize>,
    weight_index: Option<usize>,
    fields: Vec<(String, DType)>,
    predicate: Option<MaterializedPredicateEvaluator>,
    expression: Option<expression::Plan>,
    melt: Option<melt::Plan>,
    explode: Option<explode::Plan>,
    pivot: Option<pivot::Plan>,
    sampling_preparation: Option<Box<sample_preparation::Preparation>>,
    _metadata: MemoryLease,
}

pub(super) fn supports(kind: VortexQueryPrimitiveKind) -> bool {
    matches!(
        kind,
        VortexQueryPrimitiveKind::DistinctRows
            | VortexQueryPrimitiveKind::DropDuplicateRows
            | VortexQueryPrimitiveKind::DuplicateMaskRows
            | VortexQueryPrimitiveKind::TailRows
            | VortexQueryPrimitiveKind::SampleRows
            | VortexQueryPrimitiveKind::RollingWindowRows
            | VortexQueryPrimitiveKind::ExpressionProjectRows
            | VortexQueryPrimitiveKind::MeltRows
            | VortexQueryPrimitiveKind::ExplodeRows
            | VortexQueryPrimitiveKind::PivotRows
    )
}

pub(super) fn declaration_bytes(request: &VortexQueryPrimitiveRequest) -> Result<usize> {
    usize::try_from(memory::request_bytes(request)?).map_err(vortex_error)
}

pub(super) fn canonical(request: &VortexQueryPrimitiveRequest, file_source: bool) -> Result<()> {
    if !supports(request.kind)
        || request.source_order_limit == Some(0)
        || request.diagnostics.iter().any(|d| {
            matches!(
                d.severity,
                shardloom_core::DiagnosticSeverity::Error
                    | shardloom_core::DiagnosticSeverity::Fatal
            ) || d.fallback.attempted
        })
    {
        return Err(failed(
            "requires an admitted unary request and a positive optional limit",
        ));
    }
    if file_source && request.source_uri.is_none() {
        return Err(failed("source URI is required"));
    }
    if !file_source && request.source_uri.is_some() {
        return Err(failed(
            "a composed operation takes its source from the preceding relation",
        ));
    }
    let has_unrelated = (request.expression_projection.is_some()
        && request.kind != VortexQueryPrimitiveKind::ExpressionProjectRows)
        || (request.melt_projection.is_some()
            && request.kind != VortexQueryPrimitiveKind::MeltRows)
        || (request.explode_projection.is_some()
            && request.kind != VortexQueryPrimitiveKind::ExplodeRows)
        || (request.pivot_projection.is_some()
            && request.kind != VortexQueryPrimitiveKind::PivotRows)
        || (request.rolling_window.is_some()
            && request.kind != VortexQueryPrimitiveKind::RollingWindowRows)
        || request.simple_aggregate.is_some()
        || request.sort_rows.is_some()
        || request.structured_projection.is_some();
    let ignores_predicate = matches!(
        request.kind,
        VortexQueryPrimitiveKind::TailRows | VortexQueryPrimitiveKind::DuplicateMaskRows
    );
    let duplicate_policy = matches!(
        request.kind,
        VortexQueryPrimitiveKind::DropDuplicateRows | VortexQueryPrimitiveKind::DuplicateMaskRows
    );
    let sample_payload = request.sample_seed.is_some()
        || request.sample_fraction.is_some()
        || request.sample_with_replacement
        || request.sample_weight_column.is_some();
    if has_unrelated
        || (ignores_predicate && request.predicate.is_some())
        || (!duplicate_policy && request.duplicate_keep != VortexDuplicateKeepPolicy::First)
        || (request.kind != VortexQueryPrimitiveKind::DropDuplicateRows
            && request.deduplicate_key_projection.is_some())
        || (request.kind != VortexQueryPrimitiveKind::SampleRows && sample_payload)
    {
        return Err(failed("unrelated operation payload is not admitted"));
    }
    if request.kind == VortexQueryPrimitiveKind::SampleRows {
        super::sample_target_count(request, 0)?;
    }
    if request.kind == VortexQueryPrimitiveKind::RollingWindowRows {
        super::required_rolling_window(request)?;
    }
    if request.kind == VortexQueryPrimitiveKind::MeltRows {
        super::required_melt_projection(request)?;
    }
    if request.kind == VortexQueryPrimitiveKind::ExplodeRows {
        super::required_explode_projection(request)?;
    }
    if request.kind == VortexQueryPrimitiveKind::PivotRows {
        super::normalized_pivot_aggregate(super::required_pivot_projection(request)?)?;
    }
    if request.kind == VortexQueryPrimitiveKind::ExpressionProjectRows
        && request
            .expression_projection
            .as_ref()
            .is_none_or(super::VortexExpressionProjectionRequest::is_empty)
    {
        return Err(failed(
            "expression projection requires at least one rewrite",
        ));
    }
    if request.kind == VortexQueryPrimitiveKind::TailRows && request.source_order_limit.is_none() {
        return Err(failed("tail requires a positive row count"));
    }
    Ok(())
}

fn validate_policy(policy: VortexLocalPrimitiveExecutionPolicy) -> Result<()> {
    if policy.max_parallelism == 0
        || policy.max_parallelism != policy.resource_envelope.max_parallelism
        || policy.resource_envelope.memory_budget_bytes == 0
    {
        return Err(failed("requires consistent positive CPU and memory grants"));
    }
    Ok(())
}

/// Bind a local source once without executing its rows.
/// # Errors
/// Rejects invalid requests, policies, source identities and unsupported schemas.
fn unary_session(
    request: &VortexQueryPrimitiveRequest,
    memory_bytes: u64,
    parallelism: usize,
) -> Result<ResidentVortexSession> {
    if matches!(
        request.kind,
        VortexQueryPrimitiveKind::DistinctRows | VortexQueryPrimitiveKind::DropDuplicateRows
    ) && request.predicate.is_none()
        && parallelism >= 2
    {
        ResidentVortexSession::for_external_cpu_pool(memory_bytes, parallelism)
    } else {
        ResidentVortexSession::new(memory_bytes, parallelism)
    }
}

/// Prepare a local unary operation under a canonical resource policy.
///
/// # Errors
/// Rejects malformed requests, invalid policies, unsupported native schemas,
/// or source-open failures.
pub fn prepare_unary(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<PreparedVortexUnary> {
    canonical(request, true)?;
    validate_policy(policy)?;
    let (effective, _) = policy.with_physical_policy_for_request(request);
    let session = unary_session(
        request,
        effective.resource_envelope.memory_budget_bytes,
        effective.resource_envelope.max_parallelism,
    )?;
    prepare_unary_in_session(request, policy, &session)
}

/// Reuse the supplied session and its single resource grant.
/// # Errors
/// Rejects a wider session, malformed requests and invalid native lowering.
pub fn prepare_unary_in_session(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
) -> Result<PreparedVortexUnary> {
    prepare_unary_in_session_controlled(request, policy, session, &CancellationToken::default())
}

/// Prepare a unary operation in the supplied native session under the caller's
/// cancellation and deadline token. No second session or resource owner is created.
///
/// # Errors
/// Rejects cancellation, a wider session, malformed requests, and invalid native
/// lowering or source generations.
pub fn prepare_unary_in_session_controlled(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexUnary> {
    prepare_candidate(request, policy, session, false, cancellation)?
        .ok_or_else(|| failed("retained unary schema is not admitted"))
}

/// Choose retained native execution from the source schema before scanning.
/// A `None` disposition preserves a separately admitted native nested provider;
/// execution, resource and source-generation failures are never retried elsewhere.
/// # Errors
/// Rejects malformed requests, policy failures, missing sources and invalid schemas.
pub fn prepare_unary_for_optional_reuse(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<Option<PreparedVortexUnary>> {
    // Structured projection has its own native provider and result schema.
    if request.structured_projection.is_some() {
        return Ok(None);
    }
    canonical(request, true)?;
    validate_policy(policy)?;
    let (effective, _) = policy.with_physical_policy_for_request(request);
    let session = unary_session(
        request,
        effective.resource_envelope.memory_budget_bytes,
        effective.max_parallelism,
    )?;
    prepare_unary_for_optional_reuse_in_session(
        request,
        policy,
        &session,
        &CancellationToken::default(),
    )
}

/// Choose retained native execution from the source schema using an existing
/// session and the caller's cancellation/deadline token. Structured projection
/// remains assigned to its separate native provider and returns `None`.
///
/// # Errors
/// Rejects cancellation, malformed requests, policy failures, missing sources,
/// and invalid source schemas without creating another session.
pub fn prepare_unary_for_optional_reuse_in_session(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
) -> Result<Option<PreparedVortexUnary>> {
    prepare_unary_for_optional_reuse_with_source_loader(
        request,
        policy,
        session,
        cancellation,
        |path| session.prepare_file_with_cancellation(path, cancellation),
    )
}

/// Choose retained native execution from the source schema using an existing
/// session, a caller-supplied source loader, and the caller's cancellation/deadline
/// token. Structured projection remains assigned to its separate native provider
/// and returns `None` before opening any source.
///
/// # Errors
/// Rejects cancellation, malformed requests, policy failures, missing sources,
/// mismatched session owners, changed generations, and invalid source schemas.
pub fn prepare_unary_for_optional_reuse_with_source_loader(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
    open_source: impl FnOnce(&std::path::Path) -> Result<PreparedVortexSource>,
) -> Result<Option<PreparedVortexUnary>> {
    // Structured projection has its own native provider and result schema.
    if request.structured_projection.is_some() {
        return Ok(None);
    }
    canonical(request, true)?;
    validate_policy(policy)?;
    cancellation.check()?;
    prepare_candidate_with_source_loader(request, policy, session, true, cancellation, open_source)
}

/// Choose retained native execution against an already opened source using its
/// retained session and cancellation token. Structured projection remains
/// assigned to its separate native provider and returns `None`.
///
/// # Errors
/// Rejects cancellation, malformed requests, policy failures, changed or
/// mismatched sources, and invalid schemas without opening another source.
pub fn prepare_unary_for_optional_reuse_from_source(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: PreparedVortexSource,
    cancellation: &CancellationToken,
) -> Result<Option<PreparedVortexUnary>> {
    if request.structured_projection.is_some() {
        return Ok(None);
    }
    canonical(request, true)?;
    validate_policy(policy)?;
    cancellation.check()?;
    let (session, source) = super::prepared_dispatch::bind_source(source, request, Some(policy))?;
    prepare_candidate_with_source_loader(request, policy, &session, true, cancellation, |_| {
        Ok(source)
    })
}

fn prepare_candidate(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    optional: bool,
    cancellation: &CancellationToken,
) -> Result<Option<PreparedVortexUnary>> {
    prepare_candidate_with_source_loader(request, policy, session, optional, cancellation, |path| {
        session.prepare_file_with_cancellation(path, cancellation)
    })
}

fn prepare_candidate_with_source_loader(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    optional: bool,
    cancellation: &CancellationToken,
    open_source: impl FnOnce(&std::path::Path) -> Result<PreparedVortexSource>,
) -> Result<Option<PreparedVortexUnary>> {
    cancellation.check()?;
    canonical(request, true)?;
    validate_policy(policy)?;
    cancellation.check()?;
    let (policy, physical_policy) = policy.with_physical_policy_for_request(request);
    if session.snapshot().memory.limit_bytes > policy.resource_envelope.memory_budget_bytes
        || session.parallelism() > policy.max_parallelism
    {
        return Err(failed(
            "supplied session exceeds the requested resource policy",
        ));
    }
    let metadata = session.memory().reserve(memory::request_bytes(request)?)?;
    cancellation.check()?;
    let uri = request
        .source_uri
        .as_ref()
        .ok_or_else(|| failed("source URI is required"))?;
    let path = super::local_vortex_path(uri, request.kind)?
        .ok_or_else(|| failed("requires one local Vortex file"))?;
    let source = open_source(&path)?;
    if !source.retained_session().same_owner(session) {
        return Err(failed(
            "retained source belongs to a different session owner",
        ));
    }
    source.validate_generation()?;
    cancellation.check()?;
    if optional {
        let plan = super::row_export_scan_plan(request, source.dtype())?;
        if !schema::retained_source_admitted(
            request,
            source.dtype(),
            &plan,
            (session.memory(), cancellation).into(),
        )? {
            cancellation.check()?;
            return Ok(None);
        }
    }
    let prepared = bind_unary(
        request,
        policy,
        physical_policy,
        source,
        session,
        metadata,
        (session.memory(), cancellation).into(),
    )?;
    cancellation.check()?;
    Ok(Some(prepared))
}

fn bind_unary(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    physical_policy: VortexLocalPrimitivePhysicalPolicyReport,
    source: PreparedVortexSource,
    session: &ResidentVortexSession,
    metadata: MemoryLease,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<PreparedVortexUnary> {
    let plan = super::row_export_scan_plan(request, source.dtype())?;
    let bound = BoundUnary::bind(request, source.dtype(), &plan, scope, metadata)?;
    Ok(PreparedVortexUnary {
        policy,
        physical_policy,
        source,
        session: session.clone(),
        plan,
        bound,
    })
}

/// Bind the existing unary operator against a source retained by its caller.
/// The source, operator and every output adapter share one resource owner.
/// # Errors
/// Rejects noncanonical requests, changed sources, unsupported schemas and
/// resource grants that do not match the retained owner.
#[cfg(feature = "vortex-write")]
pub fn prepare_unary_from_source(
    request: &VortexQueryPrimitiveRequest,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source: PreparedVortexSource,
) -> Result<PreparedVortexUnary> {
    canonical(request, true)?;
    validate_policy(policy)?;
    let (policy, physical) = policy.with_physical_policy_for_request(request);
    let (session, source) = super::prepared_dispatch::bind_source(source, request, Some(policy))?;
    let metadata = session.memory().reserve(memory::request_bytes(request)?)?;
    bind_unary(
        request,
        policy,
        physical,
        source,
        &session,
        metadata,
        session.memory().into(),
    )
}

impl BoundUnary {
    /// Only the relational root binder may prove immutable source/plan identity.
    pub(super) fn admit_sampling_preparation(
        &mut self,
        rows: usize,
        fields: &[(String, DType)],
        memory: &shardloom_exec::live_memory::LiveMemoryPool,
    ) -> Result<()> {
        if self.request.kind != VortexQueryPrimitiveKind::SampleRows
            || !self.request.sample_with_replacement
            || self.request.predicate.is_some()
            || self.predicate.is_some()
            || rows < 4096
        {
            return Ok(());
        }
        let Some(weight) = &self.request.sample_weight_column else {
            return Ok(());
        };
        if !fields.iter().any(|(name, dtype)| {
            name == weight.as_str()
                && matches!(dtype, DType::Primitive(vortex::array::dtype::PType::F64, _))
        }) {
            return Ok(());
        }
        let Ok(draws) = super::sample_target_count(&self.request, rows) else {
            // Admission must not change when the ordinary query validates a count.
            return Ok(());
        };
        if draws >= 4096 && draws >= rows.div_ceil(4) {
            self.sampling_preparation = sample_preparation::Preparation::new(rows, memory)?;
        }
        Ok(())
    }

    pub(super) fn sampling_preparation(&self) -> Option<&sample_preparation::Preparation> {
        self.sampling_preparation.as_deref()
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn disable_sampling_preparation(&mut self) {
        self.sampling_preparation = None;
    }

    pub(super) fn for_relation<'scope>(
        request: &VortexQueryPrimitiveRequest,
        dtype: &DType,
        scope: impl Into<crate::native_payload_schema::Scope<'scope>>,
    ) -> Result<Self> {
        let scope = scope.into();
        scope.check_cancelled()?;
        let memory = scope.memory();
        canonical(request, false)?;
        let metadata = memory.reserve(memory::request_bytes(request)?)?;
        let mut plan = super::row_export_scan_plan(request, dtype)?;
        // This operator consumes an already-produced relation: even predicates
        // that a file scan could push down execute here. Keep all their hidden
        // fields in the input binding without adding them to the output.
        if let Some(predicate) = &request.predicate {
            let mut columns = plan
                .projected_columns
                .iter()
                .map(shardloom_core::ColumnRef::new)
                .collect::<Result<Vec<_>>>()?;
            super::append_predicate_columns(predicate, &mut columns);
            if columns.len() != plan.projected_columns.len() {
                let projection = super::projection_scan_plan(
                    dtype,
                    &shardloom_plan::ProjectionRequest::Columns(columns),
                    request.kind,
                )?;
                plan.projected_columns = projection.projected_columns;
                plan.projection = projection.projection;
            }
            plan.residual_predicate = Some(predicate.clone());
        }
        if !schema::retained_source_admitted(request, dtype, &plan, scope)? {
            return Err(failed(
                "composed unary state does not admit its selected input types",
            ));
        }
        Self::bind(request, dtype, &plan, scope, metadata)
    }

    pub(super) fn synthesizes_variant(&self) -> bool {
        self.melt
            .as_ref()
            .is_some_and(melt::Plan::synthesizes_variant)
    }

    pub(super) fn fields(&self) -> &[(String, DType)] {
        &self.fields
    }

    pub(super) fn accepts_output_demand(&self) -> bool {
        self.explode.is_some()
    }

    pub(super) fn input_columns(&self) -> &[String] {
        &self.columns
    }

    /// Remove only unused pass-through outputs. Every list and the predicate
    /// remain bound to the same population, with their existing validation.
    pub(super) fn narrow_explode_output(
        &self,
        needed: &std::collections::BTreeSet<&str>,
        dtype: &DType,
        scope: crate::native_payload_schema::Scope<'_>,
    ) -> Result<Option<Self>> {
        let Some(explode) = &self.explode else {
            return Ok(None);
        };
        if !explode.has_unneeded_scalar(needed) {
            return Ok(None);
        }
        scope.check_cancelled()?;
        let bytes = memory::request_bytes(&self.request)?
            .checked_add(self.columns.len() as u64 * 4096)
            .ok_or_else(|| failed("explode projection metadata overflow"))?;
        let _scratch = scope.memory().reserve(bytes)?;
        let mut request = self.request.clone();
        request.projection = shardloom_plan::ProjectionRequest::Columns(
            explode.source_projection(needed, &self.columns)?,
        );
        Self::for_relation(&request, dtype, scope).map(Some)
    }

    /// Tighten only rolling output; other unary limits can select a different
    /// population (for example tail or sample) and cannot receive this bound.
    pub(super) fn cap_rolling_output(&mut self, rows: usize) {
        if rows != 0 && self.request.kind == VortexQueryPrimitiveKind::RollingWindowRows {
            self.request.source_order_limit = Some(
                self.request
                    .source_order_limit
                    .map_or(rows, |existing| existing.min(rows)),
            );
        }
    }

    /// A conservative metadata bound, never a row count obtained by replay.
    pub(super) fn upper_output_rows(&self, input: Option<u64>) -> Option<u64> {
        if self.request.kind == VortexQueryPrimitiveKind::ExplodeRows {
            return self.request.source_order_limit.map(|limit| limit as u64);
        }
        if self.request.kind == VortexQueryPrimitiveKind::SampleRows {
            if self.request.sample_fraction.is_none() {
                return self.request.source_order_limit.map(|n| {
                    if self.request.sample_with_replacement {
                        n as u64
                    } else {
                        input.map_or(n as u64, |rows| rows.min(n as u64))
                    }
                });
            }
            return input.and_then(|rows| {
                super::sample_target_count(&self.request, usize::try_from(rows).ok()?)
                    .ok()
                    .map(|n| n as u64)
            });
        }
        let expanded = if self.request.kind == VortexQueryPrimitiveKind::MeltRows {
            input.and_then(|rows| {
                rows.checked_mul(self.request.melt_projection.as_ref()?.value_columns.len() as u64)
            })
        } else {
            input
        };
        match self.request.source_order_limit {
            Some(limit) => Some(expanded.map_or(limit as u64, |rows| rows.min(limit as u64))),
            None => expanded,
        }
    }

    /// Drive the existing operation states inside a caller's admitted execution.
    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn membership_spill_supported(&self) -> bool {
        membership_spill::admitted(self.request.kind)
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn consume_relation_membership(
        &self,
        context: &NativeExecutionContext<'_>,
        state: &super::native_relational_spill::State,
        batch_rows: usize,
        produce: impl FnOnce(&mut dyn FnMut(ArrayRef) -> Result<()>) -> Result<()>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(report::StateUsage, MembershipSpillReport)> {
        membership_spill::run(self, state, context, batch_rows, produce, consume)
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn sampling_spill_supported(&self, input_rows: Option<u64>) -> bool {
        sampling_spill::admitted(self, input_rows)
    }

    #[cfg(all(feature = "vortex-write", unix))]
    pub(super) fn consume_relation_sampling(
        &self,
        context: &NativeExecutionContext<'_>,
        state: &super::native_relational_spill::State,
        batch_rows: usize,
        produce: impl FnOnce(&mut dyn FnMut(ArrayRef) -> Result<()>) -> Result<()>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(report::StateUsage, SamplingSpillReport)> {
        sampling_spill::run(self, state, context, batch_rows, produce, consume)
    }

    /// Drive the existing resident states inside a caller's admitted execution.
    pub(super) fn consume_relation(
        &self,
        context: &NativeExecutionContext<'_>,
        input_rows: Option<u64>,
        batch_rows: usize,
        produce: impl FnOnce(&mut dyn FnMut(ArrayRef) -> Result<()>) -> Result<()>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<(report::StateUsage, usize)> {
        let rows = super::completed_result::CompletedRows::streaming_native(
            self.fields.clone(),
            context.memory(),
            batch_rows,
            context.cancellation().clone(),
            context.float_policy(),
            consume,
        )?;
        let mut output = UnaryOutput {
            columns: &self.output_columns,
            rows: 0,
            payload: Some(rows),
        };
        let mut state = select::State::new(self, context, input_rows, false)?;
        let mut stopped = false;
        produce(&mut |array| {
            context.check_cancelled()?;
            if !stopped {
                let mut batch = NativeBatch::new(&array, &self.columns, context)?;
                stopped = state.consume(self, &mut batch, array.len(), context, &mut output)?;
            }
            Ok(())
        })?;
        let usage = state.usage();
        let before_limit = state.finish(self, context, &mut output)?;
        output.finish(context)?;
        Ok((usage, before_limit))
    }

    fn bind(
        request: &VortexQueryPrimitiveRequest,
        dtype: &DType,
        plan: &LocalVortexScanPlan,
        scope: crate::native_payload_schema::Scope<'_>,
        mut metadata: MemoryLease,
    ) -> Result<Self> {
        let width = dtype
            .as_struct_fields_opt()
            .map_or(1, |fields| fields.names().len());
        let schema_bytes = u64::try_from(width)
            .map_err(vortex_error)?
            .checked_mul(4096)
            .and_then(|bytes| bytes.checked_add(65_536))
            .ok_or_else(|| failed("schema size overflow"))?;
        metadata.resize(
            metadata
                .bytes()
                .checked_add(schema_bytes)
                .and_then(|bytes| bytes.checked_add(sample_preparation::POINTER_BYTES))
                .ok_or_else(|| failed("metadata size overflow"))?,
        )?;
        let mut request = request.clone();
        let schema::Binding {
            columns,
            output_columns,
            output_indices,
            key_indices,
            weight_index,
            fields,
            expression,
            melt,
            explode,
            pivot,
        } = schema::bind(&mut request, dtype, plan, scope)?;
        // Validate declared types even for reports and empty sources.
        if request.kind == VortexQueryPrimitiveKind::ExplodeRows {
            drop(super::completed_result::CompletedRows::new_native(
                fields.clone(),
                scope,
            )?);
            for (_, dtype) in &fields {
                let bytes = super::native_payload::metadata_bytes(dtype, scope)?;
                metadata.resize(
                    metadata
                        .bytes()
                        .checked_add(bytes)
                        .ok_or_else(|| failed("nested schema metadata overflow"))?,
                )?;
            }
        } else {
            drop(super::completed_result::CompletedRows::new_native(
                fields.clone(),
                scope,
            )?);
        }
        let predicate = plan
            .residual_predicate
            .as_ref()
            .map(|predicate| MaterializedPredicateEvaluator::compile(predicate, &columns))
            .transpose()?;
        Ok(Self {
            request,
            columns,
            output_columns,
            output_indices,
            key_indices,
            weight_index,
            fields,
            predicate,
            expression,
            melt,
            explode,
            pivot,
            sampling_preparation: None,
            _metadata: metadata,
        })
    }
}

impl PreparedVortexUnary {
    #[must_use]
    pub fn snapshot(&self) -> ResidentSessionSnapshot {
        self.session.snapshot()
    }

    /// Run fresh state without retaining output rows.
    /// # Errors
    /// Rejects changed sources, resource pressure, cancellation and operator errors.
    pub fn execute(&self) -> Result<ExecutedVortexUnary> {
        self.execute_cancellable(&CancellationToken::default())
    }

    /// Run fresh state without retaining output rows under caller cancellation.
    /// # Errors
    /// Rejects changed sources, resource pressure, cancellation and operator errors.
    pub fn execute_cancellable(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<ExecutedVortexUnary> {
        cancellation.check()?;
        if self.bound.pivot.is_some() {
            return self.execute_pivot(cancellation);
        }
        let mut output = UnaryOutput::discard(&self.bound.output_columns);
        self.execute_output(cancellation, &mut output)
    }

    /// Deliver complete typed batches, including one typed batch for empty output.
    /// # Errors
    /// Returns consumer errors, cancellation, pressure and terminal source invalidation.
    /// Delivered batches remain provisional until the whole call succeeds.
    pub fn for_each_batch(
        &self,
        cancellation: &CancellationToken,
        mut consume: impl FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<ExecutedVortexUnary> {
        let mut executed =
            self.source
                .with_native_execution_controlled(cancellation, |file, context| {
                    if self.bound.pivot.is_some() {
                        let completed = self.complete_pivot(file, context)?;
                        completed.result.emit(
                            &self.bound,
                            context,
                            BATCH_ROWS,
                            #[cfg(all(feature = "vortex-write", unix))]
                            None,
                            &mut |array| consume(array, context),
                        )?;
                        return Ok(completed.execution);
                    }
                    self.consume_in_context(file, context, BATCH_ROWS, &mut |array| {
                        consume(array, context)
                    })
                })?;
        executed.runtime = self.snapshot();
        Ok(executed)
    }

    fn consume_in_context(
        &self,
        file: &vortex::file::VortexFile,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<ExecutedVortexUnary> {
        let rows = super::completed_result::CompletedRows::streaming_native(
            self.bound.fields.clone(),
            context.memory(),
            batch_rows,
            context.cancellation().clone(),
            context.float_policy(),
            consume,
        )?;
        let mut output = UnaryOutput {
            columns: &self.bound.output_columns,
            rows: 0,
            payload: Some(rows),
        };
        self.run(file, context, &mut output)
    }

    fn execute_output(
        &self,
        cancellation: &CancellationToken,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<ExecutedVortexUnary> {
        let mut executed = self
            .source
            .with_native_execution_controlled(cancellation, |file, context| {
                self.run(file, context, output)
            })?;
        executed.runtime = self.snapshot();
        Ok(executed)
    }

    /// Collect at most 65,536 rows and 8 MiB of complete native buffers.
    /// # Errors
    /// Denies collection beyond its boundary; use streaming delivery or a writer.
    pub fn execute_owned(&self) -> Result<ExecutedOwnedVortexUnary> {
        let mut arrays = ReservedVec::new(self.session.memory())?;
        let mut rows = 0usize;
        let mut bytes = 0u64;
        let execution = self.for_each_batch(&CancellationToken::default(), |array, _| {
            rows = rows
                .checked_add(array.len())
                .ok_or_else(|| failed("collection row overflow"))?;
            bytes = bytes
                .checked_add(array.nbytes())
                .ok_or_else(|| failed("collection byte overflow"))?;
            if rows > 65_536 || bytes > 8 * 1024 * 1024 {
                return Err(failed(
                    "small collection exceeds 65536 rows or 8 MiB; use streaming output",
                ));
            }
            arrays.push(array)
        })?;
        let (arrays, ownership) = arrays.into_parts();
        let result = self.session.own_completed_arrays(arrays, ownership)?;
        Ok(ExecutedOwnedVortexUnary { execution, result })
    }

    /// Retain every native output batch under the caller's shared allocation.
    /// This has no row or serialized-byte ceiling: arrays and their container
    /// compete with operator state and other retained owners for actual credits.
    /// The existing native producer supplies values, schema and completion proof.
    /// # Errors
    /// Rejects resource pressure, cancellation, unsupported requests or a changed
    /// source. Partial results and their credits are released on every failure.
    pub fn execute_native_result(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<ExecutedOwnedVortexUnary> {
        cancellation.check()?;
        let mut arrays = ReservedVec::new(self.session.memory())?;
        let mut execution = self.for_each_batch(cancellation, |array, context| {
            context.check_cancelled()?;
            arrays.push(array)
        })?;
        cancellation.check()?;
        let (arrays, ownership) = arrays.into_parts();
        let result = self.session.own_completed_arrays(arrays, ownership)?;
        cancellation.check()?;
        execution.runtime = self.snapshot();
        Ok(ExecutedOwnedVortexUnary { execution, result })
    }

    /// Collect complete rows as bounded JSONL in the same execution admission.
    /// Values are serialized directly from each native batch; the source is
    /// validated again after the final value is rendered. No query is replayed.
    /// # Errors
    /// Rejects output above 65,536 rows or 8 MiB, unsupported scalar types,
    /// nonfinite numbers, memory pressure, cancellation and source invalidation.
    pub fn collect_jsonl(&self, cancellation: &CancellationToken) -> Result<CollectedVortexUnary> {
        let started = std::time::Instant::now();
        let mut sink = super::collect::JsonRows::new(self.session.memory(), 8 * 1024 * 1024, true)?;
        let mut execution = self.for_each_batch(cancellation, |array, context| {
            sink.append_native(&array, context)
        })?;
        let (result_jsonl, result_schema_json, timing) =
            sink.finish_with_timing(&mut execution.native_io_certificate, started)?;
        execution.runtime = self.snapshot();
        Ok(CollectedVortexUnary {
            timing,
            execution,
            result_jsonl,
            result_schema_json,
        })
    }

    fn run(
        &self,
        file: &vortex::file::VortexFile,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<ExecutedVortexUnary> {
        let (state, evidence) = self.scan_state(file, context, output)?;
        let usage = state.usage();
        let pre_limit = state.finish(&self.bound, context, output)?;
        output.finish(context)?;
        self.certify_scan(
            context,
            evidence,
            output.rows,
            pre_limit,
            &self.bound.output_columns,
            usage,
        )
    }

    fn scan_state(
        &self,
        file: &vortex::file::VortexFile,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
    ) -> Result<(select::State, ScanEvidence)> {
        let filter = self.plan.filter.as_ref();
        let mut embedded = super::VortexLocalPrimitiveEmbeddedLayoutReport::from_file(
            file,
            self.bound.request.kind,
            filter.is_some(),
            self.plan.projection.is_some(),
        );
        let pruned = filter
            .map(|filter| {
                crate::local_primitives::file_pruning::can_prune_file_with_predicate(
                    file,
                    filter,
                    self.plan.pushdown_predicate.as_ref(),
                )
            })
            .transpose()?
            .unwrap_or(false);
        if filter.is_some() {
            embedded.mark_pruning_consulted(pruned)?;
        }
        let mut evidence = EvidenceOwners::new(context, self.bound.columns.len())?;
        let mut splits = ReservedVec::new(context.memory())?;
        let mut state = select::State::new(
            &self.bound,
            context,
            Some(if pruned { 0 } else { file.row_count() }),
            true,
        )?;
        let max_chunk_rows = if pruned {
            0
        } else {
            self.consume_scan(
                file,
                context,
                output,
                &mut state,
                &mut splits,
                &mut evidence,
            )?
        };
        Ok((
            state,
            ScanEvidence {
                evidence,
                splits,
                embedded,
                max_chunk_rows,
                source_rows: file.row_count(),
            },
        ))
    }

    #[allow(clippy::too_many_arguments)]
    fn certify_scan(
        &self,
        context: &NativeExecutionContext<'_>,
        scan: ScanEvidence,
        rows: usize,
        pre_limit: usize,
        columns: &[String],
        usage: report::StateUsage,
    ) -> Result<ExecutedVortexUnary> {
        let ScanEvidence {
            mut evidence,
            splits,
            embedded,
            max_chunk_rows,
            source_rows,
        } = scan;
        context.check_cancelled()?;
        let source = shardloom_core::UniversalInputSource::from_dataset_uri(
            self.bound
                .request
                .source_uri
                .clone()
                .ok_or_else(|| failed("source URI is absent"))?,
        )?;
        let prepared_report =
            super::plan_vortex_reader_generated_prepared_batch_envelopes(&source, &splits.values);
        let (reader_splits, lease) = splits.into_parts();
        evidence.payload.push(lease)?;
        let scan = LocalVortexScan {
            source_row_count: source_rows,
            result_row_count: rows,
            pre_limit_result_row_count: pre_limit,
            arrays_read_count: reader_splits.len(),
            reader_splits,
            reader_generated_prepared_batch_report: prepared_report,
            control_plane_micros: 0,
            evidence_collection_micros: 0,
            max_chunk_rows,
            resource_envelope: self.policy.resource_envelope(),
            max_parallelism_requested: self.policy.max_parallelism,
            scan_concurrency_per_worker: 1,
            projected_columns: if self.bound.request.kind
                == VortexQueryPrimitiveKind::DuplicateMaskRows
            {
                self.bound.columns.clone()
            } else {
                columns.to_vec()
            },
            filter_pushdown_applied: self.plan.filter.is_some(),
            projection_pushdown_applied: self.plan.projection.is_some(),
            residual_predicate_materialization: super::ResidualPredicateMaterialization::from_flags(
                self.bound.predicate.is_some(),
                self.bound.predicate.is_some() && max_chunk_rows > 0,
            ),
            source_order_limit: self.bound.request.source_order_limit,
            embedded_layout: embedded,
            embedded_derived_column_rewrites: self.plan.embedded_derived_column_rewrites.clone(),
        };
        let report = self.execution_report(&scan, usage)?;
        let native_io_certificate =
            super::local_primitive_native_io_certificate(&self.bound.request, &report)?;
        if report.has_errors() || !native_io_certificate.is_certified() {
            return Err(failed("native execution was not certified"));
        }
        Ok(ExecutedVortexUnary {
            report,
            native_io_certificate,
            runtime: self.snapshot(),
            _evidence: evidence,
        })
    }

    fn push_scan_chunk(
        &self,
        context: &NativeExecutionContext<'_>,
        uri: &shardloom_core::DatasetUri,
        meta: ScanChunkMeta,
        splits: &mut ReservedVec<super::VortexReaderBackedSplitEvidence>,
        evidence: &mut EvidenceOwners,
    ) -> Result<()> {
        evidence.reserve_chunk(context, self.bound.columns.len(), uri.as_str().len())?;
        splits.reserve_one()?;
        splits
            .values
            .push(super::VortexReaderBackedSplitEvidence::local_scan_chunk(
                uri.clone(),
                splits.values.len(),
                meta.rows,
                meta.dtype,
                meta.encoding,
                meta.nchildren,
                meta.nbuffers,
            )?);
        Ok(())
    }

    fn consume_scan(
        &self,
        file: &vortex::file::VortexFile,
        context: &NativeExecutionContext<'_>,
        output: &mut UnaryOutput<'_, '_>,
        state: &mut select::State,
        splits: &mut ReservedVec<super::VortexReaderBackedSplitEvidence>,
        evidence: &mut EvidenceOwners,
    ) -> Result<usize> {
        use vortex::layout::scan::split_by::SplitBy;
        let mut scan = file
            .scan()
            .map_err(vortex_error)?
            .with_ordered(true)
            .with_split_by(SplitBy::RowCount(8192))
            .with_concurrency(1);
        if let Some(filter) = &self.plan.filter {
            scan = scan.with_filter(super::bind_vortex_scan_expr(file, filter)?);
        }
        if let Some(projection) = &self.plan.projection {
            scan = scan.with_projection(super::bind_vortex_scan_expr(file, projection)?);
        }
        if self.bound.request.kind == VortexQueryPrimitiveKind::TailRows {
            let limit = self
                .bound
                .request
                .source_order_limit
                .ok_or_else(|| failed("tail limit is absent"))? as u64;
            scan = scan.with_row_range(file.row_count().saturating_sub(limit)..file.row_count());
        }
        let uri = self
            .bound
            .request
            .source_uri
            .as_ref()
            .ok_or_else(|| failed("source URI is absent"))?;
        if context.provider_background_workers() == 0
            && self.policy.resource_envelope.max_parallelism >= 2
            && shardloom_exec::compute_pool::bounded_cpu_parallelism(
                self.policy.resource_envelope.max_parallelism,
            ) >= 2
            && self.bound.predicate.is_none()
            && matches!(
                self.bound.request.kind,
                VortexQueryPrimitiveKind::DistinctRows
                    | VortexQueryPrimitiveKind::DropDuplicateRows
            )
        {
            return super::parallel_distinct_rows::run_prepared_unary(
                scan,
                &self.bound.columns,
                &self.bound.key_indices,
                &self.policy,
                context,
                |extracted| {
                    self.push_scan_chunk(
                        context,
                        uri,
                        ScanChunkMeta {
                            rows: extracted.rows,
                            dtype: extracted.dtype,
                            encoding: extracted.encoding,
                            nchildren: extracted.nchildren,
                            nbuffers: extracted.nbuffers,
                        },
                        splits,
                        evidence,
                    )?;
                    let mut batch = extracted.batch;
                    state.consume_precomputed_keys(
                        &self.bound,
                        &mut batch,
                        extracted.rows,
                        extracted.keys,
                        context,
                        output,
                    )
                },
            );
        }
        let mut max_chunk_rows = 0;
        for chunk in scan
            .into_array_iter(context.runtime())
            .map_err(vortex_error)?
        {
            context.check_cancelled()?;
            let chunk = chunk.map_err(vortex_error)?;
            self.push_scan_chunk(
                context,
                uri,
                ScanChunkMeta {
                    rows: chunk.len(),
                    dtype: chunk.dtype().to_string(),
                    encoding: chunk.encoding_id().to_string(),
                    nchildren: chunk.nchildren(),
                    nbuffers: chunk.nbuffers(),
                },
                splits,
                evidence,
            )?;
            max_chunk_rows = max_chunk_rows.max(chunk.len());
            let mut batch = NativeBatch::new(&chunk, &self.bound.columns, context)?;
            if state.consume(&self.bound, &mut batch, chunk.len(), context, output)? {
                break;
            }
        }
        Ok(max_chunk_rows)
    }
}

struct ScanChunkMeta {
    rows: usize,
    dtype: String,
    encoding: String,
    nchildren: usize,
    nbuffers: usize,
}

struct ScanEvidence {
    evidence: EvidenceOwners,
    splits: ReservedVec<super::VortexReaderBackedSplitEvidence>,
    embedded: super::VortexLocalPrimitiveEmbeddedLayoutReport,
    max_chunk_rows: usize,
    source_rows: u64,
}

struct EvidenceOwners {
    payload: ReservedVec<MemoryLease>,
    _base: MemoryLease,
}
impl EvidenceOwners {
    fn new(context: &NativeExecutionContext<'_>, columns: usize) -> Result<Self> {
        Ok(Self {
            payload: ReservedVec::new(context.memory())?,
            _base: context.memory().reserve(65_536 + columns as u64 * 4096)?,
        })
    }
    fn reserve_chunk(
        &mut self,
        context: &NativeExecutionContext<'_>,
        columns: usize,
        uri: usize,
    ) -> Result<()> {
        self.payload.reserve_one()?;
        self.payload.values.push(
            context
                .memory()
                .reserve(4096 + columns as u64 * 1024 + uri as u64 * 16)?,
        );
        Ok(())
    }
}

struct UnaryOutput<'schema, 'consumer> {
    columns: &'schema [String],
    rows: usize,
    payload: Option<super::completed_result::CompletedRows<'consumer>>,
}
impl<'schema> UnaryOutput<'schema, '_> {
    fn discard(columns: &'schema [String]) -> Self {
        Self {
            columns,
            rows: 0,
            payload: None,
        }
    }
    fn emit<'a>(
        &mut self,
        rows: usize,
        value: impl FnMut(usize, usize) -> Result<Value<'a>>,
    ) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        if let Some(payload) = &mut self.payload {
            payload.push_values(self.columns, rows, value)?;
        }
        self.rows = self
            .rows
            .checked_add(rows)
            .ok_or_else(|| failed("result row count overflow"))?;
        Ok(())
    }
    fn emit_native(
        &mut self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        build: impl FnOnce() -> Result<ArrayRef>,
    ) -> Result<()> {
        if rows == 0 {
            return Ok(());
        }
        if let Some(payload) = &mut self.payload {
            let array = build()?;
            if array.len() != rows {
                return Err(failed("native emission changed its row count"));
            }
            payload.push_native(array, context)?;
        }
        self.rows = self
            .rows
            .checked_add(rows)
            .ok_or_else(|| failed("result row count overflow"))?;
        Ok(())
    }
    fn emit_selected(
        &mut self,
        plan: &BoundUnary,
        batch: &mut NativeBatch,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        row: impl Fn(usize) -> usize,
    ) -> Result<()> {
        if plan
            .fields
            .iter()
            .any(|(_, dtype)| super::native_payload::is_nested(dtype))
        {
            self.emit_native(rows, context, || {
                batch.selected(&plan.fields, &plan.output_indices, rows, context, row)
            })
        } else {
            self.emit(rows, |index, column| {
                batch.value(plan.output_indices[column], row(index))
            })
        }
    }

    fn emit_retained<'a>(
        &mut self,
        fields: &[(String, DType)],
        rows: usize,
        context: &NativeExecutionContext<'_>,
        row: impl Fn(usize) -> Result<&'a values::OwnedRow>,
        column: impl Fn(usize) -> usize,
    ) -> Result<()> {
        if fields
            .iter()
            .any(|(_, dtype)| super::native_payload::is_nested(dtype))
        {
            self.emit_native(rows, context, || {
                values::retained_batch(fields, rows, context, row, column)
            })
        } else {
            self.emit(rows, |index, field| {
                values::borrowed(row(index)?.scalar(column(field))?)
            })
        }
    }
    fn finish(&mut self, context: &NativeExecutionContext<'_>) -> Result<()> {
        if let Some(payload) = &mut self.payload {
            if self.rows == 0 {
                payload.push_empty_native(self.columns, context)?;
            }
            payload.finish_stream()?;
        }
        Ok(())
    }
}

#[cfg(feature = "vortex-write")]
#[path = "local_primitive_unary_writer.rs"]
mod writer;

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_unary_tests.rs"]
mod tests;
