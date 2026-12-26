//! Shared single-source scan loop over one resident native file generation.
//!
//! `CountWhere`/filter/project execution uses the resident allocator and
//! generation gate without changing projection, predicate, or result semantics.
//! Immediate and retained requests share a physical binding, footer check,
//! provider driver grant and scan. Only the prepared request retains the
//! binding across calls. Every invocation evaluates its own input.

#[cfg(test)]
use super::ResidualPredicateMaterialization;
pub(super) use super::scan_report::Binding;
use super::{
    DatasetUri, Instant, LocalVortexScan, LocalVortexScanPlan, Result, ShardLoomError,
    VortexLocalPrimitiveExecutionPolicy, VortexQueryPrimitiveKind, scan_report,
};
use crate::resident_session::{
    NativeExecutionContext, PreparedVortexSource, ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;

/// Preserve the existing planner callback and reports while owning the source,
/// provider drivers, and native allocator for the complete operation.
pub(super) fn read(
    source_uri: &DatasetUri,
    path: &std::path::Path,
    primitive_kind: VortexQueryPrimitiveKind,
    policy: VortexLocalPrimitiveExecutionPolicy,
    configure: impl FnOnce(&vortex::array::dtype::DType) -> Result<LocalVortexScanPlan>,
) -> Result<LocalVortexScan> {
    let preparation_started = Instant::now();
    let resident = ResidentVortexSession::for_provider(
        policy.resource_envelope.memory_budget_bytes,
        policy.resource_envelope.max_parallelism,
    )?;
    let source = resident.prepare_file(path)?;
    let preparation_micros = preparation_started.elapsed().as_micros();
    let mut scan = read_prepared(source_uri, &source, primitive_kind, policy, configure)?;
    scan.control_plane_micros = scan.control_plane_micros.saturating_add(preparation_micros);
    Ok(scan)
}

/// Execute against the caller-retained file and allocator. Only this call's
/// planning/control work is timed here; opening the source belongs to its owner.
/// The source generation is checked before and after actual execution, including
/// a metadata-pruned result. A source with a wider resource grant is rejected.
/// The caller supplies the admitted URI associated with this retained source;
/// it identifies reader evidence and is never reopened by this function.
pub(super) fn read_prepared(
    source_uri: &DatasetUri,
    source: &PreparedVortexSource,
    primitive_kind: VortexQueryPrimitiveKind,
    policy: VortexLocalPrimitiveExecutionPolicy,
    configure: impl FnOnce(&vortex::array::dtype::DType) -> Result<LocalVortexScanPlan>,
) -> Result<LocalVortexScan> {
    read_prepared_controlled(
        source_uri,
        source,
        primitive_kind,
        policy,
        &CancellationToken::default(),
        configure,
    )
    .map(|(scan, _)| scan)
}

/// Execute against a caller-retained source with its operation cancellation token.
/// The source generation, provider I/O drain, and execution admission remain owned
/// by the source's existing resident session.
///
/// # Errors
/// Rejects cancellation, resource-policy disagreement, source mutation, and native
/// provider failures without reopening the source or changing scan semantics.
pub(super) fn read_prepared_controlled(
    source_uri: &DatasetUri,
    source: &PreparedVortexSource,
    primitive_kind: VortexQueryPrimitiveKind,
    policy: VortexLocalPrimitiveExecutionPolicy,
    cancellation: &CancellationToken,
    configure: impl FnOnce(&vortex::array::dtype::DType) -> Result<LocalVortexScanPlan>,
) -> Result<(LocalVortexScan, usize)> {
    cancellation.check()?;
    source.retained_session().with_sources_execution(
        std::slice::from_ref(source),
        cancellation,
        |context| {
            read_prepared_in_context(source_uri, source, primitive_kind, policy, context, || {
                Binding::new(source.file(), configure(source.dtype())?, context.into())
            })
        },
    )
}

impl Binding {
    fn observe(
        &self,
        file: &vortex::file::VortexFile,
        kind: VortexQueryPrimitiveKind,
        context: &NativeExecutionContext<'_>,
    ) -> Result<super::native_file_scan_evidence::Observation> {
        use shardloom_core::native_file_scan::NativeFileScanRoute;
        let route = match kind {
            VortexQueryPrimitiveKind::CountWhere => NativeFileScanRoute::CountWhere,
            _ => NativeFileScanRoute::Projection,
        };
        super::native_file_scan_evidence::Observation::file_bound_plan(
            file,
            &self.plan,
            &self.expressions,
            route,
            context,
        )
    }
}

/// Reuse the complete operation's grant for the same scan, pruning and evidence.
pub(super) fn read_prepared_in_context<B: std::borrow::Borrow<Binding>>(
    source_uri: &DatasetUri,
    source: &PreparedVortexSource,
    primitive_kind: VortexQueryPrimitiveKind,
    mut policy: VortexLocalPrimitiveExecutionPolicy,
    context: &NativeExecutionContext<'_>,
    configure: impl FnOnce() -> Result<B>,
) -> Result<(LocalVortexScan, usize)> {
    let cancellation = context.cancellation();
    cancellation.check()?;
    let preparation_started = Instant::now();
    let (memory_bytes, parallelism) = source.resource_limits();
    if memory_bytes > policy.resource_envelope.memory_budget_bytes
        || parallelism > policy.resource_envelope.max_parallelism
    {
        return Err(ShardLoomError::InvalidOperation(
            "prepared local Vortex source exceeds the scan resource policy; prepare a source within the requested memory and CPU bounds; no fallback execution was attempted".to_string(),
        ));
    }
    // Keep scan task admission and its evidence within the same grant as the
    // held native source, including over-host requests and reused sources.
    policy.max_parallelism = parallelism;
    policy.resource_envelope.max_parallelism = parallelism;
    policy.resource_envelope.scan_concurrency_per_worker = policy
        .resource_envelope
        .scan_concurrency_per_worker
        .min(parallelism);
    let binding = configure()?;
    let binding = binding.borrow();
    let preparation_micros = preparation_started.elapsed().as_micros();
    cancellation.check()?;
    let observation = binding.observe(source.file(), primitive_kind, context)?;
    let started = Instant::now();
    cancellation.check()?;
    let metadata_pruned = binding.exclusion(source.file())?;
    cancellation.check()?;
    let preparation_micros = preparation_micros.saturating_add(started.elapsed().as_micros());
    // This scan owns no other compute pool. Restore drivers only when
    // metadata cannot answer it, within the same source and call grant.
    let session = source.retained_session();
    let execute = |file: &vortex::file::VortexFile| {
        session.with_owned_execution_drivers(context, metadata_pruned != Some(true), || {
            scan_report::Scan::new(
                primitive_kind,
                policy,
                context.into(),
                context.native_session(),
            )
            .single(
                source_uri,
                file,
                binding,
                context.runtime(),
                metadata_pruned,
                preparation_micros,
            )
        })
    };
    let result = if metadata_pruned == Some(true) {
        // A footer exclusion still belongs to this generation. No
        // operation reader or layout slot is needed for the empty result.
        session.with_admitted_sources_execution(std::slice::from_ref(source), context, |_| {
            execute(source.file())
        })?
    } else {
        source.with_admitted_native_execution(context, |file, _| execute(file))?
    };
    observation.complete(
        source,
        context,
        result.0.pre_limit_result_row_count as u64,
        u64::from(metadata_pruned != Some(true)),
        u64::from(metadata_pruned.is_some()),
        u64::from(metadata_pruned == Some(true)),
    )?;
    Ok(result)
}

#[cfg(test)]
#[path = "local_primitive_prepared_scan_tests.rs"]
mod tests;
