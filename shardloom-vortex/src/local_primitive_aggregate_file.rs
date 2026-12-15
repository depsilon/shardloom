//! File scans borrow the caller's request. Ordinary execution drops this
//! binding after use. Prepared calls retain it across fresh executions.
use super::super::{aggregate_owned, aggregate_scan_source, native_file_scan_evidence};
use super::{
    AggregateBinding, LocalVortexAggregateScan, NativeExecutionContext, PreparedVortexSource,
    ResidentVortexSession, Result, VortexQueryPrimitiveRequest, annotate_restored_provider_drivers,
    read_lowered_vortex_simple_aggregate_scan_with_pool,
};
use shardloom_core::DatasetUri;

impl AggregateBinding {
    #[allow(clippy::too_many_lines)] // One output/context borrow across retry and driver selection.
    pub(super) fn read_file(
        &self,
        uri: &DatasetUri,
        request: &VortexQueryPrimitiveRequest,
        source: &PreparedVortexSource,
        resident: &ResidentVortexSession,
        mut output: Option<&mut aggregate_owned::AggregateOutput>,
        context: Option<&NativeExecutionContext<'_>>,
    ) -> Result<LocalVortexAggregateScan> {
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &self.spill {
            return spill.read(self, uri, request, source, resident, output, context);
        }
        let memory = self.worker_pool.then(|| resident.memory());
        let shared_pool = if self.worker_pool {
            resident.shared_compute_pool(self.policy.resource_envelope.max_parallelism)?
        } else {
            None
        };
        let mut scan =
            |file: &vortex::file::VortexFile,
             session: &vortex::session::VortexSession,
             runtime: &vortex::io::runtime::current::CurrentThreadRuntime,
             retry: Option<&mut dyn FnMut(&vortex::error::VortexError) -> bool>| {
                let evidence = context.and_then(|context| {
                    aggregate_scan_source::FileEvidence::prepared(source, context)
                });
                let input =
                    aggregate_scan_source::AggregateScanSource::held(file, evidence.as_ref());
                let result = read_lowered_vortex_simple_aggregate_scan_with_pool(
                    uri,
                    request,
                    self.policy,
                    input,
                    session,
                    runtime,
                    memory,
                    retry,
                    &self.lowering,
                    std::time::Instant::now(),
                    output.as_deref_mut(),
                    context.map(NativeExecutionContext::cancellation),
                    shared_pool.as_ref(),
                )?;
                if let (Some(evidence), Some(context)) = (evidence, context)
                    && evidence.scan_invocations() == 0
                {
                    self.record_metadata_scan(source, context, &result)?;
                }
                Ok(result)
            };
        if let Some(policy) = self.reuse {
            let execute =
                |file: &vortex::file::VortexFile,
                 session: &vortex::session::VortexSession,
                 runtime: &vortex::io::runtime::current::CurrentThreadRuntime,
                 attempt: &mut crate::resident_session::SegmentReuseAttempt| {
                    let mut retry =
                        |error: &vortex::error::VortexError| attempt.request_uncached_retry(error);
                    scan(file, session, runtime, Some(&mut retry))
                };
            let (mut scan, evidence) = match context {
                Some(context) => source.with_admitted_native_execution_cached_retry_with_drivers(
                    context,
                    policy,
                    self.temporary_provider_drivers,
                    execute,
                ),
                None => source.with_native_execution_cached_retry_with_drivers(
                    policy,
                    self.temporary_provider_drivers,
                    execute,
                ),
            }?;
            scan.restored_provider_background_workers = scan
                .restored_provider_background_workers
                .max(evidence.provider_background_workers);
            scan.annotate_segment_reuse(evidence)?;
            return Ok(scan);
        }
        if self.temporary_provider_drivers {
            let execute =
                |file: &vortex::file::VortexFile,
                 session: &vortex::session::VortexSession,
                 runtime: &vortex::io::runtime::current::CurrentThreadRuntime| {
                    scan(file, session, runtime, None)
                };
            let (mut scan, drivers) = match context {
                Some(context) => {
                    source.with_admitted_native_execution_temporary_drivers(context, execute)
                }
                None => source.with_native_execution_temporary_drivers(execute),
            }?;
            annotate_restored_provider_drivers(&mut scan, drivers)?;
            return Ok(scan);
        }
        let mut execute =
            |file: &vortex::file::VortexFile,
             session: &vortex::session::VortexSession,
             runtime: &vortex::io::runtime::current::CurrentThreadRuntime| {
                scan(file, session, runtime, None)
            };
        match context {
            Some(context) => source.with_admitted_native_execution(context, |file, context| {
                execute(file, context.native_session(), context.runtime())
            }),
            None => source.with_native_execution(execute),
        }
    }

    /// Footer/pruning completion has no provider iterator. Every data pass
    /// records its own actual bound contract instead of using this metadata path.
    pub(super) fn record_metadata_scan(
        &self,
        source: &PreparedVortexSource,
        context: &NativeExecutionContext<'_>,
        result: &LocalVortexAggregateScan,
    ) -> Result<()> {
        let mut observation = native_file_scan_evidence::Observation::plan(
            source,
            &self.lowering.plan,
            shardloom_core::native_file_scan::NativeFileScanRoute::Aggregate,
            context,
        )?;
        observation.residual(self.lowering.plan.residual_predicate.as_ref())?;
        observation.aggregate(source, context, result, 0)
    }
}
