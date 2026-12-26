//! File scans borrow the caller's request. Ordinary execution drops this
//! binding after use. Prepared calls retain it across fresh executions.
use super::super::{aggregate_owned, aggregate_scan_source, native_file_scan_evidence};
use super::{
    AggregateBinding, LocalVortexAggregateScan, NativeExecutionContext, PreparedVortexSource,
    Result, VortexLocalPrimitiveExecutionPolicy, VortexQueryPrimitiveRequest,
    read_lowered_vortex_simple_aggregate_scan,
};

impl AggregateBinding {
    pub(super) fn read_file(
        &self,
        request: &VortexQueryPrimitiveRequest,
        source: &PreparedVortexSource,
        mut output: Option<&mut aggregate_owned::AggregateOutput>,
        context: &NativeExecutionContext<'_>,
        policy: VortexLocalPrimitiveExecutionPolicy,
        shared_pool: Option<&std::sync::Arc<shardloom_exec::compute_pool::ComputePool>>,
    ) -> Result<LocalVortexAggregateScan> {
        let uri = request
            .source_uri
            .as_ref()
            .ok_or_else(|| super::failed("prepared source URI is absent"))?;
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &self.spill {
            return spill.read(
                self,
                uri,
                request,
                source,
                output,
                context,
                policy,
                shared_pool,
            );
        }
        let cpu = self.cpu.for_scan(context.memory(), shared_pool);
        let mut scan =
            |file: &vortex::file::VortexFile,
             session: &vortex::session::VortexSession,
             runtime: &vortex::io::runtime::current::CurrentThreadRuntime,
             retry: Option<&mut dyn FnMut(&vortex::error::VortexError) -> bool>| {
                let evidence = aggregate_scan_source::FileEvidence::prepared(source, context);
                let input =
                    aggregate_scan_source::AggregateScanSource::held(file, evidence.as_ref());
                let result = read_lowered_vortex_simple_aggregate_scan(
                    uri,
                    request,
                    policy,
                    input,
                    session,
                    runtime,
                    cpu,
                    retry,
                    &self.lowering,
                    std::time::Instant::now(),
                    output.as_deref_mut(),
                    Some(context.cancellation()),
                )?;
                if let Some(evidence) = evidence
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
            let (mut scan, evidence) = source
                .with_admitted_native_execution_cached_retry_with_drivers(
                    context, policy, false, execute,
                )?;
            scan.restored_provider_background_workers = scan
                .restored_provider_background_workers
                .max(evidence.provider_background_workers);
            scan.annotate_segment_reuse(evidence)?;
            return Ok(scan);
        }
        source.with_admitted_native_execution(context, |file, context| {
            scan(file, context.native_session(), context.runtime(), None)
        })
    }

    /// Footer/pruning completion has no provider iterator. Every data pass
    /// records its own actual bound contract instead of using this metadata path.
    pub(super) fn record_metadata_scan(
        &self,
        source: &PreparedVortexSource,
        context: &NativeExecutionContext<'_>,
        result: &LocalVortexAggregateScan,
    ) -> Result<()> {
        let observation = native_file_scan_evidence::Observation::file_bound_plan(
            source.file(),
            &self.lowering.plan,
            &self.lowering.expressions,
            shardloom_core::native_file_scan::NativeFileScanRoute::Aggregate,
            context,
        )?;
        observation.aggregate(source, context, result, 0)
    }
}
