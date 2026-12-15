//! One source binding for ordinary and prepared spill. Contracts retain
//! field identities only. Every invocation gets new state and a fresh owner.

use super::super::{
    aggregate_owned::AggregateOutput,
    aggregate_scan_runtime::AggregateScanRuntime as _,
    aggregate_scan_source::{AggregateScanSource, FileEvidence},
    exact_distinct_pairs, weighted_count_spill_admission, weighted_count_spill_query,
};
use super::{
    AggregateBinding, LocalVortexAggregateScan, NativeExecutionContext, PreparedVortexSource,
    ResidentVortexSession, Result, VortexQueryPrimitiveRequest, failed,
};
use shardloom_core::DatasetUri;
use shardloom_exec::compute_pool::CancellationToken;
use std::sync::Arc;
use vortex::{
    array::dtype::DType, file::VortexFile, io::runtime::current::CurrentThreadRuntime,
    session::VortexSession,
};

pub(super) fn validate_request(request: &VortexQueryPrimitiveRequest) -> Result<()> {
    if weighted_count_spill_admission::request_admitted(request)
        || exact_distinct_pairs::workers::request_may_be_admitted(request)
    {
        Ok(())
    } else {
        Err(failed(
            "explicit spill requires an admitted native COUNT or exact integer DISTINCT request",
        ))
    }
}

pub(super) enum BoundSpill {
    Count(weighted_count_spill_admission::Contract),
    Distinct(exact_distinct_pairs::spill_query::Contract),
}

impl BoundSpill {
    pub(super) fn bind(
        request: &VortexQueryPrimitiveRequest,
        dtype: &DType,
        envelope: crate::VortexLocalPrimitiveResourceEnvelope,
    ) -> Result<Self> {
        if weighted_count_spill_admission::request_admitted(request) {
            weighted_count_spill_admission::admit(request, dtype).map(Self::Count)
        } else {
            exact_distinct_pairs::spill_query::Contract::bind(request, dtype, envelope)
                .map(Self::Distinct)
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn read(
        &self,
        binding: &AggregateBinding,
        uri: &DatasetUri,
        request: &VortexQueryPrimitiveRequest,
        source: &PreparedVortexSource,
        resident: &ResidentVortexSession,
        output: Option<&mut AggregateOutput>,
        context: Option<&NativeExecutionContext<'_>>,
    ) -> Result<LocalVortexAggregateScan> {
        let cancellation = context.map(NativeExecutionContext::cancellation);
        let mut scan = match self {
            Self::Count(contract) => {
                let shared_pool = if binding.worker_pool {
                    resident
                        .shared_compute_pool(binding.policy.resource_envelope.max_parallelism)?
                } else {
                    None
                };
                binding.run_spill(source, context, |input, session, runtime| {
                    weighted_count_spill_query::execute_with_output_and_pool(
                        uri,
                        request,
                        binding.policy,
                        input,
                        &binding.lowering,
                        contract,
                        session,
                        runtime,
                        resident.memory(),
                        binding.worker_pool,
                        output,
                        cancellation,
                        shared_pool.as_ref(),
                    )
                })?
            }
            Self::Distinct(contract) => {
                binding.run_spill(source, context, |input, session, runtime| {
                    exact_distinct_pairs::spill_query::execute_with_output(
                        uri,
                        request,
                        binding.policy,
                        input,
                        &binding.lowering,
                        contract,
                        session,
                        runtime,
                        resident.memory(),
                        output,
                        cancellation,
                    )
                })?
            }
        };
        binding.lowering.annotate_scan(&mut scan);
        Ok(scan)
    }
}

impl AggregateBinding {
    fn run_spill<T>(
        &self,
        source: &PreparedVortexSource,
        context: Option<&NativeExecutionContext<'_>>,
        execute: impl FnOnce(
            AggregateScanSource<'_>,
            &VortexSession,
            &CurrentThreadRuntime,
        ) -> Result<(LocalVortexAggregateScan, T)>,
    ) -> Result<LocalVortexAggregateScan> {
        let spill = self
            .lowering
            .aggregate
            .spill
            .as_ref()
            .ok_or_else(|| failed("prepared spill policy is absent"))?;
        let cancellation = CancellationToken::from_shared_flag(Arc::clone(&spill.cancellation));
        let run = |file: &VortexFile, context: &NativeExecutionContext<'_>| {
            cancellation.check()?;
            let providers = self
                .temporary_provider_drivers
                .then(|| context.runtime().provider_drivers(context.cpu_lanes()))
                .transpose()?;
            let evidence = FileEvidence::prepared(source, context);
            let input = AggregateScanSource::held(file, evidence.as_ref());
            let result = execute(input, context.native_session(), context.runtime())?;
            let drivers = providers.as_ref().map_or(0, |(_, count)| *count);
            drop(providers);
            cancellation.check()?;
            if evidence
                .as_ref()
                .is_some_and(|evidence| evidence.scan_invocations() == 0)
            {
                self.record_metadata_scan(source, context, &result.0)?;
            }
            Ok((result, drivers))
        };
        let ((mut scan, owner), drivers) = match context {
            Some(context) => source.with_admitted_native_execution(context, run),
            None => source.with_native_execution_controlled(&cancellation, run),
        }?;
        // Retain the operator reservation through the final generation check.
        drop(owner);
        scan.restored_provider_background_workers =
            scan.restored_provider_background_workers.max(drivers);
        Ok(scan)
    }
}
