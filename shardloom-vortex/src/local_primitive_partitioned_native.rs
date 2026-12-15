//! Native consumers for the existing complete partitioned aggregate/sort kernels.
//! Collection, streaming and writers share selection, ordering and finalization.

use super::{
    Result, ShardLoomError, VortexLocalPrimitiveExecutionPolicy,
    VortexLocalPrimitiveExecutionReport, VortexQueryPrimitiveKind as Kind,
    VortexQueryPrimitiveRequest, completed_result,
};
use crate::resident_session::{
    NativeExecutionContext, OwnedVortexResultBatch, PreparedVortexSource, ResidentSessionSnapshot,
    ResidentVortexSession,
};
use shardloom_core::{DatasetUri, NativeIoCertificate};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::MemoryLease};
use vortex::array::{ArrayRef, dtype::DType};

/// Evidence from the same native producer that delivered every result batch.
pub struct ExecutedVortexPartitioned {
    pub report: VortexLocalPrimitiveExecutionReport,
    pub native_io_certificate: NativeIoCertificate,
    pub runtime: ResidentSessionSnapshot,
    file_scan_metadata: Option<MemoryLease>,
    #[cfg(feature = "vortex-write")]
    sort_pre_limit_rows: Option<u64>,
}

/// Complete native values with the original shared resource owner.
pub struct ExecutedOwnedVortexPartitioned {
    pub execution: ExecutedVortexPartitioned,
    pub result: OwnedVortexResultBatch,
}

/// A borrowed declaration over retained, generation-bound native sources.
/// This handle owns only temporary control metadata, never query state or rows.
pub struct PartitionedNativeOperation<'a> {
    request: &'a VortexQueryPrimitiveRequest,
    bindings: Vec<PreparedVortexSource>,
    inputs: BoundInputs,
    session: ResidentVortexSession,
    policy: VortexLocalPrimitiveExecutionPolicy,
}

impl<'a> PartitionedNativeOperation<'a> {
    /// Validate the same partitioned provider contract before output construction.
    /// # Errors
    /// Rejects invalid grants, changed files, incompatible schemas and requests
    /// outside the existing aggregate/sort provider, including partitioned spill.
    pub fn new(
        request: &'a VortexQueryPrimitiveRequest,
        policy: VortexLocalPrimitiveExecutionPolicy,
        uris: &[DatasetUri],
        sources: &[PreparedVortexSource],
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        cancellation.check()?;
        let first = sources
            .first()
            .ok_or_else(|| failed("sources are absent"))?;
        if sources.len() != uris.len() {
            return Err(failed("source declarations and retained owners differ"));
        }
        let (session, first) =
            super::prepared_dispatch::bind_source(first.clone(), request, Some(policy))?;
        let metadata = session.reserve_input_scratch(metadata_bytes(
            request,
            uris.iter(),
            first.dtype(),
            (session.memory(), cancellation).into(),
        )?)?;
        match request.kind {
            Kind::SimpleAggregate => {
                super::prepared_aggregate::canonical(request)?;
                if super::required_simple_aggregate(request)?.spill.is_some() {
                    return Err(failed(
                        "native aggregate spill is not admitted for partitioned sources",
                    ));
                }
            }
            Kind::SortRows => {
                if super::required_sort_rows(request)?.spill.is_some() {
                    return Err(failed(
                        "native sort spill is not admitted for partitioned sources",
                    ));
                }
                if request.source_order_limit.is_none_or(|limit| limit == 0) {
                    return Err(failed("partitioned sort requires a positive output limit"));
                }
            }
            _ => return Err(failed("requires an aggregate or sort declaration")),
        }
        let paths = super::partitioned_local_vortex_source_paths(uris, request.kind)?;
        // A different logical name for the first partition must remain
        // validated as well as the URI on the request. The trailing binding
        // participates in generation and sink checks only, never in the scan.
        let extra_name = request.source_uri.as_ref() != uris.first();
        let mut bound = Vec::with_capacity(paths.len() + usize::from(extra_name));
        let mut names = Vec::with_capacity(paths.len());
        for (index, (path, source)) in paths.into_iter().zip(sources).enumerate() {
            cancellation.check()?;
            if !source.same_session_owner(&session) {
                return Err(failed("partition belongs to a different session"));
            }
            if source.dtype() != first.dtype() {
                return Err(failed(
                    "native result partitions require matching source schemas",
                ));
            }
            if index == 0 && !extra_name {
                bound.push(first.clone());
            } else {
                let absolute = std::path::absolute(&path.path).map_err(super::vortex_error)?;
                bound.push(source.clone().bind_loaded_path(&absolute, cancellation)?);
            }
            names.push(path.uri);
        }
        let inputs = BoundInputs {
            fields: BoundInputs::fields(request, first.dtype())?,
            uris: names,
            _metadata: metadata,
        };
        if extra_name {
            bound.push(first);
        }
        Ok(Self {
            request,
            bindings: bound,
            inputs,
            session,
            policy,
        })
    }

    /// Deliver complete batches under one shared admission and source-generation
    /// scope. Successful return certifies final validation after the consumer.
    /// # Errors
    /// Propagates cancellation, pressure, changed sources and consumer failures.
    pub fn for_each_batch(
        &self,
        cancellation: &CancellationToken,
        mut consume: impl FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<ExecutedVortexPartitioned> {
        let mut execution =
            self.session
                .with_sources_execution(&self.bindings, cancellation, |context| {
                    context.enable_fsst_matcher_reuse();
                    let mut execution =
                        self.consume(context, super::result_batch::VISITOR_ROWS, &mut |array| {
                            consume(array, context)
                        })?;
                    execution.file_scan_metadata =
                        context.finish_file_certificate(&mut execution.native_io_certificate)?;
                    Ok(execution)
                })?;
        cancellation.check()?;
        execution.runtime = self.session.snapshot();
        Ok(execution)
    }

    /// Retain the complete native result without a JSON or row-count ceiling.
    /// # Errors
    /// Propagates provider, allocation, source-generation and cancellation errors.
    pub fn execute_native_result(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<ExecutedOwnedVortexPartitioned> {
        cancellation.check()?;
        let mut arrays = super::native_capacity::ReservedVec::new(self.session.memory())?;
        let mut execution = self.for_each_batch(cancellation, |array, context| {
            context.check_cancelled()?;
            arrays.push(array)
        })?;
        let (arrays, ownership) = arrays.into_parts();
        let result = self.session.own_completed_arrays(arrays, ownership)?;
        cancellation.check()?;
        execution.runtime = self.session.snapshot();
        Ok(ExecutedOwnedVortexPartitioned { execution, result })
    }

    fn sources(&self) -> &[PreparedVortexSource] {
        &self.bindings[..self.inputs.uris.len()]
    }

    fn consume(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<ExecutedVortexPartitioned> {
        self.inputs.consume(
            self.request,
            self.policy,
            self.sources(),
            context,
            batch_rows,
            consume,
        )
    }

    /// Publish through the ordinary native writer with the same bounded producer.
    /// Source alias checks cover every participating file before staging begins.
    /// # Errors
    /// Propagates native execution, unsupported format, cancellation, resource
    /// pressure and atomic publication errors. Failed staging is cleaned up.
    #[cfg(feature = "vortex-write")]
    pub fn write_controlled(
        &self,
        path: &std::path::Path,
        format: super::VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
        cancellation: &CancellationToken,
    ) -> Result<super::VortexLocalPrimitiveRowExportReport> {
        cancellation.check()?;
        let rows = self.sources().iter().try_fold(0_u64, |rows, source| {
            rows.checked_add(source.file().row_count())
                .ok_or_else(|| failed("source row count overflow"))
        })?;
        let upper_rows = if self
            .request
            .simple_aggregate
            .as_ref()
            .is_some_and(|aggregate| {
                aggregate.group_by.is_empty() && aggregate.group_expressions.is_empty()
            }) {
            1
        } else {
            rows
        };
        let plan = super::native_sink::NativeSinkPlan::produced_sources(
            self.session.clone(),
            DType::struct_(
                self.inputs.fields.clone(),
                vortex::array::dtype::Nullability::NonNullable,
            ),
            upper_rows,
            None,
            self.bindings.clone(),
        )?;
        let mut executed = None;
        let mut producer =
            |context: &NativeExecutionContext<'_>,
             batch_rows,
             consume: &mut dyn FnMut(ArrayRef) -> Result<bool>| {
                // Every sink invokes its producer within the same source
                // admission, covering the last batch through publication.
                executed = Some(self.consume(context, batch_rows, &mut |array| {
                    if !consume(array)? {
                        return Err(failed("result consumer stopped before completion"));
                    }
                    Ok(())
                })?);
                Ok(())
            };
        let mut report = completed_result::write_stream(
            plan,
            self.request,
            path,
            format,
            overwrite,
            self.policy,
            &mut producer,
            cancellation,
        )?;
        let execution = executed.ok_or_else(|| failed("result producer did not complete"))?;
        if let Some(rows) = execution.sort_pre_limit_rows {
            report.pre_limit_result_row_count = rows;
            if let Some(evidence) = &mut report.evidence.native_array_sink {
                evidence.pre_limit_result_row_count = rows;
            }
        } else {
            super::prepared_aggregate::annotate_output_count(&mut report, self.request);
        }
        let execution = execution.report;
        report.rows_scanned = execution.rows_scanned;
        report.arrays_read_count = execution.arrays_read_count;
        report.max_chunk_rows = execution.max_chunk_rows;
        report.state_budget = execution.state_budget;
        report.physical_policy = execution.physical_policy;
        report.source_order_limit_requested = execution.source_order_limit_requested;
        report.evidence.upstream_scan_called = execution.upstream_scan_called;
        report.evidence.side_effects.data_read |= execution.data_read;
        report.evidence.side_effects.data_decoded |= execution.data_decoded;
        report.evidence.side_effects.data_materialized |= execution.data_materialized;
        report.evidence.side_effects.row_read |= execution.row_read;
        report.evidence.pushdown = super::VortexLocalPrimitiveRowExportPushdownEvidence {
            filter_pushdown_applied: execution.filter_pushdown_applied,
            projection_pushdown_applied: execution.projection_pushdown_applied,
            source_order_limit_applied: execution.source_order_limit_applied,
        };
        Ok(report)
    }
}

/// Shared file demand for prepared declarations and complete relational
/// operators. The caller already owns the checked sources and execution grant.
pub(super) struct BoundInputs {
    uris: Vec<DatasetUri>,
    fields: Vec<(String, DType)>,
    _metadata: MemoryLease,
}

impl BoundInputs {
    pub(super) fn try_bind(
        request: &VortexQueryPrimitiveRequest,
        uris: &[&DatasetUri],
        dtype: &DType,
        scope: crate::native_payload_schema::Scope<'_>,
    ) -> Result<Option<Self>> {
        scope.check_cancelled()?;
        let bytes = metadata_bytes(request, uris.iter().copied(), dtype, scope)?;
        let Some(metadata) = scope.memory().try_reserve(bytes)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            uris: uris.iter().copied().cloned().collect(),
            fields: Self::fields(request, dtype)?,
            _metadata: metadata,
        }))
    }

    fn fields(
        request: &VortexQueryPrimitiveRequest,
        dtype: &DType,
    ) -> Result<Vec<(String, DType)>> {
        if request.kind == Kind::SimpleAggregate {
            return completed_result::aggregate_stream_fields(request, dtype);
        }
        super::projected_column_names(dtype, &request.projection, request.kind)?
            .into_iter()
            .map(|name| {
                let dtype = completed_result::source_field(dtype, &name)?;
                Ok((name, dtype))
            })
            .collect()
    }

    pub(super) fn consume(
        &self,
        request: &VortexQueryPrimitiveRequest,
        policy: VortexLocalPrimitiveExecutionPolicy,
        sources: &[PreparedVortexSource],
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<ExecutedVortexPartitioned> {
        context.check_cancelled()?;
        if sources.is_empty() || sources.len() != self.uris.len() {
            return Err(failed("source declarations and retained owners differ"));
        }
        let session = sources[0].retained_session();
        let (policy, physical) = policy.with_physical_policy_for_request(request);
        let (report, sort_pre_limit_rows) = if request.kind == Kind::SimpleAggregate {
            let mut output = super::aggregate_owned::AggregateOutput::General(
                completed_result::CompletedRows::streaming(
                    self.fields.clone(),
                    context.memory(),
                    batch_rows,
                    context.cancellation().clone(),
                    consume,
                )?,
            );
            let scan = super::aggregate_partitions::read_held(
                sources,
                super::aggregate_partitions::Demand::Partitions(&self.uris),
                request,
                policy,
                context,
                &mut output,
            )?;
            (super::simple_aggregate_report(request, &scan)?, None)
        } else {
            let mut output = completed_result::CompletedRows::streaming_native(
                self.fields.clone(),
                context.memory(),
                batch_rows,
                context.cancellation().clone(),
                context.float_policy(),
                consume,
            )?;
            let scan = session.with_partition_file_views(sources, context, |views| {
                let inputs = self
                    .uris
                    .iter()
                    .zip(views)
                    .map(|(uri, &view)| super::partition_file::Input::Held(uri, view));
                super::sort_input::partitioned(
                    inputs,
                    request,
                    policy,
                    Some(context),
                    Some(&mut output),
                )
            })?;
            let rows = super::usize_to_u64(scan.scan.pre_limit_result_row_count)?;
            (super::sort_rows_report(request, &scan)?, Some(rows))
        };
        context.check_cancelled()?;
        let report =
            super::partitioned_report(report, self.uris.len())?.with_physical_policy(physical);
        let native_io_certificate = super::local_primitive_native_io_certificate(request, &report)?;
        if report.has_errors() || !native_io_certificate.is_certified() {
            return Err(failed(
                "execution did not produce a certified native report",
            ));
        }
        #[cfg(not(feature = "vortex-write"))]
        let _ = sort_pre_limit_rows;
        Ok(ExecutedVortexPartitioned {
            report,
            native_io_certificate,
            runtime: session.snapshot(),
            file_scan_metadata: None,
            #[cfg(feature = "vortex-write")]
            sort_pre_limit_rows,
        })
    }
}

fn metadata_bytes<'a>(
    request: &VortexQueryPrimitiveRequest,
    uris: impl Iterator<Item = &'a DatasetUri>,
    dtype: &DType,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<u64> {
    struct Count(u64);
    impl std::fmt::Write for Count {
        fn write_str(&mut self, value: &str) -> std::fmt::Result {
            self.0 = self
                .0
                .checked_add(value.len() as u64)
                .ok_or(std::fmt::Error)?;
            Ok(())
        }
    }
    let mut count = Count(0);
    std::fmt::write(&mut count, format_args!("{request:?}"))
        .map_err(|_| failed("request metadata size overflow"))?;
    let mut bytes = count
        .0
        .checked_mul(8)
        .and_then(|bytes| bytes.checked_add(4096))
        .ok_or_else(|| failed("metadata size overflow"))?;
    for uri in uris {
        bytes = bytes
            .checked_add(
                (uri.as_str().len() as u64)
                    .saturating_mul(4)
                    .saturating_add(512),
            )
            .ok_or_else(|| failed("source metadata size overflow"))?;
    }
    bytes
        .checked_add(super::native_payload::metadata_bytes(dtype, scope)?.saturating_mul(4))
        .ok_or_else(|| failed("schema metadata size overflow"))
}

fn failed(message: &str) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native partitioned result: {message}; no fallback execution was attempted"
    ))
}
