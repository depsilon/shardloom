//! Existing local writers consume one execution and validate every input source.

use super::super::{VortexLocalPrimitiveRowExportFormat, VortexLocalPrimitiveRowExportReport};
use super::{
    ArrayRef, BATCH_ROWS, CancellationToken, ExecutedVortexRelational, NativeExecutionContext,
    PreparedVortexRelational, Result, VortexQueryPrimitiveRequest, failed, vortex_error,
};
use shardloom_core::{ColumnRef, DatasetUri};

#[cfg(feature = "vortex-write")]
#[path = "local_primitive_relational_writer_fanout.rs"]
mod fanout;
#[cfg(feature = "vortex-write")]
pub use fanout::{VortexRelationalOutputReplay, WrittenVortexRelationalFanout};
#[cfg(feature = "vortex-write")]
#[path = "local_primitive_relational_writer_report.rs"]
mod report_copy;

/// Relational execution proof and its terminal output-adapter proof.
pub struct WrittenVortexRelational {
    pub execution: ExecutedVortexRelational,
    pub output: VortexLocalPrimitiveRowExportReport,
}

#[cfg(feature = "vortex-write")]
impl WrittenVortexRelational {
    /// Primitive frontends expose one complete report, so include the input
    /// execution's effects as well as the terminal adapter's work.
    #[must_use]
    pub fn into_output_report(mut self) -> VortexLocalPrimitiveRowExportReport {
        self.execution.annotate_output(&mut self.output);
        self.output
    }
}

impl ExecutedVortexRelational {
    fn annotate_output(&self, report: &mut VortexLocalPrimitiveRowExportReport) {
        let source = &self.native_io_certificate.side_effects;
        report.record_effects(source);
        report.evidence.upstream_scan_called |= source.data_read;
    }
}

impl PreparedVortexRelational {
    /// Execute one admitted plan and replay its native result to every output
    /// adapter, staging all results before publication. The vector preserves the
    /// original Rust API; its entries carry copies of the same execution report.
    /// # Errors
    /// Propagates query, adapter, destination, generation and publication errors.
    #[cfg(feature = "vortex-write")]
    pub fn write_many(
        &self,
        targets: &[(std::path::PathBuf, VortexLocalPrimitiveRowExportFormat)],
        overwrite: bool,
    ) -> Result<Vec<WrittenVortexRelational>> {
        self.write_many_controlled(targets, overwrite, &CancellationToken::default())
    }

    /// Use one cancellation owner for fanout execution and pre-publication validation.
    /// # Errors
    /// Propagates cancellation and the ordinary fanout/source/adapter failures.
    #[cfg(feature = "vortex-write")]
    pub fn write_many_controlled(
        &self,
        targets: &[(std::path::PathBuf, VortexLocalPrimitiveRowExportFormat)],
        overwrite: bool,
        cancellation: &CancellationToken,
    ) -> Result<Vec<WrittenVortexRelational>> {
        let (written, mut copies) =
            self.write_many_with_completion(targets, overwrite, cancellation, None, |execution| {
                let mut copies = Vec::with_capacity(targets.len().saturating_sub(1));
                for _ in 1..targets.len() {
                    copies.push(execution.duplicate_for_writer()?);
                }
                Ok(copies)
            })?;
        copies.push(written.execution);
        Ok(copies
            .into_iter()
            .zip(written.outputs)
            .map(|(execution, output)| WrittenVortexRelational { execution, output })
            .collect())
    }

    /// Write complete results through an admitted local output adapter.
    /// # Errors
    /// Rejects aliases of either input, unsupported output schemas, resource
    /// denial and changed source generations. Failure never publishes a prefix.
    #[cfg(feature = "vortex-write")]
    pub fn write(
        &self,
        path: &std::path::Path,
        format: VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
    ) -> Result<WrittenVortexRelational> {
        self.write_controlled(path, format, overwrite, &CancellationToken::default())
    }

    /// The supplied cancellation owner covers query execution and publication.
    /// # Errors
    /// Propagates cancellation and every failure described by `write`.
    pub fn write_controlled(
        &self,
        path: &std::path::Path,
        format: VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
        cancellation: &CancellationToken,
    ) -> Result<WrittenVortexRelational> {
        self.write_with_input(path, format, overwrite, cancellation, None)
    }

    pub(super) fn write_with_input(
        &self,
        path: &std::path::Path,
        format: VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
        cancellation: &CancellationToken,
        input: Option<super::batch_input::Provider<'_>>,
    ) -> Result<WrittenVortexRelational> {
        #[cfg(feature = "vortex-write")]
        let cancellation = &super::BoundSpill::token(self.spill.as_ref(), cancellation);
        self.write_one_with_completion(path, format, overwrite, cancellation, input, |_| Ok(()))
            .map(|(written, ())| written)
    }

    /// A direct stream and a one-element fanout share the same commit point.
    /// Keep the file private through I/O drain, report admission and final validation.
    #[allow(clippy::too_many_arguments)]
    fn write_one_with_completion<T>(
        &self,
        path: &std::path::Path,
        format: VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
        cancellation: &CancellationToken,
        input: Option<super::batch_input::Provider<'_>>,
        prepare_reports: impl FnOnce(&ExecutedVortexRelational) -> Result<T>,
    ) -> Result<(WrittenVortexRelational, T)> {
        let sampling = self.begin_sampling_call()?;
        self.validate_batch_provider(input.is_some())?;
        let (mut execution, pending) =
            self.session
                .with_sources_execution(&self.sources, cancellation, |context| {
                    self.with_bound_root(context, input, |root, metrics| {
                        // This request describes only the terminal adapter's projection of the
                        // completed native columns. The relational tree has its own certificate.
                        let (_declaration_metadata, request) =
                            self.writer_request(root, context)?;
                        let plan = self.writer_plan(root)?;
                        // A dynamic plan has its final type only inside this bound
                        // scope. Admit the receipt before opening the destination.
                        let schema = std::sync::Arc::new(
                            super::super::collect::serialize_result_schema(&plan.dtype, context)?,
                        );
                        let producer_rows = plan.relational_batch_limit(format, BATCH_ROWS);
                        let mut execution = None;
                        let mut producer =
            |context: &NativeExecutionContext<'_>,
             batch_rows: usize,
             consume: &mut dyn FnMut(ArrayRef) -> Result<bool>| {
                if execution.is_some() {
                    return Err(failed("relational producer was invoked twice"));
                }
                execution = Some(self.session.with_admitted_sources_execution(
                    &self.sources,
                    context,
                    |context| {
                        let mut submitted = 0u64;
                        let completed = self.consume_bound(
                            root,
                            context,
                            metrics,
                            batch_rows.min(producer_rows),
                            &mut |array| {
                                submitted = submitted
                                    .checked_add(array.len() as u64)
                                    .ok_or_else(|| failed("submitted row count overflow"))?;
                                if !consume(array)? {
                                    return Err(failed(
                                        "relational result consumer stopped before completion",
                                    ));
                                }
                                Ok(())
                            },
                        )?;
                        if completed.output_rows != submitted {
                            return Err(failed("native producer and consumer row counts disagree"));
                        }
                        let arrays_read =
                            usize::try_from(completed.scan_batches).map_err(vortex_error)?;
                        Ok((completed, arrays_read))
                    },
                )?);
                Ok(())
            };
                        let mut pending = super::super::completed_result::stage_stream(
                            plan,
                            &request,
                            path,
                            format,
                            overwrite,
                            self.policy,
                            &mut producer,
                            cancellation,
                            Some(context),
                        )?;
                        let (execution, arrays_read) = execution
                            .ok_or_else(|| failed("relational producer did not complete"))?;
                        let mut execution = execution.finish_file_evidence(context)?;
                        execution.written_schema = Some(schema);
                        debug_assert_eq!(execution.output_rows, pending.result.rows_written);
                        pending.result.rows_scanned = execution.scan_rows_delivered;
                        pending.result.arrays_read_count = arrays_read;
                        Ok((execution, pending))
                    })
                })?;
        execution.runtime = self.snapshot();
        let reports = prepare_reports(&execution)?;
        self.validate_writer_destination(path, cancellation)?;
        let mut output = pending.publish()?;
        execution.annotate_output(&mut output);
        sampling.complete();
        Ok((WrittenVortexRelational { execution, output }, reports))
    }

    fn validate_writer_destination(
        &self,
        path: &std::path::Path,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        for source in &self.sources {
            source.validate_generation()?;
            if source.aliases_file(path)? {
                return Err(failed("source and output must be different files"));
            }
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        for source in &self.preparation_sources {
            source.validate_generation()?;
            source.validate_destination(path)?;
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        for source in &self.batch_sources {
            if let Some(source) = &source.local {
                source.source.validate_destination(path)?;
            }
        }
        cancellation.check()
    }

    fn writer_request(
        &self,
        root: &super::Node,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(
        shardloom_exec::live_memory::MemoryLease,
        VortexQueryPrimitiveRequest,
    )> {
        let metadata = crate::native_payload_schema::reserve_names(
            context.memory(),
            root.fields.len(),
            |index| root.fields[index].0.as_str(),
        )?;
        let request = VortexQueryPrimitiveRequest::project(
            self.writer_source()?,
            shardloom_plan::ProjectionRequest::columns(
                root.fields
                    .iter()
                    .map(|(name, _)| ColumnRef::new(name))
                    .collect::<Result<Vec<_>>>()?,
            ),
        );
        Ok((metadata, request))
    }

    fn writer_plan(&self, root: &super::Node) -> Result<super::super::native_sink::NativeSinkPlan> {
        let plan = super::super::native_sink::NativeSinkPlan::produced_sources(
            self.session.clone(),
            super::DType::struct_(root.fields.clone(), super::Nullability::NonNullable),
            root.upper_rows(&self.sources).unwrap_or(u64::MAX),
            None,
            self.sources.clone(),
        )?;
        #[cfg(feature = "vortex-write")]
        let plan = {
            use super::super::native_sink::ProducerShape;

            let shape = match root {
                node if node.is_file_projection() => ProducerShape::FileProjection,
                #[cfg(feature = "universal-format-io")]
                node if super::source_path::projected_batch(node)
                    .is_some_and(|index| self.batch_sources[index].local.is_some()) =>
                {
                    ProducerShape::LocalScan
                }
                _ => ProducerShape::Fragments,
            };
            plan.with_producer_shape(shape)
        };
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        let plan = plan
            .with_preparation_sources(self.preparation_sources.clone())
            .with_columnar_sources(
                self.batch_sources
                    .iter()
                    .filter_map(|source| source.local.as_ref().map(|source| &source.source)),
            )?;
        Ok(plan)
    }

    fn writer_source(&self) -> Result<DatasetUri> {
        if let Some(path) = self.source_paths.first() {
            return DatasetUri::new(path.display().to_string());
        }
        if let Some((uri, _)) = self.memory_sources.first() {
            return Ok(uri.clone());
        }
        #[cfg(feature = "vortex-write")]
        if let Some((uri, _)) = self.owned_array_sources.first() {
            return Ok(uri.clone());
        }
        self.batch_sources
            .first()
            .map(|source| source.uri.clone())
            .ok_or_else(|| failed("relational source is absent"))
    }
}
