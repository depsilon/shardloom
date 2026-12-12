//! Independent row-at-a-time oracle for the columnar compatibility writer.
//! Only compiled in tests. Production outputs consume the bound native batches.

use super::*;

#[allow(clippy::too_many_lines)]
pub(super) fn execute_vortex_local_structured_binary_row_export_enabled(
    request: &VortexQueryPrimitiveRequest,
    source_path: &std::path::Path,
    output_path: &std::path::Path,
    output_format: VortexLocalPrimitiveRowExportFormat,
    allow_overwrite: bool,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<VortexLocalPrimitiveRowExportReport> {
    {
        use std::io::Write as _;
        use vortex::file::OpenOptionsSessionExt as _;
        use vortex::io::runtime::BlockingRuntime as _;

        let Some(structured_projection) = request.structured_projection.as_ref() else {
            return Ok(VortexLocalPrimitiveRowExportReport::blocked(
                request.kind,
                policy.resource_envelope(),
                output_path,
                output_format,
                Diagnostic::unsupported(
                    DiagnosticCode::NotImplemented,
                    "vortex_local_structured_binary_row_export",
                    "structured Vortex/compatibility row export requires a structured expression-project payload",
                    Some("pass expression-project JSON with structured_columns containing source, array, or struct projections".to_string()),
                ),
            ));
        };
        if structured_projection.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex structured row export requires at least one output column; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let runtime = local_vortex_runtime(policy);
        let (session, control_memory) = local_vortex_session(policy, &runtime)?;
        let mut ctx = native_numeric_execution_ctx(&session);
        let file = runtime
            .block_on(
                session
                    .open_options()
                    .with_layout_reader_cache()
                    .open_path(source_path),
            )
            .map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "failed to open local Vortex target for structured row export: {error}"
                ))
            })?;
        let source_row_count = file.row_count();
        let plan = row_export_scan_plan(request, file.dtype())?;
        let declared_columns = if plan.projected_columns.is_empty() {
            structured_projection
                .source_columns()
                .into_iter()
                .map(|column| column.as_str().to_string())
                .collect::<Vec<_>>()
        } else {
            plan.projected_columns.clone()
        };
        if declared_columns.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex structured row export requires at least one source column so the route remains Vortex-derived; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        if plan.source_order_limit == Some(0) {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex structured row export row count must be >= 1".to_string(),
            ));
        }
        let output_columns = structured_projection.output_columns();
        let column_dtypes =
            structured_projection_column_dtypes(file.dtype(), structured_projection)?;

        let filter_pushdown_applied = plan.filter.is_some();
        let projection_pushdown_applied = plan.projection.is_some();
        let metadata_pruned = if let Some(filter) = plan.filter.as_ref() {
            file_pruning::can_prune_file_with_predicate(
                &file,
                filter,
                plan.pushdown_predicate.as_ref(),
            )?
        } else {
            false
        };
        if metadata_pruned {
            if output_format == VortexLocalPrimitiveRowExportFormat::Vortex {
                return execute_vortex_local_structured_vortex_row_export_enabled(
                    request,
                    output_path,
                    allow_overwrite,
                    output_columns,
                    column_dtypes,
                    Vec::new(),
                    source_row_count,
                    0,
                    0,
                    0,
                    policy,
                    plan.source_order_limit,
                    metadata_pruned_row_export_evidence(
                        filter_pushdown_applied,
                        projection_pushdown_applied,
                        plan.source_order_limit.is_some(),
                    ),
                    control_memory.pool(),
                );
            }
            let bytes = encode_structured_row_export_bytes(
                output_format,
                &output_columns,
                &column_dtypes,
                &[],
            )?;
            let temp_path = temporary_output_path(output_path)?;
            prepare_output_target(output_path, &temp_path, allow_overwrite)?;
            let write_result = (|| -> Result<VortexLocalPrimitiveRowExportReport> {
                let mut output = std::fs::File::create_new(&temp_path).map_err(|error| {
                    ShardLoomError::InvalidOperation(format!(
                        "failed to create metadata-pruned local Vortex structured row export temp file {}: {error}",
                        temp_path.display()
                    ))
                })?;
                output.write_all(&bytes).map_err(|error| {
                    ShardLoomError::InvalidOperation(format!(
                        "failed to write metadata-pruned local Vortex structured row export {}: {error}",
                        temp_path.display()
                    ))
                })?;
                output.flush().map_err(|error| {
                    ShardLoomError::InvalidOperation(format!(
                        "failed to flush metadata-pruned local Vortex structured row export {}: {error}",
                        temp_path.display()
                    ))
                })?;
                drop(output);
                std::fs::rename(&temp_path, output_path).map_err(|error| {
                    ShardLoomError::InvalidOperation(format!(
                        "failed to commit metadata-pruned local Vortex structured row export {} -> {}: {error}",
                        temp_path.display(),
                        output_path.display()
                    ))
                })?;
                Ok(VortexLocalPrimitiveRowExportReport {
                    status: VortexLocalPrimitiveExecutionStatus::Executed,
                    primitive_kind: request.kind,
                    output_path: output_path.display().to_string(),
                    output_format: output_format.as_str(),
                    rows_scanned: source_row_count,
                    rows_written: 0,
                    pre_limit_result_row_count: 0,
                    projected_columns: output_columns,
                    arrays_read_count: 0,
                    max_chunk_rows: 0,
                    resource_envelope: policy.resource_envelope(),
                    physical_policy: VortexLocalPrimitivePhysicalPolicyReport::not_selected(),
                    max_parallelism_requested: policy.max_parallelism,
                    scan_concurrency_per_worker: policy.scan_concurrency_per_worker(),
                    source_order_limit_requested: plan
                        .source_order_limit
                        .map(usize_to_u64)
                        .transpose()?,
                    state_budget: row_export_state_budget_report(request, 0, 0)?,
                    evidence: metadata_pruned_row_export_evidence(
                        filter_pushdown_applied,
                        projection_pushdown_applied,
                        plan.source_order_limit.is_some(),
                    ),
                    diagnostics: Vec::new(),
                })
            })();
            if write_result.is_err() {
                let _ = std::fs::remove_file(&temp_path);
            }
            return write_result;
        }
        let mut scan = file.scan().map_err(vortex_error)?;
        if let Some(filter) = plan.filter {
            scan = scan.with_filter(bind_vortex_scan_expr(&file, &filter)?);
        }
        if let Some(projection) = plan.projection {
            scan = scan.with_projection(bind_vortex_scan_expr(&file, &projection)?);
        }
        scan = scan.with_concurrency(policy.scan_concurrency_per_worker());

        let mut rows = Vec::<Vec<(String, ScalarValue)>>::new();
        let mut pre_limit_result_row_count = 0usize;
        let mut arrays_read_count = 0usize;
        let mut max_chunk_rows = 0usize;
        for chunk in scan.into_array_iter(&runtime).map_err(vortex_error)? {
            let chunk = chunk.map_err(vortex_error)?;
            let chunk_rows = chunk.len();
            let columns = row_export_columns_from_chunk(&chunk, &declared_columns, &mut ctx)?;
            let materialized_rows = row_export_materialized_row_count(&columns, chunk_rows)?;
            pre_limit_result_row_count = pre_limit_result_row_count
                .checked_add(materialized_rows)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex structured binary row export pre-limit row count overflowed usize"
                            .to_string(),
                    )
                })?;
            let remaining = plan
                .source_order_limit
                .map_or(materialized_rows, |limit| limit.saturating_sub(rows.len()));
            let output_rows = remaining.min(materialized_rows);
            for row_index in 0..output_rows {
                rows.push(structured_projection_row(
                    structured_projection,
                    &declared_columns,
                    &columns,
                    row_index,
                )?);
            }
            max_chunk_rows = max_chunk_rows.max(chunk_rows);
            arrays_read_count += 1;
            if plan
                .source_order_limit
                .is_some_and(|limit| rows.len() >= limit)
            {
                break;
            }
        }

        if output_format == VortexLocalPrimitiveRowExportFormat::Vortex {
            return execute_vortex_local_structured_vortex_row_export_enabled(
                request,
                output_path,
                allow_overwrite,
                output_columns,
                column_dtypes,
                rows,
                source_row_count,
                pre_limit_result_row_count,
                arrays_read_count,
                max_chunk_rows,
                policy,
                plan.source_order_limit,
                executed_row_export_evidence(
                    filter_pushdown_applied,
                    projection_pushdown_applied,
                    plan.source_order_limit.is_some(),
                ),
                control_memory.pool(),
            );
        }

        let bytes = encode_structured_row_export_bytes(
            output_format,
            &output_columns,
            &column_dtypes,
            &rows,
        )?;
        let temp_path = temporary_output_path(output_path)?;
        prepare_output_target(output_path, &temp_path, allow_overwrite)?;
        let write_result = (|| -> Result<VortexLocalPrimitiveRowExportReport> {
            let mut output = std::fs::File::create_new(&temp_path).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "failed to create local Vortex structured row export temp file {}: {error}",
                    temp_path.display()
                ))
            })?;
            output.write_all(&bytes).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "failed to write local Vortex structured row export {}: {error}",
                    temp_path.display()
                ))
            })?;
            output.flush().map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "failed to flush local Vortex structured row export {}: {error}",
                    temp_path.display()
                ))
            })?;
            drop(output);
            std::fs::rename(&temp_path, output_path).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "failed to commit local Vortex structured row export {} -> {}: {error}",
                    temp_path.display(),
                    output_path.display()
                ))
            })?;
            Ok(VortexLocalPrimitiveRowExportReport {
                status: VortexLocalPrimitiveExecutionStatus::Executed,
                primitive_kind: request.kind,
                output_path: output_path.display().to_string(),
                output_format: output_format.as_str(),
                rows_scanned: source_row_count,
                rows_written: usize_to_u64(rows.len())?,
                pre_limit_result_row_count: usize_to_u64(pre_limit_result_row_count)?,
                projected_columns: output_columns,
                arrays_read_count,
                max_chunk_rows,
                resource_envelope: policy.resource_envelope(),
                physical_policy: VortexLocalPrimitivePhysicalPolicyReport::not_selected(),
                max_parallelism_requested: policy.max_parallelism,
                scan_concurrency_per_worker: policy.scan_concurrency_per_worker(),
                source_order_limit_requested: plan
                    .source_order_limit
                    .map(usize_to_u64)
                    .transpose()?,
                state_budget: row_export_state_budget_report(
                    request,
                    pre_limit_result_row_count,
                    rows.len(),
                )?,
                evidence: executed_row_export_evidence(
                    filter_pushdown_applied,
                    projection_pushdown_applied,
                    plan.source_order_limit.is_some(),
                ),
                diagnostics: Vec::new(),
            })
        })();
        if write_result.is_err() {
            let _ = std::fs::remove_file(&temp_path);
        }
        write_result
    }
}

#[allow(
    clippy::needless_pass_by_value,
    clippy::too_many_arguments,
    clippy::unnecessary_wraps
)]
fn execute_vortex_local_structured_vortex_row_export_enabled(
    request: &VortexQueryPrimitiveRequest,
    output_path: &std::path::Path,
    allow_overwrite: bool,
    output_columns: Vec<String>,
    column_dtypes: Vec<Option<LogicalDType>>,
    rows: Vec<Vec<(String, ScalarValue)>>,
    rows_scanned: u64,
    pre_limit_result_row_count: usize,
    arrays_read_count: usize,
    max_chunk_rows: usize,
    policy: VortexLocalPrimitiveExecutionPolicy,
    source_order_limit: Option<usize>,
    evidence: VortexLocalPrimitiveRowExportEvidence,
    memory: &shardloom_exec::live_memory::LiveMemoryPool,
) -> Result<VortexLocalPrimitiveRowExportReport> {
    {
        let rows_written = rows.len();
        let write_report =
            crate::vortex_ingest::write_flat_scalar_vortex_prepared_state_with_memory(
                crate::VortexPreparedStateWriteRequest::new(
                    output_path.to_path_buf(),
                    output_columns.clone(),
                    rows,
                    policy.resource_envelope().declared_resources,
                )
                .column_dtypes(column_dtypes)
                .allow_overwrite(allow_overwrite)
                .certification_level(crate::VortexIngestCertificationLevel::IngestCertified),
                memory,
            )?;
        Ok(VortexLocalPrimitiveRowExportReport {
            status: VortexLocalPrimitiveExecutionStatus::Executed,
            primitive_kind: request.kind,
            output_path: write_report.target_path.display().to_string(),
            output_format: VortexLocalPrimitiveRowExportFormat::Vortex.as_str(),
            rows_scanned,
            rows_written: write_report.reopen_row_count,
            pre_limit_result_row_count: usize_to_u64(pre_limit_result_row_count)?,
            projected_columns: output_columns,
            arrays_read_count,
            max_chunk_rows,
            resource_envelope: policy.resource_envelope(),
            physical_policy: VortexLocalPrimitivePhysicalPolicyReport::not_selected(),
            max_parallelism_requested: policy.max_parallelism,
            scan_concurrency_per_worker: policy.scan_concurrency_per_worker(),
            source_order_limit_requested: source_order_limit.map(usize_to_u64).transpose()?,
            state_budget: row_export_state_budget_report(
                request,
                pre_limit_result_row_count,
                rows_written,
            )?,
            evidence,
            diagnostics: Vec::new(),
        })
    }
}

fn encode_structured_row_export_bytes(
    output_format: VortexLocalPrimitiveRowExportFormat,
    output_columns: &[String],
    column_dtypes: &[Option<LogicalDType>],
    rows: &[Vec<(String, ScalarValue)>],
) -> Result<Vec<u8>> {
    match output_format {
        VortexLocalPrimitiveRowExportFormat::Parquet => {
            crate::encode_flat_parquet_rows_with_dtypes(output_columns, column_dtypes, rows)
        }
        VortexLocalPrimitiveRowExportFormat::ArrowIpc => {
            crate::encode_flat_arrow_ipc_rows_with_dtypes(output_columns, column_dtypes, rows)
        }
        VortexLocalPrimitiveRowExportFormat::Avro => {
            crate::encode_flat_avro_rows_with_dtypes(output_columns, column_dtypes, rows)
        }
        VortexLocalPrimitiveRowExportFormat::Orc => {
            crate::encode_flat_orc_rows_with_dtypes(output_columns, column_dtypes, rows)
        }
        VortexLocalPrimitiveRowExportFormat::Jsonl
        | VortexLocalPrimitiveRowExportFormat::Json
        | VortexLocalPrimitiveRowExportFormat::Csv
        | VortexLocalPrimitiveRowExportFormat::Vortex => {
            Err(ShardLoomError::InvalidOperation(
                "structured compatibility binary row export received a non-compatibility format; no fallback execution was attempted"
                    .to_string(),
            ))
        }
    }
}

fn structured_projection_column_dtypes(
    source_dtype: &vortex::array::dtype::DType,
    projection: &VortexStructuredProjectionRequest,
) -> Result<Vec<Option<LogicalDType>>> {
    projection
        .columns
        .iter()
        .map(|column| match &column.expr {
            VortexStructuredProjectionExpr::ArrayLiteral(_) => Ok(Some(LogicalDType::List)),
            VortexStructuredProjectionExpr::StructColumns(_) => Ok(Some(LogicalDType::Struct)),
            VortexStructuredProjectionExpr::SourceColumn(source_column) => {
                Ok(source_column_logical_dtype(source_dtype, source_column))
            }
        })
        .collect()
}

fn source_column_logical_dtype(
    source_dtype: &vortex::array::dtype::DType,
    column: &ColumnRef,
) -> Option<LogicalDType> {
    match source_dtype {
        vortex::array::dtype::DType::Struct(fields, _) => fields
            .field(column.as_str())
            .as_ref()
            .and_then(structured_logical_dtype_from_vortex_dtype),
        _ if column.as_str() == "value" => structured_logical_dtype_from_vortex_dtype(source_dtype),
        _ => None,
    }
}

fn structured_logical_dtype_from_vortex_dtype(
    dtype: &vortex::array::dtype::DType,
) -> Option<LogicalDType> {
    match dtype {
        vortex::array::dtype::DType::Binary(_) => Some(LogicalDType::Binary),
        vortex::array::dtype::DType::Struct(_, _) => Some(LogicalDType::Struct),
        vortex::array::dtype::DType::List(_, _)
        | vortex::array::dtype::DType::FixedSizeList(_, _, _) => Some(LogicalDType::List),
        _ => shardloom_logical_dtype_from_vortex_dtype(dtype),
    }
}

fn structured_projection_row(
    projection: &VortexStructuredProjectionRequest,
    source_columns: &[String],
    column_values: &[Vec<StatValue>],
    row_index: usize,
) -> Result<Vec<(String, ScalarValue)>> {
    let mut row = Vec::with_capacity(projection.columns.len());
    for column in &projection.columns {
        let value = match &column.expr {
            VortexStructuredProjectionExpr::SourceColumn(source_column) => {
                source_scalar_value(source_columns, column_values, source_column, row_index)?
            }
            VortexStructuredProjectionExpr::ArrayLiteral(values) => {
                ScalarValue::List(values.clone())
            }
            VortexStructuredProjectionExpr::StructColumns(fields) => {
                let mut values = Vec::with_capacity(fields.len());
                for field in fields {
                    values.push((
                        field.as_str().to_string(),
                        source_scalar_value(source_columns, column_values, field, row_index)?,
                    ));
                }
                ScalarValue::Struct(values)
            }
        };
        row.push((column.output_column.clone(), value));
    }
    Ok(row)
}

fn source_scalar_value(
    source_columns: &[String],
    column_values: &[Vec<StatValue>],
    column: &ColumnRef,
    row_index: usize,
) -> Result<ScalarValue> {
    let Some(column_index) = source_columns
        .iter()
        .position(|candidate| candidate == column.as_str())
    else {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local Vortex structured row export source column '{}' was not scanned; no fallback execution was attempted",
            column.as_str()
        )));
    };
    let Some(value) = column_values
        .get(column_index)
        .and_then(|values| values.get(row_index))
    else {
        return Err(ShardLoomError::InvalidOperation(format!(
            "local Vortex structured row export source column '{}' missing row {}; no fallback execution was attempted",
            column.as_str(),
            row_index
        )));
    };
    Ok(stat_value_to_scalar_value(value))
}
