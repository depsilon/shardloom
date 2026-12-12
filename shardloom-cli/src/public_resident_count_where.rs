//! Filtered count presentation over the common plan's execution evidence.

use super::{
    CommandStatus, ExitCode, OutputFormat, PublicWorkflowRouteRequest, ShardLoomError, emit,
    vortex_primitive_execution,
};
use shardloom_vortex::{
    VortexLocalPrimitiveExecutionReport,
    local_primitives::prepared_relational::CollectedVortexRelational,
    resident_session::ResidentSessionSnapshot,
};

pub(super) fn render(
    format: OutputFormat,
    mut fields: Vec<(String, String)>,
    request: &PublicWorkflowRouteRequest,
    count: u64,
    rows: CollectedVortexRelational,
    footer_opened_this_call: bool,
) -> Result<ExitCode, ShardLoomError> {
    let executed = rows.execution;
    let report = executed.primitive_execution.ok_or_else(|| {
        ShardLoomError::InvalidOperation("filtered count lacks its completed source report".into())
    })?;
    append_fields(
        &mut fields,
        request,
        count,
        &report,
        executed.runtime,
        footer_opened_this_call,
    );
    crate::execution_resources::append_query_timing_fields(&mut fields, Some(rows.timing));
    let (jsonl, _json_ownership) = rows.result_jsonl.into_parts();
    let (schema, _schema_ownership) = rows.result_schema_json.into_parts();
    super::append_native_result_schema_fields(&mut fields, schema);
    fields.extend([
        ("result_jsonl".into(), jsonl),
        ("result_payload_complete".into(), "true".into()),
        ("output_row_count".into(), "1".into()),
    ]);
    let local = vortex_primitive_execution::VortexLocalPrimitiveCliExecutionEvidence {
        resources: report.resource_envelope.declared_resources,
        report,
        native_io_certificate: executed.native_io_certificate,
        // This call executes the source, not an independent correctness oracle.
        execution_certificate: None,
    };
    let human = local.report.to_human_text();
    let diagnostics = local.report.diagnostics.clone();
    let failed = local.runtime_has_errors();
    vortex_primitive_execution::append_vortex_count_where_local_execution_fields(
        &mut fields,
        Some(&local),
    );
    crate::execution_resources::append_resident_snapshot_fields(&mut fields, &executed.runtime);
    emit(
        "run",
        format,
        if failed {
            CommandStatus::Unsupported
        } else {
            CommandStatus::Success
        },
        "native Vortex resident filtered count".into(),
        human,
        diagnostics,
        fields,
    );
    Ok(if failed {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    })
}

fn append_fields(
    fields: &mut Vec<(String, String)>,
    request: &PublicWorkflowRouteRequest,
    count: u64,
    report: &VortexLocalPrimitiveExecutionReport,
    runtime: ResidentSessionSnapshot,
    prepared_now: bool,
) {
    fields.extend([
        ("mode".into(), "vortex_count_where".into()),
        ("primitive".into(), "count_where".into()),
        ("execution".into(), "resident_vortex_filtered_count".into()),
        ("result_known".into(), "true".into()),
        ("count".into(), count.to_string()),
        (
            "predicate".into(),
            request.vortex_predicate.clone().unwrap_or_default(),
        ),
        (
            "resident_source_opens".into(),
            runtime.prepared_source_opens.to_string(),
        ),
        (
            "resident_completed_executions".into(),
            runtime.completed_executions.to_string(),
        ),
        (
            "resident_provider_background_workers".into(),
            runtime.provider_background_workers.to_string(),
        ),
        (
            "resident_peak_reserved_buffer_bytes".into(),
            runtime.memory.peak_reserved_bytes.to_string(),
        ),
        (
            "resident_footer_open_performed_this_call".into(),
            prepared_now.to_string(),
        ),
        (
            "resident_source_generation_validation".into(),
            "before_and_after_native_scan_including_metadata_pruned_result".into(),
        ),
        ("resident_provider_crate".into(), "vortex".into()),
        (
            "resident_provider_version".into(),
            shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION.into(),
        ),
        (
            "metadata_query_primitive_status".into(),
            "separate_metadata_facade_not_executed".into(),
        ),
        (
            "query_primitive_status".into(),
            report.status.as_str().into(),
        ),
        ("file_io_performed".into(), "true".into()),
        (
            "file_io_scope".into(),
            "source_generation_checks_initial_footer_and_actual_native_scan_reads".into(),
        ),
        ("timing_surface".into(), "hot_runtime".into()),
        (
            "timing_claim_boundary".into(),
            "runtime_route_evidence_only_no_benchmark_or_publication_claim".into(),
        ),
    ]);
    for (key, value) in [
        ("data_read", report.data_read),
        ("data_decoded", report.data_decoded),
        ("data_materialized", report.data_materialized),
        ("row_read", report.row_read),
        ("arrow_converted", false),
        ("object_store_io", false),
        ("write_io", false),
        ("spill_io_performed", false),
        ("external_effects_executed", false),
        ("fallback_attempted", false),
        ("fallback_execution_allowed", false),
        ("external_engine_invoked", false),
        ("route_total_timing_reported", false),
        ("result_sink_timing_included_in_route_total", false),
        ("evidence_render_timing_included_in_route_total", false),
    ] {
        fields.push((key.into(), value.to_string()));
    }
}
