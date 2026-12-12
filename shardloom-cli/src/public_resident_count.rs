//! Footer count presentation. The shared native plan has already validated
//! this generation and returned its exact count and file-read evidence.

use super::{
    CommandStatus, ExitCode, NativeVortexInputBinding, OutputFormat, ShardLoomError, emit,
    vortex_primitive_execution,
};
use shardloom_vortex::{
    local_primitives::prepared_relational::CollectedVortexRelational,
    resident_session::ResidentSessionSnapshot,
};
use std::fmt::Write as _;

pub(super) fn render(
    format: OutputFormat,
    mut fields: Vec<(String, String)>,
    binding: &NativeVortexInputBinding,
    count: u64,
    rows: CollectedVortexRelational,
    footer_opened_this_call: bool,
) -> Result<ExitCode, ShardLoomError> {
    let completed = rows.execution;
    let snapshot = completed.runtime;
    let mut native_io_certificate = completed.native_io_certificate;
    let effects = &native_io_certificate.side_effects;
    if binding.sources.len() != 1
        || !native_io_certificate.is_certified()
        || effects.data_read
        || effects.data_decoded
        || effects.data_materialized
        || effects.row_read
        || effects.arrow_converted
        || effects.object_store_io
        || effects.write_io
        || effects.spill_io_performed
        || effects.external_effects_executed
        || effects.fallback_attempted
        || effects.fallback_execution_allowed
        || !completed.primitive_execution.is_some_and(|report| {
            report.primitive_kind == shardloom_vortex::VortexQueryPrimitiveKind::CountAll
                && report.rows_selected == Some(count)
                && !report.upstream_scan_called
        })
    {
        return Err(ShardLoomError::InvalidOperation(
            "resident count requires a completed metadata-only Vortex count".into(),
        ));
    }
    write!(&mut native_io_certificate.source_pushdown_report.proof_basis,
        ";vortex {};feature=vortex-local-primitives,unix;source={};footer_open_performed_this_call={footer_opened_this_call};completed_executions={};row_count={count};",
        shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION, binding.sources[0], snapshot.completed_executions,
    ).expect("writing to a String is infallible");
    fields.extend(count_fields(count, snapshot, footer_opened_this_call));
    crate::execution_resources::append_query_timing_fields(&mut fields, Some(rows.timing));
    let (jsonl, _json_ownership) = rows.result_jsonl.into_parts();
    let (schema, _schema_ownership) = rows.result_schema_json.into_parts();
    super::append_native_result_schema_fields(&mut fields, schema);
    fields.extend([
        ("result_jsonl".into(), jsonl),
        ("result_payload_complete".into(), "true".into()),
        ("output_row_count".into(), "1".into()),
    ]);
    fields.push((
        "resident_native_io_proof_basis".into(),
        native_io_certificate
            .source_pushdown_report
            .proof_basis
            .clone(),
    ));
    append_effect_fields(&mut fields);
    // The scalar metadata sink has no row report or independent oracle.
    // Publish its actual provider certificate and completed scan contract.
    vortex_primitive_execution::append_vortex_footer_count_report_fields(&mut fields);
    vortex_primitive_execution::append_vortex_local_primitive_native_io_certificate_fields(
        &mut fields,
        Some(&native_io_certificate),
    );
    vortex_primitive_execution::append_vortex_local_primitive_execution_certificate_fields(
        &mut fields,
        None,
    );
    crate::execution_resources::append_resident_snapshot_fields(&mut fields, &snapshot);
    crate::execution_resources::append_spill_observation_fields(&mut fields, false, Some(0));
    emit(
        "run",
        format,
        CommandStatus::Success,
        "native Vortex resident metadata count".into(),
        format!("result summary: {count}\n"),
        Vec::new(),
        fields,
    );
    Ok(ExitCode::SUCCESS)
}

fn count_fields(
    count: u64,
    snapshot: ResidentSessionSnapshot,
    prepared_now: bool,
) -> Vec<(String, String)> {
    vec![
        ("mode".into(), "vortex_run".into()),
        ("primitive".into(), "count".into()),
        ("execution".into(), "resident_vortex_footer_count".into()),
        ("result_known".into(), "true".into()),
        ("count".into(), count.to_string()),
        (
            "resident_source_opens".into(),
            snapshot.prepared_source_opens.to_string(),
        ),
        (
            "resident_completed_executions".into(),
            snapshot.completed_executions.to_string(),
        ),
        (
            "resident_peak_reserved_buffer_bytes".into(),
            snapshot.memory.peak_reserved_bytes.to_string(),
        ),
        (
            "resident_footer_open_performed_this_call".into(),
            prepared_now.to_string(),
        ),
        (
            "resident_source_generation_validation".into(),
            "before_and_after_native_footer_count".into(),
        ),
        ("resident_provider_crate".into(), "vortex".into()),
        (
            "resident_provider_version".into(),
            shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION.into(),
        ),
        (
            "native_result_payload".into(),
            "native_footer_count_scalar".into(),
        ),
        ("file_io_performed".into(), "true".into()),
        (
            "file_io_scope".into(),
            "source_generation_stat_checks_and_initial_footer_open".into(),
        ),
        ("metadata_open_report_present".into(), "false".into()),
        ("metadata_open_status".into(), "none".into()),
        ("metadata_open_feature_enabled".into(), "true".into()),
        ("timing_surface".into(), "hot_runtime".into()),
        ("actual_evidence_tier".into(), "metadata_sink".into()),
        (
            "timing_claim_boundary".into(),
            "runtime_route_evidence_only_no_benchmark_or_publication_claim".into(),
        ),
    ]
}

fn append_effect_fields(fields: &mut Vec<(String, String)>) {
    for key in [
        "data_io_performed",
        "object_store_io_performed",
        "write_io_performed",
        "data_read",
        "data_decoded",
        "data_materialized",
        "row_read",
        "arrow_converted",
        "object_store_io",
        "write_io",
        "spill_io_performed",
        "external_effects_executed",
        "fallback_attempted",
        "external_engine_invoked",
        "fallback_execution_allowed",
        "route_total_timing_reported",
        "result_sink_timing_included_in_route_total",
        "evidence_render_timing_included_in_route_total",
    ] {
        fields.push((key.into(), "false".into()));
    }
}
