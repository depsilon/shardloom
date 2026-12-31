//! Evidence from completed writes and publication of each fanout target.
#[cfg(all(feature = "vortex-local-primitives", unix))]
use super::{
    NativeVortexPrimitiveRowExportTarget, append_hot_runtime_timing_surface_fields,
    append_local_primitive_memory_admission_fields, append_local_primitive_physical_policy_fields,
    append_local_primitive_resource_envelope_fields, append_local_primitive_state_budget_fields,
    push_bool_field, push_field,
};

#[allow(clippy::too_many_lines)]
#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn append_native_vortex_primitive_row_export_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveRowExportReport,
) {
    append_hot_runtime_timing_surface_fields(fields);
    if report.status == shardloom_vortex::VortexLocalPrimitiveExecutionStatus::Executed {
        crate::execution_resources::append_admission_fields(
            fields,
            report.resource_envelope.memory_budget_bytes,
            report.resource_envelope.max_parallelism,
            "native_operator_policy_ceiling;runtime_may_use_fewer_lanes",
        );
        crate::execution_resources::append_spill_observation_fields(
            fields,
            report.evidence.side_effects.spill_io_performed,
            report
                .state_budget
                .native_weighted_count_spill
                .as_ref()
                .map(|spill| spill.native_bytes_written),
        );
    }
    push_field(fields, "mode", "native_vortex_primitive_row_export");
    push_field(
        fields,
        "execution",
        "native_vortex_primitive_row_export_performed",
    );
    push_field(
        fields,
        "native_vortex_result_export_kind",
        if report.evidence.native_array_sink.is_some() {
            "owned_native_array_stream"
        } else {
            "primitive_row_stream"
        },
    );
    push_field(
        fields,
        "native_vortex_result_export_format",
        report.output_format,
    );
    push_field(
        fields,
        "native_vortex_result_export_path",
        &report.output_path,
    );
    push_field(
        fields,
        "native_vortex_result_export_rows_written",
        report.rows_written.to_string(),
    );
    push_field(
        fields,
        "native_vortex_result_export_projected_columns",
        report.projected_columns.join(","),
    );
    let (contract, boundary) = writer_boundaries(report);
    push_field(fields, "typed_sink_contract", contract);
    push_field(fields, "decode_materialization_boundary", boundary);
    push_bool_field(fields, "data_read", report.evidence.side_effects.data_read);
    push_bool_field(
        fields,
        "data_decoded",
        report.evidence.side_effects.data_decoded,
    );
    push_bool_field(
        fields,
        "data_materialized",
        report.evidence.side_effects.data_materialized,
    );
    push_bool_field(
        fields,
        "upstream_vortex_scan_called",
        report.evidence.upstream_scan_called,
    );
    push_bool_field(fields, "row_read", report.evidence.side_effects.row_read);
    push_bool_field(
        fields,
        "arrow_converted",
        report.evidence.side_effects.arrow_converted,
    );
    push_bool_field(fields, "runtime_execution", true);
    push_bool_field(
        fields,
        "output_io_performed",
        report.evidence.side_effects.write_io,
    );
    push_bool_field(fields, "write_io", report.evidence.side_effects.write_io);
    push_bool_field(fields, "fallback_attempted", false);
    push_bool_field(fields, "external_engine_invoked", false);
    push_bool_field(
        fields,
        "materialization_boundary_reported",
        report.evidence.materialization_boundary_reported,
    );
    append_local_primitive_resource_envelope_fields(fields, &report.resource_envelope);
    append_local_primitive_physical_policy_fields(fields, &report.physical_policy);
    append_local_primitive_state_budget_fields(fields, &report.state_budget);
    append_local_primitive_memory_admission_fields(
        fields,
        &report.resource_envelope,
        &report.state_budget,
    );
    if let Some(native) = &report.evidence.native_array_sink {
        append_native_array_sink_fields(fields, native);
    }
    push_field(fields, "claim_gate_status", "not_claim_grade");
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_array_sink_fields(
    fields: &mut Vec<(String, String)>,
    evidence: &shardloom_vortex::VortexNativeArraySinkEvidence,
) {
    crate::execution_resources::append_memory_observation_fields(
        fields,
        None,
        evidence.peak_reserved_bytes,
        "session_pool_lifetime_including_retained_owners;excludes_provider_bypass_allocations_and_process_rss",
    );
    for (name, value) in [
        (
            "arrays_submitted",
            evidence.native_arrays_submitted.to_string(),
        ),
        (
            "array_logical_bytes",
            evidence.native_array_logical_bytes.to_string(),
        ),
        (
            "adapter_payload_bytes_copied",
            evidence.adapter_payload_bytes_copied.to_string(),
        ),
        (
            "scalar_values_materialized",
            evidence.scalar_values_materialized.to_string(),
        ),
        ("scan_row_bound", evidence.scan_row_bound.to_string()),
        (
            "writer_input_batch_bound",
            evidence.writer_input_batch_bound.to_string(),
        ),
        (
            "peak_reserved_bytes",
            evidence.peak_reserved_bytes.to_string(),
        ),
        (
            "metadata_reserved_bytes",
            evidence.metadata_reserved_bytes.to_string(),
        ),
        (
            "pre_limit_result_row_count",
            evidence.pre_limit_result_row_count.to_string(),
        ),
        (
            "pre_limit_result_row_count_status",
            if evidence.pre_limit_result_row_count_exact {
                "exact"
            } else {
                "lower_bound_scan_stopped_at_limit"
            }
            .to_string(),
        ),
        (
            "source_generation_validated",
            evidence.source_generation_validated.to_string(),
        ),
        (
            "dtype_and_row_count_validated",
            evidence.dtype_and_row_count_validated.to_string(),
        ),
        ("output_sha256", evidence.output_sha256.clone()),
        ("metadata_fidelity", evidence.metadata_fidelity.to_string()),
    ] {
        push_field(fields, format!("native_vortex_array_sink_{name}"), value);
    }
    push_field(
        fields,
        "native_vortex_array_sink_memory_scope",
        if evidence.compatibility.is_some() {
            "session_host_allocator_buffers_and_reserved_arrow_writer_envelopes;excludes_provider_bypass_allocations_and_process_rss"
        } else {
            "session_host_allocator_buffers_and_reserved_layout_metadata;excludes_provider_bypass_allocations_and_process_rss"
        },
    );
    push_field(
        fields,
        "native_vortex_array_sink_byte_work_scope",
        "logical_array_bytes_may_share_buffers;zero_adapter_copies_does_not_assert_zero_provider_decode_or_copy",
    );
    if let Some(compatibility) = &evidence.compatibility {
        append_columnar_compatibility_sink_fields(fields, compatibility);
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_columnar_compatibility_sink_fields(
    fields: &mut Vec<(String, String)>,
    evidence: &shardloom_vortex::VortexColumnarCompatibilitySinkEvidence,
) {
    for (name, value) in [
        ("native_batches", evidence.native_batches),
        ("native_logical_bytes", evidence.native_logical_bytes),
        ("arrow_batches", evidence.arrow_batches),
        (
            "admitted_arrow_expansion_bytes",
            evidence.admitted_arrow_expansion_bytes,
        ),
        ("max_arrow_batch_bytes", evidence.max_arrow_batch_bytes),
        (
            "parquet_physical_columns",
            evidence.parquet_physical_columns,
        ),
        (
            "parquet_dictionary_columns",
            evidence.parquet_dictionary_columns,
        ),
        (
            "parquet_byte_stream_split_columns",
            evidence.parquet_byte_stream_split_columns,
        ),
        ("parquet_page_bytes", evidence.parquet_page_bytes),
        (
            "parquet_encoder_reserved_bytes",
            evidence.parquet_encoder_reserved_bytes,
        ),
        (
            "max_observed_parquet_in_progress_bytes",
            evidence.max_observed_parquet_in_progress_bytes,
        ),
        (
            "max_observed_orc_in_progress_bytes",
            evidence.max_observed_orc_in_progress_bytes,
        ),
        ("writer_flushes", evidence.writer_flushes),
        ("pressure_flushes", evidence.pressure_flushes),
        ("output_file_units", evidence.output_file_units),
        ("conversion_splits", evidence.conversion_splits),
        ("large_value_batches", evidence.large_value_batches),
        ("file_unit_target_bytes", evidence.file_unit_target_bytes),
        ("writer_reserved_bytes", evidence.writer_reserved_bytes),
        ("output_bytes", evidence.output_bytes),
    ] {
        push_field(
            fields,
            format!("native_vortex_columnar_compatibility_sink_{name}"),
            value.to_string(),
        );
    }
    push_field(
        fields,
        "native_vortex_columnar_compatibility_sink_work_scope",
        "read_decode_materialize_flags_conservative_scan_scope;arrow_batches_observed;expansion_admission_is_not_copy_bytes;parquet_state_sample_excludes_transients;no_process_rss_bound",
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn writer_boundaries(
    report: &shardloom_vortex::VortexLocalPrimitiveRowExportReport,
) -> (&'static str, &'static str) {
    use super::workflow_contract::{WriterSource, writer_contract};
    use shardloom_vortex::VortexLocalPrimitiveRowExportFormat as Format;

    let Some(format) = super::workflow_outputs::writer_format(report.output_format) else {
        return ("unknown_output_format", "unknown_output_boundary");
    };
    let Some(sink) = &report.evidence.native_array_sink else {
        let boundary = if format == Format::Vortex {
            "native_row_stream_to_vortex_writer;provider_decode_bytes_unobserved"
        } else {
            "native_row_stream_to_compatibility_writer;provider_decode_bytes_unobserved"
        };
        return (writer_contract(format, WriterSource::Structured), boundary);
    };

    // All native writers accept arrays. Only a columnar compatibility
    // writer attaches an Arrow conversion report.
    let boundary = match format {
        Format::Vortex if sink.scalar_values_materialized > 0 => {
            "native_scan_arrays_to_native_flat_writer;bounded_adapter_scalar_copy;no_arrow_conversion;provider_decode_may_occur"
        }
        Format::Vortex => {
            "native_scan_arrays_to_native_flat_writer;no_adapter_scalar_or_arrow_conversion;provider_decode_may_occur"
        }
        Format::Csv | Format::Json | Format::Jsonl => {
            "native_arrays_to_terminal_text_writer;bounded_scalar_encoding;no_arrow_conversion;provider_decode_may_occur"
        }
        _ if sink.compatibility.is_some() && sink.scalar_values_materialized == 0 => {
            "native_scan_arrays_to_explicit_arrow_compatibility_writer;no_scalar_row_bridge;provider_decode_or_copy_may_occur"
        }
        _ => "native_arrays_to_compatibility_writer;provider_decode_or_copy_may_occur",
    };
    (
        writer_contract(format, WriterSource::NativeArrays),
        boundary,
    )
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn append_native_vortex_primitive_row_export_target_fields(
    fields: &mut Vec<(String, String)>,
    targets: &[NativeVortexPrimitiveRowExportTarget],
    reports: &[shardloom_vortex::VortexLocalPrimitiveRowExportReport],
) {
    append_native_vortex_primitive_row_export_target_fields_with_execution(
        fields,
        targets,
        reports,
        1,
        if targets.len() > 1 {
            "native_query_once_with_credited_result_replay"
        } else {
            "native_query_once_direct_output"
        },
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn append_native_vortex_primitive_row_export_target_fields_with_execution(
    fields: &mut Vec<(String, String)>,
    targets: &[NativeVortexPrimitiveRowExportTarget],
    reports: &[shardloom_vortex::VortexLocalPrimitiveRowExportReport],
    execution_count: usize,
    execution_model: &str,
) {
    append_native_vortex_primitive_row_export_target_summary_fields(
        fields,
        targets,
        reports,
        execution_count,
        execution_model,
    );
    append_native_vortex_primitive_row_export_target_commit_fields(fields, targets, reports);
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_primitive_row_export_target_summary_fields(
    fields: &mut Vec<(String, String)>,
    targets: &[NativeVortexPrimitiveRowExportTarget],
    reports: &[shardloom_vortex::VortexLocalPrimitiveRowExportReport],
    execution_count: usize,
    execution_model: &str,
) {
    push_field(
        fields,
        "native_vortex_result_export_target_count",
        targets.len().to_string(),
    );
    push_field(
        fields,
        "native_vortex_result_export_fanout_count",
        targets.len().saturating_sub(1).to_string(),
    );
    push_bool_field(
        fields,
        "native_vortex_result_export_fanout_performed",
        targets.len() > 1,
    );
    push_field(
        fields,
        "native_vortex_result_export_execution_count",
        execution_count.to_string(),
    );
    push_field(
        fields,
        "native_vortex_result_export_execution_model",
        execution_model,
    );
    push_field(
        fields,
        "native_vortex_result_export_target_roles",
        targets
            .iter()
            .map(|target| target.role)
            .collect::<Vec<_>>()
            .join(","),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_formats",
        targets
            .iter()
            .map(|target| target.format.as_str())
            .collect::<Vec<_>>()
            .join(","),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_paths",
        targets
            .iter()
            .map(|target| target.path.display().to_string())
            .collect::<Vec<_>>()
            .join(","),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_rows_written",
        reports
            .iter()
            .map(|report| report.rows_written.to_string())
            .collect::<Vec<_>>()
            .join(","),
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_primitive_row_export_target_commit_fields(
    fields: &mut Vec<(String, String)>,
    targets: &[NativeVortexPrimitiveRowExportTarget],
    reports: &[shardloom_vortex::VortexLocalPrimitiveRowExportReport],
) {
    let all_targets_committed =
        reports.len() == targets.len() && reports.iter().all(|report| !report.has_errors());
    let multi_target = targets.len() > 1;
    push_field(
        fields,
        "native_vortex_result_export_target_commit_modes",
        row_export_target_report_evidence_field(targets, reports, |report| {
            if multi_target || report.evidence.native_array_sink.is_some() {
                "atomic_create_if_absent_hard_link_same_directory"
            } else {
                "atomic_rename_same_directory"
            }
        }),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_commit_statuses",
        row_export_target_report_evidence_field(targets, reports, |report| {
            if report.has_errors() {
                "not_committed"
            } else {
                "committed"
            }
        }),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_temp_cleanup_statuses",
        row_export_target_report_evidence_field(targets, reports, |report| {
            if report.has_errors() {
                "cleanup_required"
            } else if multi_target {
                "staging_removed_after_commit"
            } else {
                "temp_removed_after_commit"
            }
        }),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_replay_statuses",
        row_export_target_report_evidence_field(targets, reports, |report| {
            if report.has_errors() {
                "not_replayed"
            } else {
                "committed_row_count_recorded"
            }
        }),
    );
    push_field(
        fields,
        "native_vortex_result_export_target_fidelity_statuses",
        row_export_target_report_evidence_field(targets, reports, |report| {
            native_vortex_row_export_fidelity_status(report.output_format)
        }),
    );
    push_bool_field(
        fields,
        "native_vortex_result_export_all_targets_committed",
        all_targets_committed,
    );
    push_field(
        fields,
        "native_vortex_result_export_fanout_atomicity_contract",
        if targets.len() > 1 {
            "all_targets_staged_before_create_if_absent_publication_partial_commits_preserved"
        } else if reports
            .first()
            .is_some_and(|report| report.evidence.native_array_sink.is_some())
        {
            "single_target_atomic_create_if_absent_hard_link_same_directory"
        } else {
            "single_target_same_directory_atomic_rename"
        },
    );
    push_field(
        fields,
        "native_vortex_result_export_partial_write_cleanup_status",
        if all_targets_committed {
            if targets.len() > 1 {
                "not_needed_all_targets_committed"
            } else {
                "not_needed_single_target_committed"
            }
        } else {
            "owned_staging_cleanup_partial_commits_preserved"
        },
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn row_export_target_report_evidence_field(
    targets: &[NativeVortexPrimitiveRowExportTarget],
    reports: &[shardloom_vortex::VortexLocalPrimitiveRowExportReport],
    value: impl Fn(&shardloom_vortex::VortexLocalPrimitiveRowExportReport) -> &'static str,
) -> String {
    targets
        .iter()
        .enumerate()
        .map(|(index, target)| {
            let evidence = match reports.get(index) {
                Some(report) => value(report),
                None => "not_reported",
            };
            format!("{}:{}:{evidence}", target.role, target.format.as_str())
        })
        .collect::<Vec<_>>()
        .join(",")
}

pub(super) fn native_vortex_row_export_fidelity_status(output_format: &str) -> &'static str {
    match output_format {
        "vortex" => "native_vortex_logical_types_preserved_physical_fidelity_reported",
        "parquet" | "arrow-ipc" | "avro" | "orc" => "typed_compatibility_binary_export",
        "json" | "jsonl" | "csv" => "compatibility_text_row_export_type_metadata_not_preserved",
        _ => "unknown_output_format",
    }
}
