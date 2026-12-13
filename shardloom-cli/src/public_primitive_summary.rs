//! Lift only the public primitive counters supplied by the executing provider.
//! Ordering and the one historical name override are part of the field contract.
use super::push_field;
use serde_json::{Map, Value};

pub(crate) fn append_native_scan_column_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveExecutionReport,
) {
    let Some(columns) = &report.scan_columns else {
        return;
    };
    fields.extend([
        ("local_primitive_scan_projection_columns".into(), serde_json::json!(columns.projection_columns).to_string()),
        ("local_primitive_scan_predicate_columns".into(), serde_json::json!(columns.predicate_columns).to_string()),
        ("local_primitive_scan_metadata_completed".into(), columns.metadata_completed.to_string()),
        ("local_primitive_scan_column_scope".into(),
         "executed_provider_rewritten_scan_contract;not_per_column_payload_io_or_decode_measurement".into()),
    ]);
}

pub(crate) fn append_local_primitive_result_summary_evidence_fields(
    fields: &mut Vec<(String, String)>,
    result_summary: Option<&str>,
) {
    let Some(payload) = result_summary.and_then(local_primitive_result_summary_payload) else {
        return;
    };
    let Some(object) = payload.as_object() else {
        return;
    };
    if let Some(work) = object
        .get("aggregate_native_numeric_accessor")
        .and_then(Value::as_object)
    {
        copy_fields(
            fields,
            work,
            "aggregate_native_numeric_accessor_",
            NUMERIC_ACCESSOR,
        );
    }
    if let Some(evidence) = object
        .get("aggregate_encoded_numeric_reduction")
        .and_then(Value::as_object)
    {
        let prefix = "aggregate_encoded_numeric_reduction_";
        if let Some(work) = evidence.get("work").and_then(Value::as_object) {
            copy_fields(fields, work, prefix, ENCODED_REDUCTION);
        }
        copy_fields(fields, evidence, prefix, &["scope"]);
    }
    if let Some(work) = object.get("scan_segment_reuse").and_then(Value::as_object) {
        copy_fields(fields, work, "scan_segment_reuse_", SEGMENT_REUSE);
    }
    if let Some(regional) = object.get("regional_aggregate").and_then(Value::as_object) {
        for (key, value) in regional {
            push_field(
                fields,
                format!("local_primitive_regional_aggregate_{key}"),
                field_value(value),
            );
        }
    }
    copy_fields(fields, object, "", SUMMARY);
}

fn copy_fields(
    fields: &mut Vec<(String, String)>,
    object: &Map<String, Value>,
    prefix: &str,
    keys: &[&str],
) {
    for &key in keys {
        if let Some(value) = object.get(key) {
            let label = match key {
                "topk_retention_after_update" => "group_topk_retention_after_update",
                _ => key,
            };
            push_field(
                fields,
                format!("local_primitive_{prefix}{label}"),
                field_value(value),
            );
        }
    }
}

fn field_value(value: &Value) -> String {
    value
        .as_str()
        .map_or_else(|| value.to_string(), str::to_owned)
}

pub(super) fn local_primitive_result_summary_payload(result_summary: &str) -> Option<Value> {
    let result_summary = result_summary
        .strip_prefix("partitioned_vortex_sources=")
        .and_then(|summary| {
            let (count, summary) = summary.split_once(';')?;
            count.parse::<usize>().ok()?;
            summary.strip_prefix("partitioned_execution_strategy=sequential_capillary_parts;")
        })
        .unwrap_or(result_summary);
    if let Ok(payload) = serde_json::from_str::<Value>(result_summary) {
        return Some(payload);
    }
    let values_index = result_summary.rfind(" values=")?;
    serde_json::from_str::<Value>(&result_summary[values_index + " values=".len()..]).ok()
}

const NUMERIC_ACCESSOR: &[&str] = &[
    "native_decode_calls",
    "rows",
    "source_array_nbytes_estimate",
    "canonical_array_nbytes_estimate",
    "typed_value_bytes_copied",
    "decode_and_typed_copy_nanos",
    "max_source_array_rows",
    "columns",
    "scope",
];

const ENCODED_REDUCTION: &[&str] = &[
    "calls",
    "constant_arrays",
    "run_end_arrays",
    "logical_rows",
    "child_primitive_executions",
    "child_rows",
    "max_child_rows",
    "weighted_value_visits",
    "elapsed_nanos",
    "structural_resolutions",
];

const SEGMENT_REUSE: &[&str] = &[
    "scope",
    "hits",
    "shared_requests",
    "downstream_requests",
    "completed_segments",
    "completed_segment_bytes",
    "completed_segment_bytes_scope",
    "copied_bytes",
    "shared_session_bytes",
    "copy_nanos",
    "copy_timing_scope",
    "evictions",
    "pressure_bypasses",
    "entry_bypasses",
    "oversized_or_empty_bypasses",
    "cancelled_requests",
    "failed_requests",
    "invalidations",
    "peak_entries",
    "closed",
    "retained_entries",
    "in_flight",
    "table_reserved_bytes",
    "retention_limit_bytes",
    "retention_live_owned_bytes",
    "retention_peak_owned_bytes",
    "retention_denied_reservations",
    "session_limit_bytes",
    "session_live_owned_bytes",
    "session_peak_owned_bytes",
    "session_denied_reservations",
    "memory_scope",
    "uncached_replays",
    "discarded_attempt_nanos",
    "uncached_replay_nanos",
    "provider_background_workers",
    "admission_skipped",
    "replay_scope",
];

const SUMMARY: &[&str] = &[
    "aggregate_result_boundary",
    "aggregate_result_serialized_json_round_trip",
    "aggregate_first_pass_scan_next_nanos",
    "aggregate_first_pass_reader_evidence_nanos",
    "aggregate_first_pass_accessor_nanos",
    "aggregate_first_pass_group_update_nanos",
    "aggregate_first_pass_accessor_chunks",
    "aggregate_first_pass_accessor_rows",
    "aggregate_result_finalization_nanos",
    "aggregate_timing_scope",
    "aggregate_provider_background_workers",
    "aggregate_provider_cpu_scope",
    "aggregate_worker_selection",
    "aggregate_worker_selection_source_rows",
    "aggregate_worker_selection_max_rows",
    "aggregate_workers_rows",
    "aggregate_workers_partial_entries",
    "aggregate_workers_submitted_chunks",
    "aggregate_workers_completed_chunks",
    "aggregate_workers_outstanding_chunks",
    "aggregate_workers_peak_outstanding_chunks",
    "aggregate_workers_cpu_ceiling",
    "aggregate_workers_compute_threads",
    "aggregate_workers_provider_background_workers",
    "aggregate_workers_peak_active_workers",
    "aggregate_workers_worker_busy_elapsed_nanos",
    "aggregate_workers_inline_busy_elapsed_nanos",
    "aggregate_workers_canonicalization_work_nanos",
    "aggregate_workers_count_work_nanos",
    "aggregate_workers_caller_merge_nanos",
    "aggregate_workers_caller_join_wait_nanos",
    "aggregate_workers_caller_submit_elapsed_nanos",
    "aggregate_workers_utf8_bytes_hashed",
    "aggregate_workers_equality_comparisons",
    "aggregate_workers_native_dictionary_chunks",
    "aggregate_workers_native_dictionary_values",
    "aggregate_workers_new_global_strings",
    "aggregate_workers_peak_estimated_global_string_bytes",
    "aggregate_workers_native_constant_chunks",
    "aggregate_workers_peak_partial_capacity_bytes",
    "aggregate_workers_shared_live_peak_bytes",
    "aggregate_workers_shared_live_limit_bytes",
    "aggregate_workers_string_pressure_transitions",
    "aggregate_workers_released_histogram_entries",
    "aggregate_workers_retained_interner_values_on_pressure",
    "aggregate_workers_partition_count",
    "aggregate_workers_partition_complete_groups",
    "aggregate_workers_partition_committed_rows",
    "aggregate_workers_partition_lock_wait_nanos",
    "aggregate_workers_partition_reconcile_work_nanos",
    "aggregate_workers_partition_arrange_work_nanos",
    "aggregate_workers_partition_selection_work_nanos",
    "aggregate_workers_partition_equality_comparisons",
    "aggregate_workers_partition_native_handoffs",
    "aggregate_workers_partition_selection_jobs",
    "aggregate_workers_partition_retry_jobs",
    "aggregate_workers_partition_source_replays",
    "aggregate_workers_partition_discarded_input_rows",
    "aggregate_workers_partition_discarded_attempt_nanos",
    "aggregate_workers_partition_source_replay_nanos",
    "aggregate_workers_partition_entry_credit_claim_calls",
    "aggregate_workers_partition_entry_credit_return_calls",
    "aggregate_workers_compound_partition_strings",
    "aggregate_workers_compound_partition_utf8_bytes_copied",
    "aggregate_workers_compound_key_scope",
    "aggregate_workers_distinct_group_reduction_jobs",
    "aggregate_workers_exact_distinct_complete_pairs",
    "aggregate_workers_exact_distinct_committed_rows",
    "aggregate_workers_exact_distinct_partition_comparisons",
    "aggregate_workers_exact_distinct_partition_lock_wait_nanos",
    "aggregate_workers_exact_distinct_partition_reconcile_nanos",
    "aggregate_workers_exact_distinct_group_reduce_nanos",
    "aggregate_workers_exact_distinct_entry_credit_claims",
    "aggregate_workers_exact_distinct_entry_credit_returns",
    "aggregate_workers_exact_distinct_scope",
    "exact_distinct_final_reserved_bytes",
    "exact_distinct_final_reservation_scope",
    "aggregate_workers_scope",
    "group_output_strategy",
    "group_admission_strategy",
    "candidate_groups",
    "peak_buffered_order_candidates",
    "retained_candidate_groups",
    "topk_retention_after_update",
    "materialized_group_value_count",
    "decoded_string_count",
    "aggregate_key_encoding_mode",
    "aggregate_update_strategy",
    "numeric_minute_string_direct_slice_updates",
    "numeric_minute_string_direct_slice_update_rows",
    "expression_fusion_strategy",
    "expression_plan_fingerprint_status",
    "transformed_dictionary_lazy_utf8_minmax_updates",
    "embedded_derived_column_rewrite_status",
    "embedded_derived_column_rewrites",
    "aggregate_accessor_summary",
    "aggregate_accessor_materialization_status",
    "aggregate_vortex_dictionary_accessor_columns",
    "aggregate_chunk_dictionary_accessor_columns",
    "aggregate_primitive_accessor_columns",
    "aggregate_materialized_accessor_columns",
    "aggregate_accessor_blockers",
    "aggregate_accessor_layout_correlation_status",
    "aggregate_accessor_layout_correlation_columns",
    "aggregate_accessor_layout_correlation_blockers",
    "aggregate_accessor_layout_correlation_dictionary_status",
    "aggregate_accessor_layout_correlation_encoding_inventory",
    "compact_group_state_strategy",
    "group_state_mode",
    "group_key_storage",
    "group_key_comparison_strategy",
    "source_order_key_retention",
    "estimated_group_key_storage_bytes",
    "estimated_group_string_storage_bytes",
    "distinct_state_strategy",
    "uniqueness_proof_status",
    "spill_state",
    "sort_provider_background_workers",
    "sort_provider_cpu_scope",
    "sort_scan_split_policy",
    "candidate_rows_seen",
    "retained_candidate_rows",
    "retention_selection_strategy",
    "retention_flush_threshold",
    "late_materialization_chunks_scanned",
    "late_materialization_early_stop_applied",
    "late_materialization_row_index_selection_applied",
    "late_materialization_requested_row_indices",
    "late_materialization_min_selected_source_ordinal",
    "late_materialization_max_selected_source_ordinal",
    "late_materialization_selected_row_refs_used",
    "late_materialization_source_row_id_projection_applied",
    "sort_predicate_strategy",
    "predicate_strategy",
    "string_count_topk_heavy_hitter_second_pass",
    "string_count_topk_late_measure_second_pass",
    "string_count_topk_first_pass_late_measures",
    "string_count_topk_first_pass_late_measure_rows",
    "string_count_topk_first_pass_late_measure_row_cap",
    "string_count_topk_first_pass_late_measure_group_cap",
    "string_count_topk_first_pass_late_measure_disabled",
    "string_count_topk_late_measure_candidate_groups",
    "string_count_topk_heavy_hitter_candidate_groups",
    "string_count_topk_heavy_hitter_capacity",
    "string_count_topk_heavy_hitter_threshold",
    "string_count_topk_heavy_hitter_exact_proof",
    "string_count_topk_heavy_hitter_exact_counts_source",
    "string_count_topk_first_pass_exact_histogram_enabled",
    "string_count_topk_first_pass_exact_histogram_promoted",
    "string_count_topk_first_pass_exact_histogram_disabled",
    "string_count_topk_first_pass_exact_histogram_entries",
    "string_count_topk_first_pass_exact_histogram_entry_budget",
    "string_count_topk_first_pass_exact_histogram_input_rows",
    "string_count_topk_first_pass_exact_histogram_input_values",
    "string_count_topk_candidate_signature_prefilter",
    "string_count_topk_candidate_code_prefilter",
    "string_count_topk_candidate_free_chunks_skipped",
    "string_count_topk_candidate_free_rows_skipped",
    "numeric_utf8_topk_heavy_hitter_second_pass",
    "numeric_utf8_topk_heavy_hitter_candidate_groups",
    "numeric_utf8_topk_heavy_hitter_capacity",
    "numeric_utf8_topk_heavy_hitter_threshold",
    "numeric_utf8_topk_heavy_hitter_exact_proof",
    "numeric_utf8_topk_candidate_code_prefilter",
    "numeric_utf8_topk_candidate_free_chunks_skipped",
    "numeric_utf8_topk_candidate_free_rows_skipped",
    "numeric_pair_late_measure_near_unique_directory_updates",
    "numeric_pair_late_measure_near_unique_rows",
    "numeric_pair_late_measure_near_unique_seen_keys",
    "numeric_pair_late_measure_near_unique_duplicate_keys",
    "numeric_pair_late_measure_near_unique_directory_released_before_second_pass",
    "grouped_count_distinct_pair_preunion_updates",
    "grouped_count_distinct_pair_preunion_input_rows",
    "grouped_count_distinct_pair_preunion_unique_pairs",
    "grouped_count_distinct_pair_preunion_chunk_group_partials",
    "grouped_count_distinct_pair_preunion_chunk_groups",
    "grouped_count_distinct_pair_preunion_duplicate_rows_elided",
    "string_count_distinct_topk_heavy_hitter_second_pass",
    "string_count_distinct_topk_heavy_hitter_candidate_groups",
    "string_count_distinct_topk_heavy_hitter_capacity",
    "string_count_distinct_topk_heavy_hitter_threshold",
    "string_count_distinct_topk_heavy_hitter_exact_proof",
    "string_count_distinct_topk_exact_sets_source",
    "string_count_distinct_topk_first_pass_exact_sets",
    "string_count_distinct_topk_first_pass_exact_sets_disabled",
    "string_count_distinct_topk_first_pass_exact_set_entries",
    "string_count_distinct_topk_first_pass_exact_set_entry_budget",
    "string_count_distinct_topk_candidate_signature_prefilter",
    "string_count_distinct_topk_candidate_code_prefilter",
    "string_count_distinct_topk_candidate_free_chunks_skipped",
    "string_count_distinct_topk_candidate_free_rows_skipped",
];
