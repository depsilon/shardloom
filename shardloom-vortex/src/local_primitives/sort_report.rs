//! Produce the same sort work evidence for every input multiplicity and sink.

use super::{
    DatasetUri, LocalVortexRowsScan, LocalVortexScan, ResidualPredicateMaterialization, Result,
    UniversalInputSource, VortexSortTiePolicy, parallel_sort_topk::State,
    plan_vortex_reader_generated_prepared_batch_envelopes, result_batch::Rows, sort_input::Plan,
    sort_payload::Delivery, sort_row_candidate_value_column_names, sort_scan::Observed,
};

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn finish(
    plan: Plan<'_>,
    source_uri: &DatasetUri,
    state: State,
    observed: Observed,
    result_rows: Rows,
    delivery: &Delivery,
    spill_report: Option<crate::VortexSortSpillReport>,
    native_output: bool,
) -> Result<LocalVortexRowsScan> {
    let Plan {
        sort: sort_rows,
        policy,
        late: late_materialization_policy,
        source_rows: source_row_count,
        outputs: output_columns,
        keys,
        bounds,
        ..
    } = plan;
    let Observed {
        layout: mut embedded_layout,
        filter: filter_pushdown_applied,
        projection: projection_pushdown_applied,
        rewrites,
        splits: scan_split_policy,
    } = observed;
    let State {
        rows: selected_rows,
        reader_splits,
        max_chunk_rows,
        pruned_chunks: topk_threshold_pruned_chunks,
        pruned_rows: topk_threshold_pruned_rows,
        native_work: native_sort_work,
        candidates,
        ..
    } = state;
    let arrays_read_count = reader_splits.len();
    let limit = bounds.limit;
    let retained_cap = bounds.retained;
    let retention_flush_threshold = keys.flush_threshold;
    let wide_output_second_pass = late_materialization_policy.enabled;
    let source_row_id_projection_applied = keys.source_id.is_some();
    let candidate_value_columns =
        sort_row_candidate_value_column_names(&keys.columns, &keys.value_indices)?;
    let selection_strategy = if spill_report.is_some() {
        "native_numeric_sort_runs"
    } else if sort_rows.tie_policy == VortexSortTiePolicy::All {
        "tie_expansion_full_sort"
    } else if !keys.uniform {
        "full_sort"
    } else {
        "capillary_select_nth_retention_window"
    };
    let source_row_id_projection_status = if source_row_id_projection_applied {
        ";source_row_id_projection=vortex_row_idx"
    } else {
        ""
    };
    embedded_layout.late_materialization_status = if wide_output_second_pass {
        format!(
            "row_ref_final_k_materialization;reason={};payload_columns={};retained_cap={retained_cap}{source_row_id_projection_status}",
            late_materialization_policy.reason, late_materialization_policy.payload_column_count
        )
    } else {
        format!(
            "candidate_payload_materialization;reason={};payload_columns={}",
            late_materialization_policy.reason, late_materialization_policy.payload_column_count
        )
    };

    let result_row_count = result_rows.len();
    let source = UniversalInputSource::from_dataset_uri(source_uri.clone())?;
    // Native operators consume the original provider arrays. Preserve reader/source
    // certificates without retaining a second, unused set of executable values.
    let reader_generated_prepared_batch_report =
        plan_vortex_reader_generated_prepared_batch_envelopes(&source, &reader_splits);
    let spill_json = spill_report.as_ref().map(|spill| serde_json::json!({
        "workspace": spill.workspace,
        "quota_bytes": spill.quota_bytes,
        "memory_bytes": spill.memory_bytes,
        "peak_reserved_bytes": spill.peak_reserved_bytes,
        "peak_disk_bytes": spill.peak_disk_bytes,
        "runs_written": spill.runs_written,
        "runs_validated": spill.runs_validated,
        "merge_passes": spill.merge_passes,
        "run_block_rows": spill.run_block_rows,
        "merge_fan_in": spill.merge_fan_in,
        "max_open_runs": spill.max_open_runs,
        "owned_cleanup_completed": spill.owned_cleanup_completed,
        "reservation_scope": "owned_sort_candidates_merge_batches_run_metadata_checksum_scratch_excludes_source_provider_and_output_payload"
    }));
    let mut result_summary = serde_json::json!({
        "rows": result_rows.len(),
        "order_by": sort_rows
            .order_by
            .iter()
            .map(crate::VortexAggregateOrderExpr::summary)
            .collect::<Vec<_>>()
            .join(","),
        "offset": sort_rows.offset,
        "tie_policy": sort_rows.tie_policy.as_str(),
        "bounded_topk_strategy": selection_strategy,
        "wide_output_second_pass": wide_output_second_pass,
        "late_output_materialization": wide_output_second_pass,
        "row_ref_topk_materialization_policy": late_materialization_policy.reason,
        "late_materialization_payload_columns": late_materialization_policy.payload_column_count,
        "late_materialization_retained_cap": retained_cap,
        "late_materialization_source_row_count": source_row_count,
        "late_materialization_chunks_scanned": delivery.chunks_scanned,
        "late_materialization_early_stop_applied": false,
        "late_materialization_row_index_selection_applied": delivery.requested_row_indices > 0,
        "late_materialization_requested_row_indices": delivery.requested_row_indices,
        "late_materialization_min_selected_source_ordinal": delivery.min_selected_source_ordinal,
        "late_materialization_max_selected_source_ordinal": delivery.max_selected_source_ordinal,
        "late_materialization_selected_row_refs_used": delivery.requested_row_indices > 0,
        "late_materialization_source_row_id_projection_applied": source_row_id_projection_applied,
        "sort_predicate_strategy": if source_row_id_projection_applied { "vortex_filter_pushdown_with_row_idx" } else if filter_pushdown_applied { "vortex_filter_pushdown" } else { "none" },
        "candidate_rows_seen": selected_rows,
        "retained_candidate_rows": candidates.len(),
        "retention_selection_strategy": selection_strategy,
        "retention_flush_threshold": retention_flush_threshold,
        "topk_threshold_pruned_chunks": topk_threshold_pruned_chunks,
        "topk_threshold_pruned_rows": topk_threshold_pruned_rows,
        "native_sort_block": native_sort_work.summary(),
        "sort_scan_split_policy": scan_split_policy,
        "sort_candidate_value_strategy": if wide_output_second_pass {
            "order_key_only_row_ref_candidates"
        } else {
            "projected_payload_candidates"
        },
        "sort_candidate_value_column_count": candidate_value_columns.len(),
        "sort_candidate_value_columns": candidate_value_columns,
        "values": serde_json::Value::Null,
        "native_sort_spill": spill_json,
    });
    result_summary["values"] = result_rows.values;
    if native_output {
        result_summary["aggregate_result_boundary"] =
            "owned_native_columns_from_completed_state".into();
        result_summary["aggregate_result_serialized_json_round_trip"] = false.into();
    }

    if !rewrites.is_empty() {
        result_summary["embedded_derived_column_rewrite_status"] = "applied".into();
        result_summary["embedded_derived_column_rewrites"] = serde_json::json!(&rewrites);
    }
    Ok(LocalVortexRowsScan {
        scan: LocalVortexScan {
            source_row_count,
            result_row_count,
            pre_limit_result_row_count: selected_rows,
            arrays_read_count,
            reader_splits,
            reader_generated_prepared_batch_report,
            control_plane_micros: 0,
            evidence_collection_micros: 0,
            max_chunk_rows,
            resource_envelope: policy.resource_envelope(),
            max_parallelism_requested: policy.max_parallelism,
            scan_concurrency_per_worker: policy.scan_concurrency_per_worker(),
            projected_columns: output_columns,
            filter_pushdown_applied,
            projection_pushdown_applied,
            residual_predicate_materialization: ResidualPredicateMaterialization::from_flags(
                false, false,
            ),
            source_order_limit: Some(limit),
            embedded_layout,
            embedded_derived_column_rewrites: rewrites,
        },
        result_summary: result_summary.to_string(),
        spill_report,
    })
}
