//! Separate metadata availability from consultation and work actually eliminated.
use super::{push_bool_field, push_field};

#[allow(clippy::too_many_lines)]
pub(super) fn append_local_primitive_embedded_layout_fields(
    fields: &mut Vec<(String, String)>,
    embedded_layout: &shardloom_vortex::VortexLocalPrimitiveEmbeddedLayoutReport,
) {
    push_field(
        fields,
        "local_primitive_embedded_layout_schema_version",
        &embedded_layout.schema_version,
    );
    push_field(
        fields,
        "local_primitive_embedded_layout_status",
        &embedded_layout.status,
    );
    push_field(
        fields,
        "local_primitive_footer_row_count",
        embedded_layout.footer_row_count.to_string(),
    );
    push_field(
        fields,
        "local_primitive_footer_segment_count",
        embedded_layout.footer_segment_count.to_string(),
    );
    push_bool_field(
        fields,
        "local_primitive_footer_statistics_available",
        embedded_layout.footer_statistics_available,
    );
    push_field(
        fields,
        "local_primitive_footer_statistics_status",
        &embedded_layout.footer_statistics_status,
    );
    push_field(
        fields,
        "local_primitive_footer_approx_bytes",
        embedded_layout
            .footer_approx_bytes
            .map_or_else(|| "none".to_string(), |value| value.to_string()),
    );
    push_field(
        fields,
        "local_primitive_footer_dtype_summary",
        &embedded_layout.footer_dtype_summary,
    );
    push_field(
        fields,
        "local_primitive_footer_layout_summary",
        &embedded_layout.footer_layout_summary,
    );
    push_field(
        fields,
        "local_primitive_root_layout_encoding",
        &embedded_layout.root_layout_encoding,
    );
    push_field(
        fields,
        "local_primitive_layout_encoding_inventory",
        &embedded_layout.layout_encoding_inventory,
    );
    push_field(
        fields,
        "local_primitive_layout_inventory_scope",
        &embedded_layout.layout_inventory_scope,
    );
    push_field(
        fields,
        "local_primitive_layout_inventory_nodes_inspected",
        embedded_layout.layout_inventory_nodes_inspected.to_string(),
    );
    push_field(
        fields,
        "local_primitive_per_column_metadata_contract",
        &embedded_layout.per_column_metadata_contract,
    );
    push_field(
        fields,
        "local_primitive_segment_membership_status",
        &embedded_layout.segment_membership_status,
    );
    push_field(
        fields,
        "local_primitive_domain_dictionary_status",
        &embedded_layout.domain_dictionary_status,
    );
    push_field(
        fields,
        "local_primitive_derived_layout_stats_status",
        &embedded_layout.derived_layout_stats_status,
    );
    push_field(
        fields,
        "local_primitive_row_position_locality_status",
        &embedded_layout.row_position_locality_status,
    );
    push_field(
        fields,
        "local_primitive_layout_reader_cache_status",
        &embedded_layout.layout_reader_cache_status,
    );
    push_bool_field(
        fields,
        "local_primitive_metadata_persisted_in_artifact",
        embedded_layout.metadata_persisted_in_artifact,
    );
    push_bool_field(
        fields,
        "local_primitive_metadata_first_pruning_available",
        embedded_layout.metadata_first_pruning_available,
    );
    push_field(
        fields,
        "local_primitive_metadata_elimination_stage",
        "after_vortex_normalization_before_operator_execution",
    );
    push_field(
        fields,
        "local_primitive_metadata_elimination_outcome",
        local_primitive_metadata_elimination_outcome(embedded_layout),
    );
    push_bool_field(
        fields,
        "local_primitive_metadata_elimination_attempted",
        embedded_layout.metadata_persisted_in_artifact,
    );
    push_bool_field(
        fields,
        "local_primitive_metadata_first_pruning_consulted",
        embedded_layout.metadata_first_pruning_consulted,
    );
    push_bool_field(
        fields,
        "local_primitive_metadata_pruned_entire_input",
        embedded_layout.metadata_pruned_entire_input,
    );
    push_field(
        fields,
        "local_primitive_selected_segment_count",
        embedded_layout.selected_segment_count.to_string(),
    );
    push_field(
        fields,
        "local_primitive_skipped_segment_count",
        embedded_layout.skipped_segment_count.to_string(),
    );
    push_field(
        fields,
        "local_primitive_rows_avoided_by_metadata",
        if embedded_layout.metadata_pruned_entire_input {
            embedded_layout.footer_row_count.to_string()
        } else {
            "0".to_string()
        },
    );
    push_bool_field(
        fields,
        "local_primitive_decode_avoided_by_metadata",
        embedded_layout.metadata_pruned_entire_input
            || embedded_layout
                .planner_consumption_status
                .contains("metadata_row_count"),
    );
    push_bool_field(
        fields,
        "local_primitive_materialization_avoided_by_metadata",
        embedded_layout.metadata_pruned_entire_input,
    );
    push_bool_field(
        fields,
        "local_primitive_vortex_file_stats_reader_available",
        embedded_layout.vortex_file_stats_reader_available,
    );
    push_field(
        fields,
        "local_primitive_planner_consumption_status",
        &embedded_layout.planner_consumption_status,
    );
    push_field(
        fields,
        "local_primitive_operator_selection_metadata_status",
        &embedded_layout.operator_selection_metadata_status,
    );
    push_field(
        fields,
        "local_primitive_dictionary_encoding_policy",
        &embedded_layout.dictionary_encoding_policy,
    );
    push_field(
        fields,
        "local_primitive_late_materialization_status",
        &embedded_layout.late_materialization_status,
    );
    push_bool_field(
        fields,
        "local_primitive_no_query_answer_cache",
        embedded_layout.no_query_answer_cache,
    );
}

fn local_primitive_metadata_elimination_outcome(
    embedded_layout: &shardloom_vortex::VortexLocalPrimitiveEmbeddedLayoutReport,
) -> &'static str {
    if !embedded_layout.metadata_persisted_in_artifact {
        return "metadata_unavailable_operator_execution_required";
    }
    if embedded_layout.metadata_pruned_entire_input {
        return "metadata_pruned_entire_input";
    }
    if embedded_layout
        .planner_consumption_status
        .contains("metadata_row_count")
    {
        return "metadata_answered_without_row_scan";
    }
    if embedded_layout.metadata_first_pruning_consulted {
        return "metadata_consulted_operator_execution_required";
    }
    if embedded_layout.metadata_first_pruning_available {
        return "metadata_available_not_consulted_for_this_shape";
    }
    "metadata_recorded_for_operator_selection"
}
