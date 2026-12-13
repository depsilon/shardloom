//! Resource grants, reservations and actual spill evidence for local operators.
use super::{push_bool_field, push_field};

#[allow(clippy::too_many_lines)]
pub(super) fn append_local_primitive_resource_envelope_fields(
    fields: &mut Vec<(String, String)>,
    resource_envelope: &shardloom_vortex::VortexLocalPrimitiveResourceEnvelope,
) {
    crate::execution_resources::append_declaration_fields(
        fields,
        resource_envelope.declared_resources,
    );
    push_field(
        fields,
        "local_primitive_resource_envelope_schema_version",
        shardloom_vortex::VortexLocalPrimitiveResourceEnvelope::SCHEMA_VERSION,
    );
    push_field(
        fields,
        "local_primitive_resource_envelope_summary",
        resource_envelope.compact_summary(),
    );
    push_field(
        fields,
        "local_primitive_resource_memory_gb",
        resource_envelope
            .memory_gb
            .map_or_else(|| "unavailable".into(), |value| value.to_string()),
    );
    push_field(
        fields,
        "local_primitive_resource_memory_budget_bytes",
        resource_envelope.memory_budget_bytes.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_max_parallelism",
        resource_envelope.max_parallelism.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_scan_concurrency_per_worker",
        resource_envelope.scan_concurrency_per_worker.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_capillary_unit_target_rows",
        resource_envelope.capillary_unit_target_rows.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_group_state_soft_item_budget",
        resource_envelope.group_state_soft_item_budget.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_string_topk_heavy_hitter_capacity",
        resource_envelope
            .string_topk_heavy_hitter_capacity
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_numeric_utf8_topk_heavy_hitter_capacity",
        resource_envelope
            .numeric_utf8_topk_heavy_hitter_capacity
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_spill_threshold_bytes",
        resource_envelope.spill_threshold_bytes.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_sort_retention_flush_multiplier",
        resource_envelope
            .sort_retention_flush_multiplier
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_sort_retention_flush_slack_rows",
        resource_envelope
            .sort_retention_flush_slack_rows
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_writer_row_block_target_rows",
        resource_envelope.writer_row_block_target_rows.to_string(),
    );
    push_field(
        fields,
        "local_primitive_resource_writer_coalescing_target_bytes",
        resource_envelope.writer_coalescing_target_bytes.to_string(),
    );
}

pub(super) fn append_local_primitive_physical_policy_fields(
    fields: &mut Vec<(String, String)>,
    physical_policy: &shardloom_vortex::VortexLocalPrimitivePhysicalPolicyReport,
) {
    push_field(
        fields,
        "local_primitive_physical_policy_schema_version",
        &physical_policy.schema_version,
    );
    push_field(
        fields,
        "local_primitive_physical_policy_summary",
        physical_policy.compact_summary(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_id",
        &physical_policy.policy_id,
    );
    push_field(
        fields,
        "local_primitive_physical_policy_route_family",
        &physical_policy.route_family,
    );
    push_field(
        fields,
        "local_primitive_physical_policy_state_pressure_reason",
        &physical_policy.state_pressure_reason,
    );
    push_field(
        fields,
        "local_primitive_physical_policy_requested_max_parallelism",
        physical_policy.requested_max_parallelism.to_string(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_selected_max_parallelism",
        physical_policy.selected_max_parallelism.to_string(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_selected_scan_concurrency_per_worker",
        physical_policy
            .selected_scan_concurrency_per_worker
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_selected_group_state_soft_item_budget",
        physical_policy
            .selected_group_state_soft_item_budget
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_selected_string_topk_heavy_hitter_capacity",
        physical_policy
            .selected_string_topk_heavy_hitter_capacity
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_selected_numeric_utf8_topk_heavy_hitter_capacity",
        physical_policy
            .selected_numeric_utf8_topk_heavy_hitter_capacity
            .to_string(),
    );
    push_field(
        fields,
        "local_primitive_physical_policy_rejected_alternatives",
        physical_policy.rejected_alternatives.join(","),
    );
    push_bool_field(
        fields,
        "local_primitive_physical_policy_row_ref_retention_enabled",
        physical_policy.row_ref_retention_enabled,
    );
    push_bool_field(
        fields,
        "local_primitive_physical_policy_writer_coalescing_enabled",
        physical_policy.writer_coalescing_enabled,
    );
}

pub(super) fn append_local_primitive_state_budget_fields(
    fields: &mut Vec<(String, String)>,
    state_budget: &shardloom_vortex::VortexLocalPrimitiveStateBudgetReport,
) {
    push_field(
        fields,
        "local_primitive_state_budget_schema_version",
        &state_budget.schema_version,
    );
    push_bool_field(
        fields,
        "local_primitive_state_budget_required",
        state_budget.state_budget_required,
    );
    push_field(
        fields,
        "local_primitive_state_budget_status",
        &state_budget.state_budget_status,
    );
    push_field(
        fields,
        "local_primitive_state_pressure_class",
        &state_budget.state_pressure_class,
    );
    push_field(
        fields,
        "local_primitive_state_family",
        &state_budget.state_family,
    );
    push_field(
        fields,
        "local_primitive_capillary_work_units",
        state_budget.capillary_work_units.join(","),
    );
    push_field(
        fields,
        "local_primitive_pulseweave_pressure_signals",
        state_budget.pulseweave_pressure_signals.join(","),
    );
    push_field(
        fields,
        "local_primitive_observed_state_items",
        state_budget.observed_state_items.to_string(),
    );
    push_field(
        fields,
        "local_primitive_estimated_state_items",
        state_budget
            .estimated_state_items
            .map_or_else(|| "none".to_string(), |value| value.to_string()),
    );
    push_field(
        fields,
        "local_primitive_budget_scope",
        &state_budget.budget_scope,
    );
    push_field(
        fields,
        "local_primitive_spill_policy",
        &state_budget.spill_policy,
    );
    push_bool_field(
        fields,
        "local_primitive_spill_required",
        state_budget.spill_required,
    );
    push_bool_field(
        fields,
        "local_primitive_spill_supported",
        state_budget.spill_supported,
    );
    push_bool_field(
        fields,
        "local_primitive_spill_io_performed",
        state_budget.spill_io_performed,
    );
    push_bool_field(
        fields,
        "local_primitive_fail_closed_if_spill_required",
        state_budget.fail_closed_if_spill_required,
    );
    push_field(
        fields,
        "local_primitive_state_budget_diagnostic_code",
        &state_budget.diagnostic_code,
    );
    push_field(
        fields,
        "local_primitive_state_budget_next_action",
        &state_budget.next_action,
    );
    if let Some(spill) = &state_budget.native_aggregate_spill {
        append_native_aggregate_spill_fields(fields, spill);
    }
    if let Some(spill) = &state_budget.native_weighted_count_spill {
        append_native_weighted_count_spill_fields(fields, spill);
    }
    if let Some(spill) = &state_budget.native_sort_spill {
        append_native_sort_spill_fields(fields, spill);
    }
}

fn append_native_sort_spill_fields(
    fields: &mut Vec<(String, String)>,
    spill: &shardloom_vortex::VortexSortSpillReport,
) {
    let prefix = "local_primitive_native_sort_spill_";
    push_field(
        fields,
        format!("{prefix}workspace"),
        spill.workspace.display().to_string(),
    );
    for (name, value) in [
        ("quota_bytes", spill.quota_bytes),
        ("memory_bytes", spill.memory_bytes),
        ("peak_reserved_bytes", spill.peak_reserved_bytes),
        ("peak_disk_bytes", spill.peak_disk_bytes),
        ("runs_written", spill.runs_written),
        ("runs_validated", spill.runs_validated),
        ("merge_passes", spill.merge_passes),
    ] {
        push_field(fields, format!("{prefix}{name}"), value.to_string());
    }
    for (name, value) in [
        ("run_block_rows", spill.run_block_rows),
        ("merge_fan_in", spill.merge_fan_in),
        ("max_open_runs", spill.max_open_runs),
    ] {
        push_field(fields, format!("{prefix}{name}"), value.to_string());
    }
    push_bool_field(
        fields,
        format!("{prefix}owned_cleanup_completed"),
        spill.owned_cleanup_completed,
    );
}

fn append_native_weighted_count_spill_fields(
    fields: &mut Vec<(String, String)>,
    spill: &shardloom_vortex::VortexWeightedCountSpillReport,
) {
    let prefix = "local_primitive_native_weighted_count_spill_";
    push_field(fields, format!("{prefix}family"), &spill.family);
    push_field(fields, format!("{prefix}key_order"), &spill.key_order);
    push_field(
        fields,
        format!("{prefix}workspace"),
        spill.workspace.display().to_string(),
    );
    for (name, value) in [
        ("quota_bytes", spill.quota_bytes),
        ("memory_bytes", spill.memory_bytes),
        ("peak_reserved_bytes", spill.peak_reserved_bytes),
        ("peak_disk_bytes", spill.peak_disk_bytes),
        ("runs_written", spill.runs_written),
        ("runs_validated", spill.runs_validated),
        ("merge_passes", spill.merge_passes),
        ("source_rows", spill.source_rows),
        ("source_records", spill.source_records),
        ("initial_run_records", spill.initial_run_records),
        ("native_records_written", spill.native_records_written),
        ("native_bytes_written", spill.native_bytes_written),
        ("groups", spill.groups),
        ("source_text_bytes_copied", spill.source_text_bytes_copied),
        ("encoded_text_bytes_copied", spill.encoded_text_bytes_copied),
        (
            "merge_head_text_bytes_copied",
            spill.merge_head_text_bytes_copied,
        ),
        (
            "selection_text_bytes_copied",
            spill.selection_text_bytes_copied,
        ),
    ] {
        push_field(fields, format!("{prefix}{name}"), value.to_string());
    }
    for (name, value) in [
        ("buffer_capacity_records", spill.buffer_capacity_records),
        (
            "buffer_capacity_text_bytes",
            spill.buffer_capacity_text_bytes,
        ),
        ("min_run_block_rows", spill.min_run_block_rows),
        ("max_run_block_rows", spill.max_run_block_rows),
        ("max_run_key_bytes", spill.max_run_key_bytes),
        ("max_admitted_key_bytes", spill.max_admitted_key_bytes),
        ("merge_fan_in", spill.merge_fan_in),
    ] {
        push_field(fields, format!("{prefix}{name}"), value.to_string());
    }
    push_bool_field(
        fields,
        format!("{prefix}owned_cleanup_completed"),
        spill.owned_cleanup_completed,
    );
    push_field(
        fields,
        format!("{prefix}scope"),
        "explicit_weighted_complete_key_count_policy;query_pool_parent_envelope_through_source_validation;bounded_records_utf8_arena_run_metadata_merge_and_eof_selection;actual_per_run_geometry;lazy_owned_workspace;source_provider_JSON_and_RSS_separate",
    );
}

fn append_native_aggregate_spill_fields(
    fields: &mut Vec<(String, String)>,
    spill: &shardloom_vortex::VortexAggregateSpillReport,
) {
    let prefix = "local_primitive_native_aggregate_spill_";
    push_field(fields, format!("{prefix}family"), &spill.family);
    push_field(
        fields,
        format!("{prefix}workspace"),
        spill.workspace.display().to_string(),
    );
    for (name, value) in [
        ("quota_bytes", spill.quota_bytes),
        ("memory_bytes", spill.memory_bytes),
        ("peak_reserved_bytes", spill.peak_reserved_bytes),
        ("peak_disk_bytes", spill.peak_disk_bytes),
        ("runs_written", spill.runs_written),
        ("runs_validated", spill.runs_validated),
        ("merge_passes", spill.merge_passes),
        ("source_rows", spill.source_rows),
        ("complete_pairs", spill.complete_pairs),
    ] {
        push_field(fields, format!("{prefix}{name}"), value.to_string());
    }
    for (name, value) in [
        ("groups", spill.groups),
        ("buffer_capacity_pairs", spill.buffer_capacity_pairs),
        ("run_block_rows", spill.run_block_rows),
        ("merge_fan_in", spill.merge_fan_in),
    ] {
        push_field(fields, format!("{prefix}{name}"), value.to_string());
    }
    push_bool_field(
        fields,
        format!("{prefix}owned_cleanup_completed"),
        spill.owned_cleanup_completed,
    );
    push_field(
        fields,
        format!("{prefix}scope"),
        "explicit_exact_integer_distinct_policy;query_pool_parent_envelope_retained_through_result;child_pool_owned_buffer_runs_merge_and_selected_state;workspace_created_only_when_buffer_flush_requires_it;provider_transients_and_process_rss_not_bounded",
    );
}

#[allow(clippy::too_many_lines)]
pub(super) fn append_local_primitive_memory_admission_fields(
    fields: &mut Vec<(String, String)>,
    resource_envelope: &shardloom_vortex::VortexLocalPrimitiveResourceEnvelope,
    state_budget: &shardloom_vortex::VortexLocalPrimitiveStateBudgetReport,
) {
    push_field(
        fields,
        "local_primitive_memory_admission_schema_version",
        "shardloom.memory_admission.v1",
    );
    push_field(
        fields,
        "local_primitive_memory_admission_scope",
        "public_local_vortex_primitive_state_budget",
    );
    push_bool_field(
        fields,
        "local_primitive_memory_reservation_required",
        state_budget.state_budget_required,
    );
    push_field(
        fields,
        "local_primitive_memory_reservation_owner_class",
        local_primitive_memory_owner_class(&state_budget.state_family).as_str(),
    );
    push_field(
        fields,
        "local_primitive_memory_reservation_owner_label",
        &state_budget.state_family,
    );

    let requested_bytes = local_primitive_memory_reservation_request_bytes(state_budget);
    push_field(
        fields,
        "local_primitive_memory_admission_measurement_basis",
        if state_budget.native_sort_spill.is_some() {
            "post_execution_descriptor_check_of_measured_sort_spill_peak;runtime_scope_owned_candidates_merge_batches_run_metadata_checksum_scratch"
        } else if state_budget.native_aggregate_spill.is_some()
            || state_budget.native_weighted_count_spill.is_some()
        {
            "post_execution_descriptor_check_of_measured_aggregate_spill_peak;runtime_query_pool_parent_envelope_and_child_pool_owned_state_reported_separately"
        } else {
            "post_execution_descriptor_check_not_runtime_allocation_enforcement"
        },
    );
    push_field(
        fields,
        "local_primitive_memory_reservation_requested_bytes",
        requested_bytes.to_string(),
    );

    if requested_bytes == 0 {
        push_field(
            fields,
            "local_primitive_memory_reservation_status",
            "not_required",
        );
        push_field(
            fields,
            "local_primitive_memory_admission_decision",
            "not_requested",
        );
        push_field(fields, "local_primitive_memory_pressure_before", "normal");
        push_field(fields, "local_primitive_memory_pressure_after", "normal");
        push_field(fields, "local_primitive_memory_reserved_before_bytes", "0");
        push_field(fields, "local_primitive_memory_reserved_after_bytes", "0");
        push_field(fields, "local_primitive_memory_granted_bytes", "0");
        push_bool_field(fields, "local_primitive_memory_fail_before_oom", false);
        push_bool_field(
            fields,
            "local_primitive_memory_reservation_release_performed",
            false,
        );
        push_field(
            fields,
            "local_primitive_memory_reserved_after_release_bytes",
            "0",
        );
        push_bool_field(fields, "local_primitive_memory_fallback_attempted", false);
        return;
    }

    let Ok(budget) = shardloom_exec::MemoryBudget::new(shardloom_exec::ByteSize::from_bytes(
        resource_envelope.memory_budget_bytes,
    )) else {
        append_local_primitive_memory_admission_error_fields(fields, "invalid_budget");
        return;
    };
    let owner_class = local_primitive_memory_owner_class(&state_budget.state_family);
    let Ok(owner) = shardloom_exec::MemoryOwner::new(
        owner_class,
        format!("local_vortex_primitive.{}", state_budget.state_family),
    ) else {
        append_local_primitive_memory_admission_error_fields(fields, "invalid_owner");
        return;
    };
    let Ok(reservation_id) =
        shardloom_exec::MemoryReservationId::new("public_local_vortex_primitive_state")
    else {
        append_local_primitive_memory_admission_error_fields(fields, "invalid_reservation_id");
        return;
    };

    let mut pool = shardloom_exec::MemoryPoolPlan::new(budget);
    let Ok(report) = pool.admit_reservation(
        reservation_id.clone(),
        owner,
        shardloom_exec::ByteSize::from_bytes(requested_bytes),
    ) else {
        append_local_primitive_memory_admission_error_fields(fields, "admission_error");
        return;
    };

    push_field(
        fields,
        "local_primitive_memory_reservation_status",
        report.reservation.status.as_str(),
    );
    push_field(
        fields,
        "local_primitive_memory_admission_decision",
        report.decision.as_str(),
    );
    push_field(
        fields,
        "local_primitive_memory_pressure_before",
        report.pressure_before.as_str(),
    );
    push_field(
        fields,
        "local_primitive_memory_pressure_after",
        report.pressure_after.as_str(),
    );
    push_field(
        fields,
        "local_primitive_memory_reserved_before_bytes",
        report.reserved_before.as_bytes().to_string(),
    );
    push_field(
        fields,
        "local_primitive_memory_reserved_after_bytes",
        report.reserved_after.as_bytes().to_string(),
    );
    push_field(
        fields,
        "local_primitive_memory_granted_bytes",
        report.reservation.granted.as_bytes().to_string(),
    );
    push_bool_field(
        fields,
        "local_primitive_memory_fail_before_oom",
        report.fail_before_oom,
    );
    push_bool_field(
        fields,
        "local_primitive_memory_fallback_attempted",
        report.fallback_attempted,
    );

    let release_performed =
        report.granted_decision() && pool.release_reservation(&reservation_id).is_ok();
    push_bool_field(
        fields,
        "local_primitive_memory_reservation_release_performed",
        release_performed,
    );
    push_field(
        fields,
        "local_primitive_memory_reserved_after_release_bytes",
        pool.reserved_bytes().as_bytes().to_string(),
    );
}

fn append_local_primitive_memory_admission_error_fields(
    fields: &mut Vec<(String, String)>,
    status: &str,
) {
    push_field(fields, "local_primitive_memory_reservation_status", status);
    push_field(
        fields,
        "local_primitive_memory_admission_decision",
        "not_requested",
    );
    push_field(fields, "local_primitive_memory_pressure_before", "unknown");
    push_field(fields, "local_primitive_memory_pressure_after", "unknown");
    push_field(fields, "local_primitive_memory_reserved_before_bytes", "0");
    push_field(fields, "local_primitive_memory_reserved_after_bytes", "0");
    push_field(fields, "local_primitive_memory_granted_bytes", "0");
    push_bool_field(fields, "local_primitive_memory_fail_before_oom", true);
    push_bool_field(
        fields,
        "local_primitive_memory_reservation_release_performed",
        false,
    );
    push_field(
        fields,
        "local_primitive_memory_reserved_after_release_bytes",
        "0",
    );
    push_bool_field(fields, "local_primitive_memory_fallback_attempted", false);
}

fn local_primitive_memory_reservation_request_bytes(
    state_budget: &shardloom_vortex::VortexLocalPrimitiveStateBudgetReport,
) -> u64 {
    if let Some(spill) = &state_budget.native_sort_spill {
        return spill.peak_reserved_bytes;
    }
    if let Some(spill) = &state_budget.native_aggregate_spill {
        return spill.peak_reserved_bytes;
    }
    if let Some(spill) = &state_budget.native_weighted_count_spill {
        return spill.peak_reserved_bytes;
    }
    if !state_budget.state_budget_required {
        return 0;
    }
    let item_count = state_budget
        .estimated_state_items
        .unwrap_or(state_budget.observed_state_items)
        .max(state_budget.observed_state_items)
        .max(1);
    item_count.saturating_mul(128)
}

fn local_primitive_memory_owner_class(state_family: &str) -> shardloom_exec::OperatorMemoryClass {
    if state_family.contains("aggregate") || state_family.contains("group") {
        shardloom_exec::OperatorMemoryClass::Aggregate
    } else if state_family.contains("sort") || state_family.contains("top") {
        shardloom_exec::OperatorMemoryClass::Sort
    } else if state_family.contains("join") {
        shardloom_exec::OperatorMemoryClass::Join
    } else if state_family.contains("rolling") || state_family.contains("window") {
        shardloom_exec::OperatorMemoryClass::Window
    } else if state_family.contains("row_export") || state_family.contains("sink") {
        shardloom_exec::OperatorMemoryClass::Sink
    } else {
        shardloom_exec::OperatorMemoryClass::Unknown
    }
}
