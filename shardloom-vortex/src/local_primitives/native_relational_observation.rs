//! Debug-test observations; absent from release measurements and production.

use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};

/// A scan may lend pages to other threads. Sum them on the session's
/// caller only after all their borrowers have drained.
#[derive(Default)]
pub(super) struct FilePages {
    calls: AtomicU64,
    rows: AtomicU64,
    empty: AtomicU64,
}

impl FilePages {
    pub(super) fn page(&self, requested: u64, empty: bool) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.rows.fetch_add(requested, Ordering::Relaxed);
        self.empty.fetch_add(u64::from(empty), Ordering::Relaxed);
    }

    pub(super) fn publish(&self) {
        record(|counts| {
            counts.file_scan_preparations += 1;
            counts.file_scan_executions += self.calls.load(Ordering::Relaxed);
            counts.file_scan_requested_rows += self.rows.load(Ordering::Relaxed);
            counts.file_scan_empty_pages += self.empty.load(Ordering::Relaxed);
        });
    }
}

#[derive(Default, Debug, serde::Serialize)]
pub(crate) struct Counts {
    pub(crate) file_path_bindings: u64,
    pub(crate) caller_range_partials: u64,
    pub(crate) group_range_peak_rows: Option<(u64, u64)>,
    pub(crate) scan_range_peak_rows: Option<(u64, u64)>,
    pub(crate) source_bloom_builds: u64,
    pub(crate) source_probe_remaps: u64,
    pub(crate) source_probe_assessments: u64,
    pub(crate) source_ordinal_membership_rows: u64,
    pub(crate) adjacent_build_rows: u64,
    pub(crate) adjacent_build_kept: u64,
    pub(crate) group_domain_rows: u64,
    pub(crate) group_domain_kept: u64,
    pub(crate) captured_probe_rows: u64,
    pub(crate) captured_probe_filters: u64,
    pub(crate) local_selection_capacity_bytes: u64,
    pub(crate) take_index_bytes: u64,
    pub(crate) raw_index_rows_validated: u64,
    pub(crate) bound_index_rows_reused: u64,
    pub(crate) integer_directory_builds: u64,
    pub(crate) integer_directory_bindings: u64,
    pub(crate) integer_directory_seed_rows: u64,
    pub(crate) integer_directory_input_rows: u64,
    pub(crate) membership_directories: u64,
    pub(crate) membership_direct_probes: u64,
    pub(crate) subquery_marker_rows: u64,
    pub(crate) subquery_marker_bytes: u64,
    pub(crate) row_index_lookups: u64,
    pub(crate) join_interleaved_rows: u64,
    pub(crate) row_index_probe_slots: u64,
    pub(crate) row_index_bucket_reads: u64,
    pub(crate) row_index_entry_reads: u64,
    pub(crate) row_index_equality_calls: u64,
    pub(crate) row_index_fingerprint_candidates: u64,
    pub(crate) row_index_large_lookups: u64,
    pub(crate) row_index_large_entry_reads: u64,
    pub(crate) row_index_large_fingerprint_candidates: u64,
    pub(crate) row_index_metadata_groups: u64,
    pub(crate) row_index_bucket_initialization_bytes: u64,
    pub(crate) row_index_metadata_initialization_bytes: u64,
    pub(crate) row_index_rehash_entries: u64,
    pub(crate) row_index_vacancy_reads: u64,
    pub(crate) row_index_vacancy_groups: u64,
    pub(crate) key_columns: u64,
    pub(crate) key_cache_batches: u64,
    pub(crate) key_cache_slots: u64,
    pub(crate) key_cache_hits: u64,
    pub(crate) set_dictionary_rows: u64,
    pub(crate) mixed_directory_builds: u64,
    pub(crate) mixed_directory_rows: u64,
    pub(crate) mixed_label_remaps: u64,
    pub(crate) mixed_plain_rows: u64,
    pub(crate) mixed_axis_extensions: u64,
    pub(crate) mixed_stored_labels: u64,
    pub(crate) provider_records_forwarded: u64,
    pub(crate) provider_records_mapped: u64,
    pub(crate) sort_prefetched_segments: u64,
    pub(crate) aggregate_declarations: u64,
    pub(crate) unary_declarations: u64,
    pub(crate) aggregate_input_rewrites: u64,
    pub(crate) aggregate_accessor_batches: u64,
    pub(crate) row_export_scan_plans: u64,
    pub(crate) projection_name_bindings: u64,
    pub(crate) local_file_opens: u64,
    pub(crate) file_view_checkouts: u64,
    pub(crate) file_scan_preparations: u64,
    pub(crate) file_scan_executions: u64,
    pub(crate) file_scan_empty_pages: u64,
    pub(crate) file_scan_requested_rows: u64,
    pub(crate) physical_groups: Option<(usize, usize)>,
    pub(crate) scan_field_name_lists: u64,
    pub(crate) file_projection_expressions: u64,
    pub(crate) unary_key_writes: u64,
    pub(crate) unary_key_copies: u64,
    pub(crate) file_expression_bindings: u64,
    pub(crate) unary_history_entries: u64,
    pub(crate) unary_history_updates: u64,
    pub(crate) unary_retained_ordinals: u64,
    pub(crate) unary_row_copies: u64,
    pub(crate) key_inline_cache_batches: u64,
    pub(crate) key_inline_cache_hits: u64,
    pub(crate) ordered_groups_appended: u64,
    pub(crate) ordered_range_output_groups: u64,
    pub(crate) ordered_range_selected_groups: u64,
    pub(crate) ordered_range_shared_groups: u64,
    pub(crate) ordered_group_boundaries: u64,
    pub(crate) key_exact_lookups: u64,
    pub(crate) key_merged_hash_reuses: u64,
    pub(crate) key_transient_domain_slots: u64,
    pub(crate) group_ordinal_rows: u64,
    pub(crate) quantile_dense_slots: u64,
    pub(crate) quantile_dense_updates: u64,
    pub(crate) quantile_dense_visits: u64,
    pub(crate) list_span_parents: u64,
    pub(crate) list_span_children: u64,
    pub(crate) list_span_bytes: u64,
    pub(crate) group_input_batches: u64,
    pub(crate) short_group_prepared_spans: u64,
    pub(crate) short_group_prepared_rows: u64,
    pub(crate) grouped_additive_blocks: u64,
    pub(crate) grouped_additive_rows: u64,
    pub(crate) grouped_count_traversals_saved: u64,
    pub(crate) short_group_direct_spans: u64,
    pub(crate) short_group_direct_rows: u64,
    pub(crate) short_group_dictionary_rows: u64,
    pub(crate) short_group_rebindings: u64,
    pub(crate) short_group_allocations: u64,
    pub(crate) short_group_rows: u64,
    pub(crate) short_group_hits: u64,
    pub(crate) short_group_tiles: u64,
    pub(crate) membership_key_preparations: Vec<MembershipKeyPreparation>,
    pub(crate) variable_domains: u64,
    pub(crate) variable_domain_values: u64,
    pub(crate) variable_domain_reused: u64,
    pub(crate) variable_utf8_validations: u64,
    pub(crate) variable_fsst_domains: u64,
    pub(crate) variable_fsst_domain_values: u64,
    pub(crate) legacy_fsst_like_calls: u64,
    pub(crate) legacy_fsst_like_rows: u64,
    pub(crate) variable_hash_slot_bytes: u64,
    pub(crate) variable_key_indices: u64,
    pub(crate) variable_key_buffers: u64,
    pub(crate) integer_key_cells: u64,
    pub(crate) variable_hash_values: u64,
    pub(crate) variable_hash_on_demand_values: u64,
    pub(crate) variable_hash_bytes: u64,
    pub(crate) variable_result_preparations: u64,
    pub(crate) variable_result_fresh_contexts: u64,
    pub(crate) variable_result_constant_rows: u64,
    pub(crate) variable_result_visits: u64,
    pub(crate) aggregate_value_preparations: u64,
    pub(crate) aggregate_row_updates: u64,
    pub(crate) gather_checked_consecutive_rows: u64,
    pub(crate) aggregate_ranked_totals: u64,
    pub(crate) aggregate_ranked_winners: u64,
    pub(crate) aggregate_scalar_count_outputs: u64,
    pub(crate) aggregate_typed_count_outputs: u64,
    pub(crate) aggregate_count_updates: u64,
    pub(crate) aggregate_merged_count_weights: u64,
    pub(crate) aggregate_completed_count_keys: u64,
    pub(crate) aggregate_completed_count_overlaps: u64,
    pub(crate) aggregate_completed_count_winners: u64,
    pub(crate) aggregate_completed_count_offers: u64,
    pub(crate) aggregate_count_contributions: u64,
    pub(crate) aggregate_count_partial_batches: u64,
    pub(crate) aggregate_count_partial_input_rows: u64,
    pub(crate) aggregate_count_partial_groups: u64,
    pub(crate) aggregate_count_partial_capacity_bytes: u64,
    pub(crate) aggregate_count_partial_constant_batches: u64,
    pub(crate) aggregate_count_partial_unique_declines: u64,
    pub(crate) aggregate_count_partial_capacity_declines: u64,
    pub(crate) aggregate_numeric_bound_batches: u64,
    pub(crate) aggregate_numeric_bound_rows: u64,
    pub(crate) aggregate_integer_total_rows: u64,
    pub(crate) encoded_integer_rows: u64,
    pub(crate) encoded_integer_values: u64,
    pub(crate) aggregate_calculated_total_rows: u64,
    pub(crate) aggregate_streamed_match_rows: u64,
    pub(crate) aggregate_factored_match_rows: u64,
    pub(crate) aggregate_calculated_column_rows: u64,
    pub(crate) matched_group_ordinal_rows: u64,
    pub(crate) grouped_product_updates: u64,
    pub(crate) grouped_product_keys: u64,
    pub(crate) grouped_product_contributions: u64,
    pub(crate) grouped_product_checks: u64,
    pub(crate) grouped_product_table_bytes: u64,
    pub(crate) aggregate_extrema_bound_batches: u64,
    pub(crate) aggregate_extrema_bound_rows: u64,
    pub(crate) aggregate_typed_contiguous_state_binds: u64,
    pub(crate) aggregate_typed_paged_state_binds: u64,
    pub(crate) aggregate_typed_paired_count_proof_rows: u64,
    pub(crate) aggregate_integer_extrema_fused_batches: u64,
    pub(crate) aggregate_integer_extrema_fused_rows: u64,
    pub(crate) aggregate_integer_extrema_saved_measure_rows: u64,
    pub(crate) aggregate_integer_extrema_admission_groups: u64,
    pub(crate) aggregate_float_extrema_fused_batches: u64,
    pub(crate) aggregate_float_extrema_fused_rows: u64,
    pub(crate) aggregate_float_extrema_saved_measure_rows: u64,
    pub(crate) aggregate_float_extrema_admission_groups: u64,
    pub(crate) numeric_output_copy_batches: u64,
    pub(crate) numeric_output_copy_rows: u64,
    pub(crate) variable_output_copy_rows: u64,
    pub(crate) numeric_gather_direct_batches: u64,
    pub(crate) numeric_gather_segment_batches: u64,
    pub(crate) numeric_gather_key_rows: u64,
    pub(crate) numeric_gather_encoded_rows: u64,
    pub(crate) text_gather_preparations: u64,
    pub(crate) text_gather_encoded_rows: u64,
    pub(crate) numeric_gather_direct_rows: u64,
    pub(crate) dictionary_mapping_bytes: u64,
    pub(crate) dictionary_selected_values: u64,
    pub(crate) dictionary_value_bytes: u64,
    pub(crate) payload_numeric_validation_columns: u64,
    pub(crate) payload_numeric_validation_rows: u64,
    pub(crate) payload_variable_validation_columns: u64,
    pub(crate) payload_variable_validation_rows: u64,
    pub(crate) payload_boolean_validation_columns: u64,
    pub(crate) payload_boolean_validation_rows: u64,
    pub(crate) list_coordinate_scalar_calls: u64,
    pub(crate) payload_validation_scalar_calls: u64,
    pub(crate) payload_validation_resident_rows: u64,
    pub(crate) payload_validation_nested_gather_rows: u64,
    pub(crate) payload_validation_nested_proved_rows: u64,
    pub(crate) payload_validation_view_gather_rows: u64,
    pub(crate) payload_validation_view_proved_rows: u64,
    pub(crate) payload_validation_dictionary_rows: u64,
    pub(crate) payload_validation_gathered_codes: u64,
    pub(crate) payload_validation_referenced_codes: u64,
    pub(crate) payload_validation_utf8_checks: u64,
    pub(crate) decimal_sequential_adds: u64,
    pub(crate) decimal_block_rows: u64,
    pub(crate) decimal_block_merges: u64,
    pub(crate) decimal_provider_calls: u64,
    pub(crate) decimal_provider_rows: u64,
    pub(crate) decimal_width_proved_rows: u64,
    pub(crate) decimal_precision_checks: u64,
    pub(crate) decimal_output_copy_rows: u64,
    pub(crate) decimal_dictionary_rows: u64,
    pub(crate) decimal_filter_rows: u64,
    pub(crate) decimal_diagnostic_scalars: u64,
    pub(crate) payload_recursive_typed_validation_columns: u64,
    pub(crate) aggregate_filter_selections: u64,
    pub(crate) aggregate_numeric_state_reuses: u64,
    pub(crate) aggregate_numeric_reused_rows: u64,
    pub(crate) aggregate_numeric_reuse_comparison_groups: u64,
    // Total location requests includes both arithmetic and searched coordinates.
    pub(crate) row_location_searches: u64,
    pub(crate) row_location_binary_searches: u64,
    pub(crate) matched_key_segment_lookups: u64,
    pub(crate) matched_key_binary_searches: u64,
    pub(crate) key_validation_cells: u64,
    pub(crate) window_null_checks: u64,
    pub(crate) order_domain_checks: u64,
    pub(crate) order_checks: u64,
    pub(crate) order_check_comparisons: u64,
    pub(crate) ordered_input_sorts: u64,
    pub(crate) ordered_input_rows: u64,
    pub(crate) strict_reverse_orders: u64,
    pub(crate) strict_reverse_rows: u64,
    pub(crate) window_boundary_comparisons: u64,
    pub(crate) window_integer_order_rows: u64,
    pub(crate) order_heap_sorts: u64,
    pub(crate) counting_order_rows: u64,
    pub(crate) counting_order_slots: u64,
    pub(crate) ranked_order_rows: u64,
    pub(crate) ranked_order_labels: u64,
    pub(crate) sort_retained_ordinals: u64,
    pub(crate) sort_numeric_prefixes: u64,
    pub(crate) sort_numeric_prefix_rows: u64,
    pub(crate) sort_numeric_prefix_key_views: u64,
    pub(crate) sort_numeric_prefix_comparisons: u64,
    pub(crate) sort_output_rows_constructed: u64,
    pub(crate) sort_payload_rows_validated: u64,
    pub(crate) sort_probe_range_merges: u64,
    pub(crate) sort_probe_ordered_batches: u64,
    pub(crate) sort_streaming_prefix_batches: u64,
    pub(crate) sort_covered_batches: u64,
    pub(crate) sort_covered_pages: u64,
    pub(crate) sort_boundary_ties_checked: u64,
    pub(crate) sort_streaming_prefix_rows_validated: u64,
    pub(crate) sort_streaming_prefix_rows_copied: u64,
    pub(crate) sort_streaming_prefix_peak_rows: u64,
    pub(crate) sort_streaming_prefix_buffer_bytes_copied: u64,
    pub(crate) sort_streaming_prefix_peak_buffer_bytes: u64,
    pub(crate) predicate_compile_attempts: u64,
    pub(crate) predicate_boolean_rows: u64,
    pub(crate) expression_output_reuses: u64,
    pub(crate) expression_variable_values: u64,
    pub(crate) expression_decimal_rows: u64,
    pub(crate) expression_decimal_literal_rows: u64,
    pub(crate) expression_decimal_tile_rows: u64,
    pub(crate) expression_decimal_direct_rows: u64,
    pub(crate) expression_bounded_product_rows: u64,
    pub(crate) expression_literal_key_rows: u64,
    pub(crate) expression_numeric_binary_batches: u64,
    pub(crate) expression_numeric_binary_rows: u64,
    pub(crate) expression_numeric_coalesce_batches: u64,
    pub(crate) expression_numeric_coalesce_rows: u64,
    pub(crate) expression_prepared_utf8_batches: u64,
    pub(crate) expression_text_membership_batches: u64,
    pub(crate) expression_prepared_utf8_rows: u64,
    pub(crate) expression_numeric_scalar_batches: u64,
    pub(crate) expression_numeric_scalar_rows: u64,
    pub(crate) join_retained_right_rows: u64,
    pub(crate) join_ordered_replayed_rows: u64,
    pub(crate) join_ordered_combined_rows: u64,
    pub(crate) join_combined_witness_keys: u64,
    pub(crate) join_count_weights: u64,
    pub(crate) join_build_hash_rows: u64,
    pub(crate) join_match_iterators: u64,
    pub(crate) join_condition_batches: u64,
    pub(crate) join_condition_rows: u64,
    pub(crate) join_group_length_checks: u64,
    pub(crate) subquery_equality_rewrites: u64,
    pub(crate) subquery_hidden_values_checked: u64,
    pub(crate) replay_captured_fragments: u64,
    pub(crate) replay_captured_rows: u64,
    pub(crate) join_output_rows: u64,
    pub(crate) join_output_rejections: u64,
    pub(crate) join_position_writes_avoided: u64,
    pub(crate) join_exact_membership_rows: u64,
    pub(crate) join_build_ordinal_writes: u64,
    pub(crate) join_probe_ordinal_writes: u64,
    pub(crate) join_forwarded_columns: u64,
    pub(crate) join_forwarded_capacity: u64,
    pub(crate) join_output_cells: u64,
    pub(crate) join_payload_validation_only_cells: u64,
    pub(crate) join_validated_storage_cells: u64,
    pub(crate) join_reused_text_rows: u64,
    pub(crate) join_masked_text_rows: u64,
    pub(crate) join_token_segments: u64,
    pub(crate) join_token_bytes: u64,
    pub(crate) join_probe_value_visits: u64,
    pub(crate) join_build_value_visits: u64,
    pub(crate) join_validated_source_ordinals: u64,
    pub(crate) join_selection_bindings: u64,
    pub(crate) join_match_view_resolutions: u64,
    pub(crate) join_mapped_dimension_rows: u64,
    pub(crate) join_mapped_probe_rows: u64,
    pub(crate) join_mapped_absent_rows: u64,
    pub(crate) join_dictionary_bindings: u64,
    pub(crate) join_dictionary_borrowed_rows: u64,
    pub(crate) window_frame_row_borrows: u64,
    pub(crate) window_rolling_source_rows: u64,
    pub(crate) window_rolling_history_slots: u64,
    pub(crate) window_preserved_subsequence_rows: u64,
    pub(crate) window_reversed_subsequence_rows: u64,
    pub(crate) window_peer_comparisons: u64,
    pub(crate) window_peer_records: u64,
    pub(crate) window_frame_bound_evaluations: u64,
    pub(crate) window_state_construction_attempts: u64,
    pub(crate) window_state_admissions: u64,
    pub(crate) window_state_admitted_bytes: u64,
    pub(crate) window_moment_state_construction_attempts: u64,
    pub(crate) window_moment_state_admissions: u64,
    pub(crate) window_moment_state_admitted_bytes: u64,
    pub(crate) window_add_observation_attempts: u64,
    pub(crate) window_remove_observation_attempts: u64,
    pub(crate) window_additive_value_observations: u64,
    pub(crate) window_moment_value_observations: u64,
    pub(crate) window_state_finalizers: u64,
    pub(crate) window_total_merges: u64,
    pub(crate) window_wide_divisions: u64,
    pub(crate) window_coefficient_words: u64,
    pub(crate) window_integer_total_updates: u64,
    pub(crate) window_total_staged_updates: u64,
    pub(crate) window_interval_differences: u64,
    pub(crate) window_moment_finalizers: u64,
    pub(crate) window_rank_value_slots: u64,
    pub(crate) window_rank_candidates: u64,
    pub(crate) window_rank_skipped_writes: u64,
    pub(crate) window_resident_frame_writes: u64,
    pub(crate) window_shared_groups: u64,
    pub(crate) window_shared_outputs: u64,
    pub(crate) window_exceptional_suffix_functions: u64,
    pub(crate) window_companion_cancellation_checks: u64,
}

#[derive(Debug, serde::Serialize)]
pub(crate) struct MembershipKeyPreparation {
    pub(crate) name: String,
    pub(crate) rows: usize,
    pub(crate) input_encoding: String,
    pub(crate) dtype: String,
    pub(crate) numeric: bool,
}

pub(super) fn record_count_update(contributions: u64) {
    record(|counts| {
        counts.aggregate_count_updates += 1;
        counts.aggregate_count_contributions += contributions;
    });
}

thread_local! {
    static ACTIVE: RefCell<Option<Counts>> = const { RefCell::new(None) };
    static WINDOW_CANCEL: RefCell<Option<(u64, shardloom_exec::compute_pool::CancellationToken)>> = const { RefCell::new(None) };
}

pub(crate) struct Session;

impl Session {
    pub(crate) fn start() -> Self {
        ACTIVE.with_borrow_mut(|active| {
            assert!(active.is_none(), "native observations cannot be nested");
            *active = Some(Counts::default());
        });
        Self
    }

    #[cfg(feature = "vortex-write")]
    pub(crate) fn cancel_after_window_writes(
        writes: u64,
        token: &shardloom_exec::compute_pool::CancellationToken,
    ) {
        assert!(writes > 0);
        ACTIVE.with_borrow(|active| {
            assert!(active.as_ref().unwrap().window_resident_frame_writes < writes);
        });
        WINDOW_CANCEL.with_borrow_mut(|cancel| {
            assert!(
                cancel.is_none(),
                "window cancellation hook cannot be nested"
            );
            *cancel = Some((writes, token.clone()));
        });
    }

    pub(crate) fn finish(self) -> Counts {
        let counts =
            ACTIVE.with_borrow_mut(|active| active.take().expect("active native observation"));
        drop(self);
        counts
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        ACTIVE.with_borrow_mut(|active| *active = None);
        WINDOW_CANCEL.with_borrow_mut(|cancel| *cancel = None);
    }
}

pub(crate) fn record_local_file_open() {
    record(|counts| counts.local_file_opens += 1);
}

pub(crate) fn record_file_path_binding() {
    record(|counts| counts.file_path_bindings += 1);
}

pub(crate) fn record_file_view_checkout() {
    record(|counts| counts.file_view_checkouts += 1);
}

pub(crate) fn record_sort_prefetch() {
    record(|counts| counts.sort_prefetched_segments += 1);
}

pub(crate) fn record_projection_expression() {
    record(|counts| counts.file_projection_expressions += 1);
}

pub(super) fn record(change: impl FnOnce(&mut Counts)) {
    let writes = ACTIVE.with_borrow_mut(|active| {
        if let Some(counts) = active {
            change(counts);
            Some(counts.window_resident_frame_writes)
        } else {
            None
        }
    });
    WINDOW_CANCEL.with_borrow_mut(|cancel| {
        if cancel
            .as_ref()
            .is_some_and(|(limit, _)| writes.is_some_and(|writes| writes >= *limit))
        {
            cancel.take().unwrap().1.cancel();
        }
    });
}

pub(super) fn variable_domain(rows: usize, fsst: bool) {
    record(|counts| {
        counts.variable_domains += 1;
        counts.variable_domain_values += rows as u64;
        if fsst {
            counts.variable_fsst_domains += 1;
            counts.variable_fsst_domain_values += rows as u64;
        }
    });
}
