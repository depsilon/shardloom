//! Derive live state, distinct counts and pressure evidence for the completed group
//! operation.

use super::super::{
    GroupedAggregateStates, Result, ShardLoomError, SimpleAggregateFunction,
    VortexLocalPrimitiveStateBudgetReport, VortexSimpleAggregateRequest, usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn count_distinct_state_entries(&self) -> Result<u64> {
        if self.single_numeric_count_groups.is_some() {
            return Ok(0);
        }
        if self.numeric_pair_compact_groups.is_some() {
            return Ok(0);
        }
        if self.numeric_minute_string_count_groups.is_some() {
            return Ok(0);
        }
        if self.string_count_topk_exact_counts.is_some() {
            if self.groups.is_empty() {
                return Ok(0);
            }
            return self.groups.values().try_fold(0_u64, |total, group| {
                total
                    .checked_add(group.count_distinct_state_entries()?)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex proofbound string top-K late-measure distinct state entry count overflowed u64; no fallback execution was attempted"
                                .to_string(),
                        )
                    })
            });
        }
        if let Some(exact_sets) = self.string_count_distinct_topk_exact_sets.as_ref() {
            return exact_sets.values().try_fold(0_u64, |total, values| {
                total
                    .checked_add(usize_to_u64(values.len())?)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex proofbound string count-distinct state entry count overflowed u64; no fallback execution was attempted"
                                .to_string(),
                        )
                })
            });
        }
        if self.transformed_dictionary_dense_general_groups.is_some() {
            return Ok(0);
        }
        self.groups.values().try_fold(0_u64, |total, group| {
            total
                .checked_add(group.count_distinct_state_entries()?)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex grouped count-distinct state entry count overflowed u64; no fallback execution was attempted"
                            .to_string(),
                    )
                })
        })
    }

    pub(in crate::local_primitives) fn has_count_distinct(&self) -> bool {
        self.request.measures.iter().any(|measure| {
            matches!(
                SimpleAggregateFunction::parse(&measure.function),
                Ok(SimpleAggregateFunction::CountDistinct)
            )
        })
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn state_budget_report(
        &self,
        request: &VortexSimpleAggregateRequest,
        input_rows: usize,
        result_row_count: usize,
    ) -> Result<VortexLocalPrimitiveStateBudgetReport> {
        let has_count_distinct = request.measures.iter().any(|measure| {
            matches!(
                SimpleAggregateFunction::parse(&measure.function),
                Ok(SimpleAggregateFunction::CountDistinct)
            )
        });
        let has_grouped_topk =
            !request.order_by.is_empty() || result_row_count < self.group_count();
        let has_offset = request.offset > 0;
        let mut state_family = "grouped_aggregate_state".to_string();
        if self.finalized_distinct_counts.is_some() {
            state_family.push_str("+complete_pair_partition+finalized_distinct_counts");
        }
        if has_count_distinct {
            state_family.push_str("+count_distinct");
        }
        if has_grouped_topk {
            state_family.push_str("+topk");
        }
        if has_offset {
            state_family.push_str("+offset");
        }
        if self.count_star_direct_updates {
            state_family.push_str("+count_star_direct");
            if self
                .groups
                .values()
                .any(|group| group.compact_count_star().is_some())
                || self.single_numeric_count_groups.is_some()
                || self.numeric_minute_string_count_groups.is_some()
                || self.numeric_pair_late_measure_count_groups.is_some()
                || self.string_count_topk_exact_counts.is_some()
                || self.string_count_topk_candidate_ids.is_some()
            {
                state_family.push_str("+compact_group_state");
            }
            if self.string_count_topk_first_pass_exact_histogram_promoted() {
                state_family.push_str("+first_pass_dictionary_exact_histogram");
            }
            if self.single_numeric_count_direct_updates {
                state_family.push_str("+single_numeric");
            }
            if self.numeric_minute_string_count_direct_updates {
                state_family.push_str("+numeric_minute_string");
            }
            if self.source_order_numeric_utf8_dictionary_direct_updates {
                state_family.push_str("+source_order_numeric_utf8_dictionary_slots");
            }
        }
        if self.chunk_dictionary_direct_updates {
            if self.dictionary_group_compact_measure_direct_updates {
                state_family.push_str("+chunk_dictionary_compact_measures");
            } else if self.transformed_dictionary_compact_direct_updates {
                state_family.push_str("+chunk_dictionary_transformed_compact_measures");
                if self.transformed_dictionary_compact_code_pair_partials {
                    state_family.push_str("+code_pair_partials");
                }
            } else if self.transformed_dictionary_dense_general_direct_updates {
                state_family.push_str("+chunk_dictionary_transformed_dense_general_measures");
            } else if self.transformed_dictionary_general_direct_updates {
                state_family.push_str("+chunk_dictionary_transformed_general_measures");
            } else {
                state_family.push_str("+chunk_dictionary_counts");
            }
            if self.transformed_dictionary_direct_updates
                && !self.transformed_dictionary_compact_direct_updates
                && !self.transformed_dictionary_dense_general_direct_updates
                && !self.transformed_dictionary_general_direct_updates
            {
                state_family.push_str("+transformed");
            }
            if self.string_count_topk_heavy_hitter_direct_updates {
                state_family.push_str("+proofbound_string_heavy_hitter");
                if self.string_count_topk_late_measure_direct_updates {
                    state_family.push_str("+candidate_late_measures");
                }
            }
            if self.string_count_distinct_topk_heavy_hitter_direct_updates {
                state_family.push_str("+proofbound_string_count_distinct_heavy_hitter");
            }
            if self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
                || self.numeric_utf8_topk_exact_counts.is_some()
            {
                state_family.push_str("+proofbound_numeric_utf8_heavy_hitter");
                if self.numeric_utf8_topk_chunk_compacted_updates {
                    state_family.push_str("+chunk_compacted_updates");
                }
            }
        }
        if self.chunk_materialized_partial_updates {
            state_family.push_str("+chunk_materialized_partials");
            if self.transformed_materialized_partial_updates {
                state_family.push_str("+transformed");
            }
        }
        if self.source_order_limited_group_admission {
            state_family.push_str("+source_order_group_admission_cap");
        }
        if self.compact_measure_direct_updates {
            state_family.push_str("+compact_numeric_measures");
            if self.numeric_pair_late_measure_direct_updates {
                state_family.push_str("+numeric_pair_late_measure");
                if self.numeric_pair_late_measure_near_unique_directory_updates {
                    state_family.push_str("+near_unique_directory");
                }
            } else if self.numeric_pair_compact_direct_updates {
                state_family.push_str("+numeric_pair");
            }
        }
        if self.numeric_pair_direct_key_slice_updates {
            state_family.push_str("+direct_key_slices");
        }
        if self.numeric_pair_chunk_compacted_updates {
            state_family.push_str("+chunk_compacted_partials");
        }
        if self.transformed_dictionary_dense_general_transform_fusion {
            state_family.push_str("+expression_fusion");
        }
        if self.transformed_dictionary_general_transform_fusion {
            state_family.push_str("+expression_fusion");
        }
        if self.general_direct_updates {
            state_family.push_str("+direct_accessor_general_state");
            if self.general_direct_group_state_pre_reserved {
                state_family.push_str("+pre_reserved");
            }
            if self.general_direct_count_distinct_updates {
                state_family.push_str("+direct_count_distinct");
                if self.grouped_count_distinct_pair_preunion_updates {
                    state_family.push_str("+packed_integer_pair_preunion");
                    if self.grouped_count_distinct_pair_preunion_chunk_group_partials {
                        state_family.push_str("+chunk_group_partials");
                    }
                }
            }
        }
        let mut capillary_work_units = vec!["vortex_scan", "group_key_state", "aggregate_state"];
        let mut pulseweave_pressure_signals = vec![
            "group_cardinality",
            "aggregate_input_rows",
            "group_state_rows",
        ];
        if has_count_distinct {
            if let Some(finalized) = &self.finalized_distinct_counts {
                capillary_work_units.push(if finalized.is_utf8() {
                    "complete_utf8_integer_pair_partition_reconciliation"
                } else {
                    "complete_integer_pair_partition_reconciliation"
                });
                capillary_work_units.push("complete_distinct_eof_group_reduction");
                capillary_work_units.push("owned_bounded_final_distinct_count_selection");
                pulseweave_pressure_signals.push("complete_pair_identity_proof");
            } else {
                capillary_work_units.push("count_distinct_set");
            }
            pulseweave_pressure_signals.push("distinct_value_cardinality");
        }
        if has_grouped_topk {
            capillary_work_units.push("grouped_topk_heap");
            capillary_work_units.push("capillary_ordered_candidate_selection");
            capillary_work_units.push("typed_key_candidate_comparison");
            pulseweave_pressure_signals.push("topk_heap_rows");
            pulseweave_pressure_signals.push("retained_candidate_groups");
        }
        if has_offset {
            capillary_work_units.push("offset_drain");
            pulseweave_pressure_signals.push("offset_drain_rows");
        }
        if self.count_star_direct_updates {
            capillary_work_units.push("count_star_direct_group_update");
            capillary_work_units.push("compact_count_star_group_state");
            pulseweave_pressure_signals.push("row_materialization_bypass");
            pulseweave_pressure_signals.push("compact_group_state_memory");
        }
        if self.chunk_dictionary_direct_updates {
            capillary_work_units.push("chunk_dictionary_count_star_group_update");
            pulseweave_pressure_signals.push("chunk_dictionary_unique_values");
        }
        if self.transformed_dictionary_direct_updates {
            capillary_work_units.push("transformed_dictionary_group_key_cache");
            capillary_work_units.push("transformed_dictionary_transform_code_map");
            pulseweave_pressure_signals.push("string_transform_reuse_by_dictionary_id");
            if self.transformed_dictionary_key_cache_hits > 0 {
                pulseweave_pressure_signals.push("transform_code_map_cache_hits");
            }
            if self.transformed_dictionary_key_cache_saturated {
                pulseweave_pressure_signals.push("transform_code_map_cache_saturation");
            }
        }
        if self.transformed_dictionary_compact_direct_updates {
            capillary_work_units.push("transformed_dictionary_compact_measure_update");
            capillary_work_units.push("dictionary_value_transform_measure_cache");
            pulseweave_pressure_signals.push("compact_measure_state_memory");
            pulseweave_pressure_signals.push("dictionary_measure_transform_reuse");
            if self.transformed_dictionary_compact_code_pair_partials {
                capillary_work_units.push("transformed_dictionary_code_pair_partial");
                capillary_work_units.push("dictionary_code_pair_group_measure_merge");
                pulseweave_pressure_signals.push("dictionary_pair_state_reuse");
                pulseweave_pressure_signals.push("row_state_update_bypass");
            }
        }
        if self.transformed_dictionary_dense_general_direct_updates {
            capillary_work_units.push("transformed_dictionary_dense_general_measure_update");
            capillary_work_units.push("dense_transformed_dictionary_accumulator_state");
            pulseweave_pressure_signals.push("dense_general_measure_state_memory");
            pulseweave_pressure_signals.push("dictionary_group_transform_reuse");
            pulseweave_pressure_signals.push("row_state_update_bypass");
            if self.transformed_dictionary_dense_general_chunk_partials {
                capillary_work_units.push("transformed_dictionary_dense_general_chunk_partial");
                capillary_work_units.push("dictionary_domain_partial_measure_merge");
                pulseweave_pressure_signals.push("chunk_domain_partial_groups");
                pulseweave_pressure_signals.push("global_intern_probe_reduction");
            }
        }
        if self.dictionary_group_compact_measure_direct_updates {
            capillary_work_units.push("dictionary_group_compact_measure_update");
            capillary_work_units.push("dictionary_code_group_measure_merge");
            pulseweave_pressure_signals.push("dictionary_group_code_reuse");
            pulseweave_pressure_signals.push("row_state_update_bypass");
        }
        if self.transformed_dictionary_general_direct_updates {
            capillary_work_units.push("transformed_dictionary_general_measure_update");
            capillary_work_units.push("dictionary_value_transform_group_cache");
            pulseweave_pressure_signals.push("general_measure_state_memory");
            pulseweave_pressure_signals.push("dictionary_group_transform_reuse");
        }
        if self.transformed_dictionary_dense_general_transform_fusion {
            capillary_work_units.push("dictionary_weighted_transform_fusion");
            pulseweave_pressure_signals.push("repeated_string_transform_evaluation_bypass");
        }
        if self.transformed_dictionary_general_transform_fusion {
            capillary_work_units.push("dictionary_weighted_transform_fusion");
            pulseweave_pressure_signals.push("repeated_string_transform_evaluation_bypass");
        }
        if self.transformed_dictionary_lazy_utf8_minmax_updates {
            capillary_work_units.push("dictionary_weighted_utf8_minmax_allocation_bypass");
            pulseweave_pressure_signals.push("utf8_minmax_candidate_allocation_pressure");
        }
        if self.chunk_materialized_partial_updates {
            capillary_work_units.push("chunk_materialized_string_partial_group_update");
            capillary_work_units.push("chunk_local_partial_count_merge");
            pulseweave_pressure_signals.push("chunk_materialized_unique_string_values");
            pulseweave_pressure_signals.push("row_materialization_bypass");
        }
        if self.transformed_materialized_partial_updates {
            capillary_work_units.push("transformed_materialized_string_partial_cache");
            pulseweave_pressure_signals.push("string_transform_reuse_by_chunk_value");
        }
        if self.source_order_limited_group_admission {
            capillary_work_units.push("source_order_group_admission_gate");
            capillary_work_units.push("existing_group_key_probe");
            pulseweave_pressure_signals.push("admitted_group_limit");
            pulseweave_pressure_signals.push("skipped_new_group_keys_after_limit");
            if self.source_order_numeric_utf8_dictionary_direct_updates {
                capillary_work_units.push("source_order_numeric_utf8_dictionary_candidate_slots");
                capillary_work_units.push("source_order_candidate_count_merge");
                pulseweave_pressure_signals.push("dictionary_code_string_key_reuse");
                pulseweave_pressure_signals.push("source_order_candidate_slot_hits");
            }
        }
        if self.single_numeric_count_direct_updates {
            capillary_work_units.push("typed_single_numeric_group_state");
            capillary_work_units.push("streaming_single_numeric_topk_retention");
            pulseweave_pressure_signals.push("single_numeric_group_cardinality");
            pulseweave_pressure_signals.push("typed_numeric_key_storage_bytes");
        }
        if self.admits_generic_count_star_streaming_topk(self.result_limit) {
            let retained_cap = self
                .result_limit
                .map_or(request.offset, |limit| request.offset.saturating_add(limit));
            if retained_cap > Self::grouped_count_star_streaming_topk_linear_retention_cap() {
                capillary_work_units.push("select_nth_count_star_topk_retention");
                pulseweave_pressure_signals.push("select_nth_count_star_retained_candidates");
            } else {
                capillary_work_units.push("streaming_count_star_topk_retention");
                pulseweave_pressure_signals.push("streaming_count_star_retained_candidates");
            }
        }
        if self.numeric_minute_string_count_direct_updates {
            capillary_work_units.push("typed_numeric_minute_string_group_state");
            capillary_work_units.push("streaming_numeric_minute_string_topk_retention");
            capillary_work_units.push("cached_worst_numeric_minute_string_topk_retention");
            capillary_work_units.push("late_materialized_interned_string_keys");
            pulseweave_pressure_signals.push("numeric_minute_string_group_cardinality");
            pulseweave_pressure_signals.push("numeric_minute_string_topk_replacement_rate");
            pulseweave_pressure_signals.push("packed_numeric_minute_key_storage_bytes");
            if self.numeric_minute_string_dictionary_code_reuse {
                capillary_work_units.push("dictionary_code_bound_numeric_minute_string_key");
                pulseweave_pressure_signals.push("dictionary_code_string_key_reuse");
            }
            if self.numeric_minute_string_direct_slice_updates {
                capillary_work_units.push("numeric_minute_string_direct_slice_group_update");
                pulseweave_pressure_signals.push("numeric_minute_string_direct_slice_update_rows");
            }
        }
        if self.compact_measure_direct_updates {
            capillary_work_units.push("compact_numeric_group_state");
            capillary_work_units.push("direct_count_sum_avg_group_update");
            pulseweave_pressure_signals.push("numeric_measure_state_memory");
            pulseweave_pressure_signals.push("row_materialization_bypass");
        }
        if self.general_direct_updates {
            capillary_work_units.push("direct_accessor_general_group_update");
            pulseweave_pressure_signals.push("row_materialization_bypass");
            pulseweave_pressure_signals.push("direct_accessor_group_state_memory");
            if self.general_direct_group_state_pre_reserved {
                capillary_work_units.push("direct_general_group_state_pre_reservation");
                pulseweave_pressure_signals.push("direct_general_group_capacity_pressure");
            }
            if self.general_direct_count_distinct_updates {
                capillary_work_units.push("direct_accessor_count_distinct_group_update");
                pulseweave_pressure_signals.push("direct_accessor_distinct_cardinality");
                if self.grouped_count_distinct_pair_preunion_updates {
                    capillary_work_units.push("direct_accessor_count_distinct_pair_preunion");
                    capillary_work_units.push("packed_integer_pair_preunion");
                    pulseweave_pressure_signals.push("grouped_count_distinct_pair_duplicate_rows");
                    pulseweave_pressure_signals.push("packed_integer_pair_preunion_unique_pairs");
                    if self.grouped_count_distinct_pair_preunion_chunk_group_partials {
                        capillary_work_units
                            .push("direct_accessor_count_distinct_pair_chunk_group_partials");
                        capillary_work_units.push("chunk_group_preaggregated_merge");
                        pulseweave_pressure_signals
                            .push("packed_integer_pair_preunion_chunk_groups");
                        pulseweave_pressure_signals.push("global_group_hash_update_bypass");
                    }
                }
            }
        }
        if self.numeric_pair_compact_direct_updates
            && !self.numeric_pair_late_measure_direct_updates
        {
            capillary_work_units.push("typed_numeric_pair_group_state");
            capillary_work_units.push("streaming_numeric_pair_topk_retention");
            pulseweave_pressure_signals.push("numeric_pair_group_cardinality");
        }
        if self.numeric_pair_late_measure_direct_updates {
            capillary_work_units.push("numeric_pair_count_pass_group_state");
            capillary_work_units.push("numeric_pair_topk_retained_measure_second_pass");
            capillary_work_units.push("cached_worst_numeric_pair_topk_retention");
            capillary_work_units.push("retained_numeric_pair_measure_state");
            capillary_work_units.push("late_materialized_numeric_measure_columns");
            pulseweave_pressure_signals.push("numeric_pair_late_measure_candidate_groups");
            pulseweave_pressure_signals.push("numeric_pair_late_measure_retained_keys");
            pulseweave_pressure_signals.push("numeric_pair_topk_replacement_rate");
            pulseweave_pressure_signals.push("late_measure_second_scan");
            if self.numeric_pair_late_measure_retained_candidates.is_some() {
                capillary_work_units.push("numeric_pair_prepared_retained_candidate_reuse");
                pulseweave_pressure_signals.push("numeric_pair_retained_candidate_rescan_bypass");
            }
            if self
                .numeric_pair_late_measure_candidate_group_count
                .is_some()
                && self.numeric_pair_late_measure_count_groups.is_none()
            {
                capillary_work_units.push("numeric_pair_count_state_release_before_second_pass");
                pulseweave_pressure_signals
                    .push("numeric_pair_count_state_memory_released_before_measure_scan");
            }
            if self.numeric_pair_late_measure_near_unique_directory_updates {
                capillary_work_units.push("numeric_pair_near_unique_count_directory");
                capillary_work_units.push("numeric_pair_exact_duplicate_promotion_directory");
                pulseweave_pressure_signals.push("numeric_pair_near_unique_seen_keys");
                pulseweave_pressure_signals.push("numeric_pair_near_unique_duplicate_keys");
                pulseweave_pressure_signals
                    .push("numeric_pair_near_unique_directory_released_before_measure_scan");
            }
        }
        if self.numeric_pair_direct_key_slice_updates {
            capillary_work_units.push("numeric_pair_direct_key_slice_update");
            pulseweave_pressure_signals.push("numeric_pair_key_accessor_match_bypass");
        }
        if self.numeric_pair_chunk_compacted_updates {
            capillary_work_units.push("numeric_pair_chunk_compacted_count_partial");
            capillary_work_units.push("numeric_pair_weighted_partial_merge");
            pulseweave_pressure_signals.push("numeric_pair_chunk_unique_key_ratio");
            pulseweave_pressure_signals.push("numeric_pair_weighted_count_updates");
        }
        if self.string_count_topk_heavy_hitter_direct_updates {
            if self.string_count_topk_exact_counts_source == Some("complete_key_partition_topk") {
                capillary_work_units.push("complete_key_string_partition_reconciliation");
                capillary_work_units.push("complete_key_partition_final_topk");
                pulseweave_pressure_signals.push("complete_key_partition_exact_topk_proof");
                pulseweave_pressure_signals.push("string_topk_sketch_update_elided");
            } else if self.string_count_topk_first_pass_exact_histogram_promoted() {
                capillary_work_units.push("string_topk_exact_histogram_primary_update");
                pulseweave_pressure_signals.push("string_topk_sketch_update_elided");
            } else {
                capillary_work_units.push("string_heavy_hitter_sketch_update");
                capillary_work_units.push("proofbound_string_topk_retention");
                pulseweave_pressure_signals.push("string_heavy_hitter_candidate_groups");
                pulseweave_pressure_signals.push("string_heavy_hitter_threshold");
            }
            if self.string_count_topk_dictionary_code_reuse {
                capillary_work_units.push("dictionary_code_bound_string_topk_key");
                pulseweave_pressure_signals.push("dictionary_code_string_key_reuse");
            }
            if self.string_count_topk_first_pass_exact_counts {
                capillary_work_units.push("string_heavy_hitter_first_pass_exact_counts");
                if self.string_count_topk_first_pass_late_measures {
                    capillary_work_units.push("string_topk_first_pass_late_measure_state");
                    pulseweave_pressure_signals.push("string_topk_first_pass_late_measure_rows");
                    pulseweave_pressure_signals.push("string_topk_late_measure_candidate_groups");
                    if self.has_count_distinct() {
                        capillary_work_units.push("string_topk_first_pass_count_distinct_state");
                        pulseweave_pressure_signals.push("retained_candidate_distinct_values");
                    }
                }
                if self.string_count_topk_exact_counts_source == Some("complete_key_partition_topk")
                {
                    pulseweave_pressure_signals.push("string_topk_second_scan_elided");
                } else if self.string_count_topk_exact_counts_source
                    == Some("first_pass_bounded_exact_mirror")
                {
                    capillary_work_units.push("string_heavy_hitter_bounded_exact_mirror");
                    pulseweave_pressure_signals.push("string_heavy_hitter_exact_mirror_capacity");
                } else if self.string_count_topk_first_pass_exact_histogram_promoted() {
                    capillary_work_units.push("string_topk_first_pass_dictionary_exact_histogram");
                    capillary_work_units.push("dictionary_weighted_string_count_merge");
                    pulseweave_pressure_signals
                        .push("string_topk_first_pass_exact_histogram_entries");
                    pulseweave_pressure_signals
                        .push("string_topk_first_pass_exact_histogram_input_values");
                    pulseweave_pressure_signals.push("string_topk_second_scan_elided");
                } else if self.string_count_topk_exact_counts_source
                    == Some("first_pass_retained_boundary_proof")
                {
                    capillary_work_units.push("string_heavy_hitter_retained_boundary_exact_proof");
                    pulseweave_pressure_signals
                        .push("string_heavy_hitter_retained_boundary_upper_bound");
                } else {
                    pulseweave_pressure_signals.push("string_heavy_hitter_no_eviction_exact_proof");
                }
            } else {
                capillary_work_units.push("string_topk_candidate_exact_recount");
                if self.string_count_topk_candidate_id_prefilter {
                    capillary_work_units.push("string_topk_candidate_id_prefilter");
                    pulseweave_pressure_signals.push("string_candidate_id_prefilter_hits");
                }
                if self.string_count_topk_candidate_signatures.is_some() {
                    capillary_work_units.push("string_topk_candidate_signature_prefilter");
                    pulseweave_pressure_signals.push("string_candidate_signature_prefilter_hits");
                }
                if self.string_count_topk_candidate_code_prefilter {
                    capillary_work_units.push("string_topk_candidate_dictionary_code_prefilter");
                    pulseweave_pressure_signals
                        .push("string_candidate_dictionary_code_prefilter_hits");
                }
                if self.string_count_topk_dictionary_histogram_recount {
                    capillary_work_units.push("string_topk_candidate_dictionary_histogram_recount");
                    pulseweave_pressure_signals.push("string_topk_dictionary_histogram_recount");
                }
                if self.string_count_topk_late_measure_direct_updates {
                    capillary_work_units.push("string_topk_candidate_late_measure_recount");
                    capillary_work_units.push("retained_string_topk_measure_state");
                    pulseweave_pressure_signals.push("string_topk_late_measure_candidate_groups");
                    pulseweave_pressure_signals.push("late_measure_second_scan");
                    if self.has_count_distinct() {
                        capillary_work_units.push("string_topk_candidate_count_distinct_state");
                        pulseweave_pressure_signals.push("retained_candidate_distinct_values");
                    }
                }
                if self.string_count_topk_candidate_free_chunks_skipped > 0 {
                    capillary_work_units.push("string_topk_candidate_free_chunk_skip");
                    pulseweave_pressure_signals.push("string_topk_candidate_free_rows_skipped");
                }
                pulseweave_pressure_signals.push("string_topk_exact_recount_scan");
            }
            if self.string_count_topk_first_pass_exact_histogram_disabled {
                capillary_work_units.push("string_topk_first_pass_exact_histogram_budget_guard");
                pulseweave_pressure_signals.push("string_topk_first_pass_exact_histogram_disabled");
            }
        }
        if self.string_count_distinct_topk_heavy_hitter_direct_updates {
            capillary_work_units.push("string_count_distinct_heavy_hitter_sketch_update");
            capillary_work_units.push("proofbound_string_count_distinct_topk_retention");
            pulseweave_pressure_signals.push("string_count_distinct_candidate_groups");
            pulseweave_pressure_signals.push("string_count_distinct_heavy_hitter_threshold");
            if self.string_count_distinct_topk_first_pass_exact_sets {
                capillary_work_units
                    .push("string_count_distinct_heavy_hitter_first_pass_exact_sets");
                pulseweave_pressure_signals
                    .push("string_count_distinct_first_pass_exact_set_entries");
                pulseweave_pressure_signals
                    .push("string_count_distinct_first_pass_exact_set_entry_budget");
            } else {
                capillary_work_units.push("string_count_distinct_candidate_exact_recount");
                pulseweave_pressure_signals.push("string_count_distinct_exact_recount_scan");
            }
            if self.string_count_distinct_topk_first_pass_exact_sets_disabled {
                capillary_work_units
                    .push("string_count_distinct_first_pass_exact_sets_budget_guard");
                pulseweave_pressure_signals
                    .push("string_count_distinct_first_pass_exact_sets_disabled");
            }
            if self.string_count_distinct_topk_dictionary_code_reuse {
                capillary_work_units.push("dictionary_code_bound_string_count_distinct_topk_key");
                pulseweave_pressure_signals.push("dictionary_code_string_key_reuse");
            }
            if self.string_count_distinct_topk_candidate_id_prefilter {
                capillary_work_units.push("string_count_distinct_candidate_id_prefilter");
                pulseweave_pressure_signals
                    .push("string_count_distinct_candidate_id_prefilter_hits");
            }
            if self
                .string_count_distinct_topk_candidate_signatures
                .is_some()
            {
                capillary_work_units.push("string_count_distinct_candidate_signature_prefilter");
                pulseweave_pressure_signals
                    .push("string_count_distinct_candidate_signature_prefilter_hits");
            }
            if self.string_count_distinct_topk_candidate_code_prefilter {
                capillary_work_units
                    .push("string_count_distinct_candidate_dictionary_code_prefilter");
                pulseweave_pressure_signals
                    .push("string_count_distinct_candidate_dictionary_code_prefilter_hits");
            }
            if self.string_count_distinct_topk_candidate_free_chunks_skipped > 0 {
                capillary_work_units.push("string_count_distinct_candidate_free_chunk_skip");
                pulseweave_pressure_signals
                    .push("string_count_distinct_candidate_free_rows_skipped");
            }
        }
        if self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            if self.numeric_utf8_topk_exact_counts_source == Some("complete_key_partition_topk") {
                capillary_work_units.push("native_compound_complete_key_partition_counts");
                capillary_work_units.push("complete_numeric_utf8_partition_final_topk");
            } else {
                capillary_work_units.push("numeric_utf8_heavy_hitter_sketch_update");
            }
            capillary_work_units.push("proofbound_numeric_utf8_topk_retention");
            pulseweave_pressure_signals.push("numeric_utf8_heavy_hitter_candidate_groups");
            pulseweave_pressure_signals.push("numeric_utf8_heavy_hitter_threshold");
            if self.numeric_utf8_topk_first_pass_exact_counts {
                capillary_work_units.push("numeric_utf8_heavy_hitter_first_pass_exact_counts");
                if self.numeric_utf8_topk_exact_counts_source
                    == Some("first_pass_bounded_exact_mirror")
                {
                    capillary_work_units.push("numeric_utf8_heavy_hitter_bounded_exact_mirror");
                    pulseweave_pressure_signals
                        .push("numeric_utf8_heavy_hitter_exact_mirror_capacity");
                } else if self.numeric_utf8_topk_exact_counts_source
                    == Some("first_pass_retained_boundary_proof")
                {
                    capillary_work_units
                        .push("numeric_utf8_heavy_hitter_retained_boundary_exact_proof");
                    pulseweave_pressure_signals
                        .push("numeric_utf8_heavy_hitter_retained_boundary_upper_bound");
                } else if self.numeric_utf8_topk_exact_counts_source
                    == Some("complete_key_partition_topk")
                {
                    pulseweave_pressure_signals.push("complete_numeric_utf8_partition_exact_proof");
                } else {
                    pulseweave_pressure_signals
                        .push("numeric_utf8_heavy_hitter_no_eviction_exact_proof");
                }
            } else {
                capillary_work_units.push("numeric_utf8_topk_candidate_exact_recount");
                pulseweave_pressure_signals.push("numeric_utf8_topk_exact_recount_scan");
            }
            if self.numeric_utf8_topk_dictionary_code_reuse {
                capillary_work_units.push("dictionary_code_bound_numeric_utf8_key");
                pulseweave_pressure_signals.push("dictionary_code_string_key_reuse");
            }
            if self.numeric_utf8_topk_candidate_code_prefilter {
                capillary_work_units.push("numeric_utf8_candidate_dictionary_code_prefilter");
                pulseweave_pressure_signals
                    .push("numeric_utf8_candidate_dictionary_code_prefilter_hits");
            }
            if self.numeric_utf8_topk_candidate_utf8_id_partition_reuse {
                capillary_work_units.push("numeric_utf8_candidate_utf8_id_partition_reuse");
                pulseweave_pressure_signals.push("numeric_utf8_candidate_string_id_partitions");
            }
            if self.numeric_utf8_topk_candidate_free_chunks_skipped > 0 {
                capillary_work_units.push("numeric_utf8_candidate_free_chunk_skip");
                pulseweave_pressure_signals.push("numeric_utf8_candidate_free_rows_skipped");
            }
            if self.numeric_utf8_topk_chunk_compacted_updates {
                capillary_work_units.push("numeric_utf8_chunk_compacted_sketch_update");
                capillary_work_units.push("numeric_utf8_chunk_compacted_exact_merge");
                pulseweave_pressure_signals.push("numeric_utf8_chunk_unique_key_ratio");
                pulseweave_pressure_signals.push("numeric_utf8_weighted_sketch_updates");
            }
        }
        if self.string_interner.len() > 0 {
            capillary_work_units.push("interned_utf8_group_key_store");
            pulseweave_pressure_signals.push("interned_group_key_strings");
            pulseweave_pressure_signals.push("estimated_group_string_storage_bytes");
        }
        pulseweave_pressure_signals.push("estimated_group_key_storage_bytes");
        pulseweave_pressure_signals.push("evicted_or_spilled_group_count");
        pulseweave_pressure_signals.push("uniqueness_proof_status");
        if !request.having.is_empty() {
            capillary_work_units.push("having_filter");
            pulseweave_pressure_signals.push("having_selectivity");
        }
        if self.uses_functional_dependency_keys() {
            capillary_work_units.push("functional_dependency_key_pruning");
            pulseweave_pressure_signals.push("derived_group_key_width_reduction");
        }
        let observed_state_items = usize_to_u64(self.group_count())?
            .checked_add(self.count_distinct_state_entries()?)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate observed state count overflowed u64; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        Ok(VortexLocalPrimitiveStateBudgetReport::bounded_in_memory(
            state_family,
            capillary_work_units,
            pulseweave_pressure_signals,
            observed_state_items,
            Some(usize_to_u64(input_rows.max(result_row_count))?),
            "local_vortex_grouped_aggregate",
        ))
    }
}
