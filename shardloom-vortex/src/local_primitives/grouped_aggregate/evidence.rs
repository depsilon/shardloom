//! Describe the physical representation, work and memory observed by the reducer.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDirectColumnAccessorEvidenceFamily, AggregateGroupKey,
    AggregateNumericMinuteStringKey, AggregateNumericPairKey, AggregateNumericUtf8InternedKey,
    AggregateSingleNumericKey, GroupedAggregateState, GroupedAggregateStates, Result,
    ShardLoomError, SimpleAggregateFunction, aggregate_accessor_set_summary,
    json_object_insert_bool, json_object_insert_str, json_object_insert_u64,
    json_object_insert_usize,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn aggregate_key_encoding_mode(&self) -> &'static str {
        if self.single_numeric_count_groups.is_some() {
            return "typed_single_numeric_hash_key";
        }
        if self.source_order_numeric_utf8_dictionary_direct_updates {
            return "typed_source_order_numeric_utf8_dictionary_code_key";
        }
        if self.numeric_pair_compact_groups.is_some() {
            return "typed_numeric_pair_hash_key";
        }
        if self.numeric_minute_string_count_groups.is_some() {
            if self.numeric_minute_string_dictionary_code_reuse {
                return "typed_numeric_minute_dictionary_code_hash_key";
            }
            return "typed_numeric_minute_string_hash_key";
        }
        if self.numeric_utf8_topk_exact_counts.is_some()
            || self.numeric_utf8_topk_candidate_keys.is_some()
            || self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
        {
            if self.numeric_utf8_topk_dictionary_code_reuse {
                return "proofbound_numeric_utf8_dictionary_code_heavy_hitter_key";
            }
            return "proofbound_numeric_utf8_heavy_hitter_key";
        }
        if self.string_count_topk_exact_counts.is_some()
            || self.string_count_topk_candidate_ids.is_some()
            || self.string_count_distinct_topk_exact_sets.is_some()
            || self.string_count_distinct_topk_candidate_ids.is_some()
        {
            if self.string_count_topk_dictionary_code_reuse
                || self.string_count_distinct_topk_dictionary_code_reuse
            {
                return "proofbound_string_dictionary_code_heavy_hitter_key";
            }
            return "proofbound_string_heavy_hitter_key";
        }
        if self.transformed_dictionary_dense_general_groups.is_some() {
            return "dense_transformed_dictionary_interned_utf8_hash_key";
        }
        if self.group_key_indices.len() == self.group_columns.len() {
            "typed_hash_key"
        } else {
            "typed_hash_key_functional_dependency"
        }
    }

    pub(super) fn uses_functional_dependency_keys(&self) -> bool {
        self.group_key_indices.len() < self.group_columns.len()
    }

    pub(in crate::local_primitives) fn observe_aggregate_accessors(
        &mut self,
        declared_columns: &[String],
        accessors: &[AggregateDirectColumnAccessor],
    ) {
        for (column, accessor) in declared_columns.iter().zip(accessors) {
            self.aggregate_accessor_summary.insert(format!(
                "{}:{}",
                column,
                accessor.evidence_kind()
            ));
            match accessor.evidence_family() {
                AggregateDirectColumnAccessorEvidenceFamily::Primitive => {
                    self.aggregate_primitive_accessor_columns
                        .insert(column.clone());
                }
                AggregateDirectColumnAccessorEvidenceFamily::VortexDictionary => {
                    self.aggregate_vortex_dictionary_accessor_columns
                        .insert(column.clone());
                }
                AggregateDirectColumnAccessorEvidenceFamily::ChunkDictionary => {
                    self.aggregate_chunk_dictionary_accessor_columns
                        .insert(column.clone());
                }
                AggregateDirectColumnAccessorEvidenceFamily::Materialized => {
                    self.aggregate_materialized_accessor_columns
                        .insert(column.clone());
                    let blocker = accessor.materialization_blocker().unwrap_or(
                        "cg21.aggregate_accessor.materialized_after_direct_provider_miss",
                    );
                    self.aggregate_accessor_blockers
                        .insert(format!("{column}:{blocker}"));
                }
            }
        }
    }

    pub(in crate::local_primitives) fn aggregate_accessor_summary(&self) -> String {
        aggregate_accessor_set_summary(&self.aggregate_accessor_summary)
    }

    pub(in crate::local_primitives) fn aggregate_vortex_dictionary_accessor_columns(
        &self,
    ) -> String {
        aggregate_accessor_set_summary(&self.aggregate_vortex_dictionary_accessor_columns)
    }

    pub(in crate::local_primitives) fn aggregate_chunk_dictionary_accessor_columns(
        &self,
    ) -> String {
        aggregate_accessor_set_summary(&self.aggregate_chunk_dictionary_accessor_columns)
    }

    pub(in crate::local_primitives) fn aggregate_primitive_accessor_columns(&self) -> String {
        aggregate_accessor_set_summary(&self.aggregate_primitive_accessor_columns)
    }

    pub(in crate::local_primitives) fn aggregate_materialized_accessor_columns(&self) -> String {
        aggregate_accessor_set_summary(&self.aggregate_materialized_accessor_columns)
    }

    pub(in crate::local_primitives) fn aggregate_accessor_blockers(&self) -> String {
        aggregate_accessor_set_summary(&self.aggregate_accessor_blockers)
    }

    fn has_owned_string_count_partials(&self) -> bool {
        self.aggregate_accessor_summary
            .contains("native_canonical_utf8_owned_all_key_count_partial")
            || self
                .aggregate_accessor_summary
                .contains("native_compound_owned_all_key_count_partial")
            || self
                .aggregate_accessor_summary
                .contains("native_compound_complete_key_partition_counts")
            || self
                .aggregate_accessor_summary
                .contains("native_dictionary_owned_all_key_count_partial")
            || self
                .aggregate_accessor_summary
                .contains("native_complete_key_partition_counts")
    }

    pub(in crate::local_primitives) fn aggregate_accessor_materialization_status(
        &self,
    ) -> &'static str {
        if self.aggregate_accessor_summary.is_empty() {
            "not_observed"
        } else if self.aggregate_materialized_accessor_columns.is_empty()
            && self.has_owned_string_count_partials()
        {
            "native_canonical_utf8_with_optional_dictionary_or_primitive"
        } else if self.aggregate_materialized_accessor_columns.is_empty()
            && !self.aggregate_vortex_dictionary_accessor_columns.is_empty()
        {
            "vortex_dictionary_or_primitive_only"
        } else if self.aggregate_materialized_accessor_columns.is_empty()
            && !self.aggregate_chunk_dictionary_accessor_columns.is_empty()
        {
            "chunk_dictionary_or_primitive_only"
        } else if self.aggregate_materialized_accessor_columns.is_empty() {
            "primitive_only"
        } else if !self.aggregate_vortex_dictionary_accessor_columns.is_empty()
            || !self.aggregate_chunk_dictionary_accessor_columns.is_empty()
            || !self.aggregate_primitive_accessor_columns.is_empty()
            || self.has_owned_string_count_partials()
        {
            "mixed_direct_and_materialized_accessors"
        } else {
            "materialized_accessors_only"
        }
    }

    fn string_count_topk_aggregate_update_strategy(&self) -> Option<&'static str> {
        if self.string_count_topk_first_pass_exact_counts {
            if self.string_count_topk_first_pass_late_measures
                && self.string_count_topk_dictionary_code_reuse
            {
                Some("string_dictionary_code_count_topk_first_pass_late_measure_exact")
            } else if self.string_count_topk_first_pass_late_measures {
                Some("string_count_topk_first_pass_late_measure_exact")
            } else if self.string_count_topk_first_pass_exact_histogram_promoted() {
                if self.has_owned_string_count_partials() {
                    Some("string_owned_all_key_count_partials_first_pass_exact_histogram")
                } else {
                    Some("string_dictionary_code_count_topk_first_pass_exact_histogram")
                }
            } else if self.string_count_topk_dictionary_code_reuse {
                Some("string_dictionary_code_count_topk_heavy_hitter_first_pass_exact")
            } else {
                Some("string_count_topk_heavy_hitter_first_pass_exact")
            }
        } else if self.string_count_topk_late_measure_direct_updates {
            if self.string_count_topk_dictionary_code_reuse {
                Some("string_dictionary_code_count_topk_late_measure_recount")
            } else {
                Some("string_count_topk_late_measure_recount")
            }
        } else if self.string_count_topk_heavy_hitter_direct_updates {
            if self.string_count_topk_dictionary_code_reuse {
                Some("string_dictionary_code_count_topk_heavy_hitter_late_recount")
            } else {
                Some("string_count_topk_heavy_hitter_late_recount")
            }
        } else {
            None
        }
    }

    pub(in crate::local_primitives) fn aggregate_update_strategy(&self) -> &'static str {
        if let Some(finalized) = &self.finalized_distinct_counts {
            if finalized.is_utf8() {
                "native_utf8_group_integer_complete_pair_distinct"
            } else {
                "complete_integer_pair_partition_distinct"
            }
        } else if self.single_numeric_count_direct_updates {
            "single_numeric_count_direct_group_update"
        } else if self.source_order_numeric_utf8_dictionary_direct_updates {
            "source_order_numeric_utf8_dictionary_code_count_star_group_update"
        } else if self.numeric_minute_string_dictionary_code_reuse {
            "numeric_minute_string_dictionary_code_direct_group_update"
        } else if self.numeric_minute_string_count_direct_updates {
            "numeric_minute_string_count_direct_group_update"
        } else if self.numeric_pair_late_measure_near_unique_directory_updates {
            "numeric_pair_near_unique_directory_count_topk_late_measure_second_pass"
        } else if self.numeric_pair_late_measure_direct_updates {
            "numeric_pair_count_topk_late_measure_second_pass"
        } else if self.numeric_pair_compact_direct_updates {
            "numeric_pair_direct_group_update"
        } else if self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            if self.numeric_utf8_topk_first_pass_exact_counts
                && self.numeric_utf8_topk_dictionary_code_reuse
            {
                "numeric_utf8_dictionary_code_count_topk_heavy_hitter_first_pass_exact"
            } else if self.numeric_utf8_topk_first_pass_exact_counts {
                "numeric_utf8_count_topk_heavy_hitter_first_pass_exact"
            } else if self.numeric_utf8_topk_dictionary_code_reuse {
                "numeric_utf8_dictionary_code_count_topk_heavy_hitter_late_recount"
            } else {
                "numeric_utf8_count_topk_heavy_hitter_late_recount"
            }
        } else if let Some(strategy) = self.string_count_topk_aggregate_update_strategy() {
            strategy
        } else if self.string_count_distinct_topk_first_pass_exact_sets {
            if self.string_count_distinct_topk_dictionary_code_reuse {
                "string_dictionary_code_count_distinct_topk_heavy_hitter_first_pass_exact"
            } else {
                "string_count_distinct_topk_heavy_hitter_first_pass_exact"
            }
        } else if self.string_count_distinct_topk_heavy_hitter_direct_updates {
            if self.string_count_distinct_topk_dictionary_code_reuse {
                "string_dictionary_code_count_distinct_topk_heavy_hitter_late_recount"
            } else {
                "string_count_distinct_topk_heavy_hitter_late_recount"
            }
        } else if self.transformed_dictionary_compact_code_pair_partials {
            "transformed_dictionary_compact_code_pair_partial_group_update"
        } else if self.dictionary_group_compact_measure_direct_updates {
            "dictionary_group_compact_count_sum_avg_group_update"
        } else if self.transformed_dictionary_dense_general_chunk_partials {
            "transformed_dictionary_dense_general_chunk_partial_group_update"
        } else if self.transformed_dictionary_compact_direct_updates {
            "transformed_dictionary_compact_count_sum_avg_group_update"
        } else if self.transformed_dictionary_dense_general_direct_updates {
            "transformed_dictionary_dense_general_measure_group_update"
        } else if self.transformed_dictionary_general_direct_updates {
            "transformed_dictionary_general_measure_group_update"
        } else if self.transformed_dictionary_direct_updates {
            "transformed_dictionary_count_star_group_update"
        } else if self.transformed_materialized_partial_updates {
            "transformed_materialized_string_partial_count_star_group_update"
        } else if self.chunk_materialized_partial_updates {
            "materialized_string_partial_count_star_group_update"
        } else if self.chunk_dictionary_direct_updates {
            "chunk_dictionary_count_star_group_update"
        } else if self.count_star_direct_updates {
            "count_star_direct_group_update"
        } else if self.compact_measure_direct_updates {
            "direct_count_sum_avg_group_update"
        } else if self.grouped_count_distinct_pair_preunion_chunk_group_partials {
            "direct_accessor_count_distinct_pair_preunion_chunk_group_update"
        } else if self.grouped_count_distinct_pair_preunion_updates {
            "direct_accessor_count_distinct_pair_preunion_group_update"
        } else if self.general_direct_count_distinct_updates {
            "direct_accessor_count_distinct_group_update"
        } else if self.general_direct_updates {
            "direct_accessor_general_group_update"
        } else {
            "row_state_update"
        }
    }

    pub(in crate::local_primitives) fn expression_fusion_strategy(&self) -> &'static str {
        if self.transformed_dictionary_dense_general_transform_fusion
            || self.transformed_dictionary_general_transform_fusion
        {
            "dictionary_weighted_transform_fusion"
        } else {
            "none"
        }
    }

    pub(in crate::local_primitives) fn expression_plan_fingerprint_status(&self) -> &'static str {
        if self.transformed_dictionary_dense_general_transform_fusion
            || self.transformed_dictionary_general_transform_fusion
        {
            "shared_dictionary_value_transform_update"
        } else {
            "not_required"
        }
    }

    fn string_count_topk_compact_group_state_strategy(&self) -> Option<&'static str> {
        if self.string_count_topk_first_pass_exact_counts {
            if self.string_count_topk_first_pass_late_measures
                && self.string_count_topk_dictionary_code_reuse
            {
                Some("string_dictionary_code_heavy_hitter_exact_late_measure_group_state")
            } else if self.string_count_topk_first_pass_late_measures {
                Some("string_heavy_hitter_exact_late_measure_group_state")
            } else if self.string_count_topk_first_pass_exact_histogram_promoted() {
                Some("string_dictionary_code_first_pass_exact_histogram_group_state")
            } else if self.string_count_topk_dictionary_code_reuse {
                Some("string_dictionary_code_heavy_hitter_exact_count_star_group_state")
            } else {
                Some("string_heavy_hitter_exact_count_star_group_state")
            }
        } else if self.string_count_topk_late_measure_direct_updates {
            if self.string_count_topk_dictionary_code_reuse {
                Some("string_dictionary_code_heavy_hitter_candidate_late_measure_group_state")
            } else {
                Some("string_heavy_hitter_candidate_late_measure_group_state")
            }
        } else if self.string_count_topk_heavy_hitter_direct_updates {
            if self.string_count_topk_dictionary_code_reuse {
                Some("string_dictionary_code_heavy_hitter_candidate_count_star_group_state")
            } else {
                Some("string_heavy_hitter_candidate_count_star_group_state")
            }
        } else {
            None
        }
    }

    pub(in crate::local_primitives) fn compact_group_state_strategy(&self) -> &'static str {
        if self.finalized_distinct_counts.is_some() {
            "finalized_exact_distinct_counts"
        } else if self.single_numeric_count_direct_updates {
            "single_numeric_compact_count_star_group_state"
        } else if self.source_order_numeric_utf8_dictionary_direct_updates {
            "source_order_numeric_utf8_dictionary_code_compact_count_star_group_state"
        } else if self.numeric_minute_string_dictionary_code_reuse {
            "numeric_minute_string_dictionary_code_compact_count_star_group_state"
        } else if self.numeric_minute_string_count_direct_updates {
            "numeric_minute_string_compact_count_star_group_state"
        } else if self.numeric_pair_late_measure_near_unique_directory_updates {
            "numeric_pair_near_unique_count_topk_late_measure_group_state"
        } else if self.numeric_pair_late_measure_direct_updates {
            "numeric_pair_count_topk_late_measure_group_state"
        } else if self.numeric_pair_compact_direct_updates {
            "numeric_pair_compact_count_sum_avg_group_state"
        } else if self.numeric_utf8_topk_exact_counts.is_some() {
            if self.numeric_utf8_topk_first_pass_exact_counts
                && self.numeric_utf8_topk_dictionary_code_reuse
            {
                "numeric_utf8_dictionary_code_heavy_hitter_exact_count_star_group_state"
            } else if self.numeric_utf8_topk_first_pass_exact_counts {
                "numeric_utf8_heavy_hitter_exact_count_star_group_state"
            } else if self.numeric_utf8_topk_dictionary_code_reuse {
                "numeric_utf8_dictionary_code_heavy_hitter_candidate_count_star_group_state"
            } else {
                "numeric_utf8_heavy_hitter_candidate_count_star_group_state"
            }
        } else if let Some(strategy) = self.string_count_topk_compact_group_state_strategy() {
            strategy
        } else if self.string_count_distinct_topk_first_pass_exact_sets {
            if self.string_count_distinct_topk_dictionary_code_reuse {
                "string_dictionary_code_heavy_hitter_exact_count_distinct_group_state"
            } else {
                "string_heavy_hitter_exact_count_distinct_group_state"
            }
        } else if self.string_count_distinct_topk_heavy_hitter_direct_updates {
            if self.string_count_distinct_topk_dictionary_code_reuse {
                "string_dictionary_code_heavy_hitter_candidate_count_distinct_group_state"
            } else {
                "string_heavy_hitter_candidate_count_distinct_group_state"
            }
        } else if self.transformed_dictionary_compact_code_pair_partials {
            "chunk_dictionary_transformed_compact_code_pair_group_state"
        } else if self.dictionary_group_compact_measure_direct_updates {
            "chunk_dictionary_compact_count_sum_avg_group_state"
        } else if self.transformed_dictionary_compact_direct_updates {
            "chunk_dictionary_transformed_compact_count_sum_avg_group_state"
        } else if self.transformed_dictionary_dense_general_chunk_partials {
            "dense_transformed_dictionary_chunk_partial_measure_group_state"
        } else if self.transformed_dictionary_dense_general_direct_updates {
            "dense_transformed_dictionary_general_measure_group_state"
        } else if self.transformed_dictionary_general_direct_updates {
            "chunk_dictionary_transformed_general_measure_group_state"
        } else if self.transformed_dictionary_direct_updates {
            "chunk_dictionary_transformed_count_star_group_state"
        } else if self.chunk_dictionary_direct_updates {
            "chunk_dictionary_count_star_group_state"
        } else if self.transformed_materialized_partial_updates {
            "chunk_materialized_transformed_partial_count_star_group_state"
        } else if self.chunk_materialized_partial_updates {
            "chunk_materialized_partial_count_star_group_state"
        } else if self.compact_measure_direct_updates {
            "compact_count_sum_avg_group_state"
        } else if self.count_star_direct_updates
            && self
                .groups
                .values()
                .any(|group| group.compact_count_star().is_some())
        {
            "compact_count_star_group_state"
        } else if self.grouped_count_distinct_pair_preunion_chunk_group_partials {
            "generic_direct_accessor_group_state+packed_integer_pair_preunion+chunk_group_partials"
        } else if self.grouped_count_distinct_pair_preunion_updates {
            "generic_direct_accessor_group_state+packed_integer_pair_preunion"
        } else if self.general_direct_updates {
            "generic_direct_accessor_group_state"
        } else {
            "generic_group_state"
        }
    }

    pub(in crate::local_primitives) fn group_key_storage(&self) -> &'static str {
        if self.single_numeric_count_groups.is_some() {
            "typed_single_numeric_key"
        } else if self.source_order_numeric_utf8_dictionary_direct_updates {
            "source_order_retained_numeric_utf8_dictionary_code_keys"
        } else if self.numeric_minute_string_count_groups.is_some() {
            if self.numeric_minute_string_dictionary_code_reuse {
                return "typed_numeric_minute_dictionary_code_key";
            }
            "typed_numeric_minute_interned_utf8_key"
        } else if self.numeric_pair_late_measure_near_unique_directory_updates {
            "typed_numeric_pair_near_unique_seen_key_directory"
        } else if self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
        {
            "typed_numeric_pair_key"
        } else if self.numeric_utf8_topk_exact_counts.is_some()
            || self.numeric_utf8_topk_candidate_keys.is_some()
        {
            if self.numeric_utf8_topk_dictionary_code_reuse {
                "bounded_numeric_utf8_dictionary_code_heavy_hitter_candidates"
            } else {
                "bounded_numeric_utf8_heavy_hitter_candidates"
            }
        } else if self.string_count_topk_exact_counts.is_some()
            || self.string_count_topk_candidate_ids.is_some()
        {
            if self.string_count_topk_first_pass_exact_histogram_promoted() {
                "exact_string_dictionary_histogram_groups"
            } else if self.string_count_topk_dictionary_code_reuse {
                "bounded_string_dictionary_code_heavy_hitter_candidates"
            } else {
                "bounded_string_heavy_hitter_candidates"
            }
        } else if self.string_count_distinct_topk_exact_sets.is_some()
            || self.string_count_distinct_topk_candidate_ids.is_some()
        {
            if self.string_count_distinct_topk_first_pass_exact_sets
                && self.string_count_distinct_topk_dictionary_code_reuse
            {
                "bounded_string_dictionary_code_count_distinct_exact_groups"
            } else if self.string_count_distinct_topk_dictionary_code_reuse {
                "bounded_string_dictionary_code_count_distinct_heavy_hitter_candidates"
            } else {
                "bounded_string_count_distinct_heavy_hitter_candidates"
            }
        } else if self.transformed_dictionary_dense_general_groups.is_some() {
            "dense_transformed_dictionary_interned_utf8_key"
        } else if self.grouped_count_distinct_pair_preunion_chunk_group_partials {
            "typed_single_key+packed_integer_pair_preunion+chunk_group_partials"
        } else if self.grouped_count_distinct_pair_preunion_updates {
            "typed_single_key+packed_integer_pair_preunion"
        } else if self.string_interner.len() > 0 && self.group_key_indices.len() > 1 {
            "typed_tuple_key+interned_utf8"
        } else if self.string_interner.len() > 0 {
            "typed_single_key+interned_utf8"
        } else if self.group_key_indices.len() > 1 {
            "typed_tuple_key"
        } else {
            "typed_single_key"
        }
    }

    pub(in crate::local_primitives) fn group_state_mode(&self) -> &'static str {
        if self.single_numeric_count_direct_updates {
            "single_numeric_hot_hash_map"
        } else if self.source_order_numeric_utf8_dictionary_direct_updates {
            "source_order_numeric_utf8_dictionary_candidate_slots"
        } else if self.numeric_minute_string_dictionary_code_reuse {
            "numeric_minute_string_dictionary_code_hot_hash_map"
        } else if self.numeric_minute_string_count_direct_updates {
            "numeric_minute_string_hot_hash_map"
        } else if self.numeric_pair_late_measure_near_unique_directory_updates {
            "numeric_pair_near_unique_count_directory_then_retained_measure_state"
        } else if self.numeric_pair_late_measure_direct_updates {
            "numeric_pair_count_state_then_retained_measure_state"
        } else if self.numeric_pair_compact_direct_updates {
            "numeric_pair_hot_hash_map"
        } else if self.numeric_utf8_topk_exact_counts.is_some() {
            if self.numeric_utf8_topk_first_pass_exact_counts
                && self.numeric_utf8_topk_dictionary_code_reuse
            {
                "numeric_utf8_dictionary_code_heavy_hitter_exact_first_pass"
            } else if self.numeric_utf8_topk_first_pass_exact_counts {
                "numeric_utf8_heavy_hitter_exact_first_pass"
            } else if self.numeric_utf8_topk_dictionary_code_reuse {
                "numeric_utf8_dictionary_code_candidate_state_then_exact_recount"
            } else {
                "numeric_utf8_heavy_hitter_candidate_state_then_exact_recount"
            }
        } else if self.string_count_topk_first_pass_exact_counts {
            if self.string_count_topk_first_pass_late_measures
                && self.string_count_topk_dictionary_code_reuse
            {
                "string_dictionary_code_heavy_hitter_exact_first_pass_late_measure"
            } else if self.string_count_topk_first_pass_late_measures {
                "string_heavy_hitter_exact_first_pass_late_measure"
            } else if self.string_count_topk_first_pass_exact_histogram_promoted() {
                "string_dictionary_code_first_pass_exact_histogram"
            } else if self.string_count_topk_dictionary_code_reuse {
                "string_dictionary_code_heavy_hitter_exact_first_pass"
            } else {
                "string_heavy_hitter_exact_first_pass"
            }
        } else if self.string_count_topk_heavy_hitter_direct_updates {
            if self.string_count_topk_dictionary_code_reuse {
                "string_dictionary_code_candidate_state_then_exact_recount"
            } else {
                "string_heavy_hitter_candidate_state_then_exact_recount"
            }
        } else if self.string_count_distinct_topk_heavy_hitter_direct_updates {
            if self.string_count_distinct_topk_first_pass_exact_sets
                && self.string_count_distinct_topk_dictionary_code_reuse
            {
                "string_dictionary_code_count_distinct_exact_first_pass"
            } else if self.string_count_distinct_topk_first_pass_exact_sets {
                "string_count_distinct_exact_first_pass"
            } else if self.string_count_distinct_topk_dictionary_code_reuse {
                "string_dictionary_code_count_distinct_candidate_state_then_exact_recount"
            } else {
                "string_count_distinct_heavy_hitter_candidate_state_then_exact_recount"
            }
        } else if self.transformed_dictionary_compact_code_pair_partials {
            "transformed_chunk_dictionary_compact_code_pair_map"
        } else if self.dictionary_group_compact_measure_direct_updates {
            "chunk_dictionary_compact_measure_code_map"
        } else if self.transformed_dictionary_compact_direct_updates {
            "transformed_chunk_dictionary_compact_measure_code_map"
        } else if self.transformed_dictionary_dense_general_chunk_partials {
            "dense_transformed_dictionary_chunk_partial_accumulators"
        } else if self.transformed_dictionary_dense_general_direct_updates {
            "dense_transformed_dictionary_general_accumulators"
        } else if self.transformed_dictionary_general_direct_updates {
            "transformed_chunk_dictionary_general_measure_code_map"
        } else if self.transformed_dictionary_direct_updates {
            "transformed_chunk_dictionary_code_map"
        } else if self.chunk_dictionary_direct_updates {
            "chunk_dictionary_code_map"
        } else if self.transformed_materialized_partial_updates {
            "transformed_chunk_materialized_partial_map"
        } else if self.chunk_materialized_partial_updates {
            "chunk_materialized_partial_map"
        } else if self.grouped_count_distinct_pair_preunion_chunk_group_partials {
            "direct_accessor_count_distinct_pair_preunion_chunk_group_partials"
        } else if self.grouped_count_distinct_pair_preunion_updates {
            "direct_accessor_count_distinct_pair_preunion_hot_hash_map"
        } else if self.general_direct_updates {
            "direct_accessor_hot_hash_map"
        } else {
            "all_hot_hash_map"
        }
    }

    pub(in crate::local_primitives) fn source_order_key_retention(&self) -> &'static str {
        if self.request.order_by.is_empty() {
            "source_order_keys_retained"
        } else {
            "ordered_route_source_order_keys_elided"
        }
    }

    pub(in crate::local_primitives) fn group_count(&self) -> usize {
        if let Some(finalized) = &self.finalized_distinct_counts {
            return finalized.group_count();
        }
        if let Some(groups) = self.complete_key_partition_group_count {
            return groups;
        }
        if let Some(groups) = self.single_numeric_count_groups.as_ref() {
            return groups.len();
        }
        if let Some(groups) = self.numeric_minute_string_count_groups.as_ref() {
            return groups.len();
        }
        if let Some(candidate_group_count) = self.numeric_pair_late_measure_candidate_group_count {
            return candidate_group_count;
        }
        if let Some(directory) = self
            .numeric_pair_late_measure_near_unique_directory
            .as_ref()
        {
            return directory.candidate_group_count();
        }
        if let Some(groups) = self.numeric_pair_late_measure_count_groups.as_ref() {
            return groups.len();
        }
        if let Some(groups) = self.numeric_pair_compact_groups.as_ref() {
            return groups.len();
        }
        if let Some(groups) = self.string_count_topk_exact_counts.as_ref() {
            return self.groups.len().max(groups.len());
        }
        if let Some(groups) = self.string_count_distinct_topk_exact_sets.as_ref() {
            return groups.len();
        }
        if let Some(groups) = self.numeric_utf8_topk_exact_counts.as_ref() {
            return groups.len();
        }
        if let Some(groups) = self.transformed_dictionary_dense_general_groups.as_ref() {
            return groups.len();
        }
        self.groups.len()
    }

    pub(in crate::local_primitives) fn single_numeric_count_order_alias(&self) -> Result<&str> {
        let [order] = self.request.order_by.as_slice() else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate requires exactly one order expression; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        if !order.descending {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate requires descending count order; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        if self.state_template.count_star_alias()? == order.column {
            Ok(order.column.as_str())
        } else {
            Err(ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate requires ORDER BY to reference a count alias; no fallback execution was attempted"
                    .to_string(),
            ))
        }
    }

    pub(super) fn numeric_pair_count_order_alias(&self) -> Result<&str> {
        let [order] = self.request.order_by.as_slice() else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate requires exactly one order expression; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        if !order.descending {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate requires descending count order; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate compact measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if specs.iter().any(|spec| {
            spec.alias == order.column && spec.function == SimpleAggregateFunction::Count
        }) {
            Ok(order.column.as_str())
        } else {
            Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate requires ORDER BY to reference a count alias; no fallback execution was attempted"
                    .to_string(),
            ))
        }
    }

    pub(in crate::local_primitives) fn materialized_group_value_count(&self) -> usize {
        if self.single_numeric_count_groups.is_some() {
            return 0;
        }
        if self.numeric_pair_late_measure_count_groups.is_some() {
            return 0;
        }
        if self
            .numeric_pair_late_measure_near_unique_directory
            .is_some()
        {
            return 0;
        }
        if self.numeric_pair_compact_groups.is_some() {
            return 0;
        }
        if self.numeric_minute_string_count_groups.is_some() {
            return 0;
        }
        if self.numeric_utf8_topk_exact_counts.is_some() {
            return 0;
        }
        if self.string_count_topk_exact_counts.is_some()
            && !self.string_count_topk_late_measure_direct_updates
        {
            return 0;
        }
        if self.string_count_distinct_topk_exact_sets.is_some() {
            return 0;
        }
        if self.transformed_dictionary_dense_general_groups.is_some() {
            return 0;
        }
        self.groups
            .values()
            .filter_map(GroupedAggregateState::group_values)
            .map(Vec::len)
            .sum()
    }

    pub(super) fn annotate_transformed_dictionary_key_cache_summary(
        &self,
        payload: &mut serde_json::Value,
    ) -> Result<()> {
        if self.transformed_dictionary_key_cache.is_empty() {
            return Ok(());
        }
        json_object_insert_str(
            payload,
            "transformed_dictionary_transform_code_map_status",
            if self.transformed_dictionary_key_cache_saturated {
                "bounded_transform_key_cache_saturated"
            } else if self.transformed_dictionary_key_cache_hits > 0 {
                "bounded_transform_key_cache_reused"
            } else {
                "bounded_transform_key_cache_populated"
            },
        )?;
        json_object_insert_usize(
            payload,
            "transformed_dictionary_transform_code_map_entries",
            self.transformed_dictionary_key_cache.len(),
        )?;
        json_object_insert_usize(
            payload,
            "transformed_dictionary_transform_code_map_cap",
            self.transformed_dictionary_key_cache_cap(),
        )?;
        json_object_insert_u64(
            payload,
            "transformed_dictionary_transform_code_map_hits",
            self.transformed_dictionary_key_cache_hits,
        )?;
        json_object_insert_u64(
            payload,
            "transformed_dictionary_transform_code_map_misses",
            self.transformed_dictionary_key_cache_misses,
        )?;
        json_object_insert_bool(
            payload,
            "transformed_dictionary_transform_code_map_saturated",
            self.transformed_dictionary_key_cache_saturated,
        )?;
        Ok(())
    }

    pub(super) fn annotate_count_distinct_pair_preunion_summary(
        &self,
        payload: &mut serde_json::Value,
    ) -> Result<()> {
        if !self.grouped_count_distinct_pair_preunion_updates {
            return Ok(());
        }
        json_object_insert_bool(
            payload,
            "grouped_count_distinct_pair_preunion_updates",
            self.grouped_count_distinct_pair_preunion_updates,
        )?;
        json_object_insert_u64(
            payload,
            "grouped_count_distinct_pair_preunion_input_rows",
            self.grouped_count_distinct_pair_preunion_input_rows,
        )?;
        json_object_insert_u64(
            payload,
            "grouped_count_distinct_pair_preunion_unique_pairs",
            self.grouped_count_distinct_pair_preunion_unique_pairs,
        )?;
        json_object_insert_bool(
            payload,
            "grouped_count_distinct_pair_preunion_chunk_group_partials",
            self.grouped_count_distinct_pair_preunion_chunk_group_partials,
        )?;
        json_object_insert_u64(
            payload,
            "grouped_count_distinct_pair_preunion_chunk_groups",
            self.grouped_count_distinct_pair_preunion_chunk_groups,
        )?;
        json_object_insert_u64(
            payload,
            "aggregate_bound_numeric_recipe_chunks",
            self.bound_numeric_recipe_chunks,
        )?;
        json_object_insert_u64(
            payload,
            "grouped_count_distinct_pair_preunion_duplicate_rows_elided",
            self.grouped_count_distinct_pair_preunion_input_rows
                .saturating_sub(self.grouped_count_distinct_pair_preunion_unique_pairs),
        )?;
        Ok(())
    }

    pub(in crate::local_primitives) fn estimated_group_key_storage_bytes(&self) -> usize {
        if let Some(finalized) = &self.finalized_distinct_counts {
            return finalized
                .retained_count()
                .saturating_mul(size_of::<AggregateSingleNumericKey>());
        }
        if let Some(groups) = self.single_numeric_count_groups.as_ref() {
            return groups
                .len()
                .saturating_mul(std::mem::size_of::<AggregateSingleNumericKey>());
        }
        if let Some(groups) = self.numeric_pair_late_measure_count_groups.as_ref() {
            return groups
                .len()
                .saturating_mul(std::mem::size_of::<AggregateNumericPairKey>());
        }
        if let Some(directory) = self
            .numeric_pair_late_measure_near_unique_directory
            .as_ref()
        {
            return directory
                .candidate_group_count()
                .saturating_mul(std::mem::size_of::<AggregateNumericPairKey>())
                .saturating_add(
                    directory
                        .duplicate_key_count()
                        .saturating_mul(std::mem::size_of::<AggregateNumericPairKey>()),
                );
        }
        if let Some(groups) = self.numeric_pair_compact_groups.as_ref() {
            return groups
                .len()
                .saturating_mul(std::mem::size_of::<AggregateNumericPairKey>());
        }
        if let Some(groups) = self.numeric_minute_string_count_groups.as_ref() {
            return groups
                .len()
                .saturating_mul(std::mem::size_of::<AggregateNumericMinuteStringKey>());
        }
        if let Some(groups) = self.numeric_utf8_topk_exact_counts.as_ref() {
            return groups
                .len()
                .saturating_mul(std::mem::size_of::<AggregateNumericUtf8InternedKey>());
        }
        if let Some(groups) = self.string_count_topk_exact_counts.as_ref() {
            let candidate_groups = self.groups.len().max(groups.len());
            return candidate_groups.saturating_mul(
                std::mem::size_of::<u64>().saturating_add(std::mem::size_of::<u64>()),
            );
        }
        if let Some(groups) = self.string_count_distinct_topk_exact_sets.as_ref() {
            return groups.len().saturating_mul(std::mem::size_of::<u64>());
        }
        if let Some(groups) = self.transformed_dictionary_dense_general_groups.as_ref() {
            return groups.len().saturating_mul(std::mem::size_of::<u64>());
        }
        self.groups
            .keys()
            .map(AggregateGroupKey::estimated_storage_bytes)
            .sum()
    }

    pub(in crate::local_primitives) fn estimated_group_string_storage_bytes(&self) -> usize {
        if let Some(finalized) = &self.finalized_distinct_counts {
            return finalized.text_bytes();
        }
        if self.numeric_utf8_topk_exact_counts.is_some() {
            return self.string_interner.retained_bytes();
        }
        if self.string_count_topk_exact_counts.is_some() {
            return self.string_interner.retained_bytes();
        }
        if self.string_count_distinct_topk_exact_sets.is_some() {
            return self.string_interner.retained_bytes();
        }
        self.string_interner.retained_bytes()
    }
}
