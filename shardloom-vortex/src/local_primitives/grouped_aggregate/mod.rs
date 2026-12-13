//! Initialize the grouped reducer and its bounded state. Each child implements one part of
//! the same reducer. The consumer controls row and publication order.

use super::{
    AggregateGroupRuntimeColumn, AggregateStringInterner, AggregateValueTransform,
    GroupedAggregateStates, NativeNumericAccessorWork, Result, ShardLoomError,
    SimpleAggregateStates, TransformedDictionaryKeyCache, VortexLocalPrimitiveResourceEnvelope,
    VortexSimpleAggregateRequest, admit_aggregate_state_policy, aggregate_group_key_indices,
    native_numeric_execution_ctx, source_order_candidate_filter,
};

mod budget;
mod dictionary_count;
mod dictionary_result;
mod dictionary_update;
mod distinct_topk;
mod evidence;
mod numeric_count;
mod numeric_pair;
mod numeric_text;
mod result;
mod row;
mod text_result;
mod text_topk;
mod update;

impl<'a> GroupedAggregateStates<'a> {
    #[cfg(test)]
    #[allow(clippy::too_many_lines)]
    pub(super) fn new(
        request: &'a VortexSimpleAggregateRequest,
        result_limit: Option<usize>,
        declared_columns: &'a [String],
        numeric_pair_late_measure_enabled: bool,
        string_count_topk_heavy_hitter_enabled: bool,
    ) -> Result<Self> {
        Self::new_with_resource_envelope(
            request,
            result_limit,
            declared_columns,
            numeric_pair_late_measure_enabled,
            string_count_topk_heavy_hitter_enabled,
            VortexLocalPrimitiveResourceEnvelope::new(4, 2)?,
            Some(&vortex::session::VortexSession::empty()),
        )
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn new_with_resource_envelope(
        request: &'a VortexSimpleAggregateRequest,
        result_limit: Option<usize>,
        declared_columns: &'a [String],
        numeric_pair_late_measure_enabled: bool,
        string_count_topk_heavy_hitter_enabled: bool,
        resource_envelope: VortexLocalPrimitiveResourceEnvelope,
        session: Option<&vortex::session::VortexSession>,
    ) -> Result<Self> {
        admit_aggregate_state_policy(request, resource_envelope)?;
        let mut group_columns = request
            .group_by
            .iter()
            .map(|column| {
                let index = declared_columns
                    .iter()
                    .position(|value| value == column.as_str())
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(format!(
                            "local Vortex grouped aggregate column '{}' was not projected; no fallback execution was attempted",
                            column.as_str()
                        ))
                })?;
                Ok(AggregateGroupRuntimeColumn {
                    name: column.as_str().to_string(),
                    source_column: column.as_str().to_string(),
                    column_index: index,
                    extra_column_indices: Vec::new(),
                    transform: AggregateValueTransform::Identity,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        for expression in &request.group_expressions {
            let index = declared_columns
                .iter()
                .position(|value| value == expression.column.as_str())
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(format!(
                        "local Vortex grouped aggregate expression source column '{}' was not projected; no fallback execution was attempted",
                        expression.column.as_str()
                    ))
                })?;
            let extra_column_indices = expression
                .extra_columns
                .iter()
                .map(|column| {
                    declared_columns
                        .iter()
                        .position(|value| value == column.as_str())
                        .ok_or_else(|| {
                            ShardLoomError::InvalidOperation(format!(
                                "local Vortex grouped aggregate expression auxiliary column '{}' was not projected; no fallback execution was attempted",
                                column.as_str()
                            ))
                        })
                })
                .collect::<Result<Vec<_>>>()?;
            group_columns.push(AggregateGroupRuntimeColumn {
                name: expression.alias.clone(),
                source_column: expression.column.as_str().to_string(),
                column_index: index,
                extra_column_indices,
                transform: AggregateValueTransform::from_expression(expression)?,
            });
        }
        if group_columns.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate requires at least one group column; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let output_columns = request.output_columns();
        for order in &request.order_by {
            if !output_columns.iter().any(|column| column == &order.column) {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "local Vortex grouped aggregate order column '{}' is not a group column or aggregate alias; no fallback execution was attempted",
                    order.column
                )));
            }
        }
        let group_key_indices = aggregate_group_key_indices(&group_columns);
        let state_template = SimpleAggregateStates::new(request, declared_columns)?;
        let compact_measure_specs = state_template.compact_group_measure_specs(
            request.group_by.len() == 1 && request.group_expressions.is_empty(),
        );
        Ok(Self {
            native_execution_ctx: session.map(native_numeric_execution_ctx),
            request,
            result_limit,
            resource_envelope,
            group_columns,
            group_key_indices,
            state_template,
            compact_measure_specs,
            groups: rustc_hash::FxHashMap::default(),
            finalized_distinct_counts: None,
            single_numeric_count_groups: None,
            numeric_pair_compact_groups: None,
            numeric_pair_late_measure_enabled,
            numeric_pair_late_measure_count_groups: None,
            numeric_pair_late_measure_near_unique_directory: None,
            numeric_pair_late_measure_retained_keys: None,
            numeric_pair_late_measure_retained_candidates: None,
            numeric_pair_partition_selection: None,
            numeric_pair_partition_selection_lease: None,
            numeric_pair_late_measure_candidate_group_count: None,
            numeric_pair_late_measure_near_unique_directory_updates: false,
            numeric_pair_late_measure_near_unique_rows: 0,
            numeric_pair_late_measure_near_unique_seen_keys: 0,
            numeric_pair_late_measure_near_unique_duplicate_keys: 0,
            string_count_topk_heavy_hitter_enabled,
            string_count_topk_heavy_hitter_sketch: None,
            string_count_topk_candidate_ids: None,
            string_count_topk_candidate_signatures: None,
            string_count_topk_candidate_id_prefilter: false,
            string_count_topk_candidate_code_prefilter: false,
            string_count_topk_exact_counts: None,
            string_count_topk_total_weight: 0,
            string_count_topk_string_group_index: None,
            string_count_topk_first_pass_exact_counts: false,
            string_count_topk_exact_counts_source: None,
            string_count_topk_dictionary_code_reuse: false,
            string_count_topk_late_measure_direct_updates: false,
            string_count_topk_first_pass_late_measures: false,
            string_count_topk_first_pass_late_measure_rows: 0,
            string_count_topk_first_pass_late_measure_disabled: false,
            string_count_topk_first_pass_exact_histogram_counts: None,
            string_count_topk_first_pass_exact_histogram_enabled: false,
            string_count_topk_first_pass_exact_histogram_disabled: false,
            string_count_topk_first_pass_exact_histogram_entry_budget: 0,
            string_count_topk_first_pass_exact_histogram_input_rows: 0,
            string_count_topk_first_pass_exact_histogram_input_values: 0,
            string_count_topk_dictionary_histogram_recount: false,
            string_count_topk_candidate_free_chunks_skipped: 0,
            string_count_topk_candidate_free_rows_skipped: 0,
            string_count_distinct_topk_heavy_hitter_enabled: false,
            string_count_distinct_topk_heavy_hitter_sketch: None,
            string_count_distinct_topk_candidate_ids: None,
            string_count_distinct_topk_candidate_signatures: None,
            string_count_distinct_topk_candidate_id_prefilter: false,
            string_count_distinct_topk_candidate_code_prefilter: false,
            string_count_distinct_topk_candidate_free_chunks_skipped: 0,
            string_count_distinct_topk_candidate_free_rows_skipped: 0,
            string_count_distinct_topk_exact_sets: None,
            string_count_distinct_topk_exact_sets_source: None,
            string_count_distinct_topk_first_pass_exact_sets: false,
            string_count_distinct_topk_first_pass_exact_sets_disabled: false,
            string_count_distinct_topk_first_pass_exact_set_entries: 0,
            string_count_distinct_topk_total_weight: 0,
            string_count_distinct_topk_string_group_index: None,
            string_count_distinct_topk_distinct_column_index: None,
            string_count_distinct_topk_dictionary_code_reuse: false,
            numeric_minute_string_count_groups: None,
            numeric_minute_string_group_roles: None,
            numeric_utf8_topk_heavy_hitter_enabled: false,
            numeric_utf8_topk_heavy_hitter_sketch: None,
            numeric_utf8_topk_candidate_keys: None,
            numeric_utf8_topk_candidate_parts_by_utf8_id: None,
            numeric_utf8_topk_exact_counts: None,
            numeric_utf8_topk_first_pass_exact_counts: false,
            numeric_utf8_topk_exact_counts_source: None,
            numeric_utf8_topk_group_roles: None,
            numeric_utf8_topk_total_weight: 0,
            numeric_utf8_topk_dictionary_code_reuse: false,
            numeric_utf8_topk_candidate_code_prefilter: false,
            numeric_utf8_topk_candidate_utf8_id_partition_reuse: false,
            numeric_utf8_topk_candidate_free_chunks_skipped: 0,
            numeric_utf8_topk_candidate_free_rows_skipped: 0,
            numeric_utf8_topk_chunk_compacted_updates: false,
            group_order: Vec::new(),
            string_interner: AggregateStringInterner::default(),
            complete_key_partition_group_count: None,
            complete_key_selected_lease: None,
            transformed_dictionary_dense_general_groups: None,
            transformed_dictionary_dense_general_plan: None,
            count_star_direct_updates: false,
            single_numeric_count_direct_updates: false,
            compact_measure_direct_updates: false,
            numeric_pair_compact_direct_updates: false,
            numeric_pair_late_measure_direct_updates: false,
            numeric_pair_direct_key_slice_updates: false,
            numeric_pair_chunk_compacted_updates: false,
            numeric_pair_chunk_compacted_input_rows: 0,
            numeric_pair_chunk_compacted_unique_keys: 0,
            general_direct_updates: false,
            general_worker_merged: false,
            general_direct_count_distinct_updates: false,
            grouped_count_distinct_pair_preunion_updates: false,
            grouped_count_distinct_pair_preunion_input_rows: 0,
            grouped_count_distinct_pair_preunion_unique_pairs: 0,
            grouped_count_distinct_pair_preunion_chunk_group_partials: false,
            grouped_count_distinct_pair_preunion_chunk_groups: 0,
            bound_numeric_recipe_chunks: 0,
            compact_numeric_block_chunks: 0,
            compact_numeric_block_input_rows: 0,
            string_count_topk_heavy_hitter_direct_updates: false,
            string_count_distinct_topk_heavy_hitter_direct_updates: false,
            chunk_dictionary_direct_updates: false,
            transformed_dictionary_direct_updates: false,
            transformed_dictionary_compact_direct_updates: false,
            transformed_dictionary_compact_code_pair_partials: false,
            transformed_dictionary_key_cache: TransformedDictionaryKeyCache::default(),
            transformed_dictionary_key_cache_hits: 0,
            transformed_dictionary_key_cache_misses: 0,
            transformed_dictionary_key_cache_saturated: false,
            dictionary_group_compact_measure_direct_updates: false,
            transformed_dictionary_dense_general_direct_updates: false,
            transformed_dictionary_dense_general_chunk_partials: false,
            transformed_dictionary_dense_general_chunk_partial_input_values: 0,
            transformed_dictionary_dense_general_chunk_partial_groups: 0,
            transformed_dictionary_dense_general_transform_fusion: false,
            transformed_dictionary_general_direct_updates: false,
            transformed_dictionary_general_transform_fusion: false,
            transformed_dictionary_lazy_utf8_minmax_updates: false,
            chunk_materialized_partial_updates: false,
            transformed_materialized_partial_updates: false,
            numeric_minute_string_count_direct_updates: false,
            numeric_minute_string_dictionary_code_reuse: false,
            numeric_minute_string_direct_slice_updates: false,
            numeric_minute_string_direct_slice_update_rows: 0,
            source_order_numeric_utf8_dictionary_direct_updates: false,
            source_order_candidate_filter: source_order_candidate_filter::Work::default(),
            source_order_limited_group_admission: false,
            materialized_owned_group_keys: false,
            general_direct_group_state_pre_reserved: false,
            aggregate_accessor_summary: std::collections::BTreeSet::new(),
            native_numeric_accessor_work: NativeNumericAccessorWork::default(),
            aggregate_vortex_dictionary_accessor_columns: std::collections::BTreeSet::new(),
            aggregate_chunk_dictionary_accessor_columns: std::collections::BTreeSet::new(),
            aggregate_primitive_accessor_columns: std::collections::BTreeSet::new(),
            aggregate_materialized_accessor_columns: std::collections::BTreeSet::new(),
            aggregate_accessor_blockers: std::collections::BTreeSet::new(),
        })
    }
}
