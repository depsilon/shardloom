//! Preserve exact string distinct counts through both candidate passes.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDistinctValue, AggregateValueTransform,
    GroupedAggregateStates, Result, ShardLoomError, StringCountTopKHeavyHitterSketch,
    VortexLocalPrimitiveResourceEnvelope, aggregate_direct_column_accessors_from_chunk,
    aggregate_direct_distinct_value, aggregate_direct_utf8_dictionary_interner_ids,
    aggregate_string_key_accessor_admitted, aggregate_utf8_dictionary_rows_are_non_null,
    aggregate_utf8_dictionary_value_nulls_are_absent, completed_result,
    dictionary_value_counts_for_rows, json_object_insert_bool, json_object_insert_str,
    json_object_insert_u64, required_native_execution_ctx, reserve_hash_map_capacity, result_batch,
    string_candidate_signatures_from_ids, string_topk_candidate_code_ids_from_values, usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn enable_string_count_distinct_topk_heavy_hitter(&mut self) {
        self.string_count_distinct_topk_heavy_hitter_enabled = true;
    }

    pub(in crate::local_primitives) fn update_string_count_distinct_topk_heavy_hitter_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let Some((group_index, distinct_column_index)) =
            self.string_count_distinct_topk_roles_for_accessors(accessors, row_indices)
        else {
            if self
                .string_count_distinct_topk_heavy_hitter_sketch
                .is_some()
            {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K heavy-hitter route lost its direct accessor contract; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            return Ok(false);
        };
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let group_accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter group accessor was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids,
            values,
            value_nulls,
            row_nulls,
            ..
        } = group_accessor
        else {
            return Ok(false);
        };
        debug_assert!(aggregate_utf8_dictionary_rows_are_non_null(
            row_ids,
            values.len(),
            value_nulls.as_deref(),
            row_nulls.as_deref(),
            row_indices,
        ));
        let counts = dictionary_value_counts_for_rows(row_ids, values.len(), row_indices)?;
        let dictionary_string_ids =
            aggregate_direct_utf8_dictionary_interner_ids(group_accessor, &mut self.string_interner)?
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex string count-distinct top-K heavy-hitter route requires dictionary-coded UTF-8 keys; no fallback execution was attempted"
                            .to_string(),
                    )
        })?;
        let distinct_accessor = accessors.get(distinct_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter distinct column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if distinct_accessor.len() != row_ids.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter key/value columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let capacity = self.string_count_topk_heavy_hitter_capacity();
        let sketch = self
            .string_count_distinct_topk_heavy_hitter_sketch
            .get_or_insert_with(|| StringCountTopKHeavyHitterSketch::new(capacity));
        for (value_id, count) in dictionary_string_ids.iter().copied().zip(counts) {
            if count == 0 {
                continue;
            }
            sketch.update(value_id, count)?;
            self.string_count_distinct_topk_total_weight = self
                .string_count_distinct_topk_total_weight
                .checked_add(count)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex string count-distinct top-K heavy-hitter total count overflowed u64"
                            .to_string(),
                    )
                })?;
        }
        self.update_string_count_distinct_topk_first_pass_exact_sets(
            row_ids,
            &dictionary_string_ids,
            distinct_accessor,
            row_indices,
        )?;
        self.string_count_distinct_topk_string_group_index = Some(group_index);
        self.string_count_distinct_topk_distinct_column_index = Some(distinct_column_index);
        self.string_count_distinct_topk_heavy_hitter_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.string_count_distinct_topk_dictionary_code_reuse = true;
        Ok(true)
    }

    fn update_string_count_distinct_topk_first_pass_exact_sets(
        &mut self,
        group_row_ids: &[u32],
        dictionary_string_ids: &[u64],
        distinct_accessor: &AggregateDirectColumnAccessor,
        row_indices: Option<&[usize]>,
    ) -> Result<()> {
        if self.string_count_distinct_topk_first_pass_exact_sets_disabled {
            return Ok(());
        }
        if distinct_accessor.len() != group_row_ids.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K first-pass exact-set key/value columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let budget = self.string_count_distinct_topk_first_pass_exact_set_entry_budget()?;
        let exact_sets = self
            .string_count_distinct_topk_exact_sets
            .get_or_insert_with(rustc_hash::FxHashMap::default);
        reserve_hash_map_capacity(
            exact_sets,
            dictionary_string_ids.len(),
            "string count-distinct top-K first-pass exact sets",
        )?;
        let mut next_entry_count = self.string_count_distinct_topk_first_pass_exact_set_entries;
        let mut visit_row = |exact_sets: &mut rustc_hash::FxHashMap<
            u64,
            rustc_hash::FxHashSet<AggregateDistinctValue>,
        >,
                             row_index: usize|
         -> Result<bool> {
            let code = group_row_ids.get(row_index).copied().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K first-pass exact-set row id was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let code_index = usize::try_from(code).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "local Vortex string count-distinct top-K first-pass exact-set dictionary code overflowed usize: {error}; no fallback execution was attempted"
                ))
            })?;
            let value_id = dictionary_string_ids.get(code_index).copied().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K first-pass exact-set dictionary code exceeded dictionary id count; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let exact_set = exact_sets.entry(value_id).or_default();
            let distinct_value = aggregate_direct_distinct_value(distinct_accessor, row_index)?;
            if matches!(distinct_value, AggregateDistinctValue::Null) {
                return Ok(false);
            }
            if exact_set.insert(distinct_value) {
                next_entry_count = next_entry_count.checked_add(1).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex string count-distinct top-K first-pass exact-set entry count overflowed u64"
                        .to_string(),
                    )
                })?;
                if next_entry_count > budget {
                    return Ok(true);
                }
            }
            Ok(false)
        };
        let mut disable_first_pass = false;
        match row_indices {
            Some(row_indices) => {
                for &row_index in row_indices {
                    disable_first_pass = visit_row(exact_sets, row_index)?;
                    if disable_first_pass {
                        break;
                    }
                }
            }
            None => {
                for row_index in 0..group_row_ids.len() {
                    disable_first_pass = visit_row(exact_sets, row_index)?;
                    if disable_first_pass {
                        break;
                    }
                }
            }
        }
        if disable_first_pass {
            self.string_count_distinct_topk_exact_sets = None;
            self.string_count_distinct_topk_exact_sets_source = None;
            self.string_count_distinct_topk_first_pass_exact_sets = false;
            self.string_count_distinct_topk_first_pass_exact_sets_disabled = true;
            self.string_count_distinct_topk_first_pass_exact_set_entries = 0;
            return Ok(());
        }
        self.string_count_distinct_topk_exact_sets_source = Some("first_pass_bounded_exact_sets");
        self.string_count_distinct_topk_first_pass_exact_set_entries = next_entry_count;
        Ok(())
    }

    fn string_count_distinct_topk_roles_for_accessors(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Option<(usize, usize)> {
        let (count_distinct_alias, distinct_column_index) = self
            .state_template
            .single_count_distinct_alias_and_column()?;
        if !self.string_count_distinct_topk_heavy_hitter_enabled
            || row_indices.is_some()
            || self.result_limit.is_none()
            || !self.request.having.is_empty()
            || !matches!(
                self.request.order_by.as_slice(),
                [order] if order.descending && order.column == count_distinct_alias
            )
            || self.group_key_indices.len() != 1
            || self.group_columns.len() != 1
            || !self.groups.is_empty()
            || !self.group_order.is_empty()
            || self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_heavy_hitter_sketch.is_some()
            || self.string_count_topk_exact_counts.is_some()
            || self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            return None;
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index)?;
        let group_accessor = accessors.get(group_column.column_index)?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(group_column.transform, AggregateValueTransform::Identity)
            || !aggregate_string_key_accessor_admitted(group_accessor, row_indices)
            || matches!(
                accessors.get(distinct_column_index)?,
                AggregateDirectColumnAccessor::Materialized { .. }
            )
        {
            return None;
        }
        Some((group_index, distinct_column_index))
    }

    pub(in crate::local_primitives) fn needs_string_count_distinct_topk_heavy_hitter_second_pass(
        &self,
    ) -> bool {
        self.string_count_distinct_topk_heavy_hitter_sketch
            .is_some()
            && self.string_count_distinct_topk_candidate_ids.is_none()
    }

    pub(in crate::local_primitives) fn promote_string_count_distinct_topk_exact_first_pass_if_possible(
        &mut self,
        limit: Option<usize>,
    ) -> Result<bool> {
        if limit.is_none() || self.string_count_distinct_topk_first_pass_exact_sets_disabled {
            return Ok(false);
        }
        if self.string_count_distinct_topk_exact_sets_source
            != Some("first_pass_bounded_exact_sets")
        {
            return Ok(false);
        }
        let Some(exact_sets) = self.string_count_distinct_topk_exact_sets.as_ref() else {
            return Ok(false);
        };
        if exact_sets.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K first-pass exact sets produced no candidates; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        self.string_count_distinct_topk_candidate_ids = Some(exact_sets.keys().copied().collect());
        self.string_count_distinct_topk_first_pass_exact_sets = true;
        Ok(true)
    }

    pub(in crate::local_primitives) fn prepare_string_count_distinct_topk_heavy_hitter_second_pass(
        &mut self,
    ) -> Result<()> {
        let Some(sketch) = self.string_count_distinct_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(());
        };
        let candidate_ids = sketch.candidate_ids();
        if candidate_ids.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter route produced no candidates; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let mut exact_sets = rustc_hash::FxHashMap::default();
        reserve_hash_map_capacity(
            &mut exact_sets,
            candidate_ids.len(),
            "string count-distinct top-K exact sets",
        )?;
        self.string_count_distinct_topk_candidate_signatures =
            Some(string_candidate_signatures_from_ids(
                &candidate_ids,
                &self.string_interner,
                "string count-distinct top-K candidate signature prefilter",
            )?);
        self.string_count_distinct_topk_candidate_ids = Some(candidate_ids);
        self.string_count_distinct_topk_candidate_id_prefilter = true;
        self.string_count_distinct_topk_exact_sets = Some(exact_sets);
        self.string_count_distinct_topk_exact_sets_source = Some("candidate_recount_second_pass");
        self.string_count_distinct_topk_first_pass_exact_sets = false;
        self.string_count_distinct_topk_first_pass_exact_set_entries = 0;
        Ok(())
    }

    pub(in crate::local_primitives) fn update_string_count_distinct_topk_heavy_hitter_exact_from_chunk(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
    ) -> Result<bool> {
        let accessors = aggregate_direct_column_accessors_from_chunk(
            chunk,
            declared_columns,
            required_native_execution_ctx(&mut self.native_execution_ctx)?,
        )?;
        self.native_numeric_accessor_work
            .add(&accessors.numeric_work)?;
        self.observe_aggregate_accessors(declared_columns, &accessors);
        self.update_string_count_distinct_topk_heavy_hitter_exact_from_accessors(&accessors)
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn update_string_count_distinct_topk_heavy_hitter_exact_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
    ) -> Result<bool> {
        let Some(group_index) = self.string_count_distinct_topk_string_group_index else {
            return Ok(false);
        };
        let Some(distinct_column_index) = self.string_count_distinct_topk_distinct_column_index
        else {
            return Ok(false);
        };
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter second-pass group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let group_accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter group accessor was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids,
            values,
            value_nulls,
            row_nulls,
            ..
        } = group_accessor
        else {
            return Ok(false);
        };
        let dictionary_value_count = values.len();
        if !aggregate_utf8_dictionary_value_nulls_are_absent(
            value_nulls.as_deref(),
            row_nulls.as_deref(),
        ) {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter exact recount lost its non-null dictionary contract; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let distinct_accessor = accessors.get(distinct_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter distinct column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if distinct_accessor.len() != row_ids.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter key/value columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let (candidate_count, candidate_code_ids) = {
            let Some(candidate_ids) = self.string_count_distinct_topk_candidate_ids.as_ref() else {
                return Ok(false);
            };
            (
                candidate_ids.len(),
                string_topk_candidate_code_ids_from_values(
                    values,
                    candidate_ids,
                    self.string_count_distinct_topk_candidate_signatures
                        .as_ref(),
                    &self.string_interner,
                ),
            )
        };
        if candidate_code_ids.len() != dictionary_value_count {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter candidate id count did not match dictionary values; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        self.string_count_distinct_topk_candidate_code_prefilter = true;
        if !candidate_code_ids.iter().any(Option::is_some) {
            self.mark_string_count_distinct_topk_candidate_free_chunk(row_ids.len())?;
            return Ok(true);
        }
        let exact_sets = self
            .string_count_distinct_topk_exact_sets
            .as_mut()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K heavy-hitter exact state was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        reserve_hash_map_capacity(
            exact_sets,
            candidate_count,
            "string count-distinct top-K exact sets",
        )?;
        let mut matched_rows = 0usize;
        for row_index in 0..row_ids.len() {
            let code = row_ids.get(row_index).copied().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K heavy-hitter row id was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let code_index = usize::try_from(code).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "local Vortex string count-distinct top-K heavy-hitter dictionary code overflowed usize: {error}; no fallback execution was attempted"
                ))
            })?;
            let Some(value_id) = candidate_code_ids.get(code_index).copied().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K heavy-hitter candidate code exceeded candidate id count; no fallback execution was attempted"
                        .to_string(),
                )
            })? else {
                continue;
            };
            matched_rows = matched_rows.checked_add(1).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K candidate row count overflowed usize"
                        .to_string(),
                )
            })?;
            let exact_set = exact_sets.entry(value_id).or_default();
            let distinct_value = aggregate_direct_distinct_value(distinct_accessor, row_index)?;
            if matches!(distinct_value, AggregateDistinctValue::Null) {
                continue;
            }
            exact_set.insert(distinct_value);
        }
        if matched_rows == 0 {
            self.mark_string_count_distinct_topk_candidate_free_chunk(row_ids.len())?;
        }
        Ok(true)
    }

    fn mark_string_count_distinct_topk_candidate_free_chunk(
        &mut self,
        skipped_rows: usize,
    ) -> Result<()> {
        self.string_count_distinct_topk_candidate_free_chunks_skipped = self
            .string_count_distinct_topk_candidate_free_chunks_skipped
            .checked_add(1)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K candidate-free chunk count overflowed u64"
                        .to_string(),
                )
            })?;
        self.string_count_distinct_topk_candidate_free_rows_skipped = self
            .string_count_distinct_topk_candidate_free_rows_skipped
            .checked_add(usize_to_u64(skipped_rows)?)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K candidate-free row count overflowed u64"
                        .to_string(),
                )
            })?;
        Ok(())
    }

    pub(in crate::local_primitives) fn string_count_distinct_topk_exact_proved(
        &self,
        limit: Option<usize>,
    ) -> Result<bool> {
        let Some(limit) = limit else {
            return Ok(false);
        };
        let Some(exact_sets) = self.string_count_distinct_topk_exact_sets.as_ref() else {
            return Ok(false);
        };
        let Some(sketch) = self.string_count_distinct_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(false);
        };
        if self.string_count_distinct_topk_first_pass_exact_sets {
            return Ok(!exact_sets.is_empty());
        }
        let retained_cap = self.request.offset.saturating_add(limit);
        if retained_cap == 0 || exact_sets.len() < retained_cap {
            return Ok(false);
        }
        let counts = self.string_count_distinct_topk_exact_counts(exact_sets)?;
        let mut retained = self.string_count_topk_candidates(&counts, retained_cap)?;
        self.sort_string_count_topk_candidates(&mut retained);
        let minimum_retained = retained
            .get(retained_cap.saturating_sub(1))
            .map_or(0, |candidate| candidate.count);
        let threshold = self.string_count_distinct_topk_heavy_hitter_threshold(sketch)?;
        Ok(minimum_retained > threshold)
    }

    pub(in crate::local_primitives) fn string_count_distinct_topk_heavy_hitter_exact_proof_possible(
        &self,
        limit: Option<usize>,
    ) -> Result<bool> {
        let Some(limit) = limit else {
            return Ok(false);
        };
        let Some(sketch) = self.string_count_distinct_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(false);
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        if retained_cap == 0 || sketch.candidate_len() < retained_cap {
            return Ok(false);
        }
        let mut retained = sketch.lower_bound_candidates(&self.string_interner)?;
        self.sort_string_count_topk_candidates(&mut retained);
        let minimum_retained_lower_bound = retained
            .get(retained_cap.saturating_sub(1))
            .map_or(0, |candidate| candidate.count);
        let threshold = self.string_count_distinct_topk_heavy_hitter_threshold(sketch)?;
        Ok(minimum_retained_lower_bound > threshold)
    }

    fn string_count_distinct_topk_heavy_hitter_threshold(
        &self,
        sketch: &StringCountTopKHeavyHitterSketch,
    ) -> Result<u64> {
        let denominator = u64::try_from(sketch.capacity().saturating_add(1)).map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "local Vortex string count-distinct top-K heavy-hitter capacity exceeded u64: {error}; no fallback execution was attempted"
            ))
        })?;
        if denominator == 0 {
            return Ok(u64::MAX);
        }
        Ok(self.string_count_distinct_topk_total_weight / denominator)
    }

    pub(in crate::local_primitives) fn string_count_distinct_topk_first_pass_exact_set_entry_budget(
        &self,
    ) -> Result<u64> {
        let group_state_share = self.resource_envelope.group_state_soft_item_budget / 4;
        let retained_candidate_share = self
            .string_count_topk_heavy_hitter_capacity()
            .saturating_mul(128);
        let candidate_window_budget = retained_candidate_share
            .max(VortexLocalPrimitiveResourceEnvelope::DEFAULT_HEAVY_HITTER_CAPACITY);
        let budget = candidate_window_budget.min(group_state_share);
        usize_to_u64(budget)
    }

    #[allow(clippy::unused_self)]
    fn string_count_distinct_topk_exact_counts(
        &self,
        exact_sets: &rustc_hash::FxHashMap<u64, rustc_hash::FxHashSet<AggregateDistinctValue>>,
    ) -> Result<rustc_hash::FxHashMap<u64, u64>> {
        let mut counts = rustc_hash::FxHashMap::default();
        reserve_hash_map_capacity(
            &mut counts,
            exact_sets.len(),
            "string count-distinct top-K exact counts",
        )?;
        for (value_id, distinct_values) in exact_sets {
            counts.insert(*value_id, usize_to_u64(distinct_values.len())?);
        }
        Ok(counts)
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn string_count_distinct_topk_heavy_hitter_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string count-distinct top-K heavy-hitter aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let exact_sets = self
            .string_count_distinct_topk_exact_sets
            .as_ref()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K heavy-hitter exact sets were missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let counts = self.string_count_distinct_topk_exact_counts(exact_sets)?;
        let retained_cap = self.request.offset.saturating_add(limit);
        let mut retained = self.string_count_topk_candidates(&counts, retained_cap)?;
        self.sort_string_count_topk_candidates(&mut retained);
        let available = retained.len().saturating_sub(self.request.offset);
        let row_count = available.min(limit);
        let (_count_distinct_alias, _column_index) = self
            .state_template
            .single_count_distinct_alias_and_column()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string count-distinct top-K heavy-hitter output lost its count-distinct measure contract; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let selected = result_batch::window(&retained, self.request.offset, row_count);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                if let Some(group) = self.group_columns.get(column) {
                    if Some(column) == self.string_count_distinct_topk_string_group_index
                        && group.transform == AggregateValueTransform::Identity
                    {
                        Ok(result_batch::Value::Text(candidate.value.as_ref().into()))
                    } else {
                        Err(ShardLoomError::InvalidOperation(
                            "native string DISTINCT result group cannot be reconstructed".into(),
                        ))
                    }
                } else {
                    Ok(result_batch::Value::UInt(candidate.count))
                }
            },
        )?;
        let functions = self.state_template.functions_summary();
        let threshold = self
            .string_count_distinct_topk_heavy_hitter_sketch
            .as_ref()
            .map(|sketch| self.string_count_distinct_topk_heavy_hitter_threshold(sketch))
            .transpose()?
            .unwrap_or(0);
        let exact_sets_source = self
            .string_count_distinct_topk_exact_sets_source
            .unwrap_or("candidate_recount_second_pass");
        let group_output_strategy = if self.string_count_distinct_topk_first_pass_exact_sets {
            "proofbound_heavy_hitter_string_count_distinct_topk_first_pass_exact"
        } else {
            "proofbound_heavy_hitter_string_count_distinct_topk_late_recount"
        };
        let uniqueness_proof_status = if self.string_count_distinct_topk_first_pass_exact_sets {
            "proofbound_string_count_distinct_exact_first_pass_bounded_sets"
        } else {
            "proofbound_string_count_distinct_exact_topk"
        };
        let mut payload = serde_json::json!({
            "rows": rows.len(),
            "group_by": group_by.join(","),
            "functions": functions,
            "aggregate_key_encoding_mode": self.aggregate_key_encoding_mode(),
            "aggregate_update_strategy": self.aggregate_update_strategy(),
            "expression_fusion_strategy": self.expression_fusion_strategy(),
            "expression_plan_fingerprint_status": self.expression_plan_fingerprint_status(),
            "aggregate_accessor_summary": self.aggregate_accessor_summary(),
            "aggregate_accessor_materialization_status": self.aggregate_accessor_materialization_status(),
            "aggregate_vortex_dictionary_accessor_columns": self.aggregate_vortex_dictionary_accessor_columns(),
            "aggregate_chunk_dictionary_accessor_columns": self.aggregate_chunk_dictionary_accessor_columns(),
            "aggregate_primitive_accessor_columns": self.aggregate_primitive_accessor_columns(),
            "aggregate_materialized_accessor_columns": self.aggregate_materialized_accessor_columns(),
            "aggregate_accessor_blockers": self.aggregate_accessor_blockers(),
            "distinct_state_strategy": "proofbound_candidate_exact_distinct_sets",
            "group_output_strategy": group_output_strategy,
            "candidate_groups": counts.len(),
            "retained_candidate_groups": retained_cap.min(counts.len()),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "proofbound_count_distinct_desc_string_asc",
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained_cap.min(counts.len()),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": counts.len(),
            "estimated_group_key_storage_bytes": self.estimated_group_key_storage_bytes(),
            "estimated_group_string_storage_bytes": self.estimated_group_string_storage_bytes(),
            "uniqueness_proof_status": uniqueness_proof_status,
            "spill_state": "not_spilled",
            "order_by": self
                .request
                .order_by
                .iter()
                .map(crate::VortexAggregateOrderExpr::summary)
                .collect::<Vec<_>>()
                .join(","),
            "offset": self.request.offset,
            "string_count_distinct_topk_heavy_hitter_second_pass": !self.string_count_distinct_topk_first_pass_exact_sets,
            "string_count_distinct_topk_heavy_hitter_candidate_groups": counts.len(),
            "string_count_distinct_topk_heavy_hitter_capacity": self.string_count_topk_heavy_hitter_capacity(),
            "string_count_distinct_topk_heavy_hitter_threshold": threshold,
            "string_count_distinct_topk_heavy_hitter_exact_proof": true,
            "string_count_distinct_topk_candidate_id_prefilter": self.string_count_distinct_topk_candidate_id_prefilter,
            "values": rows.values,
        });
        json_object_insert_bool(
            &mut payload,
            "string_count_distinct_topk_candidate_signature_prefilter",
            self.string_count_distinct_topk_candidate_signatures
                .is_some(),
        )?;
        json_object_insert_str(
            &mut payload,
            "string_count_distinct_topk_exact_sets_source",
            exact_sets_source,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_distinct_topk_first_pass_exact_sets",
            self.string_count_distinct_topk_first_pass_exact_sets,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_distinct_topk_first_pass_exact_sets_disabled",
            self.string_count_distinct_topk_first_pass_exact_sets_disabled,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_distinct_topk_first_pass_exact_set_entries",
            self.string_count_distinct_topk_first_pass_exact_set_entries,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_distinct_topk_first_pass_exact_set_entry_budget",
            self.string_count_distinct_topk_first_pass_exact_set_entry_budget()?,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_distinct_topk_dictionary_code_reuse",
            self.string_count_distinct_topk_dictionary_code_reuse,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_distinct_topk_candidate_code_prefilter",
            self.string_count_distinct_topk_candidate_code_prefilter,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_distinct_topk_candidate_free_chunks_skipped",
            self.string_count_distinct_topk_candidate_free_chunks_skipped,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_distinct_topk_candidate_free_rows_skipped",
            self.string_count_distinct_topk_candidate_free_rows_skipped,
        )?;
        json_object_insert_str(
            &mut payload,
            "string_count_distinct_topk_candidate_clone_strategy",
            "clone_only_surviving_retained_candidates",
        )?;
        Ok((row_count, payload))
    }
}
