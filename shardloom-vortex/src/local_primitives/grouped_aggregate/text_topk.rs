//! Bound string count candidates and prove exact results before publication.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDistinctValue, AggregateGroupKey,
    AggregateValueTransform, GroupedAggregateState, GroupedAggregateStates, Result,
    STRING_COUNT_TOPK_EXACT_MIRROR_CAPACITY_MULTIPLIER,
    STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_GROUP_CAP,
    STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_ROW_CAP, ShardLoomError, StatValue,
    StringCountTopKExactHistogramUpdate, StringCountTopKHeavyHitterSketch, Utf8DictionaryValue,
    aggregate_direct_column_accessors_from_chunk, aggregate_direct_utf8_dictionary_interner_ids,
    aggregate_string_key_accessor_admitted, aggregate_utf8_dictionary_rows_are_non_null,
    aggregate_utf8_dictionary_value_nulls_are_absent, dictionary_value_counts_for_rows,
    replay_string_count_topk_sketch_from_exact_counts, required_native_execution_ctx,
    reserve_hash_map_capacity, reserve_hash_set_capacity, string_candidate_signatures_from_ids,
    string_count_topk_add_total_weight, string_count_topk_exact_histogram_delta,
    string_count_topk_first_pass_exact_histogram_entry_budget, string_topk_candidate_code_flags,
    string_topk_candidate_code_ids_from_values, string_topk_candidate_row_count,
    update_string_count_topk_sketch_from_dictionary_ids,
    update_string_count_topk_sketch_from_values, usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn enable_string_count_topk_first_pass_exact_histogram(
        &mut self,
    ) -> Result<()> {
        if !self.string_count_topk_heavy_hitter_enabled
            || self.string_count_topk_has_late_measures()
            || self.string_count_topk_first_pass_exact_histogram_enabled
        {
            return Ok(());
        }
        let entry_budget =
            string_count_topk_first_pass_exact_histogram_entry_budget(self.resource_envelope);
        if entry_budget == 0 {
            self.string_count_topk_first_pass_exact_histogram_disabled = true;
            return Ok(());
        }
        let mut counts = rustc_hash::FxHashMap::default();
        reserve_hash_map_capacity(
            &mut counts,
            self.string_count_topk_heavy_hitter_capacity().min(65_536),
            "string top-K first-pass exact histogram",
        )?;
        self.string_count_topk_first_pass_exact_histogram_counts = Some(counts);
        self.string_count_topk_first_pass_exact_histogram_enabled = true;
        self.string_count_topk_first_pass_exact_histogram_entry_budget = entry_budget;
        Ok(())
    }

    fn update_string_count_topk_first_pass_exact_histogram_from_dictionary(
        &mut self,
        dictionary_string_ids: &[u64],
        counts: &[u64],
    ) -> Result<StringCountTopKExactHistogramUpdate> {
        if !self.string_count_topk_first_pass_exact_histogram_enabled
            || self.string_count_topk_first_pass_exact_histogram_disabled
        {
            return Ok(StringCountTopKExactHistogramUpdate::Inactive);
        }
        if dictionary_string_ids.len() != counts.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K first-pass exact histogram dictionary id count did not match value counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let Some(histogram) = self
            .string_count_topk_first_pass_exact_histogram_counts
            .as_ref()
        else {
            return Ok(StringCountTopKExactHistogramUpdate::Inactive);
        };
        let delta =
            string_count_topk_exact_histogram_delta(dictionary_string_ids, counts, histogram)?;
        self.string_count_topk_first_pass_exact_histogram_input_rows = self
            .string_count_topk_first_pass_exact_histogram_input_rows
            .checked_add(delta.active_rows)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K first-pass exact histogram input row count overflowed u64"
                        .to_string(),
                )
            })?;
        self.string_count_topk_first_pass_exact_histogram_input_values = self
            .string_count_topk_first_pass_exact_histogram_input_values
            .checked_add(delta.active_values)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K first-pass exact histogram input value count overflowed u64"
                        .to_string(),
                )
            })?;
        if histogram.len().saturating_add(delta.new_entries)
            > self.string_count_topk_first_pass_exact_histogram_entry_budget
        {
            let previous_counts = self
                .string_count_topk_first_pass_exact_histogram_counts
                .take()
                .unwrap_or_default();
            self.string_count_topk_first_pass_exact_histogram_disabled = true;
            return Ok(StringCountTopKExactHistogramUpdate::BudgetExceeded { previous_counts });
        }
        let histogram = self
            .string_count_topk_first_pass_exact_histogram_counts
            .as_mut()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K first-pass exact histogram state was missing; no fallback execution was attempted"
                        .to_string(),
                )
        })?;
        reserve_hash_map_capacity(
            histogram,
            delta.new_entries,
            "string top-K first-pass exact histogram",
        )?;
        for (value_id, count) in dictionary_string_ids
            .iter()
            .copied()
            .zip(counts.iter().copied())
        {
            if count == 0 {
                continue;
            }
            let entry = histogram.entry(value_id).or_insert(0);
            *entry = entry.checked_add(count).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K first-pass exact histogram count overflowed u64"
                        .to_string(),
                )
            })?;
        }
        Ok(StringCountTopKExactHistogramUpdate::Accepted {
            active_rows: delta.active_rows,
        })
    }

    pub(in crate::local_primitives) fn promote_string_count_topk_first_pass_exact_histogram_if_possible(
        &mut self,
    ) -> bool {
        if self.string_count_topk_first_pass_exact_histogram_disabled
            || self.string_count_topk_has_late_measures()
        {
            return false;
        }
        let Some(counts) = self
            .string_count_topk_first_pass_exact_histogram_counts
            .take()
        else {
            return false;
        };
        if counts.is_empty() {
            return false;
        }
        self.string_count_topk_candidate_ids = Some(counts.keys().copied().collect());
        self.string_count_topk_exact_counts = Some(counts);
        self.string_count_topk_first_pass_exact_counts = true;
        self.string_count_topk_exact_counts_source = Some("first_pass_dictionary_exact_histogram");
        true
    }

    pub(in crate::local_primitives) fn string_count_topk_first_pass_exact_histogram_entries(
        &self,
    ) -> usize {
        if self.string_count_topk_first_pass_exact_histogram_promoted() {
            return self
                .string_count_topk_exact_counts
                .as_ref()
                .map_or(0, rustc_hash::FxHashMap::len);
        }
        self.string_count_topk_first_pass_exact_histogram_counts
            .as_ref()
            .map_or(0, rustc_hash::FxHashMap::len)
    }

    pub(in crate::local_primitives) fn string_count_topk_first_pass_exact_histogram_promoted(
        &self,
    ) -> bool {
        self.string_count_topk_exact_counts_source == Some("first_pass_dictionary_exact_histogram")
    }

    fn string_count_topk_group_accessor<'b>(
        &self,
        accessors: &'b [AggregateDirectColumnAccessor],
    ) -> Result<(usize, &'b AggregateDirectColumnAccessor)> {
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let group_accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter group accessor was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        Ok((group_index, group_accessor))
    }

    fn string_count_topk_first_pass_dictionary_ids(
        &mut self,
        group_accessor: &AggregateDirectColumnAccessor,
        counts: &[u64],
    ) -> Result<Option<Vec<u64>>> {
        let needs_exact_dictionary_ids = self
            .string_count_topk_first_pass_exact_histogram_counts
            .is_some();
        if !needs_exact_dictionary_ids {
            return Ok(None);
        }
        let AggregateDirectColumnAccessor::Utf8Dictionary { values, .. } = group_accessor else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K first-pass exact histogram requires dictionary-coded UTF-8 keys; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        if values.len() != counts.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K dictionary values and counts differ in length; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        // Only referenced entries enter the global interner. Unused dictionary
        // slots carry a sentinel that every count consumer skips at zero weight.
        let mut ids = vec![u64::MAX; values.len()];
        for ((value, count), id) in values.iter().zip(counts).zip(&mut ids) {
            if *count != 0 {
                *id = self.string_interner.intern_dictionary(value)?;
            }
        }
        Ok(Some(ids))
    }

    fn update_string_count_topk_exact_histogram_primary_from_counts(
        &mut self,
        dictionary_string_ids: &[u64],
        counts: &[u64],
    ) -> Result<Option<u64>> {
        if self
            .string_count_topk_first_pass_exact_histogram_counts
            .is_none()
        {
            return Ok(None);
        }
        match self.update_string_count_topk_first_pass_exact_histogram_from_dictionary(
            dictionary_string_ids,
            counts,
        )? {
            StringCountTopKExactHistogramUpdate::Accepted { active_rows } => Ok(Some(active_rows)),
            StringCountTopKExactHistogramUpdate::BudgetExceeded { previous_counts } => {
                let mut sketch = StringCountTopKHeavyHitterSketch::new_with_exact_mirror(
                    self.string_count_topk_heavy_hitter_capacity(),
                    0,
                );
                replay_string_count_topk_sketch_from_exact_counts(&mut sketch, &previous_counts)?;
                self.string_count_topk_heavy_hitter_sketch = Some(sketch);
                Ok(None)
            }
            StringCountTopKExactHistogramUpdate::Inactive => Ok(None),
        }
    }

    fn mark_string_count_topk_heavy_hitter_direct_update_flags(&mut self, group_index: usize) {
        self.string_count_topk_string_group_index = Some(group_index);
        self.count_star_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.string_count_topk_heavy_hitter_direct_updates = true;
        self.string_count_topk_dictionary_code_reuse = true;
    }

    fn accept_string_count_topk_primary_update(
        &mut self,
        group_index: usize,
        active_rows: u64,
    ) -> Result<bool> {
        self.string_count_topk_total_weight =
            string_count_topk_add_total_weight(self.string_count_topk_total_weight, active_rows)?;
        self.mark_string_count_topk_heavy_hitter_direct_update_flags(group_index);
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_string_count_topk_heavy_hitter_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if !self.admits_string_count_topk_heavy_hitter_updates(accessors, row_indices) {
            if self.string_count_topk_heavy_hitter_sketch.is_some() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter route lost its chunk-dictionary contract; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            return Ok(false);
        }
        let (_, group_accessor) = self.string_count_topk_group_accessor(accessors)?;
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
        self.update_string_count_topk_heavy_hitter_from_counts(accessors, &counts, row_indices)
    }

    fn update_string_count_topk_heavy_hitter_from_counts(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        counts: &[u64],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let (group_index, group_accessor) = self.string_count_topk_group_accessor(accessors)?;
        let AggregateDirectColumnAccessor::Utf8Dictionary { values, .. } = group_accessor else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex dictionary histogram merge requires dictionary-coded keys; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        if counts.len() != values.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex dictionary histogram merge has inconsistent dictionary lengths; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let dictionary_string_ids =
            self.string_count_topk_first_pass_dictionary_ids(group_accessor, counts)?;
        if let Some(dictionary_string_ids) = dictionary_string_ids.as_ref()
            && let Some(active_rows) = self
                .update_string_count_topk_exact_histogram_primary_from_counts(
                    dictionary_string_ids,
                    counts,
                )?
        {
            return self.accept_string_count_topk_primary_update(group_index, active_rows);
        }
        let capacity = self.string_count_topk_heavy_hitter_capacity();
        let exact_mirror_capacity = if dictionary_string_ids.is_some() {
            0
        } else {
            self.string_count_topk_exact_mirror_capacity()
        };
        let sketch = self
            .string_count_topk_heavy_hitter_sketch
            .get_or_insert_with(|| {
                StringCountTopKHeavyHitterSketch::new_with_exact_mirror(
                    capacity,
                    exact_mirror_capacity,
                )
            });
        if let Some(dictionary_string_ids) = dictionary_string_ids.as_ref() {
            self.string_count_topk_total_weight =
                update_string_count_topk_sketch_from_dictionary_ids(
                    sketch,
                    dictionary_string_ids,
                    counts,
                    self.string_count_topk_total_weight,
                )?;
        } else {
            self.string_count_topk_total_weight = update_string_count_topk_sketch_from_values(
                sketch,
                values,
                counts,
                &mut self.string_interner,
                self.string_count_topk_total_weight,
            )?;
        }
        self.mark_string_count_topk_heavy_hitter_direct_update_flags(group_index);
        self.update_string_count_topk_first_pass_late_measures_from_accessors(
            accessors,
            group_accessor,
            counts,
            row_indices,
        )?;
        Ok(true)
    }

    fn admits_string_count_topk_heavy_hitter_updates(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> bool {
        let Some(count_alias) = self.state_template.count_star_measure_alias() else {
            return false;
        };
        if !self.string_count_topk_heavy_hitter_enabled
            || self.result_limit.is_none()
            || !self.request.having.is_empty()
            || !matches!(
                self.request.order_by.as_slice(),
                [order] if order.descending && order.column == count_alias
            )
            || self.group_key_indices.len() != 1
            || (!self.groups.is_empty() && !self.string_count_topk_first_pass_late_measures)
            || !self.group_order.is_empty()
            || self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_candidate_ids.is_some()
            || self.string_count_topk_exact_counts.is_some()
            || self
                .string_count_distinct_topk_heavy_hitter_sketch
                .is_some()
            || self.string_count_distinct_topk_candidate_ids.is_some()
            || self.string_count_distinct_topk_exact_sets.is_some()
            || self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
            || self.numeric_utf8_topk_candidate_keys.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            return false;
        }
        let group_index = self.group_key_indices[0];
        self.group_columns.get(group_index).is_some_and(|column| {
            column.extra_column_indices.is_empty()
                && matches!(column.transform, AggregateValueTransform::Identity)
                && accessors.get(column.column_index).is_some_and(|accessor| {
                    aggregate_string_key_accessor_admitted(accessor, row_indices)
                })
        })
    }

    pub(in crate::local_primitives) fn needs_string_count_topk_heavy_hitter_second_pass(
        &self,
    ) -> bool {
        (self.string_count_topk_heavy_hitter_sketch.is_some()
            || self
                .string_count_topk_first_pass_exact_histogram_counts
                .is_some())
            && self.string_count_topk_candidate_ids.is_none()
    }

    pub(super) fn string_count_topk_has_late_measures(&self) -> bool {
        !self.state_template.is_count_star_only()
    }

    pub(in crate::local_primitives) fn promote_string_count_topk_exact_first_pass_if_possible(
        &mut self,
        limit: Option<usize>,
    ) -> Result<bool> {
        if self.promote_string_count_topk_first_pass_exact_histogram_if_possible() {
            return Ok(true);
        }
        let Some(sketch) = self.string_count_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(false);
        };
        let has_late_measures = self.string_count_topk_has_late_measures();
        if has_late_measures && !self.string_count_topk_first_pass_late_measures {
            return Ok(false);
        }
        if let Some(counts) = sketch.exact_counts_from_mirror()? {
            if !self.string_count_topk_first_pass_late_measure_groups_cover(&counts) {
                return Ok(false);
            }
            if counts.is_empty() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter exact mirror produced no candidates; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            self.string_count_topk_candidate_ids = Some(counts.keys().copied().collect());
            self.string_count_topk_exact_counts = Some(counts);
            self.string_count_topk_first_pass_exact_counts = true;
            self.string_count_topk_exact_counts_source = Some("first_pass_bounded_exact_mirror");
            return Ok(true);
        }
        if let Some(counts) = sketch.exact_counts_if_no_eviction()? {
            if !self.string_count_topk_first_pass_late_measure_groups_cover(&counts) {
                return Ok(false);
            }
            if counts.is_empty() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter first pass produced no exact candidates; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            self.string_count_topk_candidate_ids = Some(counts.keys().copied().collect());
            self.string_count_topk_exact_counts = Some(counts);
            self.string_count_topk_first_pass_exact_counts = true;
            self.string_count_topk_exact_counts_source = Some("first_pass_no_eviction");
            return Ok(true);
        }
        if has_late_measures {
            return Ok(false);
        }
        let Some(limit) = limit else {
            return Ok(false);
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        let threshold = self.string_count_topk_heavy_hitter_threshold(sketch)?;
        let Some(counts) = sketch.exact_counts_if_retained_proved(
            &self.string_interner,
            retained_cap,
            threshold,
        )?
        else {
            return Ok(false);
        };
        if counts.is_empty() {
            return Ok(false);
        }
        self.string_count_topk_candidate_ids = Some(counts.keys().copied().collect());
        self.string_count_topk_exact_counts = Some(counts);
        self.string_count_topk_first_pass_exact_counts = true;
        self.string_count_topk_exact_counts_source = Some("first_pass_retained_boundary_proof");
        Ok(true)
    }

    pub(in crate::local_primitives) fn prepare_string_count_topk_heavy_hitter_second_pass(
        &mut self,
    ) -> Result<()> {
        if self.string_count_topk_first_pass_late_measures {
            self.discard_string_count_topk_first_pass_late_measures();
        }
        let Some(sketch) = self.string_count_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(());
        };
        let candidate_ids = sketch.candidate_ids();
        if candidate_ids.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter route produced no candidates; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let mut exact_counts = rustc_hash::FxHashMap::default();
        reserve_hash_map_capacity(
            &mut exact_counts,
            candidate_ids.len(),
            "string top-K heavy-hitter exact counts",
        )?;
        self.string_count_topk_candidate_signatures = Some(string_candidate_signatures_from_ids(
            &candidate_ids,
            &self.string_interner,
            "string top-K candidate signature prefilter",
        )?);
        self.string_count_topk_candidate_ids = Some(candidate_ids);
        self.string_count_topk_candidate_id_prefilter = true;
        self.string_count_topk_exact_counts = Some(exact_counts);
        self.string_count_topk_exact_counts_source = Some("candidate_recount_second_pass");
        Ok(())
    }

    fn update_string_count_topk_first_pass_late_measures_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        group_accessor: &AggregateDirectColumnAccessor,
        counts: &[u64],
        row_indices: Option<&[usize]>,
    ) -> Result<()> {
        if !self.string_count_topk_has_late_measures()
            || self.string_count_topk_first_pass_late_measure_disabled
        {
            return Ok(());
        }
        let selected_rows = row_indices.map_or(group_accessor.len(), <[usize]>::len);
        if selected_rows == 0 {
            return Ok(());
        }
        let selected_rows = usize_to_u64(selected_rows)?;
        let projected_rows = self
            .string_count_topk_first_pass_late_measure_rows
            .checked_add(selected_rows)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K first-pass late-measure row count overflowed u64"
                        .to_string(),
                )
            })?;
        if projected_rows > STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_ROW_CAP {
            self.disable_string_count_topk_first_pass_late_measures();
            return Ok(());
        }
        let dictionary_string_ids =
            aggregate_direct_utf8_dictionary_interner_ids(group_accessor, &mut self.string_interner)?
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex string top-K first-pass late-measure capture requires dictionary-coded UTF-8 keys; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
        if dictionary_string_ids.len() != counts.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K first-pass late-measure dictionary id count did not match value counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let active_count = counts.iter().filter(|count| **count > 0).count();
        if active_count == 0 {
            return Ok(());
        }
        let mut active_ids = rustc_hash::FxHashSet::default();
        reserve_hash_set_capacity(
            &mut active_ids,
            active_count,
            "string top-K first-pass late-measure active ids",
        )?;
        for (value_id, count) in dictionary_string_ids
            .iter()
            .copied()
            .zip(counts.iter().copied())
        {
            if count > 0 {
                active_ids.insert(value_id);
            }
        }
        let new_group_count = active_ids
            .iter()
            .filter(|value_id| {
                !self.groups.contains_key(&AggregateGroupKey::single(
                    AggregateDistinctValue::Utf8Interned(**value_id),
                ))
            })
            .count();
        if self.groups.len().saturating_add(new_group_count)
            > STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_GROUP_CAP
        {
            self.disable_string_count_topk_first_pass_late_measures();
            return Ok(());
        }
        self.update_string_count_topk_late_measure_groups_from_accessors(
            accessors,
            group_accessor,
            &dictionary_string_ids,
            &active_ids,
            row_indices,
        )?;
        self.string_count_topk_first_pass_late_measures = true;
        self.string_count_topk_first_pass_late_measure_rows = projected_rows;
        Ok(())
    }

    fn string_count_topk_first_pass_late_measure_groups_cover(
        &self,
        counts: &rustc_hash::FxHashMap<u64, u64>,
    ) -> bool {
        if !self.string_count_topk_has_late_measures() {
            return true;
        }
        self.string_count_topk_first_pass_late_measures
            && counts.keys().all(|value_id| {
                self.groups.contains_key(&AggregateGroupKey::single(
                    AggregateDistinctValue::Utf8Interned(*value_id),
                ))
            })
    }

    fn disable_string_count_topk_first_pass_late_measures(&mut self) {
        self.discard_string_count_topk_first_pass_late_measures();
        self.string_count_topk_first_pass_late_measure_disabled = true;
    }

    fn discard_string_count_topk_first_pass_late_measures(&mut self) {
        if self.string_count_topk_first_pass_late_measures {
            self.groups.clear();
            self.group_order.clear();
        }
        self.string_count_topk_first_pass_late_measures = false;
        self.string_count_topk_first_pass_late_measure_rows = 0;
    }

    pub(in crate::local_primitives) fn update_string_count_topk_heavy_hitter_exact_from_chunk(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let accessors = aggregate_direct_column_accessors_from_chunk(
            chunk,
            declared_columns,
            required_native_execution_ctx(&mut self.native_execution_ctx)?,
        )?;
        self.native_numeric_accessor_work
            .add(&accessors.numeric_work)?;
        self.observe_aggregate_accessors(declared_columns, &accessors);
        self.update_string_count_topk_heavy_hitter_exact_from_accessors(&accessors, row_indices)
    }

    pub(in crate::local_primitives) fn update_string_count_topk_heavy_hitter_exact_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let Some(group_index) = self.string_count_topk_string_group_index else {
            return Ok(false);
        };
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter second-pass group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let group_accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter group accessor was missing; no fallback execution was attempted"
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
        if !aggregate_utf8_dictionary_value_nulls_are_absent(
            value_nulls.as_deref(),
            row_nulls.as_deref(),
        ) {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter exact recount lost its non-null dictionary contract; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        if !self.string_count_topk_has_late_measures() {
            let Some(candidate_ids) = self.string_count_topk_candidate_ids.as_ref() else {
                return Ok(false);
            };
            let candidate_ids = candidate_ids.clone();
            self.update_string_count_topk_count_only_exact_from_dictionary(
                row_ids,
                values,
                &candidate_ids,
                row_indices,
            )?;
            return Ok(true);
        }
        let Some(candidate_ids) = self.string_count_topk_candidate_ids.as_ref() else {
            return Ok(false);
        };
        let counts = dictionary_value_counts_for_rows(row_ids, values.len(), row_indices)?;
        let dictionary_string_ids =
            aggregate_direct_utf8_dictionary_interner_ids(group_accessor, &mut self.string_interner)?
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex string top-K heavy-hitter exact recount requires dictionary-coded UTF-8 keys; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
        let exact_counts = self.string_count_topk_exact_counts.as_mut().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter exact count state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        reserve_hash_map_capacity(
            exact_counts,
            candidate_ids.len(),
            "string top-K heavy-hitter exact counts",
        )?;
        for (value_id, count) in dictionary_string_ids.iter().copied().zip(counts) {
            if count == 0 {
                continue;
            }
            if !candidate_ids.contains(&value_id) {
                continue;
            }
            let entry = exact_counts.entry(value_id).or_insert(0);
            *entry = entry.checked_add(count).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter exact count overflowed u64".to_string(),
                )
            })?;
        }
        if self.string_count_topk_has_late_measures() {
            self.update_string_count_topk_late_measure_groups_from_accessors(
                accessors,
                group_accessor,
                &dictionary_string_ids,
                &candidate_ids.clone(),
                row_indices,
            )?;
        }
        Ok(true)
    }

    fn update_string_count_topk_count_only_exact_from_dictionary(
        &mut self,
        row_ids: &[u32],
        values: &[Utf8DictionaryValue],
        candidate_ids: &rustc_hash::FxHashSet<u64>,
        row_indices: Option<&[usize]>,
    ) -> Result<()> {
        let candidate_code_ids = string_topk_candidate_code_ids_from_values(
            values,
            candidate_ids,
            self.string_count_topk_candidate_signatures.as_ref(),
            &self.string_interner,
        );
        if candidate_code_ids.len() != values.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter candidate id count did not match dictionary values; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        self.string_count_topk_candidate_code_prefilter = true;
        let skipped_rows = row_indices.map_or(row_ids.len(), <[usize]>::len);
        if !candidate_code_ids.iter().any(Option::is_some) {
            self.mark_string_count_topk_candidate_free_chunk(skipped_rows)?;
            return Ok(());
        }
        let counts = dictionary_value_counts_for_rows(row_ids, values.len(), row_indices)?;
        let exact_counts = self.string_count_topk_exact_counts.as_mut().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter exact count state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        reserve_hash_map_capacity(
            exact_counts,
            candidate_ids.len(),
            "string top-K heavy-hitter exact counts",
        )?;
        let mut matched_rows = 0_u64;
        for (candidate_value_id, count) in candidate_code_ids.into_iter().zip(counts) {
            let Some(value_id) = candidate_value_id else {
                continue;
            };
            if count == 0 {
                continue;
            }
            matched_rows = matched_rows.checked_add(count).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter exact recount matched row count overflowed u64"
                        .to_string(),
                )
            })?;
            let entry = exact_counts.entry(value_id).or_insert(0);
            *entry = entry.checked_add(count).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter exact count overflowed u64".to_string(),
                )
            })?;
        }
        if matched_rows == 0 {
            self.mark_string_count_topk_candidate_free_chunk(skipped_rows)?;
        }
        self.string_count_topk_dictionary_histogram_recount = true;
        Ok(())
    }

    fn update_string_count_topk_late_measure_groups_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        group_accessor: &AggregateDirectColumnAccessor,
        dictionary_string_ids: &[u64],
        candidate_ids: &rustc_hash::FxHashSet<u64>,
        row_indices: Option<&[usize]>,
    ) -> Result<()> {
        let AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids, values, ..
        } = group_accessor
        else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K late-measure candidate prefilter requires a dictionary group accessor; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        if dictionary_string_ids.len() != values.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K late-measure dictionary id count did not match dictionary values; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let chunk_rows = group_accessor.len();
        let candidate_code_flags = string_topk_candidate_code_flags(
            dictionary_string_ids,
            candidate_ids,
            "string top-K late-measure candidate code prefilter",
        );
        let candidate_row_count = string_topk_candidate_row_count(
            row_ids,
            &candidate_code_flags,
            row_indices,
            "string top-K late-measure candidate-free chunk skip",
        )?;
        if candidate_row_count == 0 {
            self.string_count_topk_candidate_code_prefilter = true;
            self.mark_string_count_topk_candidate_free_chunk(
                row_indices.map_or(chunk_rows, <[usize]>::len),
            )?;
            return Ok(());
        }
        match row_indices {
            Some(row_indices) => {
                for &row_index in row_indices {
                    self.update_string_count_topk_late_measure_candidate_row(
                        accessors,
                        row_ids,
                        dictionary_string_ids,
                        &candidate_code_flags,
                        row_index,
                        chunk_rows,
                    )?;
                }
            }
            None => {
                for row_index in 0..chunk_rows {
                    self.update_string_count_topk_late_measure_candidate_row(
                        accessors,
                        row_ids,
                        dictionary_string_ids,
                        &candidate_code_flags,
                        row_index,
                        chunk_rows,
                    )?;
                }
            }
        }
        self.string_count_topk_late_measure_direct_updates = true;
        self.string_count_topk_candidate_code_prefilter = true;
        if self.state_template.has_count_distinct() {
            self.general_direct_count_distinct_updates = true;
        }
        Ok(())
    }

    fn mark_string_count_topk_candidate_free_chunk(&mut self, skipped_rows: usize) -> Result<()> {
        self.string_count_topk_candidate_free_chunks_skipped = self
            .string_count_topk_candidate_free_chunks_skipped
            .checked_add(1)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K candidate-free chunk count overflowed u64"
                        .to_string(),
                )
            })?;
        self.string_count_topk_candidate_free_rows_skipped = self
            .string_count_topk_candidate_free_rows_skipped
            .checked_add(usize_to_u64(skipped_rows)?)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K candidate-free row count overflowed u64".to_string(),
                )
            })?;
        Ok(())
    }

    fn update_string_count_topk_late_measure_candidate_row(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        group_row_ids: &[u32],
        dictionary_string_ids: &[u64],
        candidate_code_flags: &[bool],
        row_index: usize,
        chunk_rows: usize,
    ) -> Result<()> {
        let code = group_row_ids.get(row_index).copied().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K late-measure row id was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let code_index = usize::try_from(code).map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "local Vortex string top-K late-measure dictionary code overflowed usize: {error}; no fallback execution was attempted"
            ))
        })?;
        let is_candidate = candidate_code_flags.get(code_index).copied().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K late-measure candidate code exceeded candidate flag count; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if is_candidate {
            let value_id = *dictionary_string_ids.get(code_index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K late-measure candidate code exceeded dictionary id count; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            self.update_string_count_topk_late_measure_direct_row(
                accessors, row_index, chunk_rows, value_id,
            )?;
        }
        Ok(())
    }

    fn update_string_count_topk_late_measure_direct_row(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
        chunk_rows: usize,
        value_id: u64,
    ) -> Result<()> {
        let key = AggregateGroupKey::single(AggregateDistinctValue::Utf8Interned(value_id));
        let group_value = StatValue::Utf8(self.string_interner.value(value_id)?.to_string());
        let group = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => entry.insert(
                GroupedAggregateState::new_general(vec![group_value], self.state_template.clone()),
            ),
        };
        group
            .general_states_mut()?
            .update_direct_row_from_accessors(accessors, row_index, chunk_rows)
    }

    pub(in crate::local_primitives) fn string_count_topk_exact_proved(
        &self,
        limit: Option<usize>,
    ) -> Result<bool> {
        let Some(limit) = limit else {
            return Ok(false);
        };
        let Some(counts) = self.string_count_topk_exact_counts.as_ref() else {
            return Ok(false);
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        if retained_cap == 0 || counts.len() < retained_cap {
            return Ok(false);
        }
        if self.string_count_topk_first_pass_exact_counts {
            return Ok(true);
        }
        let Some(sketch) = self.string_count_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(false);
        };
        let mut retained = self.string_count_topk_candidates(counts, retained_cap)?;
        self.sort_string_count_topk_candidates(&mut retained);
        let minimum_retained = retained
            .get(retained_cap.saturating_sub(1))
            .map_or(0, |candidate| candidate.count);
        let threshold = self.string_count_topk_heavy_hitter_threshold(sketch)?;
        Ok(minimum_retained > threshold)
    }

    pub(in crate::local_primitives) fn string_count_topk_heavy_hitter_exact_proof_possible(
        &self,
        limit: Option<usize>,
    ) -> Result<bool> {
        let Some(limit) = limit else {
            return Ok(false);
        };
        let Some(sketch) = self.string_count_topk_heavy_hitter_sketch.as_ref() else {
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
        let threshold = self.string_count_topk_heavy_hitter_threshold(sketch)?;
        Ok(minimum_retained_lower_bound > threshold)
    }

    pub(super) fn string_count_topk_heavy_hitter_threshold(
        &self,
        sketch: &StringCountTopKHeavyHitterSketch,
    ) -> Result<u64> {
        let denominator = u64::try_from(sketch.capacity().saturating_add(1)).map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "local Vortex string top-K heavy-hitter capacity exceeded u64: {error}; no fallback execution was attempted"
            ))
        })?;
        if denominator == 0 {
            return Ok(u64::MAX);
        }
        Ok(self.string_count_topk_total_weight / denominator)
    }

    pub(in crate::local_primitives) const fn string_count_topk_heavy_hitter_capacity(
        &self,
    ) -> usize {
        self.resource_envelope.string_topk_heavy_hitter_capacity
    }

    pub(in crate::local_primitives) fn string_count_topk_exact_mirror_capacity(&self) -> usize {
        if self.string_count_topk_first_pass_exact_histogram_enabled {
            return 0;
        }
        if self.string_count_topk_has_late_measures() {
            return 0;
        }
        self.string_count_topk_heavy_hitter_capacity()
            .saturating_mul(STRING_COUNT_TOPK_EXACT_MIRROR_CAPACITY_MULTIPLIER)
            .min(self.resource_envelope.group_state_soft_item_budget)
    }
}
