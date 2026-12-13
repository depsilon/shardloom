//! Apply compact and dense grouped updates from native dictionary codes.

use super::super::{
    AggregateDirectColumnAccessor, AggregateGroupKey, AggregateValueTransform,
    CompactAggregateMeasureSpec, CompactAggregateMeasures, DictionaryGroupCodeKey,
    GroupedAggregateState, GroupedAggregateStates, Result, ShardLoomError, SimpleAggregateFunction,
    TransformedDictionaryCodePair, TransformedDictionaryCompactMeasurePlan,
    TransformedDictionaryDenseGeneralPlan, TransformedDictionaryDenseGeneralState,
    Utf8DictionaryValue, aggregate_utf8_dictionary_code_index,
    aggregate_utf8_dictionary_rows_are_non_null, dictionary_group_code_key_for_row,
    dictionary_group_code_key_to_aggregate_group_key,
    dictionary_group_compact_measure_spec_admitted, dictionary_group_partials,
    dictionary_value_counts_for_rows, reserve_hash_map_capacity,
    transformed_dictionary_code_pair_estimated_space,
    transformed_dictionary_code_pair_partial_admitted,
    transformed_dictionary_dense_general_should_use_chunk_partials,
};

impl GroupedAggregateStates<'_> {
    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn update_compact_direct_from_dictionary_group(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1
            || self.group_columns.len() != 1
            || self.source_order_group_admission_limit().is_some()
            || self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_heavy_hitter_sketch.is_some()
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
            return Ok(false);
        }
        let specs = self.compact_measure_specs.clone().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex dictionary-group compact aggregate measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !specs
            .iter()
            .all(|spec| dictionary_group_compact_measure_spec_admitted(spec, accessors))
        {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex dictionary-group compact aggregate group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(group_column.transform, AggregateValueTransform::Identity)
        {
            return Ok(false);
        }
        let group_accessor_index = group_column.column_index;
        let Some(AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids: group_row_ids,
            values: group_values,
            value_nulls: group_value_nulls,
            row_nulls: group_row_nulls,
            ..
        }) = accessors.get(group_accessor_index)
        else {
            return Ok(false);
        };
        let selected_rows = row_indices.map_or(group_row_ids.len(), <[usize]>::len);
        let mut partials =
            rustc_hash::FxHashMap::<DictionaryGroupCodeKey, CompactAggregateMeasures>::default();
        reserve_hash_map_capacity(
            &mut partials,
            selected_rows.min(group_values.len().saturating_add(1)),
            "dictionary-group compact grouped aggregate partials",
        )?;
        let mut key_order = Vec::new();
        key_order
            .try_reserve(selected_rows.min(group_values.len().saturating_add(1)))
            .map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "local Vortex dictionary-group compact aggregate order reservation failed: {error}; no fallback execution was attempted"
                ))
            })?;
        let mut add_row = |row_index: usize| -> Result<()> {
            let code_key = dictionary_group_code_key_for_row(
                group_row_ids,
                group_values.len(),
                group_value_nulls.as_deref(),
                group_row_nulls.as_deref(),
                row_index,
            )?;
            let partial = match partials.entry(code_key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    key_order.push(code_key);
                    entry.insert(CompactAggregateMeasures::new(&specs))
                }
            };
            partial.update_from_direct_row(&specs, accessors, row_index)
        };
        if let Some(row_indices) = row_indices {
            for &row_index in row_indices {
                add_row(row_index)?;
            }
        } else {
            for row_index in 0..group_row_ids.len() {
                add_row(row_index)?;
            }
        }
        let record_source_order = self.request.order_by.is_empty();
        for code_key in key_order {
            let key = dictionary_group_code_key_to_aggregate_group_key(
                code_key,
                group_values,
                &mut self.string_interner,
            )?;
            let measures = partials.remove(&code_key).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex dictionary-group compact aggregate partial was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            match self.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    let group = entry.get_mut();
                    let GroupedAggregateState::CompactMeasures {
                        measures: existing, ..
                    } = group
                    else {
                        return Err(ShardLoomError::InvalidOperation(
                            "local Vortex dictionary-group compact aggregate reached incompatible group state; no fallback execution was attempted"
                                .to_string(),
                        ));
                    };
                    existing.merge_same_specs(&specs, &measures)?;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::CompactMeasures {
                        group_values: None,
                        measures,
                    });
                }
            }
        }
        self.count_star_direct_updates = specs.iter().any(|spec| {
            spec.function == SimpleAggregateFunction::Count && spec.column_index.is_none()
        });
        self.compact_measure_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.dictionary_group_compact_measure_direct_updates = true;
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_dense_general_direct_from_transformed_dictionary(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        self.update_dense_general_direct_from_transformed_dictionary_with_partials(
            accessors,
            row_indices,
            None,
        )
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn update_dense_general_direct_from_transformed_dictionary_with_partials(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        partials: Option<&dictionary_group_partials::PreparedDictionaryPartials>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1 || self.group_columns.len() != 1 {
            return Ok(false);
        }
        if self.source_order_group_admission_limit().is_some() || self.request.order_by.is_empty() {
            return Ok(false);
        }
        if !self.groups.is_empty()
            || !self.group_order.is_empty()
            || self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_heavy_hitter_sketch.is_some()
            || self.string_count_topk_exact_counts.is_some()
            || self
                .string_count_distinct_topk_heavy_hitter_sketch
                .is_some()
            || self.string_count_distinct_topk_exact_sets.is_some()
            || self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex dense transformed-dictionary aggregate group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(
                group_column.transform,
                AggregateValueTransform::UrlDomain | AggregateValueTransform::RegexDomain
            )
        {
            return Ok(false);
        }
        let group_accessor_index = group_column.column_index;
        let Some(AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids: group_row_ids,
            values: group_values,
            value_nulls: group_value_nulls,
            row_nulls: group_row_nulls,
            ..
        }) = accessors.get(group_accessor_index)
        else {
            return Ok(false);
        };
        if !aggregate_utf8_dictionary_rows_are_non_null(
            group_row_ids,
            group_values.len(),
            group_value_nulls.as_deref(),
            group_row_nulls.as_deref(),
            row_indices,
        ) {
            return Ok(false);
        }
        let Some(plan) = TransformedDictionaryDenseGeneralPlan::from_template(
            &self.state_template,
            group_accessor_index,
        ) else {
            return Ok(false);
        };
        if let Some(existing) = self.transformed_dictionary_dense_general_plan {
            if existing != plan {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex dense transformed-dictionary aggregate plan changed across chunks; no fallback execution was attempted"
                        .to_string(),
                ));
            }
        } else {
            self.transformed_dictionary_dense_general_plan = Some(plan);
        }
        // Preserve ordinary malformed-ID failure order; prepared jobs already
        // validated counts before the ordered consumer receives them.
        let counts = if partials.is_some() {
            Vec::new()
        } else {
            dictionary_value_counts_for_rows(group_row_ids, group_values.len(), row_indices)?
        };
        if self.transformed_dictionary_dense_general_groups.is_none() {
            self.transformed_dictionary_dense_general_groups =
                Some(rustc_hash::FxHashMap::default());
        }
        if let Some(partials) = partials {
            if row_indices.is_some() {
                return Err(ShardLoomError::InvalidOperation(
                    "prepared dictionary partial cannot apply a second row selection; no fallback execution was attempted".into(),
                ));
            }
            partials.merge(self, plan, group_values, group_row_ids.len())?;
        } else if transformed_dictionary_dense_general_should_use_chunk_partials(
            self.group_columns[0].transform,
            group_values,
            &counts,
        ) {
            self.update_dense_general_direct_from_transformed_dictionary_chunk_partials(
                plan,
                group_values,
                &counts,
            )?;
        } else {
            self.update_dense_general_direct_from_transformed_dictionary_values(
                plan,
                group_values,
                &counts,
            )?;
        }
        self.count_star_direct_updates = self.state_template.has_count_star_measure();
        self.chunk_dictionary_direct_updates = true;
        self.transformed_dictionary_direct_updates = true;
        self.transformed_dictionary_dense_general_direct_updates = true;
        if plan.fused_transform {
            self.transformed_dictionary_dense_general_transform_fusion = true;
        }
        if plan.needs_utf8_minmax() {
            self.transformed_dictionary_lazy_utf8_minmax_updates = true;
        }
        Ok(true)
    }

    fn update_dense_general_direct_from_transformed_dictionary_values(
        &mut self,
        plan: TransformedDictionaryDenseGeneralPlan,
        group_values: &[Utf8DictionaryValue],
        counts: &[u64],
    ) -> Result<()> {
        if let Some(groups) = self.transformed_dictionary_dense_general_groups.as_mut() {
            reserve_hash_map_capacity(
                groups,
                group_values.len(),
                "dense transformed-dictionary general grouped aggregate",
            )?;
        }
        for (value, &count) in group_values.iter().zip(counts) {
            if count == 0 {
                continue;
            }
            let key_id = self
                .string_interner
                .intern(self.group_columns[0].transform.domain_str(value))?;
            let groups = self
                .transformed_dictionary_dense_general_groups
                .as_mut()
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex dense transformed-dictionary aggregate state was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
            groups
                .entry(key_id)
                .or_default()
                .update_weighted_utf8_dictionary_value(plan, value, count)?;
        }
        Ok(())
    }

    fn update_dense_general_direct_from_transformed_dictionary_chunk_partials(
        &mut self,
        plan: TransformedDictionaryDenseGeneralPlan,
        group_values: &[Utf8DictionaryValue],
        counts: &[u64],
    ) -> Result<()> {
        let active_values = counts.iter().filter(|count| **count > 0).count();
        // The dictionary outlives this synchronous reduction. Temporary extrema
        // can borrow it; only winners adopted by global state need an independent
        // payload, so neither discarded copies nor provider owners escape.
        let mut partials = rustc_hash::FxHashMap::<
            &str,
            TransformedDictionaryDenseGeneralState<&Utf8DictionaryValue>,
        >::default();
        reserve_hash_map_capacity(
            &mut partials,
            active_values.min(group_values.len()),
            "dense transformed-dictionary chunk-partial aggregate",
        )?;
        for (value, &count) in group_values.iter().zip(counts) {
            if count == 0 {
                continue;
            }
            partials
                .entry(self.group_columns[0].transform.domain_str(value))
                .or_default()
                .update_weighted_utf8_dictionary_value_with(plan, value, count, |value| value)?;
        }
        if let Some(groups) = self.transformed_dictionary_dense_general_groups.as_mut() {
            reserve_hash_map_capacity(
                groups,
                partials.len(),
                "dense transformed-dictionary general grouped aggregate",
            )?;
        }
        self.transformed_dictionary_dense_general_chunk_partials = true;
        self.transformed_dictionary_dense_general_chunk_partial_input_values = self
            .transformed_dictionary_dense_general_chunk_partial_input_values
            .saturating_add(u64::try_from(active_values).unwrap_or(u64::MAX));
        self.transformed_dictionary_dense_general_chunk_partial_groups = self
            .transformed_dictionary_dense_general_chunk_partial_groups
            .saturating_add(u64::try_from(partials.len()).unwrap_or(u64::MAX));
        for (domain, partial) in partials {
            let key_id = self.string_interner.intern(domain)?;
            let groups = self
                .transformed_dictionary_dense_general_groups
                .as_mut()
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex dense transformed-dictionary aggregate state was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
            groups
                .entry(key_id)
                .or_default()
                .merge_chunk_partial(plan, &partial)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn update_general_direct_from_transformed_dictionary(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1 || self.group_columns.len() != 1 {
            return Ok(false);
        }
        if self.source_order_group_admission_limit().is_some() {
            return Ok(false);
        }
        if self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_heavy_hitter_sketch.is_some()
            || self.string_count_topk_exact_counts.is_some()
            || self.transformed_dictionary_dense_general_groups.is_some()
        {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex transformed-dictionary general aggregate group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(
                group_column.transform,
                AggregateValueTransform::Length
                    | AggregateValueTransform::UrlDomain
                    | AggregateValueTransform::RegexDomain
            )
        {
            return Ok(false);
        }
        let group_accessor_index = group_column.column_index;
        let Some(AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids: group_row_ids,
            values: group_values,
            value_nulls: group_value_nulls,
            row_nulls: group_row_nulls,
            ..
        }) = accessors.get(group_accessor_index)
        else {
            return Ok(false);
        };
        if !aggregate_utf8_dictionary_rows_are_non_null(
            group_row_ids,
            group_values.len(),
            group_value_nulls.as_deref(),
            group_row_nulls.as_deref(),
            row_indices,
        ) {
            return Ok(false);
        }
        if row_indices.is_some() && self.request.order_by.is_empty() {
            return Ok(false);
        }
        if !self
            .state_template
            .transformed_dictionary_general_measure_admitted(group_accessor_index)
        {
            return Ok(false);
        }
        let group_transform = group_column.transform;

        let counts =
            dictionary_value_counts_for_rows(group_row_ids, group_values.len(), row_indices)?;
        reserve_hash_map_capacity(
            &mut self.groups,
            group_values.len(),
            "transformed-dictionary general grouped aggregate",
        )?;
        let record_source_order = self.request.order_by.is_empty();
        let mut fused_transform_update_seen = false;
        for (value, count) in group_values.iter().zip(counts) {
            if count == 0 {
                continue;
            }
            let key = self.compute_transformed_dictionary_group_key(group_transform, value)?;
            let group = match self.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_general(
                        Vec::new(),
                        self.state_template.clone(),
                    ))
                }
            };
            let update_evidence = group
                .general_states_mut()?
                .update_weighted_utf8_dictionary_value(
                    group_accessor_index,
                    value.as_ref(),
                    count,
                )?;
            fused_transform_update_seen |= update_evidence.fused_transform;
            self.transformed_dictionary_lazy_utf8_minmax_updates |= update_evidence.lazy_minmax;
        }
        self.count_star_direct_updates = self.state_template.has_count_star_measure();
        self.chunk_dictionary_direct_updates = true;
        self.transformed_dictionary_direct_updates = true;
        self.transformed_dictionary_general_direct_updates = true;
        if fused_transform_update_seen {
            self.transformed_dictionary_general_transform_fusion = true;
        }
        Ok(true)
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn update_compact_direct_from_transformed_dictionary(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1 || self.group_columns.len() != 1 {
            return Ok(false);
        }
        if self.source_order_group_admission_limit().is_some() {
            return Ok(false);
        }
        if self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_heavy_hitter_sketch.is_some()
            || self.string_count_topk_exact_counts.is_some()
        {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex transformed-dictionary compact aggregate group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(
                group_column.transform,
                AggregateValueTransform::Length
                    | AggregateValueTransform::UrlDomain
                    | AggregateValueTransform::RegexDomain
            )
        {
            return Ok(false);
        }
        let group_transform = group_column.transform;
        let group_accessor_index = group_column.column_index;
        let Some(AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids: group_row_ids,
            values: group_values,
            value_nulls: group_value_nulls,
            row_nulls: group_row_nulls,
            ..
        }) = accessors.get(group_accessor_index)
        else {
            return Ok(false);
        };
        if !aggregate_utf8_dictionary_rows_are_non_null(
            group_row_ids,
            group_values.len(),
            group_value_nulls.as_deref(),
            group_row_nulls.as_deref(),
            row_indices,
        ) {
            return Ok(false);
        }
        if row_indices.is_some() && self.request.order_by.is_empty() {
            return Ok(false);
        }
        let specs = self.compact_measure_specs.clone().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex transformed-dictionary compact aggregate measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let Some(plan) = TransformedDictionaryCompactMeasurePlan::from_specs(&specs, accessors)?
        else {
            return Ok(false);
        };
        let mut transformed_keys = Vec::with_capacity(group_values.len());
        for value in group_values {
            transformed_keys.push(self.transformed_dictionary_group_key(group_transform, value)?);
        }
        reserve_hash_map_capacity(
            &mut self.groups,
            transformed_keys.len(),
            "transformed-dictionary compact grouped aggregate",
        )?;
        let record_source_order = self.request.order_by.is_empty();
        if self.update_compact_direct_from_transformed_dictionary_code_pairs(
            group_row_ids,
            &transformed_keys,
            accessors,
            row_indices,
            &plan,
            &specs,
            record_source_order,
        )? {
            return Ok(true);
        }
        let update_row = |states: &mut Self, row_index: usize| -> Result<()> {
            let code = group_row_ids.get(row_index).copied().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex transformed-dictionary compact aggregate row index was out of bounds; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let code_index = usize::try_from(code).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "local Vortex transformed-dictionary compact aggregate code overflowed usize: {error}; no fallback execution was attempted"
                ))
            })?;
            let key = transformed_keys.get(code_index).cloned().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex transformed-dictionary compact aggregate code referenced a missing dictionary value; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let group = match states.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        states.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_compact_measures(None, &specs))
                }
            };
            group.update_compact_measures_from_transformed_dictionary_plan(
                &plan, &specs, accessors, row_index,
            )
        };
        if let Some(row_indices) = row_indices {
            for &row_index in row_indices {
                update_row(self, row_index)?;
            }
        } else {
            for row_index in 0..group_row_ids.len() {
                update_row(self, row_index)?;
            }
        }
        self.count_star_direct_updates = specs.iter().any(|spec| {
            spec.function == SimpleAggregateFunction::Count && spec.column_index.is_none()
        });
        self.compact_measure_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.transformed_dictionary_direct_updates = true;
        self.transformed_dictionary_compact_direct_updates = true;
        Ok(true)
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn update_compact_direct_from_transformed_dictionary_code_pairs(
        &mut self,
        group_row_ids: &[u32],
        transformed_keys: &[AggregateGroupKey],
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        plan: &TransformedDictionaryCompactMeasurePlan,
        specs: &[CompactAggregateMeasureSpec],
        record_source_order: bool,
    ) -> Result<bool> {
        let Some(length_column_index) = plan.dictionary_code_pair_partial_column_index() else {
            return Ok(false);
        };
        let Some(AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids: measure_row_ids,
            values: measure_values,
            value_nulls,
            row_nulls,
            ..
        }) = accessors.get(length_column_index)
        else {
            return Ok(false);
        };
        if !aggregate_utf8_dictionary_rows_are_non_null(
            measure_row_ids,
            measure_values.len(),
            value_nulls.as_deref(),
            row_nulls.as_deref(),
            row_indices,
        ) {
            return Ok(false);
        }
        let selected_rows = row_indices.map_or(group_row_ids.len(), <[usize]>::len);
        let estimated_pair_space = transformed_dictionary_code_pair_estimated_space(
            transformed_keys.len(),
            measure_values.len(),
        );
        if !transformed_dictionary_code_pair_partial_admitted(selected_rows, estimated_pair_space) {
            return Ok(false);
        }
        let mut pair_counts: rustc_hash::FxHashMap<TransformedDictionaryCodePair, u64> =
            rustc_hash::FxHashMap::default();
        reserve_hash_map_capacity(
            &mut pair_counts,
            selected_rows.min(estimated_pair_space),
            "transformed-dictionary compact code-pair partials",
        )?;
        let mut pair_order = Vec::new();
        pair_order
            .try_reserve(selected_rows.min(estimated_pair_space))
            .map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "local Vortex transformed-dictionary compact code-pair order reservation failed: {error}; no fallback execution was attempted"
                ))
            })?;
        let mut add_row = |row_index: usize| -> Result<()> {
            let group_code_index = aggregate_utf8_dictionary_code_index(group_row_ids, row_index)?;
            if group_code_index >= transformed_keys.len() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex transformed-dictionary compact code-pair group code referenced a missing dictionary value; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            let measure_code_index =
                aggregate_utf8_dictionary_code_index(measure_row_ids, row_index)?;
            if measure_code_index >= measure_values.len() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex transformed-dictionary compact code-pair measure code referenced a missing dictionary value; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            let pair = TransformedDictionaryCodePair {
                group_code_index,
                measure_code_index,
            };
            match pair_counts.entry(pair) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    *entry.get_mut() = entry.get().checked_add(1).ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex transformed-dictionary compact code-pair count overflowed u64"
                                .to_string(),
                        )
                    })?;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    pair_order.push(pair);
                    entry.insert(1);
                }
            }
            Ok(())
        };
        if let Some(row_indices) = row_indices {
            for &row_index in row_indices {
                add_row(row_index)?;
            }
        } else {
            for row_index in 0..group_row_ids.len() {
                add_row(row_index)?;
            }
        }
        for pair in pair_order {
            let weight = pair_counts.get(&pair).copied().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex transformed-dictionary compact code-pair count was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let key = transformed_keys
                .get(pair.group_code_index)
                .cloned()
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex transformed-dictionary compact code-pair group key was missing; no fallback execution was attempted"
                        .to_string(),
                    )
                })?;
            let group = match self.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_compact_measures(None, specs))
                }
            };
            group.update_compact_measures_from_transformed_dictionary_code_pair(
                plan,
                specs,
                length_column_index,
                pair.measure_code_index,
                weight,
            )?;
        }
        self.count_star_direct_updates = specs.iter().any(|spec| {
            spec.function == SimpleAggregateFunction::Count && spec.column_index.is_none()
        });
        self.compact_measure_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.transformed_dictionary_direct_updates = true;
        self.transformed_dictionary_compact_direct_updates = true;
        self.transformed_dictionary_compact_code_pair_partials = true;
        Ok(true)
    }
}
