//! Dispatch row, accessor and partial updates into the existing group state.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDirectColumnAccessorEvidenceFamily,
    AggregateDirectIntegerKeySlice, AggregateDistinctValue, AggregateGroupKey,
    AggregateValueTransform, GroupedAggregateState, GroupedAggregateStates, Instant,
    NativeExecutionContext, Result, ShardLoomError, StatValue,
    aggregate_direct_column_accessors_from_chunk, aggregate_direct_integer_key_slice,
    aggregate_group_column_stat_value_for_direct_row, aggregate_timing, bound_numeric_updates,
    check_local_vortex_context, compact_numeric_block, dictionary_group_partials,
    mixed_distinct_partial, required_native_execution_ctx, reserve_hash_map_capacity,
};

impl GroupedAggregateStates<'_> {
    #[cfg(test)]
    pub(in crate::local_primitives) fn update(
        &mut self,
        columns: &[Vec<StatValue>],
        rows: usize,
    ) -> Result<()> {
        for row_index in 0..rows {
            self.update_row(columns, row_index)?;
        }
        Ok(())
    }

    pub(in crate::local_primitives) fn update_row(
        &mut self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<()> {
        if self.source_order_group_admission_closed() {
            // This generic path creates owned UTF8 keys, whereas native direct
            // consumers may have admitted interned keys. Probe the representation
            // used at insertion before checking a direct consumer's existing ID.
            // A direct-only state must keep the existing interner's early miss:
            // later key expressions need not execute for an unknown string.
            if self.materialized_owned_group_keys {
                if let Some(owned_key) =
                    self.grouped_owned_key_for_materialized_row(columns, row_index)?
                    && let Some(group) = self.groups.get_mut(&owned_key)
                {
                    group.general_states_mut()?.update_row(columns, row_index)?;
                    self.source_order_limited_group_admission = true;
                    return Ok(());
                }
                // Without interned strings, every retained key is represented in
                // the owned group table. A miss is final; retrying would
                // unnecessarily evaluate later expressions for an excluded row.
                if self.string_interner.values.is_empty() {
                    self.source_order_limited_group_admission = true;
                    return Ok(());
                }
            }
            let Some(key) = self.grouped_existing_key_for_materialized_row(columns, row_index)?
            else {
                self.source_order_limited_group_admission = true;
                return Ok(());
            };
            if let Some(group) = self.groups.get_mut(&key) {
                group.general_states_mut()?.update_row(columns, row_index)?;
            }
            self.source_order_limited_group_admission = true;
            return Ok(());
        }
        if self.group_columns.len() == 1
            && self.update_single_group_fast_path(columns, row_index)?
        {
            self.materialized_owned_group_keys = true;
            return Ok(());
        }
        let group_values = self
            .group_columns
            .iter()
            .map(|group_column| {
                let value = columns
                    .get(group_column.column_index)
                    .and_then(|values| values.get(row_index))
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex grouped aggregate group column row was missing; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
                let extra_values = group_column
                    .extra_column_indices
                    .iter()
                    .map(|column_index| {
                        columns
                            .get(*column_index)
                            .and_then(|values| values.get(row_index))
                            .ok_or_else(|| {
                                ShardLoomError::InvalidOperation(
                                    "local Vortex grouped aggregate expression auxiliary column row was missing; no fallback execution was attempted"
                                        .to_string(),
                                )
                            })
                    })
                    .collect::<Result<Vec<_>>>()?;
                group_column.transform.apply_values(value, &extra_values)
            })
            .collect::<Result<Vec<_>>>()?;
        let key = self.grouped_key_for_values(&group_values);
        let record_source_order = self.request.order_by.is_empty();
        let entry = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                entry.insert(GroupedAggregateState::new_general(
                    group_values,
                    self.state_template.clone(),
                ))
            }
        };
        entry.general_states_mut()?.update_row(columns, row_index)?;
        self.materialized_owned_group_keys = true;
        Ok(())
    }

    fn grouped_owned_key_for_direct_row(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
    ) -> Result<Option<AggregateGroupKey>> {
        let mut values = Vec::with_capacity(self.group_key_indices.len());
        for &index in &self.group_key_indices {
            let group_column = self.group_columns.get(index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate owned direct key index was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let value = match aggregate_group_column_stat_value_for_direct_row(
                group_column,
                accessors,
                row_index,
            ) {
                Ok(value) => value,
                Err(error) => {
                    if !values.is_empty()
                        && !self.groups.keys().any(|key| {
                            values
                                .iter()
                                .enumerate()
                                .all(|(position, value)| key.get(position) == Some(value))
                        })
                    {
                        return Ok(None);
                    }
                    return Err(error);
                }
            };
            values.push(AggregateDistinctValue::from(&value));
        }
        let key = AggregateGroupKey::from_values(values);
        Ok(self.groups.contains_key(&key).then_some(key))
    }

    fn update_general_fallback_row_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
        allow_compact: bool,
        bound_compact: Option<&bound_numeric_updates::BoundCompactNumericUpdates<'_>>,
    ) -> Result<()> {
        if allow_compact {
            if self.admits_count_star_direct_updates() {
                self.update_count_star_direct_row(accessors, row_index)?;
                self.count_star_direct_updates = true;
                return Ok(());
            }
            if self.compact_measure_specs.is_some() {
                self.update_compact_measure_direct_row(accessors, row_index, bound_compact)?;
                self.compact_measure_direct_updates = true;
                return Ok(());
            }
        }
        if self.source_order_group_admission_closed() {
            if self.materialized_owned_group_keys {
                if let Some(owned_key) =
                    self.grouped_owned_key_for_direct_row(accessors, row_index)?
                    && let Some(group) = self.groups.get_mut(&owned_key)
                {
                    group
                        .general_states_mut()?
                        .update_general_from_accessors_row(accessors, row_index)?;
                    self.source_order_limited_group_admission = true;
                    return Ok(());
                }
                if self.string_interner.values.is_empty() {
                    self.source_order_limited_group_admission = true;
                    return Ok(());
                }
            }
            let Some(key) = self.grouped_existing_key_for_direct_row(accessors, row_index)? else {
                self.source_order_limited_group_admission = true;
                return Ok(());
            };
            if let Some(group) = self.groups.get_mut(&key) {
                group
                    .general_states_mut()?
                    .update_general_from_accessors_row(accessors, row_index)?;
            }
            self.source_order_limited_group_admission = true;
            return Ok(());
        }
        let (key, group_values) = if self.materialized_owned_group_keys {
            let group_values = self.group_values_for_direct_row(accessors, row_index)?;
            let key = self.grouped_key_for_values(&group_values);
            (key, group_values)
        } else {
            let key = self.grouped_key_for_direct_row(accessors, row_index)?;
            let group_values = self.group_values_for_direct_row(accessors, row_index)?;
            (key, group_values)
        };
        let record_source_order = self.request.order_by.is_empty();
        let entry = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                entry.insert(GroupedAggregateState::new_general(
                    group_values,
                    self.state_template.clone(),
                ))
            }
        };
        entry
            .general_states_mut()?
            .update_general_from_accessors_row(accessors, row_index)
    }

    fn prepare_general_fallback_from_accessors(&mut self) -> Result<()> {
        if self.numeric_pair_late_measure_count_groups.is_some() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure route lost direct native access before general direct fallback; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        if self.single_numeric_count_groups.is_some() {
            self.demote_single_numeric_count_groups_to_generic()?;
        }
        if self.numeric_pair_compact_groups.is_some() {
            self.demote_numeric_pair_compact_groups_to_generic()?;
        }
        if self.numeric_minute_string_count_groups.is_some() {
            self.demote_numeric_minute_string_count_groups_to_generic()?;
        }
        if self.string_count_topk_heavy_hitter_sketch.is_some()
            || self.string_count_topk_candidate_ids.is_some()
            || self.string_count_topk_exact_counts.is_some()
        {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter route lost exact row-index/direct accessor state before general direct fallback; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        Ok(())
    }

    pub(in crate::local_primitives) fn update_general_fallback_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
        allow_compact: bool,
        context: Option<&NativeExecutionContext<'_>>,
    ) -> Result<()> {
        if allow_compact {
            self.prepare_general_fallback_from_accessors()?;
        }
        let bound_compact = if allow_compact {
            self.compact_measure_specs.as_deref().and_then(|specs| {
                bound_numeric_updates::BoundCompactNumericUpdates::bind(
                    specs, accessors, chunk_rows,
                )
            })
        } else {
            None
        };
        if let Some(indices) = row_indices {
            for (visit_idx, &row_index) in indices.iter().enumerate() {
                if visit_idx.is_multiple_of(4096) {
                    check_local_vortex_context(context)?;
                }
                self.update_general_fallback_row_from_accessors(
                    accessors,
                    row_index,
                    allow_compact,
                    bound_compact.as_ref(),
                )?;
            }
        } else {
            for row_index in 0..chunk_rows {
                if row_index.is_multiple_of(4096) {
                    check_local_vortex_context(context)?;
                }
                self.update_general_fallback_row_from_accessors(
                    accessors,
                    row_index,
                    allow_compact,
                    bound_compact.as_ref(),
                )?;
            }
        }
        Ok(())
    }

    #[cfg(test)]
    pub(in crate::local_primitives) fn update_count_star_direct_from_chunk(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if !self.admits_count_star_direct_updates() {
            return Ok(false);
        }
        self.update_compact_direct_from_chunk(chunk, declared_columns, row_indices)
    }

    pub(in crate::local_primitives) fn update_count_star_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
    ) -> Result<bool> {
        if self.update_single_numeric_count_direct_from_accessors(accessors, row_indices)? {
            return Ok(true);
        }
        if self.update_numeric_minute_string_count_direct_from_accessors(accessors, row_indices)? {
            return Ok(true);
        }
        if self.update_string_count_topk_heavy_hitter_from_accessors(accessors, row_indices)? {
            return Ok(true);
        }
        if self.update_numeric_utf8_topk_heavy_hitter_from_accessors(accessors, row_indices)? {
            return Ok(true);
        }
        if self.update_source_order_numeric_utf8_count_from_accessors(accessors, row_indices)? {
            return Ok(true);
        }
        if self.update_count_star_direct_from_chunk_dictionary(accessors, row_indices)? {
            self.count_star_direct_updates = true;
            self.chunk_dictionary_direct_updates = true;
            return Ok(true);
        }
        if self.update_count_star_direct_from_transformed_dictionary(accessors, row_indices)? {
            self.count_star_direct_updates = true;
            self.chunk_dictionary_direct_updates = true;
            self.transformed_dictionary_direct_updates = true;
            return Ok(true);
        }
        if self
            .update_count_star_direct_from_materialized_string_partials(accessors, row_indices)?
        {
            self.count_star_direct_updates = true;
            self.chunk_materialized_partial_updates = true;
            return Ok(true);
        }
        match row_indices {
            Some(row_indices) => {
                for &row_index in row_indices {
                    self.update_count_star_direct_row(accessors, row_index)?;
                }
            }
            None => {
                for row_index in 0..chunk_rows {
                    self.update_count_star_direct_row(accessors, row_index)?;
                }
            }
        }
        self.count_star_direct_updates = true;
        Ok(true)
    }

    #[cfg(test)]
    pub(in crate::local_primitives) fn update_compact_direct_from_chunk(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        Ok(self
            .try_update_chunk(chunk, declared_columns, row_indices, None)?
            .is_none())
    }

    pub(in crate::local_primitives) fn begin_general_worker_merge(&mut self) {
        self.general_worker_merged = true;
        self.compact_measure_specs = None;
        self.materialized_owned_group_keys = true;
        self.general_direct_updates = true;
        self.general_direct_count_distinct_updates = self.state_template.has_count_distinct();
    }

    pub(in crate::local_primitives) fn update_compact_direct_from_chunk_profiled(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
        timing: &mut aggregate_timing::AggregateFirstPassTiming,
    ) -> Result<bool> {
        Ok(self
            .try_update_chunk(chunk, declared_columns, row_indices, Some(timing))?
            .is_none())
    }

    /// A declined compact update returns its complete accessor batch. Passing
    /// those same accessors to the general update avoids interpreting a
    /// physical column twice. Only COUNT(*) can narrow a source-order chunk,
    /// and its admitted update always consumes that selection completely.
    pub(in crate::local_primitives) fn try_update_chunk(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
        mut timing: Option<&mut aggregate_timing::AggregateFirstPassTiming>,
    ) -> Result<Option<super::super::AggregateAccessorBatch>> {
        let started = timing.as_ref().map(|_| Instant::now());
        let selected = if self.general_worker_merged {
            None
        } else {
            self.source_order_candidate_chunk(chunk, declared_columns, row_indices)?
        };
        let chunk = selected.as_ref().unwrap_or(chunk);
        if selected.is_some() && chunk.is_empty() {
            if let (Some(timing), Some(started)) = (timing, started) {
                timing.accessor_nanos += started.elapsed().as_nanos();
            }
            return Ok(None);
        }
        let accessors = aggregate_direct_column_accessors_from_chunk(
            chunk,
            declared_columns,
            required_native_execution_ctx(&mut self.native_execution_ctx)?,
        )?;
        self.native_numeric_accessor_work
            .add(&accessors.numeric_work)?;
        if let (Some(timing), Some(started)) = (timing.as_deref_mut(), started) {
            timing.accessor_nanos += started.elapsed().as_nanos();
            timing.accessor_chunks += 1;
            timing.accessor_rows += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
        }
        if self.general_worker_merged {
            return Ok(Some(accessors));
        }
        let started = timing.as_ref().map(|_| Instant::now());
        let applied = if self.admits_count_star_direct_updates() {
            self.observe_aggregate_accessors(declared_columns, &accessors);
            self.update_count_star_direct_from_accessors(&accessors, row_indices, chunk.len())?
        } else {
            self.update_compact_direct_from_accessors(
                &accessors,
                declared_columns,
                row_indices,
                chunk.len(),
            )?
        };
        if let (Some(timing), Some(started)) = (timing, started) {
            timing.group_update_nanos += started.elapsed().as_nanos();
        }
        Ok((!applied).then_some(accessors))
    }

    pub(in crate::local_primitives) fn update_compact_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
    ) -> Result<bool> {
        self.update_compact_direct_from_accessors_with_partials(
            accessors,
            declared_columns,
            row_indices,
            chunk_rows,
            None,
        )
    }

    pub(in crate::local_primitives) fn update_compact_direct_from_accessors_with_partials(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        declared_columns: &[String],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
        partials: Option<&dictionary_group_partials::PreparedDictionaryPartials>,
    ) -> Result<bool> {
        self.observe_aggregate_accessors(declared_columns, accessors);
        if self
            .update_numeric_pair_late_measure_count_direct_from_accessors(accessors, row_indices)?
        {
            return Ok(true);
        }
        if self.update_string_count_topk_heavy_hitter_from_accessors(accessors, row_indices)? {
            return Ok(true);
        }
        if self
            .update_string_count_distinct_topk_heavy_hitter_from_accessors(accessors, row_indices)?
        {
            return Ok(true);
        }
        if self.compact_measure_specs.is_some() {
            if self.update_numeric_pair_compact_direct_from_accessors(accessors, row_indices)? {
                return Ok(true);
            }
            if self.update_compact_direct_from_dictionary_group(accessors, row_indices)? {
                return Ok(true);
            }
            if self.update_compact_direct_from_transformed_dictionary(accessors, row_indices)? {
                return Ok(true);
            }
        }
        let dense_updated = if partials.is_some() {
            self.update_dense_general_direct_from_transformed_dictionary_with_partials(
                accessors,
                row_indices,
                partials,
            )?
        } else {
            self.update_dense_general_direct_from_transformed_dictionary(accessors, row_indices)?
        };
        if dense_updated {
            return Ok(true);
        }
        if self.update_general_direct_from_transformed_dictionary(accessors, row_indices)? {
            return Ok(true);
        }
        if self.update_general_direct_from_accessors(accessors, row_indices, chunk_rows)? {
            return Ok(true);
        }
        if self.compact_measure_specs.is_none() {
            return Ok(false);
        }
        if compact_numeric_block::update(self, accessors, row_indices, chunk_rows)? {
            self.compact_measure_direct_updates = true;
            return Ok(true);
        }
        let bound = self.compact_measure_specs.as_deref().and_then(|specs| {
            bound_numeric_updates::BoundCompactNumericUpdates::bind(specs, accessors, chunk_rows)
        });
        match row_indices {
            Some(row_indices) => {
                for &row_index in row_indices {
                    self.update_compact_measure_direct_row(accessors, row_index, bound.as_ref())?;
                }
            }
            None => {
                for row_index in 0..chunk_rows {
                    self.update_compact_measure_direct_row(accessors, row_index, bound.as_ref())?;
                }
            }
        }
        self.compact_measure_direct_updates = true;
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_general_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
    ) -> Result<bool> {
        if !self.admits_general_direct_updates(accessors, row_indices) {
            return Ok(false);
        }
        if self.update_grouped_count_distinct_integer_pair_preunion_from_accessors(
            accessors,
            row_indices,
            chunk_rows,
        )? {
            return Ok(true);
        }
        let rows_to_visit = row_indices.map_or(chunk_rows, <[usize]>::len);
        reserve_hash_map_capacity(
            &mut self.groups,
            rows_to_visit,
            "general direct grouped aggregate",
        )?;
        if self.request.order_by.is_empty() {
            self.group_order.try_reserve(rows_to_visit).map_err(|error| {
                ShardLoomError::InvalidOperation(format!(
                    "local Vortex general direct grouped aggregate source-order reservation failed: {error}; no fallback execution was attempted"
                ))
            })?;
        }
        self.general_direct_group_state_pre_reserved = true;
        let update_row = |state: &mut Self, row_index| -> Result<()> {
            if state.source_order_group_admission_closed() {
                let Some(key) = state.grouped_existing_key_for_direct_row(accessors, row_index)?
                else {
                    state.source_order_limited_group_admission = true;
                    return Ok(());
                };
                if let Some(group) = state.groups.get_mut(&key) {
                    group
                        .general_states_mut()?
                        .update_direct_row_from_accessors(accessors, row_index, chunk_rows)?;
                }
                state.source_order_limited_group_admission = true;
                return Ok(());
            }
            let key = state.grouped_key_for_direct_row(accessors, row_index)?;
            let group_values = state.group_values_for_direct_row(accessors, row_index)?;
            let record_source_order = state.request.order_by.is_empty();
            let group = match state.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        state.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_general(
                        group_values,
                        state.state_template.clone(),
                    ))
                }
            };
            group
                .general_states_mut()?
                .update_direct_row_from_accessors(accessors, row_index, chunk_rows)
        };
        if let Some(row_indices) = row_indices {
            for &row_index in row_indices {
                update_row(self, row_index)?;
            }
        } else {
            for row_index in 0..chunk_rows {
                update_row(self, row_index)?;
            }
        }
        self.general_direct_updates = true;
        self.general_direct_count_distinct_updates = self.state_template.has_count_distinct();
        Ok(true)
    }

    fn update_grouped_count_distinct_integer_pair_preunion_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
    ) -> Result<bool> {
        let Some(partial) =
            self.prepare_mixed_distinct_partial(accessors, row_indices, chunk_rows, None, &|| {
                Ok(())
            })?
        else {
            return Ok(false);
        };
        partial.merge_into(self)?;
        Ok(true)
    }

    pub(in crate::local_primitives) fn prepare_mixed_distinct_partial(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
        group_limit: Option<usize>,
        check_cancelled: &impl Fn() -> Result<()>,
    ) -> Result<Option<mixed_distinct_partial::MixedDistinctPartial>> {
        let Some((distinct_state_index, group_keys, distinct_keys)) = self
            .grouped_count_distinct_integer_pair_preunion_inputs_for_accessors(
                accessors,
                row_indices,
                chunk_rows,
            )?
        else {
            return Ok(None);
        };
        mixed_distinct_partial::MixedDistinctPartial::build(
            &self.state_template,
            distinct_state_index,
            group_keys,
            distinct_keys,
            accessors,
            chunk_rows,
            group_limit,
            check_cancelled,
        )
        .map(Some)
    }

    pub(in crate::local_primitives) fn grouped_count_distinct_integer_pair_preunion_inputs_for_accessors<
        'b,
    >(
        &self,
        accessors: &'b [AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
        chunk_rows: usize,
    ) -> Result<
        Option<(
            usize,
            AggregateDirectIntegerKeySlice<'b>,
            AggregateDirectIntegerKeySlice<'b>,
        )>,
    > {
        if row_indices.is_some()
            || !self.request.having.is_empty()
            || self.source_order_group_admission_limit().is_some()
            || self.state_template.states.len() <= 1
            || self.group_key_indices.len() != 1
            || self.group_columns.len() != 1
        {
            return Ok(None);
        }
        let Some((distinct_state_index, distinct_column_index)) = self
            .state_template
            .single_count_distinct_state_index_and_column()
        else {
            return Ok(None);
        };
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped count-distinct preunion group index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(group_column.transform, AggregateValueTransform::Identity)
        {
            return Ok(None);
        }
        let group_accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped count-distinct preunion group accessor was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let distinct_accessor = accessors.get(distinct_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped count-distinct preunion distinct accessor was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let Some(group_keys) = aggregate_direct_integer_key_slice(group_accessor) else {
            return Ok(None);
        };
        let Some(distinct_keys) = aggregate_direct_integer_key_slice(distinct_accessor) else {
            return Ok(None);
        };
        if group_keys.len() != chunk_rows || distinct_keys.len() != chunk_rows {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex grouped count-distinct preunion key/value direct slices had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        Ok(Some((distinct_state_index, group_keys, distinct_keys)))
    }

    fn admits_general_direct_updates(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> bool {
        self.compact_measure_specs.is_none()
            && !self.state_template.is_count_star_only()
            && self.single_numeric_count_groups.is_none()
            && self.numeric_pair_compact_groups.is_none()
            && self.numeric_pair_late_measure_count_groups.is_none()
            && self.numeric_pair_late_measure_retained_keys.is_none()
            && self.numeric_minute_string_count_groups.is_none()
            && self.string_count_topk_heavy_hitter_sketch.is_none()
            && self.string_count_topk_exact_counts.is_none()
            && self
                .string_count_distinct_topk_heavy_hitter_sketch
                .is_none()
            && self.string_count_distinct_topk_candidate_ids.is_none()
            && self.string_count_distinct_topk_exact_sets.is_none()
            && self.numeric_utf8_topk_heavy_hitter_sketch.is_none()
            && self.numeric_utf8_topk_candidate_keys.is_none()
            && self.numeric_utf8_topk_exact_counts.is_none()
            && self
                .state_template
                .direct_update_admitted(accessors, row_indices)
            && self.group_columns.iter().all(|group_column| {
                accessors
                    .get(group_column.column_index)
                    .is_some_and(|accessor| {
                        !matches!(
                            accessor.evidence_family(),
                            AggregateDirectColumnAccessorEvidenceFamily::Materialized
                        )
                    })
            })
    }
}
