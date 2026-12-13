//! Update materialized rows and map each selected row to its group key.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDistinctValue, AggregateGroupKey,
    CompactAggregateMeasureSpec, GroupedAggregateState, GroupedAggregateStates, Result,
    ShardLoomError, StatValue, aggregate_distinct_value_for_group_key,
    aggregate_distinct_value_for_group_key_existing,
    aggregate_group_column_distinct_value_for_direct_row,
    aggregate_group_column_distinct_value_for_direct_row_existing,
    aggregate_group_column_stat_value_for_direct_row,
    aggregate_group_column_stat_value_for_materialized_row, bound_numeric_updates,
    single_group_fast_key, single_group_fast_value,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn update_count_star_direct_from_materialized_columns(
        &mut self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<bool> {
        if self.single_numeric_count_groups.is_some() {
            self.demote_single_numeric_count_groups_to_generic()?;
        }
        if self.numeric_minute_string_count_groups.is_some() {
            self.demote_numeric_minute_string_count_groups_to_generic()?;
        }
        if !self.admits_count_star_direct_updates() {
            return Ok(false);
        }
        if self.source_order_group_admission_closed() {
            let Some(key) = self.grouped_existing_key_for_materialized_row(columns, row_index)?
            else {
                self.source_order_limited_group_admission = true;
                self.count_star_direct_updates = true;
                return Ok(true);
            };
            if let Some(group) = self.groups.get_mut(&key) {
                group.increment_count_star_by(1)?;
            }
            self.source_order_limited_group_admission = true;
            self.count_star_direct_updates = true;
            return Ok(true);
        }
        let key = self.grouped_key_for_materialized_row(columns, row_index)?;
        let group_values = if self.can_reconstruct_count_star_group_values_from_key() {
            None
        } else {
            Some(self.group_values_for_materialized_row(columns, row_index)?)
        };
        let record_source_order = self.request.order_by.is_empty();
        let group = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                entry.insert(GroupedAggregateState::new_compact_count_star(group_values))
            }
        };
        group.increment_count_star_by(1)?;
        self.count_star_direct_updates = true;
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_compact_direct_from_materialized_columns(
        &mut self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<bool> {
        if self.numeric_pair_late_measure_count_groups.is_some() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure route lost direct native access before materialized updates; no fallback execution was attempted"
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
                "local Vortex string top-K heavy-hitter route lost exact row-index/direct accessor state before materialized updates; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        if self.update_count_star_direct_from_materialized_columns(columns, row_index)? {
            return Ok(true);
        }
        if self.compact_measure_specs.is_none() {
            return Ok(false);
        }
        if self.source_order_group_admission_closed() {
            let Some(key) = self.grouped_existing_key_for_materialized_row(columns, row_index)?
            else {
                self.source_order_limited_group_admission = true;
                self.compact_measure_direct_updates = true;
                return Ok(true);
            };
            let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate compact measure specs were missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            if let Some(group) = self.groups.get_mut(&key) {
                group.update_compact_measures_from_materialized_row(specs, columns, row_index)?;
            }
            self.source_order_limited_group_admission = true;
            self.compact_measure_direct_updates = true;
            return Ok(true);
        }
        let key = self.grouped_key_for_materialized_row(columns, row_index)?;
        let group_values = if self.can_reconstruct_count_star_group_values_from_key() {
            None
        } else {
            Some(self.group_values_for_materialized_row(columns, row_index)?)
        };
        let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate compact measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let record_source_order = self.request.order_by.is_empty();
        let group = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                entry.insert(GroupedAggregateState::new_compact_measures(
                    group_values,
                    specs,
                ))
            }
        };
        group.update_compact_measures_from_materialized_row(specs, columns, row_index)?;
        self.compact_measure_direct_updates = true;
        Ok(true)
    }

    pub(in crate::local_primitives) fn admits_count_star_direct_updates(&self) -> bool {
        self.state_template.is_count_star_only()
    }

    pub(in crate::local_primitives) fn update_count_star_direct_row(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
    ) -> Result<()> {
        if self.source_order_group_admission_closed() {
            let Some(key) = self.grouped_existing_key_for_direct_row(accessors, row_index)? else {
                self.source_order_limited_group_admission = true;
                return Ok(());
            };
            if let Some(group) = self.groups.get_mut(&key) {
                group.increment_count_star_by(1)?;
            }
            self.source_order_limited_group_admission = true;
            return Ok(());
        }
        let key = self.grouped_key_for_direct_row(accessors, row_index)?;
        let group_values = if self.can_reconstruct_count_star_group_values_from_key() {
            None
        } else {
            Some(self.group_values_for_direct_row(accessors, row_index)?)
        };
        let record_source_order = self.request.order_by.is_empty();
        let group = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                entry.insert(GroupedAggregateState::new_compact_count_star(group_values))
            }
        };
        group.increment_count_star_by(1)
    }

    pub(in crate::local_primitives) fn update_compact_measure_direct_row(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
        bound: Option<&bound_numeric_updates::BoundCompactNumericUpdates<'_>>,
    ) -> Result<()> {
        self.update_compact_measure_direct_row_with(accessors, row_index, |group, specs| {
            group.update_compact_measures_from_direct_row(specs, accessors, row_index, bound)
        })
    }

    pub(in crate::local_primitives) fn update_compact_measure_direct_row_with(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
        update: impl FnOnce(&mut GroupedAggregateState, &[CompactAggregateMeasureSpec]) -> Result<()>,
    ) -> Result<()> {
        if self.source_order_group_admission_closed() {
            let Some(key) = self.grouped_existing_key_for_direct_row(accessors, row_index)? else {
                self.source_order_limited_group_admission = true;
                return Ok(());
            };
            let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate compact measure specs were missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            if let Some(group) = self.groups.get_mut(&key) {
                update(group, specs)?;
            }
            self.source_order_limited_group_admission = true;
            return Ok(());
        }
        let key = self.grouped_key_for_direct_row(accessors, row_index)?;
        let group_values = if self.can_reconstruct_count_star_group_values_from_key() {
            None
        } else {
            Some(self.group_values_for_direct_row(accessors, row_index)?)
        };
        let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate compact measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let record_source_order = self.request.order_by.is_empty();
        let group = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                entry.insert(GroupedAggregateState::new_compact_measures(
                    group_values,
                    specs,
                ))
            }
        };
        update(group, specs)
    }

    pub(in crate::local_primitives) fn source_order_group_admission_limit(&self) -> Option<usize> {
        (self.request.order_by.is_empty() && self.request.having.is_empty())
            .then_some(self.result_limit)
            .flatten()
    }

    pub(in crate::local_primitives) fn source_order_group_admission_closed(&self) -> bool {
        self.source_order_group_admission_limit()
            .is_some_and(|limit| self.group_order.len() >= limit)
    }

    pub(super) fn grouped_key_for_direct_row(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
    ) -> Result<AggregateGroupKey> {
        match self.group_key_indices.len() {
            0 => Ok(AggregateGroupKey::Empty),
            1 => {
                let first = self.group_key_indices[0];
                Ok(AggregateGroupKey::Single(
                    self.group_distinct_value_for_direct_group_index(accessors, row_index, first)?,
                ))
            }
            2 => {
                let first = self.group_key_indices[0];
                let second = self.group_key_indices[1];
                Ok(AggregateGroupKey::Pair(
                    self.group_distinct_value_for_direct_group_index(accessors, row_index, first)?,
                    self.group_distinct_value_for_direct_group_index(accessors, row_index, second)?,
                ))
            }
            3 => {
                let first = self.group_key_indices[0];
                let second = self.group_key_indices[1];
                let third = self.group_key_indices[2];
                Ok(AggregateGroupKey::Triple(
                    self.group_distinct_value_for_direct_group_index(accessors, row_index, first)?,
                    self.group_distinct_value_for_direct_group_index(accessors, row_index, second)?,
                    self.group_distinct_value_for_direct_group_index(accessors, row_index, third)?,
                ))
            }
            _ => {
                let indices = self.group_key_indices.clone();
                let mut values = Vec::with_capacity(indices.len());
                for index in indices {
                    values.push(self.group_distinct_value_for_direct_group_index(
                        accessors, row_index, index,
                    )?);
                }
                Ok(AggregateGroupKey::from_values(values))
            }
        }
    }

    pub(super) fn grouped_existing_key_for_direct_row(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
    ) -> Result<Option<AggregateGroupKey>> {
        let indices = self.group_key_indices.clone();
        let mut values = Vec::with_capacity(indices.len());
        for index in indices {
            let Some(value) = self.group_existing_distinct_value_for_direct_group_index(
                accessors, row_index, index,
            )?
            else {
                return Ok(None);
            };
            values.push(value);
        }
        Ok(Some(AggregateGroupKey::from_values(values)))
    }

    fn group_distinct_value_for_direct_group_index(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
        group_index: usize,
    ) -> Result<AggregateDistinctValue> {
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate count-star direct key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        aggregate_group_column_distinct_value_for_direct_row(
            group_column,
            accessors,
            row_index,
            &mut self.string_interner,
        )
    }

    fn group_existing_distinct_value_for_direct_group_index(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
        group_index: usize,
    ) -> Result<Option<AggregateDistinctValue>> {
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate existing direct key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        aggregate_group_column_distinct_value_for_direct_row_existing(
            group_column,
            accessors,
            row_index,
            &self.string_interner,
        )
    }

    fn grouped_key_for_materialized_row(
        &mut self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<AggregateGroupKey> {
        match self.group_key_indices.len() {
            0 => Ok(AggregateGroupKey::Empty),
            1 => {
                let first = self.group_key_indices[0];
                Ok(AggregateGroupKey::Single(
                    self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, first,
                    )?,
                ))
            }
            2 => {
                let first = self.group_key_indices[0];
                let second = self.group_key_indices[1];
                Ok(AggregateGroupKey::Pair(
                    self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, first,
                    )?,
                    self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, second,
                    )?,
                ))
            }
            3 => {
                let first = self.group_key_indices[0];
                let second = self.group_key_indices[1];
                let third = self.group_key_indices[2];
                Ok(AggregateGroupKey::Triple(
                    self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, first,
                    )?,
                    self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, second,
                    )?,
                    self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, third,
                    )?,
                ))
            }
            _ => {
                let indices = self.group_key_indices.clone();
                let mut values = Vec::with_capacity(indices.len());
                for index in indices {
                    values.push(self.group_distinct_value_for_materialized_group_index(
                        columns, row_index, index,
                    )?);
                }
                Ok(AggregateGroupKey::from_values(values))
            }
        }
    }

    pub(in crate::local_primitives) fn grouped_owned_key_for_materialized_row(
        &self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<Option<AggregateGroupKey>> {
        let mut values = Vec::with_capacity(self.group_key_indices.len());
        for &index in &self.group_key_indices {
            let group_column = self.group_columns.get(index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate owned materialized key index was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let value = match aggregate_group_column_stat_value_for_materialized_row(
                group_column,
                columns,
                row_index,
            ) {
                Ok(value) => value,
                Err(error) => {
                    // Key expressions are pure. Check the already evaluated prefix
                    // only on error, so rejected rows retain short-circuit semantics
                    // without a second persistent index or a group scan per row.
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

    pub(super) fn grouped_existing_key_for_materialized_row(
        &self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<Option<AggregateGroupKey>> {
        let indices = self.group_key_indices.clone();
        let mut values = Vec::with_capacity(indices.len());
        for index in indices {
            let Some(value) = self.group_existing_distinct_value_for_materialized_group_index(
                columns, row_index, index,
            )?
            else {
                return Ok(None);
            };
            values.push(value);
        }
        Ok(Some(AggregateGroupKey::from_values(values)))
    }

    fn group_distinct_value_for_materialized_group_index(
        &mut self,
        columns: &[Vec<StatValue>],
        row_index: usize,
        group_index: usize,
    ) -> Result<AggregateDistinctValue> {
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate count-star materialized key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let value = aggregate_group_column_stat_value_for_materialized_row(
            group_column,
            columns,
            row_index,
        )?;
        aggregate_distinct_value_for_group_key(&value, &mut self.string_interner)
    }

    fn group_existing_distinct_value_for_materialized_group_index(
        &self,
        columns: &[Vec<StatValue>],
        row_index: usize,
        group_index: usize,
    ) -> Result<Option<AggregateDistinctValue>> {
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate existing materialized key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let value = aggregate_group_column_stat_value_for_materialized_row(
            group_column,
            columns,
            row_index,
        )?;
        Ok(aggregate_distinct_value_for_group_key_existing(
            &value,
            &self.string_interner,
        ))
    }

    pub(super) fn group_values_for_direct_row(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_index: usize,
    ) -> Result<Vec<StatValue>> {
        self.group_columns
            .iter()
            .map(|group_column| {
                aggregate_group_column_stat_value_for_direct_row(group_column, accessors, row_index)
            })
            .collect()
    }

    fn group_values_for_materialized_row(
        &self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<Vec<StatValue>> {
        self.group_columns
            .iter()
            .map(|group_column| {
                aggregate_group_column_stat_value_for_materialized_row(
                    group_column,
                    columns,
                    row_index,
                )
            })
            .collect()
    }

    pub(super) fn update_single_group_fast_path(
        &mut self,
        columns: &[Vec<StatValue>],
        row_index: usize,
    ) -> Result<bool> {
        let group_column = self.group_columns.first().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate fast path requires one group column; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty() {
            return Ok(false);
        }
        let value = columns
            .get(group_column.column_index)
            .and_then(|values| values.get(row_index))
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate fast-path group column row was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let Some(key) = single_group_fast_key(group_column, value)? else {
            return Ok(false);
        };
        let record_source_order = self.request.order_by.is_empty();
        let group = match self.groups.entry(key) {
            std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
            std::collections::hash_map::Entry::Vacant(entry) => {
                if record_source_order {
                    self.group_order.push(entry.key().clone());
                }
                let group_value = single_group_fast_value(group_column, value)?;
                entry.insert(GroupedAggregateState::new_general(
                    vec![group_value],
                    self.state_template.clone(),
                ))
            }
        };
        group.general_states_mut()?.update_row(columns, row_index)?;
        Ok(true)
    }

    pub(super) fn grouped_key_for_values(&self, values: &[StatValue]) -> AggregateGroupKey {
        AggregateGroupKey::from_indices(values, &self.group_key_indices)
    }
}
