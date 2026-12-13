//! Consume dictionary counts and cache only admitted transformations.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDistinctValue, AggregateGroupKey,
    AggregateMaterializedStringPartialKey, AggregateValueTransform, GroupedAggregateState,
    GroupedAggregateStates, Result, ShardLoomError, StatValue, Utf8DictionaryValue,
    aggregate_materialized_string_partial_key, aggregate_utf8_dictionary_rows_are_non_null,
    dictionary_value_counts_and_null_count_for_rows, dictionary_value_counts_for_rows,
    usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn update_count_star_direct_from_chunk_dictionary(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1
            || !self.can_reconstruct_count_star_group_values_from_key()
            || self.source_order_group_admission_limit().is_some()
        {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate chunk-dictionary key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(group_column.transform, AggregateValueTransform::Identity)
        {
            return Ok(false);
        }
        let group_accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate chunk-dictionary group accessor was missing; no fallback execution was attempted"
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
        if row_indices.is_some() && self.request.order_by.is_empty() {
            return Ok(false);
        }
        let (counts, null_count) = dictionary_value_counts_and_null_count_for_rows(
            row_ids,
            values.len(),
            value_nulls.as_deref(),
            row_nulls.as_deref(),
            row_indices,
        )?;
        if null_count > 0 {
            let key = AggregateGroupKey::single(AggregateDistinctValue::Null);
            let record_source_order = self.request.order_by.is_empty();
            let group = match self.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_compact_count_star(None))
                }
            };
            group.increment_count_star_by(null_count)?;
        }
        for (value, count) in values.iter().zip(counts.iter().copied()) {
            if count == 0 {
                continue;
            }
            let key = AggregateGroupKey::single(AggregateDistinctValue::Utf8Interned(
                self.string_interner.intern_dictionary(value)?,
            ));
            let record_source_order = self.request.order_by.is_empty();
            let group = match self.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_compact_count_star(None))
                }
            };
            group.increment_count_star_by(count)?;
        }
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_count_star_direct_from_materialized_string_partials(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1
            || !self.can_reconstruct_count_star_group_values_from_key()
            || self.source_order_group_admission_limit().is_some()
        {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate materialized string-partial key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let column_index = group_column.column_index;
        let transform = group_column.transform;
        if !group_column.extra_column_indices.is_empty()
            || !matches!(
                transform,
                AggregateValueTransform::Identity
                    | AggregateValueTransform::Length
                    | AggregateValueTransform::UrlDomain
                    | AggregateValueTransform::RegexDomain
            )
        {
            return Ok(false);
        }
        let Some(AggregateDirectColumnAccessor::Materialized { values, .. }) =
            accessors.get(column_index)
        else {
            return Ok(false);
        };
        if values.is_empty() {
            return Ok(true);
        }
        if matches!(transform, AggregateValueTransform::Identity)
            && values
                .iter()
                .any(|value| !matches!(value, StatValue::Null | StatValue::Utf8(_)))
        {
            return Ok(false);
        }
        let mut counts =
            rustc_hash::FxHashMap::<AggregateMaterializedStringPartialKey<'_>, u64>::default();
        let mut first_order = Vec::<AggregateMaterializedStringPartialKey<'_>>::new();
        let mut add_row = |row_index: usize| -> Result<()> {
            let value = values.get(row_index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate materialized string-partial row index was out of bounds; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let key = aggregate_materialized_string_partial_key(value, transform)?;
            match counts.entry(key) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    *entry.get_mut() = entry.get().checked_add(1).ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex grouped aggregate materialized string-partial count overflowed u64"
                                .to_string(),
                        )
                    })?;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    first_order.push(key);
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
            for row_index in 0..values.len() {
                add_row(row_index)?;
            }
        }
        let record_source_order = self.request.order_by.is_empty();
        let transformed = !matches!(transform, AggregateValueTransform::Identity);
        for partial_key in first_order {
            let count = counts.remove(&partial_key).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate materialized string-partial count was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            let group_key = partial_key.to_group_key(&mut self.string_interner)?;
            let group = match self.groups.entry(group_key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_compact_count_star(None))
                }
            };
            group.increment_count_star_by(count)?;
        }
        self.transformed_materialized_partial_updates |= transformed;
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_count_star_direct_from_transformed_dictionary(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if self.group_key_indices.len() != 1 {
            return Ok(false);
        }
        if self.source_order_group_admission_limit().is_some() {
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate transformed dictionary key index was missing; no fallback execution was attempted"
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
            row_ids,
            values,
            value_nulls,
            row_nulls,
            ..
        }) = accessors.get(group_accessor_index)
        else {
            return Ok(false);
        };
        if !aggregate_utf8_dictionary_rows_are_non_null(
            row_ids,
            values.len(),
            value_nulls.as_deref(),
            row_nulls.as_deref(),
            row_indices,
        ) {
            return Ok(false);
        }
        if row_indices.is_some() && self.request.order_by.is_empty() {
            return Ok(false);
        }
        let counts = dictionary_value_counts_for_rows(row_ids, values.len(), row_indices)?;
        let record_source_order = self.request.order_by.is_empty();
        for (value, count) in values.iter().zip(counts.iter().copied()) {
            if count == 0 {
                continue;
            }
            let key = self.transformed_dictionary_group_key(group_transform, value)?;
            let group = match self.groups.entry(key) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    if record_source_order {
                        self.group_order.push(entry.key().clone());
                    }
                    entry.insert(GroupedAggregateState::new_compact_count_star(None))
                }
            };
            group.increment_count_star_by(count)?;
        }
        Ok(true)
    }

    pub(in crate::local_primitives) fn transformed_dictionary_group_key(
        &mut self,
        transform: AggregateValueTransform,
        value: &Utf8DictionaryValue,
    ) -> Result<AggregateGroupKey> {
        if self.transformed_dictionary_key_cache_admitted() {
            if let Some(key) = self
                .transformed_dictionary_key_cache
                .get(transform, value.as_ref())
            {
                self.transformed_dictionary_key_cache_hits = self
                    .transformed_dictionary_key_cache_hits
                    .checked_add(1)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex transformed-dictionary key cache hit count overflowed u64"
                                .to_string(),
                        )
                    })?;
                return Ok(key.clone());
            }
            let key = self.compute_transformed_dictionary_group_key(transform, value.as_ref())?;
            self.transformed_dictionary_key_cache_misses = self
                .transformed_dictionary_key_cache_misses
                .checked_add(1)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex transformed-dictionary key cache miss count overflowed u64"
                            .to_string(),
                    )
                })?;
            if self.transformed_dictionary_key_cache.len()
                < self.transformed_dictionary_key_cache_cap()
            {
                self.transformed_dictionary_key_cache.insert(
                    transform,
                    value.to_owned_arc(),
                    key.clone(),
                );
            } else {
                self.transformed_dictionary_key_cache_saturated = true;
            }
            return Ok(key);
        }
        self.compute_transformed_dictionary_group_key(transform, value.as_ref())
    }

    pub(super) fn compute_transformed_dictionary_group_key(
        &mut self,
        transform: AggregateValueTransform,
        value: &str,
    ) -> Result<AggregateGroupKey> {
        Ok(match transform {
            AggregateValueTransform::Length => AggregateGroupKey::single(
                AggregateDistinctValue::UInt64(usize_to_u64(value.len())?),
            ),
            AggregateValueTransform::UrlDomain | AggregateValueTransform::RegexDomain => {
                AggregateGroupKey::single(AggregateDistinctValue::Utf8Interned(
                    self.string_interner.intern(transform.domain_str(value))?,
                ))
            }
            AggregateValueTransform::Identity
            | AggregateValueTransform::ConstantInt(_)
            | AggregateValueTransform::AddOffset(_)
            | AggregateValueTransform::SignedAddOffset(_)
            | AggregateValueTransform::ExtractMinute
            | AggregateValueTransform::DateTruncMinute
            | AggregateValueTransform::CaseSearchAdvZeroRefererElseEmpty => unreachable!(
                "transformed dictionary aggregate admits only length and URL-domain transforms"
            ),
        })
    }

    fn transformed_dictionary_key_cache_admitted(&self) -> bool {
        self.transformed_dictionary_key_cache_cap() > 0
    }

    pub(in crate::local_primitives) fn transformed_dictionary_key_cache_cap(&self) -> usize {
        self.resource_envelope
            .group_state_soft_item_budget
            .min(1_048_576)
    }
}
