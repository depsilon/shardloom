//! Single numeric and minute-key counts, including generic demotion and ordered output.

use super::super::{
    AggregateDirectColumnAccessor, AggregateDirectIntegerKeySlice, AggregateIntegerKeyPart,
    AggregateNumericMinuteStringKey, AggregateNumericPairKey, AggregateSingleNumericKey,
    AggregateValueTransform, GroupedAggregateState, GroupedAggregateStates,
    NumericMinuteStringAggregateOrderCandidate, NumericMinuteStringGroupRoles, Result,
    ShardLoomError, SingleNumericAggregateOrderCandidate, aggregate_direct_integer_key_part,
    aggregate_direct_integer_key_slice, aggregate_direct_minute_u8,
    aggregate_direct_prepared_minute_u8, aggregate_direct_utf8_dictionary_bound_id,
    aggregate_direct_utf8_dictionary_bound_id_for_code,
    aggregate_direct_utf8_dictionary_interner_ids, aggregate_minute_key_accessor_admitted,
    aggregate_numeric_pair_key_accessor_admitted, aggregate_prepared_minute_i64_value,
    aggregate_prepared_minute_key_accessor_admitted, aggregate_prepared_minute_u64_value,
    aggregate_raw_minute_i64_value, aggregate_raw_minute_u64_value,
    aggregate_single_numeric_key_accessor_admitted, aggregate_string_key_accessor_admitted,
    aggregate_utf8_dictionary_value_nulls_are_absent, compare_numeric_minute_string_candidates,
    compare_single_numeric_candidates, completed_result, for_each_aggregate_integer_key,
    is_shardloom_extract_minute_derived_column,
    numeric_minute_string_worst_retained_candidate_index, reserve_hash_map_capacity, result_batch,
    usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn update_single_numeric_count_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if !self.admits_single_numeric_count_direct_updates(accessors, row_indices) {
            if self.single_numeric_count_groups.is_some() {
                self.demote_single_numeric_count_groups_to_generic()?;
            }
            return Ok(false);
        }
        let group_index = self.group_key_indices[0];
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate key index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let accessor = accessors.get(group_column.column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let groups = self
            .single_numeric_count_groups
            .get_or_insert_with(rustc_hash::FxHashMap::default);
        reserve_hash_map_capacity(
            groups,
            row_indices.map_or(accessor.len(), <[usize]>::len),
            "single-numeric grouped aggregate",
        )?;
        for_each_aggregate_integer_key(accessor, row_indices, "single", |_, part| {
            let key = AggregateSingleNumericKey {
                bits: part.bits,
                signed: part.signed,
            };
            let count = groups.entry(key).or_insert(0);
            *count = count.checked_add(1).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex single-numeric aggregate compact count overflowed u64"
                        .to_string(),
                )
            })?;
            Ok(())
        })?;
        self.count_star_direct_updates = true;
        self.single_numeric_count_direct_updates = true;
        Ok(true)
    }

    fn admits_single_numeric_count_direct_updates(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> bool {
        let Ok(alias) = self.single_numeric_count_order_alias() else {
            return false;
        };
        self.result_limit.is_some()
            && self.request.having.is_empty()
            && self
                .state_template
                .count_star_alias()
                .is_ok_and(|count_alias| count_alias == alias)
            && self.group_key_indices.len() == 1
            && self.group_columns.len() == 1
            && self.groups.is_empty()
            && self.group_order.is_empty()
            && self.numeric_pair_compact_groups.is_none()
            && self.numeric_pair_late_measure_count_groups.is_none()
            && self.numeric_minute_string_count_groups.is_none()
            && self.group_key_indices.iter().all(|group_index| {
                self.group_columns.get(*group_index).is_some_and(|column| {
                    column.extra_column_indices.is_empty()
                        && matches!(column.transform, AggregateValueTransform::Identity)
                        && accessors.get(column.column_index).is_some_and(|accessor| {
                            aggregate_single_numeric_key_accessor_admitted(accessor, row_indices)
                        })
                })
            })
    }

    pub(super) fn demote_single_numeric_count_groups_to_generic(&mut self) -> Result<()> {
        let Some(groups) = self.single_numeric_count_groups.take() else {
            return Ok(());
        };
        for (key, count) in groups {
            let group_key = key.aggregate_group_key();
            let group = self
                .groups
                .entry(group_key)
                .or_insert_with(|| GroupedAggregateState::new_compact_count_star(None));
            group.increment_count_star_by(count)?;
        }
        self.count_star_direct_updates = true;
        self.single_numeric_count_direct_updates = false;
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn update_numeric_minute_string_count_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let Some(roles) =
            self.numeric_minute_string_group_roles_for_accessors(accessors, row_indices)
        else {
            if self.numeric_minute_string_count_groups.is_some() {
                self.demote_numeric_minute_string_count_groups_to_generic()?;
            }
            return Ok(false);
        };
        if self
            .numeric_minute_string_group_roles
            .is_some_and(|existing| existing != roles)
        {
            self.demote_numeric_minute_string_count_groups_to_generic()?;
            return Ok(false);
        }
        self.numeric_minute_string_group_roles = Some(roles);
        let numeric_accessor =
            accessors
            .get(roles.numeric_column)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-minute-string aggregate numeric key column was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
        let minute_accessor = accessors.get(roles.minute_column).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string aggregate minute key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let string_accessor = accessors.get(roles.string_column).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string aggregate string key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let dictionary_string_ids = aggregate_direct_utf8_dictionary_interner_ids(
            string_accessor,
            &mut self.string_interner,
        )?;
        self.numeric_minute_string_dictionary_code_reuse |= dictionary_string_ids.is_some();
        if row_indices.is_none()
            && let Some(dictionary_string_ids) = dictionary_string_ids.as_deref()
            && self.update_numeric_minute_string_count_direct_slice_from_accessors(
                numeric_accessor,
                minute_accessor,
                string_accessor,
                roles,
                dictionary_string_ids,
            )?
        {
            return Ok(true);
        }
        let groups = self
            .numeric_minute_string_count_groups
            .get_or_insert_with(rustc_hash::FxHashMap::default);
        reserve_hash_map_capacity(
            groups,
            row_indices.map_or(numeric_accessor.len(), <[usize]>::len),
            "numeric-minute-string grouped aggregate",
        )?;
        let string_interner = &mut self.string_interner;
        let mut update_row = |row_index| -> Result<()> {
            let key = if let Some(dictionary_string_ids) = dictionary_string_ids.as_deref() {
                let numeric = aggregate_direct_integer_key_part(
                    numeric_accessor,
                    row_index,
                    "numeric-minute-string numeric",
                )?;
                let minute = if roles.minute_column_prepared {
                    aggregate_direct_prepared_minute_u8(minute_accessor, row_index)?
                } else {
                    aggregate_direct_minute_u8(minute_accessor, row_index)?
                };
                let string_id = aggregate_direct_utf8_dictionary_bound_id(
                    string_accessor,
                    dictionary_string_ids,
                    row_index,
                )?;
                AggregateNumericMinuteStringKey::from_parts(numeric, minute, string_id)
            } else {
                AggregateNumericMinuteStringKey::from_accessors(
                    numeric_accessor,
                    minute_accessor,
                    string_accessor,
                    roles.minute_column_prepared,
                    row_index,
                    string_interner,
                )?
            };
            let count = groups.entry(key).or_insert(0);
            *count = count.checked_add(1).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-minute-string aggregate compact count overflowed u64"
                        .to_string(),
                )
            })?;
            Ok(())
        };
        if let Some(row_indices) = row_indices {
            for &row_index in row_indices {
                update_row(row_index)?;
            }
        } else {
            let rows = numeric_accessor.len();
            if minute_accessor.len() != rows || string_accessor.len() != rows {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex numeric-minute-string aggregate key columns had inconsistent row counts; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            for row_index in 0..rows {
                update_row(row_index)?;
            }
        }
        self.count_star_direct_updates = true;
        self.numeric_minute_string_count_direct_updates = true;
        Ok(true)
    }

    #[allow(clippy::too_many_lines)]
    fn update_numeric_minute_string_count_direct_slice_from_accessors(
        &mut self,
        numeric_accessor: &AggregateDirectColumnAccessor,
        minute_accessor: &AggregateDirectColumnAccessor,
        string_accessor: &AggregateDirectColumnAccessor,
        roles: NumericMinuteStringGroupRoles,
        dictionary_string_ids: &[u64],
    ) -> Result<bool> {
        let AggregateDirectColumnAccessor::Utf8Dictionary {
            row_ids,
            values,
            value_nulls,
            row_nulls,
            ..
        } = string_accessor
        else {
            return Ok(false);
        };
        if !aggregate_utf8_dictionary_value_nulls_are_absent(
            value_nulls.as_deref(),
            row_nulls.as_deref(),
        ) {
            return Ok(false);
        }
        if dictionary_string_ids.len() != values.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string direct-slice aggregate dictionary id count did not match dictionary value count; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let rows = row_ids.len();
        if numeric_accessor.len() != rows || minute_accessor.len() != rows {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string direct-slice aggregate key columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let (Some(numeric_keys), Some(minute_keys)) = (
            aggregate_direct_integer_key_slice(numeric_accessor),
            aggregate_direct_integer_key_slice(minute_accessor),
        ) else {
            return Ok(false);
        };
        match (minute_keys.signed(), roles.minute_column_prepared) {
            (false, true) => self.update_numeric_minute_string_count_direct_slices(
                numeric_keys,
                minute_keys,
                row_ids,
                dictionary_string_ids,
                aggregate_prepared_minute_u64_value,
            )?,
            (false, false) => self.update_numeric_minute_string_count_direct_slices(
                numeric_keys,
                minute_keys,
                row_ids,
                dictionary_string_ids,
                aggregate_raw_minute_u64_value,
            )?,
            (true, true) => self.update_numeric_minute_string_count_direct_slices(
                numeric_keys,
                minute_keys,
                row_ids,
                dictionary_string_ids,
                |bits| aggregate_prepared_minute_i64_value(bits.cast_signed()),
            )?,
            (true, false) => self.update_numeric_minute_string_count_direct_slices(
                numeric_keys,
                minute_keys,
                row_ids,
                dictionary_string_ids,
                |bits| aggregate_raw_minute_i64_value(bits.cast_signed()),
            )?,
        }
        Ok(true)
    }

    fn update_numeric_minute_string_count_direct_slices<MinuteFn>(
        &mut self,
        numeric_keys: AggregateDirectIntegerKeySlice<'_>,
        minute_keys: AggregateDirectIntegerKeySlice<'_>,
        row_ids: &[u32],
        dictionary_string_ids: &[u64],
        mut minute_for_bits: MinuteFn,
    ) -> Result<()>
    where
        MinuteFn: FnMut(u64) -> Result<u8>,
    {
        let rows = numeric_keys.len();
        let groups = self
            .numeric_minute_string_count_groups
            .get_or_insert_with(rustc_hash::FxHashMap::default);
        reserve_hash_map_capacity(groups, rows, "numeric-minute-string direct-slice aggregate")?;
        numeric_keys.for_each_pair(minute_keys, None, |row_index, pair| {
            let key = AggregateNumericMinuteStringKey::from_parts(
                AggregateIntegerKeyPart { bits: pair.first_bits, signed: pair.key_kinds & AggregateNumericPairKey::FIRST_SIGNED != 0 },
                minute_for_bits(pair.second_bits)?,
                aggregate_direct_utf8_dictionary_bound_id_for_code(
                    dictionary_string_ids,
                    row_ids[row_index],
                    "numeric-minute-string direct-slice string",
                )?,
            );
            let count = groups.entry(key).or_insert(0);
            *count = count.checked_add(1).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-minute-string direct-slice aggregate compact count overflowed u64"
                        .to_string(),
                )
            })?;
            Ok(())
        })?;
        self.count_star_direct_updates = true;
        self.numeric_minute_string_count_direct_updates = true;
        self.numeric_minute_string_direct_slice_updates = true;
        self.numeric_minute_string_direct_slice_update_rows = self
            .numeric_minute_string_direct_slice_update_rows
            .checked_add(usize_to_u64(rows)?)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-minute-string direct-slice aggregate update row count overflowed u64"
                        .to_string(),
                )
            })?;
        Ok(())
    }

    fn numeric_minute_string_group_roles_for_accessors(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Option<NumericMinuteStringGroupRoles> {
        if self.single_numeric_count_order_alias().is_err()
            || self.result_limit.is_none()
            || !self.request.having.is_empty()
            || !self
                .state_template
                .count_star_alias()
                .is_ok_and(|count_alias| {
                    self.request
                        .order_by
                        .first()
                        .is_some_and(|order| order.column == count_alias)
                })
            || self.group_key_indices.len() != 3
            || self.group_columns.len() != 3
            || !self.groups.is_empty()
            || !self.group_order.is_empty()
            || self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
        {
            return None;
        }
        let mut numeric_group_index = None;
        let mut minute_group_index = None;
        let mut minute_column_prepared = false;
        let mut string_group_index = None;
        for &group_index in &self.group_key_indices {
            let group_column = self.group_columns.get(group_index)?;
            if !group_column.extra_column_indices.is_empty() {
                return None;
            }
            let accessor = accessors.get(group_column.column_index)?;
            match group_column.transform {
                AggregateValueTransform::Identity
                    if aggregate_numeric_pair_key_accessor_admitted(accessor, row_indices)
                        && numeric_group_index.is_none() =>
                {
                    numeric_group_index = Some(group_index);
                }
                AggregateValueTransform::Identity
                    if aggregate_string_key_accessor_admitted(accessor, row_indices)
                        && string_group_index.is_none() =>
                {
                    string_group_index = Some(group_index);
                }
                AggregateValueTransform::ExtractMinute
                    if aggregate_minute_key_accessor_admitted(accessor, row_indices)
                        && minute_group_index.is_none() =>
                {
                    minute_group_index = Some(group_index);
                    minute_column_prepared = false;
                }
                AggregateValueTransform::Identity
                    if is_shardloom_extract_minute_derived_column(&group_column.source_column)
                        && aggregate_prepared_minute_key_accessor_admitted(
                            accessor,
                            row_indices,
                        )
                        && minute_group_index.is_none() =>
                {
                    minute_group_index = Some(group_index);
                    minute_column_prepared = true;
                }
                _ => return None,
            }
        }
        let numeric_group_index = numeric_group_index?;
        let minute_group_index = minute_group_index?;
        let string_group_index = string_group_index?;
        Some(NumericMinuteStringGroupRoles {
            numeric_group: numeric_group_index,
            numeric_column: self.group_columns.get(numeric_group_index)?.column_index,
            minute_group: minute_group_index,
            minute_column: self.group_columns.get(minute_group_index)?.column_index,
            minute_column_prepared,
            string_group: string_group_index,
            string_column: self.group_columns.get(string_group_index)?.column_index,
        })
    }

    pub(super) fn demote_numeric_minute_string_count_groups_to_generic(&mut self) -> Result<()> {
        let Some(groups) = self.numeric_minute_string_count_groups.take() else {
            return Ok(());
        };
        let roles = self.numeric_minute_string_group_roles.ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string aggregate roles were missing during generic demotion; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        for (key, count) in groups {
            let group_key = key.aggregate_group_key(roles);
            let group = self
                .groups
                .entry(group_key)
                .or_insert_with(|| GroupedAggregateState::new_compact_count_star(None));
            group.increment_count_star_by(count)?;
        }
        self.numeric_minute_string_group_roles = None;
        self.count_star_direct_updates = true;
        self.numeric_minute_string_count_direct_updates = false;
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn numeric_minute_string_count_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let groups = self
            .numeric_minute_string_count_groups
            .as_ref()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-minute-string aggregate state was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let roles = self.numeric_minute_string_group_roles.ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string aggregate roles were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let minute_signed = output
            .as_ref()
            .map(|output| output.integer_column_is_signed(roles.minute_group))
            .transpose()?
            .unwrap_or(false);
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-minute-string aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        let mut retained = Vec::<NumericMinuteStringAggregateOrderCandidate>::with_capacity(
            retained_cap.min(groups.len()),
        );
        let mut worst_retained_index = None;
        for (key, count) in groups {
            let candidate = NumericMinuteStringAggregateOrderCandidate {
                key: *key,
                count: *count,
            };
            if retained.len() < retained_cap {
                retained.push(candidate);
                if retained.len() == retained_cap {
                    worst_retained_index = numeric_minute_string_worst_retained_candidate_index(
                        &retained,
                        &self.string_interner,
                    );
                }
                continue;
            }
            if retained_cap == 0 {
                continue;
            }
            let worst_index = worst_retained_index
                .or_else(|| {
                    numeric_minute_string_worst_retained_candidate_index(
                        &retained,
                        &self.string_interner,
                    )
                })
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-minute-string aggregate retained candidate set was empty; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
            let worst_candidate = retained.get(worst_index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-minute-string aggregate retained candidate index was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            if compare_numeric_minute_string_candidates(
                &candidate,
                worst_candidate,
                &self.string_interner,
            ) == std::cmp::Ordering::Less
            {
                retained[worst_index] = candidate;
                worst_retained_index = numeric_minute_string_worst_retained_candidate_index(
                    &retained,
                    &self.string_interner,
                );
            }
        }
        retained.sort_by(|left, right| {
            compare_numeric_minute_string_candidates(left, right, &self.string_interner)
        });
        let _count_alias = self.state_template.count_star_alias()?;
        let selected = result_batch::window(&retained, self.request.offset, limit);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                if column == roles.numeric_group {
                    Ok(result_batch::Value::integer(
                        candidate.key.numeric_bits,
                        candidate.key.key_kinds & AggregateNumericMinuteStringKey::NUMERIC_SIGNED
                            != 0,
                    ))
                } else if column == roles.minute_group {
                    Ok(result_batch::Value::integer(
                        u64::from(candidate.key.minute()),
                        minute_signed,
                    ))
                } else if column == roles.string_group {
                    Ok(result_batch::Value::Text(
                        self.string_interner.value(candidate.key.string_id)?.into(),
                    ))
                } else if column == self.group_columns.len() {
                    Ok(result_batch::Value::UInt(candidate.count))
                } else {
                    Err(ShardLoomError::InvalidOperation(
                        "native numeric minute string result column is absent".into(),
                    ))
                }
            },
        )?;
        let functions = self.state_template.functions_summary();
        let row_count = rows.len();
        let estimated_group_key_storage_bytes = self.estimated_group_key_storage_bytes();
        let estimated_group_string_storage_bytes = self.estimated_group_string_storage_bytes();
        let payload = serde_json::json!({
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
            "distinct_state_strategy": "none",
            "group_output_strategy": "capillary_streaming_numeric_minute_string_count_topk",
            "topk_retention_strategy": "cached_worst_numeric_minute_string_retained_window",
            "numeric_minute_string_direct_slice_updates": self.numeric_minute_string_direct_slice_updates,
            "numeric_minute_string_direct_slice_update_rows": self.numeric_minute_string_direct_slice_update_rows,
            "candidate_groups": self.complete_key_partition_group_count.unwrap_or(groups.len()),
            "retained_candidate_groups": retained_cap.min(groups.len()),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "typed_numeric_minute_string_count_topk",
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained_cap.min(groups.len()),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_required_numeric_minute_string_exact_state",
            "spill_state": "not_spilled",
            "order_by": self
                .request
                .order_by
                .iter()
                .map(crate::VortexAggregateOrderExpr::summary)
                .collect::<Vec<_>>()
                .join(","),
            "offset": self.request.offset,
            "values": rows.values,
        });
        Ok((row_count, payload))
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn single_numeric_count_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let groups = self.single_numeric_count_groups.as_ref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        let large_retained_window =
            retained_cap > Self::grouped_count_star_streaming_topk_linear_retention_cap();
        let mut retained = if large_retained_window {
            let mut candidates = groups
                .iter()
                .map(|(key, count)| SingleNumericAggregateOrderCandidate {
                    key: *key,
                    count: *count,
                })
                .collect::<Vec<_>>();
            Self::capillary_select_single_numeric_candidates(&mut candidates, retained_cap);
            candidates
        } else {
            let mut retained = Vec::<SingleNumericAggregateOrderCandidate>::with_capacity(
                retained_cap.min(groups.len()),
            );
            for (key, count) in groups {
                let candidate = SingleNumericAggregateOrderCandidate {
                    key: *key,
                    count: *count,
                };
                if retained.len() < retained_cap {
                    retained.push(candidate);
                    continue;
                }
                if retained_cap == 0 {
                    continue;
                }
                let (worst_index, worst_candidate) = retained
                    .iter()
                    .enumerate()
                    .max_by(|(_, left), (_, right)| compare_single_numeric_candidates(left, right))
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex single-numeric aggregate retained candidate set was empty; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
                if compare_single_numeric_candidates(&candidate, worst_candidate)
                    == std::cmp::Ordering::Less
                {
                    retained[worst_index] = candidate;
                }
            }
            retained
        };
        retained.sort_by(compare_single_numeric_candidates);
        let group_name = self.group_columns.first().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex single-numeric aggregate group column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let count_alias = self.state_template.count_star_alias()?;
        let selected = result_batch::window(&retained, self.request.offset, limit);
        let rows = result_batch::Rows::from_fn(
            output,
            &[group_name.name.clone(), count_alias.to_owned()],
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                Ok(if column == 0 {
                    result_batch::Value::integer(candidate.key.bits, candidate.key.signed)
                } else {
                    result_batch::Value::UInt(candidate.count)
                })
            },
        )?;
        let functions = self.state_template.functions_summary();
        let row_count = rows.len();
        let estimated_group_key_storage_bytes = self.estimated_group_key_storage_bytes();
        let estimated_group_string_storage_bytes = self.estimated_group_string_storage_bytes();
        let payload = serde_json::json!({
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
            "distinct_state_strategy": "none",
            "group_output_strategy": if large_retained_window {
                "capillary_select_nth_single_numeric_count_topk"
            } else {
                "capillary_streaming_single_numeric_count_topk"
            },
            "candidate_groups": groups.len(),
            "retained_candidate_groups": retained_cap.min(groups.len()),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": if large_retained_window {
                "typed_single_numeric_count_select_nth_topk"
            } else {
                "typed_single_numeric_count_topk"
            },
            "topk_retention_strategy": if large_retained_window {
                "select_nth_single_numeric_retained_window"
            } else {
                "streaming_single_numeric_retained_window"
            },
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained_cap.min(groups.len()),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_required_single_numeric_exact_state",
            "spill_state": "not_spilled",
            "order_by": self
                .request
                .order_by
                .iter()
                .map(crate::VortexAggregateOrderExpr::summary)
                .collect::<Vec<_>>()
                .join(","),
            "offset": self.request.offset,
            "values": rows.values,
        });
        Ok((row_count, payload))
    }
}
