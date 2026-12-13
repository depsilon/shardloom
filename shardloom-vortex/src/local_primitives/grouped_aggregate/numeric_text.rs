//! Numeric and UTF-8 group admission, exact recount and candidate output.

use super::super::{
    AggregateDirectColumnAccessor, AggregateGroupKey, AggregateIntegerKeyPart,
    AggregateNumericUtf8InternedKey, AggregateNumericUtf8Key, AggregateValueTransform,
    GroupedAggregateStates, NumericUtf8GroupRoles, NumericUtf8TopKCandidate,
    NumericUtf8TopKHeavyHitterSketch, Result, ShardLoomError, SourceOrderNumericUtf8Candidate,
    SourceOrderNumericUtf8CandidateSlots, Utf8DictionaryValue,
    aggregate_direct_column_accessors_from_chunk, aggregate_direct_integer_key_part,
    aggregate_direct_integer_key_slice, aggregate_direct_utf8_dictionary_bound_id,
    aggregate_direct_utf8_dictionary_interner_ids, aggregate_distinct_integer_key_part,
    aggregate_distinct_utf8_interned_id, aggregate_utf8_dictionary_code_index,
    aggregate_utf8_dictionary_value_nulls_are_absent, compare_integer_key_bits,
    compare_numeric_utf8_topk_candidates, completed_result, for_each_aggregate_integer_key,
    json_object_insert_bool, json_object_insert_str, json_object_insert_u64,
    json_object_insert_usize, numeric_utf8_candidate_parts_by_dictionary_code,
    numeric_utf8_candidate_parts_by_utf8_id, numeric_utf8_topk_chunk_compaction_admitted,
    numeric_utf8_topk_chunk_counts, numeric_utf8_topk_exact_chunk_counts,
    numeric_utf8_topk_exact_dictionary_inputs, required_native_execution_ctx,
    reserve_hash_map_capacity, result_batch, source_order_numeric_utf8_direct_inputs, usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn enable_numeric_utf8_topk_heavy_hitter(&mut self) {
        self.numeric_utf8_topk_heavy_hitter_enabled = true;
    }

    pub(in crate::local_primitives) fn update_numeric_utf8_topk_heavy_hitter_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let Some(roles) = self.numeric_utf8_group_roles_for_accessors(accessors, row_indices)
        else {
            if self.numeric_utf8_topk_heavy_hitter_sketch.is_some() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K heavy-hitter route lost its direct accessor contract; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            return Ok(false);
        };
        if self
            .numeric_utf8_topk_group_roles
            .is_some_and(|existing| existing != roles)
        {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter route saw inconsistent group roles; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        self.numeric_utf8_topk_group_roles = Some(roles);
        let numeric_accessor = accessors.get(roles.numeric_column).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter numeric key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let utf8_accessor = accessors.get(roles.utf8_column).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter UTF-8 key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if numeric_accessor.len() != utf8_accessor.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter key columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let dictionary_string_ids =
            aggregate_direct_utf8_dictionary_interner_ids(utf8_accessor, &mut self.string_interner)?
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-UTF8 top-K heavy-hitter route requires dictionary-coded UTF-8 keys; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
        self.update_numeric_utf8_topk_heavy_hitter_sketch_from_accessors(
            numeric_accessor,
            utf8_accessor,
            &dictionary_string_ids,
        )?;
        self.count_star_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.numeric_utf8_topk_dictionary_code_reuse = true;
        self.numeric_utf8_topk_group_roles = Some(roles);
        Ok(true)
    }

    fn update_numeric_utf8_topk_heavy_hitter_sketch_from_accessors(
        &mut self,
        numeric_accessor: &AggregateDirectColumnAccessor,
        utf8_accessor: &AggregateDirectColumnAccessor,
        dictionary_string_ids: &[u64],
    ) -> Result<()> {
        if numeric_utf8_topk_chunk_compaction_admitted(
            numeric_accessor,
            utf8_accessor,
            dictionary_string_ids,
        )? {
            for (key, count) in numeric_utf8_topk_chunk_counts(
                numeric_accessor,
                utf8_accessor,
                dictionary_string_ids,
            )? {
                self.update_numeric_utf8_topk_weighted_key(key, count)?;
            }
            self.numeric_utf8_topk_chunk_compacted_updates = true;
            return Ok(());
        }
        for_each_aggregate_integer_key(
            numeric_accessor,
            None,
            "numeric-UTF8",
            |row_index, numeric| {
                let utf8_id = aggregate_direct_utf8_dictionary_bound_id(
                    utf8_accessor,
                    dictionary_string_ids,
                    row_index,
                )?;
                self.update_numeric_utf8_topk_weighted_key(
                    AggregateNumericUtf8InternedKey::new(numeric, utf8_id),
                    1,
                )
            },
        )
    }

    pub(in crate::local_primitives) fn update_numeric_utf8_topk_weighted_key(
        &mut self,
        key: AggregateNumericUtf8InternedKey,
        count: u64,
    ) -> Result<()> {
        {
            let capacity = self.numeric_utf8_topk_heavy_hitter_capacity();
            let exact_mirror_capacity = self.numeric_utf8_topk_exact_mirror_capacity();
            let sketch = self
                .numeric_utf8_topk_heavy_hitter_sketch
                .get_or_insert_with(|| {
                    NumericUtf8TopKHeavyHitterSketch::new_with_exact_mirror(
                        capacity,
                        exact_mirror_capacity,
                    )
                });
            sketch.update_weighted(key, count)?;
        }
        self.numeric_utf8_topk_total_weight = self
            .numeric_utf8_topk_total_weight
            .checked_add(count)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K heavy-hitter total count overflowed u64"
                        .to_string(),
                )
            })?;
        Ok(())
    }

    fn numeric_utf8_group_roles_for_accessors(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Option<NumericUtf8GroupRoles> {
        let Ok(count_alias) = self.state_template.count_star_alias() else {
            return None;
        };
        if !self.numeric_utf8_topk_heavy_hitter_enabled
            || row_indices.is_some()
            || self.result_limit.is_none()
            || !self.request.having.is_empty()
            || !matches!(
                self.request.order_by.as_slice(),
                [order] if order.descending && order.column == count_alias
            )
            || self.group_key_indices.len() != 2
            || self.group_columns.len() != 2
            || !self.groups.is_empty()
            || !self.group_order.is_empty()
            || self.single_numeric_count_groups.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.string_count_topk_heavy_hitter_sketch.is_some()
            || self.string_count_topk_exact_counts.is_some()
            || self.numeric_utf8_topk_candidate_keys.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            return None;
        }
        let mut numeric_group_index = None;
        let mut utf8_group_index = None;
        for &group_index in &self.group_key_indices {
            let group_column = self.group_columns.get(group_index)?;
            if !group_column.extra_column_indices.is_empty()
                || !matches!(group_column.transform, AggregateValueTransform::Identity)
            {
                return None;
            }
            let accessor = accessors.get(group_column.column_index)?;
            if accessor.is_direct_integer() && numeric_group_index.is_none() {
                numeric_group_index = Some(group_index);
            } else if matches!(
                accessor,
                AggregateDirectColumnAccessor::Utf8Dictionary { .. }
            ) && utf8_group_index.is_none()
            {
                utf8_group_index = Some(group_index);
            } else {
                return None;
            }
        }
        let numeric_group_index = numeric_group_index?;
        let utf8_group_index = utf8_group_index?;
        Some(NumericUtf8GroupRoles {
            numeric_group: numeric_group_index,
            numeric_column: self.group_columns.get(numeric_group_index)?.column_index,
            utf8_group: utf8_group_index,
            utf8_column: self.group_columns.get(utf8_group_index)?.column_index,
        })
    }

    pub(in crate::local_primitives) fn needs_numeric_utf8_topk_heavy_hitter_second_pass(
        &self,
    ) -> bool {
        self.numeric_utf8_topk_heavy_hitter_sketch.is_some()
            && self.numeric_utf8_topk_candidate_keys.is_none()
    }

    pub(in crate::local_primitives) fn promote_numeric_utf8_topk_exact_first_pass_if_possible(
        &mut self,
        _limit: Option<usize>,
    ) -> Result<bool> {
        let Some(sketch) = self.numeric_utf8_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(false);
        };
        if let Some(counts) = sketch.exact_counts_from_mirror()? {
            if counts.is_empty() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K heavy-hitter exact mirror produced no candidates; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            self.numeric_utf8_topk_candidate_keys = Some(counts.keys().copied().collect());
            self.numeric_utf8_topk_candidate_parts_by_utf8_id = None;
            self.numeric_utf8_topk_exact_counts = Some(counts);
            self.numeric_utf8_topk_first_pass_exact_counts = true;
            self.numeric_utf8_topk_exact_counts_source = Some("first_pass_bounded_exact_mirror");
            return Ok(true);
        }
        if let Some(counts) = sketch.exact_counts_if_no_eviction()? {
            if counts.is_empty() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K heavy-hitter first pass produced no exact candidates; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            self.numeric_utf8_topk_candidate_keys = Some(counts.keys().copied().collect());
            self.numeric_utf8_topk_candidate_parts_by_utf8_id = None;
            self.numeric_utf8_topk_exact_counts = Some(counts);
            self.numeric_utf8_topk_first_pass_exact_counts = true;
            self.numeric_utf8_topk_exact_counts_source = Some("first_pass_no_eviction");
            return Ok(true);
        }
        Ok(false)
    }

    pub(in crate::local_primitives) fn prepare_numeric_utf8_topk_heavy_hitter_second_pass(
        &mut self,
    ) -> Result<()> {
        let Some(sketch) = self.numeric_utf8_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(());
        };
        let candidates = sketch.candidate_keys();
        if candidates.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter route produced no candidates; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let candidate_parts_by_utf8_id = numeric_utf8_candidate_parts_by_utf8_id(&candidates)?;
        let mut exact_counts = rustc_hash::FxHashMap::default();
        reserve_hash_map_capacity(
            &mut exact_counts,
            candidates.len(),
            "numeric-UTF8 top-K exact counts",
        )?;
        self.numeric_utf8_topk_candidate_keys = Some(candidates);
        self.numeric_utf8_topk_candidate_parts_by_utf8_id = Some(candidate_parts_by_utf8_id);
        self.numeric_utf8_topk_exact_counts = Some(exact_counts);
        self.numeric_utf8_topk_exact_counts_source = Some("candidate_recount_second_pass");
        Ok(())
    }

    pub(in crate::local_primitives) fn update_numeric_utf8_topk_heavy_hitter_exact_from_chunk(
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
        self.update_numeric_utf8_topk_heavy_hitter_exact_from_accessors(&accessors)
    }

    pub(in crate::local_primitives) fn update_numeric_utf8_topk_heavy_hitter_exact_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
    ) -> Result<bool> {
        let Some(candidates) = self.numeric_utf8_topk_candidate_keys.as_ref() else {
            return Ok(false);
        };
        let candidate_count = candidates.len();
        let roles = self.numeric_utf8_topk_group_roles.ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter second-pass group roles were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let numeric_accessor = accessors.get(roles.numeric_column).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter second-pass numeric key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let utf8_accessor = accessors.get(roles.utf8_column).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter second-pass UTF-8 key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let Some((row_ids, values)) =
            numeric_utf8_topk_exact_dictionary_inputs(numeric_accessor, utf8_accessor)?
        else {
            return Ok(false);
        };
        let chunk_counts = {
            let candidate_parts_by_utf8_id = self
                .numeric_utf8_topk_candidate_parts_by_utf8_id
                .as_ref()
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-UTF8 top-K heavy-hitter second-pass candidate string-id partitions were missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
            let candidate_numeric_by_code = numeric_utf8_candidate_parts_by_dictionary_code(
                values,
                &self.string_interner,
                candidate_parts_by_utf8_id,
            );
            if candidate_numeric_by_code.iter().any(Option::is_some) {
                Some(numeric_utf8_topk_exact_chunk_counts(
                    numeric_accessor,
                    row_ids,
                    &candidate_numeric_by_code,
                )?)
            } else {
                None
            }
        };
        self.numeric_utf8_topk_candidate_code_prefilter = true;
        self.numeric_utf8_topk_candidate_utf8_id_partition_reuse = true;
        let Some(chunk_counts) = chunk_counts else {
            self.mark_numeric_utf8_topk_candidate_free_chunk(numeric_accessor.len())?;
            return Ok(true);
        };
        let exact_counts = self.numeric_utf8_topk_exact_counts.as_mut().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter exact count state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        reserve_hash_map_capacity(
            exact_counts,
            candidate_count,
            "numeric-UTF8 top-K exact counts",
        )?;
        for (key, chunk_count) in chunk_counts {
            let count = exact_counts.entry(key).or_insert(0);
            *count = count.checked_add(chunk_count).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K heavy-hitter exact count overflowed u64"
                        .to_string(),
                )
            })?;
        }
        self.numeric_utf8_topk_chunk_compacted_updates = true;
        Ok(true)
    }

    fn mark_numeric_utf8_topk_candidate_free_chunk(&mut self, skipped_rows: usize) -> Result<()> {
        self.numeric_utf8_topk_candidate_free_chunks_skipped = self
            .numeric_utf8_topk_candidate_free_chunks_skipped
            .checked_add(1)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K candidate-free chunk count overflowed u64"
                        .to_string(),
                )
            })?;
        self.numeric_utf8_topk_candidate_free_rows_skipped = self
            .numeric_utf8_topk_candidate_free_rows_skipped
            .checked_add(usize_to_u64(skipped_rows)?)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-UTF8 top-K candidate-free row count overflowed u64"
                        .to_string(),
                )
            })?;
        Ok(())
    }

    pub(in crate::local_primitives) fn numeric_utf8_topk_exact_proved(
        &self,
        limit: Option<usize>,
    ) -> Result<bool> {
        let Some(limit) = limit else {
            return Ok(false);
        };
        let Some(counts) = self.numeric_utf8_topk_exact_counts.as_ref() else {
            return Ok(false);
        };
        let Some(sketch) = self.numeric_utf8_topk_heavy_hitter_sketch.as_ref() else {
            return Ok(false);
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        if retained_cap == 0 || counts.len() < retained_cap {
            return Ok(false);
        }
        let roles = self.numeric_utf8_topk_group_roles.ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter group roles were missing before exact proof; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let mut retained = self.numeric_utf8_topk_candidates(counts, retained_cap, roles)?;
        self.sort_numeric_utf8_topk_candidates(&mut retained, roles);
        let minimum_retained = retained
            .get(retained_cap.saturating_sub(1))
            .map_or(0, |candidate| candidate.count);
        let threshold = self.numeric_utf8_topk_heavy_hitter_threshold(sketch)?;
        Ok(minimum_retained > threshold)
    }

    fn numeric_utf8_topk_heavy_hitter_threshold(
        &self,
        sketch: &NumericUtf8TopKHeavyHitterSketch,
    ) -> Result<u64> {
        let denominator = u64::try_from(sketch.capacity().saturating_add(1)).map_err(|error| {
            ShardLoomError::InvalidOperation(format!(
                "local Vortex numeric-UTF8 top-K heavy-hitter capacity exceeded u64: {error}; no fallback execution was attempted"
            ))
        })?;
        if denominator == 0 {
            return Ok(u64::MAX);
        }
        Ok(self.numeric_utf8_topk_total_weight / denominator)
    }

    pub(in crate::local_primitives) const fn numeric_utf8_topk_heavy_hitter_capacity(
        &self,
    ) -> usize {
        self.resource_envelope
            .numeric_utf8_topk_heavy_hitter_capacity
    }

    pub(in crate::local_primitives) fn numeric_utf8_topk_exact_mirror_capacity(&self) -> usize {
        self.numeric_utf8_topk_heavy_hitter_capacity()
            .saturating_mul(32)
            .min(self.resource_envelope.group_state_soft_item_budget)
    }

    pub(in crate::local_primitives) fn update_source_order_numeric_utf8_count_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        let Some(roles) =
            self.source_order_numeric_utf8_group_roles_for_accessors(accessors, row_indices)
        else {
            return Ok(false);
        };
        if !self.source_order_numeric_utf8_existing_groups_admitted(roles)? {
            return Ok(false);
        }
        let Some((numeric_accessor, row_ids, dictionary_values)) =
            source_order_numeric_utf8_direct_inputs(accessors, roles)?
        else {
            return Ok(false);
        };
        let mut row_index = 0usize;
        while row_index < numeric_accessor.len() && !self.source_order_group_admission_closed() {
            self.update_count_star_direct_row(accessors, row_index)?;
            row_index = row_index.checked_add(1).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex source-order numeric-UTF8 aggregate row index overflowed"
                        .to_string(),
                )
            })?;
        }
        if !self.source_order_group_admission_closed() {
            self.count_star_direct_updates = true;
            return Ok(true);
        }
        self.update_source_order_numeric_utf8_candidate_counts(
            numeric_accessor,
            row_ids,
            dictionary_values,
            roles,
            row_index,
        )?;
        self.count_star_direct_updates = true;
        self.chunk_dictionary_direct_updates = true;
        self.source_order_numeric_utf8_dictionary_direct_updates = true;
        self.source_order_limited_group_admission = true;
        Ok(true)
    }

    fn update_source_order_numeric_utf8_candidate_counts(
        &mut self,
        numeric_accessor: &AggregateDirectColumnAccessor,
        row_ids: &[u32],
        dictionary_values: &[Utf8DictionaryValue],
        roles: NumericUtf8GroupRoles,
        start_row: usize,
    ) -> Result<()> {
        let Some(candidate_slots) =
            self.source_order_numeric_utf8_candidate_slots(dictionary_values, roles)?
        else {
            return Ok(());
        };
        let mut chunk_counts = vec![0_u64; self.group_order.len()];
        let numeric_keys = aggregate_direct_integer_key_slice(numeric_accessor);
        for row_index in start_row..numeric_accessor.len() {
            let code_index = aggregate_utf8_dictionary_code_index(row_ids, row_index)?;
            let Some(&candidate_index) = candidate_slots.by_code.get(code_index) else {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex source-order numeric-UTF8 aggregate dictionary code was out of bounds; no fallback execution was attempted"
                        .to_string(),
                ));
            };
            if candidate_index == usize::MAX {
                continue;
            }
            let candidates = &candidate_slots.by_string[candidate_index];
            let numeric = numeric_keys.map_or_else(
                || {
                    aggregate_direct_integer_key_part(
                        numeric_accessor,
                        row_index,
                        "source-order numeric-UTF8",
                    )
                },
                |keys| keys.key_part(row_index, "source-order numeric-UTF8"),
            )?;
            for candidate in candidates {
                if candidate.numeric_bits == numeric.bits
                    && candidate.numeric_signed == numeric.signed
                {
                    let count = chunk_counts.get_mut(candidate.group_order_index).ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex source-order numeric-UTF8 aggregate candidate group index was missing; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
                    *count = count.checked_add(1).ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex source-order numeric-UTF8 aggregate compact count overflowed u64"
                                .to_string(),
                        )
                    })?;
                    break;
                }
            }
        }
        for (group_order_index, count) in chunk_counts.into_iter().enumerate() {
            if count == 0 {
                continue;
            }
            let key = self
                .group_order
                .get(group_order_index)
                .cloned()
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex source-order numeric-UTF8 aggregate retained key was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
            let group = self.groups.get_mut(&key).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex source-order numeric-UTF8 aggregate retained group was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            group.increment_count_star_by(count)?;
        }
        Ok(())
    }

    pub(in crate::local_primitives) fn source_order_numeric_utf8_group_roles_for_accessors(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Option<NumericUtf8GroupRoles> {
        if row_indices.is_some()
            || self.source_order_group_admission_limit().is_none()
            || !self.request.order_by.is_empty()
            || !self.request.having.is_empty()
            || self.group_key_indices.len() != 2
            || self.group_columns.len() != 2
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
            || self.numeric_utf8_topk_candidate_keys.is_some()
            || self.numeric_utf8_topk_exact_counts.is_some()
        {
            return None;
        }
        let mut numeric_group_index = None;
        let mut utf8_group_index = None;
        for &group_index in &self.group_key_indices {
            let group_column = self.group_columns.get(group_index)?;
            if !group_column.extra_column_indices.is_empty()
                || !matches!(group_column.transform, AggregateValueTransform::Identity)
            {
                return None;
            }
            let accessor = accessors.get(group_column.column_index)?;
            if accessor.is_direct_integer() && numeric_group_index.is_none() {
                numeric_group_index = Some(group_index);
            } else if let AggregateDirectColumnAccessor::Utf8Dictionary {
                value_nulls,
                row_nulls,
                ..
            } = accessor
            {
                if !aggregate_utf8_dictionary_value_nulls_are_absent(
                    value_nulls.as_deref(),
                    row_nulls.as_deref(),
                ) {
                    return None;
                }
                if utf8_group_index.is_none() {
                    utf8_group_index = Some(group_index);
                } else {
                    return None;
                }
            } else {
                return None;
            }
        }
        let numeric_group_index = numeric_group_index?;
        let utf8_group_index = utf8_group_index?;
        Some(NumericUtf8GroupRoles {
            numeric_group: numeric_group_index,
            numeric_column: self.group_columns.get(numeric_group_index)?.column_index,
            utf8_group: utf8_group_index,
            utf8_column: self.group_columns.get(utf8_group_index)?.column_index,
        })
    }

    fn source_order_numeric_utf8_existing_groups_admitted(
        &self,
        roles: NumericUtf8GroupRoles,
    ) -> Result<bool> {
        self.group_order
            .iter()
            .map(|key| self.source_order_numeric_utf8_key_parts(key, roles))
            .try_fold(true, |admitted, key_parts| {
                key_parts.map(|key_parts| admitted && key_parts.is_some())
            })
    }

    pub(in crate::local_primitives) fn source_order_numeric_utf8_candidate_slots(
        &self,
        dictionary_values: &[Utf8DictionaryValue],
        roles: NumericUtf8GroupRoles,
    ) -> Result<Option<SourceOrderNumericUtf8CandidateSlots>> {
        let mut candidates_by_string_id = rustc_hash::FxHashMap::<u64, usize>::default();
        let mut by_string = Vec::<Vec<SourceOrderNumericUtf8Candidate>>::new();
        for key in &self.group_order {
            let Some((_, utf8_id)) = self.source_order_numeric_utf8_key_parts(key, roles)? else {
                return Ok(None);
            };
            candidates_by_string_id.insert(utf8_id, usize::MAX);
        }
        let mut by_code = vec![usize::MAX; dictionary_values.len()];
        for (code_index, value) in dictionary_values.iter().enumerate() {
            if let Some(utf8_id) = self.string_interner.id(value.as_ref())
                && let Some(candidate_index) = candidates_by_string_id.get_mut(&utf8_id)
            {
                if *candidate_index == usize::MAX {
                    *candidate_index = by_string.len();
                    by_string.push(Vec::new());
                }
                by_code[code_index] = *candidate_index;
            }
        }
        // Only matched strings retain candidate payloads during row counting.
        // A small next-chunk dictionary must not pin all previously selected groups.
        for (group_order_index, key) in self.group_order.iter().enumerate() {
            let Some((numeric, utf8_id)) = self.source_order_numeric_utf8_key_parts(key, roles)?
            else {
                return Ok(None);
            };
            if let Some(&candidate_index) = candidates_by_string_id.get(&utf8_id)
                && candidate_index != usize::MAX
            {
                by_string[candidate_index].push(SourceOrderNumericUtf8Candidate {
                    numeric_bits: numeric.bits,
                    numeric_signed: numeric.signed,
                    group_order_index,
                });
            }
        }
        Ok(Some(SourceOrderNumericUtf8CandidateSlots {
            by_code,
            by_string,
        }))
    }

    pub(in crate::local_primitives) fn source_order_numeric_utf8_key_parts(
        &self,
        key: &AggregateGroupKey,
        roles: NumericUtf8GroupRoles,
    ) -> Result<Option<(AggregateIntegerKeyPart, u64)>> {
        let numeric_position = self
            .key_position_for_group_index(roles.numeric_group)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex source-order numeric-UTF8 aggregate numeric key position was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let utf8_position = self
            .key_position_for_group_index(roles.utf8_group)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex source-order numeric-UTF8 aggregate UTF-8 key position was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let numeric = key
            .get(numeric_position)
            .and_then(aggregate_distinct_integer_key_part);
        let utf8_id = key
            .get(utf8_position)
            .and_then(|value| aggregate_distinct_utf8_interned_id(value, &self.string_interner));
        Ok(numeric.zip(utf8_id))
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn numeric_utf8_topk_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let counts = self.numeric_utf8_topk_exact_counts.as_ref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter exact counts were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let roles = self.numeric_utf8_topk_group_roles.ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-UTF8 top-K heavy-hitter group roles were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let retained_cap = self.request.offset.saturating_add(limit);
        let mut retained = self.numeric_utf8_topk_candidates(counts, retained_cap, roles)?;
        self.sort_numeric_utf8_topk_candidates(&mut retained, roles);
        let available = retained.len().saturating_sub(self.request.offset);
        let row_count = available.min(limit);
        let _count_alias = self.state_template.count_star_alias()?;
        let selected = result_batch::window(&retained, self.request.offset, row_count);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                if column == roles.numeric_group {
                    Ok(result_batch::Value::integer(
                        candidate.key.numeric_bits,
                        candidate.key.numeric_signed,
                    ))
                } else if column == roles.utf8_group {
                    Ok(result_batch::Value::Text(
                        candidate.key.utf8.as_ref().into(),
                    ))
                } else if column == self.group_columns.len() {
                    Ok(result_batch::Value::UInt(candidate.count))
                } else {
                    Err(ShardLoomError::InvalidOperation(
                        "native numeric UTF8 result column is absent".into(),
                    ))
                }
            },
        )?;
        let threshold = self
            .numeric_utf8_topk_heavy_hitter_sketch
            .as_ref()
            .map(|sketch| self.numeric_utf8_topk_heavy_hitter_threshold(sketch))
            .transpose()?
            .unwrap_or(0);
        let functions = self.state_template.functions_summary();
        let group_output_strategy = if self.numeric_utf8_topk_first_pass_exact_counts {
            "proofbound_heavy_hitter_numeric_utf8_count_topk_first_pass_exact"
        } else {
            "proofbound_heavy_hitter_numeric_utf8_count_topk_late_recount"
        };
        let uniqueness_proof_status = if self.numeric_utf8_topk_first_pass_exact_counts {
            match self.numeric_utf8_topk_exact_counts_source {
                Some("complete_key_partition_topk") => {
                    "complete_numeric_utf8_key_partition_all_contributions_before_selection"
                }
                Some("first_pass_bounded_exact_mirror") => {
                    "proofbound_numeric_utf8_heavy_hitter_exact_first_pass_bounded_mirror"
                }
                Some("first_pass_retained_boundary_proof") => {
                    "proofbound_numeric_utf8_heavy_hitter_exact_first_pass_retained_boundary"
                }
                _ => "proofbound_numeric_utf8_heavy_hitter_exact_first_pass_no_eviction",
            }
        } else {
            "proofbound_numeric_utf8_heavy_hitter_exact_topk"
        };
        let exact_counts_source = self
            .numeric_utf8_topk_exact_counts_source
            .unwrap_or("candidate_recount_second_pass");
        let exact_mirror_disabled = self
            .numeric_utf8_topk_heavy_hitter_sketch
            .as_ref()
            .is_some_and(NumericUtf8TopKHeavyHitterSketch::exact_mirror_disabled);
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
            "distinct_state_strategy": "none",
            "group_output_strategy": group_output_strategy,
            "candidate_groups": counts.len(),
            "retained_candidate_groups": retained_cap.min(counts.len()),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "proofbound_count_desc_declared_group_key_order",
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
            "numeric_utf8_topk_heavy_hitter_candidate_groups": counts.len(),
            "numeric_utf8_topk_heavy_hitter_capacity": self.numeric_utf8_topk_heavy_hitter_capacity(),
            "numeric_utf8_topk_heavy_hitter_threshold": threshold,
            "values": rows.values,
        });
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_heavy_hitter_second_pass",
            !self.numeric_utf8_topk_first_pass_exact_counts,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_heavy_hitter_exact_proof",
            true,
        )?;
        json_object_insert_str(
            &mut payload,
            "numeric_utf8_topk_heavy_hitter_exact_counts_source",
            exact_counts_source,
        )?;
        json_object_insert_usize(
            &mut payload,
            "numeric_utf8_topk_exact_mirror_capacity",
            self.numeric_utf8_topk_exact_mirror_capacity(),
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_exact_mirror_used",
            exact_counts_source == "first_pass_bounded_exact_mirror",
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_exact_mirror_disabled",
            exact_mirror_disabled,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_dictionary_code_reuse",
            self.numeric_utf8_topk_dictionary_code_reuse,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_chunk_compacted_updates",
            self.numeric_utf8_topk_chunk_compacted_updates,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_candidate_id_prefilter",
            true,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_candidate_code_prefilter",
            self.numeric_utf8_topk_candidate_code_prefilter,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_utf8_topk_candidate_utf8_id_partition_reuse",
            self.numeric_utf8_topk_candidate_utf8_id_partition_reuse,
        )?;
        json_object_insert_usize(
            &mut payload,
            "numeric_utf8_topk_candidate_utf8_id_partitions",
            self.numeric_utf8_topk_candidate_parts_by_utf8_id
                .as_ref()
                .map_or(0, rustc_hash::FxHashMap::len),
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_utf8_topk_candidate_free_chunks_skipped",
            self.numeric_utf8_topk_candidate_free_chunks_skipped,
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_utf8_topk_candidate_free_rows_skipped",
            self.numeric_utf8_topk_candidate_free_rows_skipped,
        )?;
        json_object_insert_str(
            &mut payload,
            "numeric_utf8_topk_exact_count_key_storage",
            "interned_numeric_utf8_id",
        )?;
        json_object_insert_str(
            &mut payload,
            "numeric_utf8_topk_candidate_clone_strategy",
            "clone_only_surviving_retained_candidates",
        )?;
        Ok((row_count, payload))
    }

    #[allow(clippy::unused_self)]
    fn numeric_utf8_topk_candidates(
        &self,
        counts: &rustc_hash::FxHashMap<AggregateNumericUtf8InternedKey, u64>,
        retained_cap: usize,
        roles: NumericUtf8GroupRoles,
    ) -> Result<Vec<NumericUtf8TopKCandidate>> {
        if retained_cap == 0 {
            return Ok(Vec::new());
        }
        let mut retained =
            Vec::<NumericUtf8TopKCandidate>::with_capacity(retained_cap.min(counts.len()));
        for (key, count) in counts {
            if retained.len() < retained_cap {
                retained.push(self.numeric_utf8_topk_candidate(key, *count)?);
                continue;
            }
            if let Some((worst_index, worst_candidate)) =
                retained.iter().enumerate().max_by(|(_, left), (_, right)| {
                    compare_numeric_utf8_topk_candidates(left, right, roles)
                })
                && self.compare_numeric_utf8_interned_key_to_topk_candidate(
                    key,
                    *count,
                    worst_candidate,
                    roles,
                )? == std::cmp::Ordering::Less
            {
                retained[worst_index] = self.numeric_utf8_topk_candidate(key, *count)?;
            }
        }
        Ok(retained)
    }

    fn numeric_utf8_topk_candidate(
        &self,
        key: &AggregateNumericUtf8InternedKey,
        count: u64,
    ) -> Result<NumericUtf8TopKCandidate> {
        Ok(NumericUtf8TopKCandidate {
            key: AggregateNumericUtf8Key {
                numeric_bits: key.numeric_bits,
                numeric_signed: key.numeric_signed,
                utf8: self.string_interner.value_arc(key.utf8_id)?,
            },
            count,
        })
    }

    fn compare_numeric_utf8_interned_key_to_topk_candidate(
        &self,
        left_key: &AggregateNumericUtf8InternedKey,
        left_count: u64,
        right: &NumericUtf8TopKCandidate,
        roles: NumericUtf8GroupRoles,
    ) -> Result<std::cmp::Ordering> {
        let count_order = left_count.cmp(&right.count).reverse();
        if count_order != std::cmp::Ordering::Equal {
            return Ok(count_order);
        }
        let numeric_order = || {
            compare_integer_key_bits(
                left_key.numeric_bits,
                left_key.numeric_signed,
                right.key.numeric_bits,
                right.key.numeric_signed,
            )
        };
        let left_utf8 = self.string_interner.value(left_key.utf8_id)?;
        let utf8_order = || left_utf8.cmp(right.key.utf8.as_ref());
        Ok(if roles.numeric_group < roles.utf8_group {
            numeric_order().then_with(utf8_order)
        } else {
            utf8_order().then_with(numeric_order)
        })
    }

    #[allow(clippy::unused_self)]
    fn sort_numeric_utf8_topk_candidates(
        &self,
        retained: &mut [NumericUtf8TopKCandidate],
        roles: NumericUtf8GroupRoles,
    ) {
        retained.sort_by(|left, right| compare_numeric_utf8_topk_candidates(left, right, roles));
    }
}
