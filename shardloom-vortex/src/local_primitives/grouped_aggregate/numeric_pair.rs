//! Select numeric-pair groups and update their measures only when required.

use super::super::{
    AggregateDirectColumnAccessor, AggregateNumericPairKey, AggregateValueTransform,
    GroupedAggregateState, GroupedAggregateStates, NumericPairAggregateOrderCandidate,
    NumericPairCompactMeasurePlan, NumericPairCompactMeasures, NumericPairNearUniqueCountDirectory,
    PredicateExpr, Result, ShardLoomError, SimpleAggregateFunction,
    aggregate_direct_column_accessors_from_chunk, aggregate_numeric_pair_direct_key_slices,
    aggregate_numeric_pair_key_accessor_admitted, compare_numeric_pair_candidates,
    completed_result, integer_key_stat_value, json_object_insert_bool, json_object_insert_u64,
    numeric_pair_add_count, numeric_pair_chunk_compaction_admitted, numeric_pair_chunk_counts,
    numeric_pair_near_unique_directory_admitted, numeric_pair_worst_retained_candidate_index,
    required_native_execution_ctx, reserve_hash_map_capacity, result_batch, usize_to_u64,
};

impl GroupedAggregateStates<'_> {
    #[allow(clippy::too_many_lines)]
    pub(in crate::local_primitives) fn update_numeric_pair_late_measure_count_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if !self.admits_numeric_pair_late_measure_count_updates(accessors, row_indices) {
            if self.numeric_pair_late_measure_count_groups.is_some() {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex numeric-pair late-measure route lost its direct count-pass accessor contract; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            return Ok(false);
        }
        let first_group_index = self.group_key_indices[0];
        let second_group_index = self.group_key_indices[1];
        let first_column_index = self.group_columns[first_group_index].column_index;
        let second_column_index = self.group_columns[second_group_index].column_index;
        let first_accessor = accessors.get(first_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure first key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let second_accessor = accessors.get(second_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure second key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if second_accessor.len() != first_accessor.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure key columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        if let Some((first_keys, second_keys)) =
            aggregate_numeric_pair_direct_key_slices(first_accessor, second_accessor)
        {
            if self
                .numeric_pair_late_measure_near_unique_directory
                .is_some()
                || (self.numeric_pair_late_measure_count_groups.is_none()
                    && numeric_pair_near_unique_directory_admitted(
                        first_keys,
                        second_keys,
                        self.result_limit,
                        self.request.offset,
                    )?)
            {
                let (rows_seen, seen_keys, duplicate_keys) = {
                    let directory = self
                        .numeric_pair_late_measure_near_unique_directory
                        .get_or_insert_with(NumericPairNearUniqueCountDirectory::new);
                    directory.update_slices(first_keys, second_keys)?;
                    (
                        directory.rows_seen,
                        usize_to_u64(directory.candidate_group_count())?,
                        usize_to_u64(directory.duplicate_key_count())?,
                    )
                };
                self.numeric_pair_late_measure_near_unique_directory_updates = true;
                self.numeric_pair_late_measure_near_unique_rows = rows_seen;
                self.numeric_pair_late_measure_near_unique_seen_keys = seen_keys;
                self.numeric_pair_late_measure_near_unique_duplicate_keys = duplicate_keys;
            } else if numeric_pair_chunk_compaction_admitted(first_keys, second_keys)? {
                let groups = self
                    .numeric_pair_late_measure_count_groups
                    .get_or_insert_with(rustc_hash::FxHashMap::default);
                let chunk_counts = numeric_pair_chunk_counts(first_keys, second_keys)?;
                reserve_hash_map_capacity(
                    groups,
                    chunk_counts.len(),
                    "numeric-pair late-measure compacted count-pass aggregate",
                )?;
                self.numeric_pair_chunk_compacted_input_rows = self
                    .numeric_pair_chunk_compacted_input_rows
                    .checked_add(usize_to_u64(first_keys.len())?)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex numeric-pair compacted input row count overflowed u64"
                                .to_string(),
                        )
                    })?;
                self.numeric_pair_chunk_compacted_unique_keys = self
                    .numeric_pair_chunk_compacted_unique_keys
                    .checked_add(usize_to_u64(chunk_counts.len())?)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex numeric-pair compacted unique key count overflowed u64"
                                .to_string(),
                        )
                    })?;
                for (key, weight) in chunk_counts {
                    numeric_pair_add_count(groups, key, weight)?;
                }
                self.numeric_pair_chunk_compacted_updates = true;
            } else {
                let groups = self
                    .numeric_pair_late_measure_count_groups
                    .get_or_insert_with(rustc_hash::FxHashMap::default);
                reserve_hash_map_capacity(
                    groups,
                    first_accessor.len(),
                    "numeric-pair late-measure count-pass aggregate",
                )?;
                first_keys.for_each_pair(second_keys, None, |_, key| {
                    numeric_pair_add_count(groups, key, 1)
                })?;
            }
            self.numeric_pair_direct_key_slice_updates = true;
        } else {
            if self
                .numeric_pair_late_measure_near_unique_directory
                .is_some()
            {
                return Err(ShardLoomError::InvalidOperation(
                    "local Vortex numeric-pair near-unique count directory lost its direct-slice accessor contract; no fallback execution was attempted"
                        .to_string(),
                ));
            }
            let groups = self
                .numeric_pair_late_measure_count_groups
                .get_or_insert_with(rustc_hash::FxHashMap::default);
            reserve_hash_map_capacity(
                groups,
                first_accessor.len(),
                "numeric-pair late-measure count-pass aggregate",
            )?;
            for row_index in 0..first_accessor.len() {
                let key = AggregateNumericPairKey::from_accessors(
                    first_accessor,
                    second_accessor,
                    row_index,
                )?;
                numeric_pair_add_count(groups, key, 1)?;
            }
        }
        self.compact_measure_direct_updates = true;
        self.numeric_pair_late_measure_direct_updates = true;
        Ok(true)
    }

    fn admits_numeric_pair_late_measure_count_updates(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> bool {
        if !self.numeric_pair_late_measure_enabled
            || row_indices.is_some()
            || self.numeric_pair_late_measure_retained_keys.is_some()
            || self.numeric_pair_compact_groups.is_some()
            || self.numeric_minute_string_count_groups.is_some()
            || self.single_numeric_count_groups.is_some()
            || !self.groups.is_empty()
            || !self.group_order.is_empty()
        {
            return false;
        }
        if self.numeric_pair_count_order_alias().is_err() {
            return false;
        }
        let Some(specs) = self.compact_measure_specs.as_ref() else {
            return false;
        };
        if specs
            .iter()
            .any(|spec| !matches!(spec.value_transform, AggregateValueTransform::Identity))
            || !specs.iter().any(|spec| {
                matches!(
                    spec.function,
                    SimpleAggregateFunction::Sum | SimpleAggregateFunction::Avg
                )
            })
        {
            return false;
        }
        self.group_key_indices.len() == 2
            && self.group_columns.len() == 2
            && self.group_key_indices.iter().all(|group_index| {
                self.group_columns.get(*group_index).is_some_and(|column| {
                    column.extra_column_indices.is_empty()
                        && matches!(column.transform, AggregateValueTransform::Identity)
                        && accessors.get(column.column_index).is_some_and(|accessor| {
                            aggregate_numeric_pair_key_accessor_admitted(accessor, row_indices)
                        })
                })
            })
    }

    pub(in crate::local_primitives) fn prepare_numeric_pair_late_measure_second_pass(
        &mut self,
        limit: Option<usize>,
    ) -> Result<()> {
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure route requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        let (candidate_group_count, mut retained) = if let Some(selection) =
            self.numeric_pair_partition_selection.take()
        {
            self.numeric_pair_partition_selection_lease = Some(selection.lease);
            (selection.groups, selection.retained)
        } else if let Some(counts) = self.numeric_pair_late_measure_count_groups.as_ref() {
            (
                counts.len(),
                Self::numeric_pair_late_measure_retained_candidates_from_counts(
                    counts,
                    retained_cap,
                )?,
            )
        } else if let Some(directory) = self.numeric_pair_late_measure_near_unique_directory.take()
        {
            let candidate_group_count = directory.candidate_group_count();
            self.numeric_pair_late_measure_near_unique_seen_keys =
                usize_to_u64(candidate_group_count)?;
            self.numeric_pair_late_measure_near_unique_duplicate_keys =
                usize_to_u64(directory.duplicate_key_count())?;
            (
                candidate_group_count,
                directory.into_retained_candidates(retained_cap)?,
            )
        } else {
            return Ok(());
        };
        retained.sort_by(compare_numeric_pair_candidates);
        let retained_keys = retained
            .iter()
            .map(|candidate| candidate.key)
            .collect::<rustc_hash::FxHashSet<_>>();
        self.numeric_pair_late_measure_retained_keys = Some(retained_keys);
        self.numeric_pair_late_measure_retained_candidates = Some(retained);
        self.numeric_pair_late_measure_candidate_group_count = Some(candidate_group_count);
        self.numeric_pair_late_measure_count_groups = None;
        self.numeric_pair_compact_groups = Some(rustc_hash::FxHashMap::default());
        Ok(())
    }

    fn numeric_pair_late_measure_retained_candidates_from_counts(
        counts: &rustc_hash::FxHashMap<AggregateNumericPairKey, u64>,
        retained_cap: usize,
    ) -> Result<Vec<NumericPairAggregateOrderCandidate>> {
        let large_retained_window =
            retained_cap > Self::grouped_count_star_streaming_topk_linear_retention_cap();
        if large_retained_window {
            let mut candidates = counts
                .iter()
                .map(|(key, count)| NumericPairAggregateOrderCandidate {
                    key: *key,
                    count: *count,
                })
                .collect::<Vec<_>>();
            Self::capillary_select_numeric_pair_candidates(&mut candidates, retained_cap);
            return Ok(candidates);
        }
        let mut retained = Vec::<NumericPairAggregateOrderCandidate>::with_capacity(
            retained_cap.min(counts.len()),
        );
        let mut worst_retained_index = None;
        for (key, count) in counts {
            let candidate = NumericPairAggregateOrderCandidate {
                key: *key,
                count: *count,
            };
            if retained.len() < retained_cap {
                retained.push(candidate);
                if retained.len() == retained_cap {
                    worst_retained_index = numeric_pair_worst_retained_candidate_index(&retained);
                }
                continue;
            }
            if retained_cap == 0 {
                continue;
            }
            let worst_index = worst_retained_index
                .or_else(|| numeric_pair_worst_retained_candidate_index(&retained))
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-pair late-measure retained candidate set was empty; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
            let worst_candidate = retained.get(worst_index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-pair late-measure retained candidate index was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            if compare_numeric_pair_candidates(&candidate, worst_candidate)
                == std::cmp::Ordering::Less
            {
                retained[worst_index] = candidate;
                worst_retained_index = numeric_pair_worst_retained_candidate_index(&retained);
            }
        }
        Ok(retained)
    }

    pub(in crate::local_primitives) fn update_numeric_pair_late_measure_direct_from_chunk(
        &mut self,
        chunk: &vortex::array::ArrayRef,
        declared_columns: &[String],
    ) -> Result<bool> {
        if self.numeric_pair_late_measure_retained_keys.is_none() {
            return Ok(false);
        }
        let accessors = aggregate_direct_column_accessors_from_chunk(
            chunk,
            declared_columns,
            required_native_execution_ctx(&mut self.native_execution_ctx)?,
        )?;
        self.native_numeric_accessor_work
            .add(&accessors.numeric_work)?;
        self.observe_aggregate_accessors(declared_columns, &accessors);
        self.update_numeric_pair_late_measure_direct_from_accessors(&accessors)
    }

    pub(in crate::local_primitives) fn update_numeric_pair_late_measure_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
    ) -> Result<bool> {
        let Some(retained_keys) = self.numeric_pair_late_measure_retained_keys.as_ref() else {
            return Ok(false);
        };
        let first_group_index = self.group_key_indices[0];
        let second_group_index = self.group_key_indices[1];
        let first_column_index = self.group_columns[first_group_index].column_index;
        let second_column_index = self.group_columns[second_group_index].column_index;
        let first_accessor = accessors.get(first_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure second-pass first key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let second_accessor = accessors.get(second_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure second-pass second key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        if second_accessor.len() != first_accessor.len() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure second-pass key columns had inconsistent row counts; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let specs = self.compact_measure_specs.clone().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure compact measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let plan = NumericPairCompactMeasurePlan::from_specs(&specs)?;
        let groups = self.numeric_pair_compact_groups.as_mut().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure output state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        reserve_hash_map_capacity(
            groups,
            retained_keys.len(),
            "numeric-pair late-measure retained aggregate",
        )?;
        if let Some((first_keys, second_keys)) =
            aggregate_numeric_pair_direct_key_slices(first_accessor, second_accessor)
        {
            first_keys.for_each_pair(second_keys, None, |row_index, key| {
                if !retained_keys.contains(&key) {
                    return Ok(());
                }
                let group = groups
                    .entry(key)
                    .or_insert_with(|| NumericPairCompactMeasures::new(&plan));
                group.update_from_direct_row(&plan, accessors, row_index)
            })?;
            self.numeric_pair_direct_key_slice_updates = true;
        } else {
            for row_index in 0..first_accessor.len() {
                let key = AggregateNumericPairKey::from_accessors(
                    first_accessor,
                    second_accessor,
                    row_index,
                )?;
                if !retained_keys.contains(&key) {
                    continue;
                }
                let group = groups
                    .entry(key)
                    .or_insert_with(|| NumericPairCompactMeasures::new(&plan));
                group.update_from_direct_row(&plan, accessors, row_index)?;
            }
        }
        Ok(true)
    }

    pub(in crate::local_primitives) fn update_numeric_pair_compact_direct_from_accessors(
        &mut self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> Result<bool> {
        if !self.admits_numeric_pair_compact_direct_updates(accessors, row_indices) {
            if self.numeric_pair_compact_groups.is_some() {
                self.demote_numeric_pair_compact_groups_to_generic()?;
            }
            return Ok(false);
        }
        let first_group_index = self.group_key_indices[0];
        let second_group_index = self.group_key_indices[1];
        let first_column_index = self.group_columns[first_group_index].column_index;
        let second_column_index = self.group_columns[second_group_index].column_index;
        let first_accessor = accessors.get(first_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate first key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let second_accessor = accessors.get(second_column_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate second key column was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let specs = self.compact_measure_specs.clone().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate compact measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let plan = NumericPairCompactMeasurePlan::from_specs(&specs)?;
        let groups = self
            .numeric_pair_compact_groups
            .get_or_insert_with(rustc_hash::FxHashMap::default);
        reserve_hash_map_capacity(
            groups,
            row_indices.map_or(first_accessor.len(), <[usize]>::len),
            "numeric-pair grouped aggregate",
        )?;
        if let Some((first_keys, second_keys)) =
            aggregate_numeric_pair_direct_key_slices(first_accessor, second_accessor)
        {
            first_keys.for_each_pair(second_keys, row_indices, |row_index, key| {
                let group = groups
                    .entry(key)
                    .or_insert_with(|| NumericPairCompactMeasures::new(&plan));
                group.update_from_direct_row(&plan, accessors, row_index)
            })?;
            self.numeric_pair_direct_key_slice_updates = true;
        } else {
            let mut update_row = |row_index| -> Result<()> {
                let key = AggregateNumericPairKey::from_accessors(
                    first_accessor,
                    second_accessor,
                    row_index,
                )?;
                let group = groups
                    .entry(key)
                    .or_insert_with(|| NumericPairCompactMeasures::new(&plan));
                group.update_from_direct_row(&plan, accessors, row_index)
            };
            if let Some(row_indices) = row_indices {
                for &row_index in row_indices {
                    update_row(row_index)?;
                }
            } else {
                let rows = first_accessor.len();
                if second_accessor.len() != rows {
                    return Err(ShardLoomError::InvalidOperation(
                        "local Vortex numeric-pair aggregate key columns had inconsistent row counts; no fallback execution was attempted"
                            .to_string(),
                    ));
                }
                for row_index in 0..rows {
                    update_row(row_index)?;
                }
            }
        }
        self.compact_measure_direct_updates = true;
        self.numeric_pair_compact_direct_updates = true;
        Ok(true)
    }

    pub(super) fn demote_numeric_pair_compact_groups_to_generic(&mut self) -> Result<()> {
        if self.numeric_pair_late_measure_count_groups.is_some() {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure state cannot be demoted to generic execution; no fallback execution was attempted"
                    .to_string(),
            ));
        }
        let Some(groups) = self.numeric_pair_compact_groups.take() else {
            return Ok(());
        };
        let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate compact measure specs were missing during generic demotion; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        for (key, measures) in groups {
            let group_key = key.aggregate_group_key();
            match self.groups.entry(group_key) {
                std::collections::hash_map::Entry::Occupied(mut entry) => {
                    entry
                        .get_mut()
                        .merge_numeric_pair_compact_measures(specs, measures)?;
                }
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(
                        GroupedAggregateState::new_compact_measures_from_numeric_pair(
                            None, measures,
                        ),
                    );
                }
            }
        }
        self.compact_measure_direct_updates = true;
        self.numeric_pair_compact_direct_updates = false;
        Ok(())
    }

    fn admits_numeric_pair_compact_direct_updates(
        &self,
        accessors: &[AggregateDirectColumnAccessor],
        row_indices: Option<&[usize]>,
    ) -> bool {
        self.numeric_pair_count_order_alias().is_ok()
            && self.result_limit.is_some()
            && self.request.having.is_empty()
            && self.group_key_indices.len() == 2
            && self.group_columns.len() == 2
            && self.groups.is_empty()
            && self.group_order.is_empty()
            && self.numeric_pair_late_measure_count_groups.is_none()
            && self.numeric_pair_late_measure_retained_keys.is_none()
            && self.compact_measure_specs.is_some()
            && self.compact_measure_specs.as_ref().is_some_and(|specs| {
                specs
                    .iter()
                    .all(|spec| matches!(spec.value_transform, AggregateValueTransform::Identity))
            })
            && self.group_key_indices.iter().all(|group_index| {
                self.group_columns.get(*group_index).is_some_and(|column| {
                    column.extra_column_indices.is_empty()
                        && matches!(column.transform, AggregateValueTransform::Identity)
                        && accessors.get(column.column_index).is_some_and(|accessor| {
                            aggregate_numeric_pair_key_accessor_admitted(accessor, row_indices)
                        })
                })
            })
    }

    pub(in crate::local_primitives) fn needs_numeric_pair_late_measure_second_pass(&self) -> bool {
        (self.numeric_pair_late_measure_count_groups.is_some()
            || self.numeric_pair_partition_selection.is_some()
            || self
                .numeric_pair_late_measure_near_unique_directory
                .is_some())
            && self.numeric_pair_late_measure_retained_keys.is_none()
    }

    pub(in crate::local_primitives) fn numeric_pair_late_measure_retained_keys_is_empty(
        &self,
    ) -> bool {
        self.numeric_pair_late_measure_retained_keys
            .as_ref()
            .is_some_and(rustc_hash::FxHashSet::is_empty)
    }

    pub(in crate::local_primitives) fn numeric_pair_late_measure_second_pass_pushdown_predicate(
        &self,
    ) -> Option<PredicateExpr> {
        let retained = self.numeric_pair_late_measure_retained_keys.as_ref()?;
        if retained.is_empty() || retained.len() > 128 || !self.request.group_expressions.is_empty()
        {
            return None;
        }
        let [first_col, second_col] = self.request.group_by.as_slice() else {
            return None;
        };
        let mut first_parts = Vec::with_capacity(retained.len());
        let mut second_parts = Vec::with_capacity(retained.len());
        for key in retained {
            let first_signed = key.key_kinds & AggregateNumericPairKey::FIRST_SIGNED != 0;
            let second_signed = key.key_kinds & AggregateNumericPairKey::SECOND_SIGNED != 0;
            first_parts.push((first_signed, key.first_bits));
            second_parts.push((second_signed, key.second_bits));
        }
        first_parts.sort_unstable();
        first_parts.dedup();
        second_parts.sort_unstable();
        second_parts.dedup();
        let first_values = first_parts
            .into_iter()
            .map(|(signed, bits)| integer_key_stat_value(bits, signed))
            .collect::<Vec<_>>();
        let second_values = second_parts
            .into_iter()
            .map(|(signed, bits)| integer_key_stat_value(bits, signed))
            .collect::<Vec<_>>();
        Some(PredicateExpr::And(vec![
            PredicateExpr::InList {
                column: first_col.clone(),
                values: first_values,
                negated: false,
            },
            PredicateExpr::InList {
                column: second_col.clone(),
                values: second_values,
                negated: false,
            },
        ]))
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn numeric_pair_late_measure_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let candidate_group_count = self
            .numeric_pair_late_measure_candidate_group_count
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-pair late-measure candidate count was not prepared; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let measures = self.numeric_pair_compact_groups.as_ref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure output state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair late-measure aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let retained = self
            .numeric_pair_late_measure_retained_candidates
            .as_ref()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex numeric-pair late-measure retained candidates were not prepared; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let selected = result_batch::window(retained, self.request.offset, limit);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                let values = measures.get(&candidate.key).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "native numeric pair late measure state is absent".into(),
                    )
                })?;
                self.native_numeric_pair_value(candidate.key, values, column)
            },
        )?;
        let functions = self.state_template.functions_summary();
        let row_count = rows.len();
        let estimated_group_key_storage_bytes = self.estimated_group_key_storage_bytes();
        let estimated_group_string_storage_bytes = self.estimated_group_string_storage_bytes();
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
            "group_output_strategy": "capillary_two_pass_numeric_pair_count_topk_late_measures",
            "candidate_groups": candidate_group_count,
            "retained_candidate_groups": retained.len(),
            "evicted_or_spilled_group_count": candidate_group_count.saturating_sub(measures.len()),
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "typed_numeric_pair_count_topk",
            "topk_retention_strategy": "cached_worst_numeric_pair_retained_window",
            "retained_candidate_selection_source": "prepared_first_pass_retained_candidates",
            "retained_candidate_rescan_bypassed": true,
            "numeric_pair_late_measure_count_state_released_before_second_pass": true,
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained.len(),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_required_numeric_pair_exact_count_state",
            "spill_state": "late_measure_count_state_retained_in_memory_second_pass_exact",
            "numeric_pair_late_measure_second_pass": true,
            "numeric_pair_late_measure_candidate_groups": candidate_group_count,
            "numeric_pair_late_measure_retained_keys": measures.len(),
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
        json_object_insert_bool(
            &mut payload,
            "numeric_pair_chunk_compacted_updates",
            self.numeric_pair_chunk_compacted_updates,
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_pair_chunk_compacted_input_rows",
            self.numeric_pair_chunk_compacted_input_rows,
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_pair_chunk_compacted_unique_keys",
            self.numeric_pair_chunk_compacted_unique_keys,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_pair_late_measure_near_unique_directory_updates",
            self.numeric_pair_late_measure_near_unique_directory_updates,
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_pair_late_measure_near_unique_rows",
            self.numeric_pair_late_measure_near_unique_rows,
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_pair_late_measure_near_unique_seen_keys",
            self.numeric_pair_late_measure_near_unique_seen_keys,
        )?;
        json_object_insert_u64(
            &mut payload,
            "numeric_pair_late_measure_near_unique_duplicate_keys",
            self.numeric_pair_late_measure_near_unique_duplicate_keys,
        )?;
        json_object_insert_bool(
            &mut payload,
            "numeric_pair_late_measure_near_unique_directory_released_before_second_pass",
            self.numeric_pair_late_measure_near_unique_directory_updates
                && self
                    .numeric_pair_late_measure_near_unique_directory
                    .is_none(),
        )?;
        Ok((row_count, payload))
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn numeric_pair_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let groups = self.numeric_pair_compact_groups.as_ref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate state was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let retained_cap = self.request.offset.saturating_add(limit);
        let specs = self.compact_measure_specs.as_deref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex numeric-pair aggregate compact measure specs were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let order_alias = self.numeric_pair_count_order_alias()?;
        let large_retained_window =
            retained_cap > Self::grouped_count_star_streaming_topk_linear_retention_cap();
        let mut retained = if large_retained_window {
            let mut candidates =
                Vec::<NumericPairAggregateOrderCandidate>::with_capacity(groups.len());
            for (key, measures) in groups {
                let count = measures.count_for_alias(specs, order_alias).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-pair aggregate count order alias was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
                candidates.push(NumericPairAggregateOrderCandidate { key: *key, count });
            }
            Self::capillary_select_numeric_pair_candidates(&mut candidates, retained_cap);
            candidates
        } else {
            let mut retained = Vec::<NumericPairAggregateOrderCandidate>::with_capacity(
                retained_cap.min(groups.len()),
            );
            for (key, measures) in groups {
                let count = measures.count_for_alias(specs, order_alias).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex numeric-pair aggregate count order alias was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
                let candidate = NumericPairAggregateOrderCandidate { key: *key, count };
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
                    .max_by(|(_, left), (_, right)| compare_numeric_pair_candidates(left, right))
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex numeric-pair aggregate retained candidate set was empty; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
                if compare_numeric_pair_candidates(&candidate, worst_candidate)
                    == std::cmp::Ordering::Less
                {
                    retained[worst_index] = candidate;
                }
            }
            retained
        };
        retained.sort_by(compare_numeric_pair_candidates);
        let selected = result_batch::window(&retained, self.request.offset, limit);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                let values = groups.get(&candidate.key).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "native numeric pair result state is absent".into(),
                    )
                })?;
                self.native_numeric_pair_value(candidate.key, values, column)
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
                "capillary_select_nth_numeric_pair_ordered_topk"
            } else {
                "capillary_streaming_ordered_topk"
            },
            "candidate_groups": groups.len(),
            "retained_candidate_groups": retained_cap.min(groups.len()),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": if large_retained_window {
                "typed_numeric_pair_count_select_nth_topk"
            } else {
                "typed_numeric_pair_count_topk"
            },
            "topk_retention_strategy": if large_retained_window {
                "select_nth_numeric_pair_retained_window"
            } else {
                "streaming_numeric_pair_retained_window"
            },
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained_cap.min(groups.len()),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_required_numeric_pair_exact_state",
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
