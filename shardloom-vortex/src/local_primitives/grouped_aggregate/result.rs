//! Finalize groups, apply HAVING and retain requested ordering and source order.

use super::super::{
    AggregateGroupKey, AggregateValueTransform, GroupedAggregateOrderCandidate,
    GroupedAggregateOrderValue, GroupedAggregateState, GroupedAggregateStates,
    NumericPairAggregateOrderCandidate, PreparedAggregateHavingExpr, Result, ShardLoomError,
    SingleNumericAggregateOrderCandidate, StatValue, aggregate_having_ordering_matches,
    compare_aggregate_group_keys, compare_grouped_order_value_to_json,
    compare_grouped_ordered_values, compare_json_values, compare_numeric_pair_candidates,
    compare_single_numeric_candidates, completed_result, json_object_insert_bool,
    json_object_insert_u64, prepare_aggregate_having, result_batch, stat_value_to_json_value,
};

impl GroupedAggregateStates<'_> {
    pub(in crate::local_primitives) fn result_row_count_and_summary(
        &self,
        limit: Option<usize>,
    ) -> Result<(usize, String)> {
        let (rows, payload) = self.result_row_count_and_payload(limit)?;
        Ok((rows, payload.to_string()))
    }

    pub(in crate::local_primitives) fn result_row_count_and_payload(
        &self,
        limit: Option<usize>,
    ) -> Result<(usize, serde_json::Value)> {
        self.result_row_count_and_payload_with_output(limit, None)
    }

    pub(in crate::local_primitives) fn result_row_count_and_payload_with_output(
        &self,
        limit: Option<usize>,
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let (rows, mut payload) = self.result_row_count_and_payload_inner(limit, output)?;
        if self.compact_numeric_block_chunks != 0 {
            json_object_insert_u64(
                &mut payload,
                "aggregate_compact_numeric_block_chunks",
                self.compact_numeric_block_chunks,
            )?;
            json_object_insert_u64(
                &mut payload,
                "aggregate_compact_numeric_block_input_rows",
                self.compact_numeric_block_input_rows,
            )?;
        }
        Ok((rows, payload))
    }

    #[allow(clippy::too_many_lines)]
    fn result_row_count_and_payload_inner(
        &self,
        limit: Option<usize>,
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        if let Some(finalized) = &self.finalized_distinct_counts {
            return finalized.result_payload(self, limit, output);
        }
        let group_by = self
            .group_columns
            .iter()
            .map(|group_column| group_column.name.as_str())
            .collect::<Vec<_>>();
        if self.single_numeric_count_groups.is_some() {
            return self
                .single_numeric_count_result_row_count_and_summary(limit, &group_by, output);
        }
        if self.numeric_pair_late_measure_count_groups.is_some()
            || self
                .numeric_pair_late_measure_candidate_group_count
                .is_some()
        {
            return self
                .numeric_pair_late_measure_result_row_count_and_summary(limit, &group_by, output);
        }
        if self.numeric_pair_compact_groups.is_some() {
            return self.numeric_pair_result_row_count_and_summary(limit, &group_by, output);
        }
        if self.numeric_minute_string_count_groups.is_some() {
            return self.numeric_minute_string_count_result_row_count_and_summary(
                limit, &group_by, output,
            );
        }
        if self.numeric_utf8_topk_exact_counts.is_some() {
            return self.numeric_utf8_topk_result_row_count_and_summary(limit, &group_by, output);
        }
        if self.string_count_topk_exact_counts.is_some() {
            return self.string_count_topk_heavy_hitter_result_row_count_and_summary(
                limit, &group_by, output,
            );
        }
        if self.string_count_distinct_topk_exact_sets.is_some() {
            return self.string_count_distinct_topk_heavy_hitter_result_row_count_and_summary(
                limit, &group_by, output,
            );
        }
        if self.transformed_dictionary_dense_general_groups.is_some() {
            return self.transformed_dictionary_dense_general_result_row_count_and_summary(
                limit, &group_by, output,
            );
        }
        if self.admits_generic_count_star_streaming_topk(limit) {
            return self.generic_count_star_streaming_topk_result_row_count_and_summary(
                limit.expect("checked by admits_generic_count_star_streaming_topk"),
                &group_by,
                output,
            );
        }
        if self.request.order_by.is_empty() {
            return self.source_order_result_row_count_and_summary(limit, &group_by, output);
        }
        let (mut candidates, candidate_groups, peak_candidates) = self.ordered_candidates(limit)?;
        let available = candidate_groups.saturating_sub(self.request.offset);
        let row_count = limit.map_or(available, |limit| available.min(limit));
        let retained_cap = self.request.offset.saturating_add(row_count);
        let group_output_strategy = if limit.is_some() && retained_cap < candidate_groups {
            self.capillary_select_ordered_candidates(&mut candidates, retained_cap);
            "capillary_ordered_topk"
        } else {
            "ordered_group_sort"
        };
        self.sort_ordered_candidates(&mut candidates);
        let selected = result_batch::window(&candidates, self.request.offset, row_count);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                let group = self.groups.get(candidate.key).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex grouped aggregate ordered candidate key was missing from state; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
                self.native_group_value(candidate.key, group, column)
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
            "distinct_state_strategy": if self.grouped_count_distinct_pair_preunion_updates {
                "typed_hash_exact+packed_integer_pair_preunion"
            } else if self.has_count_distinct() {
                "typed_hash_exact"
            } else {
                "none"
            },
            "group_output_strategy": group_output_strategy,
            "candidate_groups": candidate_groups,
            "peak_buffered_order_candidates": peak_candidates,
            "retained_candidate_groups": retained_cap.min(candidate_groups),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "typed_value_comparator",
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained_cap.min(candidate_groups),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_proved",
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
        self.annotate_transformed_dictionary_key_cache_summary(&mut payload)?;
        self.annotate_count_distinct_pair_preunion_summary(&mut payload)?;
        json_object_insert_bool(
            &mut payload,
            "transformed_dictionary_lazy_utf8_minmax_updates",
            self.transformed_dictionary_lazy_utf8_minmax_updates,
        )?;
        Ok((row_count, payload))
    }

    pub(super) fn admits_generic_count_star_streaming_topk(&self, limit: Option<usize>) -> bool {
        if limit.is_none()
            || !self.request.having.is_empty()
            || self.groups.is_empty()
            || !self
                .groups
                .values()
                .all(|group| group.compact_count_star().is_some())
        {
            return false;
        }
        let Ok(count_alias) = self.state_template.count_star_alias() else {
            return false;
        };
        matches!(
            self.request.order_by.as_slice(),
            [order] if order.descending && order.column == count_alias
        )
    }

    #[allow(clippy::too_many_lines)]
    fn generic_count_star_streaming_topk_result_row_count_and_summary(
        &self,
        limit: usize,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let retained_cap = self.request.offset.saturating_add(limit);
        let large_retained_window =
            retained_cap > Self::grouped_count_star_streaming_topk_linear_retention_cap();
        let mut retained = if large_retained_window {
            let mut candidates =
                Vec::<GroupedAggregateOrderCandidate<'_>>::with_capacity(self.groups.len());
            for (key, group) in &self.groups {
                candidates.push(GroupedAggregateOrderCandidate {
                    key,
                    order_values: vec![GroupedAggregateOrderValue::CountStar(
                        group.compact_count_star().ok_or_else(|| {
                            ShardLoomError::InvalidOperation(
                                "local Vortex grouped aggregate select-nth top-K requires compact count state; no fallback execution was attempted"
                                    .to_string(),
                            )
                        })?,
                    )],
                });
            }
            self.capillary_select_ordered_candidates(&mut candidates, retained_cap);
            candidates
        } else {
            let mut retained = Vec::<GroupedAggregateOrderCandidate<'_>>::with_capacity(
                retained_cap.min(self.groups.len()),
            );
            for (key, group) in &self.groups {
                let count = group.compact_count_star().ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex grouped aggregate streaming top-K requires compact count state; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
                if retained.len() < retained_cap {
                    retained.push(Self::count_star_ordered_candidate(key, count));
                    continue;
                }
                if retained_cap == 0 {
                    continue;
                }
                let (worst_index, worst_candidate) = retained
                    .iter()
                    .enumerate()
                    .max_by(|(_, left), (_, right)| self.compare_ordered_candidates(left, right))
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex grouped aggregate streaming top-K retained set was empty; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
                if self.compare_count_star_key_to_ordered_candidate(key, count, worst_candidate)
                    == std::cmp::Ordering::Less
                {
                    retained[worst_index] = Self::count_star_ordered_candidate(key, count);
                }
            }
            retained
        };
        self.sort_ordered_candidates(&mut retained);
        let selected = result_batch::window(&retained, self.request.offset, limit);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                let group = self.groups.get(candidate.key).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "native count result candidate state is absent".into(),
                    )
                })?;
                self.native_group_value(candidate.key, group, column)
            },
        )?;
        let functions = self.state_template.functions_summary();
        let row_count = rows.len();
        let estimated_group_key_storage_bytes = self.estimated_group_key_storage_bytes();
        let estimated_group_string_storage_bytes = self.estimated_group_string_storage_bytes();
        let candidate_groups = self.groups.len();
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
            "group_output_strategy": if large_retained_window {
                "capillary_select_nth_count_star_topk"
            } else {
                "capillary_streaming_count_star_topk"
            },
            "candidate_groups": candidate_groups,
            "retained_candidate_groups": retained_cap.min(candidate_groups),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": if large_retained_window {
                "typed_count_star_key_select_nth_topk"
            } else {
                "typed_count_star_key_topk"
            },
            "topk_candidate_key_clone_strategy": if large_retained_window {
                "bulk_candidate_keys_for_select_nth"
            } else {
                "clone_only_surviving_retained_candidates"
            },
            "source_order_key_retention": self.source_order_key_retention(),
            "topk_retention_after_update": retained_cap.min(candidate_groups),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_required_count_star_exact_state",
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
        self.annotate_transformed_dictionary_key_cache_summary(&mut payload)?;
        Ok((row_count, payload))
    }

    fn count_star_ordered_candidate(
        key: &AggregateGroupKey,
        count: u64,
    ) -> GroupedAggregateOrderCandidate<'_> {
        GroupedAggregateOrderCandidate {
            key,
            order_values: vec![GroupedAggregateOrderValue::CountStar(count)],
        }
    }

    fn compare_count_star_key_to_ordered_candidate(
        &self,
        left_key: &AggregateGroupKey,
        left_count: u64,
        right: &GroupedAggregateOrderCandidate<'_>,
    ) -> std::cmp::Ordering {
        for (index, order) in self.request.order_by.iter().enumerate() {
            let left_value =
                (index == 0).then_some(GroupedAggregateOrderValue::CountStar(left_count));
            let ordering = compare_grouped_ordered_values(
                order,
                left_value.as_ref(),
                right.order_values.get(index),
            );
            if ordering != std::cmp::Ordering::Equal {
                return ordering;
            }
        }
        compare_aggregate_group_keys(left_key, right.key, &self.string_interner)
    }

    fn source_order_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let mut selected = Vec::new();
        let mut skipped = 0usize;
        let prepared_having = prepare_aggregate_having(&self.request.having);
        for key in &self.group_order {
            let group = self.groups.get(key).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate source-order key was missing from state; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            if !self.group_matches_prepared_having(key, group, &prepared_having)? {
                continue;
            }
            if skipped < self.request.offset {
                skipped = skipped.checked_add(1).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex grouped aggregate source-order offset overflowed; no fallback execution was attempted"
                            .to_string(),
                    )
                })?;
                continue;
            }
            selected.push((key, group));
            if limit.is_some_and(|limit| selected.len() >= limit) {
                break;
            }
        }
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let (key, group) = selected[row];
                self.native_group_value(key, group, column)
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
            "distinct_state_strategy": if self.has_count_distinct() {
                "typed_hash_exact"
            } else {
                "none"
            },
            "group_output_strategy": if self.source_order_limited_group_admission {
                "source_order_limited_group_admission_no_sort"
            } else {
                "source_order_no_sort"
            },
            "candidate_groups": self.groups.len(),
            "retained_candidate_groups": rows.len(),
            "group_admission_strategy": if self.source_order_limited_group_admission {
                "first_k_source_order_groups_then_existing_key_updates"
            } else {
                "all_groups_admitted"
            },
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "source_order",
            "source_order_key_retention": self.source_order_key_retention(),
            "source_order_candidate_filter": self.source_order_candidate_filter.summary(),
            "topk_retention_after_update": rows.len(),
            "materialized_group_value_count": self.materialized_group_value_count(),
            "decoded_string_count": self.string_interner.len(),
            "estimated_group_key_storage_bytes": estimated_group_key_storage_bytes,
            "estimated_group_string_storage_bytes": estimated_group_string_storage_bytes,
            "uniqueness_proof_status": "not_proved",
            "spill_state": "not_spilled",
            "order_by": "",
            "offset": self.request.offset,
            "values": rows.values,
        });
        self.annotate_transformed_dictionary_key_cache_summary(&mut payload)?;
        Ok((row_count, payload))
    }

    fn ordered_candidates(
        &self,
        limit: Option<usize>,
    ) -> Result<(Vec<GroupedAggregateOrderCandidate<'_>>, usize, usize)> {
        let cap = limit
            .map(|limit| self.request.offset.saturating_add(limit))
            .filter(|cap| *cap <= self.groups.len() / 4);
        // Selecting the best K of two successive blocks preserves the best K
        // of their union under the complete order (including the group key).
        // Larger windows keep the single select-nth pass.
        let capacity = cap.map_or(self.groups.len(), |cap| (cap * 2).max(1));
        let mut candidates = Vec::with_capacity(capacity);
        let mut eligible = 0;
        let mut peak = 0;
        let prepared_having = prepare_aggregate_having(&self.request.having);
        for (key, group) in &self.groups {
            if !self.group_matches_prepared_having(key, group, &prepared_having)? {
                continue;
            }
            let order_values = self
                .request
                .order_by
                .iter()
                .map(|order| self.result_order_value_for_group_column(key, group, &order.column))
                .collect::<Result<Vec<_>>>()?;
            candidates.push(GroupedAggregateOrderCandidate { key, order_values });
            eligible += 1;
            peak = peak.max(candidates.len());
            if let Some(cap) = cap
                && candidates.len() == capacity
            {
                self.capillary_select_ordered_candidates(&mut candidates, cap);
            }
        }
        Ok((candidates, eligible, peak))
    }

    fn capillary_select_ordered_candidates(
        &self,
        candidates: &mut Vec<GroupedAggregateOrderCandidate<'_>>,
        retained_cap: usize,
    ) {
        if retained_cap >= candidates.len() {
            return;
        }
        candidates.select_nth_unstable_by(retained_cap, |left, right| {
            self.compare_ordered_candidates(left, right)
        });
        candidates.truncate(retained_cap);
    }

    pub(in crate::local_primitives) fn capillary_select_single_numeric_candidates(
        candidates: &mut Vec<SingleNumericAggregateOrderCandidate>,
        retained_cap: usize,
    ) {
        if retained_cap >= candidates.len() {
            return;
        }
        if retained_cap == 0 {
            candidates.clear();
            return;
        }
        candidates.select_nth_unstable_by(retained_cap, compare_single_numeric_candidates);
        candidates.truncate(retained_cap);
    }

    pub(super) fn capillary_select_numeric_pair_candidates(
        candidates: &mut Vec<NumericPairAggregateOrderCandidate>,
        retained_cap: usize,
    ) {
        if retained_cap >= candidates.len() {
            return;
        }
        if retained_cap == 0 {
            candidates.clear();
            return;
        }
        candidates.select_nth_unstable_by(retained_cap, compare_numeric_pair_candidates);
        candidates.truncate(retained_cap);
    }

    pub(in crate::local_primitives) const fn grouped_count_star_streaming_topk_linear_retention_cap()
    -> usize {
        128
    }

    fn group_matches_prepared_having(
        &self,
        key: &AggregateGroupKey,
        group: &GroupedAggregateState,
        having: &[PreparedAggregateHavingExpr<'_>],
    ) -> Result<bool> {
        for expression in having {
            let ordering = if let Some(ordering) =
                self.compact_measure_having_ordering(group, expression)?
            {
                ordering
            } else {
                let left = self.result_value_for_having_column(key, group, expression.column)?;
                compare_json_values(&left, &expression.value)
            };
            if !aggregate_having_ordering_matches(ordering, expression.op) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn compact_measure_having_ordering(
        &self,
        group: &GroupedAggregateState,
        expression: &PreparedAggregateHavingExpr<'_>,
    ) -> Result<Option<std::cmp::Ordering>> {
        let ordering = group
            .compact_order_value_for_alias(
                &self.state_template,
                self.compact_measure_specs.as_deref(),
                expression.column,
            )?
            .map(|value| compare_grouped_order_value_to_json(&value, &expression.value));
        Ok(ordering)
    }

    fn result_value_for_having_column(
        &self,
        key: &AggregateGroupKey,
        group: &GroupedAggregateState,
        column: &str,
    ) -> Result<serde_json::Value> {
        if let Some(value) = group.result_value_for_alias(
            &self.state_template,
            self.compact_measure_specs.as_deref(),
            column,
        )? {
            return Ok(value);
        }
        if let Some(value) = self.result_group_value_for_column(key, group, column)? {
            return stat_value_to_json_value(&value);
        }
        Err(ShardLoomError::InvalidOperation(format!(
            "local Vortex aggregate HAVING column '{column}' was not present in the result row; no fallback execution was attempted"
        )))
    }

    fn result_value_for_group_column(
        &self,
        key: &AggregateGroupKey,
        group: &GroupedAggregateState,
        column: &str,
    ) -> Result<serde_json::Value> {
        if let Some(value) = group.result_value_for_alias(
            &self.state_template,
            self.compact_measure_specs.as_deref(),
            column,
        )? {
            return Ok(value);
        }
        if let Some(value) = self.result_group_value_for_column(key, group, column)? {
            return stat_value_to_json_value(&value);
        }
        Err(ShardLoomError::InvalidOperation(format!(
            "local Vortex grouped aggregate HAVING/ORDER BY references missing output column '{column}'; no fallback execution was attempted"
        )))
    }

    fn result_order_value_for_group_column(
        &self,
        key: &AggregateGroupKey,
        group: &GroupedAggregateState,
        column: &str,
    ) -> Result<GroupedAggregateOrderValue> {
        if let Some(count) = group.compact_count_star()
            && self.state_template.count_star_alias()? == column
        {
            return Ok(GroupedAggregateOrderValue::CountStar(count));
        }
        if let Some(value) = group.compact_order_value_for_alias(
            &self.state_template,
            self.compact_measure_specs.as_deref(),
            column,
        )? {
            return Ok(value);
        }
        self.result_value_for_group_column(key, group, column)
            .map(GroupedAggregateOrderValue::Json)
    }

    fn result_group_value_for_column(
        &self,
        key: &AggregateGroupKey,
        group: &GroupedAggregateState,
        column: &str,
    ) -> Result<Option<StatValue>> {
        if let Some(group_values) = group.group_values()
            && group_values.len() == self.group_columns.len()
            && let Some(value) = self
                .group_columns
                .iter()
                .zip(group_values)
                .find_map(|(group_column, value)| (group_column.name == column).then_some(value))
        {
            return Ok(Some(value.clone()));
        }
        self.group_columns
            .iter()
            .position(|group_column| group_column.name == column)
            .map(|group_index| self.reconstruct_group_value_from_key(key, group_index))
            .transpose()
    }

    pub(in crate::local_primitives) fn can_reconstruct_count_star_group_values_from_key(
        &self,
    ) -> bool {
        self.group_columns
            .iter()
            .enumerate()
            .all(|(group_index, group_column)| {
                self.key_position_for_group_index(group_index).is_some()
                    || matches!(
                        group_column.transform,
                        AggregateValueTransform::ConstantInt(_)
                    )
                    || self
                        .identity_source_group_index_for(group_column.column_index)
                        .is_some_and(|source_index| {
                            matches!(
                                group_column.transform,
                                AggregateValueTransform::AddOffset(_)
                                    | AggregateValueTransform::SignedAddOffset(_)
                            ) && self.key_position_for_group_index(source_index).is_some()
                        })
            })
    }

    pub(in crate::local_primitives) fn reconstruct_group_value_from_key(
        &self,
        key: &AggregateGroupKey,
        group_index: usize,
    ) -> Result<StatValue> {
        if let Some(position) = self.key_position_for_group_index(group_index) {
            return key
                .get(position)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "local Vortex grouped aggregate compact key value was missing; no fallback execution was attempted"
                            .to_string(),
                    )
                })?
                .to_stat_value(&self.string_interner);
        }
        let group_column = self.group_columns.get(group_index).ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex grouped aggregate compact group column index was missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        match group_column.transform {
            AggregateValueTransform::ConstantInt(value) => Ok(StatValue::Int64(value)),
            AggregateValueTransform::AddOffset(_) | AggregateValueTransform::SignedAddOffset(_) => {
                let source_index = self
                    .identity_source_group_index_for(group_column.column_index)
                    .ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "local Vortex grouped aggregate compact offset source was not reconstructable; no fallback execution was attempted"
                                .to_string(),
                        )
                    })?;
                let source_value = self.reconstruct_group_value_from_key(key, source_index)?;
                group_column.transform.apply(&source_value)
            }
            AggregateValueTransform::Identity
            | AggregateValueTransform::Length
            | AggregateValueTransform::ExtractMinute
            | AggregateValueTransform::DateTruncMinute
            | AggregateValueTransform::UrlDomain
            | AggregateValueTransform::RegexDomain
            | AggregateValueTransform::CaseSearchAdvZeroRefererElseEmpty => {
                Err(ShardLoomError::InvalidOperation(
                    "local Vortex grouped aggregate compact group value was not reconstructable from key; no fallback execution was attempted"
                        .to_string(),
                ))
            }
        }
    }

    pub(in crate::local_primitives) fn key_position_for_group_index(
        &self,
        group_index: usize,
    ) -> Option<usize> {
        self.group_key_indices
            .iter()
            .position(|key_group_index| *key_group_index == group_index)
    }

    fn identity_source_group_index_for(&self, column_index: usize) -> Option<usize> {
        self.group_columns.iter().position(|group_column| {
            group_column.column_index == column_index
                && matches!(group_column.transform, AggregateValueTransform::Identity)
        })
    }

    fn sort_ordered_candidates(&self, candidates: &mut [GroupedAggregateOrderCandidate<'_>]) {
        candidates.sort_by(|left, right| self.compare_ordered_candidates(left, right));
    }

    fn compare_ordered_candidates(
        &self,
        left: &GroupedAggregateOrderCandidate<'_>,
        right: &GroupedAggregateOrderCandidate<'_>,
    ) -> std::cmp::Ordering {
        for (index, order) in self.request.order_by.iter().enumerate() {
            let ordering = compare_grouped_ordered_values(
                order,
                left.order_values.get(index),
                right.order_values.get(index),
            );
            if ordering != std::cmp::Ordering::Equal {
                return ordering;
            }
        }
        compare_aggregate_group_keys(left.key, right.key, &self.string_interner)
    }
}
