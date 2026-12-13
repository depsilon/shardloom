//! Publish dense transformed dictionary groups after exact candidate selection.

use super::super::{
    GroupedAggregateOrderValue, GroupedAggregateStates, PreparedAggregateHavingExpr, Result,
    ShardLoomError, TransformedDictionaryDenseGeneralOrderCandidate,
    TransformedDictionaryDenseGeneralState, aggregate_having_ordering_matches,
    compare_grouped_order_value_to_json, compare_grouped_ordered_values, compare_json_values,
    completed_result, json_object_insert_bool, json_object_insert_u64, prepare_aggregate_having,
    result_batch,
};

impl GroupedAggregateStates<'_> {
    #[allow(clippy::too_many_lines)]
    pub(super) fn transformed_dictionary_dense_general_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let groups = self
            .transformed_dictionary_dense_general_groups
            .as_ref()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex dense transformed-dictionary aggregate state was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let mut candidates = self.transformed_dictionary_dense_general_ordered_candidates()?;
        let candidate_groups = candidates.len();
        let available = candidate_groups.saturating_sub(self.request.offset);
        let row_count = limit.map_or(available, |limit| available.min(limit));
        let retained_cap = self.request.offset.saturating_add(row_count);
        let group_output_strategy = if limit.is_some() && retained_cap < candidates.len() {
            self.capillary_select_transformed_dictionary_dense_general_candidates(
                &mut candidates,
                retained_cap,
            );
            "capillary_transformed_dictionary_dense_general_topk"
        } else {
            "ordered_group_sort"
        };
        self.sort_transformed_dictionary_dense_general_candidates(&mut candidates);
        let selected = result_batch::window(&candidates, self.request.offset, row_count);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                let state = groups.get(&candidate.key_id).ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "native result retained dictionary key is absent".into(),
                    )
                })?;
                if column == 0 {
                    Ok(result_batch::Value::Text(
                        self.string_interner.value(candidate.key_id)?.into(),
                    ))
                } else {
                    state.native_result_value(&self.state_template.states[column - 1])
                }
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
            "group_output_strategy": group_output_strategy,
            "candidate_groups": candidate_groups,
            "retained_candidate_groups": retained_cap.min(candidate_groups),
            "evicted_or_spilled_group_count": 0,
            "compact_group_state_strategy": self.compact_group_state_strategy(),
            "group_state_mode": self.group_state_mode(),
            "group_key_storage": self.group_key_storage(),
            "group_key_comparison_strategy": "interned_utf8_domain_id_then_string",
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
            "transformed_dictionary_dense_general_pre_having_groups": groups.len(),
            "transformed_dictionary_dense_general_selected_groups": candidate_groups,
            "values": rows.values,
        });
        json_object_insert_bool(
            &mut payload,
            "transformed_dictionary_dense_general_updates",
            self.transformed_dictionary_dense_general_direct_updates,
        )?;
        json_object_insert_bool(
            &mut payload,
            "transformed_dictionary_dense_general_chunk_partials",
            self.transformed_dictionary_dense_general_chunk_partials,
        )?;
        if self.transformed_dictionary_dense_general_chunk_partials {
            json_object_insert_u64(
                &mut payload,
                "transformed_dictionary_dense_general_chunk_partial_input_values",
                self.transformed_dictionary_dense_general_chunk_partial_input_values,
            )?;
            json_object_insert_u64(
                &mut payload,
                "transformed_dictionary_dense_general_chunk_partial_groups",
                self.transformed_dictionary_dense_general_chunk_partial_groups,
            )?;
        }
        json_object_insert_bool(
            &mut payload,
            "transformed_dictionary_lazy_utf8_minmax_updates",
            self.transformed_dictionary_lazy_utf8_minmax_updates,
        )?;
        Ok((row_count, payload))
    }

    fn transformed_dictionary_dense_general_ordered_candidates(
        &self,
    ) -> Result<Vec<TransformedDictionaryDenseGeneralOrderCandidate>> {
        let groups = self
            .transformed_dictionary_dense_general_groups
            .as_ref()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex dense transformed-dictionary aggregate state was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let prepared_having = prepare_aggregate_having(&self.request.having);
        let mut candidates = Vec::new();
        for (key_id, state) in groups {
            if !self.transformed_dictionary_dense_general_matches_prepared_having(
                *key_id,
                state,
                &prepared_having,
            )? {
                continue;
            }
            let order_values = self
                .request
                .order_by
                .iter()
                .map(|order| {
                    self.transformed_dictionary_dense_general_order_value_for_column(
                        *key_id,
                        state,
                        &order.column,
                    )
                })
                .collect::<Result<Vec<_>>>()?;
            candidates.push(TransformedDictionaryDenseGeneralOrderCandidate {
                key_id: *key_id,
                order_values,
            });
        }
        Ok(candidates)
    }

    fn transformed_dictionary_dense_general_matches_prepared_having(
        &self,
        key_id: u64,
        state: &TransformedDictionaryDenseGeneralState,
        having: &[PreparedAggregateHavingExpr<'_>],
    ) -> Result<bool> {
        for expression in having {
            let ordering = if let Some(value) =
                state.order_value_for_alias(&self.state_template, expression.column)?
            {
                compare_grouped_order_value_to_json(&value, &expression.value)
            } else {
                let left = self.transformed_dictionary_dense_general_result_value_for_column(
                    key_id,
                    state,
                    expression.column,
                )?;
                compare_json_values(&left, &expression.value)
            };
            if !aggregate_having_ordering_matches(ordering, expression.op) {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn transformed_dictionary_dense_general_result_value_for_column(
        &self,
        key_id: u64,
        state: &TransformedDictionaryDenseGeneralState,
        column: &str,
    ) -> Result<serde_json::Value> {
        if let Some(value) = state.result_value_for_alias(&self.state_template, column)? {
            return Ok(value);
        }
        if self
            .group_columns
            .iter()
            .any(|group_column| group_column.name == column)
        {
            return Ok(serde_json::Value::String(
                self.string_interner.value(key_id)?.to_string(),
            ));
        }
        Err(ShardLoomError::InvalidOperation(format!(
            "local Vortex dense transformed-dictionary aggregate references missing output column '{column}'; no fallback execution was attempted"
        )))
    }

    fn transformed_dictionary_dense_general_order_value_for_column(
        &self,
        key_id: u64,
        state: &TransformedDictionaryDenseGeneralState,
        column: &str,
    ) -> Result<GroupedAggregateOrderValue> {
        if let Some(value) = state.order_value_for_alias(&self.state_template, column)? {
            return Ok(value);
        }
        self.transformed_dictionary_dense_general_result_value_for_column(key_id, state, column)
            .map(GroupedAggregateOrderValue::Json)
    }

    fn sort_transformed_dictionary_dense_general_candidates(
        &self,
        candidates: &mut [TransformedDictionaryDenseGeneralOrderCandidate],
    ) {
        candidates.sort_by(|left, right| {
            self.compare_transformed_dictionary_dense_general_candidates(left, right)
        });
    }

    fn compare_transformed_dictionary_dense_general_candidates(
        &self,
        left: &TransformedDictionaryDenseGeneralOrderCandidate,
        right: &TransformedDictionaryDenseGeneralOrderCandidate,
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
        self.string_interner
            .value(left.key_id)
            .unwrap_or_default()
            .cmp(self.string_interner.value(right.key_id).unwrap_or_default())
    }

    fn capillary_select_transformed_dictionary_dense_general_candidates(
        &self,
        candidates: &mut Vec<TransformedDictionaryDenseGeneralOrderCandidate>,
        retained_cap: usize,
    ) {
        if retained_cap >= candidates.len() {
            return;
        }
        if retained_cap == 0 {
            candidates.clear();
            return;
        }
        candidates.select_nth_unstable_by(retained_cap, |left, right| {
            self.compare_transformed_dictionary_dense_general_candidates(left, right)
        });
        candidates.truncate(retained_cap);
    }
}
