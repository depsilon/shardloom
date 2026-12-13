//! Resolve exact candidate labels and order the final text counts.

use super::super::{
    AggregateDistinctValue, AggregateGroupKey, AggregateValueTransform, GroupedAggregateStates,
    Result, STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_GROUP_CAP,
    STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_ROW_CAP, ShardLoomError, StringCountTopKCandidate,
    StringCountTopKHeavyHitterSketch, compare_string_count_topk_candidates,
    compare_string_count_value_to_topk_candidate, completed_result, json_object_insert_bool,
    json_object_insert_str, json_object_insert_u64, json_object_insert_usize, result_batch,
    string_count_topk_worst_retained_candidate_index,
};

impl GroupedAggregateStates<'_> {
    #[allow(clippy::too_many_lines)]
    pub(super) fn string_count_topk_heavy_hitter_result_row_count_and_summary(
        &self,
        limit: Option<usize>,
        group_by: &[&str],
        output: Option<&mut completed_result::CompletedRows>,
    ) -> Result<(usize, serde_json::Value)> {
        let Some(limit) = limit else {
            return Err(ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter aggregate requires a bounded ordered result; no fallback execution was attempted"
                    .to_string(),
            ));
        };
        let counts = self.string_count_topk_exact_counts.as_ref().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "local Vortex string top-K heavy-hitter exact counts were missing; no fallback execution was attempted"
                    .to_string(),
            )
        })?;
        let retained_cap = self.request.offset.saturating_add(limit);
        let mut retained = self.string_count_topk_candidates(counts, retained_cap)?;
        self.sort_string_count_topk_candidates(&mut retained);
        let available = retained.len().saturating_sub(self.request.offset);
        let row_count = available.min(limit);
        let _count_alias = self
            .state_template
            .count_star_measure_alias()
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K heavy-hitter output requires a count(*) measure alias; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
        let has_late_measures = self.string_count_topk_has_late_measures();
        let selected = result_batch::window(&retained, self.request.offset, row_count);
        let rows = result_batch::Rows::from_fn(
            output,
            &self.native_result_columns(),
            selected.len(),
            |row, column| {
                let candidate = &selected[row];
                if has_late_measures {
                    let value_id = self
                        .string_interner
                        .id(candidate.value.as_ref())
                        .ok_or_else(|| {
                            ShardLoomError::InvalidOperation(
                                "native string candidate is absent from the interner".into(),
                            )
                        })?;
                    let key =
                        AggregateGroupKey::single(AggregateDistinctValue::Utf8Interned(value_id));
                    let (key, group) = self.groups.get_key_value(&key).ok_or_else(|| {
                        ShardLoomError::InvalidOperation(
                            "native string candidate state is absent".into(),
                        )
                    })?;
                    return self.native_group_value(key, group, column);
                }
                if let Some(group) = self.group_columns.get(column) {
                    match group.transform {
                        AggregateValueTransform::Identity
                            if Some(column) == self.string_count_topk_string_group_index =>
                        {
                            Ok(result_batch::Value::Text(candidate.value.as_ref().into()))
                        }
                        AggregateValueTransform::ConstantInt(value)
                            if Some(column) != self.string_count_topk_string_group_index =>
                        {
                            Ok(result_batch::Value::Int(value))
                        }
                        _ => Err(ShardLoomError::InvalidOperation(
                            "native string result group cannot be reconstructed".into(),
                        )),
                    }
                } else {
                    Ok(result_batch::Value::UInt(candidate.count))
                }
            },
        )?;
        let functions = self.state_template.functions_summary();
        let threshold = self
            .string_count_topk_heavy_hitter_sketch
            .as_ref()
            .map(|sketch| self.string_count_topk_heavy_hitter_threshold(sketch))
            .transpose()?
            .unwrap_or(0);
        let late_measure_second_pass =
            has_late_measures && !self.string_count_topk_first_pass_late_measures;
        let group_output_strategy = if has_late_measures
            && self.string_count_topk_first_pass_exact_counts
            && self.string_count_topk_first_pass_late_measures
        {
            "proofbound_heavy_hitter_string_count_topk_first_pass_late_measure_exact"
        } else if has_late_measures {
            "proofbound_heavy_hitter_string_count_topk_late_measure_recount"
        } else if self.string_count_topk_first_pass_exact_counts {
            "proofbound_heavy_hitter_string_count_topk_first_pass_exact"
        } else {
            "proofbound_heavy_hitter_string_count_topk_late_recount"
        };
        let uniqueness_proof_status = if self.string_count_topk_first_pass_exact_counts {
            match self.string_count_topk_exact_counts_source {
                Some("complete_key_partition_topk") => {
                    "complete_key_partition_count_desc_utf8_asc_exact_topk"
                }
                Some("first_pass_dictionary_exact_histogram") => {
                    "proofbound_heavy_hitter_exact_first_pass_dictionary_histogram"
                }
                Some("first_pass_bounded_exact_mirror") => {
                    "proofbound_heavy_hitter_exact_first_pass_bounded_mirror"
                }
                Some("first_pass_retained_boundary_proof") => {
                    "proofbound_heavy_hitter_exact_first_pass_retained_boundary"
                }
                _ => "proofbound_heavy_hitter_exact_first_pass_no_eviction",
            }
        } else {
            "proofbound_heavy_hitter_exact_topk"
        };
        let exact_counts_source = self
            .string_count_topk_exact_counts_source
            .unwrap_or("candidate_recount_second_pass");
        let exact_mirror_disabled = self
            .string_count_topk_heavy_hitter_sketch
            .as_ref()
            .is_some_and(StringCountTopKHeavyHitterSketch::exact_mirror_disabled);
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
            "group_key_comparison_strategy": "proofbound_count_desc_string_asc",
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
            "string_count_topk_heavy_hitter_second_pass": !self.string_count_topk_first_pass_exact_counts,
            "string_count_topk_heavy_hitter_candidate_groups": counts.len(),
            "string_count_topk_heavy_hitter_capacity": self.string_count_topk_heavy_hitter_capacity(),
            "string_count_topk_heavy_hitter_threshold": threshold,
            "string_count_topk_heavy_hitter_exact_proof": true,
            "string_count_topk_heavy_hitter_exact_counts_source": exact_counts_source,
            "string_count_topk_candidate_id_prefilter": self.string_count_topk_candidate_id_prefilter,
            "values": rows.values,
        });
        json_object_insert_str(
            &mut payload,
            "topk_retention_strategy",
            "cached_worst_string_count_retained_window",
        )?;
        if self.has_count_distinct() {
            json_object_insert_str(
                &mut payload,
                "distinct_state_strategy",
                if self.string_count_topk_first_pass_late_measures {
                    "proofbound_first_pass_late_measure_exact"
                } else {
                    "proofbound_candidate_late_measure_exact"
                },
            )?;
        }
        json_object_insert_usize(
            &mut payload,
            "string_count_topk_exact_mirror_capacity",
            self.string_count_topk_exact_mirror_capacity(),
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_exact_mirror_used",
            exact_counts_source == "first_pass_bounded_exact_mirror",
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_exact_mirror_disabled",
            exact_mirror_disabled,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_enabled",
            self.string_count_topk_first_pass_exact_histogram_enabled,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_promoted",
            exact_counts_source == "first_pass_dictionary_exact_histogram",
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_disabled",
            self.string_count_topk_first_pass_exact_histogram_disabled,
        )?;
        json_object_insert_usize(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_entries",
            self.string_count_topk_first_pass_exact_histogram_entries(),
        )?;
        json_object_insert_usize(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_entry_budget",
            self.string_count_topk_first_pass_exact_histogram_entry_budget,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_input_rows",
            self.string_count_topk_first_pass_exact_histogram_input_rows,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_topk_first_pass_exact_histogram_input_values",
            self.string_count_topk_first_pass_exact_histogram_input_values,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_candidate_signature_prefilter",
            self.string_count_topk_candidate_signatures.is_some(),
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_dictionary_histogram_recount",
            self.string_count_topk_dictionary_histogram_recount,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_late_measure_second_pass",
            late_measure_second_pass,
        )?;
        json_object_insert_usize(
            &mut payload,
            "string_count_topk_late_measure_candidate_groups",
            self.groups.len(),
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_first_pass_late_measures",
            self.string_count_topk_first_pass_late_measures,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_topk_first_pass_late_measure_rows",
            self.string_count_topk_first_pass_late_measure_rows,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_topk_first_pass_late_measure_row_cap",
            STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_ROW_CAP,
        )?;
        json_object_insert_usize(
            &mut payload,
            "string_count_topk_first_pass_late_measure_group_cap",
            STRING_COUNT_TOPK_FIRST_PASS_LATE_MEASURE_GROUP_CAP,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_first_pass_late_measure_disabled",
            self.string_count_topk_first_pass_late_measure_disabled,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_dictionary_code_reuse",
            self.string_count_topk_dictionary_code_reuse,
        )?;
        json_object_insert_bool(
            &mut payload,
            "string_count_topk_candidate_code_prefilter",
            self.string_count_topk_candidate_code_prefilter,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_topk_candidate_free_chunks_skipped",
            self.string_count_topk_candidate_free_chunks_skipped,
        )?;
        json_object_insert_u64(
            &mut payload,
            "string_count_topk_candidate_free_rows_skipped",
            self.string_count_topk_candidate_free_rows_skipped,
        )?;
        json_object_insert_str(
            &mut payload,
            "string_count_topk_candidate_clone_strategy",
            "clone_only_surviving_retained_candidates",
        )?;
        Ok((row_count, payload))
    }

    #[allow(clippy::unused_self)]
    pub(super) fn string_count_topk_candidates(
        &self,
        counts: &rustc_hash::FxHashMap<u64, u64>,
        retained_cap: usize,
    ) -> Result<Vec<StringCountTopKCandidate>> {
        if retained_cap == 0 {
            return Ok(Vec::new());
        }
        let mut retained =
            Vec::<StringCountTopKCandidate>::with_capacity(retained_cap.min(counts.len()));
        let mut worst_retained_index = None;
        for (value_id, count) in counts {
            let count = *count;
            if retained.len() < retained_cap {
                let value = self.string_interner.value_arc(*value_id)?;
                retained.push(Self::string_count_topk_candidate(&value, count));
                if retained.len() == retained_cap {
                    worst_retained_index =
                        string_count_topk_worst_retained_candidate_index(&retained);
                }
                continue;
            }
            let Some(worst_index) = worst_retained_index else {
                continue;
            };
            let worst_candidate = retained.get(worst_index).ok_or_else(|| {
                ShardLoomError::InvalidOperation(
                    "local Vortex string top-K retained-window index was missing; no fallback execution was attempted"
                        .to_string(),
                )
            })?;
            if count < worst_candidate.count {
                continue;
            }
            let value = self.string_interner.value_arc(*value_id)?;
            if compare_string_count_value_to_topk_candidate(value.as_ref(), count, worst_candidate)
                == std::cmp::Ordering::Less
            {
                retained[worst_index] = Self::string_count_topk_candidate(&value, count);
                worst_retained_index = string_count_topk_worst_retained_candidate_index(&retained);
            }
        }
        Ok(retained)
    }

    fn string_count_topk_candidate(
        value: &std::sync::Arc<str>,
        count: u64,
    ) -> StringCountTopKCandidate {
        StringCountTopKCandidate {
            value: std::sync::Arc::clone(value),
            count,
        }
    }

    #[allow(clippy::unused_self)]
    pub(super) fn sort_string_count_topk_candidates(
        &self,
        retained: &mut [StringCountTopKCandidate],
    ) {
        retained.sort_by(compare_string_count_topk_candidates);
    }
}
