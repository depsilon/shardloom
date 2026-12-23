//! Machine-readable rendering for completed native join work.

use shardloom_core::native_join_work::NativeJoinWork;

// Strategy describes the shared consumer. Only the counters below
// establish whether any position reached it during this request.
pub(super) fn append(fields: &mut Vec<(String, String)>, prefix: &str, work: &NativeJoinWork) {
    let report = serde_json::json!({
        "schema_version": "shardloom.native_join_work.v1",
        "scope": "completed_native_join_work;runtime_filters_after_key_validation;rejected_rows_avoid_index_lookups_not_source_io;skew_counts_actual_contiguous_range_use;cyclic_counts_actual_witness_search;direct_aggregate_counts_exact_positions_consumed_without_joined_payloads",
        "runtime_filter": {
            "strategy": "exact_signed_key_positions_or_three_bit_bloom",
            "build_provenance": "completed_native_exact_key_index",
            "application_boundary": "validated_key;positive_bloom_requires_exact_native_equality",
            "considered": work.runtime_filter.considered,
            "admitted": work.runtime_filter.admitted,
            "consecutive_builds": work.runtime_filter.consecutive_builds,
            "ordered_range_builds": work.runtime_filter.ordered_range_builds,
            "ordered_range_rows": work.runtime_filter.ordered_range_rows,
            "ordered_range_bytes": work.runtime_filter.ordered_range_bytes,
            "declined_small": work.runtime_filter.declined_small,
            "declined_memory": work.runtime_filter.declined_memory,
            "build_keys": work.runtime_filter.build_keys,
            "retained_bytes": work.runtime_filter.retained_bytes,
            "probe_rows": work.runtime_filter.probe_rows,
            "rejected_rows": work.runtime_filter.rejected_rows,
            "index_lookups_avoided": work.runtime_filter.index_lookups_avoided,
        },
        "skew": {
            "strategy": "stable_build_ranges_or_compacted_duplicate_chains",
            "considered": work.skew.considered,
            "hot_groups": work.skew.hot_groups,
            "hot_rows": work.skew.hot_rows,
            "admitted_groups": work.skew.admitted_groups,
            "admitted_rows": work.skew.admitted_rows,
            "declined_memory": work.skew.declined_memory,
            "range_visits": work.skew.range_visits,
            "rows_visited": work.skew.rows_visited,
        },
        "cyclic": {
            "executions": work.cyclic.executions,
            "last_build_rows": work.cyclic.last_build_rows,
            "middle_build_rows": work.cyclic.middle_build_rows,
            "outer_rows": work.cyclic.outer_rows,
            "middle_visits": work.cyclic.middle_visits,
            "last_probes": work.cyclic.last_probes,
            "witness_exits": work.cyclic.witness_exits,
            "gathered_rows": work.cyclic.gathered_rows,
            "middle_payload_rows_validated": work.cyclic.middle_payload_rows_validated,
            "last_payload_rows_validated": work.cyclic.last_payload_rows_validated,
            "payload_cells_validated": work.cyclic.payload_cells_validated,
        },
        "direct_aggregate": {
            "strategy": "exact_join_positions_in_original_update_order",
            "chains_considered": work.direct_aggregate.chains_considered,
            "chains_declined_duplicates": work.direct_aggregate.chains_declined_duplicates,
            "chains_declined_representation": work.direct_aggregate.chains_declined_representation,
            "source_batches_direct": work.direct_aggregate.source_batches_direct,
            "source_batches_declined": work.direct_aggregate.source_batches_declined,
            "match_batches": work.direct_aggregate.match_batches,
            "match_rows": work.direct_aggregate.match_rows,
            "validated_cells": work.direct_aggregate.validated_cells,
            "aggregate_rows": work.direct_aggregate.aggregate_rows,
            "probe_filters_pushed": work.direct_aggregate.probe_filters_pushed,
        },
    });
    fields.push((format!("{prefix}_join_work_json"), report.to_string()));
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_core::native_join_work::{
        NativeCyclicExistenceWork, NativeJoinAggregateWork, NativeRuntimeFilterWork, NativeSkewWork,
    };

    #[test]
    #[allow(clippy::too_many_lines)] // One exhaustive public report with distinct values for every counter.
    fn join_work_json_preserves_all_child_counters_and_zero_values() {
        let work = NativeJoinWork {
            runtime_filter: NativeRuntimeFilterWork {
                considered: 1,
                admitted: 2,
                consecutive_builds: 38,
                ordered_range_builds: 39,
                ordered_range_rows: 40,
                ordered_range_bytes: 41,
                declined_small: 0,
                declined_memory: 4,
                build_keys: 5,
                retained_bytes: 6,
                probe_rows: 7,
                rejected_rows: 8,
                index_lookups_avoided: 9,
            },
            skew: NativeSkewWork {
                considered: 10,
                hot_groups: 11,
                hot_rows: 12,
                admitted_groups: 13,
                admitted_rows: 14,
                declined_memory: 15,
                range_visits: 16,
                rows_visited: 17,
            },
            cyclic: NativeCyclicExistenceWork {
                executions: 18,
                last_build_rows: 19,
                middle_build_rows: 20,
                outer_rows: 21,
                middle_visits: 22,
                last_probes: 23,
                witness_exits: 24,
                gathered_rows: 25,
                middle_payload_rows_validated: 26,
                last_payload_rows_validated: 27,
                payload_cells_validated: 28,
            },
            direct_aggregate: NativeJoinAggregateWork {
                chains_considered: 29,
                chains_declined_duplicates: 30,
                chains_declined_representation: 31,
                source_batches_direct: 32,
                source_batches_declined: 0,
                match_batches: 34,
                match_rows: 35,
                validated_cells: 36,
                aggregate_rows: 37,
                probe_filters_pushed: 38,
            },
        };
        let mut fields = Vec::new();

        append(&mut fields, "prepared", &work);

        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].0, "prepared_join_work_json");
        let value: serde_json::Value = serde_json::from_str(&fields[0].1).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "schema_version": "shardloom.native_join_work.v1",
                "scope": "completed_native_join_work;runtime_filters_after_key_validation;rejected_rows_avoid_index_lookups_not_source_io;skew_counts_actual_contiguous_range_use;cyclic_counts_actual_witness_search;direct_aggregate_counts_exact_positions_consumed_without_joined_payloads",
                "runtime_filter": {
                    "strategy": "exact_signed_key_positions_or_three_bit_bloom",
                    "build_provenance": "completed_native_exact_key_index",
                    "application_boundary": "validated_key;positive_bloom_requires_exact_native_equality",
                    "considered": 1,
                    "admitted": 2,
                    "consecutive_builds": 38,
                    "ordered_range_builds": 39,
                    "ordered_range_rows": 40,
                    "ordered_range_bytes": 41,
                    "declined_small": 0,
                    "declined_memory": 4,
                    "build_keys": 5,
                    "retained_bytes": 6,
                    "probe_rows": 7,
                    "rejected_rows": 8,
                    "index_lookups_avoided": 9,
                },
                "skew": {
                    "strategy": "stable_build_ranges_or_compacted_duplicate_chains",
                    "considered": 10,
                    "hot_groups": 11,
                    "hot_rows": 12,
                    "admitted_groups": 13,
                    "admitted_rows": 14,
                    "declined_memory": 15,
                    "range_visits": 16,
                    "rows_visited": 17,
                },
                "cyclic": {
                    "executions": 18,
                    "last_build_rows": 19,
                    "middle_build_rows": 20,
                    "outer_rows": 21,
                    "middle_visits": 22,
                    "last_probes": 23,
                    "witness_exits": 24,
                    "gathered_rows": 25,
                    "middle_payload_rows_validated": 26,
                    "last_payload_rows_validated": 27,
                    "payload_cells_validated": 28,
                },
                "direct_aggregate": {
                    "strategy": "exact_join_positions_in_original_update_order",
                    "chains_considered": 29,
                    "chains_declined_duplicates": 30,
                    "chains_declined_representation": 31,
                    "source_batches_direct": 32,
                    "source_batches_declined": 0,
                    "match_batches": 34,
                    "match_rows": 35,
                    "validated_cells": 36,
                    "aggregate_rows": 37,
                    "probe_filters_pushed": 38,
                },
            })
        );
    }
}
