//! An eager, resident IN index can serve independent aggregation ranges.
//! A guard must still decide whether the inner input is opened at all.

use super::*;
use crate::relational_query::{VortexRelationalSubquery, VortexRelationalSubqueryKind};

fn filtered(
    input: VortexRelationalPlan,
    relation: VortexRelationalPlan,
    negated: bool,
    evaluation_guard: Option<Expression>,
) -> VortexRelationalPlan {
    let predicate = VortexRelationalPlan::Subquery(Box::new(VortexRelationalSubquery {
        input,
        relation,
        kind: VortexRelationalSubqueryKind::In {
            columns: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("k").unwrap(),
                right: ColumnRef::new("n").unwrap(),
            }],
        },
        evaluation_guard,
        correlation: Vec::new(),
        output_column: "marker".into(),
        negated,
    }));
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: predicate,
        predicate: column("marker"),
    }))
}

#[test]
fn membership_between_a_join_and_grouped_distinct_keeps_multiplicity_and_order() {
    let keys = (0..32_771).map(|i| Some(i % 4)).collect::<Vec<_>>();
    let fact = grouped_key_fixture(&keys, 4096);
    let dimension = key_fixture(&[Some(2), Some(1), Some(0), Some(2), None]);
    let excluded = key_fixture(&[Some(1), Some(1), Some(4)]);
    let probe = project(
        joined(&fact, &dimension, JoinKind::Inner),
        &[("right_n", "k"), ("left_other", "v")],
    );
    let selected = filtered(probe, excluded.scan(&[], None), true, None);
    let plan = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: project(selected, &[("k", "group_key"), ("v", "value")]),
        group_by: vec![ColumnRef::new("group_key").unwrap()],
        grouping_sets: None,
        measures: vec![
            VortexSimpleAggregateMeasure::new(
                "count_distinct",
                Some(ColumnRef::new("value").unwrap()),
                "n".into(),
            ),
            VortexSimpleAggregateMeasure::new("count", None, "pairs".into()),
        ],
    }));
    for lanes in [1, 4] {
        let prepared = prepare_with_resources(
            &[&fact, &dimension, &excluded],
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        );
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [
                json!({"group_key":0,"n":8193,"pairs":8193}),
                json!({"group_key":2,"n":8193,"pairs":16386}),
            ]
        );
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.subquery_build_rows_detached, 3);
        assert_eq!(report.replay_passes, 0);
        assert_eq!(report.operator_workers, lanes as u64);
        assert_eq!(report.persistent_aggregate_states > 1, lanes > 1);
        assert!(report.end_of_input_observed && report.output_ownership_detached);
        drop(result);
        // The first read can replace declaration metadata with cached pages.
        // A cancelled repeat must release all of its temporary ownership.
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let cancel = CancellationToken::default();
        assert!(
            prepared
                .for_each_batch(&cancel, |_, ctx| {
                    cancel.cancel();
                    ctx.check_cancelled()
                })
                .is_err()
        );
        assert!(cancel.is_cancelled());
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
        let memory = prepared.session.shared_memory_pool();
        drop(prepared);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn scan_membership_keeps_unknown_empty_and_inactive_predicates_distinct() {
    let keys = [None, Some(1), Some(2), Some(3)].repeat(8192);
    let fact = grouped_key_fixture(&keys, 4096);
    let lookup = key_fixture(&[Some(2), Some(2), None]);
    for (negated, empty, guarded, rows) in [
        (false, false, false, 8192),
        (true, false, false, 0),
        (true, true, false, keys.len()),
        (true, false, true, 0),
    ] {
        let relation = if empty {
            VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
                input: lookup.scan(&[], None),
                predicate: cmp_i64("other", ComparisonOp::Lt, 0),
            }))
        } else {
            lookup.scan(&[], None)
        };
        let input = project(fact.scan(&[], None), &[("n", "k"), ("other", "id")]);
        let guard = guarded.then(|| cmp_i64("id", ComparisonOp::Lt, 0));
        let plan = aggregate(filtered(input, relation, negated, guard), false);
        let prepared = prepare_with_resources(
            &[&fact, &lookup],
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap(),
        );
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), [json!({"rows":rows})]);
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(
            report.subquery_build_rows_detached,
            if guarded || empty { 0 } else { 3 }
        );
        assert_eq!(report.persistent_aggregate_states > 1, !guarded);
        drop(result);
        let memory = prepared.session.shared_memory_pool();
        drop(prepared);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
