//! Compare the bound owner as well as the actual first rows.
use super::*;
use serde_json::json;

fn assert_ordered_input(plan: &VortexRelationalPlan, groups: Option<&[&str]>) {
    let prepared = prepare_relational(plan, policy()).unwrap();
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("expected a bound relation");
    };
    let NodeKind::Sort { input, .. } = &root.kind else {
        panic!("expected an ordering barrier");
    };
    match (&input.kind, groups) {
        (
            NodeKind::Aggregate {
                spec,
                expansion: None,
                count_partial: false,
                ..
            },
            Some(names),
        ) => {
            assert!(spec.measures.is_empty());
            assert_eq!(spec.group_names.as_ref(), names);
            assert_eq!(input.fields, spec.fields);
        }
        (NodeKind::Unary { .. }, None) => {}
        _ => panic!("unexpected distinct owner"),
    }
}

#[test]
fn ordered_distinct_shares_groups_with_nulls_aliases_and_stable_ties() {
    let fixture = Fixture::new(
        keyed(
            &[
                Some(9),
                None,
                Some(9),
                Some(3),
                Some(9),
                None,
                Some(3),
                None,
            ],
            &[4, 6, 1, 2, 4, 6, 2, 1],
        ),
        2,
    );
    let projected = project(fixture.scan(), &[("amount", "v"), ("entity", "k")]);
    let keys = ["k", "v"];
    let distinct = unary(projected.clone(), request(Kind::DistinctRows, &keys));
    let ordered = sort(distinct.clone(), "k", false);
    assert_ordered_input(&ordered, Some(&keys));
    let grouped = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: projected,
        group_by: keys.map(|n| ColumnRef::new(n).unwrap()).into(),
        measures: vec![],
        grouping_sets: None,
    }));
    let reference = sort(grouped, "k", false);
    let expected = vec![
        json!({"k":3,"v":2}),
        json!({"k":9,"v":4}),
        json!({"k":9,"v":1}),
        json!({"k":null,"v":6}),
        json!({"k":null,"v":1}),
    ];
    assert_eq!(collect(&reference), expected);
    assert_eq!(collect(&ordered), expected);
    assert_eq!(collect(&range(ordered, 1, 3)), expected[1..4]);
    let streaming = prepare_relational(&distinct, policy()).unwrap();
    assert!(
        matches!(&streaming.root, PreparedRoot::Bound(root) if matches!(root.kind, NodeKind::Unary { .. }))
    );
    assert_eq!(collect(&distinct)[0], json!({"k":9,"v":4}));
}

#[test]
fn ordered_distinct_keeps_observation_limits_predicates_and_other_policies() {
    let fixture = Fixture::new(
        keyed(
            &[Some(5), Some(5), Some(2), Some(1), None],
            &[4, 3, 2, 1, 0],
        ),
        2,
    );
    let mut req = request(Kind::DistinctRows, &["entity"]);
    req.source_order_limit = Some(2);
    let prefix = sort(unary(fixture.scan(), req.clone()), "entity", false);
    assert_ordered_input(&prefix, None);
    assert_eq!(collect(&prefix), [json!({"entity":2}), json!({"entity":5})]);
    req.source_order_limit = None;
    let inner = range(unary(fixture.scan(), req.clone()), 0, 2);
    assert_eq!(collect(&sort(inner, "entity", false)), collect(&prefix));
    req.predicate = Some(shardloom_core::PredicateExpr::Compare {
        column: ColumnRef::new("amount").unwrap(),
        op: shardloom_core::ComparisonOp::GtEq,
        value: shardloom_core::StatValue::UInt64(3),
    });
    let filtered = sort(unary(fixture.scan(), req), "entity", false);
    assert_ordered_input(&filtered, None);
    assert_eq!(collect(&filtered), [json!({"entity":5})]);
    let mut last = request(Kind::DropDuplicateRows, &["entity", "amount"]);
    last.deduplicate_key_projection = Some(columns(&["entity"]));
    last.duplicate_keep = Keep::Last;
    let survivors = sort(unary(fixture.scan(), last), "entity", false);
    assert_ordered_input(&survivors, None);
    assert_eq!(collect(&survivors)[2], json!({"entity":5, "amount":3}));
}

#[test]
fn ordered_distinct_strict_signed_zero_retains_both_representatives() {
    let fixture = Fixture::new(
        StructArray::new(
            FieldNames::from(["x"]),
            vec![PrimitiveArray::from_iter([-0.0_f64, 0.0, -0.0, 0.0]).into_array()],
            4,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    let ordered = sort(
        unary(fixture.scan(), request(Kind::DistinctRows, &["x"])),
        "x",
        false,
    );
    assert_ordered_input(&ordered, None);
    let actual = collect(&ordered);
    assert_eq!(
        actual
            .iter()
            .map(|v| v["x"].as_f64().unwrap().to_bits())
            .collect::<Vec<_>>(),
        [(-0.0_f64).to_bits(), 0.0_f64.to_bits()]
    );
}

#[cfg(unix)]
#[test]
fn ordered_distinct_explicit_spill_and_cancelled_retry_keep_first_seen_ties() {
    let fixture = Fixture::new(
        keyed(
            &[Some(8), Some(1), Some(8), None, Some(8), None],
            &[5, 2, 4, 1, 5, 1],
        ),
        2,
    );
    let ordered = sort(
        unary(
            fixture.scan(),
            request(Kind::DistinctRows, &["entity", "amount"]),
        ),
        "entity",
        false,
    );
    let expected = collect(&ordered);
    let prepared = prepare_relational(&ordered, policy())
        .unwrap()
        .with_spill(
            crate::relational_query::VortexRelationalSpillPolicy::new(
                &fixture.0,
                64 << 20,
                1 << 20,
            )
            .unwrap(),
        )
        .unwrap();
    let original = prepared.snapshot().reserved_without_source_segment_cache();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(prepared.collect_jsonl(&cancelled).is_err());
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), expected);
    assert_eq!(result.execution.runtime.completed_executions, 1);
    assert!(
        result
            .execution
            .spill
            .as_ref()
            .unwrap()
            .owned_cleanup_completed
    );
    assert!(result.execution.native_io_certificate.is_certified());
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        original
    );
    assert_eq!(fs::read_dir(&fixture.0).unwrap().count(), 1);
}
