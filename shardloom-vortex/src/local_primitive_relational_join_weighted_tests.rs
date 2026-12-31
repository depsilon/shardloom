//! Both the selective and dense arms must preserve exact encounter order,
//! right duplicates and every matched group, including a zero total.
use super::*;
use crate::relational_query::VortexRelationalFilter;
use shardloom_core::{ComparisonOp, ScalarValue};

fn col(name: &str) -> Expression {
    Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap())
}

fn number(n: i64) -> Expression {
    Expression::literal(ExprId::new("value").unwrap(), ScalarValue::Int64(n))
}

fn compare(name: &str, op: ComparisonOp, n: i64) -> Expression {
    Expression::new(
        ExprId::new("criterion").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(col(name)),
            op,
            right: Box::new(number(n)),
        },
    )
}

fn conditional(name: &str, op: ComparisonOp) -> (String, Expression) {
    (
        name.to_owned(),
        Expression::new(
            ExprId::new(name).unwrap(),
            ExpressionKind::FunctionCall {
                name: "case_when".to_owned(),
                args: vec![compare("priority", op, 1), number(1), number(0)],
            },
        ),
    )
}

fn example(dense: bool, ordered: bool) -> ([Fixture; 2], VortexRelationalPlan) {
    // The first occurrence of bucket 20 is unmatched. The last key
    // reappears after a long ordered prefix of unrelated build rows.
    let detail = [
        Some(-9_i64),
        Some(2),
        Some(2),
        Some(2),
        Some(8),
        Some(8),
        Some(11),
        None,
        Some(11),
        Some(12),
    ];
    let buckets = [
        Some(20_i64),
        Some(10),
        Some(10),
        Some(30),
        Some(20),
        Some(20),
        None,
        Some(40),
        None,
        Some(50),
    ];
    let n = if dense { 4097 } else { detail.len() };
    let facts = Fixture::new(
        StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_option_iter((0..n).map(|i| detail.get(i).copied().flatten()))
                    .into_array(),
            ),
            (
                "section",
                PrimitiveArray::from_option_iter((0..n).map(|i| buckets.get(i).copied().flatten()))
                    .into_array(),
            ),
            (
                "accept",
                PrimitiveArray::from_iter((0..n).map(|i| i64::from(i != 9))).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        if dense { 521 } else { 3 },
    );
    let code = |i| match i {
        0 | 1 => Some(2_i64),
        2 => Some(8),
        3 => Some(11),
        ROWS if !ordered => Some(2),
        _ => Some(200 + i64::try_from(i).unwrap()),
    };
    let labels = Fixture::new(
        StructArray::from_fields(&[
            (
                "code",
                PrimitiveArray::from_option_iter((0..=ROWS).map(code)).into_array(),
            ),
            (
                "flag",
                PrimitiveArray::from_option_iter((0..=ROWS).map(|i| match i {
                    0 | 3 | ROWS => Some(1_i64),
                    2 => None,
                    _ => Some(3),
                }))
                .into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        1024,
    );
    let query = query(&facts, &labels);
    ([facts, labels], query)
}

fn query(facts: &Fixture, labels: &Fixture) -> VortexRelationalPlan {
    let left = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: facts.scan(),
        predicate: compare("accept", ComparisonOp::Eq, 1),
    }));
    let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left,
        right: labels.scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("id").unwrap(),
            right: ColumnRef::new("code").unwrap(),
        }],
        columns: vec![
            column(Side::Right, "flag", "priority"),
            column(Side::Left, "section", "category"),
        ],
    }));
    let project = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: join,
        expressions: vec![
            conditional("different", ComparisonOp::NotEq),
            ("grp".into(), col("category")),
            conditional("same", ComparisonOp::Eq),
        ],
    }));
    aggregate(
        project,
        &["grp"],
        vec![
            measure("sum", Some("same"), "hi"),
            measure("count", None, "n"),
            measure("sum", Some("different"), "lo"),
        ],
    )
}

#[test]
fn conditional_weights_recover_after_passing_the_last_ordered_key() {
    let facts = Fixture::new(
        StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_iter((0..257_i64).map(|i| 2 * i)).into_array(),
            ),
            (
                "section",
                PrimitiveArray::from_iter((0..257_i64).map(|i| i % 2)).into_array(),
            ),
            (
                "accept",
                PrimitiveArray::from_iter([1_i64; 257]).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        127,
    );
    let ids = (0..i64::try_from(ROWS).unwrap())
        .map(Some)
        .chain([Some(2), Some(4), None]);
    let flags = std::iter::repeat_n(Some(1_i64), ROWS).chain([None, Some(3), Some(1)]);
    let labels = Fixture::new(
        StructArray::from_fields(&[
            ("code", PrimitiveArray::from_option_iter(ids).into_array()),
            ("flag", PrimitiveArray::from_option_iter(flags).into_array()),
        ])
        .unwrap()
        .into_array(),
        1024,
    );
    let plan = query(&facts, &labels);
    let prepared = prepare_relational(&plan, with_lanes(4)).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [
            json!({"grp":0,"hi":129.0,"lo":1.0,"n":130}),
            json!({"grp":1,"hi":128.0,"lo":0.0,"n":129}),
        ]
    );
    let work = &result.execution.native_io_certificate.join_work;
    assert_eq!(work.runtime_filter.ordered_range_rows, 257);
    assert_eq!(work.direct_aggregate.match_rows, 259);
}

#[test]
fn conditional_weights_restore_first_match_zero_groups_and_late_duplicates() {
    for (dense, ordered) in [(false, true), (false, false), (true, false)] {
        let (_owners, plan) = example(dense, ordered);
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let high = if ordered { 1.0 } else { 2.0 };
            let n = if ordered { 2 } else { 3 };
            assert_eq!(
                json_rows(&result),
                [
                    json!({"grp":10,"hi":2.0*high,"lo":2.0,"n":2*n}),
                    json!({"grp":30,"hi":high,"lo":1.0,"n":n}),
                    json!({"grp":20,"hi":0.0,"lo":0.0,"n":2}),
                    json!({"grp":null,"hi":2.0,"lo":0.0,"n":2}),
                ]
            );
            let proof = &result.execution.native_io_certificate;
            assert!(proof.is_certified() && !proof.fallback_attempted);
            let direct = &proof.join_work.direct_aggregate;
            if dense {
                assert_eq!(direct.match_rows, 0);
                // The build has ROWS + 1 rows. Key 2 occurs three times.
                assert_eq!(proof.join_work.runtime_filter.build_keys, ROWS as u64 - 1);
            } else {
                assert_eq!(direct.match_rows, 3 * n + 4);
                assert_eq!(proof.join_work.runtime_filter.build_keys, 4);
            }
            drop(result);
            assert_eq!(
                before,
                prepared.snapshot().reserved_without_source_segment_cache()
            );
        }
    }
}

#[test]
fn conditional_join_releases_on_cancel_and_declines_under_pressure() {
    let (_owners, plan) = example(false, false);
    let prepared = prepare_relational(&plan, with_lanes(1)).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let err = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(err.to_string().contains("execution cancelled"));
    assert_eq!(
        before,
        prepared.snapshot().reserved_without_source_segment_cache()
    );
    let pool = prepared.session.memory();
    let budget = pool.snapshot();
    let pressure = pool
        .reserve(budget.limit_bytes - budget.reserved_bytes - (12 << 20))
        .unwrap();
    let ordinary = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        ordinary
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate
            .match_rows,
        0
    );
    drop(pressure);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate
            .match_rows,
        13
    );
    assert_eq!(json_rows(&ordinary), json_rows(&result));
    drop((ordinary, result));
    assert_eq!(
        before,
        prepared.snapshot().reserved_without_source_segment_cache()
    );
}
