//! A single conjunction can share a typed mask and expose literal bounds.
//! Neighboring operators and fallible predicates keep their input order.

use super::*;
use crate::relational_query::VortexRelationalLimit;
use shardloom_core::BinaryOp;

fn pair(a: &str, op: ComparisonOp, b: &str) -> Expression {
    compare(column(a), op, column(b))
}

fn compare(left: Expression, op: ComparisonOp, right: Expression) -> Expression {
    Expression::new(
        ExprId::new("condition").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(left),
            op,
            right: Box::new(right),
        },
    )
}

fn filter(input: VortexRelationalPlan, predicate: Expression) -> VortexRelationalPlan {
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter { input, predicate }))
}

fn literal(value: ScalarValue) -> Expression {
    Expression::literal(ExprId::new("bound").unwrap(), value)
}

#[test]
fn one_join_filter_binds_both_input_bounds_before_comparing_pairs() {
    let a = ParquetFixture::new();
    let b = ParquetFixture::new();
    for side_first in [false, true] {
        let left = and_expr(
            pair("left_n", ComparisonOp::Lt, "left_other"),
            pair("left_other", ComparisonOp::GtEq, "left_n"),
        );
        let right = pair("right_n", ComparisonOp::Lt, "right_other");
        let pairs = and_expr(left, right);
        let bounds = and_expr(
            cmp_i64("left_n", ComparisonOp::GtEq, 12),
            cmp_i64("right_other", ComparisonOp::GtEq, 112),
        );
        let predicate = if side_first {
            and_expr(pairs, bounds)
        } else {
            and_expr(bounds, pairs)
        };
        let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: joined(&a, &b, JoinKind::Inner),
            predicate,
        }));
        let prepared = prepare(&[&a, &b], &plan);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&result);
        assert_eq!(
            rows.iter()
                .map(|v| v["left_n"].as_i64().unwrap())
                .collect::<Vec<_>>(),
            [12, 13, 14, 15]
        );
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(
            (
                report.columnar_row_groups_total,
                report.columnar_row_groups_read
            ),
            (8, 2)
        );
        assert!(result.execution.native_io_certificate.is_certified());
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("bound join")
        };
        let NodeKind::Join { left, .. } = root.semantic_kind() else {
            panic!("join should own the filters")
        };
        let NodeKind::Filter { input, predicate } = left.semantic_kind() else {
            panic!("one comparison stage")
        };
        assert!(matches!(input.semantic_kind(), NodeKind::Scan { .. }));
        assert!(predicate.filter_recipe().is_some());
        assert!(matches!(
            predicate.kind,
            crate::local_primitives::native_relational_expression::Kind::Binary(
                _,
                BinaryOp::And,
                _
            )
        ));
    }
}

#[test]
fn mixed_scan_filter_maps_the_bound_through_aliases_but_keeps_prior_filters() {
    let src = ParquetFixture::new();
    let renamed = || project(src.scan(&[], None), &[("n", "other"), ("other", "n")]);
    let row = || pair("other", ComparisonOp::Lt, "n");
    let bound = || cmp_i64("other", ComparisonOp::GtEq, 12);
    for (plan, groups) in [
        (filter(renamed(), and_expr(row(), bound())), 1),
        (filter(renamed(), and_expr(bound(), row())), 1),
        (filter(filter(renamed(), row()), bound()), 4),
    ] {
        let prepared = src.prepare(&plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            (12..16)
                .map(|n| json!({"other":n,"n":n+100}))
                .collect::<Vec<_>>()
        );
        assert_eq!(
            result
                .execution
                .input
                .as_ref()
                .unwrap()
                .columnar_row_groups_read,
            groups
        );
        assert!(result.execution.native_io_certificate.is_certified());
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn nullable_pairs_share_the_middle_column_without_merging_unknowns() {
    let values =
        |cells: Vec<Option<i64>>| Arc::new(Int64Array::from(cells)) as arrow_array::ArrayRef;
    let source = ParquetFixture::with_batch_rows(
        RecordBatch::try_from_iter([
            (
                "a",
                values(vec![
                    Some(7),
                    None,
                    Some(1),
                    Some(1),
                    Some(1),
                    Some(4),
                    Some(2),
                    Some(3),
                ]),
            ),
            (
                "b",
                values(vec![
                    Some(8),
                    Some(2),
                    None,
                    Some(2),
                    Some(2),
                    Some(3),
                    Some(3),
                    Some(3),
                ]),
            ),
            (
                "c",
                values(vec![
                    Some(9),
                    Some(5),
                    Some(5),
                    None,
                    Some(4),
                    Some(5),
                    Some(7),
                    Some(8),
                ]),
            ),
        ])
        .unwrap(),
        EnabledStatistics::Chunk,
        2,
    );
    let bounds = || {
        and_expr(
            cmp_i64("c", ComparisonOp::GtEq, 4),
            cmp_i64("c", ComparisonOp::Lt, 9),
        )
    };
    let pairs = || {
        and_expr(
            pair("a", ComparisonOp::Lt, "b"),
            pair("b", ComparisonOp::Lt, "c"),
        )
    };
    for predicate in [and_expr(bounds(), pairs()), and_expr(pairs(), bounds())] {
        let plan = filter(source.scan(&[], None), predicate);
        for form in [plan.clone(), plan.compact_streaming()] {
            let result = source
                .prepare(&form)
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [json!({"a":1,"b":2,"c":4}), json!({"a":2,"b":3,"c":7})]
            );
        }
    }
}

#[test]
fn offset_and_limit_apply_before_the_mixed_filter() {
    let source = ParquetFixture::new();
    let limit = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: source.scan(&[], None),
        offset: 2,
        count: 3,
    }));
    let plan = filter(
        limit,
        and_expr(
            pair("n", ComparisonOp::Lt, "other"),
            cmp_i64("n", ComparisonOp::GtEq, 4),
        ),
    );
    for form in [plan.clone(), plan.compact_streaming()] {
        let result = source
            .prepare(&form)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&result);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["n"], 4);
    }
}

#[test]
fn a_late_error_in_the_first_term_survives_an_empty_bound() {
    let source = ParquetFixture::new();
    let add = Expression::new(
        ExprId::new("sum").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(column("n")),
            op: BinaryOp::Add,
            right: Box::new(literal(ScalarValue::Int64(i64::MAX - 14))),
        },
    );
    let predicate = and_expr(
        compare(add, ComparisonOp::Gt, column("other")),
        and_expr(
            pair("n", ComparisonOp::Lt, "other"),
            cmp_i64("n", ComparisonOp::Gt, 99),
        ),
    );
    let plan = filter(source.scan(&[], None), predicate);
    for form in [plan.clone(), plan.compact_streaming()] {
        let prepared = source.prepare(&form);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .expect("last row overflows");
        assert!(error.to_string().contains("overflow"), "{error}");
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn a_mixed_conjunction_cannot_hide_a_strict_float_error() {
    use arrow_array::Float64Array;
    let batch = RecordBatch::try_from_iter([
        (
            "x",
            Arc::new(Int64Array::from_iter_values(0..4)) as arrow_array::ArrayRef,
        ),
        (
            "a",
            Arc::new(Float64Array::from(vec![1., 2., 3., f64::NAN])),
        ),
        ("b", Arc::new(Float64Array::from(vec![2., 3., 4., 5.]))),
    ])
    .unwrap();
    let source = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 2);
    let comparison = || pair("a", ComparisonOp::Lt, "b");
    let input = filter(source.scan(&[], None), comparison());
    let reference = source
        .prepare(&input)
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("the comparison must reject NaN")
        .to_string();
    let plan = filter(
        source.scan(&[], None),
        and_expr(comparison(), cmp_i64("x", ComparisonOp::Lt, 2)),
    );
    for form in [plan.clone(), plan.compact_streaming()] {
        let prepared = source.prepare(&form);
        let Err(error) = prepared.collect_jsonl(&CancellationToken::default()) else {
            panic!("a later filter hid invalid input")
        };
        assert_eq!(error.to_string(), reference);
        assert_eq!(prepared.snapshot().completed_executions, 0);
    }
}
