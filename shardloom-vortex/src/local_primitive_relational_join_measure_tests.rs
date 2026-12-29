//! Arithmetic on matched rows must behave like the ordinary terminal
//! projection, including nulls, overflow and unused expressions.
use super::*;
use shardloom_core::BinaryOp;

fn joined() -> VortexRelationalPlan {
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: scan("fact"),
        right: scan("a"),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("a").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "value", "v"),
            column(Side::Right, "label", "factor"),
        ],
    }))
}

pub(super) fn arithmetic(
    alias: &str,
    left: &str,
    op: BinaryOp,
    right: &str,
) -> (String, Expression) {
    let operand = |name: &str| {
        Box::new(Expression::new(
            ExprId::new(name).unwrap(),
            ExpressionKind::Column(ColumnRef::new(name).unwrap()),
        ))
    };
    (
        alias.into(),
        Expression::new(
            ExprId::new(alias).unwrap(),
            ExpressionKind::Binary {
                left: operand(left),
                op,
                right: operand(right),
            },
        ),
    )
}

fn project(expressions: Vec<(String, Expression)>) -> VortexRelationalPlan {
    VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: joined(),
        expressions,
    }))
}

#[test]
fn calculated_measure_preserves_selected_nulls_and_skips_unmatched_overflow() {
    let plan = aggregate(
        project(vec![
            arithmetic("amount", "v", BinaryOp::Multiply, "factor"),
            arithmetic("also_amount", "v", BinaryOp::Multiply, "factor"),
        ]),
        &[],
        vec![
            measure("count", None, "n"),
            measure("count", Some("amount"), "valid"),
            measure("sum", Some("amount"), "total"),
            measure("avg", Some("also_amount"), "mean"),
        ],
    );
    let values = [
        Some(2),
        Some(3),
        None,
        Some(6),
        Some(i64::MAX),
        Some(i64::MAX),
        Some(9),
    ];
    for (duplicate, n, total) in [(false, 5_u32, 200.0), (true, 7, 320.0)] {
        let prepared = prepare_values(
            plan.clone(),
            duplicate,
            false,
            MemoryColumnValues::Int64(&values),
        );
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        for page in [1, 2, 7] {
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let mut rows = Vec::new();
            let result = prepared
                .for_each_json_batch(&CancellationToken::default(), page, 1 << 20, |batch| {
                    rows.extend(
                        serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                            .unwrap(),
                    );
                    Ok(())
                })
                .unwrap();
            assert_eq!(
                rows,
                [json!({"n":n,"valid":n-1,"total":total,"mean":total/f64::from(n-1)})]
            );
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                assert_eq!(counts.aggregate_calculated_column_rows, 0);
                assert_eq!(counts.aggregate_calculated_total_rows, u64::from(n));
            }
            assert_eq!(
                result
                    .native_io_certificate
                    .join_work
                    .direct_aggregate
                    .aggregate_rows,
                u64::from(n)
            );
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

#[test]
fn scalar_match_totals_share_positions_and_leave_observed_values_available_to_extrema() {
    for (function, expected) in [("sum", 400.0), ("max", 90.0)] {
        let plan = aggregate(
            project(vec![
                arithmetic("amount", "v", BinaryOp::Multiply, "factor"),
                arithmetic("extra", "factor", BinaryOp::Subtract, "v"),
            ]),
            &[],
            vec![
                measure(function, Some("amount"), "amount_stat"),
                measure("sum", Some("extra"), "difference"),
            ],
        );
        let prepared = prepare(plan, true);
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let mut rows = Vec::new();
        let result = prepared
            .for_each_json_batch(&CancellationToken::default(), 2, 1 << 20, |batch| {
                rows.extend(
                    serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                        .unwrap(),
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["amount_stat"].as_f64(), Some(expected));
        assert_eq!(rows[0]["difference"].as_f64(), Some(44.0));
        #[cfg(debug_assertions)]
        {
            let counts = observed.finish();
            assert_eq!(
                (
                    counts.aggregate_calculated_total_rows,
                    counts.aggregate_calculated_column_rows
                ),
                if function == "sum" { (14, 0) } else { (0, 14) }
            );
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn selected_calculation_failure_is_observable_even_for_count_all() {
    for (op, v, expected) in [
        (
            BinaryOp::Multiply,
            i64::MAX,
            "signed integer arithmetic overflow",
        ),
        (BinaryOp::Divide, 0, "division by zero"),
        (BinaryOp::Remainder, 0, "division by zero"),
    ] {
        let plan = aggregate(
            project(vec![arithmetic("hidden", "factor", op, "v")]),
            &[],
            vec![measure("count", None, "n")],
        );
        let prepared = prepare_values(
            plan,
            true,
            false,
            MemoryColumnValues::Int64NonNullable(&[1, 2, 3, 4, 5, 6, v]),
        );
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap();
        assert!(error.to_string().contains(expected), "{error}");
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn computed_group_keys_still_use_the_ordinary_projection() {
    let plan = aggregate(
        project(vec![arithmetic("key", "factor", BinaryOp::Add, "v")]),
        &["key"],
        vec![measure("count", None, "n")],
    );
    let prepared = prepare(plan, true);
    let mut rows = Vec::new();
    let result = prepared
        .for_each_json_batch(&CancellationToken::default(), 2, 1 << 20, |batch| {
            rows.extend(
                serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value()).unwrap(),
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(
        result
            .native_io_certificate
            .join_work
            .direct_aggregate
            .aggregate_rows,
        0
    );
    assert_eq!(
        rows,
        [
            json!({"key":12,"n":1}),
            json!({"key":13,"n":2}),
            json!({"key":24,"n":1}),
            json!({"key":16,"n":1}),
            json!({"key":19,"n":2}),
        ]
    );
}
