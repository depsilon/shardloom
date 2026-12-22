//! Verify admission and output on the shared plan, including typed callers
//! that supply keys separately from ON.
use super::*;

fn conditioned(
    left: &ParquetFixture,
    right: &ParquetFixture,
    kind: JoinKind,
    on: Expression,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(mut join) = joined(left, right, kind) else {
        unreachable!()
    };
    join.condition = Some(on);
    join.columns
        .retain(|field| field.column.as_str() == "other");
    for field in &mut join.columns {
        field.output_column = if field.side == Side::Left { "l" } else { "r" }.into();
    }
    VortexRelationalPlan::Join(join)
}

fn same(a: &str, b: &str) -> Expression {
    Expression::new(
        ExprId::new("same").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(column(a)),
            op: ComparisonOp::Eq,
            right: Box::new(column(b)),
        },
    )
}

#[test]
fn build_predicate_filters_only_non_preserved_builds_and_preserves_duplicate_positions() {
    let a = [Some(7), Some(2), Some(7), None, Some(9)];
    let b = [Some(2), Some(7), Some(7), None, Some(7), Some(3)];
    let left = key_fixture(&a);
    let right = key_fixture(&b);
    // Position 0 is filtered, so key 2 has no surviving match.
    let mut eligible = b;
    eligible[0] = None;
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
        JoinKind::Right,
        JoinKind::Full,
    ] {
        let filter = || cmp_i64("right.other", ComparisonOp::GtEq, 1);
        for condition in [
            filter(),
            and_expr(same("right.n", "left.n"), filter()),
            and_expr(filter(), same("left.n", "right.n")),
        ] {
            let plan = conditioned(&left, &right, kind, condition);
            let prepared = prepare(&[&left, &right], &plan);
            let PreparedRoot::Bound(root) = &prepared.root else {
                panic!("bound join")
            };
            let NodeKind::Join { spec, .. } = &root.kind else {
                panic!("join")
            };
            assert_eq!(
                spec.condition.is_some(),
                matches!(kind, JoinKind::Right | JoinKind::Full),
                "{kind:?}"
            );
            assert_eq!(
                !spec.right_key_fields.is_empty(),
                matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti)
            );
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                expected_pairs(&a, &eligible, kind),
                "{kind:?}"
            );
        }
    }
}

#[test]
fn build_predicate_keeps_non_key_pairs_and_fallible_expressions_at_match_time() {
    use shardloom_core::BinaryOp;
    let left = key_fixture(&[Some(2)]);
    let right = key_fixture(&[Some(1), Some(2)]);
    // Unmatched rows must never evaluate this overflowing subtraction.
    let difference = Expression::new(
        ExprId::new("difference").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(column("right.other")),
            op: BinaryOp::Subtract,
            right: Box::new(Expression::literal(
                ExprId::new("low").unwrap(),
                ScalarValue::Int64(i64::MIN),
            )),
        },
    );
    let overflow = Expression::new(
        ExprId::new("comparison").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(difference),
            op: ComparisonOp::Eq,
            right: Box::new(Expression::literal(
                ExprId::new("zero").unwrap(),
                ScalarValue::Int64(0),
            )),
        },
    );
    let unmatched = key_fixture(&[Some(3)]);
    let filter = || cmp_i64("right.other", ComparisonOp::GtEq, 0);
    for (probe, on) in [
        (&left, and_expr(same("left.other", "right.other"), filter())),
        (&left, and_expr(same("left.n", "right.other"), filter())),
        (&unmatched, overflow),
    ] {
        let plan = conditioned(probe, &right, JoinKind::Left, on);
        let prepared = prepare(&[probe, &right], &plan);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("bound join")
        };
        let NodeKind::Join { spec, .. } = &root.kind else {
            panic!("join")
        };
        assert!(spec.condition.is_some());
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), vec![json!({"l":0,"r":null})]);
    }
}
