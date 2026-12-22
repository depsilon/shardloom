//! These plans bypass SQL. Product reduction must be a property of native
//! binding, with the original disjunction evaluated for each surviving pair.
use super::*;
use shardloom_core::{BinaryOp, ComparisonOp, ExprId, Expression, ExpressionKind};

fn eq(a: &str, b: &str) -> Expression {
    Expression::new(
        ExprId::new("compare").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(column(a)),
            op: ComparisonOp::Eq,
            right: Box::new(column(b)),
        },
    )
}

fn or(left: Expression, right: Expression) -> Expression {
    Expression::new(
        ExprId::new("or").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(left),
            op: BinaryOp::Or,
            right: Box::new(right),
        },
    )
}

#[test]
fn parquet_join_product_binds_only_required_equalities_and_keeps_original_residual() {
    use crate::relational_query::VortexRelationalFilter;
    let left = key_fixture(&[Some(4), None, Some(7), Some(4)]);
    let right = key_fixture(&[Some(4), Some(4), None, Some(7)]);
    let direct = || eq("left_n", "right_n");
    let reversed = || eq("right_n", "left_n");
    let restricted = or(
        and_expr(direct(), cmp_i64("right_other", ComparisonOp::Eq, 1)),
        and_expr(reversed(), cmp_i64("left_other", ComparisonOp::Eq, 2)),
    );
    let either = or(direct(), eq("right_other", "left_other"));
    let all = vec![(0, 0), (0, 1), (2, 3), (3, 0), (3, 1)];
    for (predicate, expected, kind) in [
        (and_expr(direct(), reversed()), all, JoinKind::Inner),
        (restricted, vec![(0, 1), (2, 3), (3, 1)], JoinKind::Inner),
        (
            either,
            vec![
                (0, 0),
                (0, 1),
                (1, 1),
                (2, 2),
                (2, 3),
                (3, 0),
                (3, 1),
                (3, 3),
            ],
            JoinKind::Cross,
        ),
    ] {
        let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: joined(&left, &right, JoinKind::Cross),
            predicate,
        }));
        let prepared = prepare(&[&left, &right], &plan);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound plan")
        };
        let mut node = root.as_ref();
        while let NodeKind::Filter { input, .. } | NodeKind::Pipeline { input, .. } = &node.kind {
            node = input;
        }
        let NodeKind::Join { spec, .. } = &node.kind else {
            panic!("expected a join")
        };
        assert_eq!(spec.kind, kind);
        if kind == JoinKind::Inner {
            assert_eq!(spec.left_keys, ["n"]);
            assert_eq!(spec.right_keys, ["n"]);
        } else {
            assert!(spec.left_keys.is_empty() && spec.right_keys.is_empty());
        }
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let mut pairs = json_rows(&output)
            .into_iter()
            .map(|r| {
                (
                    r["left_other"].as_u64().unwrap(),
                    r["right_other"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        pairs.sort_unstable();
        assert_eq!(pairs, expected);
    }
}

#[test]
fn nonadjacent_keys_preserve_product_order_without_building_a_cartesian_prefix() {
    use crate::relational_query::VortexRelationalFilter;
    let a = key_fixture(&[Some(9), Some(1)]);
    let b = key_fixture(&[Some(2), Some(1), Some(0), Some(2)]);
    let c = key_fixture(&[Some(9), Some(1), Some(9), None]);
    let columns = [
        (Side::Left, "left_n", "ak"),
        (Side::Left, "left_other", "ai"),
        (Side::Left, "right_n", "bk"),
        (Side::Left, "right_other", "bi"),
        (Side::Right, "n", "ck"),
        (Side::Right, "other", "ci"),
    ]
    .into_iter()
    .map(|(side, name, alias)| VortexRelationalJoinColumn {
        side,
        column: ColumnRef::new(name).unwrap(),
        output_column: alias.into(),
    })
    .collect();
    let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: joined(&a, &b, JoinKind::Cross),
            right: c.scan(&[], None),
            kind: JoinKind::Cross,
            keys: vec![],
            condition: None,
            columns,
        })),
        predicate: and_expr(eq("ak", "ck"), eq("ci", "bk")),
    }));
    let prepared = prepare(&[&a, &b, &c], &plan);
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("expected a bound product")
    };
    let NodeKind::Join { spec, right, .. } = &root.kind else {
        panic!("expected the outer equijoin")
    };
    assert_eq!(spec.kind, JoinKind::Inner);
    assert_eq!(spec.left_keys, ["n"]);
    assert_eq!(spec.right_keys, ["ck"]);
    let NodeKind::Join { spec, .. } = &right.kind else {
        panic!("expected a keyed right subtree")
    };
    assert_eq!(spec.kind, JoinKind::Inner);
    assert_eq!(spec.left_keys, ["n"]);
    assert_eq!(spec.right_keys, ["other"]);
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let positions = json_rows(&output)
        .into_iter()
        .map(|row| ["ai", "bi", "ci"].map(|key| row[key].as_i64().unwrap()))
        .collect::<Vec<_>>();
    assert_eq!(positions, [[0, 0, 2], [0, 2, 0], [0, 3, 2], [1, 1, 1]]);
}

#[test]
fn product_does_not_absorb_disjuncts_that_can_raise_an_error() {
    use crate::relational_query::VortexRelationalFilter;
    use shardloom_core::ScalarValue;
    let left = key_fixture(&[Some(1)]);
    let right = key_fixture(&[Some(1)]);
    let id = || ExprId::new("constant").unwrap();
    let int = |v| Expression::literal(id(), ScalarValue::Int64(v));
    let sum = Expression::new(
        id(),
        ExpressionKind::Binary {
            left: Box::new(int(i64::MAX)),
            op: BinaryOp::Add,
            right: Box::new(int(1)),
        },
    );
    let overflow = Expression::new(
        id(),
        ExpressionKind::Compare {
            left: Box::new(sum),
            op: ComparisonOp::Eq,
            right: Box::new(int(0)),
        },
    );
    let key = eq("left_n", "right_n");
    let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: joined(&left, &right, JoinKind::Cross),
        predicate: or(key.clone(), and_expr(key, overflow)),
    }));
    let prepared = prepare(&[&left, &right], &plan);
    let failure = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("overflow must remain observable");
    assert!(failure.to_string().contains("overflow"), "{failure}");
}

#[test]
fn product_order_demand_flows_through_a_keyed_left_join_and_stops_at_a_limit() {
    use crate::relational_query::{VortexRelationalFilter, VortexRelationalLimit};
    let a = key_fixture(&[Some(2), Some(1)]);
    let b = key_fixture(&[Some(1), Some(1), Some(2), None]);
    let c = key_fixture(&[Some(1), Some(1), None]);
    for prefix in [false, true] {
        let mut product = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: joined(&a, &b, JoinKind::Cross),
            predicate: eq("left_n", "right_n"),
        }));
        if prefix {
            product = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
                input: product,
                offset: 0,
                count: 1,
            }));
        }
        let outer = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            kind: JoinKind::Left,
            left: product,
            right: c.scan(&[], None),
            condition: None,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("left_n").unwrap(),
                right: ColumnRef::new("n").unwrap(),
            }],
            columns: vec![VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("left_other").unwrap(),
                output_column: "left_other".to_owned(),
            }],
        }));
        let prepared = prepare(&[&a, &b, &c], &aggregate(outer, false));
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound plan")
        };
        let NodeKind::Aggregate { input, .. } = &root.kind else {
            panic!("expected aggregation")
        };
        let NodeKind::Join { left, spec, .. } = &input.kind else {
            panic!("expected left join")
        };
        assert_eq!(spec.kind, JoinKind::Left);
        if !prefix {
            let NodeKind::Join { spec, .. } = &left.kind else {
                panic!("expected keyed product")
            };
            assert_eq!(spec.kind, JoinKind::Inner);
            // The larger input streams, so the smaller left payload is a build column.
            assert!(
                spec.visible_columns()
                    .any(|(name, side, _)| name == "left_other" && side == Side::Right)
            );
        }
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&output),
            [json!({"rows": if prefix { 1 } else { 5 }})]
        );
    }
}

#[test]
fn parquet_join_applies_grouped_membership_to_equal_probe_key_before_expansion() {
    let a = key_fixture(&[Some(2), Some(2), Some(3), None]);
    let b = key_fixture(&[Some(2), Some(2), Some(3), None]);
    let c = key_fixture(&[Some(2), Some(2), None]);
    for (parent, pushed) in [(JoinKind::Inner, true), (JoinKind::Left, false)] {
        let left = joined(&a, &b, parent);
        let VortexRelationalPlan::Join(ref product) = left else {
            unreachable!()
        };
        let columns = product
            .columns
            .iter()
            .map(|col| VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new(col.output_column.clone()).unwrap(),
                output_column: col.output_column.clone(),
            })
            .collect();
        let right = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
            input: c.scan(&[], None),
            group_by: vec![ColumnRef::new("n").unwrap()],
            grouping_sets: None,
            measures: vec![VortexSimpleAggregateMeasure::new(
                "count",
                None,
                "rows".to_owned(),
            )],
        }));
        let semi = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left,
            right,
            kind: JoinKind::LeftSemi,
            condition: None,
            columns,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("right_n").unwrap(),
                right: ColumnRef::new("n").unwrap(),
            }],
        }));
        let prepared = prepare(&[&a, &b, &c], &semi);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound plan")
        };
        let NodeKind::Join { left, spec, .. } = &root.kind else {
            panic!("expected join")
        };
        let NodeKind::Join { spec: inner, .. } = &left.kind else {
            panic!("expected nested join")
        };
        if pushed {
            assert_eq!(spec.kind, JoinKind::Inner);
            assert_eq!(inner.kind, JoinKind::LeftSemi);
            assert_eq!(inner.left_keys, ["n"]);
        } else {
            assert_eq!(spec.kind, JoinKind::LeftSemi);
            assert_eq!(inner.kind, JoinKind::Left);
        }
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let mut pairs = json_rows(&output)
            .into_iter()
            .map(|row| {
                (
                    row["left_other"].as_u64().unwrap(),
                    row["right_other"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        pairs.sort_unstable();
        assert_eq!(pairs, [(0, 0), (0, 1), (1, 0), (1, 1)]);
    }
}
