//! These plans bypass SQL. Product reduction must be a property of native
//! binding, with the original disjunction evaluated for each surviving pair.
use super::*;
use shardloom_core::{BinaryOp, ComparisonOp, ExprId, Expression, ExpressionKind};

#[path = "local_primitive_relational_join_domain_tests.rs"]
mod join_domain_tests;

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

fn nonadjacent_keys(
    a: VortexRelationalPlan,
    b: VortexRelationalPlan,
    c: VortexRelationalPlan,
) -> VortexRelationalPlan {
    use crate::relational_query::VortexRelationalFilter;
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
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: join_scans(a, b, JoinKind::Cross),
            right: c,
            kind: JoinKind::Cross,
            keys: vec![],
            condition: None,
            columns,
        })),
        predicate: and_expr(eq("ak", "ck"), eq("ci", "bk")),
    }))
}

fn integer_product(rows: i64, bounds: bool) -> super::super::super::Fixture {
    integer_keys(rows, rows, bounds)
}

fn integer_keys(rows: i64, domain: i64, bounds: bool) -> super::super::super::Fixture {
    use vortex::array::{IntoArray as _, arrays::PrimitiveArray, stats::Stat};
    let n = usize::try_from(rows).unwrap();
    let array = StructArray::new(
        FieldNames::from(["n", "other", "text"]),
        vec![
            PrimitiveArray::from_iter((0..rows).map(|i| i % domain)).into_array(),
            PrimitiveArray::from_iter(0..rows).into_array(),
            PrimitiveArray::from_iter(0..rows).into_array(),
        ],
        n,
        Validity::NonNullable,
    )
    .into_array();
    super::super::super::Fixture::with_strategy_statistics(
        array,
        n,
        vec![],
        crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(1),
        if bounds {
            vec![Stat::Min, Stat::Max, Stat::NullCount]
        } else {
            vec![]
        },
    )
}

fn product_leaf_rows(prepared: &PreparedVortexRelational) -> Vec<u64> {
    fn visit(node: &Node, prepared: &PreparedVortexRelational, out: &mut Vec<u64>) {
        match node.semantic_kind() {
            NodeKind::Join { left, right, spec } => {
                assert_eq!(spec.kind, JoinKind::Inner);
                assert_eq!(spec.left_keys.len(), 1);
                visit(left, prepared, out);
                visit(right, prepared, out);
            }
            NodeKind::Scan {
                source: ScanSource::File(index),
                ..
            } => out.push(prepared.sources[*index].file().row_count()),
            NodeKind::Aggregate { input, .. }
            | NodeKind::Filter { input, .. }
            | NodeKind::Pipeline { input, .. } => visit(input, prepared, out),
            _ => panic!("product lost its directly owned scan"),
        }
    }
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("expected bound product")
    };
    let mut out = Vec::new();
    visit(root, prepared, &mut out);
    out
}

#[test]
fn selective_products_compare_connected_builds_only_with_exact_held_bounds() {
    let b = integer_product(128, true);
    let c = integer_product(512, true);
    for (bounds, cap, change) in [(true, 4, true), (false, 4, false), (true, 3072, false)] {
        let a = integer_product(4096, bounds);
        let VortexRelationalPlan::Filter(mut f) = nonadjacent_keys(a.scan(), b.scan(), c.scan())
        else {
            unreachable!()
        };
        f.predicate = and_expr(f.predicate, cmp_i64("ai", ComparisonOp::Lt, cap));
        let raw = VortexRelationalPlan::Filter(f);
        let plan = aggregate(raw.clone(), false);
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let expected = if change {
            [512, 4096, 128]
        } else {
            [4096, 512, 128]
        };
        assert_eq!(
            product_leaf_rows(&prepared),
            expected,
            "bounds={bounds}, cap={cap}"
        );
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        for _ in 0..2 {
            let output = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let cert = &output.execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            #[cfg(feature = "native-plan-observation")]
            {
                let work: serde_json::Value = serde_json::from_str(
                    cert.source_pushdown_report
                        .proof_basis
                        .split_ascii_whitespace()
                        .find_map(|token| token.strip_prefix("native_completed_v1="))
                        .unwrap(),
                )
                .unwrap();
                let search = &work["product_search"];
                let counts = &work["counts"];
                assert_eq!(search["changed"], u64::from(change));
                assert_eq!(search["graphs"], u64::from(change));
                assert_eq!(
                    counts["retained_build_rows"],
                    if change { 132 } else { 640 }
                );
                if change {
                    assert_eq!(search["candidates"], 4);
                    assert_eq!(search["greedy_build_rows"], 640);
                    assert_eq!(search["estimated_build_rows"], 132);
                    assert_eq!(search["greedy_probes"], 8);
                    // The estimate precedes exact runtime restrictions.
                    assert_eq!(search["estimated_probes"], 516);
                    assert_eq!(counts["equality_probe_rows"], 8);
                    assert_eq!(counts["ordinary_join_rows"], 0);
                }
            }
            assert_eq!(json_rows(&output), [json!({"rows": cap.min(128)})]);
            drop(output);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
        if change {
            let ordered = prepare_relational(&raw, policy()).unwrap();
            assert_eq!(product_leaf_rows(&ordered), [4096, 128, 512]);
            let out = ordered
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let expected = (0..cap)
                .map(|i| json!({"ak":i,"ai":i,"bk":i,"bi":i,"ck":i,"ci":i}))
                .collect::<Vec<_>>();
            assert_eq!(json_rows(&out), expected);
        }
    }
}

#[test]
fn selective_products_preserve_known_duplicate_fanout_and_the_greedy_order() {
    let items = integer_product(4096, true);
    let links = integer_product(512, true);
    let dimension = integer_keys(128, 4, true);
    let VortexRelationalPlan::Filter(mut product) =
        nonadjacent_keys(items.scan(), dimension.scan(), links.scan())
    else {
        unreachable!()
    };
    product.predicate = and_expr(product.predicate, cmp_i64("ai", ComparisonOp::Lt, 4));
    let plan = aggregate(VortexRelationalPlan::Filter(product), false);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert_eq!(product_leaf_rows(&prepared), [4096, 512, 128]);
    #[cfg(feature = "native-plan-observation")]
    assert_eq!(prepared.product_search.graphs, 0);
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&output), [json!({"rows":128})]);
}

fn assert_ordered_product(prepared: &PreparedVortexRelational) {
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
fn nonadjacent_keys_preserve_product_order_without_building_a_cartesian_prefix() {
    let a = key_fixture(&[Some(9), Some(1)]);
    let b = key_fixture(&[Some(2), Some(1), Some(0), Some(2)]);
    let c = key_fixture(&[Some(9), Some(1), Some(9), None]);
    let plan = nonadjacent_keys(a.scan(&[], None), b.scan(&[], None), c.scan(&[], None));
    assert_ordered_product(&prepare(&[&a, &b, &c], &plan));
}

#[test]
fn held_files_without_row_counts_bind_connected_products_in_written_and_aggregate_order() {
    use super::super::indexed::Indexed;
    let source = |keys: &[Option<i64>]| {
        let file = Indexed::new();
        let batch = key_batch(keys);
        file.write(
            "keys.arrow",
            &[batch.slice(0, 1), batch.slice(1, keys.len() - 1)],
            None,
        );
        file
    };
    let a = source(&[Some(9), Some(1)]);
    let b = source(&[Some(2), Some(1), Some(0), Some(2)]);
    let c = source(&[Some(9), Some(1), Some(9), None]);
    let bind = |count| {
        prepare_relational_with_schema(policy(), |preparation| {
            let plan = nonadjacent_keys(
                a.scan(preparation)?,
                b.scan(preparation)?,
                c.scan(preparation)?,
            );
            Ok(if count { aggregate(plan, false) } else { plan })
        })
        .unwrap()
    };
    assert_ordered_product(&bind(false));
    let grouped = bind(true);
    let PreparedRoot::Bound(root) = &grouped.root else {
        panic!("expected a bound product")
    };
    let NodeKind::Aggregate { input, .. } = &root.kind else {
        panic!("expected grouped product")
    };
    let NodeKind::Join { spec, left, .. } = &input.kind else {
        panic!("expected an equijoin")
    };
    assert_eq!(spec.kind, JoinKind::Inner);
    assert!(matches!(&left.kind, NodeKind::Join { spec, .. } if spec.kind == JoinKind::Inner));
    let output = grouped
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&output), [json!({"rows": 4})]);
}

fn either_pair(first: &str, second: &str, a: i64, b: i64) -> Expression {
    let pair = |left, right| {
        and_expr(
            cmp_i64(first, ComparisonOp::Eq, left),
            cmp_i64(second, ComparisonOp::Eq, right),
        )
    };
    or(pair(a, b), pair(b, a))
}

#[test]
fn join_domains_prune_both_inputs_but_keep_the_correlated_residual() {
    use crate::relational_query::VortexRelationalFilter;
    let keys = [
        Some(1),
        Some(1),
        None,
        Some(3),
        Some(3),
        Some(3),
        Some(1),
        Some(1),
    ];
    let left = key_fixture(&keys);
    let right = key_fixture(&keys);
    for kind in [JoinKind::Inner, JoinKind::Cross] {
        let restriction = either_pair("left_other", "right_other", 0, 7);
        let predicate = if kind == JoinKind::Cross {
            and_expr(eq("left_n", "right_n"), restriction)
        } else {
            restriction
        };
        let input = joined(&left, &right, kind);
        let plan =
            VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter { input, predicate }));
        let prepared = prepare(&[&left, &right], &plan);
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let pairs = json_rows(&output)
            .into_iter()
            .map(|r| {
                (
                    r["left_other"].as_u64().unwrap(),
                    r["right_other"].as_u64().unwrap(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(pairs, [(0, 7), (7, 0)]);
        let report = output.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_row_groups_total, 8);
        assert_eq!(report.columnar_row_groups_read, 4);
        // Both inputs exclude the middle two groups during preparation.
        // Runtime probe pruning should have nothing left to do.
        assert_eq!(report.columnar_row_groups_pruned, 0);
        super::super::decisions_tests::assert_regions(
            &output,
            8,
            4,
            shardloom_core::native_io_decisions::NativeIoDecisionReason::ExclusionNotProved,
        );
    }
}

#[test]
fn join_domains_require_every_arm_and_respect_preserved_rows() {
    use crate::relational_query::VortexRelationalFilter;
    let keys = [
        Some(1),
        None,
        Some(2),
        Some(3),
        Some(4),
        Some(5),
        Some(6),
        Some(7),
    ];
    let left = key_fixture(&keys);
    let right = key_fixture(&keys);
    let from_other = |side: &str, value| cmp_i64(side, ComparisonOp::Eq, value);
    let condition = either_pair("left_other", "right_other", 0, 7);
    for (kind, predicate, expected) in [
        (
            JoinKind::Inner,
            or(condition.clone(), from_other("left_other", 4)),
            vec![4],
        ),
        (
            JoinKind::Left,
            or(condition.clone(), from_other("left_other", 1)),
            vec![1],
        ),
        (
            JoinKind::Full,
            or(condition.clone(), from_other("right_other", 6)),
            vec![6],
        ),
        (JoinKind::Left, condition.clone(), vec![]),
        (JoinKind::Full, condition, vec![]),
    ] {
        let plan = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: joined(&left, &right, kind),
            predicate,
        }));
        let prepared = prepare(&[&left, &right], &plan);
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let actual = json_rows(&output)
            .into_iter()
            .map(|r| r["left_other"].as_u64().unwrap())
            .collect::<Vec<_>>();
        assert_eq!(actual, expected);
        let report = output.execution.input.as_ref().unwrap();
        // Every inner arm requires left_other in (0, 4, 7). The final
        // arm permits any right value, so all four right groups remain.
        // A preserved input cannot use either restriction here.
        let expected_groups = if kind == JoinKind::Inner { 7 } else { 8 };
        assert_eq!(report.columnar_row_groups_read, expected_groups);
    }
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
    let restriction = either_pair("left_other", "right_other", 4, 5);
    let guarded = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: joined(&left, &right, JoinKind::Inner),
        predicate: and_expr(overflow.clone(), restriction),
    }));
    let failed = prepare(&[&left, &right], &guarded)
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(failed.to_string().contains("overflow"), "{failed}");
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

fn assert_membership_build_side(left: &Node, op: ComparisonOp) {
    let NodeKind::Join { spec, .. } = &left.kind else {
        panic!("expected equijoin")
    };
    assert_eq!(spec.kind, JoinKind::Inner);
    assert_eq!(
        spec.visible_columns()
            .find(|(name, _, _)| *name == "left_other")
            .unwrap()
            .1,
        if op == ComparisonOp::Eq {
            Side::Left
        } else {
            Side::Right
        }
    );
}

#[test]
fn existence_membership_preserves_aliases_multiplicity_and_prefix_order() {
    use crate::relational_query::{VortexRelationalFilter, VortexRelationalLimit};
    use JoinKind::{LeftAnti, LeftSemi};
    let a = key_fixture(&[Some(2), Some(1), None]);
    let b = key_fixture(&[Some(1), Some(2), Some(1), Some(1), None]);
    let c = key_fixture(&[Some(2), Some(1), Some(1), None]);
    let make = |kind, op, prefix| {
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
        let mut condition = eq("left.left_other", "right.other");
        let ExpressionKind::Compare { op: predicate, .. } = &mut condition.kind else {
            unreachable!()
        };
        *predicate = op;
        VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            kind,
            left: product,
            right: c.scan(&[], None),
            condition: Some(condition),
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("left_n").unwrap(),
                right: ColumnRef::new("n").unwrap(),
            }],
            columns: [("left_other", "probe"), ("right_other", "ordinal")]
                .map(|(name, alias)| VortexRelationalJoinColumn {
                    side: Side::Left,
                    column: ColumnRef::new(name).unwrap(),
                    output_column: alias.to_owned(),
                })
                .into(),
        }))
    };
    // The first key has only an equal witness. The second has both an
    // equal and an unequal witness across chunks and three matching rows.
    for (kind, op, prefix, expected) in [
        (LeftSemi, ComparisonOp::NotEq, false, 3),
        (LeftAnti, ComparisonOp::NotEq, false, 1),
        (LeftSemi, ComparisonOp::NotEq, true, 0),
        (LeftAnti, ComparisonOp::NotEq, true, 1),
        (LeftSemi, ComparisonOp::Eq, false, 4),
    ] {
        let plan = aggregate(make(kind, op, prefix), false);
        let prepared = prepare(&[&a, &b, &c], &plan);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound plan")
        };
        let NodeKind::Aggregate { input, .. } = &root.kind else {
            panic!("expected count")
        };
        let NodeKind::Join { left, .. } = &input.kind else {
            panic!("expected existence join")
        };
        if !prefix {
            assert_membership_build_side(left, op);
        }
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&output), [json!({"rows":expected})]);
        if !prefix && op != ComparisonOp::Eq {
            // Only the semi join can discard the null build key before
            // forming the product. Anti joins preserve unmatched rows.
            assert_eq!(
                output
                    .execution
                    .input
                    .as_ref()
                    .unwrap()
                    .join_build_rows_detached,
                if kind == LeftSemi { 2 } else { 3 },
                "{kind:?}"
            );
        }
    }
    // An ordinary consumer observes both the order and the column origins.
    let prepared = prepare(&[&a, &b, &c], &make(LeftSemi, ComparisonOp::LtEq, false));
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&output),
        [
            json!({"probe":0,"ordinal":1}),
            json!({"probe":1,"ordinal":0}),
            json!({"probe":1,"ordinal":2}),
            json!({"probe":1,"ordinal":3})
        ]
    );
}

fn grouped_membership(
    input: VortexRelationalPlan,
    c: &super::super::super::Fixture,
) -> VortexRelationalPlan {
    let VortexRelationalPlan::Join(product) = &input else {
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
        input: c.scan(),
        group_by: vec![ColumnRef::new("entity").unwrap()],
        grouping_sets: None,
        measures: vec![VortexSimpleAggregateMeasure::new(
            "count",
            None,
            "rows".to_owned(),
        )],
    }));
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: input,
        right,
        kind: JoinKind::LeftSemi,
        condition: None,
        columns,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("entity").unwrap(),
        }],
    }))
}
#[test]
fn held_membership_moves_across_proven_inputs_and_stops_at_unchecked_values() {
    use super::super::super::{Fixture, join, keyed, policy};
    use vortex::array::{IntoArray as _, arrays::VarBinViewArray};

    let a = Fixture::new(keyed(&[Some(2), Some(2), Some(3), None], &[1, 2, 3, 4]), 2);
    let b = Fixture::new(keyed(&[Some(3), Some(2), None, Some(2)], &[4, 3, 2, 1]), 2);
    let c = Fixture::new(keyed(&[Some(2), Some(2), None], &[7, 8, 9]), 2);
    let text = Fixture::new(
        StructArray::new(
            FieldNames::from(["entity", "amount"]),
            vec![
                PrimitiveArray::from_iter([3_u64, 2, 1, 2]).into_array(),
                VarBinViewArray::from_iter_str(["no", "red", "no", "blue"]).into_array(),
            ],
            4,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    for (right, pushed) in [(&b, true), (&text, false)] {
        let VortexRelationalPlan::Join(mut product) = join(&a, right, JoinKind::Inner) else {
            unreachable!()
        };
        product.columns.push(VortexRelationalJoinColumn {
            side: Side::Right,
            column: ColumnRef::new("entity").unwrap(),
            output_column: "k".to_owned(),
        });
        let semi = grouped_membership(VortexRelationalPlan::Join(product), &c);
        let prepared = prepare_relational(&semi, policy()).unwrap();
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
            assert_eq!(inner.left_keys, ["entity"]);
        } else {
            assert_eq!(spec.kind, JoinKind::LeftSemi);
            assert_eq!(inner.kind, JoinKind::Inner);
        }
        let output = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&output);
        assert_eq!(rows.len(), 4);
        assert!(rows.iter().all(|row| row["k"] == 2));
        let mut pairs = rows
            .iter()
            .map(|row| (row["debit"].as_u64().unwrap(), row["credit"].to_string()))
            .collect::<Vec<_>>();
        pairs.sort_unstable();
        let expected = if pushed {
            ["1", "3"]
        } else {
            ["\"blue\"", "\"red\""]
        };
        assert_eq!(
            pairs,
            [1, 2]
                .into_iter()
                .flat_map(|key| expected.map(|value| (key, value.to_owned())))
                .collect::<Vec<_>>()
        );
    }
}

fn decimal_build(proven: bool, last: i128) -> super::super::super::Fixture {
    use super::super::super::Fixture;
    use vortex::array::{IntoArray as _, arrays::DecimalArray, dtype::DecimalDType, stats::Stat};

    let amounts = StructArray::new(
        FieldNames::from(["entity", "amount"]),
        vec![
            PrimitiveArray::from_iter([2_u64, 1, 2, 3]).into_array(),
            if (-9999..=9999).contains(&last) {
                DecimalArray::from_option_iter(
                    [Some(270_i128), None, Some(-900), Some(last)],
                    DecimalDType::new(4, 2),
                )
                .into_array()
            } else {
                // An unchecked stored value must fail when its first match is observed.
                crate::native_provider_memory::decimal::fixture(
                    vortex::buffer::Buffer::copy_from([270_i128, 0, -900, last]),
                    DecimalDType::new(4, 2),
                    Validity::from_iter([true, false, true, true]),
                )
            },
        ],
        4,
        Validity::NonNullable,
    )
    .into_array();
    Fixture::with_strategy_statistics(
        amounts,
        4,
        vec![],
        crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(1),
        if proven {
            vec![Stat::Min, Stat::Max, Stat::NullCount]
        } else {
            vec![]
        },
    )
}

#[test]
fn held_grouped_build_narrows_proven_columns_and_keeps_hidden_checks() {
    use super::super::super::{Fixture, join, keyed, policy};

    let source = Fixture::new(keyed(&[Some(2), Some(2), Some(3), None], &[9, 4, 5, 6]), 2);
    for (proven, last) in [(true, 9999), (false, 9999), (false, 10000)] {
        let probe = decimal_build(proven, last);
        let VortexRelationalPlan::Join(mut outer) = join(&probe, &source, JoinKind::Left) else {
            unreachable!()
        };
        outer.right = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
            input: source.scan(),
            group_by: vec![ColumnRef::new("entity").unwrap()],
            grouping_sets: None,
            measures: vec![VortexSimpleAggregateMeasure::new(
                "min",
                Some(ColumnRef::new("amount").unwrap()),
                "amount".to_owned(),
            )],
        }));
        let plan = project(
            VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
                input: VortexRelationalPlan::Join(outer),
                predicate: cmp_i64("credit", ComparisonOp::Lt, 5),
            })),
            &[("credit", "winner")],
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound plan")
        };
        let mut node = root;
        loop {
            match &node.kind {
                NodeKind::Project { input, .. }
                | NodeKind::Filter { input, .. }
                | NodeKind::Pipeline { input, .. } => node = input,
                NodeKind::Join { left, spec, .. } => {
                    assert_eq!(node.fields.len(), 1);
                    assert_eq!(left.fields.len(), if proven { 1 } else { 2 });
                    assert_eq!(spec.retained.is_some(), !proven);
                    break;
                }
                _ => panic!("expected join below the filter"),
            }
        }
        let result = prepared.collect_jsonl(&CancellationToken::default());
        if last == 10000 {
            // The invalid decimal belongs to a row the parent filter removes.
            let error = result.err().expect("hidden decimal must still be checked");
            assert!(error.to_string().contains("precision"), "{error}");
        } else {
            assert_eq!(
                json_rows(&result.unwrap()),
                vec![json!({"winner":4}), json!({"winner":4})]
            );
        }
    }
}

#[test]
fn held_membership_can_filter_a_validated_join_before_fanout_but_not_hide_invalid_decimals() {
    use super::super::super::{Fixture, join, keyed, policy};
    use vortex::array::{IntoArray as _, arrays::VarBinViewArray};

    let a = Fixture::new(keyed(&[Some(1), Some(2), Some(3)], &[30, 20, 10]), 3);
    let b = Fixture::new(
        StructArray::new(
            FieldNames::from(["entity", "amount"]),
            vec![
                PrimitiveArray::from_iter([1_u64, 2, 3]).into_array(),
                VarBinViewArray::from_iter_str(["red", "blue", "green"]).into_array(),
            ],
            3,
            Validity::NonNullable,
        )
        .into_array(),
        3,
    );
    let c = Fixture::new(keyed(&[Some(2), Some(2), None], &[7, 8, 9]), 2);
    for (proven, last) in [(true, 9999_i128), (false, 9999), (false, 10000)] {
        let d = decimal_build(proven, last);
        let VortexRelationalPlan::Join(mut first) = join(&a, &b, JoinKind::Inner) else {
            unreachable!()
        };
        first.columns.push(VortexRelationalJoinColumn {
            side: Side::Left,
            column: ColumnRef::new("entity").unwrap(),
            output_column: "id".to_owned(),
        });
        let second = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: VortexRelationalPlan::Join(first),
            right: d.scan(),
            kind: JoinKind::Inner,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("id").unwrap(),
                right: ColumnRef::new("entity").unwrap(),
            }],
            columns: [
                (Side::Left, "credit", "label"),
                (Side::Right, "entity", "k"),
                (Side::Right, "amount", "price"),
            ]
            .into_iter()
            .map(|(side, source, alias)| VortexRelationalJoinColumn {
                side,
                column: ColumnRef::new(source).unwrap(),
                output_column: alias.to_owned(),
            })
            .collect(),
            condition: None,
        }));
        let prepared = prepare_relational(&grouped_membership(second, &c), policy()).unwrap();
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound plan")
        };
        let NodeKind::Join { left, spec, .. } = &root.kind else {
            panic!("expected join")
        };
        if proven {
            assert_eq!(spec.kind, JoinKind::Inner);
            let NodeKind::Join { left, spec, .. } = &left.kind else {
                panic!("expected grouped membership")
            };
            assert_eq!(spec.kind, JoinKind::LeftSemi);
            assert_eq!(spec.left_keys, ["id"]);
            assert!(matches!(left.kind, NodeKind::Join { .. }));
        } else {
            assert_eq!(spec.kind, JoinKind::LeftSemi);
        }
        let result = prepared.collect_jsonl(&CancellationToken::default());
        if last == 10000 {
            let error = result
                .err()
                .expect("membership must preserve the prior precision error");
            assert!(error.to_string().contains("precision"), "{error}");
        } else {
            let rows = json_rows(&result.unwrap());
            assert_eq!(rows.len(), 2);
            assert!(
                rows.iter()
                    .all(|row| row["label"] == "blue" && row["k"] == 2)
            );
            assert_ne!(rows[0]["price"], rows[1]["price"]);
        }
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
