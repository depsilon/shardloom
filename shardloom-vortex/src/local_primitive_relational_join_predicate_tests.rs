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
fn bound_keys_leave_only_unproved_on_tests_in_their_original_scope() {
    let left = key_fixture(&[Some(2), Some(7), Some(7), None]);
    let right = key_fixture(&[Some(7), Some(7), Some(2), None]);
    let key = || same("right.n", "left.n");
    let earlier = || {
        Expression::new(
            ExprId::new("earlier").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("left.other")),
                op: ComparisonOp::Lt,
                right: Box::new(column("right.other")),
            },
        )
    };
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        for on in [
            earlier(),
            and_expr(key(), earlier()),
            and_expr(earlier(), and_expr(key(), key())),
        ] {
            let plan = conditioned(&left, &right, kind, on);
            let prepared = prepare(&[&left, &right], &plan);
            let PreparedRoot::Bound(root) = &prepared.root else {
                panic!("bound join")
            };
            let NodeKind::Join { spec, left, .. } = &root.kind else {
                panic!("join")
            };
            assert!(spec.ordered_witnesses(&left.fields).is_some());
            let condition = spec.condition.as_ref().unwrap();
            assert_eq!(
                condition.columns,
                [(Side::Left, "other".into()), (Side::Right, "other".into())]
            );
            let expected = if kind == JoinKind::LeftSemi {
                vec![json!({"l":0})]
            } else {
                vec![json!({"l":1}), json!({"l":2}), json!({"l":3})]
            };
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
        }
    }
    // Equality under OR is not a conjunct. Dropping just that branch
    // would lose matches for which the comparison is false.
    let either = Expression::new(
        ExprId::new("either").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(key()),
            op: shardloom_core::BinaryOp::Or,
            right: Box::new(earlier()),
        },
    );
    for (on, has_condition) in [(key(), false), (either, true)] {
        let plan = conditioned(&left, &right, JoinKind::LeftSemi, on);
        let prepared = prepare(&[&left, &right], &plan);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("bound join")
        };
        let NodeKind::Join { spec, .. } = &root.kind else {
            panic!("join")
        };
        assert_eq!(spec.condition.is_some(), has_condition);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![json!({"l":0}), json!({"l":1}), json!({"l":2})]
        );
    }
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
fn build_predicate_on_held_text_reads_only_matches_after_key_equality() {
    use super::super::super::{Fixture, join};
    use vortex::array::{
        IntoArray as _,
        arrays::{PrimitiveArray, VarBinViewArray},
    };

    let fixture = |keys: &[i64], labels: &[&str]| {
        let array = StructArray::new(
            FieldNames::from(["entity", "amount", "label"]),
            vec![
                PrimitiveArray::from_iter(keys.iter().copied()).into_array(),
                PrimitiveArray::from_iter(0..u32::try_from(keys.len()).unwrap()).into_array(),
                VarBinViewArray::from_iter_str(labels.iter().copied()).into_array(),
            ],
            keys.len(),
            Validity::NonNullable,
        )
        .into_array();
        Fixture::new(array, keys.len())
    };
    let left = fixture(&[2, 1, 4, 2], &["a", "b", "c", "d"]);
    let right = fixture(&[2, 1, 3, 2, 2], &["yes", "no", "yes", "no", "yes"]);
    let VortexRelationalPlan::Join(mut plan) = join(&left, &right, JoinKind::Left) else {
        unreachable!()
    };
    let guard = Expression::new(
        ExprId::new("guard").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(column("right.label")),
            op: ComparisonOp::Eq,
            right: Box::new(Expression::literal(
                ExprId::new("want").unwrap(),
                ScalarValue::Utf8("yes".into()),
            )),
        },
    );
    plan.condition = Some(and_expr(same("right.entity", "left.entity"), guard));
    let execution = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
    let prepared =
        prepare_relational(&VortexRelationalPlan::Join(plan.clone()), execution).unwrap();
    let PreparedRoot::Bound(root) = &prepared.root else {
        panic!("bound join")
    };
    let NodeKind::Join { spec, .. } = &root.kind else {
        panic!("join")
    };
    let condition = spec
        .condition
        .as_ref()
        .expect("still checked on matched candidates");
    assert_eq!(condition.columns, [(Side::Right, "label".into())]);
    assert_eq!(condition.fields[0].0, "right.label");
    #[cfg(debug_assertions)]
    let observed = Observation::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [
            json!({"debit":0, "credit":0}),
            json!({"debit":0, "credit":4}),
            json!({"debit":1, "credit":null}),
            json!({"debit":2, "credit":null}),
            json!({"debit":3, "credit":0}),
            json!({"debit":3, "credit":4}),
        ]
    );
    #[cfg(debug_assertions)]
    {
        let work = observed.finish();
        assert_eq!(work.join_condition_rows, 7);
        assert!(work.join_condition_batches < 3);
    }
    let certificate = &result.execution.native_io_certificate;
    assert!(certificate.is_certified() && !certificate.fallback_attempted);
    drop((prepared, result));
    verify_conditional_positions(&plan);
}

fn verify_conditional_positions(original: &VortexRelationalJoin) {
    use super::super::super::aggregate_tests::{aggregate, measure};
    // Each key-2 probe has two accepted matches separated by a rejection.
    // Key 1 has one rejected match. Key 4 has none. Three builds need a
    // tail for RIGHT and FULL, including the rejected key-2 candidate.
    for (kind, rows, probes, builds, positions) in [
        (JoinKind::Inner, 4, 4, 4, 4),
        (JoinKind::Left, 6, 6, 4, 6),
        (JoinKind::Right, 7, 4, 7, 4),
        (JoinKind::Full, 9, 6, 7, 6),
    ] {
        let mut plan = original.clone();
        plan.kind = kind;
        let request = aggregate(
            VortexRelationalPlan::Join(Box::new(plan)),
            &[],
            vec![
                measure("count", None, "rows"),
                measure("count", Some("debit"), "probes"),
                measure("count", Some("credit"), "builds"),
            ],
        );
        for request in [request.clone(), request.compact_streaming()] {
            let prepared = prepare_relational(&request, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            for batch_rows in [1, 2, 3, 16] {
                let mut output = Vec::new();
                #[cfg(debug_assertions)]
                let observed = Observation::start();
                let result = prepared
                    .for_each_json_batch(
                        &CancellationToken::default(),
                        batch_rows,
                        1 << 20,
                        |batch| {
                            output.extend(
                                serde_json::from_str::<Vec<serde_json::Value>>(
                                    batch.values_json.value(),
                                )
                                .unwrap(),
                            );
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(
                    output,
                    vec![json!({"rows":rows,"probes":probes,"builds":builds})],
                    "{kind:?} {batch_rows}"
                );
                let certificate = &result.native_io_certificate;
                assert!(certificate.is_certified() && !certificate.fallback_attempted);
                let work = &certificate.join_work.direct_aggregate;
                assert_eq!(
                    (work.chains_considered, work.aggregate_rows),
                    (1, positions),
                    "{kind:?} {batch_rows}"
                );
                #[cfg(debug_assertions)]
                {
                    let seen = observed.finish();
                    assert_eq!(seen.join_condition_rows, 7);
                    assert_eq!(seen.join_output_rows, rows - positions);
                }
                drop(result);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
            }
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
