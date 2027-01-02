//! The same physical field must supply both the scan filter and the discarded value.
use super::*;
use vortex::array::{
    ArrayParts,
    arrays::{VarBin, VarBinArray},
    dtype::Nullability,
};

fn filtered(file: &Fixture, predicate: PredicateExpr) -> VortexRelationalPlan {
    let VortexRelationalPlan::Scan(mut scan) = file.scan() else {
        unreachable!()
    };
    scan.predicate = Some(predicate);
    VortexRelationalPlan::Scan(scan)
}

fn compare(op: ComparisonOp) -> PredicateExpr {
    PredicateExpr::Compare {
        column: ColumnRef::new("text").unwrap(),
        op,
        value: StatValue::Utf8("λ".into()),
    }
}

#[test]
fn held_text_discard_needs_an_exact_filter_on_that_side() {
    let text = || VarBinArray::from(vec![Some("λ"), None, Some("last")]).into_array();
    let a = join_validation_file(false, text());
    let b = join_validation_file(false, text());
    let list = |negated| PredicateExpr::InList {
        column: ColumnRef::new("text").unwrap(),
        values: vec![StatValue::Utf8("last".into()), StatValue::Null],
        negated,
    };
    let key = PredicateExpr::Compare {
        column: ColumnRef::new("n").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::Int64(0),
    };
    for (predicate, proved, expected) in [
        (compare(ComparisonOp::Eq), true, 1),
        (
            PredicateExpr::And(vec![key.clone(), compare(ComparisonOp::Eq)]),
            true,
            1,
        ),
        (list(false), true, 2),
        (
            PredicateExpr::IsNull {
                column: ColumnRef::new("text").unwrap(),
            },
            true,
            1,
        ),
        (compare(ComparisonOp::NotEq), false, 1),
        (list(true), false, 1),
        (key, false, 3),
    ] {
        for swap in [false, true] {
            let source = filtered(&a, predicate.clone());
            let input = if swap {
                project(source, &[("n", "n"), ("text", "other"), ("other", "text")])
            } else {
                source
            };
            let plan = aggregate(join_scans(input, b.scan(), JoinKind::Inner), false);
            let prepared = prepare(&[], &plan);
            let PreparedRoot::Bound(root) = &prepared.root else {
                panic!("bound aggregate")
            };
            let NodeKind::Aggregate { input, .. } = &root.kind else {
                panic!("aggregate")
            };
            let NodeKind::Join { spec, .. } = &input.kind else {
                panic!("join")
            };
            let field = if swap { "other" } else { "text" };
            assert_eq!(
                spec.columns
                    .iter()
                    .any(|(side, n)| *side == Side::Left && n == field),
                !proved,
                "{predicate:?} swap={swap}"
            );
            assert!(
                spec.columns
                    .iter()
                    .any(|(side, n)| *side == Side::Right && n == "text")
            );
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [json!({"rows":expected})],
                "{predicate:?}"
            );
            assert!(result.execution.native_io_certificate.is_certified());
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

fn invalid_middle() -> Fixture {
    let binary = VarBinArray::from(vec![&b"first"[..], &b"\xff"[..], &b"last"[..]]);
    let slots = binary.slots().iter().cloned().collect();
    let text = VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        3,
        binary.into_data(),
        slots,
    ))
    .unwrap();
    join_validation_file(false, text.into_array())
}

fn guarded_domain_plan(
    left: VortexRelationalPlan,
    right: VortexRelationalPlan,
) -> VortexRelationalPlan {
    use shardloom_core::BinaryOp;
    let pair = |id, value: &str| {
        and_expr(
            cmp_i64("left_other", ComparisonOp::Eq, id),
            Expression::new(
                ExprId::new("text_eq").unwrap(),
                ExpressionKind::Compare {
                    left: Box::new(column("right_text")),
                    op: ComparisonOp::Eq,
                    right: Box::new(Expression::literal(
                        ExprId::new("text_value").unwrap(),
                        ScalarValue::Utf8(value.into()),
                    )),
                },
            ),
        )
    };
    let predicate = Expression::new(
        ExprId::new("any_pair").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(pair(70, "first")),
            op: BinaryOp::Or,
            right: Box::new(pair(80, "last")),
        },
    );
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: join_scans(left, right, JoinKind::Inner),
        predicate,
    }))
}

#[test]
fn held_text_domain_checks_actual_build_before_restricting_its_keys() {
    let probe = join_validation_file(
        false,
        PrimitiveArray::from_iter([20_i64, 21, 22]).into_array(),
    );
    let valid = join_validation_file(
        false,
        VarBinArray::from(vec!["first", "discard", "last"]).into_array(),
    );
    let plan = guarded_domain_plan(probe.scan(), valid.scan());
    let prepared = prepare(&[], &plan);
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&result);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["left_n"], 7);
        assert_eq!(rows[1]["left_n"], 8);
        assert_eq!(
            result
                .execution
                .native_io_certificate
                .join_work
                .runtime_filter
                .build_keys,
            2
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

fn dictionary_build(rows: usize, pattern: &[u8]) -> Fixture {
    use vortex::array::arrays::{DictArray, VarBinViewArray};

    // Distinct codes 0 and 4 both refer to "first". The third code
    // refers to a NULL label. The last code and the key for "last"
    // exercise an in-domain value that the residual still has to reject.
    let codes = PrimitiveArray::from_iter(pattern.iter().copied().cycle().take(rows));
    let values = VarBinViewArray::from_iter_nullable_str([
        Some("first"),
        Some("other"),
        None,
        Some("last"),
        Some("first"),
        Some("last"),
    ]);
    let text = DictArray::try_new(codes.into_array(), values.into_array()).unwrap();
    let ids = pattern.iter().cycle().take(rows).map(|code| match code {
        0 | 4 | 5 => 7_i64,
        3 => 8,
        _ => 1,
    });
    let data = StructArray::from_fields(&[
        ("n", PrimitiveArray::from_iter(ids.clone()).into_array()),
        (
            "other",
            PrimitiveArray::from_iter(ids.map(|n| n * 10)).into_array(),
        ),
        ("text", text.into_array()),
    ])
    .unwrap();
    Fixture::new(data.into_array(), 2048)
}

#[test]
fn held_dictionary_domains_narrow_each_build_delivery_and_keep_duplicate_pairs() {
    let probe = join_validation_file(
        false,
        PrimitiveArray::from_iter([20_i64, 21, 22]).into_array(),
    );
    // The first pattern keeps half the page. The second keeps two thirds,
    // so we use the original page and retain the third key in the index.
    for (pattern, selected, keys) in [
        (&[0_u8, 1, 2, 3, 4, 5, 1, 2][..], 3072_u64, 2),
        (&[0_u8, 1, 2, 3, 4, 5][..], 6144_u64, 3),
    ] {
        let stored = dictionary_build(6144, pattern);
        let repeats = 6144 / pattern.len();
        let prepared = prepare(&[], &guarded_domain_plan(probe.scan(), stored.scan()));
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let token = CancellationToken::default();
        token.cancel();
        assert!(prepared.collect_jsonl(&token).is_err());
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let rows = json_rows(&result);
            assert_eq!(rows.len(), 3 * repeats);
            #[cfg(not(feature = "native-plan-observation"))]
            let _ = selected;
            #[cfg(feature = "native-plan-observation")]
            {
                let work: serde_json::Value = serde_json::from_str(
                    result
                        .execution
                        .native_io_certificate
                        .source_pushdown_report
                        .proof_basis
                        .split_ascii_whitespace()
                        .find_map(|t| t.strip_prefix("native_completed_v1="))
                        .unwrap(),
                )
                .unwrap();
                let filters = &work["join_filters"];
                assert_eq!(filters["dictionary_build_inputs"], 6144, "{filters}");
                assert_eq!(filters["dictionary_build_selected"], selected);
                assert_eq!(filters["dictionary_build_declined"], 0);
                assert_eq!(filters["dictionary_build_labels"], 15);
            }
            assert!(
                rows.iter()
                    .take(2 * repeats)
                    .all(|r| r["left_n"] == 7 && r["right_text"] == "first")
            );
            assert!(
                rows.iter()
                    .skip(2 * repeats)
                    .all(|r| r["left_n"] == 8 && r["right_text"] == "last")
            );
            assert_eq!(
                result
                    .execution
                    .native_io_certificate
                    .join_work
                    .runtime_filter
                    .build_keys,
                keys
            );
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn held_text_domain_preserves_validation_even_without_probe_matches() {
    let invalid = invalid_middle();
    let probe = join_validation_file(
        false,
        PrimitiveArray::from_iter([20_i64, 21, 22]).into_array(),
    );
    let plan = guarded_domain_plan(probe.scan(), invalid.scan());
    let prepared = prepare(&[], &plan);
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let error = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("invalid selected text");
    assert!(error.to_string().contains("invalid utf-8:"), "{error}");
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );

    let no_matches = filtered(
        &probe,
        PredicateExpr::Compare {
            column: ColumnRef::new("n").unwrap(),
            op: ComparisonOp::Gt,
            value: StatValue::Int64(8),
        },
    );
    // A held build can require validation during intake, even with no
    // matches. Preserve the unfiltered join's exact diagnostic.
    let control = join_scans(no_matches.clone(), invalid.scan(), JoinKind::Inner);
    let unfiltered = prepare(&[], &control)
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("invalid build intake");
    assert!(
        unfiltered.to_string().contains("invalid utf-8:"),
        "{unfiltered}"
    );
    let guarded = prepare(&[], &guarded_domain_plan(no_matches, invalid.scan()))
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("same invalid build intake");
    assert_eq!(guarded.to_string(), unfiltered.to_string());

    let good = join_validation_file(
        false,
        VarBinArray::from(vec!["first", "discard", "last"]).into_array(),
    );
    let fail = prepare(&[], &guarded_domain_plan(invalid.scan(), good.scan()))
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("unproved earlier payload");
    assert!(fail.to_string().contains("invalid utf-8:"), "{fail}");
}

#[test]
fn held_text_equality_does_not_hide_invalid_matched_bytes_on_the_other_side() {
    let valid = join_validation_file(
        false,
        VarBinArray::from(vec!["λ", "λ", "last"]).into_array(),
    );
    let invalid = invalid_middle();
    let good = filtered(&valid, compare(ComparisonOp::Eq));
    for (left, right) in [(good.clone(), invalid.scan()), (invalid.scan(), good)] {
        let plan = aggregate(join_scans(left, right, JoinKind::Inner), false);
        let prepared = prepare(&[], &plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .expect("hidden invalid bytes");
        assert!(error.to_string().contains("invalid utf-8:"), "{error}");
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

fn restricted_build(
    probe: &Fixture,
    middle: &Fixture,
    end: &Fixture,
    kind: JoinKind,
) -> VortexRelationalPlan {
    let inner = join_scans(probe.scan(), middle.scan(), kind);
    let VortexRelationalPlan::Join(mut outer) = join_scans(inner, end.scan(), JoinKind::Inner)
    else {
        unreachable!()
    };
    outer.keys[0].left = ColumnRef::new("right_other").unwrap();
    for col in &mut outer.columns {
        if col.side == Side::Left {
            col.column = ColumnRef::new(format!("right_{}", col.column.as_str())).unwrap();
        }
    }
    VortexRelationalPlan::Join(outer)
}

#[test]
fn held_dimension_can_narrow_its_index_only_after_full_validation() {
    let probe = join_validation_file(
        false,
        PrimitiveArray::from_iter([20_i64, 21, 22]).into_array(),
    );
    let middle = join_validation_file(
        false,
        VarBinArray::from(vec!["first", "discard", "last"]).into_array(),
    );
    let end = prepared_join_field_fixture(
        &[70, 70],
        PrimitiveArray::from_iter([1_i64, 2]).into_array(),
    );
    for kind in [JoinKind::Inner, JoinKind::Left] {
        let plan = restricted_build(&probe, &middle, &end, kind);
        let prepared = prepare(&[], &plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [1, 2].map(|v| json!({
                    "left_n":7,"left_other":70,"left_text":"first",
                    "right_n":70,"right_other":170,"right_text":v
                }))
            );
            let work = &result
                .execution
                .native_io_certificate
                .join_work
                .runtime_filter;
            assert_eq!(
                work.build_keys,
                if kind == JoinKind::Inner { 2 } else { 4 },
                "{kind:?}"
            );
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
    // The final key excludes the only invalid text, but the first join
    // still selects it. Preserve that earlier error even on retry.
    let corrupt = invalid_middle();
    let ordinary = join_scans(probe.scan(), corrupt.scan(), JoinKind::Inner);
    let expected = prepare(&[], &ordinary)
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("invalid selected text");
    assert!(
        expected.to_string().contains("invalid utf-8:"),
        "{expected}"
    );
    let plan = restricted_build(&probe, &corrupt, &end, JoinKind::Inner);
    let prepared = prepare(&[], &plan);
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    for _ in 0..2 {
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .expect("the first join owes validation");
        assert_eq!(error.to_string(), expected.to_string());
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

fn paired_domains(probe: &Fixture, first: &Fixture, last: &Fixture) -> VortexRelationalPlan {
    let inner = join_scans(probe.scan(), first.scan(), JoinKind::Inner);
    let VortexRelationalPlan::Join(mut outer) = join_scans(inner, last.scan(), JoinKind::Inner)
    else {
        unreachable!()
    };
    outer.keys[0].left = ColumnRef::new("left_n").unwrap();
    for col in &mut outer.columns {
        if col.side == Side::Left {
            col.column = ColumnRef::new(format!("right_{}", col.column.as_str())).unwrap();
        }
    }
    let eq = |name, literal: &str| {
        Expression::new(
            ExprId::new("text_comparison").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column(name)),
                op: ComparisonOp::Eq,
                right: Box::new(Expression::literal(
                    ExprId::new("literal").unwrap(),
                    ScalarValue::Utf8(literal.into()),
                )),
            },
        )
    };
    let pair = |a, b| and_expr(eq("left_text", a), eq("right_text", b));
    let predicate = Expression::new(
        ExprId::new("any_pair").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(pair("first", "last")),
            op: shardloom_core::BinaryOp::Or,
            right: Box::new(pair("last", "first")),
        },
    );
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: VortexRelationalPlan::Join(outer),
        predicate,
    }))
}

#[test]
fn both_builds_follow_aliases_and_the_residual_still_checks_pairs() {
    let probe = join_validation_file(
        false,
        PrimitiveArray::from_iter([20_i64, 21, 22]).into_array(),
    );
    let first = join_validation_file(
        false,
        VarBinArray::from(vec!["first", "discard", "last"]).into_array(),
    );
    let last = join_validation_file(
        false,
        VarBinArray::from(vec![Some("last"), None, Some("last")]).into_array(),
    );
    let plan = paired_domains(&probe, &first, &last);
    let prepared = prepare(&[], &plan);
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let rows = json_rows(&result);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["left_n"], 7);
    assert_eq!(
        result
            .execution
            .native_io_certificate
            .join_work
            .runtime_filter
            .build_keys,
        4
    );
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );

    let invalid = invalid_middle();
    for (a, b) in [(&first, &invalid), (&invalid, &last)] {
        let plan = paired_domains(&probe, a, b);
        let prepared = prepare(&[], &plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .expect("invalid held text");
        assert!(error.to_string().contains("invalid utf-8:"), "{error}");
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}
