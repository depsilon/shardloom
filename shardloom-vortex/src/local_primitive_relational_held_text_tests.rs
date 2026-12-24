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

#[test]
fn held_text_equality_does_not_hide_invalid_matched_bytes_on_the_other_side() {
    let valid = join_validation_file(
        false,
        VarBinArray::from(vec!["λ", "λ", "last"]).into_array(),
    );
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
    let invalid = join_validation_file(false, text.into_array());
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
