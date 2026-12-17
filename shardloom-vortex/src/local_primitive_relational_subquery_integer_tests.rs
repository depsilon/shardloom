//! Validate the physical probe owner through a prepared relation. Keep the
//! unoptimized comparison in the same operator with a different input width.

use super::*;
use crate::local_primitives::native_relational_observation::{Counts, Session};
use serde_json::{Value, json};
use shardloom_core::{ExprId, Expression, ScalarValue};

fn signed(values: impl IntoIterator<Item = Option<i64>>, chunk: usize) -> Fixture {
    Fixture::new(
        single("v", PrimitiveArray::from_option_iter(values).into_array()),
        chunk,
    )
}

fn membership(left: &Fixture, right: &Fixture, negated: bool) -> VortexRelationalPlan {
    plan(
        left,
        right,
        Kind::In {
            columns: vec![key("v", "v")],
        },
        negated,
        vec![],
    )
}

fn observed(query: &VortexRelationalPlan) -> (Vec<Value>, Counts) {
    let prepared = prepare_relational(query, policy()).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let session = Session::start();
    let collected = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let counts = session.finish();
    let actual = json_rows(&collected)
        .into_iter()
        .map(|row| row["predicate"].clone())
        .collect();
    drop(collected);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    (actual, counts)
}

#[test]
fn packed_marker_keeps_nullable_result_bits_across_full_and_short_pages() {
    let values = (0..4103)
        .map(|i| (i % 13 != 0).then_some(i64::from(i % 201 - 40)))
        .collect::<Vec<_>>();
    let left = signed(values.iter().copied(), 513);
    for null in [false, true] {
        let right = signed((0..128i64).map(Some).chain(null.then_some(None)), 17);
        for negated in [false, true] {
            let query = membership(&left, &right, negated);
            let expected = values
                .iter()
                .map(|v| match v {
                    Some(x) if (0..128).contains(x) => json!(!negated),
                    Some(_) if !null => json!(negated),
                    _ => Value::Null,
                })
                .collect::<Vec<_>>();
            let (rows, work) = observed(&query);
            assert_eq!(rows, expected);
            assert_eq!(work.membership_directories, 1);
            assert_eq!(work.subquery_marker_rows, values.len() as u64);
            // Batches may have separate final partial bytes.
            assert!(work.subquery_marker_bytes >= 2 * values.len().div_ceil(8) as u64);
            assert!(work.subquery_marker_bytes < values.len() as u64 / 3);
            assert_eq!(predicates(&query), rows);
        }
    }
}

#[test]
fn signed_membership_shares_the_exact_index_for_duplicates_holes_and_unknowns() {
    let values = [
        Some(-171),
        Some(-128),
        Some(-126),
        Some(1),
        Some(72),
        None,
        Some(128),
        Some(1),
    ];
    let left = signed(values, 2);
    let mixed = Fixture::new(
        single(
            "v",
            PrimitiveArray::from_option_iter(values.map(|v| v.map(|x| i32::try_from(x).unwrap())))
                .into_array(),
        ),
        2,
    );
    for unknown in [false, true] {
        let right = signed(
            (-128..128)
                .filter(|v| *v != -126 && *v != 72)
                .map(Some)
                .chain([Some(-128), Some(1)])
                .chain(unknown.then_some(None)),
            47,
        );
        for negated in [false, true] {
            let miss = if unknown { Value::Null } else { json!(negated) };
            let hit = json!(!negated);
            let expected = vec![
                miss.clone(),
                hit.clone(),
                miss.clone(),
                hit.clone(),
                miss.clone(),
                Value::Null,
                miss,
                hit,
            ];
            let query = membership(&left, &right, negated);
            let (actual, work) = observed(&query);
            let (control, common) = observed(&membership(&mixed, &right, negated));
            assert_eq!(actual, expected);
            assert_eq!(control, expected);
            assert_eq!(work.membership_directories, 1);
            assert_eq!(work.membership_direct_probes, 8);
            assert_eq!(common.membership_directories, 0);
            assert_eq!(common.membership_direct_probes, 0);
            assert_eq!(common.row_index_lookups, work.row_index_lookups + 7);
            assert_eq!(predicates(&query), expected);
        }
    }
}

#[test]
fn signed_membership_declines_small_sparse_and_mixed_builds() {
    let left = signed([Some(7), Some(512), None], 1);
    let tiny = signed((0..127).map(Some), 31);
    let sparse = signed(
        (0..128).map(Some).chain([Some(i64::MIN), Some(i64::MAX)]),
        31,
    );
    let mixed = Fixture::new(
        single("v", PrimitiveArray::from_iter(0..256i32).into_array()),
        31,
    );
    for right in [&tiny, &sparse, &mixed] {
        let (values, work) = observed(&membership(&left, right, false));
        assert_eq!(json!(values), json!([true, false, null]));
        assert_eq!(work.membership_directories, 0);
        assert_eq!(work.membership_direct_probes, 0);
    }
}

#[test]
fn signed_membership_admits_the_last_key_only_after_build_completion() {
    for start in [i64::MIN, i64::MAX - 128] {
        let right = signed((0..128).rev().map(|offset| Some(start + offset)), 17);
        let left = signed(
            [
                Some(start),
                Some(start + 1),
                Some(start + 127),
                Some(start + 128),
                None,
            ],
            3,
        );
        let (values, work) = observed(&membership(&left, &right, true));
        assert_eq!(json!(values), json!([false, false, false, true, null]));
        assert_eq!(
            (work.membership_directories, work.membership_direct_probes),
            (1, 5)
        );
    }
}

#[test]
fn signed_membership_never_admits_inactive_or_empty_relations() {
    let left = signed([None, Some(1), Some(2)], 2);
    let empty = signed([], 1);
    let right = signed((0..128).map(Some), 128);
    let mut inactive = membership(&left, &right, true);
    let VortexRelationalPlan::Subquery(query) = &mut inactive else {
        unreachable!()
    };
    query.evaluation_guard = Some(Expression::literal(
        ExprId::new("guard").unwrap(),
        ScalarValue::Boolean(false),
    ));
    for (query, expected) in [
        (inactive, json!([null, null, null])),
        (membership(&left, &empty, true), json!([true, true, true])),
    ] {
        let (values, work) = observed(&query);
        assert_eq!(json!(values), expected);
        assert_eq!(
            (work.membership_directories, work.membership_direct_probes),
            (0, 0)
        );
    }
}

#[test]
fn signed_membership_visits_only_guarded_rows_across_batches() {
    let left = signed([Some(-1), Some(0), Some(9), None, Some(300), Some(127)], 2);
    let right = signed((0..128).map(Some), 31);
    let mut query = membership(&left, &right, false);
    let VortexRelationalPlan::Subquery(ref mut subquery) = query else {
        unreachable!()
    };
    subquery.evaluation_guard = Some(Expression::new(
        ExprId::new("positive").unwrap(),
        shardloom_core::ExpressionKind::Compare {
            left: Box::new(Expression::column(
                ExprId::new("v").unwrap(),
                ColumnRef::new("v").unwrap(),
            )),
            op: ComparisonOp::Gt,
            right: Box::new(Expression::literal(
                ExprId::new("zero").unwrap(),
                ScalarValue::Int64(0),
            )),
        },
    ));
    let (rows, work) = observed(&query);
    assert_eq!(json!(rows), json!([null, null, true, null, false, true]));
    assert_eq!(
        (work.membership_directories, work.membership_direct_probes),
        (1, 3)
    );
    assert_eq!(predicates(&query), rows);
}

#[test]
fn signed_membership_retry_after_cancel_has_its_own_completed_owner() {
    let left = signed([Some(5), None, Some(129)], 1);
    let right = signed((0..128).map(Some), 64);
    let prepared = prepare_relational(&membership(&left, &right, false), policy()).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    token.cancel();
    assert!(prepared.collect_jsonl(&token).is_err());
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    for _ in 0..2 {
        let session = Session::start();
        let rows = json_rows(
            &prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap(),
        );
        let counts = session.finish();
        assert_eq!(
            rows.iter()
                .map(|row| row["predicate"].clone())
                .collect::<Vec<_>>(),
            vec![json!(true), Value::Null, json!(false)]
        );
        assert_eq!(
            (
                counts.membership_directories,
                counts.membership_direct_probes
            ),
            (1, 3)
        );
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}
