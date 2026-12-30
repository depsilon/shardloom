//! The first unique build determines every group key and the multiplier.
//! Distinct build rows can share a group without sharing the same weight.
use super::*;
use shardloom_core::BinaryOp;

fn inputs(overflow: bool) -> [Fixture; 3] {
    let fact = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_option_iter((0..ROWS).map(|row| match row {
                0 => None,
                1 => Some(42_i64), // This unmatched row would overflow.
                _ => Some(i64::try_from(row % 8).unwrap()),
            }))
            .into_array(),
        ),
        (
            "amount",
            PrimitiveArray::from_option_iter((0..ROWS).map(|row| match row {
                0 | 1 => Some(i64::MAX),
                2 => Some(LARGE),
                10 => Some(1),
                HALF_PLUS_TWO => Some(-LARGE),
                _ if overflow && row == ROWS - 1 => Some(i64::MAX),
                _ if row % 8 == 2 || row % 8 == 6 => None,
                _ => Some(1),
            }))
            .into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let dimension = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::from_iter((0_i64..8).rev()).into_array(),
        ),
        (
            "label",
            PrimitiveArray::from_iter((0_i64..8).rev().map(|i| i % 4)).into_array(),
        ),
        (
            "zone",
            PrimitiveArray::from_iter((0_i64..8).rev().map(|i| i % 2)).into_array(),
        ),
        (
            "weight",
            PrimitiveArray::from_option_iter([
                Some(4_i64),
                Some(0),
                None,
                Some(-1),
                Some(2),
                Some(3),
                None,
                Some(2),
            ])
            .into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let region = StructArray::from_fields(&[
        ("code", PrimitiveArray::from_iter([1_i64, 0]).into_array()),
        ("area", PrimitiveArray::from_iter([21_i64, 20]).into_array()),
    ])
    .unwrap()
    .into_array();
    [
        Fixture::new(fact, HALF / 2),
        Fixture::new(dimension, 3),
        Fixture::new(region, 1),
    ]
}

const HALF_PLUS_TWO: usize = HALF + 2;

fn weighted(source: &[Fixture; 3], reverse: bool, kind: JoinKind) -> VortexRelationalPlan {
    let records = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: source[0].scan(),
        right: source[1].scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("id").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "amount", "value"),
            column(Side::Right, "label", "label"),
            column(Side::Right, "zone", "code"),
            column(Side::Right, "weight", "weight"),
        ],
    }));
    let joined = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: records,
        right: source[2].scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("code").unwrap(),
            right: ColumnRef::new("code").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "value", "value"),
            column(Side::Left, "weight", "weight"),
            column(Side::Left, "label", "label"),
            column(Side::Right, "area", "area"),
        ],
    }));
    let keep = |name: &str| {
        (
            name.into(),
            Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap()),
        )
    };
    let (a, b) = if reverse {
        ("weight", "value")
    } else {
        ("value", "weight")
    };
    let projected = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: joined,
        expressions: vec![
            keep("label"),
            keep("area"),
            super::super::measure_tests::arithmetic("net", a, BinaryOp::Multiply, b),
        ],
    }));
    aggregate(
        projected,
        &["label", "area"],
        vec![
            measure("count", None, "n"),
            measure("sum", Some("net"), "s"),
            measure("count", Some("net"), "seen"),
            measure("avg", Some("net"), "mean"),
        ],
    )
}

#[test]
fn weighted_matches_keep_local_ordinals_and_exact_nullable_totals() {
    let source = inputs(false);
    let expected = [
        json!({"label":2,"area":20,"n":4096,"s":3.0,"seen":3,"mean":1.0}),
        json!({"label":3,"area":21,"n":4096,"s":12288.0,"seen":4096,"mean":3.0}),
        json!({"label":0,"area":20,"n":4095,"s":2046.0,"seen":4095,"mean":2046.0/4095.0}),
        json!({"label":1,"area":21,"n":4095,"s":null,"seen":0,"mean":null}),
    ];
    // Apply the same JSON number parser on both sides. The serialized
    // mean itself must also round-trip to the exact reference f64.
    let expected: Vec<serde_json::Value> =
        serde_json::from_str(&serde_json::to_string(&expected).unwrap()).unwrap();
    for (kind, reverse) in [
        (JoinKind::Inner, false),
        (JoinKind::Inner, true),
        (JoinKind::Left, false),
    ] {
        let request = weighted(&source, reverse, kind);
        for lanes in [1, 4] {
            let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            for _ in 0..2 {
                #[cfg(debug_assertions)]
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert!(
                    result
                        .result_jsonl
                        .value()
                        .contains(&(2046_f64 / 4095.0).to_string())
                );
                assert_eq!(json_rows(&result), expected, "{kind:?} lanes {lanes}");
                let cert = &result.execution.native_io_certificate;
                assert!(cert.is_certified() && !cert.fallback_attempted);
                assert_eq!(
                    cert.join_work.direct_aggregate.aggregate_rows,
                    (ROWS - 2) as u64
                );
                #[cfg(debug_assertions)]
                if lanes == 1 {
                    let c = observed.finish();
                    let matched = (ROWS - 2) as u64;
                    let folded = if kind == JoinKind::Inner { matched } else { 0 };
                    assert_eq!(c.grouped_product_updates, folded);
                    assert_eq!(c.aggregate_calculated_column_rows, matched - folded);
                    assert_eq!(c.matched_group_ordinal_rows, matched - folded);
                    assert_eq!(c.grouped_product_keys, if folded != 0 { 8 } else { 0 });
                    assert_eq!(c.grouped_product_contributions, c.grouped_product_keys);
                    assert_eq!(c.grouped_product_checks, if folded != 0 { 2 } else { 0 });
                    assert_eq!(c.grouped_product_table_bytes > 0, folded != 0);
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
fn weighted_matches_reject_a_late_overflow_before_publishing_any_group() {
    let source = inputs(true);
    for lanes in [1, 4] {
        for kind in [JoinKind::Inner, JoinKind::Left] {
            let request = weighted(&source, false, kind);
            let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let mut published = 0;
            let error = prepared
                .for_each_batch(&CancellationToken::default(), |_, _| {
                    published += 1;
                    Ok(())
                })
                .err()
                .unwrap();
            assert!(
                error
                    .to_string()
                    .contains("signed integer arithmetic overflow"),
                "{error}"
            );
            assert_eq!(published, 0);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

/// New build rows after the table is admitted must still resolve against
/// groups published by earlier ordinary pages. Keep a near-unique control.
#[test]
fn weighted_matches_transition_from_pages_to_subtotals_in_encounter_order() {
    for extent in [4096_i64, 16_384] {
        let mut source = inputs(false);
        let fact = StructArray::from_fields(&[
            (
                "k",
                PrimitiveArray::from_iter((0..16_384_i64).map(|i| (i * 977) % extent)).into_array(),
            ),
            (
                "amount",
                PrimitiveArray::from_iter((0..16_384_i64).map(|i| i % 37 - 19)).into_array(),
            ),
        ])
        .unwrap()
        .into_array();
        let dimension = StructArray::from_fields(&[
            (
                "id",
                PrimitiveArray::from_iter((0..extent).rev()).into_array(),
            ),
            (
                "label",
                PrimitiveArray::from_iter((0..extent).rev().map(|i| i % 16)).into_array(),
            ),
            (
                "zone",
                PrimitiveArray::from_iter((0..extent).rev().map(|i| i % 2)).into_array(),
            ),
            (
                "weight",
                PrimitiveArray::from_iter((0..extent).rev().map(|i| i % 13 - 6)).into_array(),
            ),
        ])
        .unwrap()
        .into_array();
        source[0] = Fixture::new(fact, 2048);
        source[1] = Fixture::new(dimension, 1799);
        let request = weighted(&source, false, JoinKind::Inner);
        let prepared = prepare_relational(&request, with_lanes(1)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let mut totals = [0_i32; 16];
        for i in 0..16_384_i64 {
            let k = (i * 977) % extent;
            totals[usize::try_from(k % 16).unwrap()] +=
                i32::try_from((k % 13 - 6) * (i % 37 - 19)).unwrap();
        }
        let expected = totals
            .iter()
            .enumerate()
            .map(|(label, &sum)| {
                json!({"label":label, "area":20+label%2, "n":1024,
                "s":f64::from(sum), "seen":1024, "mean":f64::from(sum)/1024.0})
            })
            .collect::<Vec<_>>();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let mut actual = Vec::new();
        let result = prepared
            .for_each_json_batch(&CancellationToken::default(), 512, 1 << 20, |batch| {
                actual.extend(
                    serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                        .unwrap(),
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(actual, expected);
        assert!(result.native_io_certificate.is_certified());
        #[cfg(debug_assertions)]
        {
            let c = observed.finish();
            assert_eq!(
                c.grouped_product_updates + c.matched_group_ordinal_rows,
                ROWS as u64
            );
            assert_eq!(
                c.aggregate_calculated_column_rows,
                c.matched_group_ordinal_rows
            );
            if extent == 4096 {
                assert!(c.grouped_product_updates > 4096 && c.matched_group_ordinal_rows > 0);
                assert_eq!(c.grouped_product_contributions, 4096);
            } else {
                assert_eq!(c.grouped_product_table_bytes, 0);
                assert_eq!(c.grouped_product_contributions, 0);
            }
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}
