//! Only the complete grouping key can identify distinct probe rows.

use super::*;
use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

fn example(duplicate_region: bool, overflow: bool) -> ([Fixture; 3], VortexRelationalPlan) {
    let accounts = StructArray::from_fields(&[
        (
            "id",
            PrimitiveArray::from_iter(std::iter::repeat_n(1_i64, ROWS)).into_array(),
        ),
        (
            "fee",
            DecimalArray::from_option_iter(
                (0..ROWS).map(|row| match row % 4 {
                    0 => Some(6_i128),
                    1 => Some(-2),
                    _ => None,
                }),
                DecimalDType::new(16, 2),
            )
            .into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let price = if overflow { 10_i128.pow(38) - 1 } else { 25 };
    let items = StructArray::from_fields(&[
        (
            "owner",
            PrimitiveArray::from_iter([1_i64, 1, 1, 9]).into_array(),
        ),
        (
            "amount",
            DecimalArray::from_option_iter(
                [Some(price), None, Some(-20), Some(99)],
                DecimalDType::new(38, 2),
            )
            .into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let areas = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_iter([1_i64, if duplicate_region { 1 } else { 9 }]).into_array(),
        ),
        (
            "district",
            PrimitiveArray::from_iter([4_i64, 8]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let files = [
        Fixture::new(accounts, HALF / 2),
        Fixture::new(items, 2),
        Fixture::new(areas, 1),
    ];
    let first = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: files[0].scan(),
        right: files[1].scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("id").unwrap(),
            right: ColumnRef::new("owner").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "id", "account"),
            column(Side::Left, "fee", "fee"),
            column(Side::Right, "amount", "paid"),
        ],
    }));
    let second = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: first,
        right: files[2].scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("account").unwrap(),
            right: ColumnRef::new("k").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "account", "account"),
            column(Side::Left, "fee", "fee"),
            column(Side::Left, "paid", "paid"),
            column(Side::Right, "district", "district"),
        ],
    }));
    let query = aggregate(
        second,
        &["account", "fee", "district"],
        vec![
            measure("count", None, "rows"),
            measure("count", Some("paid"), "present"),
            measure("sum", Some("paid"), "total"),
        ],
    );
    (files, query)
}

#[test]
fn repeated_positions_preserve_distinct_attributes_and_reject_duplicate_dimensions() {
    for duplicate in [false, true] {
        let (_owners, query) = example(duplicate, false);
        let mut expected = vec![];
        for (fee, count) in [(Some(6), ROWS / 4), (Some(-2), ROWS / 4), (None, ROWS / 2)] {
            for district in if duplicate { &[4, 8][..] } else { &[4][..] } {
                expected.push(json!({
                    "account":1, "fee":fee.map(|v|format!("decimal128(16,2):{v}")), "district":district,
                    "rows":count*3, "present":count*2, "total":format!("decimal128(38,2):{}",count*5)
                }));
            }
        }
        for lanes in [1, 4] {
            let prepared = prepare_relational(&query, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let output = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&output), expected);
            let proof = &output.execution.native_io_certificate;
            assert!(proof.is_certified() && !proof.fallback_attempted);
            if lanes > 1 {
                let work = &proof.join_work.direct_aggregate;
                assert_eq!(work.chains_considered, 1);
                if duplicate {
                    assert_eq!(work.source_batches_direct, 0);
                    assert!(work.source_batches_declined > 0);
                } else {
                    assert_eq!(work.source_batches_declined, 0);
                    assert_eq!(work.aggregate_rows, (3 * ROWS) as u64);
                }
            }
            drop(output);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn grouped_probe_identities_release_after_cancellation_and_retry() {
    let (_owners, query) = example(false, false);
    let prepared = prepare_relational(&query, with_lanes(4)).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("execution cancelled"), "{error}");
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&output).len(), 3);
    assert_eq!(
        output
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate
            .aggregate_rows,
        (3 * ROWS) as u64
    );
    drop(output);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}

#[test]
fn group_identity_preserves_overflow_and_releases_reservations() {
    let (_owners, query) = example(false, true);
    for lanes in [1, 4] {
        let prepared = prepare_relational(&query, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap();
        assert!(error.to_string().contains("precision overflow"), "{error}");
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}
