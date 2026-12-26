//! Grouped left counts retain key frequencies at the ordinary join boundary.

use super::*;
use serde_json::Value;

fn basis(keys: &[Option<i64>], name: &str, nonnull: bool) -> Fixture {
    let ids = 0..i32::try_from(keys.len()).unwrap();
    let payload = if nonnull {
        PrimitiveArray::from_iter(ids).into_array()
    } else {
        PrimitiveArray::from_option_iter(ids.map(|row| (row % 2 == 0).then_some(row))).into_array()
    };
    let array = StructArray::from_fields(&[
        (
            name,
            PrimitiveArray::from_option_iter(keys.iter().copied()).into_array(),
        ),
        ("id", payload),
    ])
    .unwrap()
    .into_array();
    Fixture::new(array, 2)
}

fn grouped(left: &Fixture, right: &Fixture, target: Option<&str>) -> VortexRelationalPlan {
    let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: left.scan(),
        right: right.scan(),
        kind: JoinKind::Left,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("group").unwrap(),
            right: ColumnRef::new("key").unwrap(),
        }],
        columns: std::iter::once(column(Side::Left, "group", "bucket"))
            .chain(match target {
                Some("payload") => Some(column(Side::Right, "id", "payload")),
                Some("matched") => Some(column(Side::Right, "key", "matched")),
                _ => None,
            })
            .collect(),
    }));
    aggregate(join, &["bucket"], vec![measure("count", target, "n")])
}

#[test]
fn direct_join_aggregate_count_preserves_absence_repeats_nulls_and_aliases() {
    let left = basis(
        &[Some(4), Some(2), None, Some(-8), Some(2), None],
        "group",
        true,
    );
    let right = basis(
        &[Some(2), Some(2), None, Some(-8), Some(2), Some(5)],
        "key",
        true,
    );
    for (target, counts) in [
        (None, [1, 6, 2, 1]),
        (Some("bucket"), [1, 6, 0, 1]),
        (Some("matched"), [0, 6, 0, 1]),
        (Some("payload"), [0, 6, 0, 1]),
    ] {
        let plan = grouped(&left, &right, target);
        let expected = [Some(4), Some(2), None, Some(-8)]
            .into_iter()
            .zip(counts)
            .map(|(k, n)| json!({"bucket":k,"n":n}))
            .collect::<Vec<_>>();
        for plan in [plan.clone(), plan.compact_streaming()] {
            let config = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 1).unwrap();
            let prepared = prepare_relational(&plan, config).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            for limit in [1, 2, 11] {
                let mut rows = Vec::new();
                #[cfg(debug_assertions)]
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .for_each_json_batch(&CancellationToken::default(), limit, 1 << 20, |batch| {
                        rows.extend(
                            serde_json::from_str::<Vec<Value>>(batch.values_json.value()).unwrap(),
                        );
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(rows, expected);
                let proof = &result.native_io_certificate;
                assert!(proof.is_certified());
                assert!(!proof.fallback_attempted);
                let work = &proof.join_work.direct_aggregate;
                assert_eq!(work.match_rows, 10);
                assert_eq!(work.aggregate_rows, 10);
                let columns = 1 + u64::from(matches!(target, Some("payload" | "matched")));
                assert_eq!(work.validated_cells, columns * 10, "{target:?}");
                #[cfg(debug_assertions)]
                {
                    let counts = observed.finish();
                    assert_eq!(counts.join_count_weights, 6);
                    assert_eq!(counts.join_retained_right_rows, 3);
                    assert_eq!(counts.join_output_rows, 0);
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
fn direct_join_aggregate_count_nullable_build_payload_stays_position_based() {
    let left = basis(
        &[Some(4), Some(2), None, Some(-8), Some(2), None],
        "group",
        true,
    );
    let right = basis(
        &[Some(2), Some(2), None, Some(-8), Some(2), Some(5)],
        "key",
        false,
    );
    let prepared = prepare_relational(&grouped(&left, &right, Some("payload")), policy()).unwrap();
    #[cfg(debug_assertions)]
    let observed = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [
            json!({"bucket":4,"n":0}),
            json!({"bucket":2,"n":4}),
            json!({"bucket":null,"n":0}),
            json!({"bucket":-8,"n":0})
        ]
    );
    assert_eq!(
        result
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate
            .match_rows,
        10
    );
    #[cfg(debug_assertions)]
    assert_eq!(observed.finish().join_count_weights, 0);
}

#[test]
fn direct_join_aggregate_count_handles_empty_hot_and_ordered_builds_across_lanes() {
    const N: usize = 16384;
    let pairs = [Some(2_i64), Some(4), Some(2), None]
        .into_iter()
        .cycle()
        .take(N);
    let left = Fixture::new(
        StructArray::from_fields(&[(
            "group",
            PrimitiveArray::from_option_iter(pairs).into_array(),
        )])
        .unwrap()
        .into_array(),
        2048,
    );
    for keys in [
        Vec::new(),
        vec![Some(2); 2049],
        vec![Some(4), Some(4), Some(2)],
        vec![None, None],
    ] {
        let right = basis(&keys, "key", true);
        let count = |key| keys.iter().filter(|v| **v == Some(key)).count();
        let plan = grouped(&left, &right, Some("payload"));
        for lanes in [1, 2] {
            let prepared = prepare_relational(
                &plan,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
            )
            .unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let actual = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&actual),
                [
                    json!({"bucket":2,"n":(N/2)*count(2)}),
                    json!({"bucket":4,"n":(N/4)*count(4)}),
                    json!({"bucket":null,"n":0})
                ]
            );
            let work = &actual
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate;
            assert_eq!(
                usize::try_from(work.match_rows).unwrap(),
                N / 2 * count(2).max(1) + N / 4 * count(4).max(1) + N / 4
            );
            assert_eq!(work.match_rows, work.aggregate_rows);
            assert!(work.match_batches <= N as u64);
            drop(actual);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}
