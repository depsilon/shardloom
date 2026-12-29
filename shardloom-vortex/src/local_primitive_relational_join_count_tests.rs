//! Grouped left counts retain key frequencies at the ordinary join boundary.

use super::*;
use serde_json::Value;
use shardloom_core::{ComparisonOp, ScalarValue};
use vortex::array::{
    ArrayParts,
    arrays::{VarBin, VarBinArray},
    dtype::Nullability,
};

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

fn with_filter(left: &Fixture, right: &Fixture, target: Option<&str>) -> VortexRelationalPlan {
    let mut plan = grouped(left, right, target);
    let VortexRelationalPlan::Aggregate(aggregate) = &mut plan else {
        unreachable!()
    };
    let VortexRelationalPlan::Join(join) = &mut aggregate.input else {
        unreachable!()
    };
    join.condition = Some(Expression::new(
        ExprId::new("accepted").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(Expression::column(
                ExprId::new("condition").unwrap(),
                ColumnRef::new("right.note").unwrap(),
            )),
            op: ComparisonOp::NotEq,
            right: Box::new(Expression::literal(
                ExprId::new("excluded").unwrap(),
                ScalarValue::Utf8("no".into()),
            )),
        },
    ));
    plan
}

fn noted(keys: Vec<Option<i64>>, notes: ArrayRef, nullable: bool) -> Fixture {
    let range = 0..i64::try_from(keys.len()).unwrap();
    let ids = if nullable {
        PrimitiveArray::from_option_iter(range.map(Some)).into_array()
    } else {
        PrimitiveArray::from_iter(range).into_array()
    };
    Fixture::new(
        StructArray::from_fields(&[
            ("key", PrimitiveArray::from_option_iter(keys).into_array()),
            ("id", ids),
            ("note", notes),
        ])
        .unwrap()
        .into_array(),
        2,
    )
}

#[test]
fn parallel_count_witnesses_merge_across_build_ranges_before_a_tiny_probe() {
    const ROWS: usize = 32_771;
    let left = basis(&[Some(4), Some(2), Some(4), Some(-3), None], "group", true);
    // Empty first range, duplicate across a boundary, then an inversion.
    let keys = (0..ROWS).map(|row| match row {
        0..8192 => None,
        20480..32768 => Some(4),
        _ => Some(2_i64),
    });
    let right = Fixture::new(
        StructArray::from_fields(&[("key", PrimitiveArray::from_option_iter(keys).into_array())])
            .unwrap()
            .into_array(),
        2048,
    );
    for (target, missed, nulls) in [
        (None, 1, 1),
        (Some("bucket"), 1, 0),
        (Some("matched"), 0, 0),
    ] {
        let plan = grouped(&left, &right, target);
        for lanes in [1, 2, 4] {
            let prepared = prepare_relational(
                &plan,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
            )
            .unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [
                    json!({"bucket":4,"n":24576}),
                    json!({"bucket":2,"n":12291}),
                    json!({"bucket":-3,"n":missed}),
                    json!({"bucket":null,"n":nulls})
                ]
            );
            let certificate = &result.execution.native_io_certificate;
            assert!(certificate.is_certified() && !certificate.fallback_attempted);
            assert_eq!(certificate.join_work.direct_aggregate.match_rows, 36869);
            assert_eq!(
                result.execution.operator_workers,
                shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64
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
fn parallel_counts_publish_one_rank_directory_for_gapped_duplicate_keys() {
    const ROWS: i64 = 65_536;
    let keys = (0..ROWS).map(|row| Some(5 * (row / 3)));
    let right = Fixture::new(
        StructArray::from_fields(&[("key", PrimitiveArray::from_option_iter(keys).into_array())])
            .unwrap()
            .into_array(),
        2048,
    );
    let last = 5 * ((ROWS - 1) / 3);
    let left = basis(
        &[
            Some(0),
            Some(5),
            Some(5),
            Some(10),
            Some(11),
            Some(last),
            None,
        ],
        "group",
        true,
    );
    let plan = grouped(&left, &right, Some("matched"));
    for lanes in [1, 4] {
        let prepared = prepare_relational(
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        )
        .unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(
            observed.finish().join_combined_witness_keys,
            if result.execution.operator_workers > 1 {
                ROWS as u64 / 3 + 1
            } else {
                0
            }
        );
        assert_eq!(
            json_rows(&result),
            [
                json!({"bucket":0,"n":3}),
                json!({"bucket":5,"n":6}),
                json!({"bucket":10,"n":3}),
                json!({"bucket":11,"n":0}),
                json!({"bucket":last,"n":1}),
                json!({"bucket":null,"n":0}),
            ]
        );
        let certificate = &result.execution.native_io_certificate;
        assert!(certificate.is_certified() && !certificate.fallback_attempted);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn filtered_witness_build_can_share_workers_with_a_tiny_probe() {
    use crate::relational_query::VortexRelationalFilter;
    use shardloom_core::temporal::TemporalDType;
    use vortex::array::arrays::ExtensionArray;
    const ROWS: i64 = 65_536;
    let DType::Extension(date) = &crate::native_temporal::vortex_dtype(
        &TemporalDType::parse("date32").unwrap(),
        Nullability::Nullable,
    )
    .unwrap() else {
        unreachable!()
    };
    let dates = |end: bool| {
        let storage = PrimitiveArray::from_option_iter((0..ROWS).map(|i| {
            if end {
                ((i % 13) != 0).then_some(if i % 5 == 0 { 10_i32 } else { 12_i32 })
            } else {
                Some(10_i32)
            }
        }));
        ExtensionArray::try_new(date.clone(), storage.into_array())
            .unwrap()
            .into_array()
    };
    let key = |i: i64| 3 * (i / 2);
    let right = Fixture::new(
        StructArray::from_fields(&[
            (
                "key",
                PrimitiveArray::from_iter((0..ROWS).map(key)).into_array(),
            ),
            ("open", dates(false)),
            ("close", dates(true)),
        ])
        .unwrap()
        .into_array(),
        2048,
    );
    let col = |name| {
        Box::new(Expression::column(
            ExprId::new(name).unwrap(),
            ColumnRef::new(name).unwrap(),
        ))
    };
    let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: right.scan(),
        predicate: Expression::new(
            ExprId::new("active").unwrap(),
            ExpressionKind::Compare {
                left: col("open"),
                op: ComparisonOp::Lt,
                right: col("close"),
            },
        ),
    }));
    let left = basis(&[Some(0), Some(0), Some(1), Some(3), None], "group", true);
    let plan = aggregate(
        VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: left.scan(),
            right: filtered,
            kind: JoinKind::LeftSemi,
            condition: None,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("group").unwrap(),
                right: ColumnRef::new("key").unwrap(),
            }],
            columns: vec![column(Side::Left, "group", "bucket")],
        })),
        &["bucket"],
        vec![measure("count", None, "n")],
    );
    for lanes in [1, 4] {
        let prepared = prepare_relational(
            &plan,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap(),
        )
        .unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [json!({"bucket":0,"n":2}), json!({"bucket":3,"n":1})]
        );
        let certificate = &result.execution.native_io_certificate;
        assert!(certificate.is_certified() && !certificate.fallback_attempted);
        assert_eq!(
            result.execution.operator_workers,
            shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn conditional_counts_reduce_checked_ranges_before_a_tiny_probe() {
    const N: usize = 32_773;
    let left = basis(&[Some(2), Some(3), Some(2), Some(4), None], "group", true);
    let key = |row: usize| match row {
        0..8192 => None,
        _ if row.is_multiple_of(3) => Some(3_i64),
        _ => Some(2_i64),
    };
    let note = |row: usize| match row % 7 {
        0 => None,
        1 => Some("no"),
        _ => Some("λ"),
    };
    let count = |wanted| {
        (0..N)
            .filter(|&row| key(row) == Some(wanted) && note(row) == Some("λ"))
            .count()
    };
    let right = Fixture::new(
        StructArray::from_fields(&[
            (
                "key",
                PrimitiveArray::from_option_iter((0..N).map(key)).into_array(),
            ),
            (
                "note",
                VarBinArray::from((0..N).map(note).collect::<Vec<_>>()).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        2048,
    );
    for (target, missed, nulls) in [
        (None, 1, 1),
        (Some("bucket"), 1, 0),
        (Some("matched"), 0, 0),
    ] {
        let plan = with_filter(&left, &right, target);
        for lanes in [1, 2, 4] {
            let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
            let prepared = prepare_relational(&plan, policy).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [
                    json!({"bucket":2,"n":2*count(2)}),
                    json!({"bucket":3,"n":count(3)}),
                    json!({"bucket":4,"n":missed}),
                    json!({"bucket":null,"n":nulls}),
                ]
            );
            let certificate = &result.execution.native_io_certificate;
            assert!(certificate.is_certified() && !certificate.fallback_attempted);
            assert_eq!(
                result.execution.operator_workers,
                shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64
            );
            assert_eq!(
                certificate.join_work.direct_aggregate.match_rows,
                (2 * count(2) + count(3) + 2) as u64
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
fn grouped_counts_accept_only_true_right_conditions_across_batches() {
    let left = basis(&[Some(2), Some(3), Some(2), Some(4), None], "group", true);
    let right = noted(
        vec![Some(2), Some(3), Some(2), None, Some(2), Some(3), Some(9)],
        VarBinArray::from(vec![
            Some("λ"),
            None,
            Some("no"),
            Some("λ"),
            Some("yes"),
            Some("no"),
            Some("ok"),
        ])
        .into_array(),
        false,
    );
    for (target, expected) in [
        (None, [4, 1, 1, 1]),
        (Some("bucket"), [4, 1, 1, 0]),
        (Some("payload"), [4, 0, 0, 0]),
        (Some("matched"), [4, 0, 0, 0]),
    ] {
        let plan = with_filter(&left, &right, target);
        for plan in [plan.clone(), plan.compact_streaming()] {
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let want = [Some(2), Some(3), Some(4), None]
                .into_iter()
                .zip(expected)
                .map(|(k, n)| json!({"bucket":k,"n":n}))
                .collect::<Vec<_>>();
            for limit in [1, 3, 32] {
                #[cfg(debug_assertions)]
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let mut rows = Vec::new();
                let result = prepared
                    .for_each_json_batch(&CancellationToken::default(), limit, 1 << 20, |batch| {
                        rows.extend(
                            serde_json::from_str::<Vec<Value>>(batch.values_json.value()).unwrap(),
                        );
                        Ok(())
                    })
                    .unwrap();
                assert_eq!(rows, want);
                assert_eq!(
                    result
                        .native_io_certificate
                        .join_work
                        .direct_aggregate
                        .match_rows,
                    7
                );
                assert!(!result.native_io_certificate.fallback_attempted);
                #[cfg(debug_assertions)]
                {
                    let counts = observed.finish();
                    assert_eq!(counts.join_count_weights, 5);
                    assert_eq!(counts.join_condition_rows, 7);
                    assert_eq!(counts.join_retained_right_rows, 2);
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
fn conditional_counts_preserve_intake_errors_even_on_unmatched_rows() {
    let notes = || {
        let data = VarBinArray::from(vec![&b"ok"[..], &b"\xff"[..], &b"no"[..]]);
        let slots = data.slots().iter().cloned().collect();
        VarBinArray::try_from_parts(ArrayParts::new(
            VarBin,
            DType::Utf8(Nullability::NonNullable),
            3,
            data.into_data(),
            slots,
        ))
        .unwrap()
        .into_array()
    };
    let right = |nullable| noted(vec![Some(2), Some(9), Some(2)], notes(), nullable);
    let ordinary = right(true);
    let candidate = right(false);
    for key in [2, 9] {
        let left = basis(&[Some(key)], "group", true);
        let run = |source: &Fixture| {
            let plan = with_filter(&left, source, Some("payload"));
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let rows = prepared
                .collect_jsonl(&CancellationToken::default())
                .map(|result| json_rows(&result))
                .map_err(|error| error.to_string());
            #[cfg(debug_assertions)]
            assert_eq!(observed.finish().join_count_weights, 0);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
            rows
        };
        let actual = run(&candidate);
        assert_eq!(actual, run(&ordinary));
        // This fixture's scan validates the whole physical field before
        // the join. The unchecked in-memory case is covered at the join.
        assert!(actual.unwrap_err().contains("invalid utf-8:"));
    }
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
