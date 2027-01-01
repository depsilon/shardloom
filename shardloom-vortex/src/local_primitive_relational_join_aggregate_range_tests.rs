//! Range-local position consumers must release their probes, return exact
//! state in source order, and leave build-tail emission with the coordinator.

use super::*;

const HALF: usize = 8192;
const ROWS: usize = 2 * HALF;
const LARGE: i64 = 1 << 60;

#[path = "local_primitive_relational_join_build_range_tests.rs"]
mod build_tests;

#[path = "local_primitive_relational_join_chain_range_tests.rs"]
mod chain_tests;

#[path = "local_primitive_relational_join_scalar_fold_tests.rs"]
mod scalar_fold_tests;

#[path = "local_primitive_relational_join_group_product_tests.rs"]
mod group_product_tests;

fn sources(amount: ArrayRef) -> [Fixture; 2] {
    // The second range introduces a new key and cancels the first range's
    // large integer. An f64 conversion during the merge would lose one.
    let fact = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_option_iter((0..ROWS).map(|row| match row {
                1 => Some(9_i64),
                2 => None,
                i if i == HALF + 1 => Some(1),
                _ => Some(3),
            }))
            .into_array(),
        ),
        ("amount", amount),
    ])
    .unwrap()
    .into_array();
    let dim = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_option_iter([Some(1_i64), Some(3), Some(8), None]).into_array(),
        ),
        (
            "name",
            PrimitiveArray::from_iter([101_i64, 303, 808, 999]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    [Fixture::new(fact, HALF / 2), Fixture::new(dim, 2)]
}

fn amount(row: usize) -> Option<i64> {
    match row {
        0 => Some(LARGE),
        3 => Some(1),
        HALF => Some(-LARGE),
        i if i == HALF + 1 => Some(7),
        _ => None,
    }
}

fn request(source: &[Fixture; 2], kind: JoinKind) -> VortexRelationalPlan {
    let membership = matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti);
    let mut columns = vec![column(Side::Left, "amount", "value")];
    if !membership {
        columns.push(column(Side::Right, "name", "tag"));
    }
    let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: source[0].scan(),
        right: source[1].scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("k").unwrap(),
        }],
        columns,
    }));
    aggregate(
        join,
        if membership { &[] } else { &["tag"] },
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("value"), "total"),
            measure("count", Some("value"), "present"),
        ],
    )
}

fn with_lanes(lanes: usize) -> VortexLocalPrimitiveExecutionPolicy {
    VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap()
}

#[test]
fn grouped_join_reuses_a_build_dictionary_without_merging_null_and_empty_text() {
    use vortex::{
        array::arrays::{DictArray, VarBinViewArray},
        encodings::fastlanes::BitPackedData,
    };
    const DIM: usize = 2048;
    const LABELS: [&str; 8] = ["", "A", "B", "C", "D", "E", "F", "G"];
    let codes = PrimitiveArray::from_iter((0..2048_u16).map(|i| i % 8)).into_array();
    let packed = BitPackedData::encode(
        &codes,
        3,
        &mut VortexSession::default().create_execution_ctx(),
    )
    .unwrap()
    .into_array();
    let build = StructArray::from_fields(&[
        ("k", PrimitiveArray::from_iter(0..2048_i64).into_array()),
        (
            "name",
            DictArray::try_new(packed, VarBinViewArray::from_iter_str(LABELS).into_array())
                .unwrap()
                .into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let key = |i: usize| i * 17 % (DIM + 1);
    let fact = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_iter((0..ROWS).map(|i| i64::try_from(key(i)).unwrap()))
                .into_array(),
        ),
        (
            "amount",
            PrimitiveArray::from_iter((0..ROWS).map(|_| 1_i64)).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let inputs = [Fixture::new(fact, HALF / 2), Fixture::new(build, DIM)];
    for kind in [JoinKind::Inner, JoinKind::Left, JoinKind::Full] {
        let mut counts = [0_u32; 9];
        for i in 0..ROWS {
            let id = key(i);
            if id < DIM {
                counts[id % 8] += 1;
            } else if kind != JoinKind::Inner {
                counts[8] += 1;
            }
        }
        let expected = counts.into_iter().enumerate().filter(|(_, n)| *n != 0)
            .map(|(group, n)| json!({"tag":LABELS.get(group), "rows":n, "total":f64::from(n), "present":n}))
            .collect::<Vec<_>>();
        let plan = request(&inputs, kind);
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected, "{kind:?} on {lanes} lanes");
            let receipt = &result.execution.native_io_certificate;
            assert!(receipt.is_certified() && !receipt.fallback_attempted);
            let rows = u64::from(counts.iter().sum::<u32>());
            assert_eq!(receipt.join_work.direct_aggregate.aggregate_rows, rows);
            #[cfg(debug_assertions)]
            {
                let evidence = observed.finish();
                if lanes == 1 {
                    assert!(
                        evidence.join_dictionary_borrowed_rows >= rows / 2,
                        "{kind:?}: {}",
                        evidence.join_dictionary_borrowed_rows
                    );
                    assert_eq!(evidence.join_dictionary_bindings, 1);
                }
            }
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn grouped_outer_probe_never_aliases_a_missing_build_row_and_zero() {
    let fact = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_iter((0..ROWS).map(|i| i64::try_from(i % 4).unwrap()))
                .into_array(),
        ),
        (
            "amount",
            PrimitiveArray::from_iter((0..ROWS).map(|_| 1_i64)).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let dimension = StructArray::from_fields(&[
        ("k", PrimitiveArray::from_iter([1_i64, 2, 3]).into_array()),
        (
            "name",
            PrimitiveArray::from_option_iter([Some(0_i64), None, Some(-1)]).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    let inputs = [Fixture::new(fact, HALF / 2), Fixture::new(dimension, 2)];
    let quarter = ROWS / 4;
    let sum = |rows| f64::from(u32::try_from(rows).unwrap());
    // The unmatched key 0 and the stored NULL share a group. A matched
    // zero belongs to a different group even if the first row is absent.
    let expected = [
        json!({"tag":null, "rows":HALF, "total":sum(HALF), "present":HALF}),
        json!({"tag":0, "rows":quarter, "total":sum(quarter), "present":quarter}),
        json!({"tag":-1, "rows":quarter, "total":sum(quarter), "present":quarter}),
    ];
    for kind in [JoinKind::Left, JoinKind::Full] {
        let plan = request(&inputs, kind);
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected, "{kind:?} on {lanes} lanes");
            let receipt = &result.execution.native_io_certificate;
            assert!(receipt.is_certified());
            assert!(!receipt.fallback_attempted);
            assert_eq!(
                receipt.join_work.direct_aggregate.aggregate_rows,
                ROWS as u64
            );
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                if lanes == 1 {
                    assert!(counts.key_cache_hits > 0);
                    assert_eq!(counts.key_inline_cache_hits, 0);
                    assert_eq!(counts.key_cache_slots, counts.key_cache_batches * 3);
                    assert_eq!(counts.join_selection_bindings, 0);
                }
            }
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn grouped_probe_lends_each_held_batch_across_bounded_frames() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    for kind in [JoinKind::Inner, JoinKind::Full] {
        let plan = request(&source, kind);
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            // A blocking join owns its input. JSON and native collection
            // must agree on the scan even when their output sinks differ.
            let reference = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let prior = &reference
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate;
            assert_eq!(prior.match_batches, 8);
            let pool = prepared.session.shared_memory_pool();
            let mut sink =
                crate::local_primitives::collect::JsonRows::new(&pool, 1 << 20, true).unwrap();
            let result = prepared
                .for_each_batch(&CancellationToken::default(), |array, context| {
                    sink.append_native(&array, context)
                })
                .unwrap();
            let actual = sink.finish().unwrap();
            assert_eq!(
                actual.value(),
                reference.result_jsonl.value(),
                "{kind:?} on {lanes} lanes"
            );
            let certificate = &result.native_io_certificate;
            assert!(certificate.is_certified());
            assert!(!certificate.fallback_attempted);
            let work = &certificate.join_work.direct_aggregate;
            assert_eq!(work.source_batches_declined, 0);
            assert_eq!(work.match_rows, prior.match_rows);
            assert_eq!(work.validated_cells, prior.validated_cells);
            // Sparse matches in the first page cannot pull values from
            // the next page ahead of that page's validation barrier.
            assert_eq!(work.match_batches, prior.match_batches);
            // The serial full join keeps the file projection's four
            // native chunks. The range scanner delivers two larger ones.
            let batches = if kind == JoinKind::Full && lanes == 1 {
                4
            } else {
                2
            };
            assert_eq!(
                work.source_batches_direct, batches,
                "{kind:?} on {lanes} lanes"
            );
            assert_eq!(
                prior.source_batches_direct, batches,
                "{kind:?} on {lanes} lanes"
            );
            assert_eq!(result.operator_workers, if lanes == 1 { 1 } else { 2 });
            drop((reference, result, actual));
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn grouped_probe_keeps_explicit_small_delivery_pages() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    for lanes in [1, 4] {
        let prepared =
            prepare_relational(&request(&source, JoinKind::Full), with_lanes(lanes)).unwrap();
        let token = CancellationToken::default();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let reference = prepared.collect_jsonl(&token).unwrap();
        let mut actual = Vec::new();
        let page = 512;
        let result = prepared
            .for_each_json_batch(&token, page, 1 << 20, |batch| {
                assert!(batch.rows <= page);
                actual.extend(
                    serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                        .unwrap(),
                );
                Ok(())
            })
            .unwrap();
        let work = &result.native_io_certificate.join_work.direct_aggregate;
        assert_eq!(work.source_batches_direct, (ROWS / page) as u64);
        assert_eq!(work.match_batches, (ROWS / page) as u64);
        assert_eq!(actual, json_rows(&reference));
        drop((result, reference));
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn held_join_checks_only_selected_values_in_each_sparse_page() {
    use vortex::array::arrays::VarBinViewArray;
    // One match in each input page, including the final partial page.
    // Keep a hole inside a build too large for the small IN list. The
    // source bounds cannot remove it before the position lookup.
    let rows = HALF * 2 + 23;
    for invalid_last in [false, true] {
        let survives = |row: usize| row % 2048 == 5;
        let fact = StructArray::from_fields(&[
            (
                "k",
                PrimitiveArray::from_iter((0..rows).map(|i| if survives(i) { 3_i64 } else { 2 }))
                    .into_array(),
            ),
            (
                "amount",
                PrimitiveArray::from_iter((0..rows).map(|i| {
                    if survives(i) && !(invalid_last && i == ROWS + 5) {
                        0.25
                    } else {
                        f64::INFINITY
                    }
                }))
                .into_array(),
            ),
            (
                "label",
                VarBinViewArray::from_iter_str(
                    (0..rows).map(|i| if i % 2 == 0 { "alpha" } else { "βeta" }),
                )
                .into_array(),
            ),
        ])
        .unwrap()
        .into_array();
        let build = StructArray::from_fields(&[
            (
                "k",
                PrimitiveArray::from_iter((1_i64..70).filter(|&i| i != 2)).into_array(),
            ),
            (
                "name",
                PrimitiveArray::from_iter((1_i64..70).filter(|&i| i != 2).map(|i| 101 * i))
                    .into_array(),
            ),
        ])
        .unwrap()
        .into_array();
        let inputs = [Fixture::new(fact, HALF), Fixture::new(build, 68)];
        let mut query = request(&inputs, JoinKind::Inner);
        let VortexRelationalPlan::Aggregate(group) = &mut query else {
            unreachable!()
        };
        group.measures.truncate(1);
        let VortexRelationalPlan::Join(join) = &mut group.input else {
            unreachable!()
        };
        join.columns.push(column(Side::Left, "label", "hidden"));
        for lanes in [1, 4] {
            let prepared = prepare_relational(&query, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let pool = prepared.session.shared_memory_pool();
            let mut sink =
                crate::local_primitives::collect::JsonRows::new(&pool, 1 << 20, true).unwrap();
            let result = prepared
                .for_each_batch(&CancellationToken::default(), |array, context| {
                    sink.append_native(&array, context)
                });
            let actual = sink.finish().unwrap();
            let reference = prepared.collect_jsonl(&CancellationToken::default());
            if invalid_last {
                assert_eq!(actual.value(), "");
                let err = result.err().unwrap().to_string();
                assert_eq!(err, reference.err().unwrap().to_string());
                assert!(err.contains("finite"), "{err}");
                assert_eq!(prepared.snapshot().completed_executions, 0);
            } else {
                let execution = result.unwrap();
                let work = &execution.native_io_certificate.join_work.direct_aggregate;
                assert_eq!(work.source_batches_declined, 0);
                assert_eq!(work.match_rows, 9);
                assert_eq!(work.source_batches_direct, 3);
                assert_eq!(work.match_batches, 9);
                assert_eq!(work.validated_cells, 27);
                let reference = reference.unwrap();
                assert_eq!(actual.value(), reference.result_jsonl.value());
                assert_eq!(json_rows(&reference), vec![json!({"tag":303, "rows":9})]);
                let json = &reference
                    .execution
                    .native_io_certificate
                    .join_work
                    .direct_aggregate;
                assert_eq!(json.source_batches_direct, work.source_batches_direct);
                assert_eq!(json.match_batches, work.match_batches);
                assert_eq!(json.validated_cells, work.validated_cells);
            }
            drop(actual);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn held_join_respects_probe_headroom_and_releases_the_batch() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    let prepared = prepare_relational(&request(&source, JoinKind::Full), with_lanes(1)).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let pool = prepared.session.memory();
    let budget = pool.snapshot();
    let pressure = pool
        .reserve(budget.limit_bytes - budget.reserved_bytes - (4 << 20))
        .unwrap();
    let collect = || {
        let mut rows = Vec::new();
        let result = prepared
            .for_each_batch(&CancellationToken::default(), |array, context| {
                let mut sink =
                    crate::local_primitives::collect::JsonRows::new(context.memory(), 8192, true)?;
                sink.append_native(&array, context)?;
                rows.extend(sink.finish()?.value().lines().map(str::to_owned));
                Ok(())
            })
            .unwrap();
        let work = &result.native_io_certificate.join_work.direct_aggregate;
        assert_eq!(work.match_batches, 8);
        assert_eq!(work.aggregate_rows, ROWS as u64);
        (work.source_batches_direct, rows)
    };
    let constrained = collect();
    assert_eq!(constrained.0, 8);
    drop(pressure);
    let unconstrained = collect();
    assert_eq!(unconstrained.0, 4);
    assert_eq!(constrained.1, unconstrained.1);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}

#[test]
fn joined_prefix_merges_duplicate_ties_before_a_single_unmatched_tail() {
    use crate::relational_query::{
        VortexRelationalLimit, VortexRelationalNullOrder, VortexRelationalOrderKey,
        VortexRelationalSort,
    };
    let keys = (0..ROWS)
        .map(|i| (i % HALF == 1).then_some(2_u64))
        .collect::<Vec<_>>();
    let ids = (0..u32::try_from(ROWS).unwrap()).collect::<Vec<_>>();
    let left = Fixture::new(keyed(&keys, &ids), HALF / 2);
    let right = Fixture::new(
        keyed(&[Some(2), Some(2), Some(9), None], &[40, 40, 90, 50]),
        2,
    );
    let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
            input: join(&left, &right, JoinKind::Full),
            keys: vec![VortexRelationalOrderKey {
                column: ColumnRef::new("credit").unwrap(),
                descending: true,
                nulls: Some(VortexRelationalNullOrder::Last),
            }],
        })),
        offset: 1,
        count: 6,
    }));
    for lanes in [1, 4] {
        let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let session = crate::local_primitives::native_relational_observation::Session::start();
        let out = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&out),
            vec![
                json!({"debit":null, "credit":50}),
                json!({"debit":1, "credit":40}),
                json!({"debit":1, "credit":40}),
                json!({"debit":HALF+1, "credit":40}),
                json!({"debit":HALF+1, "credit":40}),
                json!({"debit":0, "credit":null}),
            ]
        );
        #[cfg(debug_assertions)]
        assert_eq!(
            session.finish().sort_probe_range_merges,
            if lanes == 1 { 0 } else { 2 }
        );
        assert!(out.execution.native_io_certificate.is_certified());
        drop(out);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn grouped_probe_ranges_keep_first_seen_order_exact_sums_and_one_build_tail() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    for kind in [
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
    ] {
        let unmatched = matches!(kind, JoinKind::Left | JoinKind::Full);
        let tail = matches!(kind, JoinKind::Right | JoinKind::Full);
        let mut expected = vec![json!({"tag":303,"rows":ROWS-3,"total":1.0,"present":3})];
        if unmatched {
            expected.push(json!({"tag":null,"rows":2,"total":null,"present":0}));
        }
        expected.push(json!({"tag":101,"rows":1,"total":7.0,"present":1}));
        if tail {
            for tag in [808, 999] {
                expected.push(json!({"tag":tag,"rows":1,"total":null,"present":0}));
            }
        }
        let mut direct = if unmatched { ROWS } else { ROWS - 2 };
        let membership = match kind {
            JoinKind::LeftSemi => {
                expected = vec![json!({"rows":ROWS-2,"total":8.0,"present":4})];
                true
            }
            JoinKind::LeftAnti => {
                expected = vec![json!({"rows":2,"total":null,"present":0})];
                direct = 2;
                true
            }
            _ => false,
        };
        let plan = request(&source, kind);
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            assert!(prepared.collect_jsonl(&cancelled).is_err());
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected, "{kind:?}, lanes={lanes}");
            assert_eq!(
                result.execution.operator_workers,
                if lanes == 1 { 1 } else { 2 }
            );
            let certificate = &result.execution.native_io_certificate;
            assert!(certificate.is_certified());
            assert!(!certificate.fallback_attempted);
            let work = &certificate.join_work.direct_aggregate;
            assert_eq!(work.chains_considered, 1);
            assert!(work.source_batches_direct > 0);
            assert_eq!(work.source_batches_declined, 0);
            assert_eq!(work.aggregate_rows, direct as u64);
            assert_eq!(work.match_rows, work.aggregate_rows);
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                if lanes == 1 && unmatched {
                    assert_eq!(
                        counts.join_selection_bindings, 0,
                        "resident build keys can use the join's own nullable coordinates"
                    );
                }
            }
            assert_eq!(
                work.validated_cells,
                work.match_rows * if membership { 1 } else { 2 }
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
fn grouped_probe_ranges_respect_aliases_before_the_probe_and_after_the_build_tail() {
    fn select(input: VortexRelationalPlan, columns: &[(&str, &str)]) -> VortexRelationalPlan {
        VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
            input,
            expressions: columns
                .iter()
                .map(|&(name, alias)| {
                    (
                        alias.into(),
                        Expression::column(
                            ExprId::new(alias).unwrap(),
                            ColumnRef::new(name).unwrap(),
                        ),
                    )
                })
                .collect(),
        }))
    }

    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    let expected = prepare_relational(&request(&source, JoinKind::Full), with_lanes(1))
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: select(source[0].scan(), &[("amount", "charge"), ("k", "probe")]),
        right: source[1].scan(),
        kind: JoinKind::Full,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("probe").unwrap(),
            right: ColumnRef::new("k").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "charge", "paid"),
            column(Side::Right, "name", "label"),
        ],
    }));
    let projected = select(join, &[("label", "region"), ("paid", "cost")]);
    let plan = aggregate(
        select(projected, &[("cost", "value"), ("region", "tag")]),
        &["tag"],
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("value"), "total"),
            measure("count", Some("value"), "present"),
        ],
    );
    for request in [plan.clone(), plan.compact_streaming()] {
        let prepared = prepare_relational(&request, with_lanes(2)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let actual = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&actual), json_rows(&expected));
        assert_eq!(actual.execution.operator_workers, 2);
        let work = &actual
            .execution
            .native_io_certificate
            .join_work
            .direct_aggregate;
        assert_eq!(work.match_rows, ROWS as u64);
        assert_eq!(work.source_batches_declined, 0);
        assert_eq!(work.source_batches_direct, 2);
        assert_eq!(work.match_batches, 8);
        drop(actual);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn joined_decimal_ranges_widen_before_cancellation_and_append_the_build_tail_once() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    // Each half exceeds i128 in magnitude. Only the final answer is
    // required to fit decimal(38,2). The unmatched build adds two groups.
    let large = 9 * 10_i128.pow(37);
    let source = sources(
        DecimalArray::from_option_iter(
            (0..ROWS).map(|row| match row {
                0 | 3 => Some(large),
                4 => Some(7_i128),
                HALF => Some(-large),
                i if i == HALF + 2 => Some(-large),
                _ => None,
            }),
            DecimalDType::new(38, 2),
        )
        .into_array(),
    );
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
    ] {
        let plan = request(&source, kind);
        let expected = prepare_relational(&plan, with_lanes(1))
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&expected);
        assert_eq!(rows[0]["total"], "decimal128(38,2):7");
        assert_eq!(rows[0]["present"], 5);
        for request in [plan.clone(), plan.compact_streaming()] {
            let prepared = prepare_relational(&request, with_lanes(4)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let actual = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&actual), rows, "{kind:?}");
            assert_eq!(actual.execution.operator_workers, 2);
            let proof = &actual.execution.native_io_certificate;
            assert!(proof.is_certified());
            assert!(!proof.fallback_attempted);
            assert_eq!(proof.join_work.direct_aggregate.chains_considered, 0);
            drop(actual);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

fn decimal_chain(source: &[Fixture; 2], kind: JoinKind) -> (Fixture, VortexRelationalPlan) {
    let VortexRelationalPlan::Aggregate(group) = request(source, JoinKind::Inner) else {
        unreachable!()
    };
    let dim = Fixture::new(
        StructArray::from_fields(&[
            (
                "k",
                PrimitiveArray::from_option_iter([
                    Some(303_i64),
                    Some(303),
                    Some(101),
                    Some(808),
                    None,
                ])
                .into_array(),
            ),
            (
                "key",
                PrimitiveArray::from_iter([50_i64, 50, 60, 70, 80]).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        2,
    );
    let joined = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: group.input,
        right: dim.scan(),
        kind,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("tag").unwrap(),
            right: ColumnRef::new("k").unwrap(),
        }],
        columns: vec![
            column(Side::Left, "value", "amount"),
            column(Side::Right, "key", "group"),
        ],
    }));
    (dim, joined)
}

#[test]
fn decimal_chain_lends_only_probe_rows_after_membership() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let fixtures = sources(
        DecimalArray::from_option_iter(
            (0..ROWS).map(|row| amount(row).map(i128::from)),
            DecimalDType::new(24, 2),
        )
        .into_array(),
    );
    let witness = Fixture::new(
        StructArray::from_fields(&[(
            "k",
            PrimitiveArray::from_option_iter([Some(303_i64), None, Some(303)]).into_array(),
        )])
        .unwrap()
        .into_array(),
        2,
    );
    for (kind, key, count, total) in [
        (JoinKind::LeftSemi, 303, ROWS - 3, "decimal128(38,2):1"),
        (JoinKind::LeftAnti, 101, 1, "decimal128(38,2):7"),
    ] {
        let (_unused, mut chain) = decimal_chain(&fixtures, kind);
        let VortexRelationalPlan::Join(join) = &mut chain else {
            unreachable!()
        };
        join.right = witness.scan();
        join.columns[1] = column(Side::Left, "tag", "group");
        let request = aggregate(
            chain,
            &["group"],
            vec![
                measure("count", None, "rows"),
                measure("sum", Some("amount"), "total"),
            ],
        );
        for lanes in [1, 4] {
            let prepared = prepare_relational(&request, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let actual = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let result = json_rows(&actual);
            assert_eq!(result.len(), 1);
            assert_eq!(result[0]["group"], key);
            assert_eq!(result[0]["rows"], count);
            assert_eq!(result[0]["total"], total);
            let proof = &actual.execution.native_io_certificate;
            assert!(proof.is_certified() && !proof.fallback_attempted);
            let work = &proof.join_work.direct_aggregate;
            if lanes == 4 {
                assert_eq!(work.chains_considered, 1);
                assert_eq!(work.source_batches_declined, 0, "{kind:?} {work:?}");
                assert_eq!(work.aggregate_rows, count as u64, "{kind:?} {work:?}");
            } else {
                // The serial plan consumes ordinary joined rows as a reference.
                assert_eq!(work.chains_considered, 0);
            }
            drop(actual);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn decimal_inner_chain_lends_positions_to_grouped_columns_and_expressions() {
    use shardloom_core::BinaryOp;
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let source = sources(
        DecimalArray::from_option_iter(
            (0..ROWS).map(|row| amount(row).map(i128::from)),
            DecimalDType::new(24, 2),
        )
        .into_array(),
    );
    let (_dim, joined) = decimal_chain(&source, JoinKind::Inner);
    let project = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: joined.clone(),
        expressions: vec![
            (
                "bucket".into(),
                Expression::new(
                    ExprId::new("bucket").unwrap(),
                    ExpressionKind::Column(ColumnRef::new("group").unwrap()),
                ),
            ),
            measure_tests::arithmetic("twice", "amount", BinaryOp::Add, "amount"),
        ],
    }));
    for (input, group, field, sum) in [
        (joined, "group", "amount", "decimal128(38,2):2"),
        (project, "bucket", "twice", "decimal128(38,2):4"),
    ] {
        let plan = aggregate(
            input,
            &[group],
            vec![
                measure("count", None, "rows"),
                measure("count", Some(field), "present"),
                measure("sum", Some(field), "total"),
            ],
        );
        let expected = prepare_relational(&plan, with_lanes(1))
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&expected);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["rows"], 2 * (ROWS - 3));
        assert_eq!(rows[0]["present"], 6);
        assert_eq!(rows[0]["total"], sum);
        assert_eq!(rows[1]["rows"], 1);
        assert_eq!(rows[1]["present"], 1);
        for request in [plan.clone(), plan.compact_streaming()] {
            let prepared = prepare_relational(&request, with_lanes(4)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let actual = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&actual), rows);
            assert_eq!(actual.execution.operator_workers, 2);
            let proof = &actual.execution.native_io_certificate;
            assert!(proof.is_certified());
            assert!(!proof.fallback_attempted);
            let work = &proof.join_work.direct_aggregate;
            assert_eq!(work.chains_considered, 1);
            assert_eq!(work.source_batches_declined, 0);
            assert_eq!(work.aggregate_rows, (2 * (ROWS - 3) + 1) as u64);
            drop(actual);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

fn collect_day_chain(
    day: ArrayRef,
) -> Vec<(
    Vec<serde_json::Value>,
    shardloom_core::native_join_work::NativeJoinAggregateWork,
)> {
    use vortex::array::{
        arrays::{ConstantArray, DecimalArray},
        dtype::DecimalDType,
    };

    let [fact, _] = sources(
        DecimalArray::from_option_iter(
            (0..ROWS).map(|i| amount(i).map(i128::from)),
            DecimalDType::new(24, 2),
        )
        .into_array(),
    );
    let decimal_key = matches!(day.dtype(), vortex::array::dtype::DType::Decimal(..));
    let filtered = day.len() == 6;
    let rows = day.len();
    let keys = [Some(90_i64), Some(1), Some(3), Some(8), None, Some(91)];
    let names = [0_i64, 101, 303, 808, 999, 0];
    let range = if filtered { 0..6 } else { 1..5 };
    let stores = Fixture::new(
        StructArray::from_fields(&[
            (
                "k",
                PrimitiveArray::from_option_iter(keys[range.clone()].iter().copied()).into_array(),
            ),
            (
                "name",
                PrimitiveArray::from_iter(names[range].iter().copied()).into_array(),
            ),
            ("opened", day),
            ("region", ConstantArray::new(9_i32, rows).into_array()),
        ])
        .unwrap()
        .into_array(),
        if filtered { 3 } else { 4 },
    );
    let fixtures = [fact, stores];
    // Keep both file owners live for the complete joined plan.
    let (_rates, mut chain) = decimal_chain(&fixtures, JoinKind::Inner);
    let VortexRelationalPlan::Join(last) = &mut chain else {
        unreachable!()
    };
    let VortexRelationalPlan::Join(first) = &mut last.left else {
        unreachable!()
    };
    if filtered {
        let VortexRelationalPlan::Scan(scan) = &mut first.right else {
            unreachable!()
        };
        scan.predicate = Some(shardloom_core::PredicateExpr::Compare {
            column: ColumnRef::new("name").unwrap(),
            op: shardloom_core::ComparisonOp::Gt,
            value: shardloom_core::StatValue::Int64(0),
        });
    }
    for field in ["opened", "region"] {
        first.columns.push(column(Side::Right, field, field));
        last.columns.push(column(Side::Left, field, field));
    }
    let plan = aggregate(
        chain,
        &["group", "opened", "region"],
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("amount"), "total"),
        ],
    );
    let mut outcomes = Vec::new();
    for lanes in [1, 4] {
        let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let rows = json_rows(&result);
        assert_eq!(
            rows,
            vec![
                json!({"group":50,"opened":if decimal_key {json!("decimal128(20,2):-2")} else {json!(-2)},"region":9,"rows":2*(ROWS-3),"total":"decimal128(38,2):2"}),
                json!({"group":60,"opened":null,"region":9,"rows":1,"total":"decimal128(38,2):7"}),
            ]
        );
        let receipt = &result.execution.native_io_certificate;
        assert!(receipt.is_certified() && !receipt.fallback_attempted);
        // The serial input supplies the ordinary-row reference. At four
        // lanes the sealed chain can lend positions for every matched pair.
        if lanes > 1 {
            assert_eq!(
                receipt.join_work.direct_aggregate.source_batches_declined,
                0
            );
            assert_eq!(
                receipt.join_work.direct_aggregate.aggregate_rows,
                (2 * (ROWS - 3) + 1) as u64
            );
        }
        outcomes.push((rows, receipt.join_work.direct_aggregate));
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
    outcomes
}

#[test]
fn decimal_chain_carries_checked_decimal_keys_across_matches() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let opened = DecimalArray::from_option_iter(
        [None, Some(-2_i128), Some(1), Some(2)],
        DecimalDType::new(20, 2),
    )
    .into_array();
    let _ = collect_day_chain(opened);
}

#[test]
fn decimal_chain_carries_nullable_days_and_constant_buckets_across_matches() {
    use vortex::array::{arrays::ExtensionArray, dtype::Nullability};
    use vortex::encodings::fastlanes::{BitPackedData, FoR};
    use vortex::extension::datetime::{Date, TimeUnit};

    let mut execution = VortexSession::default().create_execution_ctx();
    let raw = PrimitiveArray::from_option_iter([None, Some(3_i32), Some(6), Some(7)]).into_array();
    let packed = BitPackedData::encode(&raw, 3, &mut execution)
        .unwrap()
        .into_array();
    let day = ExtensionArray::new(
        Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
        FoR::try_new(packed, (-5_i32).into()).unwrap().into_array(),
    )
    .into_array();

    // A physical file stores the dates. The scan constructs the filtered
    // coordinates across two temporal children, retaining the four middle rows.
    let days = PrimitiveArray::from_option_iter([
        Some(95_i32),
        None,
        Some(-2),
        Some(1),
        Some(2),
        Some(99),
    ]);
    let partitioned = ExtensionArray::new(
        Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
        days.into_array(),
    )
    .into_array();
    assert_eq!(collect_day_chain(day), collect_day_chain(partitioned));
}

#[test]
fn decimal_join_chain_keeps_fanout_and_one_unmatched_tail_after_all_ranges() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let source = sources(
        DecimalArray::from_option_iter(
            (0..ROWS).map(|row| amount(row).map(i128::from)),
            DecimalDType::new(24, 2),
        )
        .into_array(),
    );
    let (_dim, joined) = decimal_chain(&source, JoinKind::Full);
    let plan = aggregate(
        joined,
        &["group"],
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("amount"), "total"),
        ],
    );
    let expected = prepare_relational(&plan, with_lanes(1))
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let rows = json_rows(&expected);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0]["rows"], 2 * (ROWS - 3));
    assert_eq!(rows[0]["total"], "decimal128(38,2):2");
    assert_eq!(rows[1]["total"], "decimal128(38,2):7");
    assert_eq!(rows[2]["rows"], 1);
    assert_eq!(rows[3]["rows"], 1);
    for request in [plan.clone(), plan.compact_streaming()] {
        let prepared = prepare_relational(&request, with_lanes(4)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let actual = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&actual), rows);
        assert_eq!(actual.execution.operator_workers, 2);
        let proof = &actual.execution.native_io_certificate;
        assert!(proof.is_certified());
        assert!(!proof.fallback_attempted);
        assert_eq!(proof.join_work.direct_aggregate.chains_considered, 0);
        assert_eq!(proof.join_work.direct_aggregate.source_batches_declined, 0);
        drop(actual);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn filtered_join_reduces_calculated_values_and_respects_ordered_limits() {
    use crate::relational_query::{VortexRelationalFilter, VortexRelationalLimit};
    use shardloom_core::{BinaryOp, ComparisonOp};

    let source = sources(
        PrimitiveArray::from_option_iter(
            (0..ROWS).map(|i| (i % 2 == 0).then_some(if i < HALF { 5_i64 } else { 7 })),
        )
        .into_array(),
    );
    let VortexRelationalPlan::Aggregate(group) = request(&source, JoinKind::Left) else {
        unreachable!()
    };
    let expr = |name: &str| {
        Box::new(Expression::column(
            ExprId::new(name).unwrap(),
            ColumnRef::new(name).unwrap(),
        ))
    };
    let input = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: group.input,
        predicate: Expression::new(
            ExprId::new("less").unwrap(),
            ExpressionKind::Compare {
                left: expr("value"),
                op: ComparisonOp::Lt,
                right: expr("tag"),
            },
        ),
    }));
    let project = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input,
        expressions: vec![measure_tests::arithmetic(
            "amount",
            "value",
            BinaryOp::Add,
            "tag",
        )],
    }));
    for limited in [false, true] {
        let input = if limited {
            VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
                input: project.clone(),
                offset: HALF / 2 - 2,
                count: 3,
            }))
        } else {
            project.clone()
        };
        let plan = aggregate(
            input,
            &[],
            vec![
                measure("count", None, "n"),
                measure("sum", Some("amount"), "total"),
            ],
        );
        // One even probe in the first half has a NULL key. A global
        // three-row slice therefore straddles the two source ranges.
        let (n, sum) = if limited {
            (3, 308 + 310 * 2)
        } else {
            (HALF - 1, (HALF / 2 - 1) * 308 + HALF / 2 * 310)
        };
        for plan in [plan.clone(), plan.compact_streaming()] {
            for lanes in [1, 4] {
                let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(
                    json_rows(&result),
                    vec![json!({"n": n, "total": f64::from(u32::try_from(sum).unwrap())})]
                );
                if !limited && lanes > 1 {
                    assert_eq!(result.execution.operator_workers, 2);
                }
            }
        }
    }
}

#[test]
fn grouped_probe_keeps_ordered_or_unbounded_sums_on_one_owner() {
    let ordered = PrimitiveArray::from_option_iter((0..ROWS).map(|i| match i {
        0 => Some(1.0e30_f64),
        HALF => Some(-1.0e30),
        i if i == HALF + 2 => Some(1.0),
        _ => None,
    }))
    .into_array();
    let unsigned =
        PrimitiveArray::from_option_iter((0..ROWS).map(|i| (i == 0).then_some(u64::MAX)))
            .into_array();
    for values in [ordered, unsigned] {
        let source = sources(values);
        let plan = request(&source, JoinKind::Full);
        let run = |lanes| {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(result.execution.operator_workers, 1);
            assert_eq!(
                result
                    .execution
                    .native_io_certificate
                    .join_work
                    .direct_aggregate
                    .aggregate_rows,
                ROWS as u64
            );
            json_rows(&result)
        };
        assert_eq!(run(4), run(1));
    }
}

#[test]
fn grouped_probe_range_rejects_a_late_hidden_value_before_publishing() {
    let source = sources(
        PrimitiveArray::from_iter(
            (0..ROWS).map(|i| if i == ROWS - 1 { f64::INFINITY } else { 0.25 }),
        )
        .into_array(),
    );
    let mut query = request(&source, JoinKind::Full);
    let VortexRelationalPlan::Aggregate(plan) = &mut query else {
        unreachable!()
    };
    // The amount is hidden from the aggregate, but every emitted join
    // field still owes validation. The first range is entirely valid.
    plan.measures.truncate(1);
    let mut prior = None;
    for lanes in [1, 4] {
        let prepared = prepare_relational(&query, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let mut batches = 0;
        let error = prepared
            .for_each_batch(&CancellationToken::default(), |_, _| {
                batches += 1;
                Ok(())
            })
            .err()
            .unwrap()
            .to_string();
        assert_eq!(batches, 0);
        assert!(
            error.contains("numeric value differs from its finite declared dtype"),
            "{error}"
        );
        assert_eq!(prior.get_or_insert_with(|| error.clone()), &error);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn grouped_probe_releases_range_state_after_refusal_and_output_cancellation() {
    let source = sources(PrimitiveArray::from_option_iter((0..ROWS).map(amount)).into_array());
    let query = request(&source, JoinKind::Full);
    let prepared = prepare_relational(&query, with_lanes(4)).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let pool = prepared.session.memory();
    let budget = pool.snapshot();
    let refuse = pool
        .reserve(budget.limit_bytes - budget.reserved_bytes - 1)
        .unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(refuse);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let token = CancellationToken::default();
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("execution cancelled"), "{error}");
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    let output = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(output.execution.operator_workers, 2);
    let rows = json_rows(&output);
    assert_eq!(rows.len(), 5);
    assert_eq!(
        rows.iter()
            .map(|r| r["rows"].as_u64().unwrap())
            .sum::<u64>(),
        ROWS as u64 + 2
    );
    assert_eq!(rows[0]["total"], 1.0);
    drop(output);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
}
