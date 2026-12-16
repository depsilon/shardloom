//! Range-local position consumers must release their probes, return exact
//! state in source order, and leave build-tail emission with the coordinator.

use super::*;

const HALF: usize = 8192;
const ROWS: usize = 2 * HALF;
const LARGE: i64 = 1 << 60;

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
                    assert!(counts.key_inline_cache_hits > 0);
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
        drop(actual);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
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
