//! A sealed index serves both scalar folds and ordinary position pages.
//! Keep duplicate chains, missing coordinates and hidden fields observable.

use super::*;
use shardloom_core::BinaryOp;

fn inputs(amount: ArrayRef) -> [Fixture; 2] {
    let fact = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_option_iter(
                (0..ROWS).map(|i| [Some(1_i64), Some(2), Some(500), None][i % 4]),
            )
            .into_array(),
        ),
        ("amount", amount),
    ])
    .unwrap()
    .into_array();
    let build = StructArray::from_fields(&[
        (
            "k",
            PrimitiveArray::from_iter((0..200_i64).flat_map(|key| [key, key])).into_array(),
        ),
        (
            "name",
            PrimitiveArray::from_iter((0..200).flat_map(|_| [2_i64, -3])).into_array(),
        ),
    ])
    .unwrap()
    .into_array();
    [Fixture::new(fact, HALF / 2), Fixture::new(build, 73)]
}

fn join(source: &[Fixture; 2], kind: JoinKind) -> VortexRelationalPlan {
    let VortexRelationalPlan::Aggregate(group) = request(source, kind) else {
        unreachable!()
    };
    group.input
}

fn computed(input: VortexRelationalPlan, op: BinaryOp) -> VortexRelationalPlan {
    VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input,
        expressions: vec![
            measure_tests::arithmetic("x", "tag", op, "value"),
            measure_tests::arithmetic("again", "tag", op, "value"),
        ],
    }))
}

#[test]
fn fold_keeps_nulls_duplicate_chains_aliases_and_left_counts_across_ranges() {
    let source = inputs(
        PrimitiveArray::from_option_iter(
            (0..ROWS).map(|i| [Some(4_i64), None, Some(9), Some(-12)][i % 4]),
        )
        .into_array(),
    );
    let repetitions = ROWS / 4;
    for kind in [JoinKind::Inner, JoinKind::Left] {
        let outer = kind == JoinKind::Left;
        let n = repetitions * if outer { 6 } else { 4 };
        for calculated in [false, true] {
            let input = join(&source, kind);
            let plan = if calculated {
                aggregate(
                    computed(input, BinaryOp::Multiply),
                    &[],
                    vec![
                        measure("count", None, "n"),
                        measure("count", Some("x"), "present"),
                        measure("sum", Some("x"), "total"),
                        measure("avg", Some("again"), "mean"),
                    ],
                )
            } else {
                aggregate(
                    input,
                    &[],
                    vec![
                        measure("count", None, "n"),
                        measure("count", Some("value"), "present"),
                        measure("count", Some("tag"), "matched"),
                        measure("sum", Some("value"), "total"),
                    ],
                )
            };
            let expected = if calculated {
                json!({"n":n, "present":2*repetitions, "total":-16384.0, "mean":-2.0})
            } else {
                json!({"n":n, "present":n-2*repetitions, "matched":4*repetitions,
                    "total": if outer {20480.0} else {32768.0}})
            };
            for lanes in [1, 4] {
                let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                #[cfg(debug_assertions)]
                let observed =
                    crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(
                    json_rows(&result),
                    vec![expected.clone()],
                    "{kind:?}/{calculated}/{lanes}"
                );
                let receipt = &result.execution.native_io_certificate;
                assert!(receipt.is_certified() && !receipt.fallback_attempted);
                let work = &receipt.join_work.direct_aggregate;
                assert_eq!(work.match_rows, n as u64);
                assert_eq!(work.aggregate_rows, n as u64);
                assert_eq!(work.validated_cells, 2 * n as u64);
                assert!(work.match_batches > 0);
                #[cfg(debug_assertions)]
                {
                    let seen = observed.finish();
                    if lanes == 1 {
                        assert_eq!(
                            seen.aggregate_streamed_match_rows, n as u64,
                            "{kind:?}/{calculated}"
                        );
                        assert!(
                            seen.aggregate_factored_match_rows >= (ROWS / 2) as u64,
                            "{kind:?}/{calculated}: {}",
                            seen.aggregate_factored_match_rows
                        );
                        assert_eq!(seen.join_validated_source_ordinals, 0);
                        assert_eq!(seen.aggregate_calculated_column_rows, 0);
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
}

#[test]
fn repeated_buckets_check_each_product_before_summing_even_when_factors_cancel() {
    for unsafe_factor in [false, true] {
        // Early probes admit the same bucket. The last selected probe
        // is MIN. MIN * 1 fits, but MIN * -1 must still fail even when
        // the bucket sum and all earlier products are zero.
        let mut source = inputs(
            PrimitiveArray::from_iter((0..ROWS).map(|i| {
                if i == ROWS - 4 || i % 4 == 2 {
                    i64::MIN
                } else {
                    0_i64
                }
            }))
            .into_array(),
        );
        let build =
            StructArray::from_fields(&[
                (
                    "k",
                    PrimitiveArray::from_iter((0..200_i64).flat_map(|k| [k, k, k])).into_array(),
                ),
                (
                    "name",
                    PrimitiveArray::from_option_iter((0..200).flat_map(|_| {
                        [Some(1_i64), None, Some(if unsafe_factor { -1 } else { 0 })]
                    }))
                    .into_array(),
                ),
            ])
            .unwrap()
            .into_array();
        source[1] = Fixture::new(build, 77);
        let plan = aggregate(
            computed(join(&source, JoinKind::Inner), BinaryOp::Multiply),
            &[],
            vec![
                measure("count", None, "n"),
                measure("count", Some("x"), "present"),
                measure("sum", Some("again"), "s"),
            ],
        );
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let out = prepared.collect_jsonl(&CancellationToken::default());
            if unsafe_factor {
                let failure = out.err().unwrap().to_string();
                assert!(
                    failure.contains("signed integer arithmetic overflow"),
                    "{failure}"
                );
                assert_eq!(prepared.snapshot().completed_executions, 0);
            } else {
                let result = out.unwrap();
                assert_eq!(
                    json_rows(&result),
                    vec![
                        json!({"n": 3 * ROWS / 2, "present": ROWS, "s":-9_223_372_036_854_775_808.0})
                    ]
                );
                assert!(!result.execution.native_io_certificate.fallback_attempted);
            }
            #[cfg(debug_assertions)]
            {
                let seen = observed.finish();
                if !unsafe_factor && lanes == 1 {
                    assert!(
                        seen.aggregate_factored_match_rows >= ROWS as u64,
                        "{:?}",
                        seen.aggregate_factored_match_rows
                    );
                }
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn residuals_still_visit_pairs_before_reducing_a_duplicate_bucket() {
    use shardloom_core::ComparisonOp;
    let source = inputs(PrimitiveArray::from_iter((0..ROWS).map(|_| 1_i64)).into_array());
    let mut input = join(&source, JoinKind::Inner);
    let VortexRelationalPlan::Join(j) = &mut input else {
        unreachable!()
    };
    let field = |name: &str| {
        Box::new(Expression::new(
            ExprId::new(name).unwrap(),
            ExpressionKind::Column(ColumnRef::new(name).unwrap()),
        ))
    };
    j.condition = Some(Expression::new(
        ExprId::new("check_multiplicity").unwrap(),
        ExpressionKind::Compare {
            left: field("left.amount"),
            op: ComparisonOp::Lt,
            right: field("right.name"),
        },
    ));
    let plan = aggregate(
        computed(input, BinaryOp::Multiply),
        &[],
        vec![measure("count", None, "n"), measure("sum", Some("x"), "s")],
    );
    for lanes in [1, 4] {
        let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), vec![json!({"n":ROWS / 2,"s":16384.0})]);
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        #[cfg(debug_assertions)]
        assert_eq!(observed.finish().aggregate_factored_match_rows, 0);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn fold_preserves_selected_arithmetic_errors_and_declines_unproven_fields() {
    for hidden in [true, false] {
        let amount = if hidden {
            PrimitiveArray::from_iter(
                (0..ROWS).map(|i| if i == ROWS - 4 { f64::INFINITY } else { 0.5 }),
            )
            .into_array()
        } else {
            PrimitiveArray::from_iter((0..ROWS).map(|i| i64::from(i != ROWS - 4))).into_array()
        };
        let source = inputs(amount);
        let input = join(&source, JoinKind::Inner);
        let (plan, error) = if hidden {
            (
                aggregate(input, &[], vec![measure("sum", Some("tag"), "total")]),
                "numeric value differs from its finite declared dtype",
            )
        } else {
            (
                aggregate(
                    computed(input, BinaryOp::Divide),
                    &[],
                    vec![measure("count", None, "n")],
                ),
                "division by zero",
            )
        };
        for lanes in [1, 4] {
            let prepared = prepare_relational(&plan, with_lanes(lanes)).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let failure = prepared
                .for_each_batch(&CancellationToken::default(), |_, _| {
                    panic!("an invalid scalar reached the sink")
                })
                .err()
                .unwrap()
                .to_string();
            assert!(failure.contains(error), "{failure}");
            assert_eq!(prepared.snapshot().completed_executions, 0);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}
