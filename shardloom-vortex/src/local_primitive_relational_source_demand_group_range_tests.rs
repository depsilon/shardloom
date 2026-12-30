//! A real grouped producer and bound HAVING predicate, with a sparse
//! survivor set, a shared key between ranges, and a short final page.
use super::*;
use arrow_array::Decimal128Array;

const GROUPS: usize = 98_319;

fn amounts(groups: usize) -> ParquetFixture {
    fixture(groups, false)
}

fn fixture(groups: usize, overflow: bool) -> ParquetFixture {
    let rows = groups * 3;
    let keys = Int64Array::from_iter_values((0..rows).map(|i| i64::try_from(i / 3).unwrap()));
    let values = Decimal128Array::from_iter((0..rows).map(|i| {
        let group = i / 3;
        if overflow && group + 1 == groups {
            Some(10_i128.pow(38) - 1)
        } else {
            (group % 11 != 0).then_some(if group % 719 == 0 { 101_i128 } else { 100 })
        }
    }))
    .with_precision_and_scale(if overflow { 38 } else { 15 }, 2)
    .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(keys) as arrow_array::ArrayRef),
        ("v", Arc::new(values) as arrow_array::ArrayRef),
    ])
    .unwrap();
    ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 32_768)
}

fn filtered(fixture: &ParquetFixture, minimum: i128) -> VortexRelationalPlan {
    let grouped = aggregate(
        fixture.scan(&[], None),
        &["k"],
        vec![measure("sum", Some("v"), "total")],
    );
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: grouped,
        predicate: Expression::new(
            ExprId::new("having").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("total")),
                op: ComparisonOp::Gt,
                right: Box::new(Expression::literal(
                    ExprId::new("minimum").unwrap(),
                    ScalarValue::Decimal128 {
                        value: minimum,
                        precision: 38,
                        scale: 2,
                    },
                )),
            },
        ),
    }))
}

fn group_threshold(
    groups: VortexRelationalPlan,
    name: &str,
    limit: ScalarValue,
    op: ComparisonOp,
    reversed: bool,
) -> VortexRelationalPlan {
    let field = column(name);
    let literal = Expression::literal(ExprId::new("boundary").unwrap(), limit);
    let (left, right) = if reversed {
        (literal, field)
    } else {
        (field, literal)
    };
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: groups,
        predicate: Expression::new(
            ExprId::new("keep_groups").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(left),
                op,
                right: Box::new(right),
            },
        ),
    }))
}

fn threshold_fixture() -> ParquetFixture {
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from(vec![
                Some(5),
                Some(7),
                None,
                Some(2),
                Some(5),
                Some(2),
                Some(7),
                Some(1),
            ])) as arrow_array::ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from(vec![
                Some(200),
                None,
                Some(5),
                Some(1),
                Some(-200),
                Some(8),
                None,
                Some(-7),
            ])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 3)
}

fn threshold_cases(
    fixture: &ParquetFixture,
) -> [(VortexRelationalPlan, Vec<serde_json::Value>, bool); 6] {
    use serde_json::json;
    let group = |measures| aggregate(fixture.scan(&[], None), &["k"], measures);
    let total = group(vec![
        measure("sum", Some("v"), "amount"),
        measure("count", Some("v"), "n"),
    ]);
    let counts = group(vec![measure("count", Some("v"), "n")]);
    [
        (
            group_threshold(
                total.clone(),
                "amount",
                ScalarValue::Float64(0.0),
                ComparisonOp::Lt,
                true,
            ),
            vec![
                json!({"k":null,"amount":5.0,"n":1}),
                json!({"k":2,"amount":9.0,"n":2}),
            ],
            true,
        ),
        (
            group_threshold(
                total.clone(),
                "amount",
                ScalarValue::Float64(-0.0),
                ComparisonOp::Eq,
                false,
            ),
            vec![json!({"k":5,"amount":0.0,"n":2})],
            true,
        ),
        (
            group_threshold(
                counts.clone(),
                "n",
                ScalarValue::UInt64(0),
                ComparisonOp::Eq,
                false,
            ),
            vec![json!({"k":7,"n":0})],
            true,
        ),
        (
            group_threshold(
                counts.clone(),
                "n",
                ScalarValue::UInt64(0),
                ComparisonOp::LtEq,
                true,
            ),
            vec![
                json!({"k":5,"n":2}),
                json!({"k":7,"n":0}),
                json!({"k":null,"n":1}),
                json!({"k":2,"n":2}),
                json!({"k":1,"n":1}),
            ],
            true,
        ),
        (
            group_threshold(counts, "n", ScalarValue::UInt64(2), ComparisonOp::Gt, false),
            vec![],
            true,
        ),
        // Filtering on count cannot hide a second, independently fallible measure.
        (
            group_threshold(total, "n", ScalarValue::UInt64(1), ComparisonOp::Gt, false),
            vec![
                json!({"k":5,"amount":0.0,"n":2}),
                json!({"k":2,"amount":9.0,"n":2}),
            ],
            false,
        ),
    ]
}

#[test]
fn completed_threshold_observes_order_nulls_counts_and_finalized_totals() {
    let fixture = threshold_fixture();
    let cases = threshold_cases(&fixture);
    for (case, (plan, expected, direct)) in cases.iter().enumerate() {
        for lanes in [1, 4] {
            let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 8 << 20), plan);
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(&json_rows(&result), expected, "case {case}, lanes {lanes}");
            let certificate = &result.execution.native_io_certificate;
            assert!(certificate.is_certified() && !certificate.fallback_attempted);
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                assert_eq!(
                    counts.completed_filter_groups,
                    if *direct { 5 } else { 0 },
                    "case {case}, lanes {lanes}"
                );
                assert_eq!(
                    counts.completed_filter_gathered,
                    if *direct { expected.len() as u64 } else { 0 }
                );
            }
            #[cfg(not(debug_assertions))]
            let _ = direct;
            drop(result);
            assert_eq!(
                before,
                prepared.snapshot().reserved_without_source_segment_cache()
            );
        }
    }
}

#[test]
fn completed_threshold_keeps_exact_scales_and_rejects_lossy_rescaling() {
    let source = amounts(1500);
    let grouped = aggregate(
        source.scan(&[], None),
        &["k"],
        vec![measure("sum", Some("v"), "amount")],
    );
    for (value, direct) in [(3000, true), (3001, false)] {
        let filtered = group_threshold(
            grouped.clone(),
            "amount",
            ScalarValue::Decimal128 {
                value,
                precision: 38,
                scale: 3,
            },
            ComparisonOp::Gt,
            false,
        );
        let plan = project(filtered, &[("k", "key")]);
        let prepared = prepare_with_policy(&source, with_parallelism(1, 16 << 20), &plan);
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![
                serde_json::json!({"key":719}),
                serde_json::json!({"key":1438})
            ]
        );
        #[cfg(debug_assertions)]
        assert_eq!(
            observed.finish().completed_filter_groups,
            if direct { 1500 } else { 0 }
        );
        #[cfg(not(debug_assertions))]
        let _ = direct;
    }
}

#[test]
fn completed_threshold_rejects_a_count_shortcut_over_a_late_failing_sum() {
    let source = fixture(600, true);
    let grouped = aggregate(
        source.scan(&[], None),
        &["k"],
        vec![
            measure("count", None, "n"),
            measure("sum", Some("v"), "total"),
        ],
    );
    let plan = group_threshold(
        grouped,
        "n",
        ScalarValue::UInt64(0),
        ComparisonOp::Lt,
        false,
    );
    let prepared = prepare_with_policy(&source, with_parallelism(1, 16 << 20), &plan);
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let result = prepared.collect_jsonl(&CancellationToken::default());
    let message = result.err().unwrap().to_string();
    assert!(message.contains("precision overflow"), "{message}");
    assert_eq!(
        before,
        prepared.snapshot().reserved_without_source_segment_cache()
    );
}

#[test]
fn one_owner_spans_whole_ranges_and_late_reversals_preserve_every_contribution() {
    const ROWS: i64 = 16_384;
    let edge = (ROWS - 1) / 3;
    for (direction, reverse, single) in [
        (1, false, false),
        (-1, false, false),
        (1, true, false),
        (1, false, true),
    ] {
        let keys = Int64Array::from_iter_values((0..4 * ROWS).map(|row| {
            let key = if single {
                edge
            } else if row < ROWS {
                row / 3
            } else if row < 3 * ROWS {
                edge
            } else if reverse {
                (row - 3 * ROWS) / 3
            } else {
                edge + (row - 3 * ROWS) / 3
            };
            direction * key
        }));
        let values =
            Int64Array::from_iter((0..4 * ROWS).map(|row| {
                (row % 7 != 0 && !(ROWS..2 * ROWS).contains(&row)).then_some(row - ROWS)
            }));
        let batch = RecordBatch::try_from_iter([
            ("k", Arc::new(keys) as arrow_array::ArrayRef),
            ("n", Arc::new(values) as arrow_array::ArrayRef),
        ])
        .unwrap();
        let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 16_384);
        let plan = aggregate(
            fixture.scan(&[], None),
            &["k"],
            vec![
                measure("count", Some("n"), "n_values"),
                measure("sum", Some("n"), "total"),
                measure("min", Some("n"), "lo"),
                measure("max", Some("n"), "hi"),
            ],
        );
        let collect = |lanes| {
            let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 256 << 20), &plan);
            json_rows(
                &prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap(),
            )
        };
        let expected = collect(1);
        #[cfg(debug_assertions)]
        let observations = crate::local_primitives::native_relational_observation::Session::start();
        let actual = collect(4);
        assert_eq!(actual.len(), expected.len());
        for (row, reference) in actual.iter().zip(&expected) {
            assert_eq!(row, reference);
        }
        #[cfg(debug_assertions)]
        assert_eq!(
            observations.finish().ordered_range_shared_groups,
            if reverse { 0 } else { 3 },
            "direction={direction}, reverse={reverse}, single={single}"
        );
    }
}

#[test]
fn final_groups_share_filter_work_and_preserve_order_across_the_last_page() {
    let fixture = amounts(GROUPS);
    let expected = (0..GROUPS)
        .filter(|k| k % 719 == 0 && k % 11 != 0)
        .map(|k| serde_json::json!({"key": k}))
        .collect::<Vec<_>>();
    for lanes in [1, 2, 4] {
        let plan = project(filtered(&fixture, 300), &[("k", "key")]);
        let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 256 << 20), &plan);
        #[cfg(debug_assertions)]
        let observations = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        #[cfg(debug_assertions)]
        {
            let counts = observations.finish();
            assert_eq!(
                counts.ordered_range_output_groups,
                if lanes == 1 { 0 } else { GROUPS as u64 }
            );
            assert_eq!(counts.completed_filter_groups, GROUPS as u64);
            assert_eq!(counts.completed_filter_gathered, expected.len() as u64);
        }
        assert_eq!(
            result
                .execution
                .input
                .as_ref()
                .unwrap()
                .columnar_rows_decoded,
            (GROUPS * 3) as u64
        );
    }
}

#[test]
fn late_decimal_overflow_is_not_hidden_by_an_empty_selection() {
    for overflow in [false, true] {
        let fixture = fixture(GROUPS, overflow);
        let plan = filtered(&fixture, 999);
        for lanes in [1, 4] {
            let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 256 << 20), &plan);
            let result = prepared.collect_jsonl(&CancellationToken::default());
            if overflow {
                let message = result.err().unwrap().to_string();
                assert!(message.contains("precision overflow"), "{message}");
            } else {
                assert_eq!(json_rows(&result.unwrap()), Vec::<serde_json::Value>::new());
            }
        }
    }
}

#[test]
fn a_semi_join_build_receives_only_completed_qualifying_groups() {
    let source = amounts(GROUPS);
    let scan = project(source.scan(&[], None), &[("k", "key")]);
    let plan = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: scan,
        right: project(filtered(&source, 300), &[("k", "qualified")]),
        kind: VortexRelationalJoinKind::LeftSemi,
        condition: None,
        columns: vec![VortexRelationalJoinColumn {
            side: VortexRelationalSide::Left,
            column: ColumnRef::new("key").unwrap(),
            output_column: "kept".into(),
        }],
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("key").unwrap(),
            right: ColumnRef::new("qualified").unwrap(),
        }],
    }));
    let expected = (0..GROUPS)
        .filter(|k| k % 719 == 0 && k % 11 != 0)
        .flat_map(|k| std::iter::repeat_n(serde_json::json!({"kept": k}), 3))
        .collect::<Vec<_>>();
    for lanes in [1, 4] {
        let prepared = prepare_with_policy(&source, with_parallelism(lanes, 256 << 20), &plan);
        #[cfg(debug_assertions)]
        let observations = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert_eq!(
            result
                .execution
                .input
                .as_ref()
                .unwrap()
                .columnar_rows_decoded,
            (GROUPS * 3) as u64
        );
        #[cfg(debug_assertions)]
        {
            let counts = observations.finish();
            let (processed, selected) = if lanes == 1 {
                (0, 0)
            } else {
                (GROUPS as u64, (expected.len() / 3) as u64)
            };
            assert_eq!(counts.ordered_range_output_groups, processed);
            assert_eq!(counts.ordered_range_selected_groups, selected);
            assert_eq!(counts.completed_filter_groups, GROUPS as u64);
            assert_eq!(
                counts.completed_filter_gathered,
                (expected.len() / 3) as u64
            );
            let input = result.execution.input.as_ref().unwrap();
            // One physical decode still feeds two consumers. A narrow
            // qualifying set alone does not remove the replay traversal.
            assert_eq!(
                (input.replay_passes, input.replay_rows),
                (1, (GROUPS * 3) as u64)
            );
            assert_eq!(input.aggregate_final_groups, processed);
        }
    }
}

#[test]
fn blocked_finalizers_refund_credits_after_consumer_failure_and_cancellation() {
    let fixture = amounts(GROUPS);
    let plan = filtered(&fixture, 0);
    let prepared = prepare_with_policy(&fixture, with_parallelism(4, 256 << 20), &plan);
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    for cause in ["stop", "cancel", "complete"] {
        let token = CancellationToken::default();
        let mut rows = 0;
        let result = prepared.for_each_batch(&token, |batch, _| {
            rows += batch.len();
            if cause == "cancel" {
                token.cancel();
            }
            if cause == "stop" {
                return Err(failed("stop"));
            }
            Ok(())
        });
        if cause == "complete" {
            result.unwrap();
            assert_eq!(rows, GROUPS - GROUPS.div_ceil(11));
        } else {
            assert!(result.err().unwrap().to_string().contains(cause));
            assert!((1..GROUPS).contains(&rows));
        }
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}
