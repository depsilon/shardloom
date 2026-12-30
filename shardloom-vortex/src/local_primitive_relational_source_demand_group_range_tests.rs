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
            // Thread-local counters cover the complete one-lane input.
            // The final 45-row tail retains ordinary checked additions.
            if lanes == 1 {
                assert_eq!(counts.decimal_block_rows, 294_912);
                assert_eq!(counts.decimal_sequential_adds, 39);
                assert!(counts.decimal_block_merges < 90_000);
            }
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
