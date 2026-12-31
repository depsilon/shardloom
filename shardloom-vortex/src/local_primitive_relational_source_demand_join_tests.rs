//! Parent demand removes unused join payload only for admitted owned sources.

use super::*;
#[cfg(debug_assertions)]
use crate::local_primitives::native_relational_observation::Session as Observation;
use crate::{
    query_primitive::VortexSimpleAggregateMeasure,
    relational_query::{
        VortexRelationalAggregate, VortexRelationalJoin, VortexRelationalJoinColumn,
        VortexRelationalJoinKey, VortexRelationalJoinKind as JoinKind,
        VortexRelationalSide as Side,
    },
};
use serde_json::json;

#[path = "local_primitive_relational_source_demand_build_range_tests.rs"]
mod build_range_tests;

#[path = "local_primitive_relational_filter_terms_tests.rs"]
mod filter_terms_tests;

#[path = "local_primitive_relational_source_demand_membership_range_tests.rs"]
mod membership_range_tests;

#[path = "local_primitive_relational_source_demand_join_lifecycle_tests.rs"]
mod lifecycle_tests;

#[path = "local_primitive_relational_product_tests.rs"]
mod product_tests;

#[path = "local_primitive_relational_join_witnesses_tests.rs"]
mod join_witnesses_tests;

#[path = "local_primitive_relational_join_predicate_tests.rs"]
mod join_predicate_tests;

#[path = "local_primitive_relational_grouped_join_demand_tests.rs"]
mod grouped_join_demand_tests;

#[path = "local_primitive_relational_group_domain_tests.rs"]
mod group_domain_tests;

#[path = "local_primitive_relational_probe_domain_tests.rs"]
mod probe_domain_tests;

#[cfg(debug_assertions)]
#[path = "local_primitive_relational_source_demand_dictionary_tail_tests.rs"]
mod dictionary_tail;

fn joined(left: &ParquetFixture, right: &ParquetFixture, kind: JoinKind) -> VortexRelationalPlan {
    join_scans(left.scan(&[], None), right.scan(&[], None), kind)
}

fn join_scans(
    left: VortexRelationalPlan,
    right: VortexRelationalPlan,
    kind: JoinKind,
) -> VortexRelationalPlan {
    let mut columns = Vec::new();
    for (side, prefix) in [(Side::Left, "left"), (Side::Right, "right")] {
        if side == Side::Right && matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
            continue;
        }
        for name in ["n", "other", "text"] {
            columns.push(VortexRelationalJoinColumn {
                side,
                column: ColumnRef::new(name).unwrap(),
                output_column: format!("{prefix}_{name}"),
            });
        }
    }
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left,
        right,
        kind,
        keys: if kind == JoinKind::Cross {
            Vec::new()
        } else {
            vec![VortexRelationalJoinKey {
                left: ColumnRef::new("n").unwrap(),
                right: ColumnRef::new("n").unwrap(),
            }]
        },
        condition: None,
        columns,
    }))
}

fn prepare(fixtures: &[&ParquetFixture], plan: &VortexRelationalPlan) -> PreparedVortexRelational {
    prepare_with_resources(fixtures, plan, policy())
}

fn prepare_with_resources(
    fixtures: &[&ParquetFixture],
    plan: &VortexRelationalPlan,
    resources: VortexLocalPrimitiveExecutionPolicy,
) -> PreparedVortexRelational {
    prepare_relational_with_schema(resources, |preparation| {
        for fixture in fixtures {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                &preparation.shared_memory_pool(),
                &preparation.cancellation_token(),
            )?;
            preparation.register_local_source(
                DatasetUri::new(fixture.path().display().to_string())?,
                source,
            )?;
        }
        Ok(plan.clone())
    })
    .unwrap()
}

fn aggregate(input: VortexRelationalPlan, mixed: bool) -> VortexRelationalPlan {
    let mut measures = vec![VortexSimpleAggregateMeasure::new(
        "count",
        None,
        "rows".into(),
    )];
    if mixed {
        measures.extend(["sum", "min", "max"].map(|function| {
            VortexSimpleAggregateMeasure::new(
                function,
                Some(ColumnRef::new("left_other").unwrap()),
                function.into(),
            )
        }));
    }
    VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input,
        group_by: Vec::new(),
        grouping_sets: None,
        measures,
    }))
}

fn decimal_replay_fixture(rows: usize) -> ParquetFixture {
    use arrow_array::Decimal128Array;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("price", DataType::Decimal128(15, 2), true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(rows).unwrap(),
            )),
            Arc::new(
                Decimal128Array::from_iter(
                    (0..rows)
                        .map(|row| (row % 7 != 0).then(|| i128::try_from(row).unwrap() * 11 - 123)),
                )
                .with_precision_and_scale(15, 2)
                .unwrap(),
            ),
        ],
    )
    .unwrap();
    ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 8_192)
}

#[test]
fn retained_replay_build_uses_the_owned_batches_only_during_their_handoff() {
    const ROWS: usize = 16_389;
    let source = decimal_replay_fixture(ROWS);
    let key = ColumnRef::new("n").unwrap();
    let join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: source.scan(&["n"], None),
        right: source.scan(&["n", "price"], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: key.clone(),
            right: key.clone(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: key,
                output_column: "n".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Right,
                column: ColumnRef::new("price").unwrap(),
                output_column: "price".into(),
            },
        ],
    }));
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: source.scan(&["n", "price"], None),
        right: join.clone(),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    for workers in [1, 2, 4] {
        for (input, preloaded) in [(&join, false), (&plan, true)] {
            let prepared = source.prepare_with_policy(
                input,
                super::track_a_tests::with_parallelism(workers, 128 << 20),
            );
            let initial = prepared.snapshot().memory.reserved_bytes;
            for warm in [false, true] {
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let values = json_rows(&result);
                let copies = if preloaded { 2 } else { 1 };
                assert_eq!(values.len(), ROWS * copies);
                for (index, value) in values.iter().enumerate() {
                    let n = index % ROWS;
                    assert_eq!(value["n"], n);
                    if n.is_multiple_of(7) {
                        assert!(value["price"].is_null());
                    } else {
                        let amount = i128::try_from(n).unwrap() * 11 - 123;
                        assert_eq!(value["price"], format!("decimal128(15,2):{amount}"));
                    }
                    if preloaded {
                        assert_eq!(value, &values[n]);
                    }
                }
                let report = result.execution.input.as_ref().unwrap();
                assert_eq!(report.replay_sources, 1);
                assert_eq!(report.replay_passes, copies as u64);
                // The join builds three ordered ranges when enough lanes are
                // available. Its probe has no parallel reduction of its own.
                assert_eq!(result.execution.operator_workers, workers.min(3) as u64);
                // The completed delivery can lend the same two full fields
                // on a warm read. The final five-row fragment is still too
                // small to retain through either replay or the join build.
                let served = if warm { ROWS as u64 } else { 0 };
                assert_eq!(report.columnar_native_coverage_field_rows, 2 * served);
                assert_eq!(
                    report.columnar_native_coverage_regions,
                    if warm { 3 } else { 0 }
                );
                assert_eq!(report.columnar_rows_decoded, ROWS as u64 - served);
                assert_eq!(report.columnar_data_read_bytes == 0, warm);
                assert_eq!(report.replay_rows_detached, 5);
                assert_eq!(report.join_build_batches_detached, u64::from(!preloaded));
                assert_eq!(
                    report.join_build_rows_detached,
                    if preloaded { 0 } else { 5 }
                );
                assert!(report.end_of_input_observed && report.output_ownership_detached);
            }
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

#[test]
fn parquet_join_parent_projection_retains_hidden_keys_and_omits_unused_payload() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    left.corrupt_chunk(3, 1);
    let plan = project(
        joined(&left, &right, JoinKind::Left),
        &[("right_text", "label"), ("right_text", "duplicate")],
    );
    let prepared = prepare(&[&left, &right], &plan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    #[cfg(debug_assertions)]
    let observation = Observation::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        (0..16)
            .map(|n| {
                let text = (n % 4 != 0).then(|| format!("row-{n}-λ"));
                json!({"label":text,"duplicate":text})
            })
            .collect::<Vec<_>>()
    );
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(
            (counts.join_output_rows, counts.join_output_cells),
            (16, 16)
        );
    }
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(
        (
            input.columnar_projected_columns,
            input.columnar_available_columns
        ),
        (3, 6)
    );
    assert!(input.end_of_input_observed && input.output_ownership_detached);
    let certificate = &result.execution.native_io_certificate;
    assert!(certificate.is_certified());
    assert_eq!(
        certificate.adapter_fidelity_report.adapter_id,
        "shardloom.resident_vortex.json_sink.v1"
    );
    assert_eq!(
        certificate.source_capability_report.adapter_id,
        concat!(
            "shardloom.native_relational.parquet_",
            env!("SHARDLOOM_PARQUET_ADAPTER_VERSION"),
            "_to_vortex_",
            env!("SHARDLOOM_VORTEX_ADAPTER_VERSION")
        )
    );
    assert!(
        !result
            .execution
            .native_io_certificate
            .source_capability_report
            .fallback_attempted
    );
    drop(result);
    prepared
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn parquet_join_count_and_mixed_measures_construct_only_consumed_columns() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::Right,
        JoinKind::Full,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
        JoinKind::Cross,
    ] {
        for mixed in [false, true] {
            let prepared = prepare(
                &[&left, &right],
                &aggregate(joined(&left, &right, kind), mixed),
            );
            #[cfg(debug_assertions)]
            let observation = Observation::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let rows = match kind {
                JoinKind::LeftAnti => 0,
                JoinKind::Cross => 256,
                _ => 16,
            };
            let expected = if mixed {
                if rows == 0 {
                    json!({"rows":0,"sum":null,"min":null,"max":null})
                } else {
                    json!({"rows":rows,"sum":if rows == 256 {27_520.0} else {1720.0},"min":100,"max":115})
                }
            } else {
                json!({"rows":rows})
            };
            assert_eq!(
                json_rows(&result),
                vec![expected],
                "kind={kind:?}, mixed={mixed}"
            );
            // All build keys are unique and every probe matches. Only the
            // cross product needs a joined batch. The anti join has no rows
            // but must still prove that it consumed the probe directly.
            let direct = kind != JoinKind::Cross;
            let work = result
                .execution
                .native_io_certificate
                .join_work
                .direct_aggregate;
            assert_eq!(work.chains_considered, u64::from(direct), "{kind:?}");
            assert_eq!(work.source_batches_direct > 0, direct, "{kind:?}");
            assert_eq!(work.source_batches_declined, 0, "{kind:?}");
            assert_eq!(
                work.aggregate_rows,
                if direct { rows } else { 0 },
                "{kind:?}"
            );
            if direct {
                // Owned-source demand already removed unused fields. The one
                // declared output column is validated without a joined copy.
                assert_eq!((work.match_rows, work.validated_cells), (rows, rows));
            }
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                let copied_rows = if direct { 0 } else { rows };
                assert_eq!(counts.join_output_rows, copied_rows);
                assert_eq!(
                    counts.join_output_cells, copied_rows,
                    "kind={kind:?}, mixed={mixed}"
                );
            }
        }
    }
}

fn key_fixture(keys: &[Option<i64>]) -> ParquetFixture {
    grouped_key_fixture(keys, 2)
}

fn grouped_key_fixture(keys: &[Option<i64>], group_rows: usize) -> ParquetFixture {
    ParquetFixture::with_batch_rows(key_batch(keys), EnabledStatistics::Chunk, group_rows)
}

fn key_batch(keys: &[Option<i64>]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("other", DataType::Int64, false),
            Field::new("text", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(keys.to_vec())),
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(keys.len()).unwrap(),
            )),
            Arc::new(StringArray::from_iter(
                (0..keys.len()).map(|n| Some(format!("λ-{n}"))),
            )),
        ],
    )
    .unwrap()
}

fn expected_pairs(
    left: &[Option<i64>],
    right: &[Option<i64>],
    kind: JoinKind,
) -> Vec<serde_json::Value> {
    let mut rows = Vec::new();
    let mut matched = vec![false; right.len()];
    for (l, key) in left.iter().enumerate() {
        let mut found = false;
        for (r, other) in right.iter().enumerate() {
            if kind == JoinKind::Cross || (key.is_some() && key == other) {
                matched[r] = true;
                found = true;
                if !matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
                    rows.push(json!({"l":l,"r":r}));
                }
            }
        }
        match kind {
            JoinKind::LeftSemi if found => rows.push(json!({"l":l})),
            JoinKind::LeftAnti if !found => rows.push(json!({"l":l})),
            JoinKind::Left | JoinKind::Full if !found => rows.push(json!({"l":l,"r":null})),
            _ => {}
        }
    }
    if matches!(kind, JoinKind::Right | JoinKind::Full) {
        for (r, matched) in matched.into_iter().enumerate() {
            if !matched {
                rows.push(json!({"l":null,"r":r}));
            }
        }
    }
    rows
}

#[test]
fn private_signed_membership_consumes_keys_once_with_or_without_direct_aggregation() {
    let left_keys = [
        Some(0),
        None,
        Some(3),
        Some(7),
        Some(384),
        Some(385),
        Some(3),
    ];
    let right_keys: Vec<_> = (0..129)
        .flat_map(|n| [Some(n * 3), None, Some(n * 3)])
        .collect();
    let left = key_fixture(&left_keys);
    let right = grouped_key_fixture(&right_keys, 31);
    for kind in [JoinKind::LeftSemi, JoinKind::LeftAnti] {
        let expected = expected_pairs(&left_keys, &right_keys, kind);
        for reduce in [false, true] {
            let input = joined(&left, &right, kind);
            let plan = if reduce {
                aggregate(input, false)
            } else {
                project(input, &[("left_other", "l")])
            };
            let prepared = prepare(&[&left, &right], &plan);
            let before = prepared.snapshot().memory.reserved_bytes;
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let input = result.execution.input.as_ref().unwrap();
            assert!(input.end_of_input_observed && input.output_ownership_detached);
            assert_eq!(
                (
                    input.join_build_rows_detached,
                    input.join_build_batches_detached
                ),
                (0, 0)
            );
            let work = result.execution.native_io_certificate.join_work;
            assert_eq!(
                (
                    work.runtime_filter.ordered_range_builds,
                    work.runtime_filter.build_keys
                ),
                (1, 129)
            );
            assert_eq!(work.direct_aggregate.source_batches_direct > 0, reduce);
            if reduce {
                assert_eq!(json_rows(&result), [json!({"rows": expected.len()})]);
            } else {
                assert_eq!(json_rows(&result), expected);
            }
            drop(result);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        }
    }
}

#[test]
fn record_then_reduce_keeps_runtime_membership_out_of_the_shared_read() {
    let keys = (0..32_771)
        .map(|id| (id % 17 != 0).then_some(id % 251))
        .collect::<Vec<_>>();
    let probe = grouped_key_fixture(&keys, 4096);
    let subset = (40..80).map(Some).collect::<Vec<_>>();
    let build = grouped_key_fixture(&subset, subset.len());
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: aggregate(joined(&probe, &build, JoinKind::Inner), false),
        right: aggregate(probe.scan(&["n"], None), false),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let hits = keys
        .iter()
        .filter(|key| key.is_some_and(|k| (40..80).contains(&k)))
        .count();
    let expected = vec![json!({"rows":hits}), json!({"rows":keys.len()})];
    let prepare = |lanes| {
        prepare_with_resources(
            &[&probe, &build],
            &plan,
            super::track_a_tests::with_parallelism(lanes, 128 << 20),
        )
    };
    let token = CancellationToken::default();
    assert_eq!(
        json_rows(&prepare(1).collect_jsonl(&token).unwrap()),
        expected
    );
    let prepared = prepare(4);
    let initial = prepared.snapshot().reserved_without_source_segment_cache();
    let result = prepared.collect_jsonl(&token).unwrap();
    assert_eq!(json_rows(&result), expected);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(
        (input.replay_sources, input.replay_passes, input.replay_rows),
        (1, 1, keys.len() as u64)
    );
    assert_eq!(input.columnar_key_filter_rows_decoded, 0);
    assert_eq!(input.persistent_aggregate_states, 8);
    let work = &result.execution.native_io_certificate.join_work;
    assert_eq!(work.direct_aggregate.probe_filters_pushed, 1);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        initial
    );
}

#[test]
fn parquet_dense_probe_interval_applies_membership_once_and_keeps_duplicate_matches() {
    // One physical group so the debug observer sees the complete input.
    let probe = (0..8209)
        .map(|i| (i % 17 != 0).then_some((i % 251) - 44))
        .collect::<Vec<_>>();
    let left = grouped_key_fixture(&probe, probe.len());
    for descending in [false, true] {
        let mut build = (-17..=115).map(Some).collect::<Vec<_>>();
        if descending {
            build.reverse();
        }
        build.push(Some(22));
        build.push(None);
        let right = grouped_key_fixture(&build, build.len());
        let kind = JoinKind::Inner;
        let plan = project(
            joined(&left, &right, kind),
            &[("left_other", "l"), ("right_other", "r")],
        );
        let prepared = prepare(&[&left, &right], &plan);
        let initial = prepared.snapshot().memory.reserved_bytes;
        #[cfg(debug_assertions)]
        let observed = Observation::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        let counts = observed.finish();
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_key_filter_rows_decoded, probe.len() as u64);
        let hits = probe
            .iter()
            .filter(|key| key.is_some_and(|v| (-17..=115).contains(&v)))
            .count();
        assert_eq!(input.columnar_key_filter_rows_selected, hits as u64);
        assert_eq!(input.columnar_payload_rows_decoded, hits as u64);
        assert_eq!(json_rows(&result), expected_pairs(&probe, &build, kind));
        let filter = result
            .execution
            .native_io_certificate
            .join_work
            .runtime_filter;
        assert_eq!(
            (filter.build_keys, filter.admitted, filter.retained_bytes),
            (133, 1, 0)
        );
        #[cfg(debug_assertions)]
        assert_eq!(counts.source_ordinal_membership_rows, 0);
        assert!(
            !result
                .execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        drop(result);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn parquet_join_projection_preserves_sparse_null_duplicate_outer_and_empty_inputs() {
    let keys = [
        Some(i64::MIN),
        Some(3),
        None,
        Some(3),
        Some(i64::MAX),
        Some(-71),
    ];
    let others = [None, Some(3), Some(3), Some(i64::MAX), Some(19)];
    for (left_keys, right_keys) in [
        (&keys[..], &others[..]),
        (&keys[..0], &others[..]),
        (&keys[..], &others[..0]),
        (&keys[..0], &others[..0]),
    ] {
        let left = key_fixture(left_keys);
        let right = key_fixture(right_keys);
        for kind in [
            JoinKind::Inner,
            JoinKind::Left,
            JoinKind::Right,
            JoinKind::Full,
            JoinKind::LeftSemi,
            JoinKind::LeftAnti,
            JoinKind::Cross,
        ] {
            let names = if matches!(kind, JoinKind::LeftSemi | JoinKind::LeftAnti) {
                vec![("left_other", "l")]
            } else {
                vec![("left_other", "l"), ("right_other", "r")]
            };
            let plan = project(joined(&left, &right, kind), &names);
            let prepared = prepare(&[&left, &right], &plan);
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                expected_pairs(left_keys, right_keys, kind),
                "kind={kind:?}, left={left_keys:?}, right={right_keys:?}"
            );
            let input = result.execution.input.as_ref().unwrap();
            assert!(input.end_of_input_observed && input.output_ownership_detached);
        }
    }
}

#[test]
fn parquet_join_on_and_computed_dependencies_are_never_removed() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    right.corrupt_chunk(3, 2);
    let VortexRelationalPlan::Join(mut join) = joined(&left, &right, JoinKind::Inner) else {
        unreachable!()
    };
    join.condition = Some(Expression::new(
        ExprId::new("on").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(column("left.other")),
            op: ComparisonOp::Eq,
            right: Box::new(column("right.other")),
        },
    ));
    let plan = aggregate(VortexRelationalPlan::Join(join), false);
    let prepared = prepare(&[&left, &right], &plan);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), vec![json!({"rows":16})]);
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_projected_columns,
        4
    );
    drop(result);
    right.corrupt_chunk(3, 1);
    assert!(
        prepare(&[&left, &right], &plan)
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );

    let left = key_fixture(&[Some(0), Some(i64::MAX)]);
    let right = key_fixture(&[Some(0)]);
    let VortexRelationalPlan::Join(mut join) = joined(&left, &right, JoinKind::Inner) else {
        unreachable!()
    };
    join.left = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: left.scan(&[], None),
        expressions: vec![
            ("n".into(), column("n")),
            ("other".into(), column("other")),
            (
                "text".into(),
                Expression::new(
                    ExprId::new("late").unwrap(),
                    ExpressionKind::Binary {
                        left: Box::new(column("n")),
                        op: shardloom_core::BinaryOp::Add,
                        right: Box::new(Expression::literal(
                            ExprId::new("one").unwrap(),
                            ScalarValue::Int64(1),
                        )),
                    },
                ),
            ),
        ],
    }));
    let plan = aggregate(VortexRelationalPlan::Join(join), false);
    let prepared = prepare(&[&left, &right], &plan);
    let error = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(error.to_string().contains("overflow"), "{error}");
    assert_eq!(prepared.snapshot().completed_executions, 0);
}

#[test]
fn parquet_join_nested_count_and_cross_projection_keep_native_row_records_and_spill() {
    use crate::relational_query::VortexRelationalSpillPolicy;
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    for cross in [false, true] {
        let inner = joined(&left, &right, JoinKind::Inner);
        let plan = aggregate(
            VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
                left: inner,
                right: project(right.scan(&[], None), &[("n", "n"), ("other", "other")]),
                kind: if cross {
                    JoinKind::Cross
                } else {
                    JoinKind::Inner
                },
                keys: if cross {
                    vec![]
                } else {
                    vec![VortexRelationalJoinKey {
                        left: ColumnRef::new("left_n").unwrap(),
                        right: ColumnRef::new("n").unwrap(),
                    }]
                },
                condition: None,
                columns: vec![
                    VortexRelationalJoinColumn {
                        side: Side::Left,
                        column: ColumnRef::new("left_other").unwrap(),
                        output_column: "left_other".into(),
                    },
                    VortexRelationalJoinColumn {
                        side: Side::Right,
                        column: ColumnRef::new("other").unwrap(),
                        output_column: "unused".into(),
                    },
                ],
            })),
            false,
        );
        for spill in [false, true] {
            let mut prepared = prepare(&[&left, &right], &plan);
            let runs = left.0.join("join-runs");
            if spill {
                fs::create_dir_all(&runs).unwrap();
                prepared = prepared
                    .with_spill(
                        VortexRelationalSpillPolicy::new(runs.clone(), 128 << 20, 1 << 20).unwrap(),
                    )
                    .unwrap();
            }
            let initial = prepared.snapshot().memory.reserved_bytes;
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                vec![json!({"rows":if cross {256} else {16}})]
            );
            assert_eq!(
                result.execution.ordered_join_stages,
                if spill { 2 } else { 0 }
            );
            drop(result);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
            if spill {
                assert_eq!(fs::read_dir(&runs).unwrap().count(), 0);
            }
        }
    }
}

fn cmp_i64(
    column: &str,
    op: shardloom_core::ComparisonOp,
    value: i64,
) -> shardloom_core::Expression {
    shardloom_core::Expression::new(
        shardloom_core::ExprId::new("cmp").unwrap(),
        shardloom_core::ExpressionKind::Compare {
            left: Box::new(super::column(column)),
            op,
            right: Box::new(shardloom_core::Expression::literal(
                shardloom_core::ExprId::new("lit").unwrap(),
                shardloom_core::ScalarValue::Int64(value),
            )),
        },
    )
}

fn and_expr(
    left: shardloom_core::Expression,
    right: shardloom_core::Expression,
) -> shardloom_core::Expression {
    shardloom_core::Expression::new(
        shardloom_core::ExprId::new("and").unwrap(),
        shardloom_core::ExpressionKind::Binary {
            left: Box::new(left),
            op: shardloom_core::BinaryOp::And,
            right: Box::new(right),
        },
    )
}

fn join_build_domain(
    a: &ParquetFixture,
    b: &ParquetFixture,
    c: &ParquetFixture,
    kind: JoinKind,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: joined(a, b, kind),
        right: c.scan(&["n", "other"], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("right_other").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }],
        condition: None,
        columns: [
            (Side::Left, "left_n", "id"),
            (Side::Left, "right_other", "value"),
            (Side::Right, "other", "ordinal"),
        ]
        .into_iter()
        .map(|(side, name, alias)| VortexRelationalJoinColumn {
            side,
            column: ColumnRef::new(name).unwrap(),
            output_column: alias.into(),
        })
        .collect(),
    }))
}

#[test]
fn downstream_build_key_prunes_both_inner_inputs_without_deduplicating_matches() {
    let a = ParquetFixture::new();
    let b = ParquetFixture::new();
    let c = grouped_key_fixture(&[Some(105), None, Some(105)], 4);
    for (kind, reads) in [(JoinKind::Inner, 3), (JoinKind::Left, 9)] {
        let plan = join_build_domain(&a, &b, &c, kind);
        let result = prepare(&[&a, &b, &c], &plan)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![
                json!({"id": 5, "value": 105, "ordinal": 0}),
                json!({"id": 5, "value": 105, "ordinal": 2}),
            ]
        );
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_row_groups_total, 9);
        // Filtering b.other narrows b.n, which then limits a.n. A left
        // join must retain its original build and null extension.
        assert_eq!(report.columnar_row_groups_read, reads, "{kind:?}");
    }
}

#[test]
fn downstream_build_key_reuses_ordered_membership_across_a_sparse_domain() {
    let domain: Vec<_> = (0..2048_i64).map(Some).collect();
    let a = grouped_key_fixture(&domain, 256);
    let b = grouped_key_fixture(&domain, 256);
    for reversed in [false, true] {
        let mut keys: Vec<_> = (0..256_i64).map(|i| Some(i * 8)).collect();
        if reversed {
            keys.reverse();
        }
        let c = grouped_key_fixture(&keys, 64);
        let plan = join_build_domain(&a, &b, &c, JoinKind::Inner);
        let prepared = prepare(&[&a, &b, &c], &plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let expected: Vec<_> = (0..256)
            .map(|i| json!({"id": i * 8, "value": i * 8, "ordinal": if reversed { 255 - i } else { i }}))
            .collect();
        assert_eq!(json_rows(&result), expected);
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.join_build_rows_detached, 512);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn downstream_build_key_crosses_a_join_with_validated_payloads() {
    let keys: Vec<_> = (0..2048_i64).map(Some).collect();
    let a = ParquetFixture::with_batch_rows(
        RecordBatch::try_from_iter([
            ("n", key_batch(&keys).column(0).clone()),
            (
                "other",
                Arc::new(arrow_array::Date32Array::from_iter_values(0..2048))
                    as arrow_array::ArrayRef,
            ),
            (
                "text",
                Arc::new(
                    arrow_array::Decimal128Array::from_iter_values(0..2048)
                        .with_precision_and_scale(8, 2)
                        .unwrap(),
                ) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap(),
        EnabledStatistics::Chunk,
        256,
    );
    let b = grouped_key_fixture(&keys, 256);
    let d = grouped_key_fixture(&keys, 256);
    let c = grouped_key_fixture(&(0..256).map(|i| Some(i * 8)).collect::<Vec<_>>(), 64);
    let VortexRelationalPlan::Join(mut last) = join_build_domain(&a, &b, &c, JoinKind::Inner)
    else {
        unreachable!();
    };
    last.left = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: last.left,
        right: d.scan(&["n", "text"], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("left_n").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }],
        condition: None,
        columns: [
            (Side::Left, "left_n", "left_n"),
            (Side::Left, "right_other", "right_other"),
            (Side::Left, "left_other", "date"),
            (Side::Left, "left_text", "amount"),
            (Side::Right, "text", "label"),
        ]
        .into_iter()
        .map(|(side, name, alias)| VortexRelationalJoinColumn {
            side,
            column: ColumnRef::new(name).unwrap(),
            output_column: alias.into(),
        })
        .collect(),
    }));
    for name in ["date", "amount", "label"] {
        last.columns.push(VortexRelationalJoinColumn {
            side: Side::Left,
            column: ColumnRef::new(name).unwrap(),
            output_column: name.into(),
        });
    }
    let plan = VortexRelationalPlan::Join(last);
    let result = prepare(&[&a, &b, &c, &d], &plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let rows = json_rows(&result);
    assert_eq!(rows.len(), 256);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["id"], i * 8);
        assert_eq!(row["value"], i * 8);
        assert_eq!(row["ordinal"], i);
        assert_eq!(row["label"], format!("λ-{}", i * 8));
        assert!(!row["date"].is_null() && !row["amount"].is_null());
    }
    // d still needs its full build. The two other builds need just the winners.
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .join_build_rows_detached,
        2048 + 2 * 256
    );
}

#[test]
fn downstream_build_key_cannot_hide_an_earlier_non_finite_payload() {
    let a = ParquetFixture::new();
    let b = ParquetFixture::new();
    let c = key_fixture(&[Some(105)]);
    let base = ParquetFixture::batch();
    let bad = ParquetFixture::with_batch(
        RecordBatch::try_from_iter([
            ("n", base.column(0).clone()),
            ("other", base.column(1).clone()),
            (
                "text",
                Arc::new(arrow_array::Float64Array::from_iter_values(
                    (0..16).map(|n| if n == 0 { f64::NAN } else { f64::from(n) }),
                )) as arrow_array::ArrayRef,
            ),
        ])
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    for (probe, build, field) in [(&bad, &b, "left_text"), (&a, &bad, "right_text")] {
        let mut plan = join_build_domain(probe, build, &c, JoinKind::Inner);
        let VortexRelationalPlan::Join(join) = &mut plan else {
            unreachable!()
        };
        join.columns.push(VortexRelationalJoinColumn {
            side: Side::Left,
            column: ColumnRef::new(field).unwrap(),
            output_column: "payload".into(),
        });
        let prepared = prepare(&[probe, build, &c], &plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .expect("invalid earlier match");
        assert!(error.to_string().contains("finite"), "{field}: {error}");
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn parquet_post_join_filter_pushdown_prunes_row_groups_on_inner_and_three_way_joins() {
    use shardloom_core::ComparisonOp;
    let a = ParquetFixture::new();
    let b = ParquetFixture::new();
    let c = ParquetFixture::new();

    // Two-way INNER JOIN with side-specific AND conjuncts pushes both into Parquet row-group pruning.
    let two_way = project(
        VortexRelationalPlan::Filter(Box::new(crate::relational_query::VortexRelationalFilter {
            input: joined(&a, &b, JoinKind::Inner),
            predicate: and_expr(
                cmp_i64("left_n", ComparisonOp::GtEq, 12),
                cmp_i64("right_other", ComparisonOp::GtEq, 112),
            ),
        })),
        &[("left_n", "n"), ("right_other", "other")],
    );
    let prepared = prepare(&[&a, &b], &two_way);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        vec![
            json!({"n": 12, "other": 112}),
            json!({"n": 13, "other": 113}),
            json!({"n": 14, "other": 114}),
            json!({"n": 15, "other": 115}),
        ]
    );
    let report = result.execution.input.as_ref().unwrap();
    // Each fixture has 4 row groups; pushdown reads only the final row group of each table.
    assert_eq!(report.columnar_row_groups_total, 8);
    assert_eq!(report.columnar_row_groups_read, 2);

    // Three-way INNER JOIN pushes filters recursively down through both join boundaries.
    let inner_ab = joined(&a, &b, JoinKind::Inner);
    let abc = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: inner_ab,
        right: c.scan(&[], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("left_n").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("left_n").unwrap(),
                output_column: "left_n".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("right_other").unwrap(),
                output_column: "b_other".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Right,
                column: ColumnRef::new("other").unwrap(),
                output_column: "c_other".into(),
            },
        ],
    }));
    let three_way = project(
        VortexRelationalPlan::Filter(Box::new(crate::relational_query::VortexRelationalFilter {
            input: abc,
            predicate: and_expr(
                and_expr(
                    cmp_i64("left_n", ComparisonOp::GtEq, 12),
                    cmp_i64("b_other", ComparisonOp::GtEq, 114),
                ),
                cmp_i64("c_other", ComparisonOp::GtEq, 114),
            ),
        })),
        &[("left_n", "n"), ("c_other", "c_other")],
    );
    let prepared_three = prepare(&[&a, &b, &c], &three_way);
    let result_three = prepared_three
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result_three),
        vec![
            json!({"n": 14, "c_other": 114}),
            json!({"n": 15, "c_other": 115}),
        ]
    );
    let report_three = result_three.execution.input.as_ref().unwrap();
    assert_eq!(report_three.columnar_row_groups_total, 12);
    assert_eq!(report_three.columnar_row_groups_read, 3);
}

#[test]
fn post_join_filter_pushdown_respects_outer_join_and_fallible_expression_contracts() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use parquet::file::properties::EnabledStatistics;
    use shardloom_core::{ComparisonOp, ExprId, Expression, ExpressionKind, LogicalDType, UnaryOp};

    let left = ParquetFixture::new();
    let right_sparse = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, false),
                Field::new("other", DataType::Int64, false),
                Field::new("text", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values([0, 1, 12, 13])),
                Arc::new(Int64Array::from_iter_values([100, 101, 112, 113])),
                Arc::new(arrow_array::StringArray::from(vec![
                    Some("a"),
                    Some("b"),
                    Some("c"),
                    Some("d"),
                ])),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );

    // LEFT JOIN: left_n >= 12 pushes to left scan; right_n IS NULL MUST stay above LEFT JOIN.
    let right_is_null = Expression::new(
        ExprId::new("isnull").unwrap(),
        ExpressionKind::Unary {
            op: UnaryOp::IsNull,
            expr: Box::new(super::column("right_n")),
        },
    );
    let anti_via_left = project(
        VortexRelationalPlan::Filter(Box::new(crate::relational_query::VortexRelationalFilter {
            input: joined(&left, &right_sparse, JoinKind::Left),
            predicate: and_expr(cmp_i64("left_n", ComparisonOp::GtEq, 12), right_is_null),
        })),
        &[("left_n", "n"), ("right_n", "r")],
    );
    let prepared_left = prepare(&[&left, &right_sparse], &anti_via_left);
    let result_left = prepared_left
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result_left),
        vec![json!({"n": 14, "r": null}), json!({"n": 15, "r": null}),]
    );
    assert_eq!(
        result_left
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_row_groups_read,
        2 // left pruned 3 row groups + right read its 1 row group
    );

    // Fallible post-join predicate (CAST(left_text AS INT64) = 1) MUST NOT evaluate before Inner join
    // drops all unmatched rows when right_n >= 999 prunes right to empty!
    let cast_eq = Expression::new(
        ExprId::new("cmp").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(Expression::cast(
                ExprId::new("fallible_cast").unwrap(),
                super::column("left_text"),
                LogicalDType::Int64,
            )),
            op: ComparisonOp::Eq,
            right: Box::new(Expression::literal(
                ExprId::new("one").unwrap(),
                shardloom_core::ScalarValue::Int64(1),
            )),
        },
    );
    let empty_join = project(
        VortexRelationalPlan::Filter(Box::new(crate::relational_query::VortexRelationalFilter {
            input: joined(&left, &right_sparse, JoinKind::Inner),
            predicate: and_expr(cast_eq, cmp_i64("right_n", ComparisonOp::GtEq, 999)),
        })),
        &[("left_n", "n")],
    );
    let prepared_fallible = prepare(&[&left, &right_sparse], &empty_join);
    let result_fallible = prepared_fallible
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result_fallible), Vec::<serde_json::Value>::new());
}

#[test]
fn vortex_multifile_inner_join_prunes_probe_files_via_runtime_filter() {
    use super::super::{Fixture, keyed};
    use crate::relational_query::{VortexRelationalSet, VortexRelationalSetKind};
    use shardloom_core::native_file_scan::NativeFileScanRoute as Route;
    use vortex::array::stats::Stat;

    let stats = vec![Stat::Min, Stat::Max, Stat::NullCount];
    let strategy = |rows: usize| {
        crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(
            rows.max(1),
        )
    };
    let part_low = Fixture::with_strategy_statistics(
        keyed(&[Some(1), Some(2), Some(3)], &[10, 20, 30]),
        3,
        vec![],
        strategy(1),
        stats.clone(),
    );
    let part_high = Fixture::with_strategy_statistics(
        keyed(&[Some(100), Some(101), Some(102)], &[110, 111, 112]),
        3,
        vec![],
        strategy(1),
        stats.clone(),
    );
    let build = Fixture::with_strategy_statistics(
        keyed(&[Some(101)], &[777]),
        1,
        vec![],
        strategy(1),
        stats,
    );
    let union_probe = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: part_low.scan(),
        right: part_high.scan(),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let plan = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: union_probe,
        right: build.scan(),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("entity").unwrap(),
            right: ColumnRef::new("entity").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("entity").unwrap(),
                output_column: "k".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Right,
                column: ColumnRef::new("amount").unwrap(),
                output_column: "v".into(),
            },
        ],
    }));
    let prepared = prepare_relational(&plan, policy()).unwrap();
    #[cfg(debug_assertions)]
    let observed = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    #[cfg(debug_assertions)]
    {
        let work = observed.finish();
        #[cfg(unix)]
        assert_eq!(work.file_view_checkouts, 2);
        assert_eq!(work.file_expression_bindings, 1);
        // Only the live probe binds a relational scan. The one-row build
        // uses a projection and an excluded probe needs no reader.
        assert_eq!(work.file_scan_preparations, 1);
    }
    assert_eq!(json_rows(&result), vec![json!({"k": 101, "v": 777})]);
    let scans = &result.execution.native_io_certificate.file_scans;
    assert_eq!(scans.contracts.len(), 3);
    let build = scans
        .contracts
        .iter()
        .find(|scan| scan.source_rows == 1)
        .unwrap();
    assert_eq!(build.route, Route::Projection);
    assert_eq!(build.provider_scan_invocations, Some(1));
    let mut probes = scans.contracts.iter().filter(|scan| scan.source_rows == 3);
    let mut pair = [probes.next().unwrap(), probes.next().unwrap()];
    assert!(probes.next().is_none());
    pair.sort_by_key(|scan| scan.delivered_rows);
    let [excluded, matching] = pair;
    assert_eq!(excluded.route, Route::RelationalScan);
    assert_eq!(matching.route, Route::RelationalScan);
    assert_eq!(excluded.whole_file_exclusions, 1);
    assert_eq!(excluded.provider_scan_invocations, Some(0));
    assert_eq!(excluded.delivered_rows, 0);
    // No scan filter was submitted for the exact exclusion.
    assert_eq!(excluded.pushed_predicate_columns, Some(Vec::new()));
    assert_eq!(matching.whole_file_exclusions, 0);
    assert_eq!(matching.provider_scan_invocations, Some(1));
    assert_eq!(matching.delivered_rows, 1);
    assert_eq!(
        matching.pushed_predicate_columns,
        Some(vec!["entity".into()])
    );
}

#[test]
fn vortex_dense_probe_interval_skips_only_an_applied_range() {
    use super::super::{Fixture, join};
    use vortex::array::{IntoArray as _, arrays::PrimitiveArray, stats::Stat};

    let fixture = |keys: Vec<Option<i64>>| {
        let rows = keys.len();
        let array = StructArray::new(
            FieldNames::from(["entity", "amount"]),
            vec![
                PrimitiveArray::from_option_iter(keys).into_array(),
                PrimitiveArray::from_iter(0..u32::try_from(rows).unwrap()).into_array(),
            ],
            rows,
            Validity::NonNullable,
        )
        .into_array();
        Fixture::with_strategy_statistics(
            array,
            rows,
            vec![],
            crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(1),
            vec![Stat::Min, Stat::Max, Stat::NullCount],
        )
    };
    let build = fixture((10..138).map(Some).chain([Some(15), None]).collect());
    for (last, submitted) in [(2000, true), (138, false)] {
        let probe = fixture(vec![Some(9), Some(15), None, Some(137), Some(last)]);
        let plan = join(&probe, &build, JoinKind::Inner);
        let prepared = prepare_relational(&plan, policy()).unwrap();
        #[cfg(debug_assertions)]
        let observed = Observation::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        #[cfg(debug_assertions)]
        let counts = observed.finish();
        assert_eq!(
            json_rows(&result),
            [
                json!({"debit":1,"credit":5}),
                json!({"debit":1,"credit":128}),
                json!({"debit":3,"credit":127}),
            ]
        );
        let scans = &result.execution.native_io_certificate.file_scans;
        let input = scans.contracts.iter().find(|c| c.source_rows == 5).unwrap();
        assert_eq!(
            input.pushed_predicate_columns,
            Some(if submitted {
                vec!["entity".to_owned()]
            } else {
                Vec::new()
            })
        );
        assert_eq!(input.delivered_rows, if submitted { 2 } else { 5 });
        #[cfg(debug_assertions)]
        assert_eq!(
            counts.source_ordinal_membership_rows,
            if submitted { 0 } else { 5 }
        );
    }
}

#[test]
fn owned_array_source_inner_join_prunes_probe_splits_via_runtime_filter() {
    check_owned_probe(vec![18_000, 18_500], false);
}

#[test]
fn owned_dense_probe_interval_reuses_the_native_selection() {
    check_owned_probe((18_000..18_128).collect(), true);
}

fn owned_probe_source(
    session: &ResidentVortexSession,
    batch: RecordBatch,
) -> crate::owned_array_source::OwnedArraySource {
    use crate::owned_array_source::OwnedArraySourceBounds;
    let columns: Vec<String> = batch
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let column_refs: Vec<&str> = columns.iter().map(String::as_str).collect();
    let mem = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            ResidentMemorySource::from_local_arrow_with_ownership(
                session,
                batch,
                ctx,
                crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ValidatedCopy,
            )
        })
        .unwrap();
    mem.prepare_projection(&column_refs, None, None)
        .unwrap()
        .execute_arrays()
        .unwrap()
        .into_owned_array_source(
            OwnedArraySourceBounds::default(),
            &CancellationToken::default(),
        )
        .unwrap()
}

fn check_owned_probe(keys: Vec<i64>, exact: bool) {
    let session =
        ResidentVortexSession::new(policy().resource_envelope.memory_budget_bytes, 1).unwrap();
    let fact_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(0..20_000)),
            Arc::new(Int64Array::from_iter_values((0..20_000).map(|n| n * 10))),
        ],
    )
    .unwrap();
    let dim_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Int64, false)])),
        vec![Arc::new(Int64Array::from_iter_values(keys.iter().copied()))],
    )
    .unwrap();
    let fact = owned_probe_source(&session, fact_batch);
    let dim = owned_probe_source(&session, dim_batch);
    let fact_uri = DatasetUri::new("memory://rf-owned-fact").unwrap();
    let dim_uri = DatasetUri::new("memory://rf-owned-dim").unwrap();
    let plan = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: fact_uri.clone(),
            projection: ProjectionRequest::All,
            predicate: None,
        }),
        right: VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: dim_uri.clone(),
            projection: ProjectionRequest::All,
            predicate: None,
        }),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k").unwrap(),
            right: ColumnRef::new("k").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("k").unwrap(),
                output_column: "k".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("v").unwrap(),
                output_column: "v".into(),
            },
        ],
    }));
    let prepared = prepare_relational_with_schema_in_session(policy(), &session, |schemas| {
        schemas.register_owned_array_source(fact_uri.clone(), fact.clone())?;
        schemas.register_owned_array_source(dim_uri.clone(), dim.clone())?;
        Ok(plan.clone())
    })
    .unwrap();
    #[cfg(debug_assertions)]
    let observed = Observation::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    #[cfg(debug_assertions)]
    let counts = observed.finish();
    assert_eq!(
        json_rows(&result),
        keys.into_iter()
            .map(|key| json!({"k":key,"v":key*10}))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        result
            .execution
            .native_io_certificate
            .join_work
            .runtime_filter
            .admitted,
        u64::from(exact)
    );
    #[cfg(debug_assertions)]
    assert_eq!(counts.source_ordinal_membership_rows, 0);
    assert!(fact.pruned_splits() >= 2);
}

#[test]
#[allow(clippy::too_many_lines)]
fn parquet_runtime_filters_prune_row_groups_across_small_large_and_star_joins() {
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use parquet::file::properties::EnabledStatistics;

    let batch_xy = |k1: Vec<i64>, k2: Vec<i64>, val: Vec<i64>| {
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, false),
                Field::new("k2", DataType::Int64, false),
                Field::new("other", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(k1)),
                Arc::new(Int64Array::from_iter_values(k2)),
                Arc::new(Int64Array::from_iter_values(val)),
            ],
        )
        .unwrap()
    };
    let fact = ParquetFixture::with_batch_rows(
        batch_xy(
            (0..32).collect(),
            (100..132).collect(),
            (200..232).collect(),
        ),
        EnabledStatistics::Chunk,
        4,
    );
    let dim_small = ParquetFixture::with_batch_rows(
        batch_xy(vec![20, 22], vec![0, 0], vec![1, 2]),
        EnabledStatistics::Chunk,
        4,
    );
    let dim_k2 = ParquetFixture::with_batch_rows(
        batch_xy(vec![0], vec![122], vec![9]),
        EnabledStatistics::Chunk,
        4,
    );
    let star_left = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fact.scan(&[], None),
        right: dim_small.scan(&[], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("n").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("n").unwrap(),
                output_column: "n".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("k2").unwrap(),
                output_column: "k2".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("other").unwrap(),
                output_column: "other".into(),
            },
        ],
    }));
    let star = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: star_left,
        right: dim_k2.scan(&[], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("k2").unwrap(),
            right: ColumnRef::new("k2").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("n").unwrap(),
                output_column: "n".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("other").unwrap(),
                output_column: "other".into(),
            },
        ],
    }));
    let res_star = prepare(&[&fact, &dim_small, &dim_k2], &star)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&res_star), vec![json!({"n": 22, "other": 222})]);
    let rpt_star = res_star.execution.input.as_ref().unwrap();
    assert_eq!(rpt_star.columnar_row_groups_total, 10);
    assert_eq!(rpt_star.columnar_row_groups_read, 3);

    // >64 build keys exercise range predicate + 3-bit Bloom on Parquet.
    let fact_big = ParquetFixture::with_batch_rows(
        batch_xy((0..256).collect(), vec![0; 256], (0..256).collect()),
        EnabledStatistics::Chunk,
        16,
    );
    let dim_big = ParquetFixture::with_batch_rows(
        batch_xy(
            (128..208).filter(|v| v % 2 == 0).chain(208..250).collect(),
            vec![0; 82],
            vec![0; 82],
        ),
        EnabledStatistics::Chunk,
        100,
    );
    let big_plan = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fact_big.scan(&[], None),
        right: dim_big.scan(&[], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("n").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("n").unwrap(),
                output_column: "n".into(),
            },
            VortexRelationalJoinColumn {
                side: Side::Left,
                column: ColumnRef::new("other").unwrap(),
                output_column: "other".into(),
            },
        ],
    }));
    let res_big = prepare(&[&fact_big, &dim_big], &big_plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let rpt_big = res_big.execution.input.as_ref().unwrap();
    assert_eq!(rpt_big.columnar_row_groups_total, 17);
    assert!(rpt_big.columnar_row_groups_read < rpt_big.columnar_row_groups_total);
    assert_eq!(json_rows(&res_big).len(), 82);
}

#[test]
fn empty_build_short_circuits_probe_scans_and_preserves_outer_semantics() {
    use super::super::{Fixture, keyed};
    use arrow_array::Int64Array;
    use arrow_schema::{DataType, Field, Schema};
    use parquet::file::properties::EnabledStatistics;

    let fact_pq =
        ParquetFixture::with_batch_rows(ParquetFixture::batch(), EnabledStatistics::Chunk, 4);
    let empty_pq = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, true),
                Field::new("other", DataType::Int64, false),
                Field::new("text", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![None::<i64>, None])),
                Arc::new(Int64Array::from_iter_values([1, 2])),
                Arc::new(arrow_array::StringArray::from(vec![Some("a"), Some("b")])),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    let res_empty_pq = prepare(
        &[&fact_pq, &empty_pq],
        &joined(&fact_pq, &empty_pq, JoinKind::Inner),
    )
    .collect_jsonl(&CancellationToken::default())
    .unwrap();
    assert_eq!(json_rows(&res_empty_pq), [] as [serde_json::Value; 0]);
    assert_eq!(
        res_empty_pq
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_row_groups_read,
        1
    );

    // Non-inner join kinds preserve unmatched left rows against an all-null build.
    for (kind, expected_rows) in [
        (JoinKind::Left, 16),
        (JoinKind::Full, 18),
        (JoinKind::LeftAnti, 16),
    ] {
        let rows = prepare(&[&fact_pq, &empty_pq], &joined(&fact_pq, &empty_pq, kind))
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&rows).len(), expected_rows, "{kind:?}");
    }

    // Vortex empty build short-circuit keeps valid FileScan contract and zero probe reads.
    let v_probe = Fixture::new(keyed(&[Some(1), Some(2), Some(3)], &[10, 20, 30]), 1);
    let v_empty = Fixture::new(keyed(&[None, None], &[1, 2]), 1);
    let v_res = prepare_relational(
        &super::super::join(&v_probe, &v_empty, JoinKind::Inner),
        policy(),
    )
    .unwrap()
    .collect_jsonl(&CancellationToken::default())
    .unwrap();
    assert_eq!(json_rows(&v_res), [] as [serde_json::Value; 0]);
    assert!(
        v_res
            .execution
            .native_io_certificate
            .file_scans
            .contracts
            .iter()
            .any(|contract| contract.whole_file_exclusions == 1 && contract.delivered_rows == 0)
    );
}

#[test]
fn mixed_width_i32_probe_vs_u64_max_build_stays_exact() {
    use arrow_array::{Int32Array, Int64Array, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use parquet::file::properties::EnabledStatistics;

    // Mixed i32 probe vs UInt64 max build stays exact without literal overflow errors.
    let probe_i32 = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int32, false),
                Field::new("v", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int32Array::from_iter_values([-5, 1, 10])),
                Arc::new(Int64Array::from_iter_values([50, 100, 200])),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    let build_u64 = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![Field::new("n", DataType::UInt64, false)])),
            vec![Arc::new(UInt64Array::from_iter_values([1, u64::MAX]))],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    let mixed_plan = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: probe_i32.scan(&[], None),
        right: build_u64.scan(&[], None),
        kind: JoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("n").unwrap(),
            right: ColumnRef::new("n").unwrap(),
        }],
        condition: None,
        columns: vec![VortexRelationalJoinColumn {
            side: Side::Left,
            column: ColumnRef::new("v").unwrap(),
            output_column: "v".into(),
        }],
    }));
    let mixed_res = prepare(&[&probe_i32, &build_u64], &mixed_plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&mixed_res), vec![json!({"v": 100})]);
}
