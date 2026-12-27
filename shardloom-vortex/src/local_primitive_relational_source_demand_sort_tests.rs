//! Ordering preserves hidden keys while propagating downstream column demand.

use super::*;
use crate::relational_query::{
    VortexRelationalLimit, VortexRelationalNullOrder, VortexRelationalOrderKey,
    VortexRelationalSort,
};
use arrow_array::builder::{Float64Builder, ListBuilder};
use serde_json::json;

fn ordered(input: VortexRelationalPlan, key: &str, descending: bool) -> VortexRelationalPlan {
    VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input,
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new(key).unwrap(),
            descending,
            nulls: Some(VortexRelationalNullOrder::Last),
        }],
    }))
}

fn limited(input: VortexRelationalPlan, offset: usize, count: usize) -> VortexRelationalPlan {
    VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input,
        offset,
        count,
    }))
}

#[test]
fn parallel_prefix_transfers_stable_winners_across_unequal_ranges_and_budgets() {
    use super::track_a_tests::with_parallelism;
    let rows = 32_771_i64;
    let score = |i: i64| (i % 113 != 0).then_some(i % 23);
    let fixture = ParquetFixture::with_batch_rows(
        RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..rows)) as arrow_array::ArrayRef,
            ),
            (
                "score",
                Arc::new(Int64Array::from_iter((0..rows).map(score))),
            ),
        ])
        .unwrap(),
        EnabledStatistics::Chunk,
        4096,
    );
    // Both columns are ordering keys in the first plan. In the second,
    // equal keys must retain their global input positions after merging.
    for secondary in [true, false] {
        let mut keys = vec![VortexRelationalOrderKey {
            column: ColumnRef::new("score").unwrap(),
            descending: true,
            nulls: Some(VortexRelationalNullOrder::Last),
        }];
        if secondary {
            keys.push(VortexRelationalOrderKey {
                column: ColumnRef::new("id").unwrap(),
                descending: true,
                nulls: Some(VortexRelationalNullOrder::Last),
            });
        }
        let plan = limited(
            VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
                input: fixture.scan(&[], None),
                keys,
            })),
            7,
            103,
        );
        let mut order = (0..rows).collect::<Vec<_>>();
        order.sort_by_key(|&i| (std::cmp::Reverse(score(i)), if secondary { -i } else { 0 }));
        let expected = order[7..110]
            .iter()
            .map(|&i| json!({"id": i, "score": score(i)}))
            .collect::<Vec<_>>();
        for lanes in [1, 2, 4] {
            let prepared = fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
            let memory = prepared.session.shared_memory_pool();
            let start = prepared.snapshot().reserved_without_source_segment_cache();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            let evidence = result.execution.input.as_ref().unwrap();
            assert_eq!(
                evidence.ordering_prefix_rows_validated,
                u64::try_from(rows).unwrap()
            );
            assert!(evidence.end_of_input_observed && evidence.output_ownership_detached);
            assert_eq!(
                evidence.operator_workers,
                shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64
            );
            assert!(evidence.ordering_rows_detached < u64::try_from(rows).unwrap());
            assert_eq!(evidence.max_retained_input_batches, 1);
            drop(result);
            memory.reclaim_optional_memory();
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                start
            );
        }
    }
}

#[test]
fn parallel_prefix_ordered_text_keeps_stable_ties_and_drops_large_local_winners() {
    use super::track_a_tests::with_parallelism;
    let rows = 65_539_i64;
    let score = |i: i64| {
        // Later ranges can displace a wide local winner or tie an earlier one.
        (i % 41 != 0).then_some(if i >= rows - 7 { 200 } else { i % 137 })
    };
    let label = |i: i64| {
        (i % 17 != 0).then(|| {
            let wide = i % 137 == 136;
            format!("row {i} 雪{}", "z".repeat(if wide { 8192 } else { 5 }))
        })
    };
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..rows)) as arrow_array::ArrayRef,
        ),
        (
            "score",
            Arc::new(Int64Array::from_iter((0..rows).map(score))),
        ),
        (
            "label",
            Arc::new(StringArray::from_iter((0..rows).map(label))),
        ),
    ])
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 4096);
    let plan = limited(ordered(fixture.scan(&[], None), "score", true), 3, 24);
    let mut order = (0..rows).collect::<Vec<_>>();
    order.sort_by_key(|&i| std::cmp::Reverse(score(i)));
    let expected = order[3..27]
        .iter()
        .map(|&i| json!({"id": i,"score":score(i),"label":label(i)}))
        .collect::<Vec<_>>();
    for lanes in [1, 2, 4] {
        let prepared = fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
        let pool = prepared.session.shared_memory_pool();
        let start = prepared.snapshot().reserved_without_source_segment_cache();
        let (result, handoffs) = ranges::observe_handoffs(|attempts, _| {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            (result, attempts.try_iter().count())
        });
        let actual = json_rows(&result);
        assert_eq!(actual.len(), expected.len());
        for (got, want) in actual.iter().zip(&expected) {
            assert_eq!(got["id"], want["id"]);
            assert_eq!(got, want);
        }
        let input = result.execution.input.as_ref().unwrap();
        let workers = shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64;
        assert_eq!(input.operator_workers, workers);
        assert_eq!(
            input.ordering_prefix_rows_validated,
            u64::try_from(rows).unwrap()
        );
        assert_eq!(input.max_retained_input_batches, 1);
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        if workers > 1 {
            assert!(
                input.ordering_prefix_peak_retained_buffer_bytes <= 27 * 8500,
                "coordinator retained multiple large prefixes"
            );
            assert!(
                handoffs > 0,
                "no early handoff from {workers} workers at {} retained bytes",
                input.ordering_prefix_peak_retained_buffer_bytes
            );
        }
        drop(result);
        pool.reclaim_optional_memory();
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            start
        );
    }
}

fn distinct_label(fixture: &ParquetFixture) -> VortexRelationalPlan {
    use crate::query_primitive::{VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest};
    let projected = project(fixture.scan(&[], None), &[("label", "name")]);
    let distinct =
        VortexRelationalPlan::Unary(Box::new(crate::relational_query::VortexRelationalUnary {
            input: projected,
            request: VortexQueryPrimitiveRequest::for_relational_input(
                VortexQueryPrimitiveKind::DistinctRows,
                ProjectionRequest::columns(vec![ColumnRef::new("name").unwrap()]),
            ),
        }));
    ordered(distinct, "name", false)
}

#[test]
fn parquet_ordered_distinct_keeps_dictionary_groups_until_the_reducer() {
    const ROWS: usize = 65_536;
    const GROUP: usize = 16_384;
    const LABELS: [&str; 5] = ["", "a", "alpha", "λ", "雪"];
    let expected = LABELS.map(|l| json!({"name": l}));
    let labels =
        StringArray::from_iter_values((0..ROWS).map(|i| LABELS[(i + i / GROUP) % LABELS.len()]));
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "label",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(labels)],
    )
    .unwrap();
    for dictionary in [false, true] {
        let fixture = ParquetFixture::with_properties(
            batch.clone(),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(GROUP))
                .set_dictionary_enabled(dictionary)
                .build(),
        );
        let plan = distinct_label(&fixture);
        for (workers, memory) in [(1, 128 << 20), (4, 128 << 20), (1, 8 << 20)] {
            let prepared = fixture.prepare_with_policy(
                &plan,
                super::track_a_tests::with_parallelism(workers, memory),
            );
            let pool = prepared.session.shared_memory_pool();
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            let report = result.execution.input.as_ref().unwrap();
            assert_eq!(report.columnar_rows_decoded, ROWS as u64);
            assert_eq!(report.columnar_native_coverage_field_rows, 0);
            #[cfg(debug_assertions)]
            {
                let counts = observed.finish();
                if workers == 1 {
                    assert_eq!(
                        counts.set_dictionary_rows,
                        if dictionary { ROWS as u64 } else { 0 }
                    );
                    if dictionary {
                        assert!(counts.key_cache_hits >= (ROWS - 4 * LABELS.len()) as u64);
                        if memory == 8 << 20 {
                            assert!(counts.key_cache_batches >= 32, "{counts:?}");
                        } else {
                            assert_eq!(counts.key_cache_batches, 8);
                        }
                    }
                }
            }
            drop(result);
            drop(prepared);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn parquet_ordered_distinct_resolves_dense_dictionary_epochs_and_late_failures() {
    let rows = 65_536;
    let group = 16_384;
    let labels: Vec<_> = (0..2048)
        .map(|i| format!("dictionary value {i:04}"))
        .collect();
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "label",
            DataType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from_iter_values(
            (0..rows).map(|i| &labels[(i + i / group) % labels.len()]),
        ))],
    )
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, group);
    let plan = distinct_label(&fixture);
    let expected: Vec<_> = labels.iter().map(|name| json!({"name":name})).collect();
    let token = CancellationToken::default();
    for workers in [1, 4] {
        let prepared = fixture.prepare_with_policy(
            &plan,
            super::track_a_tests::with_parallelism(workers, 128 << 20),
        );
        let pool = prepared.session.shared_memory_pool();
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&result), expected);
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_rows_decoded, u64::try_from(rows).unwrap());
        assert_eq!(report.columnar_native_coverage_field_rows, 0);
        if workers == 4 {
            assert!(report.parallel_range_tasks > 1);
            assert!(report.persistent_aggregate_states > 1);
        }
        #[cfg(debug_assertions)]
        {
            let counts = observed.finish();
            if workers == 1 {
                assert_eq!(counts.set_dictionary_rows, u64::try_from(rows).unwrap());
                assert_eq!(counts.key_cache_batches, 8);
                assert!(counts.key_cache_hits >= (rows - labels.len() * 4) as u64);
            }
        }
        drop(result);
        drop(prepared);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
    fixture.corrupt_chunk(3, 0);
    let prepared = fixture.prepare(&limited(plan, 0, 1));
    let pool = prepared.session.shared_memory_pool();
    assert!(prepared.collect_jsonl(&token).is_err());
    assert_eq!(prepared.snapshot().completed_executions, 0);
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_ordered_distinct_respects_completed_values_before_dictionary_reads() {
    use crate::relational_query::VortexRelationalAggregate;
    let labels = [None, Some("b"), Some("a"), None, Some("b")];
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("label", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from_iter(
            labels.into_iter().cycle().take(32768),
        ))],
    )
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 16384);
    let label = ColumnRef::new("label").unwrap();
    let grouped = VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input: fixture.scan(&[], None),
        group_by: vec![label.clone()],
        grouping_sets: None,
        measures: vec![],
    }));
    let prepared = fixture.prepare(&ordered(grouped, "label", false));
    let token = CancellationToken::default();
    let pool = prepared.session.shared_memory_pool();
    let local = prepared.batch_sources[0].local.as_ref().unwrap();
    let seed = local
        .source
        .realize_native_columns(&prepared.session, &[label], &token)
        .unwrap();
    assert_eq!(seed.rows_decoded, 32768);
    for cached in [true, false] {
        if !cached {
            pool.reclaim_optional_memory();
        }
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(
            json_rows(&result),
            [
                json!({"label":"a"}),
                json!({"label":"b"}),
                json!({"label":null})
            ]
        );
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(
            input.columnar_native_coverage_field_rows,
            if cached { 32768 } else { 0 }
        );
        assert_eq!(input.columnar_rows_decoded, if cached { 0 } else { 32768 });
        assert_eq!(input.columnar_data_read_bytes == 0, cached);
        assert!(result.execution.native_io_certificate.is_certified());
    }
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn parquet_demand_sort_keeps_hidden_keys_and_skips_unused_corrupt_payload() {
    let fixture = ParquetFixture::new();
    for group in 0..4 {
        fixture.corrupt_chunk(group, 2);
    }
    let aliases = project(
        fixture.scan(&[], None),
        &[("text", "unused"), ("n", "value"), ("other", "hidden_key")],
    );
    let plan = project(
        limited(ordered(aliases, "hidden_key", true), 1, 3),
        &[("value", "result")],
    );
    for equivalent in [plan.clone(), plan.compact_streaming()] {
        let prepared = fixture.prepare(&equivalent);
        let initial = prepared.snapshot().memory.reserved_bytes;
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [
                json!({"result":14}),
                json!({"result":13}),
                json!({"result":12})
            ]
        );
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_projected_columns, 2);
        assert_eq!(input.columnar_physical_leaf_columns, 2);
        assert_eq!(input.columnar_row_groups_read, 4);
        assert_eq!(input.columnar_rows_decoded, 16);
        assert_eq!(input.columnar_prefix_sources, 0);
        drop(result);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn parquet_demand_sort_observes_late_hidden_key_and_computation_failures() {
    let fixture = ParquetFixture::new();
    fixture.corrupt_chunk(3, 1);
    let plan = project(
        limited(ordered(fixture.scan(&[], None), "other", false), 0, 1),
        &[("n", "result")],
    );
    for equivalent in [plan.clone(), plan.compact_streaming()] {
        let prepared = fixture.prepare(&equivalent);
        let initial = prepared.snapshot().memory.reserved_bytes;
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }

    let fixture = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("n", DataType::Int64, false),
                Field::new("text", DataType::Utf8, false),
            ])),
            vec![
                Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])),
                Arc::new(StringArray::from(vec!["0", "1", "2", "3", "invalid"])),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    let computed = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: fixture.scan(&[], None),
        expressions: vec![
            ("key".into(), column("n")),
            (
                "unused".into(),
                Expression::cast(
                    ExprId::new("fallible").unwrap(),
                    column("text"),
                    shardloom_core::LogicalDType::Int64,
                ),
            ),
        ],
    }));
    let plan = project(
        limited(ordered(computed, "key", false), 0, 1),
        &[("key", "result")],
    );
    for equivalent in [plan.clone(), plan.compact_streaming()] {
        let prepared = fixture.prepare(&equivalent);
        let initial = prepared.snapshot().memory.reserved_bytes;
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn parquet_demand_sort_preserves_nullable_keys_stable_ties_and_empty_schema() {
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, false),
            Field::new("key", DataType::Int64, true),
            Field::new("unused", DataType::Utf8, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])),
            Arc::new(Int64Array::from(vec![
                Some(2),
                None,
                Some(1),
                Some(2),
                None,
            ])),
            Arc::new(StringArray::from(vec!["unused"; 5])),
        ],
    )
    .unwrap();
    let empty = RecordBatch::new_empty(batch.schema());
    for (batch, expected) in [
        (
            batch,
            vec![
                json!({"result":2}),
                json!({"result":0}),
                json!({"result":3}),
                json!({"result":1}),
                json!({"result":4}),
            ],
        ),
        (empty, vec![]),
    ] {
        let fixture = ParquetFixture::with_batch(batch, EnabledStatistics::Chunk);
        let plan = project(
            ordered(fixture.scan(&[], None), "key", false),
            &[("n", "result")],
        );
        let prepared = fixture.prepare(&plan);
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
                .columnar_projected_columns,
            2
        );
        assert_eq!(
            prepared.output_dtype().unwrap(),
            DType::struct_(
                [(
                    "result",
                    DType::Primitive(PType::I64, Nullability::NonNullable)
                )],
                Nullability::NonNullable,
            )
        );
    }
}

#[test]
fn parquet_demand_sort_rebinds_raw_vector_field_observation_after_pruning() {
    use arrow_array::Array as _;

    // Compatibility input validates values before vector observation. Keep that
    // boundary while checking raw-field policy rebinding and exact delivered bits.
    let bits = [1.25_f64.to_bits(), 2.5_f64.to_bits(), (-0.0_f64).to_bits()];
    let mut vectors = ListBuilder::new(Float64Builder::new());
    for value in bits {
        vectors.values().append_value(f64::from_bits(value));
        vectors.append(true);
    }
    let vectors = vectors.finish();
    let fixture = ParquetFixture::with_batch(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("unused", DataType::Utf8, false),
                Field::new("n", DataType::Int64, false),
                Field::new("v", vectors.data_type().clone(), false),
            ])),
            vec![
                Arc::new(StringArray::from(vec!["unused"; 3])),
                Arc::new(Int64Array::from(vec![0, 1, 2])),
                Arc::new(vectors),
            ],
        )
        .unwrap(),
        EnabledStatistics::Chunk,
    );
    fixture.corrupt_chunk(0, 0);
    let selected = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: fixture.scan(&[], None),
        expressions: vec![
            ("unused".into(), column("unused")),
            ("key".into(), column("n")),
            (
                "raw".into(),
                Expression::new(
                    ExprId::new("element").unwrap(),
                    ExpressionKind::FunctionCall {
                        name: "vector_element".into(),
                        args: vec![
                            column("v"),
                            Expression::literal(
                                ExprId::new("index").unwrap(),
                                ScalarValue::Int64(0),
                            ),
                        ],
                    },
                ),
            ),
        ],
    }));
    let plan = project(ordered(selected, "key", true), &[("raw", "result")]);
    for equivalent in [plan.clone(), plan.compact_streaming()] {
        let prepared = fixture.prepare(&equivalent);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected bound source-demand plan");
        };
        let (NodeKind::Project { input: sort, .. } | NodeKind::Pipeline { input: sort, .. }) =
            root.semantic_kind()
        else {
            panic!("expected final field selection");
        };
        let NodeKind::Sort { spec, .. } = sort.semantic_kind() else {
            panic!("expected ordering boundary");
        };
        assert_eq!(
            spec.fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<Vec<_>>(),
            ["key", "raw"]
        );
        assert_eq!(spec.unobserved_fields, [1]);
        let memory = prepared.session.memory().clone();
        let mut actual = Vec::new();
        let mut held = Vec::new();
        let report = prepared
            .for_each_batch(&CancellationToken::default(), |array, context| {
                let mut execution = context.native_session().create_execution_ctx();
                let values =
                    crate::local_primitives::logical_field_from_native_array(&array, "result")?
                        .execute::<PrimitiveArray>(&mut execution)
                        .map_err(vortex_error)?;
                actual.extend(
                    values
                        .to_buffer::<f64>()
                        .iter()
                        .map(|value| value.to_bits()),
                );
                held.push(array);
                Ok(())
            })
            .unwrap();
        assert_eq!(actual, bits.into_iter().rev().collect::<Vec<_>>());
        assert_eq!(report.input.as_ref().unwrap().columnar_projected_columns, 2);
        assert!(report.native_io_certificate.is_certified());
        drop((report, prepared));
        assert!(memory.snapshot().reserved_bytes > 0);
        drop(held);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
