//! Fresh held-generation ranking, complete values and actual skipped chunks.
use super::*;
use crate::relational_query::{
    VortexRelationalLimit, VortexRelationalNullOrder as NullOrder, VortexRelationalOrderKey,
    VortexRelationalSort,
};
use arrow_array::{
    Array as _, Date32Array, Decimal128Array, StructArray as ArrowStructArray,
    TimestampMicrosecondArray,
    builder::{Int64Builder, ListBuilder},
};
use arrow_buffer::NullBuffer;
use serde_json::{Value, json};

#[path = "local_primitive_relational_source_demand_ranked_lifecycle_tests.rs"]
mod lifecycle;

#[path = "local_primitive_relational_source_demand_ranked_admission_tests.rs"]
mod admission;

#[path = "local_primitive_relational_source_demand_ranked_ipc_tests.rs"]
mod ipc;

#[path = "local_primitive_relational_source_demand_ranked_vortex_tests.rs"]
mod native_file;

#[test]
fn filtered_ranking_keeps_checked_views_for_clustered_and_scattered_rows() {
    use super::track_a_tests::with_parallelism;
    const ROWS: i64 = 32771;
    for clustered in [false, true] {
        let selected = |i: i64| {
            if clustered {
                i % 8192 < 5000
            } else {
                i % 4 != 1
            }
        };
        let label = |i: i64| {
            (i % 7 != 0).then_some(if i % 11 == 0 {
                "λ"
            } else {
                "longer payload for the filter"
            })
        };
        let score = |i: i64| i * 59 % 239;
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("score", DataType::Int64, false),
                Field::new("label", DataType::Utf8, true),
                Field::new("keep", DataType::Int64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..ROWS)),
                Arc::new(Int64Array::from_iter_values((0..ROWS).map(score))),
                Arc::new(StringArray::from_iter((0..ROWS).map(label))),
                Arc::new(Int64Array::from_iter_values(
                    (0..ROWS).map(|i| i64::from(selected(i))),
                )),
            ],
        )
        .unwrap();
        let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 8192);
        let plan = limit(
            sorted(
                fixture.scan(&["id", "score", "label"], Some(equal("keep", 1))),
                vec![
                    key("score", true, NullOrder::Last),
                    key("id", false, NullOrder::Last),
                ],
            ),
            7,
            13,
        );
        let mut kept = (0..ROWS).filter(|i| selected(*i)).collect::<Vec<_>>();
        kept.sort_by_key(|i| (-score(*i), *i));
        let expected = kept[7..20]
            .iter()
            .map(|&i| json!({"id":i,"score":score(i),"label":label(i)}))
            .collect::<Vec<_>>();
        for lanes in [1, 4] {
            let prepared = fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            for _ in 0..2 {
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                let output = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                let input = output.execution.input.as_ref().unwrap();
                assert_eq!(json_rows(&output), expected);
                assert!(input.end_of_input_observed && input.output_ownership_detached);
                assert_eq!(input.ranked_sources, 0);
                assert_eq!(input.ordering_prefix_rows_validated, kept.len() as u64);
                #[cfg(debug_assertions)]
                if lanes == 1 {
                    let work = work.finish();
                    assert!(
                        work.payload_validation_resident_rows >= kept.len() as u64
                            || work.sort_covered_batches > 0,
                        "clustered {clustered}, resident rows {}, covered batches {}, validated {}",
                        work.payload_validation_resident_rows,
                        work.sort_covered_batches,
                        kept.len()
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
fn streamed_ordering_compacts_once_per_held_batch_and_preserves_secondary_winners() {
    const BATCH: usize = 8192;
    let count = 3 * BATCH;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("id", DataType::Int64, true),
            Field::new("text", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values((0..count).map(|i| {
                if i < 8 || i + 1 == count {
                    i64::MAX
                } else {
                    -1
                }
            }))),
            Arc::new(Int64Array::from_iter_values((0..count).map(|i| {
                if i + 1 == count {
                    -1
                } else {
                    i64::try_from(i).unwrap()
                }
            }))),
            Arc::new(StringArray::from_iter_values(
                (0..count).map(|i| if i < BATCH { "first" } else { "later" }),
            )),
        ],
    )
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, BATCH);
    let keys = vec![
        key("n", true, NullOrder::Last),
        key("id", false, NullOrder::Last),
    ];
    // The last page ties on the first key and wins on the second.
    let prepared = fixture.prepare(&limit(sorted(fixture.scan(&[], None), keys), 0, 4));
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = [-1, 0, 1, 2].map(|id| {
        let text = if id < 0 { "later" } else { "first" };
        json!({"n":i64::MAX, "id":id, "text":text})
    });
    assert_eq!(json_rows(&result), expected);
    let report = result.execution.input.as_ref().unwrap();
    assert!(report.end_of_input_observed && report.output_ownership_detached);
    assert_eq!(report.ranked_sources, 0);
    assert_eq!(report.ordering_prefix_rows_validated, count as u64);
    assert_eq!(report.max_retained_input_batches, 1);
    assert_eq!(report.ordering_rows_detached, 8);
    assert_eq!(report.ordering_prefix_batches, 3);
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(counts.sort_numeric_prefixes, 2);
        assert!(counts.sort_numeric_prefix_comparisons < 13_000);
    }
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

fn key_value(id: i64) -> Option<i64> {
    (id % 11 != 0).then_some(((id * 97 + 23) % 397) % 13 - 6)
}

fn text_value(id: i64) -> Option<String> {
    (id % 7 != 2).then(|| format!("{id}-λ-{}", "source-payload-雪".repeat(24)))
}

fn expected(id: i64) -> Value {
    json!({
        "id":id,"key":key_value(id),"tie":id%3,"text":text_value(id),
        "day":id-200,"instant":(id-200)*1_000_000-1,
        "amount":format!("decimal128(12,2):{}",(id-200)*321),
        "items":if id%5==0 {json!(null)} else {json!([id,null,-id])},
        "record":if id%5==0 {json!(null)} else {json!({"value":(id%9!=0).then_some(id-17)})},
    })
}

fn batch(start: i64, rows: usize) -> RecordBatch {
    let ids: Vec<_> = (start..start + i64::try_from(rows).unwrap()).collect();
    let mut lists = ListBuilder::new(Int64Builder::new());
    for &id in &ids {
        if id % 5 == 0 {
            lists.append(false);
        } else {
            lists.values().append_value(id);
            lists.values().append_null();
            lists.values().append_value(-id);
            lists.append(true);
        }
    }
    let lists = lists.finish();
    let record = ArrowStructArray::new(
        vec![Field::new("value", DataType::Int64, true)].into(),
        vec![Arc::new(Int64Array::from_iter(
            ids.iter().map(|id| (id % 9 != 0).then_some(id - 17)),
        ))],
        Some(NullBuffer::from(
            ids.iter().map(|id| id % 5 != 0).collect::<Vec<_>>(),
        )),
    );
    let arrays: Vec<arrow_array::ArrayRef> = vec![
        Arc::new(Int64Array::from(ids.clone())),
        Arc::new(Int64Array::from_iter(ids.iter().copied().map(key_value))),
        Arc::new(Int64Array::from_iter_values(ids.iter().map(|id| id % 3))),
        Arc::new(StringArray::from_iter(ids.iter().copied().map(text_value))),
        Arc::new(Date32Array::from_iter_values(
            ids.iter().map(|id| i32::try_from(id - 200).unwrap()),
        )),
        Arc::new(TimestampMicrosecondArray::from_iter_values(
            ids.iter().map(|id| (id - 200) * 1_000_000 - 1),
        )),
        Arc::new(
            Decimal128Array::from_iter_values(ids.iter().map(|id| i128::from((id - 200) * 321)))
                .with_precision_and_scale(12, 2)
                .unwrap(),
        ),
        Arc::new(lists),
        Arc::new(record),
    ];
    let names = [
        "id", "key", "tie", "text", "day", "instant", "amount", "items", "record",
    ];
    let fields = names
        .iter()
        .zip(&arrays)
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}

fn fixture(start: i64, rows: usize, group_rows: usize) -> ParquetFixture {
    ParquetFixture::with_properties(
        batch(start, rows),
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(group_rows))
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build(),
    )
}

fn sorted(
    input: VortexRelationalPlan,
    keys: Vec<VortexRelationalOrderKey>,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Sort(Box::new(VortexRelationalSort { input, keys }))
}

fn key(name: &str, descending: bool, nulls: NullOrder) -> VortexRelationalOrderKey {
    VortexRelationalOrderKey {
        column: ColumnRef::new(name).unwrap(),
        descending,
        nulls: Some(nulls),
    }
}

fn limit(input: VortexRelationalPlan, offset: usize, count: usize) -> VortexRelationalPlan {
    VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input,
        offset,
        count,
    }))
}

fn reference(
    mut ids: Vec<i64>,
    descending: bool,
    nulls: NullOrder,
    offset: usize,
    count: usize,
) -> Vec<Value> {
    ids.sort_by(|left, right| {
        let order = match (key_value(*left), key_value(*right)) {
            (None, None) => std::cmp::Ordering::Equal,
            (None, Some(_)) => {
                if nulls == NullOrder::First {
                    std::cmp::Ordering::Less
                } else {
                    std::cmp::Ordering::Greater
                }
            }
            (Some(_), None) => {
                if nulls == NullOrder::First {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            }
            (Some(left), Some(right)) => {
                if descending {
                    right.cmp(&left)
                } else {
                    left.cmp(&right)
                }
            }
        };
        order.then_with(|| (right % 3).cmp(&(left % 3)))
    });
    ids.into_iter()
        .skip(offset)
        .take(count)
        .map(expected)
        .collect()
}

#[test]
fn ranked_demand_stable_rich_values_offsets_and_zero_prefix_reduce_actual_chunk_reads() {
    let fixture = fixture(0, 397, 7);
    let full = fixture
        .prepare(&fixture.scan(&[], None))
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let full_bytes = full
        .execution
        .input
        .as_ref()
        .unwrap()
        .columnar_data_read_bytes;
    drop(full);
    for (descending, nulls) in [
        (false, NullOrder::First),
        (true, NullOrder::Last),
        (true, NullOrder::First),
        (false, NullOrder::Last),
    ] {
        for (offset, count) in [(0, 1), (3, 7), (17, 0)] {
            let plan = limit(
                sorted(
                    fixture.scan(&[], None),
                    vec![
                        key("key", descending, nulls),
                        key("tie", true, NullOrder::Last),
                    ],
                ),
                offset,
                count,
            );
            let prepared = fixture.prepare(&plan);
            let initial = prepared.snapshot().memory.reserved_bytes;
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                reference((0..397).collect(), descending, nulls, offset, count)
            );
            let input = result.execution.input.as_ref().unwrap();
            assert_eq!(input.ranked_sources, 1, "{input:?}");
            assert_eq!(
                (
                    input.ranked_rank_columns,
                    input.ranked_rank_rows,
                    input.ranked_rank_groups
                ),
                (2, 397, 57)
            );
            assert_eq!(
                input.ranked_selected_rows,
                if count == 0 {
                    0
                } else {
                    (offset + count) as u64
                }
            );
            assert_eq!(input.columnar_row_groups_read, 57);
            assert_eq!(input.columnar_rows_decoded, 397 + input.ranked_payload_rows);
            assert_eq!(
                input.columnar_data_read_bytes,
                input.ranked_rank_read_bytes + input.ranked_payload_read_bytes
            );
            assert_eq!(
                input.columnar_selected_chunk_bytes_read,
                input.columnar_data_read_bytes
            );
            assert!(input.columnar_data_read_bytes < full_bytes);
            assert!(input.ranked_payload_groups <= input.ranked_selected_rows);
            if count == 0 {
                assert_eq!(
                    (input.ranked_payload_groups, input.ranked_payload_read_bytes),
                    (0, 0)
                );
            }
            assert!(input.end_of_input_observed && input.output_ownership_detached);
            assert!(result.execution.native_io_certificate.is_certified());
            assert!(
                result
                    .execution
                    .native_io_certificate
                    .source_pushdown_report
                    .proof_basis
                    .contains(
                        "complete_rank_dependencies_before_complete_decoded_winning_group_payload"
                    )
            );
            drop(result);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

fn wide_integers(score: impl Fn(i64) -> Option<i64> + Copy) -> ParquetFixture {
    integer_groups(2048, 512, score)
}

fn integer_groups(
    count: i64,
    group: usize,
    score: impl Fn(i64) -> Option<i64> + Copy,
) -> ParquetFixture {
    let rows = 0..count;
    ParquetFixture::with_batch_rows(
        RecordBatch::try_from_iter(vec![
            (
                "id",
                Arc::new(Int64Array::from_iter_values(rows.clone())) as arrow_array::ArrayRef,
            ),
            (
                "score",
                Arc::new(Int64Array::from_iter(rows.clone().map(score))),
            ),
            (
                "a",
                Arc::new(Int64Array::from_iter(
                    rows.clone().map(|id| (id % 3 != 0).then_some(id * 19)),
                )),
            ),
            (
                "b",
                Arc::new(UInt64Array::from_iter_values(
                    rows.clone().map(|id| u64::MAX - id.unsigned_abs()),
                )),
            ),
        ])
        .unwrap(),
        EnabledStatistics::Chunk,
        group,
    )
}

#[test]
fn ranked_demand_parallel_keys_and_sparse_payloads_preserve_coverage_and_aliases() {
    use super::track_a_tests::with_parallelism;
    let rows = 32_771_i64;
    let score = |id: i64| (id % 829 != 0).then_some(id % 113);
    let fixture = integer_groups(rows, 4096, score);
    let projected = project(
        fixture.scan(&[], None),
        &[
            ("a", "a"),
            ("score", "s"),
            ("id", "i"),
            ("score", "alias"),
            ("b", "b"),
        ],
    );
    let plan = limit(
        sorted(projected, vec![key("s", true, NullOrder::First)]),
        7,
        103,
    );
    let mut order = (0..rows).collect::<Vec<_>>();
    order.sort_by_key(|&id| score(id).map(std::cmp::Reverse));
    let expected = order[7..110]
        .iter()
        .map(|&id| {
            json!({
                "a": (id % 3 != 0).then_some(id * 19), "s":score(id),"alias":score(id),"i":id,
                "b":u64::MAX-id.unsigned_abs(),
            })
        })
        .collect::<Vec<_>>();
    for lanes in [1, 2, 4] {
        let prepared = fixture.prepare_with_policy(&plan, with_parallelism(lanes, 128 << 20));
        let memory = prepared.session.shared_memory_pool();
        let cancellation = CancellationToken::default();
        for pass in 0..3 {
            let result = prepared.collect_jsonl(&cancellation).unwrap();
            assert_eq!(json_rows(&result), expected);
            let cert = &result.execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            let input = result.execution.input.as_ref().unwrap();
            let workers = shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64;
            assert_eq!(
                (input.operator_workers, input.source_workers),
                (workers, workers)
            );
            assert_eq!((input.ranked_sources, input.ranked_selected_rows), (1, 110));
            assert_eq!(
                (input.ranked_rank_columns, input.columnar_projected_columns),
                (1, 4)
            );
            assert_eq!(
                input.ordering_prefix_rows_validated,
                u64::try_from(rows).unwrap()
            );
            assert_eq!(
                input.ranked_rank_rows,
                if pass == 0 {
                    u64::try_from(rows).unwrap()
                } else {
                    0
                }
            );
            assert_eq!(input.ranked_payload_rows, if pass == 2 { 0 } else { 110 });
            assert_eq!(
                input.columnar_row_groups_read,
                if pass == 0 {
                    9
                } else if pass == 1 {
                    8
                } else {
                    0
                }
            );
            if workers > 1 {
                assert_eq!(input.parallel_range_tasks, workers * 3);
            }
            if pass == 1 {
                let local = prepared.batch_sources[0].local.as_ref().unwrap();
                let names = ["id", "a", "b"].map(|s| ColumnRef::new(s).unwrap());
                local
                    .source
                    .realize_native_columns(&prepared.session, &names, &cancellation)
                    .unwrap();
            }
        }
        drop(prepared);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn ranked_demand_short_prefix_uses_exact_positions_before_whole_regions() {
    // The prefix fits in fewer groups than the inventory, even when the
    // tied winners touch three of four groups. A short prefix must not
    // make an otherwise legal sparse projection lose its row coordinates.
    for (winners, regions) in [([0, 1, 2], 1), ([0, 512, 1024], 3)] {
        let fixture = wide_integers(|row| Some(i64::from(!winners.contains(&row))));
        let input = limit(
            sorted(
                fixture.scan(&[], None),
                vec![key("score", false, NullOrder::Last)],
            ),
            1,
            2,
        );
        let prepared = fixture.prepare(&input);
        let memory = prepared.session.shared_memory_pool();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert!(result.execution.native_io_certificate.is_certified());
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.ranked_rank_rows, 2048);
        assert_eq!(report.ranked_selected_rows, 3);
        assert_eq!(report.ranked_payload_groups, regions);
        assert_eq!(report.ranked_payload_rows, 3);
        assert_eq!(report.columnar_rows_decoded, 2051);
        let expected = winners[1..]
            .iter()
            .map(|&id| {
                json!({"id":id,"score":0,"a":(id%3 != 0).then_some(id * 19),
                   "b":u64::MAX-id.unsigned_abs()})
            })
            .collect::<Vec<_>>();
        assert_eq!(json_rows(&result), expected);
        drop((result, prepared));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn ranked_demand_disjoint_keys_and_selected_integer_payload_preserve_every_winner() {
    // Adjacent winners, gaps, ties, nulls and the final physical row.
    // Each group contributes even though the requested prefix exceeds
    // the group count. Sorting and reading use different orders.
    let score = |id: i64| match id % 512 {
        0 | 1 => Some(3_i64),
        93 => None,
        511 => Some(7),
        _ => Some(-id),
    };
    let fixture = wide_integers(score);
    let projected = project(
        fixture.scan(&[], None),
        &[
            ("a", "a"),
            ("score", "s"),
            ("id", "i"),
            ("score", "alias"),
            ("b", "b"),
        ],
    );
    let plan = limit(
        sorted(projected, vec![key("s", true, NullOrder::First)]),
        2,
        14,
    );
    let mut order = (0..2048_i64).collect::<Vec<_>>();
    order.sort_by_key(|&id| score(id).map(std::cmp::Reverse));
    let expected = order[2..16]
        .iter()
        .map(|&id| {
            json!({
                "a":(id%3 != 0).then_some(id * 19),
                "s":score(id),"alias":score(id),"i":id,
                "b":u64::MAX-id.unsigned_abs(),
            })
        })
        .collect::<Vec<_>>();
    let prepared = fixture.prepare(&plan);
    let pool = prepared.session.shared_memory_pool();
    let token = CancellationToken::default();
    let reader =
        ParquetRecordBatchReaderBuilder::try_new(fs::File::open(fixture.path()).unwrap()).unwrap();
    let all_bytes = reader
        .metadata()
        .row_groups()
        .iter()
        .flat_map(parquet::file::metadata::RowGroupMetaData::columns)
        .map(|col| u64::try_from(col.compressed_size()).unwrap())
        .sum::<u64>();
    for pass in 0..3 {
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&result), expected);
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!((input.ranked_sources, input.ranked_selected_rows), (1, 16));
        assert_eq!(
            (
                input.columnar_projected_columns,
                input.columnar_physical_leaf_columns
            ),
            (4, 4)
        );
        assert_eq!(input.ranked_rank_columns, 1);
        assert_eq!(input.ranked_rank_rows, if pass == 0 { 2048 } else { 0 });
        assert_eq!(input.ranked_payload_rows, if pass == 2 { 0 } else { 16 });
        assert_eq!(
            input.columnar_row_groups_read,
            if pass == 2 { 0 } else { 4 }
        );
        if pass == 0 {
            assert_eq!(
                input.ranked_rank_read_bytes + input.ranked_payload_read_bytes,
                all_bytes
            );
        }
        if pass == 1 {
            // No partial region was published by either sparse operation.
            let local = prepared.batch_sources[0].local.as_ref().unwrap();
            let names = ["id", "a", "b"].map(|s| ColumnRef::new(s).unwrap());
            let seed = local
                .source
                .realize_native_columns(&prepared.session, &names, &token)
                .unwrap();
            assert_eq!((seed.rows_decoded, seed.row_groups_read), (2048, 4));
        }
        assert!(result.execution.native_io_certificate.is_certified());
    }
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn ranked_demand_counts_actual_physical_groups_when_only_the_rank_is_covered() {
    let fixture = ParquetFixture::new();
    let plan = limit(
        sorted(
            fixture.scan(&[], None),
            vec![key("n", true, NullOrder::Last)],
        ),
        0,
        1,
    );
    let prepared = fixture.prepare(&plan);
    let pool = prepared.session.shared_memory_pool();
    let token = CancellationToken::default();
    let local = prepared.batch_sources[0].local.as_ref().unwrap();
    let seed = local
        .source
        .realize_native_columns(&prepared.session, &[ColumnRef::new("n").unwrap()], &token)
        .unwrap();
    assert_eq!((seed.rows_decoded, seed.row_groups_read), (16, 4));

    // Every ranking key comes from the earlier operation. The first payload
    // must still decode one physical group. Reuse across both phases counts
    // actual delivered field/row pairs and distinct covered regions.
    for (groups, decoded, hits) in [(1, 4, 20), (0, 0, 28)] {
        let output = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(
            json_rows(&output),
            vec![json!({"n":15,"other":115,"text":"row-15-λ"})]
        );
        let input = output.execution.input.as_ref().unwrap();
        assert_eq!(input.ranked_sources, 1);
        assert_eq!(
            (input.ranked_rank_groups, input.ranked_payload_groups),
            (0, groups)
        );
        assert_eq!(input.columnar_row_groups_read, groups);
        assert_eq!(input.columnar_rows_decoded, decoded);
        assert_eq!(input.columnar_native_coverage_regions, 4);
        assert_eq!(input.columnar_native_coverage_field_rows, hits);
        assert_eq!(input.columnar_files, 1);
        assert_eq!(input.columnar_sources, 1);
        assert_eq!(input.columnar_row_groups_total, 4);
        assert_eq!(
            input.columnar_selected_chunk_bytes_read,
            input.columnar_data_read_bytes
        );
        assert_eq!(input.columnar_data_read_bytes == 0, groups == 0);
        assert!(output.execution.native_io_certificate.is_certified());
    }
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn ranked_demand_distinguishes_overlapping_reads_with_equal_phase_counts() {
    let fixture = ParquetFixture::new();
    for descending in [false, true] {
        let plan = limit(
            sorted(
                fixture.scan(&[], None),
                vec![key("n", descending, NullOrder::Last)],
            ),
            0,
            1,
        );
        let prepared = fixture.prepare(&plan);
        let token = CancellationToken::default();
        // Warm only the first group's sort key using the ordinary source prefix.
        let prefix = prepare_relational_with_schema_in_session(policy(), &prepared.session, |p| {
            let source = LocalColumnarSource::admit(
                &fixture.path(),
                "parquet",
                &p.shared_memory_pool(),
                &p.cancellation_token(),
            )?;
            p.register_local_source(
                DatasetUri::new(fixture.path().display().to_string())?,
                source,
            )?;
            Ok(limit(fixture.scan(&["n"], None), 0, 4))
        })
        .unwrap();
        let first = prefix.collect_jsonl(&token).unwrap();
        assert_eq!(
            first
                .execution
                .input
                .as_ref()
                .unwrap()
                .columnar_rows_decoded,
            4
        );
        drop(first);
        drop(prefix);
        let output = prepared.collect_jsonl(&token).unwrap();
        let input = output.execution.input.as_ref().unwrap();
        assert_eq!(input.ranked_sources, 1);
        assert_eq!(
            (input.ranked_rank_groups, input.ranked_payload_groups),
            (3, 1)
        );
        assert_eq!(
            input.columnar_row_groups_read,
            if descending { 3 } else { 4 }
        );
        assert_eq!(input.columnar_native_coverage_regions, 1);
        assert_eq!(
            input.columnar_native_coverage_field_rows,
            if descending { 4 } else { 8 }
        );
        assert_eq!(input.columnar_rows_decoded, 16);
        assert_eq!(
            input.columnar_selected_chunk_bytes_read,
            input.columnar_data_read_bytes
        );
        assert_eq!(json_rows(&output)[0]["n"], if descending { 15 } else { 0 });
    }
}

#[test]
fn ranked_demand_maps_renamed_repeated_and_hidden_keys_through_direct_projections() {
    let fixture = fixture(0, 397, 7);
    let projected = project(
        project(
            fixture.scan(&[], None),
            &[
                ("key", "k"),
                ("id", "id"),
                ("text", "label"),
                ("text", "again"),
            ],
        ),
        &[
            ("label", "payload"),
            ("k", "__shardloom_source_position"),
            ("again", "repeated"),
            ("id", "row"),
        ],
    );
    let plan = project(
        limit(
            sorted(
                projected,
                vec![key("__shardloom_source_position", false, NullOrder::First)],
            ),
            2,
            5,
        ),
        &[
            ("payload", "payload"),
            ("repeated", "repeated"),
            ("row", "row"),
        ],
    );
    let result = fixture
        .prepare(&plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let mut ids: Vec<i64> = (0..397).collect();
    ids.sort_by_key(|id| key_value(*id));
    let expected = ids
        .into_iter()
        .skip(2)
        .take(5)
        .map(|id| json!({"payload":text_value(id),"repeated":text_value(id),"row":id}))
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&result), expected);
    assert_eq!(result.execution.input.as_ref().unwrap().ranked_sources, 1);
}

#[test]
fn ranked_demand_predicate_metadata_exclusions_preserve_absolute_positions() {
    let fixture = fixture(0, 397, 7);
    let predicate = PredicateExpr::And(vec![
        PredicateExpr::Compare {
            column: ColumnRef::new("id").unwrap(),
            op: ComparisonOp::GtEq,
            value: StatValue::Int64(71),
        },
        PredicateExpr::Compare {
            column: ColumnRef::new("id").unwrap(),
            op: ComparisonOp::Lt,
            value: StatValue::Int64(269),
        },
    ]);
    let plan = limit(
        sorted(
            fixture.scan(&[], Some(predicate)),
            vec![
                key("key", false, NullOrder::Last),
                key("tie", true, NullOrder::Last),
            ],
        ),
        1,
        5,
    );
    let result = fixture
        .prepare(&plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        reference((71..269).collect(), false, NullOrder::Last, 1, 5)
    );
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!((input.ranked_sources, input.ranked_rank_columns), (1, 3));
    assert!(
        input.ranked_rank_groups < 57 && input.ranked_payload_groups < input.ranked_rank_groups
    );
    assert_eq!(input.columnar_row_groups_read, input.ranked_rank_groups);
    {
        use shardloom_core::native_io_decisions::{NativeIoCapability, NativeIoDecisionReason};
        let row = result
            .execution
            .native_io_certificate
            .capability_decisions
            .get(NativeIoCapability::RegionExclusion)
            .unwrap();
        assert_eq!(row.considered, 57 + input.ranked_rank_groups);
        assert_eq!(row.executed, 57 - input.ranked_payload_groups);
        assert_eq!(
            row.declined,
            input.ranked_rank_groups + input.ranked_payload_groups
        );
        assert!(row.has_admission_reason(NativeIoDecisionReason::ExclusionProved));
        assert!(row.has_admission_reason(NativeIoDecisionReason::ValidatedRowSelection));
    }
}

#[test]
fn ranked_demand_directory_positions_ties_and_native_output_survive_source_closure() {
    let first = fixture(0, 197, 7);
    let fixture = fixture(197, 200, 7);
    fs::copy(first.path(), fixture.0.join("a.parquet")).unwrap();
    let scan = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: DatasetUri::new(fixture.0.display().to_string()).unwrap(),
        projection: ProjectionRequest::All,
        predicate: None,
    });
    let plan = limit(
        sorted(
            scan,
            vec![
                key("key", true, NullOrder::First),
                key("tie", true, NullOrder::Last),
            ],
        ),
        3,
        7,
    );
    let prepared = prepare_relational_with_schema(policy(), |preparation| {
        let source = LocalColumnarSource::admit(
            &fixture.0,
            "parquet",
            &preparation.shared_memory_pool(),
            &preparation.cancellation_token(),
        )?;
        preparation
            .register_local_source(DatasetUri::new(fixture.0.display().to_string())?, source)?;
        Ok(plan)
    })
    .unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        reference((0..397).collect(), true, NullOrder::First, 3, 7)
    );
    assert_eq!(result.execution.input.as_ref().unwrap().columnar_files, 2);
    assert_eq!(result.execution.input.as_ref().unwrap().ranked_sources, 1);
    let output = fixture.0.join("selected.vortex");
    prepared
        .write(
            &output,
            crate::local_primitives::VortexLocalPrimitiveRowExportFormat::Vortex,
            false,
        )
        .unwrap();
    let native = prepare_relational(
        &VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: DatasetUri::new(output.display().to_string()).unwrap(),
            projection: ProjectionRequest::All,
            predicate: None,
        }),
        policy(),
    )
    .unwrap();
    assert_eq!(
        native.output_dtype().unwrap(),
        prepared.output_dtype().unwrap()
    );
    assert_eq!(
        json_rows(&native.collect_jsonl(&CancellationToken::default()).unwrap()),
        json_rows(&result)
    );
    drop((prepared, first, fixture));
    assert_eq!(
        json_rows(&result),
        reference((0..397).collect(), true, NullOrder::First, 3, 7)
    );
}

#[test]
fn ranked_demand_declines_single_group_all_keys_and_large_prefix() {
    for (groups, columns, count) in [(397, vec![], 3), (7, vec!["id"], 3), (7, vec![], 397)] {
        let fixture = fixture(0, 397, groups);
        let plan = limit(
            sorted(
                fixture.scan(&columns, None),
                vec![key("id", false, NullOrder::Last)],
            ),
            0,
            count,
        );
        let result = fixture
            .prepare(&plan)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let expected = (0..i64::try_from(count).unwrap())
            .map(|id| {
                if columns.is_empty() {
                    expected(id)
                } else {
                    json!({"id":id})
                }
            })
            .collect::<Vec<_>>();
        assert_eq!(json_rows(&result), expected);
        assert_eq!(result.execution.input.as_ref().unwrap().ranked_sources, 0);
    }
    let fixture = fixture(0, 0, 7);
    let result = fixture
        .prepare(&limit(
            sorted(
                fixture.scan(&[], None),
                vec![key("id", false, NullOrder::Last)],
            ),
            0,
            5,
        ))
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), [] as [Value; 0]);
    assert_eq!(result.execution.input.as_ref().unwrap().ranked_sources, 0);
}

#[test]
fn ranked_demand_validation_observes_rank_first_and_every_decoded_winning_group() {
    for (group, column, count, success) in [
        (56, 3, 1, true),
        (0, 3, 1, false),
        (56, 0, 1, false),
        (0, 3, 0, true),
        (56, 0, 0, false),
    ] {
        let fixture = fixture(0, 397, 7);
        fixture.corrupt_chunk(group, column);
        let plan = limit(
            sorted(
                fixture.scan(&[], None),
                vec![key("id", false, NullOrder::Last)],
            ),
            0,
            count,
        );
        let prepared = fixture.prepare(&plan);
        let initial = prepared.snapshot().memory.reserved_bytes;
        let result = prepared.collect_jsonl(&CancellationToken::default());
        assert_eq!(
            result.is_ok(),
            success,
            "group={group} column={column} count={count}"
        );
        if let Ok(ref output) = result {
            assert_eq!(output.execution.input.as_ref().unwrap().ranked_sources, 1);
            assert_eq!(
                json_rows(output),
                (0..i64::try_from(count).unwrap())
                    .map(expected)
                    .collect::<Vec<_>>()
            );
        } else {
            assert_eq!(prepared.snapshot().completed_executions, 0);
        }
        drop(result);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
    let fixture = fixture(0, 397, 7);
    fixture.corrupt_chunk(0, 3);
    let plan = limit(
        sorted(
            fixture.scan(&[], None),
            vec![VortexRelationalOrderKey {
                column: ColumnRef::new("key").unwrap(),
                descending: false,
                nulls: None,
            }],
        ),
        0,
        1,
    );
    let error = fixture
        .prepare(&plan)
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(
        error
            .to_string()
            .contains("ORDER BY requires explicit NULLS"),
        "{error}"
    );
}

#[test]
fn ranked_demand_validates_unselected_rows_within_winning_groups_but_not_other_groups() {
    for bad_row in [6, 396] {
        let values = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Float64, false),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(0..397)),
                Arc::new(arrow_array::Float64Array::from_iter_values((0..397).map(
                    |row| {
                        if row == bad_row {
                            f64::NAN
                        } else {
                            f64::from(row)
                        }
                    },
                ))),
            ],
        )
        .unwrap();
        let fixture = ParquetFixture::with_properties(
            values.clone(),
            WriterProperties::builder()
                .set_max_row_group_row_count(Some(7))
                .set_dictionary_enabled(false)
                .build(),
        );
        let plan = limit(
            sorted(
                fixture.scan(&[], None),
                vec![key("id", false, NullOrder::Last)],
            ),
            0,
            1,
        );
        let result = fixture
            .prepare(&plan)
            .collect_jsonl(&CancellationToken::default());
        if bad_row == 6 {
            assert!(result.is_err());
        } else {
            let result = result.unwrap();
            assert_eq!(json_rows(&result), vec![json!({"id":0,"value":0.0})]);
            assert_eq!(result.execution.input.as_ref().unwrap().ranked_sources, 1);
        }
        let uri = DatasetUri::new("memory://parquet/ranked-control").unwrap();
        let prepared = prepare_relational_with_schema(policy(), |preparation| {
            preparation.register_arrow_batch_source(
                uri.clone(),
                values.schema(),
                &CancellationToken::default(),
            )?;
            Ok(limit(
                sorted(
                    VortexRelationalPlan::Scan(VortexRelationalScan {
                        source_uri: uri,
                        projection: ProjectionRequest::All,
                        predicate: None,
                    }),
                    vec![key("id", false, NullOrder::Last)],
                ),
                0,
                1,
            ))
        })
        .unwrap();
        let mut values = Some(values);
        let mut provider = || Ok(values.take());
        assert!(
            prepared
                .with_arrow_batch_input(&mut provider)
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
    }
}

fn computed_id(input: VortexRelationalPlan, with_text: bool) -> VortexRelationalPlan {
    let mut expressions = vec![(
        "id".into(),
        Expression::new(
            ExprId::new("computed_id").unwrap(),
            ExpressionKind::Binary {
                left: Box::new(column("id")),
                op: shardloom_core::BinaryOp::Add,
                right: Box::new(Expression::literal(
                    ExprId::new("zero").unwrap(),
                    ScalarValue::Int64(0),
                )),
            },
        ),
    )];
    if with_text {
        expressions.push(("text".into(), column("text")));
    }
    VortexRelationalPlan::Project(Box::new(VortexRelationalProject { input, expressions }))
}

#[test]
fn ranked_demand_admits_computed_keys_but_preserves_ranges_replay_and_spill() {
    use crate::relational_query::VortexRelationalSpillPolicy;
    let fixture = fixture(0, 397, 7);
    let computed = computed_id(fixture.scan(&[], None), true);
    let range = limit(fixture.scan(&["id", "text"], None), 0, 32);
    for (input, active) in [(computed, 1), (range, 0)] {
        let prepared = fixture.prepare(&limit(
            sorted(input, vec![key("id", false, NullOrder::Last)]),
            0,
            1,
        ));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![json!({"id":0,"text":text_value(0)})]
        );
        assert_eq!(
            result.execution.input.as_ref().unwrap().ranked_sources,
            active
        );
    }
    let ordered = limit(
        sorted(
            fixture.scan(&["id", "text"], None),
            vec![key("id", false, NullOrder::Last)],
        ),
        0,
        1,
    );
    let spill = fixture
        .prepare(&ordered)
        .with_spill(VortexRelationalSpillPolicy::new(&fixture.0, 16 << 20, 1 << 20).unwrap())
        .unwrap();
    let result = spill.collect_jsonl(&CancellationToken::default()).unwrap();
    assert_eq!(
        json_rows(&result),
        vec![json!({"id":0,"text":text_value(0)})]
    );
    assert_eq!(result.execution.input.as_ref().unwrap().ranked_sources, 0);
    assert!(
        result
            .execution
            .spill
            .as_ref()
            .unwrap()
            .owned_cleanup_completed
    );
    let repeated =
        VortexRelationalPlan::Set(Box::new(crate::relational_query::VortexRelationalSet {
            left: ordered.clone(),
            right: ordered,
            kind: VortexRelationalSetKind::UnionAll,
        }));
    let result = fixture
        .prepare(&repeated)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        vec![json!({"id":0,"text":text_value(0)}); 2]
    );
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!((input.ranked_sources, input.replay_sources), (0, 1));
}

#[test]
fn ranked_demand_source_positions_cross_decoder_batch_boundaries_exactly() {
    let fixture = fixture(0, 20_003, 9000);
    let prepared = fixture.prepare(&limit(
        sorted(
            fixture.scan(&[], None),
            vec![key("id", false, NullOrder::Last)],
        ),
        0,
        1,
    ));
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    // Only one winner occupies the first 8,192-row decoder batch.
    #[cfg(debug_assertions)]
    assert_eq!(observation.finish().local_selection_capacity_bytes, 0);
    assert_eq!(json_rows(&result), vec![expected(0)]);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(
        (
            input.ranked_sources,
            input.ranked_rank_rows,
            input.ranked_payload_rows
        ),
        (1, 20_003, 9000)
    );
    assert_eq!(
        (input.ranked_rank_groups, input.ranked_payload_groups),
        (3, 1)
    );
    assert_eq!(input.payload_batches, 7); // Five rank batches and two payload batches.
}
