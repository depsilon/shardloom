//! A later right match must not move the first left representative.
use super::super::aggregate_tests::{aggregate, measure};
use super::*;
use crate::relational_query::VortexRelationalPlan as Plan;
use serde_json::{Value, json};

#[path = "local_primitive_relational_filtered_set_spill_tests.rs"]
mod spill;

const K: [Option<i64>; 10] = [
    Some(9),
    Some(2),
    None,
    Some(4),
    Some(9),
    None,
    Some(2),
    Some(1),
    Some(7),
    None,
];
const V: [Option<i64>; 10] = [
    Some(1),
    Some(2),
    Some(3),
    None,
    Some(1),
    Some(3),
    Some(2),
    None,
    Some(1),
    Some(3),
];
const S: [Option<i64>; 10] = [
    None,
    Some(1),
    Some(7),
    None,
    Some(0),
    Some(2),
    Some(9),
    Some(4),
    Some(8),
    Some(1),
];

fn expected(kind: SetKind) -> Vec<Value> {
    match kind {
        SetKind::Intersect => vec![
            json!({"k":9, "v":1, "n":1}),
            json!({"k":2, "v":2, "n":1}),
            json!({"k":null, "v":3, "n":1}),
        ],
        SetKind::Except => vec![
            json!({"k":4, "v":null, "n":1}),
            json!({"k":1, "v":null, "n":1}),
            json!({"k":7, "v":1, "n":1}),
        ],
        SetKind::UnionAll | SetKind::UnionDistinct => {
            // The right branch includes offsets 1, 4, 5 and 9. A NULL in
            // the predicate column contributes only its left occurrence.
            let [a, b, c] = if kind == SetKind::UnionAll {
                [3, 3, 5]
            } else {
                [1, 1, 1]
            };
            vec![
                json!({"k":9, "v":1, "n":a}),
                json!({"k":2, "v":2, "n":b}),
                json!({"k":null, "v":3, "n":c}),
                json!({"k":4, "v":null, "n":1}),
                json!({"k":1, "v":null, "n":1}),
                json!({"k":7, "v":1, "n":1}),
            ]
        }
    }
}

fn stored() -> Fixture {
    Fixture::new(
        StructArray::new(
            FieldNames::from(["k", "v", "s"]),
            [K, V, S].map(|values| PrimitiveArray::from_option_iter(values).into_array()),
            K.len(),
            Validity::NonNullable,
        )
        .into_array(),
        2,
    )
}

fn columns() -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(
            ["k", "v", "s", "unused"]
                .map(|name| Field::new(name, DataType::Int64, true))
                .to_vec(),
        )),
        [K, V, S, V]
            .map(|values| Arc::new(Int64Array::from(values.to_vec())) as arrow_array::ArrayRef)
            .into(),
    )
    .unwrap()
}

fn parquet() -> ParquetFixture {
    ParquetFixture::with_batch_rows(columns(), EnabledStatistics::Chunk, 2)
}

fn filtered(input: Plan, cutoff: i64) -> Plan {
    comparing(input, ComparisonOp::Lt, cutoff)
}

fn at_least(input: Plan, cutoff: i64) -> Plan {
    comparing(input, ComparisonOp::GtEq, cutoff)
}

fn comparing(input: Plan, op: ComparisonOp, cutoff: i64) -> Plan {
    Plan::Filter(Box::new(VortexRelationalFilter {
        input,
        predicate: Expression::new(
            ExprId::new("less").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("s")),
                op,
                right: Box::new(Expression::literal(
                    ExprId::new("cutoff").unwrap(),
                    ScalarValue::Int64(cutoff),
                )),
            },
        ),
    }))
}

fn pair(left: Plan, right: Plan, kind: SetKind) -> Plan {
    let keys = &[("k", "k"), ("v", "v")];
    Plan::Set(Box::new(VortexRelationalSet {
        left: project(left, keys),
        right: project(right, keys),
        kind,
    }))
}

fn count_branches(left: Plan, right: Plan, kind: SetKind, argument: Option<&str>) -> Plan {
    let key = &[("k", "k")];
    let input = Plan::Set(Box::new(VortexRelationalSet {
        left: project(left, key),
        right: project(right, key),
        kind,
    }));
    aggregate(input, &[], vec![measure("count", argument, "n")])
}

#[test]
fn filtered_set_count_both_sides_by_value_including_one_null_class() {
    // s < 3 yields [2,9,NULL,NULL], s >= 4 yields [NULL,2,1,7].
    // No row matches both predicates, but two keys occur in both sets.
    let file = stored();
    let batches = parquet();
    for (kind, all, valid) in [
        (SetKind::Intersect, 2, 1),
        (SetKind::Except, 1, 1),
        (SetKind::UnionDistinct, 5, 4),
        (SetKind::UnionAll, 8, 5),
    ] {
        for (arg, expected) in [(None, all), (Some("k"), valid)] {
            let query = |scan: Plan| {
                count_branches(filtered(scan.clone(), 3), at_least(scan, 4), kind, arg)
                    .compact_streaming()
            };
            let local = batches.prepare(&query(batches.scan(&[], None)));
            let stored = prepare_relational(&query(file.scan()), policy()).unwrap();
            for prepared in [&local, &stored] {
                let cancelled = CancellationToken::default();
                cancelled.cancel();
                assert!(prepared.collect_jsonl(&cancelled).is_err());
                for _ in 0..2 {
                    let result = prepared
                        .collect_jsonl(&CancellationToken::default())
                        .unwrap();
                    assert_eq!(
                        json_rows(&result),
                        [json!({"n":expected})],
                        "{kind:?} {arg:?}"
                    );
                    assert!(result.execution.native_io_certificate.is_certified());
                    if let Some(report) = &result.execution.input {
                        assert_eq!(report.replay_passes, 0);
                        assert_eq!(report.replay_rows_detached, 0);
                        assert!(report.end_of_input_observed);
                    }
                    assert_eq!(result.execution.scan_rows_delivered, K.len() as u64);
                }
            }
        }
    }
}

#[test]
fn filtered_set_count_both_sides_merges_ranges_and_declines_unfunded_state() {
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};
    let files = indexed::Indexed::new();
    let make = |s: i64, offset: i64| {
        let n = 16_384_usize;
        let keys = (0..n).map(|i| (i % 79 != 0).then_some(i64::try_from(i).unwrap() + offset));
        let values = [
            Int64Array::from_iter(keys),
            Int64Array::from(vec![s; n]),
            Int64Array::from(vec![s; n]),
            Int64Array::from(vec![s; n]),
        ];
        RecordBatch::try_new(
            columns().schema(),
            values.map(|a| Arc::new(a) as arrow_array::ArrayRef).into(),
        )
        .unwrap()
    };
    files.write("input.arrow", &[make(0, 0), make(1, 8192)], None);
    let expected = 1
        + (8192..16384)
            .filter(|i| i % 79 != 0 && (i - 8192) % 79 != 0)
            .count();
    for (lanes, mib, replay) in [(1, 64_u64, false), (2, 64, false), (2, 10, true)] {
        let budget = VortexLocalPrimitiveExecutionPolicy::from_resources(
            ExecutionResources::from_bytes(
                mib << 20,
                lanes,
                ExecutionResourceOrigin::ExecutionCall,
            )
            .unwrap(),
        )
        .unwrap();
        let query = files.with_policy(budget, |scan| {
            count_branches(
                filtered(scan.clone(), 1),
                at_least(scan, 1),
                SetKind::Intersect,
                None,
            )
        });
        let reserved = query.snapshot().memory.reserved_bytes;
        for _ in 0..2 {
            let result = query.collect_jsonl(&CancellationToken::default()).unwrap();
            assert_eq!(json_rows(&result), [json!({"n":expected})]);
            let report = result.execution.input.as_ref().unwrap();
            assert_eq!(report.replay_passes, u64::from(replay));
            assert_eq!(report.replay_rows, if replay { 32768 } else { 0 });
            if !replay {
                assert_eq!(result.execution.operator_workers, lanes as u64);
            }
            drop(result);
            assert_eq!(query.snapshot().memory.reserved_bytes, reserved);
        }
    }
}

#[test]
fn filtered_set_count_both_sides_preserves_empty_overlap_and_refuses_other_columns() {
    let fixture = parquet();
    let source = fixture.scan(&[], None);
    for (lo, hi, intersect, except, union, all) in [
        (i64::MIN, i64::MAX, 0, 0, 0, 0),
        (3, i64::MAX, 0, 3, 3, 4),
        (i64::MIN, 4, 0, 0, 4, 4),
        (8, 2, 3, 1, 5, 11),
        (i64::MAX, i64::MIN, 5, 0, 5, 16),
    ] {
        for (kind, expected) in [
            (SetKind::Intersect, intersect),
            (SetKind::Except, except),
            (SetKind::UnionDistinct, union),
            (SetKind::UnionAll, all),
        ] {
            let plan = count_branches(
                filtered(source.clone(), lo),
                at_least(source.clone(), hi),
                kind,
                None,
            );
            let result = fixture
                .prepare(&plan)
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [json!({"n":expected})],
                "{kind:?} {lo} {hi}"
            );
            let report = result.execution.input.unwrap();
            assert_eq!(report.replay_rows, 0, "{kind:?} {lo} {hi}");
            assert_eq!(report.replay_passes, 0, "{kind:?} {lo} {hi}");
            if all == 0 {
                assert_eq!(report.columnar_rows_decoded, 0);
                assert_eq!(report.columnar_row_groups_read, 0);
            }
        }
    }
    // Rename v to k on the right. The labels agree, the keys do not.
    let other = project(at_least(source.clone(), 4), &[("v", "k")]);
    let plan = count_branches(filtered(source, 3), other, SetKind::Intersect, None);
    let result = fixture
        .prepare(&plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), [json!({"n":2})]);
    assert_eq!(result.execution.input.unwrap().replay_passes, 1);
}

fn grouped(input: Plan) -> Plan {
    aggregate(input, &["k", "v"], vec![measure("count", None, "n")])
}

fn plan(scan: Plan, kind: SetKind) -> Plan {
    grouped(pair(scan.clone(), filtered(scan, 3), kind))
}

fn check_single(prepared: &PreparedVortexRelational, kind: SetKind, local: bool) {
    let initial = prepared
        .session
        .snapshot()
        .reserved_without_source_segment_cache();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(prepared.collect_jsonl(&cancelled).is_err());
    for _ in 0..2 {
        let rows = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&rows), expected(kind));
        let execution = &rows.execution;
        assert!(execution.native_io_certificate.is_certified());
        assert!(
            !execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        assert_eq!(execution.scan_rows_delivered, K.len() as u64);
        if local {
            let report = execution.input.as_ref().unwrap();
            assert_eq!(report.columnar_projected_columns, 3);
            assert_eq!(report.columnar_available_columns, 4);
            assert_eq!(report.replay_sources, 0);
            assert_eq!(report.replay_rows_detached, 0);
            assert_eq!(report.replay_passes, 0);
            assert!(report.end_of_input_observed);
        }
        drop(rows);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(
            prepared
                .session
                .snapshot()
                .reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn filtered_set_preserves_earliest_left_keys_in_stored_nullable_pages() {
    let fixture = stored();
    for kind in [
        SetKind::Intersect,
        SetKind::Except,
        SetKind::UnionDistinct,
        SetKind::UnionAll,
    ] {
        let prepared = prepare_relational(&plan(fixture.scan(), kind), policy()).unwrap();
        check_single(&prepared, kind, false);
    }
}

#[test]
fn filtered_set_proves_one_held_parquet_read_before_recording_replay() {
    let fixture = parquet();
    for kind in [
        SetKind::Intersect,
        SetKind::Except,
        SetKind::UnionDistinct,
        SetKind::UnionAll,
    ] {
        let query = plan(fixture.scan(&[], None), kind).compact_streaming();
        let prepared = fixture.prepare(&query);
        check_single(&prepared, kind, true);
    }
}

#[test]
fn filtered_set_holds_ipc_batch_coordinates_and_counts_header_reads_once() {
    let files = indexed::Indexed::new();
    let data = columns();
    let first = files.write("first.arrow", &[data.slice(0, 2), data.slice(2, 3)], None);
    let last = files.write("second.arrow", &[data.slice(5, 5)], None);
    let token = CancellationToken::default();
    let serial = files.prepare(|scan| scan);
    let reference = serial.collect_jsonl(&token).unwrap();
    let baseline = reference.execution.input.as_ref().unwrap();
    for kind in [
        SetKind::Intersect,
        SetKind::Except,
        SetKind::UnionDistinct,
        SetKind::UnionAll,
    ] {
        let prepared = files.prepare(|scan| plan(scan, kind));
        check_single(&prepared, kind, true);
        let result = prepared.collect_jsonl(&token).unwrap();
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(
            report.columnar_metadata_read_bytes,
            baseline.columnar_metadata_read_bytes + first + last
        );
        assert_eq!(report.columnar_rows_decoded, 10);
        assert_eq!(report.columnar_row_groups_total, 3);
        assert_eq!(report.columnar_row_groups_read, 3);
    }
    let prepared = files.prepare(|scan| plan(scan, SetKind::UnionAll));
    fs::rename(files.0.join("first.arrow"), files.0.join("old.arrow")).unwrap();
    files.write("first.arrow", &[data], None);
    assert!(prepared.collect_jsonl(&token).is_err());
    assert_eq!(prepared.snapshot().completed_executions, 0);
}

#[test]
fn filtered_set_reuses_large_ipc_directories_across_lanes_and_memory_refusal() {
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};
    let files = indexed::Indexed::new();
    let arrays = [K, V, S, V].map(|values| {
        Arc::new(Int64Array::from_iter(
            values.into_iter().cycle().take(10_000),
        )) as arrow_array::ArrayRef
    });
    let data = RecordBatch::try_new(columns().schema(), arrays.into()).unwrap();
    let headers = files.write("held.arrow", &[data.clone(), data], None);
    let token = CancellationToken::default();
    let policy = |lanes, mib: u64| {
        VortexLocalPrimitiveExecutionPolicy::from_resources(
            ExecutionResources::from_bytes(
                mib << 20,
                lanes,
                ExecutionResourceOrigin::ExecutionCall,
            )
            .unwrap(),
        )
        .unwrap()
    };
    let serial = files.with_policy(policy(1, 64), |scan| scan);
    let baseline = serial
        .for_each_batch(&token, |_, _| Ok(()))
        .unwrap()
        .input
        .unwrap();
    let mut want = expected(SetKind::UnionAll);
    for row in &mut want {
        row["n"] = json!(row["n"].as_i64().unwrap() * 2000);
    }
    for (lanes, mib, replay) in [(1, 64, false), (2, 64, false), (2, 8, true)] {
        let query = files.with_policy(policy(lanes, mib), |scan| plan(scan, SetKind::UnionAll));
        let reserved = query.snapshot().memory.reserved_bytes;
        for _ in 0..2 {
            let result = query.collect_jsonl(&token).unwrap();
            assert_eq!(json_rows(&result), want);
            let report = result.execution.input.as_ref().unwrap();
            assert_eq!(
                report.columnar_metadata_read_bytes,
                baseline.columnar_metadata_read_bytes + headers
            );
            assert_eq!(report.columnar_rows_decoded, 20_000);
            assert_eq!(report.columnar_row_groups_read, 2);
            assert_eq!(report.columnar_projected_columns, 3);
            assert_eq!(report.replay_passes, u64::from(replay));
            // Refusing the fused grouping under a smaller grant still
            // leaves room to record the one ordered read of both messages.
            let parallel = if lanes == 2 { 2 } else { 0 };
            assert_eq!(report.parallel_range_workers, parallel);
            assert_eq!(report.parallel_range_tasks, parallel);
            assert_eq!(report.replay_rows, if replay { 20_000 } else { 0 });
            assert_eq!(
                result.execution.scan_rows_delivered,
                if replay { 28_000 } else { 20_000 }
            );
            assert!(result.execution.native_io_certificate.is_certified());
            drop(result);
            assert_eq!(query.snapshot().memory.reserved_bytes, reserved);
        }
    }
}

#[test]
fn filtered_set_accepts_a_single_indexed_batch_but_declines_unfunded_coordinates() {
    let files = indexed::Indexed::new();
    let token = CancellationToken::default();
    files.write("single.arrow", &[columns()], None);
    let query = files.prepare(|scan| plan(scan, SetKind::UnionDistinct));
    check_single(&query, SetKind::UnionDistinct, true);
    let mut ordinary = files.prepare(|scan| scan);
    let pool = ordinary.session.shared_memory_pool();
    let snapshot = pool.snapshot();
    let lease = pool
        .reserve(snapshot.limit_bytes - snapshot.reserved_bytes)
        .unwrap();
    let source = ordinary.batch_sources[0].local.as_mut().unwrap();
    assert_eq!(
        source
            .hold_complete_extent(&ordinary.session, &token)
            .unwrap(),
        None
    );
    assert_eq!(source.row_group_count(), 0);
    drop(lease);
    assert_eq!(
        source
            .hold_complete_extent(&ordinary.session, &token)
            .unwrap(),
        Some(10)
    );
    assert_eq!(source.row_group_count(), 1);
    let before = pool.snapshot().reserved_bytes;
    assert_eq!(
        source
            .hold_complete_extent(&ordinary.session, &token)
            .unwrap(),
        Some(10)
    );
    assert_eq!(pool.snapshot().reserved_bytes, before);
}

#[test]
fn filtered_set_preserves_replay_for_unindexed_ipc_stream() {
    let files = indexed::Indexed::new();
    let data = columns();
    let file = fs::File::create(files.0.join("stream.arrow")).unwrap();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(file, &data.schema()).unwrap();
    writer.write(&data).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let query = files.prepare(|scan| plan(scan, SetKind::UnionAll));
    let result = query.collect_jsonl(&CancellationToken::default()).unwrap();
    assert_eq!(json_rows(&result), expected(SetKind::UnionAll));
    assert_eq!(result.execution.scan_rows_delivered, 14);
    assert_eq!(result.execution.input.as_ref().unwrap().replay_passes, 1);
}

#[test]
fn filtered_set_counts_only_non_null_values_on_both_sides_of_union_all() {
    let fixture = parquet();
    let scan = fixture.scan(&[], None);
    let query = aggregate(
        pair(scan.clone(), filtered(scan, 9), SetKind::UnionAll),
        &["k"],
        vec![measure("count", Some("v"), "rows")],
    )
    .compact_streaming();
    let result = fixture
        .prepare(&query)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    // The right side contributes a row for k=1 with v=NULL, and
    // never sees k=4. Both groups must still be published with count 0.
    assert_eq!(
        json_rows(&result),
        [
            json!({"k":9, "rows":3}),
            json!({"k":2, "rows":3}),
            json!({"k":null, "rows":6}),
            json!({"k":4, "rows":0}),
            json!({"k":1, "rows":0}),
            json!({"k":7, "rows":2}),
        ]
    );
    assert_eq!(result.execution.scan_rows_delivered, 10);
    let report = result.execution.input.unwrap();
    assert_eq!(report.columnar_projected_columns, 3);
    assert_eq!(report.replay_passes, 0);
    assert_eq!(report.replay_rows_detached, 0);
}

#[test]
fn filtered_set_keeps_union_all_replay_when_values_or_branch_order_matter() {
    let fixture = parquet();
    let scan = fixture.scan(&[], None);
    let subset = filtered(scan.clone(), 3);
    let union = pair(scan.clone(), subset.clone(), SetKind::UnionAll);
    let collect = |input: &Plan| {
        let result = fixture
            .prepare(input)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(result.execution.input.as_ref().unwrap().replay_passes, 1);
        json_rows(&result)
    };
    let direct: Vec<_> = (0..K.len())
        .chain([1, 4, 5, 9])
        .map(|i| json!({"k":K[i], "v":V[i]}))
        .collect();
    assert_eq!(collect(&union), direct);
    let sum = aggregate(union, &["k"], vec![measure("sum", Some("v"), "total")]);
    let values = collect(&sum);
    assert_eq!(
        values,
        [
            json!({"k":9, "total":3.0}),
            json!({"k":2, "total":6.0}),
            json!({"k":null, "total":15.0}),
            json!({"k":4, "total":null}),
            json!({"k":1, "total":null}),
            json!({"k":7, "total":1.0}),
        ]
    );
    let reversed = grouped(pair(subset, scan, SetKind::UnionAll));
    let mut expected = expected(SetKind::UnionAll);
    expected.swap(0, 1);
    assert_eq!(collect(&reversed), expected);
}

#[test]
fn filtered_set_preserves_text_and_predicate_only_parquet_columns() {
    let prefix = "repeat-a-long-shared-prefix-β";
    let text = [
        Some(prefix),
        Some(""),
        None,
        Some("a\0b"),
        Some(prefix),
        None,
        Some(""),
        Some("a\0c"),
        Some("repeat-a-long-shared-prefix-γ"),
        None,
    ];
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Utf8, true),
            Field::new("v", DataType::Int64, true),
            Field::new("s", DataType::Int64, true),
            Field::new("unused", DataType::Int64, true),
        ])),
        vec![
            Arc::new(StringArray::from(text.to_vec())),
            Arc::new(Int64Array::from(V.to_vec())),
            Arc::new(Int64Array::from(S.to_vec())),
            Arc::new(Int64Array::from(V.to_vec())),
        ],
    )
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 2);
    let query = plan(fixture.scan(&[], None), SetKind::Except).compact_streaming();
    let result = fixture
        .prepare(&query)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [
            json!({"k":"a\0b","v":null,"n":1}),
            json!({"k":"a\0c","v":null,"n":1}),
            json!({"k":"repeat-a-long-shared-prefix-γ","v":1,"n":1}),
        ]
    );
    assert_eq!(result.execution.scan_rows_delivered, K.len() as u64);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(input.columnar_projected_columns, 3);
    assert_eq!(input.replay_sources, 0);
    assert_eq!(input.replay_rows_detached, 0);

    let scan = fixture.scan(&[], None);
    let query = aggregate(
        pair(scan.clone(), filtered(scan, 9), SetKind::UnionAll),
        &["k"],
        vec![measure("count", Some("v"), "rows")],
    )
    .compact_streaming();
    let result = fixture
        .prepare(&query)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [
            json!({"k":prefix,"rows":3}),
            json!({"k":"","rows":3}),
            json!({"k":null,"rows":6}),
            json!({"k":"a\0b","rows":0}),
            json!({"k":"a\0c","rows":0}),
            json!({"k":"repeat-a-long-shared-prefix-γ","rows":2}),
        ]
    );
    assert_eq!(result.execution.scan_rows_delivered, 10);
    assert_eq!(result.execution.input.unwrap().replay_rows_detached, 0);
}

#[test]
fn filtered_set_except_distinguishes_binary_nulls_and_declines_variable_intersection() {
    use vortex::array::arrays::VarBinArray;
    let bytes: [Option<&[u8]>; 10] = [
        Some(b"\xff"),
        Some(b""),
        None,
        Some(b"\x00"),
        Some(b"\xff"),
        None,
        Some(b""),
        None,
        Some(b"\xff\x00"),
        None,
    ];
    let fixture = Fixture::new(
        StructArray::new(
            FieldNames::from(["k", "v", "s"]),
            vec![
                VarBinArray::from(bytes.to_vec()).into_array(),
                PrimitiveArray::from_option_iter(V).into_array(),
                PrimitiveArray::from_option_iter(S).into_array(),
            ],
            K.len(),
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    let collect = |kind| {
        prepare_relational(&plan(fixture.scan(), kind), policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap()
    };
    let result = collect(SetKind::Except);
    assert_eq!(
        json_rows(&result),
        [
            json!({"k":"00","v":null,"n":1}),
            json!({"k":null,"v":null,"n":1}),
            json!({"k":"ff00","v":1,"n":1}),
        ]
    );
    assert_eq!(result.execution.scan_rows_delivered, K.len() as u64);
    let result = collect(SetKind::Intersect);
    assert_eq!(
        json_rows(&result),
        [
            json!({"k":"ff","v":1,"n":1}),
            json!({"k":"","v":2,"n":1}),
            json!({"k":null,"v":3,"n":1}),
        ]
    );
    assert_eq!(result.execution.scan_rows_delivered, 14);
}

#[test]
fn filtered_set_refuses_changed_generation_and_different_sources() {
    let a = stored();
    let b = stored();
    for kind in [
        SetKind::Intersect,
        SetKind::UnionAll,
        SetKind::UnionDistinct,
    ] {
        let query = grouped(pair(a.scan(), filtered(b.scan(), 3), kind));
        let prepared = prepare_relational(&query, policy()).unwrap();
        let rows = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&rows), expected(kind));
        assert_eq!(rows.execution.prepared_file_sources, 2);
        assert_eq!(rows.execution.scan_rows_delivered, 14);
    }
    let same = prepare_relational(&plan(a.scan(), SetKind::Except), policy()).unwrap();
    a.replace();
    assert!(same.collect_jsonl(&CancellationToken::default()).is_err());
    assert_eq!(same.snapshot().completed_executions, 0);
}

#[test]
fn filtered_set_keeps_streaming_replay_and_checks_renamed_columns() {
    let fixture = parquet();
    let scan = fixture.scan(&[], None);
    let left = pair(scan.clone(), filtered(scan.clone(), 3), SetKind::Intersect);
    let swapped = project(filtered(scan.clone(), 3), &[("v", "k"), ("k", "v")]);
    let changed = grouped(pair(scan.clone(), swapped, SetKind::Intersect));
    let changed_rows = fixture
        .prepare(&changed)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&changed_rows), [json!({"k":2,"v":2,"n":1})]);
    assert_eq!(changed_rows.execution.input.unwrap().replay_passes, 1);
    for query in [
        left,
        pair(scan.clone(), filtered(scan.clone(), 3), SetKind::UnionAll),
        pair(
            scan.clone(),
            filtered(scan.clone(), 3),
            SetKind::UnionDistinct,
        ),
    ] {
        let rows = fixture
            .prepare(&query)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let input = rows.execution.input.unwrap();
        assert_eq!(input.replay_passes, 1);
        assert_eq!(input.replay_rows_detached, 10);
        assert!(input.end_of_input_observed);
    }
}

#[test]
fn filtered_set_preserves_null_unknown_and_empty_or_universal_subsets() {
    let fixture = stored();
    for cutoff in [i64::MIN, i64::MAX] {
        for kind in [
            SetKind::Intersect,
            SetKind::Except,
            SetKind::UnionAll,
            SetKind::UnionDistinct,
        ] {
            let query = grouped(pair(fixture.scan(), filtered(fixture.scan(), cutoff), kind));
            let rows = prepare_relational(&query, policy())
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let count = match (cutoff, kind) {
                (i64::MIN, SetKind::Intersect) => 0,
                (i64::MIN, SetKind::Except) | (_, SetKind::UnionAll | SetKind::UnionDistinct) => 6,
                (_, SetKind::Intersect) => 5,
                (_, SetKind::Except) => 1,
            };
            let got = json_rows(&rows);
            assert_eq!(got.len(), count);
            assert_eq!(
                got.iter().any(|row| row["k"] == 4),
                kind != SetKind::Intersect
            );
            if matches!(kind, SetKind::UnionAll | SetKind::UnionDistinct) {
                let expected = match (kind, cutoff) {
                    (SetKind::UnionDistinct, _) => vec![1; 6],
                    (_, i64::MIN) => vec![2, 2, 3, 1, 1, 1],
                    _ => vec![3, 4, 6, 1, 2, 2],
                };
                assert_eq!(
                    got.iter()
                        .map(|row| row["n"].as_u64().unwrap())
                        .collect::<Vec<_>>(),
                    expected
                );
            }
            assert_eq!(rows.execution.scan_rows_delivered, 10);
        }
    }
}

fn batch(
    session: &ResidentVortexSession,
    range: std::ops::Range<usize>,
) -> Result<ResidentMemorySource> {
    use crate::resident_memory_source::{MemoryColumn, MemoryColumnValues};
    ResidentMemorySource::from_batch_columns(
        session,
        &[
            MemoryColumn {
                name: "k",
                values: MemoryColumnValues::Int64(&K[range.clone()]),
            },
            MemoryColumn {
                name: "v",
                values: MemoryColumnValues::Int64(&V[range.clone()]),
            },
            MemoryColumn {
                name: "s",
                values: MemoryColumnValues::Int64(&S[range]),
            },
        ],
    )
}

#[test]
fn filtered_set_keeps_one_shot_replay_and_terminal_errors() {
    for kind in [
        SetKind::Intersect,
        SetKind::Except,
        SetKind::UnionAll,
        SetKind::UnionDistinct,
    ] {
        check_one_shot_replay(kind);
    }
}

fn check_one_shot_replay(kind: SetKind) {
    let uri = DatasetUri::new("memory://filtered-set").unwrap();
    let prepared = prepare_relational_with_schema(policy(), |binding| {
        binding.register_batch_source(uri.clone(), |session| batch(session, 0..0))?;
        Ok(plan(
            Plan::Scan(VortexRelationalScan {
                source_uri: uri,
                projection: ProjectionRequest::All,
                predicate: None,
            }),
            kind,
        ))
    })
    .unwrap();
    let initial = prepared.snapshot().memory.reserved_bytes;
    for fail in [true, false] {
        let mut next = 0;
        let mut provider = |session: &ResidentVortexSession| {
            let start = next;
            next += 2;
            if start == K.len() {
                if fail {
                    return Err(failed("terminal filtered set error"));
                }
                return Ok(None);
            }
            batch(session, start..next).map(Some)
        };
        let output = prepared
            .with_batch_input(&mut provider)
            .unwrap()
            .collect_jsonl(&CancellationToken::default());
        assert_eq!(next, 12);
        if fail {
            assert!(output.is_err_and(|e| e.to_string().contains("terminal filtered set error")));
            assert_eq!(prepared.snapshot().completed_executions, 0);
        } else {
            let result = output.unwrap();
            assert_eq!(json_rows(&result), expected(kind));
            let report = result.execution.input.as_ref().unwrap();
            assert!(report.end_of_input_observed);
            assert_eq!(report.replay_rows_detached, 10);
            assert_eq!(report.replay_passes, 1);
            assert_eq!(report.replay_rows, 10);
        }
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}
