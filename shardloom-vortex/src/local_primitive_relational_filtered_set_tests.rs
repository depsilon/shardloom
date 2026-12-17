//! A later right match must not move the first left representative.
use super::super::aggregate_tests::{aggregate, measure};
use super::*;
use crate::relational_query::VortexRelationalPlan as Plan;
use serde_json::{Value, json};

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
        _ => unreachable!(),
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

fn parquet() -> ParquetFixture {
    let values = RecordBatch::try_new(
        Arc::new(Schema::new(
            ["k", "v", "s", "unused"]
                .map(|name| Field::new(name, DataType::Int64, true))
                .to_vec(),
        )),
        [K, V, S, V]
            .map(|values| Arc::new(Int64Array::from(values.to_vec())) as arrow_array::ArrayRef)
            .into(),
    )
    .unwrap();
    ParquetFixture::with_batch_rows(values, EnabledStatistics::Chunk, 2)
}

fn filtered(input: Plan, cutoff: i64) -> Plan {
    Plan::Filter(Box::new(VortexRelationalFilter {
        input,
        predicate: Expression::new(
            ExprId::new("less").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("s")),
                op: ComparisonOp::Lt,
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
    for kind in [SetKind::Intersect, SetKind::Except] {
        let prepared = prepare_relational(&plan(fixture.scan(), kind), policy()).unwrap();
        check_single(&prepared, kind, false);
    }
}

#[test]
fn filtered_set_proves_one_held_parquet_read_before_recording_replay() {
    let fixture = parquet();
    for kind in [SetKind::Intersect, SetKind::Except] {
        let query = plan(fixture.scan(&[], None), kind).compact_streaming();
        let prepared = fixture.prepare(&query);
        check_single(&prepared, kind, true);
    }
}

#[test]
fn filtered_set_except_preserves_text_and_predicate_only_parquet_columns() {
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
    let query = grouped(pair(a.scan(), filtered(b.scan(), 3), SetKind::Intersect));
    let prepared = prepare_relational(&query, policy()).unwrap();
    let rows = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&rows), expected(SetKind::Intersect));
    assert_eq!(rows.execution.prepared_file_sources, 2);
    assert_eq!(rows.execution.scan_rows_delivered, 14);
    drop(rows);
    let same = prepare_relational(&plan(a.scan(), SetKind::Except), policy()).unwrap();
    a.replace();
    assert!(same.collect_jsonl(&CancellationToken::default()).is_err());
    assert_eq!(same.snapshot().completed_executions, 0);
}

#[test]
fn filtered_set_keeps_streaming_and_union_replay_and_checks_renamed_columns() {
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
        plan(scan.clone(), SetKind::UnionAll),
        plan(scan.clone(), SetKind::UnionDistinct),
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
        for kind in [SetKind::Intersect, SetKind::Except] {
            let query = grouped(pair(fixture.scan(), filtered(fixture.scan(), cutoff), kind));
            let rows = prepare_relational(&query, policy())
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let count = match (cutoff, kind) {
                (i64::MIN, SetKind::Intersect) => 0,
                (i64::MIN, SetKind::Except) => 6,
                (_, SetKind::Intersect) => 5,
                (_, SetKind::Except) => 1,
                _ => unreachable!(),
            };
            let got = json_rows(&rows);
            assert_eq!(got.len(), count);
            assert_eq!(got.iter().any(|row| row["k"] == 4), kind == SetKind::Except);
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
    let uri = DatasetUri::new("memory://filtered-set").unwrap();
    let prepared = prepare_relational_with_schema(policy(), |binding| {
        binding.register_batch_source(uri.clone(), |session| batch(session, 0..0))?;
        Ok(plan(
            Plan::Scan(VortexRelationalScan {
                source_uri: uri,
                projection: ProjectionRequest::All,
                predicate: None,
            }),
            SetKind::Intersect,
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
            assert_eq!(json_rows(&result), expected(SetKind::Intersect));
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
