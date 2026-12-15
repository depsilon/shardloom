use super::*;
use crate::VortexAggregateExpression;
use vortex::array::{ArrayRef, arrays::VarBinViewArray};

fn write_columns(fixture: &Fixture, names: &[&str], columns: Vec<ArrayRef>, rows: usize) {
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let array = StructArray::try_new(
        FieldNames::from(names.to_vec()),
        columns,
        rows,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let mut output = std::fs::File::create(fixture.path()).unwrap();
    let mut writer = session
        .write_options()
        .blocking(&runtime)
        .writer(&mut output, array.dtype().clone());
    // Multiple chunks make retained preparation cross the ordinary scan boundary.
    for start in (0..rows).step_by(2) {
        writer
            .push(array.slice(start..(start + 2).min(rows)).unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
}

fn assert_repeated(request: &VortexQueryPrimitiveRequest, expected: &serde_json::Value) {
    let expected_rows = match expected {
        serde_json::Value::Array(rows) => rows.clone(),
        serde_json::Value::Object(_) => vec![expected.clone()],
        _ => panic!("aggregate expectations require grouped rows or one scalar row"),
    };
    for parallelism in [1, 4] {
        let policy =
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap();
        let ordinary =
            crate::local_primitives::execute_vortex_local_primitive_with_policy(request, policy)
                .unwrap();
        assert_eq!(payload(&ordinary)["values"], *expected);
        let prepared = prepare_aggregate(request, policy).unwrap();
        let owner = prepared.session.clone();
        assert_eq!(owner.snapshot().completed_executions, 0);
        for execution in 1..=3 {
            let result = prepared.execute().unwrap();
            certified(&result, execution);
            assert_eq!(payload(&result.report)["values"], *expected);
        }
        for execution in 4..=6 {
            let collected = prepared
                .collect_jsonl(&shardloom_exec::compute_pool::CancellationToken::default())
                .unwrap();
            certified(&collected.execution, execution);
            let actual: Vec<serde_json::Value> = collected
                .result_jsonl
                .value()
                .lines()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
            assert_eq!(actual, expected_rows);
            assert_eq!(
                collected
                    .execution
                    .native_io_certificate
                    .sink_requirement_report
                    .target_format,
                "bounded_json_rows"
            );
            let certificate = &collected.execution.native_io_certificate;
            assert!(!certificate.sink_requirement_report.accepts_encoded);
            assert!(certificate.sink_requirement_report.requires_rows);
            assert!(!certificate.sink_requirement_report.supports_streaming);
            assert_eq!(certificate.adapter_fidelity_report.sink_kind, "json");
            assert!(!certificate.adapter_fidelity_report.metadata_preserved);
            assert!(!certificate.adapter_fidelity_report.statistics_preserved);
            assert!(
                !certificate
                    .adapter_fidelity_report
                    .encoded_representation_preserved
            );
            assert!(certificate.adapter_fidelity_report.materialization_required);
            let boundary = certificate.materialization_boundaries.last().unwrap();
            assert_eq!(boundary.boundary_id, "resident_collect_json_sink");
            assert_eq!(boundary.rows_materialized, expected_rows.len() as u64);
            assert!(
                owner.snapshot().memory.reserved_bytes
                    >= collected.result_jsonl.value().capacity() as u64
            );
        }
        drop(prepared);
        assert_eq!(owner.snapshot().memory.reserved_bytes, 0);
    }
}

#[test]
fn aggregate_json_collection_rejects_escaped_bytes_and_releases_failed_ownership() {
    use shardloom_exec::compute_pool::CancellationToken;
    let fixture = Fixture::new();
    // Native UTF8 is below 8 MiB; JSON escaping crosses the terminal byte bound.
    let values = (0..600)
        .map(|index| format!("{index:04}-{}", "\"\n\\".repeat(2500)))
        .collect::<Vec<_>>();
    write_columns(
        &fixture,
        &["key"],
        vec![VarBinViewArray::from_iter_str(values.iter().map(String::as_str)).into_array()],
        values.len(),
    );
    let request = fixture.request(
        VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("key").unwrap()],
            vec![measure("count", None, "n")],
        )
        .with_order_by(vec![VortexAggregateOrderExpr::new("key", false)]),
    );
    let prepared = prepare_aggregate(
        &request,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    let owner = prepared.session.clone();
    crate::native_provider_memory::materialize_file_metadata_for_test(
        prepared.source.file().unwrap().file(),
    );
    let baseline = owner.snapshot().reserved_without_source_segment_cache();
    let cancelled = CancellationToken::default();
    cancelled.cancel();
    assert!(prepared.collect_jsonl(&cancelled).is_err());
    assert_eq!(owner.snapshot().completed_executions, 0);
    assert_eq!(
        owner.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    let error = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("collect exceeds 8 MiB"),
        "{error}"
    );
    assert_eq!(owner.snapshot().completed_executions, 0);
    assert_eq!(
        owner.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    drop(prepared);
    assert_eq!(owner.snapshot().memory.reserved_bytes, 0);

    let limited = prepare_aggregate(
        &request.with_source_order_limit(1),
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    let memory = limited.session.memory().clone();
    let collected = limited
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(collected.result_jsonl.value()).unwrap(),
        serde_json::json!({"key": values[0], "n": 1}),
    );
    let capacity = collected.result_jsonl.value().capacity() as u64;
    drop(limited);
    assert!(memory.snapshot().reserved_bytes >= capacity);
    drop(collected);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn aggregate_json_topk_reserves_retained_candidates_under_a_tight_budget() {
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::arrays::DictArray;
    const GROUPS: usize = 2048;
    const BUDGET: u64 = 32 << 20;
    let phrase = "é".repeat(16 * 1024);
    for signed in [true, false] {
        let fixture = Fixture::new();
        let timestamps = if signed {
            PrimitiveArray::new(vec![-1_i64; GROUPS], Validity::NonNullable).into_array()
        } else {
            PrimitiveArray::new(vec![61_u64; GROUPS], Validity::NonNullable).into_array()
        };
        write_columns(
            &fixture,
            &["account", "phrase", "event_seconds"],
            vec![
                PrimitiveArray::new(
                    (0..GROUPS)
                        .map(|row| i64::try_from(row).unwrap())
                        .collect::<Vec<_>>(),
                    Validity::NonNullable,
                )
                .into_array(),
                DictArray::try_new(
                    PrimitiveArray::new(vec![0_u8; GROUPS], Validity::NonNullable).into_array(),
                    VarBinViewArray::from_iter_str([phrase.as_str()]).into_array(),
                )
                .unwrap()
                .into_array(),
                timestamps,
            ],
            GROUPS,
        );
        let request = fixture
            .request(
                VortexSimpleAggregateRequest::grouped(
                    ["account", "phrase"]
                        .map(|name| ColumnRef::new(name).unwrap())
                        .to_vec(),
                    vec![measure("count", None, "frequency")],
                )
                .with_group_expressions(vec![VortexAggregateExpression::new(
                    "minute_slot".into(),
                    ColumnRef::new("event_seconds").unwrap(),
                    "extract_minute",
                )])
                .with_order_by(vec![VortexAggregateOrderExpr::new("frequency", true)])
                .with_offset(1),
            )
            .with_source_order_limit(3);
        for parallelism in [1, 4] {
            let mut policy =
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap();
            policy.resource_envelope.memory_budget_bytes = BUDGET;
            let prepared = prepare_aggregate(&request, policy).unwrap();
            crate::native_provider_memory::materialize_file_metadata_for_test(
                prepared.source.file().unwrap().file(),
            );
            let memory = prepared.session.memory().clone();
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            let collected = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let rows = collected
                .result_jsonl
                .value()
                .lines()
                .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                rows,
                (1..4)
                    .map(|account| serde_json::json!({
                        "account": account, "phrase": phrase,
                        "minute_slot": if signed { 59 } else { 1 }, "frequency": 1,
                    }))
                    .collect::<Vec<_>>()
            );
            let work = payload(&collected.execution.report);
            assert_eq!(work["candidate_groups"], GROUPS);
            assert_eq!(work["retained_candidate_groups"], 4);
            assert_eq!(
                work["group_output_strategy"],
                "capillary_streaming_numeric_minute_string_count_topk"
            );
            certified(&collected.execution, 1);
            assert!(memory.snapshot().peak_reserved_bytes < BUDGET);
            drop(collected);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
            drop(prepared);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn prepared_aggregate_explicit_null_order_keeps_measures_keys_and_windows_exact() {
    use crate::relational_query::VortexRelationalNullOrder::{First, Last};
    let fixture = Fixture::new();
    write_columns(
        &fixture,
        &["cohort", "reading"],
        vec![
            VarBinViewArray::from_iter_nullable_str([
                None,
                Some("a"),
                Some("b"),
                Some("c"),
                Some("d"),
                Some("東京"),
                None,
                Some("a"),
                Some("b"),
                Some("c"),
                Some("d"),
                Some("東京"),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(1_i64),
                None,
                Some(2),
                None,
                Some(1),
                Some(-5),
                Some(7),
                None,
                Some(6),
                None,
                Some(7),
                Some(-1),
            ])
            .into_array(),
        ],
        12,
    );
    let rows = serde_json::json!([
        {"cohort":null,"mean":4.0,"entries":2},
        {"cohort":"a","mean":null,"entries":2},
        {"cohort":"b","mean":4.0,"entries":2},
        {"cohort":"c","mean":null,"entries":2},
        {"cohort":"d","mean":4.0,"entries":2},
        {"cohort":"東京","mean":-3.0,"entries":2},
    ]);
    // Full independently specified output order, including ties and all-null groups.
    for (descending, nulls, indices) in [
        (false, First, [1, 3, 5, 2, 4, 0]),
        (true, First, [1, 3, 2, 4, 0, 5]),
        (false, Last, [5, 2, 4, 0, 1, 3]),
        (true, Last, [2, 4, 0, 5, 1, 3]),
    ] {
        for limited in [false, true] {
            let mut aggregate = VortexSimpleAggregateRequest::grouped(
                vec![ColumnRef::new("cohort").unwrap()],
                vec![
                    measure("avg", Some("reading"), "mean"),
                    measure("count", None, "entries"),
                ],
            )
            .with_order_by(vec![
                VortexAggregateOrderExpr::new("mean", descending).with_nulls(nulls),
                VortexAggregateOrderExpr::new("cohort", false).with_nulls(Last),
            ]);
            if limited {
                aggregate.offset = 1;
            }
            let mut request = fixture.request(aggregate);
            if limited {
                request.source_order_limit = Some(3);
            }
            let indices = if limited {
                &indices[1..4]
            } else {
                &indices[..]
            };
            let expected = serde_json::Value::Array(
                indices.iter().map(|&index| rows[index].clone()).collect(),
            );
            assert_repeated(&request, &expected);
        }
    }
}

#[test]
fn prepared_complete_triple_keys_preserve_nulls_and_mixed_measure_values() {
    let fixture = Fixture::new();
    write_columns(
        &fixture,
        &["account", "bucket", "term", "amount"],
        vec![
            PrimitiveArray::new(vec![1_i64, 1, 1, 2, 2], Validity::NonNullable).into_array(),
            PrimitiveArray::new(vec![7_i16, 7, 8, 7, 7], Validity::NonNullable).into_array(),
            VarBinViewArray::from_iter_nullable_str([Some("a"), Some("a"), Some("a"), None, None])
                .into_array(),
            PrimitiveArray::from_option_iter([
                Some(1.5_f64),
                None,
                Some(2.5),
                Some(-1.0),
                Some(3.0),
            ])
            .into_array(),
        ],
        5,
    );
    let keys = ["account", "bucket", "term"];
    let request = fixture.request(
        VortexSimpleAggregateRequest::grouped(
            keys.map(|key| ColumnRef::new(key).unwrap()).to_vec(),
            vec![
                measure("count", None, "rows"),
                measure("count", Some("amount"), "present"),
                measure("sum", Some("amount"), "total"),
                measure("avg", Some("amount"), "mean"),
            ],
        )
        .with_order_by(
            keys.map(|key| VortexAggregateOrderExpr::new(key, false))
                .to_vec(),
        ),
    );
    assert_repeated(
        &request,
        &serde_json::json!([
            {"account":1,"bucket":7,"term":"a","rows":2,"present":1,"total":1.5,"mean":1.5},
            {"account":1,"bucket":8,"term":"a","rows":1,"present":1,"total":2.5,"mean":2.5},
            {"account":2,"bucket":7,"term":null,"rows":2,"present":2,"total":2.0,"mean":1.0}
        ]),
    );
}

#[test]
fn prepared_derived_keys_and_transformed_measures_use_existing_lowering() {
    let fixture = Fixture::new();
    write_columns(
        &fixture,
        &["bucket", "label", "amount"],
        vec![
            PrimitiveArray::new(vec![2_i64, 2, 3, 3], Validity::NonNullable).into_array(),
            VarBinViewArray::from_iter_nullable_str([Some("é"), None, Some("abc"), Some("")])
                .into_array(),
            PrimitiveArray::from_option_iter([Some(1_i64), Some(3), None, Some(5)]).into_array(),
        ],
        4,
    );
    let request = fixture.request(
        VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("bucket").unwrap()],
            vec![
                measure("count", None, "rows"),
                measure("sum", Some("amount"), "adjusted").with_argument_offset(2),
                measure("sum", Some("label"), "bytes").with_value_transform("length"),
            ],
        )
        .with_group_expressions(vec![
            VortexAggregateExpression::new(
                "prior".into(),
                ColumnRef::new("bucket").unwrap(),
                "add_offset",
            )
            .with_argument_offset(-1),
        ])
        .with_order_by(vec![VortexAggregateOrderExpr::new("bucket", false)]),
    );
    assert_repeated(
        &request,
        &serde_json::json!([
            {"bucket":2,"prior":1,"rows":2,"adjusted":8.0,"bytes":2.0},
            {"bucket":3,"prior":2,"rows":2,"adjusted":7.0,"bytes":3.0}
        ]),
    );
}

#[test]
fn prepared_wide_measure_set_preserves_offsets_and_ordered_accumulation() {
    let fixture = Fixture::new();
    let measures = (0..90)
        .map(|offset| {
            measure("sum", Some("metric"), &format!("measure_{offset}"))
                .with_argument_offset(offset)
        })
        .collect();
    let expected: serde_json::Map<_, _> = (0..90)
        .map(|offset| {
            (
                format!("measure_{offset}"),
                serde_json::json!(150.0 + 5.0 * f64::from(offset)),
            )
        })
        .collect();
    assert_repeated(
        &fixture.request(VortexSimpleAggregateRequest::new(measures)),
        &serde_json::Value::Object(expected),
    );
}

#[test]
fn prepared_residual_state_is_evaluated_again_on_each_execution() {
    let fixture = Fixture::new();
    let request = fixture.request(scalar());
    let mut prepared = prepare_aggregate(
        &request,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    // Current public predicates all push down. Exercise the shared lowered
    // residual contract directly, without inventing an unsupported predicate.
    prepared.binding.lowering.plan.residual_predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("metric").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::Int64(20),
    });
    for execution in 1..=3 {
        let result = prepared.execute().unwrap();
        certified(&result, execution);
        assert_eq!(
            payload(&result.report)["values"],
            serde_json::json!({"rows_alias":3,"unique_alias":3,"total_alias":120.0})
        );
    }
}
