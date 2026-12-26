use super::*;
use std::collections::{BTreeMap, BTreeSet};
use vortex::{
    VortexSessionDefault as _,
    array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray},
        dtype::FieldNames,
        validity::Validity,
    },
    file::WriteOptionsSessionExt as _,
    io::{
        runtime::{BlockingRuntime as _, single::SingleThreadRuntime},
        session::RuntimeSessionExt as _,
    },
    session::VortexSession,
};

#[path = "local_primitive_prepared_aggregate_extended_tests.rs"]
mod extended;

#[test]
#[allow(clippy::too_many_lines)] // Complete fixture, independent oracle and worker matrix.
fn prepared_extrema_and_average_preserve_nullable_integer_values_and_fresh_state() {
    let fixture = Fixture::new();
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let array = StructArray::try_new(
        FieldNames::from(["cohort", "signed", "unsigned", "metric"]),
        vec![
            PrimitiveArray::from_option_iter([
                Some(0_i64),
                Some(0),
                Some(0),
                None,
                None,
                Some(1),
                Some(1),
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(i64::MIN),
                Some(i64::MAX),
                None,
                Some(9_007_199_254_740_993),
                Some(9_007_199_254_740_992),
                None,
                None,
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(0_u64),
                Some(u64::MAX),
                None,
                Some(9_007_199_254_740_993),
                Some(9_007_199_254_740_992),
                None,
                None,
            ])
            .into_array(),
            PrimitiveArray::from_option_iter([
                Some(-6_i64),
                Some(8),
                None,
                Some(3),
                Some(5),
                None,
                None,
            ])
            .into_array(),
        ],
        7,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let mut output = std::fs::File::create(fixture.path()).unwrap();
    let mut writer = session
        .write_options()
        .blocking(&runtime)
        .writer(&mut output, array.dtype().clone());
    writer.push(array).unwrap();
    writer.finish().unwrap();
    drop(output);
    let measures = vec![
        measure("min", Some("signed"), "lo"),
        measure("max", Some("signed"), "hi"),
        measure("min", Some("unsigned"), "ulo"),
        measure("max", Some("unsigned"), "uhi"),
        measure("avg", Some("metric"), "mean"),
    ];
    let empty_values = serde_json::json!({"lo":null,"hi":null,"ulo":null,"uhi":null,"mean":null});
    for parallelism in [1, 2, 4, 8, 12] {
        for grouped in [false, true] {
            for pruned in [false, true] {
                let mut aggregate = VortexSimpleAggregateRequest::new(measures.clone());
                if grouped {
                    aggregate.group_by = vec![ColumnRef::new("cohort").unwrap()];
                    aggregate.order_by = vec![VortexAggregateOrderExpr::new("cohort", false)];
                }
                let mut request = fixture.request(aggregate);
                if pruned {
                    request.predicate = Some(PredicateExpr::Compare {
                        column: ColumnRef::new("cohort").unwrap(),
                        op: ComparisonOp::Gt,
                        value: StatValue::Int64(5),
                    });
                }
                let policy =
                    VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4)
                        .unwrap();
                let ordinary = crate::local_primitives::execute_vortex_local_primitive_with_policy(
                    &request, policy,
                )
                .unwrap();
                let prepared = prepare_aggregate(&request, policy).unwrap();
                let owner = prepared.session.clone();
                for execution in 1..=3 {
                    let result = prepared.execute().unwrap();
                    certified(&result, execution);
                    let actual = payload(&result.report)["values"].clone();
                    assert_eq!(actual, payload(&ordinary)["values"]);
                    if grouped {
                        if pruned {
                            assert_eq!(actual, serde_json::json!([]));
                        } else {
                            let by_key = actual
                                .as_array()
                                .unwrap()
                                .iter()
                                .map(|row| {
                                    let mut values = row.as_object().unwrap().clone();
                                    let key = values.remove("cohort").unwrap().to_string();
                                    (key, serde_json::Value::Object(values))
                                })
                                .collect::<BTreeMap<_, _>>();
                            assert_eq!(
                                by_key,
                                BTreeMap::from([
                                    (
                                        "0".into(),
                                        serde_json::json!({"lo":i64::MIN,"hi":i64::MAX,"ulo":0,"uhi":u64::MAX,"mean":1.0})
                                    ),
                                    ("1".into(), empty_values.clone()),
                                    (
                                        "null".into(),
                                        serde_json::json!({"lo":9_007_199_254_740_992_i64,"hi":9_007_199_254_740_993_i64,"ulo":9_007_199_254_740_992_u64,"uhi":9_007_199_254_740_993_u64,"mean":4.0})
                                    ),
                                ])
                            );
                        }
                    } else if pruned {
                        assert_eq!(actual, empty_values);
                    } else {
                        assert_eq!(
                            actual,
                            serde_json::json!({"lo":i64::MIN,"hi":i64::MAX,"ulo":0,"uhi":u64::MAX,"mean":2.5})
                        );
                    }
                }
                drop(prepared);
                assert_eq!(owner.snapshot().memory.reserved_bytes, 0);
            }
        }
    }
}

#[test]
fn true_empty_prepared_aggregates_certify_complete_values_and_reexecute_without_reopening() {
    let fixture = Fixture::new();
    write_empty_source(&fixture);
    for grouped in [false, true] {
        let mut aggregate = scalar();
        aggregate
            .measures
            .push(measure("count", Some("metric"), "present_alias"));
        for function in ["min", "max", "avg"] {
            aggregate
                .measures
                .push(measure(function, Some("metric"), function));
        }
        if grouped {
            aggregate.group_by = vec![ColumnRef::new("value").unwrap()];
        }
        let expected = if grouped {
            serde_json::json!([])
        } else {
            serde_json::json!({"rows_alias":0,"unique_alias":0,"total_alias":null,"present_alias":0,"min":null,"max":null,"avg":null})
        };
        let request = fixture.request(aggregate);
        for parallelism in [1, 2] {
            let prepared = prepare_aggregate(
                &request,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
            )
            .unwrap();
            let owner = prepared.session.clone();
            assert_eq!(prepared.snapshot().prepared_source_opens, 1);
            assert_eq!(prepared.snapshot().completed_executions, 0);
            for execution in 1..=3 {
                let result = prepared.execute().unwrap();
                certified(&result, execution);
                assert_eq!(payload(&result.report)["values"], expected);
                assert_empty_source_scan(&result.report);
                assert!(
                    result
                        .native_io_certificate
                        .source_pushdown_report
                        .proof_basis
                        .contains("Vortex footer declares zero source rows")
                );
            }
            fixture.replace();
            assert!(
                prepared
                    .execute()
                    .err()
                    .expect("replaced source must fail")
                    .to_string()
                    .contains("prepared source changed")
            );
            drop(prepared);
            assert_eq!(owner.snapshot().memory.reserved_bytes, 0);
            write_empty_source(&fixture);
        }
    }
}

fn write_empty_source(fixture: &Fixture) {
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let array = StructArray::try_new(
        FieldNames::from(["value", "metric"]),
        vec![
            PrimitiveArray::new(Vec::<i64>::new(), Validity::NonNullable).into_array(),
            PrimitiveArray::new(Vec::<i64>::new(), Validity::NonNullable).into_array(),
        ],
        0,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let mut output = std::fs::File::create(fixture.path()).unwrap();
    let writer = session
        .write_options()
        .with_file_statistics(Vec::new())
        .blocking(&runtime)
        .writer(&mut output, array.dtype().clone());
    assert_eq!(writer.finish().unwrap().row_count(), 0);
}

fn assert_empty_source_scan(report: &VortexLocalPrimitiveExecutionReport) {
    assert_eq!(report.rows_scanned, 0);
    assert_eq!(report.rows_selected, Some(0));
    assert_eq!(report.arrays_read_count, 0);
    assert!(report.upstream_scan_called && report.streaming_scan_used);
    assert!(!report.data_read && !report.data_decoded && !report.data_materialized);
    assert!(!report.row_read && !report.arrow_converted && !report.full_stream_collected);
    assert_eq!(
        report.reader_splits,
        [] as [crate::source_backed_encoded_execution::VortexReaderBackedSplitEvidence; 0]
    );
}

#[test]
fn true_empty_ordinary_aggregate_preserves_extrema_and_rejects_nonempty_missing_read_evidence() {
    let fixture = Fixture::new();
    write_empty_source(&fixture);
    let mut aggregate = scalar();
    for function in ["min", "max", "avg"] {
        aggregate
            .measures
            .push(measure(function, Some("metric"), function));
    }
    let request = fixture.request(aggregate);
    let report = crate::local_primitives::execute_vortex_local_primitive_with_policy(
        &request,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(1, 4)
            .expect("explicit fixture allocation"),
    )
    .unwrap();
    assert_eq!(
        payload(&report)["values"],
        serde_json::json!({
            "rows_alias":0,"unique_alias":0,"total_alias":null,"min":null,"max":null,"avg":null,
        })
    );
    assert_empty_source_scan(&report);
    assert!(
        local_primitive_native_io_certificate(&request, &report)
            .unwrap()
            .is_certified()
    );
    for variation in 0..6 {
        let mut invalid = report.clone();
        match variation {
            0 => invalid.rows_scanned = 1,
            1 => invalid.embedded_layout.metadata_persisted_in_artifact = false,
            2 => invalid.upstream_scan_called = false,
            3 => {
                invalid.rows_projected = Some(2);
                invalid.source_order_limit_rows_output = Some(2);
            }
            4 => invalid.data_decoded = true,
            _ => invalid.embedded_layout.footer_row_count = 1,
        }
        assert!(
            !local_primitive_native_io_certificate(&request, &invalid)
                .unwrap()
                .is_certified()
        );
    }
}

#[test]
fn optional_preparation_retains_text_and_float_schema_without_executing_or_reopening() {
    use vortex::array::arrays::VarBinViewArray;
    let fixture = Fixture::new();
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let array = StructArray::try_new(
        FieldNames::from(["text_key", "amount"]),
        vec![
            VarBinViewArray::from_iter_str(["a", "b", "a"]).into_array(),
            PrimitiveArray::new(vec![1.5_f64, 2.0, 3.5], Validity::NonNullable).into_array(),
        ],
        3,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let mut output = std::fs::File::create(fixture.path()).unwrap();
    let mut writer = session
        .write_options()
        .blocking(&runtime)
        .writer(&mut output, array.dtype().clone());
    writer.push(array).unwrap();
    writer.finish().unwrap();
    drop(output);
    let request = fixture.request(
        VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("text_key").unwrap()],
            vec![
                measure("count", None, "rows_alias"),
                measure("sum", Some("amount"), "total_alias"),
            ],
        )
        .with_order_by(vec![VortexAggregateOrderExpr::new("text_key", false)]),
    );
    let disposition = prepare_aggregate_for_optional_reuse(
        &request,
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 4).unwrap(),
    )
    .unwrap()
    .unwrap();
    let PreparedAggregateDisposition::Reusable(operation) = disposition else {
        panic!("native text/float lowering is reusable");
    };
    let owner = operation.session.clone();
    assert_eq!(owner.snapshot().prepared_source_opens, 1);
    assert_eq!(owner.snapshot().completed_executions, 0);
    for execution in 1..=3 {
        let executed = operation.execute().unwrap();
        certified(&executed, execution);
        assert_eq!(
            payload(&executed.report)["values"],
            serde_json::json!([
                {"text_key":"a", "rows_alias":2, "total_alias":5.0},
                {"text_key":"b", "rows_alias":1, "total_alias":2.0},
            ])
        );
    }
    fixture.replace();
    assert!(operation.execute().is_err());
    drop(operation);
    assert_eq!(owner.snapshot().memory.reserved_bytes, 0);
}

#[derive(Clone, Copy)]
struct Row {
    key: Option<i64>,
    member: Option<u64>,
    amount: Option<i16>,
}

fn write_source(fixture: &Fixture, nullable: bool) -> Vec<Row> {
    let keys = [i64::MIN, i64::MAX, (1_i64 << 60) + 1, (1_i64 << 60) + 2];
    let rows = (0..24_usize)
        .map(|index| Row {
            key: (!(nullable && index.is_multiple_of(11))).then_some(keys[index % 4]),
            member: (!(nullable && index.is_multiple_of(5)))
                .then_some(u64::MAX - u64::try_from((index / 4) % 3).unwrap()),
            amount: (!(nullable && index.is_multiple_of(7)))
                .then_some(i16::try_from(index).unwrap() - 9),
        })
        .collect::<Vec<_>>();
    let runtime = SingleThreadRuntime::default();
    let session = VortexSession::default().with_handle(runtime.handle());
    let arrays = rows
        .chunks(5)
        .map(|rows| {
            let columns = if nullable {
                vec![
                    PrimitiveArray::from_option_iter(rows.iter().map(|row| row.member))
                        .into_array(),
                    PrimitiveArray::from_option_iter(rows.iter().map(|row| row.amount))
                        .into_array(),
                    PrimitiveArray::from_option_iter(rows.iter().map(|row| row.key)).into_array(),
                ]
            } else {
                vec![
                    PrimitiveArray::new(
                        rows.iter()
                            .map(|row| row.member.unwrap())
                            .collect::<Vec<_>>(),
                        Validity::NonNullable,
                    )
                    .into_array(),
                    PrimitiveArray::new(
                        rows.iter()
                            .map(|row| row.amount.unwrap())
                            .collect::<Vec<_>>(),
                        Validity::NonNullable,
                    )
                    .into_array(),
                    PrimitiveArray::new(
                        rows.iter().map(|row| row.key.unwrap()).collect::<Vec<_>>(),
                        Validity::NonNullable,
                    )
                    .into_array(),
                ]
            };
            StructArray::try_new(
                FieldNames::from(["member_alias", "amount_alias", "identity_key"]),
                columns,
                rows.len(),
                Validity::NonNullable,
            )
            .unwrap()
            .into_array()
        })
        .collect::<Vec<_>>();
    let mut output = std::fs::File::create(fixture.path()).unwrap();
    let mut writer = session
        .write_options()
        .with_strategy(
            crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(
                arrays.len(),
            ),
        )
        .with_file_statistics(Vec::new())
        .blocking(&runtime)
        .writer(&mut output, arrays[0].dtype().clone());
    for array in arrays {
        writer.push(array).unwrap();
    }
    assert_eq!(writer.finish().unwrap().row_count(), 24);
    rows
}

fn grouped_values(
    report: &VortexLocalPrimitiveExecutionReport,
) -> BTreeMap<Option<i64>, serde_json::Value> {
    payload(report)["values"]
        .as_array()
        .unwrap()
        .iter()
        .map(|value| {
            let key = &value["identity_key"];
            assert!(
                key.is_null() || key.as_i64().is_some(),
                "exact signed key: {key}"
            );
            (key.as_i64(), value.clone())
        })
        .collect()
}

#[test]
fn retained_grouped_count_distinct_sum_preserve_nulls_and_adjacent_large_identities() {
    for nullable in [false, true] {
        let fixture = Fixture::new();
        let rows = write_source(&fixture, nullable);
        let request = fixture.request(VortexSimpleAggregateRequest::grouped(
            vec![ColumnRef::new("identity_key").unwrap()],
            vec![
                measure("count", None, "rows_alias"),
                measure("count", Some("member_alias"), "present_alias"),
                measure("count_distinct", Some("member_alias"), "unique_alias"),
                measure("sum", Some("amount_alias"), "total_alias"),
            ],
        ));
        let mut expected = BTreeMap::<Option<i64>, Vec<Row>>::new();
        for row in &rows {
            expected.entry(row.key).or_default().push(*row);
        }
        let expected = expected
            .into_iter()
            .map(|(key, rows)| {
                let distinct = rows
                    .iter()
                    .filter_map(|row| row.member)
                    .collect::<BTreeSet<_>>();
                let sum = rows
                    .iter()
                    .filter_map(|row| row.amount)
                    .map(f64::from)
                    .sum::<f64>();
                (
                    key,
                    serde_json::json!({"identity_key":key,"rows_alias":rows.len(),
                "present_alias":rows.iter().filter(|row| row.member.is_some()).count(),
                "unique_alias":distinct.len(),"total_alias":sum}),
                )
            })
            .collect::<BTreeMap<_, _>>();
        for parallelism in [1, 2] {
            let session = ResidentVortexSession::new(32 << 20, parallelism).unwrap();
            let prepared = prepare_aggregate_in_session(
                &request,
                VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
                &session,
            )
            .unwrap();
            for execution in 1..=3 {
                let result = prepared.execute().unwrap();
                certified(&result, execution);
                assert_eq!(grouped_values(&result.report), expected);
                assert_eq!(result.report.rows_selected, Some(24));
            }
            drop(prepared);
            assert_eq!(session.snapshot().memory.reserved_bytes, 0);
        }
    }
}

#[test]
fn retained_exact_distinct_worker_admission_reuses_generation_with_fresh_partitions() {
    let fixture = Fixture::new();
    let rows = write_source(&fixture, false);
    let request = fixture
        .request(
            VortexSimpleAggregateRequest::grouped(
                vec![ColumnRef::new("identity_key").unwrap()],
                vec![measure(
                    "count_distinct",
                    Some("member_alias"),
                    "unique_alias",
                )],
            )
            .with_order_by(vec![
                VortexAggregateOrderExpr::new("unique_alias", true),
                VortexAggregateOrderExpr::new("identity_key", false),
            ]),
        )
        .with_source_order_limit(4);
    let expected = rows
        .iter()
        .map(|row| row.key)
        .collect::<BTreeSet<_>>()
        .into_iter()
        .map(|key| {
            let unique = rows
                .iter()
                .filter(|row| row.key == key)
                .filter_map(|row| row.member)
                .collect::<BTreeSet<_>>()
                .len();
            serde_json::json!({"identity_key":key,"unique_alias":unique})
        })
        .collect::<Vec<_>>();
    for parallelism in [1, 2, 4] {
        let prepared = prepare_aggregate(
            &request,
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(parallelism, 4).unwrap(),
        )
        .unwrap();
        assert_eq!(prepared.binding.cpu, AggregateCpu::Workers(()));
        assert_eq!(prepared.snapshot().provider_background_workers, 0);
        for execution in 1..=3 {
            let result = prepared.execute().unwrap();
            certified(&result, execution);
            assert_eq!(
                payload(&result.report)["values"],
                serde_json::json!(expected)
            );
            assert_eq!(
                payload(&result.report)["aggregate_workers_provider_background_workers"],
                0
            );
        }
    }
}
