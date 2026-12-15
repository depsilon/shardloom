use super::*;
use crate::local_primitives::{collect as native_collect, prepared_dispatch};

#[test]
fn native_typed_source_handoff_reuses_the_reader_and_tracks_only_referenced_types() {
    let fixture = fixture();
    let uri = DatasetUri::new(fixture.path().display().to_string()).unwrap();
    let request =
        VortexQueryPrimitiveRequest::project(uri.clone(), shardloom_plan::ProjectionRequest::All);
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    let memory = session.memory().clone();
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    assert_eq!(session.snapshot().completed_executions, 0);
    assert!(!prepared_dispatch::requires_relational(&source, Some(&["id".into()])).unwrap());
    assert!(!prepared_dispatch::requires_relational(&source, Some(&[])).unwrap());
    assert!(prepared_dispatch::requires_relational(&source, None).unwrap());
    for field in ["payload", "amount", "day", "instant"] {
        assert!(prepared_dispatch::requires_relational(&source, Some(&[field.into()])).unwrap());
    }
    assert!(prepared_dispatch::requires_relational(&source, Some(&["missing".into()])).is_err());
    let prepared =
        prepare_relational_from_source(uri.clone(), source.clone(), policy(), |schemas| {
            assert_eq!(
                schemas.source_columns(&uri)?,
                ["id", "payload", "amount", "day", "instant"]
            );
            Ok(sort(fixture.scan(), "amount"))
        })
        .unwrap();
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    let expected_rows = expected();
    for execution in 1..=2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [0, 3, 1, 2].map(|index| expected_rows[index].clone())
        );
        assert_eq!(result.execution.runtime.prepared_source_opens, 1);
        assert_eq!(result.execution.runtime.completed_executions, execution);
        drop(result);
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
    fixture.replace();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert!(prepared_dispatch::requires_relational(&source, None).is_err());
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    drop(prepared);
    drop(source);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_typed_source_handoff_rejects_other_generations_and_wider_grants() {
    let first = fixture();
    let second = fixture();
    let uri = DatasetUri::new(first.path().display().to_string()).unwrap();
    let other_uri = DatasetUri::new(second.path().display().to_string()).unwrap();
    let request =
        VortexQueryPrimitiveRequest::project(uri.clone(), shardloom_plan::ProjectionRequest::All);
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    assert!(
        prepare_relational_from_source(other_uri.clone(), source.clone(), policy(), |_| {
            panic!("source identity must be checked before frontend binding")
        })
        .is_err()
    );
    let mut narrow = policy();
    narrow.resource_envelope.memory_budget_bytes = 1 << 20;
    assert!(
        prepare_relational_from_source(uri, source.clone(), narrow, |_| {
            panic!("grant must be checked before frontend binding")
        })
        .is_err()
    );
    let other =
        VortexQueryPrimitiveRequest::project(other_uri, shardloom_plan::ProjectionRequest::All);
    assert!(native_collect::prepare_rows_from_source(&other, source.clone()).is_err());
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    assert_eq!(session.snapshot().completed_executions, 0);
    assert_eq!(
        session.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn native_source_handoff_selects_from_lowered_fields_without_output_aliases() {
    use crate::{
        VortexSimpleAggregateMeasure as Measure, VortexSimpleAggregateRequest as Aggregate,
    };
    let fixture = fixture();
    let uri = DatasetUri::new(fixture.path().display().to_string()).unwrap();
    let project = VortexQueryPrimitiveRequest::project(
        uri.clone(),
        shardloom_plan::ProjectionRequest::Columns(vec![ColumnRef::new("id").unwrap()]),
    );
    let source = prepared_dispatch::prepare_source(&project, policy()).unwrap();
    assert!(!prepared_dispatch::request_requires_relational(&source, &project).unwrap());
    for (column, extended) in [("id", false), ("amount", true)] {
        let request = VortexQueryPrimitiveRequest::simple_aggregate(
            uri.clone(),
            Aggregate::new(vec![Measure::new(
                "count_distinct",
                Some(ColumnRef::new(column).unwrap()),
                "amount".into(),
            )]),
        );
        assert_eq!(
            prepared_dispatch::request_requires_relational(&source, &request).unwrap(),
            extended
        );
    }
    let request = VortexQueryPrimitiveRequest::sort_rows(
        uri.clone(),
        project.projection.clone(),
        None,
        crate::VortexSortRowsRequest::new(vec![crate::VortexAggregateOrderExpr::new("day", true)]),
        2,
    );
    assert!(prepared_dispatch::request_requires_relational(&source, &request).unwrap());
    let request = VortexQueryPrimitiveRequest::count_where(
        uri,
        shardloom_core::PredicateExpr::IsNull {
            column: ColumnRef::new("payload").unwrap(),
        },
    );
    assert!(prepared_dispatch::request_requires_relational(&source, &request).unwrap());
    assert_eq!(source.retained_session().snapshot().completed_executions, 0);
    assert_eq!(
        source.retained_session().snapshot().prepared_source_opens,
        1
    );
}

#[test]
fn native_scalar_projection_source_handoff_retains_complete_rows_without_reopening() {
    let fixture = fixture();
    let request = VortexQueryPrimitiveRequest::project(
        DatasetUri::new(fixture.path().display().to_string()).unwrap(),
        shardloom_plan::ProjectionRequest::Columns(vec![ColumnRef::new("id").unwrap()]),
    );
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    let operation = native_collect::prepare_rows_from_source(&request, source).unwrap();
    for execution in 1..=2 {
        let result = operation.execute().unwrap();
        let rows = serde_json::from_str::<Value>(result.values_json.value()).unwrap();
        assert_eq!(
            rows,
            json!([
                json!({"id":1}),
                json!({"id":2}),
                json!({"id":3}),
                json!({"id":4})
            ])
        );
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(session.snapshot().completed_executions, execution);
    }
    fixture.replace();
    assert!(operation.execute().is_err());
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

#[cfg(debug_assertions)]
#[test]
fn scalar_projection_handoff_binds_each_physical_input_once() {
    use crate::local_primitives::native_relational_observation::Session;
    use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};

    let fixture = fixture();
    let uri = DatasetUri::new(fixture.path().display().to_string()).unwrap();
    let id = ColumnRef::new("id").unwrap();
    let projection = shardloom_plan::ProjectionRequest::columns(vec![id.clone()]);
    let mut request = VortexQueryPrimitiveRequest::filter_and_project(
        uri,
        PredicateExpr::Compare {
            column: id,
            op: ComparisonOp::Gt,
            value: StatValue::UInt64(1),
        },
        projection,
    );
    request.source_order_limit = Some(2);
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    let token = CancellationToken::default();
    let work = Session::start();
    let operation =
        prepared_dispatch::prepare_primitive_from_source(&request, policy(), source, &token)
            .unwrap();
    assert!(operation.root_has_file_kernel());
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    for _ in 0..2 {
        let rows = json_rows(&operation.collect_jsonl(&token).unwrap());
        assert_eq!(rows, [json!({"id":2}), json!({"id":3})]);
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
    let work = work.finish();
    assert_eq!(
        (
            work.row_export_scan_plans,
            work.projection_name_bindings,
            work.file_projection_expressions
        ),
        (1, 1, 1)
    );
}

#[test]
fn file_projection_declaration_errors_precede_scan_and_leave_the_reader_usable() {
    use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};
    let fixture = fixture();
    let uri = DatasetUri::new(fixture.path().display().to_string()).unwrap();
    let id = ColumnRef::new("id").unwrap();
    let predicate = PredicateExpr::Compare {
        column: id.clone(),
        op: ComparisonOp::Gt,
        value: StatValue::UInt64(1),
    };
    let mut request = VortexQueryPrimitiveRequest::filter_and_project(
        uri.clone(),
        predicate.clone(),
        shardloom_plan::ProjectionRequest::columns(vec![id]),
    );
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    let mut filter = VortexQueryPrimitiveRequest::filter(uri, predicate.clone());
    filter.predicate = None;
    request.predicate = None;
    let mut missing = request.clone();
    missing.predicate = Some(predicate.clone());
    missing.projection =
        shardloom_plan::ProjectionRequest::columns(vec![ColumnRef::new("missing_id").unwrap()]);
    let token = CancellationToken::default();
    for (bad, message) in [
        (&filter, "filter primitive was missing its predicate"),
        (
            &request,
            "filter-project primitive was missing its predicate",
        ),
        (&missing, "missing_id"),
    ] {
        let error =
            prepared_dispatch::prepare_primitive_from_source(bad, policy(), source.clone(), &token)
                .err()
                .unwrap()
                .to_string();
        assert!(error.contains(message), "{error}");
        assert_eq!(session.snapshot().completed_executions, 0);
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
    request.predicate = Some(predicate);
    let valid =
        prepared_dispatch::prepare_primitive_from_source(&request, policy(), source, &token)
            .unwrap();
    assert_eq!(
        json_rows(&valid.collect_jsonl(&token).unwrap()),
        [json!({"id":2}), json!({"id":3}), json!({"id":4})]
    );
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

#[test]
fn native_scalar_sort_source_handoff_preserves_values_and_rejects_replacement() {
    let fixture = fixture();
    let request = VortexQueryPrimitiveRequest::sort_rows(
        DatasetUri::new(fixture.path().display().to_string()).unwrap(),
        shardloom_plan::ProjectionRequest::Columns(vec![ColumnRef::new("id").unwrap()]),
        None,
        crate::VortexSortRowsRequest::new(vec![crate::VortexAggregateOrderExpr::new("id", true)]),
        2,
    );
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    for _ in 0..2 {
        let report = prepared_dispatch::execute_sort(&request, policy(), &source).unwrap();
        assert!(!report.has_errors());
        assert_eq!(report.rows_selected, Some(2));
        let rows: Value = serde_json::from_str(
            report
                .result_summary
                .as_ref()
                .unwrap()
                .rsplit_once(" values=")
                .unwrap()
                .1,
        )
        .unwrap();
        assert_eq!(rows["values"], json!([{"id":4},{"id":3}]));
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert!(
            crate::local_primitive_native_io_certificate(&request, &report)
                .unwrap()
                .is_certified()
        );
    }
    fixture.replace();
    assert!(prepared_dispatch::execute_sort(&request, policy(), &source).is_err());
    assert_eq!(session.snapshot().prepared_source_opens, 1);
}

fn assert_single_lane_prepared_sort_parity(actual: &str, expected: &str) -> Value {
    let (actual_prefix, actual_values) = actual.rsplit_once(" values=").unwrap();
    let (expected_prefix, expected_values) = expected.rsplit_once(" values=").unwrap();
    assert_eq!(actual_prefix, expected_prefix);
    let mut result: Value = serde_json::from_str(actual_values).unwrap();
    let work = result.as_object_mut().unwrap();
    assert_eq!(
        work.remove("sort_provider_background_workers"),
        Some(json!(0))
    );
    assert_eq!(
        work.remove("sort_provider_cpu_scope"),
        Some(json!(
            "same_prepared_source;admitted_grant;temporary_drivers_joined_before_return;no_concurrent_sort_worker_pool;not_measured_utilization_or_io_threads"
        ))
    );
    assert_eq!(
        result,
        serde_json::from_str::<Value>(expected_values).unwrap()
    );
    result
}

#[test]
#[allow(clippy::too_many_lines)] // The same handoff proves layout, values, and retained ownership.
fn native_sort_source_handoff_preserves_layout_batches_and_encoded_text() {
    use crate::local_primitives::execute_vortex_local_primitive_with_policy;
    use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};
    use vortex::array::arrays::{DictArray, VarBinViewArray};
    use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};

    let values = VarBinViewArray::from_iter_nullable_str([
        Some("z-long-repeated-東京"),
        Some("a\0long-repeated-東京"),
        None,
        Some(""),
    ])
    .into_array();
    let mut ctx = VortexSession::default().create_execution_ctx();
    let compressor = fsst_train_compressor(&values, &mut ctx).unwrap();
    let encoded = fsst_compress(&values, &compressor, &mut ctx)
        .unwrap()
        .into_array();
    let labels = DictArray::try_new(
        PrimitiveArray::from_iter((0..4_u8).cycle().take(8193)).into_array(),
        encoded,
    )
    .unwrap()
    .into_array();
    let fixture = Fixture::new(
        StructArray::new(
            ["id", "label"].into(),
            vec![PrimitiveArray::from_iter(0..8193_u32).into_array(), labels],
            8193,
            Validity::NonNullable,
        )
        .into_array(),
        8193,
    );
    for predicate in [
        None,
        Some(PredicateExpr::Compare {
            column: ColumnRef::new("label").unwrap(),
            op: ComparisonOp::NotEq,
            value: StatValue::Utf8(String::new()),
        }),
    ] {
        let request = VortexQueryPrimitiveRequest::sort_rows(
            DatasetUri::new(fixture.path().display().to_string()).unwrap(),
            shardloom_plan::ProjectionRequest::All,
            predicate,
            crate::VortexSortRowsRequest::new(vec![
                crate::VortexAggregateOrderExpr::new("label", false)
                    .with_nulls(VortexRelationalNullOrder::Last),
            ]),
            7,
        );
        let expected = execute_vortex_local_primitive_with_policy(&request, policy()).unwrap();
        let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
        let session = source.retained_session();
        let baseline = session.snapshot().reserved_without_source_segment_cache();
        let actual = prepared_dispatch::execute_sort(&request, policy(), &source).unwrap();
        let result = assert_single_lane_prepared_sort_parity(
            actual.result_summary.as_ref().unwrap(),
            expected.result_summary.as_ref().unwrap(),
        );
        assert_eq!(actual.arrays_read_count, expected.arrays_read_count);
        assert_eq!(actual.max_chunk_rows, expected.max_chunk_rows);
        assert!(actual.max_chunk_rows > 2048);
        assert_eq!(actual.rows_selected, Some(7));
        let (first, label) = if request.predicate.is_some() {
            (1, "a\0long-repeated-東京")
        } else {
            (3, "")
        };
        assert_eq!(
            result["values"],
            json!(
                (0..7)
                    .map(|row| { json!({"id":first + row * 4,"label":label}) })
                    .collect::<Vec<_>>()
            )
        );
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
        assert_bounded_sort_handoff(&request, &result["values"]);
    }
}

fn assert_bounded_sort_handoff(request: &VortexQueryPrimitiveRequest, expected: &Value) {
    let mut narrow = policy();
    narrow.resource_envelope.memory_budget_bytes = 1 << 20;
    let source = prepared_dispatch::prepare_source(request, narrow).unwrap();
    let session = source.retained_session();
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    // Force real contention instead of assuming the seven winners require
    // the old full-batch text and candidate allocation.
    let snapshot = session.memory().snapshot();
    let pressure = session
        .reserve_input_scratch(snapshot.limit_bytes - snapshot.reserved_bytes - (128 << 10))
        .unwrap();
    let error = prepared_dispatch::execute_sort(request, narrow, &source).unwrap_err();
    assert!(
        error.to_string().contains("memory reservation denied"),
        "{error}"
    );
    drop(pressure);
    assert_eq!(
        session.snapshot().reserved_without_source_segment_cache(),
        baseline
    );

    let recovered = prepared_dispatch::execute_sort(request, narrow, &source).unwrap();
    let (_, values) = recovered
        .result_summary
        .as_deref()
        .unwrap()
        .rsplit_once(" values=")
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(values).unwrap()["values"],
        *expected
    );
    assert_eq!(recovered.rows_selected, Some(7));
    assert!(!recovered.fallback_execution_allowed);
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    assert_eq!(
        session.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
#[cfg(feature = "universal-format-io")]
#[allow(clippy::too_many_lines)] // One retained owner spans every writer and the final replacement.
fn native_source_handoff_writers_keep_one_reader_all_formats_and_generation() {
    use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;
    use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};
    use std::fmt::Write as _;
    let fixture = fixture();
    let uri = DatasetUri::new(fixture.path().display().to_string()).unwrap();
    let projection =
        shardloom_plan::ProjectionRequest::Columns(vec![ColumnRef::new("id").unwrap()]);
    let mut limited_projection =
        VortexQueryPrimitiveRequest::project(uri.clone(), projection.clone());
    limited_projection.source_order_limit = Some(2);
    let mut limited_filter = VortexQueryPrimitiveRequest::filter_and_project(
        uri.clone(),
        PredicateExpr::Compare {
            column: ColumnRef::new("id").unwrap(),
            op: ComparisonOp::Gt,
            value: StatValue::UInt64(1),
        },
        projection.clone(),
    );
    limited_filter.source_order_limit = Some(1);
    let mut pruned_filter = limited_filter.clone();
    pruned_filter.predicate = Some(PredicateExpr::Compare {
        column: ColumnRef::new("id").unwrap(),
        op: ComparisonOp::Gt,
        value: StatValue::UInt64(4),
    });
    let requests = [
        (
            VortexQueryPrimitiveRequest::project(uri.clone(), projection.clone()),
            vec![1, 2, 3, 4],
        ),
        (
            VortexQueryPrimitiveRequest::filter_and_project(
                uri.clone(),
                PredicateExpr::Compare {
                    column: ColumnRef::new("id").unwrap(),
                    op: ComparisonOp::Gt,
                    value: StatValue::UInt64(2),
                },
                projection.clone(),
            ),
            vec![3, 4],
        ),
        (
            VortexQueryPrimitiveRequest::sort_rows(
                uri,
                projection,
                None,
                crate::VortexSortRowsRequest::new(vec![crate::VortexAggregateOrderExpr::new(
                    "id", true,
                )]),
                2,
            ),
            vec![4, 3],
        ),
        (limited_projection, vec![1, 2]),
        (limited_filter, vec![2]),
        (pruned_filter, vec![]),
    ];
    let source = prepared_dispatch::prepare_source(&requests[0].0, policy()).unwrap();
    let session = source.retained_session();
    let memory = session.memory().clone();
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    let dtype = DType::struct_(
        [("id", DType::Primitive(PType::U32, Nullability::NonNullable))],
        Nullability::NonNullable,
    );
    let formats = [
        Format::Vortex,
        Format::ArrowIpc,
        Format::Parquet,
        Format::Avro,
        Format::Orc,
        Format::Json,
        Format::Jsonl,
        Format::Csv,
    ];
    let mut executions = 0;
    for (index, (request, ids)) in requests.iter().enumerate() {
        let expected = ids.iter().map(|id| json!({"id":id})).collect::<Vec<_>>();
        for format in formats {
            let path = fixture
                .0
                .join(format!("handoff-{index}.{}", format.as_str()));
            let report = prepared_dispatch::try_write_source(
                request,
                &path,
                format,
                false,
                policy(),
                source.clone(),
            )
            .unwrap()
            .unwrap();
            assert!(!report.has_errors());
            assert_eq!(report.rows_written, ids.len() as u64);
            assert!(!report.evidence.side_effects.fallback_attempted);
            assert!(report.pre_limit_result_row_count >= report.rows_written);
            if !ids.is_empty() {
                assert!(report.evidence.upstream_scan_called);
                assert!(report.evidence.side_effects.data_read);
                assert!(report.evidence.side_effects.data_decoded);
            }
            if index == 3 {
                assert_eq!(report.pre_limit_result_row_count, 4);
                assert!(
                    report
                        .evidence
                        .native_array_sink
                        .as_ref()
                        .unwrap()
                        .pre_limit_result_row_count_exact
                );
            } else if index == 4 {
                assert!(
                    !report
                        .evidence
                        .native_array_sink
                        .as_ref()
                        .unwrap()
                        .pre_limit_result_row_count_exact
                );
            }
            if format == Format::Csv {
                let mut expected = String::from("id\n");
                for id in ids {
                    writeln!(expected, "{id}").unwrap();
                }
                assert_eq!(fs::read_to_string(&path).unwrap(), expected);
            } else {
                assert_eq!(super::io_tests::reopen(&path, format, &dtype), expected);
            }
            executions += 1;
            assert_eq!(session.snapshot().prepared_source_opens, 1);
            assert_eq!(session.snapshot().completed_executions, executions);
            assert_eq!(
                session.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
    fixture.replace();
    for (index, (request, _)) in requests.iter().enumerate() {
        let path = fixture.0.join(format!("replaced-{index}.vortex"));
        assert!(
            prepared_dispatch::try_write_source(
                request,
                &path,
                Format::Vortex,
                false,
                policy(),
                source.clone()
            )
            .is_err()
        );
        assert!(!path.exists());
    }
    assert_eq!(session.snapshot().prepared_source_opens, 1);
    drop(source);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
#[cfg(feature = "universal-format-io")]
fn native_source_handoff_projection_writer_streams_above_collection_limit() {
    use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;
    const ROWS: usize = 65_541;
    let fixture = Fixture::new(
        StructArray::new(
            FieldNames::from(["id"]),
            vec![PrimitiveArray::from_iter(0..ROWS as u64).into_array()],
            ROWS,
            Validity::NonNullable,
        )
        .into_array(),
        512,
    );
    let request = VortexQueryPrimitiveRequest::project(
        DatasetUri::new(fixture.path().display().to_string()).unwrap(),
        shardloom_plan::ProjectionRequest::All,
    );
    let source = prepared_dispatch::prepare_source(&request, policy()).unwrap();
    let session = source.retained_session();
    let baseline = session.snapshot().reserved_without_source_segment_cache();
    for format in [Format::Jsonl, Format::ArrowIpc] {
        let path = fixture.0.join(format!("complete.{}", format.as_str()));
        let report = prepared_dispatch::try_write_source(
            &request,
            &path,
            format,
            false,
            policy(),
            source.clone(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(report.rows_written, ROWS as u64);
        assert_eq!(session.snapshot().prepared_source_opens, 1);
        assert_eq!(
            session.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
        if format == Format::Jsonl {
            let rows = fs::read_to_string(path)
                .unwrap()
                .lines()
                .map(|line| serde_json::from_str::<Value>(line).unwrap())
                .collect::<Vec<_>>();
            assert_eq!(
                rows,
                (0..ROWS).map(|id| json!({"id":id})).collect::<Vec<_>>()
            );
        } else {
            let reader =
                arrow_ipc::reader::FileReader::try_new(fs::File::open(path).unwrap(), None)
                    .unwrap();
            assert_eq!(
                reader.schema().field(0).data_type(),
                &arrow_schema::DataType::UInt64
            );
            let mut count = 0;
            for batch in reader {
                let batch = batch.unwrap();
                let ids = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::UInt64Array>()
                    .unwrap();
                for id in ids.values() {
                    assert_eq!(*id, count);
                    count += 1;
                }
            }
            assert_eq!(count, ROWS as u64);
        }
    }
}
