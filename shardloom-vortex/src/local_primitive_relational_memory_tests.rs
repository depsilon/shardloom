use super::*;
use crate::{
    query_primitive::VortexSimpleAggregateMeasure,
    relational_query::VortexRelationalAggregate,
    resident_memory_source::{MemoryColumn, MemoryColumnValues, MemorySourceBounds},
};

fn memory_scan(uri: DatasetUri) -> VortexRelationalPlan {
    VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: uri,
        projection: shardloom_plan::ProjectionRequest::All,
        predicate: None,
    })
}

// A window can cross only bound column aliases. These shapes exercise both
// the ordinary declarations and their flat public pipeline representation.
fn nested_range(input: VortexRelationalPlan, compact: bool) -> VortexRelationalPlan {
    use crate::relational_query::{VortexRelationalLimit, VortexRelationalProject};
    use shardloom_core::{ExprId, Expression};

    let limit = |input, offset, count| {
        VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
            input,
            offset,
            count,
        }))
    };
    let input = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: limit(input, 8191, 4096),
        expressions: vec![(
            "renamed".into(),
            Expression::column(ExprId::new("n").unwrap(), ColumnRef::new("n").unwrap()),
        )],
    }));
    let plan = limit(input, 1024, 3);
    if compact {
        plan.compact_streaming()
    } else {
        plan
    }
}

fn assert_exact_range(prepared: &PreparedVortexRelational) {
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            (9215..9218)
                .map(|n| serde_json::json!({"renamed": n}))
                .collect::<Vec<_>>()
        );
        assert_eq!(result.execution.scan_rows_delivered, 3);
        assert!(result.execution.native_io_certificate.is_certified());
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn native_relational_generated_input_seeks_exact_nested_range() {
    let uri = DatasetUri::new("memory://range").unwrap();
    for compact in [false, true] {
        let prepared = prepare_relational_with_schema(policy(), |schemas| {
            schemas.register_memory_source(uri.clone(), |session| {
                ResidentMemorySource::from_int64_range(session, "n", 0, 1, 1_000_003)
            })?;
            Ok(nested_range(memory_scan(uri.clone()), compact))
        })
        .unwrap();
        assert_exact_range(&prepared);
    }
}

#[test]
fn generated_predicate_interval_precedes_materialization_and_releases_credit() {
    use crate::relational_query::VortexRelationalLimit;
    use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};

    for (start, step, bound, op, offset, count, expected) in [
        (
            0,
            1,
            89_992,
            ComparisonOp::Gt,
            2,
            3,
            vec![89_995, 89_996, 89_997],
        ),
        (200_000, -2, 16, ComparisonOp::LtEq, 1, 2, vec![14, 12]),
        (0, 2, 13, ComparisonOp::Eq, 0, 5, vec![]),
        (0, 1, 99_999, ComparisonOp::GtEq, 1, 5, vec![]),
    ] {
        let prepared = prepare_relational_with_schema(policy(), |schemas| {
            let uri = DatasetUri::new("memory://filtered-sequence")?;
            schemas.register_memory_source(uri.clone(), |session| {
                ResidentMemorySource::from_int64_range(session, "n", start, step, 100_000)
            })?;
            let VortexRelationalPlan::Scan(mut scan) = memory_scan(uri) else {
                unreachable!()
            };
            scan.predicate = Some(PredicateExpr::Compare {
                column: ColumnRef::new("n")?,
                op,
                value: StatValue::Int64(bound),
            });
            Ok(VortexRelationalPlan::Limit(Box::new(
                VortexRelationalLimit {
                    input: VortexRelationalPlan::Scan(scan),
                    count,
                    offset,
                },
            )))
        })
        .unwrap();
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(prepared.collect_jsonl(&cancelled).is_err());
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                expected
                    .iter()
                    .map(|n| serde_json::json!({"n":n}))
                    .collect::<Vec<_>>()
            );
            assert_eq!(result.execution.scan_rows_delivered, expected.len() as u64);
            let effects = &result.execution.native_io_certificate.side_effects;
            assert_eq!(effects.data_read, !expected.is_empty());
            assert_eq!(effects.data_decoded, !expected.is_empty());
            let certificate = &result.execution.native_io_certificate;
            assert!(certificate.is_certified());
            assert_eq!(
                certificate.adapter_fidelity_report.adapter_id,
                "shardloom.resident_vortex.json_sink.v1"
            );
            assert_eq!(
                certificate.source_capability_report.adapter_id,
                format!(
                    "shardloom.native_relational.vortex_{}",
                    crate::UPSTREAM_VORTEX_PROVIDER_VERSION
                        .trim_start_matches('=')
                        .replace('.', "_")
                )
            );
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[test]
fn native_relational_execution_bound_input_seeks_exact_nested_range() {
    let uri = DatasetUri::new("memory://resolved_range").unwrap();
    for compact in [false, true] {
        let reference = uri.clone();
        let prepared = prepare_relational_with_dynamic_inputs(
            std::slice::from_ref(&uri),
            policy(),
            4096,
            |schemas| {
                schemas.register_memory_source(uri.clone(), |session| {
                    ResidentMemorySource::from_int64_range(session, "n", 0, 1, 32_769)
                })
            },
            move |schemas| {
                let (source, columns) = schemas.resolve_output(&memory_scan(reference.clone()))?;
                assert_eq!(columns, ["n"]);
                Ok(nested_range(source, compact))
            },
        )
        .unwrap();
        assert_exact_range(&prepared);
    }
}

#[test]
fn native_relational_file_seeks_exact_nested_range_and_rechecks_generation() {
    let fixture = Fixture::new(
        single("n", PrimitiveArray::from_iter(0_i64..32_769).into_array()),
        4096,
    );
    for compact in [false, true] {
        let prepared =
            prepare_relational(&nested_range(fixture.scan(), compact), policy()).unwrap();
        assert_exact_range(&prepared);
        fixture.replace();
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
    }
}

#[cfg(feature = "vortex-write")]
#[test]
fn native_relational_owned_input_seeks_exact_nested_range() {
    use crate::owned_array_source::OwnedArraySourceBounds;
    let uri = DatasetUri::new("memory://owned").unwrap();
    for compact in [false, true] {
        let session = ResidentVortexSession::new(
            policy().resource_envelope.memory_budget_bytes,
            policy().resource_envelope.max_parallelism,
        )
        .unwrap();
        let source = ResidentMemorySource::from_int64_range(&session, "n", 0, 1, 32_769).unwrap();
        let owned = source
            .prepare_projection(&["n"], None, None)
            .unwrap()
            .execute_arrays()
            .unwrap()
            .into_owned_array_source(
                OwnedArraySourceBounds::default(),
                &CancellationToken::default(),
            )
            .unwrap();
        let prepared = prepare_relational_with_schema_in_session(policy(), &session, |schemas| {
            schemas.register_owned_array_source(uri.clone(), owned)?;
            Ok(nested_range(memory_scan(uri.clone()), compact))
        })
        .unwrap();
        assert_exact_range(&prepared);
    }
}

fn repeated_union(uri: &DatasetUri, levels: usize) -> VortexRelationalPlan {
    if levels == 0 {
        return memory_scan(uri.clone());
    }
    VortexRelationalPlan::Set(Box::new(crate::relational_query::VortexRelationalSet {
        left: repeated_union(uri, levels - 1),
        right: repeated_union(uri, levels - 1),
        kind: crate::relational_query::VortexRelationalSetKind::UnionAll,
    }))
}

#[test]
fn native_relational_tiny_output_batches_do_not_expand_full_file_split_metadata() {
    const ROWS: usize = 65_539;
    const GRANT: u64 = 512 << 10;
    let source = vortex::array::arrays::StructArray::new(
        ["n"].into(),
        vec![vortex::array::arrays::ConstantArray::new(7_i64, ROWS).into_array()],
        ROWS,
        vortex::array::validity::Validity::NonNullable,
    )
    .into_array();
    let fixture = Fixture::new(source, ROWS);
    let mut resources = policy();
    resources.resource_envelope.memory_budget_bytes = GRANT;
    let prepared = prepare_relational(&fixture.scan(), resources).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let mut rows = 0;
    let result = prepared
        .for_each_json_batch(&CancellationToken::default(), 1, 1024, |batch| {
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(batch.values_json.value()).unwrap(),
                serde_json::json!([{"n":7}])
            );
            rows += 1;
            Ok(())
        })
        .unwrap();
    assert_eq!(rows, ROWS);
    assert_eq!(result.output_rows, ROWS as u64);
    assert_eq!(result.scan_rows_delivered, ROWS as u64);
    assert!(result.runtime.memory.peak_reserved_bytes <= GRANT);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn native_relational_plan_node_count_grows_under_shared_metadata_admission() {
    let uri = DatasetUri::new("memory://many-operators").unwrap();
    let plan = repeated_union(&uri, 7); // 128 scans and 127 set operators.
    let prepared = prepare_relational_with_schema(policy(), |schemas| {
        schemas.register_memory_source(uri.clone(), |session| {
            ResidentMemorySource::from_columns(
                session,
                &[MemoryColumn {
                    name: "n",
                    values: MemoryColumnValues::Int64(&[Some(1), None, Some(-1)]),
                }],
                MemorySourceBounds::default(),
            )
        })?;
        Ok(plan.clone())
    })
    .unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = (0..128)
        .flat_map(|_| {
            [
                serde_json::json!({"n":1}),
                serde_json::json!({"n":null}),
                serde_json::json!({"n":-1}),
            ]
        })
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&result), expected);
    assert_eq!(result.execution.prepared_sources, 1);
    assert_eq!(result.execution.runtime.prepared_source_opens, 0);
    assert_eq!(result.execution.runtime.completed_executions, 1);
    drop(result);
    drop(prepared);

    let session = ResidentVortexSession::new(128 << 10, 1).unwrap();
    let retained = session.memory().reserve(2048).unwrap();
    let mut binder = super::super::bind::Binder::new(&session).unwrap();
    binder
        .register_memory_source(uri, |session| {
            ResidentMemorySource::from_int64_range(session, "n", 0, 1, 3)
        })
        .unwrap();
    let error = binder.bind(&plan, 0).err().unwrap().to_string();
    assert!(error.contains("memory reservation denied"), "{error}");
    assert!(session.snapshot().memory.denied_reservations > 0);
    drop(binder);
    assert_eq!(session.snapshot().memory.reserved_bytes, retained.bytes());
    drop(retained);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn native_relational_long_names_are_exact_and_admitted_before_plan_copying() {
    let uri = DatasetUri::new("memory://long-plan-name").unwrap();
    let alias = "長い列名".repeat(1024);
    let plan =
        VortexRelationalPlan::Project(Box::new(crate::relational_query::VortexRelationalProject {
            input: memory_scan(uri.clone()),
            expressions: vec![(
                alias.clone(),
                shardloom_core::Expression::column(
                    shardloom_core::ExprId::new("long-name-input").unwrap(),
                    ColumnRef::new("n").unwrap(),
                ),
            )],
        }));
    let prepared = prepare_relational_with_schema(policy(), |schemas| {
        schemas.register_memory_source(uri.clone(), |session| {
            ResidentMemorySource::from_int64_range(session, "n", -1, 1, 3)
        })?;
        Ok(plan.clone())
    })
    .unwrap();
    let retained_bytes = prepared.snapshot().reserved_without_source_segment_cache();
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            result.execution.output_columns,
            std::slice::from_ref(&alias)
        );
        assert_eq!(
            json_rows(&result),
            [-1, 0, 1].map(|value| serde_json::Value::Object(
                [(alias.clone(), serde_json::json!(value))]
                    .into_iter()
                    .collect()
            ))
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            retained_bytes
        );
    }
    drop(prepared);

    let session = ResidentVortexSession::new(128 << 10, 1).unwrap();
    let retained = session.memory().reserve(2048).unwrap();
    let mut binder = super::super::bind::Binder::new(&session).unwrap();
    binder
        .register_memory_source(uri, |session| {
            ResidentMemorySource::from_int64_range(session, "n", -1, 1, 3)
        })
        .unwrap();
    let error = binder.bind(&plan, 0).err().unwrap().to_string();
    assert!(error.contains("memory reservation denied"), "{error}");
    assert!(session.snapshot().memory.denied_reservations > 0);
    drop(binder);
    assert_eq!(session.snapshot().memory.reserved_bytes, retained.bytes());
    drop(retained);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);
}

#[test]
fn native_relational_memory_range_uses_shared_reductions_without_file_preparation() {
    const ROWS: usize = 1_000_017;
    let mut bounded = policy();
    bounded.resource_envelope.memory_budget_bytes = 4 << 20;
    let uri = DatasetUri::new("memory://range").unwrap();
    let prepared = prepare_relational_with_schema(bounded, |schemas| {
        schemas.register_memory_source(uri.clone(), |session| {
            ResidentMemorySource::from_int64_range(
                session,
                "n",
                i64::try_from(ROWS - 1).unwrap(),
                -1,
                ROWS,
            )
        })?;
        assert_eq!(schemas.source_columns(&uri)?, ["n"]);
        Ok(VortexRelationalPlan::Aggregate(Box::new(
            VortexRelationalAggregate {
                input: memory_scan(uri),
                group_by: vec![],
                grouping_sets: None,
                measures: ["count", "sum", "min", "max"]
                    .into_iter()
                    .map(|function| {
                        VortexSimpleAggregateMeasure::new(
                            function,
                            Some(ColumnRef::new("n").unwrap()),
                            function.into(),
                        )
                    })
                    .collect(),
            },
        )))
    })
    .unwrap();
    let rows_float = f64::from(u32::try_from(ROWS).unwrap());
    for execution in 1..=2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            [
                serde_json::json!({"count":ROWS,"sum":rows_float*(rows_float-1.0)/2.0,"min":0,"max":ROWS-1})
            ]
        );
        assert_eq!(result.execution.prepared_sources, 1);
        assert_eq!(result.execution.runtime.prepared_source_opens, 0);
        assert_eq!(result.execution.runtime.completed_executions, execution);
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(result.execution.runtime.memory.peak_reserved_bytes <= 4 << 20);
    }
}

#[test]
fn native_relational_resident_demand_keeps_hidden_filters_and_drops_unused_columns() {
    use crate::relational_query::{VortexRelationalFilter, VortexRelationalProject};
    use shardloom_core::{ComparisonOp, ExprId, Expression, ExpressionKind, ScalarValue};
    let column =
        |name: &str| Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap());
    let uri = DatasetUri::new("memory://narrow").unwrap();
    for compact in [false, true] {
        let prepared = prepare_relational_with_schema(policy(), |schemas| {
            schemas.register_memory_source(uri.clone(), |session| {
                ResidentMemorySource::from_columns(
                    session,
                    &[
                        MemoryColumn {
                            name: "key",
                            values: MemoryColumnValues::Int64(&[None, Some(4), Some(-1), Some(3)]),
                        },
                        MemoryColumn {
                            name: "payload",
                            values: MemoryColumnValues::Int64(&[
                                Some(12),
                                None,
                                Some(99),
                                Some(42),
                            ]),
                        },
                        MemoryColumn {
                            name: "unused",
                            values: MemoryColumnValues::Int64(&[Some(0), None, None, Some(6)]),
                        },
                    ],
                    MemorySourceBounds::default(),
                )
            })?;
            let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
                input: memory_scan(uri.clone()),
                predicate: Expression::new(
                    ExprId::new("positive")?,
                    ExpressionKind::Compare {
                        left: Box::new(column("key")),
                        op: ComparisonOp::Gt,
                        right: Box::new(Expression::literal(
                            ExprId::new("zero")?,
                            ScalarValue::Int64(0),
                        )),
                    },
                ),
            }));
            let plan = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
                input: filtered,
                expressions: vec![("out".into(), column("payload"))],
            }));
            Ok(if compact {
                plan.compact_streaming()
            } else {
                plan
            })
        })
        .unwrap();
        let baseline = prepared.snapshot().memory.reserved_bytes;
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [
                    serde_json::json!({"out":null}),
                    serde_json::json!({"out":42})
                ]
            );
            assert_eq!(result.execution.scan_rows_delivered, 2);
            assert!(result.execution.native_io_certificate.is_certified());
            drop(result);
            assert_eq!(prepared.snapshot().memory.reserved_bytes, baseline);
        }
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("expected static binding")
        };
        let mut node: &Node = root;
        loop {
            node = match &node.kind {
                NodeKind::Project { input, .. } | NodeKind::Pipeline { input, .. } => input,
                NodeKind::Scan {
                    source: ScanSource::Memory(projection),
                    plan,
                    ..
                } => {
                    assert!(plan.filter.is_some());
                    assert_eq!(projection.projected_columns(), ["payload"]);
                    break;
                }
                _ => panic!("expected a bound physical predicate"),
            };
        }
    }
}

#[test]
fn native_relational_memory_scan_preserves_nulls_empty_schema_and_native_predicates() {
    for values in [
        vec![Some(1_i64), None, Some(3), Some(3)],
        vec![],
        vec![None, None],
    ] {
        let uri = DatasetUri::new("memory://rows").unwrap();
        let prepared = prepare_relational_with_schema(policy(), |schemas| {
            schemas.register_memory_source(uri.clone(), |session| {
                ResidentMemorySource::from_columns(
                    session,
                    &[MemoryColumn {
                        name: "n",
                        values: MemoryColumnValues::Int64(&values),
                    }],
                    MemorySourceBounds::default(),
                )
            })?;
            let VortexRelationalPlan::Scan(mut scan) = memory_scan(uri) else {
                unreachable!()
            };
            scan.predicate = Some(shardloom_core::PredicateExpr::Compare {
                column: ColumnRef::new("n").unwrap(),
                op: shardloom_core::ComparisonOp::Gt,
                value: shardloom_core::StatValue::Int64(1),
            });
            Ok(VortexRelationalPlan::Scan(scan))
        })
        .unwrap();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let expected: Vec<_> = values
            .into_iter()
            .flatten()
            .filter(|value| *value > 1)
            .map(|value| serde_json::json!({"n":value}))
            .collect();
        assert_eq!(json_rows(&result), expected);
        assert_eq!(result.execution.output_columns, ["n"]);
        assert_eq!(result.execution.runtime.prepared_source_opens, 0);
    }
}

#[test]
fn native_relational_memory_admission_rejects_foreign_ownership_and_invalid_ranges() {
    let other = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let foreign = ResidentMemorySource::from_int64_range(&other, "n", 0, 1, 1).unwrap();
    let denied = prepare_relational_with_schema(policy(), |schemas| {
        let uri = DatasetUri::new("memory://foreign").unwrap();
        schemas.register_memory_source(uri.clone(), |_| Ok(foreign))?;
        Ok(memory_scan(uri))
    });
    assert!(denied.is_err());
    for (start, step, rows) in [
        (i64::MAX, 1, 2),
        (i64::MIN, -1, 2),
        (0, 0, 1),
        (0, 1, usize::MAX),
    ] {
        assert!(ResidentMemorySource::from_int64_range(&other, "n", start, step, rows).is_err());
    }
    let extreme =
        ResidentMemorySource::from_int64_range(&other, "n", i64::MIN, i64::MAX, 3).unwrap();
    let result = extreme
        .prepare_projection(&["n"], None, None)
        .unwrap()
        .execute()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(result.values_json.value()).unwrap(),
        serde_json::json!([{ "n": i64::MIN }, { "n": -1 }, { "n": i64::MAX - 1 }])
    );
}

#[test]
fn native_relational_memory_and_file_inputs_share_join_state_and_generation_checks() {
    let fixture = Fixture::new(
        StructArray::try_new(
            FieldNames::from(["n", "value"]),
            vec![
                PrimitiveArray::from_iter([1_i64, 1, 3]).into_array(),
                PrimitiveArray::from_iter([10_i64, 11, 30]).into_array(),
            ],
            3,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array(),
        1,
    );
    let uri = DatasetUri::new("memory://left").unwrap();
    let prepared = prepare_relational_with_schema(policy(), |schemas| {
        schemas.register_memory_source(uri.clone(), |session| {
            ResidentMemorySource::from_int64_range(session, "n", 0, 1, 3)
        })?;
        Ok(VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: memory_scan(uri),
            right: fixture.scan(),
            kind: JoinKind::Left,
            condition: None,
            keys: vec![VortexRelationalJoinKey {
                left: ColumnRef::new("n")?,
                right: ColumnRef::new("n")?,
            }],
            columns: vec![
                VortexRelationalJoinColumn {
                    side: Side::Left,
                    column: ColumnRef::new("n")?,
                    output_column: "n".into(),
                },
                VortexRelationalJoinColumn {
                    side: Side::Right,
                    column: ColumnRef::new("value")?,
                    output_column: "value".into(),
                },
            ],
        })))
    })
    .unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        vec![
            serde_json::json!({"n":0,"value":null}),
            serde_json::json!({"n":1,"value":10}),
            serde_json::json!({"n":1,"value":11}),
            serde_json::json!({"n":2,"value":null}),
        ]
    );
    assert_eq!(result.execution.prepared_sources, 2);
    assert_eq!(result.execution.runtime.prepared_source_opens, 1);
    fixture.replace();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
}

#[cfg(feature = "universal-format-io")]
#[test]
fn native_relational_memory_uses_all_shared_output_adapters() {
    use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;
    let fixture = Fixture::new(keyed(&[], &[]), 1);
    let uri = DatasetUri::new("memory://writer").unwrap();
    let prepared = prepare_relational_with_schema(policy(), |schemas| {
        schemas.register_memory_source(uri.clone(), |session| {
            ResidentMemorySource::from_columns(
                session,
                &[MemoryColumn {
                    name: "n",
                    values: MemoryColumnValues::Int64(&[Some(1), None, Some(i64::MAX)]),
                }],
                MemorySourceBounds::default(),
            )
        })?;
        Ok(memory_scan(uri))
    })
    .unwrap();
    let dtype = DType::struct_(
        [("n", DType::Primitive(PType::I64, Nullability::Nullable))],
        Nullability::NonNullable,
    );
    let targets = [
        Format::Vortex,
        Format::Json,
        Format::Jsonl,
        Format::Csv,
        Format::Parquet,
        Format::ArrowIpc,
        Format::Avro,
        Format::Orc,
    ]
    .into_iter()
    .enumerate()
    .map(|(index, format)| (fixture.0.join(format!("output-{index}")), format))
    .collect::<Vec<_>>();
    let written = prepared.write_many(&targets, false).unwrap();
    assert_eq!(written.len(), targets.len());
    assert_eq!(prepared.snapshot().completed_executions, 1);
    for ((output, format), written) in targets.iter().zip(written) {
        let format = *format;
        assert_eq!(written.output.rows_written, 3);
        assert_eq!(written.output.output_path, output.display().to_string());
        assert_eq!(written.execution.runtime.prepared_source_opens, 0);
        if format == Format::Csv {
            assert_eq!(
                fs::read_to_string(output).unwrap(),
                "n\n1\n\"\"\n9223372036854775807\n"
            );
            continue;
        }
        assert_eq!(
            writer_tests::read_rows(output, format, &dtype),
            vec![
                serde_json::json!({"n":1}),
                serde_json::json!({"n":null}),
                serde_json::json!({"n":i64::MAX}),
            ]
        );
    }
}

#[cfg(feature = "universal-format-io")]
#[test]
#[allow(clippy::too_many_lines)] // One wide-schema contract checks every destination and exact complete readback.
fn native_relational_wide_memory_projection_collects_and_reopens_all_destinations() {
    use crate::local_primitives::VortexLocalPrimitiveRowExportFormat as Format;
    const WIDTH: usize = 4097;
    let fixture = Fixture::new(keyed(&[], &[]), 1);
    let names = (0..WIDTH)
        .map(|index| format!("c{index}"))
        .collect::<Vec<_>>();
    let uri = DatasetUri::new("memory://wide-writer").unwrap();
    let mut admitted = policy();
    admitted.resource_envelope.memory_budget_bytes = 256 << 20;
    let prepared = prepare_relational_with_schema(admitted, |schemas| {
        schemas.register_memory_source(uri.clone(), |session| {
            let columns = names
                .iter()
                .map(|name| MemoryColumn {
                    name,
                    values: MemoryColumnValues::Int64(&[Some(i64::MIN), None, Some(i64::MAX)]),
                })
                .collect::<Vec<_>>();
            ResidentMemorySource::from_columns(session, &columns, MemorySourceBounds::default())
        })?;
        Ok(VortexRelationalPlan::Project(Box::new(
            crate::relational_query::VortexRelationalProject {
                input: memory_scan(uri),
                expressions: names
                    .iter()
                    .rev()
                    .map(|name| {
                        (
                            name.clone(),
                            shardloom_core::Expression::column(
                                shardloom_core::ExprId::new(name).unwrap(),
                                ColumnRef::new(name).unwrap(),
                            ),
                        )
                    })
                    .collect(),
            },
        )))
    })
    .unwrap();
    let expected = [Some(i64::MIN), None, Some(i64::MAX)]
        .into_iter()
        .map(|value| {
            serde_json::Value::Object(
                names
                    .iter()
                    .map(|name| (name.clone(), serde_json::json!(value)))
                    .collect(),
            )
        })
        .collect::<Vec<_>>();
    let dtype = DType::struct_(
        names.iter().rev().map(|name| {
            (
                name.as_str(),
                DType::Primitive(PType::I64, Nullability::Nullable),
            )
        }),
        Nullability::NonNullable,
    );
    let collected = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&collected), expected);
    drop(collected);
    for (index, format) in writer_tests::FORMATS.into_iter().enumerate() {
        let output = fixture.0.join(format!("wide-{index}"));
        let written = prepared.write(&output, format, false).unwrap();
        assert_eq!(written.output.rows_written, 3);
        if format == Format::Parquet {
            let metadata = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                fs::File::open(&output).unwrap(),
            )
            .unwrap()
            .metadata()
            .clone();
            for group in metadata.row_groups() {
                for column in group.columns() {
                    assert_eq!(column.compression(), parquet::basic::Compression::SNAPPY);
                    assert!(!column.encodings().any(|encoding| matches!(
                        encoding,
                        parquet::basic::Encoding::PLAIN_DICTIONARY
                            | parquet::basic::Encoding::RLE_DICTIONARY
                    )));
                }
            }
        }
        if format == Format::Csv {
            let csv = fs::read_to_string(&output).unwrap();
            let mut lines = csv.lines();
            assert_eq!(
                lines.next().unwrap(),
                names.iter().rev().cloned().collect::<Vec<_>>().join(",")
            );
            for value in [i64::MIN.to_string(), String::new(), i64::MAX.to_string()] {
                assert_eq!(lines.next().unwrap(), vec![value; WIDTH].join(","));
            }
            assert!(lines.next().is_none());
        } else {
            assert_eq!(
                writer_tests::read_rows(&output, format, &dtype),
                expected,
                "{format:?}"
            );
        }
    }
}
