//! Source admission, completion and failure controls for parent join demand.

use super::*;
use crate::relational_query::{
    VortexRelationalAsOfJoin, VortexRelationalAsOfOptions, VortexRelationalFrameFunction,
    VortexRelationalWindow, VortexRelationalWindowExpression, VortexRelationalWindowFunction,
};

#[test]
fn parquet_join_demand_window_row_population_preserves_source_scope() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    right.corrupt_chunk(3, 2);
    for project_input in [false, true] {
        let VortexRelationalPlan::Join(mut join) = joined(&left, &right, JoinKind::Cross) else {
            unreachable!()
        };
        join.right = VortexRelationalPlan::Window(Box::new(VortexRelationalWindow {
            input: if project_input {
                project(
                    right.scan(&[], None),
                    &[("text", "text"), ("n", "n"), ("other", "other")],
                )
            } else {
                right.scan(&[], None)
            },
            columns: ["n", "other", "text"]
                .map(|name| ColumnRef::new(name).unwrap())
                .to_vec(),
            expressions: vec![VortexRelationalWindowExpression {
                output_column: "ordinal".into(),
                function: VortexRelationalWindowFunction::Framed(
                    VortexRelationalFrameFunction::Aggregate(Box::new(
                        VortexSimpleAggregateMeasure::new("count", None, "ordinal".into()),
                    )),
                ),
                partition_by: vec![],
                order_by: vec![],
                frame: None,
            }],
        }));
        let prepared = prepare(
            &[&left, &right],
            &aggregate(VortexRelationalPlan::Join(join), false),
        );
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), vec![json!({"rows":256})]);
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_projected_columns, 2);
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        drop(result);
        prepared
            .session
            .shared_memory_pool()
            .reclaim_optional_memory();
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn parquet_join_demand_checks_each_source_generation_after_final_consumer() {
    for replace_right in [false, true] {
        let left = ParquetFixture::new();
        let right = ParquetFixture::new();
        let plan = project(
            joined(&left, &right, JoinKind::Inner),
            &[("left_other", "value")],
        );
        let prepared = prepare(&[&left, &right], &plan);
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let fixture = if replace_right { &right } else { &left };
        let mut replaced = false;
        let result = prepared.for_each_batch(&CancellationToken::default(), |_, _| {
            if !replaced {
                let replacement = fixture.0.join("replacement.parquet");
                fs::copy(fixture.path(), &replacement).unwrap();
                fs::rename(replacement, fixture.path()).unwrap();
                replaced = true;
            }
            Ok(())
        });
        assert!(replaced && result.is_err());
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        let result = prepare(&[&left, &right], &plan)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            (100..116)
                .map(|value| json!({"value":value}))
                .collect::<Vec<_>>()
        );
    }
}

#[test]
fn parquet_join_demand_keeps_computed_projection_first_error_order() {
    for overflow_first in [false, true] {
        let left = ParquetFixture::new();
        let right = ParquetFixture::new();
        let computed = |op, value| {
            Expression::new(
                ExprId::new("failure").unwrap(),
                ExpressionKind::Binary {
                    left: Box::new(column("n")),
                    op,
                    right: Box::new(Expression::literal(
                        ExprId::new("constant").unwrap(),
                        ScalarValue::Int64(value),
                    )),
                },
            )
        };
        let mut failures = vec![
            (
                "division".into(),
                computed(shardloom_core::BinaryOp::Divide, 0),
            ),
            (
                "overflow".into(),
                computed(shardloom_core::BinaryOp::Add, i64::MAX),
            ),
        ];
        if overflow_first {
            failures.reverse();
        }
        let VortexRelationalPlan::Join(mut join) = joined(&left, &right, JoinKind::Inner) else {
            unreachable!()
        };
        let mut expressions = ["n", "other", "text"]
            .map(|name| (name.into(), column(name)))
            .to_vec();
        expressions.extend(failures);
        let projected = |input| {
            VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
                input,
                expressions: expressions.clone(),
            }))
        };
        let expected = if overflow_first {
            "overflow"
        } else {
            "division by zero"
        };
        let check = |prepared: PreparedVortexRelational| {
            let initial = prepared.snapshot().reserved_without_source_segment_cache();
            let error = prepared
                .collect_jsonl(&CancellationToken::default())
                .err()
                .expect("unselected computations must still execute")
                .to_string();
            assert!(error.contains(expected), "{error}");
            assert_eq!(prepared.snapshot().completed_executions, 0);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        };
        join.right = projected(right.scan(&[], None));
        check(prepare(
            &[&left, &right],
            &aggregate(VortexRelationalPlan::Join(join.clone()), false),
        ));

        // Even a probe with no matches must run its expressions in order.
        let fact = prepared_join_payload_fixture(&[99], &[1.]);
        join.left = projected(fact.scan());
        join.right = right.scan(&[], None);
        let plan = aggregate(VortexRelationalPlan::Join(join), false);
        for declaration in [plan.clone(), plan.compact_streaming()] {
            check(prepare(&[&right], &declaration));
        }
    }
}

#[test]
fn parquet_join_demand_keeps_unrelated_metadata_count_validation_scope() {
    let fixture = ParquetFixture::new();
    fixture.corrupt_chunk(3, 2);
    let plan = aggregate(
        project(fixture.scan(&[], None), &[("text", "text"), ("n", "n")]),
        false,
    );
    let prepared = fixture.prepare(&plan);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), vec![json!({"rows":16})]);
    let report = result.execution.input.as_ref().unwrap();
    assert_eq!(report.columnar_projected_columns, 0);
    assert_eq!(report.metadata_count_sources, 1);
    assert_eq!(report.metadata_count_rows, 16);
    assert_eq!(report.columnar_rows_decoded, 0);
    assert_eq!(report.columnar_data_read_bytes, 0);
}

#[test]
fn parquet_join_demand_row_field_requirement_stops_at_computed_projection() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    right.corrupt_chunk(3, 2);
    for kind in [JoinKind::Inner, JoinKind::Cross] {
        let VortexRelationalPlan::Join(mut join) = joined(&left, &right, kind) else {
            unreachable!()
        };
        join.right = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
            input: project(right.scan(&[], None), &[("text", "text"), ("n", "n")]),
            expressions: [("n", 0), ("other", 100), ("text", 0)]
                .into_iter()
                .map(|(name, value)| {
                    (
                        name.to_owned(),
                        Expression::literal(ExprId::new(name).unwrap(), ScalarValue::Int64(value)),
                    )
                })
                .collect(),
        }));
        let prepared = prepare(
            &[&left, &right],
            &aggregate(VortexRelationalPlan::Join(join), false),
        );
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(
            json_rows(&result),
            vec![json!({"rows":if kind == JoinKind::Cross {256} else {16}})]
        );
        assert_eq!(
            result
                .execution
                .input
                .as_ref()
                .unwrap()
                .columnar_projected_columns,
            2
        );
    }
}

#[test]
fn parquet_join_asof_preserves_ordering_dependencies_with_one_requested_payload() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    let VortexRelationalPlan::Join(join) = joined(&left, &right, JoinKind::Left) else {
        unreachable!()
    };
    let asof = VortexRelationalPlan::AsOfJoin(Box::new(VortexRelationalAsOfJoin {
        right_valid_from: None,
        left: join.left,
        right: join.right,
        by: vec![],
        on: join.keys[0].clone(),
        options: VortexRelationalAsOfOptions::default(),
        columns: join.columns,
    }));
    let plan = project(asof, &[("right_other", "value")]);
    let prepared = prepare(&[&left, &right], &plan);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        (100..116)
            .map(|value| json!({"value":value}))
            .collect::<Vec<_>>()
    );
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_projected_columns,
        3
    );
}

#[test]
fn parquet_join_cancellation_consumer_failure_pressure_and_fresh_retry_release_owners() {
    let left = ParquetFixture::new();
    let right = ParquetFixture::new();
    let plan = project(
        joined(&left, &right, JoinKind::Left),
        &[("right_text", "value")],
    );
    let prepared = prepare(&[&left, &right], &plan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let cancellation = CancellationToken::default();
    let error = prepared
        .for_each_batch(&cancellation, |_, _| {
            cancellation.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("cancelled"));
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let error = prepared
        .for_each_batch(&CancellationToken::default(), |_, _| {
            Err(failed("join demand consumer sentinel"))
        })
        .err()
        .unwrap();
    assert!(error.to_string().contains("join demand consumer sentinel"));
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let pressure = prepared
        .session
        .memory()
        .reserve(prepared.snapshot().memory.limit_bytes - initial - 4096)
        .unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    drop(pressure);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    assert_eq!(prepared.snapshot().completed_executions, 0);
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result).len(), 16);
    drop(result);
    prepared
        .session
        .shared_memory_pool()
        .reclaim_optional_memory();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn parquet_join_demand_preserves_prepared_vortex_payload_validation_barrier() {
    let left = ParquetFixture::new();
    let right = Fixture::new(
        StructArray::new(
            FieldNames::from(["n", "other", "text"]),
            vec![
                PrimitiveArray::from_iter([0_i64, 1]).into_array(),
                PrimitiveArray::from_iter([100_i64, 101]).into_array(),
                PrimitiveArray::from_iter([1.0_f64, f64::NAN]).into_array(),
            ],
            2,
            Validity::NonNullable,
        )
        .into_array(),
        1,
    );
    let VortexRelationalPlan::Join(mut join) = joined(&left, &left, JoinKind::Inner) else {
        unreachable!()
    };
    join.right = right.scan();
    let plan = aggregate(VortexRelationalPlan::Join(join), false);
    let prepared = prepare(&[&left], &plan);
    let initial = prepared.snapshot().reserved_without_source_segment_cache();
    let error = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(
        error.to_string().contains("finite declared dtype"),
        "{error}"
    );
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        initial
    );
}

#[path = "local_primitive_relational_held_text_tests.rs"]
mod held_text;

#[path = "local_primitive_relational_source_demand_join_temporal_tests.rs"]
mod temporal_tests;

fn prepared_join_payload_fixture(keys: &[i64], values: &[f64]) -> Fixture {
    prepared_join_field_fixture(
        keys,
        PrimitiveArray::from_iter(values.iter().copied()).into_array(),
    )
}

fn prepared_join_field_fixture(keys: &[i64], values: ArrayRef) -> Fixture {
    Fixture::new(
        StructArray::new(
            FieldNames::from(["n", "other", "text"]),
            vec![
                PrimitiveArray::from_iter(keys.iter().copied()).into_array(),
                PrimitiveArray::from_iter(keys.iter().map(|key| key + 100)).into_array(),
                values,
            ],
            keys.len(),
            Validity::NonNullable,
        )
        .into_array(),
        1,
    )
}

fn join_validation_file(statistics: bool, values: ArrayRef) -> Fixture {
    use vortex::array::stats::Stat;
    let array = StructArray::new(
        FieldNames::from(["n", "other", "text"]),
        vec![
            PrimitiveArray::from_iter([7_i64, 1, 8]).into_array(),
            PrimitiveArray::from_iter([70_i64, 10, 80]).into_array(),
            values,
        ],
        3,
        Validity::NonNullable,
    )
    .into_array();
    Fixture::with_strategy_statistics(
        array,
        3,
        vec![],
        crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(1),
        if statistics {
            vec![Stat::Min, Stat::Max, Stat::NullCount, Stat::NaNCount]
        } else {
            vec![]
        },
    )
}

#[test]
fn prepared_join_cannot_borrow_a_decimal_proof_from_the_other_file() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let decimal = |last| {
        let dtype = DecimalDType::new(4, 2);
        if !(-9999..=9999).contains(&last) {
            return crate::native_provider_memory::decimal::fixture(
                vortex::buffer::Buffer::copy_from([9999_i128, 0, last]),
                dtype,
                vortex::array::validity::Validity::from_iter([true, false, true]),
            );
        }
        DecimalArray::from_option_iter([Some(9999_i128), None, Some(last)], dtype).into_array()
    };
    let valid = join_validation_file(true, decimal(-9999));
    for value in [-10000, 10000] {
        let invalid = join_validation_file(false, decimal(value));
        for (left, right) in [(&valid, &invalid), (&invalid, &valid)] {
            let plan = aggregate(join_scans(left.scan(), right.scan(), JoinKind::Inner), true);
            let operation = prepare(&[], &plan);
            let baseline = operation.snapshot().reserved_without_source_segment_cache();
            for _ in 0..2 {
                let error = operation
                    .collect_jsonl(&CancellationToken::default())
                    .err()
                    .unwrap();
                assert!(error.to_string().contains("precision"), "{error}");
                assert_eq!(operation.snapshot().completed_executions, 0);
                assert_eq!(
                    operation.snapshot().reserved_without_source_segment_cache(),
                    baseline
                );
            }
        }
    }
}

#[test]
fn prepared_join_reads_only_keys_outputs_and_unproved_validation_fields() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let decimal =
        |values| DecimalArray::from_option_iter(values, DecimalDType::new(4, 2)).into_array();
    for (left, right) in [
        (
            PrimitiveArray::from_iter([1.0_f64, 2., 3.]).into_array(),
            PrimitiveArray::from_iter([-2.0_f64, -5., -6.]).into_array(),
        ),
        (
            decimal([Some(9999_i128), None, Some(-9999_i128)]),
            decimal([Some(-9999_i128), Some(2), Some(9999)]),
        ),
    ] {
        for (left_stats, right_stats) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let fact = join_validation_file(left_stats, left.clone());
            let build = join_validation_file(right_stats, right.clone());
            let plan = aggregate(join_scans(fact.scan(), build.scan(), JoinKind::Inner), true);
            let operation = prepare(&[], &plan);
            let baseline = operation.snapshot().reserved_without_source_segment_cache();
            for _ in 0..2 {
                let result = operation
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(
                    json_rows(&result),
                    [json!({"rows":3, "sum":160.0, "min":10, "max":80})]
                );
                let certificate = &result.execution.native_io_certificate;
                assert!(certificate.is_certified());
                let mut selections = certificate
                    .file_scans
                    .contracts
                    .iter()
                    .map(|scan| {
                        let mut columns = scan.projected_columns.clone().unwrap();
                        columns.sort();
                        columns
                    })
                    .collect::<Vec<_>>();
                selections.sort();
                let mut expected = vec![
                    if left_stats {
                        vec!["n", "other"]
                    } else {
                        vec!["n", "other", "text"]
                    },
                    if right_stats {
                        vec!["n"]
                    } else {
                        vec!["n", "text"]
                    },
                ];
                expected.sort();
                assert_eq!(
                    selections,
                    expected,
                    "left={left_stats}, right={right_stats}, dtype={}",
                    left.dtype()
                );
                let work = &certificate.join_work.direct_aggregate;
                assert_eq!(work.aggregate_rows, 3);
                assert_eq!(
                    work.validated_cells,
                    3 * (1 + u64::from(!left_stats) + u64::from(!right_stats))
                );
                drop(result);
                assert_eq!(
                    operation.snapshot().reserved_without_source_segment_cache(),
                    baseline
                );
            }
        }
    }
}

#[test]
fn prepared_join_column_swaps_follow_the_physical_field_and_keep_float_checks() {
    let schema = ParquetFixture::new();
    let fact = prepared_join_payload_fixture(&[1, 2], &[1.0, 2.0]);
    for hidden in [f64::NAN, 3.0] {
        let build = prepared_join_payload_fixture(&[1, 2], &[hidden, 4.0]);
        let VortexRelationalPlan::Join(mut join) = joined(&schema, &schema, JoinKind::Inner) else {
            unreachable!()
        };
        let swap = |source| project(source, &[("n", "n"), ("text", "other"), ("other", "text")]);
        join.left = swap(fact.scan());
        join.right = swap(build.scan());
        let plan = aggregate(VortexRelationalPlan::Join(join), false);
        let operation = prepare(&[], &plan);
        let baseline = operation.snapshot().reserved_without_source_segment_cache();
        let result = operation.collect_jsonl(&CancellationToken::default());
        if hidden.is_nan() {
            let error = result
                .err()
                .expect("a renamed hidden non-finite value still fails");
            assert!(
                error.to_string().contains("finite declared dtype"),
                "{error}"
            );
            assert_eq!(operation.snapshot().completed_executions, 0);
        } else {
            let result = result.unwrap();
            assert_eq!(json_rows(&result), [json!({"rows":2})]);
            let scans = &result.execution.native_io_certificate.file_scans.contracts;
            assert_eq!(scans.len(), 2);
            for scan in scans {
                assert_eq!(scan.projected_columns.as_deref().unwrap(), ["n", "text"]);
            }
        }
        assert_eq!(
            operation.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

#[test]
fn prepared_join_payload_mask_cannot_capture_a_later_probe_alias() {
    let fact = prepared_join_payload_fixture(&[1, 2, 3], &[1.0; 3]);
    let dimension = prepared_join_payload_fixture(&[1, 2, 3], &[2.0; 3]);
    let selective = prepared_join_payload_fixture(&[102], &[3.0]);
    let column = |name| ColumnRef::new(name).unwrap();
    let left = |name, output: &str| VortexRelationalJoinColumn {
        side: Side::Left,
        column: column(name),
        output_column: output.to_owned(),
    };
    let join = |input, right, key, columns| {
        VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
            left: input,
            right,
            kind: JoinKind::Inner,
            keys: vec![VortexRelationalJoinKey {
                left: column(key),
                right: column("n"),
            }],
            condition: None,
            columns,
        }))
    };
    for (hidden, alias) in [
        ("n", "visible"),
        ("n", "hidden"),
        ("text", "visible"),
        ("text", "hidden"),
    ] {
        // The integer needs no value check. The float without statistics
        // must still be checked. Neither can capture the renamed probe key.
        let first = join(
            fact.scan(),
            dimension.scan(),
            "n",
            vec![left(hidden, "hidden"), left("other", "payload")],
        );
        let projected = project(first, &[("payload", alias)]);
        let plan = join(
            projected,
            selective.scan(),
            alias,
            vec![left(alias, "matched")],
        );
        let prepared = prepare(&[], &plan);
        let PreparedRoot::Bound(root) = &prepared.root else {
            panic!("bound plan")
        };
        let NodeKind::Join { left, .. } = &root.kind else {
            panic!("second join")
        };
        let NodeKind::Join { spec, .. } = &left.kind else {
            panic!("alias must be absorbed")
        };
        assert_eq!(spec.retained.is_some(), hidden == "text");
        assert_eq!(
            spec.visible_columns().collect::<Vec<_>>(),
            [(alias, Side::Left, "other")]
        );
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), [json!({"matched": 102})], "{alias}");
    }
}

#[test]
fn mixed_vortex_probe_narrows_only_proved_fields_and_keeps_validation() {
    let build = ParquetFixture::new();
    build.corrupt_chunk(0, 2);
    for (kind, rows) in [
        (JoinKind::Inner, 2),
        (JoinKind::Left, 3),
        (JoinKind::Right, 17),
        (JoinKind::Full, 18),
        (JoinKind::LeftSemi, 2),
        (JoinKind::LeftAnti, 1),
    ] {
        let fact = prepared_join_payload_fixture(&[1, 1, 99], &[1., 2., 3.]);
        let VortexRelationalPlan::Join(mut join) = joined(&build, &build, kind) else {
            unreachable!()
        };
        join.left = fact.scan();
        let plan = aggregate(VortexRelationalPlan::Join(join), false);
        let operation = prepare(&[&build], &plan);
        for _ in 0..2 {
            let result = operation
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), [json!({"rows": rows})], "{kind:?}");
            let scans = &result.execution.native_io_certificate.file_scans.contracts;
            assert_eq!(scans.len(), 1);
            assert_eq!(
                scans[0].projected_columns.as_deref().unwrap(),
                ["n", "text"],
                "{kind:?}"
            );
            assert_eq!(
                result
                    .execution
                    .input
                    .as_ref()
                    .unwrap()
                    .columnar_projected_columns,
                1
            );
        }
    }

    for (bad_key, selected) in [(1, true), (99, false)] {
        let fact = prepared_join_payload_fixture(&[1, bad_key], &[1., f64::NAN]);
        let VortexRelationalPlan::Join(mut join) = joined(&build, &build, JoinKind::Inner) else {
            unreachable!()
        };
        join.left = fact.scan();
        let operation = prepare(
            &[&build],
            &aggregate(VortexRelationalPlan::Join(join), false),
        );
        let result = operation.collect_jsonl(&CancellationToken::default());
        if selected {
            let error = result
                .err()
                .expect("hidden matched payload must still fail");
            assert!(
                error.to_string().contains("finite declared dtype"),
                "{error}"
            );
            assert_eq!(operation.snapshot().completed_executions, 0);
        } else {
            assert_eq!(json_rows(&result.unwrap()), [json!({"rows": 1})]);
        }
    }
}

#[test]
fn mixed_vortex_probe_preserves_demand_and_validation_through_unary_stages() {
    use crate::relational_query::VortexRelationalLimit;

    let build = ParquetFixture::new();
    // No consumer needs the private build's text page.
    build.corrupt_chunk(0, 2);
    for hidden in [1.5, f64::NAN] {
        let fact = prepared_join_payload_fixture(&[1, 2, 99, 3], &[0., hidden, 2., 3.]);
        let VortexRelationalPlan::Join(mut join) = joined(&build, &build, JoinKind::Inner) else {
            unreachable!()
        };
        // Swapping the two payload names must not transfer the integer proof
        // to the float. Keep the limit on the input side of the join.
        let renamed = project(
            fact.scan(),
            &[("n", "n"), ("text", "other"), ("other", "text")],
        );
        join.left = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
            input: renamed,
            offset: 0,
            count: 3,
        }));
        let plan = aggregate(VortexRelationalPlan::Join(join), false);
        for declaration in [plan.clone(), plan.compact_streaming()] {
            let operation = prepare(&[&build], &declaration);
            let initial = operation.snapshot().reserved_without_source_segment_cache();
            let result = operation.collect_jsonl(&CancellationToken::default());
            if hidden.is_nan() {
                let error = result.err().expect("the selected hidden float must fail");
                assert!(error.to_string().contains("finite"), "{error}");
                assert_eq!(operation.snapshot().completed_executions, 0);
            } else {
                let result = result.unwrap();
                assert_eq!(json_rows(&result), [json!({"rows":2})]);
                let scans = &result.execution.native_io_certificate.file_scans.contracts;
                assert_eq!(scans.len(), 1);
                assert_eq!(
                    scans[0].projected_columns.as_deref().unwrap(),
                    ["n", "text"]
                );
                assert_eq!(
                    result
                        .execution
                        .input
                        .as_ref()
                        .unwrap()
                        .columnar_projected_columns,
                    1
                );
            }
            assert_eq!(
                operation.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

#[test]
fn mixed_file_join_narrows_only_the_private_input_and_preserves_hidden_keys() {
    for private_left in [true, false] {
        let private = ParquetFixture::new();
        private.corrupt_chunk(0, 2);
        let native = prepared_join_payload_fixture(&[0, 0, 99], &[1.0, 2.0, 3.0]);
        let VortexRelationalPlan::Join(mut join) = joined(&private, &private, JoinKind::Full)
        else {
            unreachable!()
        };
        let (local, hidden, file) = if private_left {
            join.right = native.scan();
            ("left_other", "left_text", "right_other")
        } else {
            join.left = native.scan();
            ("right_other", "right_text", "left_other")
        };
        let joined = VortexRelationalPlan::Join(join);
        let plan = project(joined.clone(), &[(local, "value"), (file, "dimension")]);
        let prepared = prepare(&[&private], &plan);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_projected_columns, 2);
        assert!(input.end_of_input_observed && input.output_ownership_detached);
        let mut rows = json_rows(&result);
        rows.sort_by_key(|row| row["value"].as_i64());
        let mut expected = vec![
            json!({"value": null, "dimension": 199}),
            json!({"value": 100, "dimension": 100}),
            json!({"value": 100, "dimension": 100}),
        ];
        expected.extend((101..116).map(|value| json!({"value": value, "dimension": null})));
        assert_eq!(rows, expected);
        // The very same page must fail as soon as a consumer requires it.
        let demanded = prepare(&[&private], &project(joined, &[(hidden, "text")]));
        assert!(
            demanded
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        assert_eq!(demanded.snapshot().completed_executions, 0);
    }
}

#[test]
fn prepared_join_payload_mask_preserves_selected_and_build_validation_scopes() {
    for mixed_inputs in [false, true] {
        for kind in [
            JoinKind::Inner,
            JoinKind::Left,
            JoinKind::Right,
            JoinKind::Full,
        ] {
            for invalid_matches in [false, true] {
                let left = ParquetFixture::new();
                let native_left =
                    prepared_join_payload_fixture(&(0..16).collect::<Vec<_>>(), &[1.0; 16]);
                let right = prepared_join_payload_fixture(
                    &[0, if invalid_matches { 1 } else { 99 }],
                    &[1.0, f64::NAN],
                );
                let VortexRelationalPlan::Join(mut join) = joined(&left, &left, kind) else {
                    unreachable!()
                };
                if !mixed_inputs {
                    join.left = native_left.scan();
                }
                join.right = right.scan();
                let fixtures = if mixed_inputs {
                    vec![&left]
                } else {
                    Vec::new()
                };
                let prepared = prepare(
                    &fixtures,
                    &aggregate(VortexRelationalPlan::Join(join), false),
                );
                let initial = prepared.snapshot().reserved_without_source_segment_cache();
                #[cfg(debug_assertions)]
                let observation = Observation::start();
                let result = prepared.collect_jsonl(&CancellationToken::default());
                // A mixed streaming operation validates its complete retained build
                // through detach_join_build before matching. Pure prepared inputs
                // keep selected-row validation at output construction.
                if mixed_inputs
                    || invalid_matches
                    || matches!(kind, JoinKind::Right | JoinKind::Full)
                {
                    let error = result
                        .err()
                        .expect("a selected invalid hidden payload must fail");
                    assert!(
                        error.to_string().contains("finite declared dtype"),
                        "{error}"
                    );
                    assert_eq!(prepared.snapshot().completed_executions, 0);
                } else {
                    let rows = if kind == JoinKind::Inner { 1 } else { 16 };
                    let result = result.unwrap();
                    assert_eq!(json_rows(&result), [json!({"rows": rows})]);
                    assert!(result.execution.native_io_certificate.is_certified());
                    let work = result
                        .execution
                        .native_io_certificate
                        .join_work
                        .direct_aggregate;
                    // Inner selects one match. Left also selects the other
                    // fifteen probes with a null build side. Neither may
                    // validate the unselected NaN or copy joined payloads.
                    assert!(work.source_batches_direct > 0);
                    assert_eq!(work.source_batches_declined, 0);
                    assert_eq!(work.aggregate_rows, rows);
                    // Keep the carrier and two unproved floats. The other
                    // non-nullable integers have no selected-value errors.
                    for scan in &result.execution.native_io_certificate.file_scans.contracts {
                        assert_eq!(scan.projected_columns.as_deref().unwrap(), ["n", "text"]);
                    }
                    assert_eq!((work.match_rows, work.validated_cells), (rows, rows * 3));
                    #[cfg(debug_assertions)]
                    {
                        let counts = observation.finish();
                        assert_eq!(counts.join_output_rows, 0);
                        assert_eq!(counts.join_output_cells, 0);
                        assert_eq!(counts.join_payload_validation_only_cells, 0);
                    }
                    drop(result);
                }
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    initial
                );
            }
        }
    }
}

#[test]
fn parquet_join_demand_keeps_caller_owned_arrow_outputs_as_a_barrier() {
    let left = ParquetFixture::new();
    let uri = DatasetUri::new("memory://caller-arrow").unwrap();
    let VortexRelationalPlan::Join(mut join) = joined(&left, &left, JoinKind::Inner) else {
        unreachable!()
    };
    join.right = VortexRelationalPlan::Scan(VortexRelationalScan {
        source_uri: uri.clone(),
        projection: ProjectionRequest::All,
        predicate: None,
    });
    let plan = aggregate(VortexRelationalPlan::Join(join), false);
    let prepared = prepare_relational_with_schema(policy(), |preparation| {
        let source = LocalColumnarSource::admit(
            &left.path(),
            "parquet",
            &preparation.shared_memory_pool(),
            &preparation.cancellation_token(),
        )?;
        preparation
            .register_local_source(DatasetUri::new(left.path().display().to_string())?, source)?;
        preparation.register_memory_source(uri.clone(), |session| {
            ResidentMemorySource::from_arrow_record_batch(
                session,
                ParquetFixture::batch(),
                &CancellationToken::default(),
            )
        })?;
        Ok(plan.clone())
    })
    .unwrap();
    #[cfg(debug_assertions)]
    let observation = Observation::start();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), vec![json!({"rows":16})]);
    let work = result
        .execution
        .native_io_certificate
        .join_work
        .direct_aggregate;
    assert_eq!(
        (work.aggregate_rows, work.match_rows, work.validated_cells),
        (16, 16, 96)
    );
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!((counts.join_output_rows, counts.join_output_cells), (0, 0));
        assert_eq!(counts.join_payload_validation_only_cells, 0);
    }
    assert_eq!(
        result
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_projected_columns,
        3
    );
}
