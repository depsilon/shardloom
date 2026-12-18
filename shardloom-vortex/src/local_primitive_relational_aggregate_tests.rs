use super::*;

#[path = "local_primitive_relational_distinct_additive_tests.rs"]
mod distinct_additive_tests;
#[cfg(debug_assertions)]
#[path = "local_primitive_relational_explode_groups_tests.rs"]
mod explode_groups_tests;
#[path = "local_primitive_relational_grouping_tests.rs"]
mod grouping_tests;
#[path = "local_primitive_relational_ordered_input_tests.rs"]
mod ordered_input_tests;
#[path = "local_primitive_relational_quantile_tests.rs"]
mod quantile_tests;
#[path = "local_primitive_relational_ordered_selector_tests.rs"]
mod selection_tests;
#[path = "local_primitive_relational_statistical_tests.rs"]
mod statistical_tests;
use crate::{
    query_primitive::VortexSimpleAggregateMeasure as Measure,
    relational_query::{
        VortexRelationalAggregate, VortexRelationalFilter, VortexRelationalNullOrder,
        VortexRelationalOrderKey, VortexRelationalSort,
    },
};
use vortex::array::arrays::VarBinViewArray;

#[path = "local_primitive_relational_decimal_reduction_tests.rs"]
mod decimal_reduction_tests;

#[path = "local_primitive_relational_decimal_policy_tests.rs"]
mod decimal_policy_tests;

#[path = "local_primitive_relational_count_partial_tests.rs"]
mod count_partial_tests;

#[path = "local_primitive_relational_aggregate_spill_tests.rs"]
mod spill_tests;

pub(super) fn measure(function: &str, column: Option<&str>, alias: &str) -> Measure {
    Measure::new(
        function,
        column.map(|name| ColumnRef::new(name).unwrap()),
        alias.into(),
    )
}
pub(super) fn aggregate(
    input: VortexRelationalPlan,
    groups: &[&str],
    measures: Vec<Measure>,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input,
        group_by: groups
            .iter()
            .map(|name| ColumnRef::new(*name).unwrap())
            .collect(),
        grouping_sets: None,
        measures,
    }))
}

fn repeated_groups(groups: u32) -> Fixture {
    // Every key arrives once before its duplicate. The first duplicate is
    // the last key in a directory that has just widened. The last duplicate
    // is the first key in the original directory.
    let key = |row: u32| {
        let position = if row < groups {
            row
        } else {
            2 * groups - 1 - row
        };
        (2 * position) % groups
    };
    let rows = 0..2 * groups;
    Fixture::new(
        StructArray::new(
            FieldNames::from(["group", "value"]),
            vec![
                PrimitiveArray::from_iter(rows.clone().map(|row| i64::from(key(row)))).into_array(),
                PrimitiveArray::from_option_iter(
                    rows.clone()
                        .map(|row| (key(row) % 3 > row / groups).then_some(i64::from(row))),
                )
                .into_array(),
            ],
            rows.len(),
            Validity::NonNullable,
        )
        .into_array(),
        2048,
    )
}

#[cfg(debug_assertions)]
#[test]
fn source_group_directory_is_sized_only_by_unfiltered_parallel_vortex_inputs() {
    use crate::local_primitives::native_relational_observation::Session;

    // JSON collection delivers 2,048 rows at a time. The first delivery
    // covers only half the keys. The next extends the span to 131,041,
    // too wide at 16 slots per key but within the 65,536-row allowance.
    const GROUPS: i64 = 4096;
    const COPIES: i64 = 32;
    let values = PrimitiveArray::from_iter((0..GROUPS * COPIES).map(|i| (i % GROUPS) * 32));
    // Count a nullable column so this exercises the bound group state.
    // COUNT(*) alone can be answered by an equivalent file provider.
    let payload = PrimitiveArray::from_option_iter(
        (0..GROUPS * COPIES).map(|i| (i % GROUPS != 0 && (i / GROUPS) % 4 != 0).then_some(i)),
    );
    let source = Fixture::new(
        StructArray::from_fields(&[
            ("key", values.into_array()),
            ("value", payload.into_array()),
        ])
        .unwrap()
        .into_array(),
        4096,
    );
    for (lanes, filtered) in [(1, false), (2, false), (2, true)] {
        let mut scan = source.scan();
        if filtered && let VortexRelationalPlan::Scan(scan) = &mut scan {
            scan.predicate = Some(shardloom_core::PredicateExpr::Compare {
                column: ColumnRef::new("key").unwrap(),
                op: shardloom_core::ComparisonOp::Gt,
                value: shardloom_core::StatValue::Int64(0),
            });
        }
        let plan = aggregate(scan, &["key"], vec![measure("count", Some("value"), "n")]);
        let mut resources =
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
        resources.resource_envelope.memory_budget_bytes = 64 << 20;
        let prepared = prepare_relational(&plan, resources).unwrap();
        assert!(!prepared.root_has_file_kernel());
        let parallel = prepared
            .session
            .shared_compute_pool(lanes)
            .unwrap()
            .is_some();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let observation = Session::start();
        let collected = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let work = observation.finish();
        assert_eq!(
            json_rows(&collected),
            (i64::from(filtered)..GROUPS)
                .map(|g| serde_json::json!({"key": g * 32, "n": if g == 0 { 0 } else { COPIES * 3 / 4 }}))
                .collect::<Vec<_>>()
        );
        assert!(collected.execution.native_io_certificate.is_certified());
        assert!(
            !collected
                .execution
                .native_io_certificate
                .side_effects
                .fallback_attempted
        );
        // Debug counters are local to the caller, which owns the last
        // range as well as the merge of every partial.
        assert_eq!(work.caller_range_partials, u64::from(parallel));
        assert_eq!(
            work.integer_directory_builds,
            u64::from(parallel && !filtered)
        );
        if parallel && !filtered {
            assert_eq!(work.integer_directory_seed_rows, 2048);
            // The caller also looks up one key per group when merging its
            // partial into the first range's completed directory.
            let merged = u64::try_from(GROUPS).unwrap();
            assert_eq!(work.aggregate_merged_count_weights, merged);
            assert_eq!(
                work.integer_directory_input_rows,
                65_536 - work.integer_directory_seed_rows + merged
            );
        }
        drop(collected);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn compact_index_grouped_nullable_count_preserves_every_first_seen_key_across_growth() {
    const GROUPS: u32 = 32_769;
    let fixture = repeated_groups(GROUPS);
    let plan = aggregate(
        fixture.scan(),
        &["group"],
        vec![measure("count", Some("value"), "n")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let mut position = 0;
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let report = prepared
        .for_each_json_batch(&CancellationToken::default(), 509, 1 << 20, |batch| {
            for row in
                serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value()).unwrap()
            {
                let expected = (2 * position) % GROUPS;
                assert_eq!(
                    row,
                    serde_json::json!({"group": expected, "n": expected % 3})
                );
                position += 1;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(position, GROUPS);
    assert!(report.native_io_certificate.is_certified());
    assert!(!report.native_io_certificate.side_effects.fallback_attempted);
    #[cfg(debug_assertions)]
    {
        let counters = observation.finish();
        assert!(counters.row_index_large_lookups > 0);
        assert!(counters.row_index_rehash_entries < 32_768);
        assert!(counters.integer_directory_input_rows >= u64::from(GROUPS));
        assert!((1..=6).contains(&counters.integer_directory_builds));
        assert!(counters.integer_directory_seed_rows < u64::from(GROUPS) * 2);
    }
    drop(report);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );

    let sorted = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input: plan,
        keys: ["n", "group"]
            .map(|name| VortexRelationalOrderKey {
                column: ColumnRef::new(name).unwrap(),
                descending: true,
                nulls: Some(VortexRelationalNullOrder::Last),
            })
            .to_vec(),
    }));
    let ranked =
        VortexRelationalPlan::Limit(Box::new(crate::relational_query::VortexRelationalLimit {
            input: sorted,
            offset: 0,
            count: 31,
        }));
    let prepared = prepare_relational(&ranked, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let collected = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(counts.aggregate_typed_count_outputs, 31);
        assert_eq!(counts.sort_streaming_prefix_rows_validated, 31);
    }
    assert_eq!(
        json_rows(&collected),
        (0..GROUPS)
            .rev()
            .filter(|key| key % 3 == 2)
            .take(31)
            .map(|key| serde_json::json!({"group":key,"n":2}))
            .collect::<Vec<_>>()
    );
    assert!(collected.execution.native_io_certificate.is_certified());
    assert!(
        !collected
            .execution
            .native_io_certificate
            .side_effects
            .fallback_attempted
    );
}

#[test]
fn prepared_grouped_set_results_admit_bounded_final_ordering() {
    use crate::relational_query::{VortexRelationalLimit, VortexRelationalSetKind};

    let fixture = Fixture::new(
        StructArray::new(
            FieldNames::from(["group", "value"]),
            vec![
                PrimitiveArray::from_iter((0..514_i64).map(|row| row % 257)).into_array(),
                PrimitiveArray::from_iter((0..514_i64).map(|row| row % 257 - 100)).into_array(),
            ],
            514,
            Validity::NonNullable,
        )
        .into_array(),
        17,
    );
    for set in [false, true] {
        let input = if set {
            VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
                left: fixture.scan(),
                right: fixture.scan(),
                kind: VortexRelationalSetKind::UnionAll,
            }))
        } else {
            fixture.scan()
        };
        let grouped = aggregate(
            input,
            &["group"],
            vec![
                measure("sum_distinct", Some("value"), "total"),
                measure("count", None, "rows"),
            ],
        );
        let sorted = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
            input: grouped,
            keys: vec![VortexRelationalOrderKey {
                column: ColumnRef::new("total").unwrap(),
                descending: true,
                nulls: Some(VortexRelationalNullOrder::Last),
            }],
        }));
        let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
            input: sorted,
            offset: 2,
            count: 3,
        }));
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), (252..=254).rev().map(|group| {
            serde_json::json!({"group": group, "total": f64::from(group - 100), "rows": if set { 4 } else { 2 }})
        }).collect::<Vec<_>>());
        assert!(result.execution.input.is_none());
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(
            result
                .execution
                .native_io_certificate
                .source_pushdown_report
                .proof_basis
                .split_whitespace()
                .any(|field| field == "streaming_ordering_prefix_rows_validated=257")
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

fn fixture() -> Fixture {
    Fixture::new(
        StructArray::try_new(
            FieldNames::from(["group", "number", "word"]),
            vec![
                VarBinViewArray::from_iter_nullable_str([
                    Some("B"),
                    Some("A"),
                    Some("B"),
                    None,
                    Some("A"),
                    Some("B"),
                    None,
                ])
                .into_array(),
                PrimitiveArray::from_option_iter([
                    Some(-2_i16),
                    Some(5),
                    None,
                    Some(9),
                    Some(5),
                    Some(4),
                    None,
                ])
                .into_array(),
                VarBinViewArray::from_iter_nullable_str([
                    Some("Z"),
                    Some("é"),
                    Some("Z"),
                    None,
                    Some("é"),
                    Some("ß"),
                    Some(""),
                ])
                .into_array(),
            ],
            7,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array(),
        2,
    )
}

fn all_measures() -> Vec<Measure> {
    vec![
        measure("count", None, "rows"),
        measure("count", Some("number"), "present"),
        measure("count_distinct", Some("number"), "distinct"),
        measure("sum", Some("number"), "sum"),
        measure("avg", Some("number"), "avg"),
        measure("min", Some("number"), "min"),
        measure("max", Some("number"), "max"),
        measure("count_distinct", Some("word"), "words"),
        measure("min", Some("word"), "first"),
        measure("max", Some("word"), "last"),
    ]
}

#[test]
fn integer_extrema_pair_reaches_the_native_bound_grouped_runtime() {
    use crate::resident_memory_source::{MemoryColumn, MemoryColumnValues};

    fn source(
        session: &ResidentVortexSession,
        groups: &[i64],
        values: &[Option<i64>],
    ) -> Result<ResidentMemorySource> {
        ResidentMemorySource::from_batch_columns(
            session,
            &[
                MemoryColumn {
                    name: "g",
                    values: MemoryColumnValues::Int64NonNullable(groups),
                },
                MemoryColumn {
                    name: "n",
                    values: MemoryColumnValues::Int64(values),
                },
            ],
        )
    }

    let uri = DatasetUri::new("memory://integer-extrema").unwrap();
    let plan = aggregate(
        VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: uri.clone(),
            projection: shardloom_plan::ProjectionRequest::All,
            predicate: None,
        }),
        &["g"],
        vec![
            measure("sum", Some("n"), "sum"),
            measure("avg", Some("n"), "avg"),
            measure("min", Some("n"), "min"),
            measure("max", Some("n"), "max"),
            measure("count", Some("n"), "present"),
        ],
    );
    // A single native file may select the existing equivalent file provider.
    // A public batch source proves activation in the bound shared relational
    // runtime rather than assuming that provider dispatch chose this kernel.
    let prepared = prepare_relational_with_schema(policy(), |preparation| {
        preparation.register_batch_source(uri, |session| source(session, &[], &[]))?;
        Ok(plan)
    })
    .unwrap();
    assert!(!prepared.root_has_file_kernel());
    let baseline = prepared
        .session
        .snapshot()
        .reserved_without_source_segment_cache();
    let groups: Vec<_> = (0..2053i64).map(|row| row % 2).collect();
    let values: Vec<_> = (0..2053i64)
        .map(|row| (row % 7 != 0).then_some(row % 101 - 50))
        .collect();
    let mut calls = 0;
    let mut input = |session: &ResidentVortexSession| {
        calls += 1;
        match calls {
            1 => source(session, &groups[..1024], &values[..1024]).map(Some),
            2 => source(session, &groups[1024..], &values[1024..]).map(Some),
            3 => Ok(None),
            _ => panic!("input was replayed"),
        }
    };
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let collected = prepared
        .with_batch_input(&mut input)
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(calls, 3);
    let rows = json_rows(&collected);
    assert_eq!(rows.len(), 2);
    for row in rows {
        let group = row["g"].as_i64().unwrap();
        let values: Vec<_> = (0..2053i64)
            .filter(|value| value % 2 == group && value % 7 != 0)
            .map(|value| value % 101 - 50)
            .collect();
        assert_eq!(row["min"], serde_json::json!(values.iter().min().unwrap()));
        assert_eq!(row["max"], serde_json::json!(values.iter().max().unwrap()));
        assert_eq!(row["present"], serde_json::json!(values.len()));
    }
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert!(
            counts.aggregate_integer_extrema_fused_batches > 0,
            "{counts:?}"
        );
        assert_eq!(counts.aggregate_integer_extrema_fused_rows, 2053);
        assert_eq!(counts.aggregate_integer_extrema_saved_measure_rows, 4106);
    }
    drop(collected);
    assert_eq!(
        prepared
            .session
            .snapshot()
            .reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn native_relational_aggregate_exact_grouping_and_distinct_across_batches_preserve_nulls_and_order()
{
    let fixture = fixture();
    let plan = aggregate(fixture.scan(), &["group"], all_measures());
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let baseline = prepared
        .session
        .snapshot()
        .reserved_without_source_segment_cache();
    let expected = serde_json::json!([
        {"group":"B","rows":3,"present":2,"distinct":2,"sum":2.0,"avg":1.0,"min":-2,"max":4,"words":2,"first":"Z","last":"ß"},
        {"group":"A","rows":2,"present":2,"distinct":1,"sum":10.0,"avg":5.0,"min":5,"max":5,"words":1,"first":"é","last":"é"},
        {"group":null,"rows":2,"present":1,"distinct":1,"sum":9.0,"avg":9.0,"min":9,"max":9,"words":1,"first":"","last":""}
    ]);
    for call in 1..=3 {
        let collected = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(serde_json::json!(json_rows(&collected)), expected);
        assert_eq!(collected.execution.runtime.prepared_source_opens, 1);
        assert_eq!(collected.execution.runtime.completed_executions, call);
        drop(collected);
        assert_eq!(
            prepared
                .session
                .snapshot()
                .reserved_without_source_segment_cache(),
            baseline
        );
    }
    assert_eq!(
        prepared
            .output_dtype()
            .unwrap()
            .as_struct_fields_opt()
            .unwrap()
            .field("min")
            .unwrap(),
        DType::Primitive(PType::I16, Nullability::Nullable)
    );
}

#[test]
fn native_relational_aggregate_empty_scalar_and_grouped_results_have_authoritative_schema() {
    let fixture = fixture();
    let empty = Fixture::new(
        StructArray::try_new(
            FieldNames::from(["group", "number", "word"]),
            vec![
                VarBinViewArray::from_iter_nullable_str([] as [Option<&str>; 0]).into_array(),
                PrimitiveArray::from_option_iter([] as [Option<i16>; 0]).into_array(),
                VarBinViewArray::from_iter_nullable_str([] as [Option<&str>; 0]).into_array(),
            ],
            0,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array(),
        1,
    );
    let scalar =
        prepare_relational(&aggregate(empty.scan(), &[], all_measures()), policy()).unwrap();
    assert_eq!(
        json_rows(&scalar.collect_jsonl(&CancellationToken::default()).unwrap()),
        vec![
            serde_json::json!({"rows":0,"present":0,"distinct":0,"sum":null,"avg":null,"min":null,"max":null,"words":0,"first":null,"last":null})
        ]
    );
    let grouped = prepare_relational(
        &aggregate(empty.scan(), &["group"], all_measures()),
        policy(),
    )
    .unwrap();
    let full = prepare_relational(
        &aggregate(fixture.scan(), &["group"], all_measures()),
        policy(),
    )
    .unwrap();
    assert_eq!(
        grouped.output_dtype().unwrap(),
        full.output_dtype().unwrap()
    );
    assert_eq!(grouped.execute_owned().unwrap().execution.output_rows, 0);
    let invalid = aggregate(empty.scan(), &[], vec![measure("sum", Some("word"), "bad")]);
    assert!(prepare_relational(&invalid, policy()).is_err());
}

#[test]
fn native_relational_aggregate_unsigned_extrema_float_zero_distinct_and_ordered_sum_are_exact() {
    let fixture = Fixture::new(
        StructArray::try_new(
            FieldNames::from(["wide", "zero", "float"]),
            vec![
                PrimitiveArray::from_iter([u64::MAX, 0, i64::MAX.cast_unsigned()]).into_array(),
                PrimitiveArray::from_iter([-0.0_f64, 0.0, -0.0]).into_array(),
                PrimitiveArray::from_iter([1e16_f64, -1e16, 1.0]).into_array(),
            ],
            3,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array(),
        1,
    );
    let prepared = prepare_relational(
        &aggregate(
            fixture.scan(),
            &[],
            vec![
                measure("max", Some("wide"), "max"),
                measure("min", Some("wide"), "min"),
                measure("count_distinct", Some("zero"), "zeros"),
                measure("min", Some("zero"), "first_zero"),
                measure("sum", Some("float"), "ordered_sum"),
            ],
        ),
        policy(),
    )
    .unwrap();
    assert_eq!(
        json_rows(
            &prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        ),
        vec![
            serde_json::json!({"max":u64::MAX,"min":0,"zeros":1,"first_zero":-0.0,"ordered_sum":1.0})
        ]
    );
    prepared
        .for_each_batch(&CancellationToken::default(), |array, context| {
            let zero =
                crate::local_primitives::logical_field_from_native_array(&array, "first_zero")?;
            let value = result_batch::scalar_value(
                &zero,
                0,
                &mut context.native_session().create_execution_ctx(),
            )?;
            let result_batch::Value::Float(value) = value else {
                panic!("expected float")
            };
            assert_eq!(value.to_bits(), (-0.0_f64).to_bits());
            Ok(())
        })
        .unwrap();
}

#[cfg(feature = "universal-format-io")]
#[test]
fn native_relational_join_aggregate_having_and_sort_compose_through_all_writers() {
    use shardloom_core::{ComparisonOp, ExprId, Expression, ExpressionKind, ScalarValue};
    let left = Fixture::new(keyed(&[Some(2), None, Some(1)], &[10, 11, 12]), 1);
    let right = Fixture::new(keyed(&[Some(2), Some(2), Some(3)], &[20, 21, 22]), 1);
    let grouped = aggregate(
        join(&left, &right, JoinKind::Full),
        &["debit"],
        vec![
            measure("sum", Some("credit"), "sum"),
            measure("count", Some("credit"), "present"),
            measure("count_distinct", Some("credit"), "distinct"),
        ],
    );
    let predicate = Expression::new(
        ExprId::new("having").unwrap(),
        ExpressionKind::Compare {
            left: Box::new(Expression::column(
                ExprId::new("sum").unwrap(),
                ColumnRef::new("sum").unwrap(),
            )),
            op: ComparisonOp::Gt,
            right: Box::new(Expression::literal(
                ExprId::new("minimum").unwrap(),
                ScalarValue::Float64(20.0),
            )),
        },
    );
    let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: grouped,
        predicate,
    }));
    let sorted = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input: filtered,
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("sum").unwrap(),
            descending: true,
            nulls: Some(VortexRelationalNullOrder::Last),
        }],
    }));
    super::writer_tests::verify_writers(
        &left,
        &sorted,
        "join-aggregate",
        &[
            serde_json::json!({"debit":10,"sum":41.0,"present":2,"distinct":2}),
            serde_json::json!({"debit":null,"sum":22.0,"present":1,"distinct":1}),
        ],
        "debit,sum,present,distinct\n10,41,2,2\n,22,1,1\n",
    );
}

#[test]
fn native_relational_aggregate_pressure_denial_and_cancel_release_all_query_state() {
    let fixture = Fixture::new(
        single("value", PrimitiveArray::from_iter(0..5000_u64).into_array()),
        250,
    );
    let prepared = prepare_relational(
        &aggregate(
            fixture.scan(),
            &["value"],
            vec![
                measure("count", None, "count"),
                measure("count_distinct", Some("value"), "distinct"),
            ],
        ),
        policy(),
    )
    .unwrap();
    let baseline = prepared
        .session
        .snapshot()
        .reserved_without_source_segment_cache();
    let block = prepared
        .session
        .memory()
        .reserve((32 << 20) - baseline - 128 * 1024)
        .unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert_eq!(prepared.snapshot().completed_executions, 0);
    drop(block);
    assert_eq!(
        prepared
            .session
            .snapshot()
            .reserved_without_source_segment_cache(),
        baseline
    );
    let token = CancellationToken::default();
    let mut delivered = 0;
    assert!(
        prepared
            .for_each_batch(&token, |_, _| {
                delivered += 1;
                token.cancel();
                Ok(())
            })
            .is_err()
    );
    assert_eq!(delivered, 1);
    assert_eq!(
        prepared
            .session
            .snapshot()
            .reserved_without_source_segment_cache(),
        baseline
    );
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(result.execution.output_rows, 5000);
    assert_eq!(result.execution.runtime.prepared_source_opens, 1);
    assert_eq!(result.execution.runtime.completed_executions, 1);
}

#[cfg(feature = "universal-format-io")]
#[test]
fn native_relational_grouped_aggregate_writes_complete_results_above_collection_bounds() {
    use std::fmt::Write as _;
    let fixture = Fixture::new(
        single("key", PrimitiveArray::from_iter(0..65_537_u32).into_array()),
        4096,
    );
    let plan = aggregate(
        fixture.scan(),
        &["key"],
        vec![measure("count", None, "rows")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(
        prepared
            .collect_jsonl(&CancellationToken::default())
            .is_err()
    );
    assert!(prepared.execute_owned().is_err());
    let expected = (0..65_537_u32)
        .map(|key| serde_json::json!({"key":key,"rows":1}))
        .collect::<Vec<_>>();
    let mut csv = String::from("key,rows\n");
    for key in 0..65_537_u32 {
        writeln!(&mut csv, "{key},1").unwrap();
    }
    super::writer_tests::verify_writers(&fixture, &plan, "large-aggregate", &expected, &csv);
}
