//! Exact sorted references cover native grouping, stored values and frame owners.
use super::*;
use crate::relational_query::VortexRelationalSpillPolicy;
use serde_json::{Value, json};
use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

#[path = "local_primitive_relational_quantile_window_tests.rs"]
mod windows;

#[cfg(debug_assertions)]
#[test]
fn dense_quantile_shares_the_two_middle_ranks_and_leaves_sparse_groups_inline() {
    use crate::local_primitives::native_relational_observation::Session;
    let mut expected = [Vec::new(), Vec::new()];
    let mut values = Vec::new();
    for i in 0..8192_i32 {
        // Interleaved dense and sparse domains. Preserve coalesced zeros
        // and a pair of adjacent middle values from separate rank blocks.
        let row = i / 2;
        let value = if i % 2 == 0 {
            if row % 128 >= 64 && row % 23 == 0 {
                0
            } else {
                (row % 128 - 64) * 16 + row % 11
            }
        } else {
            (row % 31 - 15) * 10_000
        };
        expected[values.len() % 2].push(value);
        values.push(value);
    }
    let fixture = Fixture::new(
        StructArray::from_fields(&[
            (
                "key",
                PrimitiveArray::from_iter((0..8192_i32).map(|i| i % 2)).into_array(),
            ),
            ("number", PrimitiveArray::from_iter(values).into_array()),
        ])
        .unwrap()
        .into_array(),
        257,
    );
    let plan = aggregate(
        fixture.scan(),
        &["key"],
        vec![measure("median", Some("number"), "median")],
    );
    let query = prepare_relational(&plan, policy()).unwrap();
    let observation = Session::start();
    let result = query.collect_jsonl(&CancellationToken::default()).unwrap();
    let counts = observation.finish();
    let mut rows = Vec::new();
    for (key, mut group) in expected.into_iter().enumerate() {
        group.sort_unstable();
        if key == 0 {
            assert_eq!(&group[2047..=2048], &[-6, 0]);
        }
        let value = f64::from(group[2047] + group[2048]) / 2.0;
        rows.push(json!({"key": key, "median": value}));
    }
    assert_eq!(json_rows(&result), rows);
    assert_eq!(counts.quantile_dense_slots, 128);
    assert_eq!(counts.quantile_dense_updates, 4096 - 512);
    assert!((1..=128).contains(&counts.quantile_dense_visits));
}

fn quantile(function: &str, level: f64, alias: &str) -> Measure {
    measure(function, Some("number"), alias)
        .with_quantile_level(level)
        .unwrap()
}

fn measures() -> Vec<Measure> {
    vec![
        measure("median", Some("number"), "median"),
        quantile("quantile_cont", 0.25, "c25"),
        quantile("quantile_cont", 0.75, "c75"),
        quantile("quantile_disc", 0.0, "d0"),
        quantile("quantile_disc", 0.5, "d50"),
        quantile("quantile_disc", 1.0, "d100"),
    ]
}

fn check(
    fixture: &Fixture,
    plan: &VortexRelationalPlan,
    expected: &[Value],
    counters: Option<(u64, u64)>,
) {
    let workspace = fixture.0.join("quantile-runs");
    fs::create_dir_all(&workspace).unwrap();
    for spill in [false, true] {
        let prepared = prepare_relational(plan, policy()).unwrap();
        let prepared = if spill {
            prepared
                .with_spill(
                    VortexRelationalSpillPolicy::new(&workspace, 64 << 20, 1 << 20).unwrap(),
                )
                .unwrap()
        } else {
            prepared
        };
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        for batch_rows in [1, 3] {
            let mut rows = vec![];
            let report = prepared
                .for_each_json_batch(
                    &CancellationToken::default(),
                    batch_rows,
                    1 << 20,
                    |batch| {
                        rows.extend(
                            serde_json::from_str::<Vec<Value>>(batch.values_json.value()).unwrap(),
                        );
                        Ok(())
                    },
                )
                .unwrap_or_else(|error| panic!("spill={spill}, plan={plan:?}: {error}"));
            assert_eq!(rows, expected, "spill={spill}");
            assert!(report.native_io_certificate.is_certified());
            assert!(!report.native_io_certificate.side_effects.fallback_attempted);
            if spill {
                assert!(report.spill.as_ref().unwrap().owned_cleanup_completed);
                if let Some((quantiles, distinct)) = counters {
                    assert_eq!(report.ordered_aggregate_quantile_rows, quantiles);
                    assert_eq!(report.ordered_aggregate_distinct_rows, distinct);
                }
            }
            drop(report);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
            assert_eq!(fs::read_dir(&workspace).unwrap().count(), 0);
        }
    }
}

#[test]
fn exact_quantile_grouped_spill_keeps_duplicates_and_shares_distinct_value_records() {
    let fixture = fixture();
    let mut declarations = measures();
    declarations.push(measure("sum_distinct", Some("number"), "sum"));
    declarations.push(measure("count_distinct", Some("number"), "distinct"));
    let plan = aggregate(fixture.scan(), &["group"], declarations);
    check(
        &fixture,
        &plan,
        &[
            json!({"group":"B","median":1.0,"c25":-0.5,"c75":2.5,"d0":-2,"d50":-2,"d100":4,"sum":2.0,"distinct":2}),
            json!({"group":"A","median":5.0,"c25":5.0,"c75":5.0,"d0":5,"d50":5,"d100":5,"sum":5.0,"distinct":1}),
            json!({"group":null,"median":9.0,"c25":9.0,"c75":9.0,"d0":9,"d50":9,"d100":9,"sum":9.0,"distinct":1}),
        ],
        Some((5, 5)),
    );
    check(
        &fixture,
        &aggregate(fixture.scan(), &[], measures()),
        &[json!({"median":5.0,"c25":4.0,"c75":5.0,"d0":-2,"d50":5,"d100":9})],
        Some((5, 0)),
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let schema = prepared.output_dtype().unwrap();
    let fields = schema.as_struct_fields_opt().unwrap();
    assert_eq!(
        fields.field("d50").unwrap(),
        DType::Primitive(PType::I16, Nullability::Nullable)
    );
    assert_eq!(
        fields.field("median").unwrap(),
        DType::Primitive(PType::F64, Nullability::Nullable)
    );
}

#[test]
fn exact_quantile_scalar_empty_singleton_and_uint64_order_preserve_complete_results() {
    for values in [
        vec![],
        vec![None, None],
        vec![Some(u64::MAX), None],
        vec![Some(u64::MAX), Some(u64::MAX - 2), None, Some(u64::MAX - 1)],
    ] {
        let mut sorted = values.iter().flatten().copied().collect::<Vec<_>>();
        sorted.sort_unstable();
        let expected = if sorted.is_empty() {
            json!({"median":null,"c25":null,"c75":null,"d0":null,"d50":null,"d100":null})
        } else {
            // All continuous endpoints round to the same Float64, but discrete
            // ranks must still distinguish the original adjacent uint64 values.
            json!({"median":18_446_744_073_709_551_616.0,"c25":18_446_744_073_709_551_616.0,"c75":18_446_744_073_709_551_616.0,
                "d0":sorted[0],"d50":sorted[(sorted.len()-1)/2],"d100":sorted[sorted.len()-1]})
        };
        let fixture = Fixture::new(
            single(
                "number",
                PrimitiveArray::from_option_iter(values).into_array(),
            ),
            1,
        );
        check(
            &fixture,
            &aggregate(fixture.scan(), &[], measures()),
            &[expected],
            Some((sorted.len() as u64, 0)),
        );
    }
}

#[test]
fn exact_quantile_decimal_and_arbitrary_float_levels_keep_declared_output_types() {
    let fixture = Fixture::new(
        single(
            "number",
            DecimalArray::from_option_iter(
                [Some(1i128), Some(1), Some(5), None],
                DecimalDType::new(10, 2),
            )
            .into_array(),
        ),
        1,
    );
    let plan = aggregate(fixture.scan(), &[], measures());
    check(
        &fixture,
        &plan,
        &[
            json!({"median":"decimal128(38,6):10000","c25":"decimal128(38,6):10000",
        "c75":"decimal128(38,6):30000","d0":"decimal128(10,2):1","d50":"decimal128(10,2):1","d100":"decimal128(10,2):5"}),
        ],
        Some((3, 0)),
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let schema = prepared.output_dtype().unwrap();
    let fields = schema.as_struct_fields_opt().unwrap();
    assert_eq!(
        fields.field("median").unwrap(),
        DType::Decimal(DecimalDType::new(38, 6), Nullability::Nullable)
    );
    assert_eq!(
        fields.field("d50").unwrap(),
        DType::Decimal(DecimalDType::new(10, 2), Nullability::Nullable)
    );
    let fixture = Fixture::new(
        single(
            "number",
            PrimitiveArray::from_iter([10.0, 0.0]).into_array(),
        ),
        1,
    );
    check(
        &fixture,
        &aggregate(
            fixture.scan(),
            &[],
            vec![
                quantile("quantile_cont", 0.1, "continuous"),
                quantile("quantile_disc", 0.1, "discrete"),
            ],
        ),
        &[json!({"continuous":1.0,"discrete":0.0})],
        Some((2, 0)),
    );
}

#[test]
fn exact_quantile_rejects_invalid_declarations_and_observed_nonfinite_values() {
    let fixture = fixture();
    for invalid in [
        measure("quantile_cont", Some("number"), "out"),
        measure("quantile_disc", Some("number"), "out"),
        quantile("median", 0.5, "out"),
        quantile("sum", 0.5, "out"),
        quantile("count", 0.5, "out"),
        quantile("quantile_cont", 0.5, "out")
            .with_secondary_column(ColumnRef::new("number").unwrap()),
        measure("median", Some("word"), "out"),
    ] {
        assert!(
            prepare_relational(&aggregate(fixture.scan(), &[], vec![invalid]), policy()).is_err()
        );
    }
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let fixture = Fixture::new(
            single("number", PrimitiveArray::from_iter([0.0, bad]).into_array()),
            1,
        );
        let workspace = fixture.0.join("failed");
        fs::create_dir(&workspace).unwrap();
        for spill in [false, true] {
            let prepared =
                prepare_relational(&aggregate(fixture.scan(), &[], measures()), policy()).unwrap();
            let prepared = if spill {
                prepared
                    .with_spill(
                        VortexRelationalSpillPolicy::new(&workspace, 64 << 20, 1 << 20).unwrap(),
                    )
                    .unwrap()
            } else {
                prepared
            };
            let baseline = prepared.snapshot().reserved_without_source_segment_cache();
            assert!(
                prepared
                    .collect_jsonl(&CancellationToken::default())
                    .is_err()
            );
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
            assert_eq!(prepared.snapshot().completed_executions, 0);
            assert_eq!(fs::read_dir(&workspace).unwrap().count(), 0);
        }
    }
}

#[test]
fn exact_quantile_grouped_repeated_values_fit_the_native_grant_across_segments() {
    // Each of 13 groups has 41 distinct observations, repeated 256
    // times and interleaved with nulls. All six declarations share one
    // numeric input. An observation-by-observation rank tree would need
    // 136,448 nodes before any source, key or result owners.
    let rows = 13_i32 * 42 * 256;
    let fixture = Fixture::new(
        StructArray::new(
            FieldNames::from(["group", "number"]),
            vec![
                PrimitiveArray::from_iter((0..rows).map(|i| i % 13)).into_array(),
                PrimitiveArray::from_option_iter((0..rows).map(|i| {
                    let slot = i / 13 % 42;
                    (slot != 41).then_some((i % 13) * 100 + slot - 20)
                }))
                .into_array(),
            ],
            usize::try_from(rows).unwrap(),
            Validity::NonNullable,
        )
        .into_array(),
        2048,
    );
    let plan = aggregate(fixture.scan(), &["group"], measures());
    let mut resources = policy();
    resources.resource_envelope.memory_budget_bytes = 8 << 20;
    let prepared = prepare_relational(&plan, resources).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let expected: Vec<_> = (0..13)
        .map(|group| {
            let center = group * 100;
            json!({"group":group,"median":f64::from(center),"c25":f64::from(center-10),
            "c75":f64::from(center+10),"d0":center-20,"d50":center,"d100":center+20})
        })
        .collect();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), expected);
    assert!(result.execution.native_io_certificate.is_certified());
    assert!(
        !result
            .execution
            .native_io_certificate
            .side_effects
            .fallback_attempted
    );
    assert_eq!(result.execution.ordered_aggregate_quantile_rows, 0);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}

#[test]
fn exact_quantile_forced_spill_selects_duplicate_ranks_across_runs_without_rebuilding_a_group() {
    let fixture = Fixture::new(
        single(
            "number",
            PrimitiveArray::from_iter((0u64..65_536).map(|row| (row * 73) % 1024)).into_array(),
        ),
        1024,
    );
    let mut declarations = measures();
    declarations.push(measure("sum_distinct", Some("number"), "sum"));
    declarations.push(measure("count_distinct", Some("number"), "distinct"));
    let plan = aggregate(fixture.scan(), &[], declarations);
    let workspace = fixture.0.join("forced");
    fs::create_dir(&workspace).unwrap();
    let prepared = prepare_relational(&plan, policy())
        .unwrap()
        .with_spill(VortexRelationalSpillPolicy::new(&workspace, 64 << 20, 1 << 20).unwrap())
        .unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        vec![json!({"median":511.5,"c25":255.75,"c75":767.25,
            "d0":0,"d50":511,"d100":1023,"sum":523_776.0,"distinct":1024})]
    );
    assert_eq!(result.execution.ordered_aggregate_quantile_rows, 65_536);
    assert_eq!(result.execution.ordered_aggregate_distinct_rows, 65_536);
    let spill = result.execution.spill.as_ref().unwrap();
    assert!(spill.runs_written > 0);
    assert!(spill.owned_cleanup_completed);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    assert_eq!(fs::read_dir(&workspace).unwrap().count(), 0);
}
