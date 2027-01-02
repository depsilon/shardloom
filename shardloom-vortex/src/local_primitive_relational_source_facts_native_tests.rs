use super::*;
use vortex::{array::stats::Stat, encodings::alp::alp_encode};

const VALUES: [Option<f64>; 8] = [
    Some(-1.5),
    Some(-0.0),
    Some(0.0),
    Some(0.5),
    None,
    Some(1.5),
    Some(-0.25),
    Some(0.25),
];

#[allow(clippy::cast_possible_truncation)] // The fixture explicitly constructs the F32 or F64 domain.
fn float_fixture(ptype: PType, statistics: bool, nonfinite: Option<f64>) -> Fixture {
    let mut values = VALUES;
    if let Some(value) = nonfinite {
        values[5] = Some(value);
    }
    let primitive = match ptype {
        PType::F32 => PrimitiveArray::from_option_iter(
            values
                .into_iter()
                .map(|value| value.map(|value| value as f32)),
        ),
        PType::F64 => PrimitiveArray::from_option_iter(values),
        _ => unreachable!(),
    };
    let session = VortexSession::default();
    let encoded = alp_encode(
        primitive.as_view(),
        None,
        &mut session.create_execution_ctx(),
    )
    .unwrap();
    payload_fixture(encoded.into_array(), statistics)
}

fn payload_fixture(column: ArrayRef, statistics: bool) -> Fixture {
    let rows = column.len();
    let array = StructArray::new(
        ["row_id", "value"].into(),
        vec![
            PrimitiveArray::from_iter(0..i64::try_from(rows).unwrap()).into_array(),
            column,
        ],
        rows,
        Validity::NonNullable,
    )
    .into_array();
    Fixture::with_strategy_statistics(
        array,
        rows,
        vec![],
        crate::local_primitives::native_flat_layout::SequentialNativeFlatLayout::strategy(1),
        if statistics {
            vec![Stat::Min, Stat::Max, Stat::NullCount, Stat::NaNCount]
        } else {
            vec![]
        },
    )
}

fn invalid_text_fixture() -> Fixture {
    payload_fixture(invalid_text(), false)
}

fn invalid_text() -> ArrayRef {
    use vortex::array::{
        ArrayParts,
        arrays::{VarBin, VarBinArray},
    };
    let binary = VarBinArray::from(vec![&b"ok"[..], &b"\xff"[..], &b"last"[..]]);
    let slots = binary.slots().iter().cloned().collect();
    VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        3,
        binary.into_data(),
        slots,
    ))
    .unwrap()
    .into_array()
}

#[test]
fn source_facts_partitioned_alignment_respects_hidden_utf8_validation() {
    use vortex::array::arrays::VarBinArray;
    let invalid = invalid_text_fixture();
    let valid = payload_fixture(
        VarBinArray::from(vec!["good", "also good", "last"]).into_array(),
        false,
    );
    let rows = || union(valid.scan(), invalid.scan());
    let cases = [
        aggregate(rows(), &[], vec![measure("count", None, "n")]),
        aggregate(rows(), &[], vec![measure("sum", Some("row_id"), "n")]),
        project(
            range(sort(rows(), "row_id"), 1, 0),
            vec![("id", column("row_id"))],
        ),
    ];
    let expected = cases.each_ref().map(|plan| plan_result(plan, false));
    for result in &expected {
        let error = result.as_ref().unwrap_err();
        assert!(error.contains("invalid utf-8:"), "{error}");
        assert!(
            error.contains("no fallback execution was attempted"),
            "{error}"
        );
    }
    assert_eq!(
        cases.each_ref().map(|plan| plan_result(plan, true)),
        expected
    );
}

fn ids(result: &CollectedVortexRelational) -> Vec<i64> {
    json_rows(result)
        .iter()
        .map(|row| row["row_id"].as_i64().unwrap())
        .collect()
}

fn observed(result: &CollectedVortexRelational, name: &str) -> u64 {
    result
        .execution
        .native_io_certificate
        .source_pushdown_report
        .proof_basis
        .split_whitespace()
        .find_map(|entry| entry.strip_prefix(&format!("native_encoded_compare_{name}=")))
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn source_facts_footer_aggregate_preserves_strict_float_validation() {
    for ptype in [PType::F32, PType::F64] {
        let finite = float_fixture(ptype, true, None);
        for (function, value) in [
            ("min", f64::INFINITY),
            ("max", f64::NEG_INFINITY),
            ("min", f64::NAN),
            ("max", f64::NAN),
            ("count", f64::NAN),
            ("count", f64::INFINITY),
            ("count", f64::NEG_INFINITY),
        ] {
            for stats in [false, true] {
                let invalid = float_fixture(ptype, stats, Some(value));
                for (input, validity_only) in [
                    (invalid.scan(), function == "count"),
                    (union(finite.scan(), invalid.scan()), false),
                ] {
                    let plan =
                        aggregate(input, &[], vec![measure(function, Some("value"), "result")]);
                    let actual = plan_result(&plan, true);
                    let reference = plan_result(&plan, false);
                    assert_eq!(
                        actual, reference,
                        "{ptype:?} {function} {value} stats={stats}"
                    );
                    if validity_only {
                        assert_eq!(actual.unwrap(), [serde_json::json!({"result":7})]);
                    } else {
                        assert!(actual.unwrap_err().contains("finite"));
                    }
                }
            }
        }
    }
}

#[test]
fn source_facts_composite_filter_uses_the_proven_decimal_build_only() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

    let facts = Fixture::new(
        single("row_id", PrimitiveArray::from_iter(0_i64..32).into_array()),
        8,
    );
    let last = Fixture::new(
        StructArray::new(
            ["id", "other"].into(),
            vec![
                PrimitiveArray::from_iter([3_i64, 3, 6].into_iter().chain(7..135)).into_array(),
                PrimitiveArray::from_iter([3_i64, 3, 6].into_iter().chain(8..136)).into_array(),
            ],
            131,
            Validity::NonNullable,
        )
        .into_array(),
        131,
    );
    for statistics in [true, false] {
        let amount = DecimalArray::from_option_iter(
            (0..32_i128).map(|row| (row != 6).then_some(row * 100)),
            DecimalDType::new(5, 2),
        );
        let build = payload_fixture(amount.into_array(), statistics);
        let VortexRelationalPlan::Join(mut first) =
            join_payload(facts.scan(), &build, "row_id", Side::Right)
        else {
            unreachable!()
        };
        first.columns.push(VortexRelationalJoinColumn {
            side: Side::Right,
            column: ColumnRef::new("row_id").unwrap(),
            output_column: "right_id".into(),
        });
        let VortexRelationalPlan::Join(mut second) =
            attach_payload(VortexRelationalPlan::Join(first), &last)
        else {
            unreachable!()
        };
        second.keys.push(VortexRelationalJoinKey {
            left: ColumnRef::new("right_id").unwrap(),
            right: ColumnRef::new("other").unwrap(),
        });
        let joined = VortexRelationalPlan::Join(second);
        let prepared = prepare_relational(&joined, policy()).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let rows = json_rows(&result);
            assert_eq!(rows.len(), 3);
            assert_eq!(rows[0]["row_id"], 3);
            assert_eq!(rows[0], rows[1]);
            assert_eq!(rows[2]["row_id"], 6);
            assert!(rows[2]["value"].is_null());
            let cert = &result.execution.native_io_certificate;
            assert!(cert.is_certified() && !cert.fallback_attempted);
            let probes = cert.join_work.runtime_filter.probe_rows;
            if statistics {
                // Two distinct matches produce three rows. The final build
                // contains the same pair twice. A Bloom positive may still miss.
                assert!((2..32).contains(&probes), "probes={probes}");
            } else {
                assert_eq!(probes, 32);
            }
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
        build.replace();
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn source_facts_join_filters_bind_the_original_build_field_on_both_consumers() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

    let facts = Fixture::new(
        single("row_id", PrimitiveArray::from_iter(0_i64..8).into_array()),
        2,
    );
    let last = Fixture::new(
        single("id", PrimitiveArray::from_iter([3_i64]).into_array()),
        1,
    );
    for statistics in [true, false] {
        let decimal = DecimalArray::from_option_iter(
            (0..8_i128).map(|row| (row != 4).then_some(row * 100)),
            DecimalDType::new(5, 2),
        );
        for (build, finite) in [
            (float_fixture(PType::F64, statistics, None), true),
            (payload_fixture(decimal.into_array(), statistics), false),
        ] {
            let first = join_payload(facts.scan(), &build, "row_id", Side::Right);
            let joined = attach_payload(first, &last);
            for grouped in [false, true] {
                let input = if grouped {
                    // A retained float exercises the join proof itself. For a
                    // decimal, count the key and keep the earlier validation
                    // obligation unless held demand discharged it at binding.
                    let column = if finite { "value" } else { "row_id" };
                    aggregate(
                        joined.clone(),
                        &[],
                        vec![measure("count", Some(column), "n")],
                    )
                } else {
                    joined.clone()
                };
                let expected = plan_result(&input, false).unwrap();
                let prepared = prepare_relational(&input, policy()).unwrap();
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                #[cfg(debug_assertions)]
                {
                    let observed = observation.finish();
                    if !grouped {
                        assert_eq!(
                            observed.source_probe_remaps,
                            u64::from(statistics),
                            "finite={finite} stats={statistics}"
                        );
                    }
                }
                let rows = json_rows(&result);
                assert_eq!(rows, expected);
                if grouped {
                    assert_eq!(rows, [serde_json::json!({"n":1})]);
                } else {
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0]["row_id"], 3);
                }
                let cert = &result.execution.native_io_certificate;
                assert!(cert.is_certified() && !cert.fallback_attempted);
                if grouped {
                    assert_eq!(
                        cert.join_work.direct_aggregate.probe_filters_pushed,
                        if statistics { 2 } else { 1 },
                        "finite={finite}"
                    );
                }
                assert_eq!(
                    cert.source_pushdown_report
                        .accepted_operations
                        .iter()
                        .any(|op| op == "source_footer_finite_float_join_probe"),
                    finite && statistics,
                    "finite={finite} grouped={grouped}"
                );
                drop(result);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
                build.replace();
                assert!(
                    prepared
                        .collect_jsonl(&CancellationToken::default())
                        .is_err()
                );
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
            }
        }
    }
}

#[test]
fn source_facts_invalid_build_payload_precedes_a_later_rejecting_join() {
    let facts = Fixture::new(
        single("row_id", PrimitiveArray::from_iter(0_i64..8).into_array()),
        2,
    );
    let later = Fixture::new(
        single("id", PrimitiveArray::from_iter([3_i64]).into_array()),
        1,
    );
    for bad in [f64::INFINITY, f64::NAN] {
        let dimension = float_fixture(PType::F64, true, Some(bad));
        let first = join_payload(facts.scan(), &dimension, "row_id", Side::Right);
        let expected = plan_result(&first, false);
        assert!(
            expected.as_ref().unwrap_err().contains("finite"),
            "{expected:?}"
        );
        let joined = attach_payload(first, &later);
        let count = aggregate(
            joined.clone(),
            &[],
            vec![measure("count", Some("row_id"), "n")],
        );
        for input in [joined, count] {
            let prepared = prepare_relational(&input, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            for _ in 0..2 {
                let error = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .err()
                    .unwrap();
                assert_eq!(&error.to_string(), expected.as_ref().unwrap_err());
                assert_eq!(prepared.snapshot().completed_executions, 0);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
            }
        }
    }
}

fn plan_result(
    plan: &VortexRelationalPlan,
    kernels: bool,
) -> std::result::Result<Vec<serde_json::Value>, String> {
    plan_result_with_lanes(plan, kernels, 1)
}
fn plan_result_with_lanes(
    plan: &VortexRelationalPlan,
    kernels: bool,
    lanes: usize,
) -> std::result::Result<Vec<serde_json::Value>, String> {
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 4).unwrap();
    policy.resource_envelope.memory_budget_bytes = 32 << 20;
    let mut prepared = prepare_relational(plan, policy).unwrap();
    if !kernels {
        prepared.remove_file_kernels_for_reference().unwrap();
    }
    prepared
        .collect_jsonl(&CancellationToken::default())
        .as_ref()
        .map(json_rows)
        .map_err(ToString::to_string)
}

#[test]
fn source_facts_partitioned_alignment_retains_hidden_float_validation() {
    let finite = float_fixture(PType::F64, true, None);
    for stats in [false, true] {
        let invalid = float_fixture(PType::F64, stats, Some(f64::INFINITY));
        for (function, column) in [
            ("count", None),
            ("count", Some("row_id")),
            ("min", Some("row_id")),
        ] {
            let plan = aggregate(
                union(finite.scan(), invalid.scan()),
                &[],
                vec![measure(function, column, "n")],
            );
            let actual = plan_result(&plan, true);
            let expected = plan_result(&plan, false);
            assert_eq!(actual, expected, "{function} {column:?} stats={stats}");
            assert!(actual.unwrap_err().contains("finite"));
        }
    }
}

#[test]
fn source_facts_count_star_needs_no_float_values_and_exact_bounds_keep_footer_aggregates() {
    for ptype in [PType::F32, PType::F64] {
        let finite = float_fixture(ptype, true, None);
        let invalid = float_fixture(ptype, true, Some(f64::INFINITY));
        for (plan, expected) in [
            (
                aggregate(invalid.scan(), &[], vec![measure("count", None, "n")]),
                serde_json::json!({"n":8}),
            ),
            (
                aggregate(
                    invalid.scan(),
                    &[],
                    vec![measure("count", Some("value"), "n")],
                ),
                serde_json::json!({"n":7}),
            ),
            (
                aggregate(
                    union(finite.scan(), finite.scan()),
                    &[],
                    vec![
                        measure("count", Some("value"), "n"),
                        measure("min", Some("value"), "low"),
                        measure("max", Some("value"), "high"),
                    ],
                ),
                serde_json::json!({"n":14, "low":-1.5, "high":1.5}),
            ),
        ] {
            let prepared = prepare_relational(&plan, policy()).unwrap();
            assert!(prepared.root_has_file_kernel());
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), [expected]);
            assert!(
                !result
                    .execution
                    .native_io_certificate
                    .side_effects
                    .data_read
            );
        }
    }
}

fn attach_payload(input: VortexRelationalPlan, dimension: &Fixture) -> VortexRelationalPlan {
    join_payload(input, dimension, "id", Side::Left)
}

fn join_payload(
    input: VortexRelationalPlan,
    dimension: &Fixture,
    key: &str,
    payload: Side,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: input,
        right: dimension.scan(),
        kind: JoinKind::Inner,
        condition: None,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("row_id").unwrap(),
            right: ColumnRef::new(key).unwrap(),
        }],
        columns: [(Side::Left, "row_id"), (payload, "value")]
            .into_iter()
            .map(|(side, name)| VortexRelationalJoinColumn {
                side,
                column: ColumnRef::new(name).unwrap(),
                output_column: name.into(),
            })
            .collect(),
    }))
}

#[test]
fn source_facts_later_empty_build_cannot_skip_an_earlier_text_key() {
    use vortex::array::arrays::VarBinArray;
    let fact = invalid_text_fixture();
    let labels = Fixture::new(
        single("id", VarBinArray::from(vec!["ok", "last"]).into_array()),
        2,
    );
    let counts = |input| aggregate(input, &[], vec![measure("count", None, "n")]);
    // The first join checks text as a key. It returns only a numeric ID,
    // so its output validation cannot establish the earlier key obligation.
    let join_id = |input, build: &Fixture, key: &str| {
        let VortexRelationalPlan::Join(mut join) = attach_payload(input, build) else {
            unreachable!();
        };
        join.keys[0].left = ColumnRef::new(key).unwrap();
        join.columns.truncate(1);
        VortexRelationalPlan::Join(join)
    };
    let first = join_id(fact.scan(), &labels, "value");
    let reference = plan_result(&counts(first.clone()), false);
    assert!(
        reference.as_ref().unwrap_err().contains("invalid utf-8:"),
        "{reference:?}"
    );
    for keys in [vec![], vec![0_i64], vec![100_i64]] {
        let build = Fixture::new(
            single("id", PrimitiveArray::from_iter(keys.clone()).into_array()),
            2,
        );
        let second = join_id(first.clone(), &build, "row_id");
        assert_eq!(
            plan_result(&second, true),
            reference,
            "ordinary build {keys:?}"
        );
        assert_eq!(
            plan_result(&counts(second), true),
            reference,
            "later build {keys:?}"
        );
    }
}

#[test]
fn source_facts_empty_build_preserves_text_probe_validation() {
    use vortex::array::arrays::VarBinArray;
    let bad = invalid_text_fixture();
    let valid = payload_fixture(
        VarBinArray::from(vec!["ok", "middle", "last"]).into_array(),
        false,
    );
    let dimension = |values: Vec<Option<&str>>| {
        Fixture::new(single("id", VarBinArray::from(values).into_array()), 2)
    };
    let matching = dimension(vec![Some("ok")]);
    for kind in [JoinKind::Inner, JoinKind::LeftSemi, JoinKind::Right] {
        let query = |probe: &Fixture, build: &Fixture| {
            let VortexRelationalPlan::Join(mut join) = attach_payload(probe.scan(), build) else {
                unreachable!();
            };
            join.keys[0].left = ColumnRef::new("value").unwrap();
            join.kind = kind;
            aggregate(
                VortexRelationalPlan::Join(join),
                &[],
                vec![measure("count", None, "n")],
            )
        };
        let reference = plan_result(&query(&bad, &matching), false);
        assert!(
            reference.as_ref().unwrap_err().contains("invalid utf-8:"),
            "{reference:?}"
        );
        for values in [vec![], vec![None, None]] {
            let rows = if kind == JoinKind::Right {
                values.len()
            } else {
                0
            };
            let build = dimension(values);
            let control = query(&valid, &build);
            assert_eq!(
                plan_result(&control, true).unwrap(),
                [serde_json::json!({"n":rows})]
            );
            let plan = query(&bad, &build);
            for shape in [plan.clone(), plan.compact_streaming()] {
                let prepared = prepare_relational(&shape, policy()).unwrap();
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                let result = prepared.collect_jsonl(&CancellationToken::default());
                let actual = result.as_ref().map(json_rows).map_err(ToString::to_string);
                assert_eq!(actual, reference, "{kind:?}");
                assert_eq!(prepared.snapshot().completed_executions, 0);
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
            }
        }
    }
}

#[test]
fn source_facts_later_join_pruning_preserves_an_earlier_text_error() {
    let invalid = invalid_text_fixture();
    let dimension =
        |ids: Vec<i64>| Fixture::new(single("id", PrimitiveArray::from_iter(ids).into_array()), 2);
    let broad = dimension(vec![0, 1, 2]);
    let count = |input| aggregate(input, &[], vec![measure("count", None, "n")]);
    let facts = Fixture::new(
        single("row_id", PrimitiveArray::from_iter(0i64..3).into_array()),
        2,
    );
    for input in [
        attach_payload(invalid.scan(), &broad),
        join_payload(facts.scan(), &invalid, "row_id", Side::Right),
    ] {
        let reference = plan_result(&count(input.clone()), false);
        assert!(
            reference.as_ref().unwrap_err().contains("invalid utf-8:"),
            "{reference:?}"
        );
        for subset in [vec![2], vec![100], vec![]] {
            let later = dimension(subset.clone());
            let joined = attach_payload(input.clone(), &later);
            assert_eq!(
                plan_result(&joined, true),
                reference,
                "ordinary keys {subset:?}"
            );
            let VortexRelationalPlan::Join(mut id_only) = joined.clone() else {
                unreachable!()
            };
            id_only.columns.truncate(1);
            assert_eq!(
                plan_result(&VortexRelationalPlan::Join(id_only), true),
                reference,
                "validation-only payload {subset:?}"
            );
            assert_eq!(
                plan_result(&count(joined), true),
                reference,
                "later keys {subset:?}"
            );
        }
    }
}

#[test]
fn source_facts_later_join_cannot_bypass_an_earlier_condition() {
    let dimension =
        |ids: Vec<i64>| Fixture::new(single("id", PrimitiveArray::from_iter(ids).into_array()), 2);
    let fact = Fixture::new(
        single("row_id", PrimitiveArray::from_iter(0_i64..2).into_array()),
        2,
    );
    let broad = dimension(vec![0, 1]);
    let later = dimension(vec![1]);
    let attach_id = |input, dim: &Fixture| {
        let VortexRelationalPlan::Join(mut join) = attach_payload(input, dim) else {
            unreachable!();
        };
        join.columns.truncate(1);
        join
    };
    for kind in [
        JoinKind::Inner,
        JoinKind::Left,
        JoinKind::LeftSemi,
        JoinKind::LeftAnti,
    ] {
        let mut first = attach_id(fact.scan(), &broad);
        first.kind = kind;
        let one = Expression::new(
            ExprId::new("one").unwrap(),
            ExpressionKind::Literal(ScalarValue::Int64(1)),
        );
        let divided = Expression::new(
            ExprId::new("quotient").unwrap(),
            ExpressionKind::Binary {
                left: Box::new(one.clone()),
                op: shardloom_core::BinaryOp::Divide,
                right: Box::new(column("left.row_id")),
            },
        );
        first.condition = Some(Expression::new(
            ExprId::new("check").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(divided),
                op: ComparisonOp::Eq,
                right: Box::new(one),
            },
        ));
        let input = VortexRelationalPlan::Join(first);
        let reference = plan_result(&input, false);
        assert!(
            reference.as_ref().unwrap_err().contains("division by zero"),
            "{kind:?} {reference:?}"
        );
        let joined = VortexRelationalPlan::Join(attach_id(input, &later));
        assert_eq!(plan_result(&joined, true), reference, "{kind:?}");
    }
}

#[test]
fn source_facts_join_pruning_requires_exact_finite_earlier_payload() {
    let dimension =
        |ids: Vec<i64>| Fixture::new(single("id", PrimitiveArray::from_iter(ids).into_array()), 2);
    let broad = dimension((0..8).collect());
    let selective = dimension(vec![3]);
    for ptype in [PType::F32, PType::F64] {
        for (stats, invalid) in [
            (true, None),
            (false, None),
            (true, Some(f64::NAN)),
            (true, Some(f64::INFINITY)),
            (true, Some(f64::NEG_INFINITY)),
        ] {
            let fact = float_fixture(ptype, stats, invalid);
            let joined = attach_payload(attach_payload(fact.scan(), &broad), &selective);
            // Ordinary join output and a grouped consumer must agree about
            // which earlier probes a later dimension may eliminate.
            {
                let prepared = prepare_relational(&joined, policy()).unwrap();
                let before = prepared.snapshot().reserved_without_source_segment_cache();
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                let actual = prepared.collect_jsonl(&CancellationToken::default());
                #[cfg(debug_assertions)]
                assert_eq!(
                    observation.finish().source_probe_remaps,
                    u64::from(stats && invalid.is_none())
                );
                if invalid.is_some() {
                    assert!(actual.is_err(), "earlier invalid payload was skipped");
                    assert_eq!(prepared.snapshot().completed_executions, 0);
                } else {
                    let result = actual.unwrap();
                    assert_eq!(
                        json_rows(&result),
                        [serde_json::json!({"row_id":3,"value":0.5})]
                    );
                    assert_eq!(
                        result
                            .execution
                            .native_io_certificate
                            .source_pushdown_report
                            .accepted_operations
                            .iter()
                            .any(|op| op == "source_footer_finite_float_join_probe"),
                        stats
                    );
                }
                assert_eq!(
                    prepared.snapshot().reserved_without_source_segment_cache(),
                    before
                );
            }
            let plan = aggregate(joined, &[], vec![measure("sum", Some("value"), "total")]);
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let actual = prepared.collect_jsonl(&CancellationToken::default());
            if invalid.is_some() {
                // Row 5 fails at the first join, even though only row 3
                // survives the second one.
                assert!(actual.is_err(), "hidden nonfinite value was skipped");
                assert_eq!(prepared.snapshot().completed_executions, 0);
            } else {
                let result = actual.unwrap();
                assert_eq!(json_rows(&result), [serde_json::json!({"total":0.5})]);
                let cert = &result.execution.native_io_certificate;
                assert_eq!(
                    cert.join_work.direct_aggregate.probe_filters_pushed,
                    if stats { 2 } else { 1 }
                );
                assert_eq!(
                    cert.source_pushdown_report
                        .accepted_operations
                        .iter()
                        .any(|op| op == "source_footer_finite_float_join_probe"),
                    stats
                );
                drop(result);
                fact.replace();
                assert!(
                    prepared
                        .collect_jsonl(&CancellationToken::default())
                        .is_err()
                );
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn source_facts_native_alp_float_filters_preserve_signed_zero_nulls_and_aliases() {
    for ptype in [PType::F32, PType::F64] {
        let fixture = float_fixture(ptype, true, None);
        for alias in [false, true] {
            let name = if alias { "renamed" } else { "value" };
            for op in [
                ComparisonOp::Eq,
                ComparisonOp::NotEq,
                ComparisonOp::Lt,
                ComparisonOp::LtEq,
                ComparisonOp::Gt,
                ComparisonOp::GtEq,
            ] {
                let expected: Vec<_> = VALUES
                    .iter()
                    .enumerate()
                    .filter_map(|(index, value)| {
                        let value = (*value)?;
                        let keep = match op {
                            ComparisonOp::Eq => value == 0.0,
                            ComparisonOp::NotEq => value != 0.0,
                            ComparisonOp::Lt => value < 0.0,
                            ComparisonOp::LtEq => value <= 0.0,
                            ComparisonOp::Gt => value > 0.0,
                            ComparisonOp::GtEq => value >= 0.0,
                        };
                        keep.then_some(i64::try_from(index).unwrap())
                    })
                    .collect();
                for file_kernels in [false, true] {
                    let input = if alias {
                        project(
                            fixture.scan(),
                            vec![("row_id", column("row_id")), (name, column("value"))],
                        )
                    } else {
                        fixture.scan()
                    };
                    let plan = project(
                        filter(input, name, op, ScalarValue::Float64(-0.0)),
                        vec![("row_id", column("row_id"))],
                    );
                    let mut prepared = prepare_relational(&plan, policy()).unwrap();
                    if !file_kernels {
                        prepared.remove_file_kernels_for_reference().unwrap();
                    }
                    let result = prepared
                        .collect_jsonl(&CancellationToken::default())
                        .unwrap();
                    assert_eq!(
                        ids(&result),
                        expected,
                        "{ptype:?} {op:?} alias={alias} kernels={file_kernels}"
                    );
                    assert!(result.execution.native_io_certificate.is_certified());
                    assert!(
                        result
                            .execution
                            .native_io_certificate
                            .source_pushdown_report
                            .accepted_operations
                            .iter()
                            .any(|operation| operation == "source_footer_finite_float_predicate")
                    );
                    if matches!(op, ComparisonOp::Gt | ComparisonOp::Lt) {
                        assert!(
                            observed(&result, "alp_calls") > 0,
                            "ALP comparison did not dispatch"
                        );
                        assert!(observed(&result, "alp_rows") > 0);
                    }
                }
            }
        }
    }
}

#[test]
fn source_facts_native_missing_stats_and_inexact_literals_keep_typed_evaluation() {
    for (ptype, statistics, literal) in [(PType::F64, false, 0.0), (PType::F32, true, 0.1)] {
        let fixture = float_fixture(ptype, statistics, None);
        let plan = project(
            filter(
                fixture.scan(),
                "value",
                ComparisonOp::Gt,
                ScalarValue::Float64(literal),
            ),
            vec![("row_id", column("row_id"))],
        );
        let result = prepare_relational(&plan, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let expected: Vec<_> = VALUES
            .iter()
            .enumerate()
            .filter_map(|(index, value)| {
                value
                    .filter(|value| *value > literal)
                    .map(|_| i64::try_from(index).unwrap())
            })
            .collect();
        assert_eq!(ids(&result), expected);
        assert_eq!(observed(&result, "alp_calls"), 0);
        assert!(
            !result
                .execution
                .native_io_certificate
                .source_pushdown_report
                .accepted_operations
                .iter()
                .any(|operation| operation == "source_footer_finite_float_predicate")
        );
    }
}

#[test]
fn source_facts_native_nonfinite_and_replaced_sources_keep_failures() {
    for ptype in [PType::F32, PType::F64] {
        for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let fixture = float_fixture(ptype, true, Some(value));
            let plan = project(
                filter(
                    fixture.scan(),
                    "value",
                    ComparisonOp::Gt,
                    ScalarValue::Float64(0.0),
                ),
                vec![("row_id", column("row_id"))],
            );
            let result = prepare_relational(&plan, policy())
                .unwrap()
                .collect_jsonl(&CancellationToken::default());
            assert!(
                result.is_err(),
                "strict nonfinite source was admitted: {ptype:?} {value}"
            );
        }
        let fixture = float_fixture(ptype, true, None);
        let plan = filter(
            fixture.scan(),
            "value",
            ComparisonOp::Gt,
            ScalarValue::Float64(0.0),
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        fixture.replace();
        assert!(
            prepared
                .collect_jsonl(&CancellationToken::default())
                .is_err()
        );
    }
}

#[test]
fn source_facts_native_observations_are_per_call_and_release_all_credits() {
    let fixture = float_fixture(PType::F64, true, None);
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let plan = project(
        filter(
            fixture.scan(),
            "value",
            ComparisonOp::Gt,
            ScalarValue::Float64(0.0),
        ),
        vec![("row_id", column("row_id"))],
    );
    let prepared = prepare_relational_in_session(&plan, policy(), &session).unwrap();
    let first = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let calls = observed(&first, "alp_calls");
    drop(first);
    let second = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(observed(&second, "alp_calls"), calls);
    assert!(calls > 0);
    drop(second);
    drop(prepared);
    assert_eq!(session.snapshot().memory.reserved_bytes, 0);

    let session = ResidentVortexSession::with_serving_policy(
        32 << 20,
        1,
        crate::resident_session::ResidentServingPolicy::default(),
    )
    .unwrap();
    let prepared = prepare_relational_in_session(&plan, policy(), &session).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(ids(&result), vec![3, 5, 7]);
    let proof = &result
        .execution
        .native_io_certificate
        .source_pushdown_report
        .proof_basis;
    assert!(
        proof
            .split(|character: char| character.is_whitespace() || character == ';')
            .any(|entry| entry == "native_encoded_compare_scope=unavailable")
    );
    assert!(!proof.contains("native_encoded_compare_alp_calls="));
}

#[test]
fn typed_scan_temporal_filters_keep_exact_days_including_nulls_and_extremes() {
    use vortex::array::{arrays::ExtensionArray, dtype::Nullability};
    use vortex::extension::datetime::{Date, TimeUnit};

    let values = [
        Some(i32::MIN),
        None,
        Some(-1),
        Some(1),
        Some(0),
        Some(i32::MAX),
        Some(-1),
    ];
    let days = ExtensionArray::new(
        Date::new(TimeUnit::Days, Nullability::Nullable).erased(),
        PrimitiveArray::from_option_iter(values).into_array(),
    )
    .into_array();
    let fixture = payload_fixture(days, false);
    for (op, expected) in [
        (ComparisonOp::Eq, vec![2, 6]),
        (ComparisonOp::NotEq, vec![0, 3, 4, 5]),
        (ComparisonOp::Lt, vec![0]),
        (ComparisonOp::LtEq, vec![0, 2, 6]),
        (ComparisonOp::Gt, vec![3, 4, 5]),
        (ComparisonOp::GtEq, vec![2, 3, 4, 5, 6]),
    ] {
        for literal in [
            ScalarValue::Date32(-1),
            ScalarValue::Utf8("1969-12-31".to_owned()),
        ] {
            let input = project(
                fixture.scan(),
                vec![("row_id", column("row_id")), ("event", column("value"))],
            );
            let plan = project(
                filter(input, "event", op, literal),
                vec![("row_id", column("row_id"))],
            );
            let prepared = prepare_relational(&plan, policy()).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            for _ in 0..2 {
                let result = prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap();
                assert_eq!(ids(&result), expected);
                let cert = &result.execution.native_io_certificate;
                assert!(cert.is_certified());
                let [scan] = cert.file_scans.contracts.as_slice() else {
                    panic!("one bound scan")
                };
                assert_eq!(scan.delivered_rows, expected.len() as u64);
                assert_eq!(scan.pushed_predicate_columns, Some(vec!["value".into()]));
                assert_eq!(scan.output_columns, Some(vec!["row_id".into()]));
            }
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn typed_scan_temporal_range_proves_each_comparison() {
    use vortex::array::{arrays::ExtensionArray, dtype::Nullability};
    use vortex::extension::datetime::{TimeUnit, Timestamp};

    let required = Nullability::NonNullable;
    let fixture = payload_fixture(
        ExtensionArray::new(
            Timestamp::new(TimeUnit::Microseconds, required).erased(),
            PrimitiveArray::from_iter([i64::MIN, -2, -1, 0, 1, i64::MAX]).into_array(),
        )
        .into_array(),
        false,
    );
    let test = |name: &str, op, value| {
        Expression::new(
            ExprId::new("test").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column(name)),
                op,
                right: Box::new(literal(value)),
            },
        )
    };
    let and = |left, right| {
        Expression::new(
            ExprId::new("and").unwrap(),
            ExpressionKind::Binary {
                left: Box::new(left),
                op: shardloom_core::BinaryOp::And,
                right: Box::new(right),
            },
        )
    };
    let window = and(
        test(
            "value",
            ComparisonOp::GtEq,
            ScalarValue::TimestampMicros(-2),
        ),
        test("value", ComparisonOp::Lt, ScalarValue::TimestampMicros(1)),
    );
    let plan = project(
        VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: fixture.scan(),
            predicate: and(
                window,
                test("row_id", ComparisonOp::NotEq, ScalarValue::Int64(2)),
            ),
        })),
        vec![("row_id", column("row_id"))],
    );
    let result = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(ids(&result), [1, 3]);
    let work = &result.execution.native_io_certificate.file_scans.contracts[0];
    assert_eq!(work.delivered_rows, 2);
    assert!(
        work.pushed_predicate_columns
            .as_ref()
            .is_some_and(|columns| columns.iter().any(|name| name == "value")
                && columns.iter().any(|name| name == "row_id"))
    );
}

#[test]
fn typed_scan_temporal_range_cannot_hide_invalid_values() {
    use shardloom_core::temporal::{TemporalDType, TemporalKind, TemporalUnit, TemporalValue};
    use vortex::array::{arrays::ExtensionArray, dtype::Nullability};
    use vortex::extension::datetime::{Date, Time, TimeUnit};
    let required = Nullability::NonNullable;
    // No row should win. A raw ticks comparison would silently throw away
    // the invalid final input before the typed evaluator observes it.
    for (extension, kind, invalid, diagnostic) in [
        (
            Date::new(TimeUnit::Milliseconds, required).erased(),
            TemporalKind::Date64,
            1,
            "whole epoch day",
        ),
        (
            Time::new(TimeUnit::Microseconds, required).erased(),
            TemporalKind::Time(TemporalUnit::Microseconds),
            -1,
            "time-of-day",
        ),
    ] {
        let fixture = payload_fixture(
            ExtensionArray::new(
                extension,
                PrimitiveArray::from_iter([0_i64, 0, 0, 0, 0, invalid]).into_array(),
            )
            .into_array(),
            false,
        );
        let bound = TemporalDType::new(kind).unwrap();
        let barrier = project(
            filter(
                fixture.scan(),
                "value",
                ComparisonOp::Gt,
                ScalarValue::Temporal(TemporalValue::new(86_400_000, bound).unwrap()),
            ),
            vec![("row_id", column("row_id"))],
        );
        let error = plan_result(&barrier, true).unwrap_err();
        assert!(error.contains(diagnostic), "{error}");
        assert_eq!(error, plan_result(&barrier, false).unwrap_err());
    }
}

#[test]
fn source_facts_native_fastlanes_integer_dispatch_preserves_existing_semantics() {
    use vortex::encodings::fastlanes::{BitPacked, FoRData};
    let values = [
        Some(501_u64),
        Some(504),
        None,
        Some(500),
        Some(507),
        Some(503),
        Some(501),
        Some(505),
    ];
    let session = VortexSession::default();
    for family in ["bitpacked", "for"] {
        let primitive = PrimitiveArray::from_option_iter(values);
        let mut ctx = session.create_execution_ctx();
        let encoded = if family == "bitpacked" {
            BitPacked::encode(&primitive.into_array(), 10, &mut ctx)
                .unwrap()
                .into_array()
        } else {
            FoRData::encode(primitive, &mut ctx).unwrap().into_array()
        };
        let array = StructArray::new(
            ["row_id", "value"].into(),
            vec![PrimitiveArray::from_iter(0_i64..8).into_array(), encoded],
            8,
            Validity::NonNullable,
        )
        .into_array();
        let fixture = Fixture::new(array, 8);
        for op in [
            ComparisonOp::Eq,
            ComparisonOp::NotEq,
            ComparisonOp::Lt,
            ComparisonOp::LtEq,
            ComparisonOp::Gt,
            ComparisonOp::GtEq,
        ] {
            let plan = project(
                filter(fixture.scan(), "value", op, ScalarValue::UInt64(503)),
                vec![("row_id", column("row_id"))],
            );
            let result = prepare_relational(&plan, policy())
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let expected: Vec<_> = values
                .iter()
                .enumerate()
                .filter_map(|(index, value)| {
                    let value = (*value)?;
                    let keep = match op {
                        ComparisonOp::Eq => value == 503,
                        ComparisonOp::NotEq => value != 503,
                        ComparisonOp::Lt => value < 503,
                        ComparisonOp::LtEq => value <= 503,
                        ComparisonOp::Gt => value > 503,
                        ComparisonOp::GtEq => value >= 503,
                    };
                    keep.then_some(i64::try_from(index).unwrap())
                })
                .collect();
            assert_eq!(ids(&result), expected);
            assert!(observed(&result, &format!("{family}_calls")) > 0);
            assert_eq!(observed(&result, "alp_calls"), 0);
        }
    }
}

fn strict_cast(input: Expression, target_dtype: shardloom_core::LogicalDType) -> Expression {
    Expression::new(
        ExprId::new("convert").unwrap(),
        ExpressionKind::Cast {
            expr: Box::new(input),
            target_dtype,
        },
    )
}

#[test]
fn widening_alias_compares_the_original_encoded_column_and_preserves_nulls() {
    use shardloom_core::LogicalDType;
    use vortex::encodings::fastlanes::FoRData;
    let values = [
        Some(501u16),
        Some(504),
        None,
        Some(500),
        Some(507),
        Some(503),
        Some(501),
        Some(505),
    ];
    let session = VortexSession::default();
    let encoded = FoRData::encode(
        PrimitiveArray::from_option_iter(values),
        &mut session.create_execution_ctx(),
    )
    .unwrap();
    let fixture = Fixture::new(
        StructArray::new(
            ["row_id", "value"].into(),
            vec![
                PrimitiveArray::from_iter(0i64..8).into_array(),
                encoded.into_array(),
            ],
            values.len(),
            Validity::NonNullable,
        )
        .into_array(),
        values.len(),
    );
    for op in [
        ComparisonOp::Eq,
        ComparisonOp::NotEq,
        ComparisonOp::Lt,
        ComparisonOp::LtEq,
        ComparisonOp::Gt,
        ComparisonOp::GtEq,
    ] {
        let execute = |expr: Expression| {
            let input = project(
                fixture.scan(),
                vec![("row_id", column("row_id")), ("alias", column("value"))],
            );
            let plan = project(
                filter_expression(input, expr, op, ScalarValue::Int64(503)),
                vec![("row_id", column("row_id"))],
            );
            prepare_relational(&plan, policy())
                .unwrap()
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        };
        let direct = execute(column("alias"));
        assert!(observed(&direct, "for_calls") > 0);
        assert!(!ids(&direct).contains(&2));
        for target in [LogicalDType::Int64, LogicalDType::UInt64] {
            let widened = execute(strict_cast(column("alias"), target));
            assert_eq!(json_rows(&widened), json_rows(&direct));
            assert!(widened.execution.native_io_certificate.is_certified());
            assert_eq!(
                observed(&widened, "for_calls"),
                observed(&direct, "for_calls")
            );
            let reads = |result: &CollectedVortexRelational| {
                let work = &result.execution.native_io_certificate.file_scans.sources[0];
                (work.completed_read_bytes, work.completed_read_requests)
            };
            assert_eq!(reads(&widened), reads(&direct));
        }
    }
}

#[test]
fn widening_predicate_can_reject_a_file_without_reading_any_values() {
    use shardloom_core::LogicalDType;
    let array = StructArray::new(
        ["row_id", "n"].into(),
        vec![
            PrimitiveArray::from_iter(0i64..4).into_array(),
            PrimitiveArray::from_option_iter([Some(-123i8), None, Some(19), Some(25)]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )
    .into_array();
    let fixture = Fixture::with_strategy_statistics(
        array,
        4,
        vec![],
        super::super::super::super::native_flat_layout::SequentialNativeFlatLayout::strategy(1),
        vec![Stat::Min, Stat::Max, Stat::NullCount],
    );
    for expr in [column("n"), strict_cast(column("n"), LogicalDType::Int64)] {
        let plan = project(
            filter_expression(
                fixture.scan(),
                expr,
                ComparisonOp::Gt,
                ScalarValue::Int64(26),
            ),
            vec![("row_id", column("row_id"))],
        );
        let result = prepare_relational(&plan, policy())
            .unwrap()
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(ids(&result), Vec::<i64>::new());
        let work = &result.execution.native_io_certificate.file_scans.sources[0];
        assert_eq!(work.completed_read_bytes, 0);
        assert_eq!(work.completed_read_requests, 0);
    }
}

#[test]
fn fallible_integer_conversion_cannot_hide_an_error_on_a_rejected_row() {
    use shardloom_core::LogicalDType;
    let values = PrimitiveArray::from_iter([1u64, u64::MAX, 2]).into_array();
    let fixture = Fixture::new(single("n", values), 3);
    let cast = || strict_cast(column("n"), LogicalDType::Int64);
    let first_error = |plan: VortexRelationalPlan| {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        let error = prepared
            .collect_jsonl(&CancellationToken::default())
            .err()
            .unwrap();
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
        error.to_string()
    };
    let expected = first_error(project(fixture.scan(), vec![("value", cast())]));
    assert!(expected.contains("cannot be converted"), "{expected}");
    let rejected = filter_expression(
        fixture.scan(),
        cast(),
        ComparisonOp::Eq,
        ScalarValue::Int64(1),
    );
    assert_eq!(first_error(rejected), expected);
    let tolerant = Expression::new(
        ExprId::new("tolerant").unwrap(),
        ExpressionKind::TryCast {
            expr: Box::new(column("n")),
            target_dtype: LogicalDType::Int64,
        },
    );
    let plan = filter_expression(
        fixture.scan(),
        tolerant,
        ComparisonOp::NotEq,
        ScalarValue::Int64(1),
    );
    let result = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&result), vec![serde_json::json!({"n": 2})]);
}

#[test]
fn source_facts_partitioned_decimal_alignment_requires_each_held_file() {
    use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};
    let file = |statistics: bool, last: i128| {
        payload_fixture(
            if last > 9999 {
                // Production storage may carry a value outside its declared
                // precision, even though a canonical constructor rejects it.
                crate::native_provider_memory::decimal::fixture(
                    vortex::buffer::Buffer::copy_from([-9999_i128, 0, last]),
                    DecimalDType::new(4, 2),
                    Validity::from_iter([true, false, true]),
                )
            } else {
                DecimalArray::from_option_iter(
                    [Some(-9999_i128), None, Some(last)],
                    DecimalDType::new(4, 2),
                )
                .into_array()
            },
            statistics,
        )
    };
    let first = file(true, 9999);
    let count = |right: &Fixture| {
        aggregate(
            union(first.scan(), right.scan()),
            &[],
            vec![measure("count", None, "n")],
        )
    };
    for statistics in [false, true] {
        let second = file(statistics, 1234);
        let plan = count(&second);
        let expected = plan_result(&plan, false).unwrap();
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert_eq!(prepared.root_has_file_kernel(), statistics);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert_eq!(expected, [serde_json::json!({"n":6})]);
        let certificate = &result.execution.native_io_certificate;
        assert!(certificate.is_certified());
        assert_eq!(certificate.side_effects.data_read, !statistics);
        assert!(!certificate.fallback_attempted);
    }
    let invalid = file(false, 10000);
    let plan = count(&invalid);
    let expected = plan_result(&plan, false);
    assert!(
        expected.as_ref().unwrap_err().contains("precision"),
        "{expected:?}"
    );
    assert_eq!(plan_result(&plan, true), expected);
}

fn validation_pair(text_first: bool, bad_text: bool, bad_number: bool) -> Fixture {
    use vortex::array::arrays::VarBinArray;
    let text = if bad_text {
        invalid_text()
    } else {
        VarBinArray::from(vec!["ok", "middle", "last"]).into_array()
    };
    let mid = if bad_number { f64::INFINITY } else { 8.0 };
    let number = PrimitiveArray::from_iter([7_f64, mid, 9.0]).into_array();
    let text = ("text", text);
    let number = ("number", number);
    let fields = if text_first {
        [text, number]
    } else {
        [number, text]
    };
    Fixture::new(StructArray::from_fields(&fields).unwrap().into_array(), 3)
}

#[test]
fn source_facts_simultaneous_failures_keep_the_first_checked_field() {
    // Both fields are checked by the union. A simple metadata count on
    // one file has no value obligation, so it cannot serve as this oracle.
    for text_first in [true, false] {
        let valid = validation_pair(text_first, false, false);
        let attempt = |text, number, kernels, lanes| {
            let input = validation_pair(text_first, text, number);
            let plan = aggregate(
                union(valid.scan(), input.scan()),
                &[],
                vec![measure("count", None, "n")],
            );
            plan_result_with_lanes(&plan, kernels, lanes)
        };
        let text = attempt(true, false, false, 1).unwrap_err();
        let number = attempt(false, true, false, 1).unwrap_err();
        assert!(text.contains("invalid utf-8:"), "{text}");
        assert!(number.contains("finite"), "{number}");
        let expected = attempt(true, true, false, 1).unwrap_err();
        // The reader checks the string encoding before numeric result
        // validation, even when the float is first in the declared schema.
        assert_eq!(expected, text);
        for lanes in [1, 4] {
            assert_eq!(attempt(true, true, true, lanes).unwrap_err(), expected);
            assert_eq!(
                attempt(false, false, true, lanes).unwrap(),
                vec![serde_json::json!({"n":6})]
            );
        }
    }
}

#[test]
fn source_facts_malformed_unmatched_build_text_preserves_the_serial_obligation() {
    use vortex::array::arrays::VarBinArray;
    let probe = Fixture::new(
        single(
            "row_id",
            PrimitiveArray::from_iter([0_i64, 0, 0]).into_array(),
        ),
        1,
    );
    let valid = payload_fixture(
        VarBinArray::from(vec!["ok", "good", "last"]).into_array(),
        false,
    );
    let bad = invalid_text_fixture();
    for (build, malformed) in [(&bad, true), (&valid, false)] {
        let plan = join_payload(probe.scan(), build, "row_id", Side::Right);
        let serial = plan_result_with_lanes(&plan, false, 1);
        if malformed {
            assert!(serial.as_ref().unwrap_err().contains("invalid utf-8:"));
        } else {
            assert_eq!(
                serial.as_ref().unwrap(),
                &vec![serde_json::json!({"row_id":0, "value":"ok"}); 3]
            );
        }
        for lanes in [1, 4] {
            assert_eq!(plan_result_with_lanes(&plan, true, lanes), serial);
        }
    }
}

#[test]
fn source_facts_scan_and_probe_require_the_same_complete_finite_file_domain() {
    for ptype in [PType::F32, PType::F64] {
        for (statistics, bad) in [
            (true, None),
            (false, None),
            (true, Some(f64::INFINITY)),
            (true, Some(f64::NAN)),
        ] {
            let fixture = float_fixture(ptype, statistics, bad);
            let prepared = prepare_relational(&fixture.scan(), policy()).unwrap();
            let PreparedRoot::Bound(root) = &prepared.root else {
                panic!("fixture lost its physical scan")
            };
            let kind = root.semantic_kind();
            let validate =
                |fields: &[(String, DType)]| join_probe::validated_scan(&prepared, kind, fields);
            assert_eq!(
                validate(&root.fields),
                statistics && bad.is_none(),
                "{ptype:?} {statistics} {bad:?}"
            );
            let mut fields = root.fields.clone();
            let (_, dtype) = fields.last_mut().unwrap();
            *dtype = dtype.as_nonnullable();
            assert!(!validate(&fields));
            fields.reverse();
            assert!(!validate(&fields));
        }
    }
}
