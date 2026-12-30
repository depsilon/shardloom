use super::*;
use crate::{
    query_primitive::VortexSimpleAggregateMeasure as Measure,
    relational_query::{
        VortexRelationalAggregate, VortexRelationalFilter, VortexRelationalLimit,
        VortexRelationalOrderKey, VortexRelationalProject, VortexRelationalSort,
    },
};
use shardloom_core::{ComparisonOp, ExprId, Expression, ExpressionKind, ScalarValue};

#[path = "local_primitive_relational_provider_normalization_tests.rs"]
mod normalization_tests;

#[path = "local_primitive_relational_provider_payload_tests.rs"]
mod payload_tests;

#[path = "local_primitive_relational_provider_temporal_order_tests.rs"]
mod temporal_order_tests;

#[path = "local_primitive_relational_source_facts_native_tests.rs"]
mod source_facts_native_tests;

fn union(left: VortexRelationalPlan, right: VortexRelationalPlan) -> VortexRelationalPlan {
    VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left,
        right,
        kind: SetKind::UnionAll,
    }))
}

fn column(name: &str) -> Expression {
    Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap())
}
fn measure(function: &str, name: Option<&str>, alias: &str) -> Measure {
    Measure::new(
        function,
        name.map(|name| ColumnRef::new(name).unwrap()),
        alias.into(),
    )
}
fn aggregate(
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
fn filter(
    input: VortexRelationalPlan,
    name: &str,
    op: ComparisonOp,
    literal: ScalarValue,
) -> VortexRelationalPlan {
    filter_expression(input, column(name), op, literal)
}
fn filter_expression(
    input: VortexRelationalPlan,
    left: Expression,
    op: ComparisonOp,
    literal: ScalarValue,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input,
        predicate: Expression::new(
            ExprId::new("predicate").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(left),
                op,
                right: Box::new(Expression::literal(
                    ExprId::new("literal").unwrap(),
                    literal,
                )),
            },
        ),
    }))
}
fn sort(input: VortexRelationalPlan, name: &str) -> VortexRelationalPlan {
    VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input,
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new(name).unwrap(),
            descending: false,
            nulls: Some(crate::relational_query::VortexRelationalNullOrder::First),
        }],
    }))
}

fn sort_without_null_order(input: VortexRelationalPlan, name: &str) -> VortexRelationalPlan {
    let mut plan = sort(input, name);
    let VortexRelationalPlan::Sort(sort) = &mut plan else {
        unreachable!()
    };
    sort.keys[0].nulls = None;
    plan
}
fn range(input: VortexRelationalPlan, count: usize, offset: usize) -> VortexRelationalPlan {
    VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input,
        offset,
        count,
    }))
}

#[test]
fn prepared_file_prefix_validates_payload_and_keeps_stable_winners() {
    let fixture = Fixture::new(
        StructArray::new(
            ["rank", "payload"].into(),
            vec![
                PrimitiveArray::from_iter([4i64, 2, 5, 1, 3, 0]).into_array(),
                PrimitiveArray::from_iter([14i64, 12, 15, 11, 13, 10]).into_array(),
            ],
            6,
            Validity::NonNullable,
        )
        .into_array(),
        2,
    );
    for keep_payload in [false, true] {
        let mut fields = vec![("k", column("rank"))];
        if keep_payload {
            fields.push(("payload", column("payload")));
        }
        // The outer sort consumes the completed inner range. A specialized
        // single-sort file request cannot represent this composition.
        let inner = range(sort(project(fixture.scan(), fields), "k"), 2, 1);
        let plan = sort(inner, "k");
        for file_kernels in [true, false] {
            let mut prepared = prepare_relational(&plan, policy()).unwrap();
            if !file_kernels {
                prepared.remove_file_kernels_for_reference().unwrap();
            }
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            let rows = json_rows(&result);
            assert_eq!(
                rows.iter()
                    .map(|row| row["k"].as_i64().unwrap())
                    .collect::<Vec<_>>(),
                [1, 2]
            );
            if keep_payload {
                assert_eq!(
                    rows.iter()
                        .map(|row| row["payload"].as_i64().unwrap())
                        .collect::<Vec<_>>(),
                    [11, 12]
                );
            }
            let proof = &result
                .execution
                .native_io_certificate
                .source_pushdown_report
                .proof_basis;
            // Compilation now admits the inner bounded sort as one file kernel.
            // The shared operator also validates non-key columns before pruning.
            let expected = if file_kernels { 0 } else { 6 };
            assert!(
                proof
                    .split_whitespace()
                    .any(|field| field
                        == format!("streaming_ordering_prefix_rows_validated={expected}")),
                "expected the prefix to validate {expected} fixture rows"
            );
            assert!(proof.split_whitespace().any(|field| field
                == format!(
                    "native_pipeline_file_kernel_invocations={}",
                    u64::from(file_kernels)
                )));
        }
    }
}

#[path = "local_primitive_relational_provider_group_tests.rs"]
mod group_tests;

fn fixture() -> Fixture {
    Fixture::new(
        keyed(&[Some(2), None, Some(1), Some(2), None], &[7, 8, 9, 10, 11]),
        2,
    )
}

fn literal(value: ScalarValue) -> Expression {
    Expression::literal(ExprId::new("literal").unwrap(), value)
}

fn call(name: &str, args: Vec<Expression>) -> Expression {
    Expression::new(
        ExprId::new(name).unwrap(),
        ExpressionKind::FunctionCall {
            name: name.into(),
            args,
        },
    )
}

fn project(
    input: VortexRelationalPlan,
    expressions: Vec<(&str, Expression)>,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input,
        expressions: expressions
            .into_iter()
            .map(|(name, value)| (name.into(), value))
            .collect(),
    }))
}

fn subtract(name: &str, offset: i64) -> Expression {
    Expression::new(
        ExprId::new("shift").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(column(name)),
            op: shardloom_core::BinaryOp::Subtract,
            right: Box::new(literal(ScalarValue::Int64(offset))),
        },
    )
}

fn assert_provider_matches_general(plan: &VortexRelationalPlan, kind: VortexQueryPrimitiveKind) {
    let mut general = prepare_relational(plan, policy()).unwrap();
    general.remove_file_kernels_for_reference().unwrap();
    let expected = general
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    for equivalent in [plan.clone(), plan.clone().compact_streaming()] {
        let optimized = prepare_relational(&equivalent, policy()).unwrap();
        assert!(optimized.root_has_file_kernel(), "expected {kind:?}");
        let baseline = optimized.snapshot().reserved_without_source_segment_cache();
        for completed in 1..=2 {
            let result = optimized
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), json_rows(&expected));
            assert_eq!(
                result.result_schema_json.value(),
                expected.result_schema_json.value()
            );
            let report = result.execution.primitive_execution.as_ref().unwrap();
            assert_eq!(report.primitive_kind, kind);
            assert!(!report.fallback_execution_allowed);
            assert_eq!(result.execution.runtime.prepared_source_opens, 1);
            assert_eq!(result.execution.runtime.completed_executions, completed);
            drop(result);
            assert_eq!(
                optimized.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[test]
fn shared_provider_float_groups_merge_signed_zero_and_preserve_selected_bits() {
    let fixture = Fixture::new(
        single(
            "zero",
            PrimitiveArray::from_iter([-0.0_f64, 0.0, -0.0]).into_array(),
        ),
        1,
    );
    let plan = aggregate(
        fixture.scan(),
        &["zero"],
        vec![
            measure("count", None, "rows"),
            measure("count_distinct", Some("zero"), "distinct"),
            measure("min", Some("zero"), "first"),
        ],
    );
    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        vec![serde_json::json!({"zero":-0.0,"rows":3,"distinct":1,"first":-0.0})]
    );
    prepared
        .for_each_batch(&CancellationToken::default(), |array, context| {
            for name in ["zero", "first"] {
                let value = crate::local_primitives::logical_field_from_native_array(&array, name)?;
                let scalar = crate::local_primitives::result_batch::scalar_value(
                    &value,
                    0,
                    &mut context.native_session().create_execution_ctx(),
                )?;
                let crate::local_primitives::result_batch::Value::Float(value) = scalar else {
                    panic!("floating output type changed")
                };
                assert_eq!(value.to_bits(), (-0.0_f64).to_bits());
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn shared_provider_count_aggregate_sort_alias_and_offset_match_complete_typed_semantics() {
    let fixture = fixture();
    let count = aggregate(fixture.scan(), &[], vec![measure("count", None, "total")]);
    assert_provider_matches_general(&count, VortexQueryPrimitiveKind::CountAll);
    let filtered = filter(
        fixture.scan(),
        "entity",
        ComparisonOp::Eq,
        ScalarValue::UInt64(2),
    );
    assert_provider_matches_general(
        &aggregate(
            filtered.clone(),
            &[],
            vec![measure("count", None, "present")],
        ),
        VortexQueryPrimitiveKind::CountWhere,
    );
    assert_provider_matches_general(
        &range(sort(filtered, "amount"), 1, 1),
        VortexQueryPrimitiveKind::SortRows,
    );
    let grouped = aggregate(
        fixture.scan(),
        &["entity"],
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("amount"), "sum"),
            measure("min", Some("amount"), "min"),
            measure("count_distinct", Some("amount"), "distinct"),
        ],
    );
    let grouped = range(
        sort(
            filter(grouped, "rows", ComparisonOp::Gt, ScalarValue::UInt64(1)),
            "entity",
        ),
        2,
        0,
    );
    let grouped = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: grouped,
        expressions: vec![
            ("total".into(), column("sum")),
            ("key".into(), column("entity")),
            ("minimum".into(), column("min")),
            ("distinct".into(), column("distinct")),
        ],
    }));
    assert_provider_matches_general(&grouped, VortexQueryPrimitiveKind::SimpleAggregate);
}

#[test]
fn shared_provider_preserves_operator_order_and_does_not_hide_invalid_projection() {
    let fixture = fixture();
    let limited_then_filtered = range(
        sort(
            filter(
                range(fixture.scan(), 2, 1),
                "entity",
                ComparisonOp::Eq,
                ScalarValue::UInt64(1),
            ),
            "amount",
        ),
        1,
        0,
    );
    assert!(
        !prepare_relational(&limited_then_filtered, policy())
            .unwrap()
            .root_has_file_kernel()
    );
    let projected = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
        input: fixture.scan(),
        expressions: vec![
            ("bad".into(), column("absent")),
            ("entity".into(), column("entity")),
        ],
    }));
    assert!(
        prepare_relational(
            &aggregate(projected, &["entity"], vec![measure("count", None, "rows")]),
            policy()
        )
        .is_err()
    );
    let zero = range(sort(fixture.scan(), "amount"), 0, 2);
    let prepared = prepare_relational(&zero, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    assert_eq!(prepared.execute_owned().unwrap().execution.output_rows, 0);
}

#[test]
fn shared_provider_final_consumer_cancellation_and_generation_failure_are_terminal() {
    for count in [true, false] {
        let fixture = fixture();
        let plan = if count {
            aggregate(fixture.scan(), &[], vec![measure("count", None, "rows")])
        } else {
            range(sort(fixture.scan(), "amount"), 2, 0)
        };
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(prepared.root_has_file_kernel());
        let token = CancellationToken::default();
        assert!(
            prepared
                .for_each_batch(&token, |_, _| {
                    token.cancel();
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert!(
            prepared
                .for_each_batch(&CancellationToken::default(), |_, _| {
                    fixture.replace();
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(prepared.snapshot().completed_executions, 0);
    }
}

#[test]
fn shared_provider_derived_unsigned_signed_groups_and_measures_keep_exact_domains() {
    let fixture = Fixture::new(
        single(
            "value",
            PrimitiveArray::from_iter([0_u32, 1, u32::MAX, 1]).into_array(),
        ),
        2,
    );
    let projection = project(
        fixture.scan(),
        vec![
            ("original", column("value")),
            ("shifted", subtract("value", 3)),
            ("constant", literal(ScalarValue::Int64(7))),
        ],
    );
    assert_provider_matches_general(
        &aggregate(
            projection,
            &["constant", "original", "shifted"],
            vec![measure("count", None, "n")],
        ),
        VortexQueryPrimitiveKind::SimpleAggregate,
    );
    let projection = project(fixture.scan(), vec![("shifted", subtract("value", 3))]);
    assert_provider_matches_general(
        &aggregate(
            projection,
            &[],
            vec![
                measure("sum", Some("shifted"), "sum"),
                measure("avg", Some("shifted"), "mean"),
            ],
        ),
        VortexQueryPrimitiveKind::SimpleAggregate,
    );

    let wide = Fixture::new(
        single("value", PrimitiveArray::from_iter([i64::MIN]).into_array()),
        1,
    );
    let plan = aggregate(
        project(wide.scan(), vec![("shifted", subtract("value", 1))]),
        &[],
        vec![measure("sum", Some("shifted"), "sum")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    assert!(prepared.execute_owned().is_err());
}

#[test]
fn shared_provider_temporal_and_domain_functions_match_general_in_compositions() {
    use vortex::array::arrays::VarBinViewArray;
    let time = Fixture::new(
        single(
            "seconds",
            PrimitiveArray::from_option_iter([Some(-61_i64), Some(-1), Some(0), Some(60), None])
                .into_array(),
        ),
        2,
    );
    for function in ["extract_minute", "date_trunc_minute"] {
        let plan = aggregate(
            project(
                time.scan(),
                vec![("key", call(function, vec![column("seconds")]))],
            ),
            &["key"],
            vec![measure("count", None, "n")],
        );
        assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
    }
    let domain = Fixture::new(
        single(
            "address",
            VarBinViewArray::from_iter_nullable_str([
                Some("https://www.example.com:80/path"),
                Some("http://no-path"),
                Some("http://é.test/a"),
                Some("https://www.example.com:80/other"),
                Some("http://a/x\ny"),
                None,
            ])
            .into_array(),
        ),
        2,
    );
    for function in ["url_domain", "regex_domain"] {
        let plan = aggregate(
            project(
                domain.scan(),
                vec![("key", call(function, vec![column("address")]))],
            ),
            &["key"],
            vec![measure("count", None, "n")],
        );
        assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
    }
    let replacement = call(
        "regexp_replace",
        vec![
            column("address"),
            literal(ScalarValue::Utf8(r"^https?://(?:www\.)?([^/]+)/.*$".into())),
            literal(ScalarValue::Utf8(r"\1".into())),
        ],
    );
    assert_provider_matches_general(
        &aggregate(
            project(domain.scan(), vec![("key", replacement)]),
            &["key"],
            vec![measure("count", None, "n")],
        ),
        VortexQueryPrimitiveKind::SimpleAggregate,
    );
    let unsupported = project(
        domain.scan(),
        vec![(
            "key",
            call(
                "regexp_replace",
                vec![
                    column("address"),
                    literal(ScalarValue::Utf8(".*".into())),
                    literal(ScalarValue::Utf8("x".into())),
                ],
            ),
        )],
    );
    assert!(prepare_relational(&unsupported, policy()).is_err());

    let overflow = Fixture::new(
        single(
            "seconds",
            PrimitiveArray::from_iter([i64::MIN]).into_array(),
        ),
        1,
    );
    let plan = aggregate(
        project(
            overflow.scan(),
            vec![("key", call("date_trunc_minute", vec![column("seconds")]))],
        ),
        &["key"],
        vec![measure("count", None, "n")],
    );
    let optimized = prepare_relational(&plan, policy()).unwrap();
    let mut general = prepare_relational(&plan, policy()).unwrap();
    general.remove_file_kernels_for_reference().unwrap();
    assert!(optimized.execute_owned().is_err());
    assert!(general.execute_owned().is_err());
}

#[test]
fn shared_provider_does_not_confuse_character_and_byte_length() {
    use vortex::array::arrays::VarBinViewArray;
    let text = Fixture::new(
        single(
            "text",
            VarBinViewArray::from_iter_nullable_str([Some("é"), Some("a"), None]).into_array(),
        ),
        2,
    );
    let bytes = aggregate(
        project(
            text.scan(),
            vec![("size", call("octet_length", vec![column("text")]))],
        ),
        &[],
        vec![measure("avg", Some("size"), "mean")],
    );
    assert_provider_matches_general(&bytes, VortexQueryPrimitiveKind::SimpleAggregate);
    let chars = aggregate(
        project(
            text.scan(),
            vec![("size", call("length", vec![column("text")]))],
        ),
        &[],
        vec![measure("avg", Some("size"), "mean")],
    );
    let prepared = prepare_relational(&chars, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    assert_eq!(
        json_rows(
            &prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        ),
        vec![serde_json::json!({"mean":1.0})]
    );
}

#[test]
fn shared_provider_conditional_groups_use_expression_roles_and_preserve_nullable_ordering() {
    use vortex::array::arrays::VarBinViewArray;
    let fixture = Fixture::new(
        StructArray::try_new(
            FieldNames::from(["a", "b", "text"]),
            vec![
                PrimitiveArray::from_iter([0_u8, 1, 0, 0]).into_array(),
                PrimitiveArray::from_iter([0_i16, 0, 0, 2]).into_array(),
                VarBinViewArray::from_iter_str(["chosen", "unused", "chosen", "unused"])
                    .into_array(),
            ],
            4,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array(),
        2,
    );
    let zero = |name: &str| {
        Expression::new(
            ExprId::new("zero").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column(name)),
                op: ComparisonOp::Eq,
                right: Box::new(literal(ScalarValue::Int64(0))),
            },
        )
    };
    let condition = Expression::new(
        ExprId::new("and").unwrap(),
        ExpressionKind::Binary {
            left: Box::new(zero("a")),
            op: shardloom_core::BinaryOp::And,
            right: Box::new(zero("b")),
        },
    );
    let plan = aggregate(
        project(
            fixture.scan(),
            vec![(
                "key",
                call(
                    "case_when",
                    vec![
                        condition,
                        column("text"),
                        literal(ScalarValue::Utf8(String::new())),
                    ],
                ),
            )],
        ),
        &["key"],
        vec![measure("count", None, "n")],
    );
    assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);

    let fixture = super::provider_tests::fixture();
    let mut sorted = sort(
        aggregate(
            fixture.scan(),
            &["entity"],
            vec![measure("count", None, "n")],
        ),
        "entity",
    );
    let VortexRelationalPlan::Sort(sort) = &mut sorted else {
        unreachable!()
    };
    sort.keys[0].nulls = None;
    let prepared = prepare_relational(&sorted, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    assert!(prepared.execute_owned().is_err());
}

#[test]
fn shared_provider_computed_group_measures_keep_proven_nonnull_order() {
    let text = Fixture::new(
        single(
            "text",
            vortex::array::arrays::VarBinViewArray::from_iter_str(["a", "é", "a"]).into_array(),
        ),
        1,
    );
    let grouped = aggregate(
        project(
            text.scan(),
            vec![
                ("key", column("text")),
                ("bytes", call("octet_length", vec![column("text")])),
            ],
        ),
        &["key"],
        vec![
            measure("avg", Some("bytes"), "mean"),
            measure("count", None, "rows"),
        ],
    );
    assert_provider_matches_general(
        &range(
            sort_without_null_order(
                filter(grouped, "rows", ComparisonOp::Gt, ScalarValue::UInt64(0)),
                "mean",
            ),
            2,
            0,
        ),
        VortexQueryPrimitiveKind::SimpleAggregate,
    );
}

#[test]
fn shared_provider_does_not_assume_nullable_or_empty_measures_have_values() {
    let fixture = fixture();
    let nullable = sort_without_null_order(
        aggregate(
            fixture.scan(),
            &["amount"],
            vec![measure("avg", Some("entity"), "mean")],
        ),
        "mean",
    );
    let empty_scalar = sort_without_null_order(
        aggregate(
            filter(
                fixture.scan(),
                "amount",
                ComparisonOp::Lt,
                ScalarValue::Int64(0),
            ),
            &[],
            vec![measure("avg", Some("amount"), "mean")],
        ),
        "mean",
    );
    for plan in [nullable, empty_scalar] {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(!prepared.root_has_file_kernel());
        assert!(prepared.execute_owned().is_err());
    }
}

fn having_fixture() -> Fixture {
    Fixture::new(
        keyed(
            &[None, None, Some(0), None, Some(2), Some(1), None],
            &[1, 1, 2, 2, 2, 3, 4],
        ),
        2,
    )
}

fn assert_typed_having_rows(plan: &VortexRelationalPlan, expected: &[serde_json::Value]) {
    let prepared = prepare_relational(plan, policy()).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    for completed in 1..=2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert!(!prepared.root_has_file_kernel());
        assert!(result.execution.primitive_execution.is_none());
        assert_eq!(result.execution.runtime.completed_executions, completed);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
}

fn numeric_having_fixture(values: ArrayRef) -> Fixture {
    let len = values.len();
    Fixture::new(
        StructArray::try_new(
            FieldNames::from(["group", "value"]),
            vec![
                PrimitiveArray::from_iter(0..u64::try_from(len).unwrap()).into_array(),
                values,
            ],
            len,
            Validity::NonNullable,
        )
        .unwrap()
        .into_array(),
        2,
    )
}

fn assert_exact_numeric_having(
    fixture: &Fixture,
    function: &str,
    threshold: &ScalarValue,
    expected_order: &[std::cmp::Ordering],
) {
    use std::cmp::Ordering::{Equal, Greater, Less};
    for op in [
        ComparisonOp::Eq,
        ComparisonOp::NotEq,
        ComparisonOp::Lt,
        ComparisonOp::LtEq,
        ComparisonOp::Gt,
        ComparisonOp::GtEq,
    ] {
        let plan = project(
            sort(
                filter(
                    aggregate(
                        fixture.scan(),
                        &["group"],
                        vec![measure(function, Some("value"), "reduced")],
                    ),
                    "reduced",
                    op,
                    threshold.clone(),
                ),
                "group",
            ),
            vec![("group", column("group"))],
        );
        let expected = expected_order
            .iter()
            .enumerate()
            .filter(|(_, order)| match op {
                ComparisonOp::Eq => **order == Equal,
                ComparisonOp::NotEq => **order != Equal,
                ComparisonOp::Lt => **order == Less,
                ComparisonOp::LtEq => **order != Greater,
                ComparisonOp::Gt => **order == Greater,
                ComparisonOp::GtEq => **order != Less,
            })
            .map(|(group, _)| serde_json::json!({"group":group}))
            .collect::<Vec<_>>();
        assert_typed_having_rows(&plan, &expected);
    }
}

#[test]
fn shared_provider_having_float_reductions_keep_exact_large_integer_comparisons() {
    use std::cmp::Ordering::{Greater, Less};
    let fixture = numeric_having_fixture(
        PrimitiveArray::from_iter([
            -9_007_199_254_740_994.0_f64,
            -9_007_199_254_740_992.0,
            0.0,
            9_007_199_254_740_992.0,
            9_007_199_254_740_994.0,
            9_223_372_036_854_775_808.0,
            18_446_744_073_709_551_616.0,
        ])
        .into_array(),
    );
    for function in ["sum", "avg", "min", "max"] {
        for (threshold, expected) in [
            (
                ScalarValue::Int64(9_007_199_254_740_993),
                [Less, Less, Less, Less, Greater, Greater, Greater],
            ),
            (
                ScalarValue::Int64(-9_007_199_254_740_993),
                [Less, Greater, Greater, Greater, Greater, Greater, Greater],
            ),
            (
                ScalarValue::Int64(i64::MAX),
                [Less, Less, Less, Less, Less, Greater, Greater],
            ),
            (
                ScalarValue::UInt64(u64::MAX),
                [Less, Less, Less, Less, Less, Less, Greater],
            ),
        ] {
            assert_exact_numeric_having(&fixture, function, &threshold, &expected);
        }
    }
}

#[test]
fn shared_provider_having_integer_reductions_preserve_floating_literal_identity() {
    use std::cmp::Ordering::{Equal, Greater, Less};
    let unsigned = numeric_having_fixture(
        PrimitiveArray::from_iter([
            9_007_199_254_740_991_u64,
            9_007_199_254_740_992,
            9_007_199_254_740_993,
            9_223_372_036_854_775_808,
            9_223_372_036_854_775_809,
            u64::MAX,
        ])
        .into_array(),
    );
    let signed = numeric_having_fixture(
        PrimitiveArray::from_iter([
            i64::MIN,
            -9_007_199_254_740_993,
            -9_007_199_254_740_992,
            -9_007_199_254_740_991,
            0,
            i64::MAX,
        ])
        .into_array(),
    );
    for function in ["min", "max"] {
        for (fixture, threshold, expected) in [
            (
                &unsigned,
                9_223_372_036_854_775_808.0,
                [Less, Less, Less, Equal, Greater, Greater],
            ),
            (
                &unsigned,
                9_007_199_254_740_992.0,
                [Less, Equal, Greater, Greater, Greater, Greater],
            ),
            (&unsigned, 18_446_744_073_709_551_616.0, [Less; 6]),
            (
                &signed,
                -9_007_199_254_740_992.0,
                [Less, Less, Equal, Greater, Greater, Greater],
            ),
            (
                &signed,
                -9_223_372_036_854_775_808.0,
                [Equal, Greater, Greater, Greater, Greater, Greater],
            ),
            (&signed, 9_223_372_036_854_775_808.0, [Less; 6]),
        ] {
            assert_exact_numeric_having(
                fixture,
                function,
                &ScalarValue::Float64(threshold),
                &expected,
            );
        }
    }
}

#[test]
fn shared_provider_having_nullable_measures_preserve_unknown_and_hidden_fields() {
    let fixture = having_fixture();
    for function in ["min", "max", "sum", "avg"] {
        for (op, retains_nonnull) in [
            (ComparisonOp::Lt, true),
            (ComparisonOp::LtEq, true),
            (ComparisonOp::NotEq, true),
            (ComparisonOp::Eq, false),
            (ComparisonOp::Gt, false),
            (ComparisonOp::GtEq, false),
        ] {
            let grouped = aggregate(
                fixture.scan(),
                &["amount"],
                vec![
                    measure(function, Some("entity"), "reduced"),
                    measure("count", None, "rows"),
                ],
            );
            let mut filtered = filter(grouped.clone(), "reduced", op, ScalarValue::UInt64(10));
            // Also cover conjunctions containing a non-null COUNT comparison.
            if matches!(function, "sum" | "avg") {
                let VortexRelationalPlan::Filter(count) =
                    filter(grouped, "rows", ComparisonOp::Gt, ScalarValue::UInt64(0))
                else {
                    unreachable!()
                };
                let VortexRelationalPlan::Filter(value) = &mut filtered else {
                    unreachable!()
                };
                value.predicate = Expression::new(
                    ExprId::new("having_and").unwrap(),
                    ExpressionKind::Binary {
                        left: Box::new(value.predicate.clone()),
                        op: shardloom_core::BinaryOp::And,
                        right: Box::new(count.predicate),
                    },
                );
            }
            // The nullable HAVING operand is absent from the final schema.
            let plan = project(sort(filtered, "amount"), vec![("group", column("amount"))]);
            let expected = if retains_nonnull {
                vec![
                    serde_json::json!({"group":2}),
                    serde_json::json!({"group":3}),
                ]
            } else {
                vec![]
            };
            assert_typed_having_rows(&plan, &expected);
        }
    }
}

#[test]
fn shared_provider_having_nullable_keys_and_empty_scalar_reductions_keep_typed_filter() {
    let fixture = having_fixture();
    let cases = [
        (ComparisonOp::Lt, &[0_u64][..]),
        (ComparisonOp::LtEq, &[0, 1][..]),
        (ComparisonOp::NotEq, &[0, 2][..]),
        (ComparisonOp::Eq, &[1][..]),
        (ComparisonOp::Gt, &[2][..]),
        (ComparisonOp::GtEq, &[1, 2][..]),
    ];
    for (op, keys) in cases {
        let plan = project(
            sort(
                filter(
                    aggregate(
                        fixture.scan(),
                        &["entity"],
                        vec![measure("count", None, "rows")],
                    ),
                    "entity",
                    op,
                    ScalarValue::UInt64(1),
                ),
                "entity",
            ),
            vec![("key", column("entity")), ("rows", column("rows"))],
        );
        let expected = keys
            .iter()
            .map(|key| serde_json::json!({"key":key,"rows":1}))
            .collect::<Vec<_>>();
        assert_typed_having_rows(&plan, &expected);

        for function in ["min", "max", "sum", "avg"] {
            let empty = filter(
                fixture.scan(),
                "amount",
                ComparisonOp::Lt,
                ScalarValue::UInt64(0),
            );
            let plan = filter(
                aggregate(empty, &[], vec![measure(function, Some("amount"), "value")]),
                "value",
                op,
                ScalarValue::UInt64(1),
            );
            assert_typed_having_rows(&plan, &[]);
        }
    }
}

#[test]
fn shared_empty_scalar_having_keeps_metadata_counts_and_binds_integer_distinct() {
    let fixture = having_fixture();
    for function in ["count", "count_distinct"] {
        let empty = filter(
            fixture.scan(),
            "amount",
            ComparisonOp::Lt,
            ScalarValue::UInt64(0),
        );
        let plan = filter(
            aggregate(empty, &[], vec![measure(function, Some("entity"), "value")]),
            "value",
            ComparisonOp::Lt,
            ScalarValue::UInt64(1),
        );
        if function == "count" {
            assert_provider_matches_general(&plan, VortexQueryPrimitiveKind::SimpleAggregate);
        } else {
            assert_typed_having_rows(&plan, &[serde_json::json!({"value":0})]);
        }
    }
}

#[test]
fn exact_filtered_totals_use_one_shared_grant_and_keep_footer_counts() {
    let n = 65_537_u32;
    let keys: Vec<_> = (0..n)
        .map(|i| (i % 11 != 0).then_some(u64::from(i % 997)))
        .collect();
    let values: Vec<_> = (0..n).map(|i| i % 7).collect();
    let fixture = Fixture::new(keyed(&keys, &values), 8192);
    let columns = project(
        filter(
            fixture.scan(),
            "amount",
            ComparisonOp::Lt,
            ScalarValue::UInt64(3),
        ),
        vec![("id", column("entity")), ("v", column("amount"))],
    );
    let plan = aggregate(
        columns,
        &[],
        vec![
            measure("count", None, "rows"),
            measure("count", Some("id"), "valid"),
            measure("sum", Some("v"), "total"),
        ],
    );
    let mut expected = (0_u64, 0_u64, 0.0_f64);
    for (&v, key) in values.iter().zip(&keys).filter(|(v, _)| **v < 3) {
        expected.0 += 1;
        expected.1 += u64::from(key.is_some());
        expected.2 += f64::from(v);
    }
    let row = serde_json::json!({"rows":expected.0,"valid":expected.1,"total":expected.2});
    for lanes in [1, 4] {
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
        for input in [plan.clone(), plan.clone().compact_streaming()] {
            let prepared = prepare_relational(&input, policy).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let cancel = CancellationToken::default();
            cancel.cancel();
            assert!(prepared.collect_jsonl(&cancel).is_err());
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), std::slice::from_ref(&row));
            assert!(result.execution.native_io_certificate.is_certified());
            if lanes > 1 {
                assert!(!prepared.root_has_file_kernel());
                let active = shardloom_exec::compute_pool::bounded_cpu_parallelism(lanes) as u64;
                assert_eq!(result.execution.source_workers, active);
                assert_eq!(result.execution.operator_workers, active);
            }
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
        let count = aggregate(fixture.scan(), &[], vec![measure("count", None, "n")]);
        let prepared = prepare_relational(&count, policy).unwrap();
        assert!(prepared.root_has_file_kernel());
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), [serde_json::json!({"n":n})]);
        let primitive = result.execution.primitive_execution.as_ref().unwrap();
        assert_eq!(primitive.primitive_kind, VortexQueryPrimitiveKind::CountAll);
        assert!(!primitive.data_read);
    }
}

#[test]
fn file_page_admission_requires_every_membership_obligation_to_be_resolved() {
    use crate::local_primitives::{
        native_relational_index::{Ordinals, ProbeMembership},
        native_relational_probe_filter::ProbeRuntimeFilter,
        prepared_relational::{scan, source_path::ScanPath},
    };
    use shardloom_core::{PredicateExpr, StatValue};

    let data = StructArray::from_fields(&[
        (
            "entity",
            PrimitiveArray::from_option_iter([Some(9_i64), Some(64), None, Some(1024)])
                .into_array(),
        ),
        ("amount", PrimitiveArray::from_iter(1..5_i64).into_array()),
    ])
    .unwrap()
    .into_array();
    let fixture = Fixture::new(data, 4);
    let plan = aggregate(
        fixture.scan(),
        &["entity"],
        vec![measure("sum", Some("amount"), "v")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let PreparedRoot::Bound(root) = &prepared.root else {
        unreachable!()
    };
    let NodeKind::Aggregate { input, .. } = root.semantic_kind() else {
        unreachable!()
    };
    let bound = |op, value| PredicateExpr::Compare {
        column: ColumnRef::new("entity").unwrap(),
        op,
        value: StatValue::Int64(value),
    };
    let ordinals = Ordinals::spanning(10, 137, 128).unwrap();
    let probe = ProbeRuntimeFilter {
        probe_columns: vec!["entity".to_owned()],
        empty_build: false,
        key_predicate: Some(PredicateExpr::And(vec![
            bound(ComparisonOp::GtEq, 10),
            bound(ComparisonOp::LtEq, 137),
        ])),
        membership: Some(std::sync::Arc::new(ProbeMembership::Ordinals(ordinals))),
    };
    let mut holes = probe.clone();
    holes.membership = Some(std::sync::Arc::new(ProbeMembership::Covered {
        range: ordinals,
        bits: (10..138).map(|i| i != 64).collect(),
    }));
    let mut declined = probe.clone();
    declined.key_predicate = None;
    let mut hint = probe.clone();
    hint.membership = None;
    let mut unbound = hint.clone();
    unbound.key_predicate = None;
    let mut partial = probe.clone();
    partial.key_predicate = Some(bound(ComparisonOp::GtEq, 10));
    let columns = [String::from("entity")];
    let cases = [
        (vec![probe.clone()], 0),
        (vec![hint.clone()], 0),
        (vec![unbound], 1),
        (vec![partial], 1),
        (vec![holes.clone()], 1),
        (vec![hint, holes.clone()], 2),
        (vec![probe, holes], 2),
        (vec![declined], 1),
    ];
    prepared
        .session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for (filters, pending) in &cases {
                let path = ScanPath::build(&prepared, input, filters).unwrap();
                assert_eq!(path.probes.len(), filters.len());
                assert_eq!(path.pending_file_probes().len(), *pending);
                assert_eq!(path.admits_file_groups(), *pending == 0);
                let ScanSource::File(index) = path.source else {
                    unreachable!()
                };
                let dtype = prepared.sources[*index].dtype();
                assert_eq!(
                    scan::filtered_cost(&path, dtype, Some(&columns), 1, ctx).is_some(),
                    *pending == 0
                );
                assert!(scan::filtered_cost(&path, dtype, None, 1, ctx).is_none());
                assert!(scan::filtered_cost(&path, dtype, Some(&columns), 0, ctx).is_none());
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn filtered_pages_charge_hidden_columns_and_pending_batches_after_admission() {
    use crate::local_primitives::prepared_relational::{
        ranges::ORDERED_BATCHES_PER_READER, scan, scan_parallel::RangeSink, source_path::ScanPath,
    };
    let fixture = Fixture::new(keyed(&[Some(1), None, Some(3)], &[3, 2, 1]), 3);
    let plan = aggregate(
        project(
            filter(
                fixture.scan(),
                "entity",
                ComparisonOp::Lt,
                ScalarValue::UInt64(3),
            ),
            vec![("projected", column("amount"))],
        ),
        &[],
        vec![measure("sum", Some("projected"), "v")],
    );
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(3, 1).unwrap();
    let prepared = prepare_relational(&plan, policy).unwrap();
    let PreparedRoot::Bound(root) = &prepared.root else {
        unreachable!()
    };
    let NodeKind::Aggregate { input, .. } = root.semantic_kind() else {
        unreachable!()
    };
    let chain = ScanPath::build(&prepared, input, &[]).unwrap();
    let ScanSource::File(index) = chain.source else {
        unreachable!()
    };
    assert!(chain.fields.iter().all(|(name, _)| name != "entity"));
    let source = &prepared.sources[*index];
    let lanes = 3;
    let exact = RangeSink::ExactReduction(None);
    assert_eq!(exact.filtered_slots(512, lanes, false), 0);
    assert_eq!(exact.filtered_slots(scan::SCAN_ROWS, lanes, false), 0);
    assert_eq!(RangeSink::Streaming.filtered_slots(2048, lanes, true), 0);
    assert_eq!(RangeSink::Blocking.filtered_slots(2048, lanes, false), 0);
    let pending = RangeSink::Blocking.filtered_slots(2048, lanes, true);
    assert_eq!(pending, lanes * ORDERED_BATCHES_PER_READER);
    assert_eq!(exact.filtered_slots(2048, lanes, false), lanes);
    prepared
        .session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let keys = [String::from("entity")];
            let choose =
                |slots| scan::filtered_cost(&chain, source.dtype(), Some(&keys), slots, ctx);
            assert!(choose(0).is_none());
            let visible = crate::native_work_sizing::fields_cost(chain.fields, 2, ctx)?;
            let wide = choose(pending).unwrap();
            assert!(wide.bytes_per_unit > visible.bytes_per_unit);
            let needed = (wide.fixed_bytes + wide.bytes_per_unit * scan::SCAN_ROWS as u64) * lanes;
            let pool = ctx.memory();
            let snapshot = pool.snapshot();
            let pressure = pool
                .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 16 * (needed + 8192))?;
            assert!(choose(lanes).is_some());
            assert!(choose(pending).is_none());
            let more = pool.reserve(16 * 16384)?;
            assert!(choose(lanes).is_none());
            drop((more, pressure));
            assert!(choose(pending).is_some());
            Ok(())
        })
        .unwrap();
}

#[cfg(debug_assertions)]
#[test]
fn bounded_scan_accounts_for_empty_pages_separately_from_delivered_batches() {
    // Put hits at both ends so at least one intervening page is empty even
    // when physical chunk boundaries and granted read extents differ.
    let rows = 98_304;
    let mut keys = vec![Some(7_u64); rows];
    keys[0] = Some(1);
    keys[rows - 1] = Some(2);
    let fixture = Fixture::new(keyed(&keys, &vec![1_u32; rows]), 8192);
    for (threshold, expected) in [(3, 2), (8, rows)] {
        let plan = aggregate(
            filter(
                fixture.scan(),
                "entity",
                ComparisonOp::Lt,
                ScalarValue::UInt64(threshold),
            ),
            &["amount"],
            vec![measure("count_distinct", Some("entity"), "v")],
        );
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
        let prepared = prepare_relational(&plan, policy).unwrap();
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let counts = observed.finish();
        assert_eq!(
            json_rows(&result),
            [serde_json::json!({"amount":1,"v":if expected == rows { 3 } else { 2 }})]
        );
        assert!(result.execution.native_io_certificate.is_certified());
        assert_eq!(
            counts.file_scan_preparations, 1,
            "threshold {threshold}, batches {}, workers {}",
            result.execution.scan_batches, result.execution.operator_workers
        );
        assert_eq!(counts.file_scan_requested_rows, rows as u64);
        assert_eq!(counts.file_scan_empty_pages > 0, expected < rows);
        assert!(counts.file_scan_executions >= 12);
        assert_eq!(result.execution.scan_rows_delivered, expected as u64);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn filtered_pages_include_the_hidden_key_and_preserve_the_public_batch_limit() {
    let rows = 65_537_u32;
    let keys = (0..rows)
        .map(|i| (i % 17 != 0).then_some(u64::from(i % 31)))
        .collect::<Vec<_>>();
    let values = (0..rows).map(|i| i % 13).collect::<Vec<_>>();
    let fixture = Fixture::new(keyed(&keys, &values), 8192);
    let selected = project(
        filter(
            fixture.scan(),
            "entity",
            ComparisonOp::Lt,
            ScalarValue::UInt64(12),
        ),
        vec![("projected", column("amount"))],
    );
    let plan = aggregate(
        selected,
        &[],
        vec![
            measure("sum", Some("projected"), "v"),
            measure("count", None, "n"),
        ],
    );
    let expected = keys
        .iter()
        .zip(&values)
        .filter(|(k, _)| k.is_some_and(|k| k < 12))
        .fold((0_f64, 0_u64), |(sum, n), (_, v)| {
            (sum + f64::from(*v), n + 1)
        });
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
    for plan in [plan.clone(), plan.compact_streaming()] {
        let prepared = prepare_relational(&plan, policy).unwrap();
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let collect = |page| {
            let mut actual = Vec::new();
            let report = prepared
                .for_each_json_batch(&CancellationToken::default(), page, 1 << 20, |batch| {
                    assert!(batch.rows <= page);
                    actual.extend(
                        serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                            .unwrap(),
                    );
                    Ok(())
                })
                .unwrap();
            assert_eq!(actual, [serde_json::json!({"v":expected.0,"n":expected.1})]);
            assert!(report.native_io_certificate.is_certified());
            assert_eq!(report.scan_rows_delivered, expected.1);
            assert_eq!(report.source_workers, report.operator_workers);
            (report.scan_batches, report.source_workers)
        };
        let full = collect(2048);
        let narrow = collect(512);
        if full.1 > 1 {
            assert_eq!(full.0, 9); // Includes the final one-row physical page.
            assert!(narrow.0 > full.0);
        }
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn shared_reduction_separates_source_units_from_result_pages() {
    use std::collections::BTreeSet;
    let rows = 65_537_u32;
    let keys: Vec<_> = (0..rows)
        .map(|i| (i % 19 != 0).then_some(u64::from(i % 503)))
        .collect();
    let groups: Vec<_> = (0..rows).map(|i| i % 5).collect();
    let fixture = Fixture::new(keyed(&keys, &groups), 8192);
    let plan = aggregate(
        project(
            filter(
                fixture.scan(),
                "amount",
                ComparisonOp::Lt,
                ScalarValue::UInt64(3),
            ),
            vec![("key", column("entity")), ("amount", column("amount"))],
        ),
        &["amount"],
        vec![measure("count_distinct", Some("key"), "n")],
    );
    let expected: Vec<_> = (0..3)
        .map(|g| {
            let n = keys
                .iter()
                .zip(&groups)
                .filter(|(_, group)| **group == g)
                .filter_map(|(key, _)| *key)
                .collect::<BTreeSet<_>>()
                .len();
            serde_json::json!({"amount":g, "n":n})
        })
        .collect();
    for lanes in [1, 4] {
        let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
        let prepared = prepare_relational(&plan, policy).unwrap();
        assert!(!prepared.root_has_file_kernel());
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let read = |page| {
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let mut actual = Vec::new();
            let report = prepared
                .for_each_json_batch(&CancellationToken::default(), page, 1 << 20, |batch| {
                    assert!(batch.rows <= page);
                    actual.extend(
                        serde_json::from_str::<Vec<serde_json::Value>>(batch.values_json.value())
                            .unwrap(),
                    );
                    Ok(())
                })
                .unwrap();
            assert_eq!(actual, expected);
            assert!(report.native_io_certificate.is_certified());
            assert!(!report.native_io_certificate.side_effects.fallback_attempted);
            assert_eq!(
                report.scan_rows_delivered,
                groups.iter().filter(|g| **g < 3).count() as u64
            );
            // A projection provider can already read whole native chunks.
            // Count what reaches grouping separately from physical reads.
            #[cfg(debug_assertions)]
            let batches = observed.finish().group_input_batches;
            #[cfg(not(debug_assertions))]
            let batches = 0;
            (report.scan_batches, batches)
        };
        let full = read(2048);
        let small = read(2047);
        assert!(
            full.0 <= small.0,
            "lanes={lanes}, full={full:?}, small={small:?}"
        );
        #[cfg(debug_assertions)]
        assert!(
            full.1 < small.1,
            "lanes={lanes}, full={full:?}, small={small:?}"
        );
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
fn shared_reduction_declines_pressure_prefix_and_inexact_measures() {
    let fixture = having_fixture();
    for (input, expected) in [(fixture.scan(), 8192), (range(fixture.scan(), 4, 2), 2048)] {
        let plan = aggregate(
            input,
            &["amount"],
            vec![measure("count_distinct", Some("entity"), "n")],
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        let PreparedRoot::Bound(root) = &prepared.root else {
            unreachable!()
        };
        let NodeKind::Aggregate { input, .. } = root.semantic_kind() else {
            unreachable!()
        };
        prepared
            .session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let choose = |rows, exact| prepared.aggregate_scan_rows(input, rows, exact, ctx);
                assert_eq!(choose(2048, true), expected);
                assert_eq!(choose(2048, false), 2048);
                assert_eq!(choose(509, true), 509);
                let pool = ctx.memory();
                let snapshot = pool.snapshot();
                let pressure =
                    pool.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 4096)?;
                assert_eq!(choose(2048, true), 2048);
                drop(pressure);
                assert_eq!(choose(2048, true), expected);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn physical_groups_align_unfiltered_and_filtered_distinct_with_aliases_and_nulls() {
    // Twelve logical pages would cut eleven physical groups. Verify
    // the actual batch count separately from the planner's observation.
    let n = 98_304_u32;
    let chunk = 7900_usize;
    let keys = (0..n)
        .map(|i| (i % 11 != 0).then_some(u64::from(i % 997)))
        .collect::<Vec<_>>();
    let group = (0..n).map(|i| i % 7).collect::<Vec<_>>();
    let fixture = Fixture::new(keyed(&keys, &group), chunk);
    let source = project(
        fixture.scan(),
        vec![("renamed", column("entity")), ("g", column("amount"))],
    );
    let plans = [
        aggregate(
            source.clone(),
            &[],
            vec![measure("count_distinct", Some("renamed"), "n")],
        ),
        aggregate(
            filter(source, "g", ComparisonOp::Lt, ScalarValue::UInt64(3)),
            &["g"],
            vec![measure("count_distinct", Some("renamed"), "n")],
        ),
    ];
    let count = |bucket: Option<u32>| {
        keys.iter()
            .zip(&group)
            .filter(|(_, g)| bucket.is_none_or(|b| **g == b))
            .filter_map(|(k, _)| *k)
            .collect::<std::collections::HashSet<_>>()
            .len()
    };
    let expected = [
        vec![serde_json::json!({"n":count(None)})],
        (0..3)
            .map(|g| serde_json::json!({"g":g,"n":count(Some(g))}))
            .collect(),
    ];
    let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(4, 1).unwrap();
    for (plan, want) in plans.into_iter().zip(expected) {
        for input in [plan.clone(), plan.compact_streaming()] {
            let prepared = prepare_relational(&input, policy).unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let cancel = CancellationToken::default();
            cancel.cancel();
            assert!(prepared.collect_jsonl(&cancel).is_err());
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), want);
            assert!(result.execution.native_io_certificate.is_certified());
            assert!(
                !result
                    .execution
                    .native_io_certificate
                    .side_effects
                    .fallback_attempted
            );
            #[cfg(debug_assertions)]
            if result.execution.operator_workers > 1 {
                let observed = observation.finish();
                assert_eq!(observed.physical_groups, Some((13, 11)));
                assert_eq!(observed.file_scan_preparations, 1);
            }
            if result.execution.operator_workers > 1 {
                assert_eq!(result.execution.scan_batches, 13);
            }
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
            #[cfg(debug_assertions)]
            let small = crate::local_primitives::native_relational_observation::Session::start();
            let report = prepared
                .for_each_json_batch(&CancellationToken::default(), 512, 1 << 20, |batch| {
                    assert!(batch.rows <= 512);
                    Ok(())
                })
                .unwrap();
            assert!(report.scan_batches > 13);
            #[cfg(debug_assertions)]
            assert_eq!(small.finish().physical_groups, None);
            drop(report);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn raw_vortex_integer_distinct_uses_the_shared_owner_for_scalars_groups_and_aliases() {
    let fixture = having_fixture();
    for groups in [&[][..], &["amount"][..]] {
        let source = project(
            fixture.scan(),
            vec![("v", column("entity")), ("amount", column("amount"))],
        );
        let plan = aggregate(
            source,
            groups,
            vec![measure("count_distinct", Some("v"), "n")],
        );
        let expected = if groups.is_empty() {
            vec![serde_json::json!({"n":3})]
        } else {
            vec![
                serde_json::json!({"amount":1, "n":0}),
                serde_json::json!({"amount":2, "n":2}),
                serde_json::json!({"amount":3, "n":1}),
                serde_json::json!({"amount":4, "n":0}),
            ]
        };
        assert_typed_having_rows(&plan, &expected);
        assert_typed_having_rows(&plan.compact_streaming(), &expected);
    }
}

#[test]
fn shared_provider_file_filter_and_alias_projection_use_native_scan() {
    let fixture = fixture();
    let plan = filter(
        project(fixture.scan(), vec![("key", column("entity"))]),
        "key",
        ComparisonOp::Eq,
        ScalarValue::UInt64(2),
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    for completed in 1..=2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), vec![serde_json::json!({"key":2}); 2]);
        assert_eq!(result.execution.scan_rows_delivered, 2);
        assert_eq!(result.execution.runtime.completed_executions, completed);
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            baseline
        );
    }
    let PreparedRoot::Bound(root) = &prepared.root else {
        unreachable!()
    };
    let NodeKind::Project { input, .. } = root.semantic_kind() else {
        panic!("alias must remain an encoded projection")
    };
    let NodeKind::Scan { plan, columns, .. } = input.semantic_kind() else {
        panic!("filter should use the existing native scan")
    };
    assert!(plan.filter.is_some());
    assert_eq!(columns, &["entity"]);
    assert_eq!(input.fields.len(), 1);

    let ranged = filter(
        range(fixture.scan(), 1, 1),
        "entity",
        ComparisonOp::Eq,
        ScalarValue::UInt64(2),
    );
    let prepared = prepare_relational(&ranged, policy()).unwrap();
    let PreparedRoot::Bound(root) = &prepared.root else {
        unreachable!()
    };
    assert!(matches!(root.kind, NodeKind::Filter { .. }));
    assert_eq!(
        json_rows(
            &prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        ),
        Vec::<serde_json::Value>::new()
    );
}

#[test]
fn shared_provider_predicates_preserve_typed_null_literal_and_numeric_domains() {
    let fixture = fixture();
    let eq = |value| {
        let VortexRelationalPlan::Filter(filter) =
            filter(fixture.scan(), "entity", ComparisonOp::Eq, value)
        else {
            unreachable!()
        };
        filter.predicate
    };
    let plan = aggregate(
        VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
            input: fixture.scan(),
            predicate: Expression::new(
                ExprId::new("or").unwrap(),
                ExpressionKind::Binary {
                    left: Box::new(eq(ScalarValue::UInt64(1))),
                    op: shardloom_core::BinaryOp::Or,
                    right: Box::new(eq(ScalarValue::Null)),
                },
            ),
        })),
        &[],
        vec![measure("count", None, "rows")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    assert_eq!(
        json_rows(
            &prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap()
        ),
        vec![serde_json::json!({"rows":1})]
    );

    let narrow = Fixture::new(
        single("n", PrimitiveArray::from_iter([0_u8, 255]).into_array()),
        1,
    );
    for (op, value, count) in [
        (ComparisonOp::Lt, ScalarValue::UInt64(256), 2),
        (ComparisonOp::Gt, ScalarValue::Int64(-1), 2),
        (ComparisonOp::Lt, ScalarValue::Float64(0.5), 1),
    ] {
        let plan = aggregate(
            filter(narrow.scan(), "n", op, value),
            &[],
            vec![measure("count", None, "rows")],
        );
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(!prepared.root_has_file_kernel());
        assert_eq!(
            json_rows(
                &prepared
                    .collect_jsonl(&CancellationToken::default())
                    .unwrap()
            ),
            vec![serde_json::json!({"rows":count})]
        );
    }

    let nonfinite = Fixture::new(
        single(
            "n",
            PrimitiveArray::from_iter([1.0_f64, f64::NAN]).into_array(),
        ),
        1,
    );
    let plan = aggregate(
        filter(
            nonfinite.scan(),
            "n",
            ComparisonOp::Eq,
            ScalarValue::Float64(1.0),
        ),
        &[],
        vec![measure("count", None, "rows")],
    );
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    assert!(prepared.execute_owned().is_err());
}
