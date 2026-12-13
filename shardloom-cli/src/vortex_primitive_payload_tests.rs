//! Native declaration conformance, shared across the embedded and command surfaces.
use super::*;
use shardloom_core::{ComparisonOp, PredicateExpr, StatValue};

#[test]
fn aggregate_and_sort_null_order_payloads_are_explicit_and_checked() {
    use shardloom_vortex::relational_query::VortexRelationalNullOrder::{First, Last};
    for (name, nulls) in [("first", First), ("last", Last)] {
        for descending in [false, true] {
            let order =
                serde_json::json!([{"column":"cohort","descending":descending,"nulls":name}]);
            let aggregate = serde_json::json!({"group_by":["cohort"],"measures":[{"function":"count","alias":"n"}],"order_by":order});
            let request = parse_simple_aggregate_primitive_request(
                DatasetUri::new("absent.vortex").unwrap(),
                &aggregate.to_string(),
            )
            .unwrap();
            let bound = &request.simple_aggregate.unwrap().order_by[0];
            assert_eq!(bound.nulls, Some(nulls));
            assert_eq!(bound.descending, descending);
            assert!(bound.summary().ends_with(&format!("nulls {name}")));
            let sort = serde_json::json!({"order_by":order,"limit":3});
            let request = parse_sort_rows_primitive_request(
                DatasetUri::new("absent.vortex").unwrap(),
                &sort.to_string(),
                None,
                None,
            )
            .unwrap();
            assert_eq!(request.sort_rows.unwrap().order_by[0], *bound);
        }
    }
    for value in [
        serde_json::json!("middle"),
        serde_json::json!(false),
        serde_json::json!(0),
        serde_json::Value::Null,
    ] {
        let object = serde_json::json!({"order_by":[{"column":"cohort","nulls":value}]})
            .as_object()
            .unwrap()
            .clone();
        let error =
            json_optional_aggregate_order_array_field_any(&object, &["order_by"]).unwrap_err();
        assert!(error.to_string().contains("nulls must be"));
    }
    assert_eq!(
        VortexAggregateOrderExpr::new("cohort", false).summary(),
        "cohort asc"
    );
    assert_eq!(
        VortexAggregateOrderExpr::new("cohort", true).summary(),
        "cohort desc"
    );
}

#[test]
fn native_sort_spill_parser_admits_explicit_bytes_without_workspace_effects() {
    let fixture = crate::test_dir::TestDir::new("sort-parser");
    let workspace = fixture.join("absent");
    assert!(!workspace.exists());
    let mut payload = serde_json::json!({"order_by":[{"column":"priority","descending":true}], "offset":45003,"limit":7,
        "spill":{"workspace":workspace,"quota_bytes":33_554_432,"memory_bytes":4_194_304}});
    let parse = |value: &serde_json::Value| {
        parse_sort_rows_primitive_request(
            DatasetUri::new("/source.vortex").unwrap(),
            &value.to_string(),
            None,
            None,
        )
    };
    let request = parse(&payload).unwrap();
    let sort = request.sort_rows.unwrap();
    assert_eq!(sort.offset, 45003);
    assert_eq!(request.source_order_limit, Some(7));
    let spill = sort.spill.unwrap();
    assert_eq!(spill.workspace, workspace);
    assert_eq!(spill.memory_bytes, 4_194_304);
    assert_eq!(spill.quota_bytes, 33_554_432);
    assert!(!workspace.exists());
    payload["spill"]["workspace"] = serde_json::json!("relative");
    assert!(parse(&payload).is_err());
    payload["spill"]["workspace"] = serde_json::json!(workspace);
    for invalid in [
        serde_json::json!(-1),
        serde_json::json!(0),
        serde_json::json!("many"),
        serde_json::Value::Null,
    ] {
        payload["spill"]["quota_bytes"] = invalid;
        assert!(parse(&payload).is_err());
    }
    assert!(!workspace.exists());
}

#[test]
fn decimal_output_legacy_json_aggregate_options_are_never_silently_dropped() {
    let uri = DatasetUri::new("absent-decimal-admission.vortex").unwrap();
    for field in ["decimal_output", "precision", "scale", "rounding"] {
        let mut value = serde_json::json!({"function":"sum", "column":"amount"});
        value[field] = serde_json::json!(null);
        let request = format!("aggregate:{value}");
        let error = parse_vortex_primitive_request(uri.clone(), &request).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("decimal output options require the native SQL or relation surface"),
            "{error}"
        );
    }
    assert!(
        parse_vortex_primitive_request(uri, r#"aggregate:{"function":"sum","column":"amount"}"#)
            .is_ok()
    );
}

#[test]
fn parse_grouped_aggregate_payload_preserves_group_columns() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request = parse_vortex_primitive_request(
        uri,
        r#"aggregate:{"group_by":["label"],"measures":[{"function":"count","alias":"rows"},{"function":"sum","column":"amount","alias":"total_amount"}]}"#,
    )
    .expect("grouped aggregate request");
    let aggregate = request.simple_aggregate.expect("aggregate payload");

    assert_eq!(
        aggregate
            .group_by
            .iter()
            .map(ColumnRef::as_str)
            .collect::<Vec<_>>(),
        vec!["label"]
    );
    assert_eq!(aggregate.measures.len(), 2);
    assert_eq!(
        aggregate.output_columns(),
        vec!["label", "rows", "total_amount"]
    );
    let ProjectionRequest::Columns(columns) = &request.projection else {
        panic!("expected explicit projected columns");
    };
    assert_eq!(
        columns.iter().map(ColumnRef::as_str).collect::<Vec<_>>(),
        vec!["label", "amount"]
    );
}

#[test]
fn parse_filtered_ordered_aggregate_payload_preserves_runtime_shape() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request = parse_vortex_primitive_request(
        uri,
        r#"aggregate-filter:and(neq:SearchPhrase:;gte:EventDate:2013-07-01)|{"group_by":["SearchPhrase"],"measures":[{"function":"count","alias":"c"}],"order_by":[{"column":"c","descending":true}],"offset":5}"#,
    )
    .expect("filtered ordered aggregate request");
    let aggregate = request.simple_aggregate.expect("aggregate payload");
    let predicate = request.predicate.expect("predicate");

    let PredicateExpr::And(predicates) = predicate else {
        panic!("expected conjunctive predicate");
    };
    assert_eq!(predicates.len(), 2);
    assert_eq!(
        predicates[0],
        PredicateExpr::Compare {
            column: ColumnRef::new("SearchPhrase").expect("column"),
            op: ComparisonOp::NotEq,
            value: StatValue::Utf8(String::new()),
        }
    );
    assert_eq!(
        predicates[1],
        PredicateExpr::Compare {
            column: ColumnRef::new("EventDate").expect("column"),
            op: ComparisonOp::GtEq,
            value: StatValue::Utf8("2013-07-01".to_string()),
        }
    );
    assert_eq!(
        aggregate
            .group_by
            .iter()
            .map(ColumnRef::as_str)
            .collect::<Vec<_>>(),
        vec!["SearchPhrase"]
    );
    assert_eq!(aggregate.measures.len(), 1);
    assert_eq!(aggregate.measures[0].alias, "c");
    assert_eq!(aggregate.order_by.len(), 1);
    assert_eq!(aggregate.order_by[0].column, "c");
    assert!(aggregate.order_by[0].descending);
    assert_eq!(aggregate.offset, 5);
    assert_eq!(aggregate.output_columns(), vec!["SearchPhrase", "c"]);
}

#[test]
fn parse_explode_payload_preserves_selected_companion_columns() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request =
        parse_vortex_primitive_request(uri, r#"explode:{"column":"items","columns":"id,items"}"#)
            .expect("explode request");

    assert_eq!(
        request.kind,
        shardloom_vortex::VortexQueryPrimitiveKind::ExplodeRows
    );
    let ProjectionRequest::Columns(columns) = &request.projection else {
        panic!("expected explicit projected columns");
    };
    assert_eq!(
        columns.iter().map(ColumnRef::as_str).collect::<Vec<_>>(),
        vec!["id", "items"]
    );
    let explode_projection = request.explode_projection.expect("explode projection");
    assert_eq!(explode_projection.column.as_str(), "items");
}

#[test]
fn parse_explode_payload_accepts_multi_column_explode() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request = parse_vortex_primitive_request(
        uri,
        r#"explode:{"explode_columns":["items","labels"],"output_columns":["id","items","labels"]}"#,
    )
    .expect("multi-column explode request");

    assert_eq!(
        request.kind,
        shardloom_vortex::VortexQueryPrimitiveKind::ExplodeRows
    );
    let ProjectionRequest::Columns(columns) = &request.projection else {
        panic!("expected explicit projected columns");
    };
    assert_eq!(
        columns.iter().map(ColumnRef::as_str).collect::<Vec<_>>(),
        vec!["id", "items", "labels"]
    );
    let explode_projection = request.explode_projection.expect("explode projection");
    assert_eq!(
        explode_projection
            .explode_columns()
            .iter()
            .map(ColumnRef::as_str)
            .collect::<Vec<_>>(),
        vec!["items", "labels"]
    );
}

#[test]
fn parse_expression_project_payload_accepts_typed_json_null_rewrite() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request = parse_vortex_primitive_request(
        uri,
        r#"expression_project:{"columns":["id","amount"],"rewrites":[{"kind":"mask_scalar","target_column":"amount","predicate":"lt:amount:0","replacement":{"type":"null","value":null}}]}"#,
    )
    .expect("expression project request");

    assert_eq!(
        request.kind,
        shardloom_vortex::VortexQueryPrimitiveKind::ExpressionProjectRows
    );
    let projection = request
        .expression_projection
        .expect("expression projection");
    let [
        VortexExpressionRewrite::MaskScalar {
            target_column,
            replacement,
            ..
        },
    ] = projection.rewrites.as_slice()
    else {
        panic!("expected one mask rewrite");
    };
    assert_eq!(target_column.as_str(), "amount");
    assert_eq!(*replacement, ScalarValue::Null);
}

#[test]
fn typed_unary_literals_preserve_exact_binary_decimal_and_temporal_values() {
    use serde_json::json;
    for (kind, raw, expected) in [
        ("binary", "00FF10", ScalarValue::Binary(vec![0, 255, 16])),
        ("binary", "", ScalarValue::Binary(vec![])),
        (
            "decimal128(38,18)",
            "12345678901234567890.123456789012345678",
            ScalarValue::Decimal128 {
                value: 12_345_678_901_234_567_890_123_456_789_012_345_678,
                precision: 38,
                scale: 18,
            },
        ),
        (
            "decimal128(5,2)",
            "1.23e2",
            ScalarValue::Decimal128 {
                value: 12300,
                precision: 5,
                scale: 2,
            },
        ),
        ("date32", "-2147483648", ScalarValue::Date32(i32::MIN)),
        ("date32", "2147483647", ScalarValue::Date32(i32::MAX)),
        ("date32", "1969-12-31", ScalarValue::Date32(-1)),
        (
            "timestamp_micros",
            "-9223372036854775808",
            ScalarValue::TimestampMicros(i64::MIN),
        ),
        (
            "timestamp_micros",
            "9223372036854775807",
            ScalarValue::TimestampMicros(i64::MAX),
        ),
        (
            "timestamp_micros",
            "1969-12-31T23:59:59.999999Z",
            ScalarValue::TimestampMicros(-1),
        ),
    ] {
        let payload = json!({"type":kind,"value":raw});
        assert_eq!(
            parse_expression_scalar(&payload, "replacement", NullScalarPolicy::Allow).unwrap(),
            expected
        );
        assert_eq!(json_scalar_value(&payload, "fill_value").unwrap(), expected);
        let request = parse_expression_project_primitive_request(
            None,
            &json!({
                "columns":["id","value"], "rewrites":[{"kind":"mask_scalar","target_column":"value",
                "predicate":"eq:id:1","replacement":payload}]
            })
            .to_string(),
        )
        .unwrap();
        let VortexExpressionRewrite::MaskScalar { replacement, .. } =
            &request.expression_projection.unwrap().rewrites[0]
        else {
            panic!("mask rewrite");
        };
        assert_eq!(replacement, &expected);
    }
}

#[test]
fn typed_unary_literals_reject_lossy_or_malformed_declarations() {
    use serde_json::json;
    for payload in [
        json!({"type":"binary","value":"f"}),
        json!({"type":"binary","value":"zz"}),
        json!({"type":"binary","value":[0,255]}),
        json!({"type":"decimal128(2,1)","value":"10.0"}),
        json!({"type":"decimal128(3,1)","value":"1.23"}),
        json!({"type":"decimal128(39,1)","value":"1.0"}),
        json!({"type":"decimal128(5,2)","value":1.23}),
        json!({"type":"date32","value":"2147483648"}),
        json!({"type":"date32","value":"2026-02-30"}),
        json!({"type":"timestamp_micros","value":"9223372036854775808"}),
        json!({"type":"timestamp_micros","value":1}),
    ] {
        assert!(
            parse_expression_scalar(&payload, "replacement", NullScalarPolicy::Allow).is_err(),
            "{payload}"
        );
        assert!(
            json_scalar_value(&payload, "fill_value").is_err(),
            "{payload}"
        );
    }
    assert!(parse_structured_scalar(&json!({"type":"binary","value":"00ff"}), "item").is_err());
}

#[test]
fn parse_expression_project_payload_rejects_null_non_replacement_scalars() {
    let numeric_uri = DatasetUri::new("target/input.vortex").expect("uri");
    let numeric_error = parse_vortex_primitive_request(
        numeric_uri,
        r#"expression_project:{"columns":["amount"],"rewrites":[{"kind":"numeric_scalar_arithmetic","target_column":"amount","operator":"+","operand":{"type":"null","value":null}}]}"#,
    )
    .expect_err("null arithmetic operands must fail closed");
    assert!(numeric_error.to_string().contains("operand"));
    assert!(numeric_error.to_string().contains("does not admit null"));

    let replace_uri = DatasetUri::new("target/input.vortex").expect("uri");
    let replace_error = parse_vortex_primitive_request(
        replace_uri,
        r#"expression_project:{"columns":["amount"],"rewrites":[{"kind":"replace_scalar","target_column":"amount","to_replace":{"type":"null","value":null},"replacement":{"type":"int64","value":0}}]}"#,
    )
    .expect_err("null match operands must fail closed");
    assert!(replace_error.to_string().contains("to_replace"));
    assert!(replace_error.to_string().contains("does not admit null"));
}

#[test]
fn parse_expression_project_payload_accepts_regex_replace_rewrite() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request = parse_vortex_primitive_request(
        uri,
        r#"expression_project:{"columns":["label"],"rewrites":[{"kind":"regex_replace_scalar","target_column":"label","pattern":"^bad","replacement":"ok"}]}"#,
    )
    .expect("expression project request");

    assert_eq!(
        request.kind,
        shardloom_vortex::VortexQueryPrimitiveKind::ExpressionProjectRows
    );
    let projection = request
        .expression_projection
        .expect("expression projection");
    let [
        VortexExpressionRewrite::RegexReplaceScalar {
            target_column,
            pattern,
            replacement,
        },
    ] = projection.rewrites.as_slice()
    else {
        panic!("expected one regex replace rewrite");
    };
    assert_eq!(target_column.as_str(), "label");
    assert_eq!(pattern, "^bad");
    assert_eq!(replacement, "ok");
}

#[test]
fn parse_expression_project_payload_accepts_forward_fill_null_rewrite() {
    let uri = DatasetUri::new("target/input.vortex").expect("uri");
    let request = parse_vortex_primitive_request(
        uri,
        r#"expression_project:{"columns":["amount"],"rewrites":[{"kind":"forward_fill_null","target_column":"amount","limit":2}]}"#,
    )
    .expect("expression project request");

    assert_eq!(
        request.kind,
        shardloom_vortex::VortexQueryPrimitiveKind::ExpressionProjectRows
    );
    let projection = request
        .expression_projection
        .expect("expression projection");
    let [
        VortexExpressionRewrite::ForwardFillNull {
            target_column,
            limit,
        },
    ] = projection.rewrites.as_slice()
    else {
        panic!("expected one forward-fill rewrite");
    };
    assert_eq!(target_column.as_str(), "amount");
    assert_eq!(*limit, Some(2));
}
