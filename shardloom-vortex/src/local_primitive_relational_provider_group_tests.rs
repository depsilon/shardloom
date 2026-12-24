//! Session-owned group state for typed measures on stored inputs.

use super::*;

fn assert_group_rows(plan: &VortexRelationalPlan, expected: &[serde_json::Value]) {
    let mut reference = prepare_relational(plan, policy()).unwrap();
    reference.remove_file_kernels_for_reference().unwrap();
    let reference = reference
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&reference), expected);
    for equivalent in [plan.clone(), plan.clone().compact_streaming()] {
        let prepared = prepare_relational(&equivalent, policy()).unwrap();
        assert!(!prepared.root_has_file_kernel());
        let baseline = prepared.snapshot().reserved_without_source_segment_cache();
        for completed in 1..=2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), expected);
            assert_eq!(
                result.result_schema_json.value(),
                reference.result_schema_json.value()
            );
            assert!(result.execution.primitive_execution.is_none());
            assert!(result.execution.native_io_certificate.is_certified());
            assert!(!result.execution.native_io_certificate.fallback_attempted);
            assert_eq!(result.execution.runtime.prepared_source_opens, 1);
            assert_eq!(result.execution.runtime.completed_executions, completed);
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[test]
fn typed_grouped_nonnull_measures_do_not_require_null_ordering() {
    use serde_json::json;
    let fixture = fixture();
    for (function, expected) in [
        ("sum", json!([[1, 9.0], [2, 17.0], [null, 19.0]])),
        ("avg", json!([[2, 8.5], [1, 9.0], [null, 9.5]])),
        ("min", json!([[2, 7], [null, 8], [1, 9]])),
        ("max", json!([[1, 9], [2, 10], [null, 11]])),
    ] {
        let plan = range(
            sort_without_null_order(
                aggregate(
                    fixture.scan(),
                    &["entity"],
                    vec![measure(function, Some("amount"), "value")],
                ),
                "value",
            ),
            3,
            0,
        );
        let rows = expected
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| json!({"entity": pair[0], "value": pair[1]}))
            .collect::<Vec<_>>();
        assert_group_rows(&plan, &rows);
    }
}

#[test]
fn typed_grouped_having_preserves_nonnull_reductions_and_null_keys() {
    use serde_json::json;
    let fixture = having_fixture();
    for (function, expected) in [
        ("min", json!([1, 2, 3, 2])),
        ("max", json!([4, 2, 3, 2])),
        ("sum", json!([8.0, 2.0, 3.0, 2.0])),
        ("avg", json!([2.0, 2.0, 3.0, 2.0])),
    ] {
        let plan = sort(
            filter(
                aggregate(
                    fixture.scan(),
                    &["entity"],
                    vec![measure(function, Some("amount"), "value")],
                ),
                "value",
                ComparisonOp::Gt,
                ScalarValue::UInt64(0),
            ),
            "entity",
        );
        let rows = [None, Some(0), Some(1), Some(2)]
            .iter()
            .enumerate()
            .map(|(i, key)| json!({"entity":key, "value":expected[i]}))
            .collect::<Vec<_>>();
        assert_group_rows(&plan, &rows);
    }
}

#[test]
fn grouped_having_keeps_integer_extrema_exact_across_mixed_numeric_ranges() {
    use serde_json::json;
    let floats = [-0.0_f64, 0.0, 9_007_199_254_740_992.0];
    let unsigned = [0_u64, 1, 9_007_199_254_740_993, u64::MAX];
    let signed = [i64::MIN, -9_007_199_254_740_993, 0, 1, i64::MAX];
    // Each value forms a singleton group. Prefix lengths below follow
    // mathematical order. Only SUM and AVG round the odd integer above
    // 2^53 to a double before the comparison.
    for (values, exact, lengths, rounded_length) in [
        (
            PrimitiveArray::from_iter(floats).into_array(),
            json!(floats),
            [0, 3, 0, 2, 0, 2, 2, 2],
            3,
        ),
        (
            PrimitiveArray::from_iter(unsigned).into_array(),
            json!(unsigned),
            [0, 2, 0, 2, 0, 1, 1, 2],
            3,
        ),
        (
            PrimitiveArray::from_iter(signed).into_array(),
            json!(signed),
            [2, 4, 2, 4, 2, 3, 3, 4],
            4,
        ),
    ] {
        let fixture = numeric_having_fixture(values);
        for function in ["min", "max", "sum", "avg"] {
            let floating = matches!(function, "sum" | "avg");
            let rows = exact
                .as_array()
                .unwrap()
                .iter()
                .enumerate()
                .map(|(group, value)| {
                    let reduced = if floating {
                        json!(value.as_f64().unwrap())
                    } else {
                        value.clone()
                    };
                    json!({"group":group,"reduced":reduced})
                })
                .collect::<Vec<_>>();
            let mut limits = lengths;
            if floating {
                limits[1] = rounded_length;
            }
            for (threshold, observed) in [
                ScalarValue::Int64(-9_007_199_254_740_992),
                ScalarValue::UInt64(9_007_199_254_740_992),
                ScalarValue::Float64(-9_007_199_254_740_991.0),
                ScalarValue::Float64(9_007_199_254_740_991.0),
                ScalarValue::Float64(-1.5),
                ScalarValue::Float64(-0.0),
                ScalarValue::Float64(0.0),
                ScalarValue::Float64(1.5),
            ]
            .into_iter()
            .zip(limits)
            {
                let plan = sort(
                    filter(
                        aggregate(
                            fixture.scan(),
                            &["group"],
                            vec![measure(function, Some("value"), "reduced")],
                        ),
                        "reduced",
                        ComparisonOp::LtEq,
                        threshold,
                    ),
                    "group",
                );
                assert_group_rows(&plan, &rows[..observed]);
            }
        }
    }
}

#[test]
fn grouped_nullable_count_keeps_session_owned_state_and_empty_groups() {
    let fixture = Fixture::new(
        keyed(
            &[Some(4), None, Some(7), None, None, Some(1)],
            &[1, 2, 3, 2, 1, 3],
        ),
        2,
    );
    let plan = range(
        sort(
            aggregate(
                fixture.scan(),
                &["amount"],
                vec![measure("count", Some("entity"), "n")],
            ),
            "n",
        ),
        3,
        0,
    );
    for plan in [plan.clone(), plan.compact_streaming()] {
        let prepared = prepare_relational(&plan, policy()).unwrap();
        assert!(
            !prepared.root_has_file_kernel(),
            "a grouped nullable count must not own a second group map"
        );
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        for _ in 0..2 {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(
                json_rows(&result),
                [
                    serde_json::json!({"amount": 2, "n": 0}),
                    serde_json::json!({"amount": 1, "n": 1}),
                    serde_json::json!({"amount": 3, "n": 2}),
                ]
            );
            drop(result);
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                initial
            );
        }
    }
}

#[test]
fn compound_counts_share_the_group_owner_and_reconcile_null_and_text_keys() {
    use serde_json::json;
    use vortex::array::{IntoArray as _, arrays::VarBinViewArray};
    let input = Fixture::new(
        StructArray::new(
            ["label", "bucket"].into(),
            vec![
                VarBinViewArray::from_iter_nullable_str([
                    Some("東京"),
                    None,
                    Some("r"),
                    Some("東京"),
                    Some("r"),
                    None,
                    Some("r"),
                ])
                .into_array(),
                PrimitiveArray::from_option_iter([
                    Some(-4_i32),
                    Some(1),
                    Some(2),
                    Some(-4),
                    None,
                    Some(1),
                    Some(2),
                ])
                .into_array(),
            ],
            7,
            Validity::NonNullable,
        )
        .into_array(),
        3,
    );
    for keys in [["label", "bucket"], ["bucket", "label"]] {
        let grouped = aggregate(input.scan(), &keys, vec![measure("count", None, "n")]);
        let VortexRelationalPlan::Sort(mut sorted) = sort(grouped, "label") else {
            unreachable!()
        };
        sorted.keys.push(VortexRelationalOrderKey {
            column: ColumnRef::new("bucket").unwrap(),
            descending: false,
            nulls: Some(crate::relational_query::VortexRelationalNullOrder::First),
        });
        let plan = range(VortexRelationalPlan::Sort(sorted), 3, 1);
        assert_group_rows(
            &plan,
            &[
                json!({"label":"r","bucket":null,"n":1}),
                json!({"label":"r","bucket":2,"n":2}),
                json!({"label":"東京","bucket":-4,"n":2}),
            ],
        );
    }
}

#[test]
fn sparse_group_counts_refund_credit_on_pressure_cancel_and_retry() {
    const ROWS: u64 = 32_771;
    let fixture = Fixture::new(
        StructArray::new(
            ["bucket", "value"].into(),
            vec![
                PrimitiveArray::from_iter(
                    (0..ROWS).map(|i| if i % 3 == 0 { 7 } else { u64::MAX - i }),
                )
                .into_array(),
                PrimitiveArray::from_option_iter((0..ROWS).map(|i| (i % 5 != 0).then_some(i)))
                    .into_array(),
            ],
            usize::try_from(ROWS).unwrap(),
            Validity::NonNullable,
        )
        .into_array(),
        2048,
    );
    let grouped = aggregate(
        fixture.scan(),
        &["bucket"],
        vec![measure("count", Some("value"), "n")],
    );
    let plan = range(sort(grouped, "bucket"), 4, 0).compact_streaming();
    let prepared = prepare_relational(&plan, policy()).unwrap();
    assert!(!prepared.root_has_file_kernel());
    let baseline = prepared.snapshot().reserved_without_source_segment_cache();
    let pressure = prepared
        .session
        .memory()
        .reserve((32 << 20) - baseline - (256 << 10))
        .unwrap();
    let denied = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap();
    assert!(denied.to_string().contains("memory"), "{denied}");
    drop(pressure);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    let cancelled = CancellationToken::default();
    let error = prepared
        .for_each_batch(&cancelled, |_, _| {
            cancelled.cancel();
            Ok(())
        })
        .err()
        .unwrap();
    assert_eq!(error.to_diagnostic().code.as_str(), "SL_CANCELLED");
    assert_eq!(prepared.snapshot().completed_executions, 0);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
    let result = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let mut expected = vec![serde_json::json!({
        "bucket": 7, "n": (0..ROWS).filter(|i| i % 3 == 0 && i % 5 != 0).count()
    })];
    expected.extend(
        (0..ROWS)
            .rev()
            .filter(|i| i % 3 != 0)
            .take(3)
            .map(|i| serde_json::json!({"bucket": u64::MAX - i, "n": u64::from(i % 5 != 0)})),
    );
    assert_eq!(json_rows(&result), expected);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        baseline
    );
}
