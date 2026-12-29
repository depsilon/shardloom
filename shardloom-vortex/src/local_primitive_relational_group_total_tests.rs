// SPDX-License-Identifier: Apache-2.0
//! Publication by a completed total must agree with the ordinary full order.
use super::*;
use shardloom_core::decimal_output::{DecimalOutput, DecimalRounding};
use vortex::array::{arrays::DecimalArray, dtype::DecimalDType};

fn collect(
    plan: &VortexRelationalPlan,
    force: bool,
) -> std::result::Result<Vec<serde_json::Value>, String> {
    let mut prepared = prepare_relational(plan, policy()).unwrap();
    if force {
        prepared.remove_file_kernels_for_reference().unwrap();
    }
    let before = prepared.snapshot().reserved_without_source_segment_cache();
    let result = prepared.collect_jsonl(&CancellationToken::default());
    if let Ok(rows) = &result {
        assert!(!rows.execution.native_io_certificate.fallback_attempted);
    }
    let output = result.as_ref().map(json_rows).map_err(ToString::to_string);
    drop(result);
    assert_eq!(
        prepared.snapshot().reserved_without_source_segment_cache(),
        before
    );
    output
}

fn compare(plan: &VortexRelationalPlan, reduced: bool) -> Vec<serde_json::Value> {
    let VortexRelationalPlan::Limit(range) = plan else {
        unreachable!()
    };
    let all = collect(&range.input, true).unwrap();
    let bound = range.count + range.offset;
    let expected = &all[range.offset..bound];
    assert_eq!(collect(plan, false).unwrap(), expected);
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let actual = collect(plan, true).unwrap();
    assert_eq!(actual, expected);
    #[cfg(debug_assertions)]
    {
        let work = observation.finish();
        assert_eq!(
            work.aggregate_ranked_totals,
            if reduced { all.len() as u64 } else { 0 }
        );
        assert_eq!(
            work.aggregate_ranked_winners,
            if reduced { bound as u64 } else { 0 }
        );
        assert_eq!(
            work.sort_streaming_prefix_rows_validated,
            if reduced { bound } else { all.len() } as u64
        );
    }
    #[cfg(not(debug_assertions))]
    let _ = reduced;
    actual
}

fn same_failure(plan: &VortexRelationalPlan, message: &str) {
    let VortexRelationalPlan::Limit(range) = plan else {
        unreachable!()
    };
    let expected = collect(&range.input, true).unwrap_err();
    assert!(expected.to_lowercase().contains(message), "{expected}");
    assert_eq!(collect(plan, true).unwrap_err(), expected);
    assert_eq!(collect(plan, false).unwrap_err(), expected);
}

#[test]
fn completed_totals_share_nullable_group_keys_counts_and_aliases() {
    let fixture = nullable_fixture();
    for function in ["sum", "avg"] {
        let input = aggregate(
            fixture.scan(),
            &["g", "h"],
            vec![
                measure("count", Some("v"), "n"),
                measure(function, Some("v"), "total"),
            ],
        );
        let column =
            |name| Expression::column(ExprId::new(name).unwrap(), ColumnRef::new(name).unwrap());
        let renamed = VortexRelationalPlan::Project(Box::new(VortexRelationalProject {
            input,
            expressions: vec![
                ("g".into(), column("total")),
                ("n".into(), column("n")),
                ("h".into(), column("h")),
                ("total".into(), column("g")),
            ],
        }));
        for descending in [false, true] {
            for placement in [
                VortexRelationalNullOrder::First,
                VortexRelationalNullOrder::Last,
            ] {
                compare(
                    &ranked(
                        renamed.clone(),
                        vec![
                            key("g", descending, Some(placement)),
                            key("n", !descending, None),
                            key("total", descending, Some(placement)),
                            key("h", !descending, None),
                        ],
                        5,
                        19,
                    ),
                    true,
                );
            }
        }
    }
}

#[test]
fn completed_totals_compare_public_floats_and_stable_encounter_ordinals() {
    let n = 4099;
    let values = (0..n).map(|i| (1_i64 << 53) + i64::from(i % 2));
    let fixture = Fixture::new(
        StructArray::new(
            FieldNames::from(["g", "v"]),
            vec![
                PrimitiveArray::from_iter((0..n).rev()).into_array(),
                PrimitiveArray::from_iter(values).into_array(),
            ],
            usize::try_from(n).unwrap(),
            Validity::NonNullable,
        )
        .into_array(),
        1,
    );
    let input = aggregate(fixture.scan(), &["g"], vec![measure("sum", Some("v"), "s")]);
    // The two exact integer sums map to the same f64. Unrounded sums
    // would promote every second group and discard earlier equal results.
    let result = compare(
        &ranked(input.clone(), vec![key("s", true, None)], 7, 23),
        true,
    );
    assert_eq!(result[0]["g"], n - 8);
    let result = compare(
        &ranked(
            input.clone(),
            vec![key("s", true, None), key("g", false, None)],
            0,
            17,
        ),
        true,
    );
    assert_eq!(result[0]["g"], 0);
    compare(&ranked(input, vec![key("s", false, None)], 1, 1024), false);
}

fn decimal_groups(overflow: bool) -> Fixture {
    let n = 2051;
    let ids = (0..n).chain(0..n);
    let amounts = ids.clone().map(|i| {
        if overflow && i == n - 1 {
            // Loses descending order, but cannot fit the declared result.
            Some(-999_999_i128)
        } else {
            (i % 29 != 0).then_some(i128::from(i % 45) * 5 - 100)
        }
    });
    let labels = ids.clone().map(|i| {
        if i % 2 == 0 {
            "longer label λ\0end"
        } else {
            "β"
        }
    });
    Fixture::new(
        StructArray::new(
            FieldNames::from(["label", "g", "amount"]),
            vec![
                VarBinViewArray::from_iter_str(labels).into_array(),
                PrimitiveArray::from_iter(ids).into_array(),
                DecimalArray::from_option_iter(amounts, DecimalDType::new(8, 2)).into_array(),
            ],
            2 * usize::try_from(n).unwrap(),
            Validity::NonNullable,
        )
        .into_array(),
        // Each label's second contribution crosses a physical boundary.
        // Avoid duplicating the external text buffer in thousands of slices.
        257,
    )
}

fn decimal_order(fixture: &Fixture, function: &str) -> VortexRelationalPlan {
    let total = measure(function, Some("amount"), "s")
        .with_decimal_output(DecimalOutput::new(4, 1, DecimalRounding::HalfEven).unwrap());
    aggregate(
        fixture.scan(),
        &["label", "g"],
        vec![measure("count", None, "n"), total],
    )
}

#[test]
fn completed_decimal_totals_check_rounding_and_long_text_before_detachment() {
    let fixture = decimal_groups(false);
    for function in ["sum", "avg"] {
        let input = decimal_order(&fixture, function);
        for nulls in [
            VortexRelationalNullOrder::First,
            VortexRelationalNullOrder::Last,
        ] {
            compare(
                &ranked(
                    input.clone(),
                    vec![
                        key("s", true, Some(nulls)),
                        key("label", false, None),
                        key("g", true, None),
                    ],
                    5,
                    31,
                ),
                true,
            );
        }
        same_failure(
            &ranked(input.clone(), vec![key("s", true, None)], 0, 3),
            "null",
        );
        same_failure(
            &ranked(
                input,
                vec![
                    key("s", true, Some(VortexRelationalNullOrder::Last)),
                    key("s", true, None),
                ],
                0,
                3,
            ),
            "null",
        );
    }
}

#[test]
fn completed_total_errors_on_unpublished_decimal_and_nullable_tie_key() {
    let fixture = decimal_groups(true);
    same_failure(
        &ranked(
            decimal_order(&fixture, "sum"),
            vec![key("s", true, Some(VortexRelationalNullOrder::Last))],
            5,
            9,
        ),
        "precision",
    );
    let fixture = nullable_fixture();
    let input = aggregate(
        fixture.scan(),
        &["g", "h"],
        vec![measure("sum", Some("v"), "s")],
    );
    same_failure(
        &ranked(
            input,
            vec![
                key("s", true, Some(VortexRelationalNullOrder::Last)),
                key("g", true, None),
            ],
            0,
            3,
        ),
        "null",
    );
}
