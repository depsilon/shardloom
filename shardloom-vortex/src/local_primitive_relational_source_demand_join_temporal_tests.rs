//! A held file may discard only fields with no remaining observation checks.

use super::*;
use crate::native_temporal::Duration;
use shardloom_core::temporal::TemporalUnit;
use vortex::array::{
    arrays::ExtensionArray,
    dtype::Nullability,
    extension::datetime::{Date, Time, TimeUnit, Timestamp},
};

fn scan_plan(fact: &Fixture, build: &Fixture, swap: bool) -> VortexRelationalPlan {
    let swap_names = |source| {
        if swap {
            project(source, &[("n", "n"), ("text", "other"), ("other", "text")])
        } else {
            source
        }
    };
    join_scans(
        swap_names(fact.scan()),
        swap_names(build.scan()),
        JoinKind::Inner,
    )
}

#[test]
fn prepared_join_discards_only_unobserved_full_temporal_domains() {
    let nullable = Nullability::Nullable;
    let long =
        PrimitiveArray::from_option_iter([Some(i64::MAX), None, Some(i64::MIN)]).into_array();
    let date = ExtensionArray::new(
        Date::new(TimeUnit::Days, nullable).erased(),
        PrimitiveArray::from_option_iter([Some(i32::MAX), None, Some(i32::MIN)]).into_array(),
    );
    let time = ExtensionArray::new(
        Timestamp::new(TimeUnit::Microseconds, nullable).erased(),
        long.clone(),
    );
    let elapsed = ExtensionArray::new(
        Duration::new(TemporalUnit::Nanoseconds, nullable).erased(),
        long,
    );
    for values in [date.into_array(), time.into_array(), elapsed.into_array()] {
        let fact = prepared_join_field_fixture(&[7, 1, 8], values.clone());
        let build = prepared_join_field_fixture(&[1, 8, 7], values);
        for swap in [false, true] {
            let plan = aggregate(scan_plan(&fact, &build, swap), false);
            let operation = prepare(&[], &plan);
            let baseline = operation.snapshot().reserved_without_source_segment_cache();
            let result = operation
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            assert_eq!(json_rows(&result), [json!({"rows":3})]);
            let certificate = &result.execution.native_io_certificate;
            assert!(certificate.is_certified());
            assert_eq!(certificate.file_scans.contracts.len(), 2);
            for scan in &certificate.file_scans.contracts {
                assert_eq!(scan.projected_columns.as_ref().unwrap(), &["n"]);
            }
            assert_eq!(certificate.join_work.direct_aggregate.validated_cells, 3);
            drop(result);
            assert_eq!(
                operation.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}

#[test]
fn prepared_join_keeps_observed_temporal_aliases_on_both_sides() {
    let values = |ticks: [i64; 2]| {
        ExtensionArray::new(
            Timestamp::new(TimeUnit::Microseconds, Nullability::NonNullable).erased(),
            PrimitiveArray::from_iter(ticks).into_array(),
        )
        .into_array()
    };
    let fact = prepared_join_field_fixture(&[2, 1], values([4_i64, 5]));
    let build = prepared_join_field_fixture(&[1, 2], values([7_i64, 8]));
    let plan = project(
        scan_plan(&fact, &build, true),
        &[("left_other", "a"), ("right_other", "b")],
    );
    let result = prepare(&[], &plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        json_rows(&result),
        [json!({"a":4,"b":8}), json!({"a":5,"b":7})]
    );
    let scans = &result.execution.native_io_certificate.file_scans.contracts;
    assert_eq!(scans.len(), 2);
    for scan in scans {
        assert_eq!(scan.projected_columns.as_ref().unwrap(), &["n", "text"]);
    }
}

#[test]
fn prepared_join_keeps_date64_and_clock_checks_only_on_matched_rows() {
    let required = Nullability::NonNullable;
    for (extension, invalid, diagnostic) in [
        (
            Date::new(TimeUnit::Milliseconds, required).erased(),
            1_i64,
            "whole epoch days",
        ),
        (
            Time::new(TimeUnit::Microseconds, required).erased(),
            -1,
            "time-of-day",
        ),
    ] {
        let field = |ticks: [i64; 2]| {
            ExtensionArray::new(
                extension.clone(),
                PrimitiveArray::from_iter(ticks).into_array(),
            )
            .into_array()
        };
        let fact = prepared_join_field_fixture(&[2, 1], field([0_i64, 0]));
        for matched in [false, true] {
            let build =
                prepared_join_field_fixture(&[1, if matched { 2 } else { 3 }], field([0, invalid]));
            let plan = aggregate(scan_plan(&fact, &build, true), false);
            let operation = prepare(&[], &plan);
            let baseline = operation.snapshot().reserved_without_source_segment_cache();
            let result = operation.collect_jsonl(&CancellationToken::default());
            if matched {
                let error = result
                    .err()
                    .expect("a matched hidden temporal value must be valid");
                assert!(error.to_string().contains(diagnostic), "{error}");
                assert_eq!(operation.snapshot().completed_executions, 0);
            } else {
                let result = result.unwrap();
                assert_eq!(json_rows(&result), [json!({"rows":1})]);
                for scan in &result.execution.native_io_certificate.file_scans.contracts {
                    assert_eq!(scan.projected_columns.as_ref().unwrap(), &["n", "text"]);
                }
            }
            assert_eq!(
                operation.snapshot().reserved_without_source_segment_cache(),
                baseline
            );
        }
    }
}
