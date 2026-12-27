//! The same bounded frame must keep ties, null-only partitions and
//! ordinal coverage across source pages, no matter who owns the range.
use super::*;
use crate::relational_query::{VortexRelationalLimit, VortexRelationalSort};

#[path = "local_primitive_relational_window_rank_worker_tests.rs"]
mod rank_worker_tests;

fn data(rows: i32, partitions: i32) -> Fixture {
    let batches = StructArray::from_fields(&[
        ("id", PrimitiveArray::from_iter(0..rows).into_array()),
        (
            "key",
            PrimitiveArray::from_iter((0..rows).map(|id| id % partitions)).into_array(),
        ),
        (
            "value",
            PrimitiveArray::from_option_iter(
                (0..rows)
                    .map(|id| (id % partitions != 0 && id % 7 != 0).then_some((id * 11) % 13 - 6)),
            )
            .into_array(),
        ),
    ])
    .unwrap();
    Fixture::new(batches.into_array(), 1009)
}

fn bounded(fixture: &Fixture, average: bool, secondary: bool) -> VortexRelationalPlan {
    let key = |name: &str, descending: bool| OrderKey {
        column: column(name),
        descending,
        nulls: Some(NullOrder::Last),
    };
    let function = if average {
        Function::Avg(column("value"))
    } else {
        Function::Sum(column("value"))
    };
    let window = VortexRelationalPlan::Window(Box::new(Window {
        input: fixture.scan(),
        columns: vec![column("id")],
        expressions: vec![WindowExpression {
            output_column: "rolling".into(),
            function: VortexRelationalWindowFunction::Framed(function),
            partition_by: vec![column("key")],
            order_by: vec![key("id", false)],
            frame: Some(Frame {
                unit: Unit::Rows,
                start: Bound::Preceding(distance(3)),
                end: Bound::CurrentRow,
                exclusion: Exclusion::NoOthers,
            }),
        }],
    }));
    let mut keys = vec![key("rolling", true)];
    if secondary {
        keys.push(key("id", true));
    }
    VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
            input: window,
            keys,
        })),
        offset: 7,
        count: 24,
    }))
}

fn rolling_source_data(keys64: bool, inversion: bool, spread: i64) -> Fixture {
    let rows = 17_023_i64;
    let groups = (0..rows).map(|row| (row % 7 - 3) * spread);
    let keys = if keys64 {
        PrimitiveArray::from_iter(groups).into_array()
    } else {
        PrimitiveArray::from_iter(groups.map(|key| i32::try_from(key).unwrap())).into_array()
    };
    let ids = (0..rows).map(|row| {
        if inversion && row == rows - 1 {
            -1
        } else {
            row
        }
    });
    let values = (0..rows).map(|row| match row % 19 {
        _ if row % 7 == 0 => None,
        0 | 2 => Some(i64::MAX),
        4 => Some(i64::MIN),
        8 | 12 => None,
        _ => Some((row * 17) % 211 - 101),
    });
    Fixture::new(
        StructArray::from_fields(&[
            ("id", PrimitiveArray::from_iter(ids).into_array()),
            ("key", keys),
            (
                "value",
                PrimitiveArray::from_option_iter(values).into_array(),
            ),
        ])
        .unwrap()
        .into_array(),
        1009,
    )
}

#[test]
fn rolling_source_ranges_keep_first_positions_and_exact_totals_across_batches() {
    let token = CancellationToken::default();
    for (average, inversion, spread) in [
        (false, false, 1),
        (true, false, 1),
        (false, true, 1),
        (false, false, 40),
    ] {
        // Widening the partition type preserves every partition and the
        // public result schema, while the narrow key uses ordinary scatter.
        let narrow = rolling_source_data(false, inversion, spread);
        let reference = prepare_relational(&bounded(&narrow, average, true), policy())
            .unwrap()
            .collect_jsonl(&token)
            .unwrap();
        let fixture = rolling_source_data(true, inversion, spread);
        for lanes in [1, 2] {
            let policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
            let prepared = prepare_relational(
                &bounded(&fixture, average, true).compact_streaming(),
                policy,
            )
            .unwrap();
            let before = prepared.snapshot().reserved_without_source_segment_cache();
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            assert!(prepared.collect_jsonl(&cancelled).is_err());
            #[cfg(debug_assertions)]
            let observed = crate::local_primitives::native_relational_observation::Session::start();
            let actual = prepared.collect_jsonl(&token).unwrap();
            #[cfg(debug_assertions)]
            {
                let work = observed.finish();
                let admitted = !inversion && spread == 1;
                assert_eq!(
                    work.window_rolling_source_rows,
                    if admitted { 17_023 } else { 0 }
                );
                assert_eq!(
                    work.window_rolling_history_slots,
                    if admitted { 28 } else { 0 }
                );
                if admitted {
                    assert_eq!(work.window_boundary_comparisons, 0);
                }
            }
            assert_eq!(json_rows(&actual), json_rows(&reference));
            assert_eq!(
                actual.result_schema_json.value(),
                reference.result_schema_json.value()
            );
            assert!(actual.execution.native_io_certificate.is_certified());
            assert!(!actual.execution.native_io_certificate.fallback_attempted);
            drop(actual);
            prepared
                .session
                .shared_memory_pool()
                .reclaim_optional_memory();
            assert_eq!(
                prepared.snapshot().reserved_without_source_segment_cache(),
                before
            );
        }
    }
}

#[test]
fn partition_worker_reuses_the_same_frame_and_breaks_ties_by_original_row() {
    let fixture = data(32_791, 13);
    for (avg, secondary) in [(false, true), (true, false)] {
        let plan = bounded(&fixture, avg, secondary);
        let token = CancellationToken::default();
        let reference = prepare_relational(&plan, policy())
            .unwrap()
            .collect_jsonl(&token)
            .unwrap();
        assert_eq!(reference.execution.operator_workers, 1);
        let lanes = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
        let prepared = prepare_relational(&plan.compact_streaming(), lanes).unwrap();
        let workers = if prepared.session.shared_compute_pool(2).unwrap().is_some() {
            2
        } else {
            1
        };
        let initial = prepared.snapshot().reserved_without_source_segment_cache();
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(prepared.collect_jsonl(&cancelled).is_err());
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(result.execution.operator_workers, workers);
        assert_eq!(json_rows(&result), json_rows(&reference));
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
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
fn partition_workers_keep_usable_lanes_when_the_full_writer_set_would_not_fit() {
    let fixture = data(32_791, 31);
    let mut plan = bounded(&fixture, false, true);
    let VortexRelationalPlan::Limit(limit) = &mut plan else {
        unreachable!()
    };
    limit.count = 1400;
    let token = CancellationToken::default();
    let reference = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&token)
        .unwrap();
    let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(10, 1).unwrap();
    policy.resource_envelope.memory_budget_bytes = 16 << 20;
    let prepared = prepare_relational(&plan, policy).unwrap();
    let actual = prepared.collect_jsonl(&token).unwrap();
    assert_eq!(json_rows(&actual), json_rows(&reference));
    assert!(actual.execution.native_io_certificate.is_certified());
    let workers = actual.execution.operator_workers;
    assert!(workers < 10, "the grant must constrain writer capacity");
    if shardloom_exec::compute_pool::bounded_cpu_parallelism(10) > 1 {
        assert!(workers > 1);
    }
}

#[test]
fn partition_worker_never_splits_a_partition_or_schedules_a_short_input() {
    for (rows, partitions) in [(17_001, 1), (16_383, 13)] {
        let fixture = data(rows, partitions);
        let plan = bounded(&fixture, false, true);
        let lanes = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
        let prepared = prepare_relational(&plan, lanes).unwrap();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(result.execution.operator_workers, 1);
        assert_eq!(json_rows(&result).len(), 24);
        if partitions == 1 {
            assert!(
                json_rows(&result)
                    .iter()
                    .all(|row| row["rolling"].is_null())
            );
        }
    }
}

#[test]
fn partition_worker_merges_a_short_tail_and_releases_the_pool_grant() {
    // The last seven records form a complete partition smaller than the
    // retained prefix. They must survive alongside the large partition.
    let rows = 17_010;
    let tiny = |i: i32| i32::from(i >= rows - 7);
    let array = StructArray::from_fields(&[
        ("id", PrimitiveArray::from_iter(0..rows).into_array()),
        (
            "key",
            PrimitiveArray::from_iter((0..rows).map(tiny)).into_array(),
        ),
        (
            "value",
            PrimitiveArray::from_iter((0..rows).map(|i| if tiny(i) == 1 { 100 } else { 1 }))
                .into_array(),
        ),
    ])
    .unwrap();
    let fixture = Fixture::new(array.into_array(), 703);
    let mut plan = bounded(&fixture, false, true);
    let VortexRelationalPlan::Limit(limit) = &mut plan else {
        unreachable!()
    };
    limit.offset = 0;
    let token = CancellationToken::default();
    let reference = prepare_relational(&plan, policy())
        .unwrap()
        .collect_jsonl(&token)
        .unwrap();
    let lanes = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    let prepared = prepare_relational(&plan, lanes).unwrap();
    let Some(pool) = prepared.session.shared_compute_pool(2).unwrap() else {
        return;
    };
    let _limit = pool.scope_active_worker_limit(1);
    let before = pool.snapshot().completed_jobs;
    #[cfg(debug_assertions)]
    let observation = crate::local_primitives::native_relational_observation::Session::start();
    let result = prepared.collect_jsonl(&token).unwrap();
    #[cfg(debug_assertions)]
    assert_eq!(observation.finish().window_rank_value_slots, 3 * 25);
    assert_eq!(result.execution.operator_workers, 2);
    let actual = json_rows(&result);
    assert_eq!(actual, json_rows(&reference));
    assert!(
        actual[..7]
            .iter()
            .all(|row| row["id"].as_i64().unwrap() >= i64::from(rows - 7))
    );
    let after = pool.snapshot();
    assert!(after.completed_jobs > before);
    assert_eq!(after.peak_active_workers, 1);
    assert_eq!(after.queued_bytes, 0);
    assert_eq!(after.queued_jobs, 0);
    assert_eq!(after.active_workers, 0);
}
