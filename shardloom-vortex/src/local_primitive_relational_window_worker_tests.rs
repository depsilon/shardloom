//! The same bounded frame must keep ties, null-only partitions and
//! ordinal coverage across source pages, no matter who owns the range.
use super::*;
use crate::relational_query::{VortexRelationalLimit, VortexRelationalSort};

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
