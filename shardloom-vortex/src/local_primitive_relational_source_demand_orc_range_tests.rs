//! ORC supplies physical stripes. The shared range controller owns the
//! worker policy and the ordered handoff, including failures and retries.

use super::*;
use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};

const STRIPE: usize = 8_193;

fn striped() -> Fixture {
    let rows = 4 * STRIPE + 17;
    let batch = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(rows).unwrap(),
            )) as arrow_array::ArrayRef,
        ),
        (
            "g",
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|row| i64::from(row / STRIPE != 1)),
            )) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    Fixture::striped(batch, true, STRIPE)
}

fn prepare_lanes(
    path: &Path,
    plan: VortexRelationalPlan,
    lanes: usize,
    bytes: u64,
) -> PreparedVortexRelational {
    let resources =
        ExecutionResources::from_bytes(bytes, lanes, ExecutionResourceOrigin::ExecutionCall)
            .unwrap();
    prepare_with_policy(
        path,
        plan,
        VortexLocalPrimitiveExecutionPolicy::from_resources(resources).unwrap(),
    )
}

#[test]
fn direct_reduction_and_ordered_read_have_different_live_owners() {
    use super::super::count_tests::{aggregate, measure};
    const N: usize = STRIPE * 2;
    let values = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter_values(0..i64::try_from(N).unwrap()))
            as arrow_array::ArrayRef,
    )])
    .unwrap();
    let stripes = Fixture::striped(values.clone(), false, STRIPE);
    let chunks = ParquetFixture::with_batch_rows(values, EnabledStatistics::None, STRIPE);
    let token = CancellationToken::default();
    for chunked in [false, true] {
        for reduce in [true, false] {
            // Require evaluation of every value on both readers. Neither
            // metadata nor an unfiltered integer reduction can finish here.
            let positive = Some(PredicateExpr::Compare {
                column: ColumnRef::new("n").unwrap(),
                op: ComparisonOp::GtEq,
                value: StatValue::Int64(0),
            });
            let scan = if chunked {
                chunks.scan(&["n"], positive)
            } else {
                scan(&stripes.path, positive)
            };
            let plan = if reduce {
                aggregate(scan, vec![measure("max", Some("n"), "largest")])
            } else {
                scan
            };
            let prepared = if chunked {
                let resources = ExecutionResources::from_bytes(
                    64 << 20,
                    2,
                    ExecutionResourceOrigin::ExecutionCall,
                )
                .unwrap();
                chunks.prepare_with_policy(
                    &plan,
                    VortexLocalPrimitiveExecutionPolicy::from_resources(resources).unwrap(),
                )
            } else {
                prepare_lanes(&stripes.path, plan, 2, 64 << 20)
            };
            let held = prepared.batch_sources[0].local.as_ref().unwrap();
            let pool = prepared.session.shared_memory_pool();
            let cost = prepared
                .session
                .with_native_execution_context(&token, |ctx| held.bound_workspace(ctx))
                .unwrap();
            assert!(matches!(
                cost,
                crate::native_work_sizing::ReaderCost::Separate { .. }
            ));
            let idle = pool.snapshot();
            let available = 2 * cost.live(2);
            let pressure = pool
                .reserve(idle.limit_bytes - idle.reserved_bytes - available)
                .unwrap();
            let mut count = 0;
            let completed = prepared
                .for_each_arrow_batch(&token, |batch| {
                    let column = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    if reduce {
                        assert_eq!(column.value(0), i64::try_from(N - 1).unwrap());
                    } else {
                        assert!(
                            column.iter().eq((count..count + batch.num_rows())
                                .map(|i| Some(i64::try_from(i).unwrap())))
                        );
                    }
                    count += batch.num_rows();
                    Ok(())
                })
                .unwrap();
            assert_eq!(count, if reduce { 1 } else { N });
            let input = completed.execution.input.as_ref().unwrap();
            assert_eq!(input.parallel_range_workers, if reduce { 2 } else { 0 });
            assert_eq!(input.columnar_rows_decoded, N as u64);
            assert_eq!(input.columnar_row_groups_read, 2);
            assert!(completed.execution.native_io_certificate.is_certified());
            drop((completed, pressure));
            let after = prepared.snapshot();
            assert_eq!(
                after.memory.reserved_bytes,
                idle.reserved_bytes + after.columnar_coverage_bytes
            );
            pool.reclaim_optional_memory();
            assert_eq!(pool.snapshot().reserved_bytes, idle.reserved_bytes);
            drop(prepared);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn record_then_reduce_stripes_keeps_the_first_predicate_local() {
    use super::super::super::aggregate_tests::{aggregate, measure};
    let fixture = striped();
    let path = &fixture.path;
    let total = |group| {
        aggregate(
            scan(path, Some(equal("g", group))),
            &[],
            vec![
                measure("count", Some("n"), "hits"),
                measure("sum", Some("n"), "total"),
            ],
        )
    };
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: total(0),
        right: total(1),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let token = CancellationToken::default();
    let serial = prepare_lanes(path, plan.clone(), 1, 128 << 20)
        .collect_jsonl(&token)
        .unwrap();
    let prepared = prepare_lanes(path, plan, 4, 128 << 20);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let result = prepared.collect_jsonl(&token).unwrap();
    let rows = 4 * STRIPE + 17;
    let expected = json_rows(&serial);
    assert_eq!(expected[0]["hits"], STRIPE);
    assert_eq!(expected[1]["hits"], rows - STRIPE);
    assert_eq!(json_rows(&result), expected);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(
        (input.replay_sources, input.replay_passes, input.replay_rows),
        (1, 1, rows as u64)
    );
    assert_eq!(input.persistent_aggregate_states, 8);
    assert_eq!(
        input.columnar_data_read_bytes,
        serial
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_data_read_bytes
    );
    assert_work(&result, 5, rows as u64);
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn ordered_replay_applies_each_consumer_to_the_same_read_of_the_stripes() {
    let fixture = striped();
    let path = &fixture.path;
    let plan = || {
        VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
            left: scan(path, Some(equal("g", 0))),
            right: scan(path, Some(equal("g", 1))),
            kind: VortexRelationalSetKind::UnionAll,
        }))
    };
    let token = CancellationToken::default();
    let serial = prepare_lanes(path, plan(), 1, 128 << 20)
        .collect_jsonl(&token)
        .unwrap();
    let prepared = prepare_lanes(path, plan(), 4, 128 << 20);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let result = prepared.collect_jsonl(&token).unwrap();
    let expected = (STRIPE..2 * STRIPE)
        .chain(0..STRIPE)
        .chain(2 * STRIPE..4 * STRIPE + 17)
        .map(|n| json!({"n":n}))
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&serial), expected);
    assert_eq!(json_rows(&result), expected);
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(input.parallel_range_tasks, 5);
    assert_eq!(
        (input.replay_sources, input.replay_passes, input.replay_rows),
        (1, 1, expected.len() as u64)
    );
    assert_eq!(
        input.columnar_data_read_bytes,
        serial
            .execution
            .input
            .as_ref()
            .unwrap()
            .columnar_data_read_bytes
    );
    assert_work(&result, 5, expected.len() as u64);
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn orc_ordered_ranges_skip_stripes_without_replaying_the_prefix() {
    let fixture = striped();
    let path = &fixture.path;
    let plan = || scan(path, Some(equal("g", 1)));
    let serial = prepare_lanes(path, plan(), 1, 64 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = (0..4 * STRIPE + 17)
        .filter(|&i| i / STRIPE != 1)
        .map(|i| json!({"n": i}))
        .collect::<Vec<_>>();
    assert_eq!(json_rows(&serial), expected);
    let baseline = serial.execution.input.as_ref().unwrap();
    assert_eq!(baseline.parallel_range_tasks, 0);
    let prepared = prepare_lanes(path, plan(), 4, 64 << 20);
    let initial = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.parallel_range_tasks, 4);
        assert_work(&result, 4, expected.len() as u64);
        assert_eq!(json_rows(&result), expected);
        assert_eq!(
            input.columnar_metadata_read_bytes,
            baseline.columnar_metadata_read_bytes
        );
        assert_eq!(
            input.columnar_data_read_bytes,
            baseline.columnar_data_read_bytes
        );
        assert_eq!(
            input.columnar_data_read_requests,
            baseline.columnar_data_read_requests
        );
        super::super::decisions_tests::assert_regions(
            &result,
            5,
            1,
            shardloom_core::native_io_decisions::NativeIoDecisionReason::ExclusionNotProved,
        );
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn grouped_ranges_keep_one_open_table_across_skew_late_keys_and_short_tails() {
    use super::super::super::aggregate_tests::{aggregate, measure};
    const UNIT: usize = 330_017;
    const ROWS: usize = 3 * UNIT + 131_113;
    // Repeated NULLs, skew and new keys in the very last portion. No
    // intermediate state is a valid answer or in final presentation order.
    let key = |row: usize| {
        if row.is_multiple_of(19) {
            None
        } else if row >= ROWS - 31 {
            Some(i64::try_from(row).unwrap())
        } else {
            Some(i64::try_from(if row.is_multiple_of(5) { row % 137 } else { 0 }).unwrap())
        }
    };
    let batch = RecordBatch::try_from_iter([
        (
            "g",
            Arc::new(Int64Array::from_iter((0..ROWS).map(key))) as arrow_array::ArrayRef,
        ),
        (
            "n",
            Arc::new(Int64Array::from_iter((0..ROWS).map(|row| {
                (!row.is_multiple_of(7)).then_some(i64::try_from(row % 771).unwrap() - 172)
            }))) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let fixture = Fixture::striped(batch, false, UNIT);
    let path = &fixture.path;
    let plan = || {
        aggregate(
            VortexRelationalPlan::Scan(VortexRelationalScan {
                source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
                projection: ProjectionRequest::Columns(vec![
                    ColumnRef::new("g").unwrap(),
                    ColumnRef::new("n").unwrap(),
                ]),
                predicate: None,
            }),
            &["g"],
            vec![
                measure("count", Some("n"), "hits"),
                measure("sum", Some("n"), "total"),
                measure("avg", Some("n"), "mean"),
            ],
        )
    };
    let serial = prepare_lanes(path, plan(), 1, 256 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = json_rows(&serial);
    assert!(expected.len() > 160);
    let baseline = serial.execution.input.as_ref().unwrap();
    for lanes in [3, 4, 7] {
        let prepared = prepare_lanes(path, plan(), lanes, 256 << 20);
        let before = prepared.snapshot().memory.reserved_bytes;
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(prepared.collect_jsonl(&cancelled).is_err());
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.source_workers, lanes.min(4) as u64);
        assert_eq!(input.parallel_range_tasks, input.source_workers);
        assert_eq!(
            input.persistent_aggregate_states,
            input.parallel_range_tasks
        );
        assert_eq!(input.columnar_rows_decoded, ROWS as u64);
        assert_eq!(input.aggregate_batches_consumed, input.payload_batches);
        assert_eq!(
            input.columnar_data_read_requests,
            baseline.columnar_data_read_requests
        );
        assert_eq!(
            input.columnar_data_read_bytes,
            baseline.columnar_data_read_bytes
        );
        assert!((input.source_workers..=lanes as u64).contains(&input.operator_workers));
        assert_eq!(input.operator_workers, result.execution.operator_workers);
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

#[test]
fn one_cursor_hands_off_a_single_stripe_without_more_reads() {
    use super::super::super::aggregate_tests::{aggregate, measure};
    let rows = 131_073;
    let batch = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(rows).unwrap(),
        )) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let fixture = Fixture::striped(batch, true, rows);
    let path = &fixture.path;
    let run = |lanes| {
        let plan = aggregate(
            scan(path, None),
            &[],
            vec![measure("sum", Some("n"), "total")],
        );
        prepare_lanes(path, plan, lanes, 256 << 20)
            .collect_jsonl(&CancellationToken::default())
            .unwrap()
    };
    let expected = {
        let result = run(4);
        assert_work(&result, 0, 0);
        json_rows(&result)
    };
    // A complete footer bypasses the cursor. Keep the same stripe and
    // stripe statistics, but remove the file totals to exercise handoff.
    fixture.tail_with_columns(Some(rows as u64), true, None);
    let serial = run(1);
    let parallel = run(4);
    assert_work(&parallel, 1, rows as u64);
    assert_eq!(json_rows(&serial), expected);
    assert_eq!(json_rows(&parallel), expected);
    let input = parallel.execution.input.as_ref().unwrap();
    let baseline = serial.execution.input.as_ref().unwrap();
    assert_eq!(input.parallel_range_tasks, 0);
    assert_eq!(input.source_workers, 1);
    assert_eq!(input.operator_workers, 4);
    assert_eq!(input.persistent_aggregate_states, input.payload_batches);
    assert_eq!(
        input.columnar_data_read_requests,
        baseline.columnar_data_read_requests
    );
    assert_eq!(
        input.columnar_data_read_bytes,
        baseline.columnar_data_read_bytes
    );
}

#[test]
fn one_ordered_stripe_can_feed_a_nonmergeable_consumer_without_splitting_it() {
    use super::super::super::aggregate_tests::{aggregate, measure};
    use crate::local_primitives::prepared_relational::ranges::observe_handoffs;
    let rows = 131_081;
    let batch = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter((0..rows).map(|i| {
            (i % 19 != 0).then_some(i64::try_from(i % 513).unwrap() - 211)
        }))) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let fixture = Fixture::striped(batch, true, rows);
    let run = |lanes| {
        let input = scan(&fixture.path, None);
        let plan = aggregate(
            input,
            &[],
            vec![measure("stddev_pop", Some("n"), "deviation")],
        );
        let prepared = prepare_lanes(&fixture.path, plan, lanes, 256 << 20);
        let before = prepared.snapshot().memory.reserved_bytes;
        let (result, sent) = observe_handoffs(|attempts, _| {
            let result = prepared
                .collect_jsonl(&CancellationToken::default())
                .unwrap();
            (result, attempts.try_iter().count())
        });
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.columnar_rows_decoded, rows as u64);
        assert_eq!(report.parallel_range_tasks, 0);
        assert_eq!(report.source_workers, 1);
        assert_eq!(report.operator_workers, 1);
        if lanes == 1 {
            assert_eq!(sent, 0);
        } else {
            assert!(sent > 1);
            assert_eq!(sent as u64, report.payload_batches);
        }
        let read = (
            json_rows(&result),
            report.columnar_data_read_requests,
            report.columnar_data_read_bytes,
        );
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        read
    };
    assert_eq!(run(1), run(4));
}

#[path = "local_primitive_relational_source_demand_orc_ranked_tests.rs"]
mod ranked;

#[test]
fn orc_stripe_bytes_do_not_authorize_a_second_top_k_payload_read() {
    use crate::relational_query::{VortexRelationalOrderKey, VortexRelationalSort};

    let fixture = striped();
    let path = &fixture.path;
    let ordered = VortexRelationalPlan::Sort(Box::new(VortexRelationalSort {
        input: VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri: DatasetUri::new(path.display().to_string()).unwrap(),
            projection: ProjectionRequest::All,
            predicate: None,
        }),
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("n").unwrap(),
            descending: true,
            nulls: None,
        }],
    }));
    let top = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: ordered,
        offset: 15,
        count: 4,
    }));
    let output = prepare_lanes(path, top, 4, 64 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let input = output.execution.input.as_ref().unwrap();
    assert_eq!(input.ranked_sources, 0);
    assert_eq!(input.ranked_payload_groups, 0);
    assert_work(&output, 5, (4 * STRIPE + 17) as u64);
    assert_eq!(
        json_rows(&output),
        (4 * STRIPE - 2..4 * STRIPE + 2)
            .rev()
            .map(|n| json!({"n":n,"g":1}))
            .collect::<Vec<_>>()
    );
}

#[test]
fn orc_ranges_span_files_and_release_credit_after_failed_delivery() {
    let fixture = striped();
    let second = fixture.directory.0.join("again.orc");
    fs::copy(&fixture.path, &second).unwrap();
    let manifest = fixture.directory.0.join("stripes.manifest");
    fs::write(
        &manifest,
        json!({
            "version": 1, "format": "orc", "files": ["input.orc", "again.orc"], "schema": "strict"
        })
        .to_string(),
    )
    .unwrap();
    let prepared = prepare_lanes(&manifest, scan(&manifest, None), 2, 64 << 20);
    let initial = prepared.snapshot().memory.reserved_bytes;
    for cancel in [true, false] {
        let mut seen = 0;
        let result = prepared.for_each_batch(&CancellationToken::default(), |_, context| {
            seen += 1;
            if cancel {
                context.cancellation().cancel();
                Ok(())
            } else {
                Err(ShardLoomError::InvalidOperation(
                    "ORC delivery stopped".into(),
                ))
            }
        });
        let error = result.err().unwrap().to_string();
        assert!(
            error.contains(if cancel {
                "cancel"
            } else {
                "ORC delivery stopped"
            }),
            "{error}"
        );
        assert_eq!(seen, 1);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
    let rows = 4 * STRIPE + 17;
    let mut delivered = 0;
    let output = prepared
        .for_each_batch(&CancellationToken::default(), |batch, context| {
            let mut execution = context.native_session().create_execution_ctx();
            let values = crate::local_primitives::logical_field_from_native_array(&batch, "n")?
                .execute::<PrimitiveArray>(&mut execution)
                .unwrap();
            for &value in values.as_slice::<i64>() {
                assert_eq!(value, i64::try_from(delivered % rows).unwrap());
                delivered += 1;
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(delivered, 2 * rows);
    assert!(output.native_io_certificate.is_certified());
    let input = output.input.as_ref().unwrap();
    assert_eq!(input.parallel_range_tasks, 4);
    assert_eq!(input.columnar_row_groups_read, 10);
    assert_eq!(input.columnar_rows_decoded, delivered as u64);
    assert_eq!(prepared.snapshot().completed_executions, 1);
    drop(output);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn orc_ranges_keep_prefix_single_stripe_and_pressure_on_the_ordered_reader() {
    let fixture = striped();
    let path = &fixture.path;
    let prefix = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: scan(path, None),
        offset: STRIPE,
        count: STRIPE + 1,
    }));
    let output = prepare_lanes(path, prefix, 4, 64 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        output
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        0
    );
    assert_eq!(
        json_rows(&output),
        (STRIPE..=2 * STRIPE)
            .map(|n| json!({"n":n}))
            .collect::<Vec<_>>()
    );
    let single = prepare_lanes(path, scan(path, Some(equal("n", 0))), 4, 64 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        single
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        0
    );
    assert_eq!(json_rows(&single), vec![json!({"n":0})]);
    assert_work(&single, 1, STRIPE as u64);

    // Only the unselected payload is wide. Its wire stripe still counts
    // once per reader. The queue holds only the numeric projection.
    let rows = 4 * STRIPE;
    let batch = RecordBatch::try_from_iter([
        (
            "n",
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(rows).unwrap(),
            )) as arrow_array::ArrayRef,
        ),
        (
            "payload",
            Arc::new(StringArray::from_iter_values(
                (0..rows).map(|n| format!("{n:0512}")),
            )) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let wide = Fixture::striped(batch, true, STRIPE);
    let mut physical = None;
    for (limit, tasks, declined) in [(24 << 20, 4, 0), (8 << 20, 0, 1)] {
        let limited = prepare_lanes(&wide.path, scan(&wide.path, None), 4, limit);
        let before = limited.snapshot().memory.reserved_bytes;
        let mut delivered = 0;
        let result = limited
            .for_each_batch(&CancellationToken::default(), |batch, context| {
                let mut execution = context.native_session().create_execution_ctx();
                let values = crate::local_primitives::logical_field_from_native_array(&batch, "n")?
                    .execute::<PrimitiveArray>(&mut execution)
                    .unwrap();
                for &value in values.as_slice::<i64>() {
                    assert_eq!(value, i64::try_from(delivered).unwrap());
                    delivered += 1;
                }
                Ok(())
            })
            .unwrap();
        assert!(result.native_io_certificate.is_certified());
        let input = result.input.as_ref().unwrap();
        assert_eq!(delivered, rows);
        assert_eq!(input.parallel_range_tasks, tasks);
        assert_eq!(input.parallel_range_declined_sources, declined);
        assert_eq!(input.columnar_rows_decoded, rows as u64);
        assert!(input.columnar_data_read_bytes < 1024 * 1024);
        assert_eq!(
            *physical.get_or_insert(input.columnar_data_read_bytes),
            input.columnar_data_read_bytes
        );
        drop(result);
        let after = limited.snapshot().memory;
        assert_eq!(after.reserved_bytes, before);
        assert!(after.peak_reserved_bytes <= limit);
    }
}

#[test]
fn long_indivisible_ranges_share_exact_reductions_and_keep_the_source_read_once() {
    use super::super::super::aggregate_tests::{aggregate, measure};
    const UNIT: usize = 327_683;
    const ROWS: usize = 3 * UNIT + 131_101;
    let batch = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter((0..ROWS).map(|i| {
            (!i.is_multiple_of(13)).then_some(i64::try_from(i).unwrap() - 711)
        }))) as arrow_array::ArrayRef,
    )])
    .unwrap();
    // The fixture statistics writer accepts nonnegative bounds only.
    let fixture = Fixture::striped(batch, false, UNIT);
    let path = &fixture.path;
    let plan = || {
        aggregate(
            scan(path, None),
            &[],
            vec![
                measure("sum", Some("n"), "total"),
                measure("count", Some("n"), "hits"),
            ],
        )
    };
    let serial = prepare_lanes(path, plan(), 1, 256 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let baseline = serial.execution.input.as_ref().unwrap();
    for lanes in [3, 4, 6] {
        let prepared = prepare_lanes(path, plan(), lanes, 256 << 20);
        let initial = prepared.snapshot().memory.reserved_bytes;
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(prepared.collect_jsonl(&cancelled).is_err());
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), json_rows(&serial));
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(
            input.columnar_data_read_bytes,
            baseline.columnar_data_read_bytes
        );
        assert_eq!(
            input.columnar_data_read_requests,
            baseline.columnar_data_read_requests
        );
        assert_eq!(input.columnar_rows_decoded, ROWS as u64);
        assert_eq!(input.aggregate_batches_consumed, input.payload_batches);
        assert_eq!(input.source_workers, lanes.min(4) as u64);
        assert!((input.source_workers..=lanes as u64).contains(&input.operator_workers));
        assert_eq!(input.parallel_range_tasks, input.source_workers);
        assert_eq!(input.persistent_aggregate_states, input.source_workers);
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn reducing_long_stripes_keeps_one_cursor_and_state_per_unit() {
    use super::super::super::aggregate_tests::{aggregate, measure};
    const ROWS: usize = 2 * 131_073;
    let batch = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter_values(
            0..i64::try_from(ROWS).unwrap(),
        )) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let fixture = Fixture::striped(batch, true, ROWS / 2);
    let path = &fixture.path;
    let plan = || {
        aggregate(
            scan(path, None),
            &[],
            vec![measure("sum", Some("n"), "total")],
        )
    };
    let expected = vec![json!({"total": 34_360_131_585.0})];
    {
        let result = prepare_lanes(path, plan(), 4, 128 << 20)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert_work(&result, 0, 0);
    }
    fixture.tail_with_columns(Some(ROWS as u64), true, None);
    let serial = prepare_lanes(path, plan(), 1, 128 << 20)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_work(&serial, 2, ROWS as u64);
    assert_eq!(json_rows(&serial), expected);
    let baseline = serial.execution.input.as_ref().unwrap();
    let prepared = prepare_lanes(path, plan(), 4, 128 << 20);
    let initial = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.parallel_range_tasks, 2);
        assert_eq!(input.persistent_aggregate_states, 2);
        assert_eq!((input.source_workers, input.operator_workers), (2, 2));
        assert_eq!(
            input.columnar_data_read_bytes,
            baseline.columnar_data_read_bytes
        );
        assert_eq!(
            input.columnar_data_read_requests,
            baseline.columnar_data_read_requests
        );
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}
