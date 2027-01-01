//! Track A unit and integration tests for bounded multi-row-group Parquet
//! concurrency (A1) and contiguous-range persistent Aggregate merge (A2).

use super::*;
use crate::query_primitive::VortexSimpleAggregateMeasure;
use crate::relational_query::{
    VortexRelationalAggregate, VortexRelationalFilter, VortexRelationalJoin,
    VortexRelationalJoinColumn, VortexRelationalJoinKey, VortexRelationalJoinKind,
    VortexRelationalLimit, VortexRelationalPlan, VortexRelationalSide,
};
use arrow_array::{Float64Array, Int64Array, StringArray};
use arrow_schema::{DataType, Field, Schema};
use serde_json::Value;
use shardloom_core::native_io_decisions::NativeIoCapability;
use shardloom_core::{
    ComparisonOp, ExecutionResourceOrigin, ExecutionResources, ExprId, Expression, ExpressionKind,
    ScalarValue,
};

#[path = "local_primitive_relational_source_demand_group_range_tests.rs"]
mod group_range_tests;

#[path = "local_primitive_relational_source_demand_mixed_group_tests.rs"]
mod mixed_group_tests;

#[path = "local_primitive_relational_source_demand_prefill_tests.rs"]
mod prefilled_ranges;

pub(super) fn with_parallelism(
    max_parallelism: usize,
    memory_bytes: u64,
) -> VortexLocalPrimitiveExecutionPolicy {
    VortexLocalPrimitiveExecutionPolicy::from_resources(
        ExecutionResources::from_bytes(
            memory_bytes,
            max_parallelism,
            ExecutionResourceOrigin::ExecutionCall,
        )
        .unwrap(),
    )
    .unwrap()
}

fn prepare_with_policy(
    fixture: &ParquetFixture,
    execution_policy: VortexLocalPrimitiveExecutionPolicy,
    plan: &VortexRelationalPlan,
) -> PreparedVortexRelational {
    fixture.prepare_with_policy(plan, execution_policy)
}

fn measure(function: &str, column: Option<&str>, alias: &str) -> VortexSimpleAggregateMeasure {
    VortexSimpleAggregateMeasure::new(
        function,
        column.map(|name| ColumnRef::new(name).unwrap()),
        alias.into(),
    )
}

fn aggregate(
    input: VortexRelationalPlan,
    group_by: &[&str],
    measures: Vec<VortexSimpleAggregateMeasure>,
) -> VortexRelationalPlan {
    VortexRelationalPlan::Aggregate(Box::new(VortexRelationalAggregate {
        input,
        group_by: group_by
            .iter()
            .map(|name| ColumnRef::new(*name).unwrap())
            .collect(),
        grouping_sets: None,
        measures,
    }))
}

#[allow(clippy::cast_possible_wrap, clippy::cast_precision_loss)]
fn rich_batch(rows: usize) -> RecordBatch {
    let g_int = Int64Array::from_iter_values(
        (0..rows).map(|i| (((i * 7) + (i / 8_192) * 3) % 17) as i64 - 4),
    );
    let g_str = StringArray::from_iter_values(
        (0..rows).map(|i| format!("grp-{:02}", ((i * 5) + (i / 8_192)) % 19)),
    );
    let n =
        Int64Array::from_iter((0..rows).map(|i| (i % 11 != 0).then_some(((i as i64) % 97) - 31)));
    let label = StringArray::from_iter(
        (0..rows).map(|i| (i % 7 != 0).then(|| format!("val-{:03}", (i * 3) % 101))),
    );
    let f = Float64Array::from_iter_values((0..rows).map(|i| {
        if i == 0 || i == 100 {
            -0.0_f64
        } else if i == 9_000 || i == 17_000 {
            0.0_f64
        } else {
            ((i % 251) as f64) * 0.25 - 12.5
        }
    }));
    let flag = Int64Array::from_iter_values((0..rows).map(|i| i64::from(i % 2 == 0)));
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("g_int", DataType::Int64, false),
            Field::new("g_str", DataType::Utf8, false),
            Field::new("n", DataType::Int64, true),
            Field::new("label", DataType::Utf8, true),
            Field::new("f", DataType::Float64, false),
            Field::new("flag", DataType::Int64, false),
        ])),
        vec![
            Arc::new(g_int),
            Arc::new(g_str),
            Arc::new(n),
            Arc::new(label),
            Arc::new(f),
            Arc::new(flag),
        ],
    )
    .unwrap()
}

#[allow(clippy::cast_possible_wrap)]
fn wide_payload_batch(rows: usize) -> RecordBatch {
    let payload_unit = "x".repeat(512);
    let k = Int64Array::from_iter_values((0..rows).map(|i| i as i64));
    let wide = StringArray::from_iter_values((0..rows).map(|_| payload_unit.as_str()));
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("wide", DataType::Utf8, false),
        ])),
        vec![Arc::new(k), Arc::new(wide)],
    )
    .unwrap()
}

fn sort_keyed_rows(rows: &mut [Value], keys: &[&str]) {
    rows.sort_by(|left, right| {
        for key in keys {
            let ord = left[*key].to_string().cmp(&right[*key].to_string());
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
}

#[test]
fn a1_parquet_parallel_range_delivery_preserves_order_and_single_worker_progress() {
    let fixture =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 8_192);
    let plan = project(
        fixture.scan(&["g_int", "n", "label"], None),
        &[("g_int", "g_int"), ("n", "n"), ("label", "label")],
    );

    let serial = prepare_with_policy(&fixture, with_parallelism(1, 64 << 20), &plan)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let parallel_prepared = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &plan);
    let parallel = parallel_prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();

    assert_eq!(json_rows(&parallel), json_rows(&serial));
    let ser_input = serial.execution.input.as_ref().unwrap();
    let par_input = parallel.execution.input.as_ref().unwrap();
    assert_eq!(ser_input.parallel_range_tasks, 0);
    assert_eq!(par_input.parallel_range_tasks, 4);
    assert_eq!(par_input.persistent_aggregate_states, 0);
    assert_eq!(par_input.columnar_rows_decoded, 32_768);
    assert!(par_input.columnar_selected_chunk_bytes_read > 0);

    // Must still make full progress without deadlock when active worker limit is throttled to 1.
    let throttled_prepared = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &plan);
    let throttled = {
        let pool = throttled_prepared
            .session
            .shared_compute_pool(4)
            .unwrap()
            .unwrap();
        let _one_worker = pool.scope_active_worker_limit(1);
        throttled_prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap()
    };
    assert_eq!(json_rows(&throttled), json_rows(&serial));
    assert_eq!(
        throttled
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        4
    );
}

fn confirm_full_handoffs(
    attempts: &std::sync::mpsc::Receiver<usize>,
    depth: usize,
    workers: usize,
) {
    // Hold the first batch. Each worker can finish exactly
    // 'depth' further sends before it needs another receive.
    let mut counts = vec![0; workers];
    for _ in 0..=workers * (depth + 1) {
        let index = attempts
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("source workers failed to reach bounded delivery");
        counts[index] += 1;
    }
    assert_eq!(counts[0], depth + 2);
    assert!(counts[1..].iter().all(|&count| count == depth + 1));
}

fn uneven_delivery_batch(rows: usize, dense: usize) -> RecordBatch {
    // The leading range carries a dense payload, the rest only sparse values.
    // Every range has enough real deliveries to fill its bounded queue.
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("payload", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(
                0..i64::try_from(rows).unwrap(),
            )),
            Arc::new(Int64Array::from_iter((0..rows).map(|i| {
                (i < dense || i.is_multiple_of(257)).then_some(i64::try_from(i).unwrap())
            }))),
        ],
    )
    .unwrap()
}

fn check_delivery_batch(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    seen: &mut usize,
    dense: usize,
) -> Result<()> {
    let mut execution = context.native_session().create_execution_ctx();
    let mut column = |name| -> Result<PrimitiveArray> {
        Ok(
            crate::local_primitives::logical_field_from_native_array(array, name)?
                .execute::<PrimitiveArray>(&mut execution)
                .unwrap(),
        )
    };
    let ids = column("id")?;
    let payload = column("payload")?;
    let valid = payload
        .validity()
        .unwrap()
        .execute_mask(array.len(), &mut execution)
        .unwrap();
    assert_eq!(ids.len(), array.len());
    assert_eq!(payload.len(), array.len());
    for (offset, &id) in ids.as_slice::<i64>().iter().enumerate() {
        assert_eq!(id, i64::try_from(*seen).unwrap());
        let present = *seen < dense || (*seen).is_multiple_of(257);
        assert_eq!(valid.value(offset), present);
        if present {
            assert_eq!(payload.as_slice::<i64>()[offset], id);
        }
        *seen += 1;
    }
    Ok(())
}

#[test]
fn a1_live_delivery_holds_full_ranges_until_ordered_acceptance_or_cancellation() {
    const GROUP: usize = 8_192;
    const ROWS: usize = 24 * GROUP;
    let data = uneven_delivery_batch(ROWS, GROUP * 4);
    let fixture = ParquetFixture::with_batch_rows(data, EnabledStatistics::Chunk, GROUP);
    let plan = project(
        fixture.scan(&["id", "payload"], None),
        &[("id", "id"), ("payload", "payload")],
    );
    let prepared = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &plan);
    let memory = prepared.session.shared_memory_pool();
    let Some(pool) = prepared.session.shared_compute_pool(4).unwrap() else {
        // A single available CPU cannot exercise a blocked worker.
        let mut seen = 0;
        let serial = prepared
            .for_each_batch(&CancellationToken::default(), |batch, ctx| {
                check_delivery_batch(&batch, ctx, &mut seen, GROUP * 4)
            })
            .unwrap();
        assert_eq!(seen, ROWS);
        assert_eq!(serial.input.unwrap().parallel_range_tasks, 0);
        return;
    };
    let limit = pool.scope_active_worker_limit(2);
    let workers = pool.active_worker_limit();
    assert_eq!(workers, pool.worker_count().min(2));

    for cancel in [true, false] {
        let baseline = memory.snapshot().reserved_bytes;
        let token = CancellationToken::default();
        let mut seen = 0;
        let result = ranges::observe_handoffs(|attempts, depth| {
            prepared.for_each_batch(&token, |array, context| {
                if seen == 0 {
                    confirm_full_handoffs(&attempts, depth, workers);
                    let live = pool.snapshot();
                    assert_eq!(live.active_workers, workers);
                    assert_eq!(live.queued_jobs, 1);
                    assert!(live.queued_bytes > 0);
                    assert!(memory.snapshot().reserved_bytes > baseline + live.queued_bytes);
                    if cancel {
                        token.cancel();
                        seen += array.len();
                        return Ok(());
                    }
                }
                assert!(!cancel, "a second batch escaped cancellation");
                check_delivery_batch(&array, context, &mut seen, GROUP * 4)
            })
        });
        if cancel {
            let error = result.map(|_| ()).unwrap_err();
            assert!(error.to_string().contains("cancel"), "{error}");
            assert!((1..ROWS).contains(&seen));
        } else {
            let input = result.unwrap().input.unwrap();
            assert_eq!(
                input.parallel_range_tasks,
                2 * u64::try_from(workers + 1).unwrap()
            );
            assert_eq!(input.columnar_rows_decoded, ROWS as u64);
            assert_eq!(seen, ROWS);
        }
        assert_eq!(pool.snapshot().queued_jobs, 0);
        assert_eq!(pool.snapshot().queued_bytes, 0);
    }
    drop(limit);
    drop(prepared);
    let closed = Arc::into_inner(pool)
        .expect("range worker retained the pool")
        .close_and_snapshot();
    assert_eq!(closed.peak_active_workers, workers);
    assert_eq!(
        (
            closed.active_workers,
            closed.queued_jobs,
            closed.queued_bytes
        ),
        (0, 0, 0)
    );
    memory.reclaim_optional_memory();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn a1_parquet_cancellation_consumer_error_and_tight_headroom_behave_cleanly() {
    let fixture =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 8_192);
    let plan = fixture.scan(&["g_int", "n"], None);

    // Consumer error on first batch cleanly aborts bounded sync_channel(2) and drains workers.
    let err_prepared = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &plan);
    let err_memory = err_prepared.session.shared_memory_pool();
    let err = err_prepared
        .for_each_batch(&CancellationToken::default(), |_batch, _ctx| {
            Err(shardloom_core::ShardLoomError::InvalidOperation(
                "stop after first batch".into(),
            ))
        })
        .map(|_| ())
        .unwrap_err();
    assert!(err.to_string().contains("stop after first batch"), "{err}");
    drop(err_prepared);
    err_memory.reclaim_optional_memory();
    assert_eq!(err_memory.snapshot().reserved_bytes, 0);

    // Mid-stream cancellation cleanly cancels workers and frees every reservation.
    let cancel_prepared = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &plan);
    let cancel_memory = cancel_prepared.session.shared_memory_pool();
    let token = CancellationToken::default();
    let mut batches = 0usize;
    let cancel_err = cancel_prepared
        .for_each_batch(&token, |_batch, _ctx| {
            batches += 1;
            if batches == 1 {
                token.cancel();
            }
            Ok(())
        })
        .map(|_| ())
        .unwrap_err();
    assert!(
        cancel_err.to_string().contains("cancel"),
        "expected cancellation error, got {cancel_err}"
    );
    drop(cancel_prepared);
    cancel_memory.reclaim_optional_memory();
    assert_eq!(cancel_memory.snapshot().reserved_bytes, 0);

    // Tight headroom fallback: 4 RGs of ~4.1 MiB non-dictionary PLAIN payloads under a 24 MiB
    // budget fits serial streaming decode cleanly while available / (4 * rg_estimate) == 1 < 2
    // declines A1 (`for_each_batch` avoids buffering all 16 MiB of strings as JSON).
    let wide_fixture = ParquetFixture::with_properties(
        wide_payload_batch(32_768),
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(8_192))
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build(),
    );
    let tight_plan = wide_fixture.scan(&["k", "wide"], None);
    let mut tight_rows = 0usize;
    let tight = prepare_with_policy(&wide_fixture, with_parallelism(4, 24 << 20), &tight_plan)
        .for_each_batch(&CancellationToken::default(), |batch, _ctx| {
            tight_rows += batch.len();
            Ok(())
        })
        .unwrap();
    let tight_input = tight.input.as_ref().unwrap();
    assert_eq!(tight_rows, 32_768);
    assert_eq!(tight_input.parallel_range_tasks, 0);
    assert_eq!(tight_input.parallel_range_declined_sources, 1);
    assert_eq!(tight_input.columnar_rows_decoded, 32_768);
}

#[test]
fn a1_parquet_declines_small_or_limited_reads() {
    // 1. Single row group (32,768 rows in 1 RG) -> declines A1.
    let single_rg =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 32_768);
    let single_res = prepare_with_policy(
        &single_rg,
        with_parallelism(4, 64 << 20),
        &single_rg.scan(&["g_int", "n"], None),
    )
    .collect_jsonl(&CancellationToken::default())
    .unwrap();
    assert_eq!(
        single_res
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        0
    );

    // 2. Small input (< 16,384 rows across 4 row groups) -> declines A1.
    let small_multi =
        ParquetFixture::with_batch_rows(rich_batch(8_192), EnabledStatistics::Chunk, 2_048);
    let small_res = prepare_with_policy(
        &small_multi,
        with_parallelism(4, 64 << 20),
        &small_multi.scan(&["g_int", "n"], None),
    )
    .collect_jsonl(&CancellationToken::default())
    .unwrap();
    assert_eq!(
        small_res
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        0
    );

    // 3. Multi-row-group >= 16,384 rows with LIMIT (max_rows().is_some()) -> declines A1.
    let multi =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 8_192);
    let limited = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: multi.scan(&["g_int", "n"], None),
        offset: 0,
        count: 100,
    }));
    let limited_res = prepare_with_policy(&multi, with_parallelism(4, 64 << 20), &limited)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        limited_res
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_tasks,
        0
    );
}

#[test]
fn a1_parquet_records_shared_self_join_before_the_result_limit() {
    let multi =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 8_192);
    // A downstream result limit leaves both self-join inputs complete.
    // Read the source ranges once, then replay in order for the other side.
    let self_join = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: multi.scan(&["g_int", "n"], None),
        right: multi.scan(&["g_int", "n"], None),
        kind: VortexRelationalJoinKind::Inner,
        keys: vec![VortexRelationalJoinKey {
            left: ColumnRef::new("g_int").unwrap(),
            right: ColumnRef::new("g_int").unwrap(),
        }],
        condition: None,
        columns: vec![
            VortexRelationalJoinColumn {
                side: VortexRelationalSide::Left,
                column: ColumnRef::new("g_int").unwrap(),
                output_column: "left_g".into(),
            },
            VortexRelationalJoinColumn {
                side: VortexRelationalSide::Right,
                column: ColumnRef::new("n").unwrap(),
                output_column: "right_n".into(),
            },
        ],
    }));
    let self_join_limited = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: self_join,
        offset: 0,
        count: 32,
    }));
    let self_join_res =
        prepare_with_policy(&multi, with_parallelism(4, 128 << 20), &self_join_limited)
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
    let serial = prepare_with_policy(&multi, with_parallelism(1, 128 << 20), &self_join_limited)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&self_join_res), json_rows(&serial));
    assert_eq!(json_rows(&self_join_res).len(), 32);
    let input = self_join_res.execution.input.as_ref().unwrap();
    assert_eq!(input.parallel_range_tasks, 4);
    for result in [&self_join_res, &serial] {
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.replay_rows_detached, 0);
        assert_eq!(report.join_build_rows_detached, 0);
    }
    assert_eq!(input.columnar_rows_decoded, 32_768);
    assert_eq!(
        (input.replay_sources, input.replay_passes, input.replay_rows),
        (1, 1, 32_768)
    );
}

#[test]
fn completed_batch_ranges_reduce_each_consumers_own_selection_without_reading_again() {
    use crate::relational_query::VortexRelationalSet;
    const ROWS: usize = 32_771;
    let fixture = ParquetFixture::with_batch_rows(rich_batch(ROWS), EnabledStatistics::Chunk, 4096);
    let partition = |flag| {
        aggregate(
            fixture.scan(&["g_int", "n", "flag"], Some(equal("flag", flag))),
            &["g_int"],
            vec![
                measure("count", Some("n"), "cnt"),
                measure("sum", Some("n"), "sum"),
            ],
        )
    };
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: partition(0),
        right: partition(1),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let prepare = |lanes| prepare_with_policy(&fixture, with_parallelism(lanes, 128 << 20), &plan);
    let serial = prepare(1)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let expected = json_rows(&serial);
    assert_eq!(expected.len(), 34);
    assert_ne!(&expected[..17], &expected[17..]);
    let prepared = prepare(4);
    let initial = prepared.snapshot().reserved_without_source_segment_cache();
    let pool = prepared.session.shared_compute_pool(4).unwrap().unwrap();
    for throttled in [false, true] {
        let _limit = throttled.then(|| pool.scope_active_worker_limit(1));
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert!(result.execution.native_io_certificate.is_certified());
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.rows, ROWS as u64);
        assert_eq!(
            (
                report.replay_sources,
                report.replay_passes,
                report.replay_rows
            ),
            (1, 1, ROWS as u64)
        );
        assert_eq!(report.operator_workers, if throttled { 2 } else { 4 });
        // Each branch reduces on the workers. The raw input remains
        // complete even when the first predicate removes half the rows.
        assert_eq!(
            report.persistent_aggregate_states,
            2 * report.operator_workers
        );
        assert_eq!(report.aggregate_final_groups, 34);
        assert_eq!(report.parallel_range_tasks, report.operator_workers);
        assert_eq!(
            report.columnar_rows_decoded,
            if throttled { 0 } else { ROWS as u64 }
        );
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn record_then_reduce_rejects_an_unreadable_tail_even_for_an_empty_first_selection() {
    use crate::relational_query::VortexRelationalSet;
    let fixture =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 4096);
    fixture.corrupt_chunk(7, 2);
    let total = |flag| {
        aggregate(
            fixture.scan(&["n", "flag"], Some(equal("flag", flag))),
            &[],
            vec![measure("sum", Some("n"), "total")],
        )
    };
    let plan = VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
        left: total(2),
        right: total(1),
        kind: VortexRelationalSetKind::UnionAll,
    }));
    let prepared = prepare_with_policy(&fixture, with_parallelism(4, 128 << 20), &plan);
    let initial = prepared.snapshot().reserved_without_source_segment_cache();
    let pool = prepared.session.shared_compute_pool(4).unwrap().unwrap();
    for _ in 0..2 {
        let mut calls = 0;
        let result = prepared.for_each_batch(&CancellationToken::default(), |_, _| {
            calls += 1;
            Ok(())
        });
        assert!(result.is_err());
        assert_eq!(calls, 0);
        assert_eq!(prepared.snapshot().completed_executions, 0);
        assert_eq!(pool.snapshot().queued_jobs, 0);
        assert_eq!(pool.snapshot().queued_bytes, 0);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            initial
        );
    }
}

#[test]
fn resident_replay_probe_cancellation_drains_workers_and_releases_the_directory() {
    let rows = 32_771;
    let input = rich_batch(rows);
    let fixture = ParquetFixture::with_batch_rows(input, EnabledStatistics::Chunk, 4096);
    let key = || ColumnRef::new("g_int").unwrap();
    let plan = VortexRelationalPlan::Join(Box::new(VortexRelationalJoin {
        left: fixture.scan(&["g_int", "n", "flag"], Some(equal("flag", 1))),
        right: fixture.scan(&["g_int", "n", "flag"], Some(equal("flag", 0))),
        kind: VortexRelationalJoinKind::LeftSemi,
        keys: vec![VortexRelationalJoinKey {
            left: key(),
            right: key(),
        }],
        condition: None,
        columns: vec![VortexRelationalJoinColumn {
            side: VortexRelationalSide::Left,
            column: ColumnRef::new("n").unwrap(),
            output_column: "selected".into(),
        }],
    }));
    let prepared = prepare_with_policy(&fixture, with_parallelism(4, 128 << 20), &plan);
    let pool = prepared.session.shared_compute_pool(4).unwrap().unwrap();
    let memory = prepared.session.shared_memory_pool();
    let cancel = CancellationToken::default();
    let mut calls = 0;
    let stopped = prepared.for_each_batch(&cancel, |_, _| {
        calls += 1;
        cancel.cancel();
        Ok(())
    });
    assert!(
        stopped
            .err()
            .is_some_and(|e| e.to_string().contains("cancel"))
    );
    assert_eq!(calls, 1);
    assert_eq!(pool.snapshot().queued_jobs, 0);
    assert_eq!(pool.snapshot().queued_bytes, 0);
    let fresh = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let received = json_rows(&fresh);
    assert_eq!(received.len(), rows.div_ceil(2));
    for (i, row) in received.iter().enumerate() {
        let n = 2 * i;
        let value = (!n.is_multiple_of(11)).then(|| i64::try_from(n % 97).unwrap() - 31);
        assert_eq!(row, &serde_json::json!({"selected":value}));
    }
    let report = fresh.execution.input.as_ref().unwrap();
    assert_eq!(
        (report.rows, report.replay_rows),
        (rows as u64, rows as u64)
    );
    assert_eq!(report.operator_workers, 4);
    assert!(fresh.execution.native_io_certificate.is_certified());
    drop(fresh);
    drop(prepared);
    drop(pool);
    memory.reclaim_optional_memory();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_group_bounds_reduce_real_parquet_partials_before_range_merge() {
    use crate::relational_query::{VortexRelationalOrderKey, VortexRelationalSort};
    let rows = 262_144_i64;
    // Each pair occurs in every range, with both positive and negative
    // contributions. The schema permits NULL even though the keys are present.
    let key = |i: i64| (i * 32_771) % 65_536;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("g", DataType::Int64, true),
            Field::new("h", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values((0..rows).map(|i| key(i) / 64))),
            Arc::new(Int64Array::from_iter_values((0..rows).map(|i| key(i) % 64))),
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| key(i) + i / 65_536 - 500),
            )),
        ],
    )
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, 16_384);
    let input = aggregate(
        fixture.scan(&[], None),
        &["g", "h"],
        vec![measure("sum", Some("v"), "total")],
    );
    let keys = ["g", "h"]
        .map(|name| VortexRelationalOrderKey {
            column: ColumnRef::new(name).unwrap(),
            descending: false,
            nulls: None,
        })
        .to_vec();
    let plan = VortexRelationalPlan::Limit(Box::new(VortexRelationalLimit {
        input: VortexRelationalPlan::Sort(Box::new(VortexRelationalSort { input, keys })),
        offset: 11,
        count: 1_000,
    }));
    let expected = (11..1_011)
        .map(|i| {
            serde_json::json!({
                "g": i / 64, "h": i % 64, "total": f64::from((i - 500) * 4 + 6)
            })
        })
        .collect::<Vec<_>>();
    for lanes in [1, 4] {
        let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 128 << 20), &plan);
        let before = prepared.snapshot().reserved_without_source_segment_cache();
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        assert!(result.execution.native_io_certificate.is_certified());
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.rows, rows.cast_unsigned());
        assert_eq!(report.ordering_prefix_rows_validated, 1_011);
        if lanes == 4 {
            assert_eq!(report.persistent_aggregate_states, 4);
            assert!(
                report.aggregate_partial_groups_emitted < rows.cast_unsigned() / 2,
                "{report:?}"
            );
            assert!((1_011..65_536).contains(&report.aggregate_final_groups));
        }
        drop(result);
        assert_eq!(
            prepared.snapshot().reserved_without_source_segment_cache(),
            before
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn a2_parquet_grouped_scalar_pipeline_and_distinct_match_serial_and_populate_counters() {
    let fixture =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 8_192);

    // 1. Grouped aggregate with int + utf8 keys and Count/Sum/Avg/Min/Max across int, utf8, float.
    let grouped = aggregate(
        fixture.scan(&[], None),
        &["g_int", "g_str"],
        vec![
            measure("count", None, "cnt"),
            measure("count", Some("n"), "cnt_n"),
            measure("sum", Some("n"), "sum_n"),
            measure("avg", Some("n"), "avg_n"),
            measure("min", Some("n"), "min_n"),
            measure("max", Some("n"), "max_n"),
            measure("min", Some("label"), "min_l"),
            measure("max", Some("label"), "max_l"),
            measure("min", Some("f"), "min_f"),
            measure("max", Some("f"), "max_f"),
        ],
    );
    let ser_grouped = prepare_with_policy(&fixture, with_parallelism(1, 64 << 20), &grouped)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let par_grouped = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &grouped)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&par_grouped), json_rows(&ser_grouped));
    let par_in = par_grouped.execution.input.as_ref().unwrap();
    assert_eq!(par_in.parallel_range_tasks, 4);
    assert_eq!(par_in.persistent_aggregate_states, 4);
    assert!(par_in.columnar_selected_chunk_bytes_read > 0);
    assert!(
        par_grouped
            .execution
            .native_io_certificate
            .capability_decisions
            .get(NativeIoCapability::RepresentationRetention)
            .is_some()
    );

    // 2. Filter -> Project -> Aggregate pipeline.
    let filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: fixture.scan(&[], None),
        predicate: Expression::new(
            ExprId::new("flag_eq").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("flag")),
                op: ComparisonOp::Eq,
                right: Box::new(Expression::literal(
                    ExprId::new("one").unwrap(),
                    ScalarValue::Int64(1),
                )),
            },
        ),
    }));
    let projected = project(filtered, &[("g_int", "k"), ("n", "v")]);
    let pipe_agg = aggregate(
        projected,
        &["k"],
        vec![
            measure("count", None, "cnt"),
            measure("sum", Some("v"), "sum_v"),
            measure("min", Some("v"), "min_v"),
            measure("max", Some("v"), "max_v"),
        ],
    );
    let ser_pipe = prepare_with_policy(&fixture, with_parallelism(1, 64 << 20), &pipe_agg)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let par_pipe = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &pipe_agg)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&par_pipe), json_rows(&ser_pipe));
    assert_eq!(
        par_pipe
            .execution
            .input
            .as_ref()
            .unwrap()
            .persistent_aggregate_states,
        4
    );

    // 3. Ungrouped scalar over filter (metadata-count declines filtered scans, so A2 runs).
    let scalar_filtered = VortexRelationalPlan::Filter(Box::new(VortexRelationalFilter {
        input: fixture.scan(&[], None),
        predicate: Expression::new(
            ExprId::new("flag_eq_scalar").unwrap(),
            ExpressionKind::Compare {
                left: Box::new(column("flag")),
                op: ComparisonOp::Eq,
                right: Box::new(Expression::literal(
                    ExprId::new("one_scalar").unwrap(),
                    ScalarValue::Int64(1),
                )),
            },
        ),
    }));
    let scalar_agg = aggregate(
        scalar_filtered,
        &[],
        vec![
            measure("count", None, "cnt"),
            measure("sum", Some("n"), "sum_n"),
            measure("avg", Some("n"), "avg_n"),
            measure("min", Some("n"), "min_n"),
            measure("max", Some("n"), "max_n"),
        ],
    );
    let ser_scalar = prepare_with_policy(&fixture, with_parallelism(1, 64 << 20), &scalar_agg)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let par_scalar = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &scalar_agg)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&par_scalar), json_rows(&ser_scalar));
    assert_eq!(
        par_scalar
            .execution
            .input
            .as_ref()
            .unwrap()
            .persistent_aggregate_states,
        4
    );

    // 4. 0-measure GROUP BY DISTINCT preserves exact first-seen group order as serial.
    let distinct_only = aggregate(fixture.scan(&[], None), &["g_str"], vec![]);
    let ser_dist = prepare_with_policy(&fixture, with_parallelism(1, 64 << 20), &distinct_only)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let par_dist = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &distinct_only)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(json_rows(&par_dist), json_rows(&ser_dist));
    assert_eq!(
        par_dist
            .execution
            .input
            .as_ref()
            .unwrap()
            .persistent_aggregate_states,
        4
    );
    let mut sorted_ser = json_rows(&ser_grouped);
    let mut sorted_par = json_rows(&par_grouped);
    sort_keyed_rows(&mut sorted_ser, &["g_int", "g_str"]);
    sort_keyed_rows(&mut sorted_par, &["g_int", "g_str"]);
    assert_eq!(sorted_par, sorted_ser);
}

#[test]
fn a2_declines_float_sum_and_avg_while_retaining_a1_parallel_decode() {
    let fixture =
        ParquetFixture::with_batch_rows(rich_batch(32_768), EnabledStatistics::Chunk, 8_192);
    let float_agg = aggregate(
        fixture.scan(&[], None),
        &["g_int"],
        vec![
            measure("count", None, "cnt"),
            measure("sum", Some("f"), "sum_f"),
            measure("avg", Some("f"), "avg_f"),
        ],
    );
    let serial = prepare_with_policy(&fixture, with_parallelism(1, 64 << 20), &float_agg)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    let parallel = prepare_with_policy(&fixture, with_parallelism(4, 64 << 20), &float_agg)
        .collect_jsonl(&CancellationToken::default())
        .unwrap();

    assert_eq!(json_rows(&parallel), json_rows(&serial));
    let input = parallel.execution.input.as_ref().unwrap();
    assert_eq!(input.persistent_aggregate_states, 0);
    assert_eq!(input.parallel_range_tasks, 4);
}

#[test]
fn one_cursor_reduces_independent_batches_and_declines_order_sensitive_sums() {
    let rows = 98_327;
    let fixture = ParquetFixture::with_batch_rows(rich_batch(rows), EnabledStatistics::Chunk, rows);
    for (name, exact) in [("n", true), ("f", false)] {
        let projected = project(fixture.scan(&[], None), &[("g_int", "k"), (name, "v")]);
        let plan = aggregate(
            projected,
            &["k"],
            vec![
                measure("count", None, "rows"),
                measure("count", Some("v"), "valid"),
                measure("sum", Some("v"), "total"),
            ],
        );
        let run = |lanes| {
            let p = prepare_with_policy(&fixture, with_parallelism(lanes, 128 << 20), &plan);
            p.collect_jsonl(&CancellationToken::default()).unwrap()
        };
        let (serial, delivered) =
            ranges::observe_handoffs(|attempts, _| (run(1), attempts.try_iter().count()));
        assert_eq!(delivered, 0);
        let (parallel, delivered) =
            ranges::observe_handoffs(|attempts, _| (run(4), attempts.try_iter().count()));
        assert_eq!(json_rows(&parallel), json_rows(&serial));
        let report = parallel.execution.input.as_ref().unwrap();
        if !exact {
            assert!(delivered > 1);
            assert_eq!(delivered as u64, report.payload_batches);
        }
        let baseline = serial.execution.input.as_ref().unwrap();
        assert_eq!(
            baseline.columnar_data_read_bytes,
            report.columnar_data_read_bytes
        );
        assert_eq!(
            baseline.columnar_data_read_requests,
            report.columnar_data_read_requests
        );
        assert_eq!(report.columnar_rows_decoded, rows as u64);
        assert_eq!(report.columnar_sources, 1);
        assert_eq!(report.parallel_range_tasks, 0);
        assert_eq!(report.parallel_range_workers, 0);
        assert_eq!(report.source_workers, 1);
        if exact {
            assert_eq!(report.operator_workers, 4);
            assert_eq!(report.payload_batches, 13);
            // Only three fixed-width owners per task fit this optional
            // allowance. Keep four operator lanes and the short last task.
            assert_eq!(report.persistent_aggregate_states, 5);
            assert_eq!(report.aggregate_batches_consumed, report.payload_batches);
        } else {
            assert_eq!(report.operator_workers, 1);
            assert_eq!(report.persistent_aggregate_states, 0);
        }
    }
}

#[test]
fn one_cursor_reuses_group_state_across_nullable_distinct_inputs_and_preserves_first_seen() {
    use std::collections::BTreeSet;
    let rows = 98_327;
    let fixture = ParquetFixture::with_batch_rows(rich_batch(rows), EnabledStatistics::Chunk, rows);
    let plan = aggregate(
        fixture.scan(&[], None),
        &["g_int"],
        vec![
            measure("count", None, "rows"),
            measure("count_distinct", Some("n"), "numbers"),
            measure("count_distinct", Some("label"), "labels"),
        ],
    );
    // Independent reference in source order. Both nullable domains repeat
    // across every full batch and between partials.
    let mut keys = vec![];
    let mut groups = std::collections::BTreeMap::new();
    for i in 0..rows {
        let k = i64::try_from(((i * 7) + (i / 8192) * 3) % 17).unwrap() - 4;
        let (count, numbers, labels) = groups.entry(k).or_insert_with(|| {
            keys.push(k);
            (0_u64, BTreeSet::new(), BTreeSet::new())
        });
        *count += 1;
        if !i.is_multiple_of(11) {
            numbers.insert(i % 97);
        }
        if !i.is_multiple_of(7) {
            labels.insert((i * 3) % 101);
        }
    }
    let expected: Vec<_> = keys.into_iter().map(|k| {
        let (count, numbers, labels) = &groups[&k];
        serde_json::json!({"g_int":k, "rows":count, "numbers":numbers.len(), "labels":labels.len()})
    }).collect();
    let mut reads = None;
    for lanes in [1, 2, 4] {
        let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 256 << 20), &plan);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        assert_eq!(json_rows(&result), expected);
        let input = result.execution.input.as_ref().unwrap();
        let read = (
            input.columnar_data_read_bytes,
            input.columnar_data_read_requests,
        );
        assert_eq!(*reads.get_or_insert(read), read);
        assert_eq!(input.columnar_rows_decoded, rows as u64);
        if lanes > 1 {
            assert_eq!(input.source_workers, 1);
            assert_eq!(input.operator_workers, lanes as u64);
            assert_eq!(input.aggregate_batches_consumed, 13);
            assert_eq!(input.persistent_aggregate_states, 4);
            assert_eq!(input.aggregate_partial_groups_merged, 51);
        }
        let memory = prepared.session.shared_memory_pool();
        drop((result, prepared));
        memory.reclaim_optional_memory();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn one_cursor_preserves_high_cardinality_sums_and_releases_all_partial_owners() {
    let rows = 13 * 8192 + 31;
    let groups = 16_411;
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| i64::try_from(i % groups).unwrap()),
            )) as arrow_array::ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|i| i64::try_from(i).unwrap() - 70_000),
            )) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let fixture = ParquetFixture::with_batch_rows(batch, EnabledStatistics::Chunk, rows);
    let plan = aggregate(
        fixture.scan(&[], None),
        &["k"],
        vec![
            measure("count", None, "rows"),
            measure("sum", Some("v"), "total"),
        ],
    );
    let expected: Vec<_> = (0..groups)
        .map(|k| {
            let positions = (k..rows).step_by(groups);
            let total: i64 = positions
                .clone()
                .map(|i| i64::try_from(i).unwrap() - 70_000)
                .sum();
            serde_json::json!({"k": k, "rows": positions.count(), "total": f64::from(i32::try_from(total).unwrap())})
        })
        .collect();
    for lanes in [1, 2, 4] {
        let prepared = prepare_with_policy(&fixture, with_parallelism(lanes, 256 << 20), &plan);
        let start = prepared.snapshot().memory.reserved_bytes;
        let cancelled = CancellationToken::default();
        cancelled.cancel();
        assert!(prepared.collect_jsonl(&cancelled).is_err());
        assert_eq!(prepared.snapshot().memory.reserved_bytes, start);
        let result = prepared
            .collect_jsonl(&CancellationToken::default())
            .unwrap();
        let actual = json_rows(&result);
        assert_eq!(actual.len(), expected.len());
        for (row, reference) in actual.iter().zip(&expected) {
            assert_eq!(row, reference);
        }
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(input.columnar_rows_decoded, rows as u64);
        if lanes > 1 {
            assert_eq!(input.source_workers, 1);
            assert_eq!(input.operator_workers, lanes as u64);
            assert_eq!(input.payload_batches, 14);
            assert_eq!(input.aggregate_batches_consumed, 14);
            assert_eq!(input.persistent_aggregate_states, 4);
            assert_eq!(input.aggregate_final_groups, groups as u64);
        }
        let memory = prepared.session.shared_memory_pool();
        drop((result, prepared));
        memory.reclaim_optional_memory();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
