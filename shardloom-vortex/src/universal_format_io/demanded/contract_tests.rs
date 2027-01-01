use super::*;
use crate::resident_session::ResidentVortexSession;
use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use shardloom_core::{
    ColumnRef, FloatPolicy,
    native_io_decisions::{
        NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
    },
};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::Budgeted};
use shardloom_plan::{ProjectionRequest, SourceDemand};
use std::{fs, path::PathBuf, sync::mpsc};
use vortex::array::VortexSessionExecute as _;

mod indexed_pages;
pub(super) mod materialization;
mod retained;

struct ParquetFixture {
    dir: PathBuf,
    path: PathBuf,
}

impl ParquetFixture {
    fn new(name: &str, rows: usize, group_rows: usize) -> Self {
        Self::with_keys(name, rows, group_rows, |i| i64::try_from(i).unwrap())
    }

    fn with_keys(name: &str, rows: usize, group_rows: usize, key: impl Fn(usize) -> i64) -> Self {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "shardloom-demanded-contract-{name}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("input.parquet");
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int64, false),
            Field::new("v", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values((0..rows).map(key))),
                Arc::new(StringArray::from_iter_values(
                    (0..rows).map(|i| format!("row-{i:06}-{}", "x".repeat(32))),
                )),
            ],
        )
        .unwrap();
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(group_rows))
            .build();
        let mut writer =
            ArrowWriter::try_new(fs::File::create(&path).unwrap(), schema, Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        Self { dir, path }
    }
}

impl Drop for ParquetFixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn worker_execution_scope_shares_policy_merges_delta_and_preserves_chrysalis_coverage() {
    let fixture = ParquetFixture::new("worker-scope", 2048, 512);
    let session = ResidentVortexSession::new_with_policies(
        64 << 20,
        2,
        FloatPolicy::Extended,
        shardloom_core::RecursionLimit::new(321).unwrap(),
    )
    .unwrap();
    let memory = session.shared_memory_pool();
    let parent_token = CancellationToken::default();

    session
        .with_native_execution_context(&parent_token, |ctx| {
            let worker_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let child_token = CancellationToken::from_shared_flag_with_parent(
                Arc::clone(&worker_flag),
                ctx.cancellation(),
            );
            let scope = session.worker_execution_scope(ctx, child_token)?;
            let pool = session
                .shared_compute_pool(2)?
                .expect("shared compute pool available");

            let source =
                LocalColumnarSource::admit(&fixture.path, "parquet", &memory, ctx.cancellation())?;
            let demand = SourceDemand {
                projection: ProjectionRequest::Columns(vec![
                    ColumnRef::new("k")?,
                    ColumnRef::new("v")?,
                ]),
                ..SourceDemand::default()
            };
            let prepared = source.prepare(&demand, &session, ctx.cancellation())?;

            let tasks = [(0..2), (2..4)]
                .into_iter()
                .map(|range| {
                    let s = scope.clone();
                    let p = Arc::clone(&prepared);
                    let sess = session.clone();
                    let lease = memory.reserve(4096)?;
                    pool.submit(
                        Budgeted::new(
                            move |_worker: &shardloom_exec::compute_pool::WorkerContext,
                                  _lease: &mut shardloom_exec::live_memory::MemoryLease| {
                                s.with_context(|wctx| {
                                    assert_eq!(wctx.float_policy(), FloatPolicy::Extended);
                                    assert_eq!(wctx.recursion_limit().get(), 321);
                                    wctx.record_capability_decision(
                                        NativeIoCapability::RegionExclusion,
                                        NativeIoDecisionOutcome::Executed,
                                        NativeIoDecisionReason::ExclusionProved,
                                        NativeIoObservedWork {
                                            regions: Some(2),
                                            excluded_regions: Some(0),
                                            ..NativeIoObservedWork::default()
                                        },
                                    )?;
                                    let mut reader =
                                        p.open_row_group_range(range, None, false, false, wctx)?;
                                    let mut rows = 0_u64;
                                    while let Some(batch) = reader.next_native(&sess, wctx)? {
                                        rows += batch.row_count() as u64;
                                    }
                                    let rpt = reader.report()?;
                                    #[cfg(feature = "native-plan-observation")]
                                    wctx.observe_physical(|work| {
                                        work.counts.partial_groups = rows;
                                    })?;
                                    Ok((rows, rpt))
                                })
                            },
                            lease,
                        ),
                        ctx.cancellation().clone(),
                    )
                })
                .collect::<Result<Vec<_>>>()?;

            let mut total_rows = 0_u64;
            for task in tasks {
                let done = task.join()?;
                let (((rows, _rpt), delta), _lease) = done.into_parts();
                total_rows += rows;
                ctx.merge_worker_delta(delta)?;
            }
            #[cfg(feature = "native-plan-observation")]
            ctx.observe_physical(|work| {
                assert_eq!(work.counts.workers_completed, 2);
                assert_eq!(work.counts.partial_groups, total_rows);
            })?;
            prepared.complete_region_selection(ctx)?;
            assert_eq!(total_rows, 2048);
            ctx.finish_opened_sources()?;
            // Complete the session operation so Chrysalis retains the 2-worker published regions.
            Ok(())
        })
        .unwrap();

    // Verify a subsequent reader reuses complete Chrysalis coverage without reading Parquet rows!
    session
        .with_native_execution_context(&parent_token, |ctx| {
            #[cfg(feature = "native-plan-observation")]
            ctx.observe_physical(|work| assert_eq!(work.counts.workers_completed, 0))?;
            let source =
                LocalColumnarSource::admit(&fixture.path, "parquet", &memory, ctx.cancellation())?;
            let demand = SourceDemand {
                projection: ProjectionRequest::Columns(vec![ColumnRef::new("k")?]),
                ..SourceDemand::default()
            };
            let prepared = source.prepare(&demand, &session, ctx.cancellation())?;
            let mut reader = prepared.open(ctx)?;
            let mut rows = 0_u64;
            while let Some(batch) = reader.next_native(&session, ctx)? {
                rows += batch.row_count() as u64;
            }
            let rpt = reader.report()?;
            assert_eq!(rows, 2048);
            assert_eq!(rpt.rows_decoded, 0);
            assert_eq!(rpt.native_coverage_field_rows, 2048);
            Ok(())
        })
        .unwrap();

    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[test]
fn fragmented_filter_storage_follows_source_rows_and_releases_before_reuse() {
    use shardloom_core::{ComparisonOp, StatValue};
    // Multiple adaptive key windows end inside a byte. A range per
    // survivor would need over a quarter of a MiB for this one group.
    const GROUP: usize = 32_771;
    let fixture =
        ParquetFixture::with_keys("alternating", GROUP, GROUP, |row| i64::from(row % 2 == 1));
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
            let prepared = source.prepare(
                &SourceDemand {
                    projection: ProjectionRequest::Columns(vec![ColumnRef::new("v")?]),
                    ..SourceDemand::default()
                },
                &session,
                &token,
            )?;
            let matches = PredicateExpr::Compare {
                column: ColumnRef::new("k")?,
                op: ComparisonOp::Eq,
                value: StatValue::Int64(1),
            };
            let group = prepared.row_groups[0];
            let file = prepared.source.parquet_file(group.file);
            let mut reader =
                prepared.open_row_group_range(0..1, Some(matches.clone()), false, true, ctx)?;
            reader.input = Some((
                group.file,
                ctx.local_source_reader(Arc::clone(file.identity), Arc::clone(&reader.metrics))?,
            ));
            let reserved = memory.snapshot().reserved_bytes;
            let selection = reader
                .admit_selection(parquet_decoder::ProjectedChunks, group, ctx)?
                .expect("infallible payload with a predicate-only key");
            let (_, _, staged) = selection.read_keys(&mut reader, &session, ctx)?;
            assert_eq!(staged.positions.count(), (GROUP / 2) as u64);
            let kept = memory.snapshot().reserved_bytes - reserved;
            // Bound the live group mask plus the small list of key windows.
            assert!(
                kept <= (GROUP.div_ceil(8) + 4096) as u64,
                "{kept} retained bytes for {GROUP} source rows"
            );
            drop(staged);
            assert_eq!(memory.snapshot().reserved_bytes, reserved);
            drop(reader);

            let mut reader =
                prepared.open_row_group_range(0..1, Some(matches), false, true, ctx)?;
            let mut next = 1;
            let mut exec = ctx.native_session().create_execution_ctx();
            while let Some(OwnedSourceBatch {
                source: batch,
                selection,
                ..
            }) = reader.next_native_batch(&session, ctx)?
            {
                let array = batch.batch_array(ctx)?;
                assert_eq!(selection.first_row(), next as u64);
                assert_eq!(
                    selection.positions(),
                    (next as u64..)
                        .step_by(2)
                        .take(array.len())
                        .collect::<Vec<_>>()
                );
                let values = crate::local_primitives::logical_field_from_native_array(array, "v")?;
                for row in 0..array.len() {
                    assert_eq!(
                        values
                            .execute_scalar(row, &mut exec)
                            .unwrap()
                            .as_utf8()
                            .value()
                            .unwrap()
                            .as_str(),
                        format!("row-{next:06}-{}", "x".repeat(32))
                    );
                    next += 2;
                }
            }
            assert_eq!(next, GROUP);
            let report = reader.report()?;
            assert_eq!(report.key_filter_rows_decoded, GROUP as u64);
            assert_eq!(report.payload_rows_decoded, (GROUP / 2) as u64);
            assert_eq!(report.selected_chunk_bytes_read, report.data_read_bytes);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[test]
fn early_filter_keeps_original_positions_and_reads_only_surviving_parquet_groups() {
    use shardloom_core::{ComparisonOp, StatValue};
    // The range at 8191..8194 crosses a key batch boundary. The middle
    // group has only negative keys and each retained group has one such row.
    const GROUP: usize = 8195;
    let fixture = ParquetFixture::with_keys("middle", GROUP * 3, GROUP, |i| {
        if i / GROUP == 1 || i % GROUP == 1 {
            -1
        } else {
            i64::try_from(i).unwrap()
        }
    });
    let expected = [2, 3, 4, 417, 8191, 8192, 8193, 16390, 16392, 16393, 24584];
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
            let prepared = source.prepare(
                &SourceDemand {
                    projection: ProjectionRequest::Columns(vec![
                        ColumnRef::new("k")?,
                        ColumnRef::new("v")?,
                    ]),
                    ..SourceDemand::default()
                },
                &session,
                &token,
            )?;
            let nonnegative = PredicateExpr::Compare {
                column: ColumnRef::new("k")?,
                op: ComparisonOp::GtEq,
                value: StatValue::Int64(0),
            };
            let members = PredicateExpr::InList {
                column: ColumnRef::new("k")?,
                values: std::iter::once(-1)
                    .chain(expected)
                    .map(StatValue::Int64)
                    .collect(),
                negated: false,
            };
            let mut reader = prepared.open_row_group_range_with_filters(
                0..3,
                Some((nonnegative, true)),
                Some(members),
                false,
                Arc::from([]),
                false,
                true,
                ctx,
            )?;
            let metrics = reader.metrics.clone();
            let observed = metrics.completed_ranges.get_or_init(Default::default);
            let mut positions = Vec::new();
            let mut keys = Vec::new();
            let mut exec = ctx.native_session().create_execution_ctx();
            while let Some(OwnedSourceBatch {
                source: batch,
                selection,
                filter_status: satisfaction,
            }) = reader.next_native_batch(&session, ctx)?
            {
                assert!(satisfaction.mandatory_predicate_satisfied);
                let array = batch.batch_array(ctx)?;
                let indices = selection.positions();
                assert_eq!(indices.len(), array.len());
                positions.extend(indices);
                let key = crate::local_primitives::logical_field_from_native_array(array, "k")?;
                let payload = crate::local_primitives::logical_field_from_native_array(array, "v")?;
                for i in 0..array.len() {
                    let k = key
                        .execute_scalar(i, &mut exec)
                        .unwrap()
                        .as_primitive()
                        .as_::<i64>()
                        .unwrap();
                    let v = payload.execute_scalar(i, &mut exec).unwrap();
                    assert_eq!(
                        v.as_utf8().value().unwrap().as_str(),
                        format!("row-{k:06}-{}", "x".repeat(32))
                    );
                    keys.push(k);
                }
            }
            assert_eq!(keys, expected);
            assert_eq!(positions, expected.map(|i| u64::try_from(i).unwrap()));
            check_pruned_reads(
                &prepared,
                &observed.lock().unwrap(),
                &reader.report()?,
                (GROUP * 2) as u64,
                expected.len() as u64,
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn check_pruned_reads(
    prepared: &PreparedColumnarSource,
    observed: &[(u64, u64)],
    report: &ColumnarReadReport,
    key_rows: u64,
    selected: u64,
) {
    let file = prepared.source.parquet_file(0);
    let metadata = file.metadata.metadata();
    let chunks = [0, 2]
        .map(|i| metadata.row_group(i))
        .into_iter()
        .flat_map(|group| {
            group
                .columns()
                .iter()
                .map(parquet::file::metadata::ColumnChunkMetaData::byte_range)
        })
        .collect::<Vec<_>>();
    assert_eq!(observed, chunks);
    assert_eq!(report.row_groups_pruned, 1);
    // Two groups require at least two key windows and one payload window each.
    assert!(report.adaptive_decode.completed_windows >= 6, "{report:?}");
    assert_eq!(
        report.adaptive_decode.maximum_units,
        batch_work::MAX_ROWS as u64
    );
    assert_eq!(report.key_filter_rows_decoded, key_rows);
    assert_eq!(report.key_filter_rows_selected, selected);
    assert_eq!(report.payload_rows_decoded, selected);
    assert_eq!(report.data_read_requests, chunks.len() as u64);
    assert_eq!(
        report.data_read_bytes,
        chunks.iter().map(|(_, n)| *n).sum::<u64>()
    );
}

#[cfg(debug_assertions)]
#[test]
fn staged_keys_used_only_by_runtime_filters_need_no_output_gather() {
    use crate::local_primitives::native_relational_observation;
    let fixture = ParquetFixture::new("predicate-only", 8195, 8195);
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
            let demand = SourceDemand {
                projection: ProjectionRequest::Columns(vec![ColumnRef::new("v")?]),
                ..SourceDemand::default()
            };
            let prepared = source.prepare(&demand, &session, &token)?;
            let rows = [1_i64, 32, 4096, 8191, 8194];
            let predicate = PredicateExpr::InList {
                column: ColumnRef::new("k")?,
                values: rows.map(shardloom_core::StatValue::Int64).to_vec(),
                negated: false,
            };
            let mut reader =
                prepared.open_row_group_range(0..1, Some(predicate), false, true, ctx)?;
            let work = native_relational_observation::Session::start();
            let mut seen = Vec::new();
            let mut exec = ctx.native_session().create_execution_ctx();
            while let Some(batch) = reader.next_native(&session, ctx)? {
                let array = batch.batch_array(ctx)?;
                assert_eq!(array.dtype().as_struct_fields().names().len(), 1);
                let values = crate::local_primitives::logical_field_from_native_array(array, "v")?;
                for i in 0..array.len() {
                    seen.push(
                        values
                            .execute_scalar(i, &mut exec)
                            .unwrap()
                            .as_utf8()
                            .value()
                            .unwrap()
                            .as_str()
                            .to_owned(),
                    );
                }
            }
            let work = work.finish();
            assert_eq!(
                seen,
                rows.map(|row| format!("row-{row:06}-{}", "x".repeat(32)))
            );
            let report = reader.report()?;
            assert_eq!(report.key_filter_rows_decoded, 8195);
            assert_eq!(report.payload_rows_decoded, 5);
            assert_eq!(work.take_index_bytes, 0);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn sparse_selection_preserves_chrysalis_integrity_and_zero_survivors() {
    // The second group's min/max spans both needles. Only evaluating its keys
    // can prove the payload unnecessary.
    const GROUP: usize = 4096;
    let fixture = ParquetFixture::with_keys("sparse-chrysalis", GROUP * 2, GROUP, |i| {
        if i < GROUP {
            i64::try_from(i).unwrap()
        } else if i.is_multiple_of(2) {
            0
        } else {
            5000
        }
    });
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token).unwrap();
    let demand = SourceDemand {
        projection: ProjectionRequest::Columns(vec![
            ColumnRef::new("k").unwrap(),
            ColumnRef::new("v").unwrap(),
        ]),
        ..SourceDemand::default()
    };
    let prepared = source.prepare(&demand, &session, &token).unwrap();
    let selected = [10_i64, 4095];
    session
        .with_native_execution_context(&token, |ctx| {
            let predicate = PredicateExpr::InList {
                column: ColumnRef::new("k")?,
                values: selected.map(shardloom_core::StatValue::Int64).to_vec(),
                negated: false,
            };
            let mut reader = prepared.open_with_filters(
                Some((predicate, true)),
                None,
                false,
                Arc::from([]),
                false,
                ctx,
            )?;
            let mut exec = ctx.native_session().create_execution_ctx();
            let mut keys = Vec::new();
            while let Some(OwnedSourceBatch {
                source: batch,
                selection,
                filter_status: satisfaction,
            }) = reader.next_native_batch(&session, ctx)?
            {
                assert!(satisfaction.mandatory_predicate_satisfied);
                let arr = batch.batch_array(ctx)?;
                let key = crate::local_primitives::logical_field_from_native_array(arr, "k")?;
                let indices = selection.positions();
                assert_eq!(indices.len(), arr.len());
                for (i, position) in indices.into_iter().enumerate() {
                    let k = key
                        .execute_scalar(i, &mut exec)
                        .unwrap()
                        .as_primitive()
                        .as_::<i64>()
                        .unwrap();
                    assert_eq!(position, u64::try_from(k).unwrap());
                    keys.push(k);
                }
            }
            assert_eq!(keys, selected);
            let report = reader.report()?;
            assert_eq!(report.key_filter_rows_decoded, 8192);
            assert_eq!(report.key_filter_rows_selected, 2);
            assert_eq!(report.payload_rows_decoded, 2);
            assert_eq!(report.payload_columns_skipped_row_groups, 1);
            assert_eq!(report.row_groups_read, 2);
            assert_eq!(report.native_coverage_field_rows, 0);
            assert_eq!(report.native_coverage_retained_bytes, 0);
            assert!(report.adaptive_decode.completed_windows >= 3);
            Ok(())
        })
        .unwrap();
    // A filtered read cannot publish a complete fragment. Only a subsequent
    // complete read can certify this generation for another operation.
    for expected_decode in [8192, 0] {
        session
            .with_native_execution_context(&token, |ctx| {
                let mut reader = prepared.open(ctx)?;
                let mut count = 0;
                while let Some(batch) = reader.next_native(&session, ctx)? {
                    count += batch.row_count();
                }
                let rpt = reader.report()?;
                assert_eq!(count, GROUP * 2);
                assert_eq!(rpt.rows_decoded, expected_decode);
                assert_eq!(rpt.native_coverage_field_rows, (8192 - expected_decode) * 2);
                Ok(())
            })
            .unwrap();
    }
    drop((prepared, source, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bounded_channel_worker_makes_progress_under_single_worker_and_cancellation() {
    let fixture = ParquetFixture::new("bounded-wip", 4096, 512);
    // Modest memory budget to verify bounded channels do not buffer all extents at once.
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();

    session
        .with_native_execution_context(&token, |ctx| {
            let pool = session
                .shared_compute_pool(2)?
                .expect("compute pool available");
            let _limit_guard = pool.scope_active_worker_limit(1);
            let child_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let child_token =
                CancellationToken::from_shared_flag_with_parent(child_flag, ctx.cancellation());
            let scope = session.worker_execution_scope(ctx, child_token.clone())?;

            let source = LocalColumnarSource::admit(&fixture.path, "parquet", &memory, &token)?;
            let demand = SourceDemand {
                projection: ProjectionRequest::Columns(vec![
                    ColumnRef::new("k")?,
                    ColumnRef::new("v")?,
                ]),
                ..SourceDemand::default()
            };
            let prepared = source.prepare(&demand, &session, &token)?;
            let (tx, rx) = mpsc::sync_channel::<ResidentMemorySource>(1);
            let lease = memory.reserve(4096)?;
            let sess = session.clone();
            let p = Arc::clone(&prepared);
            let task = pool.submit(
                Budgeted::new(
                    move |_worker: &shardloom_exec::compute_pool::WorkerContext,
                          _lease: &mut shardloom_exec::live_memory::MemoryLease| {
                        scope.with_context(|wctx| {
                            let mut reader =
                                p.open_row_group_range(0..8, None, false, true, wctx)?;
                            while let Some(batch) = reader.next_native(&sess, wctx)? {
                                if tx.send(batch).is_err() {
                                    break;
                                }
                            }
                            Ok(())
                        })
                    },
                    lease,
                ),
                child_token.clone(),
            )?;

            // Slow consumer reads first batch then cancels/drops receiver early!
            let first = rx.recv().unwrap();
            assert_eq!(first.row_count(), 512);
            drop(first);
            drop(rx);
            child_token.cancel();
            let _ = task.join();
            Ok(())
        })
        .unwrap();

    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
