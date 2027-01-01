//! Held indexed files use the common range admission, order and receipts.
use super::*;
use crate::local_primitives::prepared_relational::OutputConsumer;
use arrow_ipc::{
    CompressionType,
    writer::{FileWriter, IpcWriteOptions},
};
use std::sync::Arc;

pub(super) struct Indexed(pub(super) PathBuf);

impl Drop for Indexed {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

impl Indexed {
    pub(super) fn new() -> Self {
        let directory = std::env::temp_dir().join(format!(
            "shardloom-indexed-ipc-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&directory).unwrap();
        Self(directory)
    }

    pub(super) fn write(
        &self,
        name: &str,
        batches: &[RecordBatch],
        compression: Option<CompressionType>,
    ) -> u64 {
        let mut bytes = Vec::new();
        let options = IpcWriteOptions::default()
            .try_with_compression(compression)
            .unwrap();
        let mut writer =
            FileWriter::try_new_with_options(&mut bytes, &batches[0].schema(), options).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
        drop(writer);
        fs::write(self.0.join(name), &bytes).unwrap();
        let end = bytes.len() - 10;
        let size = arrow_ipc::reader::read_footer_length(bytes[end..].try_into().unwrap()).unwrap();
        arrow_ipc::root_as_footer(&bytes[end - size..end])
            .unwrap()
            .recordBatches()
            .unwrap()
            .iter()
            .map(|block| u64::try_from(block.metaDataLength()).unwrap())
            .sum()
    }

    // Inspect the bytes produced by the writer, independently of the
    // demand reader's choice of roots. Primitive fields have two buffers.
    fn frame_bytes(&self, name: &str, first_primitive_only: bool) -> u64 {
        let bytes = fs::read(self.0.join(name)).unwrap();
        let end = bytes.len() - 10;
        let size = arrow_ipc::reader::read_footer_length(bytes[end..].try_into().unwrap()).unwrap();
        let batches = arrow_ipc::root_as_footer(&bytes[end - size..end])
            .unwrap()
            .recordBatches()
            .unwrap();
        batches
            .iter()
            .map(|block| {
                let start = usize::try_from(block.offset()).unwrap();
                let end = start + usize::try_from(block.metaDataLength()).unwrap();
                assert_eq!(&bytes[start..start + 4], &[255; 4]);
                let message = arrow_ipc::root_as_message(&bytes[start + 8..end]).unwrap();
                let batch = message.header_as_record_batch().unwrap();
                assert!(batch.compression().is_some());
                let buffers = batch.buffers().unwrap();
                let count = if first_primitive_only {
                    2
                } else {
                    buffers.len()
                };
                buffers
                    .iter()
                    .take(count)
                    .filter(|buffer| buffer.length() > 0)
                    .map(|buffer| {
                        let prefix = end + usize::try_from(buffer.offset()).unwrap();
                        let size =
                            i64::from_le_bytes(bytes[prefix..prefix + 8].try_into().unwrap());
                        if batch.compression().unwrap().codec() == CompressionType::LZ4_FRAME
                            && size >= 0
                            && buffer.length() > 8
                        {
                            14_u64
                        } else {
                            8_u64
                        }
                    })
                    .sum::<u64>()
            })
            .sum()
    }

    pub(super) fn prepare(
        &self,
        plan: impl FnOnce(VortexRelationalPlan) -> VortexRelationalPlan,
    ) -> PreparedVortexRelational {
        self.with_policy(policy(), plan)
    }

    pub(super) fn with_policy(
        &self,
        execution: VortexLocalPrimitiveExecutionPolicy,
        plan: impl FnOnce(VortexRelationalPlan) -> VortexRelationalPlan,
    ) -> PreparedVortexRelational {
        prepare_relational_with_schema(execution, |preparation| Ok(plan(self.scan(preparation)?)))
            .unwrap()
    }

    pub(super) fn scan(
        &self,
        preparation: &mut VortexRelationalPreparation<'_>,
    ) -> shardloom_core::Result<VortexRelationalPlan> {
        let source = LocalColumnarSource::admit(
            &self.0,
            "arrow-ipc",
            &preparation.shared_memory_pool(),
            &preparation.cancellation_token(),
        )?;
        let source_uri = DatasetUri::new(self.0.display().to_string())?;
        preparation.register_local_source(source_uri.clone(), source)?;
        Ok(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri,
            projection: ProjectionRequest::All,
            predicate: None,
        }))
    }
}

pub(super) fn plain(start: i64, rows: usize) -> RecordBatch {
    let ids = start..start + i64::try_from(rows).unwrap();
    RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(ids.clone())) as arrow_array::ArrayRef,
        ),
        (
            "g",
            Arc::new(Int64Array::from_iter_values(ids.clone().map(|id| id % 13))),
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter(
                ids.map(|id| (id % 7 != 0).then_some(id)),
            )),
        ),
    ])
    .unwrap()
}

#[test]
fn indexed_reductions_reassign_complete_batches_without_extra_reads() {
    use super::super::aggregate_tests::{aggregate, measure};
    let files = Indexed::new();
    let headers = files.write(
        "skew.arrow",
        &[
            plain(0, 18_000),
            plain(18_000, 0),
            plain(18_000, 14_000),
            plain(32_000, 2_000),
            plain(34_000, 2_000),
        ],
        None,
    );
    let token = CancellationToken::default();
    let plan = |input| {
        aggregate(
            input,
            &["g"],
            vec![
                measure("count", Some("v"), "hits"),
                measure("sum", Some("id"), "total"),
            ],
        )
    };
    let serial = files.prepare(plan).collect_jsonl(&token).unwrap();
    let expected = serial.execution.input.as_ref().unwrap();
    let prepared = files.with_policy(super::track_a_tests::with_parallelism(2, 128 << 20), plan);
    let before = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        #[cfg(debug_assertions)]
        let observed = crate::local_primitives::native_relational_observation::Session::start();
        let parallel = prepared.collect_jsonl(&token).unwrap();
        #[cfg(debug_assertions)]
        assert_eq!(
            observed.finish().group_range_peak_rows,
            Some((32_000, 18_000))
        );
        assert_eq!(json_rows(&parallel), json_rows(&serial));
        let actual = parallel.execution.input.as_ref().unwrap();
        assert_eq!(
            (actual.parallel_range_workers, actual.parallel_range_tasks),
            (2, 2)
        );
        assert_eq!(actual.columnar_row_groups_read, 5);
        assert_eq!(actual.columnar_rows_decoded, 36_000);
        assert_eq!(
            actual.columnar_data_read_bytes,
            expected.columnar_data_read_bytes
        );
        assert_eq!(
            actual.columnar_metadata_read_bytes,
            expected.columnar_metadata_read_bytes + headers
        );
        assert!(parallel.execution.native_io_certificate.is_certified());
        assert!(!parallel.execution.native_io_certificate.fallback_attempted);
        drop(parallel);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

#[test]
fn record_then_reduce_indexed_ranges_preserves_empty_blocks_and_nulls() {
    use super::super::aggregate_tests::{aggregate, measure};
    let files = Indexed::new();
    let headers = files.write(
        "values.arrow",
        &[
            plain(0, 5_000),
            plain(5_000, 0),
            plain(5_000, 9_000),
            plain(14_000, 7_000),
        ],
        None,
    );
    let plan = |input: VortexRelationalPlan| {
        let total = |group| {
            let mut source = input.clone();
            let VortexRelationalPlan::Scan(scan) = &mut source else {
                unreachable!()
            };
            scan.predicate = Some(equal("g", group));
            aggregate(
                source,
                &[],
                vec![
                    measure("count", Some("v"), "hits"),
                    measure("sum", Some("id"), "total"),
                ],
            )
        };
        VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
            left: total(0),
            right: total(1),
            kind: VortexRelationalSetKind::UnionAll,
        }))
    };
    let prepare = |lanes| {
        files.with_policy(
            super::track_a_tests::with_parallelism(lanes, 128 << 20),
            plan,
        )
    };
    let token = CancellationToken::default();
    let serial = prepare(1).collect_jsonl(&token).unwrap();
    let prepared = prepare(4);
    let initial = prepared.snapshot().memory.reserved_bytes;
    let result = prepared.collect_jsonl(&token).unwrap();
    let input = result.execution.input.as_ref().unwrap();
    let reference = serial.execution.input.as_ref().unwrap();
    let expected = json_rows(&serial);
    assert_eq!(expected.len(), 2);
    assert_ne!(expected[0], expected[1]);
    assert_eq!(json_rows(&result), expected);
    assert_eq!(
        (input.replay_sources, input.replay_passes, input.replay_rows),
        (1, 1, 21_000)
    );
    assert_eq!(input.parallel_range_tasks, 4);
    assert_eq!(input.columnar_rows_decoded, 21_000);
    assert_eq!(
        input.columnar_metadata_read_bytes,
        reference.columnar_metadata_read_bytes + headers
    );
    assert_eq!(
        input.columnar_data_read_bytes,
        reference.columnar_data_read_bytes
    );
    assert!(input.persistent_aggregate_states >= 6);
    assert!(result.execution.native_io_certificate.is_certified());
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn constrained_replay_keeps_physical_and_resident_ranges_under_a_wider_cpu_grant() {
    use super::super::aggregate_tests::{aggregate, measure};
    let files = Indexed::new();
    let batches = (0..12)
        .map(|i| plain(i * 16_384, 16_384))
        .collect::<Vec<_>>();
    files.write("replay.arrow", &batches, None);
    let prepare = |lanes| {
        files.with_policy(
            super::track_a_tests::with_parallelism(lanes, 32 << 20),
            |input| {
                let total =
                    |source| aggregate(source, &[], vec![measure("sum", Some("v"), "total")]);
                VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
                    left: total(input.clone()),
                    right: total(input),
                    kind: VortexRelationalSetKind::UnionAll,
                }))
            },
        )
    };
    let token = CancellationToken::default();
    let serial = prepare(1).collect_jsonl(&token).unwrap();
    let mut previous = (0, 0);
    for width in [2, 4, 10] {
        let prepared = prepare(width);
        let before = prepared.snapshot().memory.reserved_bytes;
        let result = prepared.collect_jsonl(&token).unwrap();
        let input = result.execution.input.as_ref().unwrap();
        assert_eq!(json_rows(&result), json_rows(&serial));
        assert!(result.execution.native_io_certificate.is_certified());
        assert_eq!(input.replay_passes, 1);
        assert_eq!(input.replay_rows, 12 * 16_384);
        assert_eq!(input.columnar_rows_decoded, input.replay_rows);
        let readers = input.parallel_range_tasks;
        let resident = input.persistent_aggregate_states - readers;
        assert!(
            readers >= previous.0.max(2),
            "width={width}, readers={readers}"
        );
        assert!(
            resident >= previous.1.max(2),
            "width={width}, resident={resident}"
        );
        assert!(resident < 4);
        assert!(readers < 10, "the fixture must constrain physical readers");
        previous = (readers, resident);
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

#[test]
fn ordered_replay_uses_a_single_indexed_directory_in_source_order() {
    let files = Indexed::new();
    let headers = files.write(
        "values.arrow",
        &[
            plain(0, 5_000),
            plain(5_000, 0),
            plain(5_000, 9_000),
            plain(14_000, 7_000),
        ],
        None,
    );
    let make_plan = |scan: VortexRelationalPlan| {
        VortexRelationalPlan::Set(Box::new(VortexRelationalSet {
            left: scan.clone(),
            right: scan,
            kind: VortexRelationalSetKind::UnionAll,
        }))
    };
    let token = CancellationToken::default();
    let serial = files
        .with_policy(
            super::track_a_tests::with_parallelism(1, 128 << 20),
            make_plan,
        )
        .collect_jsonl(&token)
        .unwrap();
    let serial_work = serial.execution.input.as_ref().unwrap();
    let prepared = files.with_policy(
        super::track_a_tests::with_parallelism(4, 128 << 20),
        make_plan,
    );
    let initial = prepared.snapshot().memory.reserved_bytes;
    let result = prepared.collect_jsonl(&token).unwrap();
    let input = result.execution.input.as_ref().unwrap();
    assert_eq!(json_rows(&result).len(), 42_000);
    assert_eq!(json_rows(&result), json_rows(&serial));
    assert_eq!(input.parallel_range_tasks, 4);
    assert_eq!(
        (input.replay_sources, input.replay_passes, input.replay_rows),
        (1, 1, 21_000)
    );
    assert_eq!(input.columnar_rows_decoded, 21_000);
    assert_eq!(
        input.columnar_metadata_read_bytes,
        serial_work.columnar_metadata_read_bytes + headers
    );
    assert_eq!(
        input.columnar_data_read_bytes,
        serial_work.columnar_data_read_bytes
    );
    assert!(result.execution.native_io_certificate.is_certified());
    drop(result);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn indexed_delivery_requires_a_funded_complete_directory_for_this_generation() {
    let files = Indexed::new();
    let file = "held.arrow";
    let headers = files.write(
        file,
        &[plain(0, 1081), plain(1081, 2403), plain(3484, 17)],
        None,
    );
    let token = CancellationToken::default();
    let mut prefix = files.prepare(|input| {
        VortexRelationalPlan::Limit(Box::new(crate::relational_query::VortexRelationalLimit {
            input,
            offset: 0,
            count: 17,
        }))
    });
    assert!(
        prefix
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_none()
    );
    let limited = prefix.batch_sources[0].local.as_mut().unwrap();
    assert_eq!(
        limited
            .hold_complete_extent(&prefix.session, &token)
            .unwrap(),
        None
    );
    assert_eq!(limited.complete_output_rows(), None);
    assert_eq!(json_rows(&prefix.collect_jsonl(&token).unwrap()).len(), 17);
    drop(prefix);
    let mut prepared = files.prepare(|scan| scan);
    let pool = prepared.session.shared_memory_pool();
    let initial = pool.snapshot().reserved_bytes;
    assert!(
        prepared
            .output_credit_window(OutputConsumer::TEST_FIFO)
            .unwrap()
            .is_none()
    );
    assert_eq!(pool.snapshot().reserved_bytes, initial);
    let local = prepared.batch_sources[0].local.as_mut().unwrap();
    assert_eq!(local.complete_output_rows(), None);
    let live = pool.snapshot();
    let pressure = pool
        .reserve(live.limit_bytes - live.reserved_bytes)
        .unwrap();
    assert_eq!(
        local
            .hold_complete_extent(&prepared.session, &token)
            .unwrap(),
        None
    );
    drop(pressure);
    assert_eq!(local.complete_output_rows(), None);
    assert_eq!(
        local
            .hold_complete_extent(&prepared.session, &token)
            .unwrap(),
        Some(3501)
    );
    let charged = pool.snapshot().reserved_bytes;
    assert!(charged > initial);
    assert_eq!(local.complete_output_rows(), Some(3501));
    assert!(headers > 0);
    assert!(
        prepared
            .output_credit_window(OutputConsumer::Direct)
            .unwrap()
            .is_none()
    );
    super::credit_window_file_tests::verify_held_rows(&prepared, 3501);
    assert_eq!(pool.snapshot().reserved_bytes, charged);
    let replacement = files.0.join("replacement");
    fs::copy(files.0.join(file), &replacement).unwrap();
    fs::rename(replacement, files.0.join(file)).unwrap();
    let mut sent = 0;
    let failure = prepared.for_each_arrow_batch_with_output_window(
        &token,
        || OutputConsumer::TEST_FIFO,
        |_| Ok(()),
        |_| {
            sent += 1;
            Ok(())
        },
    );
    assert!(failure.is_err());
    assert_eq!(sent, 0);
    assert_eq!(prepared.snapshot().completed_executions, 1);
    drop(prepared);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn independent_ipc_checks_workspace_before_any_header_read() {
    let files = Indexed::new();
    let batches = [plain(0, 8192), plain(8192, 8192)];
    let headers = files.write("held.arrow", &batches, None);
    let prepared = files.with_policy(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap(),
        |scan| scan,
    );
    let initial = prepared.snapshot().memory.reserved_bytes;
    let source = prepared.batch_sources[0].local.as_ref().unwrap();
    prepared
        .session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let memory = context.memory().snapshot();
            let pressure = context
                .memory()
                .reserve(memory.limit_bytes - memory.reserved_bytes)?;
            let mut bytes = u64::MAX;
            assert!(
                source
                    .independent_read(context, &mut bytes, |_, _| true)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            drop(pressure);
            assert!(
                source
                    .independent_read(context, &mut bytes, |units, workspace| {
                        assert_eq!(units, 2);
                        assert!(workspace > 0);
                        false
                    })?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            let admitted = source
                .independent_read(context, &mut bytes, |_, _| true)?
                .expect("full grant");
            assert_eq!(bytes, headers);
            assert_eq!(admitted.source.total_selected_rows(), 16384);
            assert_eq!(admitted.source.row_group_count(), 2);
            let indexed = context.memory().snapshot().reserved_bytes;
            drop(admitted);
            // The directory is temporary. The file generation and IO scope
            // must survive until the session's end-of-operation validation.
            let held = context.memory().snapshot().reserved_bytes;
            assert!(memory.reserved_bytes < held && held < indexed);
            Ok(())
        })
        .unwrap();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn compressed_ipc_ranges_fit_the_decoded_grant_before_scheduling() {
    use shardloom_core::{ExecutionResourceOrigin, ExecutionResources};

    // Each file exceeds the directory threshold on the wire, but the
    // repeating text alone expands to four MiB in each batch.
    let ids = Int64Array::from_iter_values(
        (0_i64..8192).map(|i| i.wrapping_mul(6_364_136_223_846_793_005)),
    );
    let unit = "z".repeat(512);
    let wide = StringArray::from_iter_values(std::iter::repeat_n(&unit, 8192));
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(ids) as arrow_array::ArrayRef),
        ("wide", Arc::new(wide)),
    ])
    .unwrap();
    for (codec, tight) in [
        (CompressionType::ZSTD, 12),
        (CompressionType::LZ4_FRAME, 16),
    ] {
        let files = Indexed::new();
        let headers = files.write("wide.arrow", &[batch.clone(), batch.clone()], Some(codec));
        let wire = fs::metadata(files.0.join("wide.arrow")).unwrap().len();
        assert!(wire > headers + 64 * 1024 && wire < 512 * 1024);
        let mut reference = [None; 2];
        for (lanes, mib, workers, narrow) in [
            (1, tight, 0, false),
            (2, tight, 0, false),
            (2, 128, 2, false),
            (1, tight, 0, true),
            (2, tight, 2, true),
        ] {
            let policy = VortexLocalPrimitiveExecutionPolicy::from_resources(
                ExecutionResources::from_bytes(
                    mib << 20,
                    lanes,
                    ExecutionResourceOrigin::ExecutionCall,
                )
                .unwrap(),
            )
            .unwrap();
            let prepared = files.with_policy(policy, |mut plan| {
                if narrow {
                    let VortexRelationalPlan::Scan(ref mut scan) = plan else {
                        unreachable!()
                    };
                    scan.projection =
                        ProjectionRequest::Columns(vec![ColumnRef::new("id").unwrap()]);
                }
                plan
            });
            let before = prepared.snapshot().memory.reserved_bytes;
            let mut rows = 0;
            let report = prepared
                .for_each_batch(&CancellationToken::default(), |batch, _| {
                    rows += batch.len();
                    Ok(())
                })
                .unwrap_or_else(|error| panic!("{codec:?} {lanes} {mib} {narrow}: {error}"));
            let input = report.input.as_ref().unwrap();
            assert_eq!(rows, 16_384);
            let serial = &mut reference[usize::from(narrow)];
            if lanes == 1 {
                *serial = Some((
                    input.columnar_metadata_read_bytes,
                    input.columnar_data_read_bytes,
                ));
            } else {
                let (metadata, payload) = serial.unwrap();
                assert_eq!(
                    input.columnar_metadata_read_bytes,
                    metadata + headers + files.frame_bytes("wide.arrow", narrow)
                );
                assert_eq!(input.columnar_data_read_bytes, payload);
            }
            assert_eq!(
                input.parallel_range_workers, workers,
                "{codec:?} {lanes} {mib}"
            );
            assert_eq!(
                input.parallel_range_declined_sources,
                u64::from(lanes == 2 && workers == 0)
            );
            assert!(report.native_io_certificate.is_certified());
            assert!(!report.native_io_certificate.fallback_attempted);
            drop(report);
            assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        }
    }
}

#[test]
fn exact_reductions_claim_indexed_tail_batches_without_a_second_read() {
    use super::super::aggregate_tests::{aggregate, measure};
    let files = Indexed::new();
    let batches = (0..13_i64)
        .map(|i| plain(i * 8192, if i == 5 { 0 } else { 8192 }))
        .collect::<Vec<_>>();
    files.write("many.arrow", &batches, Some(CompressionType::ZSTD));
    drop(batches);
    let token = CancellationToken::default();
    let plan = |scan| {
        aggregate(
            scan,
            &[],
            vec![
                measure("count", Some("v"), "hits"),
                measure("sum", Some("v"), "total"),
            ],
        )
    };
    let serial = files.prepare(plan).collect_jsonl(&token).unwrap();
    let expected = serial.execution.input.as_ref().unwrap();
    for (target, tasks) in [(262_144, 2), (32_768, 5)] {
        let mut policy = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
        policy.resource_envelope.capillary_unit_target_rows = target;
        let prepared = files.with_policy(policy, plan);
        let before = prepared.snapshot().memory.reserved_bytes;
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&result), json_rows(&serial));
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.parallel_range_workers, 2);
        assert_eq!(report.parallel_range_tasks, tasks);
        assert_eq!(report.persistent_aggregate_states, tasks);
        assert_eq!(report.columnar_row_groups_read, 13);
        assert_eq!(report.columnar_rows_decoded, 12 * 8192);
        assert_eq!(
            report.columnar_data_read_bytes,
            expected.columnar_data_read_bytes
        );
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
    }
}

#[test]
fn uneven_ranges_keep_one_state_per_reader_and_read_each_indexed_batch_once() {
    use super::super::aggregate_tests::{aggregate, measure};
    let files = Indexed::new();
    let batches = (0..3_i64)
        .map(|i| plain(i * 131_072, 131_072))
        .collect::<Vec<_>>();
    files.write("long.arrow", &batches, None);
    drop(batches);
    let plan = |scan| {
        aggregate(
            scan,
            &["g"],
            vec![
                measure("count", Some("v"), "hits"),
                measure("sum", Some("id"), "total"),
            ],
        )
    };
    let token = CancellationToken::default();
    let serial = files.prepare(plan).collect_jsonl(&token).unwrap();
    let expected = serial.execution.input.as_ref().unwrap();
    let parallel = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    let prepared = files.with_policy(parallel, plan);
    let initial = prepared.snapshot().memory.reserved_bytes;
    for _ in 0..2 {
        let result = prepared.collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&result), json_rows(&serial));
        let report = result.execution.input.as_ref().unwrap();
        assert_eq!(report.parallel_range_workers, 2);
        // The first range spans two physical batches. Neither lending a
        // portion nor crossing a batch boundary starts another group table.
        assert_eq!(report.parallel_range_tasks, 2);
        assert_eq!(report.persistent_aggregate_states, 2);
        assert_eq!(report.aggregate_final_groups, 13);
        assert_eq!(report.aggregate_batches_consumed, report.payload_batches);
        assert_eq!(
            report.columnar_data_read_requests,
            expected.columnar_data_read_requests
        );
        assert_eq!(report.columnar_row_groups_read, 3);
        assert_eq!(report.columnar_rows_decoded, 3 * 131_072);
        assert_eq!(
            report.columnar_data_read_bytes,
            expected.columnar_data_read_bytes
        );
        assert!(result.execution.native_io_certificate.is_certified());
        assert!(!result.execution.native_io_certificate.fallback_attempted);
        drop(result);
        assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    }
}

#[test]
fn independent_ipc_rejects_streams_and_dictionary_files_before_the_directory() {
    use arrow_array::{DictionaryArray, Int32Array, types::Int32Type};
    use arrow_ipc::writer::StreamWriter;
    let token = CancellationToken::default();
    for stream in [true, false] {
        let files = Indexed::new();
        if stream {
            let data = plain(0, 8192);
            let file = fs::File::create(files.0.join("messages.arrow")).unwrap();
            let mut writer = StreamWriter::try_new(file, &data.schema()).unwrap();
            writer.write(&data).unwrap();
            writer.write(&data).unwrap();
            writer.finish().unwrap();
        } else {
            let dictionary = DictionaryArray::<Int32Type>::try_new(
                Int32Array::from_iter_values((0..8192).map(|i| i % 2)),
                Arc::new(StringArray::from(vec!["east", "west"])),
            )
            .unwrap();
            let data = RecordBatch::try_from_iter([(
                "region",
                Arc::new(dictionary) as arrow_array::ArrayRef,
            )])
            .unwrap();
            files.write("keys.arrow", &[data.clone(), data], None);
        }
        let prepared = files.with_policy(
            VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap(),
            |scan| scan,
        );
        let source = prepared.batch_sources[0].local.as_ref().unwrap();
        assert_eq!(source.complete_output_rows(), None);
        assert!(
            prepared
                .output_credit_window(OutputConsumer::TEST_FIFO)
                .unwrap()
                .is_none()
        );
        prepared
            .session
            .with_native_execution_context(&token, |context| {
                let mut bytes = u64::MAX;
                assert!(
                    source
                        .independent_read(context, &mut bytes, |_, _| true)?
                        .is_none()
                );
                assert_eq!(bytes, 0);
                Ok(())
            })
            .unwrap();
        let mut rows = 0;
        let report = prepared
            .for_each_batch(&token, |batch, _| {
                rows += batch.len();
                Ok(())
            })
            .unwrap();
        assert_eq!(rows, 16384);
        assert_eq!(report.input.as_ref().unwrap().parallel_range_tasks, 0);
    }
}

#[test]
fn indexed_ranges_decline_prefixes_tiny_batches_and_insufficient_rows() {
    let lanes = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    let token = CancellationToken::default();
    for (rows, parts, prefix, examines) in [
        (1, 2, None, false),
        (16384, 1, None, false),
        (6000, 2, None, true),
        (8192, 2, Some(31), false),
    ] {
        let files = Indexed::new();
        let batches: Vec<_> = (0..parts)
            .map(|i| plain(i64::try_from(i * rows).unwrap(), rows))
            .collect();
        let headers = files.write("small.arrow", &batches, None);
        let plan = |scan| match prefix {
            None => scan,
            Some(count) => VortexRelationalPlan::Limit(Box::new(
                crate::relational_query::VortexRelationalLimit {
                    input: scan,
                    offset: 0,
                    count,
                },
            )),
        };
        let serial = files.prepare(plan).collect_jsonl(&token).unwrap();
        let output = files
            .with_policy(lanes, plan)
            .collect_jsonl(&token)
            .unwrap();
        assert_eq!(json_rows(&serial), json_rows(&output));
        let before = serial.execution.input.as_ref().unwrap();
        let after = output.execution.input.as_ref().unwrap();
        assert_eq!(after.parallel_range_tasks, 0);
        assert_eq!(
            after.columnar_metadata_read_bytes,
            before.columnar_metadata_read_bytes + if examines { headers } else { 0 }
        );
        assert_eq!(
            after.columnar_data_read_bytes,
            before.columnar_data_read_bytes
        );
    }
}

#[test]
fn indexed_ranges_release_readers_on_cancellation_and_reject_a_new_generation() {
    let files = Indexed::new();
    let batches: Vec<_> = (0..8).map(|i| plain(i * 2048, 2048)).collect();
    files.write("held.arrow", &batches, None);
    let prepared = files.with_policy(
        VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap(),
        |scan| scan,
    );
    let initial = prepared.snapshot().memory.reserved_bytes;
    let cancelled = CancellationToken::default();
    let result = prepared
        .for_each_batch(&cancelled, |_, _| {
            cancelled.cancel();
            Ok(())
        })
        .map(|_| ())
        .unwrap_err();
    assert!(result.to_string().contains("cancel"), "{result}");
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let completed = prepared
        .collect_jsonl(&CancellationToken::default())
        .unwrap();
    assert_eq!(
        completed
            .execution
            .input
            .as_ref()
            .unwrap()
            .parallel_range_workers,
        2
    );
    drop(completed);
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    fs::rename(files.0.join("held.arrow"), files.0.join("old.arrow")).unwrap();
    files.write("held.arrow", &batches, None);
    let stale = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .expect("a new generation cannot reuse the old offsets");
    assert!(
        stale.to_string().contains("generation") || stale.to_string().contains("source changed"),
        "{stale}"
    );
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn indexed_ranges_keep_file_batch_and_group_order_and_charge_one_directory() {
    use super::super::aggregate_tests::{aggregate, measure};
    let files = Indexed::new();
    let headers = files.write(
        "b.arrow",
        &[plain(8195, 4095), plain(12290, 4097)],
        Some(CompressionType::ZSTD),
    ) + files.write(
        "a.arrow",
        &[plain(0, 4096), plain(4096, 0), plain(4096, 4099)],
        None,
    );
    let parallel = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(2, 1).unwrap();
    for grouped in [false, true] {
        let plan = |scan| {
            if grouped {
                aggregate(
                    scan,
                    &["g"],
                    vec![
                        measure("count", Some("v"), "hits"),
                        measure("sum", Some("id"), "total"),
                    ],
                )
            } else {
                scan
            }
        };
        let token = CancellationToken::default();
        let serial = files.prepare(plan).collect_jsonl(&token).unwrap();
        let expected = serial.execution.input.as_ref().unwrap();
        assert_eq!(expected.parallel_range_tasks, 0);
        let prepared = files.with_policy(parallel, plan);
        let before = prepared.snapshot().memory.reserved_bytes;
        for _ in 0..2 {
            let output = prepared.collect_jsonl(&token).unwrap();
            assert_eq!(json_rows(&output), json_rows(&serial));
            let report = output.execution.input.as_ref().unwrap();
            assert_eq!(report.parallel_range_workers, 2, "grouped={grouped}");
            assert_eq!(report.parallel_range_tasks, if grouped { 2 } else { 4 });
            if grouped {
                assert_eq!(output.execution.operator_workers, 2);
                assert_eq!(report.aggregate_final_groups, 13);
            }
            assert_eq!(report.columnar_parquet_sources, 0);
            assert_eq!(report.columnar_selected_chunk_bytes_read, 0);
            assert_eq!(report.columnar_row_groups_total, 5);
            assert_eq!(report.columnar_row_groups_read, 5);
            assert_eq!(report.columnar_rows_decoded, 16387);
            assert_eq!(
                report.columnar_metadata_read_bytes,
                expected.columnar_metadata_read_bytes
                    + headers
                    + files.frame_bytes("b.arrow", false)
            );
            assert_eq!(
                report.columnar_data_read_bytes,
                expected.columnar_data_read_bytes
            );
            assert!(output.execution.native_io_certificate.is_certified());
            assert!(!output.execution.native_io_certificate.fallback_attempted);
            drop(output);
            assert_eq!(prepared.snapshot().memory.reserved_bytes, before);
        }
    }
}
