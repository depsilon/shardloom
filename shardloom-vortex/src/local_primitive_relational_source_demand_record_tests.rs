//! Physical record boundaries feed the same ordered range and partial workers.
use super::indexed::{Indexed, plain};
use super::*;
use arrow_avro::{
    compression::CompressionCodec,
    writer::{WriterBuilder, format::AvroOcfFormat},
};

const BLOCKS: usize = 23;
const ROWS: usize = 1007;

fn write_avro(files: &Indexed, snappy: bool, count: usize, rows: usize) -> PathBuf {
    let path = files.0.join("rows.avro");
    let mut writer = WriterBuilder::new(plain(0, 1).schema().as_ref().clone())
        .with_compression(snappy.then_some(CompressionCodec::Snappy))
        .build::<_, AvroOcfFormat>(fs::File::create(&path).unwrap())
        .unwrap();
    for block in 0..count {
        writer
            .write(&plain(i64::try_from(block * rows).unwrap(), rows))
            .unwrap();
    }
    writer.finish().unwrap();
    path
}

fn prepare(
    path: &std::path::Path,
    lanes: usize,
    plan: impl FnOnce(VortexRelationalPlan) -> VortexRelationalPlan,
) -> PreparedVortexRelational {
    let execution = VortexLocalPrimitiveExecutionPolicy::new_with_memory_gb(lanes, 1).unwrap();
    prepare_relational_with_schema(execution, |preparation| {
        let source = LocalColumnarSource::admit(
            path,
            "avro",
            &preparation.shared_memory_pool(),
            &preparation.cancellation_token(),
        )?;
        let source_uri = DatasetUri::new(path.display().to_string())?;
        preparation.register_local_source(source_uri.clone(), source)?;
        Ok(plan(VortexRelationalPlan::Scan(VortexRelationalScan {
            source_uri,
            projection: ProjectionRequest::All,
            predicate: None,
        })))
    })
    .unwrap()
}

#[test]
fn avro_ranges_project_and_reduce_complete_blocks_in_file_order() {
    use super::super::aggregate_tests::{aggregate, measure};
    let token = CancellationToken::default();
    for snappy in [true, false] {
        let files = Indexed::new();
        let path = write_avro(&files, snappy, BLOCKS, ROWS);
        for grouped in [false, true] {
            let plan = |scan| {
                if grouped {
                    aggregate(scan, &["g"], vec![measure("sum", Some("id"), "total")])
                } else {
                    project(scan, &[("v", "selected"), ("id", "position")])
                }
            };
            let serial = prepare(&path, 1, plan).collect_jsonl(&token).unwrap();
            let before = serial.execution.input.as_ref().unwrap();
            assert_eq!(before.parallel_range_tasks, 0);
            let prepared = prepare(&path, 2, plan);
            let initial = prepared.snapshot().memory.reserved_bytes;
            let ordered = prepared.collect_jsonl(&token).unwrap();
            assert_eq!(json_rows(&ordered), json_rows(&serial));
            assert!(ordered.execution.native_io_certificate.is_certified());
            let report = ordered.execution.input.as_ref().unwrap();
            assert_eq!(report.parallel_range_workers, 2);
            assert_eq!(report.parallel_range_tasks, if grouped { 2 } else { 4 });
            assert_eq!(report.columnar_row_groups_total, BLOCKS as u64);
            assert_eq!(report.columnar_row_groups_read, BLOCKS as u64);
            assert_eq!(report.columnar_rows_decoded, (BLOCKS * ROWS) as u64);
            assert_eq!(
                report.columnar_data_read_bytes,
                before.columnar_data_read_bytes
            );
            let probes = report.columnar_metadata_read_bytes - before.columnar_metadata_read_bytes;
            assert_eq!(probes, BLOCKS as u64 * 25);
            drop(ordered);
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

#[test]
fn avro_ranges_preserve_crc_and_sync_errors_in_source_order() {
    let token = CancellationToken::default();
    for (bad_crc, truncated) in [(false, false), (true, false), (true, true)] {
        let files = Indexed::new();
        let path = write_avro(&files, true, BLOCKS, ROWS);
        let mut data = fs::read(&path).unwrap();
        let sync = data[data.len() - 16..].to_vec();
        if bad_crc {
            let pos = data.windows(16).position(|window| window == sync).unwrap() + 16;
            let next = data[pos..]
                .windows(16)
                .position(|window| window == sync)
                .unwrap();
            data[pos + next - 1] ^= 1;
        }
        if truncated {
            // A directory that cannot be completed must not mask the CRC
            // failure in the first block or authorize a partial range.
            data.pop();
        } else {
            *data.last_mut().unwrap() ^= 1;
        }
        fs::write(&path, data).unwrap();
        for lanes in [1, 2] {
            let prepared = prepare(&path, lanes, |scan| scan);
            let initial = prepared.snapshot().memory.reserved_bytes;
            let error = prepared
                .collect_jsonl(&token)
                .err()
                .expect("damaged block")
                .to_string();
            assert!(
                error.contains(if bad_crc {
                    "CRC mismatch"
                } else {
                    "sync mismatch"
                }),
                "{error}"
            );
            assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
        }
    }
}

#[test]
fn avro_directory_declines_pressure_releases_cancellation_and_rejects_replacement() {
    let files = Indexed::new();
    let path = write_avro(&files, true, BLOCKS, ROWS);
    let prepared = prepare(&path, 2, |scan| scan);
    let token = CancellationToken::default();
    let initial = prepared.snapshot().memory.reserved_bytes;
    let source = prepared.batch_sources[0].local.as_ref().unwrap();
    prepared
        .session
        .with_native_execution_context(&token, |context| {
            let mut bytes = u64::MAX;
            let live = context.memory().snapshot();
            let pressure = context
                .memory()
                .reserve(live.limit_bytes - live.reserved_bytes)?;
            assert!(
                source
                    .independent_read(context, &mut bytes, |_, _| true)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            drop(pressure);
            assert!(
                source
                    .independent_read(context, &mut bytes, |_, _| false)?
                    .is_none()
            );
            assert_eq!(bytes, 0);
            let admission = source
                .independent_read(context, &mut bytes, |_, _| true)?
                .unwrap();
            assert_eq!(admission.source.row_group_count(), BLOCKS);
            // Framing supplies work estimates, never a verified population.
            assert_eq!(admission.source.bound_extent(), None);
            assert_eq!(admission.source.complete_output_rows(), None);
            assert!(!admission.source.supports_ordered_replay());
            assert_eq!(
                admission.source.total_selected_rows(),
                (BLOCKS * ROWS) as u64
            );
            assert!(admission.workspace.live(1) > 2 << 20);
            assert_eq!(bytes, BLOCKS as u64 * 25);
            let mut reader =
                admission
                    .source
                    .open_row_group_range(3..7, None, false, true, context)?;
            let mut first = 3 * ROWS;
            while let Some((batch, position)) =
                reader.next_native_located(&prepared.session, context)?
            {
                assert_eq!(position, first as u64);
                first += batch.row_count();
            }
            assert_eq!(first, 7 * ROWS);
            assert_eq!(reader.report()?.row_groups_read, 4);
            Ok(())
        })
        .unwrap();
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let error = prepared
        .for_each_batch(&token, |_, _| {
            token.cancel();
            Ok(())
        })
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains("cancel"), "{error}");
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
    let replacement = files.0.join("replacement");
    fs::copy(&path, &replacement).unwrap();
    fs::rename(replacement, &path).unwrap();
    let error = prepared
        .collect_jsonl(&CancellationToken::default())
        .err()
        .unwrap()
        .to_string();
    assert!(
        error.contains("generation") || error.contains("source changed"),
        "{error}"
    );
    assert_eq!(prepared.snapshot().memory.reserved_bytes, initial);
}

#[test]
fn avro_ranges_decline_prefixes_and_short_or_single_block_inputs() {
    for (parts, rows, limit) in [(1, 22_000, None), (2, 4, None), (BLOCKS, ROWS, Some(3))] {
        let files = Indexed::new();
        let path = write_avro(&files, false, parts, rows);
        let operation = |input| match limit {
            None => input,
            Some(count) => VortexRelationalPlan::Limit(Box::new(
                crate::relational_query::VortexRelationalLimit {
                    input,
                    offset: 0,
                    count,
                },
            )),
        };
        let token = CancellationToken::default();
        let serial = prepare(&path, 1, operation).collect_jsonl(&token).unwrap();
        let output = prepare(&path, 2, operation).collect_jsonl(&token).unwrap();
        assert_eq!(json_rows(&output), json_rows(&serial));
        let before = serial.execution.input.as_ref().unwrap();
        let report = output.execution.input.as_ref().unwrap();
        assert_eq!(report.parallel_range_tasks, 0);
        assert_eq!(
            report.columnar_data_read_bytes,
            before.columnar_data_read_bytes
        );
        let probes = report.columnar_metadata_read_bytes - before.columnar_metadata_read_bytes;
        if limit.is_some() || rows == 4 {
            assert_eq!(probes, 0);
        } else {
            assert_eq!(probes, 25);
        }
    }
}
