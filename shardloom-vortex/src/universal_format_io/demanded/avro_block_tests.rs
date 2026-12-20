//! Variable OCF extents must not be mistaken for decoder memory pressure.
use super::*;
use arrow_avro::{
    compression::CompressionCodec,
    writer::{WriterBuilder, format::AvroOcfFormat},
};

const BLOCKS: [usize; 7] = [721, 733, 720, 747, 8193, 1, 729];

fn rows(first: i64, count: usize) -> RecordBatch {
    let ids = first..first + i64::try_from(count).unwrap();
    RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from_iter_values(ids)) as arrow_array::ArrayRef,
        ),
        (
            "hidden",
            Arc::new(StringArray::from(vec!["雪"; count])) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap()
}

fn write_blocks(path: &Path, snappy: bool) -> u64 {
    let mut writer = WriterBuilder::new(rows(0, 1).schema().as_ref().clone())
        .with_compression(snappy.then_some(CompressionCodec::Snappy))
        .build::<_, AvroOcfFormat>(fs::File::create(path).unwrap())
        .unwrap();
    let mut first = 0;
    for n in BLOCKS {
        writer.write(&rows(first, n)).unwrap();
        first += i64::try_from(n).unwrap();
    }
    writer.finish().unwrap();
    drop(writer);

    // Check physical boundaries independently of the execution batch count.
    let bytes = fs::read(path).unwrap();
    let header = arrow_avro::reader::read_header_info(std::io::Cursor::new(&bytes)).unwrap();
    let mut offset = usize::try_from(header.header_len()).unwrap();
    for rows in BLOCKS {
        let (count, wire, decoded) = header.block_extent(&bytes[offset..]).unwrap();
        assert_eq!(count, rows as u64);
        assert!(decoded >= count * 5);
        offset += usize::try_from(wire).unwrap();
        assert_eq!(bytes[offset - 16..offset], header.sync());
    }
    assert_eq!(offset, bytes.len());
    bytes.len() as u64 - header.header_len()
}

fn write_compressed_blocks(file: &Path) -> (u64, u64) {
    // The narrow projection discards the string. Its incompressible
    // payload keeps several full input buffers in this small fixture.
    let mut value = 777_u32;
    let words = (0..4096)
        .map(|_| {
            (0..256)
                .map(|_| {
                    value ^= value << 13;
                    value ^= value >> 17;
                    value ^= value << 5;
                    char::from(32 + (value.to_le_bytes()[0] % 95))
                })
                .collect::<String>()
        })
        .collect::<Vec<_>>();
    let hidden: arrow_array::ArrayRef = Arc::new(StringArray::from(words));
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..4096)) as arrow_array::ArrayRef,
        ),
        ("hidden", hidden),
    ])
    .unwrap();
    let mut writer = WriterBuilder::new(batch.schema().as_ref().clone())
        .with_compression(Some(CompressionCodec::Snappy))
        .build::<_, AvroOcfFormat>(fs::File::create(file).unwrap())
        .unwrap();
    for first in (0..4096).step_by(256) {
        writer.write(&batch.slice(first, 256)).unwrap();
    }
    writer.finish().unwrap();
    drop(writer);
    let input = fs::read(file).unwrap();
    let header = arrow_avro::reader::read_header_info(std::io::Cursor::new(&input)).unwrap();
    assert!(input.len() > 1 << 20);
    (header.header_len(), input.len() as u64)
}

#[test]
fn avro_large_reads_follow_free_memory_and_the_held_range() {
    let fixture = Fixture::new();
    let file = fixture.0.join("bounded.avro");
    let extent = write_compressed_blocks(&file);
    let token = CancellationToken::default();
    for (held, serving, max_rows, capacity) in [
        (0, false, None, 512 << 10),
        (192 << 20, false, None, 128 << 10),
        (0, true, None, 4096),
        (0, false, Some(1), 128 << 10),
    ] {
        let session = if serving {
            ResidentVortexSession::with_serving_policy(
                256 << 20,
                1,
                crate::resident_session::ResidentServingPolicy {
                    max_io_bytes: 8192,
                    max_io_requests: 2,
                    ..Default::default()
                },
            )
            .unwrap()
        } else {
            ResidentVortexSession::new(256 << 20, 1).unwrap()
        };
        let pool = session.shared_memory_pool();
        let baseline = pool.snapshot();
        let pressure = pool.reserve(held).unwrap();
        let source = LocalColumnarSource::admit(&file, "avro", &pool, &token).unwrap();
        let demand = SourceDemand {
            projection: ProjectionRequest::Columns(vec![
                shardloom_core::ColumnRef::new("id").unwrap(),
            ]),
            max_rows,
            ..Default::default()
        };
        let prepared = source.prepare(&demand, &session, &token).unwrap();
        let metrics = Arc::new(LocalReadMetrics::default());
        let completed = metrics.completed_ranges.get_or_init(Default::default);
        session
            .with_native_execution_context(&token, |context| {
                let mut reader = generic::Reader::new();
                let mut seen = 0;
                while let Some((batch, first)) = reader.next(&prepared, &metrics, context)? {
                    assert_eq!(first, seen);
                    let ids = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    for id in ids.values() {
                        assert_eq!(u64::try_from(*id).unwrap(), seen);
                        seen += 1;
                    }
                }
                assert_eq!(seen, max_rows.unwrap_or(4096));
                let ranges = completed.lock().unwrap();
                let bytes = if max_rows.is_some() {
                    assert_eq!(ranges.as_slice(), &[(extent.0, capacity)]);
                    capacity
                } else {
                    check_avro_ranges(&[extent], &ranges, capacity)
                };
                let report = reader.report(&prepared, &metrics)?;
                assert_eq!(report.data_read_bytes, bytes);
                assert_eq!(report.metadata_read_bytes, 8192);
                assert_eq!(report.projected_columns, 1);
                Ok(())
            })
            .unwrap();
        drop((prepared, source, pressure));
        assert_eq!(pool.snapshot().reserved_bytes, baseline.reserved_bytes);
        assert_eq!(
            pool.snapshot().denied_reservations,
            baseline.denied_reservations
        );
    }
}

#[test]
fn avro_variable_blocks_only_split_for_a_real_limit() {
    for snappy in [false, true] {
        let fixture = Fixture::new();
        let path = fixture.0.join("blocks.avro");
        let payload = write_blocks(&path, snappy);
        let token = CancellationToken::default();
        let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
        let pool = session.shared_memory_pool();
        let baseline = pool.snapshot().reserved_bytes;
        let source = LocalColumnarSource::admit(&path, "avro", &pool, &token).unwrap();
        for (limit, sizes) in [
            (None, &[721, 733, 720, 747, 8192, 1, 1, 729][..]),
            (Some(1455), &[721, 733, 1][..]),
        ] {
            let demand = SourceDemand {
                projection: ProjectionRequest::Columns(vec![
                    shardloom_core::ColumnRef::new("id").unwrap(),
                ]),
                max_rows: limit,
                ..Default::default()
            };
            let prepared = source.prepare(&demand, &session, &token).unwrap();
            let metrics = Arc::new(LocalReadMetrics::default());
            session
                .with_native_execution_context(&token, |context| {
                    let mut reader = generic::Reader::new();
                    let mut seen = 0;
                    let mut batches = Vec::new();
                    let mut first_batch = None;
                    while let Some((batch, first)) = reader.next(&prepared, &metrics, context)? {
                        assert_eq!(first, seen);
                        assert_eq!(batch.num_columns(), 1);
                        batches.push(batch.num_rows());
                        let ids = batch
                            .column(0)
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap();
                        for &id in ids.values() {
                            assert_eq!(id, i64::try_from(seen).unwrap());
                            seen += 1;
                        }
                        first_batch.get_or_insert(batch);
                    }
                    assert_eq!(seen, limit.unwrap_or(BLOCKS.iter().sum::<usize>() as u64));
                    assert_eq!(batches, sizes);
                    let report = reader.report(&prepared, &metrics)?;
                    assert_eq!(report.adaptive_decode.completed_windows, sizes.len() as u64);
                    assert_eq!(report.adaptive_decode.headroom_limited_windows, 0);
                    assert_eq!(report.adaptive_decode.shrunk_windows, 0);
                    assert_eq!(report.rows_decoded, seen);
                    assert_eq!(report.projected_columns, 1);
                    assert_eq!(report.available_columns, 2);
                    if limit.is_none() {
                        assert_eq!(report.data_read_bytes, payload);
                    }
                    drop(reader);
                    let first = first_batch.unwrap();
                    let ids = first
                        .column(0)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    assert_eq!(ids.value(720), 720);
                    Ok(())
                })
                .unwrap();
        }
        drop(source);
        assert_eq!(pool.snapshot().reserved_bytes, baseline);
    }
}
