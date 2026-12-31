use super::*;
use crate::source_identity::SourceIdentity;
use arrow_array::{
    ArrayRef, DictionaryArray, Int8Array, Int64Array, NullArray, RecordBatch, StringArray,
    types::Int8Type,
};
use arrow_ipc::{
    CompressionType,
    writer::{DictionaryHandling, FileWriter, IpcWriteOptions, StreamWriter},
};
use arrow_schema::{DataType, Field, Schema};
use shardloom_exec::live_memory::LiveMemoryPool;
use std::{
    fs,
    path::PathBuf,
    sync::atomic::{AtomicU64, Ordering},
};

#[path = "ipc_count_tests.rs"]
mod count_tests;
#[path = "ipc_transfer_tests.rs"]
mod transfer_tests;

struct Fixture(PathBuf);
impl Fixture {
    fn new(bytes: &[u8]) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "shardloom-owned-ipc-{}-{}.arrow",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::write(&path, bytes).unwrap();
        Self(path)
    }

    fn open(&self, pool: &LiveMemoryPool, token: &CancellationToken) -> OwnedLocalRead {
        OwnedLocalRead::metadata(
            Arc::new(SourceIdentity::capture(&self.0).unwrap()),
            pool,
            token,
        )
        .unwrap()
    }
}
impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_file(&self.0).unwrap();
    }
}

fn batches() -> Vec<RecordBatch> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("text", DataType::Utf8, true),
        Field::new("empty", DataType::Null, true),
    ]));
    [0, 32, 64]
        .map(|start| {
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(Int64Array::from_iter_values(start..start + 32)) as ArrayRef,
                    Arc::new(StringArray::from(
                        (start..start + 32)
                            .map(|n| {
                                (n % 3 != 0).then(|| format!("{n}/λ/{}", "repeat".repeat(512)))
                            })
                            .collect::<Vec<_>>(),
                    )),
                    Arc::new(NullArray::new(32)),
                ],
            )
            .unwrap()
        })
        .to_vec()
}

// The decoder fixture also has a bufferless Null field. Native source
// admission requires each field to have a supported logical data type.
fn native_batches() -> Vec<RecordBatch> {
    batches()
        .iter()
        .map(|batch| batch.project(&[0, 1]).unwrap())
        .collect()
}

fn encode(
    batches: &[RecordBatch],
    stream: bool,
    compression: Option<CompressionType>,
    delta: bool,
) -> Vec<u8> {
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap()
        .with_dictionary_handling(if delta {
            DictionaryHandling::Delta
        } else {
            DictionaryHandling::Resend
        });
    let mut output = Vec::new();
    if stream {
        let mut writer =
            StreamWriter::try_new_with_options(&mut output, &batches[0].schema(), options).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    } else {
        let mut writer =
            FileWriter::try_new_with_options(&mut output, &batches[0].schema(), options).unwrap();
        for batch in batches {
            writer.write(batch).unwrap();
        }
        writer.finish().unwrap();
    }
    output
}

#[test]
fn inspect_ipc_stream_reads_only_the_schema_even_with_a_damaged_body() {
    let batches = native_batches();
    let mut bytes = encode(&batches, true, None, false);
    let end = 8 + usize::try_from(i32::from_le_bytes(bytes[4..8].try_into().unwrap())).unwrap();
    assert!(end < bytes.len());
    bytes[end..].fill(0x55);
    let fixture = Fixture::new(&bytes);
    let memory = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    {
        let input = fixture.open(&memory, &token);
        let schema = file_schema(&input, &memory, &token).unwrap();
        assert_eq!(schema.schema(), &batches[0].schema());
        assert_eq!(
            input
                .metrics()
                .bytes
                .load(std::sync::atomic::Ordering::Relaxed),
            end as u64 + 6,
        );
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    for end in [0, 3, 7, end - 1] {
        let partial = Fixture::new(&bytes[..end]);
        let input = partial.open(&memory, &token);
        assert!(file_schema(&input, &memory, &token).is_err());
    }
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn open(
    fixture: &Fixture,
    pool: &LiveMemoryPool,
    token: &CancellationToken,
    projection: &[usize],
) -> Reader {
    let input = fixture.open(pool, token);
    let metadata = discover(&input, pool, token).unwrap();
    Reader::new(input, metadata, projection, pool, token, true).unwrap()
}

#[test]
fn native_owned_ipc_file_stream_codecs_and_bufferless_projection_keep_complete_values() {
    let expected = batches();
    for compression in [
        None,
        Some(CompressionType::LZ4_FRAME),
        Some(CompressionType::ZSTD),
    ] {
        for stream in [false, true] {
            let fixture = Fixture::new(&encode(&expected, stream, compression, false));
            for projection in [vec![1, 0, 2], vec![2], vec![]] {
                let pool = LiveMemoryPool::new(32 << 20).unwrap();
                let mut reader = open(&fixture, &pool, &CancellationToken::default(), &projection);
                let mut actual = Vec::new();
                while let Some(batch) = reader.next().unwrap() {
                    actual.push(batch);
                }
                assert!(reader.next().unwrap().is_none());
                drop(reader);
                assert_eq!(actual.len(), expected.len());
                for (actual, expected) in actual.iter().zip(&expected) {
                    assert_eq!(&**actual, &expected.project(&projection).unwrap());
                }
                assert!(pool.snapshot().reserved_bytes > 0);
                drop(actual);
                assert_eq!(pool.snapshot().reserved_bytes, 0);
            }
        }
    }
}

#[test]
fn native_owned_ipc_file_projection_reads_only_directory_and_required_buffers() {
    let expected = batches();
    for compression in [
        None,
        Some(CompressionType::LZ4_FRAME),
        Some(CompressionType::ZSTD),
    ] {
        let bytes = encode(&expected, false, compression, false);
        let fixture = Fixture::new(&bytes);
        for projection in [&[0, 0][..], &[2, 0], &[2], &[]] {
            let pool = LiveMemoryPool::new(32 << 20).unwrap();
            let mut reader = open(&fixture, &pool, &CancellationToken::default(), projection);
            let metrics = reader.input.metrics().clone();
            let observed = metrics.completed_ranges.get_or_init(Default::default);
            let Layout::File { batches, .. } = &reader.metadata.layout else {
                unreachable!()
            };
            let mut wanted = Vec::new();
            for block in batches {
                let start = u64::try_from(block.offset()).unwrap();
                let metadata = u64::try_from(block.metaDataLength()).unwrap();
                wanted.push((start, metadata));
                // The writer emits the continuation marker. Read the directory
                // from the fixture independently of the adapter's file reads.
                let body = start + metadata;
                let message = arrow_ipc::root_as_message(
                    &bytes[usize::try_from(start + 8).unwrap()..usize::try_from(body).unwrap()],
                )
                .unwrap();
                let batch = message.header_as_record_batch().unwrap();
                assert_eq!(batch.length(), 32);
                if projection.contains(&0) {
                    // Only the integer's validity and values have buffers.
                    // Repeating its ordinal must not cause a second read.
                    for buf in batch.buffers().unwrap().iter().take(2) {
                        if buf.length() > 0 {
                            wanted.push((
                                body + u64::try_from(buf.offset()).unwrap(),
                                u64::try_from(buf.length()).unwrap(),
                            ));
                        }
                    }
                }
            }
            let actual = (0..expected.len())
                .map(|_| reader.next().unwrap().unwrap())
                .collect::<Vec<_>>();
            assert!(reader.next().unwrap().is_none());
            drop(reader);
            for (result, original) in actual.iter().zip(&expected) {
                assert_eq!(&**result, &original.project(projection).unwrap());
            }
            assert_eq!(*observed.lock().unwrap(), wanted);
            assert!(pool.snapshot().reserved_bytes > 0);
            drop(actual);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn native_owned_ipc_projected_file_can_skip_an_oversized_sibling_under_one_grant() {
    let input = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![42])) as ArrayRef),
        (
            "text",
            Arc::new(StringArray::from(vec!["x".repeat(1 << 20)])) as ArrayRef,
        ),
    ])
    .unwrap();
    for stream in [false, true] {
        let fixture = Fixture::new(&encode(std::slice::from_ref(&input), stream, None, false));
        for projection in [&[0][..], &[1], &[0, 1]] {
            let pool = LiveMemoryPool::new(256 << 10).unwrap();
            let mut reader = open(&fixture, &pool, &CancellationToken::default(), projection);
            let result = reader.next();
            assert!(reader.next().unwrap().is_none());
            drop(reader);
            if !stream && projection == [0] {
                let batch = result.unwrap().unwrap();
                assert_eq!(&*batch, &input.project(projection).unwrap());
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("memory reservation denied")
                );
            }
            assert_eq!(pool.snapshot().reserved_bytes, 0);
            assert!(pool.snapshot().peak_reserved_bytes <= pool.snapshot().limit_bytes);
        }
    }
}

fn dictionary(values: &[&str], keys: Vec<Option<i8>>) -> RecordBatch {
    let array = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(keys),
        Arc::new(StringArray::from(values.to_vec())),
    )
    .unwrap();
    RecordBatch::try_from_iter([("label", Arc::new(array) as ArrayRef)]).unwrap()
}

#[test]
fn native_owned_ipc_dictionary_replacement_and_deltas_survive_reader_drop() {
    let expected = vec![
        dictionary(&["alpha", "β"], vec![Some(1), None, Some(0)]),
        dictionary(&["alpha", "β", "γ"], vec![Some(2), Some(0), None]),
        dictionary(&["replacement", "tail"], vec![Some(0), None, Some(1)]),
    ];
    for delta in [false, true] {
        for compression in [
            None,
            Some(CompressionType::LZ4_FRAME),
            Some(CompressionType::ZSTD),
        ] {
            let fixture = Fixture::new(&encode(&expected, true, compression, delta));
            let pool = LiveMemoryPool::new(32 << 20).unwrap();
            let mut reader = open(&fixture, &pool, &CancellationToken::default(), &[0]);
            let mut actual = Vec::new();
            while let Some(batch) = reader.next().unwrap() {
                actual.push(batch);
            }
            drop(reader);
            for (actual, expected) in actual.iter().zip(&expected) {
                assert_eq!(&**actual, expected);
            }
            assert_eq!(actual.len(), expected.len());
            drop(actual);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
    // Projected records still depend on the complete file dictionary.
    let extra = RecordBatch::try_from_iter([
        (
            "unused",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
        ("label", expected[0].column(0).clone()),
    ])
    .unwrap();
    for (input, key) in [(&expected[0], 0), (&extra, 1)] {
        let fixture = Fixture::new(&encode(std::slice::from_ref(input), false, None, false));
        let pool = LiveMemoryPool::new(1 << 20).unwrap();
        let mut reader = open(&fixture, &pool, &CancellationToken::default(), &[key]);
        let batch = reader.next().unwrap().unwrap();
        drop(reader);
        assert_eq!(&*batch, &expected[0]);
        drop(batch);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_owned_ipc_denial_cancellation_and_source_change_are_terminal_and_refund() {
    let expected = batches();
    let all = &[0, 1, 2][..];
    let compressed = Some(CompressionType::ZSTD);
    for (stream, projection, compression) in [
        (false, all, compressed),
        (false, &[][..], compressed),
        (false, &[1][..], compressed),
        (false, &[1][..], None),
        (true, all, compressed),
    ] {
        for cause in ["denial", "cancellation", "mutation"] {
            let fixture = Fixture::new(&encode(&expected, stream, compression, false));
            let pool = LiveMemoryPool::new(8 << 20).unwrap();
            let token = CancellationToken::default();
            let mut reader = open(&fixture, &pool, &token, projection);
            let retained = reader.next().unwrap().unwrap();
            let pressure = if cause == "denial" {
                Some(
                    pool.reserve(pool.snapshot().limit_bytes - pool.snapshot().reserved_bytes)
                        .unwrap(),
                )
            } else {
                None
            };
            if cause == "cancellation" {
                token.cancel();
            }
            if cause == "mutation" {
                fs::write(&fixture.0, b"changed").unwrap();
            }
            let error = reader.next().unwrap_err();
            if cause == "denial" {
                assert!(error.to_string().contains("memory reservation denied"));
            }
            if cause == "cancellation" {
                assert_eq!(error, token.check().unwrap_err());
            }
            assert!(reader.next().unwrap().is_none());
            drop(pressure);
            drop(reader);
            assert_eq!(&*retained, &expected[0].project(projection).unwrap());
            assert!(pool.snapshot().reserved_bytes > 0);
            drop(retained);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn native_owned_ipc_discovery_and_truncated_message_fail_without_leaked_credits() {
    let expected = batches();
    let bytes = encode(&expected, true, None, false);
    let fixture = Fixture::new(&bytes);
    let pool = LiveMemoryPool::new(4 << 20).unwrap();
    let token = CancellationToken::default();
    let input = fixture.open(&pool, &token);
    let metadata = discover(&input, &pool, &token).unwrap();
    let Layout::Stream { start } = metadata.layout else {
        unreachable!()
    };
    let (_, _, body_start) = header(&input, start).unwrap().unwrap();
    drop(metadata);
    drop(input);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
    for length in [
        0,
        1,
        4,
        7,
        usize::try_from(start + 1).unwrap(),
        usize::try_from(body_start + 1).unwrap(),
    ] {
        let truncated = Fixture::new(&bytes[..length]);
        let input = truncated.open(&pool, &token);
        if let Ok(metadata) = discover(&input, &pool, &token) {
            let mut reader = Reader::new(input, metadata, &[0], &pool, &token, false).unwrap();
            assert!(reader.next().is_err());
            assert!(reader.next().unwrap().is_none());
        } else {
            drop(input);
        }
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
    let input = fixture.open(&pool, &token);
    let pressure = pool
        .reserve(pool.snapshot().limit_bytes - pool.snapshot().reserved_bytes)
        .unwrap();
    assert!(discover(&input, &pool, &token).is_err());
    drop(pressure);
    drop(input);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

#[test]
fn native_owned_ipc_complete_ingestion_keeps_schema_and_payload_through_prefetch() {
    let expected = native_batches();
    for stream in [false, true] {
        let fixture = Fixture::new(&encode(
            &expected,
            stream,
            Some(CompressionType::ZSTD),
            false,
        ));
        for parallelism in [1, 4] {
            let pool = LiveMemoryPool::new(16 << 20).unwrap();
            let token = CancellationToken::default();
            let source = super::super::LocalColumnarSource::admit_complete(
                &fixture.0,
                "arrow-ipc",
                false,
                &pool,
                &token,
            )
            .unwrap();
            let weak = Arc::downgrade(&source);
            let ingest = source
                .complete_ingest_stream(None, &pool, &token)
                .unwrap()
                .with_prefetch(parallelism, &token)
                .unwrap();
            drop(source);
            let (metadata, _, mut reader) = ingest.into_parts();
            let first = reader.next().unwrap().unwrap();
            drop(reader);
            drop(metadata);
            assert!(weak.upgrade().is_some());
            assert_eq!(&*first, &expected[0]);
            drop(first);
            assert!(weak.upgrade().is_none());
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn source_binding_retains_one_projected_schema_across_ipc_batches_and_reader_drop() {
    use crate::resident_session::ResidentVortexSession;
    use crate::universal_format_io::demanded::{LocalColumnarSource, LocalReadMetrics, generic};
    use shardloom_plan::{ProjectionRequest, SourceDemand};
    let expected = native_batches();
    for stream in [false, true] {
        let fixture = Fixture::new(&encode(&expected, stream, None, false));
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let token = CancellationToken::default();
        let source =
            LocalColumnarSource::admit_complete(&fixture.0, "arrow-ipc", false, &memory, &token)
                .unwrap();
        let mut held = vec![];
        for field in [0, 1] {
            let demand = SourceDemand {
                projection: ProjectionRequest::Columns(vec![
                    shardloom_core::ColumnRef::new(if field == 0 { "n" } else { "text" }).unwrap(),
                ]),
                ..Default::default()
            };
            let prepared = source.prepare(&demand, &session, &token).unwrap();
            let metrics = Arc::new(LocalReadMetrics::default());
            let mut reader = generic::Reader::new();
            let mut batches = Vec::new();
            while let Some((batch, first)) = reader
                .next_preparation(&prepared, &metrics, &memory, &token)
                .unwrap()
            {
                assert_eq!(first, batches.len() as u64 * 32);
                let projected = expected[batches.len()].project(&[field]).unwrap();
                assert_eq!(*batch, projected);
                batches.push(batch);
            }
            assert_eq!(batches.len(), 3);
            assert_eq!(
                reader
                    .report(&prepared, &metrics)
                    .unwrap()
                    .projected_columns,
                1
            );
            assert!(
                batches
                    .iter()
                    .all(|b| Arc::ptr_eq(batches[0].schema_ref(), b.schema_ref()))
            );
            held.push(batches.pop().unwrap());
        }
        drop((source, session));
        assert!(memory.snapshot().reserved_bytes > 0);
        for (field, batch) in held.iter().enumerate() {
            assert_eq!(**batch, expected[2].project(&[field]).unwrap());
        }
        drop(held);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn native_owned_ipc_prefix_reports_full_physical_decode_and_zero_prefix_does_no_read() {
    let expected = native_batches();
    for stream in [false, true] {
        let fixture = Fixture::new(&encode(&expected, stream, None, false));
        for limit in [0, 2] {
            let pool = LiveMemoryPool::new(16 << 20).unwrap();
            let token = CancellationToken::default();
            let source = super::super::LocalColumnarSource::admit_complete(
                &fixture.0,
                "arrow-ipc",
                false,
                &pool,
                &token,
            )
            .unwrap();
            let prepared = super::super::PreparedColumnarSource {
                region_selection: None,
                prefer_dictionary_on_miss: false,
                source,
                projection: vec![0],
                row_groups: vec![],
                indexed_file_batches: None,
                scope: crate::universal_format_io::demanded::evidence::Scope::Scan,
                max_rows: Some(limit),
                metadata: pool.reserve(0).unwrap(),
            };
            let metrics = Arc::new(super::super::LocalReadMetrics::default());
            let mut reader = super::super::generic::Reader::new();
            let actual = reader
                .next_preparation(&prepared, &metrics, &pool, &token)
                .unwrap();
            if limit == 0 {
                assert!(actual.is_none());
            } else {
                assert_eq!(
                    &*actual.unwrap().0,
                    &expected[0].project(&[0]).unwrap().slice(0, 2)
                );
            }
            assert!(
                reader
                    .next_preparation(&prepared, &metrics, &pool, &token)
                    .unwrap()
                    .is_none()
            );
            let report = reader.report(&prepared, &metrics).unwrap();
            assert_eq!(report.rows_decoded, if limit == 0 { 0 } else { 32 });
            assert_eq!(report.adaptive_decode.completed_windows, 0);
            if limit == 0 {
                assert_eq!(report.data_read_bytes, 0);
            }
            drop(reader);
            drop(prepared);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn native_owned_ipc_shared_reader_admits_small_messages_and_rejects_oversized_physical_units() {
    let small = RecordBatch::try_from_iter([(
        "n",
        Arc::new(Int64Array::from_iter_values(0..16)) as ArrayRef,
    )])
    .unwrap();
    let large = RecordBatch::try_from_iter([(
        "text",
        Arc::new(StringArray::from(vec!["x".repeat(1 << 20)])) as ArrayRef,
    )])
    .unwrap();
    for stream in [false, true] {
        for (expected, admitted) in [(&small, true), (&large, false)] {
            let fixture =
                Fixture::new(&encode(std::slice::from_ref(expected), stream, None, false));
            let pool = LiveMemoryPool::new(256 << 10).unwrap();
            let token = CancellationToken::default();
            let source = super::super::LocalColumnarSource::admit_complete(
                &fixture.0,
                "arrow-ipc",
                false,
                &pool,
                &token,
            )
            .unwrap();
            let ingest = source.complete_ingest_stream(None, &pool, &token).unwrap();
            let (metadata, _, mut reader) = ingest.into_parts();
            if admitted {
                let batch = reader.next().unwrap().unwrap();
                assert_eq!(&*batch, expected);
                assert!(reader.next().is_none());
            } else {
                let error = reader.next().unwrap().unwrap_err();
                assert!(
                    source_error(error)
                        .to_string()
                        .contains("memory reservation denied")
                );
                assert!(reader.next().is_none());
            }
            drop(reader);
            drop(metadata);
            drop(source);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
            assert!(pool.snapshot().peak_reserved_bytes <= pool.snapshot().limit_bytes);
        }
    }
}
