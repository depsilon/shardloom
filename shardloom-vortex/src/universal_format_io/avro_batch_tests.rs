//! Literal OCF fixtures keep framing checks independent of the provider writer.

use arrow_array::{Array, Int64Array, RecordBatch, StringArray};
use arrow_avro::{
    compression::CompressionCodec,
    reader::{BlockMemoryReservation, DecoderMemory, DecoderMemoryReservation, ReaderBuilder},
};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use std::{
    io::{BufReader, Cursor},
    sync::{Arc, Mutex},
};

const SYNC: [u8; 16] = *b"0123456789abcdef";
const LONG: &str = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}"#;
const NULL: &str = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"null"}]}"#;

fn long(value: i64, out: &mut Vec<u8>) {
    let mut encoded = u64::from_ne_bytes(((value << 1) ^ (value >> 63)).to_ne_bytes());
    while encoded >= 128 {
        out.push(u8::try_from(encoded & 127).unwrap() | 128);
        encoded >>= 7;
    }
    out.push(u8::try_from(encoded).unwrap());
}

fn bytes(value: &[u8], out: &mut Vec<u8>) {
    long(i64::try_from(value.len()).unwrap(), out);
    out.extend_from_slice(value);
}

fn header(schema: &str) -> Vec<u8> {
    let mut out = b"Obj\x01".to_vec();
    long(1, &mut out);
    bytes(b"avro.schema", &mut out);
    bytes(schema.as_bytes(), &mut out);
    long(0, &mut out);
    out.extend_from_slice(&SYNC);
    out
}

fn block(count: i64, payload: &[u8], out: &mut Vec<u8>) {
    long(count, out);
    bytes(payload, out);
    out.extend_from_slice(&SYNC);
}

#[test]
fn avro_zero_byte_records_preserve_declared_rows_across_blocks() {
    let mut input = header(NULL);
    block(5, &[], &mut input);
    block(0, &[], &mut input);
    block(7, &[], &mut input);
    let reader = ReaderBuilder::new()
        .with_batch_size(3)
        .build(Cursor::new(input))
        .unwrap();
    let batches = reader.collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 12);
    assert!(batches.iter().all(|batch| batch.num_rows() <= 3));
    for batch in batches {
        assert_eq!(batch.column(0).logical_null_count(), batch.num_rows());
    }
}

#[test]
fn avro_partial_block_at_eof_is_an_error() {
    let prefix = header(LONG);
    let mut complete = prefix.clone();
    block(1, &[2], &mut complete);
    for end in prefix.len() + 1..complete.len() {
        let reader = ReaderBuilder::new()
            .build(Cursor::new(complete[..end].to_vec()))
            .unwrap();
        assert!(reader.collect::<Result<Vec<_>, _>>().is_err(), "end={end}");
    }
    let mut partial_count = prefix;
    partial_count.push(128);
    assert!(
        ReaderBuilder::new()
            .build(Cursor::new(partial_count))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .is_err()
    );
}

#[test]
fn avro_block_sync_mismatch_is_an_error() {
    let mut input = header(LONG);
    block(1, &[2], &mut input);
    *input.last_mut().unwrap() ^= 1;
    let reader = ReaderBuilder::new().build(Cursor::new(input)).unwrap();
    assert!(reader.collect::<Result<Vec<_>, _>>().is_err());
}

#[test]
fn avro_fragmented_blocks_preserve_all_values() {
    let mut input = header(LONG);
    for start in [0, 11] {
        let mut payload = Vec::new();
        for value in start..start + 11 {
            long(value, &mut payload);
        }
        block(11, &payload, &mut input);
    }
    for capacity in [1, 2, 3, 7, 16, 17, 8192] {
        let reader = ReaderBuilder::new()
            .with_batch_size(5)
            .build(BufReader::with_capacity(capacity, Cursor::new(&input)))
            .unwrap();
        assert_eq!(reader.avro_header().sync(), SYNC);
        let mut expected = 0;
        for batch in reader {
            let batch = batch.unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for &value in values.values() {
                assert_eq!(value, expected);
                expected += 1;
            }
        }
        assert_eq!(expected, 22);
    }
}

#[test]
fn avro_batch_controls_shrink_real_buffers_and_preserve_held_rows() {
    let mut input = header(LONG);
    for start in [0, 2500] {
        let mut payload = Vec::new();
        for value in start..start + 2500 {
            long(value, &mut payload);
        }
        block(2500, &payload, &mut input);
    }
    let mut reader = ReaderBuilder::new()
        .with_batch_size(2048)
        .build(BufReader::with_capacity(3, Cursor::new(input)))
        .unwrap();
    assert!(reader.set_batch_size(0).is_err());
    let first = reader.next().unwrap().unwrap();
    reader.set_batch_size(4).unwrap();
    let second = reader.next().unwrap().unwrap();
    reader.set_batch_size(64).unwrap();
    let third = reader.next().unwrap().unwrap();
    assert_eq!(
        (first.num_rows(), second.num_rows(), third.num_rows()),
        (2048, 4, 64)
    );
    assert!(second.get_array_memory_size() < first.get_array_memory_size() / 4);
    assert!(third.get_array_memory_size() > second.get_array_memory_size());
    let mut batches = vec![first, second, third];
    for limit in [1, 100, 2, usize::MAX] {
        reader.set_batch_size(limit).unwrap();
        let batch = reader.next().unwrap().unwrap();
        assert!(batch.num_rows() <= limit.min(2048));
        batches.push(batch);
    }
    batches.extend(reader.collect::<Result<Vec<_>, _>>().unwrap());
    let mut expected = 0;
    for batch in batches {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        for &value in values.values() {
            assert_eq!(value, expected);
            expected += 1;
        }
    }
    assert_eq!(expected, 5000);
}

#[test]
fn avro_inconsistent_record_counts_fail_and_reader_does_not_retry() {
    for (count, payload) in [(0, vec![2]), (1, vec![2, 4]), (2, vec![2])] {
        let mut input = header(LONG);
        block(count, &payload, &mut input);
        let mut reader = ReaderBuilder::new().build(Cursor::new(input)).unwrap();
        assert!(reader.next().unwrap().is_err());
        assert!(reader.next().is_none());
        assert!(reader.set_batch_size(1).is_err());
    }
    let mut reader = ReaderBuilder::new()
        .with_batch_size(3)
        .build(Cursor::new(header(LONG)))
        .unwrap();
    assert!(reader.set_batch_size(0).is_err());
    reader.set_batch_size(usize::MAX).unwrap();
    assert!(reader.next().is_none());
    assert!(
        ReaderBuilder::new()
            .with_batch_size(0)
            .build(Cursor::new(header(LONG)))
            .is_err()
    );
}

#[derive(Debug)]
struct Credit(Mutex<MemoryLease>);

#[derive(Debug)]
struct Records(LiveMemoryPool);

#[derive(Debug)]
struct RecordCredit {
    _credit: MemoryLease,
}

impl DecoderMemoryReservation for RecordCredit {}

impl DecoderMemory for Records {
    fn reserve(
        &self,
        bytes: usize,
    ) -> Result<Box<dyn DecoderMemoryReservation>, arrow_schema::ArrowError> {
        self.0
            .reserve(u64::try_from(bytes).unwrap())
            .map(|credit| {
                Box::new(RecordCredit { _credit: credit }) as Box<dyn DecoderMemoryReservation>
            })
            .map_err(|error| arrow_schema::ArrowError::ExternalError(Box::new(error)))
    }
}

#[test]
fn avro_record_payload_and_block_owners_remain_independent() {
    for codec in [
        None,
        Some(CompressionCodec::Deflate),
        Some(CompressionCodec::Snappy),
    ] {
        let input = compressed(codec);
        let pool = LiveMemoryPool::new(4 << 20).unwrap();
        let mut reader = ReaderBuilder::new()
            .with_batch_size(1)
            .with_block_memory_reservation(Arc::new(Credit(Mutex::new(pool.reserve(0).unwrap()))))
            .with_decoder_memory(Arc::new(Records(pool.clone())))
            .build(Cursor::new(input))
            .unwrap();
        let header = reader.avro_header().clone();
        let schema = reader.schema();
        let schema_owner = reader.schema_memory_reservation().unwrap();
        let structure_bytes = pool.snapshot().reserved_bytes;
        assert_eq!(reader.prepare_next_block().unwrap(), 4);
        let block_bytes = pool.snapshot().reserved_bytes - structure_bytes;
        let mut held = Vec::new();
        for _ in 0..4 {
            let batch = reader.next().unwrap().unwrap();
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(values.value(0), "large 東京 value".repeat(3000));
            held.push(batch);
        }
        let with_block = pool.snapshot().reserved_bytes;
        assert!(with_block > block_bytes + structure_bytes);
        drop(reader);
        assert_eq!(pool.snapshot().reserved_bytes, with_block - block_bytes);
        drop(header);
        assert!(pool.snapshot().reserved_bytes < with_block - block_bytes);
        let slice = held[0].slice(0, 1);
        drop(held);
        assert!(pool.snapshot().reserved_bytes > 0);
        assert_eq!(
            slice
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .value(0),
            "large 東京 value".repeat(3000)
        );
        drop(slice);
        assert!(pool.snapshot().reserved_bytes > 0);
        assert_eq!(schema.field(0).name(), "text");
        drop((schema, schema_owner));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn avro_projection_checks_nullable_tags_and_boolean_bytes_in_source_order() {
    for (dtype, body, diagnostic) in [
        (r#"["null","long"]"#, &[4, 0][..], "union branch"),
        (r#"["long","null"]"#, &[1][..], "union branch"),
        (r#"["null","string"]"#, &[4, 0][..], "union branch"),
        (r#""boolean""#, &[2][..], "boolean"),
    ] {
        let schema = format!(
            r#"{{"type":"record","name":"r","fields":[{{"name":"x","type":{dtype}}},{{"name":"id","type":"long"}}]}}"#
        );
        let mut input = header(&schema);
        let mut payload = body.to_vec();
        long(123, &mut payload);
        block(1, &payload, &mut input);
        for projection in [None, Some(vec![0]), Some(vec![1])] {
            let mut builder = ReaderBuilder::new();
            if let Some(indices) = projection {
                builder = builder.with_projection(indices);
            }
            let mut reader = builder.build(Cursor::new(&input)).unwrap();
            let error = reader.next().unwrap().unwrap_err();
            assert!(error.to_string().contains(diagnostic), "{dtype} {error}");
            assert!(reader.next().is_none());
        }
    }
}

#[test]
fn avro_sized_collections_keep_projection_boundaries_and_first_errors() {
    const LIST: &str = r#"{"type":"array","items":"boolean"}"#;
    const MAP: &str = r#"{"type":"map","values":"boolean"}"#;
    const NESTED: &str = r#"{"type":"array","items":["null","long"]}"#;
    const EMPTY: &str = r#"{"type":"array","items":{"type":"record","name":"empty","fields":[{"name":"n","type":"null"},{"name":"z","type":{"type":"fixed","name":"zero","size":0}}]}}"#;
    let rows: &[(&str, &[u8], Option<&str>)] = &[
        // An ordinary block, two sized elements, then the list terminator.
        (LIST, &[2, 1, 3, 4, 1, 0, 0], None),
        (MAP, &[1, 6, 2, b'k', 1, 0], None),
        (NESTED, &[3, 6, 0, 2, 18, 0], None),
        (EMPTY, &[2, 3, 0, 0], None),
        (EMPTY, &[3, 2, 0, 0], Some("declared 1 bytes")),
        (LIST, &[1, 1, 0], Some("Block size cannot be negative")),
        (LIST, &[1, 2, 7, 0], Some("boolean byte 7")),
        (MAP, &[1, 6, 2, b'k', 7, 0], Some("boolean byte 7")),
        (NESTED, &[1, 2, 4, 0], Some("union branch")),
        // The next field must never supply bytes to an unfinished block.
        (LIST, &[3, 2, 1, 0], Some("EOF")),
        (MAP, &[1, 4, 2, b'k', 0], Some("EOF")),
        (LIST, &[1, 4, 1, 0, 0], Some("declared 2 bytes")),
        (MAP, &[1, 8, 2, b'k', 0, 0, 0], Some("declared 4 bytes")),
    ];
    for &(dtype, body, diagnostic) in rows {
        let schema = format!(
            r#"{{"type":"record","name":"r","fields":[{{"name":"x","type":{dtype}}},{{"name":"id","type":"long"}},{{"name":"last","type":"boolean"}}]}}"#
        );
        let mut input = header(&schema);
        let mut payload = body.to_vec();
        long(-123, &mut payload);
        // A second error after the projection cannot replace the first.
        payload.push(if diagnostic.is_some() { 9 } else { 1 });
        block(1, &payload, &mut input);
        let mut expected_error = None;
        for projection in [None, Some(vec![0]), Some(vec![1])] {
            let pool = LiveMemoryPool::new(4 << 20).unwrap();
            let mut builder = ReaderBuilder::new()
                .with_block_memory_reservation(Arc::new(Credit(Mutex::new(
                    pool.reserve(0).unwrap(),
                ))))
                .with_decoder_memory(Arc::new(Records(pool.clone())));
            if let Some(indices) = projection {
                builder = builder.with_projection(indices);
            }
            let mut reader = builder
                .build(BufReader::with_capacity(3, Cursor::new(&input)))
                .unwrap();
            let batch = reader.next().unwrap();
            if let Some(expected) = diagnostic {
                let error = batch.unwrap_err().to_string();
                assert!(error.contains(expected), "{dtype} {body:?} {error}");
                assert_eq!(&error, expected_error.get_or_insert_with(|| error.clone()));
            } else {
                let batch = batch.unwrap();
                assert_eq!(batch.num_rows(), 1);
                if dtype == EMPTY
                    && let Some(column) = batch.column_by_name("x")
                {
                    let list = column
                        .as_any()
                        .downcast_ref::<arrow_array::ListArray>()
                        .unwrap();
                    assert_eq!(list.value_length(0), 3);
                    let record = list
                        .values()
                        .as_any()
                        .downcast_ref::<arrow_array::StructArray>()
                        .unwrap();
                    assert_eq!(record.column(0).len(), 3);
                    assert_eq!(record.column(1).len(), 3);
                }
                if let Some(column) = batch.column_by_name("id") {
                    assert_eq!(
                        column
                            .as_any()
                            .downcast_ref::<Int64Array>()
                            .unwrap()
                            .value(0),
                        -123
                    );
                }
            }
            assert!(reader.next().is_none());
            drop(reader);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn avro_int_checks_the_same_range_in_hidden_and_selected_fields() {
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"x","type":"int"},{"name":"id","type":"long"}]}"#;
    for (encoded, expected) in [
        (&[0x80, 0][..], Some(0)),
        (&[0x80, 0x80, 0x80, 0x80, 0], Some(0)),
        (&[0xff, 0xff, 0xff, 0xff, 0x0f], Some(i32::MIN)),
        (&[0xfe, 0xff, 0xff, 0xff, 0x0f], Some(i32::MAX)),
        (&[0x80, 0x80, 0x80, 0x80, 0x10], None),
        (&[0x80, 0x80, 0x80, 0x80, 0x80, 0], None),
        (
            &[0xff, 0xff, 0xff, 0xff, 0x8f, 0x80, 0x80, 0x80, 0x80, 0],
            None,
        ),
        (&[0x80; 10], None),
    ] {
        let mut payload = encoded.to_vec();
        long(93, &mut payload);
        let mut input = header(schema);
        block(1, &payload, &mut input);
        let read = |columns| {
            let mut reader = ReaderBuilder::new()
                .with_projection(columns)
                .build(Cursor::new(&input))
                .unwrap();
            let result = reader.next().unwrap();
            assert!(reader.next().is_none());
            result
        };
        let all = read(vec![0, 1]);
        let only_id = read(vec![1]);
        if let Some(expected) = expected {
            let all = all.unwrap();
            let projected = only_id.unwrap();
            assert_eq!(
                all.column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int32Array>()
                    .unwrap()
                    .value(0),
                expected
            );
            assert_eq!(all.project(&[1]).unwrap(), projected);
            assert_eq!(
                projected
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                93
            );
        } else {
            let full = all.unwrap_err().to_string();
            assert!(full.contains("varint"), "{full}");
            assert_eq!(full, only_id.unwrap_err().to_string());
        }
    }
}

#[test]
fn avro_hidden_runs_keep_nullable_order_and_record_boundaries() {
    const SCHEMA: &str = r#"{"type":"record","name":"r","fields":[
        {"name":"a","type":"long"},{"name":"b","type":"long"},
        {"name":"c","type":["null","long"]},{"name":"d","type":["null","long"]},
        {"name":"e","type":["long","null"]},{"name":"id","type":"long"},
        {"name":"f","type":"string"},{"name":"g","type":"bytes"},
        {"name":"tail","type":"long"}]}"#;
    let mut input = header(SCHEMA);
    for id in 0..12 {
        let mut payload = Vec::new();
        long(i64::MIN, &mut payload);
        long(i64::MAX, &mut payload);
        for (branch, null) in [(id % 2, 0), (1 - id % 2, 0), (id % 2, 1)] {
            // A valid long form of a small tag must consume both bytes.
            payload.extend_from_slice(&[if branch == 0 { 128 } else { 130 }, 0]);
            if branch != null {
                long(-id, &mut payload);
            }
        }
        long(id, &mut payload);
        bytes("μηδέν".as_bytes(), &mut payload);
        bytes(&[0, 255], &mut payload);
        long(id + 10, &mut payload);
        block(1, &payload, &mut input);
    }
    let decode = |projection: Option<Vec<usize>>| {
        let mut builder = ReaderBuilder::new().with_batch_size(3);
        if let Some(indices) = projection {
            builder = builder.with_projection(indices);
        }
        builder
            .build(Cursor::new(&input))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
    };
    let full = decode(None);
    assert_eq!(full.iter().map(RecordBatch::num_rows).sum::<usize>(), 12);
    for columns in [vec![8, 5], vec![4, 3, 0], vec![6], vec![2, 7]] {
        let view = decode(Some(columns.clone()));
        assert_eq!(view.len(), full.len());
        for (selected, all) in view.iter().zip(&full) {
            assert_eq!(*selected, all.project(&columns).unwrap());
        }
    }
}

#[test]
fn avro_long_runs_stop_at_projection_boundaries_and_reject_the_first_bad_value() {
    let fields = (0..20)
        .map(|i| format!(r#"{{"name":"v{i}","type":"long"}}"#))
        .collect::<Vec<_>>()
        .join(",");
    let schema = format!(r#"{{"type":"record","name":"r","fields":[{fields}]}}"#);
    let mut input = header(&schema);
    for group in 0..3 {
        let mut payload = Vec::new();
        for row in 0..7 {
            for field in 0..20 {
                let value = match (field + row + group) % 18 {
                    4 => i64::MIN,
                    8 => i64::MAX,
                    13 => -600_000,
                    _ => row * 256 + field,
                };
                long(value, &mut payload);
            }
        }
        block(7, &payload, &mut input);
    }
    let read = |input: &[u8], columns| {
        ReaderBuilder::new()
            .with_batch_size(5)
            .with_projection(columns)
            .build(Cursor::new(input))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
    };
    let all = read(&input, (0..20).collect()).unwrap();
    assert_eq!(all.iter().map(RecordBatch::num_rows).sum::<usize>(), 21);
    for columns in [vec![19, 0], vec![5, 14], vec![0], vec![19]] {
        let selected = read(&input, columns.clone()).unwrap();
        assert_eq!(selected.len(), all.len());
        for (part, full) in selected.iter().zip(&all) {
            assert_eq!(*part, full.project(&columns).unwrap());
        }
    }
    for bad in [0, 4, 7, 8, 9, 15, 18, 19] {
        let mut broken = header(&schema);
        let mut payload = vec![0; bad];
        payload.extend_from_slice(&[0xff; 9]);
        payload.push(2);
        payload.resize(29, 0); // Nineteen one-byte values and the malformed ten-byte value.
        block(1, &payload, &mut broken);
        for indices in [vec![0], vec![19], (0..20).collect()] {
            let error = read(&broken, indices).unwrap_err();
            assert!(error.to_string().contains("bad varint"), "{bad} {error}");
        }
    }
}

#[test]
fn avro_record_growth_denial_is_terminal_and_precedes_later_field_error() {
    let schema = r#"{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"later","type":"string"}]}"#;
    let mut input = header(schema);
    block(1, &[2], &mut input); // The first field is valid; the later string is truncated.
    let pool = LiveMemoryPool::new(1 << 20).unwrap();
    let mut reader = ReaderBuilder::new()
        .with_decoder_memory(Arc::new(Records(pool.clone())))
        .build(Cursor::new(input))
        .unwrap();
    // Admit header/schema preparation first, then leave the record builder its
    // original one-byte headroom. This remains a record-growth admission test.
    let snapshot = pool.snapshot();
    let pressure = pool
        .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 1)
        .unwrap();
    assert!(
        reader
            .next()
            .unwrap()
            .unwrap_err()
            .to_string()
            .contains("memory reservation denied")
    );
    assert!(reader.next().is_none());
    drop(reader);
    assert_eq!(pool.snapshot().reserved_bytes, pressure.bytes());
    drop(pressure);
    assert_eq!(pool.snapshot().reserved_bytes, 0);
}

impl BlockMemoryReservation for Credit {
    fn resize(&self, bytes: usize) -> Result<(), arrow_schema::ArrowError> {
        self.0
            .lock()
            .unwrap()
            .resize(u64::try_from(bytes).unwrap())
            .map_err(|error| arrow_schema::ArrowError::ExternalError(Box::new(error)))
    }
}

fn compressed(codec: Option<CompressionCodec>) -> Vec<u8> {
    let batch = RecordBatch::try_from_iter([(
        "text",
        Arc::new(StringArray::from(vec![
            "large 東京 value".repeat(3000);
            4
        ])) as arrow_array::ArrayRef,
    )])
    .unwrap();
    let mut writer = arrow_avro::writer::WriterBuilder::new(batch.schema().as_ref().clone())
        .with_compression(codec)
        .build::<_, arrow_avro::writer::format::AvroOcfFormat>(Vec::new())
        .unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    writer.into_inner()
}

#[test]
fn avro_block_storage_is_owned_across_small_batches_and_released_at_end() {
    for codec in [
        None,
        Some(CompressionCodec::Deflate),
        Some(CompressionCodec::Snappy),
    ] {
        let input = compressed(codec);
        let pool = LiveMemoryPool::new(2 << 20).unwrap();
        let credit = Arc::new(Credit(Mutex::new(pool.reserve(0).unwrap())));
        let mut reader = ReaderBuilder::new()
            .with_batch_size(4)
            .with_block_memory_reservation(credit.clone())
            .build(BufReader::with_capacity(4096, Cursor::new(input)))
            .unwrap();
        assert_eq!(reader.prepare_next_block().unwrap(), 4);
        let retained = pool.snapshot().reserved_bytes;
        assert!(retained >= 4 * 3000 * 14, "{codec:?}: {retained}");
        assert_eq!(reader.prepare_next_block().unwrap(), 4);
        assert_eq!(pool.snapshot().reserved_bytes, retained);
        let mut batches = Vec::new();
        for remaining in (1..=4).rev() {
            assert_eq!(reader.prepare_next_block().unwrap(), remaining);
            reader.set_batch_size(1).unwrap();
            batches.push(reader.next().unwrap().unwrap());
            assert_eq!(pool.snapshot().reserved_bytes, retained);
        }
        assert_eq!(reader.prepare_next_block().unwrap(), 0);
        assert!(reader.next().is_none());
        assert_eq!(pool.snapshot().reserved_bytes, 0);
        drop((reader, credit));
        for batch in batches {
            let values = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            assert_eq!(values.len(), 1);
            assert_eq!(values.value(0), "large 東京 value".repeat(3000));
        }
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

fn compressed_longs(codec: &[u8]) -> Vec<u8> {
    let mut input = b"Obj\x01".to_vec();
    long(2, &mut input);
    bytes(b"avro.schema", &mut input);
    bytes(LONG.as_bytes(), &mut input);
    bytes(b"avro.codec", &mut input);
    bytes(codec, &mut input);
    long(0, &mut input);
    input.extend_from_slice(&SYNC);
    input
}

#[test]
fn avro_synchronous_reader_lends_only_the_complete_compressed_input() {
    // Decoded bytes are [1, 0, 2]. A full payload and its sync can stay
    // with the input. A split sync still needs independent storage.
    let valid = [3, 8, 1, 0, 2, 0x10, 0x8d, 0xd2, 9];
    let mut data = compressed_longs(b"snappy");
    let header = data.len();
    block(3, &valid, &mut data);
    let frame = data.len() - header;
    block(3, &valid, &mut data);
    let spec = arrow_avro::reader::read_header_info(Cursor::new(&data)).unwrap();
    for (capacity, budget, peak) in [
        (2 * frame, 3, Some(3)),
        (frame, 3, Some(3)),
        (frame - 1, 2, None),
        (frame - 1, 3, None),
        (frame - 1, 12, Some(12)),
        (frame, 2, None),
        (4, 32, Some(16)),
    ] {
        let pool = LiveMemoryPool::new(budget).unwrap();
        let credit = Arc::new(Credit(Mutex::new(pool.reserve(0).unwrap())));
        let mut reader = ReaderBuilder::new()
            .with_block_memory_reservation(credit)
            .with_batch_size(1)
            .build_with_header(
                BufReader::with_capacity(capacity, Cursor::new(&data[header..])),
                &spec,
            )
            .unwrap();
        if let Some(wanted) = peak {
            let mut saved = Vec::new();
            for rows in [3, 2, 1, 3, 2, 1] {
                assert_eq!(reader.prepare_next_block().unwrap(), rows);
                assert_eq!(pool.snapshot().reserved_bytes, 3);
                saved.push(reader.next().unwrap().unwrap());
            }
            assert_eq!(reader.prepare_next_block().unwrap(), 0);
            assert_eq!(pool.snapshot().peak_reserved_bytes, wanted, "{capacity}");
            assert_eq!(pool.snapshot().reserved_bytes, 0);
            drop(reader);
            for (batch, id) in saved.iter().zip([-1, 0, 1, -1, 0, 1]) {
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(values.values().as_ref(), &[id]);
            }
        } else {
            let error = reader.prepare_next_block().unwrap_err();
            assert!(
                error.to_string().contains("memory reservation denied"),
                "{error}"
            );
            assert!(reader.next().is_none());
            assert!(reader.prepare_next_block().is_err());
            drop(reader);
        }
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn avro_borrowed_blocks_check_sync_before_payload_and_terminate_once() {
    for bad_sync in [true, false] {
        let mut data = compressed_longs(b"snappy");
        let valid = [3, 8, 1, 0, 2, 0x10, 0x8d, 0xd2, 9];
        block(3, &valid, &mut data);
        let mut damaged = valid;
        damaged[5] ^= 1;
        block(3, &damaged, &mut data);
        if bad_sync {
            *data.last_mut().unwrap() ^= 1;
        }
        block(3, &valid, &mut data);
        let pool = LiveMemoryPool::new(3).unwrap();
        let owner = Arc::new(Credit(Mutex::new(pool.reserve(0).unwrap())));
        let mut reader = ReaderBuilder::new()
            .with_batch_size(3)
            .with_block_memory_reservation(owner)
            .build(Cursor::new(&data))
            .unwrap();
        assert_eq!(reader.next().unwrap().unwrap().num_rows(), 3);
        let error = reader.next().unwrap().unwrap_err();
        let expected = if bad_sync {
            "sync mismatch"
        } else {
            "CRC mismatch"
        };
        assert!(error.to_string().contains(expected), "{error}");
        assert!(reader.next().is_none());
        drop(reader);
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn avro_snappy_requires_a_complete_matching_crc_with_or_without_credits() {
    // fastavro 1.13.1 encoded [-1, 0, 1]. The final four bytes are CRC-32.
    let valid = [3, 8, 1, 0, 2, 0x10, 0x8d, 0xd2, 9];
    let mut damaged = valid;
    damaged[5] ^= 1;
    for reserve in [true, false] {
        for payload in [&valid[..], &damaged[..], &valid[..3], &valid[..0]] {
            let mut input = compressed_longs(b"snappy");
            block(3, payload, &mut input);
            let pool = LiveMemoryPool::new(1 << 16).unwrap();
            let mut builder = ReaderBuilder::new();
            if reserve {
                let credit = Credit(Mutex::new(pool.reserve(0).unwrap()));
                builder = builder.with_block_memory_reservation(Arc::new(credit));
            }
            let mut reader = builder.build(Cursor::new(input)).unwrap();
            let result = reader.next().unwrap();
            if payload == valid {
                let batch = result.unwrap();
                let values = batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap();
                assert_eq!(values.values().as_ref(), [-1, 0, 1]);
            } else {
                let error = result.unwrap_err();
                assert!(error.to_string().contains("Snappy"), "{error}");
            }
            assert!(reader.next().is_none());
            drop(reader);
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn avro_deflate_checks_standard_and_fastavro_blocks_with_or_without_credits() {
    // Independently encoded blocks for the same schema, including the
    // fastavro 1.13.1 three-byte checksum prefix on the middle block.
    let input = compressed_longs(b"deflate");
    let limits = [
        0xfb, 0xff, 0x1f, 0x0a, 0x18, 0xff, 0xc1, 0x59, 0x00, 0xc5, 0x50, 0x11,
    ];
    for (reserve, capacity) in [(true, 3), (true, 256), (false, 3), (false, 256)] {
        for corrupt in [false, true] {
            let mut data = input.clone();
            let mut payload = limits;
            if corrupt {
                *payload.last_mut().unwrap() ^= 1;
            }
            block(1, &[0x63, 0, 0], &mut data);
            block(2, &payload, &mut data);
            block(1, &[0x63, 0, 0], &mut data);
            let pool = LiveMemoryPool::new(1 << 16).unwrap();
            let credit = Arc::new(Credit(Mutex::new(pool.reserve(0).unwrap())));
            let mut builder = ReaderBuilder::new().with_batch_size(1);
            if reserve {
                builder = builder.with_block_memory_reservation(credit.clone());
            }
            let mut reader = builder
                .build(BufReader::with_capacity(capacity, Cursor::new(data)))
                .unwrap();
            let read = |batch: RecordBatch| {
                assert_eq!(batch.num_rows(), 1);
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0)
            };
            assert_eq!(read(reader.next().unwrap().unwrap()), 0);
            if corrupt {
                let error = reader.next().unwrap().unwrap_err();
                assert!(error.to_string().contains("Deflate block"), "{error}");
            } else {
                for value in [i64::MIN, i64::MAX, 0] {
                    assert_eq!(read(reader.next().unwrap().unwrap()), value);
                }
            }
            assert!(reader.next().is_none());
            drop((reader, credit));
            assert_eq!(pool.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn avro_indivisible_block_denial_returns_no_partial_rows_or_retries() {
    for codec in [
        None,
        Some(CompressionCodec::Deflate),
        Some(CompressionCodec::Snappy),
    ] {
        let input = compressed(codec);
        let pool = LiveMemoryPool::new(16 << 10).unwrap();
        let credit = Arc::new(Credit(Mutex::new(pool.reserve(0).unwrap())));
        let mut reader = ReaderBuilder::new()
            .with_batch_size(1)
            .with_block_memory_reservation(credit.clone())
            .build(BufReader::with_capacity(4096, Cursor::new(input)))
            .unwrap();
        let error = reader.prepare_next_block().unwrap_err().to_string();
        assert!(
            error.contains("memory reservation denied"),
            "{codec:?}: {error}"
        );
        assert!(reader.next().is_none());
        assert!(reader.prepare_next_block().is_err());
        assert!(pool.snapshot().peak_reserved_bytes <= 16 << 10);
        drop((reader, credit));
        assert_eq!(pool.snapshot().reserved_bytes, 0);
    }
}
