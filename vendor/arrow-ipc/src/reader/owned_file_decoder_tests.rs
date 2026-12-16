// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{
    reader::{decoder_memory_tests::Memory, read_schema_with_memory},
    writer::*,
};
use arrow_array::{types::Int8Type, *};

fn batch(values: &[&str], keys: Vec<Option<i8>>) -> RecordBatch {
    let column = DictionaryArray::<Int8Type>::try_new(
        Int8Array::from(keys),
        Arc::new(StringArray::from(values.to_vec())),
    )
    .unwrap();
    RecordBatch::try_from_iter([("value", Arc::new(column) as ArrayRef)]).unwrap()
}

fn message(encoded: EncodedData, options: &IpcWriteOptions) -> (crate::Block, Buffer) {
    let mut output = Vec::new();
    let (metadata, body) = write_message(&mut output, encoded, options).unwrap();
    (
        crate::Block::new(
            0,
            i32::try_from(metadata).unwrap(),
            i64::try_from(body).unwrap(),
        ),
        Buffer::from_vec(output),
    )
}

#[test]
fn owned_dictionary_delta_replacement_and_decoder_drop_keep_complete_prior_batches() {
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let batches = [
        batch(&["first", "second"], vec![Some(1), None, Some(0)]),
        batch(&["first", "second", "third"], vec![Some(2), Some(0), None]),
        batch(&["replacement", "other"], vec![Some(0), None, Some(1)]),
    ];
    let encoded = generator.schema_to_bytes_with_dictionary_tracker(
        &batches[0].schema(),
        &mut tracker,
        &options,
    );
    let header = crate::root_as_message(&encoded.ipc_message).unwrap();
    let memory = Memory::new(1 << 20);
    let schema = read_schema_with_memory(header.header_as_schema().unwrap(), &memory).unwrap();
    assert_eq!(schema.dictionary_field_count(), 1);
    let mut decoder = OwnedFileDecoder::new(
        schema,
        header.version(),
        Some(&[0, 0]),
        Arc::new(memory.clone()),
    )
    .unwrap();
    let mut outputs = Vec::new();
    let mut modes = Vec::new();
    for batch in &batches {
        let (dictionaries, encoded) = generator
            .encode(batch, &mut tracker, &options, &mut Default::default())
            .unwrap();
        assert_eq!(dictionaries.len(), 1);
        for dictionary in dictionaries {
            modes.push(
                crate::root_as_message(&dictionary.ipc_message)
                    .unwrap()
                    .header_as_dictionary_batch()
                    .unwrap()
                    .isDelta(),
            );
            let (block, data) = message(dictionary, &options);
            decoder.read_dictionary(&block, &data).unwrap();
        }
        let (block, data) = message(encoded, &options);
        outputs.push(decoder.read_record_batch(&block, &data).unwrap().unwrap());
    }
    assert_eq!(modes, vec![false, true, false]);
    drop(decoder);
    drop(encoded);
    for (output, expected) in outputs.iter().zip(&batches) {
        assert_eq!(output.batch(), &expected.project(&[0, 0]).unwrap());
    }
    assert!(memory.current() > 0);
    drop(outputs);
    assert_eq!(memory.current(), 0);
}

#[test]
fn failed_dictionary_delta_is_atomic_and_retry_succeeds_under_same_owner() {
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let first = batch(&["first"], vec![Some(0)]);
    let next = batch(&["first", "next"], vec![Some(1)]);
    let schema_message =
        generator.schema_to_bytes_with_dictionary_tracker(&first.schema(), &mut tracker, &options);
    let header = crate::root_as_message(&schema_message.ipc_message).unwrap();
    let memory = Memory::new(1 << 20);
    let schema = read_schema_with_memory(header.header_as_schema().unwrap(), &memory).unwrap();
    let mut decoder =
        OwnedFileDecoder::new(schema, header.version(), None, Arc::new(memory.clone())).unwrap();
    let (dictionaries, encoded) = generator
        .encode(&first, &mut tracker, &options, &mut Default::default())
        .unwrap();
    for dictionary in dictionaries {
        let (block, data) = message(dictionary, &options);
        decoder.read_dictionary(&block, &data).unwrap();
    }
    let (first_block, first_data) = message(encoded, &options);
    let (dictionaries, next_encoded) = generator
        .encode(&next, &mut tracker, &options, &mut Default::default())
        .unwrap();
    let (delta_block, delta_data) = message(dictionaries.into_iter().next().unwrap(), &options);
    let held = memory.current();
    memory.set_limit(held);
    assert!(
        decoder
            .read_dictionary(&delta_block, &delta_data)
            .unwrap_err()
            .to_string()
            .contains("denied")
    );
    assert_eq!(memory.current(), held);
    memory.set_limit(1 << 20);
    assert_eq!(
        decoder
            .read_record_batch(&first_block, &first_data)
            .unwrap()
            .unwrap()
            .batch(),
        &first
    );
    decoder.read_dictionary(&delta_block, &delta_data).unwrap();
    let (block, data) = message(next_encoded, &options);
    assert_eq!(
        decoder
            .read_record_batch(&block, &data)
            .unwrap()
            .unwrap()
            .batch(),
        &next
    );
    drop(decoder);
    assert_eq!(memory.current(), 0);
}

#[test]
fn separate_message_inputs_preserve_delta_values_and_reject_extent_and_version_mismatch() {
    let options = IpcWriteOptions::default().with_dictionary_handling(DictionaryHandling::Delta);
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let batches = [
        batch(&["first"], vec![Some(0), None]),
        batch(&["first", "second"], vec![Some(1), None, Some(0)]),
    ];
    let encoded_schema = generator.schema_to_bytes_with_dictionary_tracker(
        &batches[0].schema(),
        &mut tracker,
        &options,
    );
    let header = crate::root_as_message(&encoded_schema.ipc_message).unwrap();
    let memory = Memory::new(1 << 20);
    let schema = read_schema_with_memory(header.header_as_schema().unwrap(), &memory).unwrap();
    let mut wrong = OwnedFileDecoder::new(
        schema.clone(),
        crate::MetadataVersion::V4,
        None,
        Arc::new(memory.clone()),
    )
    .unwrap();
    let mut decoder =
        OwnedFileDecoder::new(schema, header.version(), None, Arc::new(memory.clone())).unwrap();
    let mut outputs = Vec::new();
    for expected in &batches {
        let (dictionaries, encoded) = generator
            .encode(expected, &mut tracker, &options, &mut Default::default())
            .unwrap();
        for dictionary in dictionaries {
            let metadata = crate::root_as_message(&dictionary.ipc_message).unwrap();
            let body = Buffer::from_vec(dictionary.arrow_data);
            let held = memory.current();
            assert!(
                wrong
                    .read_dictionary_message(&metadata, &body)
                    .unwrap_err()
                    .to_string()
                    .contains("versions mismatch")
            );
            assert!(
                decoder
                    .read_dictionary_message(&metadata, &Buffer::from_vec(Vec::<u8>::new()))
                    .unwrap_err()
                    .to_string()
                    .contains("body length mismatch")
            );
            assert_eq!(memory.current(), held);
            decoder.read_dictionary_message(&metadata, &body).unwrap();
        }
        let metadata = crate::root_as_message(&encoded.ipc_message).unwrap();
        let body = Buffer::from_vec(encoded.arrow_data);
        let held = memory.current();
        assert!(
            wrong
                .read_record_batch_message(&metadata, &body)
                .unwrap_err()
                .to_string()
                .contains("versions mismatch")
        );
        assert!(
            decoder
                .read_record_batch_message(&metadata, &Buffer::from_vec(Vec::<u8>::new()))
                .unwrap_err()
                .to_string()
                .contains("body length mismatch")
        );
        assert_eq!(memory.current(), held);
        outputs.push(
            decoder
                .read_record_batch_message(&metadata, &body)
                .unwrap()
                .unwrap(),
        );
    }
    drop(decoder);
    drop(wrong);
    for (output, expected) in outputs.iter().zip(&batches) {
        assert_eq!(output.batch(), expected);
    }
    assert!(memory.current() > 0);
    drop(outputs);
    assert_eq!(memory.current(), 0);
}

fn projected_file(memory: &Memory) -> (OwnedFileDecoder, crate::Block, Buffer, RecordBatch) {
    let options = IpcWriteOptions::default();
    let generator = IpcDataGenerator::default();
    let mut tracker = DictionaryTracker::new(false);
    let list = ListArray::from_iter_primitive::<types::Int32Type, _, _>([
        Some(vec![Some(4), None]),
        None,
        Some(vec![]),
    ]);
    let view = StringViewArray::from(vec![Some("a non-inline value"), None, Some("β")]);
    let original = RecordBatch::try_from_iter([
        ("nested", Arc::new(list) as ArrayRef),
        ("view", Arc::new(view) as ArrayRef),
        (
            "omitted",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        ),
    ])
    .unwrap();
    let encoded_schema = generator.schema_to_bytes_with_dictionary_tracker(
        &original.schema(),
        &mut tracker,
        &options,
    );
    let schema = crate::root_as_message(&encoded_schema.ipc_message).unwrap();
    let owned = read_schema_with_memory(schema.header_as_schema().unwrap(), memory).unwrap();
    assert_eq!(owned.dictionary_field_count(), 0);
    let projection = [1, 0, 1];
    let decoder = OwnedFileDecoder::new(
        owned,
        schema.version(),
        Some(&projection),
        Arc::new(memory.clone()),
    )
    .unwrap();
    let (dictionaries, encoded) = generator
        .encode(&original, &mut tracker, &options, &mut Default::default())
        .unwrap();
    assert!(dictionaries.is_empty());
    let (block, data) = message(encoded, &options);
    (decoder, block, data, original.project(&projection).unwrap())
}

#[test]
fn file_ranges_keep_nested_and_variadic_values_and_reject_inexact_reads() {
    let memory = Memory::new(1 << 20);
    let (decoder, block, data, expected) = projected_file(&memory);
    let size = usize::try_from(block.metaDataLength()).unwrap();
    let header = data.slice_with_length(0, size);
    let held = memory.current();
    for extra in [false, true] {
        let err = decoder
            .read_record_batch_ranges(&block, &header, |_, len, _| {
                assert_ne!(len, 0);
                Ok(Buffer::from_vec(vec![
                    0_u8;
                    if extra { len + 1 } else { len - 1 }
                ]))
            })
            .unwrap_err();
        assert!(err.to_string().contains("IPC range length mismatch"));
        assert_eq!(memory.current(), held);
    }
    let err = decoder
        .read_record_batch_ranges(&block, &header, |_, _, _| Err(invalid("range denied")))
        .unwrap_err();
    assert!(err.to_string().contains("range denied"));
    assert_eq!(memory.current(), held);
    let batch = decoder
        .read_record_batch_ranges(&block, &header, |offset, len, framed| {
            assert!(!framed);
            assert_ne!(len, 0);
            Ok(data.slice_with_length(size + offset, len))
        })
        .unwrap()
        .unwrap();
    drop(data);
    drop(header);
    drop(decoder);
    assert_eq!(batch.batch(), &expected);
    assert!(memory.current() > 0);
    drop(batch);
    assert_eq!(memory.current(), 0);
}

#[test]
fn directory_accounts_exact_projected_wire_lengths_without_loading_values() {
    let memory = Memory::new(1 << 20);
    let (decoder, block, data, _) = projected_file(&memory);
    let size = usize::try_from(block.metaDataLength()).unwrap();
    let metadata = data.slice_with_length(0, size);
    let open = |projection: &[usize]| {
        OwnedFileDecoder::new(
            decoder.schema().clone(),
            decoder.inner.version,
            Some(projection),
            Arc::new(memory.clone()),
        )
        .unwrap()
    };
    let directory = open(&[]);
    let held = memory.current();
    let mut lengths = [u64::MAX; 3];
    assert!(
        decoder
            .inspect_record_batch_directory(&block, &metadata, &mut lengths)
            .is_err()
    );
    assert!(
        directory
            .inspect_record_batch_directory(&block, &metadata, &mut lengths[..2])
            .is_err()
    );
    assert!(
        directory
            .inspect_record_batch_directory(&block, &data, &mut lengths)
            .is_err()
    );
    assert_eq!(
        directory
            .inspect_record_batch_directory(&block, &metadata, &mut lengths)
            .unwrap()
            .batch()
            .num_rows(),
        3
    );
    assert_eq!(memory.current(), held);
    for projection in [&[0][..], &[1], &[2], &[1, 0, 1], &[]] {
        let mut read = 0_u64;
        let batch = open(projection)
            .read_record_batch_ranges(&block, &metadata, |offset, length, _| {
                read += length as u64;
                Ok(data.slice_with_length(size + offset, length))
            })
            .unwrap()
            .unwrap();
        assert_eq!(batch.batch().num_rows(), 3);
        assert_eq!(
            read,
            lengths
                .iter()
                .enumerate()
                .filter(|(i, _)| projection.contains(i))
                .map(|(_, bytes)| bytes)
                .sum::<u64>()
        );
        drop(batch);
        assert_eq!(memory.current(), held);
    }
    // A skipped field still belongs to the checked directory.
    let message = super::super::parse_message(&metadata).unwrap();
    let buffers = message.header_as_record_batch().unwrap().buffers().unwrap();
    let last = buffers.get(buffers.len() - 1);
    let offset = last.0.as_ptr().addr() - metadata.as_ptr().addr();
    let mut malformed = metadata.as_slice().to_vec();
    malformed[offset..offset + 8].copy_from_slice(&block.bodyLength().to_le_bytes());
    let bad = directory
        .inspect_record_batch_directory(&block, &Buffer::from_vec(malformed), &mut lengths)
        .unwrap_err();
    assert!(bad.to_string().contains("IPC buffer extent"));
    assert_eq!(memory.current(), held);
    drop(directory);
    drop(decoder);
    assert_eq!(memory.current(), 0);
}

#[test]
fn file_ranges_validate_skipped_extents_and_message_framing_before_body_reads() {
    let memory = Memory::new(1 << 20);
    let (decoder, block, data, _) = projected_file(&memory);
    let size = usize::try_from(block.metaDataLength()).unwrap();
    let header = data.slice_with_length(0, size);
    let held = memory.current();
    let never = |_, _, _| panic!("invalid metadata requested a body buffer");
    for extent in [0, size - 1, size + 1] {
        let bad = data.slice_with_length(0, extent);
        assert!(
            decoder
                .read_record_batch_ranges(&block, &bad, never)
                .is_err()
        );
    }
    let wrong = crate::Block::new(
        block.offset(),
        block.metaDataLength(),
        block.bodyLength() + 1,
    );
    assert!(
        decoder
            .read_record_batch_ranges(&wrong, &header, never)
            .is_err()
    );

    let meta = super::super::parse_message(&header).unwrap();
    // The last root is never projected. Its length still has to agree
    // with the record count. The nested list's child has a different
    // length, which the positive test above must continue to accept.
    let batch = meta.header_as_record_batch().unwrap();
    let nodes = batch.nodes().unwrap();
    let root = nodes.get(nodes.len() - 1);
    let offset = root.0.as_ptr().addr() - header.as_ptr().addr();
    let mut malformed = header.as_slice().to_vec();
    malformed[offset..offset + 8].copy_from_slice(&(batch.length() + 1).to_le_bytes());
    let err = decoder
        .read_record_batch_ranges(&block, &Buffer::from_vec(malformed), never)
        .unwrap_err();
    assert!(err.to_string().contains("IPC top-level field length"));
    assert_eq!(memory.current(), held);

    // Check the unprojected data buffer separately.
    let buffers = batch.buffers().unwrap();
    let last = buffers.get(buffers.len() - 1);
    let offset = last.0.as_ptr().addr() - header.as_ptr().addr();
    let mut malformed = header.as_slice().to_vec();
    malformed[offset..offset + 8].copy_from_slice(&block.bodyLength().to_le_bytes());
    let err = decoder
        .read_record_batch_ranges(&block, &Buffer::from_vec(malformed), never)
        .unwrap_err();
    assert!(err.to_string().contains("IPC buffer extent"));
    assert_eq!(memory.current(), held);
    drop(decoder);
    assert_eq!(memory.current(), 0);
}
