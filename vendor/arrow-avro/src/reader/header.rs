// Modified by ShardLoom on 2026-11-08: preserve the local provider contracts.
// See README.shardloom.md and upstream-provenance.json for the retained changes.
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Decoder for [`Header`]

use crate::compression::{CODEC_METADATA_KEY, CompressionCodec};
use crate::errors::AvroError;
use crate::reader::decoder_memory::{DecoderMemoryReservation, Memory, invalid};
use crate::reader::record_buffers::Values;
use crate::reader::vlq::VLQDecoder;
use crate::schema::{AvroSchema, SCHEMA_METADATA_KEY, Schema};
use std::io::BufRead;
use std::str;
use std::sync::Arc;

/// Read the Avro file header (magic, metadata, sync marker) from `reader`.
///
/// On success, returns the parsed [`Header`] and the number of bytes read from `reader`.
pub(crate) fn read_header<R: BufRead>(reader: R) -> Result<(Header, u64), AvroError> {
    read_header_with_memory(reader, &None)
}

pub(crate) fn read_header_with_memory<R: BufRead>(
    mut reader: R,
    memory: &Memory,
) -> Result<(Header, u64), AvroError> {
    let mut decoder = HeaderDecoder::with_memory(memory)?;
    let mut position = 0;
    loop {
        let buf = reader.fill_buf()?;
        if buf.is_empty() {
            break;
        }
        let read = buf.len();
        let decoded = decoder.decode(buf)?;
        reader.consume(decoded);
        position += decoded as u64;
        if decoded != read {
            break;
        }
    }
    decoder
        .flush()
        .map(|header| (header, position))
        .ok_or_else(|| AvroError::EOF("Unexpected EOF while reading Avro header".to_string()))
}

#[derive(Debug)]
enum HeaderDecoderState {
    /// Decoding the [`MAGIC`] prefix
    Magic,
    /// Decoding a block count
    BlockCount,
    /// Decoding a block byte length
    BlockLen,
    /// Decoding a key length
    KeyLen,
    /// Decoding a key string
    Key,
    /// Decoding a value length
    ValueLen,
    /// Decoding a value payload
    Value,
    /// Decoding sync marker
    Sync,
    /// Finished decoding
    Finished,
}

/// A decoded header for an [Object Container File](https://avro.apache.org/docs/1.11.1/specification/#object-container-files)
#[derive(Debug, Clone)]
pub struct Header {
    data: Arc<HeaderData>,
    sync: [u8; 16],
}

#[derive(Debug)]
struct HeaderData {
    meta_offsets: Values<usize>,
    meta_buf: Values<u8>,
    // Payloads have their own credits. This one admits the shared header owner.
    _credit: Option<Box<dyn DecoderMemoryReservation>>,
}

impl Header {
    /// Returns an iterator over the meta keys in this header
    pub fn metadata(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let mut last = 0;
        self.data.meta_offsets.chunks_exact(2).map(move |w| {
            let start = last;
            last = w[1];
            (
                &self.data.meta_buf[start..w[0]],
                &self.data.meta_buf[w[0]..w[1]],
            )
        })
    }

    /// Returns the value for a given metadata key if present
    pub fn get(&self, key: impl AsRef<[u8]>) -> Option<&[u8]> {
        self.metadata()
            .find_map(|(k, v)| (k == key.as_ref()).then_some(v))
    }

    /// Returns the sync token for this file
    pub fn sync(&self) -> [u8; 16] {
        self.sync
    }

    /// Returns the [`CompressionCodec`] if any
    pub fn compression(&self) -> Result<Option<CompressionCodec>, AvroError> {
        let v = self.get(CODEC_METADATA_KEY);
        match v {
            None | Some(b"null") => Ok(None),
            Some(b"deflate") => Ok(Some(CompressionCodec::Deflate)),
            Some(b"snappy") => Ok(Some(CompressionCodec::Snappy)),
            Some(b"zstandard") => Ok(Some(CompressionCodec::ZStandard)),
            Some(b"bzip2") => Ok(Some(CompressionCodec::Bzip2)),
            Some(b"xz") => Ok(Some(CompressionCodec::Xz)),
            Some(v) => Err(AvroError::ParseError(format!(
                "Unrecognized compression codec \'{}\'",
                String::from_utf8_lossy(v)
            ))),
        }
    }

    /// Returns the `Schema` if any
    pub(crate) fn schema(&self) -> Result<Option<Schema<'_>>, AvroError> {
        self.get(SCHEMA_METADATA_KEY)
            .map(|x| {
                serde_json::from_slice(x).map_err(|e| {
                    AvroError::ParseError(format!("Failed to parse Avro schema JSON: {e}"))
                })
            })
            .transpose()
    }
}

/// Header information for an Avro OCF file.
///
/// The header can be parsed once and shared to construct multiple readers
/// for the same file, and so this struct is designed to be cheaply clonable.
#[derive(Clone)]
pub struct HeaderInfo(Arc<HeaderInfoInner>);

struct HeaderInfoInner {
    header: Header,
    header_len: u64,
}

/// Reads the Avro file header (magic, metadata, sync marker) from `reader`.
///
/// On success, returns the parsed [`HeaderInfo`] containing the header and its length in bytes.
pub fn read_header_info<R: BufRead>(reader: R) -> Result<HeaderInfo, AvroError> {
    let (header, header_len) = read_header(reader)?;
    Ok(HeaderInfo::new(header, header_len))
}

impl HeaderInfo {
    pub(crate) fn header(&self) -> &Header {
        &self.0.header
    }

    pub(crate) fn new(header: Header, header_len: u64) -> Self {
        Self(Arc::new(HeaderInfoInner { header, header_len }))
    }

    /// Returns the writer schema for this file.
    pub fn writer_schema(&self) -> Result<AvroSchema, AvroError> {
        let raw = self.0.header.get(SCHEMA_METADATA_KEY).ok_or_else(|| {
            AvroError::ParseError("No Avro schema present in file header".to_string())
        })?;
        let json_string = str::from_utf8(raw)
            .map_err(|e| {
                AvroError::ParseError(format!("Invalid UTF-8 in Avro schema header: {e}"))
            })?
            .to_string();
        Ok(AvroSchema::new(json_string))
    }

    /// Returns the [`CompressionCodec`] if any
    pub fn compression(&self) -> Result<Option<CompressionCodec>, AvroError> {
        self.0.header.compression()
    }

    /// Returns the length of the header in bytes.
    pub fn header_len(&self) -> u64 {
        self.0.header_len
    }

    /// Returns the sync token for this file.
    pub fn sync(&self) -> [u8; 16] {
        self.0.header.sync()
    }

    /// Inspect the beginning of an OCF block for scheduling. Returns the
    /// record count, complete wire length (including sync) and decoded byte
    /// estimate. Unknown sizes, unsupported codecs and incomplete prefixes
    /// decline inspection. Only the block reader validates payload and sync.
    /// At most 25 bytes are needed for two longs and a Snappy size prefix.
    pub fn block_extent(&self, prefix: &[u8]) -> Option<(u64, u64, u64)> {
        let mut rest = prefix;
        let mut decoder = VLQDecoder::default();
        let count = u64::try_from(decoder.long(&mut rest).ok()??).ok()?;
        let size = u64::try_from(decoder.long(&mut rest).ok()??).ok()?;
        let header = (prefix.len() - rest.len()) as u64;
        let decoded = match self.compression().ok()? {
            None => size,
            #[cfg(feature = "snappy")]
            Some(CompressionCodec::Snappy) => {
                let bytes = usize::try_from(size.checked_sub(4)?).ok()?;
                if bytes == 0 || rest.is_empty() {
                    return None;
                }
                snap::raw::decompress_len(&rest[..rest.len().min(bytes)]).ok()? as u64
            }
            Some(_) => return None,
        };
        Some((count, header.checked_add(size)?.checked_add(16)?, decoded))
    }
}

/// A decoder for [`Header`]
///
/// The avro file format does not encode the length of the header, and so it
/// is necessary to provide a push-based decoder that can be used with streams
#[derive(Debug)]
pub struct HeaderDecoder {
    state: HeaderDecoderState,
    vlq_decoder: VLQDecoder,

    /// The end offsets of strings in `meta_buf`
    meta_offsets: Values<usize>,
    /// The raw binary data of the metadata map
    meta_buf: Values<u8>,
    header_credit: Option<Box<dyn DecoderMemoryReservation>>,
    memory: Memory,

    /// The decoded sync marker
    sync_marker: [u8; 16],

    /// The number of remaining tuples in the current block
    tuples_remaining: usize,
    /// The number of bytes remaining in the current string/bytes payload
    bytes_remaining: usize,
}

impl Default for HeaderDecoder {
    fn default() -> Self {
        Self {
            state: HeaderDecoderState::Magic,
            meta_offsets: Values::new(),
            meta_buf: Values::new(),
            header_credit: None,
            memory: None,
            sync_marker: [0; 16],
            vlq_decoder: Default::default(),
            tuples_remaining: 0,
            bytes_remaining: MAGIC.len(),
        }
    }
}

const MAGIC: &[u8; 4] = b"Obj\x01";

#[cfg(test)]
#[path = "header_memory_tests.rs"]
mod header_memory_tests;

impl HeaderDecoder {
    fn with_memory(memory: &Memory) -> Result<Self, AvroError> {
        let mut decoder = Self {
            memory: memory.clone(),
            ..Self::default()
        };
        decoder.meta_offsets.set_memory(memory)?;
        decoder.meta_buf.set_memory(memory)?;
        Ok(decoder)
    }

    /// Parse [`Header`] from `buf`, returning the number of bytes read
    ///
    /// This method can be called multiple times with consecutive chunks of data, allowing
    /// integration with chunked IO systems like [`BufRead::fill_buf`]
    ///
    /// All errors should be considered fatal, and decoding aborted
    ///
    /// Once the entire [`Header`] has been decoded this method will not read any further
    /// input bytes, and the header can be obtained with [`Self::flush`]
    ///
    /// [`BufRead::fill_buf`]: std::io::BufRead::fill_buf
    pub fn decode(&mut self, mut buf: &[u8]) -> Result<usize, AvroError> {
        if !buf.is_empty() && self.header_credit.is_none() {
            if let Some(memory) = &self.memory {
                // Arc's two reference counters precede the owned HeaderData.
                self.header_credit = Some(memory.reserve(
                    std::mem::size_of::<HeaderData>() + 2 * std::mem::size_of::<usize>(),
                )?);
            }
        }
        let max_read = buf.len();
        while !buf.is_empty() {
            match self.state {
                HeaderDecoderState::Magic => {
                    let remaining = &MAGIC[MAGIC.len() - self.bytes_remaining..];
                    let to_decode = buf.len().min(remaining.len());
                    if !buf.starts_with(&remaining[..to_decode]) {
                        return Err(AvroError::ParseError("Incorrect avro magic".to_string()));
                    }
                    self.bytes_remaining -= to_decode;
                    buf = &buf[to_decode..];
                    if self.bytes_remaining == 0 {
                        self.state = HeaderDecoderState::BlockCount;
                    }
                }
                HeaderDecoderState::BlockCount => {
                    if let Some(block_count) = self.vlq_decoder.long(&mut buf)? {
                        match block_count.try_into() {
                            Ok(0) => {
                                self.state = HeaderDecoderState::Sync;
                                self.bytes_remaining = 16;
                            }
                            Ok(remaining) => {
                                self.tuples_remaining = remaining;
                                self.state = HeaderDecoderState::KeyLen;
                            }
                            Err(_) => {
                                self.tuples_remaining = block_count
                                    .unsigned_abs()
                                    .try_into()
                                    .map_err(|_| invalid("Avro metadata entry count overflow"))?;
                                self.state = HeaderDecoderState::BlockLen;
                            }
                        }
                    }
                }
                HeaderDecoderState::BlockLen => {
                    if let Some(length) = self.vlq_decoder.long(&mut buf)? {
                        usize::try_from(length)
                            .map_err(|_| invalid("Invalid Avro metadata block length"))?;
                        self.state = HeaderDecoderState::KeyLen
                    }
                }
                HeaderDecoderState::Key => {
                    let to_read = self.bytes_remaining.min(buf.len());
                    self.meta_buf.extend_from_slice(&buf[..to_read])?;
                    self.bytes_remaining -= to_read;
                    buf = &buf[to_read..];
                    if self.bytes_remaining == 0 {
                        self.meta_offsets.push(self.meta_buf.len())?;
                        self.state = HeaderDecoderState::ValueLen;
                    }
                }
                HeaderDecoderState::Value => {
                    let to_read = self.bytes_remaining.min(buf.len());
                    self.meta_buf.extend_from_slice(&buf[..to_read])?;
                    self.bytes_remaining -= to_read;
                    buf = &buf[to_read..];
                    if self.bytes_remaining == 0 {
                        self.meta_offsets.push(self.meta_buf.len())?;

                        self.tuples_remaining -= 1;
                        match self.tuples_remaining {
                            0 => self.state = HeaderDecoderState::BlockCount,
                            _ => self.state = HeaderDecoderState::KeyLen,
                        }
                    }
                }
                HeaderDecoderState::KeyLen => {
                    if let Some(len) = self.vlq_decoder.long(&mut buf)? {
                        self.bytes_remaining = usize::try_from(len)
                            .map_err(|_| invalid("Invalid Avro metadata key length"))?;
                        self.state = HeaderDecoderState::Key;
                    }
                }
                HeaderDecoderState::ValueLen => {
                    if let Some(len) = self.vlq_decoder.long(&mut buf)? {
                        self.bytes_remaining = usize::try_from(len)
                            .map_err(|_| invalid("Invalid Avro metadata value length"))?;
                        self.state = HeaderDecoderState::Value;
                    }
                }
                HeaderDecoderState::Sync => {
                    let to_decode = buf.len().min(self.bytes_remaining);
                    let write = &mut self.sync_marker[16 - self.bytes_remaining..];
                    write[..to_decode].copy_from_slice(&buf[..to_decode]);
                    self.bytes_remaining -= to_decode;
                    buf = &buf[to_decode..];
                    if self.bytes_remaining == 0 {
                        self.state = HeaderDecoderState::Finished;
                    }
                }
                HeaderDecoderState::Finished => return Ok(max_read - buf.len()),
            }
        }
        Ok(max_read)
    }

    /// Flush this decoder returning the parsed [`Header`] if any
    pub fn flush(&mut self) -> Option<Header> {
        match self.state {
            HeaderDecoderState::Finished => {
                self.state = HeaderDecoderState::Magic;
                self.bytes_remaining = MAGIC.len();
                self.tuples_remaining = 0;
                Some(Header {
                    data: Arc::new(HeaderData {
                        meta_offsets: self.meta_offsets.take_owned(),
                        meta_buf: self.meta_buf.take_owned(),
                        _credit: self.header_credit.take(),
                    }),
                    sync: self.sync_marker,
                })
            }
            _ => None,
        }
    }
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::codec::AvroField;
    use crate::reader::read_header;
    use crate::schema::{
        AVRO_NAME_METADATA_KEY, AVRO_ROOT_RECORD_DEFAULT_NAME, SCHEMA_METADATA_KEY,
    };
    use crate::test_util::arrow_test_data;
    use arrow_schema::{DataType, Field, Fields, TimeUnit};
    use std::collections::HashMap;
    use std::fs::File;
    use std::io::BufReader;

    #[test]
    fn block_extent_never_authorizes_incomplete_or_negative_lengths() {
        let mut input = MAGIC.to_vec();
        input.push(0);
        input.extend_from_slice(&[42; 16]);
        let header = read_header_info(input.as_slice()).unwrap();
        assert_eq!(header.block_extent(&[0x80, 2, 6, 0]), Some((128, 22, 3)));
        assert_eq!(header.block_extent(&[2, 0]), Some((1, 18, 0)));
        for invalid in [&[][..], &[2], &[2, 128], &[1, 0], &[2, 1], &[255; 20]] {
            assert_eq!(header.block_extent(invalid), None);
        }
    }

    #[test]
    #[cfg(feature = "snappy")]
    fn snappy_extent_needs_the_complete_size_prefix_before_the_checksum() {
        let mut input = MAGIC.to_vec();
        input.extend_from_slice(b"\x02\x14avro.codec\x0csnappy\0");
        input.extend_from_slice(&[0; 16]);
        let header = read_header_info(input.as_slice()).unwrap();
        assert_eq!(header.block_extent(&[2, 12, 128, 1]), Some((1, 24, 128)));
        for prefix in [&[2, 8, 0][..], &[2, 10], &[2, 10, 128, 1], &[2, 12, 128]] {
            assert_eq!(header.block_extent(prefix), None);
        }
    }

    #[test]
    fn test_header_decode() {
        let mut decoder = HeaderDecoder::default();
        for m in MAGIC {
            decoder.decode(std::slice::from_ref(m)).unwrap();
        }

        let mut decoder = HeaderDecoder::default();
        assert_eq!(decoder.decode(MAGIC).unwrap(), 4);

        let mut decoder = HeaderDecoder::default();
        decoder.decode(b"Ob").unwrap();
        let err = decoder.decode(b"s").unwrap_err().to_string();
        assert_eq!(err, "Parser error: Incorrect avro magic");
    }

    fn decode_file(file: &str) -> Header {
        let file = File::open(file).unwrap();
        read_header(BufReader::with_capacity(1000, file)).unwrap().0
    }

    #[test]
    fn test_header() {
        let header = decode_file(&arrow_test_data("avro/alltypes_plain.avro"));
        let schema_json = header.get(SCHEMA_METADATA_KEY).unwrap();
        let expected = br#"{"type":"record","name":"topLevelRecord","fields":[{"name":"id","type":["int","null"]},{"name":"bool_col","type":["boolean","null"]},{"name":"tinyint_col","type":["int","null"]},{"name":"smallint_col","type":["int","null"]},{"name":"int_col","type":["int","null"]},{"name":"bigint_col","type":["long","null"]},{"name":"float_col","type":["float","null"]},{"name":"double_col","type":["double","null"]},{"name":"date_string_col","type":["bytes","null"]},{"name":"string_col","type":["bytes","null"]},{"name":"timestamp_col","type":[{"type":"long","logicalType":"timestamp-micros"},"null"]}]}"#;
        assert_eq!(schema_json, expected);
        let schema: Schema<'_> = serde_json::from_slice(schema_json).unwrap();
        let field = AvroField::try_from(&schema).unwrap();

        assert_eq!(
            field.field(),
            Field::new(
                "topLevelRecord",
                DataType::Struct(Fields::from(vec![
                    Field::new("id", DataType::Int32, true),
                    Field::new("bool_col", DataType::Boolean, true),
                    Field::new("tinyint_col", DataType::Int32, true),
                    Field::new("smallint_col", DataType::Int32, true),
                    Field::new("int_col", DataType::Int32, true),
                    Field::new("bigint_col", DataType::Int64, true),
                    Field::new("float_col", DataType::Float32, true),
                    Field::new("double_col", DataType::Float64, true),
                    Field::new("date_string_col", DataType::Binary, true),
                    Field::new("string_col", DataType::Binary, true),
                    Field::new(
                        "timestamp_col",
                        DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                        true
                    ),
                ])),
                false
            )
            .with_metadata(HashMap::from([(
                AVRO_NAME_METADATA_KEY.to_string(),
                AVRO_ROOT_RECORD_DEFAULT_NAME.to_string()
            )]))
        );

        assert_eq!(
            u128::from_le_bytes(header.sync()),
            226966037233754408753420635932530907102
        );

        let header = decode_file(&arrow_test_data("avro/fixed_length_decimal.avro"));

        let meta: Vec<_> = header
            .metadata()
            .map(|(k, _)| std::str::from_utf8(k).unwrap())
            .collect();

        assert_eq!(
            meta,
            &["avro.schema", "org.apache.spark.version", "avro.codec"]
        );

        let schema_json = header.get(SCHEMA_METADATA_KEY).unwrap();
        let expected = br#"{"type":"record","name":"topLevelRecord","fields":[{"name":"value","type":[{"type":"fixed","name":"fixed","namespace":"topLevelRecord.value","size":11,"logicalType":"decimal","precision":25,"scale":2},"null"]}]}"#;
        assert_eq!(schema_json, expected);
        let _schema: Schema<'_> = serde_json::from_slice(schema_json).unwrap();
        assert_eq!(
            u128::from_le_bytes(header.sync()),
            325166208089902833952788552656412487328
        );
    }
}
