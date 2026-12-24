// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom on 2026-11-08: preserve the local provider contracts.
// See README.shardloom.md and upstream-provenance.json for the retained changes.

use crate::errors::AvroError;
use arrow_schema::ArrowError;
#[cfg(any(feature = "zstd", feature = "bzip2", feature = "xz"))]
use std::io::Read;
#[cfg(any(
    feature = "deflate",
    feature = "zstd",
    feature = "bzip2",
    feature = "xz"
))]
use std::io::Write;

/// The metadata key used for storing the JSON encoded [`CompressionCodec`]
pub const CODEC_METADATA_KEY: &str = "avro.codec";

#[cfg(feature = "deflate")]
#[path = "compression_reserved.rs"]
mod reserved;

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
/// Supported compression codecs for Avro data
///
/// Avro supports multiple compression formats for data blocks.
/// This enum represents the compression codecs available in this implementation.
pub enum CompressionCodec {
    /// Deflate compression (RFC 1951)
    Deflate,
    /// Snappy compression
    Snappy,
    /// ZStandard compression
    ZStandard,
    /// Bzip2 compression
    Bzip2,
    /// Xz compression
    Xz,
}

impl CompressionCodec {
    #[cfg(feature = "async")]
    #[cfg_attr(
        not(any(
            feature = "deflate",
            feature = "snappy",
            feature = "zstd",
            feature = "bzip2",
            feature = "xz"
        )),
        expect(unused_variables)
    )]
    pub(crate) fn decompress(&self, block: &[u8]) -> Result<Vec<u8>, AvroError> {
        self.decompress_block(block, block.len(), None)
    }

    /// The codec validates identical bytes with and without a block owner.
    /// Only codecs that account for growth may run under a reservation.
    pub(crate) fn decompress_block(
        &self,
        block: &[u8],
        block_capacity: usize,
        owner: Option<&dyn crate::reader::BlockMemoryReservation>,
    ) -> Result<Vec<u8>, AvroError> {
        #[cfg(not(any(feature = "deflate", feature = "snappy")))]
        let _ = block_capacity;
        #[cfg(not(any(feature = "deflate", feature = "snappy", feature = "xz", feature = "zstd", feature = "bzip2")))]
        let _ = (block, owner);
        match self {
            #[cfg(feature = "deflate")]
            Self::Deflate => reserved::deflate(block, block_capacity, owner),
            #[cfg(feature = "snappy")]
            Self::Snappy => {
                let split = block.len().checked_sub(4).ok_or_else(|| {
                    AvroError::ParseError("Truncated Avro Snappy checksum".to_string())
                })?;
                let (encoded, crc) = block.split_at(split);
                let length = snap::raw::decompress_len(encoded)
                    .map_err(|error| AvroError::External(Box::new(error)))?;
                let mut out = Vec::new();
                crate::reader::block_memory::reserve(&mut out, length, block_capacity, owner)?;
                out.resize(length, 0);
                let actual = snap::raw::Decoder::new()
                    .decompress(encoded, &mut out)
                    .map_err(|error| AvroError::External(Box::new(error)))?;
                if actual != length {
                    return Err(AvroError::ParseError(
                        "Avro Snappy decoded length mismatch".to_string(),
                    ));
                }
                let checksum = crc32fast::hash(&out);
                if checksum != u32::from_be_bytes(crc.try_into().unwrap()) {
                    return Err(AvroError::ParseError("Snappy CRC mismatch".to_string()));
                }
                Ok(out)
            }
            _ if owner.is_some() => Err(AvroError::NYI(
                "Reserved Avro block decoding requires the deflate or snappy provider feature"
                    .to_string(),
            )),
            #[cfg(not(feature = "deflate"))]
            Self::Deflate => Err(AvroError::ParseError(
                "Deflate codec requires deflate feature".to_string(),
            )),
            #[cfg(not(feature = "snappy"))]
            Self::Snappy => Err(AvroError::ParseError(
                "Snappy codec requires snappy feature".to_string(),
            )),
            #[cfg(feature = "zstd")]
            CompressionCodec::ZStandard => {
                let mut decoder = zstd::Decoder::new(block)?;
                let mut out = Vec::new();
                decoder
                    .read_to_end(&mut out)
                    .map_err(|e| AvroError::External(Box::new(e)))?;
                Ok(out)
            }
            #[cfg(not(feature = "zstd"))]
            CompressionCodec::ZStandard => Err(AvroError::ParseError(
                "ZStandard codec requires zstd feature".to_string(),
            )),
            #[cfg(feature = "bzip2")]
            CompressionCodec::Bzip2 => {
                let mut decoder = bzip2::read::BzDecoder::new(block);
                let mut out = Vec::new();
                decoder
                    .read_to_end(&mut out)
                    .map_err(|e| AvroError::External(Box::new(e)))?;
                Ok(out)
            }
            #[cfg(not(feature = "bzip2"))]
            CompressionCodec::Bzip2 => Err(AvroError::ParseError(
                "Bzip2 codec requires bzip2 feature".to_string(),
            )),
            #[cfg(feature = "xz")]
            CompressionCodec::Xz => {
                let mut decoder = xz::read::XzDecoder::new(block);
                let mut out = Vec::new();
                decoder
                    .read_to_end(&mut out)
                    .map_err(|e| AvroError::External(Box::new(e)))?;
                Ok(out)
            }
            #[cfg(not(feature = "xz"))]
            CompressionCodec::Xz => Err(AvroError::ParseError(
                "XZ codec requires xz feature".to_string(),
            )),
        }
    }

    #[cfg_attr(
        not(any(
            feature = "deflate",
            feature = "snappy",
            feature = "zstd",
            feature = "bzip2",
            feature = "xz"
        )),
        expect(unused_variables)
    )]
    pub(crate) fn compress(&self, data: &[u8]) -> Result<Vec<u8>, ArrowError> {
        match self {
            #[cfg(feature = "deflate")]
            CompressionCodec::Deflate => {
                let mut encoder =
                    flate2::write::DeflateEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(data)?;
                let compressed = encoder.finish()?;
                Ok(compressed)
            }
            #[cfg(not(feature = "deflate"))]
            CompressionCodec::Deflate => Err(ArrowError::ParseError(
                "Deflate codec requires deflate feature".to_string(),
            )),

            #[cfg(feature = "snappy")]
            CompressionCodec::Snappy => {
                let mut encoder = snap::raw::Encoder::new();
                // Allocate and compress in one step for efficiency
                let mut compressed = encoder
                    .compress_vec(data)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                // Compute CRC32 (ISO‑HDLC poly) of **uncompressed** data
                let crc_val = crc32fast::hash(data);
                compressed.extend_from_slice(&crc_val.to_be_bytes());
                Ok(compressed)
            }
            #[cfg(not(feature = "snappy"))]
            CompressionCodec::Snappy => Err(ArrowError::ParseError(
                "Snappy codec requires snappy feature".to_string(),
            )),

            #[cfg(feature = "zstd")]
            CompressionCodec::ZStandard => {
                let mut encoder = zstd::Encoder::new(Vec::new(), 0)
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                encoder.write_all(data)?;
                let compressed = encoder
                    .finish()
                    .map_err(|e| ArrowError::ExternalError(Box::new(e)))?;
                Ok(compressed)
            }
            #[cfg(not(feature = "zstd"))]
            CompressionCodec::ZStandard => Err(ArrowError::ParseError(
                "ZStandard codec requires zstd feature".to_string(),
            )),

            #[cfg(feature = "bzip2")]
            CompressionCodec::Bzip2 => {
                let mut encoder =
                    bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::default());
                encoder.write_all(data)?;
                let compressed = encoder.finish()?;
                Ok(compressed)
            }
            #[cfg(not(feature = "bzip2"))]
            CompressionCodec::Bzip2 => Err(ArrowError::ParseError(
                "Bzip2 codec requires bzip2 feature".to_string(),
            )),
            #[cfg(feature = "xz")]
            CompressionCodec::Xz => {
                let mut encoder = xz::write::XzEncoder::new(Vec::new(), 6);
                encoder.write_all(data)?;
                let compressed = encoder.finish()?;
                Ok(compressed)
            }
            #[cfg(not(feature = "xz"))]
            CompressionCodec::Xz => Err(ArrowError::ParseError(
                "XZ codec requires xz feature".to_string(),
            )),
        }
    }
}

#[test]
#[cfg(feature = "snappy")]
fn snappy_preserves_big_endian_ieee_checksums_for_all_block_sizes() {
    // Independent bitwise reference. Exercise short tails, unaligned input,
    // and the full buffer in both directions including the empty payload.
    fn reference(bytes: &[u8]) -> u32 {
        let mut state = u32::MAX;
        for &b in bytes {
            state ^= u32::from(b);
            for _ in 0..8 {
                state = (state >> 1) ^ (0xedb8_8320 & 0_u32.wrapping_sub(state & 1));
            }
        }
        !state
    }
    assert_eq!(reference(b"123456789"), 0xcbf4_3926);
    let storage = (0_u8..=255).cycle().take(262_146).collect::<Vec<_>>();
    for len in (0..=65).chain([127, 128, 129, 4097, 262_144, 262_145]) {
        let raw = &storage[1..=len];
        let codec = CompressionCodec::Snappy;
        let mut block = codec.compress(raw).unwrap();
        let last = block.len() - 4;
        assert_eq!(&block[last..], &reference(raw).to_be_bytes());
        assert_eq!(
            codec.decompress_block(&block, block.len(), None).unwrap(),
            raw
        );
        block[last] ^= 1;
        assert!(matches!(
            codec.decompress_block(&block, block.len(), None),
            Err(AvroError::ParseError(message)) if message == "Snappy CRC mismatch"
        ));
    }
}
