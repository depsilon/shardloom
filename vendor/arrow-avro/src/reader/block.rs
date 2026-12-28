// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements
// Modified by ShardLoom on 2026-11-08: preserve the local provider contracts.
// See README.shardloom.md and upstream-provenance.json for the retained changes.

//! Decoder for [`Block`]

use super::block_memory::{self, BlockMemoryReservation};
use crate::errors::AvroError;
use crate::reader::vlq::VLQDecoder;
use std::sync::Arc;

/// A file data block
///
/// <https://avro.apache.org/docs/1.11.1/specification/#object-container-files>
#[derive(Debug, Default)]
pub struct Block {
    /// The number of objects in this block
    pub count: usize,
    /// The serialized objects within this block
    pub data: Vec<u8>,
    /// The sync marker
    pub sync: [u8; 16],
}

/// A decoder for [`Block`]
#[derive(Debug)]
pub struct BlockDecoder {
    state: BlockDecoderState,
    in_progress: Block,
    vlq_decoder: VLQDecoder,
    bytes_remaining: usize,
    memory: Option<Arc<dyn BlockMemoryReservation>>,
}

#[derive(Debug)]
pub(crate) enum BlockDecoderState {
    Count,
    Size,
    Data,
    Sync,
    Finished,
}

impl Default for BlockDecoder {
    fn default() -> Self {
        Self {
            state: BlockDecoderState::Count,
            in_progress: Default::default(),
            vlq_decoder: Default::default(),
            bytes_remaining: 0,
            memory: None,
        }
    }
}

impl BlockDecoder {
    pub(crate) fn with_memory_reservation(memory: Option<Arc<dyn BlockMemoryReservation>>) -> Self {
        Self {
            memory,
            ..Self::default()
        }
    }

    pub(crate) fn memory(&self) -> Option<&dyn BlockMemoryReservation> {
        self.memory.as_deref()
    }

    pub(crate) fn reconcile_memory(&self) -> Result<(), AvroError> {
        if let Some(owner) = self.memory() {
            owner.resize(self.in_progress.data.capacity())?;
        }
        Ok(())
    }

    /// Parse [`Block`] from `buf`, returning the number of bytes read
    ///
    /// This method can be called multiple times with consecutive chunks of data, allowing
    /// integration with chunked IO systems like [`BufRead::fill_buf`]
    ///
    /// All errors should be considered fatal, and decoding aborted
    ///
    /// Once an entire [`Block`] has been decoded this method will not read any further
    /// input bytes, until [`Self::flush`] is called. Afterwards [`Self::decode`]
    /// can then be used again to read the next block, if any
    ///
    /// [`BufRead::fill_buf`]: std::io::BufRead::fill_buf
    #[cfg(any(test, feature = "async"))]
    pub fn decode(&mut self, buf: &[u8]) -> Result<usize, AvroError> {
        self.decode_buffered(buf, false)
            .map(|(consumed, _)| consumed)
    }

    /// Lend a complete compressed payload to the synchronous decoder.
    /// The caller must inflate it before consuming the current input.
    /// A split payload or sync marker always uses the owned block.
    pub(crate) fn decode_buffered<'a>(
        &mut self,
        mut buf: &'a [u8],
        borrow_compressed: bool,
    ) -> Result<(usize, Option<&'a [u8]>), AvroError> {
        let mut borrowed = None;
        let max_read = buf.len();
        while !buf.is_empty() {
            match self.state {
                BlockDecoderState::Count => {
                    if let Some(c) = self.vlq_decoder.long(&mut buf)? {
                        self.in_progress.count = c.try_into().map_err(|_| {
                            AvroError::ParseError(format!(
                                "Block count cannot be negative, got {c}"
                            ))
                        })?;

                        self.state = BlockDecoderState::Size;
                    }
                }
                BlockDecoderState::Size => {
                    if let Some(c) = self.vlq_decoder.long(&mut buf)? {
                        self.bytes_remaining = c.try_into().map_err(|_| {
                            AvroError::ParseError(format!("Block size cannot be negative, got {c}"))
                        })?;

                        // Only reserve what the current input backs: the block size is
                        // input specified so could be an extreme value (e.g. i64::MAX)
                        // in case of corrupted/malicious input. The rest is reserved
                        // lazily by `extend_from_slice` below as data arrives.
                        if self.memory.is_none() {
                            self.in_progress
                                .data
                                .reserve(self.bytes_remaining.min(buf.len()));
                        }
                        self.state = BlockDecoderState::Data;
                    }
                }
                BlockDecoderState::Data => {
                    let to_read = self.bytes_remaining.min(buf.len());
                    // A complete suffix also guarantees that the common sync
                    // state below finishes before this input can be released.
                    if borrow_compressed
                        && self.in_progress.data.is_empty()
                        && buf.len() - to_read >= 16
                    {
                        borrowed = Some(&buf[..to_read]);
                    } else {
                        self.append_payload(&buf[..to_read])?;
                    }
                    buf = &buf[to_read..];
                    self.bytes_remaining -= to_read;
                    if self.bytes_remaining == 0 {
                        self.bytes_remaining = 16;
                        self.state = BlockDecoderState::Sync;
                    }
                }
                BlockDecoderState::Sync => {
                    let to_decode = buf.len().min(self.bytes_remaining);
                    // Fill from the front: the marker may arrive split across decode() calls.
                    let offset = 16 - self.bytes_remaining;
                    self.in_progress.sync[offset..offset + to_decode]
                        .copy_from_slice(&buf[..to_decode]);
                    self.bytes_remaining -= to_decode;
                    buf = &buf[to_decode..];
                    if self.bytes_remaining == 0 {
                        self.state = BlockDecoderState::Finished;
                    }
                }
                BlockDecoderState::Finished => break,
            }
        }
        Ok((max_read - buf.len(), borrowed))
    }

    fn append_payload(&mut self, bytes: &[u8]) -> Result<(), AvroError> {
        if let Some(owner) = &self.memory {
            let required = self
                .in_progress
                .data
                .len()
                .checked_add(bytes.len())
                .ok_or_else(|| AvroError::ParseError("Avro block capacity overflow".to_string()))?;
            // Amortize ordinary input fragments while admitting only
            // capacity backed by the remaining block length.
            let capacity = self.in_progress.data.capacity();
            let growth = if required > capacity {
                capacity.saturating_mul(2)
            } else {
                capacity
            };
            let total = self
                .in_progress
                .data
                .len()
                .checked_add(self.bytes_remaining)
                .ok_or_else(|| AvroError::ParseError("Avro block capacity overflow".to_string()))?;
            block_memory::reserve(
                &mut self.in_progress.data,
                required.max(growth.min(total)),
                0,
                Some(owner.as_ref()),
            )?;
        }
        self.in_progress.data.extend_from_slice(bytes);
        Ok(())
    }

    /// Flush this decoder returning the parsed [`Block`] if any
    pub fn flush(&mut self) -> Option<Block> {
        match self.state {
            BlockDecoderState::Finished => {
                self.state = BlockDecoderState::Count;
                Some(std::mem::take(&mut self.in_progress))
            }
            _ => None,
        }
    }

    /// Validate EOF only at an untouched block boundary, including the count varint.
    pub(crate) fn finish(&self) -> Result<(), AvroError> {
        if matches!(self.state, BlockDecoderState::Count) && self.vlq_decoder.is_empty() {
            Ok(())
        } else {
            Err(AvroError::ParseError(
                "Truncated Avro block at EOF".to_string(),
            ))
        }
    }
}

#[cfg(feature = "async")]
impl BlockDecoder {
    pub(crate) fn state(&self) -> &BlockDecoderState {
        &self.state
    }

    pub(crate) fn bytes_remaining(&self) -> usize {
        self.bytes_remaining
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Zig-zag encode `value` as an Avro `long` (variable-length integer).
    fn encode_long(value: i64, out: &mut Vec<u8>) {
        let mut n = ((value << 1) ^ (value >> 63)) as u64;
        while n >= 0x80 {
            out.push((n as u8) | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    }

    #[test]
    fn buffered_payload_is_borrowed_only_through_a_complete_sync_marker() {
        #[derive(Debug)]
        struct Tracked(std::sync::atomic::AtomicUsize);
        impl BlockMemoryReservation for Tracked {
            fn resize(&self, bytes: usize) -> Result<(), arrow_schema::ArrowError> {
                self.0
                    .fetch_max(bytes, std::sync::atomic::Ordering::Relaxed);
                Ok(())
            }
        }
        let mut bytes = Vec::new();
        encode_long(135, &mut bytes);
        encode_long(90, &mut bytes);
        let start = bytes.len();
        bytes.extend(0..90);
        bytes.extend_from_slice(&[4; 16]);
        let end = bytes.len();
        bytes.extend_from_slice(&[9, 8, 7]);
        for allow in [true, false] {
            for split in 0..=end {
                let owner = Arc::new(Tracked(std::sync::atomic::AtomicUsize::new(0)));
                let mut decoder = BlockDecoder::with_memory_reservation(Some(owner.clone()));
                let (used, mut loan) = decoder.decode_buffered(&bytes[..split], allow).unwrap();
                assert_eq!(used, split);
                if split < end {
                    assert!(loan.is_none());
                    assert!(decoder.flush().is_none());
                    let (rest, tail) = decoder.decode_buffered(&bytes[split..], allow).unwrap();
                    loan = tail;
                    assert_eq!(used + rest, end);
                }
                let block = decoder.flush().unwrap();
                let data = loan.unwrap_or(&block.data);
                assert_eq!(block.count, 135);
                assert_eq!(data, &bytes[start..start + 90]);
                assert_eq!(block.sync, [4; 16]);
                let expected = allow && (split <= start || split == end);
                assert_eq!(loan.is_some(), expected, "split {split}");
                let peak = owner.0.load(std::sync::atomic::Ordering::Relaxed);
                if expected {
                    assert_eq!(data.as_ptr(), bytes[start..].as_ptr());
                    assert_eq!(block.data.capacity(), 0);
                    assert_eq!(peak, 0);
                } else {
                    assert!(peak >= 90);
                }
                assert!(decoder.flush().is_none());
                decoder.finish().unwrap();
            }
        }
    }

    #[test]
    fn test_oversized_block_size_bounds_reserve() {
        // A block advertising `i64::MAX` bytes must not reserve that up front when only
        // a few payload bytes are present, or a crafted OCF aborts on a huge alloc (#10234).
        let mut buf = Vec::new();
        encode_long(1, &mut buf); // object count
        encode_long(i64::MAX, &mut buf); // attacker-controlled block size
        buf.extend_from_slice(&[0u8; 8]); // a handful of real bytes

        let mut decoder = BlockDecoder::default();
        let read = decoder.decode(&buf).unwrap();

        assert_eq!(read, buf.len(), "all available input should be consumed");
        assert!(
            decoder.in_progress.data.capacity() <= buf.len(),
            "capacity {} must stay bounded by available input {}, not the advertised i64::MAX",
            decoder.in_progress.data.capacity(),
            buf.len(),
        );
    }

    #[test]
    fn test_negative_block_size_errors() {
        let mut buf = Vec::new();
        encode_long(1, &mut buf); // object count
        encode_long(-1, &mut buf); // invalid (negative) block size

        let mut decoder = BlockDecoder::default();
        let err = decoder.decode(&buf).unwrap_err();
        assert!(
            err.to_string().contains("Block size cannot be negative"),
            "unexpected error: {err}",
        );
    }

    #[test]
    fn test_well_formed_block_round_trips() {
        // The capped reserve must not change decoding of a normal block.
        let payload = [1u8, 2, 3, 4];
        let sync = [7u8; 16];
        let mut buf = Vec::new();
        encode_long(2, &mut buf); // object count
        encode_long(payload.len() as i64, &mut buf); // block size
        buf.extend_from_slice(&payload);
        buf.extend_from_slice(&sync);

        let mut decoder = BlockDecoder::default();
        assert_eq!(decoder.decode(&buf).unwrap(), buf.len());
        let block = decoder.flush().expect("a complete block");
        assert_eq!(block.count, 2);
        assert_eq!(block.data, payload);
        assert_eq!(block.sync, sync);
    }

    #[test]
    fn test_sync_marker_split_across_decode_calls() {
        // count=1 (zig-zag 0x02), size=1 (0x02), one data byte, 16-byte sync marker
        let sync: [u8; 16] = core::array::from_fn(|i| i as u8);
        let mut block_bytes = vec![0x02, 0x02, 0xAA];
        block_bytes.extend_from_slice(&sync);

        for chunk_size in 1..block_bytes.len() {
            let mut decoder = BlockDecoder::default();
            for chunk in block_bytes.chunks(chunk_size) {
                decoder.decode(chunk).unwrap();
            }
            let block = decoder.flush().expect("complete block");
            assert_eq!(block.count, 1);
            assert_eq!(block.data, vec![0xAA]);
            assert_eq!(block.sync, sync, "chunk_size {chunk_size}");
        }
    }
}
