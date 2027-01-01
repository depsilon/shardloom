// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use crate::arrow::physical_values::DictionaryBlock;
use bytes::Bytes;

use crate::encodings::rle::{MAX_RLE_DICTIONARY_BIT_WIDTH, RleDecoder};
use crate::errors::{ParquetError, Result};

/// Decoder for `Encoding::RLE_DICTIONARY` indices
pub struct DictIndexDecoder {
    /// Decoder for the dictionary offsets array
    decoder: RleDecoder,

    /// We want to decode the offsets in chunks so we will maintain an internal buffer of decoded
    /// offsets
    index_buf: Box<[i32; 1024]>,
    /// Current length of `index_buf`
    index_buf_len: usize,
    /// Current offset into `index_buf`. If `index_buf_offset` == `index_buf_len` then we've consumed
    /// the entire buffer and need to decode another chunk of offsets.
    index_offset: usize,

    /// This is a maximum as the null count is not always known, e.g. value data from
    /// a v1 data page
    max_remaining_values: usize,
}

impl DictIndexDecoder {
    /// Create a new [`DictIndexDecoder`] with the provided data page, the number of levels
    /// associated with this data page, and the number of non-null values (if known)
    pub fn new(data: Bytes, num_levels: usize, num_values: Option<usize>) -> Result<Self> {
        let bit_width = *data
            .first()
            .ok_or_else(|| general_err!("dictionary index page is empty"))?;
        if bit_width > MAX_RLE_DICTIONARY_BIT_WIDTH {
            return Err(general_err!(
                "Invalid or corrupted RLE bit width {bit_width}. Max allowed is {MAX_RLE_DICTIONARY_BIT_WIDTH}"
            ));
        }
        let mut decoder = RleDecoder::new(bit_width);
        decoder.set_data(data.slice(1..))?;

        Ok(Self {
            decoder,
            index_buf: Box::new([0; 1024]),
            index_buf_len: 0,
            index_offset: 0,
            max_remaining_values: num_values.unwrap_or(num_levels),
        })
    }

    /// Read up to `len` values, returning the number of values read
    /// and calling `f` with each decoded dictionary index
    ///
    /// Will short-circuit and return on error
    #[inline(always)]
    pub fn read<F: FnMut(&[i32]) -> Result<()>>(&mut self, len: usize, mut f: F) -> Result<usize> {
        let total_to_read = len.min(self.max_remaining_values);

        let mut values_read = 0;

        let index_buf = self.index_buf.as_mut();
        while values_read < total_to_read {
            if self.index_offset == self.index_buf_len {
                // We've consumed the entire index buffer so we need to reload it before proceeding
                let read = self.decoder.get_batch(index_buf)?;
                if read == 0 {
                    break;
                }
                self.index_buf_len = read;
                self.index_offset = 0;
            }

            let available = self.index_buf_len - self.index_offset;
            let n = available.min(total_to_read - values_read);

            f(&index_buf[self.index_offset..self.index_offset + n])?;

            self.index_offset += n;
            values_read += n;
        }
        self.max_remaining_values -= values_read;

        Ok(values_read)
    }

    /// Borrow one physical run or packed tile, respecting V2's value
    /// bound and any outstanding read-ahead from the ordinary API.
    pub fn next_block(&mut self, limit: usize) -> Result<Option<DictionaryBlock<'_>>> {
        let limit = limit
            .min(self.max_remaining_values)
            .min(self.index_buf.len());
        if limit == 0 {
            return Ok(None);
        }
        if self.index_offset == self.index_buf_len {
            let (len, repeated) = self.decoder.dictionary_run(limit)?;
            if let Some(value) = repeated {
                self.max_remaining_values -= len;
                return Ok(Some(DictionaryBlock::Repeated {
                    code: value as u32,
                    count: len,
                }));
            }
            if len == 0 {
                return Ok(None);
            }
            self.index_offset = 0;
            self.index_buf_len = self.decoder.get_batch(&mut self.index_buf[..len])?;
            if self.index_buf_len != len {
                return Err(eof_err!("truncated packed dictionary codes"));
            }
        }
        let first = self.index_offset;
        let len = limit.min(self.index_buf_len - first);
        self.index_offset += len;
        self.max_remaining_values -= len;
        Ok(Some(DictionaryBlock::Packed(
            &self.index_buf[first..self.index_offset],
        )))
    }

    /// Skip up to `to_skip` values, returning the number of values skipped
    pub fn skip(&mut self, to_skip: usize) -> Result<usize> {
        let to_skip = to_skip.min(self.max_remaining_values);

        let mut values_skip = 0;
        while values_skip < to_skip {
            if self.index_offset == self.index_buf_len {
                // Instead of reloading the buffer, just skip in the decoder
                let skip = self.decoder.skip(to_skip - values_skip)?;

                if skip == 0 {
                    break;
                }

                self.max_remaining_values -= skip;
                values_skip += skip;
            } else {
                // We still have indices buffered, so skip within the buffer
                let skip = (to_skip - values_skip).min(self.index_buf_len - self.index_offset);

                self.index_offset += skip;
                self.max_remaining_values -= skip;
                values_skip += skip;
            }
        }
        Ok(values_skip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dictionary_blocks_preserve_runs_padding_and_the_shared_cursor() {
        // Three ones, eight packed codes, then five zeros. Only the first
        // three zeros are part of the declared value population.
        let data = Bytes::from_static(&[1, 6, 1, 3, 0b1010_1010, 10, 0]);
        let mut codes = DictIndexDecoder::new(data.clone(), 17, Some(14)).unwrap();
        assert!(codes.next_block(0).unwrap().is_none());
        for count in [2, 1] {
            assert!(matches!(codes.next_block(2).unwrap(),
                Some(DictionaryBlock::Repeated { code: 1, count: n }) if n == count));
        }
        assert!(matches!(
            codes.next_block(3).unwrap(),
            Some(DictionaryBlock::Packed(&[0, 1, 0]))
        ));
        assert!(matches!(
            codes.next_block(99).unwrap(),
            Some(DictionaryBlock::Packed(&[1, 0, 1, 0, 1]))
        ));
        assert!(matches!(
            codes.next_block(99).unwrap(),
            Some(DictionaryBlock::Repeated { code: 0, count: 3 })
        ));
        assert!(codes.next_block(1).unwrap().is_none());
        let mut codes = DictIndexDecoder::new(data, 14, None).unwrap();
        assert_eq!(codes.read(1, |_| Ok(())).unwrap(), 1);
        assert_eq!(codes.skip(1).unwrap(), 1);
        assert!(matches!(
            codes.next_block(3).unwrap(),
            Some(DictionaryBlock::Packed(&[1, 0, 1]))
        ));
        assert_eq!(codes.skip(64).unwrap(), 9);
        assert!(codes.next_block(1).unwrap().is_none());
    }

    #[test]
    fn dictionary_blocks_bound_long_runs_and_reject_short_packed_data() {
        let mut codes =
            DictIndexDecoder::new(Bytes::from_static(&[0, 0x82, 0x10]), 1025, None).unwrap();
        for count in [1024, 1] {
            assert!(matches!(codes.next_block(2048).unwrap(),
                Some(DictionaryBlock::Repeated { code: 0, count: n }) if n == count));
        }
        let mut codes = DictIndexDecoder::new(Bytes::from_static(&[4, 3, 1]), 8, None).unwrap();
        assert!(codes.next_block(8).is_err());
    }

    #[test]
    fn test_dict_index_decoder_empty_data() {
        let Err(err) = DictIndexDecoder::new(Bytes::new(), 0, None) else {
            panic!("expected error");
        };
        assert_eq!(
            err.to_string(),
            "Parquet error: dictionary index page is empty"
        );
    }

    #[test]
    fn test_dict_index_decoder_invalid_bit_width() {
        let data = Bytes::from_static(&[33, 0, 0, 0]);
        let Err(err) = DictIndexDecoder::new(data, 1, None) else {
            panic!("expected error");
        };
        assert_eq!(
            err.to_string(),
            "Parquet error: Invalid or corrupted RLE bit width 33. Max allowed is 32"
        );
    }
}
