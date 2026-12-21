// Modified by ShardLoom for strict booleans and projected reads.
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

use crate::errors::AvroError;
use crate::reader::vlq;

/// A wrapper around a byte slice, providing low-level decoding for Avro
///
/// <https://avro.apache.org/docs/1.11.1/specification/#encodings>
#[derive(Debug)]
pub(crate) struct AvroCursor<'a> {
    buf: &'a [u8],
    start_len: usize,
}

impl<'a> AvroCursor<'a> {
    pub(crate) fn new(buf: &'a [u8]) -> Self {
        Self {
            buf,
            start_len: buf.len(),
        }
    }

    /// Returns the current cursor position
    #[inline]
    pub(crate) fn position(&self) -> usize {
        self.start_len - self.buf.len()
    }

    /// A sized array or map block lends only its payload to the item
    /// decoder. Preserve the first failing cursor, including nested blocks.
    pub(crate) fn sized_block(
        &mut self,
        size: usize,
        read: impl FnOnce(&mut Self) -> Result<(), AvroError>,
    ) -> Result<(), AvroError> {
        let mut block = Self::new(&self.buf[..size.min(self.buf.len())]);
        let result = read(&mut block);
        let consumed = block.position();
        self.buf = &self.buf[consumed..];
        result?;
        if consumed != size {
            return Err(AvroError::ParseError(format!(
                "Avro collection block declared {size} bytes but consumed {consumed}"
            )));
        }
        Ok(())
    }

    /// Read a single `u8`
    #[inline]
    pub(crate) fn get_u8(&mut self) -> Result<u8, AvroError> {
        match self.buf.first().copied() {
            Some(x) => {
                self.buf = &self.buf[1..];
                Ok(x)
            }
            None => Err(AvroError::EOF("Unexpected EOF".to_string())),
        }
    }

    #[inline]
    pub(crate) fn get_bool(&mut self) -> Result<bool, AvroError> {
        match self.get_u8()? {
            0 => Ok(false),
            1 => Ok(true),
            value => Err(AvroError::ParseError(format!(
                "Invalid boolean byte {value}"
            ))),
        }
    }

    #[inline]
    pub(crate) fn read_vlq(&mut self) -> Result<u64, AvroError> {
        let (val, offset) = vlq::read_varint(self.buf)
            .ok_or_else(|| AvroError::ParseError("bad varint".to_string()))?;
        self.buf = &self.buf[offset..];
        Ok(val)
    }

    #[inline]
    pub(crate) fn get_int(&mut self) -> Result<i32, AvroError> {
        // An int has at most five bytes. An overlong zero can fit u32
        // numerically and still be invalid on the wire.
        let (varint, width) = vlq::read_varint(self.buf)
            .ok_or_else(|| AvroError::ParseError("bad varint".to_string()))?;
        if width > 5 || varint > u64::from(u32::MAX) {
            return Err(AvroError::ParseError("varint overflow".to_string()));
        }
        self.buf = &self.buf[width..];
        let val = varint as u32;
        Ok((val >> 1) as i32 ^ -((val & 1) as i32))
    }

    #[inline]
    pub(crate) fn get_long(&mut self) -> Result<i64, AvroError> {
        let val = self.read_vlq()?;
        Ok((val >> 1) as i64 ^ -((val & 1) as i64))
    }

    pub(crate) fn get_bytes(&mut self) -> Result<&'a [u8], AvroError> {
        let len: usize = self
            .get_long()?
            .try_into()
            .map_err(|_| AvroError::ParseError("offset overflow reading avro bytes".to_string()))?;

        if self.buf.len() < len {
            return Err(AvroError::EOF("Unexpected EOF reading bytes".to_string()));
        }
        let ret = &self.buf[..len];
        self.buf = &self.buf[len..];
        Ok(ret)
    }

    /// Advance over an omitted length-delimited field. A nonnegative
    /// zigzag length has a clear low bit. Accept a short prefix only if
    /// the whole value fits in this cursor (including a sized child).
    /// Leave all other prefixes untouched for the ordinary parser so that
    /// even a truncated value consumes exactly its original length prefix.
    #[inline]
    pub(crate) fn skip_bytes(&mut self) -> Result<(), AvroError> {
        let end = match self.buf {
            [lo, ..] if lo & 0x81 == 0 => 1 + usize::from(lo >> 1),
            [lo, hi, ..] if lo & 0x81 == 0x80 && *hi < 0x80 => {
                2 + usize::from((lo & 0x7f) >> 1) + (usize::from(*hi) << 6)
            }
            _ => return self.get_bytes().map(|_| ()),
        };
        if let Some(rest) = self.buf.get(end..) {
            self.buf = rest;
            Ok(())
        } else {
            self.get_bytes().map(|_| ())
        }
    }

    #[inline]
    pub(crate) fn get_float(&mut self) -> Result<f32, AvroError> {
        if self.buf.len() < 4 {
            return Err(AvroError::EOF("Unexpected EOF reading float".to_string()));
        }
        let ret = f32::from_le_bytes(self.buf[..4].try_into().unwrap());
        self.buf = &self.buf[4..];
        Ok(ret)
    }

    #[inline]
    pub(crate) fn get_double(&mut self) -> Result<f64, AvroError> {
        if self.buf.len() < 8 {
            return Err(AvroError::EOF("Unexpected EOF reading double".to_string()));
        }
        let ret = f64::from_le_bytes(self.buf[..8].try_into().unwrap());
        self.buf = &self.buf[8..];
        Ok(ret)
    }

    /// Read exactly `n` bytes from the buffer (e.g. for Avro `fixed`).
    pub(crate) fn get_fixed(&mut self, n: usize) -> Result<&'a [u8], AvroError> {
        if self.buf.len() < n {
            return Err(AvroError::EOF("Unexpected EOF reading fixed".to_string()));
        }
        let ret = &self.buf[..n];
        self.buf = &self.buf[n..];
        Ok(ret)
    }

    #[inline]
    pub(crate) fn skip_int(&mut self) -> Result<(), AvroError> {
        self.get_int().map(|_| ())
    }

    // At a value boundary every long ending in the next eight bytes fits:
    // overflow is possible only in the tenth byte. Consume whole values only,
    // never a prefix of the next field. The ordinary check handles wide values,
    // short input, and tails that could reach the next projection.
    #[inline]
    pub(crate) fn skip_longs(&mut self, mut count: usize) -> Result<(), AvroError> {
        while count >= 4 {
            let Some(bytes) = self.buf.first_chunk::<8>() else {
                break;
            };
            let ends = !u64::from_le_bytes(*bytes) & 0x8080_8080_8080_8080;
            let values = ends.count_ones() as usize;
            if values == 0 || values > count {
                break;
            }
            self.buf = &self.buf[8 - ends.leading_zeros() as usize / 8..];
            count -= values;
        }
        for _ in 0..count {
            self.skip_long()?;
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn skip_long(&mut self) -> Result<(), AvroError> {
        let offset = vlq::skip_varint(self.buf)
            .ok_or_else(|| AvroError::ParseError("bad varint".to_string()))?;
        // skip_varint invalidates encodings that are out of range for i64,
        // so we are good.
        self.buf = &self.buf[offset..];
        Ok(())
    }
}
