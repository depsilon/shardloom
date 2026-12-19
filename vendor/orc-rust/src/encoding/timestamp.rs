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

use std::marker::PhantomData;

use arrow::datatypes::{ArrowTimestampType, TimeUnit};
use bytes::Bytes;
use snafu::ensure;

use crate::reader::memory::decoded::{Memory, Values};

use crate::{
    encoding::{PrimitiveValueDecoder, PrimitiveValueEncoder},
    error::{DecodeTimestampSnafu, EncodeTimestampSnafu, OutOfSpecSnafu, Result},
    memory::EstimateMemory,
};

const NANOSECONDS_IN_SECOND: i64 = 1_000_000_000;

/// Encodes Arrow timestamps into the two integer streams used by ORC timestamps.
pub struct TimestampEncoder<T: ArrowTimestampType> {
    base_from_epoch: i64,
    data: Box<dyn PrimitiveValueEncoder<i64>>,
    secondary: Box<dyn PrimitiveValueEncoder<i64>>,
    _marker: PhantomData<T>,
}

impl<T: ArrowTimestampType> TimestampEncoder<T> {
    pub fn new(
        base_from_epoch: i64,
        data: Box<dyn PrimitiveValueEncoder<i64>>,
        secondary: Box<dyn PrimitiveValueEncoder<i64>>,
    ) -> Self {
        Self {
            base_from_epoch,
            data,
            secondary,
            _marker: PhantomData,
        }
    }

    pub fn encode(&mut self, values: &[T::Native]) -> Result<()> {
        let (units_per_second, nanoseconds_per_unit) = match T::UNIT {
            TimeUnit::Second => (1, NANOSECONDS_IN_SECOND),
            TimeUnit::Millisecond => (1_000, 1_000_000),
            TimeUnit::Microsecond => (1_000_000, 1_000),
            TimeUnit::Nanosecond => (NANOSECONDS_IN_SECOND, 1),
        };

        let mut data = Vec::with_capacity(values.len());
        let mut secondary = Vec::with_capacity(values.len());
        for &value in values {
            let mut seconds = value.div_euclid(units_per_second);
            let nanoseconds = value.rem_euclid(units_per_second) * nanoseconds_per_unit;

            // ORC-763 makes this interval immediately before the Unix epoch
            // impossible to represent without changing the decoded value.
            ensure!(
                seconds != -1 || nanoseconds <= 999_999,
                EncodeTimestampSnafu {
                    value,
                    time_unit: T::UNIT,
                }
            );
            if seconds < 0 && nanoseconds > 999_999 {
                seconds += 1;
            }
            let Some(seconds) = seconds.checked_sub(self.base_from_epoch) else {
                return EncodeTimestampSnafu {
                    value,
                    time_unit: T::UNIT,
                }
                .fail();
            };

            // The last three bits store how many trailing decimal zeros were removed.
            let encoded_nanoseconds = if nanoseconds == 0 {
                0
            } else if nanoseconds % 100 != 0 {
                nanoseconds << 3
            } else {
                let mut nanoseconds = nanoseconds / 100;
                let mut trailing = 1;
                while nanoseconds % 10 == 0 && trailing < 7 {
                    nanoseconds /= 10;
                    trailing += 1;
                }
                (nanoseconds << 3) | trailing
            };

            data.push(seconds);
            secondary.push(encoded_nanoseconds);
        }

        self.data.write_slice(&data);
        self.secondary.write_slice(&secondary);
        Ok(())
    }

    pub fn take_inner(&mut self) -> (Bytes, Bytes) {
        (self.data.take_inner(), self.secondary.take_inner())
    }
}

impl<T: ArrowTimestampType> EstimateMemory for TimestampEncoder<T> {
    fn estimate_memory_size(&self) -> usize {
        self.data.estimate_memory_size() + self.secondary.estimate_memory_size()
    }
}

pub struct TimestampDecoder<T: ArrowTimestampType> {
    base_from_epoch: i64,
    data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    _marker: PhantomData<T>,
    memory: Memory,
    cpp_writer: bool,
}

impl<T: ArrowTimestampType> TimestampDecoder<T> {
    pub(crate) fn with_cpp_writer(mut self, cpp_writer: bool) -> Self {
        self.cpp_writer = cpp_writer;
        self
    }

    pub(crate) fn with_memory(mut self, memory: Memory) -> Self {
        self.memory = memory;
        self
    }

    pub fn new(
        base_from_epoch: i64,
        data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
        secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    ) -> Self {
        Self {
            base_from_epoch,
            data,
            secondary,
            _marker: PhantomData,
            memory: None,
            cpp_writer: false,
        }
    }
}

impl<T: ArrowTimestampType> PrimitiveValueDecoder<T::Native> for TimestampDecoder<T> {
    fn skip(&mut self, n: usize) -> Result<()> {
        self.data.skip(n)?;
        self.secondary.skip(n)?;
        Ok(())
    }

    fn decode(&mut self, out: &mut [T::Native]) -> Result<()> {
        // TODO: can probably optimize, reuse buffers?
        let mut data = Values::<i64>::zeroed(out.len(), &self.memory)?;
        let mut secondary = Values::<i64>::zeroed(out.len(), &self.memory)?;
        self.data.decode(&mut data)?;
        self.secondary.decode(&mut secondary)?;
        for (index, (&seconds_since_orc_base, &nanoseconds)) in
            data.iter().zip(secondary.iter()).enumerate()
        {
            out[index] = decode_timestamp::<T>(
                self.base_from_epoch,
                seconds_since_orc_base,
                nanoseconds,
                self.cpp_writer,
            )?;
        }
        Ok(())
    }
}

/// Arrow TimestampNanosecond type cannot represent the full datetime range of
/// the ORC Timestamp type, so this iterator provides the ability to decode the
/// raw nanoseconds without restricting it to the Arrow TimestampNanosecond range.
pub struct TimestampNanosecondAsDecimalDecoder {
    base_from_epoch: i64,
    data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    memory: Memory,
    cpp_writer: bool,
}

impl TimestampNanosecondAsDecimalDecoder {
    pub(crate) fn with_cpp_writer(mut self, cpp_writer: bool) -> Self {
        self.cpp_writer = cpp_writer;
        self
    }

    pub(crate) fn with_memory(mut self, memory: Memory) -> Self {
        self.memory = memory;
        self
    }

    pub fn new(
        base_from_epoch: i64,
        data: Box<dyn PrimitiveValueDecoder<i64> + Send>,
        secondary: Box<dyn PrimitiveValueDecoder<i64> + Send>,
    ) -> Self {
        Self {
            base_from_epoch,
            data,
            secondary,
            memory: None,
            cpp_writer: false,
        }
    }
}

impl PrimitiveValueDecoder<i128> for TimestampNanosecondAsDecimalDecoder {
    fn skip(&mut self, n: usize) -> Result<()> {
        self.data.skip(n)?;
        self.secondary.skip(n)?;
        Ok(())
    }

    fn decode(&mut self, out: &mut [i128]) -> Result<()> {
        // TODO: can probably optimize, reuse buffers?
        let mut data = Values::<i64>::zeroed(out.len(), &self.memory)?;
        let mut secondary = Values::<i64>::zeroed(out.len(), &self.memory)?;
        self.data.decode(&mut data)?;
        self.secondary.decode(&mut secondary)?;
        for (index, (&seconds_since_orc_base, &nanoseconds)) in
            data.iter().zip(secondary.iter()).enumerate()
        {
            out[index] = decode_timestamp_as_i128(
                self.base_from_epoch,
                seconds_since_orc_base,
                nanoseconds,
                self.cpp_writer,
            )?;
        }
        Ok(())
    }
}

fn decode(base: i64, data: i64, encoded: i64, cpp_writer: bool) -> Result<(i128, i64, u64)> {
    // Some C++ writers split ticks by truncation toward zero and store the
    // signed remainder in the high bits of SECONDARY. Shift *before* taking
    // the magnitude because the low three bits are an unsigned zero count.
    let negative_fraction = encoded < 0;
    ensure!(
        !negative_fraction || cpp_writer,
        OutOfSpecSnafu {
            msg: "negative encoded timestamp nanoseconds"
        }
    );
    let zeros = encoded & 0x7;
    let mut nanoseconds = (encoded >> 3).unsigned_abs();
    // Multiply by powers of 10 to get back the trailing zeros
    // TODO: would it be more efficient to unroll this? (if LLVM doesn't already do so)
    if zeros != 0 {
        nanoseconds = nanoseconds
            .checked_mul(10_u64.pow(zeros as u32 + 1))
            .ok_or_else(|| {
                OutOfSpecSnafu {
                    msg: "timestamp nanoseconds expansion overflow",
                }
                .build()
            })?;
    }
    ensure!(
        nanoseconds < 1_000_000_000,
        OutOfSpecSnafu {
            msg: "timestamp nanoseconds exceed one second"
        }
    );
    let seconds_since_epoch = data.checked_add(base).ok_or_else(|| {
        OutOfSpecSnafu {
            msg: "timestamp epoch conversion overflow",
        }
        .build()
    })?;
    // Timestamps below the UNIX epoch with nanoseconds > 999_999 need to be
    // adjusted to have 1 second subtracted due to ORC-763:
    // https://issues.apache.org/jira/browse/ORC-763
    let seconds = if negative_fraction {
        ensure!(
            seconds_since_epoch <= 0,
            OutOfSpecSnafu {
                msg: "negative fraction after the Unix epoch"
            }
        );
        // Canonicalize to the previous second and a positive remainder.
        // Do not then apply the ORC-763 adjustment a second time.
        nanoseconds = NANOSECONDS_IN_SECOND as u64 - nanoseconds;
        seconds_since_epoch.checked_sub(1).ok_or_else(|| {
            OutOfSpecSnafu {
                msg: "timestamp signed fraction underflow",
            }
            .build()
        })?
    } else if seconds_since_epoch < 0 && nanoseconds > 999_999 {
        seconds_since_epoch.checked_sub(1).ok_or_else(|| {
            OutOfSpecSnafu {
                msg: "timestamp negative fraction adjustment overflow",
            }
            .build()
        })?
    } else {
        seconds_since_epoch
    };
    // Convert into nanoseconds since epoch, which Arrow uses as native representation
    // of timestamps
    // The timestamp may overflow i64 as ORC encodes them as a pair of (seconds, nanoseconds)
    // while we encode them as a single i64 of nanoseconds in Arrow.
    let nanoseconds_since_epoch =
        (seconds as i128 * NANOSECONDS_IN_SECOND as i128) + (nanoseconds as i128);
    // Returning seconds & nanoseconds only for error message
    // TODO: does the error message really need those details? Can simplify by removing.
    Ok((nanoseconds_since_epoch, seconds, nanoseconds))
}

fn decode_timestamp<T: ArrowTimestampType>(
    base: i64,
    seconds_since_orc_base: i64,
    nanoseconds: i64,
    cpp_writer: bool,
) -> Result<i64> {
    let (nanoseconds_since_epoch, seconds, nanoseconds) =
        decode(base, seconds_since_orc_base, nanoseconds, cpp_writer)?;

    let nanoseconds_in_timeunit = match T::UNIT {
        TimeUnit::Second => 1_000_000_000,
        TimeUnit::Millisecond => 1_000_000,
        TimeUnit::Microsecond => 1_000,
        TimeUnit::Nanosecond => 1,
    };

    // Error if loss of precision
    // TODO: make this configurable (e.g. can succeed but truncate)
    ensure!(
        nanoseconds_since_epoch % nanoseconds_in_timeunit == 0,
        DecodeTimestampSnafu {
            seconds,
            nanoseconds,
            to_time_unit: T::UNIT,
        }
    );

    // Convert to i64 and error if overflow
    let num_since_epoch = (nanoseconds_since_epoch / nanoseconds_in_timeunit)
        .try_into()
        .or_else(|_| {
            DecodeTimestampSnafu {
                seconds,
                nanoseconds,
                to_time_unit: T::UNIT,
            }
            .fail()
        })?;

    Ok(num_since_epoch)
}

fn decode_timestamp_as_i128(
    base: i64,
    seconds_since_orc_base: i64,
    nanoseconds: i64,
    cpp_writer: bool,
) -> Result<i128> {
    let (nanoseconds_since_epoch, _, _) =
        decode(base, seconds_since_orc_base, nanoseconds, cpp_writer)?;
    Ok(nanoseconds_since_epoch)
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow::datatypes::{
        TimestampMicrosecondType, TimestampMillisecondType, TimestampNanosecondType,
        TimestampSecondType,
    };

    use crate::encoding::integer::{
        rle_v2::{RleV2Decoder, RleV2Encoder},
        SignedEncoding, UnsignedEncoding,
    };

    use super::*;

    const ORC_EPOCH_SECONDS: i64 = 1_420_070_400;

    #[test]
    fn malformed_timestamp_streams_return_errors_without_wrapping() {
        for (base, seconds, nanos) in [
            (ORC_EPOCH_SECONDS, i64::MAX, 0),
            (0, i64::MIN, 8_000_000),
            (0, 0, -1),
            (0, 0, i64::MAX),
            (0, 0, 8_000_000_000),
        ] {
            assert!(decode(base, seconds, nanos, false).is_err());
        }
    }

    #[test]
    fn cpp_signed_fractions_are_checked_before_normalization() {
        // Independent C++ ORC fixtures (PyArrow). Reconstruct the exact
        // signed high bits and zero count, including the second before 1970.
        for (seconds, encoded, micros) in [
            (-1, -982, -1_000_123),
            (-1, -9, -1_200_000),
            (0, -6, -1),
            (0, -1, -100_000),
        ] {
            let data = seconds - ORC_EPOCH_SECONDS;
            assert_eq!(
                decode_timestamp::<TimestampMicrosecondType>(
                    ORC_EPOCH_SECONDS,
                    data,
                    encoded,
                    true
                )
                .unwrap(),
                micros
            );
            assert_eq!(
                decode_timestamp_as_i128(ORC_EPOCH_SECONDS, data, encoded, true).unwrap(),
                i128::from(micros) * 1000
            );
            assert!(decode(ORC_EPOCH_SECONDS, data, encoded, false).is_err());
        }
        for (seconds, encoded) in [(1, -6), (i64::MIN, -6), (0, -73), (0, i64::MIN + 7)] {
            assert!(decode(0, seconds, encoded, true).is_err());
        }
        assert_eq!(
            decode(0, -1, 10, true).unwrap(),
            decode(0, -1, 10, false).unwrap()
        );
        assert!(decode_timestamp::<TimestampMillisecondType>(0, -1, -982, true).is_err());
    }

    #[test]
    fn timestamp_original_width_endpoints_roundtrip() {
        roundtrip::<TimestampMicrosecondType>(&[i64::MIN, i64::MAX]);
        roundtrip::<TimestampMillisecondType>(&[i64::MIN, i64::MAX]);
        roundtrip::<TimestampNanosecondType>(&[i64::MIN, i64::MAX]);
        roundtrip::<TimestampSecondType>(&[i64::MIN + ORC_EPOCH_SECONDS, i64::MAX]);
    }

    fn encoder<T: ArrowTimestampType>() -> TimestampEncoder<T> {
        TimestampEncoder::new(
            ORC_EPOCH_SECONDS,
            Box::new(RleV2Encoder::<i64, SignedEncoding>::new()),
            Box::new(RleV2Encoder::<i64, UnsignedEncoding>::new()),
        )
    }

    fn roundtrip<T: ArrowTimestampType>(values: &[i64]) {
        let mut encoder = encoder::<T>();
        encoder.encode(values).unwrap();
        let (data, secondary) = encoder.take_inner();

        let data = Box::new(RleV2Decoder::<i64, _, SignedEncoding>::new(Cursor::new(
            data,
        )));
        let secondary = Box::new(RleV2Decoder::<i64, _, UnsignedEncoding>::new(Cursor::new(
            secondary,
        )));
        let mut decoder = TimestampDecoder::<T>::new(ORC_EPOCH_SECONDS, data, secondary);
        let mut actual = vec![0; values.len()];
        decoder.decode(&mut actual).unwrap();
        assert_eq!(values, actual);
    }

    #[test]
    fn test_timestamp_encoder_roundtrip() {
        roundtrip::<TimestampSecondType>(&[-2, -1, 0, 1, 2, 1_420_070_400]);
        roundtrip::<TimestampMillisecondType>(&[-2_001, -2_000, -1_999, -1_000, 0, 1_001, 1_234]);
        roundtrip::<TimestampMicrosecondType>(&[
            -2_000_001, -1_001_001, -1_000_000, -999_999, 0, 1_001_001, 1_234_567,
        ]);
        roundtrip::<TimestampNanosecondType>(&[
            -2_000_000_001,
            -1_001_001_001,
            -1_000_000_000,
            -999_999_999,
            0,
            1_001_001_001,
            1_234_567_890,
        ]);
    }

    #[test]
    fn test_timestamp_encoder_rejects_orc_epoch_overflow() {
        let mut encoder = encoder::<TimestampSecondType>();
        assert!(encoder.encode(&[i64::MIN]).is_err());
    }

    #[test]
    fn test_timestamp_encoder_rejects_orc_763_gap() {
        let mut milliseconds = encoder::<TimestampMillisecondType>();
        assert!(milliseconds.encode(&[-1_000]).is_ok());
        assert!(milliseconds.encode(&[-999]).is_err());
        assert!(milliseconds.encode(&[-1]).is_err());
        assert!(milliseconds.encode(&[0]).is_ok());

        let mut microseconds = encoder::<TimestampMicrosecondType>();
        assert!(microseconds.encode(&[-999_001]).is_ok());
        assert!(microseconds.encode(&[-999_000]).is_err());

        let mut nanoseconds = encoder::<TimestampNanosecondType>();
        assert!(nanoseconds.encode(&[-999_000_001]).is_ok());
        assert!(nanoseconds.encode(&[-999_000_000]).is_err());
    }
}
