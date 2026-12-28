// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
// Modified by ShardLoom, 2026-10-27: validate ticks before bounded calendar construction.

use std::fmt;

use vortex_array::dtype::DType;
use vortex_array::dtype::Nullability;
use vortex_array::dtype::PType;
use vortex_array::dtype::extension::ExtDType;
use vortex_array::dtype::extension::ExtId;
use vortex_array::dtype::extension::ExtVTable;
use vortex_array::scalar::ScalarValue;
use vortex_error::VortexExpect;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_error::vortex_ensure;
use vortex_error::vortex_err;
use vortex_session::registry::CachedId;

use crate::datetime::TimeUnit;

/// Time DType.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct Time;

fn time_ptype(time_unit: &TimeUnit) -> Option<PType> {
    Some(match time_unit {
        TimeUnit::Nanoseconds | TimeUnit::Microseconds => PType::I64,
        TimeUnit::Milliseconds | TimeUnit::Seconds => PType::I32,
        TimeUnit::Days => return None,
    })
}

impl Time {
    /// Creates a new Time extension dtype with the given time unit and nullability.
    ///
    /// Note that Days units are not supported for Time.
    pub fn try_new(time_unit: TimeUnit, nullability: Nullability) -> VortexResult<ExtDType<Self>> {
        ExtDType::try_new(time_unit, nullability)
    }

    /// Creates a new Time extension dtype with the given time unit and nullability.
    pub fn new(time_unit: TimeUnit, nullability: Nullability) -> ExtDType<Self> {
        Self::try_new(time_unit, nullability).vortex_expect("failed to create time dtype")
    }
}

/// Check that a count of `unit` lies within one day, as every [`Time`] value must.
///
/// An array does not check the values of its rows, so a conversion that reads or produces a time
/// of day checks each count itself.
pub fn check_time_of_day(value: i64, unit: TimeUnit) -> VortexResult<()> {
    vortex_ensure!(
        (0..unit.units_per_day()).contains(&value),
        "Expected a time of day in {unit}, got {value}"
    );
    Ok(())
}

/// Unpacked value of a [`Time`] extension scalar.
pub enum TimeValue {
    /// Seconds since midnight.
    Seconds(i32),
    /// Milliseconds since midnight.
    Milliseconds(i32),
    /// Microseconds since midnight.
    Microseconds(i64),
    /// Nanoseconds since midnight.
    Nanoseconds(i64),
}

impl fmt::Display for TimeValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (ticks, scale, unit) = match self {
            TimeValue::Seconds(v) => (i64::from(*v), 1, "s"),
            TimeValue::Milliseconds(v) => (i64::from(*v), 1_000, "ms"),
            TimeValue::Microseconds(v) => (*v, 1_000_000, "us"),
            TimeValue::Nanoseconds(v) => (*v, 1_000_000_000, "ns"),
        };
        if !(0..86_400 * scale).contains(&ticks) {
            return write!(f, "{ticks}{unit} since midnight (out of range)");
        }
        let seconds = ticks / scale;
        let time = jiff::civil::Time::new(
            i8::try_from(seconds / 3_600).map_err(|_| fmt::Error)?,
            i8::try_from(seconds / 60 % 60).map_err(|_| fmt::Error)?,
            i8::try_from(seconds % 60).map_err(|_| fmt::Error)?,
            i32::try_from((ticks % scale) * (1_000_000_000 / scale)).map_err(|_| fmt::Error)?,
        )
        .map_err(|_| fmt::Error)?;
        write!(f, "{time}")
    }
}

impl ExtVTable for Time {
    type Metadata = TimeUnit;
    type StoredMetadata = Self::Metadata;

    type NativeValue<'a> = TimeValue;

    fn id(&self) -> ExtId {
        static ID: CachedId = CachedId::new("vortex.time");
        *ID
    }

    fn serialize_metadata(&self, metadata: &Self::Metadata) -> VortexResult<Vec<u8>> {
        Ok(vec![u8::from(*metadata)])
    }

    fn deserialize_metadata(&self, data: &[u8]) -> VortexResult<Self::StoredMetadata> {
        vortex_ensure!(!data.is_empty(), "Time metadata must not be empty");
        let tag = data[0];
        TimeUnit::try_from(tag)
    }

    fn metadata_from_storage(
        &self,
        stored_metadata: Self::StoredMetadata,
        _storage_dtype: &DType,
    ) -> VortexResult<Self::Metadata> {
        Ok(stored_metadata)
    }

    fn storage_dtype(metadata: &Self::Metadata) -> DType {
        let ptype = time_ptype(metadata).vortex_expect("Time::validate_metadata rejects days");
        DType::Primitive(ptype, Nullability::NonNullable)
    }

    fn validate_metadata(metadata: &Self::Metadata) -> VortexResult<()> {
        vortex_ensure!(
            time_ptype(metadata).is_some(),
            "Time time unit must be finer than days, got {metadata}"
        );

        Ok(())
    }

    fn unpack_native<'a>(
        ext_dtype: &'a ExtDType<Self>,
        storage_value: &'a ScalarValue,
    ) -> VortexResult<Self::NativeValue<'a>> {
        let length_of_time = storage_value.as_primitive().cast::<i64>()?;

        let per_second = match *ext_dtype.metadata() {
            TimeUnit::Seconds => 1,
            TimeUnit::Milliseconds => 1_000,
            TimeUnit::Microseconds => 1_000_000,
            TimeUnit::Nanoseconds => 1_000_000_000,
            TimeUnit::Days => vortex_bail!("Time type does not support Days time unit"),
        };
        vortex_ensure!(
            (0..86_400 * per_second).contains(&length_of_time),
            "Time scalar must be within [midnight, next midnight)"
        );
        let value = match *ext_dtype.metadata() {
            TimeUnit::Seconds => {
                let v = i32::try_from(length_of_time)
                    .map_err(|e| vortex_err!("Time seconds value out of i32 range: {e}"))?;
                TimeValue::Seconds(v)
            }
            TimeUnit::Milliseconds => {
                let v = i32::try_from(length_of_time)
                    .map_err(|e| vortex_err!("Time milliseconds value out of i32 range: {e}"))?;
                TimeValue::Milliseconds(v)
            }
            TimeUnit::Microseconds => TimeValue::Microseconds(length_of_time),
            TimeUnit::Nanoseconds => TimeValue::Nanoseconds(length_of_time),
            d @ TimeUnit::Days => vortex_bail!("Time type does not support time unit {d}"),
        };

        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use vortex_array::dtype::DType;
    use vortex_array::dtype::Nullability::Nullable;
    use vortex_array::dtype::extension::ExtDTypePlugin;
    use vortex_array::scalar::PValue;
    use vortex_array::scalar::Scalar;
    use vortex_array::scalar::ScalarValue;
    use vortex_error::VortexResult;

    use crate::datetime::Time;
    use crate::datetime::TimeUnit;

    #[rstest]
    #[case::microseconds(TimeUnit::Microseconds, i64::MAX)]
    #[case::nanoseconds(TimeUnit::Nanoseconds, i64::MIN)]
    fn test_reject_time_span_out_of_range(#[case] unit: TimeUnit, #[case] value: i64) {
        let dtype = DType::Extension(Time::new(unit, Nullable).erased());
        assert!(Scalar::try_new(dtype, Some(ScalarValue::from(value))).is_err());
    }

    #[test]
    fn test_read_rejects_non_primitive_storage() {
        let result = Time.deserialize(&[u8::from(TimeUnit::Seconds)], DType::Utf8(Nullable));
        assert!(result.is_err_and(|error| {
            error
                .to_string()
                .contains("vortex.time storage must be i32?, got utf8?")
        }));
    }

    #[test]
    fn test_unsupported_time_unit_returns_error() {
        let result = Time::try_new(TimeUnit::Days, Nullable);
        assert!(result.is_err_and(|error| {
            error
                .to_string()
                .contains("Time time unit must be finer than days, got days")
        }));
    }

    #[test]
    fn validate_time_scalar() -> VortexResult<()> {
        // 3661 seconds = 1 hour, 1 minute, 1 second.
        let dtype = DType::Extension(Time::new(TimeUnit::Seconds, Nullable).erased());
        Scalar::try_new(dtype, Some(ScalarValue::Primitive(PValue::I32(3661))))?;

        Ok(())
    }

    #[test]
    fn reject_time_out_of_range() {
        // 86400 seconds = exactly 24 hours, which exceeds the valid `jiff::civil::Time` range.
        let dtype = DType::Extension(Time::new(TimeUnit::Seconds, Nullable).erased());
        let result = Scalar::try_new(dtype, Some(ScalarValue::Primitive(PValue::I32(86400))));
        assert!(result.is_err());
    }

    #[test]
    fn display_time_scalar() {
        let dtype = DType::Extension(Time::new(TimeUnit::Seconds, Nullable).erased());

        let scalar = Scalar::try_new(
            dtype.clone(),
            Some(ScalarValue::Primitive(PValue::I32(3661))),
        )
        .unwrap();
        assert_eq!(format!("{}", scalar.as_extension()), "01:01:01");

        let scalar = Scalar::try_new(dtype, Some(ScalarValue::Primitive(PValue::I32(0)))).unwrap();
        assert_eq!(format!("{}", scalar.as_extension()), "00:00:00");
    }

    #[test]
    fn deserialize_empty_metadata_returns_error() {
        use vortex_array::dtype::extension::ExtVTable;

        let vtable = Time;
        assert!(vtable.deserialize_metadata(&[]).is_err());
    }

    #[test]
    fn deserialize_invalid_tag_returns_error() {
        use vortex_array::dtype::extension::ExtVTable;

        let vtable = Time;
        // 0xFF is not a valid TimeUnit tag.
        assert!(vtable.deserialize_metadata(&[0xFF]).is_err());
    }
}
