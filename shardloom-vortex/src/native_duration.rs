//! Versioned `ShardLoom` fixed-duration metadata over Vortex extension storage.
//! Calendar months/days are never represented as elapsed duration ticks.

use shardloom_core::temporal::TemporalUnit;
use std::fmt;
use vortex::{
    array::{
        dtype::{
            DType, Nullability, PType,
            extension::{ExtDType, ExtId, ExtVTable},
        },
        scalar::ScalarValue,
    },
    error::{VortexResult, vortex_err},
    session::registry::CachedId,
};

#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub(crate) struct Duration;

impl Duration {
    pub(crate) fn new(unit: TemporalUnit, nullable: Nullability) -> ExtDType<Self> {
        ExtDType::try_new(unit, nullable).expect("duration has fixed signed-64-bit storage")
    }
}

pub(crate) struct DurationValue(i64, TemporalUnit);

impl fmt::Display for DurationValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}{}", self.0, self.1.as_str())
    }
}

impl ExtVTable for Duration {
    type Metadata = TemporalUnit;
    type StoredMetadata = Self::Metadata;
    type NativeValue<'a> = DurationValue;

    fn id(&self) -> ExtId {
        static ID: CachedId = CachedId::new("shardloom.duration.v1");
        *ID
    }

    fn serialize_metadata(&self, unit: &TemporalUnit) -> VortexResult<Vec<u8>> {
        Ok(vec![match unit {
            TemporalUnit::Seconds => 0,
            TemporalUnit::Milliseconds => 1,
            TemporalUnit::Microseconds => 2,
            TemporalUnit::Nanoseconds => 3,
        }])
    }

    fn deserialize_metadata(&self, metadata: &[u8]) -> VortexResult<TemporalUnit> {
        Ok(match metadata {
            [0] => TemporalUnit::Seconds,
            [1] => TemporalUnit::Milliseconds,
            [2] => TemporalUnit::Microseconds,
            [3] => TemporalUnit::Nanoseconds,
            _ => {
                return Err(vortex_err!(
                    "ShardLoom duration v1 requires one fixed-unit tag"
                ));
            }
        })
    }

    fn metadata_from_storage(
        &self,
        stored: Self::StoredMetadata,
        _: &DType,
    ) -> VortexResult<Self::Metadata> {
        Ok(stored)
    }

    fn storage_dtype(_: &Self::Metadata) -> DType {
        DType::Primitive(PType::I64, vortex::array::dtype::Nullability::Nullable)
    }

    fn unpack_native<'a>(
        dtype: &'a ExtDType<Self>,
        value: &'a ScalarValue,
    ) -> VortexResult<DurationValue> {
        Ok(DurationValue(
            value.as_primitive().cast::<i64>()?,
            *dtype.metadata(),
        ))
    }
}
