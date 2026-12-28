//! Preserve private decimal storage until native selection or evaluation observes it.

use vortex::{
    array::{
        ArrayDeserialization, ArrayId, ArrayPlugin, ArrayRef, ArraySerialization, ArrayView,
        VTable,
        arrays::{
            Decimal, DecimalArray, Slice,
            decimal::{StoredDecimal, StoredDecimalArray},
            scalar_fn::{ExactScalarFn, ScalarFnArrayView},
        },
        buffer::BufferHandle,
        dtype::{DType, DecimalDType, DecimalType, NativeDecimalType, i256},
        optimizer::{kernels::ArrayKernelsExt as _, rules::ArrayParentReduceRule},
        scalar::DecimalValue,
        scalar_fn::builtin::mask::Mask,
        session::ArraySessionExt as _,
        validity::Validity,
    },
    buffer::Buffer,
    error::{VortexResult, vortex_err},
    session::VortexSession,
};

pub(crate) fn register(session: &VortexSession) {
    session.arrays().register(NativeDecimalStorage);
    session.arrays().register(StoredDecimal);
    session
        .kernels()
        .register_reduce_parent_rule(Slice, StoredDecimal, const { &StorageRange });
    session
        .kernels()
        .register_reduce_parent_rule(Mask, StoredDecimal, const { &StorageMask });
}

#[derive(Debug)]
struct StorageRange;

impl ArrayParentReduceRule<StoredDecimal> for StorageRange {
    type Parent = Slice;

    fn reduce_parent(
        &self,
        values: ArrayView<'_, StoredDecimal>,
        parent: ArrayView<'_, Slice>,
        _index: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        // Preserve the stored width and null mask. Even an invalid unselected
        // coefficient must never be widened or observed by a range operation.
        let DType::Decimal(dtype, _) = values.dtype() else {
            return Ok(None);
        };
        let rows = parent.slice_range();
        let width = values.values_type();
        let stride = width.byte_width();
        StoredDecimalArray::from_storage(
            values
                .buffer_handle()
                .slice(rows.start * stride..rows.end * stride),
            width,
            *dtype,
            values.validity()?.slice(rows.clone())?,
        )
        .map(Some)
    }
}

/// A nullable record inherits a validity mask when reading a field.
/// Composing the validity needs no observation of the coefficient.
#[derive(Debug)]
struct StorageMask;

impl ArrayParentReduceRule<StoredDecimal> for StorageMask {
    type Parent = ExactScalarFn<Mask>;

    fn reduce_parent(
        &self,
        values: ArrayView<'_, StoredDecimal>,
        parent: ScalarFnArrayView<'_, Mask>,
        index: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        let DType::Decimal(dtype, _) = values.dtype() else {
            return Ok(None);
        };
        let Some(mask) = parent.nth_child(1).filter(|_| index == 0) else {
            return Ok(None);
        };
        let validity = values.validity()?.and(Validity::Array(mask.clone()))?;
        StoredDecimalArray::from_storage(
            values.buffer_handle().clone(),
            values.values_type(),
            *dtype,
            validity,
        )
        .map(Some)
    }
}

/// Reuse the provider's wire parser and serializer while retaining the stored
/// width. Native decimal readers validate precision after ancestor validity and
/// selection; eager canonicalization would inspect unobserved private spill rows.
#[derive(Debug)]
pub(super) struct NativeDecimalStorage;

impl ArrayPlugin for NativeDecimalStorage {
    fn id(&self) -> ArrayId {
        VTable::id(&Decimal)
    }

    fn read_ids(&self) -> Vec<ArrayId> {
        Decimal.read_ids()
    }

    fn write_ids(&self) -> Vec<ArrayId> {
        Decimal.write_ids()
    }

    fn serialize(
        &self,
        array: &ArrayRef,
        session: &VortexSession,
    ) -> VortexResult<Option<ArraySerialization>> {
        Decimal.serialize(array, session)
    }

    fn deserialize(
        &self,
        parts: ArrayDeserialization<'_>,
        _session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        Decimal.deserialize_preserving_storage(parts)
    }

    fn deserialize_async<'a>(
        &'a self,
        parts: ArrayDeserialization<'a>,
        _session: &'a VortexSession,
    ) -> vortex::array::serde::DeserializeFuture<'a, ArrayRef> {
        Decimal.deserialize_preserving_storage_async(parts)
    }

    fn is_supported_encoding(&self, id: &ArrayId) -> bool {
        Decimal.is_supported_encoding(id) || *id == VTable::id(&StoredDecimal)
    }
}

/// Private storage can have a physical width different from its schema.
/// Keep the original provider owner until selection decides which values
/// are observable. A stored decimal cannot be passed to canonical kernels.
#[derive(Clone, Debug)]
pub(crate) enum Leaf {
    Canonical(DecimalArray),
    Stored(StoredDecimalArray),
}

impl Leaf {
    pub(crate) fn bind(array: &ArrayRef) -> Option<Self> {
        if let Some(values) = array.as_opt::<Decimal>() {
            return Some(Self::Canonical(values.into_owned()));
        }
        array
            .as_opt::<StoredDecimal>()
            .map(|values| Self::Stored(values.into_owned()))
    }

    pub(crate) fn values_type(&self) -> DecimalType {
        match self {
            Self::Canonical(array) => array.data().values_type(),
            Self::Stored(array) => array.data().values_type(),
        }
    }

    pub(crate) fn buffer_handle(&self) -> &BufferHandle {
        match self {
            Self::Canonical(array) => array.data().buffer_handle(),
            Self::Stored(array) => array.data().buffer_handle(),
        }
    }

    /// Read a single, already selected coefficient without creating a typed
    /// Buffer (which clones the allocation owner). Callers check validity and
    /// precision at their own observation boundary, including hidden values.
    #[inline]
    pub(crate) fn coefficient_at(&self, row: usize) -> VortexResult<DecimalValue> {
        let bytes = self
            .buffer_handle()
            .as_host_opt()
            .ok_or_else(|| vortex_err!("decimal coefficient requires host storage"))?
            .as_slice();
        let invalid = || vortex_err!("decimal coefficient row {row} exceeds storage");
        macro_rules! read {
            ($ty:ty) => {{
                let raw = bytes
                    .as_chunks::<{ size_of::<$ty>() }>()
                    .0
                    .get(row)
                    .ok_or_else(invalid)?;
                DecimalValue::from(<$ty>::from_ne_bytes(*raw))
            }};
        }
        Ok(match self.values_type() {
            DecimalType::I8 => read!(i8),
            DecimalType::I16 => read!(i16),
            DecimalType::I32 => read!(i32),
            DecimalType::I64 => read!(i64),
            DecimalType::I128 => read!(i128),
            DecimalType::I256 => {
                // Inverse of the native payload writer. The repr(C) low and
                // high limbs each use host byte order, including on big endian.
                let raw = bytes.as_chunks::<32>().0.get(row).ok_or_else(invalid)?;
                let limbs = raw.as_chunks::<16>().0;
                DecimalValue::I256(i256::from_parts(
                    u128::from_ne_bytes(limbs[0]),
                    i128::from_ne_bytes(limbs[1]),
                ))
            }
        })
    }

    pub(crate) fn buffer<T: NativeDecimalType>(&self) -> Buffer<T> {
        match self {
            Self::Canonical(array) => array.data().buffer::<T>(),
            Self::Stored(array) => array.data().buffer::<T>(),
        }
    }
}

impl AsRef<ArrayRef> for Leaf {
    fn as_ref(&self) -> &ArrayRef {
        match self {
            Self::Canonical(array) => array.as_ref(),
            Self::Stored(array) => array.as_ref(),
        }
    }
}

impl std::ops::Deref for Leaf {
    type Target = ArrayRef;

    fn deref(&self) -> &Self::Target {
        self.as_ref()
    }
}

/// Preserve the physical width of a checked buffer. The caller still owns
/// precision validation at the selected-value boundary.
pub(crate) fn from_buffer<T: NativeDecimalType>(
    values: Buffer<T>,
    dtype: DecimalDType,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    StoredDecimalArray::from_storage(
        BufferHandle::new_host(values.into_byte_buffer()),
        T::DECIMAL_TYPE,
        dtype,
        validity,
    )
}

/// Valid inputs use Vortex's checked constructor. Malformed file fixtures keep
/// the original coefficients until `ShardLoom` observes the relevant row.
#[cfg(test)]
pub(crate) fn option_fixture<const N: usize>(
    values: [Option<i128>; N],
    dtype: DecimalDType,
) -> ArrayRef {
    use vortex::array::{IntoArray as _, arrays::DecimalArray, dtype::PrecisionScale};

    let domain = PrecisionScale::<i128>::try_from(&dtype).unwrap();
    if values.iter().flatten().all(|&value| domain.is_valid(value)) {
        return DecimalArray::from_option_iter(values, dtype).into_array();
    }
    fixture(
        Buffer::copy_from(values.map(Option::unwrap_or_default)),
        dtype,
        Validity::from_iter(values.map(|value| value.is_some())),
    )
}

/// Reproduce a single-part decimal as it appears after a file read.
/// The visible MSP has the declared type even for narrower stored integers.
#[cfg(test)]
pub(crate) fn parts_fixture(stored: ArrayRef, decimal: DecimalDType) -> ArrayRef {
    use vortex::array::{IntoArray as _, arrays::WidenArray, dtype::PType};
    use vortex::encodings::decimal_byte_parts::DecimalByteParts;

    let kind = match decimal.canonical_values_type() {
        DecimalType::I8 => PType::I8,
        DecimalType::I16 => PType::I16,
        DecimalType::I32 => PType::I32,
        DecimalType::I64 | DecimalType::I128 | DecimalType::I256 => PType::I64,
    };
    let dtype = DType::Primitive(kind, stored.dtype().nullability());
    let msp = WidenArray::from_stored_integer(stored, dtype).unwrap();
    DecimalByteParts::try_new(msp, decimal)
        .unwrap()
        .into_array()
}

#[cfg(test)]
pub(crate) fn fixture<T: NativeDecimalType>(
    values: Buffer<T>,
    dtype: DecimalDType,
    validity: Validity,
) -> ArrayRef {
    from_buffer(values, dtype, validity).expect("decimal storage fixture")
}

#[cfg(test)]
mod coefficient_tests {
    use super::*;

    #[test]
    fn native_decimal_borrowed_coefficient_preserves_wire_width_and_sign() {
        use vortex::buffer::buffer;

        let dtype = DecimalDType::new(18, 2);
        macro_rules! check {
            ($lo:expr, $hi:expr) => {{
                let values = [$lo, $hi];
                let input = fixture(buffer![$lo, $hi], dtype, Validity::NonNullable);
                let leaf = Leaf::bind(&input).unwrap();
                for (index, value) in values.into_iter().enumerate() {
                    let expected = DecimalValue::from(value);
                    let actual = leaf.coefficient_at(index).unwrap();
                    assert_eq!(expected.decimal_type(), actual.decimal_type());
                    assert_eq!(expected.as_i256(), actual.as_i256());
                }
                assert!(leaf.coefficient_at(values.len()).is_err());
                assert!(leaf.coefficient_at(usize::MAX).is_err());
            }};
        }
        check!(i8::MIN, i8::MAX);
        check!(i16::MIN, i16::MAX);
        check!(i32::MIN, i32::MAX);
        check!(i64::MIN, i64::MAX);
        check!(i128::MIN, i128::MAX);
        check!(i256::from_parts(7, -5), i256::from_parts(9, 3));
    }
}
