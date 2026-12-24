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
        dtype::{DType, DecimalDType, DecimalType, NativeDecimalType},
        optimizer::{kernels::ArrayKernelsExt as _, rules::ArrayParentReduceRule},
        scalar_fn::builtin::mask::Mask,
        session::ArraySessionExt as _,
        validity::Validity,
    },
    buffer::Buffer,
    error::VortexResult,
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

#[cfg(test)]
pub(crate) fn fixture<T: NativeDecimalType>(
    values: Buffer<T>,
    dtype: DecimalDType,
    validity: Validity,
) -> ArrayRef {
    from_buffer(values, dtype, validity).expect("decimal storage fixture")
}
