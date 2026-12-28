// SPDX-License-Identifier: Apache-2.0
// ShardLoom opt-in decimal storage for selection before precision checks.

//! Preserve noncanonical values behind a distinct in-memory encoding.
//! This never presents a noncanonical buffer to a Decimal kernel. Writers
//! keep the provider's existing decimal metadata and file representation.

use std::fmt;
use prost::Message;
use vortex_session::VortexSession;
use crate::array::{ArrayDeserialization, ArrayPlugin, ArraySerialization};
use crate::arrays::Decimal;
use super::vtable::plugin::DecimalMetadata;
use std::hash::{Hash, Hasher};

use smallvec::smallvec;
use vortex_buffer::Buffer;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_ensure_eq};
use vortex_session::registry::CachedId;

use crate::{ArrayParts, ArrayRef, EqMode, ExecutionCtx, ExecutionResult, IntoArray};
use crate::array::{Array, ArrayId, ArrayView, OperationsVTable, VTable, ValidityVTable,
    child_to_validity, validity_to_child};
use crate::arrays::{DecimalArray, WidenArray};
use crate::arrays::decimal::{DecimalData, DecimalDataParts};
use crate::arrays::fixed_width::vtable as fixed_width;
use crate::buffer::BufferHandle;
use crate::dtype::{DType, DecimalDType, DecimalType, NativeDecimalType};
use crate::hash::{ArrayEq,ArrayHash};
use crate::match_each_decimal_value_type;
use crate::scalar::{DecimalValue, Scalar};
use crate::stats::Precision;
use crate::validity::Validity;

/// A checked, noncanonical decimal buffer with deferred precision validation.
#[derive(Clone, Debug)]
pub struct StoredDecimal;

/// Decimal storage whose physical width differs from its logical width.
pub type StoredDecimalArray = Array<StoredDecimal>;

/// Physical information for a stored decimal. The array supplies precision and scale.
#[derive(Clone, Debug)]
pub struct StoredDecimalData {
    values: BufferHandle,
    width: DecimalType,
}

impl StoredDecimalData {
    /// Width recorded on the wire, independent of precision.
    pub fn values_type(&self) -> DecimalType {
        self.width
    }

    /// The immutable source buffer.
    pub fn buffer_handle(&self) -> &BufferHandle {
        &self.values
    }

    /// Borrow the host buffer with its original width.
    pub fn buffer<T: NativeDecimalType>(&self) -> Buffer<T> {
        assert_eq!(T::DECIMAL_TYPE, self.width, "unexpected stored decimal width");
        Buffer::from_byte_buffer(self.values.as_host().clone())
    }
}

impl fmt::Display for StoredDecimalData {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stored decimal {}", self.width)
    }
}

impl ArrayHash for StoredDecimalData {
    fn array_hash<H: Hasher>(&self, state: &mut H, accuracy: EqMode) {
        self.values.array_hash(state, accuracy);
        std::mem::discriminant(&self.width).hash(state);
    }
}

impl ArrayEq for StoredDecimalData {
    fn array_eq(&self, other: &Self, accuracy: EqMode) -> bool {
        self.width == other.width && self.values.array_eq(&other.values, accuracy)
    }
}

impl StoredDecimalArray {
    /// Check shape and validity without reading unreachable coefficients.
    /// Canonical widths always use the provider's regular decimal array.
    pub fn from_storage(
        values: BufferHandle, width: DecimalType, dtype: DecimalDType, validity: Validity,
    ) -> VortexResult<ArrayRef> {
        if width == dtype.canonical_values_type() {
            return Ok(DecimalArray::try_new_handle_from_trusted_values(
                values, width, dtype, validity,
            )?.into_array());
        }
        DecimalData::validate(&values, width)?;
        let len = values.len() / width.byte_width();
        let slots = smallvec![validity_to_child(&validity, len)];
        let data = StoredDecimalData { values, width };
        Ok(Self::try_from_parts(ArrayParts::new(StoredDecimal,
            DType::Decimal(dtype, validity.nullability()), len, data, slots,
        ))?.into_array())
    }
}

impl VTable for StoredDecimal {
    type TypedArrayData = StoredDecimalData;
    type OperationsVTable = Self;
    type ValidityVTable = Self;

    fn id(&self) -> ArrayId {
        static ID: CachedId = CachedId::new("shardloom.stored_decimal");
        *ID
    }

    fn validate(&self, data: &StoredDecimalData, dtype: &DType, len: usize, slots: &[Option<ArrayRef>]) -> VortexResult<()> {
        let DType::Decimal(decimal, nullability) = dtype else {
            vortex_bail!("expected a decimal dtype, got {dtype}");
        };
        vortex_ensure!(data.width != decimal.canonical_values_type(), "expected noncanonical decimal storage");
        DecimalData::validate(&data.values, data.width)?;
        vortex_ensure_eq!(data.values.len() / data.width.byte_width(), len);
        let [validity] = slots else { vortex_bail!("stored decimal requires a validity slot"); };
        if let Some(child) = validity {
            vortex_ensure!(nullability.is_nullable(), "required stored decimal with a validity child");
            vortex_ensure_eq!(child.dtype(), &Validity::DTYPE);
            vortex_ensure_eq!(child.len(), len);
        }
        Ok(())
    }

    fn nbuffers(_array: ArrayView<'_,Self>) -> usize { 1 }

    fn buffer(array: ArrayView<'_,Self>, idx: usize) -> BufferHandle {
        fixed_width::buffer("StoredDecimal", &array.values, idx)
    }

    fn buffer_name(_array: ArrayView<'_,Self>, idx: usize) -> Option<String> {
        fixed_width::buffer_name(idx)
    }

    fn with_buffers(&self, array: ArrayView<'_,Self>, buffers: &[BufferHandle]) -> VortexResult<ArrayParts<Self>> {
        let data = StoredDecimalData { values: fixed_width::single_buffer(buffers)?, width: array.width };
        Ok(ArrayParts::new(Self, array.dtype().clone(), array.len(), data, array.slots().iter().cloned().collect()))
    }

    fn slot_name(_array: ArrayView<'_,Self>, _idx: usize) -> String { "validity".into() }

    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        let DType::Decimal(dtype, _) = array.dtype() else {
            vortex_bail!("expected stored decimal dtype");
        };
        let parts = DecimalDataParts {
            decimal_dtype: *dtype,
            values: array.values.clone(),
            values_type: array.width,
            validity: array.validity()?,
        };
        Ok(ExecutionResult::done(WidenArray::from_stored_decimal(parts, Precision::Absent, ctx)?))
    }
}

/// Register this writer alongside the opt-in Decimal reader. The private
/// encoding never appears on disk and has no wire format of its own.
impl ArrayPlugin for StoredDecimal {
    fn id(&self) -> ArrayId { VTable::id(self) }

    fn read_ids(&self) -> Vec<ArrayId> { Vec::new() }

    fn write_ids(&self) -> Vec<ArrayId> { vec![VTable::id(&Decimal)] }

    fn serialized_id(
        &self, array: &ArrayRef, _session: &VortexSession,
    ) -> VortexResult<Option<ArrayId>> {
        vortex_ensure!(
            array.is::<StoredDecimal>(),
            "stored decimal writer received {}", array.encoding_id(),
        );
        Ok(Some(VTable::id(&Decimal)))
    }

    fn serialize(
        &self, array: &ArrayRef, _session: &VortexSession,
    ) -> VortexResult<Option<ArraySerialization>> {
        let Some(stored) = array.as_opt::<StoredDecimal>() else {
            vortex_bail!("stored decimal writer received {}", array.encoding_id());
        };
        let metadata = DecimalMetadata { values_type: stored.width as i32 };
        Ok(Some(ArraySerialization::from_array(
            VTable::id(&Decimal), array, metadata.encode_to_vec(),
        )))
    }

    fn deserialize(
        &self, _parts: ArrayDeserialization<'_>, _session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("stored decimal has no separate wire encoding")
    }
}

impl ValidityVTable<StoredDecimal> for StoredDecimal {
    fn validity(array: ArrayView<'_, StoredDecimal>) -> VortexResult<Validity> {
        Ok(child_to_validity(array.slots()[0].as_ref(), array.dtype().nullability()))
    }
}

impl OperationsVTable<StoredDecimal> for StoredDecimal {
    type ProbeState = ();

    fn scalar_at(array: ArrayView<'_,StoredDecimal>, index: usize, _ctx: &mut ExecutionCtx) -> VortexResult<Scalar> {
        let DType::Decimal(dtype, nullability) = array.dtype() else {
            vortex_bail!("expected stored decimal dtype");
        };
        match_each_decimal_value_type!(array.width, |D| {
            Scalar::try_decimal(DecimalValue::from(array.buffer::<D>()[index]), *dtype, *nullability)
        })
    }
}
