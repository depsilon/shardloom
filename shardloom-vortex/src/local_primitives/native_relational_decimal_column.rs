//! Bind the Vortex decimal buffer once for consumers of a relational value.
//! A typed buffer is a view. Keep the array too, since a producer can attach
//! leases to the array independently of the allocation.

use super::{Cell, Result, failed, vortex_error};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use vortex::{
    array::{
        ArrayRef, ExecutionCtx,
        arrays::{DecimalArray, decimal::DecimalArrayExt as _},
        dtype::{DecimalDType, DecimalType, PrecisionScale, i256},
    },
    buffer::Buffer,
    mask::Mask,
};

pub(in crate::local_primitives) struct DecimalColumn {
    coefficients: Coefficients,
    owner: DecimalArray,
    pub(super) valid: Mask,
    pub(super) domain: PrecisionScale<i128>,
}

enum Coefficients {
    I8(Buffer<i8>),
    I16(Buffer<i16>),
    I32(Buffer<i32>),
    I64(Buffer<i64>),
    I128(Buffer<i128>),
    I256(Buffer<i256>),
    OffHost,
}

impl Coefficients {
    fn bind(array: &DecimalArray) -> Self {
        if !array.buffer_handle().is_on_host() {
            return Self::OffHost;
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.decimal_buffer_bindings += 1;
        });
        match array.values_type() {
            DecimalType::I8 => Self::I8(array.buffer()),
            DecimalType::I16 => Self::I16(array.buffer()),
            DecimalType::I32 => Self::I32(array.buffer()),
            DecimalType::I64 => Self::I64(array.buffer()),
            DecimalType::I128 => Self::I128(array.buffer()),
            DecimalType::I256 => Self::I256(array.buffer()),
        }
    }
}

impl DecimalColumn {
    pub(super) fn new(
        array: &ArrayRef,
        dtype: DecimalDType,
        context: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Self> {
        let owner = crate::local_primitives::native_payload::decimal_key(
            array,
            context,
            memory,
            cancellation,
        )?;
        if owner.dtype() != array.dtype() || owner.len() != array.len() {
            return Err(failed("decimal execution changed dtype or row count"));
        }
        let valid = owner
            .validity()
            .map_err(vortex_error)?
            .execute_mask(owner.len(), context)
            .map_err(vortex_error)?;
        Ok(Self {
            coefficients: Coefficients::bind(&owner),
            owner,
            valid,
            domain: PrecisionScale::try_from(&dtype).map_err(vortex_error)?,
        })
    }

    pub(super) fn len(&self) -> usize {
        self.owner.len()
    }

    /// The caller checks the logical row. Only a visible value may fail
    /// narrowing or precision validation, even in an otherwise live batch.
    pub(super) fn cell(&self, row: usize) -> Result<Cell> {
        if !self.valid.value(row) {
            return Ok(Cell::Null);
        }
        let value = match &self.coefficients {
            Coefficients::I8(v) => i128::from(v[row]),
            Coefficients::I16(v) => i128::from(v[row]),
            Coefficients::I32(v) => i128::from(v[row]),
            Coefficients::I64(v) => i128::from(v[row]),
            Coefficients::I128(v) => v[row],
            Coefficients::I256(v) => v[row]
                .maybe_i128()
                .ok_or_else(|| failed("decimal key exceeds signed 128-bit storage"))?,
            Coefficients::OffHost => return Err(failed("decimal key requires host storage")),
        };
        if !self.domain.is_valid(value) {
            return Err(failed("decimal key exceeds its declared precision"));
        }
        Ok(Cell::Decimal(value, self.domain.into()))
    }
}
