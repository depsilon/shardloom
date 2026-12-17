//! Write native Boolean values and validity directly in their final order.
//! The producer may visit only a subset or overwrite an earlier position.

use super::{
    ArrayRef, DType, HostAllocatorRef, Result, Validity, WritableHostBuffer, allocate, failed,
    finish_column, finish_validity,
};
use vortex::array::dtype::Nullability;

#[cfg(test)]
#[path = "local_primitive_boolean_output_tests.rs"]
mod tests;

pub(in crate::local_primitives) struct BooleanOutput {
    rows: usize,
    data: WritableHostBuffer,
    validity: Option<WritableHostBuffer>,
}

fn fill_bits(buffer: &mut WritableHostBuffer, rows: usize) {
    let bytes = buffer.as_mut_slice();
    bytes.fill(u8::MAX);
    if !rows.is_multiple_of(8) {
        bytes[rows / 8] = (1 << (rows % 8)) - 1;
    }
}

fn assign(buffer: &mut WritableHostBuffer, row: usize, bit: bool) {
    let byte = &mut buffer.as_mut_slice()[row / 8];
    let mask = 1 << (row % 8);
    *byte = (*byte & !mask) | (u8::from(bit) << (row % 8));
}

impl BooleanOutput {
    pub(in crate::local_primitives) fn new(
        nullable: bool,
        rows: usize,
        initial: Option<bool>,
        allocator: &HostAllocatorRef,
    ) -> Result<Self> {
        if !nullable && initial.is_none() {
            return Err(failed("null in a nonnullable output column"));
        }
        let bytes = rows.div_ceil(8);
        let mut validity = nullable
            .then(|| allocate(allocator, bytes, 1))
            .transpose()?;
        let mut data = allocate(allocator, bytes, 1)?;
        if let Some(bit) = initial {
            if let Some(valid) = &mut validity {
                fill_bits(valid, rows);
            }
            if bit {
                fill_bits(&mut data, rows);
            }
        }
        Ok(Self {
            rows,
            data,
            validity,
        })
    }

    pub(in crate::local_primitives) fn set(
        &mut self,
        row: usize,
        value: Option<bool>,
    ) -> Result<()> {
        if row >= self.rows {
            return Err(failed("Boolean output position exceeds column length"));
        }
        if let Some(valid) = &mut self.validity {
            assign(valid, row, value.is_some());
        } else if value.is_none() {
            return Err(failed("null in a nonnullable output column"));
        }
        assign(&mut self.data, row, value == Some(true));
        Ok(())
    }

    pub(super) fn buffers(&mut self) -> (&mut [u8], Option<&mut [u8]>) {
        (
            self.data.as_mut_slice(),
            self.validity.as_mut().map(WritableHostBuffer::as_mut_slice),
        )
    }

    pub(in crate::local_primitives) fn finish(
        self,
        allocator: &HostAllocatorRef,
    ) -> Result<ArrayRef> {
        let dtype = DType::Bool(if self.validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        });
        let validity = self
            .validity
            .map(|buffer| finish_validity(buffer.freeze(), self.rows, allocator))
            .transpose()?
            .unwrap_or(Validity::NonNullable);
        finish_column(
            &dtype,
            self.rows,
            self.data.freeze(),
            validity,
            None,
            allocator,
        )
    }
}
