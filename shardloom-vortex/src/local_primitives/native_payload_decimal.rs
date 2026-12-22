//! Copy admitted Vortex decimal coefficients directly into credited output.
//! A selection authorizes only its own coordinates, even inside a valid
//! physical buffer. Never ask a narrowing provider to materialize a sibling.

use super::{
    ArrayRef, CopyPolicy, DType, HostAllocatorRef, NativeExecutionContext, ReservedVec, Result,
    Rows, check, failed, vortex_error,
};
use crate::local_primitives::native_capacity::{bytes, has_headroom};
use vortex::{
    array::{
        IntoArray as _,
        arrays::{
            Chunked, Decimal, DecimalArray, chunked::ChunkedArrayExt as _,
            decimal::DecimalArrayExt as _,
        },
        dtype::{DecimalType, PrecisionScale},
        scalar::DecimalValue,
        validity::Validity,
    },
    buffer::{Alignment, Buffer},
};

struct Part {
    start: usize,
    values: Buffer<i128>,
}

fn coefficients(source: &ArrayRef) -> Option<Buffer<i128>> {
    let leaf = source.as_opt::<Decimal>()?;
    if leaf.values_type() != DecimalType::I128
        || leaf.buffer_handle().as_host_opt()?.len() != source.len().checked_mul(16)?
        || !matches!(leaf.validity().ok()?, Validity::NonNullable)
    {
        return None;
    }
    Some(leaf.buffer::<i128>())
}

/// The existing general owner handles masks, dictionaries, compressed leaves,
/// wider coefficients and physical type changes. A missing coordinate under a
/// masked parent produces the same required default as the general copier.
pub(super) fn try_copy(
    source: &ArrayRef,
    rows: Rows<'_>,
    dtype: &DType,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
    allocator: &HostAllocatorRef,
) -> Result<Option<ArrayRef>> {
    let DType::Decimal(decimal, _) = dtype else {
        return Ok(None);
    };
    if source.dtype() != dtype
        || dtype.is_nullable()
        || rows.len() == 0
        || !crate::native_payload_schema::admitted_decimal(*decimal)
    {
        return Ok(None);
    }
    let single;
    let mut parts;
    let owners = if let Some(values) = coefficients(source) {
        single = [Part { start: 0, values }];
        single.as_slice()
    } else if let Some(chunks) = source.as_opt::<Chunked>() {
        // Metadata is optional. Decline before retaining any source views
        // under pressure, or if the selection touches very little input.
        let len = chunks.nchunks();
        if len > rows.len() || !has_headroom(context.memory(), bytes::<Part>(len)?) {
            return Ok(None);
        }
        let Some(retained) = ReservedVec::try_with_capacity(context.memory(), len)? else {
            return Ok(None);
        };
        parts = retained;
        let mut start = 0usize;
        for i in 0..len {
            check(i, context)?;
            let chunk = chunks.chunk(i);
            let Some(values) = coefficients(chunk) else {
                return Ok(None);
            };
            if chunk.dtype() != dtype {
                return Ok(None);
            }
            if !chunk.is_empty() {
                parts.values.push(Part { start, values });
                start = start
                    .checked_add(chunk.len())
                    .ok_or_else(|| failed("decimal chunk length overflow"))?;
            }
        }
        if start != source.len() {
            return Err(failed("decimal chunk extent changed during copying"));
        }
        parts.values.as_slice()
    } else {
        return Ok(None);
    };
    let domain = PrecisionScale::<i128>::try_from(decimal).map_err(vortex_error)?;
    let size = rows
        .len()
        .checked_mul(16)
        .ok_or_else(|| failed("private decimal byte length overflow"))?;
    let mut output = allocator
        .allocate(size, Alignment::new(16))
        .map_err(vortex_error)?;
    let mut part = owners.first();
    for (i, target) in output
        .as_mut_slice()
        .as_chunks_mut::<16>()
        .0
        .iter_mut()
        .enumerate()
    {
        check(i, context)?;
        let value = if let Some(position) = rows.at(i) {
            if position >= source.len() {
                return Err(failed("private decimal index exceeds its native owner"));
            }
            if part.is_none_or(|p| position.wrapping_sub(p.start) >= p.values.len()) {
                part = owners
                    .partition_point(|p| p.start <= position)
                    .checked_sub(1)
                    .and_then(|i| owners.get(i));
            }
            let p = part.ok_or_else(|| failed("decimal chunk is absent"))?;
            p.values[position - p.start]
        } else {
            0
        };
        if policy == CopyPolicy::ValidateValues && !domain.is_valid(value) {
            super::storage::check_decimal(Some(DecimalValue::I128(value)), dtype, *decimal)?;
        }
        target.copy_from_slice(&value.to_ne_bytes());
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.decimal_output_copy_rows += rows.len() as u64;
        if policy == CopyPolicy::ValidateValues {
            counts.decimal_precision_checks += rows.len() as u64;
        }
    });
    let result = DecimalArray::try_new(
        Buffer::<i128>::from_byte_buffer(output.freeze()),
        *decimal,
        Validity::NonNullable,
    )
    .map_err(vortex_error)?;
    Ok(Some(result.into_array()))
}
