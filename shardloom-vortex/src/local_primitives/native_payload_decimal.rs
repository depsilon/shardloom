//! Copy admitted Vortex decimal coefficients directly into credited output.
//! A selection authorizes only its own coordinates, even inside a valid
//! physical buffer. Never ask a narrowing provider to materialize a sibling.

use super::{
    ArrayRef, CHECK_INTERVAL, CopyPolicy, DType, HostAllocatorRef, ReservedVec, Result, Rows,
    failed, vortex_error,
};
use crate::{
    local_primitives::native_capacity::{bytes, has_headroom},
    native_payload_schema::Scope,
};
use vortex::{
    array::{
        arrays::{
            Chunked, Decimal, DecimalArray, Dict, Filter, Primitive, chunked::ChunkedArrayExt as _,
            decimal::DecimalArrayExt as _, dict::DictArraySlotsExt as _,
            filter::FilterArraySlotsExt as _, primitive::PrimitiveArrayExt,
        },
        dtype::{DecimalType, PrecisionScale},
        match_each_integer_ptype,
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

// A projected field can own a single credited chunk or a view of just
// one physical child. Resolve that span without executing its siblings.
fn span(source: &ArrayRef) -> Option<Buffer<i128>> {
    let (leaf, range) = super::resident_leaf(source)?;
    if leaf.dtype() != source.dtype() || range.len() != source.len() {
        return None;
    }
    Some(coefficients(&leaf)?.slice(range))
}

/// The existing general owner handles nulls, deferred codes, compressed leaves,
/// wider coefficients and physical type changes. A missing coordinate under a
/// masked parent produces the same required default as the general copier.
pub(super) fn try_copy(
    source: &ArrayRef,
    rows: Rows<'_>,
    dtype: &DType,
    policy: CopyPolicy,
    scope: Scope<'_>,
    allocator: &HostAllocatorRef,
) -> Result<Option<DecimalArray>> {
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
    let copy = DecimalCopy {
        rows,
        dtype,
        policy,
        scope,
        allocator,
    };
    if let Some((leaf, range)) = super::resident_leaf(source)
        && leaf.dtype() == dtype
        && range.len() == source.len()
    {
        if let Some(values) = coefficients(&leaf) {
            return copy
                .write(source.len(), |i| Ok(values[range.start + i]))
                .map(Some);
        }
        return copy.selected(&leaf, range);
    }
    let Some(chunks) = source.as_opt::<Chunked>() else {
        return Ok(None);
    };
    // Metadata is optional. Decline before retaining any source views
    // under pressure, or if the selection touches very little input.
    let len = chunks.nchunks();
    if len > rows.len() || !has_headroom(scope.memory(), bytes::<Part>(len)?) {
        return Ok(None);
    }
    let Some(mut parts) = ReservedVec::try_with_capacity(scope.memory(), len)? else {
        return Ok(None);
    };
    let mut start = 0usize;
    for i in 0..len {
        if i.is_multiple_of(CHECK_INTERVAL) {
            scope.check_cancelled()?;
        }
        let chunk = chunks.chunk(i);
        let Some(values) = span(chunk) else {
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
    let owners = parts.values.as_slice();
    let mut part = owners.first();
    copy.write(source.len(), |position| {
        if part.is_none_or(|p| position.wrapping_sub(p.start) >= p.values.len()) {
            part = owners
                .partition_point(|p| p.start <= position)
                .checked_sub(1)
                .and_then(|i| owners.get(i));
        }
        let p = part.ok_or_else(|| failed("decimal chunk is absent"))?;
        Ok(p.values[position - p.start])
    })
    .map(Some)
}

/// Both narrow and wide dictionaries may borrow only complete, resident
/// integer codes. Validity and value-domain checks stay with the owner.
pub(super) fn resident_codes(
    codes: &ArrayRef,
    rows: usize,
) -> Option<vortex::array::ArrayView<'_, Primitive>> {
    let plain = codes.as_opt::<Primitive>()?;
    if codes.len() != rows
        || !plain.ptype().is_int()
        || plain.ptype() != codes.dtype().as_ptype()
        || !matches!(PrimitiveArrayExt::validity(&plain), Validity::NonNullable)
        || codes.len().checked_mul(plain.ptype().byte_width())?
            != plain.buffer_handle().as_host_opt()?.len()
    {
        return None;
    }
    Some(plain)
}

fn out_of_bounds() -> shardloom_core::ShardLoomError {
    failed("private decimal index exceeds its native owner")
}

struct DecimalCopy<'a> {
    rows: Rows<'a>,
    dtype: &'a DType,
    policy: CopyPolicy,
    scope: Scope<'a>,
    allocator: &'a HostAllocatorRef,
}

impl DecimalCopy<'_> {
    fn selected(
        self,
        leaf: &ArrayRef,
        range: std::ops::Range<usize>,
    ) -> Result<Option<DecimalArray>> {
        let Self {
            rows, dtype, scope, ..
        } = self;
        let len = range.len();
        if let Some(filter) = leaf.as_opt::<Filter>()
            && let Rows::All(n) = rows
            && n == len
            && filter.child().dtype() == dtype
            && let Some(values) = span(filter.child())
        {
            let mask = filter.filter_mask();
            if mask.len() != values.len() || mask.true_count() != leaf.len() {
                return Err(failed("decimal selection changed dtype or row count"));
            }
            // Avoid materializing a second position vector or a decimal
            // provider result. Only selected, visible values are observed.
            let mut bits = mask.iter().enumerate();
            let mut skip = range.start;
            let array = self.write(n, |_| {
                for (index, keep) in bits.by_ref() {
                    if index.is_multiple_of(CHECK_INTERVAL) {
                        scope.check_cancelled()?;
                    }
                    if keep {
                        if skip == 0 {
                            return Ok(values[index]);
                        }
                        skip -= 1;
                    }
                }
                Err(out_of_bounds())
            })?;
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.decimal_filter_rows += n as u64;
            });
            return Ok(Some(array));
        }
        if let Some(dict) = leaf.as_opt::<Dict>() {
            let Some(plain) = resident_codes(dict.codes(), leaf.len()) else {
                return Ok(None);
            };
            if dict.values().dtype() != dtype {
                return Ok(None);
            }
            let Some(values) = span(dict.values()) else {
                return Ok(None);
            };
            // A take refers to positions in the original owner. Compose the
            // two coordinates at the point of use. A missing position is not
            // permission to inspect even the code, let alone its coefficient.
            let array = match_each_integer_ptype!(plain.ptype(), |T| {
                let indices = plain.as_slice::<T>();
                self.write(len, |position| {
                    let index = usize::try_from(i128::from(indices[range.start + position]))
                        .map_err(|_| failed("private decimal dictionary index is invalid"))?;
                    values.get(index).copied().ok_or_else(out_of_bounds)
                })
            })?;
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.decimal_dictionary_rows += rows.len() as u64;
            });
            return Ok(Some(array));
        }
        Ok(None)
    }

    fn write(
        self,
        len: usize,
        mut coefficient: impl FnMut(usize) -> Result<i128>,
    ) -> Result<DecimalArray> {
        let Self {
            rows,
            dtype,
            policy,
            scope,
            allocator,
        } = self;
        let DType::Decimal(decimal, _) = dtype else {
            return Err(failed("private decimal copy changed dtype"));
        };
        let domain = PrecisionScale::<i128>::try_from(decimal).map_err(vortex_error)?;
        let size = rows
            .len()
            .checked_mul(16)
            .ok_or_else(|| failed("private decimal byte length overflow"))?;
        let mut output = allocator
            .allocate(size, Alignment::new(16))
            .map_err(vortex_error)?;
        for (i, target) in output
            .as_mut_slice()
            .as_chunks_mut::<16>()
            .0
            .iter_mut()
            .enumerate()
        {
            if i.is_multiple_of(CHECK_INTERVAL) {
                scope.check_cancelled()?;
            }
            let value = if let Some(position) = rows.at(i) {
                if position >= len {
                    return Err(out_of_bounds());
                }
                coefficient(position)?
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
            if policy == CopyPolicy::ValidateValues {
                counts.decimal_precision_checks += rows.len() as u64;
            }
        });
        scope.check_cancelled()?;
        DecimalArray::try_new(
            Buffer::<i128>::from_byte_buffer(output.freeze()),
            *decimal,
            Validity::NonNullable,
        )
        .map_err(vortex_error)
    }
}
