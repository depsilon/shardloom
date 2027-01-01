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
            Chunked, Dict, Filter, chunked::ChunkedArrayExt as _, dict::DictArraySlotsExt as _,
            filter::FilterArraySlotsExt as _,
        },
        dtype::{DecimalType, PrecisionScale},
        match_each_integer_ptype,
        scalar::DecimalValue,
        validity::Validity,
    },
    buffer::{Alignment, Buffer},
};

/// Return the one required signed part only when its entire physical domain
/// fits the declared precision. Storage and coordinates still need proof.
fn narrow_part(column: &ArrayRef) -> Option<ArrayRef> {
    use vortex::encodings::decimal_byte_parts::{
        DecimalByteParts, DecimalBytePartsArraySlotsExt as _,
    };

    let DType::Decimal(decimal, _) = column.dtype() else {
        return None;
    };
    if column.dtype().is_nullable() || !crate::native_payload_schema::admitted_decimal(*decimal) {
        return None;
    }
    let parts = column.as_opt::<DecimalByteParts>()?;
    // A single signed coefficient may be widened to the decimal's logical
    // width. Inspect its stored child without executing it. The ordinary
    // residency or selected-code proof below still has to succeed.
    let msp = vortex::array::arrays::WidenArray::to_stored_integer(parts.msp());
    let DType::Primitive(physical, _) = msp.dtype() else {
        return None;
    };
    if !parts.lower_parts().is_empty()
        || msp.len() != column.len()
        || msp.dtype().is_nullable()
        || !physical.is_signed_int()
        || physical.byte_width() >= decimal.canonical_values_type().byte_width()
    {
        return None;
    }
    Some(msp)
}

/// Vortex pushes a take below the integer widening of a single stored
/// coefficient. Prove the actual integer decoder and its complete scratch
/// bound before reducing the lazy take. Do not validate neighbouring values.
pub(in crate::local_primitives) fn selected_parts(
    labels: &ArrayRef,
    codes: &ArrayRef,
    context: &super::NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    use vortex::{
        array::arrays::{Primitive, dict::TakeReduce},
        encodings::{
            decimal_byte_parts::DecimalByteParts,
            fastlanes::{BitPacked, FoR},
        },
    };
    let Some(stored) = narrow_part(labels) else {
        return Ok(None);
    };
    if !(stored.is::<Primitive>() || stored.is::<BitPacked>() || stored.is::<FoR>()) {
        return Ok(None);
    }
    let Some(work) = super::carried_key_workspace(&stored, context)? else {
        return Ok(None);
    };
    let width = stored.dtype().as_ptype().byte_width();
    let required = work.saturating_add(codes.len().saturating_mul(width + 1));
    if !has_headroom(context.memory(), bytes::<u8>(required)?) {
        return Ok(None);
    }
    let Some(parts) = labels.as_opt::<DecimalByteParts>() else {
        return Ok(None);
    };
    <DecimalByteParts as TakeReduce>::take(parts, codes).map_err(vortex_error)
}

fn resident_part(msp: &ArrayRef) -> bool {
    use vortex::array::{arrays::Primitive, dtype::PType};
    use vortex::encodings::fastlanes::BitPacked;
    let DType::Primitive(physical, _) = msp.dtype() else {
        return false;
    };
    if !matches!(msp.validity(), Ok(Validity::NonNullable)) {
        return false;
    }
    if let Some(packed) = msp.as_opt::<BitPacked>() {
        return super::super::native_bitpacked::resident_blocks(&packed);
    }
    msp.as_opt::<Primitive>().is_some_and(|values| {
        matches!(physical, PType::I8 | PType::I16 | PType::I32 | PType::I64)
            && values.buffer_handle().as_host_opt().is_some_and(|bytes| {
                msp.len().checked_mul(physical.byte_width()) == Some(bytes.len())
            })
    })
}

/// Without a selection no unresolved dictionary can supply a proof.
pub(in crate::local_primitives) fn narrow_coefficients(column: &ArrayRef) -> bool {
    super::resident_leaf(column).is_some_and(|(leaf, visible)| {
        leaf.dtype() == column.dtype()
            && visible.len() == column.len()
            && narrow_part(&leaf).as_ref().is_some_and(resident_part)
    })
}

/// A selected provider may represent filters and takes as dictionary
/// layers inside the coefficient. Compose only the observed coordinates.
/// Never execute a provider or look through a missing or out-of-range code.
pub(super) fn selected_coefficients(
    column: &ArrayRef,
    rows: Rows<'_>,
    context: &super::NativeExecutionContext<'_>,
) -> Result<bool> {
    if column.is::<Dict>() {
        return checked_codes(column, rows.len(), &|i| rows.at(i), 2, context);
    }
    if let Some(part) = narrow_part(column)
        && part.is::<Dict>()
    {
        return checked_codes(&part, rows.len(), &|i| rows.at(i), 2, context);
    }
    Ok(narrow_coefficients(column))
}

fn checked_codes(
    column: &ArrayRef,
    count: usize,
    at: &dyn Fn(usize) -> Option<usize>,
    remaining: usize,
    context: &super::NativeExecutionContext<'_>,
) -> Result<bool> {
    use vortex::array::arrays::primitive::PrimitiveArrayExt as _;
    let Some(dict) = column.as_opt::<Dict>() else {
        return Ok(false);
    };
    let values = dict.values();
    if values.dtype() != column.dtype() || column.dtype().is_nullable() {
        return Ok(false);
    }
    let Some(plain) = super::resident_codes(dict.codes(), column.len()) else {
        return Ok(false);
    };
    let nested = remaining > 1 && values.is::<Dict>();
    if !nested {
        let proved = match values.dtype() {
            DType::Decimal(..) => narrow_coefficients(values),
            _ => resident_part(values),
        };
        if !proved {
            return Ok(false);
        }
    }
    match_each_integer_ptype!(plain.ptype(), |T| {
        let codes = plain.as_slice::<T>();
        let value = |i| {
            let code = *codes.get(at(i)?)?;
            usize::try_from(i128::from(code))
                .ok()
                .filter(|&index| index < values.len())
        };
        if nested {
            return checked_codes(values, count, &value, remaining - 1, context);
        }
        for i in 0..count {
            super::check(i, context)?;
            if value(i).is_none() {
                return Ok(false);
            }
        }
    });
    Ok(true)
}

struct Part {
    start: usize,
    values: Buffer<i128>,
}

fn coefficients(source: &ArrayRef) -> Option<Buffer<i128>> {
    let leaf = crate::native_provider_memory::decimal::Leaf::bind(source)?;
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

fn out_of_bounds() -> shardloom_core::ShardLoomError {
    failed("private decimal index exceeds its native owner")
}

/// Map visible ordinals without widening the child or filling the mask's
/// uncredited index cache. Reuse an existing cache, otherwise stream adjacent
/// ranks and use native bit selection for jumps and reversals.
pub(super) fn filter_positions(
    mask: &vortex::mask::Mask,
    child: usize,
    rows: usize,
) -> Result<impl FnMut(usize) -> Result<usize> + '_> {
    if mask.len() != child || mask.true_count() != rows {
        return Err(failed("decimal selection changed dtype or row count"));
    }
    let values = mask.values();
    let cached = values.and_then(|v| v.cached_indices());
    let bits = values.map(|v| v.bit_buffer().as_view());
    let mut stream = bits.map(|b| b.set_indices());
    let mut base = 0;
    let mut next = 0;
    let mut last = 0;
    Ok(move |rank| {
        if rank >= rows {
            return Err(out_of_bounds());
        }
        if let Some(indices) = cached {
            return indices
                .get(rank)
                .copied()
                .filter(|&i| i < child)
                .ok_or_else(out_of_bounds);
        }
        let (Some(bits), Some(iter)) = (bits, &mut stream) else {
            // No values buffer means all true or all false. The latter
            // has no in-bounds rank.
            return Ok(rank);
        };
        if rank == next {
            last = base + iter.next().ok_or_else(out_of_bounds)?;
        } else if rank + 1 != next {
            // A forward jump can skip the already consumed prefix.
            let (start, skip) = if rank > next && next > 0 {
                (last + 1, rank - next)
            } else {
                (0, rank)
            };
            last = start + bits.slice(start..).select(skip).ok_or_else(out_of_bounds)?;
            base = last + 1;
            *iter = bits.slice(base..).set_indices();
        }
        next = rank + 1;
        Ok(last)
    })
}

struct DecimalCopy<'a> {
    rows: Rows<'a>,
    dtype: &'a DType,
    policy: CopyPolicy,
    scope: Scope<'a>,
    allocator: &'a HostAllocatorRef,
}

impl DecimalCopy<'_> {
    fn selected(self, leaf: &ArrayRef, range: std::ops::Range<usize>) -> Result<Option<ArrayRef>> {
        let dtype = self.dtype;
        #[cfg(all(test, debug_assertions))]
        let rows = self.rows;
        let len = range.len();
        if let Some(filter) = leaf.as_opt::<Filter>()
            && filter.child().dtype() == dtype
            && let Some(values) = span(filter.child())
        {
            let mut position = filter_positions(filter.filter_mask(), values.len(), leaf.len())?;
            let array = self.write(len, |i| Ok(values[position(range.start + i)?]))?;
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.decimal_filter_rows += rows.len() as u64;
            });
            return Ok(Some(array));
        }
        if let Some(dict) = leaf.as_opt::<Dict>() {
            let Some(plain) = super::resident_codes(dict.codes(), leaf.len()) else {
                return Ok(None);
            };
            if dict.values().dtype() != dtype {
                return Ok(None);
            }
            let Some((owner, visible)) = super::resident_leaf(dict.values()) else {
                return Ok(None);
            };
            if owner.dtype() != dtype || visible.len() != dict.values().len() {
                return Ok(None);
            }
            let filter = owner.as_opt::<Filter>();
            let (values, mut positions) = if let Some(ref filter) = filter {
                let Some(values) = span(filter.child()) else {
                    return Ok(None);
                };
                let positions = filter_positions(filter.filter_mask(), values.len(), owner.len())?;
                (values, Some(positions))
            } else if let Some(values) = coefficients(&owner) {
                (values, None)
            } else {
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
                    if index >= visible.len() {
                        return Err(out_of_bounds());
                    }
                    let row = visible.start + index;
                    let physical = match &mut positions {
                        Some(position) => position(row)?,
                        None => row,
                    };
                    values.get(physical).copied().ok_or_else(out_of_bounds)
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
    ) -> Result<ArrayRef> {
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
        crate::native_provider_memory::decimal::from_buffer(
            Buffer::<i128>::from_byte_buffer(output.freeze()),
            *decimal,
            Validity::NonNullable,
        )
        .map_err(vortex_error)
    }
}
