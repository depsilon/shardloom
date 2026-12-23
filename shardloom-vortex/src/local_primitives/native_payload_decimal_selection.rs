//! Map checked row ordinals into Vortex byte parts in encounter order.
//! A selection can repeat a position or reverse direction. A change of leaf
//! ends the run. Never sort the positions, or read gaps between them.

use super::{
    ArrayRef, Chunked, Decimal, DecimalByteParts, DecimalStorage, DecimalValue, DecimalWork, Dict,
    Primitive, Result, Rows, Slice, Validity, decimal_value, failed, visit_leaf, vortex_error,
};
use crate::local_primitives::native_relational_batch::take_indices_in;
use std::ops::Range;
use vortex::{
    array::{
        arrays::{
            chunked::ChunkedArrayExt as _, dict::DictArraySlotsExt as _,
            primitive::PrimitiveArrayExt, slice::SliceArraySlotsExt as _,
        },
        match_each_integer_ptype,
    },
    encodings::decimal_byte_parts::DecimalBytePartsArraySlotsExt as _,
};

/// Both bounds are in the outer array's coordinates. Intersect every
/// intermediate slice, even if several slices share one allocation.
pub(super) struct Region {
    pub(super) source: ArrayRef,
    visible: Range<usize>,
    offset: usize,
}

impl Region {
    pub(super) fn locate(column: &ArrayRef, row: usize, work: &DecimalWork<'_>) -> Result<Self> {
        let mut source = column.clone();
        let mut offset = row;
        let mut before = row;
        let mut remaining = column.len();
        loop {
            work.cancellation.check()?;
            if offset >= source.len() || source.dtype() != column.dtype() {
                return Err(failed("decimal range changed dtype or extent"));
            }
            before = before.min(offset);
            remaining = remaining.min(source.len() - offset);
            if let Some(slice) = source.as_opt::<Slice>() {
                offset = offset
                    .checked_add(slice.slice_range().start)
                    .ok_or_else(|| failed("private decimal slice offset overflow"))?;
                source = slice.child().clone();
            } else if let Some(chunks) = source.as_opt::<Chunked>() {
                let (index, local) = chunks.find_chunk_idx(offset).map_err(vortex_error)?;
                offset = local;
                source = chunks.chunk(index).clone();
            } else {
                break;
            }
        }
        Ok(Self {
            source,
            visible: row - before..row + remaining,
            offset: offset - before,
        })
    }

    pub(super) fn span(&self, row: usize) -> (usize, usize) {
        (
            self.offset + (row - self.visible.start),
            self.visible.end - row,
        )
    }

    pub(super) fn narrow(&self) -> bool {
        self.source
            .as_opt::<DecimalByteParts>()
            .is_some_and(|a| a.lower_parts().is_empty())
    }
}

/// Only resident, required codes can be inspected ahead of the next
/// coefficient. With deferred validity or a nullable code keep the original
/// checked observation boundary. A bad code terminates the run *before* it.
pub(super) fn dictionary(
    source: &ArrayRef,
    range: Range<usize>,
    work: &mut DecimalWork<'_>,
    visit: &mut dyn FnMut(Option<DecimalValue>) -> Result<()>,
) -> Result<bool> {
    let Some(dict) = source.as_opt::<Dict>() else {
        return Ok(false);
    };
    let codes = dict.codes();
    let Some(plain) = codes.as_opt::<Primitive>() else {
        return Ok(false);
    };
    let values = dict.values();
    if codes.len() != source.len()
        || !plain.ptype().is_int()
        || plain.ptype() != codes.dtype().as_ptype()
        || !matches!(PrimitiveArrayExt::validity(&plain), Validity::NonNullable)
        || plain.buffer_handle().as_host_opt().is_none_or(|buffer| {
            codes.len().checked_mul(plain.ptype().byte_width()) != Some(buffer.len())
        })
        || values.dtype() != source.dtype()
    {
        return Ok(false);
    }
    match_each_integer_ptype!(plain.ptype(), |T| {
        let indices = &plain.as_slice::<T>()[range];
        let at = |i: usize| usize::try_from(i128::from(indices[i])).ok();
        selected(values, indices.len(), &at, work, visit)?;
    });
    Ok(true)
}

pub(super) fn positions(
    source: &ArrayRef,
    rows: Rows<'_>,
    work: &mut DecimalWork<'_>,
    visit: &mut dyn FnMut(Option<DecimalValue>) -> Result<()>,
) -> Result<()> {
    let mut next = 0;
    while next < rows.len() {
        work.cancellation.check()?;
        if rows.at(next).is_none() {
            visit((!source.dtype().is_nullable()).then_some(DecimalValue::I128(0)))?;
            next += 1;
            continue;
        }
        let start = next;
        while next < rows.len() && rows.at(next).is_some() {
            if next.is_multiple_of(super::super::CHECK_INTERVAL) {
                work.cancellation.check()?;
            }
            next += 1;
        }
        selected(source, next - start, &|i| rows.at(start + i), work, visit)?;
    }
    Ok(())
}

fn selected(
    source: &ArrayRef,
    len: usize,
    at: &dyn Fn(usize) -> Option<usize>,
    work: &mut DecimalWork<'_>,
    visit: &mut dyn FnMut(Option<DecimalValue>) -> Result<()>,
) -> Result<()> {
    let memory = work.memory.snapshot();
    // Allow for one narrow coefficient and one gather coordinate per row.
    let window =
        ((memory.limit_bytes.saturating_sub(memory.reserved_bytes) / 16) / 16).min(8192) as usize;
    let mut next = 0;
    while next < len {
        work.cancellation.check()?;
        let first =
            at(next).ok_or_else(|| failed("private decimal dictionary index is invalid"))?;
        if first >= source.len() {
            return Err(failed("private decimal index exceeds its native owner"));
        }
        let region = Region::locate(source, first, work)?;
        let mut end = next + 1;
        if region.narrow() && window > 1 {
            let bound = len.min(next.saturating_add(window));
            while end < bound && at(end).is_some_and(|row| region.visible.contains(&row)) {
                if end.is_multiple_of(super::super::CHECK_INTERVAL) {
                    work.cancellation.check()?;
                }
                end += 1;
            }
        }
        if end == next + 1 {
            visit(decimal_value(&region.source, region.span(first).0, work)?)?;
        } else {
            let count = end - next;
            let indices = take_indices_in(
                region.source.len(),
                count,
                false,
                work.cancellation,
                &work.execution.host_allocator(),
                |i| Ok(at(next + i).map(|row| region.span(row).0)),
            )?;
            let parts = region.source.take(indices).map_err(vortex_error)?;
            let array = DecimalStorage::resolve(parts, work.execution, work.memory)?;
            if array.len() != count || array.dtype() != source.dtype() || !array.is::<Decimal>() {
                return Err(failed("decimal selection changed dtype or row count"));
            }
            visit_leaf(&array, 0..count, work, visit)?;
        }
        next = end;
    }
    Ok(())
}
