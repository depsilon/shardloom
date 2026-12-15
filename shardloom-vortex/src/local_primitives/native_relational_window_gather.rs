//! Read a known run or explicit window coordinates from the same held blocks.
//! Retain only private copies while a later load may evict the current block.

use super::{Lookup, NativeExecutionContext, Result, failed};
use crate::local_primitives::{
    logical_field_from_native_array,
    native_capacity::ReservedVec,
    native_payload::{self, CopyPolicy},
    native_relational_batch::{IndexInput, SourceRow, TakeIndices, take_indices},
    vortex_error,
};
use std::ops::Range;
use vortex::array::{ArrayRef, IntoArray as _, arrays::ChunkedArray, dtype::DType};

pub(in crate::local_primitives) enum Selection<'a> {
    Range(Range<usize>),
    Positions(&'a Permutation),
}

/// A caller's order may contain holes, duplicates and inversions. Group I/O
/// by source position, then restore exactly that order before validation.
pub(in crate::local_primitives) struct Permutation {
    ordered: ReservedVec<(SourceRow, usize)>,
    restore: Option<TakeIndices>,
}

impl Permutation {
    /// Build from the physical source once. A group of output fields can
    /// borrow the same order, including its Vortex restoration indices.
    pub(in crate::local_primitives) fn new(
        count: usize,
        context: &NativeExecutionContext<'_>,
        mut at: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let mut ordered = ReservedVec::new(context.memory())?;
        ordered.reserve(count)?;
        let mut in_order = true;
        let mut last = SourceRow::default();
        for row in 0..count {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let position = SourceRow::new(at(row)?)?;
            in_order &= last <= position;
            last = position;
            ordered.values.push((position, row));
        }
        let restore = if in_order {
            None
        } else {
            ordered.values.sort_unstable();
            let mut inverse = ReservedVec::new(context.memory())?;
            inverse.reserve(count)?;
            inverse.values.resize(count, 0);
            for (position, &(_, original)) in ordered.values.iter().enumerate() {
                if position.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                inverse.values[original] = position;
            }
            Some(take_indices(count, count, false, context, |i| {
                Ok(Some(inverse.values[i]))
            })?)
        };
        Ok(Self { ordered, restore })
    }

    fn block(
        &self,
        begin: usize,
        block: Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(usize, TakeIndices)> {
        let mut end = begin + 1;
        while end < self.ordered.values.len()
            && self.ordered.values[end]
                .0
                .get()
                .is_some_and(|row| row < block.end)
        {
            end += 1;
        }
        let indices = take_indices(block.len(), end - begin, false, context, |row| {
            self.ordered.values[begin + row]
                .0
                .get()
                .map(|row| {
                    row.checked_sub(block.start)
                        .ok_or_else(|| failed("stored window gather block moved backwards"))
                })
                .transpose()
        })?;
        Ok((end, indices))
    }
}

impl<const N: usize> Lookup<'_, '_, N> {
    pub(in crate::local_primitives) fn gather(
        &mut self,
        selection: Selection<'_>,
        parent: Option<&str>,
        name: &str,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        let (domain, permutation) = match selection {
            Selection::Range(range) => {
                if range.start > range.end || range.end > self.rows()? {
                    return Err(failed("stored window lookup exceeds its row count"));
                }
                (range, None)
            }
            Selection::Positions(order) => (0..order.ordered.values.len(), Some(order)),
        };
        let mut chunks = ReservedVec::new(context.memory())?;
        let mut begin = domain.start;
        while begin < domain.end {
            context.check_cancelled()?;
            let first = if let Some(order) = permutation {
                let positions = &order.ordered.values;
                let Some(row) = positions[begin].0.get() else {
                    if !dtype.is_nullable() {
                        return Err(failed("missing window value requires a nullable output"));
                    }
                    let end =
                        positions[begin..].partition_point(|(row, _)| row.get().is_none()) + begin;
                    chunks.push(native_payload::defaults(dtype, end - begin, context)?)?;
                    begin = end;
                    continue;
                };
                row
            } else {
                begin
            };

            let slot = self.load(first, None, context)?;
            let held = self.held(slot)?;
            let limit = held
                .start
                .checked_add(held.batch.array.len())
                .ok_or_else(|| failed("stored window block end overflow"))?;
            if !(held.start..limit).contains(&first) {
                return Err(failed(
                    "stored window block does not cover the requested row",
                ));
            }
            let source = if let Some(parent) = parent {
                logical_field_from_native_array(&held.batch.array, parent)?
            } else {
                held.batch.array.clone()
            };
            let column = logical_field_from_native_array(&source, name)?;
            let (end, input, indices) = if let Some(order) = permutation {
                let (end, indices) = order.block(begin, held.start..limit, context)?;
                (end, column, Some(indices))
            } else {
                let end = domain.end.min(limit);
                let local = begin - held.start..end - held.start;
                // A single block already has final order and can detach once.
                if begin == domain.start && end == domain.end {
                    return native_payload::take_range(&column, local, dtype, context);
                }
                (end, column.slice(local).map_err(vortex_error)?, None)
            };
            chunks.push(native_payload::take_with_policy(
                &input,
                IndexInput::optional(indices.as_ref()),
                dtype,
                CopyPolicy::PreserveUnobserved,
                context,
            )?)?;
            begin = end;
        }
        if chunks.values.is_empty() {
            return native_payload::defaults(dtype, 0, context);
        }
        let (chunks, ownership) = chunks.into_parts();
        let chunked = ChunkedArray::try_new(chunks, dtype.clone())
            .map_err(vortex_error)?
            .into_array();
        let restore = permutation.and_then(|order| order.restore.as_ref());
        let output = native_payload::take(&chunked, IndexInput::optional(restore), dtype, context)?;
        drop((chunked, ownership));
        Ok(output)
    }
}
