//! Preserve native slices, allocating ordinals only for gaps and explicit gathers.

use super::{
    ArrayRef, DType, NativeExecutionContext, ReservedVec, Result, failed, project_selected_batch,
    select_batch, vortex_error,
};
use crate::local_primitives::{native_relational_batch::mask_run, result_batch};
use std::ops::Range;
use vortex::array::{
    dtype::{Nullability, PType},
    memory::HostMemorySessionExt as _,
};
use vortex::mask::{AllOr, Mask};

enum Indices {
    Run(Range<usize>),
    Compact(ReservedVec<u16>),
    Wide(ReservedVec<usize>),
}

/// A mask or a complete in-order predicate can establish all or none.
/// Explicit ordinals may repeat or reorder rows even at equal cardinality.
pub(super) struct LocalSelection {
    rows: AllOr<Indices>,
    source_rows: usize,
}

impl LocalSelection {
    #[cfg(all(test, feature = "vortex-write"))]
    fn new(source_rows: usize, context: &NativeExecutionContext<'_>) -> Result<Self> {
        Self::with_capacity(source_rows, source_rows, context)
    }

    fn with_capacity(
        source_rows: usize,
        selected_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        // Ordinal width depends on the original extent, never on density.
        let rows = if source_rows <= usize::from(u16::MAX) + 1 {
            let mut rows = ReservedVec::new(context.memory())?;
            rows.reserve(selected_rows)?;
            #[cfg(all(test, feature = "vortex-write"))]
            if source_rows != 0 {
                super::selection_observation::owner(source_rows);
            }
            Indices::Compact(rows)
        } else {
            let mut rows = ReservedVec::new(context.memory())?;
            rows.reserve(selected_rows)?;
            Indices::Wide(rows)
        };
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.local_selection_capacity_bytes += match &rows {
                Indices::Run(_) => 0,
                Indices::Compact(v) => v.values.capacity() * std::mem::size_of::<u16>(),
                Indices::Wide(v) => v.values.capacity() * std::mem::size_of::<usize>(),
            } as u64;
        });
        Ok(Self {
            rows: AllOr::Some(rows),
            source_rows,
        })
    }

    fn run(source_rows: usize, range: Range<usize>) -> Self {
        debug_assert!(range.end <= source_rows);
        let rows = if range.is_empty() {
            AllOr::None
        } else if range.len() == source_rows {
            AllOr::All
        } else {
            AllOr::Some(Indices::Run(range))
        };
        Self { rows, source_rows }
    }

    pub(super) fn from_mask(mask: &Mask, context: &NativeExecutionContext<'_>) -> Result<Self> {
        context.check_cancelled()?;
        let source_rows = mask.len();
        match mask.bit_buffer() {
            AllOr::All => Ok(Self::run(source_rows, 0..source_rows)),
            AllOr::None => Ok(Self::run(source_rows, 0..0)),
            AllOr::Some(bits) => {
                if let Some(range) = mask_run(mask) {
                    return Ok(Self::run(source_rows, range));
                }
                let mut positions = bits.set_indices();
                Self::from_ordered(source_rows, mask.true_count(), context, |_| {
                    positions
                        .next()
                        .map(Some)
                        .ok_or_else(|| failed("mask has fewer positions than declared"))
                })
            }
        }
    }

    /// Evaluate even rejected rows once, in order. A late error must reach the caller.
    pub(super) fn from_predicate(
        source_rows: usize,
        context: &NativeExecutionContext<'_>,
        mut keep: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Self> {
        Self::from_ordered(source_rows, source_rows, context, |row| {
            Ok(keep(row)?.then_some(row))
        })
    }

    #[cfg(all(feature = "vortex-write", any(test, feature = "universal-format-io")))]
    pub(super) fn from_source_positions(
        source_rows: usize,
        first_row: u64,
        positions: &[u64],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::from_ordered(source_rows, positions.len(), context, |index| {
            let position = positions[index]
                .checked_sub(first_row)
                .ok_or_else(|| failed("selected position precedes its source batch"))?;
            Ok(Some(usize::try_from(position).map_err(vortex_error)?))
        })
    }

    /// A single run needs only its endpoints. The first gap establishes
    /// an upper bound from the kept prefix and the unvisited candidates.
    fn from_ordered(
        source_rows: usize,
        candidates: usize,
        context: &NativeExecutionContext<'_>,
        mut position: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        if candidates > source_rows {
            return Err(failed("selection exceeds its source extent"));
        }
        let mut start = 0;
        let mut next = 0;
        let mut mixed = None;
        for index in 0..candidates {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(row) = position(index)? else {
                continue;
            };
            if row < next || row >= source_rows {
                return Err(failed(
                    "selection positions must increase within the source batch",
                ));
            }
            if next == 0 {
                start = row;
            } else if row != next && mixed.is_none() {
                // Every previous kept row came from one earlier candidate.
                let capacity = (next - start) + (candidates - index);
                let mut positions = Self::with_capacity(source_rows, capacity, context)?;
                for prior in start..next {
                    if prior.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    positions.push(prior)?;
                }
                mixed = Some(positions);
            }
            if let Some(positions) = &mut mixed {
                positions.push(row)?;
            }
            next = row + 1;
        }
        context.check_cancelled()?;
        Ok(mixed.unwrap_or_else(|| Self::run(source_rows, start..next)))
    }

    fn push(&mut self, row: usize) -> Result<()> {
        if row >= self.source_rows {
            return Err(failed("selection ordinal exceeds its local source extent"));
        }
        match &mut self.rows {
            AllOr::Some(Indices::Compact(rows)) => {
                rows.push(u16::try_from(row).map_err(vortex_error)?)
            }
            AllOr::Some(Indices::Wide(rows)) => rows.push(row),
            AllOr::All | AllOr::None | AllOr::Some(Indices::Run(_)) => {
                Err(failed("cannot append to a selection extent"))
            }
        }
    }

    pub(super) fn for_each_batch(
        &self,
        array: &ArrayRef,
        fields: &[(String, DType)],
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if array.len() != self.source_rows || batch_rows == 0 {
            return Err(failed(
                "selection source extent or output batch size changed",
            ));
        }
        let mut deliver = |range: Range<usize>| -> Result<()> {
            let stop = range.end;
            for start in range.step_by(batch_rows) {
                context.check_cancelled()?;
                let end = start.saturating_add(batch_rows).min(stop);
                let selected = if start == 0 && end == self.source_rows {
                    array.clone()
                } else {
                    array.slice(start..end).map_err(vortex_error)?
                };
                consume(project_selected_batch(&selected, fields, context)?)?;
            }
            Ok(())
        };
        match &self.rows {
            AllOr::None => {}
            AllOr::All => deliver(0..self.source_rows)?,
            AllOr::Some(Indices::Run(range)) => deliver(range.clone())?,
            AllOr::Some(Indices::Compact(rows)) => {
                for chunk in rows.values.chunks(batch_rows) {
                    consume(select_compact_batch(array, fields, chunk, context)?)?;
                }
            }
            AllOr::Some(Indices::Wide(rows)) => {
                for chunk in rows.values.chunks(batch_rows) {
                    consume(select_batch(array, fields, chunk, context)?)?;
                }
            }
        }
        context.check_cancelled()
    }
}

fn select_compact_batch(
    array: &ArrayRef,
    fields: &[(String, DType)],
    rows: &[u16],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    let start = rows.first().copied().map_or(0, usize::from);
    let end = start.checked_add(rows.len());
    let mut contiguous = end.is_some();
    if contiguous {
        for (offset, row) in rows.iter().enumerate() {
            if offset.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if usize::from(*row) != start + offset {
                contiguous = false;
                break;
            }
        }
    }
    let selected = if let Some(end) = end.filter(|_| contiguous) {
        array.slice(start..end).map_err(vortex_error)?
    } else {
        let dtype = DType::Primitive(PType::U16, Nullability::NonNullable);
        let indices = result_batch::build_column(
            &dtype,
            rows.len(),
            &context.native_session().host_allocator(),
            |row| {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                Ok(result_batch::Value::UInt(u64::from(rows[row])))
            },
        )?;
        #[cfg(all(test, feature = "vortex-write"))]
        super::selection_observation::take(rows.len());
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.take_index_bytes += std::mem::size_of_val(rows) as u64;
        });
        array.take(indices).map_err(vortex_error)?
    };
    project_selected_batch(&selected, fields, context)
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_relational_compact_index_tests.rs"]
mod tests;
