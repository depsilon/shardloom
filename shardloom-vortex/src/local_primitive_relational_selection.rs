//! Preserve native slices, allocating ordinals only for gaps and explicit gathers.

use super::{
    native_capacity::ReservedVec,
    native_relational_batch::{failed, mask_run, row_indices},
    result_batch, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::ops::Range;
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames, Nullability, PType},
    memory::HostMemorySessionExt as _,
    validity::Validity,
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

    pub(super) fn all(source_rows: usize) -> Self {
        Self::run(source_rows, 0..source_rows)
    }

    pub(super) fn len(&self) -> usize {
        match &self.rows {
            AllOr::None => 0,
            AllOr::All => self.source_rows,
            AllOr::Some(Indices::Run(rows)) => rows.len(),
            AllOr::Some(Indices::Compact(rows)) => rows.values.len(),
            AllOr::Some(Indices::Wide(rows)) => rows.values.len(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Return source coordinates, including when a later expression operates
    /// only on the rows still missing after earlier operands.
    pub(super) fn get(&self, position: usize) -> Option<usize> {
        match &self.rows {
            AllOr::None => None,
            AllOr::All => (position < self.source_rows).then_some(position),
            AllOr::Some(Indices::Run(rows)) => {
                (position < rows.len()).then(|| rows.start + position)
            }
            AllOr::Some(Indices::Compact(rows)) => {
                rows.values.get(position).copied().map(usize::from)
            }
            AllOr::Some(Indices::Wide(rows)) => rows.values.get(position).copied(),
        }
    }

    pub(super) fn iter(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        (0..self.len()).map(|index| self.get(index).expect("position within this selection"))
    }

    pub(super) fn run_bounds(&self) -> Option<Range<usize>> {
        match &self.rows {
            AllOr::None => Some(0..0),
            AllOr::All => Some(0..self.source_rows),
            AllOr::Some(Indices::Run(rows)) => Some(rows.clone()),
            AllOr::Some(Indices::Compact(_) | Indices::Wide(_)) => None,
        }
    }

    /// Only masks and ordered predicates reach this operation. A true prefix
    /// or suffix proves the opposite branch is another single slice.
    pub(super) fn complement(&self, context: &NativeExecutionContext<'_>) -> Result<Self> {
        context.check_cancelled()?;
        if let Some(range) = self.run_bounds() {
            if range.start == 0 {
                return Ok(Self::run(self.source_rows, range.end..self.source_rows));
            }
            if range.end == self.source_rows {
                return Ok(Self::run(self.source_rows, 0..range.start));
            }
        }
        let mut accepted = 0;
        Self::from_predicate(self.source_rows, context, |row| {
            let selected = self.get(accepted) == Some(row);
            accepted += usize::from(selected);
            Ok(!selected)
        })
    }

    /// Test the current batch's positions. Carry source ordinals, never
    /// positions relative to a previously filtered batch, to the next operand.
    pub(super) fn retain(
        &self,
        context: &NativeExecutionContext<'_>,
        mut keep: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Self> {
        Self::from_ordered(self.source_rows, self.len(), context, |index| {
            Ok(if keep(index)? { self.get(index) } else { None })
        })
    }

    pub(super) fn select(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        if array.len() != self.source_rows {
            return Err(failed("selection source extent changed"));
        }
        self.view(array, 0..self.len(), context)
    }

    // Both projection and lazy expression evaluation use this view. Only
    // callers with an explicit projection rebuild the record's field list.
    fn view(
        &self,
        array: &ArrayRef,
        range: Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        context.check_cancelled()?;
        debug_assert!(range.end <= self.len());
        let slice = match &self.rows {
            AllOr::None => 0..0,
            AllOr::All => range,
            AllOr::Some(Indices::Run(rows)) => rows.start + range.start..rows.start + range.end,
            AllOr::Some(Indices::Compact(rows)) => {
                return select_compact(array, &rows.values[range], context);
            }
            AllOr::Some(Indices::Wide(rows)) => {
                return select_wide(array, &rows.values[range], context);
            }
        };
        selected_range(array, slice, context)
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
        let count = self.len();
        for start in (0..count).step_by(batch_rows) {
            let end = start.saturating_add(batch_rows).min(count);
            let selected = self.view(array, start..end, context)?;
            consume(project_selected_batch(&selected, fields, context)?)?;
        }
        context.check_cancelled()
    }
}

fn selected_range(
    input: &ArrayRef,
    range: Range<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if range.start == 0 && range.end == input.len() {
        return Ok(input.clone());
    }
    if range.is_empty() {
        // Even a record can contain a Variant with no generic canonical empty.
        return super::native_payload::empty_record(input.dtype(), context);
    }
    input.slice(range).map_err(vortex_error)
}

fn consecutive<T: Copy + Into<usize>>(
    rows: &[T],
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Range<usize>>> {
    context.check_cancelled()?;
    let start = rows.first().copied().map_or(0, Into::into);
    let Some(end) = start.checked_add(rows.len()) else {
        return Ok(None);
    };
    for (offset, row) in rows.iter().copied().enumerate() {
        if offset.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        if row.into() != start + offset {
            return Ok(None);
        }
    }
    Ok(Some(start..end))
}

pub(super) fn select_wide(
    array: &ArrayRef,
    rows: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if let Some(range) = consecutive(rows, context)? {
        return selected_range(array, range, context);
    }
    array
        .take(row_indices(rows, context)?)
        .map_err(vortex_error)
}

fn select_compact(
    array: &ArrayRef,
    rows: &[u16],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    if let Some(range) = consecutive(rows, context)? {
        return selected_range(array, range, context);
    }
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
    array.take(indices).map_err(vortex_error)
}

pub(super) fn project_selected_batch(
    selected: &ArrayRef,
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let mut columns = ReservedVec::new(context.memory())?;
    columns.reserve(fields.len())?;
    for (name, _) in fields {
        columns
            .values
            .push(super::logical_field_from_native_array(selected, name)?);
    }
    let (columns, _ownership) = columns.into_parts();
    StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        selected.len(),
        Validity::NonNullable,
    )
    .map_err(vortex_error)
    .map(vortex::array::IntoArray::into_array)
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_relational_compact_index_tests.rs"]
mod tests;
