//! Preserve native slices, allocating ordinals only for gaps and explicit gathers.

use super::{
    native_capacity::ReservedVec,
    native_relational_batch::{failed, index_type, mask_run},
    native_relational_order::Rows,
    vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use shardloom_exec::live_memory::MemoryLease;
use std::ops::Range;
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames, PType},
    validity::Validity,
};
use vortex::mask::{AllOr, Mask};

#[path = "local_primitive_relational_take.rs"]
mod take;
pub(super) use take::Take;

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

/// Ordered candidates can reference prior accepted rows during exact key
/// comparison. Keep a single run until a later accepted row proves a gap.
pub(super) struct OrderedSelection {
    source_rows: usize,
    run: Range<usize>,
    next: usize,
    positions: Option<LocalSelection>,
    admission: Option<MemoryLease>,
}

impl OrderedSelection {
    fn new(source_rows: usize) -> Self {
        Self {
            source_rows,
            run: 0..0,
            next: 0,
            positions: None,
            admission: None,
        }
    }

    /// Seal the worst possible coordinate credit before any optional key
    /// cache or index mutation. A full or shifted run never allocates it.
    pub(super) fn admitted(
        source_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let admission = Some(LocalSelection::hold(source_rows, source_rows, context)?);
        Ok(Self {
            admission,
            ..Self::new(source_rows)
        })
    }

    pub(super) fn rows(&self) -> Rows<'_> {
        self.positions.as_ref().map_or_else(
            || Rows::Range {
                first: self.run.start,
                len: self.run.len(),
            },
            LocalSelection::rows,
        )
    }

    /// `remaining` includes this candidate, so rejected earlier rows need
    /// no space. Do not alter pending coordinates on admission failure.
    pub(super) fn append(
        &mut self,
        row: usize,
        remaining: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if row < self.next || row >= self.source_rows {
            return Err(failed(
                "selection positions must increase within the source batch",
            ));
        }
        if let Some(positions) = &mut self.positions {
            positions.push(row)?;
        } else if self.next == 0 {
            self.run = row..row + 1;
        } else if row == self.next {
            self.run.end = row + 1;
        } else {
            let capacity = self
                .run
                .len()
                .checked_add(remaining)
                .filter(|count| *count <= self.source_rows)
                .ok_or_else(|| failed("selection exceeds its source extent"))?;
            let mut positions = LocalSelection::with_capacity(
                self.source_rows,
                capacity,
                self.admission.take(),
                context,
            )?;
            for prior in self.run.clone() {
                if prior.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                positions.push(prior)?;
            }
            positions.push(row)?;
            self.positions = Some(positions);
        }
        self.next = row + 1;
        Ok(())
    }

    pub(super) fn finish(self) -> LocalSelection {
        self.positions
            .unwrap_or_else(|| LocalSelection::run(self.source_rows, self.run))
    }
}

impl LocalSelection {
    #[cfg(all(test, feature = "vortex-write"))]
    fn new(source_rows: usize, context: &NativeExecutionContext<'_>) -> Result<Self> {
        Self::with_capacity(source_rows, source_rows, None, context)
    }

    fn compact(source_rows: usize) -> bool {
        index_type(source_rows) == PType::U16
    }

    fn hold(
        source_rows: usize,
        count: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<MemoryLease> {
        if Self::compact(source_rows) {
            ReservedVec::<u16>::hold_initial(context.memory(), count)
        } else {
            ReservedVec::<usize>::hold_initial(context.memory(), count)
        }
    }

    fn with_capacity(
        source_rows: usize,
        selected_rows: usize,
        admission: Option<MemoryLease>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let admission = match admission {
            Some(held) => held,
            None => Self::hold(source_rows, selected_rows, context)?,
        };
        // Ordinal width depends on the original extent, never on density.
        let rows = if Self::compact(source_rows) {
            let rows = ReservedVec::from_initial(admission, selected_rows)?;
            #[cfg(all(test, feature = "vortex-write"))]
            if source_rows != 0 {
                super::selection_observation::owner(source_rows);
            }
            Indices::Compact(rows)
        } else {
            Indices::Wide(ReservedVec::from_initial(admission, selected_rows)?)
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

    pub(super) fn run(source_rows: usize, range: Range<usize>) -> Self {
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

    /// Consume no more than the current output batch. The index can remain
    /// on a hot key for the next batch or stop after a semi/anti decision.
    pub(super) fn from_increasing(
        source_rows: usize,
        limit: usize,
        context: &NativeExecutionContext<'_>,
        mut next: impl FnMut() -> Result<Option<usize>>,
    ) -> Result<Self> {
        let positions = std::iter::from_fn(|| next().transpose()).map(|row| row.map(Some));
        Self::collect_ordered(source_rows, limit.min(source_rows), context, positions)
    }

    fn from_ordered(
        source_rows: usize,
        candidates: usize,
        context: &NativeExecutionContext<'_>,
        position: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Self> {
        Self::collect_ordered(
            source_rows,
            candidates,
            context,
            (0..candidates).map(position),
        )
    }

    /// A single run needs only its endpoints. The first gap establishes
    /// an upper bound from the kept prefix and the unvisited candidates.
    fn collect_ordered(
        source_rows: usize,
        candidates: usize,
        context: &NativeExecutionContext<'_>,
        mut positions: impl Iterator<Item = Result<Option<usize>>>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        if candidates > source_rows {
            return Err(failed("selection exceeds its source extent"));
        }
        let mut selected = OrderedSelection::new(source_rows);
        for index in 0..candidates {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(position) = positions.next() else {
                break;
            };
            if let Some(row) = position? {
                selected.append(row, candidates - index, context)?;
            }
        }
        context.check_cancelled()?;
        Ok(selected.finish())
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

    /// Selection owns any gapped index. Consumers can borrow its exact
    /// width and source order without first widening it into another vector.
    pub(super) fn rows(&self) -> Rows<'_> {
        match &self.rows {
            AllOr::None => Rows::all(0),
            AllOr::All => Rows::all(self.source_rows),
            AllOr::Some(Indices::Run(range)) => Rows::Range {
                first: range.start,
                len: range.len(),
            },
            AllOr::Some(Indices::Compact(rows)) => Rows::Compact(&rows.values),
            AllOr::Some(Indices::Wide(rows)) => Rows::Positions(&rows.values),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.rows().len()
    }
    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub(super) fn get(&self, position: usize) -> Option<usize> {
        self.rows().get(position)
    }
    pub(super) fn iter(&self) -> impl ExactSizeIterator<Item = usize> + '_ {
        self.rows().iter()
    }

    pub(super) fn run_bounds(&self) -> Option<Range<usize>> {
        match self.rows() {
            Rows::Range { first, len } => Some(first..first + len),
            Rows::Compact(_) | Rows::Positions(_) | Rows::Reversed { .. } => None,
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
        view_rows(array, self.rows().slice(range), context)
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

/// Borrow a proven run or apply one batch-local selection at its original
/// coordinate width. Every consumer still owns its result copy.
pub(super) fn view_rows(
    array: &ArrayRef,
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    Take::bind(array.len(), rows, context)?.apply(array, context)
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
