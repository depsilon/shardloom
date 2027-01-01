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
use vortex::array::optimizer::ArrayOptimizer as _;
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
    U16(ReservedVec<u16>),
    U32(ReservedVec<u32>),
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
    /// Explicit positions can repeat in arbitrary order. The complete source
    /// extent bounds both the coordinate width and the initial capacity.
    pub(super) fn new(source_rows: usize, context: &NativeExecutionContext<'_>) -> Result<Self> {
        Self::with_capacity(source_rows, source_rows, None, context)
    }

    /// Position width is determined by the owner, capacity by the number of
    /// references. An explicit gather can repeat the same source row.
    pub(super) fn initial_bytes(source_rows: usize, count: usize) -> Result<u64> {
        use super::native_capacity::bytes;
        match index_type(source_rows) {
            PType::U16 => bytes::<u16>(ReservedVec::<u16>::initial_capacity(count)?),
            PType::U32 => bytes::<u32>(ReservedVec::<u32>::initial_capacity(count)?),
            _ => bytes::<usize>(ReservedVec::<usize>::initial_capacity(count)?),
        }
    }

    pub(super) fn try_gather(
        source_rows: usize,
        count: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let bytes = Self::initial_bytes(source_rows, count)?;
        let Some(lease) = context.memory().try_reserve(bytes)? else {
            return Ok(None);
        };
        Self::with_capacity(source_rows, count, Some(lease), context).map(Some)
    }

    fn hold(
        source_rows: usize,
        count: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<MemoryLease> {
        context
            .memory()
            .reserve(Self::initial_bytes(source_rows, count)?)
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
        let rows = match index_type(source_rows) {
            PType::U16 => {
                let rows = ReservedVec::from_initial(admission, selected_rows)?;
                #[cfg(all(test, feature = "vortex-write"))]
                if source_rows != 0 {
                    super::selection_observation::owner(source_rows);
                }
                Indices::U16(rows)
            }
            PType::U32 => Indices::U32(ReservedVec::from_initial(admission, selected_rows)?),
            _ => Indices::Wide(ReservedVec::from_initial(admission, selected_rows)?),
        };
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.local_selection_capacity_bytes += match &rows {
                Indices::Run(_) => 0,
                Indices::U16(v) => v.values.capacity() * std::mem::size_of::<u16>(),
                Indices::U32(v) => v.values.capacity() * std::mem::size_of::<u32>(),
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

    pub(super) fn push(&mut self, row: usize) -> Result<()> {
        if row >= self.source_rows {
            return Err(failed("selection ordinal exceeds its local source extent"));
        }
        match &mut self.rows {
            AllOr::Some(Indices::U16(rows)) => rows.push(u16::try_from(row).map_err(vortex_error)?),
            AllOr::Some(Indices::U32(rows)) => rows.push(u32::try_from(row).map_err(vortex_error)?),
            AllOr::Some(Indices::Wide(rows)) => rows.push(row),
            AllOr::All | AllOr::None | AllOr::Some(Indices::Run(_)) => {
                Err(failed("cannot append to a selection extent"))
            }
        }
    }

    /// Reuse an explicit coordinate slot at its original admitted width.
    /// A contiguous run has no owned slots and must remain immutable.
    pub(super) fn replace_position(&mut self, position: usize, row: usize) -> Result<()> {
        if row >= self.source_rows || position >= self.len() {
            return Err(failed(
                "selection replacement exceeds its local source extent",
            ));
        }
        match &mut self.rows {
            AllOr::Some(Indices::U16(rows)) => {
                rows.values[position] = u16::try_from(row).map_err(vortex_error)?;
            }
            AllOr::Some(Indices::U32(rows)) => {
                rows.values[position] = u32::try_from(row).map_err(vortex_error)?;
            }
            AllOr::Some(Indices::Wide(rows)) => rows.values[position] = row,
            AllOr::All | AllOr::None | AllOr::Some(Indices::Run(_)) => {
                return Err(failed("cannot replace a position in a selection extent"));
            }
        }
        Ok(())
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
            AllOr::Some(Indices::U16(rows)) => Rows::U16(&rows.values),
            AllOr::Some(Indices::U32(rows)) => Rows::U32(&rows.values),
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
            Rows::U16(_) | Rows::U32(_) | Rows::Positions(_) | Rows::Reversed { .. } => None,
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
        view_rows(array, self.rows(), context)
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
            let rows = self.rows().slice(start..end);
            consume(project_selected_batch(array, fields, rows, context)?)?;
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

pub(super) fn selected_range(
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
    let slice = input.slice(range).map_err(vortex_error)?;
    if input.dtype().is_int() || input.is::<vortex::array::arrays::Constant>() {
        narrow_slices(slice, context)
    } else {
        Ok(slice)
    }
}

/// Bind projections to the same admitted session as their input. The owner
/// check is shared by aliases and fields of one record and needed only when
/// the provider could push a deferred expression into physical children.
pub(super) struct FieldProjection<'a> {
    input: &'a ArrayRef,
    session: &'a vortex::session::VortexSession,
    can_rewrite: Option<bool>,
}

impl<'a> FieldProjection<'a> {
    pub(super) fn new(input: &'a ArrayRef, session: &'a vortex::session::VortexSession) -> Self {
        Self {
            input,
            session,
            can_rewrite: None,
        }
    }

    pub(super) fn field(&mut self, column: &str) -> Result<ArrayRef> {
        let field = super::logical_field_from_native_array(self.input, column)?;
        if field.is::<vortex::array::arrays::ScalarFn>()
            && *self.can_rewrite.get_or_insert_with(|| {
                // Chunked inputs can be wide and shallow. Bound both stack
                // depth and total metadata work, including repeated children.
                can_rewrite_view(self.input, 65_536)
            })
        {
            field.optimize_ctx(self.session).map_err(vortex_error)
        } else {
            Ok(field)
        }
    }
}

/// A structural optimizer can replace a parent with one of its children.
/// Require a bounded proof that it cannot discard a retained owner.
fn can_rewrite_view(array: &ArrayRef, mut nodes: usize) -> bool {
    fn can_rewrite(node: &ArrayRef, remaining: &mut usize, depth: u8) -> bool {
        if depth == 0 || *remaining == 0 || node.has_retained_owner() {
            return false;
        }
        *remaining -= 1;
        node.slots()
            .iter()
            .flatten()
            .all(|child| can_rewrite(child, remaining, depth - 1))
    }

    can_rewrite(array, &mut nodes, 32)
}

/// A retained record can have a single range over the record or a range on
/// each projected child. Resolve those views once before repeated gathers.
/// Limit the ownership proof to small trees and leave larger or transferred
/// owners intact. Provider reduction is metadata-only.
pub(super) fn narrow_slices(
    array: ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    use vortex::array::arrays::{Slice, Struct};

    let sliced = array.is::<Slice>()
        || (array.is::<Struct>() && array.slots().iter().flatten().any(ArrayRef::is::<Slice>));
    if sliced && can_rewrite_view(&array, 32) {
        context.check_cancelled()?;
        array
            .optimize_ctx(context.native_session())
            .map_err(vortex_error)
    } else {
        Ok(array)
    }
}

/// Bind the coordinates once. Resolve the logical child before gathering:
/// gathering the record first can bury a projected field under a dictionary
/// of lazy records and hide its storage from a downstream operator.
pub(super) fn project_selected_batch(
    input: &ArrayRef,
    fields: &[(String, DType)],
    rows: Rows<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let take = Take::bind(input.len(), rows, context)?;
    let mut columns = ReservedVec::new(context.memory())?;
    columns.reserve(fields.len())?;
    let mut projection = FieldProjection::new(input, context.native_session());
    for (name, _) in fields {
        let field = projection.field(name)?;
        columns.values.push(take.apply(&field, context)?);
    }
    let (columns, _ownership) = columns.into_parts();
    StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        take.len(),
        Validity::NonNullable,
    )
    .map_err(vortex_error)
    .map(vortex::array::IntoArray::into_array)
}

#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_relational_compact_index_tests.rs"]
mod tests;
