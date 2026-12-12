//! Preserve native mask identity. Only mixed selections and gathers need ordinals.

use super::{
    ArrayRef, DType, NativeExecutionContext, ReservedVec, Result, failed, project_selected_batch,
    select_batch, vortex_error,
};
use crate::local_primitives::result_batch;
use vortex::array::{
    dtype::{Nullability, PType},
    memory::HostMemorySessionExt as _,
};
use vortex::mask::{AllOr, Mask};

enum Indices {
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
    pub(super) fn new(source_rows: usize, context: &NativeExecutionContext<'_>) -> Result<Self> {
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
                Indices::Compact(v) => v.values.capacity() * std::mem::size_of::<u16>(),
                Indices::Wide(v) => v.values.capacity() * std::mem::size_of::<usize>(),
            } as u64;
        });
        Ok(Self {
            rows: AllOr::Some(rows),
            source_rows,
        })
    }

    pub(super) fn from_mask(mask: &Mask, context: &NativeExecutionContext<'_>) -> Result<Self> {
        context.check_cancelled()?;
        let source_rows = mask.len();
        let rows = match mask.bit_buffer() {
            AllOr::All => AllOr::All,
            AllOr::None => AllOr::None,
            AllOr::Some(bits) => {
                let mut selection = Self::with_capacity(source_rows, mask.true_count(), context)?;
                for (index, row) in bits.set_indices().enumerate() {
                    if index.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    selection.push(row)?;
                }
                context.check_cancelled()?;
                return Ok(selection);
            }
        };
        Ok(Self { rows, source_rows })
    }

    /// Residual predicates must run exactly once in source order. Until
    /// the first change of truth value, the prefix needs no storage.
    pub(super) fn from_predicate(
        source_rows: usize,
        context: &NativeExecutionContext<'_>,
        mut keep: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let mut mixed = None;
        let mut prefix = None;
        for row in 0..source_rows {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let selected = keep(row)?;
            let first = *prefix.get_or_insert(selected);
            if mixed.is_none() && first != selected {
                let mut positions = Self::new(source_rows, context)?;
                if first {
                    for prior in 0..row {
                        if prior.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        positions.push(prior)?;
                    }
                }
                mixed = Some(positions);
            }
            if selected && let Some(positions) = mixed.as_mut() {
                positions.push(row)?;
            }
        }
        context.check_cancelled()?;
        Ok(mixed.unwrap_or(Self {
            rows: if prefix == Some(true) {
                AllOr::All
            } else {
                AllOr::None
            },
            source_rows,
        }))
    }

    pub(super) fn push(&mut self, row: usize) -> Result<()> {
        if row >= self.source_rows {
            return Err(failed("selection ordinal exceeds its local source extent"));
        }
        match &mut self.rows {
            AllOr::Some(Indices::Compact(rows)) => {
                rows.push(u16::try_from(row).map_err(vortex_error)?)
            }
            AllOr::Some(Indices::Wide(rows)) => rows.push(row),
            AllOr::All | AllOr::None => Err(failed("cannot append to a complete mask selection")),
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
        match &self.rows {
            AllOr::None => {}
            AllOr::All => {
                for start in (0..self.source_rows).step_by(batch_rows) {
                    context.check_cancelled()?;
                    let end = start.saturating_add(batch_rows).min(self.source_rows);
                    let selected = if start == 0 && end == self.source_rows {
                        array.clone()
                    } else {
                        array.slice(start..end).map_err(vortex_error)?
                    };
                    consume(project_selected_batch(&selected, fields, context)?)?;
                }
            }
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
