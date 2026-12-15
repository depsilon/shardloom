//! Positional access to the same native keys in resident or stored partitions.

use super::{Aggregate, Bound, Function, Offset, Spec};
use crate::{
    local_primitives::native_capacity::ReservedVec,
    local_primitives::{
        native_relational_batch::{Batch, Table, failed},
        native_relational_keys::Cell,
        native_relational_order::Rows,
    },
    relational_query::{
        VortexRelationalFrameExclusion as Exclusion, VortexRelationalFrameUnit as Unit,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::cmp::Ordering;

pub(in super::super) trait Input {
    // A stored row must stay borrowed only until the next block lookup.
    fn batch_at(
        &mut self,
        position: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(&Batch, usize)>;

    fn key_is_null(
        &mut self,
        position: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let (batch, row) = self.batch_at(position, context)?;
        batch.key_is_null(row, key)
    }

    fn validate_non_null(
        &mut self,
        position: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let (batch, row) = self.batch_at(position, context)?;
        batch.key(key)?.validate_non_null_at(row)
    }

    fn raw_cell(
        &mut self,
        position: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Cell> {
        let (batch, row) = self.batch_at(position, context)?;
        batch.raw_cell(row, key)
    }

    fn hash_key(
        &mut self,
        position: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        let (batch, row) = self.batch_at(position, context)?;
        batch.hash_key(row, key)
    }

    fn compare_key(
        &mut self,
        left: usize,
        right: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Ordering>;
}

/// Keep only the live observations of a short moving frame. The input owns
/// its immutable rows until this traversal ends. The original physical value
/// (including NULL, the exact decimal coefficient or float bits) leaves the
/// accumulator in exactly the same order it entered.
struct Observations {
    key: usize,
    slots: ReservedVec<(usize, Cell)>,
}

impl Observations {
    fn for_frame(
        spec: &Spec,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let (
            Function::Aggregate(Aggregate::Sum | Aggregate::Avg),
            Some(key),
            Unit::Rows,
            Bound::Preceding(Offset::Count(distance)),
            Bound::CurrentRow,
            Exclusion::NoOthers,
        ) = (
            spec.function,
            spec.key,
            spec.frame.unit,
            &spec.frame.start,
            &spec.frame.end,
            spec.frame.exclusion,
        )
        else {
            return Ok(None);
        };
        // One page of optional state at most. A frame covering the whole
        // partition never removes an observation and has nothing to reuse.
        let width = distance.saturating_add(1);
        if width >= rows || width > 4096 / size_of::<(usize, Cell)>() {
            return Ok(None);
        }
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), width)? else {
            return Ok(None);
        };
        slots.values.resize(width, (usize::MAX, Cell::Null));
        Ok(Some(Self { key, slots }))
    }
}

pub(in super::super) struct Resident<'a> {
    table: &'a Table,
    rows: Rows<'a>,
    observations: Option<Observations>,
}

impl<'a> Resident<'a> {
    pub(in super::super) fn new(rows: Rows<'a>, table: &'a Table) -> Self {
        Self {
            rows,
            table,
            observations: None,
        }
    }

    pub(in super::super) fn for_frame(
        rows: Rows<'a>,
        table: &'a Table,
        spec: &Spec,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Ok(Self {
            rows,
            table,
            observations: Observations::for_frame(spec, rows.len(), context)?,
        })
    }

    fn row(&self, position: usize) -> Result<usize> {
        self.rows
            .get(position)
            .ok_or_else(|| failed("window position exceeds its partition"))
    }
}

impl Input for Resident<'_> {
    fn raw_cell(
        &mut self,
        position: usize,
        key: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Cell> {
        let slot = if let Some(history) = &self.observations
            && history.key == key
        {
            // State removes departures before admitting arrivals. An empty
            // slot or a later occupant must never alias a requested position.
            let index = position % history.slots.values.len();
            let (stored, value) = &history.slots.values[index];
            if *stored == position && position < self.rows.len() {
                return Ok(value.clone());
            }
            Some(index)
        } else {
            None
        };
        let (batch, row) = self.batch_at(position, context)?;
        let cell = batch.raw_cell(row, key)?;
        if let (Some(index), Some(history)) = (slot, &mut self.observations) {
            history.slots.values[index] = (position, cell.clone());
        }
        Ok(cell)
    }
    fn batch_at(
        &mut self,
        position: usize,
        _context: &NativeExecutionContext<'_>,
    ) -> Result<(&Batch, usize)> {
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.window_frame_row_borrows += 1;
        });
        self.table.locate_batch(self.row(position)?)
    }

    fn compare_key(
        &mut self,
        left: usize,
        right: usize,
        key: usize,
        _context: &NativeExecutionContext<'_>,
    ) -> Result<Ordering> {
        self.table
            .compare_key(self.row(left)?, self.row(right)?, key)
    }
}
