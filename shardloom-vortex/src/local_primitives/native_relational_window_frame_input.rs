//! Positional access to the same native keys in resident or stored partitions.

use crate::{
    local_primitives::{
        native_relational_batch::{Batch, Table, failed},
        native_relational_keys::Cell,
        native_relational_order::Rows,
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

pub(in super::super) struct Resident<'a> {
    pub(in super::super) table: &'a Table,
    pub(in super::super) rows: Rows<'a>,
}

impl Resident<'_> {
    fn row(&self, position: usize) -> Result<usize> {
        self.rows
            .get(position)
            .ok_or_else(|| failed("window position exceeds its partition"))
    }
}

impl Input for Resident<'_> {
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
