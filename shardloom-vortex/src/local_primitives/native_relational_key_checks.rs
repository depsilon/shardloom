//! Value and NULL obligations for keys already bound to one immutable batch.

use super::{Batch, NativeExecutionContext, Result, failed};
use crate::relational_query::VortexRelationalOrderKey as OrderKey;

const ORDER_NULLS: &str = "ORDER BY requires explicit NULLS FIRST or NULLS LAST for null values";
const AGGREGATE_NULLS: &str =
    "aggregate ORDER BY requires explicit NULLS FIRST or NULLS LAST for null values";

/// A check is valid only while borrowing the batch it describes. Sorting
/// validates every row. Selectors observe only participating rows. A window
/// validates its ordering prefix here and applies its NULL policy later,
/// in group order. Neither the payload nor a future batch inherits this proof.
pub(in crate::local_primitives) struct KeyChecks<'a> {
    batch: &'a Batch,
    width: usize,
    order: &'a [OrderKey],
    offset: usize,
    null_error: &'static str,
    covered: bool,
}

impl Batch {
    pub(in crate::local_primitives) fn key_checks(&self, width: usize) -> KeyChecks<'_> {
        self.checks(width, &[], 0, ORDER_NULLS)
    }

    pub(in crate::local_primitives) fn sort_checks<'a>(
        &'a self,
        order: &'a [OrderKey],
    ) -> KeyChecks<'a> {
        self.checks(self.keys.values.len(), order, 0, ORDER_NULLS)
    }

    pub(in crate::local_primitives) fn aggregate_checks<'a>(
        &'a self,
        order: &'a [OrderKey],
        paired: bool,
    ) -> KeyChecks<'a> {
        self.checks(
            self.keys.values.len(),
            order,
            usize::from(paired),
            AGGREGATE_NULLS,
        )
    }

    fn checks<'a>(
        &'a self,
        width: usize,
        order: &'a [OrderKey],
        offset: usize,
        null_error: &'static str,
    ) -> KeyChecks<'a> {
        let covered = self.keys.values.get(..width).is_some_and(|keys| {
            keys.iter()
                .all(|column| column.len() == self.array.len() && column.validated_storage())
        }) && order
            .iter()
            .enumerate()
            .all(|(index, key)| key.nulls.is_some() || self.key_always_present(offset + index));
        KeyChecks {
            batch: self,
            width,
            order,
            offset,
            null_error,
            covered,
        }
    }

    pub(in crate::local_primitives) fn key_always_present(&self, key: usize) -> bool {
        self.key_column(key)
            .is_some_and(|column| column.len() == self.array.len() && column.all_present())
    }
}

impl KeyChecks<'_> {
    pub(in crate::local_primitives) fn all(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if !self.covered {
            for row in 0..self.batch.array.len() {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                self.check_row(row)?;
            }
        }
        context.check_cancelled()
    }

    pub(in crate::local_primitives) fn selected(&self, row: usize) -> Result<()> {
        if self.covered && row < self.batch.array.len() {
            return Ok(());
        }
        self.check_row(row)
    }

    fn check_row(&self, row: usize) -> Result<()> {
        // A fallible field can precede a missing NULL policy on this row or
        // follow it on another row. Keep value and policy errors interleaved.
        self.batch.validate_key_prefix(row, self.width)?;
        for (index, key) in self.order.iter().enumerate() {
            if key.nulls.is_none() && self.batch.key_is_null(row, self.offset + index)? {
                return Err(failed(self.null_error));
            }
        }
        Ok(())
    }
}
