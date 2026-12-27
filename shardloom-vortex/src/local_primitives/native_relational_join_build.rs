//! A retained join build can prepare independent ranges without making
//! independent indexes. Workers own checked batches and either the key
//! order proof or a bounded list of positions grouped by integer key.
//! Only the coordinator assigns global positions and seals the join.

use super::super::native_relational_index::{PositionParts, Positions};
use super::{
    ArrayRef, Batch, Coverage, DType, Join, NativeExecutionContext, Result, Sequence, Table, failed,
};
use std::ops::Range;
use vortex::array::dtype::PType;

pub(in crate::local_primitives) struct BuildRange {
    records: Table,
    order: Option<Sequence>,
    positions: Option<Positions>,
}

impl BuildRange {
    pub(in crate::local_primitives) fn new(context: &NativeExecutionContext<'_>) -> Result<Self> {
        Ok(Self {
            records: Table::new(context.memory())?,
            order: Some(Sequence::default()),
            positions: None,
        })
    }

    pub(in crate::local_primitives) fn complete(
        mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if self.order.is_none() {
            self.positions = Positions::prepare(&self.records, context)?;
        }
        Ok(self)
    }

    pub(in crate::local_primitives) fn push(
        &mut self,
        array: ArrayRef,
        keys: &[String],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let batch = Batch::new(array, keys, context)?;
        let start = self.records.rows();
        let end = start
            .checked_add(batch.array.len())
            .ok_or_else(|| failed("join build cardinality overflow"))?;
        if let Some(sequence) = &mut self.order
            && !sequence.extend(&batch, start, end, context)?
        {
            self.order = None;
        }
        self.records.push(batch)?;
        Ok(())
    }
}

impl Join<'_> {
    pub(in crate::local_primitives) fn range_keys(
        &self,
        fields: &[(String, DType)],
    ) -> Option<&[String]> {
        if self.build_finished || self.summary.is_some() || self.sequence.is_none() {
            return None;
        }
        let [key] = self.spec.right_keys.as_slice() else {
            return None;
        };
        fields
            .iter()
            .any(|(name, dtype)| name == key && matches!(dtype, DType::Primitive(PType::I64, _)))
            .then_some(&self.spec.right_keys)
    }

    /// Return the number of records and rows transferred for the reader's
    /// ownership counters. Empty ranges do not interrupt an ordered run.
    pub(in crate::local_primitives) fn merge_build_range(
        &mut self,
        range: BuildRange,
        parts: &mut PositionParts,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(u64, u64)> {
        context.check_cancelled()?;
        let BuildRange {
            records,
            order,
            positions,
        } = range;
        let batches = records.batches().len();
        let rows = records.rows();
        let extent = self.build_positions(rows)?;
        self.right.append_owned(records, None, context)?;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_retained_right_rows += rows as u64;
        });
        if rows != 0 {
            if let Some(sequence) = &mut self.sequence
                && !order.is_some_and(|proof| sequence.append_rows(&proof))
            {
                self.sequence = None;
            }
            parts.append(extent.start, positions)?;
        }
        Ok((batches as u64, rows as u64))
    }

    /// Never publish a prefix. A mixed, sparse or unproved set of ranges
    /// still owns the original records for a single exact index build.
    pub(in crate::local_primitives) fn finish_build_ranges(
        &mut self,
        parts: PositionParts,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if self.sequence.is_some() {
            return Ok(());
        }
        if let Some(keys) = parts.complete(self.right.rows(), context)? {
            self.index.seal_join(keys, context.cancellation())?;
            self.build_finished = true;
            Ok(())
        } else {
            self.hash_from(0, context)
        }
    }

    pub(super) fn build_positions(&mut self, count: usize) -> Result<Range<usize>> {
        if self.build_finished || self.summary.is_some() {
            return Err(failed("join cannot retain positions for this build"));
        }
        let start = self.right.rows();
        let end = start
            .checked_add(count)
            .ok_or_else(|| failed("join build cardinality overflow"))?;
        if let Some(Coverage::Matched(matched)) = &mut self.coverage {
            matched.grow(end)?;
        }
        Ok(start..end)
    }

    /// A reversal or NULL invalidates the whole unpublished prefix. After
    /// switching to the exact index, insert only newly retained batches.
    pub(super) fn index_retained(
        &mut self,
        rows: Range<usize>,
        context: &NativeExecutionContext<'_>,
        prove: impl FnOnce(&mut Sequence, &Table) -> Result<bool>,
    ) -> Result<()> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_retained_right_rows += rows.len() as u64;
        });
        if !self.spec.right_keys.is_empty() && !rows.is_empty() {
            let start = if let Some(prefix) = &mut self.sequence {
                if prove(prefix, &self.right)? {
                    return context.check_cancelled();
                }
                self.sequence = None;
                0
            } else {
                rows.start
            };
            self.hash_from(start, context)?;
        }
        context.check_cancelled()
    }
}
