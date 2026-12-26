//! A retained join build can prepare independent ranges without making
//! independent indexes. Workers own checked batches and a key-order proof.
//! Only the coordinator assigns global positions and seals the join.

use super::{
    ArrayRef, Batch, Coverage, DType, Join, NativeExecutionContext, Result, Sequence, Table, failed,
};
use std::ops::Range;
use vortex::array::dtype::PType;

pub(in crate::local_primitives) struct BuildRange {
    records: Table,
    order: Option<Sequence>,
}

impl BuildRange {
    pub(in crate::local_primitives) fn new(context: &NativeExecutionContext<'_>) -> Result<Self> {
        Ok(Self {
            records: Table::new(context.memory())?,
            order: Some(Sequence::default()),
        })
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
        context: &NativeExecutionContext<'_>,
    ) -> Result<(u64, u64)> {
        context.check_cancelled()?;
        let BuildRange { records, order } = range;
        let batches = records.batches().len();
        let rows = records.rows();
        let positions = self.build_positions(rows)?;
        self.right.append_owned(records, None, context)?;
        self.index_retained(positions, context, |sequence, _| {
            Ok(order.is_some_and(|proof| sequence.append_rows(&proof)))
        })?;
        Ok((batches as u64, rows as u64))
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
