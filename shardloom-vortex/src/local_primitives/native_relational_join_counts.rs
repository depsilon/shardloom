//! A grouped COUNT may observe only the multiplicity of a left equijoin.
//! Keep that weight at the same exact signed-key ordinal as other summaries.
//! Never construct rows or infer a count from a filter or a hash hit.

use super::super::native_relational_aggregate::Aggregate;
use super::{
    ArrayRef, Batch, DType, Join, NativeExecutionContext, ReservedVec, Result, RowIndex, Spec,
    Summary, failed, logical_field_from_native_array,
    witnesses::{Witnesses, signed_values},
};
use shardloom_core::native_join_work::NativeJoinAggregateWork;
use vortex::array::{IntoArray as _, arrays::StructArray, dtype::FieldNames, validity::Validity};

#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum CountTarget {
    All,
    ProbeKey,
    Build,
}

pub(super) struct Counts {
    pub(super) keys: Witnesses<u64>,
    rows: u64,
    target: CountTarget,
}

impl Counts {
    pub(super) fn build(
        &mut self,
        spec: &Spec,
        index: &mut RowIndex,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        // The total is an upper bound on every single entry, including a
        // hot key spanning an arbitrary number of producer batches.
        self.rows = self
            .rows
            .checked_add(array.len() as u64)
            .ok_or_else(|| failed("join build cardinality overflow"))?;
        let before = self.keys.len();
        self.keys
            .build(&spec.right_keys, index, array, 1, |a, b| *a += b, context)?;
        Ok((self.keys.len() - before) as u64)
    }

    fn weight(&self, key: Option<i64>, matches: u64) -> u64 {
        match self.target {
            CountTarget::Build => matches,
            CountTarget::ProbeKey if key.is_none() => 0,
            _ => matches.max(1),
        }
    }
}

impl Join<'_> {
    /// Called once at binding, before a producer can publish a batch. A
    /// compact build is exclusively owned by its grouped count consumer.
    pub(in crate::local_primitives) fn bind_counts(
        &mut self,
        target: CountTarget,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.build_finished
            || self.summary.is_some()
            || self.right.rows() != 0
            || self.spec.kind != super::Kind::Left
            || self.spec.asof.is_some()
            || self.spec.condition.is_some()
            || self.spec.left_keys.len() != 1
            || self.spec.right_keys.len() != 1
        {
            return Err(failed("grouped COUNT requires a fresh left equijoin"));
        }
        self.index = RowIndex::for_set(context.memory())?;
        self.sequence = None;
        self.summary = Some(Summary::Counts(Counts {
            keys: Witnesses::new(context.memory())?,
            rows: 0,
            target,
        }));
        Ok(())
    }

    pub(super) fn counts(&self) -> Option<&Counts> {
        match &self.summary {
            Some(Summary::Counts(counts)) => Some(counts),
            _ => None,
        }
    }

    pub(in crate::local_primitives) fn count_bound(&self) -> Option<u64> {
        self.counts().map(|counts| counts.rows.max(1))
    }

    #[allow(clippy::too_many_arguments)]
    pub(in crate::local_primitives) fn consume_counts(
        &self,
        array: &ArrayRef,
        key: &str,
        aggregate: &mut Aggregate<'_>,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<()> {
        let Some(counts) = self.counts() else {
            return Err(failed("grouped COUNT requires a summarized build"));
        };
        if !self.build_finished || batch_rows == 0 {
            return Err(failed(
                "grouped COUNT requires a sealed build and positive batch rows",
            ));
        }
        let source = logical_field_from_native_array(array, key)?;
        let name = aggregate.count_key_name(source.dtype())?;
        let _metadata = crate::native_payload_schema::reserve_names(context.memory(), 1, |_| name)?;
        let names = [name].into_iter().collect::<FieldNames>();
        let mut weights =
            ReservedVec::with_capacity(context.memory(), array.len().min(batch_rows))?;
        work.merge(NativeJoinAggregateWork {
            source_batches_direct: 1,
            ..Default::default()
        })?;
        for start in (0..array.len()).step_by(batch_rows) {
            context.check_cancelled()?;
            let end = start.saturating_add(batch_rows).min(array.len());
            let values = source.slice(start..end).map_err(super::vortex_error)?;
            let keys = StructArray::try_new(
                names.clone(),
                vec![values],
                end - start,
                Validity::NonNullable,
            )
            .map_err(super::vortex_error)?
            .into_array();
            let batch =
                Batch::with_names(keys, [aggregate.count_key_name(source.dtype())?], context)?;
            let key = signed_values(batch.key(0)?);
            let mut rows = 0_u64;
            weights.values.clear();
            for row in 0..end - start {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let value = key(row)?;
                let matches = match value {
                    None => 0,
                    Some(k) => counts
                        .keys
                        .lookup(&self.index, k, context)?
                        .map_or(0, |i| *counts.keys.value(i)),
                };
                rows = rows
                    .checked_add(matches.max(1))
                    .ok_or_else(|| failed("direct join row count overflow"))?;
                weights.values.push(counts.weight(value, matches));
            }
            let cells = rows
                .checked_mul(self.spec.columns.len() as u64)
                .ok_or_else(|| failed("direct join validation count overflow"))?;
            work.merge(NativeJoinAggregateWork {
                match_batches: 1,
                match_rows: rows,
                validated_cells: cells,
                aggregate_rows: rows,
                ..Default::default()
            })?;
            aggregate.consume_join_counts(&batch, &weights.values, dtype, context, batch_rows)?;
        }
        context.check_cancelled()
    }
}
