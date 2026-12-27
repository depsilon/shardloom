//! A grouped COUNT may observe only the multiplicity of a left equijoin.
//! Keep that weight at the same exact signed-key ordinal as other summaries.
//! Never construct rows or infer a count from a filter or a hash hit.

use super::super::native_relational_aggregate::Aggregate;
use super::{
    ArrayRef, Batch, DType, Join, LiveMemoryPool, NativeExecutionContext, ReservedVec, Result,
    RowIndex, Spec, Summary, failed, logical_field_from_native_array,
    witnesses::{Witnesses, signed_values},
};
use crate::{
    local_primitives::prepared_relational::ranges, resident_session::ResidentVortexSession,
};
use shardloom_core::native_join_work::NativeJoinAggregateWork;
use std::sync::Arc;
use vortex::array::{IntoArray as _, arrays::StructArray, dtype::FieldNames, validity::Validity};

#[derive(Clone, Copy, PartialEq, Eq)]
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

impl Spec {
    pub(in crate::local_primitives) fn admits_count_condition(&self) -> bool {
        self.condition.as_ref().is_none_or(|c| c.can_batch_build())
    }
}

impl Counts {
    pub(super) fn new(target: CountTarget, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            keys: Witnesses::new(memory)?,
            rows: 0,
            target,
        })
    }

    pub(super) fn build(
        &mut self,
        spec: &Spec,
        index: &mut RowIndex,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        let batch = Batch::new(array, &spec.right_keys, context)?;
        self.add(index, &batch, 0..batch.array.len(), context)
    }

    fn add(
        &mut self,
        index: &mut RowIndex,
        batch: &Batch,
        rows: impl ExactSizeIterator<Item = usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        // The total is an upper bound on every single entry, including a
        // hot key spanning an arbitrary number of producer batches.
        self.rows = self
            .rows
            .checked_add(rows.len() as u64)
            .ok_or_else(|| failed("join build cardinality overflow"))?;
        let before = self.keys.len();
        self.keys
            .build_rows(index, batch, rows, 1, |a, b| *a += b, context)?;
        Ok((self.keys.len() - before) as u64)
    }

    pub(super) fn target(&self) -> CountTarget {
        self.target
    }

    pub(super) fn append(
        &mut self,
        index: &mut RowIndex,
        other: Self,
        other_index: RowIndex,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        // The first directory travels with its own positions. Even an
        // all-NULL range contributes to the checked row count.
        if self.rows == 0 {
            *self = other;
            *index = other_index;
            return Ok(());
        }
        drop(other_index);
        // Every key's sum is bounded by the checked total, including
        // rows with NULL keys that never enter the directory.
        self.rows = self
            .rows
            .checked_add(other.rows)
            .ok_or_else(|| failed("join build cardinality overflow"))?;
        self.keys.merge(index, &other.keys, |a, b| *a += b, context)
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
    /// A conditional count must first prove that observing the entire
    /// condition field cannot surface a failure on an unmatched row.
    pub(in crate::local_primitives) fn bind_counts(
        &mut self,
        target: CountTarget,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<CountTarget>> {
        if self.build_finished
            || self.summary.is_some()
            || self.right.rows() != 0
            || self.spec.kind != super::Kind::Left
            || self.spec.asof.is_some()
            || !self.spec.admits_count_condition()
            || self.spec.left_keys.len() != 1
            || self.spec.right_keys.len() != 1
        {
            return Err(failed("grouped COUNT requires a fresh left equijoin"));
        }
        self.sequence = None;
        if self.spec.condition.is_some() {
            return Ok(Some(target));
        }
        self.index = RowIndex::for_set(context.memory())?;
        let counts = Counts::new(target, context.memory())?;
        self.summary = Some(Summary::Counts(counts));
        Ok(None)
    }

    /// All original records stay owned by this join until the proof is
    /// complete. On a failed proof build the ordinary position index over
    /// those records. Only matched rows then observe ON in probe order.
    pub(in crate::local_primitives) fn resolve_count_condition(
        &mut self,
        target: CountTarget,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<u64> {
        let condition = self
            .spec
            .condition
            .as_ref()
            .filter(|c| c.can_batch_build())
            .ok_or_else(|| failed("grouped COUNT requires a build-only condition"))?;
        if self.build_finished || self.summary.is_some() || batch_rows == 0 {
            return Err(failed("conditional COUNT requires an open position build"));
        }
        let mut counts = Counts::new(target, context.memory())?;
        let mut index = RowIndex::for_set(context.memory())?;
        let mut workers = 1;
        let valid = if let Some(grant) =
            condition.count_ranges(&self.right, session, context, batch_rows)?
        {
            workers = grant.workers as u64;
            // Keep the original keys, arrays and coordinates until the last
            // proof succeeds. No range can publish a partial index.
            let original = Arc::new(std::mem::replace(
                &mut self.right,
                super::Table::new(context.memory())?,
            ));
            let table = Arc::clone(&original);
            let condition = Arc::clone(condition);
            let mut complete = true;
            grant.run::<(), _, _>(
                session,
                context,
                move |range, worker, _| {
                    let batches = table.batches().skip(range.start).take(range.len());
                    let mut local = Counts::new(target, worker.memory())?;
                    let mut positions = RowIndex::for_set(worker.memory())?;
                    Ok(condition
                        .try_count_rows(batches, &mut local, &mut positions, worker, batch_rows)?
                        .then_some((local, positions)))
                },
                None,
                |partial| {
                    if let Some((local, positions)) = partial {
                        if complete {
                            counts.append(&mut index, local, positions, context)?;
                        }
                    } else {
                        complete = false;
                    }
                    Ok(())
                },
            )?;
            if !complete {
                self.right = Arc::into_inner(original)
                    .ok_or_else(|| failed("conditional COUNT still has an active reader"))?;
            }
            complete
        } else {
            condition.try_count_rows(
                self.right.batches(),
                &mut counts,
                &mut index,
                context,
                batch_rows,
            )?
        };
        if !valid {
            drop((counts, index));
            #[cfg(all(test, debug_assertions))]
            super::super::native_relational_observation::record(|counts| {
                counts.join_retained_right_rows += self.right.rows() as u64;
            });
            self.hash_from(0, context)?;
            return Ok(workers);
        }
        self.index = index;
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|observed| {
            observed.join_retained_right_rows += counts.keys.len() as u64;
        });
        self.right = super::Table::new(context.memory())?;
        self.summary = Some(Summary::Counts(counts));
        Ok(workers)
    }
}

impl super::Condition {
    fn count_ranges(
        &self,
        table: &super::Table,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Option<ranges::Admission>> {
        let rows = table.rows() as u64;
        let units = table.batches().len();
        if units < 2 || rows < ranges::MIN_PARALLEL_ROWS || context.compute_lanes() < 2 {
            return Ok(None);
        }
        // The retained table is already charged. The total directory
        // allowance includes partials, the merged keys and growth overlap.
        let directory = super::witness_ranges::directory_bytes(rows, size_of::<u64>());
        let memory = context.memory().snapshot();
        let budget = memory
            .limit_bytes
            .saturating_sub(memory.reserved_bytes)
            .saturating_sub(directory);
        let Ok(cost) = crate::native_work_sizing::fields_cost(&self.fields, 4, context) else {
            return Ok(None);
        };
        let scratch = cost
            .fixed_bytes
            .saturating_add(cost.bytes_per_unit.saturating_mul(batch_rows as u64))
            .saturating_add(64 * 1024);
        ranges::admit_with_budget(session, rows, units, scratch, budget, 1, context)
    }

    fn try_count_rows<'a>(
        &self,
        batches: impl Iterator<Item = (usize, &'a Batch)> + Clone,
        counts: &mut Counts,
        index: &mut RowIndex,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<bool> {
        let source = &self.columns[0].1;
        let (name, dtype) = &self.fields[0];
        if !super::output::checked_batches(batches.clone(), source, dtype, context, true)? {
            return Ok(false);
        }
        let _metadata = crate::native_payload_schema::reserve_names(context.memory(), 1, |_| name)?;
        let names = [name.as_str()].into_iter().collect::<FieldNames>();
        for (_, batch) in batches {
            if batch.array.is_empty() {
                continue;
            }
            let values = logical_field_from_native_array(&batch.array, source)?;
            for start in (0..values.len()).step_by(batch_rows) {
                context.check_cancelled()?;
                let end = start.saturating_add(batch_rows).min(values.len());
                let column = values.slice(start..end).map_err(super::vortex_error)?;
                let input = StructArray::try_new(
                    names.clone(),
                    vec![column],
                    end - start,
                    Validity::NonNullable,
                )
                .map_err(super::vortex_error)?
                .into_array();
                // A dictionary kernel can observe unused domain values
                // beyond the checked row selection. A failed expression
                // cannot commit a partial summary or a speculative error.
                let Ok(selected) = self.expression.filter_rows(&input, context) else {
                    context.check_cancelled()?;
                    return Ok(false);
                };
                counts.add(
                    index,
                    batch,
                    selected.iter().map(|row| row + start),
                    context,
                )?;
                #[cfg(all(test, debug_assertions))]
                super::super::native_relational_observation::record(|counts| {
                    counts.join_condition_batches += 1;
                    counts.join_condition_rows += input.len() as u64;
                });
            }
        }
        Ok(true)
    }
}

impl Join<'_> {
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
