//! A grouped COUNT already has one checked weight for each mapped
//! ordinal. Both reduced input and range-local state can lend these
//! weights to the existing accumulator without building a generic State.

use super::{Aggregate, Function, NativeExecutionContext, Result, failed, update_count};

#[derive(Clone, Copy)]
pub(super) enum Origin {
    Input,
    Merge,
}

impl Aggregate<'_> {
    /// The same binding owns both sides. A partial has already applied
    /// its filter and validity. In particular, a group with weight zero
    /// still occupies an ordinal and must survive the merge.
    pub(super) fn merge_count_range(
        &mut self,
        other: &Self,
        first: usize,
        mapped: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let end = first
            .checked_add(mapped.len())
            .ok_or_else(|| failed("COUNT range overflow"))?;
        if let Some(table) = &other.compact {
            let weights = table.count_weights(first..end)?;
            self.add_count_weights(mapped, weights, Origin::Merge, context)
        } else {
            let source = other
                .states
                .values
                .get(first..end)
                .ok_or_else(|| failed("COUNT range exceeds source groups"))?;
            self.add_count_weights(
                mapped,
                source.iter().map(|state| state.count),
                Origin::Merge,
                context,
            )
        }
    }

    pub(super) fn add_count_weights(
        &mut self,
        mapped: &[usize],
        weights: impl ExactSizeIterator<Item = u64>,
        origin: Origin,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !matches!(&self.spec.measures[..], [m] if m.function == Function::Count)
            || weights.len() != mapped.len()
        {
            return Err(failed("weighted COUNT requires one count per mapped group"));
        }
        if let Some(table) = &mut self.compact {
            let counts = table.single_counts_mut()?;
            apply(
                mapped,
                weights,
                counts.len(),
                origin,
                context,
                |group, weight| update_count(&mut counts[group], weight),
            )
        } else {
            let states = &mut self.states.values;
            apply(
                mapped,
                weights,
                states.len(),
                origin,
                context,
                |group, weight| update_count(&mut states[group].count, weight),
            )
        }
    }
}

fn apply(
    mapped: &[usize],
    weights: impl ExactSizeIterator<Item = u64>,
    groups: usize,
    origin: Origin,
    context: &NativeExecutionContext<'_>,
    mut update: impl FnMut(usize, u64) -> Result<()>,
) -> Result<()> {
    // A merged weight has already contributed to the original input count.
    #[cfg(not(all(test, debug_assertions)))]
    let _ = origin;
    for (row, (&group, weight)) in mapped.iter().zip(weights).enumerate() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        if group >= groups {
            return Err(failed("weighted COUNT group exceeds retained state"));
        }
        update(group, weight)?;
        #[cfg(all(test, debug_assertions))]
        {
            use crate::local_primitives::native_relational_observation as work;
            match origin {
                Origin::Input => work::record_count_update(weight),
                Origin::Merge => work::record(|counts| counts.aggregate_merged_count_weights += 1),
            }
        }
    }
    Ok(())
}
