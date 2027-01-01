//! Paged grouped state with bound measure payloads and large additive promotion.
//! Key ordinals and each measure's ordered update semantics stay intact.

use super::{
    CountValidity, Function, GroupOrdinals, Measure, NumericAggregateSum, Spec, State, Value,
    failed, numeric_reuse, update_count, update_integer_parts, update_numeric_parts,
    update_sum_parts,
};
use crate::{
    local_primitives::{
        aggregate_dense_pages::DensePages,
        native_capacity::ReservedVec,
        native_relational_keys::{Cell, KeyColumn},
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use vortex::{
    array::{ArrayRef, dtype::DType},
    mask::Mask,
};

#[cfg(test)]
#[path = "native_relational_aggregate_compact_state_tests.rs"]
mod tests;

#[path = "native_relational_aggregate_typed_state.rs"]
mod typed;

// Additive reductions without typed admission retain contiguous state until this
// charged generic payload threshold; page growth then avoids whole-state overlap.
const MIN_GENERIC_BYTES: usize = 1 << 20;

#[derive(Clone, Copy, Default)]
struct Numeric {
    count: u64,
    sum: NumericAggregateSum,
    specials: super::super::native_float_total::Specials,
}

#[derive(Clone, Copy)]
enum Slot {
    Count(usize),
    Numeric(usize),
}

pub(super) struct Table {
    typed: Option<typed::Table>,
    slots: ReservedVec<Slot>,
    count_width: usize,
    numeric_width: usize,
    counts: DensePages<u64>,
    numbers: DensePages<Numeric>,
    groups: usize,
}

/// One bound U64 column in the completed group directory. The directory
/// retains its lease while the result takes independent storage.
pub(super) struct CountColumn<'a> {
    pages: &'a DensePages<u64>,
    stride: usize,
    offset: usize,
}

impl CountColumn<'_> {
    pub(super) fn at(&self, group: usize) -> u64 {
        self.pages[group * self.stride + self.offset]
    }

    pub(super) fn copy_into(&self, first: usize, output: &mut [u64]) {
        if self.stride == 1 {
            self.pages.copy_into(first, output);
        } else {
            for (row, value) in output.iter_mut().enumerate() {
                *value = self.at(first + row);
            }
        }
    }
}

impl Table {
    #[cfg(feature = "native-plan-observation")]
    pub(super) fn reserved_bytes(&self) -> u64 {
        self.slots.reserved_bytes()
            + self.counts.reserved_bytes()
            + self.numbers.reserved_bytes()
            + self.typed.as_ref().map_or(0, typed::Table::reserved_bytes)
    }

    /// Bind one completed count slot once for the entire output batch.
    pub(super) fn count_column(&self, index: usize) -> Result<CountColumn<'_>> {
        if let Some(table) = &self.typed {
            return table.count_column(index);
        }
        let Slot::Count(offset) = self.slots.values[index] else {
            return Err(failed("aggregate count requires a count slot"));
        };
        Ok(CountColumn {
            pages: &self.counts,
            stride: self.count_width,
            offset,
        })
    }

    pub(super) fn single_counts_mut(&mut self) -> Result<&mut DensePages<u64>> {
        if let Some(table) = &mut self.typed {
            return table.single_counts_mut();
        }
        if !matches!(self.slots.values.as_slice(), [Slot::Count(0)])
            || self.count_width != 1
            || self.counts.len() != self.groups
        {
            return Err(failed("weighted COUNT storage contract changed"));
        }
        Ok(&mut self.counts)
    }

    /// Borrow the completed source range in partial insertion order.
    /// These pages remain charged to the partial throughout remapping.
    pub(super) fn count_weights(
        &self,
        groups: std::ops::Range<usize>,
    ) -> Result<impl ExactSizeIterator<Item = u64> + '_> {
        let column = self.count_column(0)?;
        if column.stride != 1 || column.offset != 0 || groups.end > column.pages.len() {
            return Err(failed("COUNT range exceeds source groups"));
        }
        Ok(groups.map(move |group| column.pages[group]))
    }

    pub(super) fn specialize_dtype(
        spec: &Spec,
        dtype: &DType,
        groups: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let Some(typed) = typed::Table::new_dtype(spec, dtype, groups, context)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            typed: Some(typed),
            slots: ReservedVec::new(context.memory())?,
            count_width: 0,
            numeric_width: 0,
            counts: DensePages::new(context.memory())?,
            numbers: DensePages::new(context.memory())?,
            groups,
        }))
    }

    pub(super) fn accepts_dtype(
        &self,
        spec: &Spec,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
    ) -> bool {
        self.typed
            .as_ref()
            .is_none_or(|table| table.accepts(spec, dtype, context))
    }

    pub(super) fn restore(
        &self,
        spec: &Spec,
        states: &mut ReservedVec<State>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.typed
            .as_ref()
            .ok_or_else(|| failed("only typed aggregate state requires restoration"))?
            .restore(spec, states, context)
    }

    pub(super) fn promote(
        spec: &Spec,
        states: &[State],
        groups: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let count = groups
            .checked_mul(spec.measures.len())
            .ok_or_else(|| failed("aggregate state cardinality overflow"))?;
        let bytes = count
            .checked_mul(size_of::<State>())
            .ok_or_else(|| failed("aggregate state capacity overflow"))?;
        if bytes <= MIN_GENERIC_BYTES
            || spec.groups.is_empty()
            || spec.measures.is_empty()
            || spec.measures.iter().any(|measure| {
                measure.decimal_source.is_some()
                    || !matches!(
                        measure.function,
                        Function::Count | Function::Sum | Function::Avg
                    )
            })
        {
            return Ok(None);
        }
        if !states.len().is_multiple_of(spec.measures.len()) || states.len() > count {
            return Err(failed(
                "compact aggregate migration has inconsistent groups",
            ));
        }
        let mut slots = ReservedVec::new(context.memory())?;
        slots.reserve(spec.measures.len())?;
        let mut count_width = 0;
        let mut numeric_width = 0;
        for measure in &spec.measures {
            slots.values.push(if measure.function == Function::Count {
                let slot = Slot::Count(count_width);
                count_width += 1;
                slot
            } else {
                let slot = Slot::Numeric(numeric_width);
                numeric_width += 1;
                slot
            });
        }
        let mut table = Self {
            typed: None,
            slots,
            count_width,
            numeric_width,
            counts: DensePages::new(context.memory())?,
            numbers: DensePages::new(context.memory())?,
            groups: 0,
        };
        // Keep every old state and its lease alive until migration completes.
        table.reserve_groups(groups, context)?;
        for (group, old) in states.chunks_exact(spec.measures.len()).enumerate() {
            if group.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            for (slot, old) in table.slots.values.iter().zip(old) {
                match *slot {
                    Slot::Count(index) => table.counts[group * count_width + index] = old.count,
                    Slot::Numeric(index) => {
                        table.numbers[group * numeric_width + index] = Numeric {
                            count: old.count,
                            sum: old.sum,
                            specials: old.specials,
                        }
                    }
                }
            }
        }
        context.check_cancelled()?;
        Ok(Some(table))
    }

    pub(super) fn reserve_groups(
        &mut self,
        groups: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(table) = &mut self.typed {
            table.reserve_groups(groups, context)?;
            self.groups = groups;
            return Ok(());
        }
        if groups < self.groups {
            return Err(failed("compact aggregate group count decreased"));
        }
        grow(&mut self.counts, groups, self.count_width, context)?;
        grow(&mut self.numbers, groups, self.numeric_width, context)?;
        self.groups = groups;
        Ok(())
    }

    pub(super) fn admit_next(
        &self,
        spec: &Spec,
        index: usize,
        array: &ArrayRef,
        column: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if let Some(table) = &self.typed {
            return table.admit_next(spec, index, array, column, context);
        }
        if !numeric_reuse::same_input(spec, index, array, column, self.groups) {
            return Ok(false);
        }
        let (Slot::Numeric(current), Slot::Numeric(next)) =
            (self.slots.values[index], self.slots.values[index + 1])
        else {
            return Ok(false);
        };
        for group in 0..self.groups {
            if group.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            #[cfg(all(test, debug_assertions))]
            super::super::native_relational_observation::record(|counts| {
                counts.aggregate_numeric_reuse_comparison_groups += 1;
            });
            let current = self.numbers[group * self.numeric_width + current];
            let next = self.numbers[group * self.numeric_width + next];
            if current.count != next.count
                || current.specials != next.specials
                || !numeric_reuse::same_sum(current.sum, next.sum)
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    pub(super) fn copy_completed(
        &mut self,
        source: usize,
        target: usize,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(table) = &mut self.typed {
            return table.copy_completed(source, target, rows, context);
        }
        let (Slot::Numeric(source), Slot::Numeric(target)) =
            (self.slots.values[source], self.slots.values[target])
        else {
            return Err(failed("compact numeric reuse has incompatible slots"));
        };
        for group in 0..self.groups {
            if group.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            self.numbers[group * self.numeric_width + target] =
                self.numbers[group * self.numeric_width + source];
        }
        numeric_reuse::record_copy(rows, context)
    }

    pub(super) fn consume(
        &mut self,
        index: usize,
        measure: &Measure,
        ordinals: &GroupOrdinals,
        values: Option<&KeyColumn>,
        validity: Option<&Mask>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.consume_selection(
            index,
            measure,
            ordinals,
            values,
            validity.map(CountValidity::Mask),
            None,
            context,
        )
    }

    #[allow(clippy::too_many_arguments)] // Same state update, with an optional original-row selection.
    pub(super) fn consume_selection(
        &mut self,
        index: usize,
        measure: &Measure,
        ordinals: &GroupOrdinals,
        values: Option<&KeyColumn>,
        validity: Option<CountValidity<'_>>,
        rows: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(table) = &mut self.typed {
            return table
                .consume_selection(index, measure, ordinals, values, validity, rows, context);
        }
        match self.slots.values[index] {
            Slot::Count(index) => {
                ordinals.count_runs(
                    measure.column.is_some(),
                    validity,
                    rows,
                    context,
                    |group, run| run.apply(&mut self.counts[group * self.count_width + index]),
                )?;
            }
            Slot::Numeric(index) => {
                if let Some(KeyColumn::Numeric(owner)) = values {
                    self.consume_numeric_owner(index, ordinals, owner, rows, context)?;
                } else {
                    for (row, group) in ordinals.iter() {
                        if row.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        let value = values.map(|values| values.raw_cell(row)).transpose()?;
                        #[cfg(all(test, debug_assertions))]
                        super::super::native_relational_observation::record(|counts| {
                            counts.aggregate_row_updates += 1;
                        });
                        if value == Some(Cell::Null) {
                            continue;
                        }
                        let state = &mut self.numbers[group * self.numeric_width + index];
                        update_count(&mut state.count, 1)?;
                        update_sum_parts(
                            &mut state.sum,
                            &mut state.specials,
                            value.as_ref(),
                            context.float_policy(),
                        )?;
                    }
                }
            }
        }
        context.check_cancelled()
    }

    fn consume_numeric_owner(
        &mut self,
        index: usize,
        ordinals: &GroupOrdinals,
        owner: &crate::local_primitives::native_numeric_owner::NativeNumericOwner,
        rows: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if owner.is_integer() {
            return ordinals.visit_integer(owner, rows, context, |group, value| {
                let state = &mut self.numbers[group * self.numeric_width + index];
                update_integer_parts(&mut state.count, &mut state.sum, value)
            });
        }
        ordinals.visit_numeric(owner, rows, context, |group, value, integer| {
            let state = &mut self.numbers[group * self.numeric_width + index];
            update_numeric_parts(
                &mut state.count,
                &mut state.sum,
                &mut state.specials,
                value,
                integer,
                context.float_policy(),
            )
        })
    }

    pub(super) fn finish(
        &self,
        index: usize,
        group: usize,
        function: Function,
    ) -> Result<Value<'static>> {
        if let Some(table) = &self.typed {
            return table.finish(index, group, function);
        }
        match self.slots.values[index] {
            Slot::Count(index) => Ok(Value::UInt(self.counts[group * self.count_width + index])),
            Slot::Numeric(index) => {
                let state = &self.numbers[group * self.numeric_width + index];
                if state.count == 0 {
                    return Ok(Value::Null);
                }
                if let Some(value) = state.specials.result() {
                    return Ok(Value::Float(value));
                }
                match function {
                    Function::Sum => Ok(Value::Float(state.sum.total())),
                    Function::Avg => Ok(Value::Float(state.sum.average(state.count))),
                    _ => Err(failed("compact aggregate result has incompatible measure")),
                }
            }
        }
    }

    pub(super) fn merge_additive(
        &mut self,
        source: &Self,
        index: usize,
        destination: usize,
        incoming: usize,
    ) -> Result<bool> {
        match (&mut self.typed, &source.typed) {
            (Some(target), Some(input)) => {
                target.merge_additive(input, index, destination, incoming)
            }
            _ => Ok(false),
        }
    }

    pub(super) fn consume_companions(
        &mut self,
        spec: &Spec,
        array: &ArrayRef,
        ordinals: &GroupOrdinals,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        match &mut self.typed {
            Some(t) => t.consume_companions(spec, array, ordinals, context),
            None => Ok(false),
        }
    }

    pub(super) fn extract_state(&self, index: usize, group: usize) -> State {
        if let Some(table) = &self.typed {
            return table.extract_state(index, group);
        }
        let mut state = State::default();
        match self.slots.values[index] {
            Slot::Count(slot) => state.count = self.counts[group * self.count_width + slot],
            Slot::Numeric(slot) => {
                let numeric = self.numbers[group * self.numeric_width + slot];
                state.count = numeric.count;
                state.sum = numeric.sum;
                state.specials = numeric.specials;
            }
        }
        state
    }

    pub(super) fn merge_state(
        &mut self,
        index: usize,
        measure: &Measure,
        group: usize,
        other: &State,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        if let Some(table) = &mut self.typed {
            return table.merge_state(index, measure, group, other, context);
        }
        match self.slots.values[index] {
            Slot::Count(slot) => {
                update_count(
                    &mut self.counts[group * self.count_width + slot],
                    other.count,
                )?;
                Ok(true)
            }
            Slot::Numeric(slot) => {
                let existing = &mut self.numbers[group * self.numeric_width + slot];
                update_count(&mut existing.count, other.count)?;
                existing.specials.merge(other.specials)?;
                existing.sum.merge(other.sum);
                if !existing.sum.is_finite() {
                    return Err(failed("aggregate sum became nonfinite"));
                }
                Ok(true)
            }
        }
    }

    #[allow(clippy::too_many_arguments)] // The shared prepared input retains its exact proof and selection domain.
    pub(super) fn consume_pair(
        &mut self,
        spec: &Spec,
        index: usize,
        ordinals: &GroupOrdinals,
        source: &ArrayRef,
        owner: &super::NativeNumericOwner,
        completed_policy: Option<shardloom_core::FloatPolicy>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        match &mut self.typed {
            Some(table) => table.consume_pair(
                spec,
                index,
                ordinals,
                source,
                owner,
                completed_policy,
                context,
            ),
            None => Ok(None),
        }
    }
}

fn grow<T: Copy + Default>(
    values: &mut DensePages<T>,
    groups: usize,
    width: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let count = groups
        .checked_mul(width)
        .ok_or_else(|| failed("compact aggregate state cardinality overflow"))?;
    while values.len() < count {
        if values.len().is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        values.reserve_one(context.memory(), failed)?;
        values.push(T::default());
    }
    context.check_cancelled()
}
