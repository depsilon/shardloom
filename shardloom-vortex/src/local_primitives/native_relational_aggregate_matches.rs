//! Matched source references enter the existing group, state and finalizer.

use super::{
    Aggregate, CountValidity, Function, GroupOrdinals, KeyColumn, NativeExecutionContext, Result,
    Spec, accumulate_numeric, failed, update,
};
use crate::local_primitives::{
    native_relational_batch::Batch,
    native_relational_matches::{BoundKeys, Calculated, MeasureInput, Measures},
    native_relational_rows::Rows,
};
use vortex::array::dtype::{DType, PType};

impl Spec {
    fn fixed_range_totals(&self) -> bool {
        self.groups.is_empty()
            && !self.measures.is_empty()
            && self
                .measures
                .iter()
                .all(|m| matches!(m.function, Function::Count | Function::Sum | Function::Avg))
    }

    fn exact_measures(&self) -> bool {
        self.measures.iter().all(|measure| {
            !matches!(measure.function, Function::Sum | Function::Avg)
                || measure.decimal_source.is_some()
                || measure
                    .input_ptype
                    .is_some_and(|ptype| ptype.is_int() && ptype != PType::U64)
        })
    }

    pub(in crate::local_primitives) fn admits_exact_totals(&self) -> bool {
        self.fixed_range_totals() && self.admits_parallel_range_merge() && self.exact_measures()
    }

    pub(in crate::local_primitives) fn admits_matches(&self) -> bool {
        self.measures.iter().all(|measure| {
            matches!(
                measure.function,
                Function::Count | Function::Sum | Function::Avg | Function::Min | Function::Max
            ) && measure.filter_column.is_none()
                && measure.secondary_column.is_none()
                && measure.selection.is_none()
                && measure.quantile_level.is_none()
                && measure.separator.is_none()
                && measure.decimal_source.is_none()
                && measure.decimal_output.is_none()
                && measure.distinct_fields.is_empty()
                && (measure.function == Function::Count
                    || measure.input_ptype.is_some_and(|ptype| ptype != PType::F16))
        })
    }
}

impl super::Program {
    /// Return the storage that can wait for an earlier source range.
    /// Scalar totals have fixed width. A retained value, membership
    /// table or group directory does not have this bound.
    pub(in crate::local_primitives) fn fixed_summary_bytes(&self) -> Option<u64> {
        use super::{Distinct, ReservedVec, State, native_decimal_reduce::Total};
        if self.set_count.is_some() || !self.fixed_range_totals() || !self.merges_exact_ranges() {
            return None;
        }
        let width = ReservedVec::<State>::initial_capacity(self.measures.len()).ok()?;
        let decimals = self
            .measures
            .iter()
            .filter(|m| m.decimal_source.is_some())
            .count();
        let totals = ReservedVec::<Total>::initial_capacity(decimals)
            .ok()?
            .checked_mul(size_of::<Total>())?;
        let bytes = size_of::<State>()
            .checked_add(size_of::<Option<Distinct<'_>>>())?
            .checked_mul(width)?
            .checked_add(totals)?
            .checked_add(size_of::<Aggregate<'_>>())?;
        u64::try_from(bytes).ok()
    }

    /// A checked scan or a join with a proven fanout bound supplies at
    /// most `u64::MAX` inputs. Every partial sum of signed 64-bit or narrower
    /// unsigned values then fits i128. Decimal128 totals widen before
    /// overflow. Even `u64::MAX` such values fit i256 and public precision
    /// is checked only at finalization. Never reorder a floating sum.
    pub(in crate::local_primitives) fn merges_exact_ranges(&self) -> bool {
        self.mergeable && self.exact_measures()
    }
}

impl super::State {
    pub(super) fn apply_match_total(
        &mut self,
        function: Function,
        total: super::IntegerTotal,
    ) -> Result<()> {
        match function {
            Function::Count => {
                super::ordinals::CountRun::scalar(total.count).apply(&mut self.count)?;
            }
            Function::Sum | Function::Avg => self.add_integer_total(total),
            _ => return Err(failed("calculated aggregate lost its values")),
        }
        Ok(())
    }
}

impl Calculated {
    // A column is still needed for per-group updates and extrema. A scalar
    // subtotal is applied only when its original measure would have run.
    fn apply_or_bind(
        &self,
        index: usize,
        function: Function,
        states: &mut [super::State],
        measure_index: usize,
    ) -> Result<Option<(&KeyColumn, CountValidity<'_>)>> {
        let missing = || failed("calculated match input is absent");
        match self {
            Self::Totals(totals) => {
                let total = totals.values.get(index).ok_or_else(missing)?;
                states[measure_index].apply_match_total(function, *total)?;
                Ok(None)
            }
            Self::Columns(columns) => {
                let Some(key @ KeyColumn::Numeric(owner)) = columns.values.get(index) else {
                    return Err(missing());
                };
                Ok(Some((key, CountValidity::Mask(owner.validity()))))
            }
            Self::Empty => Err(missing()),
        }
    }
}

impl Aggregate<'_> {
    pub(in crate::local_primitives) fn consume_weighted_group(
        &mut self,
        array: vortex::array::ArrayRef,
        contributions: &[crate::local_primitives::native_relational_join::WeightedMatches],
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let groups = self
            .groups
            .as_mut()
            .ok_or_else(|| failed("missing conditional group"))?;
        if array.len() != contributions.len() {
            return Err(failed("conditional measures changed group cardinality"));
        }
        let mapped = groups.intern_batch(array, context, batch_rows)?;
        let count = groups.rows();
        self.reserve_states_for_merged(count, context)?;
        let spec = self.spec.clone();
        for (row, (&group, counts)) in mapped.values.iter().zip(contributions).enumerate() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let mut slot = 0;
            for (i, measure) in spec.measures.iter().enumerate() {
                let mut state = super::State::default();
                if measure.function == Function::Count {
                    state.count = counts.rows;
                } else {
                    let mut total = super::IntegerTotal::default();
                    let positive = counts.positive[slot];
                    total.repeat(1, positive);
                    total.repeat(0, counts.rows - positive);
                    state.apply_match_total(measure.function, total)?;
                    slot += 1;
                }
                self.merge_group_state(i, measure, group, &state, context)?;
            }
        }
        Ok(())
    }

    pub(in crate::local_primitives) fn count_key_name(&self, dtype: &DType) -> Result<&str> {
        match (&self.spec.groups[..], &self.spec.measures[..]) {
            ([(name, key)], [m])
                if key == dtype && m.function == Function::Count && self.spec.admits_matches() =>
            {
                Ok(name)
            }
            _ => Err(failed("grouped COUNT key or measure changed")),
        }
    }

    pub(in crate::local_primitives) fn consume_join_counts(
        &mut self,
        batch: &Batch,
        weights: &[u64],
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        self.prepare_compact_dtype(dtype, context)?;
        let ordinals = self
            .groups
            .as_mut()
            .ok_or_else(|| failed("missing grouped COUNT state"))?
            .intern_rows(batch, context, batch_rows)?;
        self.reserve_states_dtype(dtype, context)?;
        self.add_count_weights(
            &ordinals.values,
            weights.iter().copied(),
            super::count_weights::Origin::Input,
            context,
        )?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|c| {
            c.join_count_weights += weights.len() as u64;
        });
        Ok(())
    }

    fn can_reduce_calculations(&self, measures: &Measures, rows: usize) -> bool {
        !measures.calculations.values.is_empty()
            && self.groups.is_none()
            && self.compact.is_none()
            && self.spec.fixed_range_totals()
            && self
                .spec
                .measures
                .iter()
                .zip(&measures.slots.values)
                .enumerate()
                .all(|(index, (measure, origin))| {
                    !matches!(origin, MeasureInput::Calculated(_))
                        || measure.function == Function::Count
                        || self.states.values[index].admits_integer_total(rows)
                })
    }

    fn intern_matches(
        &mut self,
        input: &BoundKeys<'_>,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<GroupOrdinals<'static>> {
        self.prepare_compact_dtype(dtype, context)?;
        let ordinals = match &mut self.groups {
            Some(groups) => {
                let rows = groups.intern_rows(input, context, batch_rows)?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.matched_group_ordinal_rows += rows.values.len() as u64;
                });
                GroupOrdinals::Grouped(rows)
            }
            None => GroupOrdinals::Scalar(input.len()),
        };
        self.reserve_states_dtype(dtype, context)?;
        Ok(ordinals)
    }

    /// Only the projected measures have a new row owner. Their ordinals
    /// still address the exact same match frame as the borrowed group keys.
    pub(in crate::local_primitives) fn consume_projected_matches(
        &mut self,
        input: &BoundKeys<'_>,
        values: &vortex::array::ArrayRef,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        context.check_cancelled()?;
        if values.len() != input.len() {
            return Err(failed("projected join measure changed match cardinality"));
        }
        let ordinals = self.intern_matches(input, dtype, context, batch_rows)?;
        self.consume_measures(values, &ordinals, context, batch_rows, true)
    }

    pub(in crate::local_primitives) fn consume_matches(
        &mut self,
        input: &BoundKeys<'_>,
        measures: &Measures,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        context.check_cancelled()?;
        if !self.spec.admits_matches() || measures.slots.values.len() != self.spec.measures.len() {
            return Err(failed("direct join aggregate admission changed"));
        }
        let totals_only = self.can_reduce_calculations(measures, input.len());
        let calculated = measures.evaluate(input, totals_only, context)?;
        let ordinals = self.intern_matches(input, dtype, context, batch_rows)?;
        let width = self.spec.measures.len();
        for (measure_index, measure) in self.spec.measures.iter().enumerate() {
            context.check_cancelled()?;
            if self.is_canonical_follower(measure_index) {
                if matches!(measure.function, Function::Sum | Function::Avg) && input.len() > 0 {
                    super::numeric_reuse::record_copy(input.len(), context)?;
                }
                continue;
            }
            let (values, rows, validity) = match measures.slots.values[measure_index] {
                MeasureInput::Column(origin) => {
                    let view = input.measure(origin)?;
                    match view.flat() {
                        Some((key @ KeyColumn::Numeric(owner), rows)) => {
                            (Some(key), rows, Some(CountValidity::Mask(owner.validity())))
                        }
                        _ if measure.function == Function::Count => {
                            (None, None, Some(CountValidity::Keys(view)))
                        }
                        _ => return Err(failed("matched aggregate measure is not numeric")),
                    }
                }
                MeasureInput::Calculated(index) => {
                    let Some((key, validity)) = calculated.apply_or_bind(
                        index,
                        measure.function,
                        &mut self.states.values,
                        measure_index,
                    )?
                    else {
                        continue;
                    };
                    (Some(key), None, Some(validity))
                }
                MeasureInput::All => (None, None, None),
            };
            if let Some(table) = &mut self.compact {
                table.consume_selection(
                    measure_index,
                    measure,
                    &ordinals,
                    values,
                    validity,
                    rows,
                    context,
                )?;
            } else if measure.function == Function::Count {
                // Input::validate has already checked every selected cell,
                // including floating inputs and hidden join fields, in order.
                ordinals.count_runs(
                    measure.column.is_some(),
                    validity,
                    rows,
                    context,
                    |group, run| {
                        run.apply(&mut self.states.values[group * width + measure_index].count)
                    },
                )?;
            } else if matches!(measure.function, Function::Sum | Function::Avg) {
                let Some(KeyColumn::Numeric(owner)) = values else {
                    return Err(failed("matched numeric measure is absent"));
                };
                accumulate_numeric(
                    &mut self.states.values,
                    &ordinals,
                    width,
                    measure_index,
                    owner,
                    rows,
                    context,
                )?;
            } else {
                for (row, group) in ordinals.iter() {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    let value = values
                        .map(|values| values.raw_cell(rows.map_or(row, |rows| rows[row])))
                        .transpose()?;
                    let index = group * width + measure_index;
                    update(&mut self.states.values[index], measure, value, context)?;
                }
            }
        }
        context.check_cancelled()
    }
}
