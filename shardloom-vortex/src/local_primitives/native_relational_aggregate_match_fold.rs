//! Consume validated scalar inputs in exact join order. The existing
//! directory, duplicate chains and worker states remain the only owners.
//! A decline occurs before the first lookup, never after a partial fold.

use super::{Aggregate, Function, IntegerTotal, NativeExecutionContext, PType, Result, failed};
use crate::local_primitives::{
    native_relational_batch::Batch,
    native_relational_join::{Join, MatchEvent},
    native_relational_matches::{Calculation, MeasureInput, Measures, Operand, Origin, Source},
    native_relational_rows::Rows,
};
use vortex::array::dtype::DType;

#[path = "native_relational_aggregate_match_factors.rs"]
mod factors;

struct Field<'a> {
    origin: Origin,
    values: Operand<'a>,
}

impl Field<'_> {
    #[inline]
    fn value(&self, probe: usize, build: Option<usize>) -> Result<Option<i64>> {
        if self.origin.source == 0 {
            self.values.value(probe)
        } else if let Some(row) = build {
            self.values.value(row)
        } else {
            Ok(None)
        }
    }
}

struct Expression<'a> {
    first: Field<'a>,
    binary: Option<(&'a Calculation, Field<'a>)>,
}

impl Expression<'_> {
    #[inline]
    fn value(&self, probe: usize, build: Option<usize>) -> Result<Option<i64>> {
        let left = self.first.value(probe, build)?;
        match &self.binary {
            None => Ok(left),
            Some((calc, right)) => calc.value(left, right.value(probe, build)?),
        }
    }
}

struct Fold {
    total: IntegerTotal,
    rows: u64,
    matched: u64,
    batches: u64,
}

impl Expression<'_> {
    fn fold(
        &self,
        join: &Join<'_>,
        keys: &Batch,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Fold>> {
        let build_rows = join.right_table().rows();
        let mut total = IntegerTotal::default();
        let mut factors = factors::Factors::bind(join, keys.len(), self, context)?;
        let (mut rows, mut matched) = (0_u64, 0_u64);
        let (mut start, mut batches) = (0, 0);
        let consumed = join.try_visit_exact(keys, context, batch_rows, |event| {
            if let MatchEvent::Bucket {
                probe,
                index,
                entry,
            } = &event
                && let Some(factors) = &mut factors
            {
                let n = factors.apply(*probe, index, *entry, context, &mut total)?;
                rows += n;
                matched += n;
                return Ok(());
            }
            match event {
                MatchEvent::End => {
                    // A direct consumer closes a nonempty input page once,
                    // even if a duplicate chain exceeds its row capacity.
                    batches += u64::from(rows > start);
                    start = rows;
                }
                matches => matches.pairs(|probe, right| {
                    if rows.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    if right.is_some_and(|r| r >= build_rows) {
                        return Err(failed("match source ordinal exceeds its native column"));
                    }
                    if let Some(value) = self.value(probe, right)? {
                        total.push(value);
                    }
                    rows += 1;
                    matched += u64::from(right.is_some());
                    Ok(())
                })?,
            }
            Ok(())
        })?;
        if !consumed {
            return Ok(None);
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.aggregate_streamed_match_rows += rows;
            counts.aggregate_factored_match_rows += factors.as_ref().map_or(0, |f| f.reused);
            if self.binary.is_some() {
                counts.aggregate_calculated_total_rows += rows;
            }
        });
        #[cfg(feature = "native-plan-observation")]
        if self.binary.is_some() {
            observe_computation!(aggregate_calculated_total_rows += rows);
        }
        Ok(Some(Fold {
            total,
            rows,
            matched,
            batches,
        }))
    }
}

impl Aggregate<'_> {
    #[allow(clippy::too_many_arguments)]
    fn bind_match_value<'a>(
        &self,
        (fact, build): (&'a Source, &'a Source),
        (probe_rows, build_rows): (usize, usize),
        validation: &[Origin],
        measures: &'a Measures,
        bound: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(MeasureInput, Expression<'a>)>> {
        let source = |origin: Origin| match origin.source {
            0 => Some((fact, probe_rows)),
            1 => Some((build, build_rows)),
            _ => None,
        };
        let parts = |origin: Origin| {
            let (owner, len) = source(origin)?;
            Some((owner.validated(origin.column, len)?, len))
        };
        let field = |origin: Origin| -> Result<Option<Field<'_>>> {
            let Some((owner, len)) = source(origin) else {
                return Ok(None);
            };
            let values = if let Some(parts) = owner.validated(origin.column, len) {
                Operand::source(parts, len)?
            } else {
                owner
                    .selected_integers(origin.column, len, context)?
                    .map(Operand::Selected)
            };
            Ok(values.map(|values| Field { origin, values }))
        };
        let slots = &measures.slots.values;
        let (input, expression) = match &measures.calculations.values[..] {
            [calc] if matches!(calc.dtype, DType::Primitive(PType::I64, _)) => {
                let (Some(first), Some(right)) = (field(calc.left)?, field(calc.right)?) else {
                    return Ok(None);
                };
                (
                    MeasureInput::Calculated(0),
                    Expression {
                        first,
                        binary: Some((calc, right)),
                    },
                )
            }
            [] => {
                let Some((_, &MeasureInput::Column(origin))) = self
                    .spec
                    .measures
                    .iter()
                    .zip(slots)
                    .find(|(m, _)| matches!(m.function, Function::Sum | Function::Avg))
                else {
                    return Ok(None);
                };
                let Some(first) = field(origin)? else {
                    return Ok(None);
                };
                (
                    MeasureInput::Column(origin),
                    Expression {
                        first,
                        binary: None,
                    },
                )
            }
            _ => return Ok(None),
        };
        // Every declared output, including a hidden column, needs the
        // complete immutable proof. A filtered operand proves only itself.
        for &origin in validation {
            if origin != expression.first.origin
                && !expression
                    .binary
                    .as_ref()
                    .is_some_and(|(_, right)| right.origin == origin)
                && parts(origin).is_none()
            {
                return Ok(None);
            }
        }
        for ((m, &slot), state) in self
            .spec
            .measures
            .iter()
            .zip(slots)
            .zip(&self.states.values)
        {
            if !state.admits_integer_total(bound) {
                return Ok(None);
            }
            if slot == input {
                continue;
            }
            if m.function != Function::Count {
                return Ok(None);
            }
            match slot {
                MeasureInput::All => {}
                MeasureInput::Column(origin)
                    if parts(origin)
                        .is_some_and(|(p, _)| p.columns().all(super::KeyColumn::all_present)) => {}
                _ => return Ok(None),
            }
        }
        Ok(Some((input, expression)))
    }

    // One shared value, including repeated SUM, AVG and COUNT references.
    // Multiple expressions retain their original column-major error order.
    #[allow(clippy::too_many_arguments)]
    pub(in crate::local_primitives) fn try_fold_matches(
        &mut self,
        join: &Join<'_>,
        keys: &Batch,
        (fact, build): (&Source, &Source),
        validation: &[Origin],
        measures: &Measures,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Option<(u64, u64)>> {
        if self.groups.is_some()
            || self.compact.is_some()
            || !self.spec.admits_matches()
            || !self.spec.admits_exact_totals()
            || self.spec.measures.len() != measures.slots.values.len()
        {
            return Ok(None);
        }
        let Some(bound) = join
            .match_bound(keys.len() as u64)
            .and_then(|n| usize::try_from(n).ok())
        else {
            return Ok(None);
        };
        let build_rows = join.right_table().rows();
        let Some((input, expression)) = self.bind_match_value(
            (fact, build),
            (keys.len(), build_rows),
            validation,
            measures,
            bound,
            context,
        )?
        else {
            return Ok(None);
        };
        let slots = &measures.slots.values;
        let Some(Fold {
            total,
            rows,
            matched,
            batches,
        }) = expression.fold(join, keys, batch_rows, context)?
        else {
            return Ok(None);
        };
        if rows != 0 {
            for (index, (m, &slot)) in self.spec.measures.iter().zip(slots).enumerate() {
                context.check_cancelled()?;
                if self.is_canonical_follower(index) {
                    if matches!(m.function, Function::Sum | Function::Avg) {
                        let n = usize::try_from(rows)
                            .map_err(|_| failed("direct join row count overflow"))?;
                        super::numeric_reuse::record_copy(n, context)?;
                    }
                    continue;
                }
                let state = &mut self.states.values[index];
                if slot == input {
                    state.apply_match_total(m.function, total)?;
                } else {
                    let present = if matches!(slot, MeasureInput::Column(Origin { source: 1, .. }))
                    {
                        matched
                    } else {
                        rows
                    };
                    super::ordinals::CountRun::scalar(present).apply(&mut state.count)?;
                }
            }
        }
        Ok(Some((batches, rows)))
    }
}
