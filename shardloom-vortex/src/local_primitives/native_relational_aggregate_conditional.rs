//! A grouped SUM or AVG can consume a bound CASE on its original input.
//! The existing group index, canonical measures and ordered state merges
//! retain all persistent state. No conditional value array is required.

use super::{
    Aggregate, ArrayRef, DType, Function, IntegerTotal, KeyColumn, NativeExecutionContext,
    Nullability, PType, Program, ReservedVec, Result, State, failed, keys,
    logical_field_from_native_array,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_payload,
    native_relational_expression::{Expression, Kind},
};
use shardloom_core::ComparisonOp;

#[cfg(test)]
#[path = "native_relational_aggregate_conditional_tests.rs"]
mod tests;

#[derive(Clone, Copy)]
enum Operand {
    Literal(Option<i64>),
    Value,
}

#[derive(Clone, Copy)]
struct Term {
    yes: Operand,
    no: Operand,
    opposite: bool,
}

pub(in crate::local_primitives) struct Conditional {
    first: Term,
    second: Option<Term>,
    first_index: usize,
    value: Option<String>,
    dtype: DType,
}

fn signed(expr: &Expression) -> bool {
    matches!(expr.dtype, DType::Primitive(PType::I64, _))
}

fn branch<'a>(
    expr: &'a Expression,
    nullable: bool,
    value: &mut Option<&'a str>,
) -> Option<Operand> {
    match &expr.kind {
        Kind::Column(name) if signed(expr) && (nullable || !expr.dtype.is_nullable()) => {
            if value.is_some_and(|prior| prior != name) {
                return None;
            }
            *value = Some(name);
            Some(Operand::Value)
        }
        Kind::Literal(v)
            if v.is_null() && nullable && (signed(expr) || matches!(expr.dtype, DType::Null)) =>
        {
            Some(Operand::Literal(None))
        }
        Kind::Literal(v) if signed(expr) && v.dtype() == &expr.dtype => {
            Some(Operand::Literal(Some(v.as_primitive().as_::<i64>()?)))
        }
        _ => None,
    }
}

fn opposite(a: ComparisonOp, b: ComparisonOp) -> bool {
    use ComparisonOp::{Eq, Gt, GtEq, Lt, LtEq, NotEq};
    matches!(
        (a, b),
        (Eq, NotEq) | (NotEq, Eq) | (Gt, LtEq) | (LtEq, Gt) | (Lt, GtEq) | (GtEq, Lt)
    )
}

fn supports_measure(measure: &super::Measure, key: &str, fields: &[(String, DType)]) -> bool {
    if measure.filter_column.is_some()
        || measure.decimal_output.is_some()
        || measure.decimal_source.is_some()
        || !measure.distinct_fields.is_empty()
    {
        return false;
    }
    if measure.function == Function::Count && measure.column.is_none() {
        return true;
    }
    matches!(measure.function, Function::Sum | Function::Avg)
        && measure.dtype == DType::Primitive(PType::F64, Nullability::Nullable)
        && measure.input_ptype == Some(PType::I64)
        && fields
            .iter()
            .any(|(name, _)| Some(name) == measure.column.as_ref() && name != key)
}

impl Conditional {
    pub(in crate::local_primitives) fn bind(
        program: &Program,
        fields: &[(String, DType)],
        exprs: &[Expression],
    ) -> Option<Self> {
        let spec = program.plain_measures()?;
        let [(name, DType::Primitive(PType::I64, _))] = &*spec.groups else {
            return None;
        };
        if !program.mergeable
            || program.prefix.is_some()
            || !matches!(&*spec.group_names, [k] if k == name)
            || fields.len() != exprs.len()
            || !(2..=3).contains(&fields.len())
        {
            return None;
        }
        // One group key, at most two exact output columns. Other
        // projections may have their own validation and reuse obligations.
        let mut first = None;
        let mut second = None;
        let mut key = false;
        let mut value = None;
        for (index, ((field, dtype), expr)) in fields.iter().zip(exprs).enumerate() {
            if dtype != &expr.dtype
                || expr.has_descendant_reuse()
                || fields[..index].iter().any(|(n, _)| n == field)
            {
                return None;
            }
            if field == name {
                if !matches!(&expr.kind, Kind::Column(k) if k == name) || &spec.groups[0].1 != dtype
                {
                    return None;
                }
                key = true;
                continue;
            }
            let Kind::Conditional(predicate, yes, no) = &expr.kind else {
                return None;
            };
            if !signed(expr)
                || !spec
                    .measures
                    .iter()
                    .any(|m| m.column.as_ref() == Some(field))
            {
                return None;
            }
            let Kind::Compare(left, _, right) = &predicate.kind else {
                return None;
            };
            if !predicate.dtype.is_nullable()
                && (left.dtype.is_nullable() || right.dtype.is_nullable())
            {
                return None;
            }
            let condition = predicate.filter_recipe()?.signed_comparison()?;
            let mut term = Term {
                yes: branch(yes, dtype.is_nullable(), &mut value)?,
                no: branch(no, dtype.is_nullable(), &mut value)?,
                opposite: false,
            };
            if let Some((_, _, (prior, op, cut))) = first {
                if condition.0 != prior || condition.2 != cut {
                    return None;
                }
                if condition.1 != op {
                    if !opposite(op, condition.1) {
                        return None;
                    }
                    term.opposite = true;
                }
                second = Some(term);
            } else {
                first = Some((term, index, condition));
            }
        }
        if !key
            || !spec
                .measures
                .iter()
                .all(|m| supports_measure(m, name, fields))
        {
            return None;
        }
        let (first, first_index, _) = first?;
        Some(Self {
            first,
            first_index,
            second,
            value: value.map(str::to_owned),
            dtype: DType::struct_(fields.to_vec(), Nullability::NonNullable),
        })
    }
}

fn exact_inputs(expr: &Expression, input: &ArrayRef) -> bool {
    match &expr.kind {
        Kind::Column(name) => {
            input
                .dtype()
                .as_struct_fields_opt()
                .and_then(|fields| fields.field(name))
                .as_ref()
                == Some(&expr.dtype)
        }
        Kind::Literal(_) => true,
        Kind::Compare(left, _, right) => exact_inputs(left, input) && exact_inputs(right, input),
        Kind::Conditional(guard, yes, no) => {
            exact_inputs(guard, input) && exact_inputs(yes, input) && exact_inputs(no, input)
        }
        _ => false,
    }
}

// The original projection resolves the predicate before the group index
// runs. Only a value branch could move past a group-key error. Require its
// whole domain to be infallible without eagerly executing the branch.
fn resident_value(
    name: Option<&str>,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> bool {
    let Some(name) = name else {
        return true;
    };
    let Ok(array) = logical_field_from_native_array(input, name) else {
        return false;
    };
    if !matches!(array.dtype(), DType::Primitive(PType::I64, _)) || array.len() != input.len() {
        return false;
    }
    if native_payload::covers_values(&array, input.len()).unwrap_or(false) {
        return true;
    }
    let Ok(Some(extent)) = native_payload::carried_key_extent(&array) else {
        return false;
    };
    // Account for the largest transient child even on a small slice.
    let cost = extent
        .saturating_add(input.len())
        .saturating_mul(2 * (std::mem::size_of::<i64>() + 1));
    has_headroom(context.memory(), cost as u64)
}

#[derive(Default)]
struct Totals {
    rows: u64,
    terms: [IntegerTotal; 2],
}

impl Term {
    fn selected(self, yes: u64, no: u64) -> u64 {
        if self.opposite { no } else { yes }
    }

    fn required(self, bits: u64, live: u64) -> u64 {
        match (self.yes, self.no) {
            (Operand::Value, Operand::Value) => live,
            (Operand::Value, _) => bits,
            (_, Operand::Value) => live & !bits,
            _ => 0,
        }
    }
}

impl Operand {
    #[inline]
    fn contribution(self, value: Option<i64>) -> Option<i64> {
        match self {
            Self::Literal(n) => n,
            Self::Value => value,
        }
    }
}

impl Conditional {
    pub(in crate::local_primitives) fn consume(
        &self,
        aggregate: &mut Aggregate<'_>,
        exprs: &[Expression],
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        project: impl FnOnce() -> Result<ArrayRef>,
    ) -> Result<()> {
        context.check_cancelled()?;
        if input.len() < 512
            || input.dtype().is_nullable()
            || aggregate.key_bound.is_some()
            || aggregate.partial_group_count() > 256
            || !exprs.iter().all(|expr| exact_inputs(expr, input))
            || !resident_value(self.value.as_deref(), input, context)
        {
            return aggregate.consume_batch(&project()?, context, batch_rows, false);
        }
        let Kind::Conditional(predicate, ..) = &exprs[self.first_index].kind else {
            return Err(failed("grouped conditional expression changed"));
        };
        let recipe = predicate
            .filter_recipe()
            .ok_or_else(|| failed("missing grouped predicate"))?;
        let truth = recipe.bind_truth(input, context)?;
        // Reuse the original intern and reservation order. A wide group
        // domain or a declined credit reuses these very same ordinals.
        let groups = aggregate.prepare_ordinals(input, &self.dtype, context, batch_rows)?;
        let count = aggregate.groups.as_ref().expect("one admitted key").rows();
        // Even with two measures, bound scratch by the cost of just
        // one avoided i64 array (before accounting for its validity).
        let slots = if count <= 256
            && bytes::<Totals>(count)? <= bytes::<i64>(input.len())?
            && has_headroom(context.memory(), bytes::<Totals>(count)?)
        {
            ReservedVec::<Totals>::try_with_capacity(context.memory(), count)?
        } else {
            None
        };
        let Some(mut totals) = slots else {
            drop(truth);
            return aggregate.consume_measures(&project()?, &groups, context, batch_rows, true);
        };
        totals.values.resize_with(count, Totals::default);
        self.accumulate(truth, input, &groups, &mut totals.values, context)?;
        drop(groups);
        self.publish(aggregate, &totals.values, context)?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.grouped_predicate_rows += input.len() as u64;
            counts.grouped_conditional_values +=
                (input.len() as u64) * (1 + u64::from(self.second.is_some()));
        });
        context.check_cancelled()
    }

    fn accumulate(
        &self,
        truth: impl Fn(usize, usize) -> Result<(u64, u64)>,
        input: &ArrayRef,
        groups: &super::GroupOrdinals<'_>,
        totals: &mut [Totals],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let mut owner = None;
        for start in (0..input.len()).step_by(64) {
            context.check_cancelled()?;
            let end = start.saturating_add(64).min(input.len());
            let (yes, no) = truth(start, end)?;
            let first = self.first.selected(yes, no);
            let second = self.second.map_or(0, |t| t.selected(yes, no));
            // A NULL comparison sets neither bit. Each expression takes
            // its own ELSE branch, including for opposite predicates.
            let live = crate::native_mask::tail_mask(end - start);
            let required = self.first.required(first, live)
                | self.second.map_or(0, |t| t.required(second, live));
            if required != 0 && owner.is_none() {
                let name = self
                    .value
                    .as_deref()
                    .ok_or_else(|| failed("missing grouped value"))?;
                let KeyColumn::Numeric(column) =
                    keys(&logical_field_from_native_array(input, name)?, context)?
                else {
                    return Err(failed("grouped CASE input changed type"));
                };
                owner = Some(column);
            }
            let values = if required == 0 {
                None
            } else {
                Some(
                    owner
                        .as_ref()
                        .and_then(super::NativeNumericOwner::i64_values_with_validity)
                        .ok_or_else(|| failed("missing resident signed CASE values"))?,
                )
            };
            let valid = values.map_or(0, |(_, mask)| {
                required & crate::native_mask::mask_bit_word(mask, start, end)
            });
            for row in start..end {
                let bit = 1_u64 << (row - start);
                let value = if valid & bit == 0 {
                    None
                } else {
                    values.map(|(data, _)| data[row])
                };
                let state = &mut totals[groups.at(row)];
                state.rows += 1;
                let a = if first & bit != 0 {
                    self.first.yes
                } else {
                    self.first.no
                };
                if let Some(v) = a.contribution(value) {
                    state.terms[0].push(v);
                }
                if let Some(term) = self.second {
                    let b = if second & bit != 0 { term.yes } else { term.no };
                    if let Some(v) = b.contribution(value) {
                        state.terms[1].push(v);
                    }
                }
            }
        }
        context.check_cancelled()
    }

    // Materialized and directly accumulated contributions share the same
    // state, including checked counts and canonical SUM/AVG followers.
    fn publish(
        &self,
        aggregate: &mut Aggregate<'_>,
        totals: &[Totals],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let fields = self
            .dtype
            .as_struct_fields_opt()
            .expect("projection fields");
        let first = fields.names()[self.first_index].as_ref();
        let spec = aggregate.spec.clone();
        for (index, measure) in spec.measures.iter().enumerate() {
            context.check_cancelled()?;
            if aggregate.is_canonical_follower(index) {
                continue;
            }
            for (group, total) in totals.iter().enumerate() {
                if total.rows == 0 {
                    continue;
                }
                let mut state = State::default();
                if let Some(name) = &measure.column {
                    let term = usize::from(name != first);
                    state.apply_match_total(measure.function, total.terms[term])?;
                } else {
                    state.count = total.rows;
                }
                aggregate.merge_group_state(index, measure, group, &state, context)?;
            }
        }
        Ok(())
    }
}
