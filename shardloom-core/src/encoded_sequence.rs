//! Physical intervals for exact predicates over encoded arithmetic sequences.

use super::{
    ComparisonOp, EncodedValueBatch, PredicateExpr, SelectionVector, StatValue,
    predicate_matches_encoded_value, selection_vector_from_indices,
};
use std::ops::Range;

impl EncodedValueBatch {
    /// Return exactly the physical rows that pass a single-column predicate
    /// when the encoded sequence proves one contiguous interval.
    ///
    /// `Some(0..0)` proves no matches. `None` leaves the predicate with its
    /// ordinary evaluator, including validation of unsupported types.
    #[must_use]
    pub fn sequence_match_range(
        &self,
        column: &str,
        predicate: &PredicateExpr,
    ) -> Option<Range<u64>> {
        let Self::ArithmeticSequence {
            base,
            multiplier,
            row_count,
        } = self
        else {
            return None;
        };
        let (base, step, signed) = match (base, multiplier) {
            (StatValue::Int64(base), StatValue::Int64(step)) => {
                (i128::from(*base), i128::from(*step), true)
            }
            (StatValue::UInt64(base), StatValue::UInt64(step)) => {
                (i128::from(*base), i128::from(*step), false)
            }
            _ => return None,
        };
        if step == 0 {
            return None;
        }
        // Endpoints cover the whole monotone domain. The intermediate
        // product can exceed the signed field even when the result fits.
        let last = base.checked_add(step.checked_mul(i128::from(row_count.saturating_sub(1)))?)?;
        if signed {
            i64::try_from(last).ok()?;
        } else {
            u64::try_from(last).ok()?;
        }
        Sequence {
            base,
            step,
            signed,
            rows: *row_count,
        }
        .matching(column, predicate, 0)
    }
}

struct Sequence {
    base: i128,
    step: i128,
    signed: bool,
    rows: u64,
}

impl Sequence {
    fn matching(&self, field: &str, predicate: &PredicateExpr, depth: usize) -> Option<Range<u64>> {
        if depth > 64
            || predicate
                .column()
                .is_some_and(|column| column.as_str() != field)
        {
            return None;
        }
        let range = match predicate {
            PredicateExpr::AlwaysTrue | PredicateExpr::IsNotNull { .. } => 0..self.rows,
            PredicateExpr::AlwaysFalse | PredicateExpr::IsNull { .. } => 0..0,
            PredicateExpr::And(children) => {
                let mut result = 0..self.rows;
                for child in children {
                    // A contradiction does not waive later admission checks.
                    let other = self.matching(field, child, depth + 1)?;
                    result.start = result.start.max(other.start);
                    result.end = result.end.min(other.end);
                }
                result
            }
            PredicateExpr::Compare { op, value, .. } => {
                let target = match value {
                    StatValue::Int64(value) if self.signed => i128::from(*value),
                    StatValue::UInt64(value) if !self.signed => i128::from(*value),
                    _ => return None,
                };
                self.comparison(*op, target)?
            }
            PredicateExpr::StringContains { .. } | PredicateExpr::InList { .. } => return None,
        };
        Some(if range.is_empty() { 0..0 } else { range })
    }

    fn comparison(&self, op: ComparisonOp, target: i128) -> Option<Range<u64>> {
        use ComparisonOp::{Eq, Gt, GtEq, Lt, LtEq, NotEq};

        // Measure distance in scan order. Euclidean division keeps thresholds
        // before the first row exact, including descending and sparse sequences.
        let descending = self.step < 0;
        let distance = if descending {
            self.base - target
        } else {
            target - self.base
        };
        let after = |delta: i128| {
            let end = delta.div_euclid(self.step.abs()) + 1;
            u64::try_from(end.clamp(0, i128::from(self.rows))).ok()
        };
        let first = after(distance - 1)?;
        let past = after(distance)?;
        Some(match (op, descending) {
            (Eq, _) => first..past,
            (NotEq, _) if first == past => 0..self.rows,
            (NotEq, _) if first == 0 => past..self.rows,
            (NotEq, _) if past == self.rows => 0..first,
            (NotEq, _) => return None,
            (Lt, false) | (Gt, true) => 0..first,
            (LtEq, false) | (GtEq, true) => 0..past,
            (Gt, false) | (Lt, true) => past..self.rows,
            (GtEq, false) | (LtEq, true) => first..self.rows,
        })
    }
}

pub(super) fn selection_vector(
    column: &str,
    values: &EncodedValueBatch,
    predicate: &PredicateExpr,
) -> Result<SelectionVector, String> {
    let EncodedValueBatch::ArithmeticSequence {
        base,
        multiplier,
        row_count: rows,
    } = values
    else {
        unreachable!("only arithmetic sequences reach the sequence kernel");
    };
    let row_count = *rows;
    match predicate {
        PredicateExpr::AlwaysFalse | PredicateExpr::IsNull { .. } => {
            return Ok(SelectionVector::none());
        }
        PredicateExpr::AlwaysTrue | PredicateExpr::IsNotNull { .. } => {
            return Ok(SelectionVector::all(row_count));
        }
        PredicateExpr::Compare { .. }
        | PredicateExpr::And(_)
        | PredicateExpr::StringContains { .. }
        | PredicateExpr::InList { .. } => {}
    }

    if let Some(rows) = values.sequence_match_range(column, predicate) {
        if rows.is_empty() {
            return Ok(SelectionVector::none());
        }
        if rows == (0..row_count) {
            return Ok(SelectionVector::all(row_count));
        }
        let mut indices = Vec::new();
        let count = usize::try_from(rows.end - rows.start)
            .map_err(|_| "sequence selection exceeds addressable rows".to_string())?;
        indices
            .try_reserve_exact(count)
            .map_err(|_| "sequence selection exceeds available memory".to_string())?;
        indices.extend(rows);
        return Ok(SelectionVector::from_indices(indices));
    }

    // A failed interval proof can also mean an invalid endpoint. Check it
    // before walking a potentially very long sequence with the row evaluator.
    if row_count == 0 {
        return Ok(SelectionVector::none());
    }
    sequence_value_at(base, multiplier, row_count - 1)?;
    let mut indices = Vec::new();
    for row_index in 0..row_count {
        let value = sequence_value_at(base, multiplier, row_index)?;
        if predicate_matches_encoded_value(predicate, Some(&value))? {
            indices.push(row_index);
        }
    }
    Ok(selection_vector_from_indices(indices, row_count))
}

fn sequence_value_at(
    base: &StatValue,
    multiplier: &StatValue,
    row_index: u64,
) -> std::result::Result<StatValue, String> {
    match (base, multiplier) {
        (StatValue::UInt64(base), StatValue::UInt64(multiplier)) => {
            let delta = multiplier
                .checked_mul(row_index)
                .ok_or_else(|| "unsigned sequence multiplier overflow".to_string())?;
            base.checked_add(delta)
                .map(StatValue::UInt64)
                .ok_or_else(|| "unsigned sequence value overflow".to_string())
        }
        (StatValue::Int64(base), StatValue::Int64(multiplier)) => {
            let value = i128::from(*base) + i128::from(*multiplier) * i128::from(row_index);
            i64::try_from(value)
                .ok()
                .map(StatValue::Int64)
                .ok_or_else(|| "signed sequence value overflow".to_string())
        }
        _ => Err(format!(
            "unsupported arithmetic sequence base dtype {} and multiplier dtype {}",
            base.dtype().as_str(),
            multiplier.dtype().as_str()
        )),
    }
}

#[cfg(test)]
#[path = "encoded_sequence_tests.rs"]
mod tests;
