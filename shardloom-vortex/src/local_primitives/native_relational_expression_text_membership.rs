//! A disjunction of equality tests on the same text value is a small
//! membership test. Hold only references to the bound literals. The one
//! common expression still runs on the full live input, before any match.

use super::{
    ArrayRef, BinaryOp, ComparisonOp, DType, Expression, KeyColumn, Kind, NativeExecutionContext,
    Result, Value, failed, keys, scalar::Function,
};
use vortex::array::scalar::ScalarValue;

#[cfg(test)]
#[path = "native_relational_expression_text_membership_tests.rs"]
mod tests;

const LIMIT: usize = 32;

#[derive(Default)]
struct Alternatives<'a> {
    common: Option<&'a Expression>,
    texts: [&'a [u8]; LIMIT],
    count: usize,
    contains_null: bool,
}

impl<'a> Alternatives<'a> {
    fn collect(&mut self, expression: &'a Expression, remaining: &mut usize) -> Option<()> {
        *remaining = remaining.checked_sub(1)?;
        let (left, right) = match &expression.kind {
            Kind::Binary(left, BinaryOp::Or, right) => {
                self.collect(left, remaining)?;
                return self.collect(right, remaining);
            }
            Kind::Compare(left, ComparisonOp::Eq, right) => (left.as_ref(), right.as_ref()),
            _ => return None,
        };
        let (item, literal) = match (&left.kind, &right.kind) {
            (_, Kind::Literal(value)) => (left, value),
            (Kind::Literal(value), _) => (right, value),
            _ => return None,
        };
        if !matches!(item.dtype, DType::Utf8(_))
            || !matches!(
                &item.kind,
                Kind::Column(_)
                    | Kind::Function {
                        function: Function::Substr
                            | Function::Left
                            | Function::Right
                            | Function::Trim
                            | Function::Lower
                            | Function::Upper,
                        ..
                    }
            )
        {
            return None;
        }
        if let Some(first) = self.common {
            if !first.same_expression(item) {
                return None;
            }
        } else {
            self.common = Some(item);
        }
        match literal.value() {
            Some(ScalarValue::Utf8(value)) => {
                *self.texts.get_mut(self.count)? = value.as_str().as_bytes();
                self.count += 1;
            }
            None if matches!(literal.dtype(), DType::Utf8(_) | DType::Null) => {
                self.contains_null = true;
            }
            _ => return None,
        }
        Some(())
    }

    fn bind(expression: &'a Expression) -> Option<Self> {
        let mut alternatives = Self::default();
        let mut remaining = LIMIT * 2 - 1;
        alternatives.collect(expression, &mut remaining)?;
        Some(alternatives)
    }
}

pub(super) fn evaluate(
    expression: &Expression,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    completed: Option<&super::Completed<'_>>,
) -> Result<Option<ArrayRef>> {
    if completed.is_some() && expression.has_descendant_reuse() {
        return Ok(None);
    }
    let Some(alternatives) = Alternatives::bind(expression) else {
        return Ok(None);
    };
    let Some(common) = alternatives.common else {
        return Ok(None);
    };
    let array = common.evaluate_in_scope(input, context, completed)?;
    let KeyColumn::Variable(values) = keys(&array, context)? else {
        return Err(failed("text comparison lost its bound UTF8 owner"));
    };
    #[cfg(all(test, debug_assertions))]
    super::super::native_relational_observation::record(|counts| {
        counts.expression_text_membership_batches += 1;
    });
    let candidates = &alternatives.texts[..alternatives.count];
    expression
        .build(input.len(), context, |row| {
            Ok(match values.utf8_bytes_at(row)? {
                None => Value::Null,
                Some(text) if candidates.contains(&text) => Value::Bool(true),
                Some(_) if alternatives.contains_null => Value::Null,
                Some(_) => Value::Bool(false),
            })
        })
        .map(Some)
}
