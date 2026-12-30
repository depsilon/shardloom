//! One source-coordinate selection for filters and lazy branch evaluation.

use super::{
    ArrayRef, ChunkedArray, Expression, IntoArray, NativeExecutionContext, ReservedVec, Result,
    Value, cast, failed, keys, parent_validity, take_indices, vortex_error,
};
use crate::local_primitives::{
    native_local_selection::LocalSelection,
    native_payload,
    native_relational_batch::{IndexInput, take_column},
};

impl Expression {
    pub(in crate::local_primitives) fn apply_filter(
        &self,
        fields: &[(String, super::DType)],
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let rows = self.filter_rows(array, context)?;
        rows.for_each_batch(array, fields, array.len().max(1), context, consume)
    }

    pub(in crate::local_primitives) fn filter_rows(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<LocalSelection> {
        self.filter_matches(input, context, false)
    }

    /// Existence still evaluates the full admitted expression. Even a late
    /// error must propagate before we select only the first matching row.
    pub(in crate::local_primitives) fn filter_matches(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        first_only: bool,
    ) -> Result<LocalSelection> {
        let mask = self.filter_mask(input, context)?;
        if first_only {
            context.check_cancelled()?;
            let range = mask.first().map_or(0..0, |row| row..row + 1);
            return Ok(LocalSelection::run(mask.len(), range));
        }
        LocalSelection::from_mask(&mask, context)
    }

    pub(in crate::local_primitives) fn filter_mask(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<vortex::mask::Mask> {
        if let Some(recipe) = self.filter_recipe() {
            return recipe.evaluate_mask(input, context);
        }
        // General expressions still finish evaluating every live row.
        super::true_mask(&self.evaluate(input, context)?, context)
    }

    pub(super) fn select(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        yes: &Expression,
        no: &Expression,
        selected: LocalSelection,
    ) -> Result<ArrayRef> {
        if input.is_empty() {
            return self.build(0, context, |_| Ok(Value::Null));
        }
        let evaluate = |expression: &Expression, batch: &ArrayRef| {
            cast(&expression.evaluate(batch, context)?, &self.dtype, context)
        };
        if let Some(range) = selected.run_bounds()
            && (range.is_empty() || range.len() == input.len())
        {
            let branch = if range.is_empty() { no } else { yes };
            return take_column(&evaluate(branch, input)?, None, &self.dtype, context);
        }

        // Preserve evaluation and error order, even when the false rows lead.
        let remaining = selected.complement(context)?;
        let mut arrays = ReservedVec::new(context.memory())?;
        arrays.reserve(2)?;
        for (expression, rows) in [(yes, &selected), (no, &remaining)] {
            let batch = rows.select(input, context)?;
            arrays.values.push(evaluate(expression, &batch)?);
        }
        let restore = if let (Some(yes), Some(_)) = (selected.run_bounds(), remaining.run_bounds())
        {
            if yes.start != 0 {
                arrays.values.swap(0, 1);
            }
            None
        } else {
            // Branches are in source order internally. Count preceding
            // true rows once instead of saving (branch, offset) per row.
            let mut accepted = 0;
            Some(take_indices(
                input.len(),
                input.len(),
                false,
                context,
                |row| {
                    let index = if selected.get(accepted) == Some(row) {
                        accepted += 1;
                        accepted - 1
                    } else {
                        selected.len() + (row - accepted)
                    };
                    Ok(Some(index))
                },
            )?)
        };
        drop((selected, remaining));
        let (arrays, _ownership) = arrays.into_parts();
        let values = ChunkedArray::try_new(arrays, self.dtype.clone())
            .map_err(vortex_error)?
            .into_array();
        take_column(
            &values,
            IndexInput::optional(restore.as_ref()),
            &self.dtype,
            context,
        )
    }

    pub(super) fn coalesce(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        expressions: &[Expression],
    ) -> Result<ArrayRef> {
        if input.is_empty() || expressions.is_empty() {
            return self.build(input.len(), context, |_| Ok(Value::Null));
        }
        let mut remaining = LocalSelection::all(input.len());
        let mut arrays = ReservedVec::new(context.memory())?;
        let mut positions = ReservedVec::new(context.memory())?;
        let mut total = 0usize;
        for (operand, expression) in expressions.iter().enumerate() {
            let selected = remaining.select(input, context)?;
            let array = cast(
                &expression.evaluate(&selected, context)?,
                &self.dtype.as_nullable(),
                context,
            )?;
            drop(selected);
            let next = missing_rows(&remaining, &array, context)?;
            // While the only unresolved rows are a suffix, completed chunks
            // can stay in input order. The last operand owns any final nulls.
            if positions.values.is_empty() {
                debug_assert_eq!(remaining.run_bounds(), Some(total..input.len()));
                if next.is_empty() || operand + 1 == expressions.len() {
                    if arrays.values.is_empty() {
                        drop((remaining, next));
                        return take_column(&array, None, &self.dtype, context);
                    }
                    arrays.push(array)?;
                    break;
                }
                if next.len() == remaining.len() {
                    continue;
                }
                if let Some(suffix) = next.run_bounds()
                    && suffix.end == input.len()
                {
                    let count = remaining.len() - suffix.len();
                    arrays.push(array.slice(0..count).map_err(vortex_error)?)?;
                    total = suffix.start;
                    remaining = next;
                    continue;
                }
                positions.reserve(input.len())?;
                positions.values.resize(input.len(), MISSING);
                for (row, slot) in positions.values[..total].iter_mut().enumerate() {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    *slot = row;
                }
            } else if next.len() == remaining.len() {
                continue;
            }
            let end = total
                .checked_add(array.len())
                .ok_or_else(|| failed("coalesce cardinality overflow"))?;
            record_contributions(&remaining, &next, total, &mut positions.values, context)?;
            total = end;
            arrays.push(array)?;
            remaining = next;
            if remaining.is_empty() {
                break;
            }
        }
        drop(remaining);
        let (arrays, _ownership) = arrays.into_parts();
        let values = ChunkedArray::try_new(arrays, self.dtype.as_nullable())
            .map_err(vortex_error)?
            .into_array();
        if positions.values.is_empty() {
            return take_column(&values, None, &self.dtype, context);
        }
        let indices = take_indices(
            values.len(),
            input.len(),
            self.dtype.is_nullable(),
            context,
            |row| {
                let index = positions.values[row];
                Ok((index != MISSING).then_some(index))
            },
        )?;
        drop(positions);
        take_column(&values, &indices, &self.dtype, context)
    }
}

// A checked chunk length always exceeds its last live index. Reserve the
// impossible index for a NULL, keeping each restore position one word wide.
const MISSING: usize = usize::MAX;

fn record_contributions(
    remaining: &LocalSelection,
    next: &LocalSelection,
    start: usize,
    positions: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let mut missing = 0;
    for (index, row) in remaining.iter().enumerate() {
        if index.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        if next.get(missing) == Some(row) {
            missing += 1;
        } else {
            positions[row] = start + index;
        }
    }
    Ok(())
}

fn missing_rows(
    rows: &LocalSelection,
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<LocalSelection> {
    if array.len() != rows.len() {
        return Err(failed("coalesce operand changed its selected row count"));
    }
    if native_payload::is_nested(array.dtype()) {
        let valid = parent_validity(array, context)?;
        rows.retain(context, |index| Ok(!valid.value(index)))
    } else {
        let column = keys(array, context)?;
        rows.retain(context, |index| column.is_null(index))
    }
}
