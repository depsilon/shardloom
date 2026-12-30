// SPDX-License-Identifier: Apache-2.0
//! A group can be discarded only after every contribution has merged.
//! Reuse the bound predicate and ordinary finalizer on the same group
//! owner. A gap in a page needs positions, a single run only endpoints.

use super::{
    Aggregate, ArrayRef, DType, Function, NativeExecutionContext, Nullability, PType, Program,
    Result, SharedRef, Spec, failed, output::Total,
};
use crate::local_primitives::{
    native_local_selection::LocalSelection,
    native_relational_expression::{Expression, Threshold, compare},
    native_relational_keys::compare_float_keys,
    native_relational_order::Rows,
};
use std::{ops::Range, sync::Arc};

#[derive(Clone)]
pub(in crate::local_primitives) struct GroupFilter {
    predicate: Arc<Expression>,
    bound: Option<(Arc<Spec>, usize, Threshold)>,
    #[cfg(all(test, debug_assertions))]
    pages: Arc<crate::local_primitives::native_relational_observation::GroupPages>,
}

impl GroupFilter {
    pub(in crate::local_primitives) fn bind(
        program: &Program,
        predicate: &Arc<Expression>,
        parallel: bool,
    ) -> Option<Self> {
        let bound = Self::threshold(program, predicate);
        // Keep the existing parallel page filter for general expressions.
        if bound.is_none() && !(parallel && program.admits_ordered_completion()) {
            return None;
        }
        Some(Self {
            predicate: Arc::clone(predicate),
            bound,
            #[cfg(all(test, debug_assertions))]
            pages: Arc::default(),
        })
    }

    /// Never skip another fallible finalizer or a key validation. The
    /// only other output slots admitted here are exact, non-null counts.
    fn threshold(
        program: &Program,
        predicate: &Expression,
    ) -> Option<(Arc<Spec>, usize, Threshold)> {
        let recipe = predicate.filter_recipe()?;
        let width = program.groups.len();
        if width == 0
            || program.prefix.is_some()
            || program.fields.len() != width + program.measures.len()
            || width != program.group_names.len()
            || program.plain_measures().is_none()
            || !program.merges_exact_ranges()
            || !program
                .groups
                .iter()
                .all(|(_, t)| matches!(t, DType::Primitive(p, _) if p.is_int()))
        {
            return None;
        }
        let mut bound = None;
        for (slot, measure) in program.measures.iter().enumerate() {
            let (name, dtype) = &program.fields[width + slot];
            if dtype != &measure.dtype {
                return None;
            }
            let count = measure.function == Function::Count
                && *dtype == DType::Primitive(PType::U64, Nullability::NonNullable);
            if let Some(test) = recipe.threshold(name, dtype) {
                if bound.is_some() || !count && !program.admits_total_prefix(width + slot) {
                    return None;
                }
                bound = Some((Arc::clone(&program.spec), slot, test));
            } else if !count {
                return None;
            }
        }
        bound
    }

    #[cfg(all(test, debug_assertions))]
    pub(in crate::local_primitives) fn publish(&self) {
        self.pages.publish();
    }
}

impl Aggregate<'_> {
    pub(in crate::local_primitives) fn finish_filtered(
        &self,
        filter: &GroupFilter,
        ctx: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(test)]
        let _cost = crate::local_primitives::native_relational_grouped_cost::scope(
            crate::local_primitives::native_relational_grouped_cost::Phase::Finalization,
        );
        let count = self
            .groups
            .as_ref()
            .ok_or_else(|| failed("missing completed group owner"))?
            .rows();
        self.finish_group_range(0..count, Some(filter), ctx, batch_rows, consume)
    }

    /// Both a single reduction and a sealed ordered part own their own
    /// coordinates. A shared boundary contributes to its earlier owner.
    pub(super) fn finish_group_range(
        &self,
        range: Range<usize>,
        filter: Option<&GroupFilter>,
        ctx: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let all = Rows::Range {
            first: range.start,
            len: range.len(),
        };
        let Some(filter) = filter else {
            return self.finish_rows(all, ctx, batch_rows, consume);
        };
        let Some((_, slot, test)) = filter.bound.as_ref().filter(|(owner, _, _)| {
            matches!(&self.spec, SharedRef::Shared(actual) if Arc::ptr_eq(owner, actual))
        }) else {
            return self.finish_rows(all, ctx, batch_rows, &mut |array| {
                filter.predicate.apply_filter(&self.spec.fields, &array, ctx, consume)
            });
        };
        let count = self
            .groups
            .as_ref()
            .ok_or_else(|| failed("missing completed group owner"))?
            .rows();
        let measure = &self.spec.measures[*slot];
        let state = self.canonical_slot(*slot);
        let decimal = measure.decimal_source.map(|source| (0, source));
        let counts = matches!(test, Threshold::Unsigned(..))
            .then(|| self.completed_counts(state))
            .transpose()?;
        for start in (range.start..range.end).step_by(batch_rows) {
            let end = start.saturating_add(batch_rows).min(range.end);
            let selection = LocalSelection::from_range(count, start..end, ctx, |group| {
                if let (Threshold::Unsigned(op, limit), Some(column)) = (test, &counts) {
                    return Ok(compare(column.at(group).cmp(limit), *op));
                }
                let value = self.finish_scalar_value(state, group, measure, decimal, ctx)?;
                let total = Total::checked(&measure.dtype, value, false).ok_or_else(|| {
                    failed("completed aggregate differs from its declared result")
                })?;
                match (test, total) {
                    (_, Total::Decimal(None) | Total::Number(None)) => Ok(false),
                    (Threshold::Decimal(op, limit), Total::Decimal(Some(v))) => {
                        Ok(compare(v.cmp(limit), *op))
                    }
                    (Threshold::Float(op, limit), Total::Number(Some(v))) => {
                        Ok(compare(compare_float_keys(v, *limit), *op))
                    }
                    _ => Err(failed("completed aggregate threshold changed type")),
                }
            })?;
            #[cfg(all(test, debug_assertions))]
            filter.pages.page(end - start, selection.len());
            if !selection.is_empty() {
                self.finish_rows(selection.rows(), ctx, batch_rows, consume)?;
            }
        }
        ctx.check_cancelled()
    }
}
