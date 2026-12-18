//! A confirmed (group ordinal, integer) pair can never contribute again.
//! Coverage only shortens the probe. The exact set still owns every pair,
//! its hash, physical type, first occurrence and published payload.

use super::{NativeExecutionContext, Result};
use crate::local_primitives::{
    native_numeric_owner::NativeNumericOwner, native_row_coverage::RowCoverage,
};

pub(in crate::local_primitives) struct Contributions {
    min: i128,
    span: usize,
    groups: usize,
    seen: RowCoverage,
}

impl Contributions {
    fn admit(
        values: &NativeNumericOwner,
        groups: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        // At most one bit per incoming row, capped at 32 KiB. A sparse
        // domain stops the native range inspection as soon as it widens.
        let budget = values.len().min(1 << 18);
        if groups == 0 || groups > budget || budget < 1024 {
            return Ok(None);
        }
        let Some((min, span)) =
            values.bounded_integer_range(budget / groups, context.cancellation())?
        else {
            return Ok(None);
        };
        let Some(seen) = RowCoverage::try_for_domain(span * groups, context)? else {
            return Ok(None);
        };
        Ok(Some(Self {
            min,
            span,
            groups,
            seen,
        }))
    }

    fn slot(&self, group: usize, value: i128) -> Option<usize> {
        // Source bounds are at most 64 bits wide. Every admitted product
        // fits the original budget, even when a later group is much larger.
        let offset = usize::try_from(value - self.min).ok()?;
        (group < self.groups && offset < self.span).then(|| group * self.span + offset)
    }

    pub(in crate::local_primitives) fn visit(
        previous: Option<Self>,
        values: &NativeNumericOwner,
        groups: usize,
        context: &NativeExecutionContext<'_>,
        mut group_at: impl FnMut(usize) -> Result<usize>,
        mut resolve: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Option<Self>> {
        if !values.is_integer() {
            return Ok(None);
        }
        let coverage = if let Some(coverage) = previous {
            coverage
        } else {
            let Some(coverage) = Self::admit(values, groups, context)? else {
                return Ok(None);
            };
            coverage
        };
        values.visit_integer(|row, value| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let group = group_at(row)?;
            let Some(value) = value else {
                return Ok(());
            };
            let slot = coverage.slot(group, value);
            if slot.is_some_and(|slot| coverage.seen.contains(slot)) {
                return Ok(());
            }
            if resolve(row)?.is_some()
                && let Some(slot) = slot
            {
                coverage.seen.mark(slot);
            }
            Ok(())
        })?;
        Ok(Some(coverage))
    }
}
