//! Short, exact decimal partials for the same ordered aggregate. A bound
//! on every possible prefix protects both narrow arithmetic and the point
//! at which the ordinary total would first widen.
use super::{DecimalDType, GroupOrdinals, KeyColumn, NativeExecutionContext, Result, failed};
use crate::local_primitives::{
    native_decimal_reduce::Total,
    native_relational_keys::{Cell, DecimalColumn},
};

const ROWS: usize = 1024;
const GROUPS: usize = 8;
const LANES: usize = 4;
// A wide declared precision need not preclude a narrow block. This limit
// leaves almost half the signed range for an existing group total.
const COEFFICIENT_LIMIT: u128 = (1 << 126) / ROWS as u128;

#[derive(Default, Clone, Copy)]
struct Partial {
    sums: [i128; LANES],
    count: u64,
}

pub(super) fn accumulate(
    totals: &mut [Total],
    ordinals: &GroupOrdinals<'_>,
    values: &KeyColumn,
    width: usize,
    index: usize,
    source: DecimalDType,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let mut start = 0;
    if let KeyColumn::Decimal(input) = values
        && ordinals.len() >= 128
        && values.len() == ordinals.len()
        && index < width
        && totals.len().is_multiple_of(width)
        && totals.len() / width <= GROUPS
        && let Some(maximum) = input.maximum_coefficient(source)
    {
        let mut output = Output {
            totals,
            width,
            index,
        };
        let groups = output.totals.len() / width;
        while start < ordinals.len() {
            context.check_cancelled()?;
            let end = start.saturating_add(ROWS).min(ordinals.len());
            let n = end - start;
            let (limit, bound) = match maximum.checked_mul(n as u128) {
                Some(bound) if bound <= i128::MAX as u128 => (maximum, bound),
                _ => (COEFFICIENT_LIMIT, COEFFICIENT_LIMIT * n as u128),
            };
            if !(0..groups).all(|g| output.total(g).admits_partial(bound, n)) {
                break;
            }
            if let Some((row, value)) =
                output.consume(input, ordinals, start..end, groups, limit)?
            {
                // The preceding prefix has been committed. This coefficient
                // may promote the state, including before later cancellation.
                output.total(ordinals.at(row)).add(value, source)?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|work| {
                    work.decimal_sequential_adds += 1;
                });
                start = row + 1;
                break;
            }
            start = end;
        }
    }
    // Continue at the first unconsumed row. Keep the original per-value
    // admission and error order for every remaining row.
    for row in start..ordinals.len() {
        if row.is_multiple_of(ROWS) {
            context.check_cancelled()?;
        }
        match values.raw_cell(row)? {
            Cell::Null => {}
            Cell::Decimal(value, dtype) if dtype == source => {
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|work| {
                    work.decimal_sequential_adds += 1;
                });
                totals[ordinals.at(row) * width + index].add(value, source)?;
            }
            _ => return Err(failed("decimal aggregate input domain changed")),
        }
    }
    Ok(())
}

struct Output<'a> {
    totals: &'a mut [Total],
    width: usize,
    index: usize,
}

impl Output<'_> {
    fn total(&mut self, group: usize) -> &mut Total {
        &mut self.totals[group * self.width + self.index]
    }

    fn consume(
        &mut self,
        input: &DecimalColumn,
        ordinals: &GroupOrdinals<'_>,
        rows: std::ops::Range<usize>,
        groups: usize,
        limit: u128,
    ) -> Result<Option<(usize, i128)>> {
        let mut partials = [Partial::default(); GROUPS];
        let result = input.visit_coefficients(rows.clone(), limit, |row, value| {
            let partial = &mut partials[ordinals.at(row)];
            // Every lane, intermediate combination and group total is
            // bounded by the admitted absolute sum for this entire block.
            partial.sums[row % LANES] += value;
            partial.count += 1;
        });
        // If the input is malformed, commit the valid prefix in the same
        // states as ordered single-value updates before returning its error.
        for (group, partial) in partials[..groups].iter().enumerate() {
            if partial.count != 0 {
                self.total(group)
                    .merge_partial(partial.sums.iter().sum(), partial.count)?;
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|work| {
                    work.decimal_block_merges += 1;
                });
            }
        }
        let next = result?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|work| {
            let end = next.map_or(rows.end, |(row, _)| row);
            work.decimal_block_rows += (end - rows.start) as u64;
        });
        Ok(next)
    }
}

#[cfg(test)]
#[path = "native_relational_aggregate_decimal_block_tests.rs"]
mod tests;
