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
            let Some(bound) = maximum.checked_mul(n as u128) else {
                break;
            };
            if !(0..groups).all(|g| output.total(g).admits_partial(bound, n)) {
                break;
            }
            output.consume(input, ordinals, start..end, groups)?;
            start = end;
        }
    }
    // Only a complete block advances start. Keep the original per-value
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
    ) -> Result<()> {
        let mut partials = [Partial::default(); GROUPS];
        let result = input.visit_coefficients(rows.clone(), |row, value| {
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
        result?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|work| {
            work.decimal_block_rows += rows.len() as u64;
        });
        Ok(())
    }
}

#[cfg(test)]
#[path = "native_relational_aggregate_decimal_block_tests.rs"]
mod tests;
