//! Short, exact decimal partials for the same ordered aggregate. A bound
//! on every possible prefix protects both narrow arithmetic and the point
//! at which the ordinary total would first widen.
use super::{DecimalDType, GroupOrdinals, KeyColumn, NativeExecutionContext, Result, failed};
use crate::local_primitives::{
    native_decimal_reduce::Total,
    native_relational_keys::{Cell, DecimalColumn},
};
use vortex::array::scalar::DecimalValue;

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
    context.check_cancelled()?;
    if let KeyColumn::Decimal(input) = values
        && values.len() == ordinals.len()
        && index < width
        && totals.len().is_multiple_of(width)
        && input.storage().buffer_handle().is_on_host()
        // A partial bypasses Total::add. Prove the Decimal128 metadata
        // once, or preserve the original first non-null diagnostic.
        && crate::native_payload_schema::admitted_decimal(source)
        && let Some(maximum) = input.maximum_coefficient(source)
    {
        let mut output = Output {
            totals,
            width,
            index,
        };
        let valid = input.validity();
        let mask = (!valid.all_true()).then_some(valid);
        // Bind physical storage once for this delivery. The same typed view
        // feeds bounded partials and ordered additions, including short tails.
        return vortex::array::match_each_decimal_value_type!(input.storage().values_type(), |D| {
            let buffer = input.storage().buffer::<D>();
            let read = |row| {
                if mask.is_some_and(|valid| !valid.value(row)) {
                    return Ok(None);
                }
                DecimalColumn::coefficient(DecimalValue::from(buffer[row]), maximum).map(Some)
            };
            output.reduce(ordinals, source, maximum, context, read)
        });
    }

    // Other value owners (including null-only columns) still require the
    // logical cell check at the original row.
    for row in 0..ordinals.len() {
        if row.is_multiple_of(ROWS) {
            context.check_cancelled()?;
        }
        match values.raw_cell(row)? {
            Cell::Null => {}
            Cell::Decimal(value, dtype) if dtype == source => {
                observe_computation!(also_debug; decimal_sequential_adds += 1);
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

    fn reduce(
        &mut self,
        ordinals: &GroupOrdinals<'_>,
        source: DecimalDType,
        maximum: u128,
        context: &NativeExecutionContext<'_>,
        read: impl Fn(usize) -> Result<Option<i128>>,
    ) -> Result<()> {
        let groups = self.totals.len() / self.width;
        let mut start = 0;
        while start < ordinals.len() && groups <= GROUPS {
            context.check_cancelled()?;
            let end = start.saturating_add(ROWS).min(ordinals.len());
            let n = end - start;
            let (limit, bound) = match maximum.checked_mul(n as u128) {
                Some(bound) if bound <= i128::MAX as u128 => (maximum, bound),
                _ => (COEFFICIENT_LIMIT, COEFFICIENT_LIMIT * n as u128),
            };
            if !(0..groups).all(|g| self.total(g).admits_partial(bound, n)) {
                break;
            }
            if let Some((row, value)) = self.consume(ordinals, start..end, groups, limit, &read)? {
                // The prefix is already committed. This coefficient can
                // promote the state. Do not fetch or validate it twice.
                self.total(ordinals.at(row)).add(value, source)?;
                observe_computation!(also_debug; decimal_sequential_adds += 1);
                start = row + 1;
                break;
            }
            start = end;
        }

        // More groups than stack slots or a potentially widening total
        // requires ordered updates. Keep borrowing the same physical values.
        for row in start..ordinals.len() {
            if row.is_multiple_of(ROWS) {
                context.check_cancelled()?;
            }
            if let Some(value) = read(row)? {
                self.total(ordinals.at(row)).add(value, source)?;
                observe_computation!(also_debug; decimal_sequential_adds += 1);
            }
        }
        Ok(())
    }

    fn consume(
        &mut self,
        ordinals: &GroupOrdinals<'_>,
        rows: std::ops::Range<usize>,
        groups: usize,
        limit: u128,
        read: impl Fn(usize) -> Result<Option<i128>>,
    ) -> Result<Option<(usize, i128)>> {
        let mut partials = [Partial::default(); GROUPS];
        let mut result = Ok(None);
        for row in rows.clone() {
            let value = match read(row) {
                Ok(None) => continue,
                Ok(Some(value)) if value.unsigned_abs() <= limit => value,
                Ok(Some(value)) => {
                    result = Ok(Some((row, value)));
                    break;
                }
                Err(error) => {
                    result = Err(error);
                    break;
                }
            };
            let partial = &mut partials[ordinals.at(row)];
            // Every lane, intermediate combination and group total is
            // bounded by the admitted absolute sum for this entire block.
            partial.sums[row % LANES] += value;
            partial.count += 1;
        }
        // If the input is malformed, commit the valid prefix in the same
        // states as ordered single-value updates before returning its error.
        for (group, partial) in partials[..groups].iter().enumerate() {
            if partial.count != 0 {
                self.total(group)
                    .merge_partial(partial.sums.iter().sum(), partial.count)?;
                observe_computation!(also_debug; decimal_block_merges += 1);
                observe_computation!(decimal_block_values += partial.count);
            }
        }
        let next = result?;
        observe_computation!(also_debug; decimal_block_rows += (next.map_or(rows.end, |(row, _)| row) - rows.start) as u64);
        Ok(next)
    }
}

#[cfg(test)]
#[path = "native_relational_aggregate_decimal_block_tests.rs"]
mod tests;
