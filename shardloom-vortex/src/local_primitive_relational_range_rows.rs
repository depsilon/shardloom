// SPDX-License-Identifier: Apache-2.0
//! Refine an admitted reduction using only boundaries the reader already
//! exposes. Neither the lane grant nor the number of summaries can change.

use super::{Admission, Schedule};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::{NativeExecutionContext, Result, failed};
use std::ops::Range;

impl Admission {
    fn independent_ranges(&self) -> bool {
        self.schedule == Schedule::Ranges && self.workers > 1 && self.ranges.len() == self.workers
    }

    /// An addressable reader already visits each scan page separately.
    /// Repartition those pages only when all former boundaries are page
    /// boundaries and the largest assignment actually shrinks.
    pub(in crate::local_primitives::prepared_relational) fn balance_pages(
        &mut self,
        block: u64,
        page: usize,
    ) -> u64 {
        if self.independent_ranges() {
            refine_pages(&mut self.ranges, self.rows, block, page as u64)
        } else {
            block
        }
    }

    /// Physical groups and retained batches cannot be split. Their row
    /// counts are in selected source order, even after pruning leaves gaps.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(in crate::local_primitives::prepared_relational) fn balance_groups(
        &mut self,
        lengths: impl ExactSizeIterator<Item = u64> + Clone,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if self.independent_ranges() && lengths.len() > self.workers {
            refine_groups(&mut self.ranges, self.rows, lengths, context)?;
        }
        Ok(())
    }
}

fn refine_pages(ranges: &mut [Range<usize>], rows: u64, block: u64, page: u64) -> u64 {
    if page == 0 || page >= block || !block.is_multiple_of(page) {
        return block;
    }
    let count = ranges.len();
    let Some(first) = ranges.first() else {
        return block;
    };
    let Ok(pages) = usize::try_from(rows.div_ceil(page)) else {
        return block;
    };
    let old_peak = (first.len() as u64).saturating_mul(block).min(rows);
    let new_peak = (pages.div_ceil(count) as u64).saturating_mul(page);
    if pages < count || new_peak >= old_peak {
        return block;
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.scan_range_peak_rows = Some((old_peak, new_peak));
    });
    for (range, next) in ranges.iter_mut().zip(super::equal_ranges(pages, count)) {
        *range = next;
    }
    page
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn refine_groups(
    ranges: &mut [Range<usize>],
    rows: u64,
    lengths: impl ExactSizeIterator<Item = u64> + Clone,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let units = lengths.len();
    let count = ranges.len();
    if ranges.last().map(|r| r.end) != Some(units) {
        return Err(failed("selected groups changed after range admission"));
    }
    let mut prior = lengths.clone().enumerate();
    let mut peak = 0;
    let mut total = 0_u64;
    let mut largest = 0;
    for range in ranges.iter() {
        let mut assigned = 0_u64;
        for (index, len) in prior.by_ref().take(range.len()) {
            if index.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            largest = largest.max(len);
            assigned = assigned
                .checked_add(len)
                .ok_or_else(|| failed("group row count overflow"))?;
        }
        peak = peak.max(assigned);
        total = total
            .checked_add(assigned)
            .ok_or_else(|| failed("source row count overflow"))?;
    }
    if rows != total {
        return Err(failed("selected row count changed after range admission"));
    }
    if peak <= largest.max(rows.div_ceil(count as u64)) {
        return Ok(());
    }
    // For each lane choose the nearer of the two boundaries around its
    // share of remaining work. Reserve at least one unit for each later
    // lane. The first pass proved that every partial sum fits in u64.
    let mut input = lengths.peekable();
    let mut remaining = rows;
    let mut start = 0;
    let mut candidate = 0;
    for (index, range) in ranges.iter_mut().enumerate() {
        let lanes = count - index;
        let stop = units - (lanes - 1);
        let target = remaining.div_ceil(lanes as u64);
        let mut end = start;
        let mut assigned = 0_u64;
        while end < stop {
            if end.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(&len) = input.peek() else {
                return Err(failed("selected group directory ended early"));
            };
            if lanes > 1
                && end > start
                && assigned + len > target
                && (assigned + len).abs_diff(target) >= assigned.abs_diff(target)
            {
                break;
            }
            assigned += len;
            input.next();
            end += 1;
        }
        *range = start..end;
        start = end;
        remaining -= assigned;
        candidate = candidate.max(assigned);
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.group_range_peak_rows = Some((peak, peak.min(candidate)));
    });
    if candidate >= peak {
        // A large, indivisible middle group can make a local choice worse.
        // Ranges is the original equal-unit schedule until this final step.
        for (range, original) in ranges.iter_mut().zip(super::equal_ranges(units, count)) {
            *range = original;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "local_primitive_relational_range_rows_tests.rs"]
mod tests;
