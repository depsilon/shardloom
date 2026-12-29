//! Record membership and duplicate boundaries while proving input order.
//! There is no per-worker probe index. Only a complete, monotone set of
//! ranges may combine its words and offsets into the ordinary join owner.

use super::super::adaptive::HOT_MIN_ROWS;
use super::super::failed;
use super::{
    IntegerKey, JoinKeys, Layout, MIN_KEYS, NativeExecutionContext, OrderedKeys, RankPlan,
    ReservedVec, Result, Runs, Sequence, Starts, bytes,
};
use crate::local_primitives::native_capacity::has_headroom;
use std::sync::Arc;

const WORD: usize = u64::BITS as usize;

#[derive(Default)]
pub(super) struct Hot {
    pub(super) groups: u64,
    pub(super) rows: u64,
}

impl Hot {
    #[inline]
    fn close(&mut self, len: u32) {
        if len as usize >= HOT_MIN_ROWS {
            self.groups += 1;
            self.rows += u64::from(len);
        }
    }
}

pub(in crate::local_primitives) struct Marks {
    first: i64,
    last: i64,
    rows: u32,
    words: ReservedVec<u64>,
    starts: ReservedVec<u32>,
    // Interior runs cannot meet a neighbour. The first and last are
    // counted only at assembly, including runs that span several workers.
    interior: Hot,
}

fn grow<T: Copy>(
    items: &mut ReservedVec<T>,
    needed: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if needed <= items.values.capacity() {
        return Ok(true);
    }
    let capacity = needed.max(items.values.capacity().saturating_mul(2));
    if !has_headroom(context.memory(), bytes::<T>(capacity)?) {
        return Ok(false);
    }
    let Some(mut next) = ReservedVec::try_with_capacity(context.memory(), capacity)? else {
        return Ok(false);
    };
    for block in items.values.chunks(4096) {
        context.check_cancelled()?;
        next.values.extend_from_slice(block);
    }
    *items = next;
    Ok(true)
}

impl Marks {
    /// Endpoints bound scratch space only. Every interior key is still
    /// checked, including validity and both possible order reversals.
    pub(super) fn prepare<'a>(
        slot: &'a mut Option<Self>,
        keys: &IntegerKey<'_>,
        start: usize,
        end: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<&'a mut Self>> {
        if start == 0 {
            // A consecutive build is already proved without a replay.
            // Save the additional storage for ranges with duplicates.
            if end < MIN_KEYS || !(1..16).any(|i| keys.value(i) == keys.value(i - 1)) {
                return Ok(None);
            }
            let Some(first) = keys.value(0) else {
                return Ok(None);
            };
            *slot = Some(Self {
                first,
                last: first,
                rows: 0,
                words: ReservedVec::new(context.memory())?,
                starts: ReservedVec::new(context.memory())?,
                interior: Hot::default(),
            });
        }
        let Some(mut page) = slot.take() else {
            return Ok(None);
        };
        let (Ok(rows), Some(last)) = (u32::try_from(end), keys.value(end - start - 1)) else {
            return Ok(None);
        };
        let Some(span) = page
            .first
            .abs_diff(last)
            .checked_add(1)
            .and_then(|n| usize::try_from(n).ok())
        else {
            return Ok(None);
        };
        // RankPlan admits at most sixteen key slots per distinct key.
        // Even before the count is known, rows are a conservative bound.
        let words = span.div_ceil(WORD);
        let starts = page.starts.values.len() + (end - start);
        if span > end.saturating_mul(16)
            || !grow(&mut page.words, words, context)?
            || !grow(&mut page.starts, starts, context)?
        {
            return Ok(None);
        }
        while page.words.values.len() < words {
            context.check_cancelled()?;
            page.words
                .values
                .resize(words.min(page.words.values.len() + 4096), 0);
        }
        page.last = last;
        page.rows = rows;
        Ok(Some(slot.insert(page)))
    }

    #[inline]
    pub(super) fn record(&mut self, value: i64, row: usize) -> bool {
        // An interior value beyond the endpoint necessarily reverses by
        // the end of this batch. The order proof will discard the page.
        let (Ok(offset), Ok(row)) = (
            usize::try_from(self.first.abs_diff(value)),
            u32::try_from(row),
        ) else {
            return false;
        };
        let Some(word) = self.words.values.get_mut(offset / WORD) else {
            return false;
        };
        *word |= 1_u64 << (offset % WORD);
        let starts = &mut self.starts.values;
        if starts.len() > 1 {
            self.interior.close(row - starts[starts.len() - 1]);
        }
        starts.push(row);
        true
    }
}

/// A witness has already collapsed equal keys. It needs neither duplicate
/// offsets nor payload copies to transfer its membership to the caller.
pub(in crate::local_primitives) struct UniqueMarks {
    order: Sequence,
    words: ReservedVec<u64>,
}

impl Sequence {
    pub(in crate::local_primitives) fn mark_unique(
        &self,
        keys: impl ExactSizeIterator<Item = i64>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<UniqueMarks>> {
        context.check_cancelled()?;
        if keys.len() != self.keys || self.rows != 0 {
            return Err(failed());
        }
        let Some(first) = self.first else {
            return Ok(None);
        };
        if self.keys < MIN_KEYS {
            return Ok(None);
        }
        let Some(plan) = RankPlan::new(first, self.last, self.keys) else {
            return Ok(None);
        };
        let len = plan.words();
        if !has_headroom(context.memory(), bytes::<u64>(len)?) {
            return Ok(None);
        }
        let Some(mut words) = ReservedVec::try_with_capacity(context.memory(), len)? else {
            return Ok(None);
        };
        // Initialize in bounded blocks. Whole missing words are still gaps.
        while words.values.len() < len {
            context.check_cancelled()?;
            words.values.resize(len.min(words.values.len() + 4096), 0);
        }
        for (i, key) in keys.enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let offset = usize::try_from(first.abs_diff(key)).map_err(|_| failed())?;
            let at = offset / WORD;
            if at >= len {
                return Err(failed());
            }
            words.values[at] |= 1_u64 << (offset % WORD);
        }
        Ok(Some(UniqueMarks {
            order: *self,
            words,
        }))
    }

    pub(in crate::local_primitives) fn combine_unique(
        &self,
        pages: &[UniqueMarks],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        context.check_cancelled()?;
        let Some(first) = self.first else {
            return Ok(None);
        };
        // Consecutive keys already have a constant-size index.
        if pages.is_empty()
            || self.rows != 0
            || super::Ordinals::spanning(first, self.last, self.keys).is_some()
        {
            return Ok(None);
        }
        let mut order = Sequence::default();
        for (i, page) in pages.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if order.append_unique(&page.order).is_none() {
                return Ok(None);
            }
        }
        if order.first != self.first || order.last != self.last || order.keys != self.keys {
            return Ok(None);
        }
        let Some(plan) = RankPlan::new(first, self.last, self.keys) else {
            return Ok(None);
        };
        let required = plan.bytes()?;
        if !has_headroom(context.memory(), required) {
            return Ok(None);
        }
        let Some(lease) = context.memory().try_reserve(required)? else {
            return Ok(None);
        };
        let mut keys = plan.allocate(lease)?;
        for page in pages {
            keys.include(
                page.order.first.ok_or_else(failed)?,
                &page.words.values,
                context,
            )?;
        }
        keys.finish(self.keys, context)?;
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.join_combined_witness_keys += self.keys as u64;
        });
        Ok(Some(JoinKeys::Runs(Arc::new(Runs {
            layout: Layout::Ordered {
                keys: OrderedKeys::Ranked(keys),
                starts: Starts::Identity,
            },
            count: self.keys,
            rows: self.keys,
        }))))
    }

    pub(in crate::local_primitives) fn combine_marks(
        &self,
        pages: &[Marks],
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        context.check_cancelled()?;
        if pages.is_empty()
            || self.keys < MIN_KEYS
            || self.keys == rows
            || self.rows != rows
            || u32::try_from(rows).is_err()
        {
            return Ok(None);
        }
        let first = self.first.ok_or_else(failed)?;
        let Some(plan) = RankPlan::new(first, self.last, self.keys) else {
            return Ok(None);
        };
        let key_bytes = plan.bytes()?;
        let total = bytes::<u32>(self.keys)?
            .checked_add(key_bytes)
            .ok_or_else(failed)?;
        if !has_headroom(context.memory(), total) {
            return Ok(None);
        }
        let Some(mut lease) = context.memory().try_reserve(total)? else {
            return Ok(None);
        };
        let mut keys = plan.allocate(lease.split(key_bytes)?)?;
        let mut offsets = ReservedVec::from_admitted(lease, self.keys)?;
        let mut hot = Hot::default();
        let mut base = 0_u32;
        let mut previous = None;
        let mut pending = 0_u32;
        for page in pages {
            context.check_cancelled()?;
            let end = base.checked_add(page.rows).ok_or_else(failed)?;
            let starts = &page.starts.values;
            let shared = previous == Some(page.first);
            if starts.first() != Some(&0)
                || end as usize > rows
                || starts.len() - usize::from(shared) > self.keys - offsets.values.len()
            {
                return Err(failed());
            }
            keys.include(page.first, &page.words.values, context)?;
            for block in starts[usize::from(shared)..].chunks(4096) {
                context.check_cancelled()?;
                offsets.values.extend(block.iter().map(|&pos| pos + base));
            }
            hot.groups += page.interior.groups;
            hot.rows += page.interior.rows;
            if !shared {
                hot.close(pending);
                pending = 0;
            }
            pending += starts.get(1).copied().unwrap_or(page.rows);
            if starts.len() > 1 {
                hot.close(pending);
                pending = page.rows - starts[starts.len() - 1];
            }
            previous = Some(page.last);
            base = end;
        }
        hot.close(pending);
        if base as usize != rows || offsets.values.len() != self.keys || previous != Some(self.last)
        {
            return Err(failed());
        }
        keys.finish(self.keys, context)?;
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.join_ordered_combined_rows += rows as u64;
        });
        Ok(Some(JoinKeys::Runs(Arc::new(Runs {
            layout: Layout::Ordered {
                keys: OrderedKeys::Ranked(keys),
                starts: Starts::Compact { offsets, hot },
            },
            count: self.keys,
            rows,
        }))))
    }
}
