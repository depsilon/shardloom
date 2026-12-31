//! Signed key groups in a completed build. A monotone sequence addresses
//! original rows directly. Other groups can address a permutation of valid
//! positions. The join and scan share one immutable directory.

use super::super::{
    native_capacity::{ReservedVec, bytes},
    native_relational_batch::{Batch, Table, failed},
    native_relational_matches::IntegerKey,
};
use super::{
    JoinKeys, Ordinals,
    integer::{BuildSlots, MIN_KEYS},
    rank::{RankPlan, Ranked},
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::{ops::Range, sync::Arc};

#[path = "native_relational_index_ordered.rs"]
mod ordered;
pub(in crate::local_primitives) use ordered::{Marks, UniqueMarks};

/// The only lookup table of a proved sequence. Distinct keys already
/// address their payload by ordinal, including first-occurrence witnesses.
enum OrderedKeys {
    Sparse(ReservedVec<i64>),
    Ranked(Ranked),
}

impl OrderedKeys {
    fn bytes(&self) -> Result<u64> {
        match self {
            Self::Sparse(keys) => bytes::<i64>(keys.values.capacity()),
            Self::Ranked(keys) => keys.retained_bytes(),
        }
    }

    fn bounds(&self) -> (i64, i64) {
        match self {
            Self::Ranked(keys) => keys.bounds(),
            Self::Sparse(keys) => {
                let first = keys.values[0];
                let last = keys.values[keys.values.len() - 1];
                (first.min(last), first.max(last))
            }
        }
    }

    fn entry(&self, key: i64) -> Option<usize> {
        let keys = match self {
            Self::Ranked(keys) => return keys.entry(key),
            Self::Sparse(keys) => &keys.values,
        };
        if keys[0] < keys[keys.len() - 1] {
            keys.binary_search(&key).ok()
        } else {
            keys.binary_search_by(|v| key.cmp(v)).ok()
        }
    }
}

enum Starts {
    Identity,
    Wide(ReservedVec<usize>),
    Compact {
        offsets: ReservedVec<u32>,
        hot: ordered::Hot,
    },
}

impl Starts {
    fn bytes(&self) -> Result<u64> {
        match self {
            Self::Identity => Ok(0),
            Self::Wide(offsets) => bytes::<usize>(offsets.values.capacity()),
            Self::Compact { offsets, .. } => bytes::<u32>(offsets.values.capacity()),
        }
    }
}

enum Layout {
    // Exact key -> first-occurrence ordinal. Each summary has one value
    // per distinct key, with no implication about the input's row order.
    Summary {
        slots: BuildSlots,
        bounds: (i64, i64),
    },
    Positioned {
        keys: Ranked,
        starts: ReservedVec<u32>,
        positions: ReservedVec<u32>,
    },
    Ordered {
        keys: OrderedKeys,
        starts: Starts,
    },
}

pub(crate) struct Runs {
    layout: Layout,
    count: usize,
    rows: usize,
}

impl Runs {
    pub(super) fn summary(slots: BuildSlots, count: usize, bounds: (i64, i64)) -> JoinKeys {
        JoinKeys::Runs(Arc::new(Self {
            count,
            rows: count,
            layout: Layout::Summary { slots, bounds },
        }))
    }

    pub(super) fn physically_ordered(&self) -> bool {
        matches!(self.layout, Layout::Ordered { .. })
    }

    pub(super) fn positioned(
        keys: Ranked,
        starts: ReservedVec<u32>,
        positions: ReservedVec<u32>,
    ) -> JoinKeys {
        JoinKeys::Runs(Arc::new(Self {
            count: starts.values.len(),
            rows: positions.values.len(),
            layout: Layout::Positioned {
                keys,
                starts,
                positions,
            },
        }))
    }

    pub(super) fn positions(&self) -> Option<&[u32]> {
        match &self.layout {
            Layout::Positioned { positions, .. } => Some(&positions.values),
            _ => None,
        }
    }

    pub(in super::super) fn len(&self) -> usize {
        self.count
    }

    pub(super) fn has_duplicates(&self) -> bool {
        self.rows > self.len()
    }

    pub(super) fn counted_hot_runs(&self) -> Option<(u64, u64)> {
        match &self.layout {
            Layout::Ordered {
                starts: Starts::Compact { hot, .. },
                ..
            } => Some((hot.groups, hot.rows)),
            _ => None,
        }
    }

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    pub(super) fn retained_bytes(&self) -> Result<u64> {
        match &self.layout {
            Layout::Summary { slots, .. } => bytes::<u32>(slots.capacity()),
            Layout::Positioned {
                keys,
                starts,
                positions,
            } => {
                let offsets = bytes::<u32>(positions.values.capacity())?;
                keys.retained_bytes()?
                    .checked_add(bytes::<u32>(starts.values.capacity())?)
                    .and_then(|n| n.checked_add(offsets))
                    .ok_or_else(super::failed)
            }
            Layout::Ordered { keys, starts } => keys
                .bytes()?
                .checked_add(starts.bytes()?)
                .ok_or_else(super::failed),
        }
    }

    pub(in super::super) fn bounds(&self) -> (i64, i64) {
        match &self.layout {
            Layout::Summary { bounds, .. } => *bounds,
            Layout::Ordered { keys, .. } => keys.bounds(),
            Layout::Positioned { keys, .. } => keys.bounds(),
        }
    }

    /// Membership needs just the bit. Only a consumer of a physical
    /// row or a summary needs to resolve its ordinal.
    pub(in super::super) fn contains(&self, key: i64) -> bool {
        match &self.layout {
            Layout::Ordered {
                keys: OrderedKeys::Ranked(keys),
                ..
            }
            | Layout::Positioned { keys, .. } => keys.contains(key),
            Layout::Ordered { keys, .. } => keys.entry(key).is_some(),
            Layout::Summary { slots, .. } => slots.entry(key).is_some(),
        }
    }

    pub(in super::super) fn entry(&self, key: i64) -> Option<usize> {
        match &self.layout {
            Layout::Ordered { keys, .. } => keys.entry(key),
            Layout::Positioned { keys, .. } => keys.entry(key),
            Layout::Summary { slots, .. } => slots.entry(key),
        }
    }

    pub(in super::super) fn first(&self, entry: usize) -> usize {
        let start = self.start(entry);
        self.positions().map_or(start, |rows| rows[start] as usize)
    }

    fn start(&self, entry: usize) -> usize {
        match &self.layout {
            Layout::Summary { .. } => entry,
            Layout::Positioned { starts, .. } => starts.values[entry] as usize,
            Layout::Ordered { starts, .. } => match starts {
                Starts::Identity => entry,
                Starts::Wide(offsets) => offsets.values[entry],
                Starts::Compact { offsets, .. } => offsets.values[entry] as usize,
            },
        }
    }

    pub(in super::super) fn range(&self, entry: usize) -> Option<Range<usize>> {
        if entry >= self.len() {
            return None;
        }
        let end = if entry + 1 == self.len() {
            self.rows
        } else {
            self.start(entry + 1)
        };
        Some(self.start(entry)..end)
    }
}

/// Joins certify the complete build before publishing a directory. Groups
/// checkpoint the same proof at each batch and retain every distinct key.
#[derive(Clone, Copy, Default)]
pub(in super::super) struct Sequence {
    first: Option<i64>,
    last: i64,
    keys: usize,
    rows: usize,
}

impl Sequence {
    pub(in super::super) fn distinct_keys(&self) -> usize {
        self.keys
    }

    pub(in super::super) fn last_key(&self) -> Option<i64> {
        self.first.map(|_| self.last)
    }

    pub(in super::super) fn descending(&self) -> bool {
        self.first.is_some_and(|first| self.last < first)
    }

    /// A repeated key extends the preceding range. A reversal invalidates
    /// the entire prefix. An existence join stores only the first position.
    pub(in super::super) fn observe(&mut self, value: i64) -> Option<bool> {
        if let Some(first) = self.first {
            if value == self.last {
                return Some(false);
            }
            if (self.last > first && value < self.last) || (self.last < first && value > self.last)
            {
                return None;
            }
        } else {
            self.first = Some(value);
        }
        self.keys += 1;
        self.last = value;
        Some(true)
    }

    /// Append a proven sequence of distinct group or witness keys. A shared
    /// boundary may occur once in each input. A direction change within
    /// either sequence or across the boundary requires exact index lookup.
    pub(in super::super) fn append_unique(&mut self, next: &Self) -> Option<bool> {
        if self.rows != 0 || next.rows != 0 {
            return None;
        }
        self.append_keys(next)
    }

    /// Both ranges have checked every row and retained their duplicates.
    /// Combine only their distinct-key proofs, keeping both row counts.
    pub(in super::super) fn append_rows(&mut self, next: &Self) -> bool {
        let Some(rows) = self.rows.checked_add(next.rows) else {
            return false;
        };
        if self.append_keys(next).is_none() {
            return false;
        }
        self.rows = rows;
        true
    }

    fn append_keys(&mut self, next: &Self) -> Option<bool> {
        let Some(first) = next.first else {
            return Some(false);
        };
        let mut joined = *self;
        let shared = !joined.observe(first)?;
        if next.keys > 1 {
            joined.observe(next.last)?;
            joined.keys = joined.keys.checked_add(next.keys - 2)?;
        }
        *self = joined;
        Some(shared)
    }

    pub(in super::super) fn extend(
        &mut self,
        batch: &Batch,
        start: usize,
        end: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        self.extend_recording(batch, start, end, context, None)
    }

    pub(in super::super) fn extend_recording(
        &mut self,
        batch: &Batch,
        start: usize,
        end: usize,
        context: &NativeExecutionContext<'_>,
        marks: Option<&mut Option<Marks>>,
    ) -> Result<bool> {
        if end <= start || batch.array.len() != end - start || start != self.rows {
            return Err(failed("ordered join keys lost their retained row boundary"));
        }
        let Some(key) = IntegerKey::bind(batch)? else {
            return Ok(false);
        };
        if let Some(marks) = marks
            && let Some(page) = Marks::prepare(marks, &key, start, end, context)?
        {
            return self.scan(&key, end, context, |value, row| page.record(value, row));
        }
        self.scan(&key, end, context, |_, _| true)
    }

    fn scan(
        &mut self,
        key: &IntegerKey<'_>,
        end: usize,
        context: &NativeExecutionContext<'_>,
        mut record: impl FnMut(i64, usize) -> bool,
    ) -> Result<bool> {
        for local in 0..end - self.rows {
            if local.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(value) = key.value(local) else {
                return Ok(false);
            };
            match self.observe(value) {
                None => return Ok(false),
                Some(true) if !record(value, self.rows + local) => return Ok(false),
                Some(_) => {}
            }
        }
        self.rows = end;
        Ok(true)
    }

    pub(in super::super) fn completed(
        &self,
        right: &Table,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        if self.rows != right.rows() {
            return Ok(None);
        }
        self.finish(self.rows, context, |publish| {
            #[cfg(all(test, debug_assertions))]
            super::super::native_relational_observation::record(|counts| {
                counts.join_ordered_replayed_rows += self.rows as u64;
            });
            let mut previous = None;
            for (start, batch) in right.batches() {
                let key = IntegerKey::bind(batch)?
                    .ok_or_else(|| failed("ordered join key representation changed"))?;
                for i in 0..batch.array.len() {
                    if i.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    let value = key
                        .value(i)
                        .ok_or_else(|| failed("ordered join key became null"))?;
                    if previous != Some(value) {
                        publish(value, start + i)?;
                        previous = Some(value);
                    }
                }
            }
            Ok(())
        })
    }

    pub(in super::super) fn completed_unique(
        &self,
        keys: impl ExactSizeIterator<Item = i64>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<JoinKeys>> {
        if keys.len() != self.keys {
            return Err(failed("ordered witness count changed before seal"));
        }
        self.finish(self.keys, context, |publish| {
            for (position, key) in keys.enumerate() {
                if position.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                publish(key, position)?;
            }
            Ok(())
        })
    }

    fn finish(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        visit: impl FnOnce(&mut dyn FnMut(i64, usize) -> Result<()>) -> Result<()>,
    ) -> Result<Option<JoinKeys>> {
        context.check_cancelled()?;
        if self.keys == 0 {
            return Ok(None);
        }
        let first = self
            .first
            .ok_or_else(|| failed("ordered join build lost its first key"))?;
        if self.keys == rows
            && let Some(order) = Ordinals::spanning(first, self.last, rows)
        {
            return Ok(Some(JoinKeys::Consecutive(order, rows)));
        }
        // Only a stored directory needs to earn its reservation. The
        // completed interval above already maps a key to its row.
        if self.keys < MIN_KEYS {
            return Ok(None);
        }
        let memory = context.memory();
        let starts_bytes = if self.keys == rows {
            0
        } else {
            bytes::<usize>(self.keys)?
        };
        let (plan, mut lease) =
            RankPlan::reserve_ordered(memory, first, self.last, self.keys, starts_bytes)?;
        let mut starts = if starts_bytes == 0 {
            None
        } else {
            Some(ReservedVec::from_admitted(
                lease.split(starts_bytes)?,
                self.keys,
            )?)
        };
        let mut keys = match plan {
            Some(rank) => OrderedKeys::Ranked(rank.allocate(lease)?),
            None => OrderedKeys::Sparse(ReservedVec::from_admitted(lease, self.keys)?),
        };
        let mut count = 0;
        visit(&mut |key, start| {
            if count >= self.keys || start >= rows || (self.keys == rows && start != count) {
                return Err(failed("ordered join gained an unexpected key"));
            }
            match &mut keys {
                OrderedKeys::Ranked(rank) => rank.record(key)?,
                OrderedKeys::Sparse(values) => values.values.push(key),
            }
            if let Some(starts) = &mut starts {
                starts.values.push(start);
            }
            count += 1;
            Ok(())
        })?;
        if count != self.keys {
            return Err(failed("ordered join lost a distinct key"));
        }
        if let OrderedKeys::Ranked(rank) = &mut keys {
            rank.finish(count, context)?;
        }
        Ok(Some(JoinKeys::Runs(Arc::new(Runs {
            layout: Layout::Ordered {
                keys,
                starts: starts.map_or(Starts::Identity, Starts::Wide),
            },
            count,
            rows,
        }))))
    }
}
