//! Signed key groups in a completed build. A monotone sequence addresses
//! original rows directly. Other groups can address a permutation of valid
//! positions. The join and scan share one immutable directory.

use super::super::{
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_relational_batch::{Batch, Table, failed},
    native_relational_matches::IntegerKey,
};
use super::{
    JoinKeys, Ordinals,
    integer::{BuildSlots, MIN_KEYS},
    rank::Ranked,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use std::{ops::Range, sync::Arc};

struct Run {
    key: i64,
    start: usize,
}

enum Layout {
    // Exact key -> first-occurrence ordinal. Each summary has one value
    // per distinct key, with no implication about the input's row order.
    Summary {
        slots: BuildSlots,
        bounds: (i64, i64),
    },
    Sparse(ReservedVec<Run>),
    Positioned {
        keys: Ranked,
        starts: ReservedVec<u32>,
        positions: ReservedVec<u32>,
    },
    Ranked {
        keys: Ranked,
        starts: Option<ReservedVec<usize>>,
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
        matches!(self.layout, Layout::Sparse(_) | Layout::Ranked { .. })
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

    pub(super) fn rows(&self) -> usize {
        self.rows
    }

    pub(super) fn retained_bytes(&self) -> Result<u64> {
        match &self.layout {
            Layout::Summary { slots, .. } => bytes::<u32>(slots.capacity()),
            Layout::Sparse(owners) => bytes::<Run>(owners.values.capacity()),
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
            Layout::Ranked { keys, starts } => keys
                .retained_bytes()?
                .checked_add(bytes::<usize>(
                    starts.as_ref().map_or(0, |v| v.values.capacity()),
                )?)
                .ok_or_else(super::failed),
        }
    }

    pub(in super::super) fn bounds(&self) -> (i64, i64) {
        match &self.layout {
            Layout::Summary { bounds, .. } => *bounds,
            Layout::Ranked { keys, .. } | Layout::Positioned { keys, .. } => keys.bounds(),
            Layout::Sparse(owners) => {
                let first = owners.values[0].key;
                let last = owners.values[self.len() - 1].key;
                (first.min(last), first.max(last))
            }
        }
    }

    pub(in super::super) fn entry(&self, key: i64) -> Option<usize> {
        let runs = match &self.layout {
            Layout::Ranked { keys, .. } | Layout::Positioned { keys, .. } => {
                return keys.entry(key);
            }
            Layout::Summary { slots, .. } => return slots.entry(key),
            Layout::Sparse(owners) => &owners.values,
        };
        if runs[0].key < runs[self.len() - 1].key {
            runs.binary_search_by_key(&key, |run| run.key).ok()
        } else {
            runs.binary_search_by(|run| key.cmp(&run.key)).ok()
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
            Layout::Sparse(owners) => owners.values[entry].start,
            Layout::Ranked { starts, .. } => starts.as_ref().map_or(entry, |v| v.values[entry]),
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
        if end <= start || batch.array.len() != end - start || start != self.rows {
            return Err(failed("ordered join keys lost their retained row boundary"));
        }
        let Some(key) = IntegerKey::bind(batch)? else {
            return Ok(false);
        };
        for local in 0..batch.array.len() {
            if local.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if key
                .value(local)
                .and_then(|value| self.observe(value))
                .is_none()
            {
                return Ok(false);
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
        if self.keys < MIN_KEYS {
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
        let memory = context.memory();
        let starts_bytes = if self.keys == rows {
            0
        } else {
            bytes::<usize>(self.keys)?
        };
        let mut layout =
            if let Some(keys) = Ranked::admit(first, self.last, self.keys, starts_bytes, memory)? {
                let starts = if self.keys == rows {
                    None
                } else {
                    let Some(offsets) = ReservedVec::try_with_capacity(memory, self.keys)? else {
                        return Ok(None);
                    };
                    Some(offsets)
                };
                Layout::Ranked { keys, starts }
            } else {
                if !has_headroom(memory, bytes::<Run>(self.keys)?) {
                    return Ok(None);
                }
                let Some(owners) = ReservedVec::try_with_capacity(memory, self.keys)? else {
                    return Ok(None);
                };
                Layout::Sparse(owners)
            };
        let mut count = 0;
        visit(&mut |key, start| {
            if count >= self.keys || start >= rows || (self.keys == rows && start != count) {
                return Err(failed("ordered join gained an unexpected key"));
            }
            match &mut layout {
                Layout::Ranked { keys, starts } => {
                    keys.record(key, count)?;
                    if let Some(starts) = starts {
                        starts.values.push(start);
                    }
                }
                Layout::Sparse(owners) => owners.values.push(Run { key, start }),
                Layout::Positioned { .. } | Layout::Summary { .. } => return Err(super::failed()),
            }
            count += 1;
            Ok(())
        })?;
        if count != self.keys {
            return Err(failed("ordered join lost a distinct key"));
        }
        Ok(Some(JoinKeys::Runs(Arc::new(Runs {
            layout,
            count,
            rows,
        }))))
    }
}
