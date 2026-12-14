//! Optional adaptation of an immutable, fully validated native join build.

use super::super::native_capacity::{ReservedVec, bytes};
use super::{EMPTY, RowIndex, failed};
use shardloom_core::{Result, ShardLoomError, native_join_work::NativeJoinWork};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

const FILTER_MIN_KEYS: usize = 128;
const HOT_MIN_ROWS: usize = 64;

/// The scan and the index test the same completed native key hashes. The
/// last consumer releases the single reservation, even across a scan remap.
pub(crate) struct ProbeBloomFilter {
    words: ReservedVec<u64>,
}

impl ProbeBloomFilter {
    pub(crate) fn contains(&self, hash: u64) -> bool {
        positions(hash, self.words.values.len())
            .into_iter()
            .all(|(word, mask)| self.words.values[word] & mask != 0)
    }
}

#[derive(Default)]
pub(super) struct State {
    sealed: bool,
    filter: Option<Arc<ProbeBloomFilter>>,
    hot: Option<Hot>,
    work: NativeJoinWork,
    runtime_filter_probe_rows: AtomicU64,
    runtime_filter_rejected_rows: AtomicU64,
    runtime_filter_index_lookups_avoided: AtomicU64,
    skew_range_visits: AtomicU64,
    skew_rows_visited: AtomicU64,
    overflow: AtomicBool,
}

struct Range {
    entry: usize,
    start: usize,
    end: usize,
}

struct Hot {
    ranges: ReservedVec<Range>,
    rows: ReservedVec<usize>,
}

impl RowIndex {
    pub(in super::super) fn ensure_building(&self) -> Result<()> {
        if self.adaptive.sealed {
            return Err(ShardLoomError::InvalidOperation(
                "native join build is sealed; no further rows may be inserted; no fallback execution was attempted".into(),
            ));
        }
        Ok(())
    }

    /// Only completed join owners call this. Mutable grouping/window/set
    /// owners never acquire a filter whose membership they can invalidate.
    pub(in super::super) fn seal_join(
        &mut self,
        duplicates: bool,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        if self.adaptive.sealed {
            return Ok(());
        }
        let mut state = State::default();
        let mut work = NativeJoinWork::default();
        work.runtime_filter.considered = 1;
        work.runtime_filter.build_keys = self.unique_rows() as u64;
        if self.unique_rows() < FILTER_MIN_KEYS {
            work.runtime_filter.declined_small = 1;
        } else {
            state.filter = self.build_bloom(cancellation)?;
            if let Some(filter) = &state.filter {
                work.runtime_filter.admitted = 1;
                work.runtime_filter.retained_bytes = bytes::<u64>(filter.words.values.len())?;
            } else {
                work.runtime_filter.declined_memory = 1;
            }
        }
        if duplicates {
            work.skew.considered = 1;
            let mut groups = 0usize;
            let mut rows = 0usize;
            for entry in 0..self.entries.values.len() {
                cancellation.check()?;
                let len = self.group_len(entry, cancellation)?;
                if len >= HOT_MIN_ROWS {
                    groups = groups.checked_add(1).ok_or_else(failed)?;
                    rows = rows.checked_add(len).ok_or_else(failed)?;
                }
            }
            work.skew.hot_groups = groups as u64;
            work.skew.hot_rows = rows as u64;
            if groups != 0 {
                let capacity = bytes::<Range>(groups)?
                    .checked_add(bytes::<usize>(rows)?)
                    .ok_or_else(failed)?;
                if has_headroom(&self.memory, capacity) {
                    state.hot = self.prepare_hot(groups, rows, cancellation)?;
                }
                if state.hot.is_some() {
                    work.skew.admitted_groups = groups as u64;
                    work.skew.admitted_rows = rows as u64;
                } else {
                    work.skew.declined_memory = 1;
                }
            }
        }
        cancellation.check()?;
        state.work = work;
        state.sealed = true;
        self.adaptive = state;
        Ok(())
    }

    /// A small build can still be worth filtering at the source even when
    /// the lookup table declined a filter. Keep that admission independent.
    pub(in super::super) fn source_bloom(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<Option<Arc<ProbeBloomFilter>>> {
        cancellation.check()?;
        if let Some(filter) = &self.adaptive.filter {
            return Ok(Some(Arc::clone(filter)));
        }
        let filter = self.build_bloom(cancellation)?;
        #[cfg(all(test, debug_assertions))]
        if filter.is_some() {
            super::super::native_relational_observation::record(|counts| {
                counts.source_bloom_builds += 1;
            });
        }
        Ok(filter)
    }

    fn build_bloom(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<Option<Arc<ProbeBloomFilter>>> {
        if self.unique_rows() == 0 {
            return Ok(None);
        }
        // Sixteen bits per distinct key, rounded up to a power of two words.
        let len = self
            .unique_rows()
            .div_ceil(4)
            .checked_next_power_of_two()
            .ok_or_else(failed)?;
        if !has_headroom(&self.memory, bytes::<u64>(len)?) {
            return Ok(None);
        }
        let Some(mut words) = ReservedVec::try_with_capacity(&self.memory, len)? else {
            return Ok(None);
        };
        words.values.resize(len, 0);
        for (row, entry) in self.entries.values.iter().enumerate() {
            if row.is_multiple_of(1024) {
                cancellation.check()?;
            }
            for (word, mask) in positions(entry.hash, len) {
                words.values[word] |= mask;
            }
        }
        Ok(Some(Arc::new(ProbeBloomFilter { words })))
    }

    fn group_len(&self, position: usize, cancellation: &CancellationToken) -> Result<usize> {
        let entry = &self.entries.values[position];
        let mut len = 1usize;
        let tail = entry.duplicate_tail;
        if tail != EMPTY {
            let mut link = self.links.values[tail].next;
            loop {
                if len.is_multiple_of(1024) {
                    cancellation.check()?;
                }
                len = len.checked_add(1).ok_or_else(failed)?;
                if link == tail {
                    break;
                }
                link = self.links.values[link].next;
            }
        }
        Ok(len)
    }

    fn prepare_hot(
        &self,
        groups: usize,
        rows: usize,
        cancellation: &CancellationToken,
    ) -> Result<Option<Hot>> {
        let Some(mut ranges) = ReservedVec::try_with_capacity(&self.memory, groups)? else {
            return Ok(None);
        };
        let Some(mut ordinals) = ReservedVec::try_with_capacity(&self.memory, rows)? else {
            return Ok(None);
        };
        for entry in 0..self.entries.values.len() {
            cancellation.check()?;
            if self.group_len(entry, cancellation)? < HOT_MIN_ROWS {
                continue;
            }
            let start = ordinals.values.len();
            // No adaptive ranges are published until the entire build succeeds.
            for (offset, row) in self.rows(entry)?.enumerate() {
                if offset.is_multiple_of(1024) {
                    cancellation.check()?;
                }
                ordinals.values.push(row);
            }
            ranges.values.push(Range {
                entry,
                start,
                end: ordinals.values.len(),
            });
        }
        if ranges.values.len() != groups || ordinals.values.len() != rows {
            return Err(failed());
        }
        Ok(Some(Hot {
            ranges,
            rows: ordinals,
        }))
    }

    pub(in super::super) fn join_work(&self) -> Result<NativeJoinWork> {
        if self.adaptive.overflow.load(Ordering::Acquire) {
            return Err(counter_overflow());
        }
        let mut work = self.adaptive.work;
        work.runtime_filter.probe_rows = work
            .runtime_filter
            .probe_rows
            .checked_add(
                self.adaptive
                    .runtime_filter_probe_rows
                    .load(Ordering::Relaxed),
            )
            .ok_or_else(counter_overflow)?;
        work.runtime_filter.rejected_rows = work
            .runtime_filter
            .rejected_rows
            .checked_add(
                self.adaptive
                    .runtime_filter_rejected_rows
                    .load(Ordering::Relaxed),
            )
            .ok_or_else(counter_overflow)?;
        work.runtime_filter.index_lookups_avoided = work
            .runtime_filter
            .index_lookups_avoided
            .checked_add(
                self.adaptive
                    .runtime_filter_index_lookups_avoided
                    .load(Ordering::Relaxed),
            )
            .ok_or_else(counter_overflow)?;
        work.skew.range_visits = work
            .skew
            .range_visits
            .checked_add(self.adaptive.skew_range_visits.load(Ordering::Relaxed))
            .ok_or_else(counter_overflow)?;
        work.skew.rows_visited = work
            .skew
            .rows_visited
            .checked_add(self.adaptive.skew_rows_visited.load(Ordering::Relaxed))
            .ok_or_else(counter_overflow)?;
        Ok(work)
    }
}

impl State {
    pub(super) fn might_contain(&self, hash: u64) -> Result<bool> {
        let Some(filter) = &self.filter else {
            return Ok(true);
        };
        let possible = filter.contains(hash);
        increment_atomic(&self.runtime_filter_probe_rows)?;
        if !possible {
            increment_atomic(&self.runtime_filter_rejected_rows)?;
            increment_atomic(&self.runtime_filter_index_lookups_avoided)?;
        }
        Ok(possible)
    }

    pub(super) fn hot_rows(&self, entry: usize) -> Result<Option<&[usize]>> {
        let Some(hot) = &self.hot else {
            return Ok(None);
        };
        let Ok(position) = hot
            .ranges
            .values
            .binary_search_by_key(&entry, |range| range.entry)
        else {
            return Ok(None);
        };
        let range = &hot.ranges.values[position];
        increment_atomic(&self.skew_range_visits)?;
        Ok(Some(&hot.rows.values[range.start..range.end]))
    }

    pub(super) fn record_hot_row(&self) {
        if increment_atomic(&self.skew_rows_visited).is_err() {
            // Iterator item compatibility is preserved. The completed join
            // refuses its certificate if a counter cannot be represented.
            self.overflow.store(true, Ordering::Release);
        }
    }
}

pub(super) fn has_headroom(memory: &LiveMemoryPool, bytes: u64) -> bool {
    let snapshot = memory.snapshot();
    bytes <= snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes) / 16
}

fn increment_atomic(value: &AtomicU64) -> Result<()> {
    value
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            current.checked_add(1)
        })
        .map_err(|_| counter_overflow())?;
    Ok(())
}

fn counter_overflow() -> ShardLoomError {
    ShardLoomError::InvalidOperation("native join work counter overflow".into())
}

fn positions(hash: u64, words: usize) -> [(usize, u64); 3] {
    // Three distinct rotations of the already mixed native equality hash.
    // Every build and probe uses the identical bit mapping; positives never
    // replace exact key equality, including deliberately colliding hashes.
    [hash, hash.rotate_left(21), hash.rotate_left(42)]
        .map(|hash| ((hash >> 6) as usize & (words - 1), 1u64 << (hash & 63)))
}

#[cfg(test)]
#[path = "native_relational_index_adaptive_tests.rs"]
mod tests;
