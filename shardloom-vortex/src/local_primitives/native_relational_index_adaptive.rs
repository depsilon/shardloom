//! Optional, separately granted adaptations during join build and after sealing.

use super::super::native_capacity::{ReservedVec, bytes, has_headroom};
use super::{EMPTY, Entries, RowIndex, failed, runs::Runs};
use shardloom_core::{Result, ShardLoomError, native_join_work::NativeJoinWork};
use shardloom_exec::compute_pool::CancellationToken;
use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

const FILTER_MIN_KEYS: usize = 128;
pub(super) const HOT_MIN_ROWS: usize = 64;

/// Ordinals in the sealed index, not source row numbers. A build duplicate
/// retains its original list of row numbers at the matching entry.
#[derive(Clone, Copy)]
pub(crate) struct Ordinals {
    first: i64,
    last: i64,
}

impl Ordinals {
    /// Only the length is established here. The caller must also check
    /// every interior value against its entry before sealing the interval.
    pub(in super::super) fn spanning(first: i64, last: i64, len: usize) -> Option<Self> {
        (usize::try_from(first.abs_diff(last)).ok()? == len.checked_sub(1)?)
            .then_some(Self { first, last })
    }

    pub(crate) fn bounds(self) -> (i64, i64) {
        (self.first.min(self.last), self.first.max(self.last))
    }

    pub(crate) fn entry(self, value: i64) -> Option<usize> {
        let (lo, hi) = self.bounds();
        if !(lo..=hi).contains(&value) {
            return None;
        }
        usize::try_from(self.first.abs_diff(value)).ok()
    }
}

/// A scan and its join share one completed membership decision. Exact
/// integer lookups use the same endpoints or ranges at both boundaries.
pub(crate) enum ProbeMembership {
    Bloom(ProbeBloomFilter),
    Ordinals(Ordinals),
    Runs(Arc<Runs>),
    Suffixes(Box<super::Suffixes>),
    /// A second key from a completed table. The interval maps values to
    /// bits only. Neither its endpoints nor the bits identify build rows.
    Covered {
        range: Ordinals,
        bits: vortex::buffer::BitBuffer,
    },
}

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

pub(in super::super) enum JoinKeys {
    Membership(Option<Ordinals>),
    Rows(Option<Ordinals>),
    Consecutive(Ordinals, usize),
    Runs(Arc<Runs>),
}

#[derive(Default)]
pub(super) struct State {
    sealed: bool,
    /// Unique keys stored in encounter order with no omitted build rows.
    pub(super) identity_rows: usize,
    filter: Option<Arc<ProbeMembership>>,
    directory: Directory,
    work: NativeJoinWork,
    runtime_filter_probe_rows: AtomicU64,
    runtime_filter_rejected_rows: AtomicU64,
    runtime_filter_index_lookups_avoided: AtomicU64,
    skew_range_visits: AtomicU64,
    skew_rows_visited: AtomicU64,
    overflow: AtomicBool,
}

// The build and probe phases never need these grants at the same time.
#[derive(Default)]
enum Directory {
    #[default]
    Empty,
    Building(super::integer::BuildSlots),
    Sealed(Hot),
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
    pub(in super::super) fn suffixes(&self) -> Option<&super::Suffixes> {
        match self.adaptive.filter.as_deref() {
            Some(ProbeMembership::Suffixes(index)) => Some(index),
            _ => None,
        }
    }

    /// The scan borrows this same sealed directory when both key fields
    /// originate in its input. It needs no second pair index or Bloom bits.
    pub(in super::super) fn seal_suffixes(&mut self, index: super::Suffixes) -> Result<()> {
        self.ensure_building()?;
        if self.unique_rows() != 0 || index.len() == 0 {
            return Err(failed());
        }
        let rows = index.len();
        let mut work = NativeJoinWork::default();
        work.runtime_filter.considered = 1;
        work.runtime_filter.build_keys = rows as u64;
        work.runtime_filter.admitted = 1;
        self.adaptive = State {
            sealed: true,
            identity_rows: rows,
            filter: Some(Arc::new(ProbeMembership::Suffixes(Box::new(index)))),
            work,
            ..Default::default()
        };
        Ok(())
    }

    pub(in super::super) fn admit_build_slots(
        &mut self,
        key: &super::super::native_relational_keys::KeyColumn,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        self.ensure_building()?;
        if !self.has_build_slots()
            && let Some(slots) = super::integer::BuildSlots::prepare(
                key,
                matches!(self.entries, Entries::Ordinals(_)),
                &self.memory,
                cancellation,
            )?
        {
            self.adaptive.directory = Directory::Building(slots);
        }
        Ok(())
    }

    pub(in super::super) fn has_build_slots(&self) -> bool {
        matches!(self.adaptive.directory, Directory::Building(_))
    }

    pub(in super::super) fn build_slot(&mut self, key: i64) -> Option<&mut u32> {
        match &mut self.adaptive.directory {
            Directory::Building(slots) => slots.slot(key),
            _ => None,
        }
    }

    // Only a summary that populated every ordinal directly can transfer
    // this directory. Keep at most sixteen bytes per distinct key.
    pub(in super::super) fn take_summary_keys(
        &mut self,
        count: usize,
        bounds: (i64, i64),
    ) -> Result<Option<JoinKeys>> {
        if self.unique_rows() != 0 {
            return Err(failed());
        }
        let Directory::Building(slots) = &self.adaptive.directory else {
            return Err(failed());
        };
        if count < FILTER_MIN_KEYS || slots.capacity() > count.saturating_mul(4) {
            return Ok(None);
        }
        let Directory::Building(slots) = std::mem::take(&mut self.adaptive.directory) else {
            return Err(failed());
        };
        Ok(Some(Runs::summary(slots, count, bounds)))
    }

    pub(in super::super) fn build_entry(&self, key: i64) -> Option<usize> {
        match &self.adaptive.directory {
            Directory::Building(slots) => slots.entry(key),
            _ => None,
        }
    }

    pub(in super::super) fn remember_build_entry(&mut self, key: i64, entry: usize) {
        if let Directory::Building(slots) = &mut self.adaptive.directory {
            slots.remember(key, entry);
        }
    }

    pub(in super::super) fn ensure_building(&self) -> Result<()> {
        if self.adaptive.sealed {
            return Err(ShardLoomError::InvalidOperation(
                "native join build is sealed; no further rows may be inserted; no fallback execution was attempted".into(),
            ));
        }
        Ok(())
    }

    /// Endpoints are cheap declines, never sufficient proof. Verify every
    /// first occurrence against the actual entry and its validated key.
    pub(in super::super) fn prove_ordinals(
        &self,
        mut key: impl FnMut(usize) -> Result<Option<i64>>,
        cancellation: &CancellationToken,
    ) -> Result<Option<Ordinals>> {
        cancellation.check()?;
        let entries = &self.entries;
        if entries.len() == 0 {
            return Ok(None);
        }
        let Some(first) = key(entries.at(0).first)? else {
            return Ok(None);
        };
        let Some(last) = key(entries.at(entries.len() - 1).first)? else {
            return Ok(None);
        };
        let Some(ordinals) = Ordinals::spanning(first, last, entries.len()) else {
            return Ok(None);
        };
        for (position, entry) in entries.iter().enumerate().take(entries.len() - 1).skip(1) {
            if position.is_multiple_of(1024) {
                cancellation.check()?;
            }
            if key(entry.first)?.and_then(|value| ordinals.entry(value)) != Some(position) {
                return Ok(None);
            }
        }
        cancellation.check()?;
        Ok(Some(ordinals))
    }

    pub(in super::super) fn ordinals(&self) -> Option<Ordinals> {
        match self.adaptive.filter.as_deref() {
            Some(ProbeMembership::Ordinals(ordinal)) => Some(*ordinal),
            _ => None,
        }
    }

    pub(in super::super) fn runs(&self) -> Option<&Arc<Runs>> {
        match self.adaptive.filter.as_deref() {
            Some(ProbeMembership::Runs(runs)) => Some(runs),
            _ => None,
        }
    }

    // The probe and scan share exact membership. Only physically ordered
    // builds can claim original row ranges in the execution report.
    fn seal_runs(&mut self, runs: Arc<Runs>, cancellation: &CancellationToken) -> Result<()> {
        if self.unique_rows() != 0 || runs.len() < FILTER_MIN_KEYS {
            return Err(failed());
        }
        let mut work = NativeJoinWork::default();
        work.runtime_filter.considered = 1;
        work.runtime_filter.build_keys = runs.len() as u64;
        work.runtime_filter.admitted = 1;
        if runs.physically_ordered() {
            work.runtime_filter.ordered_range_builds = 1;
            work.runtime_filter.ordered_range_rows = runs.rows() as u64;
            work.runtime_filter.ordered_range_bytes = runs.retained_bytes()?;
        }
        // Set entries have no duplicate chain to accelerate.
        work.skew.considered = u64::from(matches!(self.entries, Entries::Linked(_)));
        if runs.has_duplicates() {
            if let Some((groups, rows)) = runs.counted_hot_runs() {
                work.skew.hot_groups = groups;
                work.skew.hot_rows = rows;
            } else {
                for entry in 0..runs.len() {
                    if entry.is_multiple_of(1024) {
                        cancellation.check()?;
                    }
                    let len = runs.range(entry).ok_or_else(failed)?.len();
                    if len >= HOT_MIN_ROWS {
                        work.skew.hot_groups += 1;
                        work.skew.hot_rows += len as u64;
                    }
                }
            }
            work.skew.admitted_groups = work.skew.hot_groups;
            work.skew.admitted_rows = work.skew.hot_rows;
        }
        cancellation.check()?;
        self.adaptive = State {
            sealed: true,
            filter: Some(Arc::new(ProbeMembership::Runs(runs))),
            work,
            ..Default::default()
        };
        Ok(())
    }

    /// Only completed join owners call this. Mutable grouping/window/set
    /// owners never acquire a filter whose membership they can invalidate.
    pub(in super::super) fn seal_join(
        &mut self,
        keys: JoinKeys,
        cancellation: &CancellationToken,
    ) -> Result<()> {
        cancellation.check()?;
        if self.adaptive.sealed {
            return Ok(());
        }
        self.adaptive.directory = Directory::Empty;
        if let JoinKeys::Runs(runs) = keys {
            return self.seal_runs(runs, cancellation);
        }
        let mut state = State::default();
        let mut work = NativeJoinWork::default();
        work.runtime_filter.considered = 1;
        let count = if let JoinKeys::Consecutive(order, rows) = keys {
            if self.unique_rows() != 0
                || Ordinals::spanning(order.first, order.last, rows).is_none()
            {
                return Err(failed());
            }
            state.identity_rows = rows;
            work.runtime_filter.consecutive_builds = 1;
            rows
        } else {
            self.unique_rows()
        };
        work.runtime_filter.build_keys = count as u64;
        // An exact interval borrows the existing entry order and has
        // no per-key allocation. Keep the size gate for Bloom storage.
        if let JoinKeys::Membership(Some(ordinals))
        | JoinKeys::Rows(Some(ordinals))
        | JoinKeys::Consecutive(ordinals, _) = keys
        {
            state.filter = Some(Arc::new(ProbeMembership::Ordinals(ordinals)));
            work.runtime_filter.admitted = 1;
        } else if count < FILTER_MIN_KEYS {
            work.runtime_filter.declined_small = 1;
        } else {
            state.filter = self.build_bloom(cancellation)?;
            if let Some(ProbeMembership::Bloom(filter)) = state.filter.as_deref() {
                work.runtime_filter.admitted = 1;
                work.runtime_filter.retained_bytes = bytes::<u64>(filter.words.values.len())?;
            } else {
                work.runtime_filter.declined_memory = 1;
            }
        }
        if !matches!(keys, JoinKeys::Membership(_)) && matches!(self.entries, Entries::Linked(_)) {
            work.skew.considered = 1;
            let mut groups = 0usize;
            let mut rows = 0usize;
            // Every row beyond a key's first one owns a duplicate link.
            // Without links the whole index is below the hot threshold.
            if self.has_duplicates() {
                for entry in 0..self.entries.len() {
                    cancellation.check()?;
                    let len = self.group_len(entry, cancellation)?;
                    if len >= HOT_MIN_ROWS {
                        groups = groups.checked_add(1).ok_or_else(failed)?;
                        rows = rows.checked_add(len).ok_or_else(failed)?;
                    }
                }
            }
            work.skew.hot_groups = groups as u64;
            work.skew.hot_rows = rows as u64;
            if groups != 0 {
                let capacity = bytes::<Range>(groups)?
                    .checked_add(bytes::<usize>(rows)?)
                    .ok_or_else(failed)?;
                if has_headroom(&self.memory, capacity)
                    && let Some(hot) = self.prepare_hot(groups, rows, cancellation)?
                {
                    state.directory = Directory::Sealed(hot);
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
    pub(in super::super) fn source_membership(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<Option<Arc<ProbeMembership>>> {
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
    ) -> Result<Option<Arc<ProbeMembership>>> {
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
        for (row, entry) in self.entries.iter().enumerate() {
            if row.is_multiple_of(1024) {
                cancellation.check()?;
            }
            for (word, mask) in positions(entry.hash, len) {
                words.values[word] |= mask;
            }
        }
        Ok(Some(Arc::new(ProbeMembership::Bloom(ProbeBloomFilter {
            words,
        }))))
    }

    fn group_len(&self, position: usize, cancellation: &CancellationToken) -> Result<usize> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_group_length_checks += 1;
        });
        let entry = self.entries.at(position);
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
        for entry in 0..self.entries.len() {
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
        // The caller may present a different physical key representation.
        // A hash alone cannot disprove membership in a signed interval.
        let Some(ProbeMembership::Bloom(filter)) = self.filter.as_deref() else {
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

    pub(super) fn visit_run(&self, len: usize) -> Result<bool> {
        if len < HOT_MIN_ROWS {
            return Ok(false);
        }
        increment_atomic(&self.skew_range_visits)?;
        Ok(true)
    }

    pub(super) fn hot_rows(&self, entry: usize) -> Result<Option<&[usize]>> {
        let Directory::Sealed(hot) = &self.directory else {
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
