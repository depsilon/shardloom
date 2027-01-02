//! Exact native row membership with an inline first row and ordered duplicates.
//! Hashes select candidates; the caller's native key owners prove equality.

use super::{
    compound_count_partial,
    native_capacity::{ReservedVec, has_headroom},
};
use shardloom_core::{Result, ShardLoomError};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};

const EMPTY: usize = usize::MAX;
const EMPTY_CONTROL: u8 = 0x80;
const GROUP_BYTES: usize = 8;
const HIGH_BITS: u64 = 0x8080_8080_8080_8080;

#[path = "native_relational_index_adaptive.rs"]
mod adaptive;
pub(super) use adaptive::{JoinKeys, Ordinals, ProbeBloomFilter, ProbeMembership};

#[path = "native_relational_index_pipeline.rs"]
mod pipeline;

#[path = "native_relational_index_integer.rs"]
pub(super) mod integer;

#[path = "native_relational_index_positions.rs"]
mod positions;
pub(in crate::local_primitives) use positions::{Parts as PositionParts, Positions};

#[path = "native_relational_index_rank.rs"]
mod rank;

#[path = "native_relational_index_runs.rs"]
mod runs;
pub(super) use runs::{Marks, Sequence, UniqueMarks};

#[path = "native_relational_index_storage.rs"]
mod storage;
use storage::{Buckets, Entries};

struct Link {
    row: usize,
    next: usize,
}

pub(super) struct RowIndex {
    buckets: Buckets,
    controls: Option<ReservedVec<u8>>,
    entries: Entries,
    links: ReservedVec<Link>,
    memory: LiveMemoryPool,
    adaptive: adaptive::State,
}

/// Only a completed directory walk can name an empty slot. A sealed
/// filter rejection or a first insertion has no directory coordinate.
enum Probe {
    Occupied(usize),
    Vacant(usize),
    Absent,
}

/// One exact probe. The mutable borrow keeps the result valid until
/// the caller has admitted its corresponding source coordinate.
pub(super) struct Insertion<'a> {
    index: &'a mut RowIndex,
    hash: u64,
    cancellation: &'a CancellationToken,
    probe: Probe,
}

impl Insertion<'_> {
    pub(super) fn insert_unique(
        self,
        row: usize,
        prepare: impl FnOnce(usize) -> Result<()>,
    ) -> Result<(usize, bool)> {
        if let Probe::Occupied(position) = self.probe {
            return Ok((position, false));
        }
        self.insert(row, prepare).map(|position| (position, true))
    }

    fn insert(self, row: usize, prepare: impl FnOnce(usize) -> Result<()>) -> Result<usize> {
        let Self {
            index,
            hash,
            cancellation,
            probe,
        } = self;
        if let Probe::Occupied(position) = probe {
            return index.append_duplicate(position, row, cancellation);
        }
        index.entries.reserve_one()?;
        let rebuilt = index.reserve_entry(cancellation)?;
        // The exclusive insertion borrow covers the original lookup and
        // this publication. Growing the entry vector preserves the slot.
        // Rebuilding the buckets changes its mask and can move every key.
        let bucket = match probe {
            Probe::Vacant(bucket) if !rebuilt => bucket,
            _ => vacant_bucket(
                &index.buckets,
                index.controls.as_ref().map(|v| v.values.as_slice()),
                hash,
                cancellation,
            )?,
        };
        cancellation.check()?;
        let position = index.entries.len();
        index.buckets.publish(bucket, position, || {
            index.entries.publish(hash, row, prepare)
        })?;
        if let Some(controls) = &mut index.controls {
            publish_control(&mut controls.values, bucket, hash);
        }
        Ok(position)
    }
}

impl RowIndex {
    pub(super) fn append_duplicate(
        &mut self,
        position: usize,
        row: usize,
        cancellation: &CancellationToken,
    ) -> Result<usize> {
        self.ensure_building()?;
        let entry = self.entries.linked(position)?;
        self.links.reserve_one()?;
        cancellation.check()?;
        let link = self.links.values.len();
        let tail = entry.duplicate_tail;
        // A circular duplicate list keeps its head in the tail link. The
        // inline first row therefore needs no link, without growing Entry.
        let next = if tail == EMPTY {
            link
        } else {
            self.links.values[tail].next
        };
        self.links.values.push(Link { row, next });
        if tail != EMPTY {
            self.links.values[tail].next = link;
        }
        entry.duplicate_tail = link;
        Ok(position)
    }

    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Self::with_entries(memory, Entries::Linked(ReservedVec::new(memory)?))
    }

    /// Unique rows retained in insertion order have no duplicate links
    /// and their entry number already names the first retained row.
    pub(super) fn for_set(memory: &LiveMemoryPool) -> Result<Self> {
        Self::with_entries(memory, Entries::Ordinals(ReservedVec::new(memory)?))
    }

    fn with_entries(memory: &LiveMemoryPool, entries: Entries) -> Result<Self> {
        Ok(Self {
            buckets: Buckets::new(memory, 0)?,
            controls: None,
            entries,
            links: ReservedVec::new(memory)?,
            memory: memory.clone(),
            adaptive: adaptive::State::default(),
        })
    }

    /// Only a complete physical sequence maps entries directly to rows.
    /// Ordinals over hashed first occurrences can still have duplicates.
    pub(super) fn consecutive(&self) -> Option<Ordinals> {
        if self.adaptive.consecutive_rows == 0 {
            return None;
        }
        self.ordinals()
    }

    pub(super) fn find(
        &self,
        hash: u64,
        cancellation: &CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Option<usize>> {
        cancellation.check()?;
        let found = self.find_in_batch(hash, cancellation, equal)?;
        cancellation.check()?;
        Ok(found)
    }

    /// Within a bounded row loop the caller already polls before the
    /// first row, during the batch and before publishing its result.
    /// Keep collision checks in the index, since a single key can span
    /// an arbitrary number of buckets.
    pub(super) fn find_in_batch(
        &self,
        hash: u64,
        cancellation: &CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Option<usize>> {
        match self.probe(hash, cancellation, equal)? {
            Probe::Occupied(position) => Ok(Some(position)),
            Probe::Vacant(_) | Probe::Absent => Ok(None),
        }
    }

    fn probe(
        &self,
        hash: u64,
        cancellation: &CancellationToken,
        mut equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Probe> {
        // Only an exact integer coordinate can address a consecutive build.
        // A mismatched probe must never read an empty hash table as no match.
        if self.adaptive.consecutive_rows != 0 || self.runs().is_some() {
            return Err(failed());
        }
        if !self.adaptive.might_contain(hash)? {
            #[cfg(feature = "native-plan-observation")]
            crate::native_physical_observation::record_probe(|p| {
                p.sealed_hash_rejections = p.sealed_hash_rejections.saturating_add(1);
            });
            return Ok(Probe::Absent);
        }
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.row_index_lookups += 1;
            counts.row_index_large_lookups += u64::from(self.buckets.len() >= 128);
        });
        if self.buckets.len() == 0 {
            return Ok(Probe::Absent);
        }
        #[cfg(feature = "native-plan-observation")]
        if self.adaptive.sealed {
            crate::native_physical_observation::record_probe(|p| {
                p.sealed_hash_lookups = p.sealed_hash_lookups.saturating_add(1);
            });
        }
        if let Some(controls) = &self.controls {
            return self.find_with_controls(hash, &controls.values, None, cancellation, equal);
        }
        let mut bucket = compound_count_partial::bucket(hash, self.buckets.len());
        let mut visited = 0usize;
        loop {
            if visited != 0 && visited.is_multiple_of(1024) {
                cancellation.check()?;
            }
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.row_index_probe_slots += 1;
                counts.row_index_bucket_reads += 1;
            });
            let position = self.buckets.position(bucket);
            if position == EMPTY {
                return Ok(Probe::Vacant(bucket));
            }
            let entry = self.entries.at(position);
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.row_index_entry_reads += 1;
                counts.row_index_fingerprint_candidates +=
                    u64::from(entry.hash >> 57 == hash >> 57);
                if self.buckets.len() >= 128 {
                    counts.row_index_large_entry_reads += 1;
                    counts.row_index_large_fingerprint_candidates +=
                        u64::from(entry.hash >> 57 == hash >> 57);
                }
                counts.row_index_equality_calls += u64::from(entry.hash == hash);
            });
            if entry.hash == hash && equal(entry.first)? {
                return Ok(Probe::Occupied(position));
            }
            bucket = (bucket + 1) & (self.buckets.len() - 1);
            visited += 1;
        }
    }

    fn find_with_controls(
        &self,
        hash: u64,
        controls: &[u8],
        mut first: Option<pipeline::Head>,
        cancellation: &CancellationToken,
        mut equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Probe> {
        let mask = self.buckets.len() - 1;
        let fingerprint = fingerprint(hash);
        let mut bucket = compound_count_partial::bucket(hash, self.buckets.len());
        let mut visited = 0usize;
        loop {
            if visited != 0 && visited.is_multiple_of(1024) {
                cancellation.check()?;
            }
            let (mut matches, empty, mut prefetched) = if let Some(head) = first.take() {
                (head.matches, head.empty, head.position)
            } else {
                let (matches, empty) = probe_group(controls, bucket, fingerprint);
                (matches, empty, EMPTY)
            };
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.row_index_metadata_groups += 1;
            });
            #[cfg(all(test, debug_assertions))]
            let mut consumed = 0usize;
            while matches != 0 {
                let lane = matches.trailing_zeros() as usize / 8;
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.row_index_probe_slots += (lane + 1 - consumed) as u64;
                    counts.row_index_bucket_reads += 1;
                    consumed = lane + 1;
                });
                let position = if prefetched == EMPTY {
                    self.buckets.position((bucket + lane) & mask)
                } else {
                    std::mem::replace(&mut prefetched, EMPTY)
                };
                let entry = self.entries.at(position);
                #[cfg(all(test, debug_assertions))]
                super::native_relational_observation::record(|counts| {
                    counts.row_index_entry_reads += 1;
                    counts.row_index_large_entry_reads += 1;
                    counts.row_index_fingerprint_candidates += 1;
                    counts.row_index_large_fingerprint_candidates += 1;
                    counts.row_index_equality_calls += u64::from(entry.hash == hash);
                });
                if entry.hash == hash && equal(entry.first)? {
                    return Ok(Probe::Occupied(position));
                }
                matches &= matches - 1;
            }
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                // A word load can inspect beyond the logical stopping point.
                // Count only through the first empty slot, or this full group.
                counts.row_index_probe_slots += ((empty + 1).min(GROUP_BYTES) - consumed) as u64;
            });
            if empty < GROUP_BYTES {
                return Ok(Probe::Vacant((bucket + empty) & mask));
            }
            bucket = (bucket + GROUP_BYTES) & mask;
            visited += GROUP_BYTES;
        }
    }

    /// Retain this row even when its key already exists. Publication follows all
    /// potentially failing reservations, preserving the prior duplicate chain.
    pub(super) fn insert(
        &mut self,
        hash: u64,
        row: usize,
        cancellation: &CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<usize> {
        self.prepare_insert(hash, cancellation, equal)?
            .insert(row, |_| Ok(()))
    }

    pub(super) fn prepare_insert<'a>(
        &'a mut self,
        hash: u64,
        cancellation: &'a CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Insertion<'a>> {
        cancellation.check()?;
        let insertion = self.prepare_insert_in_batch(hash, cancellation, equal)?;
        cancellation.check()?;
        Ok(insertion)
    }

    /// The same batch contract as `find_in_batch`. Only an already
    /// interned key needs no further checks. New rows and duplicate
    /// links still check at the point of publication, including after
    /// any allocation, equality callback or directory rebuild.
    pub(super) fn prepare_insert_in_batch<'a>(
        &'a mut self,
        hash: u64,
        cancellation: &'a CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<Insertion<'a>> {
        self.ensure_building()?;
        let probe = self.probe(hash, cancellation, equal)?;
        Ok(Insertion {
            index: self,
            hash,
            cancellation,
            probe,
        })
    }

    /// Remember the first source coordinate for a boolean membership
    /// lookup. Unlike set output, source ordinals may have gaps.
    pub(super) fn insert_unique(
        &mut self,
        hash: u64,
        row: usize,
        cancellation: &CancellationToken,
        equal: impl FnMut(usize) -> Result<bool>,
    ) -> Result<(usize, bool)> {
        self.prepare_insert(hash, cancellation, equal)?
            .insert_unique(row, |_| Ok(()))
    }

    /// Returns whether this reservation rebuilt the directory.
    fn reserve_entry(&mut self, cancellation: &CancellationToken) -> Result<bool> {
        cancellation.check()?;
        let needed = self.entries.len().checked_add(1).ok_or_else(failed)?;
        if needed <= Buckets::limit(self.buckets.len()) {
            return Ok(false);
        }
        let capacity = Buckets::capacity_for(needed)?;
        // Old buckets and controls remain charged while replacements are built.
        let mut next = Buckets::new(&self.memory, capacity)?;
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.row_index_bucket_initialization_bytes += next.bytes() as u64;
        });
        let mut next_controls = optional_controls(&self.memory, capacity)?;
        for (position, entry) in self.entries.iter().enumerate() {
            // Poll across the rebuild as well as inside a long cluster.
            // The completed replacement is checked again before publication.
            if position.is_multiple_of(1024) {
                cancellation.check()?;
            }
            let bucket = vacant_bucket(
                &next,
                next_controls.as_ref().map(|v| v.values.as_slice()),
                entry.hash,
                cancellation,
            )?;
            next.publish(bucket, position, || Ok(()))?;
            if let Some(controls) = &mut next_controls {
                publish_control(&mut controls.values, bucket, entry.hash);
            }
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.row_index_rehash_entries += 1;
            });
        }
        cancellation.check()?;
        self.buckets = next;
        self.controls = next_controls;
        Ok(true)
    }

    fn first_and_tail(&self, entry: usize) -> Result<(usize, usize)> {
        if let Some(runs) = self.runs() {
            if entry >= runs.len() {
                return Err(failed());
            }
            return Ok((runs.first(entry), EMPTY));
        }
        if entry < self.adaptive.consecutive_rows {
            return Ok((entry, EMPTY));
        }
        let stored = self.entries.get(entry).ok_or_else(failed)?;
        Ok((stored.first, stored.duplicate_tail))
    }

    /// Only a complete physical sequence uses entry numbers as row numbers.
    /// A unique hash entry can follow skipped NULLs in the original build.
    pub(super) fn unique_match(&self, entry: usize) -> Result<usize> {
        debug_assert!(!self.has_duplicates());
        self.first_and_tail(entry).map(|(row, _)| row)
    }

    pub(super) fn rows(&self, entry: usize) -> Result<Rows<'_>> {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.join_match_iterators += 1;
        });
        if let Some(runs) = self.runs() {
            let rows = runs.range(entry).ok_or_else(failed)?;
            let hot = self.adaptive.visit_run(rows.len())?.then_some(self);
            if let Some(positions) = runs.positions() {
                return Ok(Rows::Positioned {
                    rows: positions[rows].iter(),
                    hot,
                });
            }
            return Ok(Rows::Ordered { rows, hot });
        }
        if let Some(rows) = self.adaptive.hot_rows(entry)? {
            return Ok(Rows::Hot {
                index: self,
                rows: rows.iter(),
            });
        }
        let (first, tail) = self.first_and_tail(entry)?;
        Ok(Rows::Linked {
            index: self,
            first: Some(first),
            next: if tail == EMPTY {
                EMPTY
            } else {
                self.links.values[tail].next
            },
            tail,
        })
    }

    pub(super) fn unique_rows(&self) -> usize {
        self.runs().map_or_else(
            || self.entries.len() + self.adaptive.consecutive_rows,
            |runs| runs.len(),
        )
    }

    pub(super) fn entry_hash(&self, entry: usize) -> Option<u64> {
        self.entries.get(entry).map(|value| value.hash)
    }

    /// NULL keys were never inserted. A completed unique lookup may therefore
    /// have fewer indexed rows than its retained table without any duplicates.
    pub(super) fn has_duplicates(&self) -> bool {
        !self.links.values.is_empty() || self.runs().is_some_and(|runs| runs.has_duplicates())
    }

    /// Borrow the stable entry identity and its first retained row. A sealed
    /// join may derive an optional lookup without replacing duplicate storage.
    pub(super) fn representative_rows(&self) -> impl ExactSizeIterator<Item = (usize, usize)> {
        (0..self.unique_rows()).map(|entry| {
            let row = if let Some(runs) = self.runs() {
                runs.first(entry)
            } else if entry < self.adaptive.consecutive_rows {
                entry
            } else {
                self.entries.at(entry).first
            };
            (entry, row)
        })
    }

    pub(super) fn has_adaptive_headroom(&self, bytes: u64) -> bool {
        super::native_capacity::has_headroom(&self.memory, bytes)
    }
}

fn fingerprint(hash: u64) -> u8 {
    (hash >> 57) as u8
}

fn optional_controls(memory: &LiveMemoryPool, capacity: usize) -> Result<Option<ReservedVec<u8>>> {
    if capacity < 128 {
        return Ok(None);
    }
    let bytes = capacity.checked_add(GROUP_BYTES - 1).ok_or_else(failed)?;
    if !has_headroom(memory, u64::try_from(bytes).map_err(|_| failed())?) {
        return Ok(None);
    }
    // A fresh container reserves exactly capacity + 7 bytes. Once admitted,
    // allocation errors propagate; they are not optional-layout decisions.
    let mut controls = ReservedVec::new(memory)?;
    controls.reserve(bytes)?;
    controls.values.resize(bytes, EMPTY_CONTROL);
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| {
        counts.row_index_metadata_initialization_bytes += bytes as u64;
    });
    Ok(Some(controls))
}

fn publish_control(controls: &mut [u8], bucket: usize, hash: u64) {
    controls[bucket] = fingerprint(hash);
    if bucket < GROUP_BYTES - 1 {
        controls[controls.len() - (GROUP_BYTES - 1) + bucket] = fingerprint(hash);
    }
}

fn matching_controls(word: u64, fingerprint: u8) -> u64 {
    let different = word ^ (u64::from(fingerprint) * 0x0101_0101_0101_0101);
    // Each masked byte plus 127 is at most 254: no inter-byte carry can create
    // a false match. A high bit remains clear exactly for a zero difference.
    !(different | ((different & 0x7f7f_7f7f_7f7f_7f7f) + 0x7f7f_7f7f_7f7f_7f7f)) & HIGH_BITS
}

fn control_word(controls: &[u8], bucket: usize) -> u64 {
    // Seven mirrored controls preserve linear visitation for every wraparound
    // start. Little-endian conversion makes lane order independent of the host.
    u64::from_le_bytes(
        controls[bucket..bucket + GROUP_BYTES]
            .try_into()
            .expect("probe group and mirrored tail are present"),
    )
}

fn first_empty(word: u64) -> usize {
    (word & HIGH_BITS).trailing_zeros() as usize / 8
}

fn probe_group(controls: &[u8], bucket: usize, fingerprint: u8) -> (u64, usize) {
    let word = control_word(controls, bucket);
    let empty = first_empty(word);
    let mut matches = matching_controls(word, fingerprint);
    if empty < GROUP_BYTES {
        matches &= (1u64 << (8 * empty)) - 1;
    }
    (matches, empty)
}

pub(super) enum Rows<'a> {
    Positioned {
        rows: std::slice::Iter<'a, u32>,
        hot: Option<&'a RowIndex>,
    },
    Ordered {
        rows: std::ops::Range<usize>,
        hot: Option<&'a RowIndex>,
    },
    Linked {
        index: &'a RowIndex,
        first: Option<usize>,
        next: usize,
        tail: usize,
    },
    Hot {
        index: &'a RowIndex,
        rows: std::slice::Iter<'a, usize>,
    },
}

impl Iterator for Rows<'_> {
    type Item = usize;

    fn next(&mut self) -> Option<usize> {
        if let Self::Positioned { rows, hot } = self {
            let &row = rows.next()?;
            if let Some(index) = hot {
                index.adaptive.record_hot_row();
            }
            return Some(row as usize);
        }
        if let Self::Ordered { rows, hot } = self {
            let row = rows.next()?;
            if let Some(index) = hot {
                index.adaptive.record_hot_row();
            }
            return Some(row);
        }
        let Self::Linked {
            index,
            first,
            next,
            tail,
        } = self
        else {
            let Self::Hot { index, rows } = self else {
                unreachable!()
            };
            let row = rows.next().copied()?;
            index.adaptive.record_hot_row();
            return Some(row);
        };
        if let Some(first) = first.take() {
            return Some(first);
        }
        if *next == EMPTY {
            return None;
        }
        let link = &index.links.values[*next];
        *next = if *next == *tail { EMPTY } else { link.next };
        Some(link.row)
    }
}

fn vacant_bucket(
    buckets: &Buckets,
    controls: Option<&[u8]>,
    hash: u64,
    cancellation: &CancellationToken,
) -> Result<usize> {
    let mask = buckets.len() - 1;
    let mut bucket = compound_count_partial::bucket(hash, buckets.len());
    let mut visited = 0usize;
    // A rebuild already knows every key is unique. The first empty
    // control is the exact insertion point, including across the mirror.
    if let Some(controls) = controls {
        loop {
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.row_index_vacancy_groups += 1;
            });
            let offset = first_empty(control_word(controls, bucket));
            if offset < GROUP_BYTES {
                return Ok((bucket + offset) & mask);
            }
            bucket = (bucket + GROUP_BYTES) & mask;
            visited += GROUP_BYTES;
            if visited.is_multiple_of(1024) {
                cancellation.check()?;
            }
        }
    }
    loop {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| counts.row_index_vacancy_reads += 1);
        if buckets.position(bucket) == EMPTY {
            return Ok(bucket);
        }
        bucket = (bucket + 1) & mask;
        visited += 1;
        if visited.is_multiple_of(1024) {
            cancellation.check()?;
        }
    }
}

fn failed() -> ShardLoomError {
    ShardLoomError::InvalidOperation(
        "native relational row index exceeds its admitted bounds; no fallback execution was attempted"
            .into(),
    )
}

#[cfg(test)]
#[path = "native_relational_index_metadata_tests.rs"]
mod metadata_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(debug_assertions)]
    fn probe_observations_distinguish_entry_reads_fingerprints_and_exact_equality() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        // Both initial buckets are zero, but their high-bit fingerprints differ.
        index.insert(0, 10, &cancellation, |_| Ok(false)).unwrap();
        index
            .insert((1 << 57) | 16, 20, &cancellation, |_| Ok(false))
            .unwrap();
        let session = super::super::native_relational_observation::Session::start();
        assert_eq!(
            index
                .find(32, &cancellation, |_| panic!("full hash differs"))
                .unwrap(),
            None
        );
        let counts = session.finish();
        assert_eq!(counts.row_index_lookups, 1);
        assert_eq!(counts.row_index_probe_slots, 3);
        assert_eq!(counts.row_index_bucket_reads, 3);
        assert_eq!(counts.row_index_entry_reads, 2);
        assert_eq!(counts.row_index_fingerprint_candidates, 1);
        assert_eq!(counts.row_index_equality_calls, 0);
        let session = super::super::native_relational_observation::Session::start();
        assert_eq!(
            index.find(0, &cancellation, |row| Ok(row == 10)).unwrap(),
            Some(0)
        );
        let counts = session.finish();
        assert_eq!(counts.row_index_lookups, 1);
        assert_eq!(counts.row_index_probe_slots, 1);
        assert_eq!(counts.row_index_bucket_reads, 1);
        assert_eq!(counts.row_index_entry_reads, 1);
        assert_eq!(counts.row_index_fingerprint_candidates, 1);
        assert_eq!(counts.row_index_equality_calls, 1);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn unique_rows_fit_entry_and_bucket_grant_without_duplicate_storage() {
        // Eight full entries and sixteen 16-bit bucket positions.
        // The old per-row link allocation cannot fit this grant.
        let grant = u64::try_from(8 * size_of::<storage::Entry>() + 16 * size_of::<u16>()).unwrap();
        let memory = LiveMemoryPool::new(grant).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..8 {
            index.insert(0, row, &cancellation, |_| Ok(false)).unwrap();
        }
        for row in 0..8 {
            let entry = index
                .find(0, &cancellation, |old| Ok(old == row))
                .unwrap()
                .unwrap();
            assert_eq!(index.rows(entry).unwrap().collect::<Vec<_>>(), [row]);
        }
        assert!(index.links.values.is_empty());
        assert_eq!(index.links.values.capacity(), 0);
        assert_eq!(memory.snapshot().reserved_bytes, grant);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn first_duplicate_and_duplicate_growth_denials_preserve_rows_and_allow_retry() {
        let memory = LiveMemoryPool::new(4096).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        index
            .insert(7, usize::MAX, &cancellation, |_| Ok(false))
            .unwrap();
        let hold = memory
            .reserve(4096 - memory.snapshot().reserved_bytes)
            .unwrap();
        assert!(
            index
                .insert(7, 0, &cancellation, |old| Ok(old == usize::MAX))
                .is_err()
        );
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), [usize::MAX]);
        assert!(index.links.values.is_empty());
        drop(hold);
        for row in 0..8 {
            index
                .insert(7, row, &cancellation, |old| Ok(old == usize::MAX))
                .unwrap();
        }
        let expected: Vec<_> = std::iter::once(usize::MAX).chain(0..8).collect();
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), expected);
        let hold = memory
            .reserve(4096 - memory.snapshot().reserved_bytes)
            .unwrap();
        assert!(index.insert(7, 8, &cancellation, |_| Ok(true)).is_err());
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), expected);
        assert_eq!(index.links.values.len(), 8);
        drop(hold);
        let cancelled = CancellationToken::default();
        assert!(
            index
                .insert(7, 8, &cancelled, |_| {
                    cancelled.cancel();
                    Ok(true)
                })
                .is_err()
        );
        assert!(
            index
                .insert(7, 8, &cancellation, |_| Err(failed()))
                .is_err()
        );
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), expected);
        index.insert(7, 8, &cancellation, |_| Ok(true)).unwrap();
        assert_eq!(
            index.rows(0).unwrap().collect::<Vec<_>>(),
            std::iter::once(usize::MAX).chain(0..9).collect::<Vec<_>>()
        );
        assert_eq!(index.unique_rows(), 1);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn first_occurrence_denial_and_duplicate_keep_prepared_bucket_private() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let active = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        index.insert_unique(11, 0, &active, |_| Ok(false)).unwrap();
        let mut called = 0;
        let error = index
            .prepare_insert(11, &active, |old| {
                assert_eq!(old, 0);
                Ok(false)
            })
            .unwrap()
            .insert_unique(1, |position| {
                assert_eq!(position, 1);
                called += 1;
                Err(failed())
            })
            .unwrap_err();
        assert_eq!(error.to_string(), failed().to_string());
        assert_eq!(called, 1);
        assert_eq!(index.unique_rows(), 1);
        assert_eq!(index.find(11, &active, |old| Ok(old == 1)).unwrap(), None);
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), [0]);
        assert_eq!(
            index
                .prepare_insert(11, &active, |old| Ok(old == 0))
                .unwrap()
                .insert_unique(1, |_| panic!("a duplicate cannot add a coordinate"))
                .unwrap(),
            (0, false)
        );
        assert_eq!(
            index.insert_unique(11, 1, &active, |_| Ok(false)).unwrap(),
            (1, true)
        );
        assert_eq!(index.rows(1).unwrap().collect::<Vec<_>>(), [1]);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn unique_insert_searches_collision_keys_once_and_keeps_only_first_rows() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..256 {
            let key = row % 64;
            let mut comparisons = 0;
            let (position, inserted) = index
                .insert_unique(7, row, &cancellation, |old| {
                    comparisons += 1;
                    Ok(old % 64 == key)
                })
                .unwrap();
            assert_eq!(position, key);
            assert_eq!(inserted, row < 64);
            assert_eq!(comparisons, if inserted { key } else { key + 1 });
            assert_eq!(index.rows(position).unwrap().collect::<Vec<_>>(), [key]);
        }
        assert_eq!(index.unique_rows(), 64);
        assert!(index.links.values.is_empty());
        // The ordinary mode still adds duplicates in source order.
        index
            .insert(7, 256, &cancellation, |old| Ok(old == 0))
            .unwrap();
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), [0, 256]);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn unique_insert_preserves_publication_on_denial_error_and_cancellation() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        index
            .insert_unique(0, 0, &cancellation, |_| Ok(false))
            .unwrap();
        let hold = memory
            .reserve((1 << 20) - memory.snapshot().reserved_bytes)
            .unwrap();
        assert_eq!(
            index
                .insert_unique(0, 1, &cancellation, |_| Ok(true))
                .unwrap(),
            (0, false)
        );
        assert!(
            index
                .insert_unique(0, 1, &cancellation, |_| Err(failed()))
                .is_err()
        );
        assert_eq!(index.unique_rows(), 1);
        assert!(index.links.values.is_empty());
        drop(hold);
        let cancelled = CancellationToken::default();
        assert!(
            index
                .insert_unique(0, 1, &cancelled, |_| {
                    cancelled.cancel();
                    Ok(false)
                })
                .is_err()
        );
        assert_eq!(index.rows(0).unwrap().collect::<Vec<_>>(), [0]);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);

        let memory = LiveMemoryPool::new(64).unwrap();
        let mut denied = RowIndex::new(&memory).unwrap();
        assert!(
            denied
                .insert_unique(0, 0, &cancellation, |_| Ok(false))
                .is_err()
        );
        assert_eq!(denied.unique_rows(), 0);
        assert!(denied.links.values.is_empty());
        drop(denied);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn complete_hash_collisions_keep_distinct_keys_and_every_duplicate_in_source_order() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let cancellation = CancellationToken::default();
        {
            let mut index = RowIndex::new(&memory).unwrap();
            let keys = ["a", "b", "a", "c", "a", "b", "", "東京\0"];
            for (row, value) in keys.iter().enumerate() {
                index
                    .insert(7, row, &cancellation, |old| Ok(keys[old] == *value))
                    .unwrap();
            }
            for (key, expected) in [
                ("a", vec![0, 2, 4]),
                ("b", vec![1, 5]),
                ("c", vec![3]),
                ("", vec![6]),
                ("東京\0", vec![7]),
            ] {
                let entry = index
                    .find(7, &cancellation, |row| Ok(keys[row] == key))
                    .unwrap()
                    .unwrap();
                assert_eq!(index.rows(entry).unwrap().collect::<Vec<_>>(), expected);
            }
            assert_eq!(index.unique_rows(), 5);
            assert_eq!(index.find(7, &cancellation, |_| Ok(false)).unwrap(), None);
            assert_eq!(index.find(8, &cancellation, |_| Ok(true)).unwrap(), None);
            assert!(index.rows(5).is_err());
            assert!(memory.snapshot().reserved_bytes > 0);
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn growth_keeps_all_collision_chains_and_denial_does_not_publish_a_partial_row() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..1024 {
            index
                .insert(0, row, &cancellation, |old| Ok(old % 257 == row % 257))
                .unwrap();
        }
        for key in 0..257 {
            let entry = index
                .find(0, &cancellation, |row| Ok(row % 257 == key))
                .unwrap()
                .unwrap();
            assert_eq!(
                index.rows(entry).unwrap().collect::<Vec<_>>(),
                (key..1024).step_by(257).collect::<Vec<_>>()
            );
        }
        assert_eq!(index.unique_rows(), 257);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);

        let memory = LiveMemoryPool::new(64).unwrap();
        let mut denied = RowIndex::new(&memory).unwrap();
        assert!(denied.insert(0, 0, &cancellation, |_| Ok(false)).is_err());
        assert_eq!(denied.unique_rows(), 0);
        assert_eq!(denied.find(0, &cancellation, |_| Ok(true)).unwrap(), None);
        drop(denied);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn populated_bucket_growth_denial_keeps_entry_ids_and_duplicate_chains() {
        const GRANT: u64 = 1 << 20;
        let memory = LiveMemoryPool::new(GRANT).unwrap();
        let cancellation = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        let positions: Vec<_> = (0..64)
            .map(|row| index.insert(7, row, &cancellation, |_| Ok(false)).unwrap())
            .collect();
        for row in [1003, 2003] {
            assert_eq!(
                index
                    .insert(7, row, &cancellation, |old| Ok(old == 3))
                    .unwrap(),
                positions[3]
            );
        }
        assert_eq!(index.buckets.len(), 128);
        // Admit entry capacity first, so the denied operation reaches replacement
        // bucket admission with a populated table and an existing duplicate chain.
        index.entries.reserve_one().unwrap();
        let before = index.buckets.snapshot();
        let reserved = memory.snapshot().reserved_bytes;
        let hold = memory.reserve(GRANT - reserved).unwrap();
        assert!(index.insert(7, 64, &cancellation, |_| Ok(false)).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, GRANT);
        assert_eq!(index.buckets.snapshot(), before);
        assert_eq!(index.unique_rows(), 64);
        let check_existing = |index: &RowIndex| {
            for (row, position) in positions.iter().copied().enumerate() {
                assert_eq!(
                    index.find(7, &cancellation, |old| Ok(old == row)).unwrap(),
                    Some(position)
                );
                let expected = if row == 3 {
                    vec![3, 1003, 2003]
                } else {
                    vec![row]
                };
                assert_eq!(index.rows(position).unwrap().collect::<Vec<_>>(), expected);
            }
        };
        check_existing(&index);
        drop(hold);
        assert_eq!(memory.snapshot().reserved_bytes, reserved);
        assert_eq!(
            index.insert(7, 64, &cancellation, |_| Ok(false)).unwrap(),
            64
        );
        assert_eq!(index.buckets.len(), 256);
        assert_eq!(index.unique_rows(), 65);
        check_existing(&index);
        assert_eq!(index.rows(64).unwrap().collect::<Vec<_>>(), [64]);
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn cancellation_interrupts_collision_search_without_publishing_a_row() {
        let memory = LiveMemoryPool::new(1 << 20).unwrap();
        let active = CancellationToken::default();
        let mut index = RowIndex::new(&memory).unwrap();
        for row in 0..2048 {
            index.insert(0, row, &active, |_| Ok(false)).unwrap();
        }
        let cancelled = CancellationToken::default();
        let mut compared = 0usize;
        assert!(
            index
                .insert(0, 2048, &cancelled, |_| {
                    compared += 1;
                    cancelled.cancel();
                    Ok(false)
                })
                .is_err()
        );
        assert!(compared <= 1024);
        assert_eq!(index.unique_rows(), 2048);
        assert!(index.links.values.is_empty());
        assert!(index.reserve_entry(&cancelled).is_err());
        assert!(index.find(0, &cancelled, |_| Ok(true)).is_err());
        for row in [0, 1024, 2047] {
            let entry = index
                .find(0, &active, |old| Ok(old == row))
                .unwrap()
                .unwrap();
            assert_eq!(index.rows(entry).unwrap().collect::<Vec<_>>(), [row]);
        }
        drop(index);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
