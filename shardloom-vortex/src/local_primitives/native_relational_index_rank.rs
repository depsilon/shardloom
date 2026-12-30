//! Exact signed membership for monotone keys with gaps. A source needs
//! membership and a join needs the ordinal in encounter order. Keep bits
//! contiguous so a miss never loads a count. A hit uses a block prefix,
//! a nine-bit local count and one popcount.

use super::super::native_capacity::{ReservedVec, bytes};
use super::failed;
use shardloom_core::Result;
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};

const WIDTH: usize = u64::BITS as usize;

// There are at most 448 earlier bits within a block. Seven nine-bit
// counts fit in one u64. The first word's count is always zero.
const BLOCK: usize = 8;
const SHIFT: usize = 9;
const MASK: u64 = (1 << SHIFT) - 1;

fn slots(words: usize) -> Option<usize> {
    // All membership words first. The first block needs no base. A
    // local count word precedes the next block's absolute ordinal.
    words.checked_add(words.div_ceil(BLOCK).checked_mul(2)?.checked_sub(1)?)
}

pub(super) struct Ranked {
    first: i64,
    last: i64,
    words: usize,
    storage: ReservedVec<u64>,
}

/// Dimensions only. The complete index must fit one grant before any
/// part of it is allocated, including offsets or a row permutation.
pub(super) struct RankPlan {
    first: i64,
    last: i64,
    len: usize,
}

impl RankPlan {
    /// An optional worker directory coexists with the pages it summarizes.
    /// Keep its original density limit, including the final partial word.
    pub(super) fn new(first: i64, last: i64, count: usize) -> Option<Self> {
        let plan = Self::measure(first, last)?;
        (plan.len <= count / 4).then_some(plan)
    }

    /// A completed ordered build needs exactly one directory. Both layouts
    /// use the same run offsets. Compare just the bytes they would replace,
    /// including each word's prefix count and any unused tail bits.
    fn for_ordered_keys(first: i64, last: i64, count: usize) -> Option<Self> {
        let plan = Self::measure(first, last)?;
        let ranked = slots(plan.len)?.checked_mul(size_of::<u64>())?;
        let sparse = count.checked_mul(size_of::<i64>())?;
        (ranked < sparse).then_some(plan)
    }

    /// A completed build must own one complete index, including duplicate
    /// offsets. Keep the normal lookup when it fits. Under pressure the
    /// smaller layout can make the difference between success and denial.
    pub(super) fn reserve_ordered(
        memory: &LiveMemoryPool,
        first: i64,
        last: i64,
        count: usize,
        offsets: u64,
    ) -> Result<(Option<Self>, MemoryLease)> {
        let total = |bytes: u64| bytes.checked_add(offsets).ok_or_else(failed);
        let ranked = |plan: Self| {
            let lease = memory.reserve(total(plan.bytes()?)?)?;
            Ok((Some(plan), lease))
        };
        // The retained directory must still save at least half of the
        // ordinary key bytes to win unconditionally. Worker pages retain
        // their separate admission bound while other owners are live.
        if let Some(plan) = Self::measure(first, last)
            && slots(plan.len).is_some_and(|n| n <= count / 2)
        {
            return ranked(plan);
        }

        let sparse = total(bytes::<i64>(count)?)?;
        // The snapshot avoids a known refusal. Only the atomic reservation
        // authorizes allocation. If another owner wins, reconsider the layout.
        let grant = memory.snapshot();
        if sparse <= grant.limit_bytes.saturating_sub(grant.reserved_bytes)
            && let Some(lease) = memory.try_reserve(sparse)?
        {
            return Ok((None, lease));
        }
        if let Some(plan) = Self::for_ordered_keys(first, last, count) {
            return ranked(plan);
        }
        // Only a mandatory reservation may reclaim optional storage.
        Ok((None, memory.reserve(sparse)?))
    }

    fn measure(first: i64, last: i64) -> Option<Self> {
        let span = usize::try_from(first.abs_diff(last).checked_add(1)?).ok()?;
        Some(Self {
            first,
            last,
            len: span.div_ceil(WIDTH),
        })
    }

    pub(super) fn words(&self) -> usize {
        self.len
    }

    pub(super) fn bytes(&self) -> Result<u64> {
        bytes::<u64>(slots(self.len).ok_or_else(failed)?)
    }

    pub(super) fn allocate(self, lease: MemoryLease) -> Result<Ranked> {
        let size = slots(self.len).ok_or_else(failed)?;
        let mut storage = ReservedVec::from_admitted(lease, size)?;
        storage.values.resize(size, 0);
        Ok(Ranked {
            first: self.first,
            last: self.last,
            words: self.len,
            storage,
        })
    }
}

impl Ranked {
    pub(super) fn retained_bytes(&self) -> Result<u64> {
        bytes::<u64>(self.storage.values.capacity())
    }

    pub(super) fn bounds(&self) -> (i64, i64) {
        (self.first.min(self.last), self.first.max(self.last))
    }

    fn position(&self, key: i64) -> Option<(usize, u64)> {
        let (lo, hi) = self.bounds();
        if !(lo..=hi).contains(&key) {
            return None;
        }
        let offset = usize::try_from(self.first.abs_diff(key)).ok()?;
        Some((offset / WIDTH, 1_u64 << (offset % WIDTH)))
    }

    /// The input has already proved strict order across the entire build.
    pub(super) fn record(&mut self, key: i64) -> Result<()> {
        let (index, bit) = self.position(key).ok_or_else(failed)?;
        let word = self.storage.values[..self.words]
            .get_mut(index)
            .ok_or_else(failed)?;
        if *word >= bit {
            return Err(failed());
        }
        *word |= bit;
        Ok(())
    }

    /// A worker marks offsets from its first key, in encounter direction.
    /// Range starts need not share a word boundary. At a duplicate seam
    /// the last bit of one range is also the first bit of the next.
    pub(super) fn include(
        &mut self,
        first: i64,
        bits: &[u64],
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<()> {
        let (start, bit) = self.position(first).ok_or_else(failed)?;
        let shift = bit.trailing_zeros();
        let words = &mut self.storage.values[start..self.words];
        for (i, &word) in bits.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            *words.get_mut(i).ok_or_else(failed)? |= word << shift;
            if shift != 0 {
                let carry = word >> (u64::BITS - shift);
                if carry != 0 {
                    *words.get_mut(i + 1).ok_or_else(failed)? |= carry;
                }
            }
        }
        Ok(())
    }

    pub(super) fn finish(
        &mut self,
        count: usize,
        context: &crate::resident_session::NativeExecutionContext<'_>,
    ) -> Result<()> {
        let (bits, prefix) = self.storage.values.split_at_mut(self.words);
        let mut before = 0_usize;
        for (block, words) in bits.chunks(BLOCK).enumerate() {
            if block.is_multiple_of(1024 / BLOCK) {
                context.check_cancelled()?;
            }
            if block != 0 {
                prefix[block * 2 - 1] = before as u64;
            }
            let mut packed = 0;
            let mut local = 0_usize;
            for (i, word) in words.iter().enumerate() {
                packed |= (local as u64) << ((BLOCK - 1 - i) * SHIFT);
                local += word.count_ones() as usize;
            }
            prefix[block * 2] = packed;
            before += local;
        }
        if before != count {
            return Err(failed());
        }
        Ok(())
    }

    #[inline]
    fn hit(&self, key: i64) -> Option<(usize, u64, u64)> {
        let (index, bit) = self.position(key)?;
        let word = *self.storage.values.get(index)?;
        (word & bit != 0).then_some((index, word, bit))
    }

    #[inline]
    pub(super) fn contains(&self, key: i64) -> bool {
        self.hit(key).is_some()
    }

    #[inline]
    pub(super) fn entry(&self, key: i64) -> Option<usize> {
        let (index, word, bit) = self.hit(key)?;
        let packed = self.words + 2 * (index / BLOCK);
        let base = if index < BLOCK {
            0
        } else {
            usize::try_from(self.storage.values[packed - 1]).ok()?
        };
        // Bit 63 stays zero, giving word zero its implicit local count.
        let shift = (BLOCK - 1 - index % BLOCK) * SHIFT;
        let local = (self.storage.values[packed] >> shift) & MASK;
        Some(base + local as usize + (word & (bit - 1)).count_ones() as usize)
    }
}

#[cfg(test)]
#[test]
fn packed_prefixes_match_every_hit_and_gap_after_direct_and_worker_builds() {
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (start, step) in [(i64::MIN, 1), (i64::MAX, -1)] {
                let key = |i: usize| start + step * i64::try_from(i).unwrap();
                // Full first block reaches the largest local prefix, 448.
                // There is then an empty block, an unaligned seam and a tail
                // with no padding available to hold additional membership bits.
                for end in [0, 63, 64, 510, 511, 512, 1024, 1536, 2041, 2048, 4095] {
                    let present = |i: usize| i < 512 || i == end || (i >= 1024 && i % 13 < 3);
                    let ordered: Vec<_> = (0..=end).filter(|&i| present(i)).map(key).collect();
                    for workers in [false, true] {
                        let plan = RankPlan::measure(start, key(end)).unwrap();
                        let words = end / 64 + 1;
                        let bytes = ((words + 2 * (end / 512) + 1) * 8) as u64;
                        assert_eq!(plan.bytes()?, bytes);
                        assert!(bytes <= (words * 16) as u64);
                        let mut rank = plan.allocate(context.memory().reserve(bytes)?)?;
                        assert_eq!(rank.retained_bytes()?, bytes);
                        if workers {
                            for from in (0..=end).step_by(253) {
                                let len = (end + 1 - from).min(254);
                                let mut marks = vec![0_u64; len.div_ceil(64)];
                                for i in 0..len {
                                    if present(from + i) {
                                        marks[i / 64] |= 1 << (i % 64);
                                    }
                                }
                                rank.include(key(from), &marks, context)?;
                            }
                        } else {
                            for &v in &ordered {
                                rank.record(v)?;
                            }
                            assert!(rank.record(key(end)).is_err());
                        }
                        assert!(rank.finish(ordered.len() + 1, context).is_err());
                        rank.finish(ordered.len(), context)?;
                        let mut expected = 0;
                        for i in 0..=end + 1 {
                            let hit = i <= end && present(i);
                            assert_eq!(rank.contains(key(i)), hit);
                            assert_eq!(rank.entry(key(i)), hit.then_some(expected));
                            expected += usize::from(hit);
                        }
                        assert_eq!(ordered.len(), expected);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(test)]
#[test]
fn final_directory_counts_word_padding_and_preserves_worker_admission() {
    // 64 words, eight local prefix words and seven absolute bases.
    let words = 64;
    let tie = 79;
    for (first, sign) in [(i64::MIN, 1), (i64::MAX, -1)] {
        let last = first + sign * (i64::try_from(words * WIDTH).unwrap() - 1);
        assert!(RankPlan::for_ordered_keys(first, last, tie).is_none());
        let cheaper = RankPlan::for_ordered_keys(first, last, tie + 1).unwrap();
        assert_eq!(cheaper.words(), words);
        assert_eq!(cheaper.bytes().unwrap(), (tie * size_of::<i64>()) as u64);
        assert!(RankPlan::for_ordered_keys(first, last + sign, tie + 1).is_none());
        assert!(RankPlan::new(first, last, tie + 1).is_none());
    }
    assert!(RankPlan::for_ordered_keys(i64::MIN, i64::MAX, 256).is_none());
    assert!(RankPlan::for_ordered_keys(i64::MAX, i64::MIN, usize::MAX).is_none());
}

#[cfg(test)]
#[test]
fn ordered_reservation_preserves_optional_owners_until_no_layout_fits() {
    use shardloom_exec::live_memory::OptionalMemoryReclaimer;
    use std::sync::{Arc, Mutex};

    #[derive(Debug)]
    struct Cache(Mutex<Option<MemoryLease>>);

    impl OptionalMemoryReclaimer for Cache {
        fn reclaim_optional_memory(&self) {
            self.0.try_lock().unwrap().take();
        }
    }

    let count = 257;
    let starts = bytes::<usize>(count).unwrap();
    // 125 words at stride 31, plus 16 local counts and 15 bases.
    let ranked = starts + bytes::<u64>(156).unwrap();
    let sparse = starts + bytes::<i64>(count).unwrap();
    for available in [ranked - 1, ranked, sparse - 1, sparse] {
        let memory = LiveMemoryPool::configurable(sparse + 1).unwrap();
        let cached = memory.reserve(sparse + 1 - available).unwrap();
        let owner: Arc<dyn OptionalMemoryReclaimer> = Arc::new(Cache(Mutex::new(Some(cached))));
        assert!(
            memory
                .try_install_optional_reclaimer(Arc::downgrade(&owner))
                .unwrap()
        );
        let (plan, lease) = RankPlan::reserve_ordered(&memory, 0, 256 * 31, count, starts).unwrap();
        assert_eq!(plan.is_some(), available < sparse);
        assert_eq!(lease.bytes(), if plan.is_some() { ranked } else { sparse });
        drop(lease);
        let remaining = if available < ranked {
            0
        } else {
            sparse + 1 - available
        };
        assert_eq!(memory.snapshot().reserved_bytes, remaining);
        assert_eq!(memory.snapshot().denied_reservations, 0);
        drop(owner);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
