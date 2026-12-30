//! Exact signed membership for monotone keys with gaps. A source needs
//! membership; the join also needs the ordinal in encounter order. Each
//! word holds the number of keys in preceding words, so a hit needs one
//! popcount. No auxiliary copy of the key stream survives the build.

use super::super::native_capacity::{ReservedVec, bytes};
use super::failed;
use shardloom_core::Result;
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};

const WIDTH: usize = u64::BITS as usize;

#[derive(Clone, Copy, Default)]
struct Word {
    bits: u64,
    before: usize,
}

pub(super) struct Ranked {
    first: i64,
    last: i64,
    words: ReservedVec<Word>,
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
        let ranked = plan.len.checked_mul(size_of::<Word>())?;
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
        if let Some(plan) = Self::new(first, last, count) {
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
        bytes::<Word>(self.len)
    }

    pub(super) fn allocate(self, lease: MemoryLease) -> Result<Ranked> {
        let mut words = ReservedVec::from_admitted(lease, self.len)?;
        words.values.resize(self.len, Word::default());
        Ok(Ranked {
            first: self.first,
            last: self.last,
            words,
        })
    }
}

impl Ranked {
    pub(super) fn retained_bytes(&self) -> Result<u64> {
        bytes::<Word>(self.words.values.capacity())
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
    pub(super) fn record(&mut self, key: i64, ordinal: usize) -> Result<()> {
        let (index, bit) = self.position(key).ok_or_else(failed)?;
        let word = self.words.values.get_mut(index).ok_or_else(failed)?;
        if word.bits == 0 {
            word.before = ordinal;
        } else if word.bits >= bit {
            return Err(failed());
        }
        word.bits |= bit;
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
        let words = &mut self.words.values[start..];
        for (i, &word) in bits.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            words.get_mut(i).ok_or_else(failed)?.bits |= word << shift;
            if shift != 0 {
                let carry = word >> (u64::BITS - shift);
                if carry != 0 {
                    words.get_mut(i + 1).ok_or_else(failed)?.bits |= carry;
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
        let mut before = 0;
        for (i, word) in self.words.values.iter_mut().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            word.before = before;
            before += word.bits.count_ones() as usize;
        }
        if before != count {
            return Err(failed());
        }
        Ok(())
    }

    #[inline]
    pub(super) fn entry(&self, key: i64) -> Option<usize> {
        let (index, bit) = self.position(key)?;
        let word = self.words.values.get(index)?;
        (word.bits & bit != 0).then(|| word.before + (word.bits & (bit - 1)).count_ones() as usize)
    }
}

#[cfg(test)]
#[test]
fn final_directory_counts_word_padding_and_preserves_worker_admission() {
    // Use a multiple of 64 words to make the tie independent of pointer size.
    let words = 64;
    let tie = words * size_of::<Word>() / size_of::<i64>();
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
    let ranked = starts + bytes::<Word>(77).unwrap();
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
        let (plan, lease) = RankPlan::reserve_ordered(&memory, 0, 256 * 19, count, starts).unwrap();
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
