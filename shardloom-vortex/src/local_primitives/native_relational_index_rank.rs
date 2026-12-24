//! Exact signed membership for monotone keys with gaps. A source needs
//! membership; the join also needs the ordinal in encounter order. Each
//! word holds the number of keys in preceding words, so a hit needs one
//! popcount. No auxiliary copy of the key stream survives the build.

use super::super::native_capacity::{ReservedVec, bytes, has_headroom};
use super::failed;
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;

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

impl Ranked {
    /// Only replace the original run keys when the exact bitmap costs
    /// at most half their storage. The first-row offsets are independent.
    pub(super) fn admit(
        first: i64,
        last: i64,
        count: usize,
        starts_bytes: u64,
        memory: &LiveMemoryPool,
    ) -> Result<Option<Self>> {
        let Some(span) = first.abs_diff(last).checked_add(1) else {
            return Ok(None);
        };
        let Ok(span) = usize::try_from(span) else {
            return Ok(None);
        };
        let len = span.div_ceil(WIDTH);
        if len > count / 4 {
            return Ok(None);
        }
        let storage = bytes::<Word>(len)?;
        if storage > bytes::<i64>(count)? / 2
            || !storage
                .checked_add(starts_bytes)
                .is_some_and(|n| has_headroom(memory, n))
        {
            return Ok(None);
        }
        let Some(mut words) = ReservedVec::try_with_capacity(memory, len)? else {
            return Ok(None);
        };
        words.values.resize(len, Word::default());
        Ok(Some(Self { first, last, words }))
    }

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

    #[inline]
    pub(super) fn entry(&self, key: i64) -> Option<usize> {
        let (index, bit) = self.position(key)?;
        let word = self.words.values.get(index)?;
        (word.bits & bit != 0).then(|| word.before + (word.bits & (bit - 1)).count_ones() as usize)
    }
}
