//! Exact signed membership for monotone keys with gaps. A source needs
//! membership; the join also needs the ordinal in encounter order. Each
//! word holds the number of keys in preceding words, so a hit needs one
//! popcount. No auxiliary copy of the key stream survives the build.

use super::super::native_capacity::{ReservedVec, bytes};
use super::failed;
use shardloom_core::Result;
use shardloom_exec::live_memory::MemoryLease;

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
    /// Use ranks when their exact bitmap needs at most half the key bytes.
    pub(super) fn new(first: i64, last: i64, count: usize) -> Option<Self> {
        let span = usize::try_from(first.abs_diff(last).checked_add(1)?).ok()?;
        let len = span.div_ceil(WIDTH);
        (len <= count / 4).then_some(Self { first, last, len })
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
