// SPDX-License-Identifier: Apache-2.0
//! Sparse integer membership keyed by 64-value block. Set operations and
//! grouped distinct counts share probing, cancellation and live memory.
//! A vacant key retains no evidence until its owner combines the first mask.

use super::{NativeExecutionContext, ReservedVec, Result, failed};
use crate::local_primitives::scalar_distinct_partitions::bucket;
use shardloom_exec::live_memory::LiveMemoryPool;

pub(super) trait Block: Copy + Default {
    fn empty(self) -> bool;
    fn hash(self) -> u64;
    fn matches(self, other: Self) -> bool;
    fn vacant(self) -> Self;
}

pub(super) struct Directory<W> {
    words: ReservedVec<W>,
    used: usize,
}

impl<W: Block> Directory<W> {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            words: ReservedVec::new(memory)?,
            used: 0,
        })
    }

    fn find(words: &[W], word: W, context: &NativeExecutionContext<'_>) -> Result<usize> {
        let mut slot = bucket(word.hash(), words.len());
        let mut probes = 0_usize;
        while !words[slot].empty() && !words[slot].matches(word) {
            probes += 1;
            if probes.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            slot = (slot + 1) & (words.len() - 1);
        }
        Ok(slot)
    }

    fn grow(&mut self, context: &NativeExecutionContext<'_>) -> Result<()> {
        let capacity = self
            .words
            .values
            .len()
            .max(8)
            .checked_mul(2)
            .ok_or_else(|| failed("set membership extent overflow"))?;
        let mut next = ReservedVec::with_capacity(context.memory(), capacity)?;
        for base in (0..capacity).step_by(1024) {
            context.check_cancelled()?;
            next.values
                .resize((base + 1024).min(capacity), W::default());
        }
        for (i, word) in self.words.values.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if !word.empty() {
                let slot = Self::find(&next.values, *word, context)?;
                next.values[slot] = *word;
            }
        }
        self.words = next;
        Ok(())
    }

    pub(super) fn entry(
        &mut self,
        word: W,
        context: &NativeExecutionContext<'_>,
    ) -> Result<&mut W> {
        if self.words.values.is_empty() {
            self.grow(context)?;
        }
        let mut slot = Self::find(&self.words.values, word, context)?;
        if self.words.values[slot].empty() {
            if self.used >= self.words.values.len() / 2 {
                self.grow(context)?;
                slot = Self::find(&self.words.values, word, context)?;
            }
            self.words.values[slot] = word.vacant();
            self.used += 1;
        }
        Ok(&mut self.words.values[slot])
    }

    pub(super) fn visit(
        &self,
        context: &NativeExecutionContext<'_>,
        mut visit: impl FnMut(W) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        for (i, word) in self.words.values.iter().copied().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if !word.empty() {
                visit(word)?;
            }
        }
        context.check_cancelled()
    }

    #[cfg(test)]
    pub(super) fn capacity(&self) -> usize {
        self.words.values.capacity()
    }
}
