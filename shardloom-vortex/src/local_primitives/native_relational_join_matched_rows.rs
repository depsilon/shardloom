//! Exact right/full-join match state in build order. A row can only become
//! matched. All ranges share this single charged bitmap until the probe ends.

use super::{LiveMemoryPool, NativeExecutionContext, ReservedVec, Result, failed};
use std::sync::atomic::{AtomicU64, Ordering};

const BITS: usize = u64::BITS as usize;

pub(super) struct MatchedRows {
    words: ReservedVec<AtomicU64>,
}

impl MatchedRows {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            words: ReservedVec::new(memory)?,
        })
    }

    pub(super) fn grow(&mut self, rows: usize) -> Result<()> {
        let words = rows.div_ceil(BITS);
        let additional = words
            .checked_sub(self.words.values.len())
            .ok_or_else(|| failed("join match bitmap cannot shrink during build"))?;
        self.words.reserve(additional)?;
        self.words.values.resize_with(words, AtomicU64::default);
        Ok(())
    }

    #[inline]
    pub(super) fn mark(&self, row: usize) {
        let word = &self.words.values[row / BITS];
        let bit = 1_u64 << (row % BITS);
        // Repeated keys need only a read once the bit is set. Concurrent
        // probes can mark different rows in one word without losing updates.
        if word.load(Ordering::Relaxed) & bit == 0 {
            word.fetch_or(bit, Ordering::Relaxed);
        }
    }

    /// Called only after the last probe (including every range task) has
    /// completed. The task joins provide synchronization. Bits carry no payload.
    pub(super) fn for_each_unmatched(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        mut visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if self.words.values.len() != rows.div_ceil(BITS) {
            return Err(failed("outer join match bitmap differs from build extent"));
        }
        for (word_index, word) in self.words.values.iter().enumerate() {
            if word_index.is_multiple_of(16) {
                context.check_cancelled()?;
            }
            let start = word_index * BITS;
            let mut remaining = !word.load(Ordering::Relaxed);
            while remaining != 0 {
                let row = start + remaining.trailing_zeros() as usize;
                if row >= rows {
                    break;
                }
                visit(row)?;
                remaining &= remaining - 1;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;

    #[test]
    fn concurrent_marking_keeps_duplicates_word_boundaries_and_padding_exact() {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                for rows in [0, 1, 63, 64, 65, 127, 128, 129, 4097] {
                    let mut matches = MatchedRows::new(&memory)?;
                    matches.grow(rows / 2)?;
                    matches.grow(rows)?;
                    let credit = memory.snapshot().reserved_bytes;
                    let matches = &matches;
                    std::thread::scope(|scope| {
                        for offset in 0..4 {
                            scope.spawn(move || {
                                for row in (offset..rows).step_by(4) {
                                    if row % 13 != 0 {
                                        matches.mark(row);
                                        matches.mark(row);
                                    }
                                    if rows > 1 {
                                        matches.mark(1);
                                    }
                                }
                            });
                        }
                    });
                    let mut missing = Vec::new();
                    matches.for_each_unmatched(rows, context, |row| {
                        missing.push(row);
                        Ok(())
                    })?;
                    assert_eq!(missing, (0..rows).step_by(13).collect::<Vec<_>>());
                    assert_eq!(memory.snapshot().reserved_bytes, credit);
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
