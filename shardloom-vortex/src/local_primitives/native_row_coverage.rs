//! Exact monotone membership in a bounded native row or dictionary domain.
//! Each owner keeps its own charged coverage for one immutable set of ordinals.

use super::{native_capacity::ReservedVec, native_relational_batch::failed};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use std::sync::atomic::{AtomicU64, Ordering};

const BITS: usize = u64::BITS as usize;

pub(super) struct RowCoverage {
    words: ReservedVec<AtomicU64>,
}

impl RowCoverage {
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

    /// Optional membership has an immutable extent. Declining credit must
    /// leave the caller able to complete its ordinary validation.
    pub(super) fn try_for_domain(
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        use crate::local_primitives::native_capacity::{bytes, has_headroom};
        let words = rows.div_ceil(BITS);
        context.check_cancelled()?;
        let memory = context.memory();
        if words == 0 || !has_headroom(memory, bytes::<AtomicU64>(words)?) {
            return Ok(None);
        }
        let Some(mut owned) = ReservedVec::try_with_capacity(memory, words)? else {
            return Ok(None);
        };
        for start in (0..words).step_by(1024) {
            context.check_cancelled()?;
            owned
                .values
                .resize_with((start + 1024).min(words), AtomicU64::default);
        }
        Ok(Some(Self { words: owned }))
    }

    /// Membership conveys no payload. A concurrent reader may miss a new
    /// bit and validate a value again, but can never infer an unset bit.
    #[inline]
    pub(super) fn contains(&self, row: usize) -> bool {
        self.words.values[row / BITS].load(Ordering::Relaxed) & (1_u64 << (row % BITS)) != 0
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

    /// Exclusive access allows a worker to count first insertions without
    /// an atomic read-modify-write on every input row.
    #[inline]
    pub(super) fn insert(&mut self, row: usize) -> bool {
        let word = self.words.values[row / BITS].get_mut();
        let bit = 1_u64 << (row % BITS);
        let new = *word & bit == 0;
        *word |= bit;
        new
    }

    /// The caller has proved equal coordinate origins and extents. Count
    /// only newly covered bits, including the final partial word.
    pub(super) fn union(
        &mut self,
        other: &Self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        if self.words.values.len() != other.words.values.len() {
            return Err(failed("coverage word counts differ"));
        }
        let mut added = 0;
        for (i, (word, incoming)) in self
            .words
            .values
            .iter_mut()
            .zip(&other.words.values)
            .enumerate()
        {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let word = word.get_mut();
            let bits = incoming.load(Ordering::Relaxed);
            added += u64::from((bits & !*word).count_ones());
            *word |= bits;
        }
        Ok(added)
    }

    /// Called only after the last probe (including every range task) has
    /// completed. The task joins provide synchronization. Bits carry no payload.
    pub(super) fn for_each_unmatched(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        self.visit::<false>(rows, context, visit)
    }

    pub(super) fn for_each_marked(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        self.visit::<true>(rows, context, visit)
    }

    fn visit<const MARKED: bool>(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        mut visit: impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        if self.words.values.len() != rows.div_ceil(BITS) {
            return Err(failed(if MARKED {
                "membership bitmap differs from domain extent"
            } else {
                "outer join match bitmap differs from build extent"
            }));
        }
        for (word_index, word) in self.words.values.iter().enumerate() {
            if word_index.is_multiple_of(16) {
                context.check_cancelled()?;
            }
            let start = word_index * BITS;
            let bits = word.load(Ordering::Relaxed);
            let mut remaining = if MARKED { bits } else { !bits };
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
    fn optional_domain_receipt_reserves_the_exact_bitmap_or_declines_without_a_denial() {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let token = CancellationToken::default();
        let cancelled = session
            .with_native_execution_context(&token, |context| {
                let before = memory.snapshot();
                let rows = 500_000;
                let charge = 62_504;
                assert!(RowCoverage::try_for_domain(0, context)?.is_none());
                let held =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - charge * 16 + 1)?;
                assert!(RowCoverage::try_for_domain(rows, context)?.is_none());
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
                drop(held);
                let receipt = RowCoverage::try_for_domain(rows, context)?.unwrap();
                assert_eq!(
                    memory.snapshot().reserved_bytes,
                    before.reserved_bytes + charge
                );
                for row in [0, 63, 64, 65, 65_536, rows - 1] {
                    assert!(!receipt.contains(row));
                    receipt.mark(row);
                    assert!(receipt.contains(row));
                }
                assert!(!receipt.contains(rows - 2));
                drop(receipt);
                token.cancel();
                assert!(RowCoverage::try_for_domain(rows, context).is_err());
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                Ok(())
            })
            .unwrap_err();
        assert!(cancelled.to_string().contains("execution cancelled"));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }

    #[test]
    fn concurrent_marking_keeps_duplicates_word_boundaries_and_padding_exact() {
        let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                for rows in [0, 1, 63, 64, 65, 127, 128, 129, 4097] {
                    let mut matches = RowCoverage::new(&memory)?;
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
                    for row in 0..rows {
                        assert_eq!(matches.contains(row), row % 13 != 0);
                    }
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
