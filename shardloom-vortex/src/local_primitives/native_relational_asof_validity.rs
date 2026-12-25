// SPDX-License-Identifier: Apache-2.0
//! Query-local summaries of complete validity spans already examined in order.
//! Unknown spans stay eligible. No second read or eager traversal of a spill run.

use super::{NativeExecutionContext, ReservedVec, Result};
use crate::local_primitives::native_capacity::{bytes, has_headroom};

const BLOCK: usize = 128;
const UNKNOWN: i128 = i128::MIN;
pub(super) const MISSING: i128 = i128::MAX;

/// All admitted integer and temporal ticks fit strictly between the sentinels.
/// Keep only the minimum non-null start per *complete* block and subtree.
/// Even across partitions a skipped interval cannot contain an eligible row.
pub(super) struct Starts {
    leaves: usize,
    minima: ReservedVec<i128>,
}

impl Starts {
    pub(super) fn admit(rows: usize, context: &NativeExecutionContext<'_>) -> Result<Option<Self>> {
        let blocks = rows / BLOCK;
        if blocks < 2 {
            return Ok(None);
        }
        let leaves = blocks.next_power_of_two();
        let size = 2 * leaves;
        let memory = context.memory();
        if !has_headroom(memory, bytes::<i128>(size)?) {
            return Ok(None);
        }
        let Some(mut minima) = ReservedVec::try_with_capacity(memory, size)? else {
            return Ok(None);
        };
        while minima.values.len() < size {
            context.check_cancelled()?;
            minima
                .values
                .resize((minima.values.len() + 4096).min(size), UNKNOWN);
        }
        Ok(Some(Self { leaves, minima }))
    }

    // Find the rightmost full block below end that might contain a match.
    fn preceding(&self, end: usize, probe: i128) -> Option<usize> {
        // Cover [0, end) from the right with aligned power-of-two spans.
        // This includes the root when the final block fills the entire tree.
        let mut remaining = end;
        while remaining > 0 {
            let shift = remaining.trailing_zeros();
            let mut node = ((self.leaves + remaining) >> shift) - 1;
            if self.minima.values[node] <= probe {
                while node < self.leaves {
                    let right = 2 * node + 1;
                    node = if self.minima.values[right] <= probe {
                        right
                    } else {
                        right - 1
                    };
                }
                return Some(node - self.leaves);
            }
            remaining &= remaining - 1;
        }
        None
    }

    fn record(&mut self, block: usize, minimum: i128) {
        let mut node = self.leaves + block;
        self.minima.values[node] = minimum;
        while node > 1 {
            node /= 2;
            let value = self.minima.values[2 * node].min(self.minima.values[2 * node + 1]);
            if value == self.minima.values[node] {
                break;
            }
            self.minima.values[node] = value;
        }
    }
}

pub(super) struct Span {
    pub(super) first: usize,
    pub(super) end: usize,
}

impl Span {
    pub(super) fn before(index: Option<&Starts>, end: usize, probe: i128) -> Option<Self> {
        if end == 0 {
            return None;
        }
        if let Some(index) = index
            && end.is_multiple_of(BLOCK)
        {
            let first = index.preceding(end / BLOCK, probe)? * BLOCK;
            return Some(Self {
                first,
                end: first + BLOCK,
            });
        }
        Some(Self {
            first: (end - 1) / BLOCK * BLOCK,
            end,
        })
    }

    pub(super) fn record(&self, index: Option<&mut Starts>, minimum: i128) {
        if self.end - self.first == BLOCK
            && let Some(index) = index
        {
            index.record(self.first / BLOCK, minimum);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use shardloom_exec::live_memory::LiveMemoryPool;

    #[test]
    fn unknown_partial_and_missing_spans_cannot_hide_eligible_starts() {
        let pool = LiveMemoryPool::new(1 << 16).unwrap();
        let mut minima = ReservedVec::with_capacity(&pool, 32).unwrap();
        minima.values.resize(32, UNKNOWN);
        let mut starts = Starts { leaves: 16, minima };
        let mut expected = [UNKNOWN; 16];
        for block in [15, 2, 4, 8, 7, 9, 10, 1, 0, 13, 6, 5, 14, 3, 11, 12] {
            let min = if block % 3 == 0 {
                MISSING
            } else {
                i128::try_from(block).unwrap() - 7
            };
            starts.record(block, min);
            expected[block] = min;
            for end in 0..=16 {
                for probe in [-18, -4, 0, 5, 19] {
                    assert_eq!(
                        starts.preceding(end, probe),
                        expected[..end].iter().rposition(|&t| t <= probe)
                    );
                }
            }
        }
        let span = Span::before(Some(&starts), 5 * BLOCK + 1, -18).unwrap();
        assert_eq!(span.first, 5 * BLOCK);
        span.record(Some(&mut starts), MISSING);
        assert_eq!(starts.preceding(6, -2), Some(5));
    }
}
