//! Collapse the occupied interval inside a proven dense integer root.
//! A packed node still has one AVL weight. Sparse tails can grow on either
//! side of that interval, without widening the directory or replaying rows.

use super::{
    CancellationToken, Cell, Entry, LiveMemoryPool, RankIndex, ReservedVec, Result, Root, WIDTH,
    failed, select_bin, unpack,
};
use crate::local_primitives::native_capacity::{bytes, has_headroom};
use std::cmp::Ordering;

#[cfg(test)]
#[path = "native_order_statistic_dense_tests.rs"]
mod tests;

pub(super) const SAMPLE: u64 = 512;
const MIN_BLOCKS: usize = 64;
const MAX_BLOCKS: usize = 160;

pub(in crate::local_primitives) struct Block {
    quotient: i64,
    ordinal: usize,
    weight: u64,
    counts: [u64; WIDTH],
}

impl Block {
    pub(super) fn compare(blocks: &[Self], key: i64) -> Ordering {
        if key < blocks[0].quotient {
            Ordering::Less
        } else if key > blocks[blocks.len() - 1].quotient {
            Ordering::Greater
        } else {
            Ordering::Equal
        }
    }

    pub(super) fn observe(
        blocks: &mut [Self],
        key: i64,
        offset: usize,
        ordinal: usize,
    ) -> Result<Option<Ordering>> {
        let order = Self::compare(blocks, key);
        if !order.is_eq() {
            return Ok(Some(order));
        }
        let index = usize::try_from(key - blocks[0].quotient)
            .map_err(|_| failed("integer rank block lies outside the admitted interval"))?;
        let block = &mut blocks[index];
        if block.weight != 0 && ordinal <= block.ordinal {
            return Err(failed("quantile observation ordinal did not advance"));
        }
        // The root count admitted this observation before entering the tree.
        block.ordinal = ordinal;
        block.counts[offset] += 1;
        block.weight += 1;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.quantile_dense_updates += 1;
        });
        Ok(None)
    }

    pub(super) fn select(blocks: &[Self], mut low: u64, mut high: u64) -> Result<(Cell, Cell)> {
        let mut lower = None;
        for block in blocks {
            #[cfg(all(test, debug_assertions))]
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.quantile_dense_visits += 1;
            });
            if lower.is_none() && low < block.weight {
                let value = select_bin(block.quotient, &block.counts, low)?;
                if low == high {
                    return Ok((value.clone(), value));
                }
                lower = Some(value);
            }
            if high < block.weight {
                return Ok((
                    lower.ok_or_else(|| failed("missing lower integer rank"))?,
                    select_bin(block.quotient, &block.counts, high)?,
                ));
            }
            low = low.saturating_sub(block.weight);
            high -= block.weight;
        }
        Err(failed("integer rank exceeds dense block weight"))
    }

    #[cfg(test)]
    pub(in crate::local_primitives) fn verify(blocks: &[Self], weight: u64) {
        assert_eq!(blocks.iter().map(|b| b.weight).sum::<u64>(), weight);
        for block in blocks {
            assert_eq!(block.counts.iter().sum::<u64>(), block.weight);
        }
        assert!(
            blocks
                .windows(2)
                .all(|pair| pair[0].quotient + 1 == pair[1].quotient)
        );
    }
}

impl RankIndex<Entry> {
    // Check occupancy once. The sample is smaller than the narrow counter
    // limit, so every participating entry must still be inline.
    pub(super) fn pack_integer_root(
        &mut self,
        root: usize,
        cancellation: &CancellationToken,
        memory: &LiveMemoryPool,
    ) -> Result<()> {
        let Some((first, last, occupied)) = self.span(root) else {
            return Ok(());
        };
        let Some(width) = last
            .checked_sub(first)
            .and_then(|n| usize::try_from(n).ok())
            .and_then(|n| n.checked_add(1))
        else {
            return Ok(());
        };
        if !(MIN_BLOCKS..=MAX_BLOCKS).contains(&width)
            || occupied * 4 < width * 3
            || !has_headroom(memory, bytes::<Block>(width)?)
        {
            return Ok(());
        }
        let Some(mut blocks) = ReservedVec::<Block>::try_with_capacity(memory, width)? else {
            return Ok(());
        };
        for quotient in first..=last {
            blocks.values.push(Block {
                quotient,
                ordinal: 0,
                weight: 0,
                counts: [0; WIDTH],
            });
        }
        self.populate(root, &mut blocks.values, first)?;
        cancellation.check()?;
        // No fallible work after detaching the previous nodes. The root
        // retains its ordinal and total. Released slots remain pool-owned.
        let node = &mut self.nodes.values[root];
        let left = node.left.take();
        let right = node.right.take();
        node.height = 1;
        node.frequency = node.count;
        node.value = Entry::Dense(blocks);
        self.recycle_children(left);
        self.recycle_children(right);
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.quantile_dense_slots += width as u64;
        });
        Ok(())
    }

    fn span(&self, index: usize) -> Option<(i64, i64, usize)> {
        let node = &self.nodes.values[index];
        let Entry::Integers { quotient, .. } = node.value else {
            return None;
        };
        let mut range = (quotient, quotient, 1);
        if let Some(left) = node.left {
            let (first, _, count) = self.span(left)?;
            range.0 = first;
            range.2 += count;
        }
        if let Some(right) = node.right {
            let (_, last, count) = self.span(right)?;
            range.1 = last;
            range.2 += count;
        }
        Some(range)
    }

    fn populate(&self, index: usize, blocks: &mut [Block], first: i64) -> Result<()> {
        let node = &self.nodes.values[index];
        let Entry::Integers { quotient, counts } = &node.value else {
            return Err(failed("quantile sample changed its integer domain"));
        };
        let slot = usize::try_from(*quotient - first)
            .map_err(|_| failed("quantile sample changed its lower bound"))?;
        let block = blocks
            .get_mut(slot)
            .ok_or_else(|| failed("quantile sample changed its upper bound"))?;
        block.counts = unpack(counts, node.frequency)?;
        block.ordinal = node.ordinal;
        block.weight = node.frequency;
        for child in [node.left, node.right].into_iter().flatten() {
            self.populate(child, blocks, first)?;
        }
        Ok(())
    }

    fn recycle_children(&mut self, root: Root) {
        if let Some(index) = root {
            let node = &mut self.nodes.values[index];
            let left = node.left;
            let right = node.right;
            node.left = self.free;
            node.right = None;
            node.height = 0;
            node.count = 0;
            node.frequency = 0;
            self.free = Some(index);
            self.recycle_children(left);
            self.recycle_children(right);
        }
    }
}
