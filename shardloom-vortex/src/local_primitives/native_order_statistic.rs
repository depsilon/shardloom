//! Charged order statistics with stable observation ordinals. AVL
//! height bounds update/selection work; departed nodes return to a free list.
//! Native spill owns partition/value files separately from this active index.
//! Numeric domains retain exact cells; native ordered domains compare source
//! ordinals through their existing owner and retain no copied key payload.

use super::{
    native_capacity::ReservedVec,
    native_quantile,
    native_relational_batch::failed,
    native_relational_keys::{Cell, compare_cells},
};
use shardloom_core::Result;
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::cmp::Ordering;

pub(super) type Root = Option<usize>;

struct Node {
    value: Cell,
    ordinal: usize,
    left: Root,
    right: Root,
    height: u8,
    frequency: u32,
    count: u64,
}

impl Node {
    fn increment_count(&mut self) -> Result<()> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| failed("quantile index count overflow"))?;
        Ok(())
    }
}

/// Moving frames need the original ordinal for removal and result gathering.
/// A resident aggregate only selects values and can retain their multiplicity.
pub(super) type Arena = RankIndex<false>;
pub(super) type AggregateRanks = RankIndex<true>;

pub(super) struct RankIndex<const COUNTED: bool> {
    nodes: ReservedVec<Node>,
    free: Root,
}

impl<const COUNTED: bool> RankIndex<COUNTED> {
    pub(super) fn new(memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            nodes: ReservedVec::new(memory)?,
            free: None,
        })
    }

    pub(super) fn count(&self, root: Root) -> u64 {
        root.map_or(0, |index| self.nodes.values[index].count)
    }

    fn height(&self, root: Root) -> u8 {
        root.map_or(0, |index| self.nodes.values[index].height)
    }

    fn refresh(&mut self, index: usize) -> Result<()> {
        let node = &self.nodes.values[index];
        let count = self
            .count(node.left)
            .checked_add(self.count(node.right))
            .and_then(|count| {
                count.checked_add(if COUNTED {
                    u64::from(node.frequency)
                } else {
                    1
                })
            })
            .ok_or_else(|| failed("quantile index count overflow"))?;
        let height = self
            .height(node.left)
            .max(self.height(node.right))
            .checked_add(1)
            .ok_or_else(|| failed("quantile index height overflow"))?;
        let node = &mut self.nodes.values[index];
        node.count = count;
        node.height = height;
        Ok(())
    }

    fn rotate_left(&mut self, index: usize) -> Result<usize> {
        let next = self.nodes.values[index]
            .right
            .ok_or_else(|| failed("quantile rotation lost its right child"))?;
        self.nodes.values[index].right = self.nodes.values[next].left;
        self.nodes.values[next].left = Some(index);
        self.refresh(index)?;
        self.refresh(next)?;
        Ok(next)
    }

    fn rotate_right(&mut self, index: usize) -> Result<usize> {
        let next = self.nodes.values[index]
            .left
            .ok_or_else(|| failed("quantile rotation lost its left child"))?;
        self.nodes.values[index].left = self.nodes.values[next].right;
        self.nodes.values[next].right = Some(index);
        self.refresh(index)?;
        self.refresh(next)?;
        Ok(next)
    }

    fn balance(&mut self, index: usize) -> Result<usize> {
        self.refresh(index)?;
        let node = &self.nodes.values[index];
        let delta = i16::from(self.height(node.left)) - i16::from(self.height(node.right));
        if delta > 1 {
            let child = node
                .left
                .ok_or_else(|| failed("quantile balance lost its left child"))?;
            let node = &self.nodes.values[child];
            if self.height(node.left) < self.height(node.right) {
                self.nodes.values[index].left = Some(self.rotate_left(child)?);
            }
            self.rotate_right(index)
        } else if delta < -1 {
            let child = node
                .right
                .ok_or_else(|| failed("quantile balance lost its right child"))?;
            let node = &self.nodes.values[child];
            if self.height(node.right) < self.height(node.left) {
                self.nodes.values[index].right = Some(self.rotate_right(child)?);
            }
            self.rotate_left(index)
        } else {
            Ok(index)
        }
    }

    fn allocate(&mut self, value: Cell, ordinal: usize) -> Result<usize> {
        let node = Node {
            value,
            ordinal,
            left: None,
            right: None,
            height: 1,
            frequency: 1,
            count: 1,
        };
        if let Some(index) = self.free {
            self.free = self.nodes.values[index].left;
            self.nodes.values[index] = node;
            Ok(index)
        } else {
            let index = self.nodes.values.len();
            self.nodes.push(node)?;
            Ok(index)
        }
    }

    pub(super) fn insert_with_policy(
        &mut self,
        root: Root,
        value: Cell,
        ordinal: usize,
        cancellation: &CancellationToken,
        policy: shardloom_core::FloatPolicy,
    ) -> Result<Root> {
        cancellation.check()?;
        native_quantile::validate(&value, policy)?;
        if COUNTED && self.count(root) == u64::MAX {
            return Err(failed("quantile index count overflow"));
        }
        self.insert_inner(root, value, ordinal, &mut |left, _, right, _| {
            compare_cells(left, right)
        })
        .map(|inserted| inserted.or(root))
    }

    // Recursion follows one AVL path. None means only frequencies changed.
    // In that case ancestors gain one observation without any structural work.
    fn insert_inner(
        &mut self,
        root: Root,
        value: Cell,
        ordinal: usize,
        compare: &mut impl FnMut(&Cell, usize, &Cell, usize) -> Result<Ordering>,
    ) -> Result<Root> {
        let Some(index) = root else {
            return self.allocate(value, ordinal).map(Some);
        };
        let node = &self.nodes.values[index];
        let order = compare(&value, ordinal, &node.value, node.ordinal)?;
        // One root belongs to one declared numeric input and filter. Only
        // value-only reductions can share an exact representative. Float
        // keys may compare equal despite different bits. Keep their ordinals.
        if COUNTED
            && order.is_eq()
            && ordinal > node.ordinal
            && node.frequency < u32::MAX
            && matches!(
                value,
                Cell::NegativeInteger(_) | Cell::NonnegativeInteger(_) | Cell::Decimal(..)
            )
            && value == node.value
        {
            let node = &mut self.nodes.values[index];
            node.increment_count()?;
            node.frequency += 1;
            node.ordinal = ordinal;
            return Ok(None);
        }
        // A saturated frequency continues in a new node in ordinal order.
        let right = match order.then_with(|| ordinal.cmp(&node.ordinal)) {
            Ordering::Less => false,
            Ordering::Greater => true,
            Ordering::Equal => {
                return Err(failed("quantile observation ordinal was inserted twice"));
            }
        };
        let child = if right { node.right } else { node.left };
        let Some(inserted) = self.insert_inner(child, value, ordinal, compare)? else {
            self.nodes.values[index].increment_count()?;
            return Ok(None);
        };
        let parent = &mut self.nodes.values[index];
        if right {
            parent.right = Some(inserted);
        } else {
            parent.left = Some(inserted);
        }
        self.balance(index).map(Some)
    }

    fn at_rank(
        &self,
        root: Root,
        mut rank: u64,
        cancellation: &CancellationToken,
    ) -> Result<&Node> {
        cancellation.check()?;
        if rank >= self.count(root) {
            return Err(failed("quantile selected rank exceeds active observations"));
        }
        let mut next = root;
        while let Some(index) = next {
            let node = &self.nodes.values[index];
            let left = self.count(node.left);
            if rank < left {
                next = node.left;
            } else {
                rank -= left;
                let frequency = if COUNTED {
                    u64::from(node.frequency)
                } else {
                    1
                };
                if rank < frequency {
                    return Ok(node);
                }
                rank -= frequency;
                next = node.right;
            }
        }
        Err(failed("quantile index lost its selected observation"))
    }
}

impl RankIndex<true> {
    pub(super) fn select_value(
        &self,
        root: Root,
        rank: u64,
        cancellation: &CancellationToken,
    ) -> Result<&Cell> {
        Ok(&self.at_rank(root, rank, cancellation)?.value)
    }
}

impl RankIndex<false> {
    pub(super) fn select(
        &self,
        root: Root,
        rank: u64,
        cancellation: &CancellationToken,
    ) -> Result<(&Cell, usize)> {
        let node = self.at_rank(root, rank, cancellation)?;
        Ok((&node.value, node.ordinal))
    }

    fn compare(
        &self,
        index: usize,
        value: &Cell,
        ordinal: usize,
        compare: &mut impl FnMut(&Cell, usize, &Cell, usize) -> Result<Ordering>,
    ) -> Result<Ordering> {
        let node = &self.nodes.values[index];
        Ok(compare(value, ordinal, &node.value, node.ordinal)?
            .then_with(|| ordinal.cmp(&node.ordinal)))
    }

    fn release(&mut self, index: usize) {
        self.nodes.values[index] = Node {
            value: Cell::Null,
            ordinal: 0,
            left: self.free,
            right: None,
            height: 0,
            frequency: 0,
            count: 0,
        };
        self.free = Some(index);
    }

    #[cfg(test)]
    pub(super) fn insert(
        &mut self,
        root: Root,
        value: Cell,
        ordinal: usize,
        cancellation: &CancellationToken,
    ) -> Result<Root> {
        self.insert_with_policy(
            root,
            value,
            ordinal,
            cancellation,
            shardloom_core::FloatPolicy::Strict,
        )
    }

    /// Retain only a source ordinal under its owner's native comparison. Stable
    /// ordinal order breaks equal keys, just as for the numeric entry point.
    pub(super) fn insert_by(
        &mut self,
        root: Root,
        ordinal: usize,
        cancellation: &CancellationToken,
        mut compare: impl FnMut(usize, usize) -> Result<Ordering>,
    ) -> Result<Root> {
        cancellation.check()?;
        self.insert_inner(root, Cell::Null, ordinal, &mut |_, left, _, right| {
            compare(left, right)
        })
    }

    pub(super) fn remove(
        &mut self,
        root: Root,
        value: &Cell,
        ordinal: usize,
        cancellation: &CancellationToken,
    ) -> Result<Root> {
        cancellation.check()?;
        self.remove_inner(root, value, ordinal, &mut |left, _, right, _| {
            compare_cells(left, right)
        })
    }

    pub(super) fn remove_by(
        &mut self,
        root: Root,
        ordinal: usize,
        cancellation: &CancellationToken,
        mut compare: impl FnMut(usize, usize) -> Result<Ordering>,
    ) -> Result<Root> {
        cancellation.check()?;
        self.remove_inner(root, &Cell::Null, ordinal, &mut |_, left, _, right| {
            compare(left, right)
        })
    }

    fn remove_inner(
        &mut self,
        root: Root,
        value: &Cell,
        ordinal: usize,
        compare: &mut impl FnMut(&Cell, usize, &Cell, usize) -> Result<Ordering>,
    ) -> Result<Root> {
        let index = root.ok_or_else(|| failed("departed quantile observation is absent"))?;
        match self.compare(index, value, ordinal, compare)? {
            Ordering::Less => {
                self.nodes.values[index].left =
                    self.remove_inner(self.nodes.values[index].left, value, ordinal, compare)?;
            }
            Ordering::Greater => {
                self.nodes.values[index].right =
                    self.remove_inner(self.nodes.values[index].right, value, ordinal, compare)?;
            }
            Ordering::Equal => {
                let node = &self.nodes.values[index];
                match (node.left, node.right) {
                    (None, next) | (next, None) => {
                        self.release(index);
                        return Ok(next);
                    }
                    (Some(_), Some(right)) => {
                        let mut next = right;
                        while let Some(left) = self.nodes.values[next].left {
                            next = left;
                        }
                        let value = self.nodes.values[next].value.clone();
                        let ordinal = self.nodes.values[next].ordinal;
                        let child = self.remove_inner(Some(right), &value, ordinal, compare)?;
                        let node = &mut self.nodes.values[index];
                        node.value = value;
                        node.ordinal = ordinal;
                        node.right = child;
                    }
                }
            }
        }
        self.balance(index).map(Some)
    }

    /// Linear ordered output with logarithmic stack depth and no temporary
    /// row-sized traversal container. The caller owns and charges its output.
    pub(super) fn visit(
        &self,
        root: Root,
        cancellation: &CancellationToken,
        consume: &mut impl FnMut(usize) -> Result<()>,
    ) -> Result<()> {
        cancellation.check()?;
        let Some(index) = root else {
            return Ok(());
        };
        let node = &self.nodes.values[index];
        self.visit(node.left, cancellation, consume)?;
        consume(node.ordinal)?;
        self.visit(node.right, cancellation, consume)
    }
}

#[cfg(test)]
#[path = "native_order_statistic_tests.rs"]
mod tests;
