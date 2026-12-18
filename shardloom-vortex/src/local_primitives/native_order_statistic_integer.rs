//! Frequencies live in the same charged AVL nodes as the rank order.
//! A resident root has one declared numeric column and one filter. The
//! inline counts use the same space as one scalar, even for a hot key.

use super::{
    CancellationToken, Cell, LiveMemoryPool, RankIndex, ReservedVec, Result, Root, compare_cells,
    failed, native_quantile,
};
use shardloom_core::FloatPolicy;

#[path = "native_order_statistic_dense.rs"]
pub(super) mod dense;

const WIDTH: usize = 16;
const DIVISOR: i128 = WIDTH as i128;

pub(in super::super) enum Entry {
    Scalar(Cell),
    Integers { quotient: i64, counts: [u16; WIDTH] },
    Wide(ReservedVec<WideBlock>),
    Dense(ReservedVec<dense::Block>),
}

pub(in super::super) struct WideBlock {
    quotient: i64,
    pub(super) counts: [u64; WIDTH],
}

// One counter can saturate for free. Its exact weight is the node total
// less all the other counts. Recover that difference only at selection
// or when a second saturated key needs independent full-width counts.
fn unpack(counts: &[u16; WIDTH], frequency: u64) -> Result<[u64; WIDTH]> {
    let mut values = counts.map(u64::from);
    if let Some(i) = counts.iter().position(|&n| n == u16::MAX) {
        let excess = frequency
            .checked_sub(values.iter().sum())
            .ok_or_else(|| failed("integer rank counts exceed their node weight"))?;
        values[i] += excess;
    }
    Ok(values)
}

impl Entry {
    fn observe(&mut self, offset: usize, frequency: u64, memory: &LiveMemoryPool) -> Result<()> {
        match self {
            Self::Integers { quotient, counts } => {
                if counts[offset] == u16::MAX - 1 && counts.contains(&u16::MAX) {
                    let mut wide = ReservedVec::with_capacity(memory, 1)?;
                    let mut expanded = unpack(counts, frequency)?;
                    expanded[offset] += 1;
                    wide.values.push(WideBlock {
                        quotient: *quotient,
                        counts: expanded,
                    });
                    *self = Self::Wide(wide);
                } else {
                    counts[offset] = counts[offset].saturating_add(1);
                }
            }
            Self::Wide(block) => block.values[0].counts[offset] += 1,
            Self::Scalar(_) | Self::Dense(_) => {
                return Err(failed("quantile group changed its numeric input domain"));
            }
        }
        Ok(())
    }
}

// Euclidean division keeps the residue nonnegative for negative keys too.
// The quotient of every i64 and u64 by sixteen fits i64 without narrowing
// the value domain or going through a floating-point comparison.
fn position(value: &Cell) -> Result<Option<(i64, usize)>> {
    let number = match value {
        Cell::NegativeInteger(value) => i128::from(*value),
        Cell::NonnegativeInteger(value) => i128::from(*value),
        _ => return Ok(None),
    };
    let quotient = i64::try_from(number.div_euclid(DIVISOR))
        .map_err(|_| failed("integer rank quotient exceeds its key domain"))?;
    let offset = usize::try_from(number.rem_euclid(DIVISOR))
        .map_err(|_| failed("integer rank offset exceeds its key domain"))?;
    Ok(Some((quotient, offset)))
}

impl RankIndex<Entry> {
    pub(in super::super) fn insert_with_policy(
        &mut self,
        root: Root,
        value: &Cell,
        ordinal: usize,
        cancellation: &CancellationToken,
        policy: FloatPolicy,
        memory: &LiveMemoryPool,
    ) -> Result<Root> {
        cancellation.check()?;
        native_quantile::validate(value, policy)?;
        // Every affected subtree, node and individual frequency is at most
        // the root count. Check before mutating even the first counter.
        if self.count(root) == u64::MAX {
            return Err(failed("quantile index count overflow"));
        }
        let integer = position(value)?;
        if integer.is_some()
            && self.count(root) == dense::SAMPLE
            && let Some(index) = root
        {
            self.pack_integer_root(index, cancellation, memory)?;
        }
        self.insert_inner(
            root,
            ordinal,
            || match integer {
                Some((quotient, offset)) => {
                    let mut counts = [0; WIDTH];
                    counts[offset] = 1;
                    Entry::Integers { quotient, counts }
                }
                None => Entry::Scalar(value.clone()),
            },
            &mut |node| match (integer, &mut node.value) {
                (Some((key, offset)), entry) => {
                    let quotient = match entry {
                        Entry::Integers { quotient, .. } => *quotient,
                        Entry::Wide(block) => block.values[0].quotient,
                        Entry::Dense(blocks) => {
                            return dense::Block::observe(&mut blocks.values, key, offset, ordinal);
                        }
                        Entry::Scalar(_) => {
                            return Err(failed("quantile group changed its numeric input domain"));
                        }
                    };
                    let order = key.cmp(&quotient);
                    if !order.is_eq() {
                        return Ok(Some(order));
                    }
                    if ordinal <= node.ordinal {
                        return Err(failed("quantile observation ordinal did not advance"));
                    }
                    entry.observe(offset, node.frequency, memory)?;
                    Ok(None)
                }
                (None, Entry::Scalar(previous)) => {
                    let order = compare_cells(value, previous)?;
                    // Float ties retain each original bit pattern and ordinal.
                    if order.is_eq()
                        && ordinal > node.ordinal
                        && matches!(value, Cell::Decimal(..))
                        && value == previous
                    {
                        Ok(None)
                    } else {
                        Ok(Some(order))
                    }
                }
                _ => Err(failed("quantile group changed its numeric input domain")),
            },
        )
        .map(|inserted| inserted.or(root))
    }

    pub(in super::super) fn select_pair(
        &self,
        root: Root,
        lower: u64,
        upper: u64,
        cancellation: &CancellationToken,
    ) -> Result<(Cell, Cell)> {
        let delta = upper
            .checked_sub(lower)
            .ok_or_else(|| failed("quantile endpoints are reversed"))?;
        let (node, offset) = self.at_rank(root, lower, cancellation)?;
        if delta < node.frequency - offset {
            if let Entry::Dense(blocks) = &node.value {
                return dense::Block::select(&blocks.values, offset, offset + delta);
            }
            let start = node.value.value_at(node.frequency, offset)?;
            let end = if delta == 0 {
                start.clone()
            } else {
                node.value.value_at(node.frequency, offset + delta)?
            };
            return Ok((start, end));
        }
        Ok((
            node.value.value_at(node.frequency, offset)?,
            self.select_value(root, upper, cancellation)?,
        ))
    }

    pub(in super::super) fn select_value(
        &self,
        root: Root,
        rank: u64,
        cancellation: &CancellationToken,
    ) -> Result<Cell> {
        let (node, offset) = self.at_rank(root, rank, cancellation)?;
        node.value.value_at(node.frequency, offset)
    }
}

impl Entry {
    fn value_at(&self, frequency: u64, offset: u64) -> Result<Cell> {
        match self {
            Self::Scalar(value) => Ok(value.clone()),
            Self::Integers { quotient, counts } => {
                select_bin(*quotient, &unpack(counts, frequency)?, offset)
            }
            Self::Wide(block) => {
                select_bin(block.values[0].quotient, &block.values[0].counts, offset)
            }
            Self::Dense(blocks) => {
                dense::Block::select(&blocks.values, offset, offset).map(|v| v.0)
            }
        }
    }
}

fn select_bin(quotient: i64, counts: &[u64; WIDTH], mut offset: u64) -> Result<Cell> {
    for (delta, count) in (0i128..).zip(counts.iter().copied()) {
        if offset < count {
            let number = i128::from(quotient) * DIVISOR + delta;
            return if number < 0 {
                i64::try_from(number)
                    .map(Cell::NegativeInteger)
                    .map_err(|_| failed("negative quantile rank exceeds its value domain"))
            } else {
                u64::try_from(number)
                    .map(Cell::NonnegativeInteger)
                    .map_err(|_| failed("nonnegative quantile rank exceeds its value domain"))
            };
        }
        offset -= count;
    }
    Err(failed("quantile rank exceeds its node frequencies"))
}
