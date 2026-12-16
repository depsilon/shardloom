//! Enumerate checked source positions in either direction. Only a
//! nonmonotone or unproved order needs its own ordinal buffer.

use super::{ExistingOrder, classify_order, record_order, sort};
use crate::{
    local_primitives::{native_capacity::ReservedVec, native_relational_batch::Table},
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::{cmp::Ordering, ops::Range};

pub(in crate::local_primitives) enum Ordinals<'a> {
    Preserved(Rows<'a>),
    Reversed(Rows<'a>),
    Permutation(ReservedVec<usize>),
}

impl<'a> Ordinals<'a> {
    pub(in crate::local_primitives) fn view(
        input: Rows<'a>,
        outcome: ExistingOrder,
    ) -> Option<Self> {
        match outcome {
            ExistingOrder::Preserved => Some(Self::Preserved(input)),
            ExistingOrder::StrictReverse => Some(Self::Reversed(input)),
            ExistingOrder::Disordered | ExistingOrder::UnprovenDomain => None,
        }
    }

    pub(in crate::local_primitives) fn rows(&self) -> Rows<'_> {
        match self {
            Self::Preserved(rows) => *rows,
            Self::Reversed(rows) => Rows::Reversed {
                rows,
                first: 0,
                len: rows.len(),
            },
            Self::Permutation(indices) => Rows::Positions(&indices.values),
        }
    }
}

#[derive(Clone, Copy)]
pub(in crate::local_primitives) enum Rows<'a> {
    Range {
        first: usize,
        len: usize,
    },
    // Borrow the original range or wide/compact selection from Ordinals.
    // The interval is expressed in positions within it, before reversal.
    Reversed {
        rows: &'a Rows<'a>,
        first: usize,
        len: usize,
    },
    Positions(&'a [usize]),
    U16(&'a [u16]),
    U32(&'a [u32]),
}

impl<'a> Rows<'a> {
    pub(in crate::local_primitives) fn all(len: usize) -> Self {
        Self::Range { first: 0, len }
    }

    pub(in crate::local_primitives) fn len(self) -> usize {
        match self {
            Self::Range { len, .. } | Self::Reversed { len, .. } => len,
            Self::Positions(rows) => rows.len(),
            Self::U16(rows) => rows.len(),
            Self::U32(rows) => rows.len(),
        }
    }

    pub(in crate::local_primitives) fn slice(self, range: Range<usize>) -> Self {
        assert!(range.start <= range.end && range.end <= self.len());
        match self {
            Self::Range { first, .. } => Self::Range {
                first: first + range.start,
                len: range.len(),
            },
            Self::Reversed { rows, first, len } => Self::Reversed {
                rows,
                first: first + (len - range.end),
                len: range.len(),
            },
            Self::Positions(rows) => Self::Positions(&rows[range]),
            Self::U16(rows) => Self::U16(&rows[range]),
            Self::U32(rows) => Self::U32(&rows[range]),
        }
    }

    pub(in crate::local_primitives) fn get(self, position: usize) -> Option<usize> {
        match self {
            Self::Range { first, len } => (position < len).then(|| first + position),
            Self::Reversed { rows, first, len } => {
                if position < len {
                    rows.get(first + (len - 1 - position))
                } else {
                    None
                }
            }
            Self::Positions(rows) => rows.get(position).copied(),
            Self::U16(rows) => rows.get(position).copied().map(usize::from),
            Self::U32(rows) => rows.get(position).map(|&row| row as usize),
        }
    }

    pub(in crate::local_primitives) fn iter(self) -> impl ExactSizeIterator<Item = usize> + 'a {
        (0..self.len()).map(move |index| self.at(index))
    }

    pub(in crate::local_primitives) fn at(self, position: usize) -> usize {
        self.get(position)
            .expect("position inside admitted row order")
    }
}

/// Every subsequence of a monotone input is monotone. Traverse a source
/// backwards only when strict order proves there are no ties to reverse.
/// Only a single fully present integer key can use this typed proof. The
/// caller has already established the comparison domain and NULL policy.
pub(in crate::local_primitives) struct OrderedSubsequences<'a> {
    table: &'a Table,
    reversed: bool,
}

impl<'a> OrderedSubsequences<'a> {
    pub(in crate::local_primitives) fn prove(
        table: &'a Table,
        key: usize,
        descending: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        use crate::local_primitives::native_relational_keys::KeyColumn;
        use vortex::array::match_each_integer_ptype;

        let mut last: Option<i128> = None;
        let mut reversed = None;
        for (_, batch) in table.batches() {
            context.check_cancelled()?;
            let Some(KeyColumn::Numeric(owner)) = batch.key_column(key) else {
                return Ok(None);
            };
            if owner.len() != batch.array.len() || !owner.is_integer() || !owner.all_valid() {
                return Ok(None);
            }
            // Widen only the two endpoint values across each block boundary.
            // This comparison is exact for all signed and unsigned widths.
            match_each_integer_ptype!(owner.ptype(), |T| {
                for block in owner.primitive().as_slice::<T>().chunks(1024) {
                    context.check_cancelled()?;
                    let first = i128::from(block[0]);
                    // Choose a direction once, even if the first batch had
                    // only one row. A tie can only choose forward traversal.
                    if reversed.is_none() {
                        reversed = last
                            .map(|end| end.cmp(&first))
                            .or_else(|| block.get(1).map(|next| block[0].cmp(next)))
                            .map(|step| {
                                if descending {
                                    step.is_lt()
                                } else {
                                    step.is_gt()
                                }
                            });
                    }
                    let ordered = match (descending, reversed.unwrap_or(false)) {
                        (false, false) => last.is_none_or(|end| end <= first) && block.is_sorted(),
                        (true, false) => {
                            last.is_none_or(|end| end >= first) && block.is_sorted_by(|a, b| a >= b)
                        }
                        (false, true) => {
                            last.is_none_or(|end| end > first) && block.is_sorted_by(|a, b| a > b)
                        }
                        (true, true) => {
                            last.is_none_or(|end| end < first) && block.is_sorted_by(|a, b| a < b)
                        }
                    };
                    if !ordered {
                        return Ok(None);
                    }
                    last = Some(i128::from(block[block.len() - 1]));
                }
            });
        }
        context.check_cancelled()?;
        Ok(Some(Self {
            table,
            reversed: reversed.unwrap_or(false),
        }))
    }

    pub(in crate::local_primitives) fn reversed(&self) -> bool {
        self.reversed
    }

    pub(in crate::local_primitives) fn record(
        &self,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        debug_assert!(rows <= self.table.rows());
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            if self.reversed {
                counts.window_reversed_subsequence_rows += rows as u64;
            } else {
                counts.window_preserved_subsequence_rows += rows as u64;
            }
        });
        let outcome = if self.reversed {
            ExistingOrder::StrictReverse
        } else {
            ExistingOrder::Preserved
        };
        record_order(context, outcome, rows)
    }
}

/// Admission precedes validation. An unproved comparison domain retains the
/// original heap's comparison and failure order. The optional partition step
/// applies only to a proven, disordered domain and cannot change the row set.
pub(in crate::local_primitives) fn order_source<'a>(
    input: Rows<'a>,
    context: &NativeExecutionContext<'_>,
    validate_domain: impl FnOnce() -> Result<bool>,
    compare: impl FnMut(usize, usize) -> Result<Ordering>,
    partition: impl FnOnce(&mut ReservedVec<usize>) -> Result<bool>,
) -> Result<Ordinals<'a>> {
    let count = input.len();
    let headroom = ReservedVec::<usize>::hold_initial(context.memory(), count)?;
    order_with_view(
        input,
        context,
        validate_domain()?,
        compare,
        |outcome, compare| {
            let mut ordinals = ReservedVec::from_initial(headroom, count)?;
            for row in 0..count {
                if row.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                ordinals.values.push(input.at(row));
            }
            if outcome == ExistingOrder::UnprovenDomain || !partition(&mut ordinals)? {
                sort(&mut ordinals.values, context.cancellation(), compare)?;
            }
            Ok(ordinals)
        },
    )
}

/// Reuse the ordered source, including descending slices, before paying for
/// positions. Only a validated owner may substitute a bounded permutation.
pub(in crate::local_primitives) fn order_with_view<'a, C>(
    input: Rows<'a>,
    context: &NativeExecutionContext<'_>,
    comparisons_validated: bool,
    mut compare: C,
    permutation: impl FnOnce(ExistingOrder, C) -> Result<ReservedVec<usize>>,
) -> Result<Ordinals<'a>>
where
    C: FnMut(usize, usize) -> Result<Ordering>,
{
    let outcome = classify_order(
        input.iter(),
        context.cancellation(),
        comparisons_validated,
        &mut compare,
    )?;
    let order = if let Some(view) = Ordinals::view(input, outcome) {
        drop(permutation);
        view
    } else {
        Ordinals::Permutation(permutation(outcome, compare)?)
    };
    record_order(context, outcome, input.len())?;
    Ok(order)
}
