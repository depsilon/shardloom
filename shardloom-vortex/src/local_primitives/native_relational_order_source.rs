//! Enumerate checked source positions in either direction. Only a
//! nonmonotone or unproved order needs its own ordinal buffer.

use super::{ExistingOrder, classify_order, record_order, sort};
use crate::{
    local_primitives::native_capacity::ReservedVec, resident_session::NativeExecutionContext,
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
    Compact(&'a [u16]),
}

impl<'a> Rows<'a> {
    pub(in crate::local_primitives) fn all(len: usize) -> Self {
        Self::Range { first: 0, len }
    }

    pub(in crate::local_primitives) fn len(self) -> usize {
        match self {
            Self::Range { len, .. } | Self::Reversed { len, .. } => len,
            Self::Positions(rows) => rows.len(),
            Self::Compact(rows) => rows.len(),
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
            Self::Compact(rows) => Self::Compact(&rows[range]),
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
            Self::Compact(rows) => rows.get(position).copied().map(usize::from),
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
