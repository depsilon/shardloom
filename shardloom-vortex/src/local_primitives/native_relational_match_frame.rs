//! A flush lends probe and any required build ordinals. A later
//! stage may select a slice of the parent frame or remap earlier sources.

use super::{NativeExecutionContext, ReservedVec, Result, failed};
use crate::local_primitives::native_relational_batch::consecutive_start;

#[cfg(test)]
#[path = "native_relational_match_frame_tests.rs"]
mod tests;

enum Prior<'a> {
    Probe(&'a [usize]),
    Slice {
        parent: &'a Frame<'a>,
        start: usize,
    },
    Gather {
        parent: &'a Frame<'a>,
        rows: ReservedVec<Option<ReservedVec<usize>>>,
    },
}

/// The join lends positions until its flush callback returns. An absent
/// build has no addressable row, even if a later stage remaps this frame.
pub(in crate::local_primitives) struct Frame<'a> {
    right: Option<&'a [usize]>,
    rows: usize,
    right_index: usize,
    prior: Prior<'a>,
}

fn absent() -> shardloom_core::ShardLoomError {
    failed("parent match coordinate is absent")
}

impl<'a> Frame<'a> {
    #[cfg(test)]
    pub(in crate::local_primitives) fn extend(
        parent: Option<&'a Frame<'a>>,
        parents: &'a [usize],
        right: Option<&'a [usize]>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        Self::select(parent, parents, right, context, |_| true)
    }

    /// Retain previous coordinates only for live keys and measures. A slice
    /// already borrows its parent for free. For a gather we still have to
    /// prove every parent ordinal even if the last consumer needs no source.
    pub(in crate::local_primitives) fn select(
        parent: Option<&'a Frame<'a>>,
        parents: &'a [usize],
        right: Option<&'a [usize]>,
        context: &NativeExecutionContext<'_>,
        needed: impl Fn(usize) -> bool,
    ) -> Result<Self> {
        context.check_cancelled()?;
        if right.is_some_and(|right| right.len() != parents.len()) {
            return Err(failed("match coordinate lengths differ"));
        }
        let Some(parent) = parent else {
            return Ok(Self {
                right,
                rows: parents.len(),
                right_index: 1,
                prior: Prior::Probe(parents),
            });
        };
        let right_index = parent.right_index.checked_add(1).ok_or_else(absent)?;
        let prior = if let Some(start) =
            consecutive_start(parents.len(), context, |index| Some(parents[index]))?
        {
            if start
                .checked_add(parents.len())
                .is_none_or(|end| end > parent.len())
            {
                return Err(absent());
            }
            Prior::Slice { parent, start }
        } else {
            let mut rows = ReservedVec::new(context.memory())?;
            rows.reserve(right_index)?;
            let mut checked = false;
            for source in 0..right_index {
                if !needed(source) {
                    rows.values.push(None);
                    continue;
                }
                let Some(previous) = parent.positions(source)? else {
                    rows.values.push(None);
                    continue;
                };
                let mut selected = ReservedVec::new(context.memory())?;
                selected.reserve(parents.len())?;
                for (position, &row) in parents.iter().enumerate() {
                    if position.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    selected.values.push(*previous.get(row).ok_or_else(absent)?);
                }
                checked = true;
                rows.values.push(Some(selected));
            }
            if !checked {
                for chunk in parents.chunks(1024) {
                    context.check_cancelled()?;
                    if chunk.iter().any(|&row| row >= parent.len()) {
                        return Err(absent());
                    }
                }
            }
            Prior::Gather { parent, rows }
        };
        Ok(Self {
            right,
            rows: parents.len(),
            right_index,
            prior,
        })
    }

    /// Every parent contributes exactly one match in the original order.
    /// Borrow its complete interval without constructing identity positions.
    pub(in crate::local_primitives) fn append(
        parent: &'a Frame<'a>,
        right: &'a [usize],
    ) -> Result<Self> {
        if right.len() != parent.len() {
            return Err(failed("match coordinate lengths differ"));
        }
        Ok(Self {
            right: Some(right),
            rows: right.len(),
            right_index: parent.right_index.checked_add(1).ok_or_else(absent)?,
            prior: Prior::Slice { parent, start: 0 },
        })
    }

    pub(super) fn selects(&self, expected: &Frame<'_>) -> bool {
        match self.prior {
            Prior::Probe(_) => false,
            Prior::Slice { parent, .. } | Prior::Gather { parent, .. } => {
                std::ptr::eq(parent, expected)
            }
        }
    }

    pub(in crate::local_primitives) fn len(&self) -> usize {
        self.rows
    }

    pub(in crate::local_primitives) fn source_rows(&self, source: usize) -> Result<&[usize]> {
        self.positions(source)?
            .ok_or_else(|| failed("match build coordinates are absent"))
    }

    fn positions(&self, source: usize) -> Result<Option<&[usize]>> {
        if source > self.right_index {
            return Err(failed("match source coordinates are absent"));
        }
        let mut frame = self;
        let mut offset = 0_usize;
        // Descend through borrowed intervals without growing the call stack.
        let rows = loop {
            if source == frame.right_index {
                break frame.right;
            }
            match &frame.prior {
                Prior::Probe(rows) => break Some(*rows),
                Prior::Slice { parent, start } => {
                    offset = offset.checked_add(*start).ok_or_else(absent)?;
                    frame = parent;
                }
                Prior::Gather { rows, .. } => {
                    break rows.values[source]
                        .as_ref()
                        .map(|rows| rows.values.as_slice());
                }
            }
        };
        let Some(rows) = rows else {
            return Ok(None);
        };
        rows.get(offset..)
            .and_then(|rows| rows.get(..self.len()))
            .map(Some)
            .ok_or_else(absent)
    }
}
