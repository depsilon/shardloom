//! A flush lends both probe and build ordinals to its consumer. A later
//! stage may select a slice of the parent frame or remap earlier sources.

use super::{NativeExecutionContext, ReservedVec, Result, failed};
use crate::local_primitives::native_relational_batch::consecutive_start;

#[cfg(test)]
#[path = "native_relational_match_frame_tests.rs"]
mod tests;

enum Prior<'a> {
    Probe(&'a [usize]),
    Slice { parent: &'a Frame<'a>, start: usize },
    Gather(ReservedVec<ReservedVec<usize>>),
}

/// The join owns the right ordinals until its flush callback returns. Every
/// earlier source has the same length within this frame, by construction.
pub(in crate::local_primitives) struct Frame<'a> {
    right: &'a [usize],
    right_index: usize,
    prior: Prior<'a>,
}

fn absent() -> shardloom_core::ShardLoomError {
    failed("parent match coordinate is absent")
}

impl<'a> Frame<'a> {
    pub(in crate::local_primitives) fn extend(
        parent: Option<&'a Frame<'a>>,
        parents: &'a [usize],
        right: &'a [usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        if parents.len() != right.len() {
            return Err(failed("match coordinate lengths differ"));
        }
        let Some(parent) = parent else {
            return Ok(Self {
                right,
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
            for source in 0..right_index {
                let previous = parent.source_rows(source)?;
                let mut selected = ReservedVec::new(context.memory())?;
                selected.reserve(parents.len())?;
                for (position, &row) in parents.iter().enumerate() {
                    if position.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    selected.values.push(*previous.get(row).ok_or_else(absent)?);
                }
                rows.values.push(selected);
            }
            Prior::Gather(rows)
        };
        Ok(Self {
            right,
            right_index,
            prior,
        })
    }

    pub(in crate::local_primitives) fn len(&self) -> usize {
        self.right.len()
    }

    pub(in crate::local_primitives) fn source_rows(&self, source: usize) -> Result<&[usize]> {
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
                Prior::Probe(rows) => break *rows,
                Prior::Slice { parent, start } => {
                    offset = offset.checked_add(*start).ok_or_else(absent)?;
                    frame = parent;
                }
                Prior::Gather(rows) => break rows.values[source].values.as_slice(),
            }
        };
        rows.get(offset..)
            .and_then(|rows| rows.get(..self.len()))
            .ok_or_else(absent)
    }
}
