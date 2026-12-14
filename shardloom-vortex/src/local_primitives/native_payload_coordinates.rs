//! Coordinates generated while copying nested children or retained values.
//! A single native slice or a missing domain needs no row-sized scratch.

use super::{NativeExecutionContext, ReservedVec, Result, check, failed};
use std::ops::Range;

pub(super) enum Coordinates {
    Missing(usize),
    Range(Range<usize>),
    Explicit(ReservedVec<Option<usize>>),
}

impl Coordinates {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Missing(len) => *len,
            Self::Range(range) => range.len(),
            Self::Explicit(positions) => positions.values.len(),
        }
    }

    /// Append one checked child range. A hole, repeat or change in presence
    /// materializes the prefix exactly once. The hint is used only at that
    /// transition, when the caller already knows the final result length.
    pub(super) fn append(
        &mut self,
        first: Option<usize>,
        count: usize,
        hint: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if count == 0 {
            return Ok(());
        }
        let before = self.len();
        let len = before
            .checked_add(count)
            .ok_or_else(|| failed("payload row count overflow"))?;
        if let Some(first) = first {
            let end = first
                .checked_add(count)
                .ok_or_else(|| failed("payload coordinate overflow"))?;
            if before == 0 {
                *self = Self::Range(first..end);
                return Ok(());
            }
            if let Self::Range(previous) = self
                && previous.end == first
            {
                previous.end = end;
                return Ok(());
            }
        } else if matches!(self, Self::Missing(_)) {
            *self = Self::Missing(len);
            return Ok(());
        }

        if !matches!(self, Self::Explicit(_)) {
            let mut positions = ReservedVec::new(context.memory())?;
            positions.reserve(hint.max(len))?;
            let start = match self {
                Self::Missing(_) => None,
                Self::Range(range) => Some(range.start),
                Self::Explicit(_) => unreachable!(),
            };
            append_positions(&mut positions, start, before, context)?;
            *self = Self::Explicit(positions);
        }
        let Self::Explicit(positions) = self else {
            unreachable!()
        };
        positions.reserve(count)?;
        append_positions(positions, first, count, context)
    }
}

fn append_positions(
    positions: &mut ReservedVec<Option<usize>>,
    start: Option<usize>,
    count: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    for offset in 0..count {
        check(positions.values.len(), context)?;
        positions.values.push(start.map(|first| first + offset));
    }
    Ok(())
}
