//! Bind a checked source extent once for every field that shares its rows.
//! Slices borrow storage until the caller's ordinary output copy.

use super::{Rows, failed, selected_range, vortex_error};
use crate::{
    local_primitives::native_relational_batch::{
        IndexInput, TakeIndices, consecutive_start, take_indices,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::ops::Range;
use vortex::array::ArrayRef;

pub(in crate::local_primitives) struct Take {
    source_len: usize,
    positions: Positions,
}

enum Positions {
    Slice(Range<usize>),
    Indices(TakeIndices),
}

impl Take {
    pub(in crate::local_primitives) fn bind(
        source_len: usize,
        rows: Rows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        if let Rows::Range { first, len } = rows {
            context.check_cancelled()?;
            return Self::interval(source_len, first, len);
        }
        let selection = Self::generated(source_len, rows.len(), context, |row| rows.at(row))?;
        #[cfg(all(test, feature = "vortex-write"))]
        if matches!(rows, Rows::Compact(_)) && matches!(&selection.positions, Positions::Indices(_))
        {
            super::super::selection_observation::take(rows.len());
        }
        Ok(selection)
    }

    /// Positions come from immutable operator state. After a gap the prefix
    /// can be replayed directly into the final native buffer.
    pub(in crate::local_primitives) fn generated(
        source_len: usize,
        count: usize,
        context: &NativeExecutionContext<'_>,
        at: impl Fn(usize) -> usize,
    ) -> Result<Self> {
        if let Some(first) = consecutive_start(count, context, |row| Some(at(row)))? {
            return Self::interval(source_len, first, count);
        }
        Self::indexed(source_len, count, false, context, |i| Ok(Some(at(i))))
    }

    pub(in crate::local_primitives) fn indexed(
        source_len: usize,
        count: usize,
        nullable: bool,
        context: &NativeExecutionContext<'_>,
        at: impl FnMut(usize) -> Result<Option<usize>>,
    ) -> Result<Self> {
        let indices = take_indices(source_len, count, nullable, context, at)?;
        Ok(Self {
            source_len,
            positions: Positions::Indices(indices),
        })
    }

    pub(in crate::local_primitives) fn len(&self) -> usize {
        match &self.positions {
            Positions::Slice(rows) => rows.len(),
            Positions::Indices(indices) => indices.array().len(),
        }
    }

    pub(in crate::local_primitives) fn indices(&self) -> Option<&TakeIndices> {
        match &self.positions {
            Positions::Slice(_) => None,
            Positions::Indices(indices) => Some(indices),
        }
    }

    pub(in crate::local_primitives) fn interval(
        source_len: usize,
        first: usize,
        len: usize,
    ) -> Result<Self> {
        let end = first
            .checked_add(len)
            .ok_or_else(|| failed("selection range overflow"))?;
        if end > source_len {
            return Err(failed("gather index exceeds native input"));
        }
        Ok(Self {
            source_len,
            positions: Positions::Slice(first..end),
        })
    }

    pub(in crate::local_primitives) fn parts(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(ArrayRef, IndexInput<'_>)> {
        context.check_cancelled()?;
        if input.len() != self.source_len {
            return Err(failed("native selection source extent changed"));
        }
        match &self.positions {
            Positions::Slice(range) => {
                Ok((selected_range(input, range.clone(), context)?, None.into()))
            }
            Positions::Indices(indices) => Ok((input.clone(), indices.into())),
        }
    }

    pub(super) fn apply(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let (array, indices) = self.parts(input, context)?;
        match indices.array(array.len())? {
            None => Ok(array),
            Some(indices) => array.take(indices.clone()).map_err(vortex_error),
        }
    }
}
