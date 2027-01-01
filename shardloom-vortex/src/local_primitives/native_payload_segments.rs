//! Resolve a visible interval into its original immutable owners. Keep one
//! borrowed mask per physical interval. No dense index vector, scalar lookup
//! or value execution is needed to prove the complete coordinate domain.

use super::{
    ArrayRef, DType, IntoArray, NativeExecutionContext, ReservedVec, Result, vortex_error,
};
use std::ops::Range;
use vortex::{
    array::arrays::{
        Chunked, Constant, Extension, ExtensionArray, Filter, FilterArray, Primitive, Slice,
        SliceArray, chunked::ChunkedArrayExt as _, extension::ExtensionArrayExt as _,
        filter::FilterArraySlotsExt as _, slice::SliceArraySlotsExt as _,
    },
    mask::Mask,
};

const MAX_SEGMENTS: usize = 4096;
const MAX_DEPTH: usize = 16;

/// The original provider owns the bitmap. A subwindow keeps only its
/// offset and exact population until the complete domain is admitted.
struct Selection {
    mask: Mask,
    offset: usize,
    rows: usize,
}

impl Selection {
    fn subset(&self, relative: Range<usize>) -> Option<Self> {
        let offset = self.offset.checked_add(relative.start)?;
        let end = self.offset.checked_add(relative.end)?;
        if end > self.mask.len() || offset > end {
            return None;
        }
        let rows = match &self.mask {
            Mask::Values(values) => values.bit_buffer().count_range(offset, end),
            Mask::AllTrue(_) => relative.len(),
            Mask::AllFalse(_) => 0,
        };
        Some(Self {
            mask: self.mask.clone(),
            offset,
            rows,
        })
    }
}

/// In logical order. A mask is interpreted within the original interval.
/// The root dtype carries the exact unit of any peeled temporal extension.
pub(in crate::local_primitives) struct Span {
    owner: ArrayRef,
    range: Range<usize>,
    selection: Option<Selection>,
}

impl Span {
    pub(in crate::local_primitives) fn owner(&self) -> &ArrayRef {
        &self.owner
    }

    pub(in crate::local_primitives) fn rows(&self) -> usize {
        self.selection.as_ref().map_or(self.range.len(), |s| s.rows)
    }

    /// The selection is relative to the returned physical range. Borrow the
    /// original bitmap, even when a slice crosses children with different offsets.
    pub(in crate::local_primitives) fn window(
        &self,
    ) -> Option<(Range<usize>, Option<vortex::buffer::BitBufferView<'_>>)> {
        let bits = if let Some(selection) = &self.selection {
            let end = selection.offset.checked_add(self.range.len())?;
            let source = selection.mask.values()?.bit_buffer().as_view();
            if end > source.len() {
                return None;
            }
            Some(source.slice(selection.offset..end))
        } else {
            None
        };
        Some((self.range.clone(), bits))
    }

    pub(in crate::local_primitives) fn borrowable(&self) -> bool {
        self.owner.is::<Primitive>() && self.selection.is_none()
    }

    /// Called only after every segment and its workspace have qualified.
    pub(in crate::local_primitives) fn values(&self, dtype: &DType) -> Result<ArrayRef> {
        let mut values = if self.owner.is::<Constant>() {
            self.owner.slice(0..1).map_err(vortex_error)?
        } else {
            let mut child = self.owner.clone();
            if self.range.len() != child.len() {
                child = SliceArray::try_new(child, self.range.clone())
                    .map_err(vortex_error)?
                    .into_array();
            }
            if let Some(selected) = &self.selection {
                let end = selected
                    .offset
                    .checked_add(child.len())
                    .filter(|end| *end <= selected.mask.len())
                    .ok_or_else(|| super::failed("carried filter interval exceeds its owner"))?;
                let mask = selected.mask.slice(selected.offset..end);
                child = FilterArray::try_new(child, mask)
                    .map_err(vortex_error)?
                    .into_array();
            }
            child
        };
        if let DType::Extension(ext) = dtype {
            values = ExtensionArray::try_new(ext.clone(), values)
                .map_err(vortex_error)?
                .into_array();
        }
        Ok(values)
    }
}

struct Resolver<'a, 's> {
    context: &'a NativeExecutionContext<'s>,
    parts: ReservedVec<Span>,
    rows: usize,
    remaining: usize,
}

pub(in crate::local_primitives) fn resident_segments(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ReservedVec<Span>>> {
    let mut resolver = Resolver::new(context)?;
    if array.is_empty()
        || !resolver.visit(array, 0..array.len(), None, 0)?
        || resolver.rows != array.len()
    {
        return Ok(None);
    }
    Ok(Some(resolver.parts))
}

impl<'a, 's> Resolver<'a, 's> {
    fn new(context: &'a NativeExecutionContext<'s>) -> Result<Self> {
        Ok(Self {
            context,
            parts: ReservedVec::new(context.memory())?,
            rows: 0,
            // Bound even a tree of empty or disjoint children. The independent
            // leaf limit applies across all levels, never per parent.
            remaining: MAX_SEGMENTS * MAX_DEPTH,
        })
    }

    fn visit(
        &mut self,
        array: &ArrayRef,
        range: Range<usize>,
        selection: Option<Selection>,
        depth: usize,
    ) -> Result<bool> {
        self.context.check_cancelled()?;
        if range.is_empty() || range.end > array.len() || depth >= MAX_DEPTH {
            return Ok(false);
        }
        if let Some(slice) = array.as_opt::<Slice>() {
            let source = slice.slice_range();
            if source.len() != array.len()
                || source.end > slice.child().len()
                || slice.child().dtype() != array.dtype()
            {
                return Ok(false);
            }
            let (Some(start), Some(end)) = (
                source.start.checked_add(range.start),
                source.start.checked_add(range.end),
            ) else {
                return Ok(false);
            };
            return self.visit(slice.child(), start..end, selection, depth + 1);
        }
        if let Some(view) = array.as_opt::<Filter>() {
            let selected = view.filter_mask();
            if selection.is_some()
                || selected.len() != view.child().len()
                || selected.true_count() != array.len()
                || view.child().dtype() != array.dtype()
            {
                return Ok(false);
            }
            let start = selected.rank(range.start);
            let Some(end) = selected.rank(range.end - 1).checked_add(1) else {
                return Ok(false);
            };
            if end > selected.len() || end.checked_sub(start).is_none_or(|n| n < range.len()) {
                return Ok(false);
            }
            let selected = (end - start != range.len()).then(|| Selection {
                mask: selected.clone(),
                offset: start,
                rows: range.len(),
            });
            return self.visit(view.child(), start..end, selected, depth + 1);
        }
        if let Some(ext) = array.as_opt::<Extension>() {
            let DType::Extension(logical) = array.dtype() else {
                return Ok(false);
            };
            let storage = ext.storage_array();
            if !crate::native_temporal::accepts_all_storage_values(array.dtype())
                || storage.len() != array.len()
                || storage.dtype() != logical.storage_dtype()
            {
                return Ok(false);
            }
            return self.visit(storage, range, selection, depth + 1);
        }
        if array.is::<Chunked>() {
            return self.chunks(array, range, selection.as_ref(), depth + 1);
        }
        if !array.dtype().is_int() || self.parts.values.len() == MAX_SEGMENTS {
            return Ok(false);
        }
        let part = Span {
            owner: array.clone(),
            range,
            selection,
        };
        let Some(rows) = self.rows.checked_add(part.rows()) else {
            return Ok(false);
        };
        self.rows = rows;
        self.parts.try_push(part)
    }

    fn chunks(
        &mut self,
        array: &ArrayRef,
        range: Range<usize>,
        selection: Option<&Selection>,
        depth: usize,
    ) -> Result<bool> {
        let Some(children) = array.as_opt::<Chunked>() else {
            return Ok(false);
        };
        let n = children.nchunks();
        let starts = children.chunk_offset_values();
        if n == 0
            || n > MAX_SEGMENTS
            || n > self.remaining
            || starts.len() != n + 1
            || starts.first() != Some(&0)
            || starts.last() != Some(&array.len())
        {
            return Ok(false);
        }
        self.remaining -= n;
        for (index, child) in children.iter_chunks().enumerate() {
            self.context.check_cancelled()?;
            let offset = starts[index];
            let limit = starts[index + 1];
            if child.dtype() != array.dtype() || offset.checked_add(child.len()) != Some(limit) {
                return Ok(false);
            }
            let start = range.start.max(offset);
            let end = range.end.min(limit);
            if start >= end {
                continue;
            }
            let subset = if let Some(selected) = selection {
                let Some(s) = selected.subset(start - range.start..end - range.start) else {
                    return Ok(false);
                };
                if s.rows == 0 {
                    continue;
                }
                (s.rows != end - start).then_some(s)
            } else {
                None
            };
            if !self.visit(child, start - offset..end - offset, subset, depth)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::resident_session::ResidentVortexSession;
    use shardloom_exec::compute_pool::CancellationToken;
    use vortex::array::arrays::PrimitiveArray;

    #[test]
    fn carried_domains_interrupt_between_proved_segments_and_release_descriptors() {
        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let values = PrimitiveArray::from_iter([7_i64, 8, 9]).into_array();
        let token = CancellationToken::default();
        let outcome = session.with_native_execution_context(&token, |ctx| {
            let mut resolver = Resolver::new(ctx)?;
            assert!(resolver.visit(&values, 0..2, None, 0)?);
            assert_eq!(resolver.parts.values.len(), 1);
            token.cancel();
            let error = resolver.visit(&values, 2..3, None, 0).unwrap_err();
            assert_eq!(resolver.parts.values.len(), 1);
            Err::<(), _>(error)
        });
        assert_eq!(outcome.unwrap_err(), token.check().unwrap_err());
        assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let complete = resident_segments(&values, ctx)?.unwrap();
                assert_eq!(complete.values[0].rows(), 3);
                Ok(())
            })
            .unwrap();
        assert_eq!(session.shared_memory_pool().snapshot().reserved_bytes, 0);
    }
}
