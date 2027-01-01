//! Borrow the pinned Sparse patch owners without expanding their fill.
//! Vortex's separate sparse SUM and MIN/MAX kernels use the same population
//! identity. We need one exact i128 sum, count and referenced bounds over
//! the admitted slice, with the ordinary cancellation and error boundaries.
use super::{ArrayRef, NativeExecutionContext, Result, SignedReduction, failed, resident_child};
use std::ops::Range;
use vortex::{
    array::{match_each_signed_integer_ptype, match_each_unsigned_integer_ptype},
    buffer::BitBufferView,
    encodings::sparse::{Sparse, SparseExt as _},
};

pub(super) fn reduce<const EXTREMA: bool>(
    result: &mut SignedReduction,
    array: &ArrayRef,
    visible: Range<usize>,
    mask: Option<BitBufferView<'_>>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let Some(sparse) = array.as_opt::<Sparse>() else {
        return Ok(false);
    };
    let patches = sparse.patches();
    if patches.array_len() != array.len()
        || patches.values().dtype() != array.dtype()
        || patches.indices().len() != patches.values().len()
        || !patches.indices().dtype().is_unsigned_int()
        || patches.indices().dtype().is_nullable()
        || sparse.fill_scalar().dtype() != array.dtype()
    {
        return Ok(false);
    }
    let Some(ids) = resident_child(patches.indices(), context)? else {
        return Ok(false);
    };
    let Some(values) = resident_child(patches.values(), context)? else {
        return Ok(false);
    };
    let Some(fill) = sparse
        .fill_scalar()
        .as_primitive_opt()
        .and_then(|s| s.as_opt::<i64>())
    else {
        return Ok(false);
    };
    // The pinned constructor can check the endpoints without proving the
    // interior. Verify all positions before inferring fill multiplicity.
    let mut gaps = mask.map_or(visible.len(), |v| v.true_count());
    let valid = values.validity();
    match_each_unsigned_integer_ptype!(ids.ptype(), |I| {
        let positions = ids.primitive().as_slice::<I>();
        match_each_signed_integer_ptype!(values.ptype(), |T| {
            let labels = values.primitive().as_slice::<T>();
            visit(
                positions,
                patches.offset(),
                array.len(),
                context,
                |row, i| {
                    if visible.contains(&i) && mask.is_none_or(|m| m.value(i - visible.start)) {
                        gaps = gaps.checked_sub(1).ok_or_else(|| {
                            failed("sparse integer population exceeds visible range")
                        })?;
                        if valid.value(row) {
                            result
                                .repeat::<EXTREMA>(Into::into(labels[row]), 1)
                                .map_err(failed)?;
                        }
                    }
                    Ok(())
                },
            )?;
        });
    });
    if let Some(fill) = fill {
        result.repeat::<EXTREMA>(fill, gaps).map_err(failed)?;
    }
    Ok(true)
}

fn visit<T: Copy + TryInto<usize>>(
    ids: &[T],
    offset: usize,
    len: usize,
    context: &NativeExecutionContext<'_>,
    mut accept: impl FnMut(usize, usize) -> Result<()>,
) -> Result<()> {
    let mut previous = None;
    for (row, id) in ids.iter().copied().enumerate() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let position = id
            .try_into()
            .ok()
            .and_then(|i: usize| i.checked_sub(offset))
            .filter(|i| *i < len && previous.is_none_or(|p| p < *i))
            .ok_or_else(|| failed("sparse integer positions must be ordered and in bounds"))?;
        previous = Some(position);
        accept(row, position)?;
    }
    Ok(())
}
