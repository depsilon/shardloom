//! Prepare only infallible group keys that must survive an intervening
//! join. Reuse the original batch coordinate system, including filters,
//! nulls and constant runs. Never publish a partial set of segments.

use super::{
    Access, ArrayRef, DType, KeyColumn, NativeExecutionContext, Result, SegmentedKeys, Source,
    failed, native_payload, vortex_error,
};
use crate::local_primitives::native_capacity::{bytes, has_headroom};
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{Chunked, Constant, chunked::ChunkedArrayExt},
};

#[cfg(test)]
#[path = "native_relational_match_carry_tests.rs"]
mod tests;

impl Source {
    pub(in crate::local_primitives) fn carry_key(
        &mut self,
        column: usize,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        context.check_cancelled()?;
        if self.validated(column, rows).is_some() {
            return Ok(true);
        }
        let Some(owner) = self.columns.values.get_mut(column) else {
            return Ok(false);
        };
        let Access::Selected { array, .. } = &owner.access else {
            return Ok(false);
        };
        if array.len() != rows || rows == 0 {
            return Ok(false);
        }
        let Some(segments) = prepare(array, context)? else {
            return Ok(false);
        };
        context.check_cancelled()?;
        owner.access = Access::Borrowed(segments);
        owner.validated_rows = Some(rows);
        Ok(true)
    }
}

fn prepare(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let width = match array.dtype() {
        DType::Primitive(ptype, _) if ptype.is_int() => ptype.byte_width(),
        DType::Extension(_) => {
            let Some(width) = crate::native_temporal::temporal_dtype(array.dtype())
                .and_then(|dtype| crate::native_temporal::unrestricted_storage(&dtype))
            else {
                return Ok(None);
            };
            width.byte_width()
        }
        _ => return Ok(None),
    };
    let chunks = array.as_opt::<Chunked>();
    let count = chunks.as_ref().map_or(1, ChunkedArrayExt::nchunks);
    if !(1..=4096).contains(&count) {
        return Ok(None);
    }
    let part = |i| chunks.as_ref().map_or(array, |c| c.chunk(i));
    let offsets = chunks.as_ref().map(ChunkedArrayExt::chunk_offset_values);
    if offsets.is_some_and(|starts| starts.len() != count + 1 || starts.first() != Some(&0)) {
        return Ok(None);
    }
    // Prove the entire immutable domain before executing a single segment.
    // Price the retained values, metadata and largest transient child.
    let mut rows = 0_usize;
    let mut kept = 0_usize;
    let mut largest = 0_usize;
    for i in 0..count {
        context.check_cancelled()?;
        let child = part(i);
        if child.dtype() != array.dtype() || child.len() > array.len() - rows {
            return Ok(None);
        }
        rows += child.len();
        if offsets.is_some_and(|starts| starts[i + 1] != rows) {
            return Ok(None);
        }
        if child.is_empty() {
            continue;
        }
        let Some(extent) = native_payload::carried_key_extent(child)? else {
            return Ok(None);
        };
        if child.is::<Constant>() {
            kept += 1;
        } else {
            kept += child.len();
            largest = largest.max(extent);
        }
    }
    let required = kept
        .saturating_add(largest.saturating_mul(2))
        .saturating_mul(width + 1)
        .saturating_add(count.saturating_mul(std::mem::size_of::<KeyColumn>() + 256));
    if rows != array.len() || !has_headroom(context.memory(), bytes::<u8>(required)?) {
        return Ok(None);
    }
    let Some(mut segments) = SegmentedKeys::try_with_capacity(context.memory(), count)? else {
        return Ok(None);
    };
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0;
    for i in 0..count {
        context.check_cancelled()?;
        let child = part(i);
        if child.is_empty() {
            continue;
        }
        let constant = child.is::<Constant>();
        let scalar;
        let visible = if constant {
            scalar = child.slice(0..1).map_err(vortex_error)?;
            &scalar
        } else {
            child
        };
        let key = KeyColumn::values_with_float_policy(
            visible,
            &mut execution,
            context.memory(),
            context.cancellation(),
            context.float_policy(),
        )?;
        if !key.validated_storage()
            || key.len() != visible.len()
            || visible.dtype() != array.dtype()
        {
            return Err(failed("carried group key changed type or cardinality"));
        }
        if constant {
            segments.push_constant(start, child.len(), key)?;
        } else {
            segments.push(start, key)?;
        }
        start += child.len();
    }
    Ok(Some(segments))
}
