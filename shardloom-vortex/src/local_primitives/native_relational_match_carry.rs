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
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| {
                work.counts.carried_reused = work.counts.carried_reused.saturating_add(1);
            })?;
            return Ok(true);
        }
        let Some(owner) = self.columns.values.get_mut(column) else {
            return Ok(false);
        };
        let Access::Selected { array, .. } = &owner.access else {
            return Ok(owner.text_rows == rows && rows > 0 && self.prove_text(column, context)?);
        };
        if array.len() != rows || rows == 0 {
            return Ok(false);
        }
        #[cfg(feature = "native-plan-observation")]
        let shape = crate::native_physical_observation::describe(array, context.memory());
        let Some(segments) = prepare(array, context)? else {
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| work.carried(shape, false))?;
            return Ok(false);
        };
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| work.carried(shape, true))?;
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
        DType::Primitive(ptype, _) if ptype.is_int() => Some(ptype.byte_width()),
        // Retain the original buffer. Only a complete resident leaf is legal.
        DType::Decimal(..) => None,
        DType::Extension(_) => {
            let Some(width) = crate::native_temporal::temporal_dtype(array.dtype())
                .and_then(|dtype| crate::native_temporal::unrestricted_storage(&dtype))
            else {
                return Ok(None);
            };
            Some(width.byte_width())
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
        let Some(workspace) = native_payload::carried_key_workspace(child, context)? else {
            let Some(width) = width else {
                return Ok(None);
            };
            if !(child.is::<Chunked>()
                || child.is::<vortex::array::arrays::Slice>()
                || child.is::<vortex::array::arrays::Filter>()
                || child.is::<vortex::array::arrays::Extension>())
            {
                return Ok(None);
            }
            return prepare_intervals(array, width, context);
        };
        if width.is_none() {
            continue;
        }
        if child.is::<Constant>() {
            kept += 1;
        } else {
            kept += child.len();
            largest = largest.max(workspace);
        }
    }
    if rows != array.len() {
        return Ok(None);
    }
    let Some(segments) = admit(kept, largest, width.unwrap_or(0), count, context)? else {
        return Ok(None);
    };
    bind_children(array.dtype(), (0..count).map(part), segments, context)
}

fn bind_children<'a>(
    dtype: &DType,
    children: impl Iterator<Item = &'a ArrayRef>,
    mut segments: SegmentedKeys,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0_usize;
    for child in children {
        context.check_cancelled()?;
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
        if visible.dtype() != dtype {
            return Err(failed("carried group key changed its type"));
        }
        if !append(
            &mut segments,
            &mut start,
            child.len(),
            key,
            constant,
            context,
        )? {
            return Ok(None);
        }
    }
    Ok(Some(segments))
}

fn admit(
    kept: usize,
    largest: usize,
    width: usize,
    count: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let required = kept
        .saturating_mul(width + 1)
        .saturating_add(largest)
        .saturating_add(count.saturating_mul(std::mem::size_of::<KeyColumn>() + 256));
    if !has_headroom(context.memory(), bytes::<u8>(required)?) {
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            work.counts.carried_credit = work.counts.carried_credit.saturating_add(1);
        })?;
        return Ok(None);
    }
    SegmentedKeys::try_with_capacity(context.memory(), count)
}

/// Both bindings retain the same checked coordinates in the sealed source.
fn append(
    segments: &mut SegmentedKeys,
    start: &mut usize,
    rows: usize,
    key: KeyColumn,
    constant: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if key.len() != if constant { 1 } else { rows } {
        return Err(failed("carried group key changed cardinality"));
    }
    if matches!(key, KeyColumn::Decimal(_)) {
        if !super::complete_values(&key, context)? {
            return Ok(false);
        }
    } else if !key.validated_storage() {
        return Err(failed("carried group key changed storage or cardinality"));
    }
    if constant {
        segments.push_constant(*start, rows, key)?;
    } else {
        segments.push(*start, key)?;
    }
    *start = start
        .checked_add(rows)
        .ok_or_else(|| failed("carried key coordinate overflow"))?;
    Ok(true)
}

// A non-contiguous view must not pay for a dense copy of the whole build.
// Price visible retained keys, descriptor credit and the largest simultaneous
// decoder. In particular a tiny visible range can pin a complete packed page.
fn prepare_intervals(
    array: &ArrayRef,
    width: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    let Some(parts) = native_payload::resident_segments(array, context)? else {
        return Ok(None);
    };
    let mut kept = 0usize;
    let mut largest = 0usize;
    for span in &parts.values {
        context.check_cancelled()?;
        let Some(workspace) = native_payload::carried_key_workspace(span.owner(), context)? else {
            return Ok(None);
        };
        if span.owner().is::<Constant>() {
            kept = kept.saturating_add(1);
        } else if !span.borrowable() {
            kept = kept.saturating_add(span.rows());
            largest = largest.max(workspace);
        }
    }
    let count = parts.values.len();
    let Some(mut segments) = admit(kept, largest, width, count, context)? else {
        return Ok(None);
    };
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0usize;
    for span in &parts.values {
        context.check_cancelled()?;
        let visible = span.values(array.dtype())?;
        let key = if span.borrowable() {
            KeyColumn::try_borrow(&visible, context)?
                .ok_or_else(|| failed("proved primitive key lost its owner"))?
        } else {
            KeyColumn::values_with_float_policy(
                &visible,
                &mut execution,
                context.memory(),
                context.cancellation(),
                context.float_policy(),
            )?
        };
        let constant = span.owner().is::<Constant>();
        if visible.dtype() != array.dtype() {
            return Err(failed("carried group key changed its type"));
        }
        if !append(
            &mut segments,
            &mut start,
            span.rows(),
            key,
            constant,
            context,
        )? {
            return Ok(None);
        }
    }
    if start != array.len() {
        return Err(failed("carried key domain changed after admission"));
    }
    Ok(Some(segments))
}
