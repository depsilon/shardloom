//! A published value domain belongs to exactly one immutable build column.
//! Retain selected execution if even one segment lacks a complete proof.

use super::{KeyColumn, NativeExecutionContext, Result, SegmentedKeys, failed};
use crate::local_primitives::native_capacity::{bytes, has_headroom};
use std::sync::{
    OnceLock,
    atomic::{AtomicUsize, Ordering::Relaxed},
};
use vortex::array::{
    ArrayRef,
    arrays::{Chunked, chunked::ChunkedArrayExt},
    dtype::DType,
};

#[derive(Default)]
pub(super) struct Repeated {
    observed: AtomicUsize,
    published: OnceLock<SegmentedKeys>,
}

impl Repeated {
    pub(super) fn bound(&self) -> Option<&SegmentedKeys> {
        self.published.get()
    }

    pub(super) fn admit(
        &self,
        array: &ArrayRef,
        matches: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let integer = array.dtype().is_int();
        if matches == 0
            || array.is_empty()
            || !(integer || matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_)))
        {
            return Ok(false);
        }
        if self.bound().is_some() {
            return Ok(true);
        }
        // Counting visits is a cost decision only. Duplicate matches
        // do not prove coverage. One caller can claim the preparation.
        // Other lanes retain their ordinary selected owner until published.
        // A sparse gather pays per chunk. Require another frame after
        // observing at least two packed blocks and at least 1/32 of the
        // domain in visits. A single take never forces preparation.
        let len = if integer {
            let blocks = 2 * vortex::encodings::fastlanes::FL_CHUNK_SIZE;
            array.len().div_ceil(32).max(blocks).min(array.len())
        } else {
            array.len()
        };
        let prior = self
            .observed
            .try_update(Relaxed, Relaxed, |n| match n.cmp(&len) {
                std::cmp::Ordering::Less => Some(n.saturating_add(matches).min(len)),
                std::cmp::Ordering::Equal => len.checked_add(1),
                std::cmp::Ordering::Greater => None,
            });
        if prior != Ok(len) {
            return Ok(false);
        }
        let Some(segments) = (if integer {
            integers(array, context)?
        } else {
            bind(array, context)?
        }) else {
            return Ok(false);
        };
        context.check_cancelled()?;
        self.published
            .set(segments)
            .map_err(|_| failed("build domain published more than once"))?;
        #[cfg(all(test, debug_assertions))]
        if !integer {
            crate::local_primitives::native_relational_observation::record(|counts| {
                counts.join_dictionary_bindings += 1;
            });
        }
        Ok(true)
    }
}

fn bind(array: &ArrayRef, context: &NativeExecutionContext<'_>) -> Result<Option<SegmentedKeys>> {
    let chunks = array.as_opt::<Chunked>();
    let count = chunks.as_ref().map_or(1, ChunkedArrayExt::nchunks);
    if !(1..=4096).contains(&count)
        || !has_headroom(
            context.memory(),
            bytes::<u8>(array.len())?.saturating_add(bytes::<KeyColumn>(count)?),
        )
    {
        return Ok(None);
    }
    let Some(mut columns) = SegmentedKeys::try_with_capacity(context.memory(), count)? else {
        return Ok(None);
    };
    let mut start = 0_usize;
    for index in 0..count {
        context.check_cancelled()?;
        let part = chunks.as_ref().map_or(array, |chunks| chunks.chunk(index));
        if part.dtype() != array.dtype() {
            return Ok(None);
        }
        if part.is_empty() {
            continue;
        }
        let Some(key) = KeyColumn::try_repeated_dictionary(part, context)? else {
            return Ok(None);
        };
        columns.push(start, key)?;
        start = start
            .checked_add(part.len())
            .ok_or_else(|| failed("build dictionary extent overflow"))?;
    }
    Ok((start == array.len()).then_some(columns))
}

/// Multiple independent gathers over many packed chunks otherwise enter a
/// provider kernel for every touched chunk of every frame. A uniform,
/// unpatched integer width has no value-level errors. Verify all physical
/// extents and validity owners before decoding the immutable build once.
/// Keep the exact logical width, including for signed arithmetic.
fn integers(
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SegmentedKeys>> {
    use crate::local_primitives::{
        native_bitpacked, native_payload::resident_validity, vortex_error,
    };
    use vortex::array::VortexSessionExecute as _;
    use vortex::encodings::fastlanes::BitPacked;

    let Some(chunks) = array.as_opt::<Chunked>() else {
        return Ok(None);
    };
    let width = array.dtype().as_ptype().byte_width();
    let Some(size) = array
        .len()
        .checked_mul(width + 1)
        .and_then(|n| n.checked_add(4096))
    else {
        return Ok(None);
    };
    if !(2..=4096).contains(&chunks.nchunks()) || !has_headroom(context.memory(), size as u64) {
        return Ok(None);
    }
    let mut rows = 0usize;
    for i in 0..chunks.nchunks() {
        context.check_cancelled()?;
        let part = chunks.chunk(i);
        let Some(bits) = part.as_opt::<BitPacked>() else {
            return Ok(None);
        };
        if part.dtype() != array.dtype()
            || part.is_empty()
            || !native_bitpacked::resident_blocks(&bits)
            || !resident_validity(&part.validity().map_err(vortex_error)?)
        {
            return Ok(None);
        }
        rows = rows
            .checked_add(part.len())
            .ok_or_else(|| failed("packed build extent overflow"))?;
    }
    if rows != array.len() {
        return Ok(None);
    }
    let Some(mut keys) = SegmentedKeys::try_with_capacity(context.memory(), 1)? else {
        return Ok(None);
    };
    let mut execution = context.native_session().create_execution_ctx();
    let values = KeyColumn::values_with_float_policy(
        array,
        &mut execution,
        context.memory(),
        context.cancellation(),
        context.float_policy(),
    )?;
    if !matches!(&values, KeyColumn::Numeric(owner)
        if owner.primitive().dtype() == array.dtype() && owner.len() == rows)
    {
        return Err(failed("packed build changed type or cardinality"));
    }
    keys.push(0, values)?;
    Ok(Some(keys))
}
