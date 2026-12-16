//! Reuse the exact build dictionary after enough matches to cover its
//! population. Keep the original selection when any segment is unproved.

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
        if matches == 0
            || array.is_empty()
            || !matches!(array.dtype(), DType::Utf8(_) | DType::Binary(_))
        {
            return Ok(false);
        }
        if self.bound().is_some() {
            return Ok(true);
        }
        // Counting visits is a cost decision only. Duplicate matches
        // do not prove coverage. One caller can claim the preparation.
        // Other lanes retain their ordinary selected owner until published.
        let len = array.len();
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
        let Some(segments) = bind(array, context)? else {
            return Ok(false);
        };
        context.check_cancelled()?;
        self.published
            .set(segments)
            .map_err(|_| failed("build dictionary published more than once"))?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.join_dictionary_bindings += 1;
        });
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
