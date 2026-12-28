// SPDX-License-Identifier: Apache-2.0
//! Retain the physical token runs for a repeated, immutable hidden join
//! column. A run is evidence about a value only when that row is checked.

use super::{ArrayRef, DType, NativeExecutionContext, Result, failed};
use crate::local_primitives::{
    native_bitpacked,
    native_capacity::{ReservedVec, bytes, has_headroom},
    native_payload::{resident_leaf, scalar_position},
};
use std::sync::{
    OnceLock,
    atomic::{AtomicBool, Ordering::Relaxed},
};
use vortex::{
    array::{
        arrays::{Chunked, Constant, Primitive, Slice, chunked::ChunkedArrayExt},
        dtype::{Nullability, PType},
    },
    buffer::{Alignment, Buffer, ByteBuffer},
    encodings::fastlanes::BitPacked,
};
use vortex_onpair::{CompactDictionaryView, OnPair, OnPairArraySlotsExt as _};

#[derive(Default)]
pub(in super::super) struct Repeated {
    claimed: AtomicBool,
    bound: OnceLock<Directory>,
}

impl Repeated {
    // Only the second and later broad selections reach this point. Let
    // another lane keep its checked take while one worker binds metadata.
    pub(in super::super) fn directory(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<&Directory>> {
        if self.bound.get().is_none()
            && !self.claimed.swap(true, Relaxed)
            && let Some(directory) = bind(array, context)?
        {
            context.check_cancelled()?;
            self.bound
                .set(directory)
                .map_err(|_| failed("hidden token directory published twice"))?;
        }
        Ok(self.bound.get())
    }
}

pub(in super::super) struct Directory(ReservedVec<Segment>);

struct Segment {
    start: usize,
    end: usize,
    part: Part,
}

impl Directory {
    pub(in super::super) fn proves(&self, row: usize) -> bool {
        let segments = self.0.values.as_slice();
        // Unsupported segments leave holes. Never round a gap to its
        // neighbour, even when an empty segment has the same start.
        let i = segments.partition_point(|segment| segment.end <= row);
        segments
            .get(i)
            .is_some_and(|segment| row >= segment.start && segment.part.proves(row - segment.start))
    }
}

struct Part {
    data: ByteBuffer,
    offsets: ReservedVec<u32>,
    starts: Buffer<u16>,
    codes: ReservedVec<u16>,
    length: usize,
}

impl Part {
    fn proves(&self, index: usize) -> bool {
        let base = self.starts[0];
        let (Some(lo), Some(hi)) = (
            self.starts[index].checked_sub(base),
            self.starts[index + 1].checked_sub(base),
        ) else {
            return false;
        };
        let Some(run) = self.codes.values.get(usize::from(lo)..usize::from(hi)) else {
            return false;
        };
        if run.len() > self.length {
            return false;
        }
        let mut remaining = self.length;
        for &code in run {
            let token = usize::from(code);
            let Some(pair) = self.offsets.values.get(token..token + 2) else {
                return false;
            };
            // CompactDictionaryView validated the entire offset table.
            let bytes = &self.data[pair[0] as usize..pair[1] as usize];
            if bytes.len() > remaining || (!bytes.is_ascii() && std::str::from_utf8(bytes).is_err())
            {
                return false;
            }
            remaining -= bytes.len();
        }
        remaining == 0
    }
}

fn bind(array: &ArrayRef, context: &NativeExecutionContext<'_>) -> Result<Option<Directory>> {
    context.check_cancelled()?;
    let Some(chunks) = array.as_opt::<Chunked>() else {
        return Ok(None);
    };
    let count = chunks.nchunks();
    if !matches!(array.dtype(), DType::Utf8(Nullability::NonNullable))
        || !(1..=4096).contains(&count)
        || !chunks
            .non_empty_chunks()
            .any(|a| a.is::<OnPair>() || a.is::<Slice>())
    {
        return Ok(None);
    }
    let offsets = chunks.chunk_offset_values();
    if offsets.len() != count + 1
        || offsets.first() != Some(&0)
        || offsets.last() != Some(&array.len())
    {
        return Ok(None);
    }

    // One cumulative limit covers all per-slice reservations. Retain
    // neither a second string payload nor a widened column of row offsets.
    let mut cost = bytes::<Segment>(count)?;
    if !has_headroom(context.memory(), cost) {
        return Ok(None);
    }
    let Some(mut parts) = ReservedVec::try_with_capacity(context.memory(), count)? else {
        return Ok(None);
    };
    for (column, pair) in chunks.iter_chunks().zip(offsets.windows(2)) {
        context.check_cancelled()?;
        let (start, end) = (pair[0], pair[1]);
        if start.checked_add(column.len()) != Some(end) || column.dtype() != array.dtype() {
            return Ok(None);
        }
        if !column.is_empty()
            && let Some(part) = prepare(column, &mut cost, context)?
        {
            parts.values.push(Segment { start, end, part });
        }
    }
    if parts.values.is_empty() {
        return Ok(None);
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|work| {
        work.join_token_bytes += cost;
        work.join_token_segments += parts.values.len() as u64;
    });
    Ok(Some(Directory(parts)))
}

fn primitive(array: &ArrayRef) -> Option<Buffer<u16>> {
    if !unsigned_words(array) {
        return None;
    }
    let (leaf, range) = resident_leaf(array)?;
    let values = leaf.as_opt::<Primitive>()?;
    let host = values.buffer_handle().as_host_opt()?;
    if values.ptype() != PType::U16
        || leaf.len().checked_mul(2)? != host.len()
        || !(host.as_ptr() as usize).is_multiple_of(align_of::<u16>())
    {
        return None;
    }
    Some(
        values
            .to_buffer::<u16>()
            .slice_with_alignment(range, Alignment::of::<u16>()),
    )
}

fn unsigned_words(array: &ArrayRef) -> bool {
    matches!(
        array.dtype(),
        DType::Primitive(PType::U16, Nullability::NonNullable)
    ) && array.validity().is_ok_and(|v| v.definitely_no_nulls())
}

fn prepare(
    column: &ArrayRef,
    cost: &mut u64,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Part>> {
    // A deferred slice and an already reduced OnPair slice describe the
    // same rows. Resolve only their resident bounds, never the text.
    let Some((storage, rows)) = resident_leaf(column) else {
        return Ok(None);
    };
    let Some(array) = storage.as_opt::<OnPair>() else {
        return Ok(None);
    };
    let lengths = array.uncompressed_lengths();
    let Some((length_storage, _)) = resident_leaf(lengths) else {
        return Ok(None);
    };
    let (Some(data), Some(table), Some(starts), Some(size)) = (
        array.dict_bytes_handle().as_host_opt(),
        primitive(array.dict_offsets()),
        primitive(array.codes_offsets()),
        length_storage.as_opt::<Constant>(),
    ) else {
        return Ok(None);
    };
    let Some(length) = scalar_position(size.scalar()) else {
        return Ok(None);
    };
    if !matches!(
        lengths.dtype(),
        DType::Primitive(
            PType::U8 | PType::U16 | PType::U32,
            Nullability::NonNullable
        )
    ) || length > 1024
        || column.len() > 65_536
        || storage.len().checked_add(1) != Some(starts.len())
        || lengths.len() != storage.len()
        || table.len() > 65_537
        || !column.validity().is_ok_and(|v| v.definitely_no_nulls())
        || !unsigned_words(array.codes())
        || array.codes().len() > 65_536
    {
        return Ok(None);
    }
    let starts = starts.slice_with_alignment(rows.start..=rows.end, Alignment::of::<u16>());
    let start = usize::from(starts[0]);
    let end = usize::from(starts[column.len()]);
    if start > end || end > array.codes().len() {
        return Ok(None);
    }
    let next = *cost + bytes::<u32>(table.len())? + bytes::<u16>(end - start)?;
    if next > 16 << 20 || !has_headroom(context.memory(), next) {
        return Ok(None);
    }
    let Some(mut offsets) = ReservedVec::try_with_capacity(context.memory(), table.len())? else {
        return Ok(None);
    };
    for block in table.chunks(1024) {
        context.check_cancelled()?;
        offsets.values.extend(block.iter().copied().map(u32::from));
    }
    if CompactDictionaryView::validate_safety(data.as_slice(), &offsets.values).is_err() {
        return Ok(None);
    }
    let Some(mut codes) = ReservedVec::try_with_capacity(context.memory(), end - start)? else {
        return Ok(None);
    };
    if !copy_codes(array.codes(), start, end, &mut codes.values, context)? {
        return Ok(None);
    }
    *cost = next;
    Ok(Some(Part {
        data: data.clone(),
        offsets,
        starts,
        codes,
        length,
    }))
}

fn copy_codes(
    array: &ArrayRef,
    start: usize,
    end: usize,
    codes: &mut Vec<u16>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    // OnPair slices can share a complete parent code stream. Keep only
    // this view's logical interval and retain the original row boundaries.
    if let Some(words) = primitive(array) {
        codes.extend_from_slice(&words[start..end]);
        return Ok(true);
    }
    let Some(bits) = array.as_opt::<BitPacked>() else {
        return Ok(false);
    };
    if !native_bitpacked::resident_blocks(&bits) {
        return Ok(false);
    }
    let mut at = 0;
    if native_bitpacked::visit::<u16>(&bits, |block| {
        context.check_cancelled()?;
        let from = start.saturating_sub(at);
        let to = end.saturating_sub(at).min(block.len());
        if from < to {
            codes.extend_from_slice(&block[from..to]);
        }
        at += block.len();
        Ok(())
    })
    .is_err()
    {
        context.check_cancelled()?;
        return Ok(false);
    }
    Ok(at == array.len() && codes.len() == end - start)
}
