//! Vortex mask words shared by predicates, ranking and retained input selection.
//! The caller supplies truth words. The session owns the packed mask storage.
use shardloom_core::{Result, ShardLoomError};
use vortex::expr::ArrayExprExt as _;
use vortex::{
    array::memory::HostAllocatorRef,
    buffer::{Alignment, BitBuffer},
    mask::{AllOr, Mask},
};

fn provider_error(
    error: &vortex::error::VortexError,
    fail: impl FnOnce(String) -> ShardLoomError,
) -> ShardLoomError {
    if crate::owned_buffers::is_owned_reservation_denial(error) {
        ShardLoomError::MemoryReservationDenied(error.to_string())
    } else {
        fail(error.to_string())
    }
}

/// Apply a bound native predicate on its original rows. Folding in an
/// earlier decision while packing avoids an uncredited intermediate AND mask.
pub(crate) fn bound_predicate(
    array: &vortex::array::ArrayRef,
    filter: &vortex::expr::BoundExpression,
    prior: Option<&Mask>,
    context: &mut vortex::array::ExecutionCtx,
    allocator: &HostAllocatorRef,
    fail: impl Fn(String) -> ShardLoomError,
) -> Result<Mask> {
    use vortex::array::arrays::{BoolArray, bool::BoolArrayExt};
    if prior.is_some_and(|mask| mask.len() != array.len()) {
        return Err(fail(
            "native predicate mask changed its input extent".into(),
        ));
    }
    let predicate = array
        .clone()
        .apply_bound(filter)
        .and_then(|evaluated| evaluated.execute::<BoolArray>(context))
        .map_err(|e| provider_error(&e, &fail))?;
    if predicate.len() != array.len() || !predicate.as_ref().is_host() {
        return Err(fail(
            "native predicate must return one host Boolean per row".into(),
        ));
    }
    let valid = BoolArrayExt::validity(&predicate)
        .execute_mask(predicate.len(), context)
        .map_err(|e| provider_error(&e, &fail))?;
    truth(&predicate, &valid, prior, allocator, fail, || Ok(()))
}

/// Keep the native Boolean allocation for a complete valid input. When
/// validity or a prior selection is sparse, combine the three words in
/// the one allocation owned by the caller's session.
pub(crate) fn truth(
    values: &vortex::array::arrays::BoolArray,
    valid: &Mask,
    prior: Option<&Mask>,
    allocator: &HostAllocatorRef,
    fail: impl Fn(String) -> ShardLoomError,
    mut check: impl FnMut() -> Result<()>,
) -> Result<Mask> {
    use vortex::array::arrays::bool::BoolArrayExt as _;
    let rows = values.len();
    if !values.as_ref().is_host()
        || valid.len() != rows
        || prior.is_some_and(|mask| mask.len() != rows)
    {
        return Err(fail(
            "native predicate needs aligned host values and masks".into(),
        ));
    }
    check()?;
    if valid.all_false() || prior.is_some_and(Mask::all_false) {
        return Ok(Mask::new_false(rows));
    }
    if valid.all_true() && prior.is_none_or(Mask::all_true) {
        return Ok(Mask::from_buffer(values.to_bit_buffer()));
    }
    let bits = values.bit_buffer_view();
    pack(
        rows,
        allocator,
        |e| provider_error(&e, fail),
        |start, end| {
            check()?;
            let present = mask_bit_word(valid, start, end);
            let active = prior.map_or(u64::MAX, |mask| mask_bit_word(mask, start, end));
            Ok(active & present & read_bit_word(bits.inner(), bits.offset(), start, end))
        },
    )
}

pub(crate) fn pack(
    rows: usize,
    allocator: &HostAllocatorRef,
    allocation_error: impl FnOnce(vortex::error::VortexError) -> ShardLoomError,
    mut word: impl FnMut(usize, usize) -> Result<u64>,
) -> Result<Mask> {
    pack_with(rows, allocator, allocation_error, |bits| {
        for (index, output) in bits.chunks_mut(8).enumerate() {
            let start = index * 64;
            let end = rows.min(start.saturating_add(64));
            let truth = word(start, end)? & tail_mask(end - start);
            output.copy_from_slice(&truth.to_le_bytes()[..output.len()]);
        }
        Ok(())
    })
}

/// Several ordered predicates can share the credited allocation before
/// the final mask becomes immutable. The producer fills every live bit.
pub(crate) fn pack_with(
    rows: usize,
    allocator: &HostAllocatorRef,
    allocation_error: impl FnOnce(vortex::error::VortexError) -> ShardLoomError,
    fill: impl FnOnce(&mut [u8]) -> Result<()>,
) -> Result<Mask> {
    let mut bits = allocator
        .allocate(rows.div_ceil(8), Alignment::none())
        .map_err(allocation_error)?;
    fill(bits.as_mut_slice())?;
    Ok(Mask::from_buffer(BitBuffer::new(bits.freeze(), rows)))
}

#[inline]
pub(crate) const fn tail_mask(len: usize) -> u64 {
    if len >= 64 {
        u64::MAX
    } else if len == 0 {
        0
    } else {
        (1_u64 << len) - 1
    }
}

#[inline]
pub(crate) fn read_bit_word(bytes: &[u8], base_bit_offset: usize, start: usize, end: usize) -> u64 {
    let len = end.saturating_sub(start);
    if len == 0 {
        return 0;
    }
    let total_offset = base_bit_offset + start;
    let first_byte = total_offset / 8;
    let bit_offset = total_offset % 8;
    let last_byte = (total_offset + len).div_ceil(8);
    let byte_count = last_byte - first_byte;
    let mut lo = [0_u8; 8];
    let take_lo = byte_count.min(8);
    lo[..take_lo].copy_from_slice(&bytes[first_byte..first_byte + take_lo]);
    let raw_lo = u64::from_le_bytes(lo);
    let word = if bit_offset == 0 {
        raw_lo
    } else {
        let hi = if byte_count > 8 {
            u64::from(bytes[first_byte + 8])
        } else {
            0
        };
        (raw_lo >> bit_offset) | (hi << (64 - bit_offset))
    };
    word & tail_mask(len)
}

#[inline]
pub(crate) fn mask_bit_word(valid: &Mask, start: usize, end: usize) -> u64 {
    let len = end.saturating_sub(start);
    if len == 0 {
        return 0;
    }
    match valid.bit_buffer() {
        AllOr::All => tail_mask(len),
        AllOr::None => 0,
        AllOr::Some(bits) => read_bit_word(bits.inner().as_slice(), bits.offset(), start, end),
    }
}
