//! Vortex mask words shared by predicates, ranking and retained input selection.
//! The caller supplies truth words. The session owns the packed mask storage.
use shardloom_core::{Result, ShardLoomError};
use vortex::{
    array::memory::HostAllocatorRef,
    buffer::{Alignment, BitBuffer},
    mask::{AllOr, Mask},
};

pub(crate) fn pack(
    rows: usize,
    allocator: &HostAllocatorRef,
    allocation_error: impl FnOnce(vortex::error::VortexError) -> ShardLoomError,
    mut word: impl FnMut(usize, usize) -> Result<u64>,
) -> Result<Mask> {
    let mut bits = allocator
        .allocate(rows.div_ceil(8), Alignment::none())
        .map_err(allocation_error)?;
    for (index, output) in bits.as_mut_slice().chunks_mut(8).enumerate() {
        let start = index * 64;
        let end = rows.min(start.saturating_add(64));
        let truth = word(start, end)? & tail_mask(end - start);
        output.copy_from_slice(&truth.to_le_bytes()[..output.len()]);
    }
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
