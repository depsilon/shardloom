// SPDX-License-Identifier: Apache-2.0
//! Bounds for single-width Vortex integer blocks and visitors for unpatched data.

use super::{Result, vortex_error};
use vortex::{
    array::ArrayView,
    encodings::fastlanes::{BitPacked, BitPackedArrayExt as _, BitWidthsView, FL_CHUNK_SIZE},
};

/// The provider's chunk iterator supplies the packed bits only. It does
/// not overlay patches or apply validity. The caller owns the null policy.
pub(super) fn global_width(array: &ArrayView<'_, BitPacked>) -> Option<u8> {
    if !array.packed().is_on_host() || array.patches().is_some() {
        return None;
    }
    match array.bit_widths() {
        BitWidthsView::Global(width) => Some(width),
        BitWidthsView::Blocked(_) => None,
    }
}

/// A direct chunk visitor needs physical extent and alignment in addition
/// to a uniform width. Keep malformed arrays on the provider's checked path.
pub(super) fn resident_blocks(array: &ArrayView<'_, BitPacked>) -> bool {
    global_width(array).is_some() && resident_storage(array)
}

/// The provider's point probe applies patches and validity itself. Prove
/// only the packed buffer's shape here, independently of either overlay.
pub(super) fn resident_storage(array: &ArrayView<'_, BitPacked>) -> bool {
    let BitWidthsView::Global(width) = array.bit_widths() else {
        return false;
    };
    let offset = usize::from(array.offset());
    let Some(length) = array.as_ref().len().checked_add(offset) else {
        return false;
    };
    let ptype = array.as_ref().dtype().as_ptype();
    let bytes = length
        .div_ceil(FL_CHUNK_SIZE)
        .checked_mul(FL_CHUNK_SIZE / 8 * usize::from(width));
    offset < FL_CHUNK_SIZE
        && width != 0
        && usize::from(width) <= ptype.bit_width()
        && array.packed().as_host_opt().is_some_and(|data| {
            Some(data.len()) == bytes && (data.as_ptr() as usize).is_multiple_of(ptype.byte_width())
        })
}

pub(super) fn visit<T: vortex::encodings::fastlanes::unpack_iter::BitPacked>(
    array: &ArrayView<'_, BitPacked>,
    mut consume: impl FnMut(&[T]) -> Result<()>,
) -> Result<()> {
    use lending_iterator::prelude::LendingIterator as _;

    debug_assert!(global_width(array).is_some());
    let mut scratch = [std::mem::MaybeUninit::uninit(); FL_CHUNK_SIZE];
    let mut chunks = array
        .unpacked_chunks::<T>(&mut scratch)
        .map_err(vortex_error)?;
    if let Some(initial) = chunks.initial() {
        consume(initial)?;
        // A single aligned block is also visible to full_chunks(). The
        // initial slice already delivered that entire logical array.
        if initial.len() == array.as_ref().len() {
            return Ok(());
        }
    }
    {
        let mut blocks = chunks.full_chunks();
        while let Some(chunk) = blocks.next() {
            consume(chunk)?;
        }
    }
    if let Some(trailer) = chunks.trailer() {
        consume(trailer)?;
    }
    Ok(())
}
