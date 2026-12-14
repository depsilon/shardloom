// SPDX-License-Identifier: Apache-2.0
//! Bounded access to Vortex's unpatched, single-width integer blocks.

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
