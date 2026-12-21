// SPDX-License-Identifier: Apache-2.0
//! Discarded values only owe validity. Preserve row multiplicity at every
//! consumer, but check each referenced label just once in this selection.

use super::{NativeExecutionContext, Result, Rows, native_bitpacked};
use crate::local_primitives::native_relational_batch::failed;
use vortex::{
    array::{
        ArrayRef,
        arrays::{Bool, Primitive, bool::BoolArrayExt, primitive::PrimitiveArrayExt as _},
        match_each_integer_ptype,
        validity::Validity,
    },
    encodings::fastlanes::{BitPacked, FL_CHUNK_SIZE},
};

const WORD: usize = u64::BITS as usize;
// One block of labels and at most eight blocks of source positions. Both
// sets live on the stack, only for this call. No data-dependent allocation.
const LABELS: usize = FL_CHUNK_SIZE;
const ROWS: usize = 8 * FL_CHUNK_SIZE;

#[derive(Default)]
pub(super) struct References([u64; LABELS / WORD]);

impl References {
    #[inline]
    fn add(&mut self, value: i128, domain: usize) -> Result<()> {
        let Some(code) = usize::try_from(value).ok().filter(|&code| code < domain) else {
            return Err(failed("dictionary code exceeds its value domain"));
        };
        self.0[code / WORD] |= 1 << (code % WORD);
        Ok(())
    }

    pub(super) fn len(&self) -> usize {
        self.0.iter().map(|w| w.count_ones() as usize).sum()
    }

    pub(super) fn ordinals(&self) -> impl Iterator<Item = usize> + '_ {
        self.0.iter().enumerate().flat_map(|(i, &word)| {
            let mut bits = word;
            std::iter::from_fn(move || {
                if bits == 0 {
                    return None;
                }
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                Some(i * WORD + bit)
            })
        })
    }
}

// No scalar conversion and no retained code vector. Only the matched
// coordinates can establish a bound or expose a malformed live code.
pub(super) fn collect(
    codes: &ArrayRef,
    validity: &Validity,
    rows: Rows<'_>,
    domain: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<References>> {
    if domain > LABELS || !super::super::admitted(codes, validity) {
        return Ok(None);
    }
    let mask = match validity {
        Validity::Array(mask) => Some(mask.as_::<Bool>()),
        Validity::AllInvalid => return Ok(None),
        _ => None,
    };
    let mask = mask.as_ref().map(BoolArrayExt::bit_buffer_view);
    let live = |at| mask.as_ref().is_none_or(|bits| bits.value(at));
    let mut refs = References::default();
    if let Some(plain) = codes.as_opt::<Primitive>() {
        if plain.ptype() != codes.dtype().as_ptype()
            || plain.buffer_handle().as_host_opt().is_none_or(|data| {
                codes.len().checked_mul(plain.ptype().byte_width()) != Some(data.len())
            })
        {
            return Ok(None);
        }
        match_each_integer_ptype!(plain.ptype(), |T| {
            let values = plain.as_slice::<T>();
            for (i, row) in rows.iter().enumerate() {
                super::super::check(i, context)?;
                if let Some(at) = row.filter(|&at| live(at)) {
                    refs.add(i128::from(values[at]), domain)?;
                }
            }
        });
    } else {
        let Some(packed) = codes.as_opt::<BitPacked>() else {
            return Ok(None);
        };
        if codes.len() > ROWS
            || rows.len() < codes.len().div_ceil(2)
            || !native_bitpacked::resident_blocks(&packed)
        {
            return Ok(None);
        }
        // Order and repeats cannot change membership. A failed UTF-8
        // proof is diagnosed later with the original ordered take.
        // A complete slice is already expressed in the code owner's
        // coordinates. Only a gather needs a second position bitmap.
        let mut selected = [0_u64; ROWS / WORD];
        let complete = matches!(rows, Rows::All(len) if len == codes.len());
        if !complete {
            for (i, row) in rows.iter().enumerate() {
                super::super::check(i, context)?;
                if let Some(at) = row.filter(|&at| live(at)) {
                    selected[at / WORD] |= 1 << (at % WORD);
                }
            }
        }
        let mut start = 0;
        match_each_integer_ptype!(codes.dtype().as_ptype(), |T| {
            native_bitpacked::visit::<T>(&packed, |block| {
                context.check_cancelled()?;
                if block.len() > codes.len().saturating_sub(start) {
                    return Err(failed("packed dictionary block exceeds its source"));
                }
                for (at, &value) in (start..).zip(block) {
                    let present = if complete {
                        live(at)
                    } else {
                        selected[at / WORD] & (1 << (at % WORD)) != 0
                    };
                    if present {
                        refs.add(i128::from(value), domain)?;
                    }
                }
                start += block.len();
                Ok(())
            })
        })?;
        if start != codes.len() {
            return Ok(None);
        }
    }
    context.check_cancelled()?;
    // A selection from a computed mask is not necessarily a definitely
    // null array. Let Vortex decide whether a cold value owner is needed.
    Ok((refs.len() != 0).then_some(refs))
}
