//! A complete unpatched native block can contribute exact scalar facts
//! without creating a decoded value array. Keep the original physical width
//! through frame reconstruction. Only valid values enter the signed total.

use super::{
    ArrayRef, DType, NativeExecutionContext, PType, Result, SignedReduction, failed, native_payload,
};
use crate::local_primitives::{native_bitpacked, vortex_error};
use std::ops::Range;
use vortex::{
    array::{ArrayView, VortexSessionExecute as _},
    encodings::fastlanes::{
        BitPacked, FoR, FoRArrayExt as _, FoRArraySlotsExt as _, FoRReferences, unpack_iter,
    },
    mask::Mask,
};

pub(super) fn reduce<const EXTREMA: bool>(
    leaf: &ArrayRef,
    range: Range<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<SignedReduction>> {
    if range.is_empty()
        || range.end > leaf.len()
        || !(leaf.is::<BitPacked>() || leaf.is::<FoR>())
        || !native_payload::covers_packed_integers(leaf, context)?
    {
        return Ok(None);
    }
    let frame = leaf.as_opt::<FoR>();
    let (storage, reference) = if let Some(frame) = &frame {
        let FoRReferences::Global(base) = frame.references() else {
            return Ok(None);
        };
        let Some(Some(value)) = base.as_primitive_opt().and_then(|p| p.as_opt::<i64>()) else {
            return Ok(None);
        };
        (frame.encoded(), value)
    } else {
        (leaf, 0)
    };
    let Some(packed) = storage.as_opt::<BitPacked>() else {
        return Ok(None);
    };
    let Some(view) = native_payload::resident_slice(packed, range.clone())? else {
        return Ok(None);
    };
    let Some(blocks) = view.as_opt::<BitPacked>() else {
        return Ok(None);
    };
    if view.len() != range.len()
        || view.dtype() != leaf.dtype()
        || !native_bitpacked::resident_blocks(&blocks)
    {
        return Ok(None);
    }
    context.check_cancelled()?;
    // Slicing the provider can wrap a checked boolean array in a deferred
    // Slice. Borrow the proved source mask and use the same physical range.
    let validity = storage.validity().map_err(vortex_error)?;
    if !native_payload::resident_validity(&validity) {
        return Ok(None);
    }
    let mask = validity
        .execute_mask(
            storage.len(),
            &mut context.native_session().create_execution_ctx(),
        )
        .map_err(vortex_error)?
        .slice(range);
    let total = match leaf.dtype() {
        DType::Primitive(PType::I32, _) => {
            let base = i32::try_from(reference)
                .map_err(|_| failed("packed reference exceeds its signed storage"))?;
            visit::<EXTREMA, i32>(&blocks, &mask, context, |v| i64::from(v.wrapping_add(base)))?
        }
        DType::Primitive(PType::I64, _) => {
            visit::<EXTREMA, i64>(&blocks, &mask, context, |v| v.wrapping_add(reference))?
        }
        _ => return Ok(None),
    };
    Ok(Some(total))
}

fn visit<const EXTREMA: bool, T: unpack_iter::BitPacked + Copy>(
    input: &ArrayView<'_, BitPacked>,
    mask: &Mask,
    context: &NativeExecutionContext<'_>,
    decode: impl Fn(T) -> i64,
) -> Result<SignedReduction> {
    let mut result = SignedReduction::default();
    let mut start = 0usize;
    native_bitpacked::visit::<T>(input, |values| {
        context.check_cancelled()?;
        let end = start
            .checked_add(values.len())
            .filter(|end| *end <= mask.len())
            .ok_or_else(|| failed("packed integer tile exceeds its validity"))?;
        if mask.all_true() {
            result
                .plain::<EXTREMA, _>(values, &decode)
                .map_err(failed)?;
        } else {
            result.admit(values.len()).map_err(failed)?;
            for (local, value) in values.iter().enumerate() {
                if mask.value(start + local) {
                    let signed = decode(*value);
                    result.total.push(signed);
                    if EXTREMA {
                        result.include(signed);
                    }
                }
            }
        }
        start = end;
        Ok(())
    })?;
    if start != mask.len() || result.total.count != mask.true_count() as u64 {
        return Err(failed("incomplete packed integer coverage"));
    }
    Ok(result)
}
