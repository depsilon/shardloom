//! Normalize a batch of resident dictionaries before native key preparation.
//! Vortex can lift one shared dictionary across chunks. Independent value
//! arrays need disjoint code spaces, even when they look identical.

use super::{NativeNumericOwner, failed, selected_dictionary::plain_codes, vortex_error};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec, native_payload::resident_validity, result_batch,
    },
    native_provider_memory::concatenate_views,
};
use shardloom_core::Result;
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use std::sync::Arc;
use vortex::array::{
    ArrayRef, ExecutionCtx, IntoArray as _,
    arrays::{
        Chunked, Dict, DictArray, Primitive, PrimitiveArray, VarBin, VarBinView,
        chunked::ChunkedArrayExt as _,
        dict::DictArraySlotsExt as _,
        primitive::PrimitiveArrayExt,
        varbin::{VarBinArrayExt as _, VarBinArraySlotsExt as _, VarBinData},
        varbinview::VarBinViewArrayExt as _,
    },
    dtype::{DType, PType},
};

#[cfg(test)]
#[path = "native_relational_chunked_dictionary_tests.rs"]
mod tests;

struct Part {
    values: ArrayRef,
    codes: NativeNumericOwner,
    offset: usize,
}

pub(super) fn concatenate(
    array: &ArrayRef,
    context: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Option<ArrayRef>> {
    let Some(chunks) = array.as_opt::<Chunked>() else {
        return Ok(None);
    };
    cancellation.check()?;
    if chunks.nchunks() == 1 && !array.is_empty() {
        let child = chunks.chunk(0);
        if let Some(dict) = child.as_opt::<Dict>()
            && dict.values().is::<VarBin>()
        {
            return single_offset_dictionary(array, child, context, cancellation);
        }
    }
    if array.is_empty()
        || chunks.nchunks() > 4096
        || chunks
            .iter_chunks()
            .any(|chunk| !chunk.is_empty() && !chunk.is::<Dict>())
    {
        return Ok(None);
    }
    let Some(mut parts) = ReservedVec::<Part>::try_with_capacity(memory, chunks.nchunks())? else {
        return Ok(None);
    };
    let mut slots = 0_usize;
    let mut shared = true;
    for chunk in chunks.iter_chunks() {
        cancellation.check()?;
        if chunk.is_empty() {
            continue;
        }
        let dict = chunk.as_::<Dict>();
        let Some(values) = dict.values().as_opt::<VarBinView>() else {
            return Ok(None);
        };
        if values.is_empty()
            || !dict.values().is_host()
            || (matches!(array.dtype(), DType::Utf8(_)) && !values.has_validated_utf8())
            || !resident_validity(&values.varbinview_validity())
        {
            return Ok(None);
        }
        if let Some(first) = parts.values.first() {
            if first.values.dtype() != dict.values().dtype() {
                return Ok(None);
            }
            shared &= ArrayRef::ptr_eq(&first.values, dict.values());
        }
        let offset = slots;
        slots = slots
            .checked_add(values.len())
            .ok_or_else(|| failed("dictionary domain length overflow"))?;
        // Require at least two rows per receiving view on average. Leave
        // room for remapped codes alongside the views and their validity.
        if (shared && values.len() > array.len() / 2) || (!shared && slots > array.len() / 2) {
            return Ok(None);
        }
        // Validate codes against their *local* domain. A bad code must not
        // turn into a valid reference into the following dictionary.
        let Some(codes) = plain_codes(dict.codes(), values.len(), context, cancellation)? else {
            return Ok(None);
        };
        parts.push(Part {
            values: dict.values().clone(),
            codes,
            offset,
        })?;
    }
    let Some(first) = parts.values.first() else {
        return Ok(None);
    };
    let domain = if shared {
        first.values.clone()
    } else {
        concatenate_views(
            parts.values.iter().map(|part| &part.values),
            first.values.dtype(),
            slots,
            context,
            memory,
        )
        .map_err(vortex_error)?
    };
    // The original root may carry opaque producer credit independent of
    // its buffers. Every preparation mode retains the newly built codes.
    let codes = combine_codes(
        &parts.values,
        array.len(),
        domain.len(),
        shared,
        context,
        cancellation,
    )?;
    retain_dictionary(array, codes, domain)
}

/// A one-chunk projection owns credit independently of its buffers. Retain
/// the wrapper through the codes so key preparation can convert only the
/// dictionary values to views and preserve the original code width.
fn single_offset_dictionary(
    array: &ArrayRef,
    child: &ArrayRef,
    context: &mut ExecutionCtx,
    cancellation: &CancellationToken,
) -> Result<Option<ArrayRef>> {
    let dict = child.as_::<Dict>();
    let domain = dict.values();
    let values = domain.as_::<VarBin>();
    let validity = values.varbin_validity();
    if !matches!(array.dtype(), DType::Utf8(_))
        || child.dtype() != array.dtype()
        || child.len() != array.len()
        || domain.is_empty()
        || domain.len() > array.len()
        || !domain.is_host()
        || !values.offsets().is::<Primitive>()
        || !resident_validity(&validity)
        || !values.bytes_handle().is_on_host()
    {
        return Ok(None);
    }
    // A malformed, unreferenced entry must not change the outcome of
    // ordinary chunk execution. Decline the rewrite if any proof fails.
    let Some(codes) = plain_codes(dict.codes(), domain.len(), context, cancellation)? else {
        return Ok(None);
    };
    if VarBinData::validate(
        values.offsets(),
        values.bytes_handle(),
        domain.dtype(),
        &validity,
        context,
    )
    .is_err()
    {
        return Ok(None);
    }
    cancellation.check()?;
    // Only the array header is new. Its value and validity buffers stay shared.
    let retained = code_header(codes.primitive());
    retain_dictionary(array, retained, domain.clone())
}

fn code_header(owner: &PrimitiveArray) -> ArrayRef {
    PrimitiveArray::from_buffer_handle(
        owner.buffer_handle().clone(),
        owner.ptype(),
        PrimitiveArrayExt::validity(owner),
    )
    .into_array()
}

pub(super) fn retain_codes(array: &ArrayRef, codes: &PrimitiveArray) -> Result<PrimitiveArray> {
    code_header(codes)
        .with_retained_owner(Arc::new(array.clone()))
        .map_err(vortex_error)?
        .try_downcast::<Primitive>()
        .map_err(|_| failed("retained dictionary codes changed representation"))
}

fn retain_dictionary(
    array: &ArrayRef,
    codes: ArrayRef,
    domain: ArrayRef,
) -> Result<Option<ArrayRef>> {
    let codes = codes
        .with_retained_owner(Arc::new(array.clone()))
        .map_err(vortex_error)?;
    let normalized = DictArray::try_new(codes, domain)
        .map_err(vortex_error)?
        .into_array();
    if normalized.dtype() != array.dtype() || normalized.len() != array.len() {
        return Err(failed("chunked dictionary changed dtype or row count"));
    }
    Ok(Some(normalized))
}

/// Copy only the narrowest lossless integer codes. Null codes stay null and
/// a valid code pointing at a null value still points at that value.
fn combine_codes(
    parts: &[Part],
    rows: usize,
    slots: usize,
    shared: bool,
    context: &ExecutionCtx,
    cancellation: &CancellationToken,
) -> Result<ArrayRef> {
    let ptype =
        PType::min_unsigned_ptype_for_value(u64::try_from(slots - 1).map_err(vortex_error)?);
    let nullable = parts
        .iter()
        .any(|part| part.codes.primitive().dtype().is_nullable());
    let dtype = DType::Primitive(ptype, nullable.into());
    let mut iter = parts.iter();
    let mut part = iter
        .next()
        .ok_or_else(|| failed("missing dictionary codes"))?;
    let mut start = 0;
    let mut next = |row: usize| -> Result<Option<usize>> {
        if row.is_multiple_of(1024) {
            cancellation.check()?;
        }
        if row - start == part.codes.len() {
            start = row;
            part = iter
                .next()
                .ok_or_else(|| failed("incomplete dictionary codes"))?;
        }
        let Some(code) = part.codes.integer_ordinal(row - start)? else {
            return Ok(None);
        };
        let code = usize::try_from(code).map_err(vortex_error)?;
        // The local check and checked sum above prove the offset fits.
        Ok(Some(if shared { code } else { part.offset + code }))
    };
    vortex::array::match_each_unsigned_integer_ptype!(ptype, |T| {
        result_batch::build_numeric_column::<T>(&dtype, rows, &context.host_allocator(), |row| {
            next(row)?
                .map(T::try_from)
                .transpose()
                .map_err(vortex_error)
        })
    })
}
