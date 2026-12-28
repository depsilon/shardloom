//! Own the output and reviewed decoder scratch of fixed-width Chunked builders.
//!
//! Keep each native append strategy: pre-decoding leaves would discard direct
//! `BitPacked` append and other work avoidance. Unreviewed physical/expression
//! trees and encoded validity retain their separate resource boundaries.

use super::*;
use shardloom_exec::live_memory::MemoryLease;
use vortex::array::{
    arrays::{Decimal, dict::DictSlots},
    builders::{ArrayBuilder, builder_with_capacity_in},
};

#[path = "native_provider_decoder_scratch.rs"]
mod scratch;

/// Attach finished integer codes without changing the dictionary statistics.
fn with_codes(dict: ArrayView<'_, Dict>, codes: ArrayRef) -> VortexResult<ArrayRef> {
    let parent = dict.array();
    let complete = Array::<Dict>::try_from_parts(ArrayParts::new(
        Dict,
        parent.dtype().clone(),
        parent.len(),
        dict.data().clone(),
        DictSlots {
            codes,
            values: dict.values().clone(),
        }
        .into_slots(),
    ))?
    .into_array();
    complete.statistics().inherit_from(parent.statistics());
    Ok(complete)
}

pub(super) fn decode(
    array: &ArrayRef,
    ctx: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
) -> VortexResult<ArrayRef> {
    let values = value_capacity(array.dtype(), array.len())?;
    let validity = if array.dtype().is_nullable() {
        bitmap_capacity(array.len())?
    } else {
        0
    };
    // Every fixed-width builder replaces its values with an empty BufferMut
    // on finish. Even that empty buffer requests the preferred alignment.
    let finish_bytes = capacity(0)?;
    let mut values_credit =
        crate::owned_buffers::reserve(memory, add(add(values, validity)?, finish_bytes)?)?;
    let validity_credit = values_credit
        .split(validity)
        .map_err(|error| vortex_err!("{error}"))?;
    let finish_credit = values_credit
        .split(finish_bytes)
        .map_err(|error| vortex_err!("{error}"))?;

    let mut builder = builder_with_capacity_in(array.dtype(), array.len(), ctx.allocator());
    // Chunked appends nested chunks into this same builder. Native leaf append
    // implementations own their decode decisions; no second concatenation or
    // per-row adapter representation is introduced here.
    append_leaves(array, builder.as_mut(), ctx, memory)?;
    vortex_ensure!(
        builder.len() == array.len(),
        "native fixed-width builder changed row count"
    );
    let output = builder.finish();
    drop(builder);
    drop(finish_credit);
    vortex_ensure!(
        output.dtype() == array.dtype() && output.len() == array.len(),
        "native fixed-width builder changed dtype or row count"
    );

    let bitmap = retained_validity(&output, validity_credit)?;
    let retained = if output.is::<Primitive>() {
        retain(&Primitive, &output, values_credit, bitmap)?
    } else if output.is::<Bool>() {
        retain(&Bool, &output, values_credit, bitmap)?
    } else if output.is::<Decimal>() {
        retain(&Decimal, &output, values_credit, bitmap)?
    } else {
        vortex_bail!("native fixed-width builder returned a noncanonical output");
    };
    retained.statistics().inherit_from(array.statistics());
    Ok(retained)
}

fn append_leaves(
    array: &ArrayRef,
    builder: &mut dyn ArrayBuilder,
    ctx: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
) -> VortexResult<()> {
    if let Some(chunks) = array.as_opt::<Chunked>() {
        for child in chunks.iter_chunks() {
            append_leaves(child, builder, ctx, memory)?;
        }
        return Ok(());
    }
    // None is an explicit coverage exclusion, not a zero-byte allocation proof.
    // Keep existing native behavior for those shapes (including allocator-owned
    // Zstd), without charging a second or unreviewed transitive bound.
    let _scratch = scratch::workspace(array, scratch::Mode::Append, 0)?
        .filter(|workspace| workspace.bytes != 0)
        .map(|workspace| crate::owned_buffers::reserve(memory, workspace.bytes))
        .transpose()?;
    // A sparse dictionary append can execute the dictionary itself to push a
    // take into its encoded values. If its codes are still chunked, the
    // provider would re-enter execute_shared_dictionary on that same pair.
    // Finish the child first, inside the output and scratch reservations.
    // Only the integer codes change representation. The values stay encoded
    // and the provider retains the choice of gather kernel.
    if let Some(dict) = array.as_opt::<Dict>()
        && dict.codes().is::<Chunked>()
    {
        let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
        return with_codes(dict, codes.into_array())?.append_to_builder(builder, ctx);
    }
    array.append_to_builder(builder, ctx)
}

fn value_capacity(dtype: &DType, rows: usize) -> VortexResult<u64> {
    let bytes = match dtype {
        DType::Primitive(ptype, _) => mul(rows, ptype.byte_width())?,
        DType::Bool(_) => return bitmap_capacity(rows),
        DType::Decimal(decimal, _) => mul(rows, decimal.canonical_values_type().byte_width())?,
        _ => vortex_bail!("native fixed-width builder requires a fixed-width dtype"),
    };
    allocation_capacity(bytes)
}

fn bitmap_capacity(rows: usize) -> VortexResult<u64> {
    allocation_capacity(u64::try_from(rows.div_ceil(8)).map_err(|_| size_overflow())?)
}

fn allocation_capacity(bytes: u64) -> VortexResult<u64> {
    let bytes = capacity(bytes)?;
    vortex_ensure!(
        isize::try_from(bytes).is_ok(),
        "native fixed-width builder allocation size overflow"
    );
    Ok(bytes)
}

/// FSST keeps its validity in the output after the integer decode scratch
/// is released. Borrow ready masks and give a newly decoded bitmap its own
/// credit, using the same physical tree admission as fixed-width appends.
pub(in crate::native_provider_memory) fn finish_validity(
    array: &ArrayRef,
    rows: usize,
    ctx: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
) -> VortexResult<ArrayRef> {
    vortex_ensure!(
        array.dtype() == &Validity::DTYPE && array.len() == rows,
        "native validity requires one non-nullable boolean per row"
    );
    if array.is::<Bool>() || array.is::<Constant>() {
        return Ok(array.clone());
    }
    let workspace = scratch::workspace(array, scratch::Mode::Canonical, 0)?.ok_or_else(|| {
        vortex_err!(
            "native validity has no bounded decoder for {}",
            array.encoding_id()
        )
    })?;
    // A dictionary gather truncates its logical bitmap after packing
    // complete words. Keep the backing allocation charged after the gather.
    let retained = if array.is::<Dict>() {
        scratch::dictionary_bitmap_capacity(rows)?
    } else {
        bitmap_capacity(rows)?
    };
    vortex_ensure!(
        retained <= workspace.bytes,
        "native validity decoder has no output reservation"
    );
    let mut credit = crate::owned_buffers::reserve(memory, workspace.bytes)?;
    let output = array.clone().execute::<BoolArray>(ctx)?.into_array();
    vortex_ensure!(
        output.dtype() == array.dtype() && output.len() == array.len(),
        "native validity decoder changed dtype or row count"
    );
    credit
        .resize(retained)
        .map_err(|error| vortex_err!("{error}"))?;
    retain(&Bool, &output, credit, None)
}

fn retained_validity(array: &ArrayRef, credit: MemoryLease) -> VortexResult<Option<ArrayRef>> {
    match array.validity()? {
        Validity::Array(bitmap) => {
            let native = bitmap.as_::<Bool>();
            let buffer = crate::owned_buffers::retain_credit(bitmap.buffers()[0].clone(), credit);
            Ok(Some(
                BoolArray::try_from_parts(
                    Bool.with_buffers(native, &[BufferHandle::new_host(buffer)])?,
                )?
                .into_array(),
            ))
        }
        Validity::NonNullable | Validity::AllValid | Validity::AllInvalid => {
            drop(credit);
            Ok(array.slots()[0].clone())
        }
    }
}

fn retain<V: ArrayVTable>(
    vtable: &V,
    output: &ArrayRef,
    credit: MemoryLease,
    validity: Option<ArrayRef>,
) -> VortexResult<ArrayRef> {
    let mut buffers = output.buffers();
    vortex_ensure!(
        buffers.len() == 1,
        "native fixed-width builder returned an unexpected buffer count"
    );
    let buffer = crate::owned_buffers::retain_credit(buffers.remove(0), credit);
    let mut parts = vtable.with_buffers(output.as_::<V>(), &[BufferHandle::new_host(buffer)])?;
    parts.slots = std::iter::once(validity).collect();
    Array::<V>::try_from_parts(parts).map(IntoArray::into_array)
}
