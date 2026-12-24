//! At the flat writer only, keep leaf values resident and narrow their
//! physical coordinates. No change to input, execution or delivery widths.

use crate::owned_buffers::{ReservedHostAllocator, allocation_capacity, has_headroom};
use futures::{StreamExt as _, future::BoxFuture};
use shardloom_exec::live_memory::{LiveMemoryPool, MemoryLease};
use std::sync::Arc;
use vortex::{
    array::{
        Array, ArrayParts, ArrayRef, ArraySlots, ArrayVTable, ArrayView, IntoArray,
        arrays::{
            List, ListView, Primitive, PrimitiveArray, Struct, VarBin,
            list::{ListArraySlotsExt as _, ListSlots},
            listview::{ListViewArraySlotsExt as _, ListViewSlots},
            struct_::{StructArrayExt as _, StructSlots},
            varbin::{VarBinArraySlotsExt as _, VarBinSlots},
        },
        dtype::DType,
        match_each_integer_ptype, match_smallest_offset_type,
        validity::Validity,
    },
    buffer::{Alignment, Buffer},
    error::{VortexResult, vortex_err},
    layout::{
        LayoutRef, LayoutStrategy, LayoutWriterContext,
        segments::SegmentSinkRef,
        sequence::{
            SendableSequentialStream, SequencePointer, SequentialStreamAdapter,
            SequentialStreamExt as _,
        },
    },
    session::VortexSession,
};

#[cfg(test)]
#[path = "vortex_ingest_nested_offsets_tests.rs"]
mod tests;

pub(super) fn supports(dtype: &DType) -> bool {
    match dtype {
        DType::List(..) => true,
        DType::Struct(fields, _) => fields
            .fields()
            .any(|child| matches!(child, DType::Binary(_) | DType::Utf8(_))),
        _ => false,
    }
}

pub(super) fn writer(
    child: Arc<dyn LayoutStrategy>,
    pool: &LiveMemoryPool,
) -> Arc<dyn LayoutStrategy> {
    Arc::new(OffsetWriter {
        child,
        pool: pool.clone(),
    })
}

struct OffsetWriter {
    child: Arc<dyn LayoutStrategy>,
    pool: LiveMemoryPool,
}

// Map a chunk at the existing consumer boundary. CompressingStrategy also
// computes recursive uncompressed sizes and spawns a CPU task per field.
// Neither is necessary to replace a resident coordinate buffer.
impl LayoutStrategy for OffsetWriter {
    fn write_stream<'a, 'b, 'future>(
        &'a self,
        ctx: LayoutWriterContext,
        sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &'b VortexSession,
    ) -> BoxFuture<'future, VortexResult<LayoutRef>>
    where
        'a: 'future,
        'b: 'future,
        Self: 'future,
    {
        let dtype = stream.dtype().clone();
        let pool = self.pool.clone();
        let mapped = stream.map(move |item| {
            let (sequence, chunk) = item?;
            let compact = compact(&chunk, &pool)?;
            Ok((sequence, compact.unwrap_or(chunk)))
        });
        self.child.write_stream(
            ctx,
            sink,
            SequentialStreamAdapter::new(dtype, mapped).sendable(),
            eof,
            session,
        )
    }
}

// Keep the original metadata owner until serialization completes. Replacing
// an integer coordinate with the exact same value at a different width must
// not execute a mask, revalidate a text payload under an absent parent or
// change which input value reports the first error. Only the coordinate slot
// changes. The original element, byte and validity buffers are shared.
fn rebuild<V: ArrayVTable>(
    vtable: V,
    original: ArrayView<'_, V>,
    slots: ArraySlots,
    credit: Option<MemoryLease>,
) -> VortexResult<ArrayRef> {
    let mut parts = ArrayParts::new(
        vtable,
        original.dtype().clone(),
        original.len(),
        original.data().clone(),
        slots,
    );
    parts.retained_owner = Some(Arc::new((original.array().clone(), credit)));
    let replacement = Array::<V>::try_from_parts(parts)?.into_array();
    // Logical statistics belong to the unchanged values. Do not copy
    // statistics from the old offset array into a different integer type.
    replacement.statistics().inherit_from(original.statistics());
    Ok(replacement)
}

// ArraySlots stores a few fields inline. Collecting a longer iterator may
// round up to the next power of two, beyond the reserved byte count.
fn record_slots(
    original: &[Option<ArrayRef>],
    pool: &LiveMemoryPool,
) -> VortexResult<Option<(ArraySlots, Option<MemoryLease>)>> {
    let mut slots = ArraySlots::new();
    let credit = if original.len() > slots.capacity() {
        let size = size_of_val(original) as u64;
        if !has_headroom(pool, size) {
            return Ok(None);
        }
        let Some(credit) = pool
            .try_reserve(size)
            .map_err(|error| vortex_err!("{error}"))?
        else {
            return Ok(None);
        };
        if slots.try_reserve_exact(original.len()).is_err() || slots.capacity() != original.len() {
            return Ok(None);
        }
        Some(credit)
    } else {
        None
    };
    slots.extend(original.iter().cloned());
    Ok(Some((slots, credit)))
}

fn compact(chunk: &ArrayRef, pool: &LiveMemoryPool) -> VortexResult<Option<ArrayRef>> {
    if chunk.len() < 256 {
        return Ok(None);
    }
    if let Some(view) = chunk.as_opt::<ListView>() {
        // Unlike List offsets, starts may repeat, overlap or run backwards.
        // Preserve both coordinates exactly, including masked slots. The
        // existing provider owns the in-bounds proof for each (start, size).
        let extent = view.elements().len();
        let offsets = narrow_coordinates(view.offsets(), extent, pool, false)?;
        let sizes = narrow_coordinates(view.sizes(), extent, pool, false)?;
        if offsets.is_none() && sizes.is_none() {
            return Ok(None);
        }
        let offset_type = offsets
            .as_ref()
            .unwrap_or(view.offsets())
            .dtype()
            .as_ptype();
        let size_type = sizes.as_ref().unwrap_or(view.sizes()).dtype().as_ptype();
        if size_type.byte_width() > offset_type.byte_width() {
            return Ok(None);
        }
        let mut slots: ArraySlots = view.slots().iter().cloned().collect();
        if let Some(offsets) = offsets {
            slots[ListViewSlots::OFFSETS] = Some(offsets);
        }
        if let Some(sizes) = sizes {
            slots[ListViewSlots::SIZES] = Some(sizes);
        }
        return rebuild(ListView, view, slots, None).map(Some);
    }
    if let Some(list) = chunk.as_opt::<List>() {
        let Some(offsets) = narrow(list.offsets(), list.elements().len(), pool)? else {
            return Ok(None);
        };
        let mut slots: ArraySlots = list.slots().iter().cloned().collect();
        slots[ListSlots::OFFSETS] = Some(offsets);
        return rebuild(List, list, slots, None).map(Some);
    }
    let Some(record) = chunk.as_opt::<Struct>() else {
        return Ok(None);
    };
    let mut replacements = None;
    for (index, field) in record.iter_unmasked_fields().enumerate() {
        let Some(values) = field.as_opt::<VarBin>() else {
            continue;
        };
        let Some(bytes) = values.bytes_handle().as_host_opt() else {
            continue;
        };
        let Some(offsets) = narrow(values.offsets(), bytes.len(), pool)? else {
            continue;
        };
        if replacements.is_none() {
            replacements = record_slots(record.slots(), pool)?;
            if replacements.is_none() {
                return Ok(None);
            }
        }
        if let Some((children, _)) = &mut replacements {
            let mut slots: ArraySlots = values.slots().iter().cloned().collect();
            slots[VarBinSlots::OFFSETS] = Some(offsets);
            children[StructSlots::FIELDS_OFFSET + index] =
                Some(rebuild(VarBin, values, slots, None)?);
        }
    }
    replacements
        .map(|(slots, credit)| rebuild(Struct, record, slots, credit))
        .transpose()
}

fn copy_offsets<I: Copy, O: TryFrom<I> + Copy + TryInto<usize>>(
    input: &[I],
    output: &mut [O],
    extent: usize,
    ordered: bool,
) -> VortexResult<()> {
    if input.len() != output.len() {
        return Err(vortex_err!("nested writer offset count mismatch"));
    }
    let mut previous = 0;
    for (dst, &value) in output.iter_mut().zip(input) {
        let offset = O::try_from(value)
            .map_err(|_| vortex_err!("nested writer offset outside child extent"))?;
        let at = offset
            .try_into()
            .map_err(|_| vortex_err!("nested writer offset outside addressable extent"))?;
        if (ordered && at < previous) || at > extent {
            return Err(vortex_err!(
                "nested writer offset outside ordered child extent"
            ));
        }
        *dst = offset;
        previous = at;
    }
    Ok(())
}

/// Vortex checks the complete child or backing byte buffer, even when a
/// slice ends early. Do not infer a width from the last visible offset.
fn narrow(
    offsets: &ArrayRef,
    extent: usize,
    pool: &LiveMemoryPool,
) -> VortexResult<Option<ArrayRef>> {
    narrow_coordinates(offsets, extent, pool, true)
}

fn narrow_coordinates(
    offsets: &ArrayRef,
    extent: usize,
    pool: &LiveMemoryPool,
    ordered: bool,
) -> VortexResult<Option<ArrayRef>> {
    let Some(source) = offsets.as_opt::<Primitive>() else {
        return Ok(None);
    };
    if !offsets.dtype().is_int()
        || offsets.dtype().is_nullable()
        || !offsets.is_host()
        || offsets.is_empty()
    {
        return Ok(None);
    }
    let ptype = offsets.dtype().as_ptype();
    match_smallest_offset_type!(extent, |O| {
        if size_of::<O>() >= ptype.byte_width() {
            return Ok(None);
        }
        let len = offsets
            .len()
            .checked_mul(size_of::<O>())
            .ok_or_else(|| vortex_err!("nested writer offset capacity overflow"))?;
        let alignment = Alignment::of::<O>();
        if !has_headroom(pool, allocation_capacity(len, alignment)?) {
            return Ok(None);
        }
        let Some(mut buffer) =
            ReservedHostAllocator::new(pool.clone()).try_allocate(len, alignment)?
        else {
            return Ok(None);
        };
        let output = buffer.as_mut_slice_typed::<O>()?;
        match_each_integer_ptype!(ptype, |I| {
            copy_offsets(source.as_slice::<I>(), output, extent, ordered)?;
        });
        Ok(Some(
            PrimitiveArray::new(
                Buffer::<O>::from_byte_buffer(buffer.freeze()),
                Validity::NonNullable,
            )
            .into_array(),
        ))
    })
}
