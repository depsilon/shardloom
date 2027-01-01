//! Gather numeric keys and resident leaves into their final credited buffers.

use crate::local_primitives::{
    native_bitpacked,
    native_capacity::ReservedVec,
    native_numeric_owner::NativeNumericOwner,
    native_payload::{Positions, Rows, primitive_leaf, resident_codes, resident_leaf},
    native_relational_batch::{
        Batch, IndexInput, SegmentPositions, TakeIndices, failed, logical_field_from_native_array,
    },
    native_relational_keys::KeyColumn,
    result_batch, vortex_error,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use vortex::array::{
    ArrayRef, ExecutionCtx, IntoArray as _, VortexSessionExecute as _,
    arrays::{
        Chunked, Dict, Extension, ExtensionArray, Primitive, PrimitiveArray, Struct,
        chunked::ChunkedArrayExt, dict::DictArraySlotsExt as _, extension::ExtensionArrayExt as _,
    },
    dtype::{DType, NativePType, PType, half::f16},
    memory::{HostBufferElement, HostMemorySessionExt as _},
    validity::Validity,
};

use vortex::encodings::fastlanes::{
    BitPacked, BitPackedArrayExt as _, FoR, FoRArrayExt as _, FoRArraySlotsExt as _, FoRReferences,
};

#[cfg(test)]
#[path = "native_relational_numeric_gather_tests.rs"]
mod tests;

struct Chunk<'a> {
    start: usize,
    values: Values<'a>,
}

enum Values<'a> {
    Resident(NativeNumericOwner),
    Key(&'a NativeNumericOwner),
    Packed(Packed),
}

impl Values<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Resident(owner) => owner.len(),
            Self::Key(owner) => owner.len(),
            Self::Packed(packed) => packed
                .codes
                .as_ref()
                .map_or(packed.range.len(), PrimitiveArray::len),
        }
    }

    fn read<T: NativePType>(&self, row: usize, execution: &mut ExecutionCtx) -> Result<Option<T>> {
        let owner = match self {
            Self::Resident(owner) => owner,
            Self::Key(owner) => {
                #[cfg(all(test, debug_assertions))]
                crate::local_primitives::native_relational_observation::record(|counts| {
                    counts.numeric_gather_key_rows += 1;
                });
                *owner
            }
            Self::Packed(packed) => return packed.read(row, execution),
        };
        Ok(owner
            .validity()
            .value(row)
            .then(|| owner.primitive().as_slice::<T>()[row]))
    }
}

/// The provider applies both the bit offset and the patches. Bind the
/// enclosing view once and bounds-check a code against that view, not
/// against the (possibly much larger) parent buffer.
struct Packed {
    codes: Option<PrimitiveArray>,
    values: ArrayRef,
    range: std::ops::Range<usize>,
}

impl Packed {
    fn bind(source: &ArrayRef) -> Option<Self> {
        if !source.dtype().is_int() || source.dtype().is_nullable() {
            return None;
        }
        let dict = source.as_opt::<Dict>();
        let (codes, child) = if let Some(dict) = &dict {
            let plain = resident_codes(dict.codes(), source.len())?;
            (Some(plain.into_owned()), dict.values())
        } else {
            (None, source)
        };
        let (values, range) = resident_leaf(child)?;
        // Bind the encoded owner without losing the base value. The provider
        // reconstructs each selected integer, including wrapping additions.
        let frame = values.as_opt::<FoR>();
        let storage = if let Some(frame) = &frame {
            if frame.encoded().len() != values.len()
                || frame.encoded().dtype() != values.dtype()
                || !matches!(frame.references(), FoRReferences::Global(base)
                    if !base.is_null() && base.dtype().as_nonnullable() == values.dtype().as_nonnullable())
            {
                return None;
            }
            frame.encoded()
        } else {
            &values
        };
        // Slices can occur on either side of the frame. Only inspect
        // the innermost storage here. Probe the original outer owner so
        // each range and the frame reference apply exactly once.
        let (physical, visible) = resident_leaf(storage)?;
        if physical.dtype() != values.dtype() || visible.len() != storage.len() {
            return None;
        }
        let packed = physical.as_opt::<BitPacked>()?;
        if child.dtype() != source.dtype()
            || values.dtype() != source.dtype()
            || range.len() != child.len()
            || !matches!(packed.validity(), Ok(Validity::NonNullable))
            || !native_bitpacked::resident_storage(&packed)
            || packed.patches().is_some_and(|patches| {
                !patches.indices().is_host()
                    || !patches.values().is_host()
                    || patches
                        .chunk_offsets()
                        .as_ref()
                        .is_some_and(|a| !a.is_host())
            })
        {
            return None;
        }
        Some(Self {
            codes,
            values,
            range,
        })
    }

    fn read<T: NativePType>(&self, row: usize, execution: &mut ExecutionCtx) -> Result<Option<T>> {
        let index = if let Some(codes) = &self.codes {
            vortex::array::match_each_integer_ptype!(codes.ptype(), |C| {
                usize::try_from(i128::from(codes.as_slice::<C>()[row])).ok()
            })
            .filter(|index| *index < self.range.len())
            .ok_or_else(|| failed("gather code exceeds its dictionary"))?
        } else {
            row
        };
        let value = self
            .values
            .execute_scalar(self.range.start + index, execution)
            .map_err(vortex_error)?;
        if value.dtype() != self.values.dtype() || value.is_null() {
            return Err(failed("invalid packed integer result"));
        }
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.numeric_gather_encoded_rows += 1;
        });
        Ok(value.as_primitive().typed_value::<T>())
    }
}

/// Resolve a small gather against the original unmasked integer owner.
/// All positions are relative to this exact visible interval. This probe
/// is speculative, so keep deferred values and patches on their original
/// validation path. The ordinary gather may still consume those layouts.
pub(in crate::local_primitives) fn short_integers(
    source: &ArrayRef,
    positions: &mut [usize],
    context: &NativeExecutionContext<'_>,
    mut group: impl FnMut(i128) -> Option<usize>,
) -> Result<bool> {
    if !source.dtype().is_int()
        || source.dtype().is_nullable()
        || positions.iter().any(|&index| index >= source.len())
    {
        return Ok(false);
    }
    let (leaf, visible) = match resident_leaf(source) {
        Some((leaf, visible))
            if leaf.dtype() == source.dtype() && visible.len() == source.len() =>
        {
            (leaf, visible)
        }
        _ => return Ok(false),
    };
    if let Some(values) = resident_codes(&leaf, leaf.len()) {
        return vortex::array::match_each_integer_ptype!(values.ptype(), |T| {
            let values = &values.as_slice::<T>()[visible];
            for slot in positions {
                let Some(found) = group(i128::from(values[*slot])) else {
                    return Ok(false);
                };
                *slot = found;
            }
            Ok(true)
        });
    }
    let Some(bits) = leaf.as_opt::<BitPacked>() else {
        return Ok(false);
    };
    // Scalar unpack first returns an unsigned value. At full signed
    // width, narrowing it can fail before the ordinary key preparation
    // has checked the earlier positions. Keep that domain on its path.
    let ptype = source.dtype().as_ptype();
    if !native_bitpacked::resident_storage(&bits)
        || !native_bitpacked::global_width(&bits)
            .is_some_and(|width| !ptype.is_signed_int() || usize::from(width) < ptype.bit_width())
    {
        return Ok(false);
    }
    let Some(probe) = Packed::bind(source) else {
        return Ok(false);
    };
    let mut execution = context.native_session().create_execution_ctx();
    vortex::array::match_each_integer_ptype!(source.dtype().as_ptype(), |T| {
        for slot in positions {
            let Some(value) = probe.read::<T>(*slot, &mut execution)? else {
                return Err(failed("invalid packed integer result"));
            };
            let Some(found) = group(i128::from(value)) else {
                return Ok(false);
            };
            *slot = found;
        }
        Ok(true)
    })
}

/// Bind an indexed projection directly to the retained records. The take
/// already uses the packed source extent, including for a sparse set of
/// batches. Keep the ordinary logical projection for nullable parents,
/// casts and unsupported encodings.
pub(super) fn try_segments<'a>(
    records: impl ExactSizeIterator<Item = &'a Batch>,
    name: &str,
    key: Option<usize>,
    indices: &TakeIndices,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let storage_dtype = match dtype {
        DType::Primitive(..) => dtype,
        DType::Extension(ext) if crate::native_temporal::accepts_all_storage_values(dtype) => {
            ext.storage_dtype()
        }
        _ => return Ok(None),
    };
    let chunks = records.len();
    if chunks < 2 || (!dtype.is_nullable() && indices.array().dtype().is_nullable()) {
        return Ok(None);
    }
    let Some(mut owners) = ReservedVec::try_with_capacity(context.memory(), chunks)? else {
        return Ok(None);
    };
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0usize;
    let mut first_dtype = None;
    let sparse = indices.array().len() <= chunks.saturating_mul(8);
    for batch in records {
        let record = &batch.array;
        context.check_cancelled()?;
        if record.dtype().is_nullable() || !record.is::<Struct>() {
            return Ok(None);
        }
        let source = logical_field_from_native_array(record, name)?;
        if source.len() != record.len()
            || source.is_empty()
            || source.dtype().as_nonnullable() != dtype.as_nonnullable()
            || (source.dtype().is_nullable() && !dtype.is_nullable())
            || first_dtype.get_or_insert_with(|| source.dtype().clone()) != source.dtype()
        {
            return Ok(None);
        }
        let source = if let DType::Extension(ext) = source.dtype() {
            let Some(array) = source.as_opt::<Extension>() else {
                return Ok(None);
            };
            if array.storage_array().dtype() != ext.storage_dtype()
                || array.storage_array().len() != record.len()
            {
                return Ok(None);
            }
            array.storage_array().clone()
        } else {
            source
        };
        let chunk = if dtype.is_int()
            && let Some(KeyColumn::Numeric(owner)) = key.and_then(|index| batch.key_column(index))
            && owner.primitive().dtype() == source.dtype()
            && owner.len() == record.len()
        {
            Chunk {
                start,
                values: Values::Key(owner),
            }
        } else if let Some(leaf) = primitive_leaf(&source)
            && leaf.len() == record.len()
            && leaf.dtype() == source.dtype()
        {
            Chunk::bind(start, leaf, &mut execution)?
        } else if sparse && let Some(packed) = Packed::bind(&source) {
            Chunk {
                start,
                values: Values::Packed(packed),
            }
        } else {
            return Ok(None);
        };
        owners.values.push(chunk);
        start = start
            .checked_add(record.len())
            .ok_or_else(|| failed("gather offset overflow"))?;
    }
    let positions = Positions::gather(indices.into(), start, context)?;
    let output = copy_bound(&owners.values, positions.rows(), storage_dtype, context)?;
    let output = if let DType::Extension(ext) = dtype {
        ExtensionArray::try_new(ext.clone(), output)
            .map_err(vortex_error)?
            .into_array()
    } else {
        output
    };
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.numeric_gather_segment_batches += 1;
    });
    Ok(Some(output))
}

impl Chunk<'_> {
    fn bind(start: usize, leaf: &ArrayRef, execution: &mut ExecutionCtx) -> Result<Self> {
        Ok(Self {
            start,
            values: Values::Resident(NativeNumericOwner::new(
                leaf.as_opt::<Primitive>()
                    .expect("admitted primitive")
                    .into_owned(),
                execution,
            )?),
        })
    }
}

pub(super) fn try_copy<'a>(
    array: &ArrayRef,
    indices: impl Into<IndexInput<'a>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let DType::Primitive(..) = dtype else {
        return Ok(None);
    };
    let Some(indices) = indices.into().host_leaf() else {
        return Ok(None);
    };
    let array_indices = indices.array(array.len())?;
    if array.dtype().as_nonnullable() != dtype.as_nonnullable()
        || (!dtype.is_nullable()
            && (array.dtype().is_nullable()
                || array_indices.is_some_and(|i| i.dtype().is_nullable())))
    {
        return Ok(None);
    }
    let chunked = array.as_opt::<Chunked>();
    let chunks = chunked.as_ref().map_or(1, ChunkedArrayExt::nchunks);
    let source = |index| chunked.as_ref().map_or(array, |array| array.chunk(index));
    if (0..chunks).any(|index| primitive_leaf(source(index)).is_none()) {
        return Ok(None);
    }
    let mut execution = context.native_session().create_execution_ctx();
    let positions = Positions::gather(indices, array.len(), context)?;
    let selection = positions.rows();
    let mut owners = ReservedVec::new(context.memory())?;
    owners.reserve(chunks)?;
    let mut start = 0;
    for index in 0..chunks {
        context.check_cancelled()?;
        let source = source(index);
        let leaf = primitive_leaf(source).expect("admitted source");
        if !leaf.is_empty() {
            owners
                .values
                .push(Chunk::bind(start, leaf, &mut execution)?);
        }
        start += source.len();
    }
    copy_bound(&owners.values, selection, dtype, context).map(Some)
}

fn copy_bound(
    owners: &[Chunk<'_>],
    selection: Rows<'_>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let mut layout = SegmentPositions::default();
    for (index, source) in owners.iter().enumerate() {
        layout.observe(index, source.start, source.values.len());
    }
    macro_rules! copy {
        ($type:ty, $validate:expr) => {
            copy::<$type>(dtype, owners, &layout, selection, context, $validate)
        };
    }
    let output = match dtype.as_ptype() {
        PType::U8 => copy!(u8, |_| Ok(())),
        PType::U16 => copy!(u16, |_| Ok(())),
        PType::U32 => copy!(u32, |_| Ok(())),
        PType::U64 => copy!(u64, |_| Ok(())),
        PType::I8 => copy!(i8, |_| Ok(())),
        PType::I16 => copy!(i16, |_| Ok(())),
        PType::I32 => copy!(i32, |_| Ok(())),
        PType::I64 => copy!(i64, |_| Ok(())),
        PType::F32 => copy!(f32, |value| result_batch::validate_numeric_output(
            f64::from(value),
            context.float_policy()
        )),
        PType::F64 => copy!(f64, |value| result_batch::validate_numeric_output(
            value,
            context.float_policy()
        )),
        PType::F16 => copy!(f16, |value: f16| result_batch::validate_numeric_output(
            shardloom_core::float_policy::widen_f16_bits(value.to_bits()),
            context.float_policy()
        )),
    }?;
    #[cfg(test)]
    crate::local_primitives::native_relational_join_cost::direct_numeric_gather(
        selection.len(),
        owners.len(),
    );
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.numeric_output_copy_batches += 1;
        counts.numeric_output_copy_rows += selection.len() as u64;
        counts.numeric_gather_direct_batches += 1;
        counts.numeric_gather_direct_rows += selection.len() as u64;
    });
    context.check_cancelled()?;
    Ok(output)
}

fn copy<T: NativePType + HostBufferElement + Copy>(
    dtype: &DType,
    sources: &[Chunk<'_>],
    layout: &SegmentPositions,
    selection: Rows<'_>,
    context: &NativeExecutionContext<'_>,
    validate: impl Fn(T) -> Result<()>,
) -> Result<ArrayRef> {
    let mut execution = context.native_session().create_execution_ctx();
    result_batch::build_numeric_column::<T>(
        dtype,
        selection.len(),
        &context.native_session().host_allocator(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(position) = selection.at(row) else {
                return Ok(None);
            };
            let (index, local) = layout.locate(position).unwrap_or_else(|| {
                let index = layout.partition(sources, position, |source| source.start) - 1;
                (index, position - sources[index].start)
            });
            let source = &sources[index];
            let Some(value) = source.values.read::<T>(local, &mut execution)? else {
                return Ok(None);
            };
            validate(value)?;
            Ok(Some(value))
        },
    )
}
