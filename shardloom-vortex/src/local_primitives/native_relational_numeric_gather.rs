//! Gather already resident primitive leaves into their final credited buffers.

use crate::local_primitives::{
    native_capacity::ReservedVec,
    native_numeric_owner::NativeNumericOwner,
    native_payload::{Positions, Rows, primitive_leaf},
    native_relational_batch::{
        IndexInput, SegmentPositions, TakeIndices, failed, logical_field_from_native_array,
    },
    result_batch,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use vortex::array::{
    ArrayRef, ExecutionCtx, VortexSessionExecute as _,
    arrays::{Chunked, Primitive, Struct, chunked::ChunkedArrayExt},
    dtype::{DType, NativePType, PType, half::f16},
    memory::{HostBufferElement, HostMemorySessionExt as _},
};

#[cfg(test)]
#[path = "native_relational_numeric_gather_tests.rs"]
mod tests;

struct Chunk {
    start: usize,
    values: NativeNumericOwner,
}

/// Bind an indexed projection directly to the retained records. The take
/// already uses the packed source extent, including for a sparse set of
/// batches. Keep the ordinary logical projection for nullable parents,
/// encoded children, casts and slices.
pub(super) fn try_segments<'a>(
    records: impl ExactSizeIterator<Item = &'a ArrayRef>,
    name: &str,
    indices: &TakeIndices,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let chunks = records.len();
    if chunks < 2 || (!dtype.is_nullable() && indices.array().dtype().is_nullable()) {
        return Ok(None);
    }
    let Some(mut owners) = ReservedVec::try_with_capacity(context.memory(), chunks)? else {
        return Ok(None);
    };
    let mut execution = context.native_session().create_execution_ctx();
    let mut start = 0usize;
    for record in records {
        context.check_cancelled()?;
        if record.dtype().is_nullable() || !record.is::<Struct>() {
            return Ok(None);
        }
        let source = logical_field_from_native_array(record, name)?;
        let Some(leaf) = primitive_leaf(&source) else {
            return Ok(None);
        };
        if source.len() != record.len()
            || leaf.len() != record.len()
            || leaf.dtype() != source.dtype()
            || leaf.is_empty()
            || source.dtype().as_nonnullable() != dtype.as_nonnullable()
            || (source.dtype().is_nullable() && !dtype.is_nullable())
            || owners
                .values
                .first()
                .is_some_and(|first: &Chunk| first.values.primitive().dtype() != source.dtype())
        {
            return Ok(None);
        }
        owners
            .values
            .push(Chunk::bind(start, leaf, &mut execution)?);
        start = start
            .checked_add(record.len())
            .ok_or_else(|| failed("gather offset overflow"))?;
    }
    let positions = Positions::gather(indices.into(), start, context)?;
    let output = copy_bound(&owners.values, positions.rows(), dtype, context)?;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.numeric_gather_segment_batches += 1;
    });
    Ok(Some(output))
}

impl Chunk {
    fn bind(start: usize, leaf: &ArrayRef, execution: &mut ExecutionCtx) -> Result<Self> {
        Ok(Self {
            start,
            values: NativeNumericOwner::new(
                leaf.as_opt::<Primitive>()
                    .expect("admitted primitive")
                    .into_owned(),
                execution,
            )?,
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
    owners: &[Chunk],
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
    sources: &[Chunk],
    layout: &SegmentPositions,
    selection: Rows<'_>,
    context: &NativeExecutionContext<'_>,
    validate: impl Fn(T) -> Result<()>,
) -> Result<ArrayRef> {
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
            if !source.values.validity().value(local) {
                return Ok(None);
            }
            let value = source.values.primitive().as_slice::<T>()[local];
            validate(value)?;
            Ok(Some(value))
        },
    )
}
