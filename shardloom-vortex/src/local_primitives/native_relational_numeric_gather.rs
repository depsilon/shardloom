//! Gather already resident primitive leaves into their final credited buffers.

use crate::local_primitives::{
    native_capacity::ReservedVec,
    native_numeric_owner::NativeNumericOwner,
    native_payload::{Positions, Rows, primitive_leaf},
    result_batch,
};
use crate::resident_session::NativeExecutionContext;
use shardloom_core::Result;
use vortex::array::{
    ArrayRef, VortexSessionExecute as _,
    arrays::{Chunked, Primitive, chunked::ChunkedArrayExt},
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

pub(super) fn try_copy<'a>(
    array: &ArrayRef,
    indices: impl Into<Option<&'a ArrayRef>>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let DType::Primitive(ptype, _) = dtype else {
        return Ok(None);
    };
    let indices = match indices.into() {
        Some(array) if matches!(array.dtype(), DType::Primitive(PType::U64, _)) => {
            let Some(leaf) = primitive_leaf(array) else {
                return Ok(None);
            };
            Some(leaf)
        }
        Some(_) => return Ok(None),
        None => None,
    };
    if array.dtype().as_nonnullable() != dtype.as_nonnullable()
        || (!dtype.is_nullable()
            && (array.dtype().is_nullable() || indices.is_some_and(|i| i.dtype().is_nullable())))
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
            owners.values.push(Chunk {
                start,
                values: NativeNumericOwner::new(
                    leaf.as_opt::<Primitive>()
                        .expect("admitted primitive")
                        .into_owned(),
                    &mut execution,
                )?,
            });
        }
        start += source.len();
    }
    macro_rules! copy {
        ($type:ty, $validate:expr) => {
            copy::<$type>(dtype, &owners.values, selection, context, $validate)
        };
    }
    let output = match ptype {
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
        chunks,
    );
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.numeric_output_copy_batches += 1;
        counts.numeric_output_copy_rows += selection.len() as u64;
        counts.numeric_gather_direct_batches += 1;
        counts.numeric_gather_direct_rows += selection.len() as u64;
    });
    context.check_cancelled()?;
    Ok(Some(output))
}

fn copy<T: NativePType + HostBufferElement + Copy>(
    dtype: &DType,
    sources: &[Chunk],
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
            let index = sources.partition_point(|source| source.start <= position) - 1;
            let source = &sources[index];
            let local = position - source.start;
            if !source.values.validity().value(local) {
                return Ok(None);
            }
            let value = source.values.primitive().as_slice::<T>()[local];
            validate(value)?;
            Ok(Some(value))
        },
    )
}
