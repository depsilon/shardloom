//! Emit list offsets, UTF8 offsets and token bytes under one native owner.
//! Both visits borrow the same prepared, selection-aware input. Only the
//! output needs space proportional to the number of tokens.

use super::{KeyColumn, NativeExecutionContext, Result, vortex_error};
use crate::local_primitives::{
    native_relational_batch::failed,
    result_batch::{self, BooleanOutput, add},
};
use vortex::{
    array::{
        ArrayRef, IntoArray, VortexSessionExecute as _,
        arrays::{ListArray, PrimitiveArray, VarBinArray},
        dtype::{DType, Nullability, PType},
        memory::HostMemorySessionExt as _,
        validity::Validity,
    },
    buffer::{Alignment, Buffer},
};

fn run_tokens(
    value: &[u8],
    context: &NativeExecutionContext<'_>,
    mut emit: impl FnMut(&[u8]) -> Result<()>,
) -> Result<()> {
    let mut start = 0;
    for (index, byte) in value.iter().enumerate() {
        if index != 0 && index.is_multiple_of(16384) {
            context.check_cancelled()?;
        }
        if !byte.is_ascii_alphanumeric() {
            if index > start {
                emit(&value[start..index])?;
            }
            start = index + 1;
        }
    }
    if start < value.len() {
        emit(&value[start..])?;
    }
    Ok(())
}

fn text<'a>(
    input: &'a KeyColumn,
    row: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<&'a [u8]>> {
    if row.is_multiple_of(1024) {
        context.check_cancelled()?;
    }
    match input {
        KeyColumn::Null(rows) if row < *rows => Ok(None),
        KeyColumn::Variable(values) => Ok(values.utf8_at(row)?.map(str::as_bytes)),
        _ => Err(failed("alnum_tokens requires a prepared UTF8 column")),
    }
}

pub(super) fn build(
    input: &KeyColumn,
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    context.check_cancelled()?;
    let credit = crate::native_payload_schema::reserve_metadata(dtype, context)?;
    let allocator =
        crate::owned_buffers::with_credit(context.native_session().host_allocator(), credit);
    let mut valid = dtype
        .is_nullable()
        .then(|| BooleanOutput::new(false, rows, Some(false), &allocator))
        .transpose()?;
    let mut count = 0;
    let mut bytes = 0;
    let offsets = result_batch::build_numeric_column(
        &DType::Primitive(PType::U64, Nullability::NonNullable),
        add(rows, 1)?,
        &allocator,
        |position| {
            if let Some(row) = position.checked_sub(1) {
                if let Some(value) = text(input, row, context)? {
                    if let Some(mask) = &mut valid {
                        mask.set(row, Some(true))?;
                    }
                    run_tokens(value, context, |token| {
                        count = add(count, 1)?;
                        bytes = add(bytes, token.len())?;
                        Ok(())
                    })?;
                } else if valid.is_none() {
                    return Err(failed("null text in nonnullable alnum_tokens output"));
                }
            }
            Ok(Some(u64::try_from(count).map_err(vortex_error)?))
        },
    )?;
    let validity = match valid {
        None => Validity::NonNullable,
        Some(mask) => Validity::Array(mask.finish(&allocator)?),
    };
    let size = add(count, 1)?
        .checked_mul(size_of::<u64>())
        .ok_or_else(|| failed("token offsets exceed addressable storage"))?;
    let mut ends = allocator
        .allocate(size, Alignment::new(align_of::<u64>()))
        .map_err(vortex_error)?;
    let mut payload = allocator
        .allocate(bytes, Alignment::new(1))
        .map_err(vortex_error)?;
    let positions = ends.as_mut_slice_typed::<u64>().map_err(vortex_error)?;
    positions[0] = 0;
    let mut index = 0;
    let mut offset = 0;
    for row in 0..rows {
        if let Some(value) = text(input, row, context)? {
            run_tokens(value, context, |token| {
                let end = add(offset, token.len())?;
                index = add(index, 1)?;
                payload
                    .as_mut_slice()
                    .get_mut(offset..end)
                    .ok_or_else(changed)?
                    .copy_from_slice(token);
                *positions.get_mut(index).ok_or_else(changed)? =
                    u64::try_from(end).map_err(vortex_error)?;
                offset = end;
                Ok(())
            })?;
        }
    }
    if index != count || offset != bytes {
        return Err(changed());
    }
    context.check_cancelled()?;
    let mut execution = context.native_session().create_execution_ctx();
    let ends = PrimitiveArray::new(
        Buffer::<u64>::from_byte_buffer(ends.freeze()),
        Validity::NonNullable,
    )
    .into_array();
    let tokens = VarBinArray::try_new(
        ends,
        payload.freeze(),
        DType::Utf8(Nullability::NonNullable),
        Validity::NonNullable,
        &mut execution,
    )
    .map_err(vortex_error)?
    .into_array();
    ListArray::try_new(tokens, offsets, validity, &mut execution)
        .map(IntoArray::into_array)
        .map_err(vortex_error)
}

fn changed() -> shardloom_core::ShardLoomError {
    failed("token count or byte length changed during output")
}
