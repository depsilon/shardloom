//! Bit-preserving native selection before a numeric observation boundary.

use super::{
    ArrayRef, CopyPolicy, DType, HostAllocatorRef, NativeExecutionContext, Result, Rows, check,
    failed, vortex_error,
};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::LiveMemoryPool};
use vortex::{
    array::{
        ExecutionCtx, IntoArray as _, VortexSessionExecute as _,
        arrays::{
            Bool, BoolArray, Chunked, Constant, Decimal, Dict, Filter, Masked, Primitive,
            PrimitiveArray, Slice, WidenArray,
            bool::BoolArrayExt,
            chunked::ChunkedArrayExt as _,
            decimal::{StoredDecimal, StoredDecimalArray},
            dict::DictArraySlotsExt as _,
            filter::FilterArraySlotsExt as _,
            masked::{MaskedArrayExt as _, MaskedArraySlotsExt as _},
            slice::SliceArraySlotsExt as _,
        },
        dtype::{DecimalDType, DecimalType, PType, i256},
        matcher::Matcher,
        optimizer::ArrayOptimizer as _,
        scalar::{DecimalValue, Scalar, ScalarValue},
        validity::Validity,
    },
    buffer::{Alignment, BitBuffer, Buffer, ByteBuffer},
    encodings::decimal_byte_parts::{DecimalByteParts, DecimalBytePartsArraySlotsExt as _},
};

/// Rebuild only a complete, mask-free integer leaf paid for by this grant.
/// A record receiver adds its own schema credit to the immutable buffer.
/// A join probe or a table projection has no separate record to admit here.
pub(in crate::local_primitives) fn whole_integer(
    source: &ArrayRef,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    receiver: Option<&HostAllocatorRef>,
) -> Option<(ArrayRef, u64)> {
    use vortex::array::arrays::primitive::PrimitiveArrayExt;
    if source.dtype() == dtype
        && let DType::Primitive(ptype, _) = dtype
        && ptype.is_int()
        && let Some(leaf) = source.as_opt::<Primitive>()
        && let validity @ (Validity::NonNullable | Validity::AllValid) =
            PrimitiveArrayExt::validity(&leaf)
        && let Some(buffer) = leaf.buffer_handle().as_host_opt()
        && source.len().checked_mul(ptype.byte_width()) == Some(buffer.len())
        && let Some(capacity) = crate::owned_buffers::whole_allocation(buffer, context.memory())
    {
        let buffer = match receiver {
            Some(allocator) => {
                crate::owned_buffers::retain_allocator_credit(buffer.clone(), allocator)?
            }
            None => buffer.clone(),
        };
        return Some((
            PrimitiveArray::from_byte_buffer(buffer, *ptype, validity).into_array(),
            capacity,
        ));
    }
    None
}

pub(super) fn copy(
    source: &ArrayRef,
    rows: super::Rows<'_>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    allocator: &HostAllocatorRef,
) -> Result<ArrayRef> {
    let (bytes, stride) = match dtype {
        DType::Primitive(PType::F16, _) => (
            source
                .as_::<Primitive>()
                .to_buffer::<vortex::array::dtype::half::f16>()
                .into_byte_buffer(),
            2,
        ),
        DType::Primitive(PType::F32, _) => (
            source
                .as_::<Primitive>()
                .to_buffer::<f32>()
                .into_byte_buffer(),
            4,
        ),
        DType::Primitive(PType::F64, _) => (
            source
                .as_::<Primitive>()
                .to_buffer::<f64>()
                .into_byte_buffer(),
            8,
        ),
        _ => {
            return Err(failed("private storage copy requires floating measures"));
        }
    };
    let (data, validity) = copy_buffers(source, &bytes, stride, rows, dtype, context, allocator)?;
    Ok(match dtype {
        DType::Primitive(PType::F16, _) => PrimitiveArray::new(
            Buffer::<vortex::array::dtype::half::f16>::from_byte_buffer(data),
            validity,
        )
        .into_array(),
        DType::Primitive(PType::F32, _) => {
            PrimitiveArray::new(Buffer::<f32>::from_byte_buffer(data), validity).into_array()
        }
        DType::Primitive(PType::F64, _) => {
            PrimitiveArray::new(Buffer::<f64>::from_byte_buffer(data), validity).into_array()
        }
        _ => return Err(failed("private measure dtype changed during copying")),
    })
}

/// Chunked take uses the provider's precision-sized `DecimalBuilder`, which may
/// narrow an unobserved malformed value and panic. Decimal scalar construction
/// also validates precision. Resolve existing native selection wrappers and read
/// the typed buffer instead. Public copies validate selected values with the
/// fallible scalar constructor before constructing credited storage; private
/// movement preserves storage without evaluating an unobserved measure.
pub(super) fn decimal<const RETAIN: bool>(
    source: Option<&ArrayRef>,
    rows: Rows<'_>,
    dtype: &DType,
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
    allocator: &HostAllocatorRef,
) -> Result<ArrayRef> {
    let DType::Decimal(decimal, _) = dtype else {
        return Err(failed("private decimal copy changed dtype"));
    };
    if policy == CopyPolicy::ValidateValues
        && !crate::native_payload_schema::admitted_decimal(*decimal)
    {
        return Err(failed(
            "decimal payload exceeds admitted precision or scale",
        ));
    }
    let mut execution = context.native_session().create_execution_ctx();
    // Vortex pushes nonnullable takes into each byte part without using
    // DecimalBuilder. Assemble that selection once, preserving the storage
    // width and leaving value validation in the original visitation order.
    let selected;
    let (source, rows) = if let Some(array) = source
        && array.is::<DecimalByteParts>()
        && rows.len() != 0
        && rows.all_present()
        && !matches!(rows, Rows::Native(owner) if owner.primitive().dtype().is_nullable())
    {
        context.check_cancelled()?;
        let parts = if rows.indexed_identity(array.len()) {
            array.clone()
        } else {
            rows.select(array, context, allocator)?
                .optimize_ctx(&execution)
                .map_err(vortex_error)?
        };
        selected = DecimalStorage::resolve(parts, &mut execution, context.memory())?;
        if selected.dtype() != array.dtype() || selected.len() != rows.len() {
            return Err(failed("decimal selection changed dtype or row count"));
        }
        (Some(&selected), Rows::All(rows.len()))
    } else {
        (source, rows)
    };
    if !RETAIN
        && policy == CopyPolicy::ValidateValues
        && let Some(column) = source
    {
        if super::validation::prove_decimal(column, rows, dtype, context)? {
            return super::validated_leaf(dtype, allocator);
        }
        if let Rows::All(len) = rows
            && len == column.len()
            && column.dtype() == dtype
            && (column.is::<Chunked>() || column.is::<Slice>())
        {
            let mut work = DecimalWork {
                memory: context.memory(),
                cancellation: context.cancellation(),
                execution: &mut execution,
            };
            decimal_ranges(column, &mut work, |source, range, work| {
                if super::validation::prove_decimal(source, Rows::All(range.len()), dtype, context)?
                {
                    return Ok(());
                }
                decimal_span(source, range, work, |value| {
                    check_decimal(value, dtype, *decimal)
                })
            })?;
            return super::validated_leaf(dtype, allocator);
        }
    }
    decimal_with::<RETAIN>(
        source,
        rows,
        dtype,
        policy,
        &mut DecimalWork {
            memory: context.memory(),
            cancellation: context.cancellation(),
            execution: &mut execution,
        },
        allocator,
    )
}

/// Key owners retain raw decimal storage until a comparison or reduction observes
/// a value. The generic canonical builder can narrow before that boundary.
pub(in crate::local_primitives) fn decimal_key(
    source: &ArrayRef,
    execution: &mut ExecutionCtx,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<crate::native_provider_memory::decimal::Leaf> {
    cancellation.check()?;
    let array = DecimalStorage::resolve(source.clone(), execution, memory)?;
    if array.dtype() != source.dtype() || array.len() != source.len() {
        return Err(failed(
            "decimal storage execution changed dtype or row count",
        ));
    }
    if let Some(decimal) = crate::native_provider_memory::decimal::Leaf::bind(&array) {
        return Ok(decimal);
    }
    let allocator = crate::owned_buffers::with_credit(
        execution.host_allocator(),
        crate::native_payload_schema::reserve_metadata(source.dtype(), (memory, cancellation))?,
    );
    let array = if let Some(values) = super::decimal::try_copy(
        &array,
        Rows::All(array.len()),
        array.dtype(),
        CopyPolicy::PreserveUnobserved,
        (memory, cancellation).into(),
        &allocator,
    )? {
        values
    } else {
        decimal_with::<true>(
            Some(&array),
            Rows::All(array.len()),
            array.dtype(),
            CopyPolicy::PreserveUnobserved,
            &mut DecimalWork {
                memory,
                cancellation,
                execution,
            },
            &allocator,
        )?
    };
    crate::native_provider_memory::decimal::Leaf::bind(&array)
        .ok_or_else(|| failed("decimal copy did not produce native storage"))
}

#[path = "native_payload_decimal_selection.rs"]
mod selection;

struct DecimalWork<'a> {
    memory: &'a LiveMemoryPool,
    cancellation: &'a CancellationToken,
    execution: &'a mut ExecutionCtx,
}

/// Visit one visible leaf interval at a time. Stop at dictionaries and masks:
/// their child ordinals need not cover the whole interval. Neither key creation
/// nor validation may materialize a hidden neighbour through a narrowing builder.
fn decimal_ranges(
    column: &ArrayRef,
    work: &mut DecimalWork<'_>,
    mut visit: impl FnMut(&ArrayRef, std::ops::Range<usize>, &mut DecimalWork<'_>) -> Result<()>,
) -> Result<()> {
    let dtype = column.dtype();
    // A narrow coefficient occupies at most one i64. Keep most of the
    // remaining grant for the enclosing record and the provider's scratch.
    // Actual allocations still pass through the session's host allocator.
    let memory = work.memory.snapshot();
    let available = memory.limit_bytes.saturating_sub(memory.reserved_bytes);
    let window = (available / 16 / size_of::<i64>() as u64).clamp(1, 8192) as usize;
    let mut next = 0;
    while next < column.len() {
        let region = selection::Region::locate(column, next, work)?;
        let (mut start, count) = region.span(next);
        let count = count.min(window);
        // With lower limbs the provider needs a separate wide assembly.
        // Keep its single-value credit bound under wrapped selections.
        let narrow = region.narrow();
        let mut source = region.source;
        if narrow {
            let parts = if start == 0 && count == source.len() {
                source
            } else {
                slice_parts(&source, start..start + count)?
            };
            source = DecimalStorage::resolve(parts, work.execution, work.memory)?;
            if source.len() != count || source.dtype() != dtype {
                return Err(failed("decimal selection changed dtype or row count"));
            }
            start = 0;
        }
        visit(&source, start..start + count, work)?;
        next += count;
    }
    Ok(())
}

// A host decimal leaf and its resident validity can be bound once per span.
// Keep deferred and non-host validity on the checked value path.
fn decimal_span(
    source: &ArrayRef,
    range: std::ops::Range<usize>,
    work: &mut DecimalWork<'_>,
    mut visit: impl FnMut(Option<DecimalValue>) -> Result<()>,
) -> Result<()> {
    if selection::dictionary(source, range.clone(), work, &mut visit)? {
        return Ok(());
    }
    if let Some(filter) = source.as_opt::<Filter>() {
        let mut position = super::decimal::filter_positions(
            filter.filter_mask(),
            filter.child().len(),
            source.len(),
        )?;
        for row in range {
            visit(decimal_value(filter.child(), position(row)?, work)?)?;
        }
        return Ok(());
    }
    visit_leaf(source, range, work, visit)
}

fn visit_leaf(
    source: &ArrayRef,
    range: std::ops::Range<usize>,
    work: &mut DecimalWork<'_>,
    mut visit: impl FnMut(Option<DecimalValue>) -> Result<()>,
) -> Result<()> {
    if let Some(array) = crate::native_provider_memory::decimal::Leaf::bind(source)
        && let Some(bytes) = array.buffer_handle().as_host_opt()
        && source.len().checked_mul(array.values_type().byte_width()) == Some(bytes.len())
        && let Ok(validity) = array.validity()
        && super::resident_validity(&validity)
        && !matches!(&validity, Validity::Array(mask)
            if mask.len() != source.len() || mask.dtype().is_nullable())
    {
        let mask = match &validity {
            Validity::Array(mask) => Some(mask.as_::<Bool>()),
            _ => None,
        };
        let bits = mask.as_ref().map(BoolArrayExt::bit_buffer_view);
        let present = !matches!(validity, Validity::AllInvalid);
        vortex::array::match_each_decimal_value_type!(array.values_type(), |D| {
            let buffer = array.buffer::<D>();
            for row in range {
                if row.is_multiple_of(super::CHECK_INTERVAL) {
                    work.cancellation.check()?;
                }
                visit(
                    (present && bits.as_ref().is_none_or(|bits| bits.value(row)))
                        .then(|| DecimalValue::from(buffer[row])),
                )?;
            }
        });
    } else {
        for row in range {
            visit(decimal_value(source, row, work)?)?;
        }
    }
    Ok(())
}

pub(super) fn check_decimal(
    value: Option<DecimalValue>,
    dtype: &DType,
    decimal: DecimalDType,
) -> Result<()> {
    // Preserve Vortex's precise diagnostic for invalid precision or nullability.
    let fits = match value {
        Some(coefficient) => {
            #[cfg(all(test, debug_assertions))]
            super::super::native_relational_observation::record(|counts| {
                counts.decimal_precision_checks += 1;
            });
            coefficient.fits_in_precision(decimal)
        }
        None => dtype.is_nullable(),
    };
    if !fits {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.decimal_diagnostic_scalars += 1;
        });
        Scalar::try_new(dtype.clone(), value.map(ScalarValue::Decimal)).map_err(vortex_error)?;
    }
    Ok(())
}

fn decimal_with<const RETAIN: bool>(
    source: Option<&ArrayRef>,
    rows: Rows<'_>,
    dtype: &DType,
    policy: CopyPolicy,
    work: &mut DecimalWork<'_>,
    allocator: &HostAllocatorRef,
) -> Result<ArrayRef> {
    let DType::Decimal(decimal, _) = dtype else {
        return Err(failed("private decimal copy changed dtype"));
    };
    let length = if RETAIN { rows.len() } else { 0 };
    let mut values = super::ReservedVec::new(work.memory)?;
    values.reserve(length)?;
    let mut valid = super::OutputValidity::new::<RETAIN>(dtype, rows.len(), work.memory)?;
    let mut wide = false;
    let mut push = |value: Option<DecimalValue>| {
        if policy == CopyPolicy::ValidateValues {
            check_decimal(value, dtype, *decimal)?;
        }
        valid.push(value.is_some());
        if RETAIN {
            let value = value.unwrap_or(DecimalValue::I128(0));
            wide |= value.cast::<i128>().is_none();
            values.values.push(value);
        }
        Ok(())
    };
    if let (Some(column), Rows::All(len)) = (source, rows)
        && column.len() == len
    {
        decimal_ranges(column, work, |source, range, work| {
            decimal_span(source, range, work, &mut push)
        })?;
    } else if let Some(column) = source
        && column.dtype() == dtype
        && (column.is::<Chunked>() || column.is::<Slice>())
    {
        selection::positions(column, rows, work, &mut push)?;
    } else {
        for (row, original) in rows.iter().enumerate() {
            if row.is_multiple_of(super::CHECK_INTERVAL) {
                work.cancellation.check()?;
            }
            let value = if let Some(original) = original {
                let source = source.ok_or_else(|| failed("private decimal source is absent"))?;
                decimal_value(source, original, work)?
            } else if dtype.is_nullable() {
                None
            } else {
                Some(DecimalValue::I128(0))
            };
            push(value)?;
        }
    }
    let validity = valid.finish(allocator)?;
    let stride = if wide { 32 } else { 16 };
    let bytes = length
        .checked_mul(stride)
        .ok_or_else(|| failed("private decimal byte length overflow"))?;
    let mut data = allocator
        .allocate(bytes, Alignment::new(stride))
        .map_err(vortex_error)?;
    for (row, value) in values.values.iter().enumerate() {
        if row.is_multiple_of(1024) {
            work.cancellation.check()?;
        }
        let output = &mut data.as_mut_slice()[row * stride..(row + 1) * stride];
        if wide {
            // Pinned Vortex i256 transparently wraps Arrow's repr(C) low/high
            // fields. Each limb is copied in host order, including on big endian.
            let (low, high) = value.as_i256().to_parts();
            output[..16].copy_from_slice(&low.to_ne_bytes());
            output[16..].copy_from_slice(&high.to_ne_bytes());
        } else {
            output.copy_from_slice(
                &value
                    .cast::<i128>()
                    .ok_or_else(|| failed("private decimal width changed during copying"))?
                    .to_ne_bytes(),
            );
        }
    }
    let output = if wide {
        crate::native_provider_memory::decimal::from_buffer(
            Buffer::<i256>::from_byte_buffer(data.freeze()),
            *decimal,
            validity,
        )
    } else {
        crate::native_provider_memory::decimal::from_buffer(
            Buffer::<i128>::from_byte_buffer(data.freeze()),
            *decimal,
            validity,
        )
    };
    output
        .and_then(|array| crate::owned_buffers::retain_empty_array_credit(array, allocator))
        .map_err(vortex_error)
}

// A generic slice is a deferred wrapper. When peeling wrappers here, reduce
// the byte-parts slice directly so the next step cannot revisit the same row.
fn slice_parts(source: &ArrayRef, range: std::ops::Range<usize>) -> Result<ArrayRef> {
    let parts = source
        .as_opt::<DecimalByteParts>()
        .ok_or_else(|| failed("decimal range lost byte parts"))?;
    super::resident_slice(parts, range)?
        .ok_or_else(|| failed("decimal range could not slice byte parts"))
}

struct DecimalStorage;

impl DecimalStorage {
    fn resolve(
        source: ArrayRef,
        execution: &mut ExecutionCtx,
        memory: &LiveMemoryPool,
    ) -> Result<ArrayRef> {
        // execute_until constructs an optimizer even for a terminal array.
        // Raw owners and existing selection wrappers are ready to visit.
        if Self::try_match(&source).is_some() {
            return Ok(source);
        }
        // A single integer part can keep its stored width. Lower limbs
        // assemble outside the session allocator at the canonical width,
        // even when a single lower limb belongs to a 256-bit decimal.
        let parts = source.as_opt::<DecimalByteParts>();
        let layout = if let Some(parts) = parts
            && !parts.lower_parts().is_empty()
        {
            let DType::Decimal(dtype, _) = source.dtype() else {
                return Err(failed("decimal parts changed dtype"));
            };
            Some(match dtype.canonical_values_type() {
                DecimalType::I128 => std::alloc::Layout::new::<i128>(),
                DecimalType::I256 => std::alloc::Layout::new::<i256>(),
                _ => return Err(failed("decimal parts exceed canonical width")),
            })
        } else {
            None
        };
        let credit = if let Some(layout) = layout
            && !source.is_empty()
        {
            let bytes = source
                .len()
                .checked_mul(layout.size())
                .and_then(|n| n.checked_add(layout.align()))
                .and_then(|n| u64::try_from(n).ok())
                .ok_or_else(|| failed("decimal assembly size overflow"))?;
            Some(memory.reserve(bytes)?)
        } else {
            None
        };
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.decimal_provider_calls += 1;
            counts.decimal_provider_rows += source.len() as u64;
        });
        if let Some(parts) = parts
            && parts.lower_parts().is_empty()
        {
            let DType::Decimal(dtype, _) = source.dtype() else {
                return Err(failed("decimal parts changed dtype"));
            };
            let msp = parts
                .msp()
                .optimize_ctx(&*execution)
                .map_err(vortex_error)?;
            let msp = WidenArray::to_stored_integer(&msp)
                .execute::<PrimitiveArray>(execution)
                .map_err(vortex_error)?;
            return StoredDecimalArray::from_storage(
                msp.buffer_handle().clone(),
                DecimalType::try_from(msp.ptype()).map_err(vortex_error)?,
                *dtype,
                msp.validity().map_err(vortex_error)?,
            )
            .map_err(vortex_error);
        }
        let values = source
            .execute_until::<Self>(execution)
            .map_err(vortex_error)?;
        let Some(credit) = credit else {
            return Ok(values);
        };
        let leaf = crate::native_provider_memory::decimal::Leaf::bind(&values)
            .ok_or_else(|| failed("decimal assembly did not produce native storage"))?;
        let DType::Decimal(dtype, _) = values.dtype() else {
            return Err(failed("decimal assembly changed dtype"));
        };
        let buffer = leaf
            .buffer_handle()
            .as_host_opt()
            .ok_or_else(|| failed("decimal assembly requires host storage"))?;
        let buffer = crate::owned_buffers::retain_credit(buffer.clone(), credit);
        StoredDecimalArray::from_storage(
            vortex::array::buffer::BufferHandle::new_host(buffer),
            leaf.values_type(),
            *dtype,
            values.validity().map_err(vortex_error)?,
        )
        .map_err(vortex_error)
    }
}

impl Matcher for DecimalStorage {
    type Match<'a> = ();
    fn try_match(array: &ArrayRef) -> Option<()> {
        (array.is::<Decimal>()
            || array.is::<StoredDecimal>()
            || array.as_opt::<Chunked>().is_some()
            || array.as_opt::<Dict>().is_some()
            || array.is::<Filter>()
            || array.as_opt::<Masked>().is_some()
            || array.as_opt::<Slice>().is_some()
            || array.as_opt::<Constant>().is_some())
        .then_some(())
    }
}

fn decimal_value(
    source: &ArrayRef,
    mut row: usize,
    work: &mut DecimalWork<'_>,
) -> Result<Option<DecimalValue>> {
    let mut source = source.clone();
    let execution = &mut *work.execution;
    loop {
        work.cancellation.check()?;
        if row >= source.len() {
            return Err(failed("private decimal index exceeds its native owner"));
        }
        // With one signed part the coefficient is already complete. Probe
        // just that integer, preserving the physical width until after the
        // probe. Precision checks still belong to the caller's copy policy.
        if let Some(parts) = source.as_opt::<DecimalByteParts>()
            && parts.lower_parts().is_empty()
            && parts.msp().len() == source.len()
            && matches!(parts.msp().dtype(), DType::Primitive(p, _) if p.is_signed_int())
            && !parts.msp().dtype().is_nullable()
            && !source.dtype().is_nullable()
            && parts.msp().is_host()
        {
            let scalar = parts
                .msp()
                .execute_scalar(row, execution)
                .map_err(vortex_error)?;
            if scalar.dtype() != parts.msp().dtype() || scalar.is_null() {
                return Err(failed("decimal coefficient changed storage type"));
            }
            return scalar
                .as_primitive()
                .as_::<i64>()
                .map(|value| Some(DecimalValue::I64(value)))
                .ok_or_else(|| failed("invalid signed decimal coefficient"));
        }
        // Masked or segmented coordinates can reach a byte-parts leaf only
        // after resolving their wrappers. Slice its parts before assembly;
        // an unobserved sibling must not be narrowed or validated.
        if source.is::<DecimalByteParts>() && source.len() > 1 {
            source = slice_parts(&source, row..row + 1)?;
            row = 0;
        }
        source = DecimalStorage::resolve(source, execution, work.memory)?;
        if let Some(array) = crate::native_provider_memory::decimal::Leaf::bind(&source) {
            if !array
                .validity()
                .map_err(vortex_error)?
                .execute_is_valid(row, execution)
                .map_err(vortex_error)?
            {
                return Ok(None);
            }
            return array.coefficient_at(row).map(Some).map_err(vortex_error);
        }
        if let Some(array) = source.as_opt::<Chunked>() {
            let (chunk, offset) = array.find_chunk_idx(row).map_err(vortex_error)?;
            row = offset;
            source = array.chunk(chunk).clone();
        } else if let Some(array) = source.as_opt::<Dict>() {
            let index = array
                .codes()
                .execute_scalar(row, execution)
                .map_err(vortex_error)?;
            if index.is_null() {
                return Ok(None);
            }
            row = crate::local_primitives::native_payload::scalar_position(&index)
                .ok_or_else(|| failed("private decimal dictionary index is invalid"))?;
            source = array.values().clone();
        } else if let Some(filter) = source.as_opt::<Filter>() {
            // A filter changes coordinates, not the physical decimal width.
            // Executing it may narrow every coefficient before the mask applies.
            row = super::decimal::filter_positions(
                filter.filter_mask(),
                filter.child().len(),
                source.len(),
            )?(row)?;
            source = filter.child().clone();
        } else if let Some(array) = source.as_opt::<Masked>() {
            if !array
                .masked_validity()
                .execute_is_valid(row, execution)
                .map_err(vortex_error)?
            {
                return Ok(None);
            }
            source = array.child().clone();
        } else if let Some(array) = source.as_opt::<Slice>() {
            row = row
                .checked_add(array.slice_range().start)
                .ok_or_else(|| failed("private decimal slice offset overflow"))?;
            source = array.child().clone();
        } else if let Some(array) = source.as_opt::<Constant>() {
            return match array.scalar().value() {
                Some(ScalarValue::Decimal(value)) => Ok(Some(*value)),
                None => Ok(None),
                _ => Err(failed("private decimal constant changed scalar type")),
            };
        } else {
            return Err(failed(
                "private decimal execution did not produce native decimal storage",
            ));
        }
    }
}

fn copy_buffers(
    source: &ArrayRef,
    bytes: &ByteBuffer,
    stride: usize,
    rows: super::Rows<'_>,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    allocator: &HostAllocatorRef,
) -> Result<(ByteBuffer, Validity)> {
    let length = rows
        .len()
        .checked_mul(stride)
        .ok_or_else(|| failed("private measure byte length overflow"))?;
    if source.len() != rows.len() || bytes.len() != length {
        return Err(failed("private measure selection changed its row count"));
    }
    let mut execution = context.native_session().create_execution_ctx();
    let valid = source
        .validity()
        .map_err(vortex_error)?
        .execute_mask(rows.len(), &mut execution)
        .map_err(vortex_error)?;
    let mut data = allocator
        .allocate(length, Alignment::new(stride))
        .map_err(vortex_error)?;
    data.as_mut_slice().fill(0);
    let mut validity = dtype
        .is_nullable()
        .then(|| {
            allocator
                .allocate(rows.len().div_ceil(8), Alignment::new(1))
                .map_err(vortex_error)
        })
        .transpose()?;
    if let Some(bits) = &mut validity {
        bits.as_mut_slice().fill(0);
    }
    for (row, original) in rows.iter().enumerate() {
        check(row, context)?;
        let present = original.is_some() && valid.value(row);
        if present {
            let range = row * stride..(row + 1) * stride;
            data.as_mut_slice()[range.clone()].copy_from_slice(&bytes[range]);
        }
        let output_valid = present || (original.is_none() && !dtype.is_nullable());
        if output_valid {
            if let Some(bits) = &mut validity {
                bits.as_mut_slice()[row / 8] |= 1 << (row % 8);
            }
        } else if !dtype.is_nullable() {
            return Err(failed("null in a nonnullable private measure"));
        }
    }
    let validity = validity.map_or(Validity::NonNullable, |bits| {
        Validity::Array(
            BoolArray::new(
                BitBuffer::new(bits.freeze(), rows.len()),
                Validity::NonNullable,
            )
            .into_array(),
        )
    });
    Ok((data.freeze(), validity))
}
