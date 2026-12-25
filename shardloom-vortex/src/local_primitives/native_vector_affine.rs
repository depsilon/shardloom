//! Explicit per-vector affine encoding over selected dense native spans.
//! The existing quantized extension owns the wire format. Arithmetic receives
//! reconstructed Float64 lists only when requested by the caller.

use super::{
    ArrayRef, DType, NativeExecutionContext, Nullability, ReservedVec, Result, StructArray,
    Validity, allocator, check, coordinate_bytes, failed, input, native_vector, output,
    parent_validity, result_batch, vortex_error,
};
use crate::local_primitives::NativeNumericOwner;
use vortex::array::{
    IntoArray, VortexSessionExecute as _,
    arrays::{ExtensionArray, struct_::StructArrayExt as _},
    dtype::PType,
};

#[derive(Clone, Copy)]
struct Parameters {
    scale: f32,
    zero: i8,
}

impl Parameters {
    const ZERO: Self = Self {
        scale: 1.0,
        zero: 0,
    };

    // Rounding to the *stored* scale is part of the format. Reject range
    // loss instead of turning a nonzero vector into a zero norm.
    #[allow(clippy::cast_possible_truncation)]
    fn measure(values: &NativeNumericOwner, context: &NativeExecutionContext<'_>) -> Result<Self> {
        let (mut low, mut high) = (0.0_f64, 0.0_f64);
        values.visit_numeric(|index, value, _| {
            check(index, context)?;
            let value = value
                .filter(|v| v.is_finite())
                .ok_or_else(|| failed("affine encoding requires finite components"))?;
            low = low.min(value);
            high = high.max(value);
            Ok(())
        })?;
        if low == 0.0 && high == 0.0 {
            return Ok(Self::ZERO);
        }
        let scale = ((high - low) / 255.0) as f32;
        if !scale.is_finite() || scale <= 0.0 {
            return Err(failed("affine scale is outside the positive Float32 range"));
        }
        Ok(Self {
            scale,
            zero: rounded(-128.0 - low / f64::from(scale)),
        })
    }
}

#[allow(clippy::cast_possible_truncation)] // Finite nearest-even value is clamped to Int8 first.
fn rounded(value: f64) -> i8 {
    value.round_ties_even().clamp(-128.0, 127.0) as i8
}

pub(super) fn encode(
    input: &ArrayRef,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let DType::Extension(extension) = dtype else {
        return Err(failed("affine output requires quantized vector metadata"));
    };
    let fields = extension.storage_dtype().as_struct_fields();
    let count = input.len();
    let allocator = allocator(dtype, context)?;
    let mut list = input::List::new(input, context)?;
    let codes_dtype = DType::List(
        DType::Primitive(PType::I8, Nullability::NonNullable).into(),
        Nullability::NonNullable,
    );
    let mut codes = output::Builder::new(&codes_dtype, count, context)?;
    let mut present = result_batch::BooleanOutput::new(false, count, Some(false), &allocator)?;
    let mut params = ReservedVec::with_capacity(context.memory(), count)?;
    for row in 0..count {
        check(row, context)?;
        let span = list
            .at(row)?
            .map(|(from, width)| list.prepare(from, width, context))
            .transpose()?;
        if let Some(span) = span.filter(|span| !span.has_null) {
            let values = &span.owner;
            let param = Parameters::measure(values, context)?;
            codes.row(true, values.len(), context, |index| {
                let value = values
                    .numeric_value(index)?
                    .ok_or_else(|| failed("affine component changed validity"))?;
                let code = rounded(value / f64::from(param.scale) + f64::from(param.zero));
                Ok(u64::from(code.to_ne_bytes()[0]))
            })?;
            params.values.push(param);
            present.set(row, Some(true))?;
        } else {
            // The required child of a masked parent is an empty list.
            codes.row(true, 0, context, |_| unreachable!())?;
            params.values.push(Parameters::ZERO);
        }
    }
    drop(list);
    let scales = result_batch::build_numeric_column(
        &DType::Primitive(PType::F32, Nullability::NonNullable),
        count,
        &allocator,
        |row| {
            check(row, context)?;
            Ok(Some(params.values[row].scale))
        },
    )?;
    let zero = result_batch::build_numeric_column(
        &DType::Primitive(PType::I8, Nullability::NonNullable),
        count,
        &allocator,
        |row| {
            check(row, context)?;
            Ok(Some(params.values[row].zero))
        },
    )?;
    drop(params);
    let storage = StructArray::try_new(
        fields.names().clone(),
        [codes.finish(context)?, scales, zero],
        count,
        Validity::Array(present.finish(&allocator)?),
    )
    .map_err(vortex_error)?
    .into_array();
    ExtensionArray::try_new(extension.clone(), storage)
        .map(IntoArray::into_array)
        .map_err(vortex_error)
}

pub(super) fn decode(
    input: &ArrayRef,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let metadata = native_vector::metadata(input.dtype())
        .ok_or_else(|| failed("affine input requires quantized vector metadata"))?;
    let _credit = context.memory().reserve(coordinate_bytes(input.len())?)?;
    let mut execution = context.native_session().create_execution_ctx();
    let storage = input::storage(input, context)?
        .execute::<StructArray>(&mut execution)
        .map_err(vortex_error)?;
    let valid = parent_validity(input, context)?;
    let mut codes = input::List::new(storage.unmasked_field(0), context)?;
    let mut result = output::Builder::new(dtype, input.len(), context)?;
    for row in 0..input.len() {
        check(row, context)?;
        if !valid.value(row) {
            result.row(false, 0, context, |_| unreachable!())?;
            continue;
        }
        let (from, len) = codes
            .at(row)?
            .ok_or_else(|| failed("present affine vector requires codes"))?;
        metadata
            .validate_size(u64::try_from(len).map_err(vortex_error)?)
            .map_err(vortex_error)?;
        let scale = storage
            .unmasked_field(1)
            .execute_scalar(row, &mut execution)
            .map_err(vortex_error)?
            .as_primitive()
            .as_::<f32>()
            .map(f64::from);
        native_vector::Metadata::validate_scale(scale).map_err(vortex_error)?;
        let scale = scale.ok_or_else(|| failed("affine scale is absent"))?;
        let zero = storage
            .unmasked_field(2)
            .execute_scalar(row, &mut execution)
            .map_err(vortex_error)?
            .as_primitive()
            .as_::<i8>()
            .ok_or_else(|| failed("affine zero point is absent"))?;
        let span = codes.prepare(from, len, context)?;
        result.row(!span.has_null, len, context, |index| {
            let value = span
                .owner
                .numeric_value(index)?
                .ok_or_else(|| failed("affine code changed validity"))?;
            Ok(((value - f64::from(zero)) * scale).to_bits())
        })?;
    }
    result.finish(context)
}
