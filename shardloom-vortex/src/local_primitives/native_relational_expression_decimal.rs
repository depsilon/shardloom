//! Read each decimal buffer once per bound operation. The two children were
//! prepared in expression order. Visit left, then right, before applying SQL
//! NULL propagation so a bad coefficient retains its original error position.

use super::{
    ArrayRef, BinaryOp, DType, KeyColumn, NativeExecutionContext, Result, result_batch, scalar,
};
use crate::local_primitives::{
    native_numeric_owner::BoundNumericColumn,
    native_relational_keys::{DecimalColumn, ordinal},
};
use vortex::{
    array::{
        arrays::decimal::DecimalArrayExt as _, dtype::DecimalType,
        memory::HostMemorySessionExt as _, scalar::DecimalValue,
    },
    buffer::Buffer,
    mask::Mask,
};

#[cfg(test)]
#[path = "native_relational_expression_decimal_tests.rs"]
mod tests;

enum Values {
    I8(Buffer<i8>),
    I16(Buffer<i16>),
    I32(Buffer<i32>),
    I64(Buffer<i64>),
    I128(Buffer<i128>),
}

enum Operand<'a> {
    Integer(BoundNumericColumn<'a>),
    Coefficients {
        values: Values,
        valid: Option<&'a Mask>,
        max_magnitude: u128,
    },
}

impl<'a> Operand<'a> {
    fn bind(column: &'a KeyColumn, dtype: &DType) -> Option<Self> {
        match (column, dtype) {
            (KeyColumn::Numeric(owner), DType::Primitive(ptype, _))
                if ptype.is_int() && owner.ptype() == *ptype =>
            {
                Some(Self::Integer(owner.bind_column()))
            }
            (KeyColumn::Decimal(column), DType::Decimal(domain, _)) => {
                let array = column.storage();
                if !array.buffer_handle().is_on_host() {
                    return None;
                }
                let values = match array.values_type() {
                    DecimalType::I8 => Values::I8(array.buffer()),
                    DecimalType::I16 => Values::I16(array.buffer()),
                    DecimalType::I32 => Values::I32(array.buffer()),
                    DecimalType::I64 => Values::I64(array.buffer()),
                    DecimalType::I128 => Values::I128(array.buffer()),
                    DecimalType::I256 => return None,
                };
                let valid = column.validity();
                Some(Self::Coefficients {
                    values,
                    valid: (!valid.all_true()).then_some(valid),
                    max_magnitude: column.maximum_coefficient(*domain)?,
                })
            }
            _ => None,
        }
    }

    #[inline]
    fn read(&self, row: usize) -> Result<Option<i128>> {
        match self {
            Self::Integer(column) => ordinal(*column, row),
            Self::Coefficients {
                values,
                valid,
                max_magnitude,
            } => {
                if valid.is_some_and(|mask| !mask.value(row)) {
                    return Ok(None);
                }
                let value = match values {
                    Values::I8(buffer) => DecimalValue::I8(buffer[row]),
                    Values::I16(buffer) => DecimalValue::I16(buffer[row]),
                    Values::I32(buffer) => DecimalValue::I32(buffer[row]),
                    Values::I64(buffer) => DecimalValue::I64(buffer[row]),
                    Values::I128(buffer) => DecimalValue::I128(buffer[row]),
                };
                DecimalColumn::coefficient(value, *max_magnitude).map(Some)
            }
        }
    }
}

pub(super) fn binary(
    (left, lhs): (&KeyColumn, &DType),
    op: BinaryOp,
    (right, rhs): (&KeyColumn, &DType),
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    if left.len() != right.len()
        || !matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply)
    {
        return Ok(None);
    }
    let rows = left.len();
    let (Some(a), Some(b)) = (Operand::bind(left, lhs), Operand::bind(right, rhs)) else {
        return Ok(None);
    };
    let DType::Decimal(declared, _) = dtype else {
        return Ok(None);
    };
    let expected =
        scalar::decimal_operand(0, lhs)?.arithmetic_type(op, scalar::decimal_operand(0, rhs)?)?;
    if declared.precision() != expected.0 || u8::try_from(declared.scale()) != Ok(expected.1) {
        return Ok(None);
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.expression_decimal_rows += rows as u64;
    });
    result_batch::build_decimal(
        dtype,
        rows,
        &context.native_session().host_allocator(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let (Some(x), Some(y)) = (a.read(row)?, b.read(row)?) else {
                return Ok(None);
            };
            let value = scalar::decimal_operand(x, lhs)?
                .checked_binary(op, scalar::decimal_operand(y, rhs)?)?;
            Ok(Some(value.value()))
        },
    )
    .map(Some)
}
