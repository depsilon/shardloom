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
    array::{dtype::DecimalType, memory::HostMemorySessionExt as _, scalar::DecimalValue},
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

/// Types and powers of ten are constant across a batch. Both readers validate
/// the coefficient before arithmetic. Keep the scalar operation for a wide
/// intermediate (which can still cancel exactly) or its original diagnostic.
struct Arithmetic {
    op: BinaryOp,
    bounded_product: bool,
    left_factor: i128,
    right_factor: i128,
    limit: u128,
}

impl Arithmetic {
    fn bind(op: BinaryOp, lhs: &DType, rhs: &DType, dtype: &DType) -> Result<Option<Self>> {
        let DType::Decimal(declared, _) = dtype else {
            return Ok(None);
        };
        let left = scalar::decimal_operand(0, lhs)?;
        let right = scalar::decimal_operand(0, rhs)?;
        let (precision, scale) = left.arithmetic_type(op, right)?;
        if declared.precision() != precision || u8::try_from(declared.scale()) != Ok(scale) {
            return Ok(None);
        }
        // Multiplication produces the sum of the input scales directly.
        let factor = |source: u8| {
            if op == BinaryOp::Multiply {
                1
            } else {
                10_i128.pow(u32::from(scale - source))
            }
        };
        Ok(Some(Self {
            op,
            // The result precision is capped at 38, so test the original
            // operand domains. A capped output alone cannot prove this.
            bounded_product: op == BinaryOp::Multiply
                && left.precision_scale().0 + right.precision_scale().0 <= 38,
            left_factor: factor(left.precision_scale().1),
            right_factor: factor(right.precision_scale().1),
            limit: 10_u128.pow(u32::from(precision)),
        }))
    }

    #[inline]
    fn apply(&self, x: i128, y: i128) -> Option<i128> {
        let align = |value: i128, factor| {
            if factor == 1 {
                Some(value)
            } else {
                value.checked_mul(factor)
            }
        };
        let value = match self.op {
            BinaryOp::Multiply => x.checked_mul(y)?,
            BinaryOp::Add | BinaryOp::Subtract => {
                let a = align(x, self.left_factor)?;
                let b = align(y, self.right_factor)?;
                if self.op == BinaryOp::Add {
                    a.checked_add(b)?
                } else {
                    a.checked_sub(b)?
                }
            }
            _ => return None,
        };
        (value.unsigned_abs() < self.limit).then_some(value)
    }
}

pub(super) fn with_literal(
    expression: &super::Expression,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    completed: Option<&[ArrayRef]>,
    (literal, array, literal_left): (&super::Expression, &super::Expression, bool),
    op: BinaryOp,
) -> Result<Option<ArrayRef>> {
    let super::Kind::Literal(value) = &literal.kind else {
        return Ok(None);
    };
    if literal.reuse_output.is_some()
        || !matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply)
        || !(matches!(array.dtype, DType::Decimal(..)) || array.dtype.is_int())
    {
        return Ok(None);
    }
    let Some(literal_value) = scalar::decimal_literal(value, &literal.dtype) else {
        return Ok(None);
    };
    let (lhs, rhs) = if literal_left {
        (&literal.dtype, &array.dtype)
    } else {
        (&array.dtype, &literal.dtype)
    };
    // An inadmissible schema must still report the original child errors first.
    let Ok(Some(arithmetic)) = Arithmetic::bind(op, lhs, rhs, &expression.dtype) else {
        return Ok(None);
    };
    // Only the proven non-null literal is removed. Evaluate the other child
    // once, including a reused projection or a lazy selected subset.
    let column = super::keys(
        &array.evaluate_in_scope(input, context, completed)?,
        context,
    )?;
    let typed = Operand::bind(&column, &array.dtype);
    let coefficient = Some(literal_value.value());
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.expression_decimal_literal_rows += input.len() as u64;
    });
    arithmetic
        .emit((lhs, rhs), &expression.dtype, input.len(), context, |row| {
            let value = match &typed {
                Some(values) => values.read(row)?,
                // A wide or non-host coefficient must use the checked accessor.
                None => match column.raw_cell(row)? {
                    super::Cell::Null => None,
                    super::Cell::Decimal(value, _) => Some(value),
                    cell => Some(super::integer(&cell)?),
                },
            };
            Ok(if literal_left {
                (coefficient, value)
            } else {
                (value, coefficient)
            })
        })
        .map(Some)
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
    let Some(arithmetic) = Arithmetic::bind(op, lhs, rhs, dtype)? else {
        return Ok(None);
    };
    if arithmetic.bounded_product {
        return bounded_product(&a, &b, dtype, rows, context).map(Some);
    }
    arithmetic
        .emit((lhs, rhs), dtype, rows, context, |row| {
            Ok((a.read(row)?, b.read(row)?))
        })
        .map(Some)
}

/// Both readers validate the declared coefficients in encounter order,
/// even beside a NULL. With p + q <= 38 their product is strictly below
/// 10^38 in magnitude, including when an operand itself exceeds i64.
/// Keep the original scale, credited Decimal128 output and final check.
fn bounded_product(
    left: &Operand<'_>,
    right: &Operand<'_>,
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.expression_decimal_rows += rows as u64;
        counts.expression_bounded_product_rows += rows as u64;
    });
    result_batch::build_decimal(
        dtype,
        rows,
        &context.native_session().host_allocator(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let (Some(x), Some(y)) = (left.read(row)?, right.read(row)?) else {
                return Ok(None);
            };
            Ok(Some(x * y))
        },
    )
}

impl Arithmetic {
    fn emit(
        &self,
        (lhs, rhs): (&DType, &DType),
        dtype: &DType,
        rows: usize,
        context: &NativeExecutionContext<'_>,
        read: impl Fn(usize) -> Result<(Option<i128>, Option<i128>)>,
    ) -> Result<ArrayRef> {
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
                let (Some(x), Some(y)) = read(row)? else {
                    return Ok(None);
                };
                if let Some(value) = self.apply(x, y) {
                    return Ok(Some(value));
                }
                let value = scalar::decimal_operand(x, lhs)?
                    .checked_binary(self.op, scalar::decimal_operand(y, rhs)?)?;
                Ok(Some(value.value()))
            },
        )
    }
}
