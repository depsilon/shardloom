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
    Logical(&'a KeyColumn),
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

    /// Preserve the checked logical accessor for wider and non-host values.
    fn for_expression(column: &'a KeyColumn, dtype: &DType) -> Self {
        Self::bind(column, dtype).unwrap_or(Self::Logical(column))
    }

    #[inline]
    fn read(&self, row: usize) -> Result<Option<i128>> {
        match self {
            Self::Logical(column) => match column.raw_cell(row)? {
                super::Cell::Null => Ok(None),
                super::Cell::Decimal(value, _) => Ok(Some(value)),
                cell => super::integer(&cell).map(Some),
            },
            Self::Integer(column) => ordinal(*column, row),
            Self::Coefficients {
                values,
                valid,
                max_magnitude,
            } => {
                if valid.is_some_and(|mask| !mask.value(row)) {
                    return Ok(None);
                }
                observe_computation!(decimal_operand_loads += 1);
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

/// Schema-only decisions belong to the expression's existing preparation
/// grant. No array, output index, dictionary or selection lives in the plan.
pub(super) struct Program {
    arithmetic: Arithmetic,
    literal: Option<(i128, bool)>,
}

impl Program {
    pub(super) fn compile(expression: &super::Expression) -> Option<Self> {
        use super::Kind;
        let Kind::Binary(left, op, right) = &expression.kind else {
            return None;
        };
        if !matches!(op, BinaryOp::Add | BinaryOp::Subtract | BinaryOp::Multiply) {
            return None;
        }
        let arithmetic =
            Arithmetic::bind(*op, &left.dtype, &right.dtype, &expression.dtype).ok()??;
        let literal = match (&left.kind, &right.kind) {
            (Kind::Literal(_), Kind::Literal(_)) => None,
            (Kind::Literal(value), _) => {
                scalar::decimal_literal(value, &left.dtype).map(|x| (x.value(), true))
            }
            (_, Kind::Literal(value)) => {
                scalar::decimal_literal(value, &right.dtype).map(|x| (x.value(), false))
            }
            _ => None,
        };
        Some(Self {
            arithmetic,
            literal,
        })
    }
}

struct Literal<'a> {
    arithmetic: &'a Arithmetic,
    operands: (&'a DType, &'a DType),
    value: i128,
    left: bool,
}

impl<'a> Literal<'a> {
    fn bind(
        expression: &'a super::Expression,
        (literal, array, left): (&'a super::Expression, &'a super::Expression, bool),
    ) -> Option<Self> {
        let program = expression.decimal_program()?;
        let (value, first) = program.literal?;
        if left != first
            || literal.reuse_output.is_some()
            || !(matches!(array.dtype, DType::Decimal(..)) || array.dtype.is_int())
        {
            return None;
        }
        let operands = if left {
            (&literal.dtype, &array.dtype)
        } else {
            (&array.dtype, &literal.dtype)
        };
        Some(Self {
            arithmetic: &program.arithmetic,
            operands,
            value,
            left,
        })
    }

    #[inline]
    fn apply(&self, value: Option<i128>) -> Result<Option<i128>> {
        let Some(value) = value else {
            return Ok(None);
        };
        let (x, y) = if self.left {
            (self.value, value)
        } else {
            (value, self.value)
        };
        self.arithmetic.checked(self.operands, x, y).map(Some)
    }
}

pub(super) fn with_literal(
    expression: &super::Expression,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    completed: Option<&super::Completed<'_>>,
    operands: (&super::Expression, &super::Expression, bool),
) -> Result<Option<ArrayRef>> {
    let Some(literal) = Literal::bind(expression, operands) else {
        return Ok(None);
    };
    let array = operands.1;
    let column = super::keys(
        &array.evaluate_in_scope(input, context, completed)?,
        context,
    )?;
    let values = Operand::for_expression(&column, &array.dtype);
    observe_computation!(also_debug; expression_decimal_literal_rows += input.len() as u64);
    emit(&expression.dtype, input.len(), context, |row| {
        literal.apply(values.read(row)?)
    })
    .map(Some)
}

/// Typed input access is shared by the result builder and the exact
/// reduction. Both readers run before NULL propagation for every row.
pub(in crate::local_primitives) struct Pair<'a> {
    left: Operand<'a>,
    right: Operand<'a>,
    domains: (&'a DType, &'a DType),
    arithmetic: &'a Arithmetic,
}

impl Pair<'_> {
    #[inline]
    pub(in crate::local_primitives) fn coefficient(&self, row: usize) -> Result<Option<i128>> {
        let (Some(x), Some(y)) = (self.left.read(row)?, self.right.read(row)?) else {
            return Ok(None);
        };
        self.arithmetic.checked(self.domains, x, y).map(Some)
    }

    fn record(&self, _rows: usize) {
        if self.arithmetic.bounded_product {
            observe_computation!(also_debug; expression_bounded_product_rows += _rows as u64);
        }
    }
}

impl super::Expression {
    /// Only the final, single-use expression is elided. Every child retains
    /// its original array and evaluation domain. Never cross a lazy branch,
    /// a reused projection slot or a coercion.
    pub(in crate::local_primitives) fn admits_decimal_pair(&self) -> bool {
        let super::Kind::Binary(left, _, right) = &self.kind else {
            return false;
        };
        let column = |child: &Self| {
            matches!(child.kind, super::Kind::Column(_))
                && matches!(child.dtype, DType::Decimal(d, _) if crate::native_payload_schema::admitted_decimal(d))
                && (!child.dtype.is_nullable() || self.dtype.is_nullable())
        };
        self.decimal_program().is_some()
            && !self.has_descendant_reuse()
            && column(left)
            && column(right)
    }

    pub(in crate::local_primitives) fn with_decimal_pair<T>(
        &self,
        input: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        consume: impl FnOnce(Pair<'_>) -> Result<T>,
    ) -> Result<T> {
        let (super::Kind::Binary(left, _, right), Some(program)) =
            (&self.kind, self.decimal_program())
        else {
            return Err(super::failed(
                "direct decimal expression lost its bound program",
            ));
        };
        let lhs = super::keys(&left.evaluate(input, context)?, context)?;
        let rhs = super::keys(&right.evaluate(input, context)?, context)?;
        let pair = Pair {
            left: Operand::for_expression(&lhs, &left.dtype),
            right: Operand::for_expression(&rhs, &right.dtype),
            domains: (&left.dtype, &right.dtype),
            arithmetic: &program.arithmetic,
        };
        pair.record(input.len());
        let result = consume(pair)?;
        context.check_cancelled()?;
        observe_computation!(expression_decimal_passes += 1);
        observe_computation!(also_debug; expression_decimal_rows += input.len() as u64, expression_decimal_direct_rows += input.len() as u64);
        Ok(result)
    }
}

pub(super) fn binary(
    (left, lhs): (&KeyColumn, &DType),
    program: &Program,
    (right, rhs): (&KeyColumn, &DType),
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    if left.len() != right.len() {
        return Ok(None);
    }
    let rows = left.len();
    let (Some(a), Some(b)) = (Operand::bind(left, lhs), Operand::bind(right, rhs)) else {
        return Ok(None);
    };
    let pair = Pair {
        left: a,
        right: b,
        domains: (lhs, rhs),
        arithmetic: &program.arithmetic,
    };
    pair.record(rows);
    emit(dtype, rows, context, |row| pair.coefficient(row)).map(Some)
}

impl Arithmetic {
    #[inline]
    fn checked(&self, (lhs, rhs): (&DType, &DType), x: i128, y: i128) -> Result<i128> {
        // Precision is checked on both operands before this operation.
        // Up to 38 combined decimal digits fit signed i128, including
        // coefficients that do not fit i64.
        if self.bounded_product {
            return Ok(x * y);
        }
        if let Some(value) = self.apply(x, y) {
            return Ok(value);
        }
        let value = scalar::decimal_operand(x, lhs)?
            .checked_binary(self.op, scalar::decimal_operand(y, rhs)?)?;
        Ok(value.value())
    }
}

fn emit(
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
    mut read: impl FnMut(usize) -> Result<Option<i128>>,
) -> Result<ArrayRef> {
    observe_computation!(expression_decimal_passes += 1);
    observe_computation!(also_debug; expression_decimal_rows += rows as u64);
    result_batch::build_decimal(
        dtype,
        rows,
        &context.native_session().host_allocator(),
        |row| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            read(row)
        },
    )
}

/// This is a two-instruction program over a validated expression tree.
/// Keep the immediately consumed child in the numeric evaluator's tile,
/// with the final result allocated by its usual credited output owner.
/// Completed outputs (including a completed adjustment) take priority.
pub(super) fn adjusted_product(
    (left, right): (&super::Expression, &super::Expression),
    result: &super::Expression,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    completed: Option<&super::Completed<'_>>,
) -> Result<Option<ArrayRef>> {
    use super::Kind;
    let Some(program) = result.decimal_program() else {
        return Ok(None);
    };
    let Kind::Binary(first, BinaryOp::Add | BinaryOp::Subtract, second) = &right.kind else {
        return Ok(None);
    };
    if right.reuse_output.is_some()
        || matches!(left.kind, Kind::Literal(_))
        || !matches!(left.dtype, DType::Decimal(..))
        || !matches!(right.dtype, DType::Decimal(..))
        || ((left.dtype.is_nullable() || right.dtype.is_nullable()) && !result.dtype.is_nullable())
    {
        return Ok(None);
    }
    let (literal, field, literal_left) = match (&first.kind, &second.kind) {
        (Kind::Literal(_), Kind::Column(_)) => (first, second, true),
        (Kind::Column(_), Kind::Literal(_)) => (second, first, false),
        _ => return Ok(None),
    };
    if field.dtype.is_nullable() && !right.dtype.is_nullable() {
        return Ok(None);
    }
    let Some(factor) = Literal::bind(right, (literal, field, literal_left)) else {
        return Ok(None);
    };
    let product = &program.arithmetic;
    // No decline after child evaluation starts. Evaluate in declaration
    // order, resolving a completed left result or field at its original slot.
    let x = super::keys(&left.evaluate_in_scope(input, context, completed)?, context)?;
    let y = super::keys(
        &field.evaluate_in_scope(input, context, completed)?,
        context,
    )?;
    let x = Operand::for_expression(&x, &left.dtype);
    let y = Operand::for_expression(&y, &field.dtype);
    let rows = input.len();
    let adjust = |row| factor.apply(y.read(row)?);
    let multiply = |row, adjusted| {
        let (Some(a), Some(b)) = (x.read(row)?, adjusted) else {
            return Ok(None);
        };
        product.checked((&left.dtype, &right.dtype), a, b).map(Some)
    };
    observe_computation!(also_debug; expression_decimal_literal_rows += rows as u64, expression_decimal_rows += rows as u64);
    observe_computation!(also_debug; expression_decimal_tile_rows += rows as u64);
    if product.bounded_product {
        observe_computation!(also_debug; expression_bounded_product_rows += rows as u64);
    }
    emit_tiles(&result.dtype, rows, context, adjust, multiply).map(Some)
}

/// Keep one fixed-width tile on the worker stack, only after both input
/// owners are bound. No recursive evaluation holds a tile across a child.
#[inline(never)]
fn emit_tiles(
    dtype: &DType,
    rows: usize,
    context: &NativeExecutionContext<'_>,
    adjust: impl Fn(usize) -> Result<Option<i128>>,
    multiply: impl Fn(usize, Option<i128>) -> Result<Option<i128>>,
) -> Result<ArrayRef> {
    use super::chunk::CHUNK_ROWS;
    let mut coefficients = [0_i128; CHUNK_ROWS];
    let mut valid = [0_u64; CHUNK_ROWS.div_ceil(64)];
    let mut end = 0;
    emit(dtype, rows, context, |row| {
        let slot = row % CHUNK_ROWS;
        if slot == 0 {
            context.check_cancelled()?;
            end = row + (rows - row).min(CHUNK_ROWS);
            valid.fill(0);
            for (i, value) in coefficients[..end - row].iter_mut().enumerate() {
                if let Some(v) = adjust(row + i)? {
                    *value = v;
                    valid[i / 64] |= 1 << (i % 64);
                }
            }
        }
        let adjusted = (valid[slot / 64] & (1 << (slot % 64)) != 0).then_some(coefficients[slot]);
        match multiply(row, adjusted) {
            Ok(value) => Ok(value),
            Err(error) => {
                // The materialized right child would have finished first.
                // Only its unvisited tail can take precedence at this point.
                for rest in end..rows {
                    if rest.is_multiple_of(CHUNK_ROWS) {
                        context.check_cancelled()?;
                    }
                    let _ = adjust(rest)?;
                }
                context.check_cancelled()?;
                Err(error)
            }
        }
    })
}
