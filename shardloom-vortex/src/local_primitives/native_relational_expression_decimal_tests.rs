use super::*;
use crate::{
    local_primitives::native_relational_expression::{
        Expression, Kind, binary_with_float_policy, keys,
    },
    native_provider_memory::decimal,
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{DecimalArray, PrimitiveArray, StructArray},
    dtype::{DecimalDType, FieldNames, Nullability},
    validity::Validity,
};

#[path = "native_relational_expression_product_tests.rs"]
mod products;

#[cfg(debug_assertions)]
fn check_preparations(
    left: &ArrayRef,
    op: BinaryOp,
    right: &ArrayRef,
    admitted: bool,
    counts: &crate::local_primitives::native_relational_observation::Counts,
) {
    let rows = left.len() as u64;
    assert_eq!(
        counts.expression_decimal_rows,
        if admitted { rows } else { 0 }
    );
    let literal = [left, right]
        .into_iter()
        .find_map(|a| a.as_opt::<vortex::array::arrays::Constant>());
    let precision = |operand: &ArrayRef| {
        scalar::decimal_operand(0, operand.dtype())
            .unwrap()
            .precision_scale()
            .0
    };
    let bounded = admitted
        && literal.is_none()
        && op == BinaryOp::Multiply
        && precision(left) + precision(right) <= 38;
    assert_eq!(
        counts.expression_bounded_product_rows,
        if bounded { rows } else { 0 }
    );
    let optimized = admitted && literal.is_some_and(|v| v.scalar().is_valid());
    assert_eq!(
        counts.expression_decimal_literal_rows,
        if optimized { rows } else { 0 }
    );
    assert_eq!(
        counts.expression_literal_key_rows,
        if literal.is_some() && !optimized {
            rows
        } else {
            0
        }
    );
}

fn agrees(left: ArrayRef, op: BinaryOp, right: ArrayRef, admitted: bool) {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let (precision, scale) = scalar::decimal_operand(0, left.dtype())?
                .arithmetic_type(op, scalar::decimal_operand(0, right.dtype())?)?;
            let nullable = left.dtype().is_nullable() || right.dtype().is_nullable();
            let dtype = DType::Decimal(
                DecimalDType::new(precision, i8::try_from(scale).unwrap()),
                if nullable {
                    Nullability::Nullable
                } else {
                    Nullability::NonNullable
                },
            );
            let l = keys(&left, context)?;
            let r = keys(&right, context)?;
            let reference = result_batch::build_column(
                &dtype,
                left.len(),
                &context.native_session().host_allocator(),
                |row| {
                    binary_with_float_policy(
                        l.raw_cell(row)?,
                        op,
                        r.raw_cell(row)?,
                        left.dtype(),
                        right.dtype(),
                        &dtype,
                        context.float_policy(),
                    )
                },
            );
            let input = StructArray::try_new(
                FieldNames::from(["l", "r"]),
                vec![left.clone(), right.clone()],
                left.len(),
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let col = |name: &str, arr: &ArrayRef| {
                let kind = match arr.as_opt::<vortex::array::arrays::Constant>() {
                    Some(v) => Kind::Literal(v.scalar().clone()),
                    None => Kind::Column(name.into()),
                };
                Box::new(Expression::new(arr.dtype().clone(), kind))
            };
            let expression = Expression::new(
                dtype.clone(),
                Kind::Binary(col("l", &left), op, col("r", &right)),
            );
            #[cfg(debug_assertions)]
            let counter = crate::local_primitives::native_relational_observation::Session::start();
            let result = expression.evaluate(&input, context);
            #[cfg(debug_assertions)]
            check_preparations(&left, op, &right, admitted, &counter.finish());
            let _ = admitted;
            match (reference, result) {
                (Ok(expected), Ok(actual)) => {
                    assert_eq!(actual.dtype(), expected.dtype());
                    assert_eq!(actual.len(), expected.len());
                    let bytes =
                        |array: &ArrayRef| decimal::Leaf::bind(array).unwrap().buffer::<i128>();
                    assert_eq!(bytes(&expected), bytes(&actual));
                    let mut execution = context.native_session().create_execution_ctx();
                    let validity = |array: &ArrayRef, execution: &mut _| {
                        array
                            .validity()
                            .unwrap()
                            .execute_mask(array.len(), execution)
                            .unwrap()
                    };
                    let a = validity(&expected, &mut execution);
                    let b = validity(&actual, &mut execution);
                    for row in 0..left.len() {
                        assert_eq!(a.value(row), b.value(row));
                    }
                }
                (Err(expected), Err(actual)) => {
                    assert_eq!(expected.to_string(), actual.to_string());
                }
                (Err(error), Ok(_)) | (Ok(_), Err(error)) => {
                    panic!("decimal result differed: {error}")
                }
            }
            Ok(())
        })
        .unwrap();
    drop((left, right));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_operands_keep_a_single_literal_and_validate_only_the_selected_rows() {
    use vortex::array::{arrays::ConstantArray, scalar::Scalar};
    let constant = |value, rows| ConstantArray::new(value, rows).into_array();
    let exact = |v, p, s| {
        Scalar::decimal(
            DecimalValue::I128(v),
            DecimalDType::new(p, s),
            Nullability::NonNullable,
        )
    };
    let money = DecimalArray::from_option_iter(
        (0..2063).map(|i| (i % 11 != 0).then_some(i64::from(i) - 204)),
        DecimalDType::new(12, 2),
    )
    .into_array()
    .slice(7..2058)
    .unwrap();
    for value in [
        Scalar::from(-9_i8),
        Scalar::from(10_i64),
        Scalar::from(u64::MAX),
        exact(-3701, 6, 3),
    ] {
        for op in [BinaryOp::Add, BinaryOp::Subtract, BinaryOp::Multiply] {
            let literal = constant(value.clone(), money.len());
            agrees(literal.clone(), op, money.clone(), true);
            agrees(money.clone(), op, literal, true);
        }
    }
    let unit = 10_i128.pow(37);
    let values = DecimalArray::from_option_iter(
        [Some(9 * unit), None, Some(8 * unit)],
        DecimalDType::new(38, 37),
    )
    .into_array();
    agrees(
        constant(Scalar::from(18_i64), 3),
        BinaryOp::Subtract,
        values,
        true,
    );
    let invalid = decimal::fixture(
        Buffer::from(vec![7_i128, 100, 2]),
        DecimalDType::new(2, 0),
        Validity::AllValid,
    );
    agrees(
        invalid,
        BinaryOp::Multiply,
        constant(Scalar::from(0_i64), 3),
        true,
    );
    let max = DecimalArray::from_option_iter([Some(10_i128.pow(38) - 1)], DecimalDType::new(38, 0))
        .into_array();
    agrees(max, BinaryOp::Add, constant(exact(1, 1, 0), 1), true);
    let empty = money.slice(0..0).unwrap();
    agrees(
        constant(Scalar::from(1_i32), 0),
        BinaryOp::Subtract,
        empty,
        true,
    );
    let null = Scalar::null(DType::Decimal(
        DecimalDType::new(5, 2),
        Nullability::Nullable,
    ));
    agrees(
        money.clone(),
        BinaryOp::Add,
        constant(null, money.len()),
        true,
    );
    agrees(
        money.clone(),
        BinaryOp::Divide,
        constant(Scalar::from(2_i32), money.len()),
        false,
    );
}

#[test]
fn decimal_literals_respect_completed_children_and_wide_storage() {
    use vortex::array::{arrays::ConstantArray, dtype::i256, scalar::Scalar};
    let domain = DecimalDType::new(12, 2);
    let wide = decimal::fixture(
        Buffer::from(vec![i256::from_i128(10), i256::MAX, i256::from_i128(30)]),
        domain,
        Validity::from_iter([true, false, true]),
    );
    agrees(
        wide.clone(),
        BinaryOp::Subtract,
        ConstantArray::new(Scalar::from(1_i64), 3).into_array(),
        true,
    );
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let lhs = Expression::new(wide.dtype().clone(), Kind::Column("price".into()));
            let mut rhs = Expression::new(
                DType::Primitive(vortex::array::dtype::PType::I64, Nullability::NonNullable),
                Kind::Literal(Scalar::from(1_i64)),
            );
            rhs.reuse_output = Some(0);
            let (precision, scale) = scalar::decimal_operand(0, &lhs.dtype)?
                .arithmetic_type(BinaryOp::Subtract, scalar::decimal_operand(0, &rhs.dtype)?)?;
            let expr = Expression::new(
                DType::Decimal(
                    DecimalDType::new(precision, i8::try_from(scale).unwrap()),
                    Nullability::Nullable,
                ),
                Kind::Binary(Box::new(lhs), BinaryOp::Subtract, Box::new(rhs)),
            );
            let input = StructArray::try_new(
                FieldNames::from(["price"]),
                vec![wide],
                3,
                Validity::NonNullable,
            )
            .unwrap()
            .into_array();
            let error = expr.evaluate_reusing(&input, context, &[]).unwrap_err();
            assert!(
                error.to_string().contains("reuse precedes its output"),
                "{error}"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_output_respects_narrow_domains_credit_and_cancellation() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let cancellation = session.with_native_execution_context(&token, |context| {
        let dtype = DType::Decimal(DecimalDType::new(4, 2), Nullability::NonNullable);
        let allocator = context.native_session().host_allocator();
        let initial = memory.snapshot().reserved_bytes;
        let mut visits = 0;
        let denied = result_batch::build_decimal(&dtype, 1 << 20, &allocator, |_| {
            visits += 1;
            Ok(Some(3))
        });
        assert!(denied.is_err());
        assert_eq!(visits, 0);
        assert_eq!(memory.snapshot().reserved_bytes, initial);
        for value in [None, Some(10_000), Some(-10_000)] {
            assert!(result_batch::build_decimal(&dtype, 1, &allocator, |_| Ok(value)).is_err());
        }
        assert_eq!(memory.snapshot().reserved_bytes, initial);
        let result = result_batch::build_decimal(&dtype, 64, &allocator, |_| Ok(Some(-9_999)))?;
        let tail = result.slice(1..64).unwrap();
        drop(result);
        assert!(memory.snapshot().reserved_bytes > initial);
        drop(tail);
        assert_eq!(memory.snapshot().reserved_bytes, initial);
        let input = decimal::fixture(
            Buffer::from(vec![1_i32; 32]),
            DecimalDType::new(4, 2),
            Validity::NonNullable,
        );
        let values = keys(&input, context)?;
        let output = DType::Decimal(DecimalDType::new(8, 4), Nullability::NonNullable);
        token.cancel();
        let program = Program {
            arithmetic: Arithmetic::bind(BinaryOp::Multiply, &dtype, &dtype, &output)?.unwrap(),
            literal: None,
        };
        let error = binary(
            (&values, &dtype),
            &program,
            (&values, &dtype),
            &output,
            context,
        )
        .unwrap_err();
        assert!(matches!(
            error,
            shardloom_core::ShardLoomError::Cancelled(_)
        ));
        Err::<(), _>(error)
    });
    assert!(matches!(
        cancellation,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_binary_preserves_mixed_scales_slices_signed_order_and_integer_values() {
    let prices = DecimalArray::from_option_iter(
        (0..2080).map(|i| (i % 19 != 0).then_some((i64::from(i) - 277) * 100_000)),
        DecimalDType::new(15, 2),
    )
    .into_array()
    .slice(3..2074)
    .unwrap();
    let rate = DecimalArray::from_option_iter(
        (0..2071).map(|i| (i % 7 != 0).then_some(i16::try_from(i % 200 - 100).unwrap())),
        DecimalDType::new(4, 3),
    )
    .into_array();
    let integer = PrimitiveArray::from_iter((0..2071).map(|i| i64::from(i) - 380)).into_array();
    for op in [BinaryOp::Subtract, BinaryOp::Add, BinaryOp::Multiply] {
        agrees(prices.clone(), op, rate.clone(), true);
        agrees(integer.clone(), op, prices.clone(), true);
        agrees(rate.clone(), op, integer.clone(), true);
    }
    agrees(rate, BinaryOp::Divide, prices, false);
}

#[test]
fn decimal_binary_selects_the_complete_product_domain_before_reading_values() {
    // Even 37 digits require both halves of an i128. Neither input can be
    // truncated to the width of the other or to its first observed value.
    for (p, q) in [(1, 37), (15, 22), (18, 20), (19, 19), (19, 20), (38, 1)] {
        let a = 10_i128.pow(u32::from(p)) - 1;
        let b = 10_i128.pow(u32::from(q)) - 1;
        let values = |v: i128, precision: u8| {
            DecimalArray::from_option_iter(
                [Some(0_i128), Some(1), Some(-v), None, Some(v)],
                DecimalDType::new(precision, i8::from(precision > 1)),
            )
            .into_array()
        };
        let l = values(a, p);
        let r = values(b, q);
        agrees(l.clone(), BinaryOp::Multiply, r.clone(), true);
        agrees(r, BinaryOp::Multiply, l, true);
    }
    let numbers = PrimitiveArray::from_iter([0, 1, u64::MAX]).into_array();
    let money = DecimalArray::from_option_iter(
        [Some(1_i128), None, Some(-(10_i128.pow(18) - 1))],
        DecimalDType::new(18, 2),
    )
    .into_array();
    agrees(numbers, BinaryOp::Multiply, money, true);
}

#[test]
fn decimal_binary_checks_both_operands_before_nulls_and_keeps_first_error() {
    let domain = DecimalDType::new(2, 0);
    let invalid = decimal::fixture(
        Buffer::from(vec![11_i128, 160, 2]),
        domain,
        Validity::AllValid,
    );
    let nullable =
        DecimalArray::from_option_iter([Some(50_i8), None, Some(7)], domain).into_array();
    agrees(nullable.clone(), BinaryOp::Multiply, invalid.clone(), true);
    agrees(invalid, BinaryOp::Subtract, nullable, true);
    let high =
        DecimalArray::from_option_iter([Some(10_i128.pow(37)), None], DecimalDType::new(38, 0))
            .into_array();
    for multiple in [10_i8, 99] {
        let rhs = DecimalArray::from_option_iter([Some(multiple), Some(1)], domain).into_array();
        agrees(high.clone(), BinaryOp::Multiply, rhs, true);
    }
}

#[test]
fn decimal_alignment_keeps_wide_cancellation_and_exact_overflow_errors() {
    let column = |value: i128, precision, scale| {
        decimal::fixture(
            Buffer::from(vec![value]),
            DecimalDType::new(precision, scale),
            Validity::NonNullable,
        )
    };
    let unit = 10_i128.pow(37);
    for sign in [-1_i128, 1] {
        let whole = column(18 * sign, 2, 0);
        let fine = column(9 * unit * sign, 38, 37);
        // Scaling 18 individually exceeds i128. The difference still fits.
        agrees(whole.clone(), BinaryOp::Subtract, fine.clone(), true);
        agrees(fine.clone(), BinaryOp::Subtract, whole.clone(), true);
        agrees(whole, BinaryOp::Add, column(-9 * unit * sign, 38, 37), true);

        let max = column((10 * unit - 1) * sign, 38, 0);
        agrees(max.clone(), BinaryOp::Add, column(sign, 1, 0), true);
        agrees(max.clone(), BinaryOp::Add, max.clone(), true);
        agrees(max, BinaryOp::Multiply, column(-2, 1, 0), true);
    }
}

#[test]
fn decimal_binary_never_observes_null_storage_and_keeps_empty_domains() {
    let domain = DecimalDType::new(8, 2);
    let a = decimal::fixture(
        Buffer::from(vec![1_i128, i128::MIN, -3]),
        domain,
        Validity::from_iter([true, false, true]),
    );
    let b = decimal::fixture(
        Buffer::from(vec![1_i32, 2, 3]),
        domain,
        Validity::NonNullable,
    );
    agrees(a.clone(), BinaryOp::Multiply, b.clone(), true);
    agrees(
        a.slice(0..0).unwrap(),
        BinaryOp::Multiply,
        b.slice(0..0).unwrap(),
        true,
    );
    agrees(b.clone(), BinaryOp::Add, b, true);
}
