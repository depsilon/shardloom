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
                Box::new(Expression::new(
                    arr.dtype().clone(),
                    Kind::Column(name.into()),
                ))
            };
            let expression = Expression::new(
                dtype.clone(),
                Kind::Binary(col("l", &left), op, col("r", &right)),
            );
            #[cfg(debug_assertions)]
            let counter = crate::local_primitives::native_relational_observation::Session::start();
            let result = expression.evaluate(&input, context);
            #[cfg(debug_assertions)]
            assert_eq!(
                counter.finish().expression_decimal_rows,
                if admitted { left.len() as u64 } else { 0 }
            );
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
        let error = binary(
            (&values, &dtype),
            BinaryOp::Multiply,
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
