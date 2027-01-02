//! Preserve eager child error order and completed output reuse across a decimal product.
use super::*;
use vortex::array::{
    dtype::{PType, i256},
    scalar::Scalar,
};

const ROWS: usize = 1027;

fn money() -> DecimalDType {
    DecimalDType::new(6, 2)
}

fn arithmetic_type(left: &DType, op: BinaryOp, right: &DType) -> DType {
    let (precision, scale) = scalar::decimal_operand(0, left)
        .unwrap()
        .arithmetic_type(op, scalar::decimal_operand(0, right).unwrap())
        .unwrap();
    DType::Decimal(
        DecimalDType::new(precision, i8::try_from(scale).unwrap()),
        if left.is_nullable() || right.is_nullable() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        },
    )
}

fn adjustment(name: &str, op: BinaryOp, discount_dtype: &DType) -> Expression {
    let one_dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let one = Expression::new(one_dtype.clone(), Kind::Literal(Scalar::from(1_i64)));
    let discount = Expression::new(discount_dtype.clone(), Kind::Column(name.into()));
    let output = arithmetic_type(&one_dtype, op, discount_dtype);
    Expression::new(output, Kind::Binary(Box::new(one), op, Box::new(discount)))
}

fn discount_factor(dtype: &DType) -> Expression {
    adjustment("discount", BinaryOp::Subtract, dtype)
}

fn product(price_dtype: &DType, discount_dtype: &DType) -> Expression {
    let price = Expression::new(price_dtype.clone(), Kind::Column("price".into()));
    let factor = discount_factor(discount_dtype);
    let output = arithmetic_type(price_dtype, BinaryOp::Multiply, &factor.dtype);
    Expression::new(
        output,
        Kind::Binary(Box::new(price), BinaryOp::Multiply, Box::new(factor)),
    )
}

fn record(price: ArrayRef, discount: ArrayRef) -> ArrayRef {
    assert_eq!(price.len(), ROWS);
    assert_eq!(discount.len(), ROWS);
    StructArray::try_new(
        FieldNames::from(["price", "discount"]),
        vec![price, discount],
        ROWS,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

fn validity_except(null_row: usize) -> Validity {
    Validity::from_iter((0..ROWS).map(|row| row != null_row))
}

fn assert_values(
    result: &ArrayRef,
    expected: &[Option<i128>],
    scale: i8,
    context: &NativeExecutionContext<'_>,
) {
    assert_eq!(result.len(), expected.len());
    let DType::Decimal(dtype, Nullability::Nullable) = result.dtype() else {
        panic!("expected nullable decimal output, got {}", result.dtype())
    };
    assert_eq!(dtype.scale(), scale);
    let leaf = decimal::Leaf::bind(result).unwrap();
    let values = leaf.buffer::<i128>();
    let mut execution = context.native_session().create_execution_ctx();
    let validity = result
        .validity()
        .unwrap()
        .execute_mask(result.len(), &mut execution)
        .unwrap();
    for (row, value) in expected.iter().enumerate() {
        assert_eq!(validity.value(row), value.is_some(), "row {row}");
        if let Some(value) = value {
            assert_eq!(values[row], *value, "row {row}");
        }
    }
}

#[test]
fn decimal_product_reports_later_discount_error_before_earlier_price_error() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut price_values = vec![i256::from_i128(125); ROWS];
    price_values[0] = i256::MAX;
    let mut discount_values = vec![25_i128; ROWS];
    discount_values[1025] = 1_000_000;
    let price = decimal::fixture(Buffer::from(price_values), money(), validity_except(7));
    let discount = decimal::fixture(Buffer::from(discount_values), money(), validity_except(8));
    let input = record(price.clone(), discount.clone());
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = context.memory().snapshot().reserved_bytes;
            let price_error = keys(&price, context)?.raw_cell(0).unwrap_err();
            assert!(
                price_error.to_string().contains("signed 128-bit storage"),
                "{price_error}"
            );
            let expected = discount_factor(discount.dtype())
                .evaluate(&input, context)
                .unwrap_err();
            assert!(
                expected.to_string().contains("declared precision"),
                "{expected}"
            );
            let actual = product(price.dtype(), discount.dtype())
                .evaluate(&input, context)
                .unwrap_err();
            assert_eq!(actual.to_string(), expected.to_string());
            assert_eq!(context.memory().snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    drop((input, price, discount, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_product_reads_bad_discount_beside_null_price_and_ignores_null_discount_payload() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut price_values = vec![125_i128; ROWS];
    price_values[1025] = 1_000_000;
    let mut discount_values = vec![25_i128; ROWS];
    discount_values[1025] = 1_000_000;
    let price = decimal::fixture(Buffer::from(price_values), money(), validity_except(1025));
    let discount = decimal::fixture(Buffer::from(discount_values), money(), validity_except(9));
    let input = record(price.clone(), discount.clone());
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = context.memory().snapshot().reserved_bytes;
            let inner_error = discount_factor(discount.dtype())
                .evaluate(&input, context)
                .unwrap_err();
            assert!(
                inner_error.to_string().contains("declared precision"),
                "{inner_error}"
            );
            let product_error = product(price.dtype(), discount.dtype())
                .evaluate(&input, context)
                .unwrap_err();
            assert_eq!(product_error.to_string(), inner_error.to_string());
            assert_eq!(context.memory().snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    drop((input, price, discount));

    let price_values = (0..ROWS)
        .map(|row| i128::try_from(row % 701).unwrap() - 350)
        .collect::<Vec<_>>();
    let mut discount_values = vec![25_i128; ROWS];
    discount_values[1025] = 1_000_000;
    let price = decimal::fixture(Buffer::from(price_values), money(), validity_except(9));
    let discount = decimal::fixture(
        Buffer::from(discount_values),
        money(),
        validity_except(1025),
    );
    let input = record(price.clone(), discount.clone());
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = context.memory().snapshot().reserved_bytes;
            let result = product(price.dtype(), discount.dtype()).evaluate(&input, context)?;
            let expected = (0..ROWS)
                .map(|row| {
                    if row == 9 || row == 1025 {
                        None
                    } else {
                        Some((i128::try_from(row % 701).unwrap() - 350) * 75)
                    }
                })
                .collect::<Vec<_>>();
            assert_values(&result, &expected, 4, context);
            drop(result);
            assert_eq!(context.memory().snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    drop((input, price, discount, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_product_keeps_scale_and_exact_coefficients_for_i32_and_i128_storage() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = context.memory().snapshot().reserved_bytes;
            for price_wide in [false, true] {
                for discount_wide in [false, true] {
                    let price_values = (0..ROWS)
                        .map(|row| i128::try_from((row * 17) % 100_001).unwrap() - 50_000)
                        .collect::<Vec<_>>();
                    let discount_values = (0..ROWS)
                        .map(|row| i128::try_from((row * 13) % 101).unwrap())
                        .collect::<Vec<_>>();
                    let price_valid = Validity::from_iter((0..ROWS).map(|row| row % 19 != 2));
                    let discount_valid = Validity::from_iter((0..ROWS).map(|row| row % 23 != 5));
                    let price = if price_wide {
                        decimal::fixture(Buffer::from(price_values.clone()), money(), price_valid)
                    } else {
                        decimal::fixture(
                            Buffer::from(
                                price_values
                                    .iter()
                                    .map(|&value| i32::try_from(value).unwrap())
                                    .collect::<Vec<_>>(),
                            ),
                            money(),
                            price_valid,
                        )
                    };
                    let discount = if discount_wide {
                        decimal::fixture(
                            Buffer::from(discount_values.clone()),
                            money(),
                            discount_valid,
                        )
                    } else {
                        decimal::fixture(
                            Buffer::from(
                                discount_values
                                    .iter()
                                    .map(|&value| i32::try_from(value).unwrap())
                                    .collect::<Vec<_>>(),
                            ),
                            money(),
                            discount_valid,
                        )
                    };
                    let input = record(price.clone(), discount.clone());
                    let expression = product(price.dtype(), discount.dtype());
                    let output = expression.evaluate(&input, context)?;
                    assert_eq!(output.dtype(), &expression.dtype);
                    let expected = (0..ROWS)
                        .map(|row| {
                            if row % 19 == 2 || row % 23 == 5 {
                                None
                            } else {
                                let price = i128::try_from((row * 17) % 100_001).unwrap() - 50_000;
                                let discount = i128::try_from((row * 13) % 101).unwrap();
                                Some(price * (100 - discount))
                            }
                        })
                        .collect::<Vec<_>>();
                    assert_values(&output, &expected, 4, context);
                    drop((output, input, price, discount));
                    assert_eq!(context.memory().snapshot().reserved_bytes, initial);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_product_consumes_completed_left_or_right_once() {
    #[cfg(debug_assertions)]
    use crate::local_primitives::native_relational_observation::Session;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let amount =
        |values: [Option<i128>; 5]| DecimalArray::from_option_iter(values, money()).into_array();
    let price = amount([Some(123), None, Some(-75), Some(250), Some(0)]);
    let discount = amount([Some(25), Some(40), Some(10), None, Some(50)]);
    let tax = amount([Some(50), Some(10), None, Some(25), Some(-50)]);
    let input = StructArray::from_fields(&[
        ("price", price.clone()),
        ("discount", discount.clone()),
        ("tax", tax.clone()),
    ])
    .unwrap()
    .into_array();
    let factor = || discount_factor(discount.dtype());
    let net = || product(price.dtype(), discount.dtype());
    let tax_factor = adjustment("tax", BinaryOp::Add, tax.dtype());
    let gross = Expression::new(
        arithmetic_type(&net().dtype, BinaryOp::Multiply, &tax_factor.dtype),
        Kind::Binary(Box::new(net()), BinaryOp::Multiply, Box::new(tax_factor)),
    );
    let amounts = [Some(9225), None, Some(-6750), None, Some(0)];
    for (mut expressions, reuse_left) in [([net(), gross], true), ([factor(), net()], false)] {
        Expression::bind_projection_reuse(&mut expressions);
        let Kind::Binary(left, _, right) = &expressions[1].kind else {
            unreachable!()
        };
        assert_eq!(if reuse_left { left } else { right }.reuse_output, Some(0));
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let initial = context.memory().snapshot().reserved_bytes;
                #[cfg(debug_assertions)]
                let observation = Session::start();
                let first = expressions[0].evaluate_reusing(&input, context, &[])?;
                let second = expressions[1].evaluate_reusing(
                    &input,
                    context,
                    std::slice::from_ref(&first),
                )?;
                #[cfg(debug_assertions)]
                assert_eq!(observation.finish().expression_output_reuses, 1);
                if reuse_left {
                    assert_values(&first, &amounts, 4, context);
                    assert_values(
                        &second,
                        &[Some(1_383_750), None, None, None, Some(0)],
                        6,
                        context,
                    );
                } else {
                    assert_values(
                        &first,
                        &[Some(75), Some(60), Some(90), None, Some(50)],
                        2,
                        context,
                    );
                    assert_values(&second, &amounts, 4, context);
                }
                drop((first, second));
                assert_eq!(memory.snapshot().reserved_bytes, initial);
                Ok(())
            })
            .unwrap();
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_product_validates_the_last_product_and_releases_partial_output() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let mut coefficients = vec![3_i128; ROWS];
    coefficients[ROWS - 1] = 10_i128.pow(36);
    let price = decimal::fixture(
        Buffer::from(coefficients),
        DecimalDType::new(37, 0),
        Validity::AllValid,
    );
    let field = decimal::fixture(Buffer::from(vec![0_i32; ROWS]), money(), Validity::AllValid);
    let expr = product(price.dtype(), field.dtype());
    let input = record(price.clone(), field.clone());
    let right = discount_factor(field.dtype());
    let expected = scalar::decimal_operand(10_i128.pow(36), price.dtype())
        .unwrap()
        .checked_binary(
            BinaryOp::Multiply,
            scalar::decimal_operand(100, &right.dtype).unwrap(),
        )
        .unwrap_err();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = context.memory().snapshot().reserved_bytes;
            let actual = expr.evaluate(&input, context).unwrap_err();
            assert_eq!(actual.to_string(), expected.to_string());
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    let price = decimal::fixture(Buffer::from(vec![3_i64; ROWS]), money(), Validity::AllValid);
    let expr = product(price.dtype(), field.dtype());
    let input = record(price, field);
    let cancelled = CancellationToken::default();
    let result = session.with_native_execution_context(&cancelled, |context| {
        cancelled.cancel();
        expr.evaluate(&input, context)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = context.memory().snapshot().reserved_bytes;
            let credit = context.memory().reserve((4 << 20) - 4096 - initial)?;
            let before = memory.snapshot().reserved_bytes;
            assert!(expr.evaluate(&input, context).is_err());
            assert_eq!(memory.snapshot().reserved_bytes, before);
            drop(credit);
            let output = expr.evaluate(&input, context)?;
            let expected = vec![Some(300); ROWS];
            assert_values(&output, &expected, 4, context);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
