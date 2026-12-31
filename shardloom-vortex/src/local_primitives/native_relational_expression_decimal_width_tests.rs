use super::*;
use vortex::array::scalar::Scalar;

fn col(name: &str, precision: u8, scale: i8) -> Expression {
    Expression::new(
        DType::Decimal(DecimalDType::new(precision, scale), Nullability::Nullable),
        Kind::Column(name.into()),
    )
}

fn lit(v: i64) -> Expression {
    let value = Scalar::from(v);
    Expression::new(value.dtype().clone(), Kind::Literal(value))
}

fn operation(left: Expression, op: BinaryOp, right: Expression) -> Expression {
    let (p, s) = scalar::decimal_operand(0, &left.dtype)
        .unwrap()
        .arithmetic_type(op, scalar::decimal_operand(0, &right.dtype).unwrap())
        .unwrap();
    let nullable = if left.dtype.is_nullable() || right.dtype.is_nullable() {
        Nullability::Nullable
    } else {
        Nullability::NonNullable
    };
    Expression::new(
        DType::Decimal(DecimalDType::new(p, i8::try_from(s).unwrap()), nullable),
        Kind::Binary(Box::new(left), op, Box::new(right)),
    )
}

fn private_child(parent: &Expression) -> &Expression {
    let Kind::Binary(child, _, _) = &parent.kind else {
        panic!("expected an arithmetic parent")
    };
    child
}

#[test]
fn decimal_private_proof_uses_both_signed_endpoints_and_scaled_products() {
    use BinaryOp::{Add, Multiply, Subtract};
    // The variable coefficient lies in -9..=9, independent of this batch.
    for (offset, expected) in [
        (i64::from(i32::MAX) - 9, Width::I32),
        (i64::from(i32::MAX) - 8, Width::I64),
        (i64::from(i32::MIN) + 9, Width::I32),
        (i64::from(i32::MIN) + 8, Width::I64),
        (i64::MAX - 9, Width::I64),
        (i64::MAX - 8, Width::I128),
        (i64::MIN + 9, Width::I64),
        (i64::MIN + 8, Width::I128),
    ] {
        for op in [Add, Subtract] {
            let child = operation(lit(offset), op, col("x", 1, 0));
            assert_eq!(child.coefficient_width, Width::I128);
            let parent = operation(child, Multiply, lit(2));
            assert_eq!(
                private_child(&parent).coefficient_width,
                expected,
                "{offset} {op:?}"
            );
        }
    }
    for (left, op, right, expected) in [
        (lit(1), Subtract, col("x", 15, 2), Width::I64),
        (col("x", 7, 0), Add, col("y", 4, 2), Width::I32),
        (col("x", 7, 0), Add, col("y", 4, 3), Width::I64),
        (col("x", 8, 2), Multiply, lit(-21), Width::I32),
        (col("x", 8, 2), Multiply, lit(-22), Width::I64),
        (col("x", 9, 2), Multiply, col("y", 9, 3), Width::I64),
        (col("x", 10, 2), Multiply, col("y", 9, 3), Width::I128),
        (col("x", 38, 0), Multiply, col("y", 38, 0), Width::I128),
        (col("x", 2, 0), Subtract, col("y", 38, 37), Width::I128),
    ] {
        let parent = operation(operation(left, op, right), Add, lit(3));
        assert_eq!(private_child(&parent).coefficient_width, expected);
    }
}

fn frame(columns: Vec<ArrayRef>) -> ArrayRef {
    let len = columns[0].len();
    StructArray::try_new(
        FieldNames::from(["x", "y"]),
        columns,
        len,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array()
}

#[test]
fn private_decimal_children_borrow_the_written_buffer_and_keep_public_width() {
    use BinaryOp::{Add, Multiply, Subtract};
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = frame(vec![
                decimal::fixture(
                    Buffer::from(vec![18_i128, -999_999_999_999_999, i128::MIN, 71, 1]),
                    DecimalDType::new(15, 2),
                    Validity::from_iter([true, true, false, true, true]),
                ),
                decimal::fixture(
                    Buffer::from(vec![0_i128, 9, 1, -4, i128::MAX]),
                    DecimalDType::new(4, 2),
                    Validity::from_iter([true, true, true, true, false]),
                ),
            ])
            .slice(1..5)
            .unwrap();
            let expr = operation(
                operation(lit(1), Subtract, col("x", 15, 2)),
                Multiply,
                operation(col("y", 4, 2), Add, col("y", 4, 2)),
            );
            let Kind::Binary(left, _, right) = &expr.kind else {
                unreachable!()
            };
            assert_eq!(left.coefficient_width, Width::I64);
            assert_eq!(right.coefficient_width, Width::I32);
            for (item, width) in [(left, DecimalType::I64), (right, DecimalType::I32)] {
                let stored = item.evaluate(&input, context)?;
                let leaf = decimal::Leaf::bind(&stored).unwrap();
                assert_eq!(stored.dtype(), &item.dtype);
                assert_eq!(leaf.values_type(), width);
                assert_eq!(leaf.buffer_handle().len(), input.len() * width.byte_width());
                let column = keys(&stored, context)?;
                let read = Operand::bind(&column, &item.dtype).unwrap();
                let Operand::Coefficients { values, .. } = read else {
                    panic!("expected a coefficient borrow")
                };
                match values {
                    Values::I32(buffer) => {
                        assert_eq!(buffer.as_ptr(), leaf.buffer::<i32>().as_ptr());
                    }
                    Values::I64(buffer) => {
                        assert_eq!(buffer.as_ptr(), leaf.buffer::<i64>().as_ptr());
                    }
                    _ => panic!("the consumer widened its input"),
                }
            }
            let result = expr.evaluate(&input, context)?;
            let leaf = decimal::Leaf::bind(&result).unwrap();
            assert_eq!(leaf.values_type(), DecimalType::I128);
            assert_eq!(
                leaf.buffer::<i128>().as_slice(),
                &[1_000_000_000_000_099_i128 * 18, 0, -232, 0]
            );
            let values = keys(&result, context)?;
            for (row, null) in [false, true, false, true].into_iter().enumerate() {
                assert_eq!(values.is_null(row)?, null);
            }
            assert_eq!(
                expr.evaluate(&input.slice(0..0).unwrap(), context)?.len(),
                0
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn narrow_decimal_builders_check_limits_before_publication_and_retain_credit() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let allocator = context.native_session().host_allocator();
            let initial = memory.snapshot().reserved_bytes;
            let dtype = col("v", 30, 2).dtype;
            let mut calls = 0;
            let denied =
                result_batch::build_private_decimal::<i64>(&dtype, 1 << 20, &allocator, |_| {
                    calls += 1;
                    Ok(Some(0))
                });
            assert!(denied.is_err());
            assert_eq!(calls, 0);
            for value in [i128::from(i64::MAX) + 1, i128::from(i64::MIN) - 1] {
                let mut calls = 0;
                let result =
                    result_batch::build_private_decimal::<i64>(&dtype, 17, &allocator, |row| {
                        calls += 1;
                        Ok((row == 13).then_some(value))
                    });
                assert!(result.unwrap_err().to_string().contains("storage width"));
                assert_eq!(calls, 14);
                assert_eq!(memory.snapshot().reserved_bytes, initial);
            }
            let narrow = col("v", 4, 2).dtype;
            let overflow =
                result_batch::build_private_decimal::<i32>(&narrow, 1, &allocator, |_| {
                    Ok(Some(10_000))
                });
            assert!(
                overflow
                    .unwrap_err()
                    .to_string()
                    .contains("declared output dtype")
            );
            let required = DType::Decimal(DecimalDType::new(4, 2), Nullability::NonNullable);
            assert!(
                result_batch::build_private_decimal::<i32>(&required, 4, &allocator, |_| Ok(None))
                    .is_err()
            );
            let array =
                result_batch::build_private_decimal::<i32>(&narrow, 123, &allocator, |_| {
                    Ok(Some(-9999))
                })?;
            let tail = array.slice(9..87).unwrap();
            drop(array);
            assert!(memory.snapshot().reserved_bytes > initial);
            drop(tail);
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn narrow_children_keep_left_error_order_reuse_and_cancellation() {
    use BinaryOp::{Add, Multiply, Subtract};
    use vortex::array::dtype::i256;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&token, |context| {
        let price = || operation(lit(1), Subtract, col("x", 15, 2));
        let total = || operation(price(), Multiply, operation(col("y", 4, 2), Add, lit(1)));
        let input = frame(vec![
            decimal::fixture(
                Buffer::from(vec![10_i128, 20, 1_000_000_000_000_000]),
                DecimalDType::new(15, 2),
                Validity::AllValid,
            ),
            decimal::fixture(
                Buffer::from(vec![i256::MAX, i256::from_i128(1), i256::from_i128(2)]),
                DecimalDType::new(4, 2),
                Validity::AllValid,
            ),
        ]);
        let expected = price().evaluate(&input, context).unwrap_err();
        let actual = total().evaluate(&input, context).unwrap_err();
        assert!(
            actual.to_string().contains("declared precision"),
            "{actual}"
        );
        assert_eq!(expected.to_string(), actual.to_string());
        let input = frame(vec![
            decimal::fixture(
                Buffer::from(vec![12_i128, 23, -7]),
                DecimalDType::new(15, 2),
                Validity::AllValid,
            ),
            decimal::fixture(
                Buffer::from(vec![27_i128, -10, 8]),
                DecimalDType::new(4, 2),
                Validity::AllValid,
            ),
        ]);
        let mut expressions = [price(), total()];
        Expression::bind_projection_reuse(&mut expressions);
        assert_eq!(private_child(&expressions[1]).reuse_output, Some(0));
        let projected = expressions[0].evaluate(&input, context)?;
        assert_eq!(
            decimal::Leaf::bind(&projected).unwrap().values_type(),
            DecimalType::I128
        );
        let answer = expressions[1].evaluate_reusing(&input, context, &[projected])?;
        assert_eq!(
            decimal::Leaf::bind(&answer)
                .unwrap()
                .buffer::<i128>()
                .as_slice(),
            &[88 * 127, 77 * 90, 107 * 108]
        );
        let ty = col("x", 15, 2).dtype;
        let math = Arithmetic::bind(Subtract, &lit(1).dtype, &ty, &price().dtype)?.unwrap();
        let visits = std::cell::Cell::new(0);
        let result = math.emit(
            (&lit(1).dtype, &ty),
            (&price().dtype, Width::I64),
            2049,
            context,
            |row| {
                visits.set(row + 1);
                if row == 1 {
                    token.cancel();
                }
                Ok((Some(1), Some(21)))
            },
        );
        assert_eq!(visits.get(), 1024);
        Err::<(), _>(result.unwrap_err())
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
