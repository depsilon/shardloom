//! Verify the same bound expression as a selection and a nullable result.
use super::*;
use crate::native_provider_memory::decimal;
use vortex::{
    array::{arrays::DecimalArray, dtype::i256},
    buffer::Buffer,
};

fn dec(name: &str, width: u8, scale: i8) -> Expression {
    Expression::new(
        DType::Decimal(DecimalDType::new(width, scale), Nullability::Nullable),
        Kind::Column(name.into()),
    )
}

fn bounds() -> Expression {
    binary(
        comparison(decimal_literal(-30, 3), ComparisonOp::Lt, dec("x", 9, 2)),
        BinaryOp::And,
        comparison(decimal_literal(70, 3), ComparisonOp::GtEq, dec("x", 9, 2)),
    )
}

fn condition() -> Expression {
    binary(
        cmp("gate", ComparisonOp::Gt, 3, true, false),
        BinaryOp::And,
        binary(
            bounds(),
            BinaryOp::And,
            comparison(dec("y", 18, 0), ComparisonOp::Lt, lit(1)),
        ),
    )
}

#[test]
fn conjunction_reuses_each_live_coefficient_but_preserves_projected_unknowns() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    for rows in [0, 1, 7, 8, 63, 64, 65, 131, 2049] {
        let x = [
            None,
            Some(-4_i32),
            Some(-3),
            Some(-2),
            Some(6),
            Some(7),
            Some(8),
        ];
        let y = [Some(-10_i64), Some(0), None, Some(1)];
        let number = |i: usize| (i % 13 != 7).then_some(i64::try_from(i % 11).unwrap());
        let len = rows + 5;
        let input = batch(&[
            (
                "gate",
                PrimitiveArray::from_option_iter((0..len).map(number)).into_array(),
            ),
            (
                "x",
                DecimalArray::from_option_iter(
                    x.into_iter().cycle().take(len),
                    DecimalDType::new(9, 2),
                )
                .into_array(),
            ),
            (
                "y",
                DecimalArray::from_option_iter(
                    y.into_iter().cycle().take(len),
                    DecimalDType::new(18, 0),
                )
                .into_array(),
            ),
        ])
        .slice(5..len)
        .unwrap();
        let expected = (5..len)
            .map(|i| {
                and(
                    number(i).map(|n| n > 3),
                    and(
                        x[i % x.len()].map(|n| (-2..=7).contains(&n)),
                        y[i % y.len()].map(|n| n < 1),
                    ),
                )
            })
            .collect::<Vec<_>>();
        let expression = condition();
        assert!(expression.filter_recipe().is_none());
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                #[cfg(debug_assertions)]
                let capture =
                    crate::local_primitives::native_relational_observation::Session::start();
                let selected = expression.filter_mask(&input, context)?;
                #[cfg(debug_assertions)]
                {
                    let work = capture.finish();
                    let live = (5..len)
                        .flat_map(|i| [x[i % x.len()].is_some(), y[i % y.len()].is_some()])
                        .filter(|v| *v)
                        .count();
                    assert_eq!(work.predicate_ordered_segments, 3);
                    assert_eq!(work.predicate_decimal_visits, live as u64);
                    assert_eq!(work.predicate_paired_bounds, 1);
                    assert_eq!(work.predicate_boolean_rows, 0);
                    assert_eq!(work.predicate_compile_attempts, 0);
                }
                let mut execution = context.native_session().create_execution_ctx();
                let output = expression
                    .evaluate(&input, context)?
                    .execute::<BoolArray>(&mut execution)
                    .unwrap();
                let valid = output
                    .validity()
                    .unwrap()
                    .execute_mask(rows, &mut execution)
                    .unwrap();
                for (row, &wanted) in expected.iter().enumerate() {
                    assert_eq!(selected.value(row), wanted == Some(true));
                    assert_eq!(
                        valid
                            .value(row)
                            .then(|| output.bit_buffer_view().value(row)),
                        wanted
                    );
                }
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn required_intermediate_keeps_its_null_check_before_the_next_column() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let mut required = bounds();
    required.dtype = DType::Bool(Nullability::NonNullable);
    let expression = binary(
        required,
        BinaryOp::And,
        comparison(dec("y", 18, 0), ComparisonOp::Gt, lit(0)),
    );
    let input = batch(&[
        (
            "x",
            DecimalArray::from_option_iter([None::<i32>], DecimalDType::new(9, 2)).into_array(),
        ),
        (
            "y",
            DecimalArray::from_option_iter([Some(0_i64)], DecimalDType::new(18, 0)).into_array(),
        ),
    ]);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            assert!(ordered_mask(&expression, &input, context)?.is_none());
            let error = expression.filter_mask(&input, context).unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("null in a nonnullable output column"),
                "{error}"
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn empty_selection_still_validates_columns_in_original_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let term = |name: &str| comparison(dec(name, 2, 0), ComparisonOp::Gt, lit(0));
    let make = |first: &str, second: &str| {
        binary(
            cmp("gate", ComparisonOp::Gt, 8, true, false),
            BinaryOp::And,
            binary(term(first), BinaryOp::And, term(second)),
        )
    };
    let raw = |visible: bool| {
        let mut a = vec![1_i128; 129];
        a[100] = 100;
        let mut b = vec![i256::from_i128(1); 129];
        b[2] = i256::MAX;
        let dtype = DecimalDType::new(2, 0);
        batch(&[
            (
                "gate",
                PrimitiveArray::from_option_iter([Some(0_i64); 129]).into_array(),
            ),
            (
                "late",
                decimal::fixture(
                    Buffer::from(a),
                    dtype,
                    Validity::from_iter((0..129).map(|i| i != 100 || visible)),
                ),
            ),
            (
                "early",
                decimal::fixture(Buffer::from(b), dtype, Validity::AllValid),
            ),
        ])
    };
    let input = raw(true);
    for (expr, source, message) in [
        (make("late", "early"), &input, "declared precision"),
        (make("early", "late"), &input, "signed 128-bit storage"),
        (make("late", "early"), &raw(false), "signed 128-bit storage"),
    ] {
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let original = expr.evaluate(source, context).unwrap_err();
                let selected = expr.filter_mask(source, context).unwrap_err();
                assert!(selected.to_string().contains(message), "{selected}");
                assert_eq!(selected.to_string(), original.to_string());
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn contradictory_bounds_cannot_discard_an_invalid_live_coefficient() {
    let expression = binary(
        comparison(dec("x", 2, 0), ComparisonOp::Gt, lit(10)),
        BinaryOp::And,
        comparison(dec("x", 2, 0), ComparisonOp::Lt, lit(0)),
    );
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    for visible in [false, true] {
        let input = batch(&[(
            "x",
            decimal::fixture(
                Buffer::from(vec![12_i128, 0, -5, 100]),
                DecimalDType::new(2, 0),
                Validity::from_iter([true, true, true, visible]),
            ),
        )]);
        let selected = session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                expression.filter_mask(&input, context)
            });
        if visible {
            assert!(
                selected
                    .unwrap_err()
                    .to_string()
                    .contains("declared precision")
            );
        } else {
            assert_eq!(selected.unwrap().true_count(), 0);
        }
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn ordered_mask_is_credited_declines_nonexact_work_and_releases_on_failure() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let rows = 4097_usize;
    let input = batch(&[
        (
            "gate",
            PrimitiveArray::from_option_iter(std::iter::repeat_n(Some(4_i64), rows)).into_array(),
        ),
        (
            "x",
            DecimalArray::from_option_iter(
                std::iter::repeat_n(Some(7_i32), rows),
                DecimalDType::new(9, 2),
            )
            .into_array(),
        ),
        (
            "y",
            DecimalArray::from_option_iter(
                (0..rows).map(|i| Some(i64::from(i % 2 == 1))),
                DecimalDType::new(18, 0),
            )
            .into_array(),
        ),
    ]);
    let memory = session.memory();
    let expr = condition();
    let run = || {
        session.with_native_execution_context(&CancellationToken::default(), |context| {
            expr.filter_mask(&input, context)
        })
    };
    let occupied = memory.reserve(1 << 20).unwrap();
    assert!(run().is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 1 << 20);
    drop(occupied);
    let token = CancellationToken::default();
    assert!(
        session
            .with_native_execution_context(&token, |context| {
                token.cancel();
                expr.filter_mask(&input, context)
            })
            .is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let result = run().unwrap();
    let held = memory.snapshot().reserved_bytes;
    assert!(held >= rows.div_ceil(8) as u64);
    let copy = result.clone();
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, held);
    assert_eq!(copy.true_count(), 2049);
    drop(copy);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let other = || comparison(dec("y", 18, 0), ComparisonOp::Gt, lit(1));
            let inexact = comparison(dec("x", 9, 2), ComparisonOp::Gt, decimal_literal(71, 3));
            for ordinary in [
                binary(bounds(), BinaryOp::Or, other()),
                binary(inexact, BinaryOp::And, other()),
                binary(divided_compare(), BinaryOp::And, other()),
                not(condition()),
            ] {
                assert!(ordered_mask(&ordinary, &input, context)?.is_none());
            }
            Ok(())
        })
        .unwrap();
}
