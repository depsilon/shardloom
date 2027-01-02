//! Compare the folded equality set with individual, ordered comparisons.
use super::*;
use crate::local_primitives::native_relational_expression::Completed;
use crate::{local_primitives::result_batch, resident_session::ResidentVortexSession};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{DictArray, PrimitiveArray, StructArray, VarBinViewArray},
    dtype::Nullability::Nullable,
    scalar::Scalar,
};

fn literal(value: Scalar) -> Expression {
    Expression::new(value.dtype().clone(), Kind::Literal(value))
}

fn term(name: &str, start: i64, expected: Option<&'static str>, reverse: bool) -> Expression {
    let mut key = Expression::new(DType::Utf8(Nullable), Kind::Column(name.to_owned()));
    if start != -1 {
        key = Expression::new(
            DType::Utf8(Nullable),
            Kind::Function {
                function: Function::Substr,
                args: vec![
                    key,
                    literal(Scalar::from(start)),
                    literal(Scalar::from(2_i64)),
                ],
            },
        );
    }
    let value = literal(expected.map_or_else(|| Scalar::null(DType::Utf8(Nullable)), Scalar::from));
    let (left, right) = if reverse { (value, key) } else { (key, value) };
    Expression::new(
        DType::Bool(Nullable),
        Kind::Compare(Box::new(left), ComparisonOp::Eq, Box::new(right)),
    )
}

fn or(a: Expression, b: Expression) -> Expression {
    Expression::new(
        DType::Bool(Nullable),
        Kind::Binary(Box::new(a), BinaryOp::Or, Box::new(b)),
    )
}

fn expression(start: i64, null: bool) -> Expression {
    or(
        or(
            term("v", start, Some("日λ"), true),
            term("v", start, Some("a"), false),
        ),
        or(
            term("v", start, Some("日λ"), false),
            term("v", start, (!null).then_some(""), true),
        ),
    )
}

fn data() -> ArrayRef {
    let domain = VarBinViewArray::from_iter_nullable_str([
        Some("日λ字"),
        Some("a"),
        Some("other"),
        Some(""),
        None,
        Some("日λ"),
    ])
    .into_array();
    let codes = PrimitiveArray::from_option_iter((0..2053).map(|i| {
        [
            Some(0_u8),
            Some(1),
            None,
            Some(3),
            Some(2),
            Some(4),
            Some(5),
        ][i % 7]
    }))
    .into_array();
    let dict = DictArray::try_new(codes, domain)
        .unwrap()
        .into_array()
        .slice(1..2051)
        .unwrap();
    StructArray::from_fields(&[("v", dict)])
        .unwrap()
        .into_array()
}

#[test]
fn repeated_text_equality_keeps_three_valued_logic_dictionary_slices_and_order() {
    let source = data();
    let session = ResidentVortexSession::new(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let initial = memory.snapshot().reserved_bytes;
            for start in [-1, 1, 2] {
                for null in [false, true] {
                    let expr = expression(start, null);
                    #[cfg(debug_assertions)]
                    let work =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let actual = expr.evaluate(&source, context)?;
                    #[cfg(debug_assertions)]
                    {
                        let counts = work.finish();
                        assert_eq!(counts.expression_text_membership_batches, 1);
                        assert_eq!(
                            counts.expression_prepared_utf8_batches,
                            u64::from(start != -1)
                        );
                    }
                    let mut execution = context.native_session().create_execution_ctx();
                    let view = |s: &str| {
                        s.chars()
                            .skip(usize::try_from(start - 1).unwrap_or(0))
                            .take(2)
                            .collect::<String>()
                    };
                    for row in 0..source.len() {
                        let raw = [
                            Some("a"),
                            None,
                            Some(""),
                            Some("other"),
                            None,
                            Some("日λ"),
                            Some("日λ字"),
                        ][row % 7];
                        let expected = raw.and_then(|v| {
                            let value = if start == -1 { v.to_owned() } else { view(v) };
                            match value.as_str() {
                                "日λ" | "a" => Some(true),
                                _ if null => None,
                                "" => Some(true),
                                _ => Some(false),
                            }
                        });
                        let actual = result_batch::scalar(&actual, row, &mut execution)?;
                        assert_eq!(actual.as_bool().value(), expected, "{row} {start} {null}");
                    }
                }
            }
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn membership_declines_different_inputs_partial_reuse_and_unbounded_programs() {
    let a = || term("v", 1, Some("a"), false);
    assert!(Alternatives::bind(&or(a(), term("w", 1, Some("b"), false))).is_none());
    assert!(Alternatives::bind(&or(a(), term("v", 2, Some("b"), false))).is_none());
    let tree = |n| (1..n).fold(a(), |expr, _| or(expr, a()));
    assert!(Alternatives::bind(&tree(LIMIT)).is_some());
    assert!(Alternatives::bind(&tree(LIMIT + 1)).is_none());
    let mut reused = a();
    reused.reuse_output = Some(0);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            assert!(
                evaluate(
                    &or(a(), reused),
                    &data(),
                    context,
                    Some(&Completed::Dense(&[]))
                )?
                .is_none()
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn invalid_offset_stays_lazy_and_failed_or_cancelled_evaluation_releases_credit() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let input = data();
    let cancelled = session.with_native_execution_context(&token, |context| {
        let before = context.memory().snapshot().reserved_bytes;
        let expr = expression(0, false);
        let err = expr.evaluate(&input, context).unwrap_err();
        assert!(err.to_string().contains("1-based positive start"), "{err}");
        let empty = input.slice(0..0).unwrap();
        assert_eq!(expr.evaluate(&empty, context)?.len(), 0);
        let limit = context.memory().snapshot().limit_bytes;
        let pressure = context.memory().reserve(limit - before - 1)?;
        assert!(expression(1, false).evaluate(&input, context).is_err());
        drop(pressure);
        assert_eq!(context.memory().snapshot().reserved_bytes, before);
        token.cancel();
        expression(1, false).evaluate(&input, context).map(|_| ())
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
