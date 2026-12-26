use super::*;
use crate::{
    local_primitives::{
        native_relational_expression::{Kind, keys},
        result_batch,
    },
    resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    ArrayParts, IntoArray as _, VortexSessionExecute as _,
    arrays::{
        ConstantArray, Dict, DictArray, PrimitiveArray, StructArray, VarBin, VarBinArray,
        VarBinViewArray, dict::DictArraySlotsExt as _,
    },
    dtype::{DType, Nullability, PType},
    memory::HostMemorySessionExt as _,
    scalar::Scalar,
};

#[path = "native_relational_dictionary_expression_tests.rs"]
mod dictionary_tests;

#[path = "local_primitive_relational_token_tests.rs"]
mod token_tests;

#[test]
fn ordered_regex_literals_match_general_evaluation_without_overlap() {
    for (first, second) in [
        ("aa", "aa"),
        ("a", "ba"),
        ("猫", "猫"),
        ("ab", "a\nb"),
        ("λ", "\0"),
    ] {
        let pattern = format!(r"\A(?s:.*){first}(?s:.*){second}(?s:.*)\z");
        let general = regex::Regex::new(&pattern).unwrap();
        let test = ordered_literals(&pattern).unwrap();
        for text in [
            "",
            "aaa",
            "aaaa",
            "aba",
            "猫",
            "猫猫",
            "猫🐾猫",
            "a\n\nba",
            "ab\na\nb",
            "λ\0",
            "\0λ",
        ] {
            assert_eq!(test(text), general.is_match(text), "{pattern:?} {text:?}");
        }
    }
    for pattern in [
        r"\A(?s:.*)a(?s:.*)b(?s:.*)c(?s:.*)\z",
        r"\A(?s:.*)(?s:.*)b(?s:.*)\z",
        r"\A(?s:.*)a(?s:.*)(?s:.*)\z",
        r"\A(?s:.*)a.(?s:.*)b(?s:.*)\z",
        r"\A(?s:.*)a(?s:.*)b\?(?s:.*)\z",
        r"\A(?i)(?s:.*)a(?s:.*)b(?s:.*)\z",
        r"\A(?s:.*)a(?s:.*)b\z",
        r"\A(?s:.*)a(?s:.*)b|c(?s:.*)\z",
    ] {
        assert!(ordered_literals(pattern).is_none(), "{pattern:?}");
    }
}

fn functions() -> Vec<Function> {
    vec![
        Function::Lower,
        Function::Upper,
        Function::Trim,
        Function::Length,
        Function::ByteLength,
        Function::Regex(regex::Regex::new(r"\A(?s:.*)λ(?s:.*)東京(?s:.*)\z").unwrap()),
        Function::Regex(regex::Regex::new(r"(?i)λ|東京|\s$").unwrap()),
    ]
}

fn expression(function: Function, dtype: &DType) -> Expression {
    let output = match &function {
        Function::Length | Function::ByteLength => {
            DType::Primitive(PType::I64, dtype.nullability())
        }
        Function::Regex(_) => DType::Bool(dtype.nullability()),
        Function::ListLength => DType::Primitive(PType::U64, dtype.nullability()),
        Function::AlnumTokens => DType::List(
            DType::Utf8(Nullability::NonNullable).into(),
            dtype.nullability(),
        ),
        _ => DType::Utf8(dtype.nullability()),
    };
    let mut args = vec![Expression::new(dtype.clone(), Kind::Column("value".into()))];
    if let Function::Regex(regex) = &function {
        let pattern = Scalar::from(regex.as_str());
        args.push(Expression::new(
            pattern.dtype().clone(),
            Kind::Literal(pattern),
        ));
    }
    Expression::new(output, Kind::Function { function, args })
}

fn original(
    expression: &Expression,
    input: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let Kind::Function { function, args } = &expression.kind else {
        unreachable!()
    };
    let columns = args
        .iter()
        .map(|arg| keys(&arg.evaluate(input, context)?, context))
        .collect::<Result<Vec<_>>>()?;
    let mut scratch = context.memory().reserve(0)?;
    expression.build(input.len(), context, |row| {
        function.evaluate(&columns, row, &expression.dtype, &mut scratch)
    })
}

fn agrees(source: ArrayRef, function: Function, admitted: bool) {
    let expression = expression(function, source.dtype());
    check_expression(source, &expression, admitted);
}

fn check_expression(source: ArrayRef, expression: &Expression, admitted: bool) {
    let input = StructArray::from_fields(&[("value", source)])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = memory.snapshot().reserved_bytes;
            let expected = original(expression, &input, context);
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let actual = expression.evaluate(&input, context);
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.expression_prepared_utf8_batches, u64::from(admitted));
                if admitted && let Ok(actual) = &actual {
                    if let Some(dictionary) = actual.as_opt::<Dict>() {
                        assert!(
                            counts.expression_prepared_utf8_rows
                                <= dictionary.values().len() as u64
                        );
                        assert!(dictionary.values().len() < input.len());
                    } else {
                        assert_eq!(counts.expression_prepared_utf8_rows, input.len() as u64);
                    }
                }
            }
            assert_eq!(
                actual.as_ref().err().map(ToString::to_string),
                expected.as_ref().err().map(ToString::to_string),
                "expected UTF-8 batch admission = {admitted}"
            );
            if let (Ok(actual), Ok(expected)) = (actual, expected) {
                assert_eq!(actual.dtype(), expected.dtype());
                assert_eq!(actual.len(), expected.len());
                let mut execution = context.native_session().create_execution_ctx();
                for row in 0..input.len() {
                    assert_eq!(
                        result_batch::scalar(&actual, row, &mut execution)?,
                        result_batch::scalar(&expected, row, &mut execution)?
                    );
                }
            }
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    drop((input, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn character_slices_use_live_dictionary_values_and_preserve_invalid_bounds() {
    let words = VarBinViewArray::from_iter_nullable_str([
        Some("aλ東京z"),
        Some("another long string past inline"),
        Some(""),
        None,
    ])
    .into_array();
    let dict = DictArray::try_new(
        PrimitiveArray::from_option_iter(
            (0..2053).map(|i| [Some(1_u16), None, Some(0), Some(3), Some(2)][i % 5]),
        )
        .into_array(),
        words.clone(),
    )
    .unwrap()
    .into_array();
    let all_null = VarBinViewArray::from_iter_nullable_str([None::<&str>; 6]).into_array();
    for source in [words, dict.slice(1..2052).unwrap(), all_null] {
        for (function, args, admit) in [
            (Function::Left, vec![3_i64], true),
            (Function::Right, vec![2], true),
            (Function::Substr, vec![2, 2], true),
            (Function::Substr, vec![4, 0], true),
            (Function::Substr, vec![i64::MAX, i64::MAX], true),
            (Function::Substr, vec![0, 2], false),
            (Function::Left, vec![-1], false),
        ] {
            let mut expr = expression(function, source.dtype());
            let Kind::Function { args: columns, .. } = &mut expr.kind else {
                unreachable!()
            };
            columns.extend(args.into_iter().map(|i| {
                let value = Scalar::from(i);
                Expression::new(value.dtype().clone(), Kind::Literal(value))
            }));
            check_expression(source.clone(), &expr, admit);
        }
    }
}

#[test]
fn prepared_utf8_functions_match_scalar_owner_for_unicode_dictionary_slices_and_constants() {
    let long = "  λ東京İß\0ΣΟΣe\u{301}  ".repeat(119);
    let domain = VarBinViewArray::from_iter_nullable_str([
        Some(""),
        None,
        Some("  short\0 "),
        Some(long.as_str()),
        Some("\u{2003}İßΣΟΣ\u{2003}"),
    ])
    .into_array();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_option_iter([
            Some(3u8),
            None,
            Some(1),
            Some(4),
            Some(0),
            Some(3),
            Some(2),
        ])
        .into_array(),
        domain.clone(),
    )
    .unwrap()
    .into_array();
    for source in [
        domain.clone(),
        dictionary.clone(),
        dictionary.slice(1..6).unwrap(),
        domain.slice(0..0).unwrap(),
        domain.slice(1..2).unwrap(),
        ConstantArray::new(Scalar::from("  İßΣΟΣ\0  "), 2053).into_array(),
        VarBinArray::from(vec!["  outlined text beyond inline width  ", "\n東京\t"]).into_array(),
    ] {
        for function in functions() {
            agrees(source.clone(), function, true);
        }
    }
    // Binary byte length is still supported by its existing scalar owner.
    agrees(
        VarBinArray::from(vec![Some(&b"\xff\0"[..]), None]).into_array(),
        Function::ByteLength,
        false,
    );
}

#[test]
fn prepared_utf8_preserves_unreferenced_domain_and_observed_code_errors() {
    let binary = VarBinArray::from(vec![&b"valid"[..], &b"\xff"[..]]);
    let slots = binary.slots().iter().cloned().collect();
    let domain = VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        2,
        binary.into_data(),
        slots,
    ))
    .unwrap()
    .into_array();
    let unreferenced = DictArray::try_new(PrimitiveArray::from_iter([0u8]).into_array(), domain)
        .unwrap()
        .into_array();
    for function in functions() {
        agrees(unreferenced.clone(), function, false);
    }
    for codes in [
        PrimitiveArray::from_iter([0u64, u64::MAX]).into_array(),
        PrimitiveArray::from_iter([0i64, -1]).into_array(),
        PrimitiveArray::from_iter([0u8, 2]).into_array(),
    ] {
        let source = DictArray::try_new(
            codes,
            VarBinViewArray::from_iter_str(["good", "unused"]).into_array(),
        )
        .unwrap()
        .into_array();
        for function in functions() {
            agrees(source.clone(), function, true);
        }
    }
}

#[test]
fn prepared_utf8_output_does_not_retain_source_credits_after_session_close() {
    for function in functions() {
        let producer = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let receiver = ResidentVortexSession::new(1 << 20, 1).unwrap();
        let producer_memory = producer.memory().clone();
        let receiver_memory = receiver.memory().clone();
        let source = producer
            .with_native_execution_context(&CancellationToken::default(), |context| {
                result_batch::build_column(
                    &DType::Utf8(Nullability::Nullable),
                    3,
                    &context.native_session().host_allocator(),
                    |row| {
                        Ok(if row == 1 {
                            Value::Null
                        } else {
                            Value::Text("  λ東京İß\0ΣΟΣ  ".into())
                        })
                    },
                )
            })
            .unwrap();
        let expression = expression(function, source.dtype());
        let input = StructArray::from_fields(&[("value", source)])
            .unwrap()
            .into_array();
        let (output, expected) = receiver
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let expected = original(&expression, &input, context)?;
                let mut execution = context.native_session().create_execution_ctx();
                let expected = (0..3)
                    .map(|row| result_batch::scalar(&expected, row, &mut execution))
                    .collect::<Result<Vec<_>>>()?;
                Ok((expression.evaluate(&input, context)?, expected))
            })
            .unwrap();
        drop((input, producer));
        assert_eq!(producer_memory.snapshot().reserved_bytes, 0);
        let retained = output.slice(0..3).unwrap();
        drop(output);
        drop(receiver);
        assert!(receiver_memory.snapshot().reserved_bytes > 0);
        let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
        for (row, expected) in expected.into_iter().enumerate() {
            assert_eq!(
                result_batch::scalar(&retained, row, &mut execution).unwrap(),
                expected
            );
        }
        drop((retained, execution));
        assert_eq!(receiver_memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn prepared_utf8_regex_preserves_the_null_pattern_argument() {
    let source =
        VarBinViewArray::from_iter_nullable_str([Some("λ"), None, Some("東京")]).into_array();
    let mut expression = expression(
        Function::Regex(regex::Regex::new("").unwrap()),
        source.dtype(),
    );
    let Kind::Function { args, .. } = &mut expression.kind else {
        unreachable!()
    };
    let pattern = Scalar::null(DType::Utf8(Nullability::Nullable));
    args[1] = Expression::new(pattern.dtype().clone(), Kind::Literal(pattern));
    let input = StructArray::from_fields(&[("value", source)])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let expected = original(&expression, &input, context)?;
            let actual = expression.evaluate(&input, context)?;
            let mut execution = context.native_session().create_execution_ctx();
            for row in 0..3 {
                let value = result_batch::scalar(&actual, row, &mut execution)?;
                assert!(value.is_null());
                assert_eq!(value, result_batch::scalar(&expected, row, &mut execution)?);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn prepared_utf8_memory_refusal_cancellation_and_fresh_retry_release_credits() {
    let source = VarBinViewArray::from_iter_str(["  retained λ  "]).into_array();
    let expression = expression(Function::Trim, source.dtype());
    let input = StructArray::from_fields(&[("value", source.clone())])
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let columns = [keys(&source, context)?];
            let Kind::Function { function, .. } = &expression.kind else {
                unreachable!()
            };
            let before = memory.snapshot();
            let hold = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            let held = memory.snapshot().reserved_bytes;
            assert!(
                function
                    .evaluate_prepared(&expression, &columns, 1, context)
                    .is_err()
            );
            assert_eq!(memory.snapshot().reserved_bytes, held);
            drop(hold);
            drop(expression.evaluate(&input, context)?);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
    let cancellation = CancellationToken::default();
    cancellation.cancel();
    assert!(
        session
            .with_native_execution_context(&cancellation, |context| expression
                .evaluate(&input, context))
            .is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
