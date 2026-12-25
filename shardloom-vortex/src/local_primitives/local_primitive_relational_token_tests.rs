//! Native token output preserves parent validity, codes, order and ownership.

use super::*;

fn fixture(source: ArrayRef) -> (Expression, ArrayRef) {
    let expression = expression(Function::AlnumTokens, source.dtype());
    let input = StructArray::from_fields(&[("value", source)])
        .unwrap()
        .into_array();
    (expression, input)
}

#[test]
fn selected_dictionary_tokens_and_sliced_constants_survive_their_inputs() {
    let domain = VarBinViewArray::from_iter_nullable_str([
        Some("Cat 2-cat\0é猫Z"),
        None,
        Some(""),
        Some("..."),
    ])
    .into_array();
    let source = DictArray::try_new(
        PrimitiveArray::from_option_iter([
            Some(3u8),
            Some(0),
            None,
            Some(1),
            Some(2),
            Some(3),
            Some(0),
        ])
        .into_array(),
        domain,
    )
    .unwrap()
    .into_array()
    .slice(1..7)
    .unwrap();
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let (expression, input) = fixture(source);
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            expression.evaluate(&input, ctx)
        })
        .unwrap();
    let null = Scalar::null(expression.dtype.clone());
    let terms = |values: &[&'static str]| {
        Scalar::list(
            DType::Utf8(Nullability::NonNullable),
            values.iter().map(|&text| Scalar::from(text)).collect(),
            Nullability::Nullable,
        )
    };
    let constant = ConstantArray::new(Scalar::from("Hi 482!"), 4).into_array();
    let (kernel, repeated) = fixture(constant.slice(1..3).unwrap());
    let other = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            kernel.evaluate(&repeated, ctx)
        })
        .unwrap();
    drop((session, input, repeated));
    assert!(memory.snapshot().reserved_bytes > 0);
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    let words = terms(&["Cat", "2", "cat", "Z"]);
    for (row, expected) in [
        words.clone(),
        null.clone(),
        null,
        terms(&[]),
        terms(&[]),
        words,
    ]
    .into_iter()
    .enumerate()
    {
        assert_eq!(
            output.execute_scalar(row, &mut execution).unwrap(),
            expected
        );
    }
    for row in 0..2 {
        assert_eq!(
            other.execute_scalar(row, &mut execution).unwrap(),
            Scalar::list(
                DType::Utf8(Nullability::NonNullable),
                vec![Scalar::from("Hi"), Scalar::from("482")],
                Nullability::NonNullable
            ),
        );
    }
    drop((execution, output, other));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn charged_token_buffer_refusal_and_cancel_release_every_owner() {
    let wide = "abc+".repeat(40_000);
    let source = VarBinViewArray::from_iter_str([wide.as_str()]).into_array();
    let (expr, input) = fixture(source);
    let session = ResidentVortexSession::new(256 << 10, 1).unwrap();
    let memory = session.memory().clone();
    let outcome = session.with_native_execution_context(&CancellationToken::default(), |ctx| {
        expr.evaluate(&input, ctx)
    });
    assert!(outcome.is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let (expr, input) = fixture(VarBinViewArray::from_iter_str(["Hi"]).into_array());
    let cancel = CancellationToken::default();
    assert!(
        session
            .with_native_execution_context(&cancel, |ctx| {
                cancel.cancel();
                expr.evaluate(&input, ctx)
            })
            .is_err()
    );
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    let retained = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            expr.evaluate(&input, ctx)
        })
        .unwrap();
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn tokenization_validates_the_full_prepared_utf8_domain() {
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
    let source = DictArray::try_new(PrimitiveArray::from_iter([0u8]).into_array(), domain)
        .unwrap()
        .into_array();
    let (expr, input) = fixture(source);
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    assert!(
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                expr.evaluate(&input, ctx)
            })
            .is_err()
    );
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn length_owns_only_the_counts_when_the_token_input_drops() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let text = "x ".repeat(16_384);
    let (tokens, input) = fixture(
        VarBinViewArray::from_iter_nullable_str([Some(text.as_str()), None, Some("")]).into_array(),
    );
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let words = tokens.evaluate(&input, ctx)?;
            let length = expression(Function::ListLength, words.dtype());
            let batch = StructArray::from_fields(&[("value", words)])
                .unwrap()
                .into_array();
            assert!(memory.snapshot().reserved_bytes > 128 * 1024);
            length.evaluate(&batch, ctx)
        })
        .unwrap();
    drop((session, input));
    let retained = memory.snapshot().reserved_bytes;
    assert!((24..4096).contains(&retained), "held bytes {retained}");
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    for (row, expected) in [Some(16384u64), None, Some(0)].into_iter().enumerate() {
        let value = output.execute_scalar(row, &mut execution).unwrap();
        assert_eq!(value.as_primitive().as_::<u64>(), expected);
    }
    drop((execution, output));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
