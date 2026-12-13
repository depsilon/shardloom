//! A literal's payload credit must survive independently of its bound plan.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_core::{ColumnRef, ComparisonOp, ExprId, decimal128_dtype};
use vortex::array::scalar::ScalarValue as NativeValue;

fn literal_comparison(dtype: LogicalDType, value: ScalarValue) -> Input {
    let id = || ExprId::new("comparison").unwrap();
    let column = Input::column(id(), ColumnRef::new("key").unwrap());
    Input::new(
        id(),
        ExpressionKind::Compare {
            left: Box::new(Input::literal(id(), value)),
            op: ComparisonOp::Eq,
            right: Box::new(Input::try_cast(id(), column, dtype)),
        },
    )
}

#[test]
fn native_cast_comparison_literals_admit_scratch_and_retain_only_binary_payloads() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let fields = [("key".to_owned(), DType::Utf8(Nullability::Nullable))];
    let decimal = decimal128_dtype(24, 2);
    let bind = |dtype, literal| {
        Binder::new(&session)?.expression(&literal_comparison(dtype, literal), &fields, 0)
    };
    // The text fits in the session but the temporary decimal parsing budget
    // does not. A valid coefficient must not be parsed outside admission.
    let large = format!("{}1.00", "0".repeat(1 << 17));
    let result = bind(decimal.clone(), ScalarValue::Utf8(large));
    let error = result.err().expect("decimal binding must reserve scratch");
    assert!(error.to_string().contains("memory reservation denied"));
    assert_eq!(memory.snapshot().denied_reservations, 1);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    for value in [
        ScalarValue::Float64(1.0),
        ScalarValue::Utf8("1.000".into()),
        ScalarValue::Utf8("invalid".into()),
        ScalarValue::Utf8("12345678901234567890123.00".into()),
    ] {
        assert!(bind(decimal.clone(), value).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
    let expression = bind(decimal, ScalarValue::UInt64(u64::MAX)).unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    drop(expression);
    let expression = bind(LogicalDType::Binary, ScalarValue::Utf8("東".into())).unwrap();
    let Kind::Compare(left, _, _) = &expression.kind else {
        panic!("comparison")
    };
    let Kind::Literal(scalar) = &left.kind else {
        panic!("binary literal")
    };
    let Some(NativeValue::Binary(bytes)) = scalar.value() else {
        panic!("literal bytes")
    };
    let retained = bytes.clone();
    drop((expression, session));
    assert_eq!(retained.as_slice(), "東".as_bytes());
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn native_flat_literal_payload_retains_credit_after_binding_owner_drops() {
    for source in [
        ScalarValue::Utf8("owned literal Ω".into()),
        ScalarValue::Binary(vec![0, 255, 1, 128]),
        ScalarValue::Utf8(String::new()),
        ScalarValue::Binary(Vec::new()),
    ] {
        let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let mut binder = Binder::new(&session).unwrap();
        let expression = binder.literal_expression(&source).unwrap();
        let Kind::Literal(scalar) = &expression.kind else {
            panic!("bound literal");
        };
        let bytes = match scalar.value().unwrap() {
            NativeValue::Utf8(value) => value.inner().clone(),
            NativeValue::Binary(value) => value.clone(),
            _ => panic!("flat payload"),
        };
        let expected = bytes.as_slice().to_vec();
        let clone = bytes.clone();
        drop((expression, binder));
        drop(session);
        assert!(
            memory.snapshot().reserved_bytes > 0,
            "literal payload lost credit: {source:?}"
        );
        assert_eq!(bytes.as_slice(), expected);
        drop(bytes);
        assert!(memory.snapshot().reserved_bytes > 0);
        assert_eq!(clone.as_slice(), expected);
        drop(clone);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
