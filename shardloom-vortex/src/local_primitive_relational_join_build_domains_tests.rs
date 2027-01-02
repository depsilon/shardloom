//! A build restriction owns one selection and no durable dictionary identity.
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_core::ColumnRef;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    IntoArray as _,
    arrays::{DictArray, PrimitiveArray, StructArray, VarBinViewArray},
};

fn domains() -> Domains {
    Domains(
        ["a", "b"]
            .map(|name| ProbeRuntimeFilter {
                probe_columns: vec![name.into()],
                empty_build: false,
                membership: None,
                key_predicate: Some(PredicateExpr::InList {
                    column: ColumnRef::new(name).unwrap(),
                    values: vec![StatValue::Utf8("keep".into())],
                    negated: false,
                }),
            })
            .into(),
    )
}

fn batch(rotated: bool, last: u8) -> ArrayRef {
    let column = |codes: [Option<u8>; 10]| {
        let labels = if rotated {
            ["skip", "keep"]
        } else {
            ["keep", "skip"]
        };
        let values = VarBinViewArray::from_iter_str(labels).into_array();
        let keys = PrimitiveArray::from_option_iter(codes);
        DictArray::try_new(keys.into_array(), values)
            .unwrap()
            .into_array()
            .slice(1..9)
            .unwrap()
    };
    // Both boundary rows are outside the supplied slice. The final
    // in-slice row fails the first column and must still validate the second.
    let a = column([
        None,
        Some(0),
        Some(1),
        None,
        Some(0),
        Some(1),
        Some(0),
        Some(1),
        Some(1),
        None,
    ]);
    let b = column([
        None,
        Some(0),
        Some(0),
        Some(0),
        None,
        Some(1),
        Some(0),
        Some(1),
        Some(last),
        None,
    ]);
    StructArray::from_fields(&[("a", a), ("b", b)])
        .unwrap()
        .into_array()
}

#[test]
fn dictionary_build_rebinds_slices_checks_both_fields_and_returns_credit() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let domains = domains();
    let token = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&token, |context| {
        let before = memory.snapshot();
        for (rotated, expected) in [(false, 2), (true, 3), (false, 2)] {
            let page = batch(rotated, 1);
            let blocked = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            let original = domains.select(page.clone(), context)?;
            assert!(ArrayRef::ptr_eq(&original, &page));
            drop(blocked);
            let filtered = domains.select(page, context)?;
            assert_eq!(filtered.len(), expected);
            for name in ["a", "b"] {
                let column = logical_field_from_native_array(&filtered, name)?;
                let KeyColumn::Variable(column) = keys(&column, context)? else {
                    panic!("expected text");
                };
                for row in 0..expected {
                    assert_eq!(column.utf8_at(row)?, Some("keep"));
                }
            }
            drop(filtered);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
        }

        let invalid = batch(false, 2);
        let original = domains.select(invalid.clone(), context)?;
        assert!(ArrayRef::ptr_eq(&original, &invalid));
        let b = logical_field_from_native_array(&original, "b")?;
        let error = native_payload::validate_selection(&b, None, b.dtype(), context).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("dictionary code exceeds its value domain"),
            "{error}"
        );
        token.cancel();
        assert!(matches!(
            domains.select(invalid, context),
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        Ok(())
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            assert_eq!(domains.select(batch(false, 1), context)?.len(), 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
