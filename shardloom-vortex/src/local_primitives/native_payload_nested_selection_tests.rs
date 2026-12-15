//! A discarded field must have the same observable failures as a copied field.
use super::validation_tests::record;
use super::*;
use crate::local_primitives::native_local_selection::Take;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::arrays::{
    BoolArray, ConstantArray, ListViewArray, VarBinArray, VarBinViewArray,
};

fn compare(
    column: &ArrayRef,
    selection: &Take,
    prove: bool,
    reason: Option<&str>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let (source, indices) = selection.parts(column, context)?;
    let before = context.memory().snapshot().reserved_bytes;
    let expected = take(&source, indices, column.dtype(), context)
        .map(drop)
        .map_err(|err| err.to_string());
    assert_eq!(context.memory().snapshot().reserved_bytes, before);
    #[cfg(debug_assertions)]
    let obs = super::super::native_relational_observation::Session::start();
    let actual = validate_selection(&source, indices, column.dtype(), context)
        .map_err(|err| err.to_string());
    assert_eq!(actual, expected);
    if let Some(reason) = reason {
        let error = actual.unwrap_err();
        assert!(error.contains(reason), "{error}");
    } else {
        actual.unwrap();
    }
    assert_eq!(context.memory().snapshot().reserved_bytes, before);
    #[cfg(debug_assertions)]
    {
        let counts = obs.finish();
        let count = selection.len() as u64;
        assert_eq!(
            counts.payload_validation_nested_gather_rows,
            if prove { 0 } else { count }
        );
        assert_eq!(
            counts.payload_validation_nested_proved_rows,
            if prove { count } else { 0 }
        );
    }
    #[cfg(not(debug_assertions))]
    let _ = prove;
    Ok(())
}

#[test]
fn checked_nested_selection_keeps_list_and_record_masks_and_repeated_positions() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let mask = Validity::from_iter([true, false, true, true]);
            let elements =
                PrimitiveArray::from_option_iter([Some(1i64), None, Some(3), Some(4), Some(5)])
                    .into_array();
            let list = ListViewArray::try_new(
                elements,
                PrimitiveArray::from_iter([2u32, 0, 1, 5]).into_array(),
                PrimitiveArray::from_iter([2i16, 4, 3, 0]).into_array(),
                mask.clone(),
                &mut execution,
            )
            .map_err(vortex_error)?
            .into_array();
            let scores = PrimitiveArray::from_option_iter([Some(0i64), Some(1), None, Some(-1)])
                .into_array();
            let labels = VarBinArray::from(vec!["α", "invisible", "more than twelve bytes", ""])
                .into_array()
                .execute::<VarBinViewArray>(&mut execution)
                .map_err(vortex_error)?
                .into_array();
            let detail = record(vec![("score", scores), ("label", labels)], mask.clone());
            let selected = Take::indexed(4, 2053, false, context, |i| {
                Ok(Some([3, 2, 1, 0, 2][i % 5]))
            })?;
            let gaps = Take::indexed(4, 4, true, context, |i| {
                Ok([Some(3), None, Some(2), Some(1)][i])
            })?;
            for column in [list, detail] {
                compare(&column, &selected, true, None, context)?;
                compare(&column, &gaps, false, None, context)?;
                let (_, indices) = selected.parts(&column, context)?;
                let shorter = column.slice(0..3).map_err(vortex_error)?;
                let err =
                    validate_selection(&shorter, indices, shorter.dtype(), context).unwrap_err();
                assert!(err.to_string().contains("source extent changed"));
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn resident_list_selection_uses_existing_coordinate_credit_and_obeys_cancellation() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let memory = session.memory().clone();
    let error = session
        .with_native_execution_context(&token, |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let column = ListViewArray::try_new(
                BoolArray::from_iter([Some(true), None, Some(false), Some(true)]).into_array(),
                PrimitiveArray::from_iter([1u64, 0, 1, 2]).into_array(),
                PrimitiveArray::from_iter([2u64, 4, 2, 1]).into_array(),
                Validity::NonNullable,
                &mut execution,
            )
            .map_err(vortex_error)?
            .into_array();
            let selected = Take::indexed(4, 65537, false, context, |i| Ok(Some(i % 4)))?;
            let (input, indices) = selected.parts(&column, context)?;
            let available = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
            let pressure = memory.reserve(available - (64 << 10))?;
            let before = memory.snapshot();
            validate_selection(&input, indices, column.dtype(), context)?;
            let after = memory.snapshot();
            assert_eq!(after.reserved_bytes, before.reserved_bytes);
            assert_eq!(after.denied_reservations, before.denied_reservations);
            drop(pressure);
            token.cancel();
            validate_selection(&input, indices, column.dtype(), context)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(not(debug_assertions))]
#[test]
fn selected_nested_views_keep_unvalidated_text_in_ordinary_selection_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let labels = VarBinViewArray::from_iter(
                [
                    Some(&b"bad\xff"[..]),
                    Some(b"ok"),
                    Some(b"bad outlined bytes \xfe"),
                    Some(b"safe"),
                ],
                DType::Utf8(Nullability::NonNullable),
            )
            .into_array();
            let field = record(vec![("label", labels.clone())], Validity::NonNullable);
            let masked = record(
                vec![("label", labels)],
                Validity::from_iter([false, true, false, true]),
            );
            let safe = Take::indexed(4, 3, false, context, |i| Ok(Some([3, 1, 1][i])))?;
            let bad = Take::indexed(4, 3, false, context, |i| Ok(Some([3, 2, 0][i])))?;
            compare(&field, &safe, false, None, context)?;
            compare(&field, &bad, false, Some("invalid utf-8"), context)?;
            compare(&masked, &bad, false, None, context)
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn checked_nested_selection_leaves_value_errors_and_deferred_storage_in_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let mask = Validity::from_iter([true, false, true, true]);
            let floats =
                PrimitiveArray::from_iter([f64::NAN, f64::INFINITY, 2.0, 3.0]).into_array();
            let detail = record(
                vec![
                    (
                        "flag",
                        BoolArray::from_iter([true, true, false, true]).into_array(),
                    ),
                    ("metric", floats.clone()),
                ],
                mask.clone(),
            );
            let list = ListViewArray::try_new(
                floats,
                PrimitiveArray::from_iter([0u8, 1, 2, 3]).into_array(),
                PrimitiveArray::from_iter([1u32; 4]).into_array(),
                mask.clone(),
                &mut execution,
            )
            .map_err(vortex_error)?
            .into_array();
            let safe = Take::indexed(4, 4, false, context, |i| Ok(Some([2, 1, 3, 2][i])))?;
            let bad = Take::indexed(4, 4, false, context, |i| Ok(Some([2, 1, 3, 0][i])))?;
            for field in [list, detail] {
                compare(&field, &safe, false, None, context)?;
                compare(&field, &bad, false, Some("finite"), context)?;
            }
            let deferred = record(
                vec![("count", ConstantArray::new(5i64, 4).into_array())],
                mask,
            );
            compare(&deferred, &safe, false, None, context)?;
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
