//! Discarded dictionaries owe the same errors, in order, as retained values.

use super::*;
use crate::{
    local_primitives::native_local_selection::Take, resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{
        Canonical,
        arrays::{DictArray, VarBinArray, VarBinViewArray},
    },
    layout::arrays::shared::{Shared, SharedArrayExt as _},
};

#[test]
fn selected_dictionary_verifies_codes_and_values_with_independent_nulls() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let columns = [
                VarBinViewArray::from_iter(
                    [
                        Some(&b"outlined value beyond 12 bytes"[..]),
                        None,
                        Some("é".as_bytes()),
                        Some(b""),
                    ],
                    DType::Utf8(Nullability::Nullable),
                )
                .into_array(),
                VarBinViewArray::from_iter_nullable_bin([
                    Some(&b"\0\xff"[..]),
                    None,
                    Some(&[0xff; 31]),
                    Some(b""),
                ])
                .into_array(),
            ];
            let positions = [5, 4, 1, 3, 2, 1, 3, 2, 4, 5];
            let selected = Take::indexed(6, 2063, false, context, |i| Ok(Some(positions[i % 10])))?;
            let gaps = Take::indexed(6, 8, true, context, |i| Ok((i != 2).then_some(i % 6)))?;
            let sparse = Take::indexed(6, 2, false, context, |i| Ok(Some(4 - i)))?;
            for values in columns {
                let labels = [Some(1_u8), Some(0), Some(1), None, Some(3), Some(2)];
                for codes in [
                    PrimitiveArray::from_option_iter(labels).into_array(),
                    PrimitiveArray::from_option_iter(labels.map(|code| code.map(i64::from)))
                        .into_array(),
                ] {
                    let dictionary = DictArray::try_new(codes, values.clone())
                        .unwrap()
                        .into_array();
                    for (selection, rows, proved) in [
                        (&selected, 2063, true),
                        (&gaps, 8, false),
                        (&sparse, 2, false),
                    ] {
                        let (source, indices) = selection.parts(&dictionary, context)?;
                        let before = memory.snapshot();
                        #[cfg(debug_assertions)]
                        let observation =
                            super::super::native_relational_observation::Session::start();
                        validate_selection(&source, indices, dictionary.dtype(), context)?;
                        #[cfg(debug_assertions)]
                        {
                            let counts = observation.finish();
                            let n = u64::try_from(rows).unwrap();
                            assert_eq!(
                                counts.payload_validation_dictionary_rows,
                                if proved { n } else { 0 }
                            );
                            assert_eq!(
                                counts.payload_validation_view_gather_rows,
                                if proved { 0 } else { n }
                            );
                            // Only three live entries. Neither a masked label nor a null code checks bytes.
                            let utf8 = matches!(values.dtype(), DType::Utf8(_));
                            assert_eq!(
                                counts.payload_validation_utf8_checks,
                                if utf8 && proved { 3 } else { 0 }
                            );
                        }
                        let output = take(&source, indices, dictionary.dtype(), context)?;
                        let mut exec = context.native_session().create_execution_ctx();
                        assert_eq!(output.len(), rows);
                        if proved {
                            for row in [0, 1, 2, 3, 4, 1024, 2062] {
                                let original = positions[row % positions.len()];
                                assert_eq!(
                                    output.execute_scalar(row, &mut exec).unwrap(),
                                    dictionary.execute_scalar(original, &mut exec).unwrap(),
                                );
                            }
                        } else if rows == 8 {
                            assert!(output.execute_scalar(2, &mut exec).unwrap().is_null());
                        }
                        drop(output);
                        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                        assert_eq!(
                            memory.snapshot().denied_reservations,
                            before.denied_reservations
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn selected_dictionary_rejects_invalid_live_codes_before_view_access() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let values = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
            for codes in [
                PrimitiveArray::from_iter([0_i64, -1, 1, 0]).into_array(),
                PrimitiveArray::from_iter([0_u64, u64::MAX, 1, 0]).into_array(),
                PrimitiveArray::from_iter([0_u8, 2, 1, 0]).into_array(),
            ] {
                let dictionary = DictArray::try_new(codes, values.clone())
                    .unwrap()
                    .into_array();
                for (positions, bad) in [
                    ([2, 0, 2, 3, 0], false),
                    ([2, 0, 2, 3, 1], true),
                    ([0, 2, 0, 2, 0], false),
                ] {
                    let take = Take::indexed(4, positions.len(), false, context, |i| {
                        Ok(Some(positions[i]))
                    })?;
                    let (source, indices) = take.parts(&dictionary, context)?;
                    let before = memory.snapshot().reserved_bytes;
                    let result = validate_selection(&source, indices, dictionary.dtype(), context);
                    if bad {
                        let error = result.unwrap_err().to_string();
                        assert!(
                            error.contains("dictionary code exceeds its value domain"),
                            "{error}"
                        );
                    } else {
                        result?;
                    }
                    assert_eq!(memory.snapshot().reserved_bytes, before);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn selected_dictionary_definite_null_codes_leave_shared_values_cold() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let codes = PrimitiveArray::from_option_iter([None::<u16>; 7]).into_array();
            let shared = Shared::new(VarBinArray::from(vec!["a", "b"]).into_array()).into_array();
            let dictionary = DictArray::try_new(codes, shared.clone())
                .unwrap()
                .into_array();
            let selected = Take::indexed(7, 37, false, context, |i| Ok(Some(6 - i % 7)))?;
            let (source, indices) = selected.parts(&dictionary, context)?;
            validate_selection(&source, indices, dictionary.dtype(), context)?;
            let mut computed = false;
            let mut execution = context.native_session().create_execution_ctx();
            shared
                .as_::<Shared>()
                .get_or_compute(|raw| {
                    computed = true;
                    raw.clone().execute::<Canonical>(&mut execution)
                })
                .unwrap();
            assert!(computed, "null codes must not open a deferred value domain");
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn selected_dictionary_coverage_declines_pressure_and_releases_on_cancellation() {
    use crate::local_primitives::native_row_coverage::RowCoverage;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let cancelled = session.with_native_execution_context(&token, |context| {
        let before = memory.snapshot();
        let occupied = memory.reserve(before.limit_bytes - before.reserved_bytes - 2048)?;
        assert!(RowCoverage::try_for_domain(8193, context)?.is_none());
        assert_eq!(
            memory.snapshot().denied_reservations,
            before.denied_reservations
        );
        drop(occupied);
        let covered = RowCoverage::try_for_domain(8193, context)?.unwrap();
        covered.mark(8192);
        assert!(covered.contains(8192) && !covered.contains(0));
        drop(covered);
        let dictionary = DictArray::try_new(
            PrimitiveArray::from_iter([0_u8, 1, 1, 0]).into_array(),
            VarBinViewArray::from_iter_str(["東京", "long text held out of line"]).into_array(),
        )
        .unwrap()
        .into_array();
        let selected = Take::indexed(4, 2049, false, context, |i| Ok(Some(i % 4)))?;
        let (source, indices) = selected.parts(&dictionary, context)?;
        let reserved = memory.snapshot().reserved_bytes;
        validate_selection(&source, indices, dictionary.dtype(), context)?;
        token.cancel();
        assert!(validate_selection(&source, indices, dictionary.dtype(), context).is_err());
        assert!(RowCoverage::try_for_domain(8193, context).is_err());
        assert_eq!(memory.snapshot().reserved_bytes, reserved);
        Ok(())
    });
    assert!(matches!(
        cancelled,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

// Raw unproved bytes are accepted by the provider in release builds only.
#[cfg(not(debug_assertions))]
#[test]
fn selected_dictionary_preserves_first_selected_error_and_forgets_previous_domains() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let codes = PrimitiveArray::from_option_iter([
                Some(2_u16),
                Some(1),
                None,
                Some(3),
                Some(0),
                Some(1),
            ])
            .into_array();
            let valid = VarBinViewArray::from_iter_str(["a", "b", "c", "d"]).into_array();
            let damaged = VarBinViewArray::from_iter(
                [
                    Some(&b"short\xff"[..]),
                    Some(b"ok"),
                    Some(b"bad outlined text \xfe"),
                    Some(b"another value"),
                ],
                DType::Utf8(Nullability::NonNullable),
            )
            .into_array();
            for positions in [[1, 2, 3, 2, 5, 1], [2, 5, 4, 4, 0, 2], [1, 0, 4, 0, 3, 5]] {
                let selected = Take::indexed(6, 6, false, context, |i| Ok(Some(positions[i])))?;
                for (values, clean) in [(&valid, true), (&damaged, false), (&valid, true)] {
                    let dictionary = DictArray::try_new(codes.clone(), values.clone())
                        .unwrap()
                        .into_array();
                    let (source, indices) = selected.parts(&dictionary, context)?;
                    let result = validate_selection(&source, indices, dictionary.dtype(), context)
                        .map_err(|e| e.to_string());
                    let copied = take(&source, indices, dictionary.dtype(), context)
                        .map(drop)
                        .map_err(|e| e.to_string());
                    assert_eq!(result, copied);
                    if !clean && let Some(index) = positions.iter().position(|&p| p == 0 || p == 4)
                    {
                        let error = result.unwrap_err();
                        assert!(
                            error.contains("invalid utf-8")
                                && error.contains(&format!("at index {index}")),
                            "{error}"
                        );
                    } else {
                        result.unwrap();
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
