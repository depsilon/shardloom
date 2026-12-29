//! Exact hashing and validation stay unchanged when membership asks on demand.

use super::*;
use vortex::array::{
    IntoArray as _, VortexSessionExecute as _,
    arrays::{DictArray, StructArray, VarBinArray},
    dtype::FieldNames,
    validity::Validity,
};

fn hash(column: &KeyColumn, row: usize) -> Result<(bool, u64)> {
    let mut hash = rustc_hash::FxHasher::default();
    let present = column.hash_into(row, &mut hash)?;
    Ok((present, hash.finish()))
}

#[test]
fn dictionary_stream_checks_bounds_nulls_and_errors_in_consumer_order() {
    let mut ctx = vortex::session::VortexSession::empty().create_execution_ctx();
    let cancel = CancellationToken::default();
    let codes = NativeNumericOwner::new(
        PrimitiveArray::from_option_iter([Some(2_u64), None, Some(1), Some(0), Some(u64::MAX)]),
        &mut ctx,
    )
    .unwrap();
    for valid in [
        Mask::new_true(3),
        Mask::new_false(3),
        Mask::from_iter([true, false, true]),
    ] {
        let mut seen = Vec::new();
        let error = visit_dictionary_positions(&codes, 3, &valid, &cancel, |row, pos| {
            assert_eq!(row, seen.len());
            seen.push(pos);
            Ok(())
        })
        .unwrap_err();
        assert!(
            error.to_string().contains("dictionary code exceeds"),
            "{error}"
        );
        assert_eq!(
            seen,
            [Some(2), None, Some(1), Some(0)].map(|pos| pos.filter(|&n| valid.value(n)))
        );
    }
    for (len, valid) in [(2, Mask::new_true(3)), (3, Mask::new_true(2))] {
        let error = visit_dictionary_positions(&codes, len, &valid, &cancel, |_, _| {
            panic!("invalid first code")
        })
        .unwrap_err();
        assert!(error.to_string().contains("dictionary code exceeds"));
    }
    let error = visit_dictionary_positions(&codes, 3, &Mask::new_true(3), &cancel, |row, _| {
        if row == 3 {
            return Err(failed("first consumer error"));
        }
        Ok(())
    })
    .unwrap_err();
    assert!(error.to_string().contains("first consumer error"));
    let negative = NativeNumericOwner::new(PrimitiveArray::from_iter([-1_i16]), &mut ctx).unwrap();
    assert!(
        visit_dictionary_positions(&negative, 3, &Mask::new_true(3), &cancel, |_, _| panic!(
            "negative code"
        ))
        .is_err()
    );
    let long = NativeNumericOwner::new(
        PrimitiveArray::from_iter(std::iter::repeat_n(0_u8, 2048)),
        &mut ctx,
    )
    .unwrap();
    let mut seen = 0;
    let error = visit_dictionary_positions(&long, 1, &Mask::new_true(1), &cancel, |_, _| {
        seen += 1;
        if seen == 1024 {
            cancel.cancel();
        }
        Ok(())
    })
    .unwrap_err();
    assert!(matches!(error, ShardLoomError::Cancelled(_)));
    assert_eq!(seen, 1024);
}

#[test]
fn demand_hash_keeps_exact_bytes_nulls_codebooks_and_slices_without_hash_slots() {
    let text = VarBinViewArray::from_iter_nullable_str([
        Some("東京\0é"),
        Some(""),
        None,
        Some("independent long native value λ"),
        Some("東京\0é"),
    ])
    .into_array();
    let binary = VarBinArray::from(vec![
        Some(&b"\xff\0"[..]),
        Some(&b""[..]),
        None,
        Some(&[0xff; 31][..]),
        Some(&b"\xff\0"[..]),
    ])
    .into_array();
    for domain in [text, binary] {
        let encoded = DictArray::try_new(
            PrimitiveArray::from_option_iter([
                Some(4_u8),
                Some(1),
                None,
                Some(2),
                Some(3),
                Some(0),
            ])
            .into_array(),
            domain.clone(),
        )
        .unwrap()
        .into_array();
        for source in [domain, encoded] {
            for array in [
                source.clone(),
                source.slice(1..source.len() - 1).unwrap(),
                source.slice(1..1).unwrap(),
            ] {
                let memory = LiveMemoryPool::new(4096).unwrap();
                let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
                let cancellation = CancellationToken::default();
                let demand =
                    KeyColumn::for_membership(&array, &mut execution, &memory, &cancellation)
                        .unwrap();
                assert_eq!(memory.snapshot().reserved_bytes, 0);
                assert_eq!(memory.snapshot().peak_reserved_bytes, 0);
                let eager = KeyColumn::new(&array, &mut execution, &memory, &cancellation).unwrap();
                for row in 0..array.len() {
                    assert_eq!(hash(&demand, row).unwrap(), hash(&eager, row).unwrap());
                    assert_eq!(demand.cell(row).unwrap(), eager.cell(row).unwrap());
                    assert_eq!(
                        demand.compare_at(row, &eager, row).unwrap(),
                        Ordering::Equal
                    );
                }
                assert_eq!(
                    hash(&demand, array.len()).unwrap_err().to_string(),
                    hash(&eager, array.len()).unwrap_err().to_string()
                );
                drop((demand, eager));
                assert_eq!(memory.snapshot().reserved_bytes, 0);
            }
        }
    }
}

#[test]
fn complete_view_proof_covers_values_but_never_dictionary_positions() {
    use crate::resident_session::ResidentVortexSession;
    use vortex::array::memory::HostMemorySessionExt as _;

    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let labels = [
                Some(""),
                None,
                Some("東京\0é"),
                Some("long text with non-inline payload λ"),
            ];
            let original = VarBinViewArray::from_iter_nullable_str(labels);
            assert!(!original.has_validated_utf8());
            let checked = VarBinViewArray::try_new_handle_in(
                original.views_handle().clone(),
                original.data_buffers().iter().cloned(),
                original.dtype().clone(),
                original.varbinview_validity(),
                &context.native_session().host_allocator(),
            )
            .unwrap();
            assert!(checked.has_validated_utf8());
            for (domain, proof) in [(original.into_array(), false), (checked.into_array(), true)] {
                let codes = [
                    Some(3_u8),
                    Some(0),
                    Some(2),
                    None,
                    Some(1),
                    Some(2),
                    Some(4),
                ];
                let encoded = DictArray::try_new(
                    PrimitiveArray::from_option_iter(codes).into_array(),
                    domain.clone(),
                )
                .unwrap()
                .into_array();
                // Keep both input owners alive while checking the cost of
                // binding and releasing each consumer independently.
                let baseline = memory.snapshot().reserved_bytes;
                for source in [&domain, &encoded] {
                    #[cfg(debug_assertions)]
                    let measurement = super::super::native_relational_observation::Session::start();
                    let demand =
                        KeyColumn::for_membership(source, &mut execution, &memory, &token)?;
                    let values = KeyColumn::values(source, &mut execution, &memory, &token)?;
                    let eager = KeyColumn::new(source, &mut execution, &memory, &token)?;
                    #[cfg(debug_assertions)]
                    {
                        let counts = measurement.finish();
                        assert_eq!(counts.variable_domain_reused, if proof { 8 } else { 0 });
                        assert_eq!(counts.variable_utf8_validations, if proof { 0 } else { 9 });
                        assert_eq!(counts.variable_hash_values, 3);
                    }
                    assert_eq!(demand.validated_storage(), proof && !source.is::<Dict>());
                    let KeyColumn::Variable(column) = &values else {
                        panic!("expected text key")
                    };
                    for row in 0..source.len() {
                        if source.is::<Dict>() && row == codes.len() - 1 {
                            let error = column.utf8_at(row).unwrap_err().to_string();
                            assert_eq!(column.utf8_bytes_at(row).unwrap_err().to_string(), error);
                            assert_eq!(hash(&demand, row).unwrap_err().to_string(), error);
                            assert_eq!(hash(&eager, row).unwrap_err().to_string(), error);
                            continue;
                        }
                        let expected = if source.is::<Dict>() {
                            codes[row].and_then(|code| labels[usize::from(code)])
                        } else {
                            labels[row]
                        };
                        assert_eq!(column.utf8_bytes_at(row)?, expected.map(str::as_bytes));
                        assert_eq!(hash(&demand, row)?, hash(&eager, row)?);
                    }
                    assert!(column.utf8_bytes_at(source.len()).is_err());
                    drop((demand, values, eager));
                    assert_eq!(memory.snapshot().reserved_bytes, baseline);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn borrowed_offset_text_still_checks_unproven_bytes_in_observation_order() {
    use crate::resident_session::ResidentVortexSession;
    use vortex::array::{ArrayParts, arrays::VarBin, dtype::Nullability};
    let binary = VarBinArray::from(vec![&b"good"[..], &b"\xff"[..]]);
    let slots = binary.slots().iter().cloned().collect();
    let malformed = VarBinArray::try_from_parts(ArrayParts::new(
        VarBin,
        DType::Utf8(Nullability::NonNullable),
        2,
        binary.into_data(),
        slots,
    ))
    .unwrap()
    .into_array();
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let KeyColumn::Variable(column) = KeyColumn::try_borrow(&malformed, context)?.unwrap()
            else {
                panic!("expected offset-backed text")
            };
            assert_eq!(column.utf8_bytes_at(0)?, Some(&b"good"[..]));
            assert_eq!(
                column.utf8_bytes_at(1).unwrap_err().to_string(),
                column.utf8_at(1).unwrap_err().to_string(),
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn checked_text_domain_keeps_its_mask_cancellation_and_binary_boundary() {
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    let text = VarBinArray::from(vec!["", "東京"])
        .into_array()
        .execute::<VarBinViewArray>(&mut execution)
        .unwrap();
    assert!(text.has_validated_utf8());
    let token = CancellationToken::default();
    assert!(
        VariableColumn::validate_and_hash(&text, &Mask::new_true(1), false, &token, None).is_err()
    );
    token.cancel();
    let error = VariableColumn::validate_and_hash(&text, &Mask::new_true(2), false, &token, None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("cancel"));
    let memory = LiveMemoryPool::new(1024).unwrap();
    let binary = VarBinArray::from(vec![&b"hello"[..], &b"\xff"[..]]).into_array();
    let KeyColumn::Variable(values) = KeyColumn::values(
        &binary,
        &mut execution,
        &memory,
        &CancellationToken::default(),
    )
    .unwrap() else {
        panic!("expected binary key");
    };
    assert!(values.utf8_bytes_at(0).is_err());
    assert!(values.utf8_bytes_at(1).is_err());
    assert_eq!(values.byte_length_at(1).unwrap(), Some(1));
}

#[test]
fn demand_hash_uses_no_hash_slot_credit_and_keeps_cancellation_and_nested_preparation() {
    let source = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
    let memory = LiveMemoryPool::new(15).unwrap();
    let mut execution = vortex::session::VortexSession::empty().create_execution_ctx();
    let cancellation = CancellationToken::default();
    let demand =
        KeyColumn::for_membership(&source, &mut execution, &memory, &cancellation).unwrap();
    assert!(hash(&demand, 1).unwrap().0);
    assert!(KeyColumn::new(&source, &mut execution, &memory, &cancellation).is_err());
    drop(demand);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    cancellation.cancel();
    assert!(KeyColumn::for_membership(&source, &mut execution, &memory, &cancellation).is_err());
    assert_eq!(memory.snapshot().reserved_bytes, 0);

    let nested = StructArray::try_new(
        FieldNames::from(["word"]),
        vec![source],
        2,
        Validity::NonNullable,
    )
    .unwrap()
    .into_array();
    let memory = LiveMemoryPool::new(1 << 20).unwrap();
    let cancellation = CancellationToken::default();
    #[cfg(debug_assertions)]
    let observation = super::super::native_relational_observation::Session::start();
    let demand =
        KeyColumn::for_membership(&nested, &mut execution, &memory, &cancellation).unwrap();
    hash(&demand, 1).unwrap();
    #[cfg(debug_assertions)]
    {
        let counts = observation.finish();
        assert_eq!(counts.variable_hash_on_demand_values, 0);
        assert_eq!(counts.variable_hash_slot_bytes, 16);
    }
    drop(demand);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
