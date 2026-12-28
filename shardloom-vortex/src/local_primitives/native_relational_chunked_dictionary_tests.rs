//! A dictionary code belongs to its physical values array and never to the next leaf.

use super::*;
use crate::{
    local_primitives::native_relational_keys::{KeyColumn, Preparation},
    resident_session::ResidentVortexSession,
};
use shardloom_core::FloatPolicy;
use std::{hash::Hasher as _, sync::Arc};
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{ChunkedArray, DictArray, PrimitiveArray, VarBinArray, VarBinViewArray},
};

fn views(input: ArrayRef) -> ArrayRef {
    input
        .execute::<VarBinViewArray>(
            &mut vortex::session::VortexSession::empty().create_execution_ctx(),
        )
        .unwrap()
        .into_array()
}

fn dictionary(codes: ArrayRef, values: ArrayRef) -> ArrayRef {
    DictArray::try_new(codes, values).unwrap().into_array()
}

fn chunks(leaves: Vec<ArrayRef>) -> ArrayRef {
    let dtype = leaves[0].dtype().clone();
    ChunkedArray::try_new(leaves, dtype).unwrap().into_array()
}

fn repeated(values: ArrayRef, rows: usize) -> ArrayRef {
    dictionary(
        PrimitiveArray::from_iter((0..rows).map(|i| u32::try_from(i % values.len()).unwrap()))
            .into_array(),
        values,
    )
}

fn hash(column: &KeyColumn, row: usize) -> Result<(bool, u64)> {
    let mut state = rustc_hash::FxHasher::default();
    Ok((column.hash_into(row, &mut state)?, state.finish()))
}

fn check_prepared(input: &ArrayRef, slots: usize, width: PType) {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let flat = input
                .clone()
                .execute::<VarBinViewArray>(&mut execution)
                .map_err(vortex_error)?
                .into_array();
            for purpose in [
                Preparation::Values,
                Preparation::Hash,
                Preparation::HashOnDemand,
            ] {
                let actual = KeyColumn::prepare(
                    input,
                    &mut execution,
                    &memory,
                    context.cancellation(),
                    purpose,
                    FloatPolicy::Strict,
                )?;
                let expected = KeyColumn::prepare(
                    &flat,
                    &mut execution,
                    &memory,
                    context.cancellation(),
                    purpose,
                    FloatPolicy::Strict,
                )?;
                let KeyColumn::Variable(values) = &actual else {
                    panic!("missing variable values")
                };
                let (codes, domain) = values
                    .dictionary_parts()
                    .expect("must keep the physical codebooks");
                assert_eq!(domain, slots);
                assert_eq!(codes.ptype(), width);
                assert_eq!(codes.len(), input.len());
                for row in 0..input.len() {
                    assert_eq!(actual.cell(row)?, expected.cell(row)?);
                    assert_eq!(
                        actual.compare_at(row, &expected, row)?,
                        std::cmp::Ordering::Equal
                    );
                    if purpose != Preparation::Values {
                        assert_eq!(hash(&actual, row)?, hash(&expected, row)?);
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
fn chunked_dictionaries_keep_each_codebook_and_null_kind_in_input_order() {
    let text = |labels: Vec<Option<&str>>| views(VarBinArray::from(labels).into_array());
    let binary = |bytes: Vec<Option<&[u8]>>| views(VarBinArray::from(bytes).into_array());
    let words = "東京\0 beyond inline bytes";
    for (a, b) in [
        (
            text(vec![Some(words), None, Some(""), Some(words)]),
            text(vec![Some(""), Some(words), None]),
        ),
        (
            binary(vec![Some(b"\xff\x00"), None, Some(b""), Some(b"\xff\x00")]),
            binary(vec![Some(b""), Some(b"\xff\x00"), None]),
        ),
    ] {
        let codes = PrimitiveArray::from_option_iter(
            (0..1027).map(|i| (i % 11 != 0).then(|| i8::try_from(i % 4).unwrap())),
        )
        .into_array();
        let first = dictionary(codes, a.clone());
        let empty = repeated(a, 0);
        let last = repeated(b, 1021);
        check_prepared(&chunks(vec![first, empty, last]), 7, PType::U8);
    }
}

#[test]
fn chunked_dictionaries_reuse_only_a_shared_allocation_and_widen_for_new_values() {
    for (slots, width) in [(128, PType::U8), (129, PType::U16)] {
        let values = || {
            views(
                VarBinArray::from((0..slots).map(|i| format!("group-{i}")).collect::<Vec<_>>())
                    .into_array(),
            )
        };
        let first = values();
        let a = repeated(first.clone(), 1024);
        check_prepared(
            &chunks(vec![a.clone(), repeated(first, 1024)]),
            slots,
            PType::U8,
        );
        check_prepared(&chunks(vec![a, repeated(values(), 1024)]), 2 * slots, width);
    }
}

#[test]
fn chunked_dictionaries_keep_unreferenced_slots_and_all_null_codes() {
    let nulls = |labels: Vec<&str>| {
        let values = views(VarBinArray::from(labels).into_array());
        dictionary(
            PrimitiveArray::from_option_iter([None::<u64>; 8]).into_array(),
            values,
        )
    };
    let source = chunks(vec![nulls(vec!["a", "b"]), nulls(vec!["b", "a", "c"])]);
    check_prepared(&source, 5, PType::U8);
}

#[test]
fn chunked_dictionaries_keep_single_offset_domains_and_the_original_codes() {
    let nullable = VarBinArray::from(vec![Some("東京"), None, Some(""), Some("東京")]).into_array();
    let codes =
        PrimitiveArray::from_option_iter([Some(3_i32), Some(1), None, Some(2)]).into_array();
    let input = chunks(vec![dictionary(codes, nullable)]);
    check_prepared(&input, 4, PType::I32);
    let labels = VarBinArray::from(
        (0..2048)
            .map(|i| format!("unseen label {i}"))
            .collect::<Vec<_>>(),
    )
    .into_array();
    let codes = PrimitiveArray::from_iter((0..2048).map(|i| (i * 13) % 37)).into_array();
    check_prepared(&chunks(vec![dictionary(codes, labels)]), 2048, PType::I32);
}

#[test]
fn chunked_dictionaries_keep_source_credit_through_last_hash_or_value_owner() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let producer = LiveMemoryPool::new(1 << 20).unwrap();
    for purpose in [
        Preparation::Values,
        Preparation::Hash,
        Preparation::HashOnDemand,
    ] {
        let leaf = || {
            repeated(
                views(VarBinArray::from(vec!["long string value", "next"]).into_array()),
                512,
            )
        };
        for input in [
            chunks(vec![leaf(), leaf()]),
            repeated(
                views(VarBinArray::from(vec!["long string value", "next"]).into_array()),
                1030,
            )
            .slice(1..1029)
            .unwrap()
            .slice(3..1027)
            .unwrap(),
            chunks(vec![repeated(
                VarBinArray::from(vec!["long string value", "next"]).into_array(),
                1024,
            )]),
        ] {
            let input = input
                .with_retained_owner(Arc::new(producer.reserve(8192).unwrap()))
                .unwrap();
            let prepared = session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    KeyColumn::prepare(
                        &input,
                        &mut context.native_session().create_execution_ctx(),
                        &memory,
                        context.cancellation(),
                        purpose,
                        FloatPolicy::Strict,
                    )
                })
                .unwrap();
            if input.is::<vortex::array::arrays::Slice>() {
                let KeyColumn::Variable(values) = &prepared else {
                    panic!("expected text owner")
                };
                let (codes, labels) = values.dictionary_parts().expect("preserve code positions");
                assert_eq!((codes.len(), labels), (1024, 2));
                assert_eq!(codes.integer_ordinal(1).unwrap(), Some(1));
            }
            drop(input);
            assert_eq!(producer.snapshot().reserved_bytes, 8192);
            assert_eq!(prepared.cell(512).unwrap(), prepared.cell(0).unwrap());
            drop(prepared);
            assert_eq!(producer.snapshot().reserved_bytes, 0);
        }
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn chunked_dictionaries_decline_unproved_codes_and_shapes_before_rewriting() {
    use vortex::array::{ArrayParts, dtype::Nullability};
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let values = || views(VarBinArray::from(vec!["a", "b"]).into_array());
            let valid = || repeated(values(), 32);
            let invalid =
                |i| dictionary(PrimitiveArray::from_iter([0_i16, i]).into_array(), values());
            let unproved = VarBinViewArray::from_iter_str(["unproved"]).into_array();
            assert!(!unproved.as_::<VarBinView>().has_validated_utf8());
            let binary = VarBinArray::from(vec![&b"good"[..], &b"\xff"[..]]);
            let slots = binary.slots().iter().cloned().collect();
            let invalid_text = VarBinArray::try_from_parts(ArrayParts::new(
                VarBin,
                DType::Utf8(Nullability::NonNullable),
                2,
                binary.into_data(),
                slots,
            ))
            .unwrap()
            .into_array();
            let offsets = || VarBinArray::from(vec!["a", "b"]).into_array();
            for input in [
                chunks(vec![dictionary(
                    PrimitiveArray::from_iter([0_u16; 4]).into_array(),
                    invalid_text,
                )]),
                chunks(vec![dictionary(
                    PrimitiveArray::from_iter([1_i32, -1]).into_array(),
                    offsets(),
                )]),
                chunks(vec![dictionary(
                    PrimitiveArray::from_iter([0_u64, u64::MAX]).into_array(),
                    offsets(),
                )]),
                chunks(vec![repeated(offsets(), 1)]),
                chunks(vec![repeated(offsets(), 32), repeated(offsets(), 32)]),
                chunks(vec![invalid(-1), valid()]),
                // Remapping without validating against the first domain would
                // silently select a value from the following dictionary.
                chunks(vec![invalid(2), valid()]),
                chunks(vec![valid(), invalid(3)]),
                chunks(vec![
                    valid(),
                    dictionary(PrimitiveArray::from_iter([u64::MAX]).into_array(), values()),
                ]),
                chunks(vec![valid(), values()]),
                chunks(vec![repeated(unproved, 32), valid()]),
                chunks(vec![repeated(values(), 2), repeated(values(), 2)]),
            ] {
                let before = memory.snapshot().reserved_bytes;
                assert!(
                    concatenate(&input, &mut execution, &memory, context.cancellation())?.is_none()
                );
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn chunked_dictionaries_release_credit_after_refusal_cancellation_and_success() {
    let leaf = || {
        repeated(
            views(VarBinArray::from(vec!["first", "a very long value"]).into_array()),
            2048,
        )
    };
    let input = chunks(vec![leaf(), leaf()]);
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let before = memory.snapshot();
            let occupied = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
            let result = concatenate(&input, &mut execution, &memory, context.cancellation())?;
            assert!(result.is_none());
            drop(occupied);
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            let error = concatenate(&input, &mut execution, &memory, &cancelled).unwrap_err();
            assert_eq!(error.to_diagnostic().code.as_str(), "SL_CANCELLED");
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            let normalized =
                concatenate(&input, &mut execution, &memory, context.cancellation())?.unwrap();
            assert_eq!(normalized.len(), input.len());
            assert_eq!(normalized.dtype(), input.dtype());
            assert!(memory.snapshot().reserved_bytes >= before.reserved_bytes + 4096);
            drop(normalized);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
