//! Selected decimal byte parts must preserve raw width, validation order and buffer ownership.

use super::*;
use crate::native_provider_memory::decimal::Leaf;
use crate::{
    local_primitives::native_relational_batch::index_array, resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::{
    array::{
        dtype::DecimalDType,
        scalar::{DecimalValue, Scalar, ScalarValue},
    },
    encodings::decimal_byte_parts::DecimalByteParts,
};

#[test]
fn decimal_key_selection_preserves_unobserved_bits_and_credits() {
    use vortex::buffer::Buffer;
    let source = crate::native_provider_memory::decimal::fixture(
        Buffer::from(vec![i128::MAX, -99, i128::MIN, 0]),
        DecimalDType::new(2, 0),
        Validity::NonNullable,
    );
    let selected = source
        .take(PrimitiveArray::from_iter([2_u32, 3, 1, 1]).into_array())
        .unwrap();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let memory = context.memory();
            let before = memory.snapshot().reserved_bytes;
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let keys = decimal_key(&selected, &mut execution, memory, context.cancellation())?;
            assert_eq!(keys.buffer::<i128>().as_slice(), &[i128::MIN, 0, -99, -99]);
            #[cfg(debug_assertions)]
            {
                let counts = work.finish();
                assert_eq!(counts.decimal_dictionary_rows, 4);
                assert_eq!(counts.decimal_precision_checks, 0);
            }
            assert!(memory.snapshot().reserved_bytes >= before + 64);
            drop(keys);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            assert!(decimal_key(&selected, &mut execution, memory, &cancelled).is_err());
            let pressure = memory.reserve(memory.snapshot().limit_bytes - before - 1)?;
            assert!(
                decimal_key(&selected, &mut execution, memory, context.cancellation()).is_err()
            );
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn selected_decimal_masks_apply_before_precision_for_copies_keys_and_validation() {
    use vortex::{
        array::arrays::{DictArray, FilterArray, SliceArray},
        buffer::Buffer,
        mask::Mask,
    };
    let dtype = DecimalDType::new(2, 0);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |context| {
            let memory = context.memory();
            let before = memory.snapshot().reserved_bytes;
            // Both a physically hidden value and an unselected filtered row
            // would fail conversion to the precision's canonical width.
            let raw = crate::native_provider_memory::decimal::fixture(
                Buffer::from(vec![i128::MAX, 11, 12, i128::MIN, 21, 22, 10_000, 32]),
                dtype,
                Validity::NonNullable,
            );
            let mask = Mask::from_iter([false, true, false, true, false, true, true, true]);
            let filter = FilterArray::try_new(raw, mask).unwrap().into_array();
            let slice = SliceArray::try_new(filter.clone(), 1..5)
                .unwrap()
                .into_array();
            let wrapped = ChunkedArray::try_new(vec![slice], filter.dtype().clone())
                .unwrap()
                .into_array();
            let selected = DictArray::try_new(
                PrimitiveArray::from_iter([1_u16, 3, 1, 1]).into_array(),
                wrapped.clone(),
            )
            .unwrap()
            .into_array();
            let mut exec = context.native_session().create_execution_ctx();
            for (source, indexed) in [(&wrapped, true), (&selected, false)] {
                let indices = index_array(4, false, context, |i| Ok(Some([1, 3, 1, 1][i])))?;
                let gather = indexed.then_some(&indices);
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                let out = take(source, gather, source.dtype(), context)?;
                assert_eq!(
                    Leaf::bind(&out).unwrap().buffer::<i128>().as_slice(),
                    &[22, 32, 22, 22]
                );
                validate_selection(source, gather, source.dtype(), context)?;
                #[cfg(debug_assertions)]
                assert_eq!(observation.finish().decimal_provider_calls, 0);
            }
            let key = decimal_key(&selected, &mut exec, memory, context.cancellation())?;
            assert_eq!(key.buffer::<i128>().as_slice(), &[22, 32, 22, 22]);
            drop(key);
            let bad = index_array(3, false, context, |i| Ok(Some([3, 2, 0][i])))?;
            let private = take_with_policy(
                &wrapped,
                &bad,
                wrapped.dtype(),
                CopyPolicy::PreserveUnobserved,
                context,
            )?;
            assert_eq!(
                Leaf::bind(&private).unwrap().buffer::<i128>().as_slice(),
                &[32, 10_000, i128::MIN]
            );
            drop(private);
            let error = take(&wrapped, &bad, wrapped.dtype(), context)
                .err()
                .unwrap();
            assert!(error.to_string().contains("precision"), "{error}");
            let check = validate_selection(&wrapped, &bad, wrapped.dtype(), context).unwrap_err();
            assert_eq!(error.to_string(), check.to_string());
            drop(bad);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            assert!(matches!(
                decimal_key(&selected, &mut exec, memory, &cancelled),
                Err(shardloom_core::ShardLoomError::Cancelled(_))
            ));
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn selected_decimal_masks_map_offset_bits_in_encounter_order_without_new_indices() {
    use vortex::mask::Mask;
    let rows = 325;
    let truth = |i: usize| i % 11 == 2 || i % 9 == 4;
    let mask = Mask::from_iter((0..rows + 13).map(truth)).slice(13..);
    let expected = (0..rows).filter(|i| truth(i + 13)).collect::<Vec<_>>();
    let len = expected.len();
    assert!(mask.values().unwrap().cached_indices().is_none());
    for cached in [false, true] {
        if cached {
            let _ = mask.indices();
        }
        let mut position = decimal::filter_positions(&mask, rows, len).unwrap();
        for i in
            (0..len)
                .chain((0..len).rev())
                .chain([9, 2, 3, 3, 4, 17, 18, 33, 34, 0, 1, len - 1])
        {
            assert_eq!(position(i).unwrap(), expected[i]);
        }
        assert!(position(len).is_err());
        assert_eq!(mask.values().unwrap().cached_indices().is_some(), cached);
    }
    assert!(decimal::filter_positions(&mask, rows - 1, len).is_err());
    assert!(decimal::filter_positions(&mask, rows, len + 1).is_err());
    assert_eq!(
        decimal::filter_positions(&Mask::new_true(3), 3, 3).unwrap()(2).unwrap(),
        2
    );
    assert!(decimal::filter_positions(&Mask::new_false(3), 3, 0).unwrap()(0).is_err());
}

#[test]
fn selected_decimal_masks_respect_nested_nullable_storage_and_missing_positions() {
    use vortex::{array::arrays::FilterArray, buffer::Buffer, mask::Mask};
    let raw = crate::native_provider_memory::decimal::fixture(
        Buffer::from(vec![i128::MAX, 16, i128::MIN, 128, 41, 42]),
        DecimalDType::new(2, 0),
        Validity::from_iter([true, true, false, true, true, true]),
    );
    let first = FilterArray::try_new(raw, Mask::from_iter([false, true, true, true, true, false]))
        .unwrap()
        .into_array();
    let column = FilterArray::try_new(first, Mask::from_iter([true, true, false, true]))
        .unwrap()
        .into_array();
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let key = decimal_key(
                &column,
                &mut execution,
                context.memory(),
                context.cancellation(),
            )?;
            assert_eq!(key.buffer::<i128>().as_slice(), &[16, 0, 41]);
            let present = key
                .validity()
                .unwrap()
                .execute_mask(3, &mut execution)
                .unwrap();
            assert_eq!(present.iter().collect::<Vec<_>>(), [true, false, true]);
            validate_selection(&column, None, column.dtype(), context)?;
            let rows = index_array(5, true, context, |row| {
                Ok([Some(2), None, Some(0), Some(1), Some(2)][row])
            })?;
            let copied = take(&column, &rows, column.dtype(), context)?;
            let valid = copied
                .validity()
                .unwrap()
                .execute_mask(5, &mut execution)
                .unwrap();
            assert_eq!(
                valid.iter().collect::<Vec<_>>(),
                [true, false, true, false, true]
            );
            assert_eq!(
                Leaf::bind(&copied).unwrap().buffer::<i128>().as_slice(),
                &[41, 0, 16, 0, 41]
            );
            validate_selection(&column, &rows, column.dtype(), context)?;
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_filter_slice_skips_hidden_errors_and_keeps_raw_width() {
    use vortex::{
        array::arrays::{FilterArray, SliceArray},
        buffer::Buffer,
        mask::Mask,
    };
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let raw = crate::native_provider_memory::decimal::fixture(
        Buffer::from(vec![i128::MAX, i128::MIN, 17, 10_000, -99, 100]),
        DecimalDType::new(2, 0),
        Validity::NonNullable,
    );
    let filtered =
        FilterArray::try_new(raw, Mask::from_iter([true, false, true, false, true, true]))
            .unwrap()
            .into_array();
    let view = |range| {
        let view = SliceArray::try_new(filtered.clone(), range)
            .unwrap()
            .into_array();
        ChunkedArray::try_new(vec![view], filtered.dtype().clone())
            .unwrap()
            .into_array()
    };
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = context.memory().snapshot().reserved_bytes;
            let select = |range, policy| {
                take_with_policy(&view(range), None, filtered.dtype(), policy, context)
            };
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let valid = select(1..3, CopyPolicy::ValidateValues)?;
            assert_eq!(
                Leaf::bind(&valid)
                    .expect("typed decimal storage")
                    .buffer::<i128>()
                    .as_slice(),
                &[17, -99]
            );
            drop(valid);
            #[cfg(debug_assertions)]
            {
                let counts = work.finish();
                assert_eq!(counts.decimal_filter_rows, 2);
                assert_eq!(counts.decimal_precision_checks, 2);
            }
            for bad in [0..2, 1..4] {
                let error = select(bad, CopyPolicy::ValidateValues).err().unwrap();
                assert!(error.to_string().contains("precision"), "{error}");
            }
            let private = select(0..4, CopyPolicy::PreserveUnobserved)?;
            assert_eq!(
                Leaf::bind(&private)
                    .expect("typed decimal storage")
                    .buffer::<i128>()
                    .as_slice(),
                &[i128::MAX, 17, -99, 100]
            );
            drop(private);
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn complete_decimal_ranges_resolve_only_the_intersecting_parts_once() {
    use super::validation_tests::{check_copy_agreement, record};
    use vortex::array::arrays::SliceArray;
    let part = |start: i32| {
        DecimalByteParts::try_new(
            vortex::array::arrays::WidenArray::from_stored_integer(
                PrimitiveArray::from_option_iter(
                    (start..start + 2048).map(|i| (i % 13 != 0).then_some(i)),
                )
                .into_array(),
                DType::Primitive(PType::I64, Nullability::Nullable),
            )
            .unwrap(),
            DecimalDType::new(18, 2),
        )
        .unwrap()
        .into_array()
    };
    let first = part(0);
    let dtype = first.dtype().clone();
    let chunks = ChunkedArray::try_new(vec![first, part(2048), part(4096), part(6144)], dtype)
        .unwrap()
        .into_array();
    let range = SliceArray::try_new(chunks.clone(), 2041..4181)
        .unwrap()
        .into_array();
    for (column, calls) in [(chunks, 4), (range, 3)] {
        let array = record(vec![("amount", column)], Validity::NonNullable);
        check_copy_agreement(&array, None);
        #[cfg(debug_assertions)]
        {
            let counts = super::validation_tests::observe_validation(&array);
            assert_eq!(counts.decimal_provider_rows, array.len() as u64);
            assert_eq!(counts.decimal_provider_calls, calls);
            assert_eq!(counts.decimal_width_proved_rows, array.len() as u64);
            assert_eq!(counts.decimal_precision_checks, 0);
        }
        #[cfg(not(debug_assertions))]
        let _ = calls;
    }
}

#[test]
fn decimal_keys_and_copies_share_only_selected_chunk_ranges() {
    use vortex::array::arrays::SliceArray;
    let part = |base: i16| {
        DecimalByteParts::try_new(
            PrimitiveArray::from_option_iter((base..base + 4096).map(|i| match i {
                0 | 12_287 => Some(19_999),
                i if i % 31 == 0 => None,
                _ => Some(i - 6_144),
            }))
            .into_array(),
            DecimalDType::new(4, 2),
        )
        .unwrap()
        .into_array()
    };
    let chunks = ChunkedArray::try_new(
        vec![part(0), part(4096), part(8192)],
        part(0).dtype().clone(),
    )
    .unwrap()
    .into_array();
    let selected = SliceArray::try_new(chunks, 1..12_287).unwrap().into_array();
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut exec = context.native_session().create_execution_ctx();
            let memory = context.memory();
            let before = memory.snapshot().reserved_bytes;
            for keys in [true, false] {
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                let result = if keys {
                    decimal_key(&selected, &mut exec, memory, context.cancellation())?
                        .as_ref()
                        .clone()
                } else {
                    take(&selected, None, selected.dtype(), context)?
                };
                #[cfg(debug_assertions)]
                {
                    let counts = work.finish();
                    assert_eq!(counts.decimal_provider_rows, selected.len() as u64);
                    assert_eq!(counts.decimal_provider_calls, 3);
                }
                let values = Leaf::bind(&result)
                    .expect("typed decimal storage")
                    .buffer::<i128>();
                let valid = result
                    .validity()
                    .unwrap()
                    .execute_mask(result.len(), &mut exec)
                    .unwrap();
                assert_eq!(result.len(), selected.len());
                for (row, &value) in values.as_slice().iter().enumerate() {
                    let i = row + 1;
                    assert_eq!(valid.value(row), i % 31 != 0);
                    if valid.value(row) {
                        assert_eq!(value, i as i128 - 6_144);
                    }
                }
                drop((valid, values, result));
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn sliced_decimal_parts() -> ArrayRef {
    use vortex::array::arrays::SliceArray;
    let part = |values: &[Option<i8>]| {
        DecimalByteParts::try_new(
            PrimitiveArray::from_option_iter(values.iter().copied()).into_array(),
            DecimalDType::new(2, 0),
        )
        .unwrap()
        .into_array()
    };
    let first = part(&[Some(104), Some(71), None, Some(-2), Some(-123)]);
    let dtype = first.dtype().clone();
    let chunks = ChunkedArray::try_new(
        vec![
            first,
            part(&[]),
            part(&[Some(19), Some(127), Some(-23), Some(119)]),
        ],
        dtype.clone(),
    )
    .unwrap()
    .into_array();
    SliceArray::try_new(chunks, 1..8).unwrap().into_array()
}

#[test]
fn filtered_decimal_codes_resolve_only_visible_runs_across_slices() {
    use vortex::array::arrays::{DictArray, SliceArray};
    let wrapped = sliced_decimal_parts();
    let dtype = wrapped.dtype().clone();
    let positions = [2_u16, 0, 1, 2, 6, 4, 4, 6, 2, 0];
    // The invalid values at 3 and 5 are not in this selection. The two
    // end codes aren't even part of the visible outer dictionary slice.
    let codes =
        PrimitiveArray::from_iter([3_u16].into_iter().chain(positions).chain([5])).into_array();
    let selected = SliceArray::try_new(
        DictArray::try_new(codes, wrapped.clone())
            .unwrap()
            .into_array(),
        1..11,
    )
    .unwrap()
    .into_array();
    let expected = [-2, 71, 0, -2, -23, 19, 19, -23, -2, 71];
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let memory = context.memory();
            let before = memory.snapshot().reserved_bytes;
            let mut exec = context.native_session().create_execution_ctx();
            for operation in 0..4 {
                let indices = index_array(positions.len(), false, context, |i| {
                    Ok(Some(usize::from(positions[i])))
                })?;
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                let copy = match operation {
                    0 => Some(
                        decimal_key(&selected, &mut exec, memory, context.cancellation())?
                            .as_ref()
                            .clone(),
                    ),
                    1 => Some(take(&selected, None, &dtype, context)?),
                    2 => Some(take(&wrapped, &indices, &dtype, context)?),
                    _ => {
                        validate_selection(&wrapped, &indices, &dtype, context)?;
                        None
                    }
                };
                #[cfg(debug_assertions)]
                {
                    let counts = work.finish();
                    assert_eq!(
                        (counts.decimal_provider_calls, counts.decimal_provider_rows),
                        (3, 10),
                        "operation {operation}"
                    );
                }
                if let Some(copy) = copy {
                    let actual = Leaf::bind(&copy).expect("typed decimal storage");
                    assert_eq!(actual.buffer::<i128>().as_slice(), &expected);
                    let mask = actual
                        .validity()
                        .map_err(vortex_error)?
                        .execute_mask(10, &mut exec)
                        .map_err(vortex_error)?;
                    assert_eq!(mask.true_count(), 9);
                    assert!(!mask.value(2));
                }
            }
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let bad = index_array(3, false, context, |i| Ok(Some([3, 5, 0][i])))?;
            let failure = validate_selection(&wrapped, &bad, &dtype, context).unwrap_err();
            let expected = Scalar::try_new(
                dtype.clone(),
                Some(ScalarValue::Decimal(DecimalValue::I8(-123))),
            )
            .map_err(vortex_error)
            .unwrap_err();
            assert_eq!(failure.to_string(), expected.to_string());
            let raw = take_with_policy(
                &wrapped,
                &bad,
                &dtype,
                CopyPolicy::PreserveUnobserved,
                context,
            )?;
            assert_eq!(
                Leaf::bind(&raw)
                    .expect("typed decimal storage")
                    .buffer::<i128>()
                    .as_slice(),
                &[-123, 127, 71]
            );
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn sparse_required_coefficients_skip_sibling_validation_and_singleton_assembly() {
    use vortex::array::arrays::ChunkedArray;
    use vortex::encodings::fastlanes::{FoR, bitpack_compress::bitpack_encode};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let decimal = DecimalDType::new(3, 1);
            let mut chunk = |base: i16| {
                let values = PrimitiveArray::from_iter(
                    (0..1024).map(|row| if row == 11 { 9999_i16 } else { row % 8 }),
                );
                let packed = bitpack_encode(&values, 3, None, &mut execution)
                    .unwrap()
                    .into_array();
                DecimalByteParts::try_new(
                    FoR::try_new(packed, base.into()).unwrap().into_array(),
                    decimal,
                )
                .unwrap()
                .into_array()
            };
            let chunks = vec![chunk(-300), chunk(501)];
            let dtype = chunks[0].dtype().clone();
            let source = ChunkedArray::try_new(chunks, dtype.clone())
                .unwrap()
                .into_array();
            let indices = index_array(4, false, context, |i| Ok(Some([1027, 6, 1027, 2][i])))?;
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let output = take(&source, &indices, &dtype, context)?;
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().decimal_provider_calls, 0);
            assert_eq!(
                Leaf::bind(&output)
                    .expect("typed decimal storage")
                    .buffer::<i128>()
                    .as_slice(),
                &[504, -294, 504, -298]
            );
            let invalid = index_array(2, false, context, |i| Ok(Some([1027, 11][i])))?;
            assert!(take(&source, &invalid, &dtype, context).is_err());
            Ok(())
        })
        .unwrap();
}

#[test]
fn decimal_selected_runs_keep_missing_coordinates_and_propagate_cancellation() {
    use vortex::array::arrays::{DictArray, SliceArray};
    let source = DecimalByteParts::try_new(
        PrimitiveArray::from_iter([7_i8, 119, 8, 11, -1, -111]).into_array(),
        DecimalDType::new(2, 0),
    )
    .unwrap()
    .into_array();
    let sliced = SliceArray::try_new(source, 0..5).unwrap().into_array();
    let required = DictArray::try_new(
        PrimitiveArray::from_iter([4_i16, 3, 2, 0, 3, 4]).into_array(),
        sliced.clone(),
    )
    .unwrap()
    .into_array();
    let nullable = DictArray::try_new(
        PrimitiveArray::from_option_iter([Some(0_u16), None, Some(4), Some(3)]).into_array(),
        sliced,
    )
    .unwrap()
    .into_array();
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut exec = context.native_session().create_execution_ctx();
            let memory = context.memory();
            let before = memory.snapshot().reserved_bytes;
            let cancelled = CancellationToken::default();
            cancelled.cancel();
            assert!(decimal_key(&required, &mut exec, memory, &cancelled).is_err());
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let copy = take(&nullable, None, nullable.dtype(), context)?;
            assert_eq!(
                Leaf::bind(&copy)
                    .expect("typed decimal storage")
                    .buffer::<i128>()
                    .as_slice(),
                &[7, 0, -1, 11]
            );
            assert!(!copy.is_valid(1, &mut exec).map_err(vortex_error)?);
            drop(copy);
            let copy = take(&required, None, required.dtype(), context)?;
            assert_eq!(
                Leaf::bind(&copy)
                    .expect("typed decimal storage")
                    .buffer::<i128>()
                    .as_slice(),
                &[-1, 11, 8, 7, 11, -1]
            );
            drop(copy);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn wrapped_decimal_validation_observes_only_the_selected_span() {
    use super::validation_tests::{check_copy_agreement, record};
    use vortex::array::arrays::SliceArray;
    let part = |values: &[i8]| {
        DecimalByteParts::try_new(
            PrimitiveArray::from_iter(values.iter().copied()).into_array(),
            DecimalDType::new(2, 0),
        )
        .unwrap()
        .into_array()
    };
    let parts = vec![part(&[120, 99]), part(&[]), part(&[-99, 0, -120])];
    let dtype = parts[0].dtype().clone();
    let chunks = ChunkedArray::try_new(parts, dtype).unwrap().into_array();
    for (span, error) in [
        (1..4, None),
        (1..5, Some("precision")),
        (0..4, Some("precision")),
    ] {
        let slice = SliceArray::try_new(chunks.clone(), span)
            .unwrap()
            .into_array();
        check_copy_agreement(
            &record(vec![("amount", slice)], Validity::NonNullable),
            error,
        );
    }
}

#[test]
fn discarded_decimal_checks_every_coefficient_without_a_result_validity_buffer() {
    use vortex::buffer::Buffer;
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let rows = 131_077;
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let indices = index_array(rows, false, context, |row| Ok(Some(rows - row - 1)))?;
            for valid in [Validity::NonNullable, Validity::AllValid] {
                let source = crate::native_provider_memory::decimal::fixture(
                    Buffer::from(vec![98_i128; rows]),
                    DecimalDType::new(2, 0),
                    valid,
                );
                let memory = context.memory();
                let before = memory.snapshot();
                let pressure =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - (64 << 10))?;
                #[cfg(debug_assertions)]
                let work = crate::local_primitives::native_relational_observation::Session::start();
                validate_selection(&source, &indices, source.dtype(), context)?;
                #[cfg(debug_assertions)]
                {
                    let counts = work.finish();
                    assert_eq!(counts.decimal_precision_checks, rows as u64);
                    assert_eq!(counts.decimal_diagnostic_scalars, 0);
                }
                drop(pressure);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_parts_selection_bounds_assembly_and_preserves_hidden_values() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let source = DecimalByteParts::try_new(
        PrimitiveArray::from_option_iter((0..1024).map(|row| match row {
            1 => None,
            7 => Some(120_i8), // outside precision, never observed by a valid selection
            _ => Some(i8::try_from(row % 99 - 50).unwrap()),
        }))
        .into_array(),
        DecimalDType::new(2, 0),
    )
    .unwrap()
    .into_array();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let indices = index_array(4, false, context, |i| Ok(Some([91, 1, 0, 91][i])))?;
            let before = context.memory().snapshot().reserved_bytes;
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            validate_selection(&source, &indices, source.dtype(), context)?;
            #[cfg(debug_assertions)]
            {
                let counts = work.finish();
                assert_eq!(
                    (counts.decimal_provider_calls, counts.decimal_provider_rows),
                    (1, 4)
                );
            }
            let mut execution = context.native_session().create_execution_ctx();
            let copy = take(&source, &indices, source.dtype(), context)?;
            let values =
                crate::native_provider_memory::decimal::Leaf::bind(&copy).expect("stored decimal");
            drop(copy);
            assert_eq!(values.buffer::<i128>().as_slice(), &[41, 0, -50, 41]);
            assert!(
                !values
                    .as_ref()
                    .is_valid(1, &mut execution)
                    .map_err(vortex_error)?
            );
            drop(values);
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            let bad = index_array(1, false, context, |_| Ok(Some(7)))?;
            let expected = Scalar::try_new(
                source.dtype().clone(),
                Some(ScalarValue::Decimal(DecimalValue::I8(120))),
            )
            .map_err(vortex_error)
            .unwrap_err();
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            let error = validate_selection(&source, &bad, source.dtype(), context).unwrap_err();
            assert_eq!(error.to_string(), expected.to_string());
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().decimal_diagnostic_scalars, 1);
            let raw = take_with_policy(
                &source,
                &bad,
                source.dtype(),
                CopyPolicy::PreserveUnobserved,
                context,
            )?;
            let raw =
                crate::native_provider_memory::decimal::Leaf::bind(&raw).expect("stored decimal");
            assert_eq!(raw.buffer::<i128>()[0], 120);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn wide_decimal_parts_reserve_assembly_before_use_and_keep_credit_on_the_buffer() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let source = DecimalByteParts::try_new_with_lower_parts(
        PrimitiveArray::from_iter([0_i64, -1, 1]).into_array(),
        vec![PrimitiveArray::from_iter([4_u64, u64::MAX, 2]).into_array()],
        DecimalDType::new(20, 1),
    )
    .unwrap()
    .into_array();
    let values = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let memory = context.memory();
            let initial = memory.snapshot().reserved_bytes;
            let mut execution = context.native_session().create_execution_ctx();
            let pressure = memory.reserve(memory.snapshot().limit_bytes - initial - 1)?;
            #[cfg(debug_assertions)]
            let work = crate::local_primitives::native_relational_observation::Session::start();
            assert!(decimal_key(&source, &mut execution, memory, context.cancellation()).is_err());
            #[cfg(debug_assertions)]
            assert_eq!(work.finish().decimal_provider_calls, 0);
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            Ok(
                decimal_key(&source, &mut execution, memory, context.cancellation())?
                    .buffer::<i128>(),
            )
        })
        .unwrap();
    assert_eq!(values.as_slice(), &[4, -1, (1_i128 << 64) + 2]);
    assert!(session.memory().snapshot().reserved_bytes >= 3 * 16);
    drop(values);
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn decimal_parts_keep_wide_limbs_across_chunks_and_missing_coordinates() {
    // The last stored value exceeds the declared precision. Neither a null
    // gather coordinate nor a different row in its chunk can expose it.
    let parts = DecimalByteParts::try_new_with_lower_parts(
        PrimitiveArray::from_option_iter([Some(-1_i64), None, Some(1), Some(6)]).into_array(),
        vec![PrimitiveArray::from_iter([u64::MAX, 42, 9, 0]).into_array()],
        DecimalDType::new(20, 2),
    )
    .unwrap()
    .into_array();
    let chunks = ChunkedArray::try_new(
        vec![parts.slice(0..2).unwrap(), parts.slice(2..4).unwrap()],
        parts.dtype().clone(),
    )
    .unwrap()
    .into_array();
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for source in [&parts, &chunks] {
                for missing in [false, true] {
                    let indices = index_array(4, missing, context, |i| {
                        Ok(if i == 1 && missing {
                            None
                        } else {
                            Some([2, 1, 0, 2][i])
                        })
                    })?;
                    #[cfg(debug_assertions)]
                    let work =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let selected = take(source, &indices, source.dtype(), context)?;
                    #[cfg(debug_assertions)]
                    {
                        let counts = work.finish();
                        assert_eq!(counts.decimal_provider_rows, if missing { 3 } else { 4 });
                    }
                    let mut execution = context.native_session().create_execution_ctx();
                    let values = crate::native_provider_memory::decimal::Leaf::bind(&selected)
                        .expect("stored decimal");
                    drop(selected);
                    let wide = (1_i128 << 64) + 9;
                    assert_eq!(values.buffer::<i128>().as_slice(), &[wide, 0, -1, wide]);
                    assert!(
                        !values
                            .as_ref()
                            .is_valid(1, &mut execution)
                            .map_err(vortex_error)?
                    );
                }
                let bad = index_array(1, false, context, |_| Ok(Some(3)))?;
                assert!(validate_selection(source, &bad, source.dtype(), context).is_err());
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
