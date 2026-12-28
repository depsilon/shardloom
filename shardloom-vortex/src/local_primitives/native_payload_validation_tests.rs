//! Complete validation shares copy semantics without retaining payload buffers.

use super::*;
use crate::local_primitives::native_relational_sort::{Spec, StreamingPrefix};
use crate::relational_query::{VortexRelationalNullOrder, VortexRelationalOrderKey};
use crate::resident_session::ResidentVortexSession;
use shardloom_core::ColumnRef;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::extension::datetime::{Time, TimeUnit};
use vortex::{
    array::{
        arrays::{BoolArray, DictArray, VarBinViewArray},
        dtype::{DecimalDType, FieldNames},
    },
    buffer::Buffer,
};

pub(super) fn record(fields: Vec<(&str, ArrayRef)>, validity: Validity) -> ArrayRef {
    let rows = fields[0].1.len();
    StructArray::try_new(
        FieldNames::from(fields.iter().map(|(name, _)| *name).collect::<Vec<_>>()),
        fields.into_iter().map(|(_, value)| value),
        rows,
        validity,
    )
    .unwrap()
    .into_array()
}

fn fields(array: &ArrayRef) -> Vec<(String, DType)> {
    let fields = array.dtype().as_struct_fields();
    fields
        .names()
        .iter()
        .zip(fields.fields())
        .map(|(name, dtype)| (name.to_string(), dtype))
        .collect()
}

fn list(values: ArrayRef, offsets: &[u64], validity: Validity) -> ArrayRef {
    ListArray::try_new(
        values,
        PrimitiveArray::from_iter(offsets.iter().copied()).into_array(),
        validity,
        &mut vortex::session::VortexSession::empty().create_execution_ctx(),
    )
    .unwrap()
    .into_array()
}

fn decimal(values: &[i128]) -> ArrayRef {
    crate::native_provider_memory::decimal::fixture(
        Buffer::from(values.to_vec()),
        DecimalDType::new(2, 0),
        Validity::NonNullable,
    )
}

pub(super) fn check_copy_agreement(array: &ArrayRef, expected_error: Option<&str>) {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let baseline = context.memory().snapshot().reserved_bytes;
            let copied = detach(array, context).map(drop).map_err(|e| e.to_string());
            assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
            let validated =
                validate_record(array, &fields(array), context).map_err(|e| e.to_string());
            assert_eq!(validated, copied);
            if let Some(expected) = expected_error {
                assert!(validated.unwrap_err().contains(expected));
            } else {
                validated.unwrap();
            }
            assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn selected_records_reuse_checked_coordinates_and_detach_the_selected_children() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let result = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let a = PrimitiveArray::from_iter([5_i64, 7, 11, 13]).into_array();
            let b = PrimitiveArray::from_iter([2.0_f64, f64::NAN, 4.0, 5.0]).into_array();
            let input = record(vec![("a", a), ("b", b)], Validity::NonNullable);
            for indices in [
                PrimitiveArray::from_iter([3_u64, 0, 3, 2]).into_array(),
                PrimitiveArray::from_option_iter([Some(3_u64), Some(0), Some(3), Some(2)])
                    .into_array(),
            ] {
                #[cfg(debug_assertions)]
                let work = super::super::native_relational_observation::Session::start();
                validate_selection(&input, &indices, input.dtype(), context)?;
                let output = take_record(&input, &indices, input.dtype(), context)?;
                #[cfg(debug_assertions)]
                {
                    let work = work.finish();
                    assert_eq!(work.take_index_bytes, 0);
                    assert_eq!(work.raw_index_rows_validated, 8);
                    assert_eq!(work.bound_index_rows_reused, 0);
                }
                let mut execution = context.native_session().create_execution_ctx();
                let child = super::super::logical_field_from_native_array(&output, "a")?
                    .execute::<PrimitiveArray>(&mut execution)
                    .map_err(vortex_error)?;
                assert_eq!(child.as_slice::<i64>(), &[13, 5, 13, 11]);
            }
            let slice = PrimitiveArray::from_iter([0_u64, 2, 3])
                .into_array()
                .slice(1..3)
                .unwrap();
            take_record(&input, &slice, input.dtype(), context)
        })
        .unwrap();
    drop(session);
    assert!(memory.snapshot().reserved_bytes > 0);
    assert_eq!(result.len(), 2);
    drop(result);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn checked_positions_preserve_payload_nulls_identity_and_late_failures() {
    use crate::local_primitives::native_local_selection::Take;
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = decimal(&[2, 999, 4]);
            let nullable = input.dtype().as_nullable();
            let rows = [Some(2), None, Some(0)];
            let checked = Take::indexed(input.len(), rows.len(), true, context, |i| Ok(rows[i]))?;
            let (values, coords) = checked.parts(&input, context)?;
            for err in [
                validate_selection(&values, coords, input.dtype(), context).unwrap_err(),
                take(&values, coords, input.dtype(), context).unwrap_err(),
            ] {
                assert!(err.to_string().contains("null gather index"), "{err}");
            }
            validate_selection(&values, coords, &nullable, context)?;
            let output = take(&values, coords, &nullable, context)?;
            let mut exec = context.native_session().create_execution_ctx();
            for (i, row) in rows.into_iter().enumerate() {
                let actual = output.execute_scalar(i, &mut exec).unwrap();
                if let Some(row) = row {
                    let expected = input.execute_scalar(row, &mut exec).unwrap();
                    assert_eq!(
                        actual.as_decimal().decimal_value(),
                        expected.as_decimal().decimal_value()
                    );
                } else {
                    assert!(actual.is_null());
                }
            }
            let changed = decimal(&[1, 2, 3, 4]);
            assert!(checked.parts(&changed, context).is_err());
            // A caller cannot carry a proof from parts() onto a second
            // extent, even when all individual positions would still fit.
            for err in [
                validate_selection(&changed, coords, &nullable, context).unwrap_err(),
                take(&changed, coords, &nullable, context).unwrap_err(),
            ] {
                assert!(err.to_string().contains("source extent changed"), "{err}");
            }
            let repeated = [Some(2), Some(0), Some(2)];
            let checked = Take::indexed(3, 3, true, context, |i| Ok(repeated[i]))?;
            let (values, coords) = checked.parts(&input, context)?;
            validate_selection(&values, coords, input.dtype(), context)?;
            let identity = Take::indexed(3, 3, true, context, |i| Ok(Some(i)))?;
            let (values, coords) = identity.parts(&input, context)?;
            let err = validate_selection(&values, coords, input.dtype(), context).unwrap_err();
            assert!(err.to_string().contains("precision"), "{err}");
            let out_of_bounds = Take::indexed(3, 3, false, context, |i| Ok(Some(i + 1)));
            assert!(out_of_bounds.is_err());
            assert!(Take::indexed(3, 3, false, context, |_| Ok(None)).is_err());
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn payload_positions_check_first_bad_index_before_any_selected_value() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = decimal(&[999, 12]);
            for (indices, reason) in [
                ([Some(0_u64), None, Some(2)], "null gather index"),
                (
                    [Some(0), Some(u64::MAX), None],
                    "payload index exceeds native input",
                ),
                ([Some(1), Some(0), Some(1)], "precision"),
            ] {
                let indices = PrimitiveArray::from_option_iter(indices).into_array();
                for err in [
                    validate_selection(&input, &indices, input.dtype(), context).unwrap_err(),
                    take(&input, &indices, input.dtype(), context).unwrap_err(),
                ] {
                    assert!(err.to_string().contains(reason), "{err}");
                }
            }
            for indices in [
                PrimitiveArray::from_iter([0i32, -1]).into_array(),
                PrimitiveArray::from_iter([0.5f64, 1.0]).into_array(),
                vortex::array::arrays::BoolArray::from_iter([true, false]).into_array(),
                vortex::array::arrays::ConstantArray::new(-1i64, 1).into_array(),
            ] {
                let before = context.memory().snapshot().reserved_bytes;
                for error in [
                    validate_selection(&input, &indices, input.dtype(), context).unwrap_err(),
                    take(&input, &indices, input.dtype(), context).unwrap_err(),
                ] {
                    assert!(
                        error
                            .to_string()
                            .contains("payload index exceeds native input"),
                        "{error}"
                    );
                }
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
            }
            let indices = PrimitiveArray::from_option_iter([None, Some(1_u64), None]).into_array();
            let dtype = input.dtype().as_nullable();
            let output = take(&input, &indices, &dtype, context)?;
            let mut execution = context.native_session().create_execution_ctx();
            for (row, missing) in [true, false, true].into_iter().enumerate() {
                assert_eq!(
                    output
                        .execute_scalar(row, &mut execution)
                        .unwrap()
                        .is_null(),
                    missing
                );
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn native_payload_validation_preserves_parent_masks_and_unreferenced_decimal_values() {
    let malformed = decimal(&[999, 7]);
    for codes in [vec![1_u8, 1], vec![1_u8, 0]] {
        let referenced_invalid = codes[1] == 0;
        let dictionary = DictArray::try_new(
            PrimitiveArray::from_iter(codes).into_array(),
            malformed.clone(),
        )
        .unwrap()
        .into_array();
        let chunks = ChunkedArray::try_new(
            vec![
                dictionary.slice(0..1).unwrap(),
                dictionary.slice(1..2).unwrap(),
            ],
            dictionary.dtype().clone(),
        )
        .unwrap()
        .into_array();
        let array = record(vec![("value", chunks)], Validity::NonNullable);
        check_copy_agreement(&array, referenced_invalid.then_some("precision"));
    }
    for fixed in [false, true] {
        let values = decimal(&[999, -999, 7, -8]);
        let child = if fixed {
            FixedSizeListArray::try_new(values, 2, Validity::from_iter([false, true]), 2)
                .unwrap()
                .into_array()
        } else {
            list(values, &[0, 2, 4], Validity::from_iter([false, true]))
        };
        check_copy_agreement(&record(vec![("items", child)], Validity::NonNullable), None);
    }
    let invalid_float = PrimitiveArray::from_iter([f64::NAN, 1.0]).into_array();
    let parent = record(
        vec![("value", invalid_float)],
        Validity::from_iter([false, true]),
    );
    check_copy_agreement(&parent, None);
    check_copy_agreement(
        &record(vec![("child", parent)], Validity::NonNullable),
        None,
    );
}

#[test]
fn native_payload_validation_preserves_field_order_and_discarded_temporal_errors() {
    let values = list(
        PrimitiveArray::from_iter([1.0_f64, f64::NAN]).into_array(),
        &[0, 1, 2],
        Validity::NonNullable,
    );
    let amounts = decimal(&[999, 7]);
    check_copy_agreement(
        &record(
            vec![("items", values.clone()), ("amount", amounts.clone())],
            Validity::NonNullable,
        ),
        Some("finite declared dtype"),
    );
    check_copy_agreement(
        &record(
            vec![("amount", amounts), ("items", values)],
            Validity::NonNullable,
        ),
        Some("precision"),
    );
    let time = vortex::array::arrays::ExtensionArray::try_new(
        Time::new(TimeUnit::Milliseconds, Nullability::NonNullable).erased(),
        PrimitiveArray::from_iter([0_i32, 86_400_000]).into_array(),
    )
    .unwrap()
    .into_array();
    check_copy_agreement(
        &record(
            vec![("items", list(time, &[0, 1, 2], Validity::NonNullable))],
            Validity::NonNullable,
        ),
        Some("time"),
    );
}

#[test]
fn native_payload_validation_keeps_large_nested_text_out_of_the_retained_grant() {
    let text = "λ".repeat(64 * 1024);
    let source = record(
        vec![(
            "items",
            list(
                VarBinViewArray::from_iter_str(std::iter::repeat_n(text.as_str(), 64)).into_array(),
                &(0..=64_u64).collect::<Vec<_>>(),
                Validity::NonNullable,
            ),
        )],
        Validity::NonNullable,
    );
    assert!(source.nbytes() > 8 << 20);
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let baseline = context.memory().snapshot().reserved_bytes;
            validate_record(&source, &fields(&source), context)?;
            assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
            assert!(context.memory().snapshot().peak_reserved_bytes < 128 << 10);
            assert!(
                detach(&source, context)
                    .unwrap_err()
                    .to_string()
                    .contains("reservation denied")
            );
            assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
            let held = context.memory().reserve((1 << 20) - baseline)?;
            assert!(validate_record(&source, &fields(&source), context).is_err());
            drop(held);
            validate_record(&source, &fields(&source), context)?;
            token.cancel();
            assert!(
                validate_record(&source, &fields(&source), context)
                    .unwrap_err()
                    .to_string()
                    .contains("cancel")
            );
            assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
            Ok(())
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn order_spec(array: &ArrayRef, nulls: Option<VortexRelationalNullOrder>) -> Spec {
    Spec {
        fields: fields(array),
        keys: vec![VortexRelationalOrderKey {
            column: ColumnRef::new("key").unwrap(),
            descending: false,
            nulls,
        }],
        names: vec!["key".into()],
        copy_policy: CopyPolicy::ValidateValues,
        unobserved_fields: Vec::new(),
    }
}

#[test]
fn streamed_rich_prefix_validates_discarded_payload_before_any_key_or_output() {
    for cap in [0, 1] {
        for nested in [false, true] {
            let payload = if nested {
                list(
                    PrimitiveArray::from_iter([1.0_f64, 2.0, 3.0, 4.0, f64::NAN]).into_array(),
                    &[0, 1, 2, 3, 4, 5],
                    Validity::NonNullable,
                )
            } else {
                decimal(&[1, 2, 3, 4, 999])
            };
            let array = record(
                vec![
                    ("payload", payload),
                    (
                        "key",
                        PrimitiveArray::from_option_iter([
                            None,
                            Some(100_i64),
                            Some(100),
                            Some(100),
                            Some(100),
                        ])
                        .into_array(),
                    ),
                ],
                Validity::NonNullable,
            );
            let spec = order_spec(&array, None);
            let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let baseline = context.memory().snapshot().reserved_bytes;
                    let mut sort = StreamingPrefix::try_new(&spec, Some(cap), context)?.unwrap();
                    let error = sort.build(array, context).err().unwrap().to_string();
                    assert!(
                        error.contains(if nested {
                            "finite declared dtype"
                        } else {
                            "precision"
                        }),
                        "{error}"
                    );
                    drop(sort);
                    assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
                    Ok(())
                })
                .unwrap();
        }
    }
}

#[test]
fn scan_prefix_reports_the_first_failing_page_in_source_order() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (bad_row, reason) in [(15, "precision"), (16, "NULLS FIRST")] {
                let mut values = [1; 64];
                values[bad_row] = 1_000;
                let array = record(
                    vec![
                        (
                            "key",
                            PrimitiveArray::from_option_iter(
                                (0..64).map(|i| (i != 0).then_some(42_i64)),
                            )
                            .into_array(),
                        ),
                        ("amount", decimal(&values)),
                    ],
                    Validity::NonNullable,
                );
                let spec = order_spec(&array, None);
                let mut prefix = StreamingPrefix::try_new(&spec, Some(2), context)?.unwrap();
                assert_eq!(prefix.admit_scan_batch(16, 64, context), 64);
                let error = prefix.build(array, context).err().unwrap();
                assert!(error.to_string().contains(reason), "{error}");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn scan_prefix_releases_pending_losers_and_respects_headroom() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let page = |keys: Vec<i64>, values: Vec<i128>| {
                record(
                    vec![
                        ("key", PrimitiveArray::from_iter(keys).into_array()),
                        ("amount", decimal(&values)),
                    ],
                    Validity::NonNullable,
                )
            };
            let winners = page(vec![0, 1], vec![1, 2]);
            let spec = order_spec(&winners, None);
            let mut prefix = StreamingPrefix::try_new(&spec, Some(2), context)?.unwrap();
            assert_eq!(prefix.admit_scan_batch(16, 64, context), 64);
            let retained = prefix.build(winners, context)?.retained_buffer_bytes;
            assert!(
                prefix
                    .build(page(vec![8, 8], vec![5, 5]), context)?
                    .retained_buffer_bytes
                    > retained
            );
            let copied = prefix.build(page(vec![10; 64], vec![1; 64]), context)?;
            assert_eq!(
                (
                    copied.rows,
                    copied.buffer_bytes,
                    copied.retained_buffer_bytes
                ),
                (0, 0, retained)
            );
            let mut values = vec![1; 64];
            values[63] = 1_000;
            let error = prefix
                .build(page(vec![11; 64], values), context)
                .err()
                .unwrap();
            assert!(error.to_string().contains("precision"), "{error}");
            drop(prefix);
            let mut prefix = StreamingPrefix::try_new(&spec, Some(2), context)?.unwrap();
            let snapshot = context.memory().snapshot();
            let held = context
                .memory()
                .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 16384)?;
            assert_eq!(prefix.admit_scan_batch(2048, 8192, context), 2048);
            drop(held);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn streamed_rich_prefix_byte_counts_include_nested_offsets_validity_and_repeated_copy() {
    let text = "λ".repeat(16);
    let array = record(
        vec![
            (
                "key",
                PrimitiveArray::from_iter((0..129_i64).rev()).into_array(),
            ),
            ("amount", decimal(&vec![7; 129])),
            (
                "items",
                list(
                    VarBinViewArray::from_iter(
                        (0..258).map(|row| (row % 2 == 0).then_some(text.as_str())),
                        DType::Utf8(Nullability::Nullable),
                    )
                    .into_array(),
                    &(0..=129_u64).map(|row| row * 2).collect::<Vec<_>>(),
                    Validity::AllValid,
                ),
            ),
        ],
        Validity::NonNullable,
    );
    let spec = order_spec(&array, Some(VortexRelationalNullOrder::Last));
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut sort = StreamingPrefix::try_new(&spec, Some(2), context)?.unwrap();
            // Two i64 keys, two i128 decimals, one list validity byte,
            // three u64 list offsets, one string validity byte, five u64 text
            // offsets and two 32-byte UTF-8 values. Final delivery is a separate copy.
            let expected = 16 + 32 + 1 + 24 + 1 + 40 + 64;
            for _ in 0..2 {
                let copied = sort.build(array.clone(), context)?;
                assert_eq!(copied.rows, 2);
                assert_eq!(copied.buffer_bytes, expected);
                assert_eq!(copied.retained_buffer_bytes, expected);
            }
            let mut delivered = 0;
            sort.finish(context, 256, &mut |output| {
                delivered += output.len();
                assert_eq!(output.nbytes(), expected);
                Ok(())
            })?;
            assert_eq!(delivered, 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[cfg(debug_assertions)]
pub(super) fn observe_validation(
    array: &ArrayRef,
) -> super::super::native_relational_observation::Counts {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let counts = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = context.memory().snapshot().reserved_bytes;
            let observed = super::super::native_relational_observation::Session::start();
            validate_record(array, &fields(array), context)?;
            let counts = observed.finish();
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            Ok(counts)
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    counts
}

#[test]
fn complete_decimal_validation_proves_only_strictly_narrower_storage() {
    // Each pair straddles the signed width boundary, including the
    // asymmetric negative endpoint. An equal width still needs checks.
    macro_rules! boundary {
        ($ty:ty, $precision:literal) => {{
            let values = [<$ty>::MIN, 0, <$ty>::MAX];
            for wide in [false, true] {
                let precision = $precision + u8::from(wide);
                let column = crate::native_provider_memory::decimal::fixture(
                    Buffer::from(values.to_vec()),
                    DecimalDType::new(precision, i8::try_from(precision).unwrap()),
                    Validity::from_iter([true, false, true]),
                );
                let array = record(vec![("amount", column)], Validity::NonNullable);
                check_copy_agreement(&array, (!wide).then_some("precision"));
                #[cfg(debug_assertions)]
                if wide {
                    let work = observe_validation(&array);
                    assert_eq!(work.decimal_width_proved_rows, 3);
                    assert_eq!(work.decimal_precision_checks, 0);
                }
            }
        }};
    }
    boundary!(i8, 2);
    boundary!(i16, 4);
    boundary!(i32, 9);
    boundary!(i64, 18);

    let array = record(
        vec![(
            "amount",
            crate::native_provider_memory::decimal::fixture(
                Buffer::from(vec![i128::MIN, i128::MAX]),
                DecimalDType::new(38, 0),
                Validity::NonNullable,
            ),
        )],
        Validity::NonNullable,
    );
    check_copy_agreement(&array, Some("precision"));
}

#[test]
fn discarded_records_share_native_width_and_list_proofs_under_pressure() {
    use vortex::encodings::decimal_byte_parts::DecimalByteParts;
    let rows = 4099_usize;
    let parts = DecimalByteParts::try_new(
        vortex::array::arrays::WidenArray::from_stored_integer(
            PrimitiveArray::from_option_iter((0..rows).map(|i| match i % 3 {
                0 => Some(i32::MIN),
                1 => None,
                _ => Some(i32::MAX),
            }))
            .into_array(),
            DType::Primitive(PType::I64, Nullability::Nullable),
        )
        .unwrap(),
        DecimalDType::new(18, 2),
    )
    .unwrap()
    .into_array();
    let items = list(
        PrimitiveArray::from_option_iter(
            (0..rows * 4 + 3).map(|i| (i % 2 == 0).then(|| i64::try_from(i).unwrap())),
        )
        .into_array(),
        &(0..=rows).map(|i| (4 * i + 1) as u64).collect::<Vec<_>>(),
        Validity::from_iter((0..rows).map(|i| i % 2 == 0)),
    );
    let array = record(
        vec![("amount", parts), ("items", items)],
        Validity::NonNullable,
    );
    check_copy_agreement(&array, None);
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let memory = context.memory();
            let before = memory.snapshot();
            let pressure =
                memory.reserve(before.limit_bytes - before.reserved_bytes - (64 << 10))?;
            #[cfg(debug_assertions)]
            let observed = super::super::native_relational_observation::Session::start();
            validate_record(&array, &fields(&array), context)?;
            #[cfg(debug_assertions)]
            {
                let work = observed.finish();
                assert_eq!(work.decimal_provider_calls, 1);
                assert_eq!(work.decimal_provider_rows, rows as u64);
                assert_eq!(work.decimal_width_proved_rows, rows as u64);
                assert_eq!(work.decimal_precision_checks, 0);
                assert_eq!(work.payload_validation_nested_proved_rows, rows as u64);
                assert_eq!(work.payload_numeric_validation_rows, 0);
                assert_eq!(work.list_coordinate_scalar_calls, 0);
            }
            drop(pressure);
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            token.cancel();
            validate_record(&array, &fields(&array), context)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn recursive_payload_leaves_reuse_complete_typed_validation_for_all_flat_widths() {
    let mut arrays = Vec::new();
    macro_rules! integer {
        ($($t:ty),+) => { $(
            arrays.push(PrimitiveArray::from_option_iter((0..2053).map(|row| match row % 4 {
                0 => Some(<$t>::MIN), 1 => Some(<$t>::MAX), 2 => None, _ => Some(0),
            })).into_array());
        )+ };
    }
    integer!(u8, u16, u32, u64, i8, i16, i32, i64);
    arrays.push(
        PrimitiveArray::from_option_iter((0..2053).map(|row| {
            [
                None,
                Some(-0.0_f32),
                Some(f32::from_bits(1)),
                Some(f32::MIN),
            ][row % 4]
        }))
        .into_array(),
    );
    arrays.push(
        PrimitiveArray::from_option_iter((0..2053).map(|row| {
            [
                None,
                Some(-0.0_f64),
                Some(f64::from_bits(1)),
                Some(f64::MAX),
            ][row % 4]
        }))
        .into_array(),
    );
    arrays.push(
        BoolArray::from_iter((0..2053).map(|row| [None, Some(false), Some(true)][row % 3]))
            .into_array(),
    );
    arrays.push(
        VarBinViewArray::from_iter_nullable_str((0..2053).map(|row| {
            [
                None,
                Some(""),
                Some("東京\0é"),
                Some("long native text outside inline λ"),
            ][row % 4]
        }))
        .into_array(),
    );
    arrays.push(
        VarBinViewArray::from_iter_nullable_bin((0..2053).map(|row| {
            [
                None,
                Some(b"".as_slice()),
                Some(b"\0\xff"),
                Some(&[0xff; 31]),
            ][row % 4]
        }))
        .into_array(),
    );
    for source in arrays {
        for source in [
            source.clone(),
            source.slice(1..2052).unwrap(),
            source.slice(1..1).unwrap(),
        ] {
            let rows = source.len();
            let nested = record(vec![("leaf", source.clone())], Validity::NonNullable);
            let array = record(
                vec![
                    ("flat", source),
                    ("nested", nested),
                    ("amount", decimal(&vec![7; rows])),
                ],
                Validity::NonNullable,
            );
            check_copy_agreement(&array, None);
            #[cfg(debug_assertions)]
            {
                let counts = observe_validation(&array);
                assert_eq!(counts.payload_validation_scalar_calls, 0);
                assert_eq!(counts.numeric_output_copy_rows, 0);
                assert_eq!(
                    counts.payload_numeric_validation_rows
                        + counts.payload_variable_validation_rows
                        + counts.payload_boolean_validation_rows,
                    (2 * rows) as u64
                );
                assert_eq!(
                    counts.payload_recursive_typed_validation_columns,
                    if rows == 0 { 0 } else { 2 }
                );
            }
        }
    }
}

#[test]
fn recursive_payload_validation_uses_only_selected_list_and_dictionary_domains() {
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_iter([2_u8, 0, 2]).into_array(),
        PrimitiveArray::from_iter([1.0_f64, f64::NAN, -0.0]).into_array(),
    )
    .unwrap()
    .into_array();
    let list = list(
        PrimitiveArray::from_iter([f64::NAN, -0.0, 1.0, f64::INFINITY]).into_array(),
        &[1, 2, 2, 3],
        Validity::NonNullable,
    );
    let array = record(
        vec![("encoded", dictionary), ("selected", list)],
        Validity::NonNullable,
    );
    check_copy_agreement(&array, None);
    #[cfg(debug_assertions)]
    {
        let counts = observe_validation(&array);
        assert_eq!(counts.payload_recursive_typed_validation_columns, 2);
        assert_eq!(counts.payload_numeric_validation_rows, 5);
        assert_eq!(counts.payload_validation_scalar_calls, 0);
    }
}

#[test]
fn recursive_payload_validation_keeps_missing_parent_coordinates_on_original_path() {
    let child = record(
        vec![(
            "hidden",
            PrimitiveArray::from_iter([f64::NAN, -0.0]).into_array(),
        )],
        Validity::from_iter([false, true]),
    );
    let fixed = FixedSizeListArray::try_new(
        PrimitiveArray::from_iter([f64::NAN, f64::INFINITY, -0.0, 1.0]).into_array(),
        2,
        Validity::from_iter([false, true]),
        2,
    )
    .unwrap()
    .into_array();
    let visible = PrimitiveArray::from_iter([1_i64, 2]).into_array();
    let array = record(
        vec![("child", child), ("fixed", fixed), ("visible", visible)],
        Validity::NonNullable,
    );
    check_copy_agreement(&array, None);
    #[cfg(debug_assertions)]
    {
        let counts = observe_validation(&array);
        assert_eq!(counts.payload_recursive_typed_validation_columns, 1);
        assert_eq!(counts.payload_numeric_validation_rows, 2);
        assert_eq!(counts.payload_validation_scalar_calls, 6);
    }
}

#[test]
fn nullable_record_proof_preserves_complete_masks_and_releases_its_credit() {
    const ROWS: usize = 8195;
    let number =
        PrimitiveArray::from_option_iter((0..ROWS).map(|row| (row % 5 != 0).then_some(row as u64)))
            .into_array();
    let flag = BoolArray::from_iter((0..ROWS).map(|row| (row % 7 != 0).then_some(row % 2 == 0)))
        .into_array();
    let nested = record(
        vec![("number", number), ("flag", flag)],
        Validity::from_iter((0..ROWS).map(|i| i % 3 != 1)),
    );
    let array = record(vec![("detail", nested.clone())], Validity::NonNullable);
    for value in [
        nested,
        array,
        record(
            vec![(
                "value",
                PrimitiveArray::from_iter(0..u32::try_from(ROWS).unwrap()).into_array(),
            )],
            Validity::AllInvalid,
        ),
    ] {
        for source in [value.clone(), value.slice(3..ROWS).unwrap()] {
            check_copy_agreement(&source, None);
            #[cfg(debug_assertions)]
            {
                let counters = observe_validation(&source);
                assert_eq!(counters.payload_validation_scalar_calls, 0);
                assert_eq!(
                    counters.payload_validation_nested_proved_rows,
                    source.len() as u64
                );
            }
        }
    }
}

#[test]
fn nullable_record_proof_needs_no_mixed_parent_index_under_pressure() {
    let count = 8192;
    let child = PrimitiveArray::from_iter(0..count).into_array();
    let parent = record(
        vec![("visible", child)],
        Validity::from_iter((0..count).map(|i| i % 5 != 0)),
    );
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let memory = context.memory();
            let before = memory.snapshot();
            let pressure =
                memory.reserve(before.limit_bytes - before.reserved_bytes - (64 << 10))?;
            validate_record(&parent, &fields(&parent), context)?;
            drop(pressure);
            let after = memory.snapshot();
            assert_eq!(after.reserved_bytes, before.reserved_bytes);
            assert_eq!(after.denied_reservations, before.denied_reservations);
            token.cancel();
            validate_record(&parent, &fields(&parent), context)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"), "{error}");
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
