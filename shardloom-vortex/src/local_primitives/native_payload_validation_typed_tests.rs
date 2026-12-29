//! The complete typed validator agrees with the prior scalar construction path.

use super::*;
use crate::local_primitives::native_relational_sort::{Spec, StreamingPrefix};
use crate::relational_query::VortexRelationalOrderKey;
use crate::resident_session::ResidentVortexSession;
use shardloom_core::ColumnRef;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::extension::datetime::{Time, TimeUnit};
use vortex::{
    array::{
        arrays::{BoolArray, ConstantArray, DictArray, ExtensionArray, VarBinViewArray},
        dtype::FieldNames,
        scalar::Scalar,
    },
    buffer::Buffer,
};

fn record(fields: Vec<(&str, ArrayRef)>) -> ArrayRef {
    let names = FieldNames::from(fields.iter().map(|(name, _)| *name).collect::<Vec<_>>());
    let rows = fields[0].1.len();
    StructArray::try_new(
        names,
        fields.into_iter().map(|(_, array)| array),
        rows,
        Validity::NonNullable,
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

// Preserve the original flat validator here as an independent differential
// oracle. It still dispatches each numeric scalar and writes discarded scratch.
fn original(
    array: &ArrayRef,
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let mut execution = context.native_session().create_execution_ctx();
    for (name, dtype) in fields {
        let column = super::super::logical_field_from_native_array(array, name)?
            .execute::<Columnar>(&mut execution)
            .map(IntoArray::into_array)
            .map_err(vortex_error)?;
        let numeric = if matches!(dtype, DType::Primitive(..))
            || crate::native_payload_schema::temporal_storage(dtype).is_some()
        {
            Some(NativeNumericOwner::new(
                result_batch::scalar_storage(&column, &mut execution)?
                    .execute::<PrimitiveArray>(&mut execution)
                    .map_err(vortex_error)?,
                &mut execution,
            )?)
        } else {
            None
        };
        drop(result_batch::build_column_prefix(
            dtype,
            array.len(),
            0,
            &context.native_session().host_allocator(),
            |row| {
                check(row, context)?;
                if let Some(numeric) = &numeric {
                    numeric.stat_value(row).map(Value::from)
                } else {
                    result_batch::scalar_value(&column, row, &mut execution)
                }
            },
        )?);
    }
    context.check_cancelled()
}

fn compare(array: &ArrayRef, declared: &[(String, DType)], error: Option<&str>, scalar: bool) {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = context.memory().snapshot().reserved_bytes;
            let expected = original(array, declared, context).map_err(|e| e.to_string());
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            let actual = validate_record(array, declared, context).map_err(|e| e.to_string());
            assert_eq!(actual, expected, "expected scalar validation = {scalar}");
            if let Some(error) = error {
                let actual = actual.unwrap_err();
                assert!(actual.contains(error), "expected {error:?} in {actual:?}");
            } else {
                actual.unwrap();
            }
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.payload_validation_scalar_calls > 0, scalar);
                assert_eq!(counts.numeric_output_copy_rows, 0);
                if !array.is_empty() && error.is_none() && !scalar {
                    assert_eq!(
                        counts.payload_numeric_validation_rows
                            + counts.payload_variable_validation_rows
                            + counts.payload_boolean_validation_rows
                            + counts.payload_validation_resident_rows,
                        (array.len() * declared.len()) as u64
                    );
                }
            }
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

fn filtered_domains(context: &NativeExecutionContext<'_>) -> Result<[(ArrayRef, bool); 7]> {
    use vortex::array::arrays::VarBinArray;
    let checked = VarBinArray::from(vec![
        Some("東京"),
        None,
        Some("long enough to use external bytes"),
        Some(""),
        Some("λ"),
    ])
    .into_array()
    .execute::<VarBinViewArray>(&mut context.native_session().create_execution_ctx())
    .map_err(vortex_error)?
    .into_array();
    let text = VarBinViewArray::from_iter_str(["0", "1", "2", "3", "4"]).into_array();
    let bits =
        BoolArray::from_iter([Some(false), None, Some(true), Some(false), Some(true)]).into_array();
    let bytes = VarBinViewArray::from_iter_nullable_bin([
        Some(&[255u8][..]),
        None,
        Some(b"binary"),
        Some(b""),
        None,
    ])
    .into_array();
    let number = PrimitiveArray::from_option_iter([
        Some(i64::MIN),
        None,
        Some(5),
        Some(-19),
        Some(i64::MAX),
    ])
    .into_array();
    let float = PrimitiveArray::from_iter([0., 1., 2., f64::INFINITY, 4.]).into_array();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_iter([0u8, 1, 0, 2, 1]).into_array(),
        number.clone(),
    )
    .map_err(vortex_error)?
    .into_array();
    Ok([
        (number, true),
        (bytes, true),
        (bits, true),
        (checked, true),
        (text, false),
        (float, false),
        (dictionary, false),
    ])
}

#[test]
fn filtered_payload_proof_follows_checked_owners_and_declines_deferred_values() {
    use std::sync::Arc;
    use vortex::{
        array::arrays::{ChunkedArray, FilterArray, SliceArray},
        mask::Mask,
    };

    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let before = memory.snapshot().reserved_bytes;
            for (array, proved) in filtered_domains(context)? {
                let dtype = array.dtype().clone();
                let owner = Arc::new(memory.reserve(4096)?);
                let weak = Arc::downgrade(&owner);
                let filtered =
                    FilterArray::try_new(array, Mask::from_iter([true, true, false, true, true]))
                        .map_err(vortex_error)?
                        .into_array();
                let part = SliceArray::try_new(filtered, 1..4)
                    .map_err(vortex_error)?
                    .into_array();
                let page = ChunkedArray::try_new(vec![part], dtype)
                    .map_err(vortex_error)?
                    .into_array()
                    .with_retained_owner(owner)
                    .map_err(vortex_error)?;
                let held = memory.snapshot().reserved_bytes;
                assert_eq!(
                    covers_values(&page, page.len())?,
                    proved,
                    "{:?}",
                    page.dtype()
                );
                let record = record(vec![("value", page)]);
                assert_eq!(
                    prove_resident_record(&record, &fields(&record), context)?,
                    proved
                );
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                let result = validate_record(&record, &fields(&record), context);
                #[cfg(debug_assertions)]
                assert_eq!(
                    observation.finish().payload_validation_resident_rows,
                    if proved { 3 } else { 0 }
                );
                if matches!(
                    record.dtype().as_struct_fields().field_by_index(0),
                    Some(DType::Primitive(PType::F64, _))
                ) {
                    assert!(result.unwrap_err().to_string().contains("finite"));
                } else {
                    result?;
                }
                assert!(weak.upgrade().is_some());
                assert_eq!(memory.snapshot().reserved_bytes, held);
                drop(record);
                assert!(weak.upgrade().is_none());
            }
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let int = PrimitiveArray::from_iter(0_i64..2049).into_array();
            let two = ChunkedArray::try_new(vec![int.clone(), int.clone()], int.dtype().clone())
                .map_err(vortex_error)?
                .into_array();
            assert!(!covers_values(&two, two.len())?);
            assert!(!covers_values(&int, usize::MAX)?);
            let indices = PrimitiveArray::from_iter([2048u32, 1, 0, 2048]).into_array();
            let invalid = PrimitiveArray::from_iter([2048u32, 1, 2049]).into_array();
            #[cfg(debug_assertions)]
            let observed = super::super::native_relational_observation::Session::start();
            validate_selection(&int, Some(&indices), int.dtype(), context)?;
            let error = validate_selection(&int, Some(&invalid), int.dtype(), context).unwrap_err();
            assert!(error.to_string().contains("index exceeds"));
            #[cfg(debug_assertions)]
            assert_eq!(observed.finish().payload_validation_resident_rows, 4);
            drop(indices);
            drop(invalid);
            let simple = record(vec![("value", int)]);
            token.cancel();
            validate_record(&simple, &fields(&simple), context)
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn typed_payload_validation_preserves_all_flat_widths_nulls_slices_and_values() {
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
                Some(-f32::from_bits(1)),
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
                Some(-f64::from_bits(1)),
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
                Some("longer than twelve bytes λ"),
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
        for selection in [
            source.clone(),
            source.slice(1..2052).unwrap(),
            source.slice(1..1).unwrap(),
        ] {
            let array = record(vec![("payload", selection)]);
            compare(&array, &fields(&array), None, false);
        }
    }
}

#[test]
fn typed_payload_validation_keeps_declined_conversion_and_constant_contracts() {
    let array = record(vec![(
        "payload",
        PrimitiveArray::from_iter([127_i16, 128, 0]).into_array(),
    )]);
    compare(
        &array,
        &[(
            "payload".into(),
            DType::Primitive(PType::I8, Nullability::NonNullable),
        )],
        Some("fit in target type"),
        true,
    );
    let array = record(vec![(
        "payload",
        PrimitiveArray::from_option_iter([Some(1i64), None]).into_array(),
    )]);
    compare(
        &array,
        &[(
            "payload".into(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
        )],
        Some("null in a nonnullable"),
        true,
    );
    for value in [Scalar::from("a long constant λ"), Scalar::from(true)] {
        let array = record(vec![(
            "payload",
            ConstantArray::new(value, 2053).into_array(),
        )]);
        compare(&array, &fields(&array), None, true);
    }
    let values = VarBinViewArray::from_iter_nullable_str([
        Some("λ"),
        None,
        Some("long value outside inline"),
    ])
    .into_array();
    let dictionary = DictArray::try_new(
        PrimitiveArray::from_iter((0..2053).map(|row| u8::try_from(row % 3).unwrap())).into_array(),
        values,
    )
    .unwrap()
    .into_array();
    let array = record(vec![("payload", dictionary)]);
    compare(&array, &fields(&array), None, false);
}

#[test]
fn typed_payload_validation_preserves_finite_domain_and_first_field_errors() {
    let invalid = PrimitiveArray::from_iter([1.0_f64, f64::NAN]).into_array();
    let time = ExtensionArray::try_new(
        Time::new(TimeUnit::Milliseconds, Nullability::NonNullable).erased(),
        PrimitiveArray::from_iter([0_i32, 86_400_000]).into_array(),
    )
    .unwrap()
    .into_array();
    for (sources, error) in [
        (
            vec![("number", invalid.clone()), ("time", time.clone())],
            "finite declared dtype",
        ),
        (vec![("time", time), ("number", invalid)], "time-of-day"),
    ] {
        let array = record(sources);
        compare(&array, &fields(&array), Some(error), false);
    }
    let array = record(vec![(
        "masked",
        PrimitiveArray::new(
            Buffer::copy_from([f64::NAN, -0.0, f64::INFINITY]),
            Validity::from_iter([false, true, false]),
        )
        .into_array(),
    )]);
    compare(&array, &fields(&array), None, false);
}

#[test]
fn typed_payload_validation_checks_discarded_rows_before_ordering_keys() {
    for cap in [0, 1] {
        let array = record(vec![
            (
                "payload",
                PrimitiveArray::from_iter(
                    (0..2053).map(|row| if row == 2052 { f64::INFINITY } else { 0.0 }),
                )
                .into_array(),
            ),
            (
                "key",
                PrimitiveArray::from_option_iter(
                    (0..2053).map(|row| (row != 0).then_some(i64::from(row))),
                )
                .into_array(),
            ),
        ]);
        let spec = Spec {
            fields: fields(&array),
            keys: vec![VortexRelationalOrderKey {
                column: ColumnRef::new("key").unwrap(),
                descending: false,
                nulls: None,
            }],
            names: vec!["key".into()],
            copy_policy: CopyPolicy::ValidateValues,
            unobserved_fields: Vec::new(),
        };
        let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut prefix = StreamingPrefix::try_new(&spec, Some(cap), context)?.unwrap();
                let error = prefix.build(array, context).err().unwrap();
                assert!(error.to_string().contains("finite declared dtype"));
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
}

#[test]
fn typed_payload_validation_does_not_allocate_numeric_scratch_and_cancels_in_order() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |context| {
        let source = PrimitiveArray::from_iter(0..4097_i64);
        let mut execution = context.native_session().create_execution_ctx();
        let owner = NativeNumericOwner::new(source, &mut execution)?;
        let baseline = context.memory().snapshot().reserved_bytes;
        let held = context.memory().reserve((1 << 20) - baseline)?;
        let mut checks = 0;
        result_batch::validate_numeric_column(
            owner.primitive().dtype(),
            owner.primitive(),
            owner.validity(),
            &context.native_session().host_allocator(),
            shardloom_core::FloatPolicy::Strict,
            || {
                checks += 1;
                context.check_cancelled()
            },
        )?;
        assert_eq!(checks, 5);
        assert_eq!(context.memory().snapshot().reserved_bytes, 1 << 20);
        drop(held);
        let mut checks = 0;
        let error = result_batch::validate_numeric_column(
            owner.primitive().dtype(),
            owner.primitive(),
            owner.validity(),
            &context.native_session().host_allocator(),
            shardloom_core::FloatPolicy::Strict,
            || {
                checks += 1;
                if checks == 2 {
                    token.cancel();
                }
                context.check_cancelled()
            },
        )
        .unwrap_err();
        assert_eq!(checks, 2);
        assert!(error.to_string().contains("cancel"));
        assert_eq!(context.memory().snapshot().reserved_bytes, baseline);
        Ok(())
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn selected_views_keep_checked_bounds_masks_and_ownership() {
    use crate::local_primitives::native_local_selection::Take;
    use vortex::array::arrays::VarBinArray;

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let verified =
                VarBinArray::from(vec!["", "東京", "a long value outside the view", "é"])
                    .into_array()
                    .execute::<VarBinViewArray>(
                        &mut context.native_session().create_execution_ctx(),
                    )
                    .unwrap()
                    .into_array();
            let columns = [
                verified,
                VarBinArray::from(vec![Some("短"), None, Some("a long 東京 value"), Some("")])
                    .into_array(),
                VarBinArray::from(vec![Some(&b"\xfe"[..]), None, Some(&[0xff; 31]), Some(b"")])
                    .into_array(),
                VarBinViewArray::from_iter_nullable_str([
                    Some("短"),
                    None,
                    Some("a long value outside the view"),
                    Some(""),
                ])
                .into_array(),
                VarBinViewArray::from_iter_nullable_bin([
                    Some(&b"\0\xff"[..]),
                    None,
                    Some(&[0xff; 31]),
                    Some(b""),
                ])
                .into_array(),
                BoolArray::from_iter([None, Some(true), Some(false), None]).into_array(),
            ];
            let selected = Take::indexed(4, 2053, false, context, |i| {
                Ok(Some([3, 1, 2, 3, 0][i % 5]))
            })?;
            let gaps = Take::indexed(4, 4, true, context, |i| {
                Ok([Some(1), None, Some(0), Some(3)][i])
            })?;
            for column in columns {
                let (source, indices) = selected.parts(&column, context)?;
                let before = context.memory().snapshot().reserved_bytes;
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                validate_selection(&source, indices, column.dtype(), context)?;
                #[cfg(debug_assertions)]
                {
                    let counts = observation.finish();
                    assert_eq!(
                        counts.payload_validation_view_gather_rows,
                        0,
                        "{:?}",
                        column.dtype()
                    );
                    assert_eq!(counts.payload_validation_view_proved_rows, 2053);
                }
                assert_eq!(context.memory().snapshot().reserved_bytes, before);
                let actual = take(&source, indices, column.dtype(), context)?;
                let mut execution = context.native_session().create_execution_ctx();
                for row in [0, 1, 2, 3, 4, 1024, 2052] {
                    let position = [3, 1, 2, 3, 0][row % 5];
                    assert_eq!(
                        actual.execute_scalar(row, &mut execution).unwrap(),
                        column.execute_scalar(position, &mut execution).unwrap()
                    );
                }
                drop(actual);
                let shorter = source.slice(0..3).unwrap();
                let err =
                    validate_selection(&shorter, indices, shorter.dtype(), context).unwrap_err();
                assert!(err.to_string().contains("source extent changed"), "{err}");
                let (source, indices) = gaps.parts(&column, context)?;
                let dtype = column.dtype().as_nullable();
                #[cfg(debug_assertions)]
                let observation = super::super::native_relational_observation::Session::start();
                validate_selection(&source, indices, &dtype, context)?;
                #[cfg(debug_assertions)]
                assert_eq!(observation.finish().payload_validation_view_proved_rows, 0);
                let output = take(&source, indices, &dtype, context)?;
                assert!(output.execute_scalar(1, &mut execution).unwrap().is_null());
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

/// The raw-byte provider accepts unproved text in release builds. An
/// unmatched bad value must stay hidden. The reported index for a selected
/// bad value belongs to the selection, even when its source index differs.
#[cfg(not(debug_assertions))]
#[test]
fn selected_views_preserve_the_first_utf8_error_in_output_order() {
    use crate::local_primitives::native_local_selection::Take;

    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let source = VarBinViewArray::from_iter(
                [
                    Some(&b"hidden\xff"[..]),
                    Some(b"ok"),
                    Some(b"bad outlined bytes \xfe"),
                    Some(b"also valid"),
                ],
                DType::Utf8(Nullability::NonNullable),
            )
            .into_array();
            for positions in [[1, 3, 1], [3, 2, 0], [3, 1, 0]] {
                let selected = Take::indexed(4, positions.len(), false, context, |i| {
                    Ok(Some(positions[i]))
                })?;
                let (values, indices) = selected.parts(&source, context)?;
                let validated = validate_selection(&values, indices, source.dtype(), context)
                    .map_err(|e| e.to_string());
                let copied = take(&values, indices, source.dtype(), context)
                    .map(drop)
                    .map_err(|e| e.to_string());
                assert_eq!(validated, copied);
                if let Some(index) = positions.iter().position(|&i| i == 0 || i == 2) {
                    let err = validated.unwrap_err();
                    assert!(
                        err.contains("invalid utf-8") && err.contains(&format!("at index {index}"))
                    );
                } else {
                    validated.unwrap();
                }
            }
            Ok(())
        })
        .unwrap();
}
