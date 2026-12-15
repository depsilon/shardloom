//! Missing and contiguous child domains stay compact through typed delivery.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    arrays::{ListViewArray, Primitive, Struct},
    dtype::FieldNames,
};

#[test]
fn bound_gather_compact_payload_coordinates_never_expand_and_preserve_error_order() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let positions =
                PrimitiveArray::from_option_iter([Some(65535_u16), None, Some(0), Some(65535)])
                    .into_array();
            let selection = Positions::payload(Some(&positions), 65536, true, context)?;
            assert!(matches!(selection, Positions::Native(_)));
            assert_eq!(
                selection.rows().iter().collect::<Vec<_>>(),
                [Some(65535), None, Some(0), Some(65535)]
            );
            let raw =
                PrimitiveArray::from_option_iter([Some(65_536_u32), None, Some(1), Some(65_536)])
                    .into_array();
            let checked = Positions::payload(Some(&raw), 65_537, true, context)?;
            assert!(matches!(checked, Positions::Native(_)));
            assert_eq!(
                checked.rows().iter().collect::<Vec<_>>(),
                [Some(65_536), None, Some(1), Some(65_536)]
            );
            for (len, message) in [
                (65_536, "index exceeds native input"),
                (65_537, "requires a nullable output"),
            ] {
                let error = Positions::payload(Some(&raw), len, false, context)
                    .err()
                    .unwrap();
                assert!(error.to_string().contains(message), "{error}");
            }
            let identity = PrimitiveArray::from_iter([0_u16, 1, 2]).into_array();
            assert!(matches!(
                Positions::payload(Some(&identity), 3, false, context)?,
                Positions::All(3)
            ));
            for (len, message) in [
                (65535, "index exceeds native input"),
                (65536, "requires a nullable output"),
            ] {
                let error = Positions::payload(Some(&positions), len, false, context)
                    .err()
                    .unwrap();
                assert!(error.to_string().contains(message), "{error}");
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn missing_payload_defaults_need_no_position_per_parent_or_child() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let n = 16_384;
    let leaf = PrimitiveArray::from_iter([1u64]).into_array();
    let nested = StructArray::new(
        FieldNames::from(["x"]),
        vec![leaf],
        1,
        Validity::NonNullable,
    )
    .into_array();
    let template = StructArray::new(
        FieldNames::from(["inner"]),
        vec![nested],
        1,
        Validity::AllValid,
    )
    .into_array();
    let output = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let before = memory.snapshot();
            let _hold = memory.reserve(before.limit_bytes - before.reserved_bytes - (208 << 10))?;
            let answer = defaults(template.dtype(), n, context)?;
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            assert_eq!(answer.dtype(), template.dtype());
            assert_eq!(answer.len(), n);
            let mut execution = context.native_session().create_execution_ctx();
            assert!(
                answer
                    .execute_scalar(n - 1, &mut execution)
                    .map_err(vortex_error)?
                    .is_null()
            );
            let inner = answer.as_opt::<Struct>().unwrap().unmasked_field(0).clone();
            let numbers = inner.as_opt::<Struct>().unwrap().unmasked_field(0).clone();
            assert_eq!(
                numbers.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                vec![0_u64; n]
            );
            Ok(numbers)
        })
        .unwrap();
    drop(session);
    assert!(memory.snapshot().reserved_bytes >= n as u64 * 8);
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn missing_payload_retained_values_use_indices_only_for_real_holes() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for count in [0usize, 1, 9] {
                for bits in 0..(1usize << count) {
                    let mut next = 0;
                    #[cfg(debug_assertions)]
                    let observer =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let values = retained_column(&dtype, count, context, |row| {
                        assert_eq!(row, next);
                        next += 1;
                        Ok((bits & (1 << row) != 0)
                            .then(|| PrimitiveArray::from_iter([row as u64]).into_array()))
                    })?;
                    assert_eq!(next, count);
                    #[cfg(debug_assertions)]
                    {
                        let work = observer.finish();
                        if bits == 0 || bits + 1 == 1 << count {
                            assert_eq!(work.take_index_bytes, 0);
                        }
                    }
                    assert_eq!(values.dtype(), &dtype);
                    assert_eq!(values.len(), count);
                    let mut execution = context.native_session().create_execution_ctx();
                    for row in 0..count {
                        let actual = values
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?;
                        assert_eq!(
                            actual.as_primitive().as_::<u64>(),
                            (bits & (1 << row) != 0).then_some(row as u64)
                        );
                    }
                }
            }
            let before = memory.snapshot();
            let _hold = memory.reserve(before.limit_bytes - before.reserved_bytes - (384 << 10))?;
            let missing = retained_column(&dtype, 32_768, context, |_| Ok(None))?;
            assert_eq!(missing.len(), 32_768);
            assert_eq!(
                memory.snapshot().denied_reservations,
                before.denied_reservations
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn missing_payload_fixed_lists_keep_the_expansion_grant_without_dense_child_coordinates() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let n = 16_384;
    for missing in [true, false] {
        let elements = PrimitiveArray::from_iter((0..n * 4).map(|row| {
            if missing {
                f64::NAN
            } else {
                f64::from(u32::try_from(row).unwrap())
            }
        }))
        .into_array();
        let validity = if missing {
            Validity::AllInvalid
        } else {
            Validity::AllValid
        };
        let input = FixedSizeListArray::try_new(elements, 4, validity, n)
            .unwrap()
            .into_array();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let before = memory.snapshot();
                // The 24-byte expansion grant remains mandatory. Leave room for
                // the actual output and masks, but no child-sized optional map.
                let expansion = 24 * 4 * n as u64;
                let hold = memory.reserve(
                    before.limit_bytes - before.reserved_bytes - expansion - (704 << 10),
                )?;
                let output = take(&input, None, input.dtype(), context)?;
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
                drop(hold);
                let mut execution = context.native_session().create_execution_ctx();
                for row in [0, n / 2, n - 1] {
                    assert_eq!(
                        output
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?,
                        input
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?
                    );
                }
                drop((execution, output));
                let hold =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - expansion + 1)?;
                assert!(take(&input, None, input.dtype(), context).is_err());
                drop(hold);
                Ok(())
            })
            .unwrap();
    }
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn missing_payload_list_views_respect_masked_gaps_overlaps_and_shifted_ranges() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let elements =
                PrimitiveArray::from_iter([f64::NAN, 1.0, -0.0, 3.0, 4.0, f64::INFINITY])
                    .into_array();
            for (offsets, sizes, valid) in [
                ([1u32, 2, 2, 4], [1u32, 0, 2, 1], [true, true, true, true]),
                ([1, 0, 3, 4], [2, 1, 1, 1], [true, false, true, true]),
                ([3, 1, 2, 1], [1, 2, 3, 1], [true, true, true, true]),
                ([0, 2, 3, 5], [1, 0, 0, 1], [false, true, true, false]),
            ] {
                let array = ListViewArray::try_new(
                    elements.clone(),
                    PrimitiveArray::from_iter(offsets).into_array(),
                    PrimitiveArray::from_iter(sizes).into_array(),
                    Validity::from_iter(valid),
                    &mut execution,
                )
                .map_err(vortex_error)?
                .into_array();
                let selected = take(&array, None, array.dtype(), context)?;
                assert_eq!(selected.dtype(), array.dtype());
                for row in 0..array.len() {
                    assert_eq!(
                        selected
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?,
                        array
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?
                    );
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn missing_payload_refunds_after_a_late_error_and_checks_cancellation() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
    let cancellation = CancellationToken::default();
    session
        .with_native_execution_context(&cancellation, |context| {
            let before = memory.snapshot().reserved_bytes;
            let error = retained_column(&dtype, 1025, context, |row| match row {
                0 => Ok(None),
                1024 => Err(failed("late retained row failure")),
                _ => Ok(Some(PrimitiveArray::from_iter([row as u64]).into_array())),
            })
            .unwrap_err();
            assert!(error.to_string().contains("late retained row failure"));
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let error = retained_column(&dtype.as_nonnullable(), 2, context, |row| {
                assert_eq!(row, 0);
                Ok(None)
            })
            .unwrap_err();
            assert!(error.to_string().contains("missing retained value"));
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    let error = session
        .with_native_execution_context(&cancellation, |context| {
            retained_column(&dtype, 2000, context, |row| {
                if row == 3 {
                    cancellation.cancel();
                }
                Ok(None)
            })
        })
        .unwrap_err();
    assert!(error.to_string().contains("cancel"));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
