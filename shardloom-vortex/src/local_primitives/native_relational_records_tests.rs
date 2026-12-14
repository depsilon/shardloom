//! Join, window and subquery records share selection, validity and value policy.

use super::*;
use crate::local_primitives::{logical_field_from_native_array, native_payload::CopyPolicy};
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;

fn source() -> ArrayRef {
    StructArray::new(
        FieldNames::from(["unused", "n"]),
        vec![
            PrimitiveArray::from_iter([f64::NAN; 4]).into_array(),
            PrimitiveArray::from_iter([3.5, f64::NAN, -2.0, f64::INFINITY]).into_array(),
        ],
        4,
        Validity::from_iter([true, false, true, true]),
    )
    .into_array()
}

fn payload_dtype() -> DType {
    DType::struct_(
        vec![(
            "n".to_string(),
            DType::Primitive(PType::F64, Nullability::NonNullable),
        )],
        Nullability::Nullable,
    )
}

#[test]
fn projected_records_keep_masked_parents_and_validate_only_observed_values() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let input = source();
    let dtype = payload_dtype();
    let retained = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let names = [FieldName::from("n")];
            let copy = |source: &ArrayRef, positions: Option<&[usize]>, policy| {
                projected_payload(source, &names, &dtype, positions, policy, context)
            };
            let baseline = memory.snapshot().reserved_bytes;
            let error = copy(&input, None, CopyPolicy::ValidateValues).unwrap_err();
            assert!(error.to_string().contains("finite"), "{error}");
            assert_eq!(memory.snapshot().reserved_bytes, baseline);
            // Window storage is private. A later delivery must still reject
            // the last value if it is actually selected.
            let stored = copy(&input, None, CopyPolicy::PreserveUnobserved)?;
            let check = native_payload::validate_selection(&stored, None, &dtype, context);
            assert!(check.unwrap_err().to_string().contains("finite"));
            let mut execution = context.native_session().create_execution_ctx();
            for (record, expected) in [
                (
                    copy(
                        &input.slice(0..3).map_err(vortex_error)?,
                        None,
                        CopyPolicy::ValidateValues,
                    )?,
                    vec![Some(3.5), None, Some(-2.0)],
                ),
                (
                    copy(&stored, Some(&[2, 0, 1, 2]), CopyPolicy::ValidateValues)?,
                    vec![Some(-2.0), Some(3.5), None, Some(-2.0)],
                ),
            ] {
                assert_eq!(record.dtype(), &dtype);
                assert_eq!(record.len(), expected.len());
                let n = logical_field_from_native_array(&record, "n")?;
                for (row, expected) in expected.into_iter().enumerate() {
                    let parent = record
                        .execute_scalar(row, &mut execution)
                        .map_err(vortex_error)?;
                    assert_eq!(parent.is_null(), expected.is_none());
                    let value = n
                        .execute_scalar(row, &mut execution)
                        .map_err(vortex_error)?;
                    assert_eq!(value.as_primitive().as_::<f64>(), expected);
                }
            }
            copy(&stored, Some(&[2, 0]), CopyPolicy::ValidateValues)
        })
        .unwrap();
    drop((input, session));
    assert!(memory.snapshot().reserved_bytes > 0);
    assert_eq!(retained.len(), 2);
    drop(retained);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn projected_records_keep_empty_payload_cardinality_and_release_denied_copies() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let input = source();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let dtype = DType::Bool(Nullability::NonNullable);
            let mut execution = context.native_session().create_execution_ctx();
            for (selection, count) in [(None, 4), (Some([1, 2, 1].as_slice()), 3), (Some(&[]), 0)] {
                let output = projected_payload(
                    &input,
                    &[],
                    &dtype,
                    selection,
                    CopyPolicy::ValidateValues,
                    context,
                )?;
                assert_eq!(output.len(), count);
                for row in 0..count {
                    let flag = output
                        .execute_scalar(row, &mut execution)
                        .map_err(vortex_error)?;
                    assert_eq!(flag.as_bool().value(), Some(false));
                }
            }
            let snapshot = memory.snapshot();
            let hold = memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 1)?;
            let before = memory.snapshot().reserved_bytes;
            for positions in [None, Some([2, 0].as_slice())] {
                let error = projected_payload(
                    &input,
                    &[FieldName::from("n")],
                    &payload_dtype(),
                    positions,
                    CopyPolicy::ValidateValues,
                    context,
                )
                .unwrap_err();
                assert!(error.to_string().contains("reservation"), "{error}");
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            drop(hold);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
