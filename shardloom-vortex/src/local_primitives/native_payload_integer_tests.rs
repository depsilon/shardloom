//! The last surviving output buffer must pay for its storage and its new schema.
//! A source or another receiver's extra owners must die independently.

use super::*;
use crate::{
    local_primitives::logical_field_from_native_array, resident_session::ResidentVortexSession,
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::optimizer::ArrayOptimizer as _;
use vortex::{
    array::arrays::{Primitive, primitive::PrimitiveArrayExt as _},
    buffer::ByteBuffer,
};

fn bytes(array: &ArrayRef) -> ByteBuffer {
    array
        .as_opt::<Primitive>()
        .unwrap()
        .buffer_handle()
        .as_host()
        .clone()
}

fn integers(context: &NativeExecutionContext<'_>, rows: usize) -> Result<ArrayRef> {
    result_batch::build_column(
        &DType::Primitive(PType::U64, Nullability::NonNullable),
        rows,
        &context.native_session().host_allocator(),
        |row| Ok(Value::UInt(100 + row as u64)),
    )
}

#[test]
fn compact_retention_preserves_complete_owners_but_releases_an_oversized_slice() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let original = integers(context, 32_768)?;
            let view = original.slice(30_000..30_032).map_err(vortex_error)?;
            let whole = validation_tests::record(vec![("n", original)], Validity::NonNullable);
            let borrowed = compact_retained_record(whole.clone(), context)?;
            assert_eq!(
                bytes(&logical_field_from_native_array(&borrowed, "n")?).as_ptr(),
                bytes(&logical_field_from_native_array(&whole, "n")?).as_ptr()
            );
            drop((whole, borrowed));
            let record = validation_tests::record(vec![("n", view)], Validity::NonNullable);
            let before = memory.snapshot().reserved_bytes;
            let retained = compact_retained_record(record, context)?;
            let output = logical_field_from_native_array(&retained, "n")?;
            assert_eq!(
                output.as_opt::<Primitive>().unwrap().as_slice::<u64>()[31],
                30_131
            );
            assert!(memory.snapshot().reserved_bytes < before / 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn record_detachment_keeps_one_integer_allocation_and_independent_schema_credit() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let (output, expected) = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let n = integers(context, 32_768)?;
            let raw = bytes(&n);
            let capacity = crate::owned_buffers::whole_allocation(&raw, &memory).unwrap();
            let input = validation_tests::record(vec![("n", n)], Validity::NonNullable);
            let schema =
                crate::native_payload_schema::reserve_schema(input.dtype(), context)?.bytes();
            let before = memory.snapshot();
            // Leave room for the schema and traversal, but not a second allocation.
            let hold = memory.reserve(before.limit_bytes - before.reserved_bytes - (64 << 10))?;
            let (output, scalars) =
                detach_with_scalar_count(&input, CopyPolicy::PreserveUnobserved, context)?;
            drop(hold);
            assert_eq!(scalars, 0);
            let field = logical_field_from_native_array(&output, "n")?;
            let retained = bytes(&field);
            assert_eq!(retained.as_ptr(), raw.as_ptr());
            // A second consumer may not silently pin this delivery's schema.
            assert_eq!(
                crate::owned_buffers::whole_allocation(&retained, &memory),
                None
            );
            assert_eq!(
                crate::owned_buffers::whole_allocation(&raw, &memory),
                Some(capacity)
            );
            assert_eq!(
                field.as_opt::<Primitive>().unwrap().as_slice::<u64>()[32_767],
                32_867
            );
            drop((output, field, input, raw));
            assert_eq!(
                memory.snapshot().reserved_bytes,
                before.reserved_bytes + schema
            );
            Ok((retained, capacity + schema))
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, expected);
    let last = output.slice(24..32);
    drop(output);
    assert_eq!(memory.snapshot().reserved_bytes, expected);
    assert_eq!(&last[..], &103u64.to_ne_bytes());
    drop(last);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

fn check_integer_widths(context: &NativeExecutionContext<'_>) -> Result<()> {
    for ptype in [
        PType::U8,
        PType::U16,
        PType::U32,
        PType::U64,
        PType::I8,
        PType::I16,
        PType::I32,
        PType::I64,
    ] {
        let data = result_batch::build_column(
            &DType::Primitive(ptype, Nullability::NonNullable),
            5,
            &context.native_session().host_allocator(),
            |row| {
                Ok(if ptype.is_signed_int() {
                    Value::Int(i64::try_from(row).unwrap() - 4)
                } else {
                    Value::UInt(row as u64 + 9)
                })
            },
        )?;
        let raw = bytes(&data);
        for validity in [Validity::NonNullable, Validity::AllValid] {
            let value = PrimitiveArray::from_byte_buffer(raw.clone(), ptype, validity).into_array();
            let result = take_with_policy(
                &value,
                None,
                value.dtype(),
                CopyPolicy::ValidateValues,
                context,
            )?;
            assert_eq!(result.dtype(), value.dtype());
            assert_eq!(bytes(&result).as_ptr(), raw.as_ptr());
            assert_eq!(bytes(&result), raw);
        }
    }
    Ok(())
}

#[test]
fn record_detachment_reuses_all_integer_widths_and_refuses_other_owners() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let foreign = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let foreign_memory = foreign.memory().clone();
    let other = foreign
        .with_native_execution_context(&CancellationToken::default(), |context| {
            integers(context, 8)
        })
        .unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            check_integer_widths(context)?;
            let original = integers(context, 8)?;
            let folded = take_with_policy(
                &original,
                None,
                original.dtype(),
                CopyPolicy::ValidateValues,
                context,
            )?;
            let attached =
                crate::owned_buffers::retain_credit(bytes(&original), memory.reserve(7_000)?);
            for value in [
                other,
                PrimitiveArray::from_iter(100u64..108).into_array(),
                original
                    .slice(1..7)
                    .map_err(vortex_error)?
                    .optimize_ctx(context.native_session())
                    .map_err(vortex_error)?,
                folded,
                PrimitiveArray::from_byte_buffer(attached, PType::U64, Validity::NonNullable)
                    .into_array(),
                PrimitiveArray::from_byte_buffer(
                    bytes(&original),
                    PType::U64,
                    Validity::from_iter([true, false, true, true, true, true, true, true]),
                )
                .into_array(),
            ] {
                let copied = take_with_policy(
                    &value,
                    None,
                    value.dtype(),
                    CopyPolicy::ValidateValues,
                    context,
                )?;
                assert_ne!(bytes(&value).as_ptr(), bytes(&copied).as_ptr());
                let mut execution = context.native_session().create_execution_ctx();
                for row in 0..value.len() {
                    assert_eq!(
                        copied
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?,
                        value
                            .execute_scalar(row, &mut execution)
                            .map_err(vortex_error)?
                    );
                }
            }
            Ok(())
        })
        .unwrap();
    drop((foreign, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(foreign_memory.snapshot().reserved_bytes, 0);
}

#[test]
fn record_detachment_preserves_explicit_mapping_mask_and_observed_siblings() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let n = integers(context, 4)?;
            let raw = bytes(&n);
            let bad = PrimitiveArray::from_iter([1.0_f64, f64::NAN, 3.0, 4.0]).into_array();
            let batch = validation_tests::record(vec![("n", n), ("f", bad)], Validity::NonNullable);
            let baseline = memory.snapshot().reserved_bytes;
            let error = detach(&batch, context).unwrap_err();
            assert!(error.to_string().contains("finite"), "{error}");
            assert_eq!(memory.snapshot().reserved_bytes, baseline);
            let stored = detach_with_unobserved_fields(&batch, &[1], context)?;
            let carried = logical_field_from_native_array(&stored, "n")?;
            assert_eq!(bytes(&carried).as_ptr(), raw.as_ptr());
            assert!(
                detach(&stored, context)
                    .unwrap_err()
                    .to_string()
                    .contains("finite")
            );
            let positions = PrimitiveArray::from_iter([3_u64, 0, 3, 2]).into_array();
            let remapped = take_record(&batch, &positions, batch.dtype(), context)?;
            let selected = logical_field_from_native_array(&remapped, "n")?;
            assert_ne!(bytes(&selected).as_ptr(), raw.as_ptr());
            assert_eq!(
                selected.as_opt::<Primitive>().unwrap().as_slice::<u64>(),
                &[103, 100, 103, 102]
            );
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
