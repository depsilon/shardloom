use super::super::{Value, build_column, scalar};
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{VortexSessionExecute as _, memory::HostMemorySessionExt as _};

#[test]
fn packed_marker_matches_complete_column_for_sparse_visits_and_overwrites() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let allocator = context.native_session().host_allocator();
            let mut execution = context.native_session().create_execution_ctx();
            for size in [0usize, 1, 7, 8, 9, 63, 64, 65, 2051] {
                for (nullable, initial) in [
                    (false, Some(false)),
                    (true, None),
                    (true, Some(false)),
                    (true, Some(true)),
                ] {
                    let mut actual = BooleanOutput::new(nullable, size, initial, &allocator)?;
                    let mut expected = vec![initial; size];
                    for i in (0..size).rev().step_by(2).chain((0..size).step_by(3)) {
                        let value = if nullable && i.is_multiple_of(5) {
                            None
                        } else {
                            Some(i % 7 < 4)
                        };
                        actual.set(i, Some(true))?;
                        actual.set(i, value)?;
                        expected[i] = value;
                    }
                    assert!(actual.set(size, Some(true)).is_err());
                    let array = actual.finish(&allocator)?;
                    assert_eq!(array.len(), size);
                    assert_eq!(array.dtype().is_nullable(), nullable);
                    let complete = build_column(array.dtype(), size, &allocator, |i| {
                        Ok(expected[i].map_or(Value::Null, Value::Bool))
                    })?;
                    for row in 0..size {
                        assert_eq!(
                            scalar(&array, row, &mut execution)?,
                            scalar(&complete, row, &mut execution)?
                        );
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn packed_marker_rejects_invalid_nulls_and_releases_partial_allocation() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let allocator = context.native_session().host_allocator();
            assert!(BooleanOutput::new(false, 1, None, &allocator).is_err());
            let mut valid = BooleanOutput::new(false, 3, Some(true), &allocator)?;
            assert!(valid.set(1, None).is_err());
            let value = valid.finish(&allocator)?;
            let mut execution = context.native_session().create_execution_ctx();
            let control = build_column(value.dtype(), 3, &allocator, |_| Ok(Value::Bool(true)))?;
            assert_eq!(
                scalar(&value, 1, &mut execution)?,
                scalar(&control, 1, &mut execution)?
            );
            drop((value, control));
            let snapshot = context.memory().snapshot();
            let held = context
                .memory()
                .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - 136)?;
            let before = context.memory().snapshot().reserved_bytes;
            assert!(BooleanOutput::new(true, 1025, None, &allocator).is_err());
            assert_eq!(context.memory().snapshot().reserved_bytes, before);
            drop(held);
            let mut next = BooleanOutput::new(true, 1025, None, &allocator)?;
            next.set(1024, Some(false))?;
            let output = next.finish(&allocator)?;
            assert_eq!(output.len(), 1025);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
