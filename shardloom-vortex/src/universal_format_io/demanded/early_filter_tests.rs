//! Native key batches and payload batches can split the same rows differently.
use super::*;
use crate::{
    local_primitives::native_relational_observation,
    resident_memory_source::{MemoryColumn, MemoryColumnValues, OwnedMemoryColumn},
};
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::{
    VortexSessionExecute as _,
    arrays::{Chunked, chunked::ChunkedArrayExt as _},
};

fn stream(session: &ResidentVortexSession) -> Result<StagedKeyStream> {
    let memory = session.shared_memory_pool();
    let mut chunks = ReservedVec::new(&memory)?;
    for values in [vec![3, 4], vec![9, 7, 5]] {
        let column = OwnedMemoryColumn::int64(session, "k", values, None)?;
        let mut columns = ReservedVec::new(&memory)?;
        columns.push(column.array().clone())?;
        chunks.push(KeyBatch {
            rows: column.array().len(),
            columns,
            metadata_bytes: 0,
        })?;
    }
    Ok(StagedKeyStream::new(
        chunks,
        vec![ColumnSlot::Payload(0), ColumnSlot::Key(0)],
        vec!["v".into(), "k".into()],
        SourceFilterSatisfaction::default(),
    ))
}

fn payload(session: &ResidentVortexSession, values: &[i64]) -> Result<ResidentMemorySource> {
    ResidentMemorySource::from_batch_columns(
        session,
        &[MemoryColumn {
            name: "v",
            values: MemoryColumnValues::Int64NonNullable(values),
        }],
    )
}

#[test]
fn staged_sparse_keys_share_one_checked_mapping_across_columns() {
    use super::super::retain_keys;
    use vortex::{
        array::{
            IntoArray as _,
            arrays::{PrimitiveArray, StructArray},
        },
        mask::Mask,
    };
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let input = StructArray::from_fields(&[
                ("key", PrimitiveArray::from_iter(0..9_i64).into_array()),
                (
                    "other",
                    PrimitiveArray::from_iter(100..109_i64).into_array(),
                ),
            ])
            .unwrap()
            .into_array();
            let expected = [0_usize, 2, 5, 8];
            let mask = Mask::from_indices(input.len(), expected);
            let work = native_relational_observation::Session::start();
            let output = retain_keys(&input, &mask, &[1, 0], context)?;
            let work = work.finish();
            let mut execution = context.native_session().create_execution_ctx();
            for (column, start) in output.values.iter().zip([100_i64, 0]) {
                assert_eq!(column.len(), expected.len());
                for (slot, row) in expected.into_iter().enumerate() {
                    let actual = column.execute_scalar(slot, &mut execution).unwrap();
                    assert_eq!(
                        actual.as_primitive().as_::<i64>(),
                        Some(start + i64::try_from(row).unwrap())
                    );
                }
            }
            assert_eq!(output.values.len(), 2);
            assert_eq!(work.take_index_bytes, 8);
            assert_eq!(work.raw_index_rows_validated, 0);
            assert_eq!(work.bound_index_rows_reused, 8);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn staged_keys_join_slices_without_an_identity_take_or_copy() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let held = session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut staged = stream(&session)?;
            let mut execute = context.native_session().create_execution_ctx();
            let mut held = None;
            for values in [&[30_i64][..], &[40, 90, 70], &[50]] {
                let input = payload(&session, values)?;
                let work = native_relational_observation::Session::start();
                let source = staged.compose_batch(&input, values.len(), &session, context)?;
                let work = work.finish();
                let result = source.batch_array(context)?.as_::<Struct>();
                for (i, &expected) in values.iter().enumerate() {
                    for (column, value) in [expected, expected / 10].into_iter().enumerate() {
                        let scalar = result
                            .unmasked_field(column)
                            .execute_scalar(i, &mut execute)
                            .unwrap();
                        assert_eq!(scalar.as_primitive().as_::<i64>(), Some(value));
                    }
                }
                assert_eq!(work.take_index_bytes, 0);
                let keys = result.unmasked_field(1);
                if values.len() > 1 {
                    let chunks = keys.as_::<Chunked>();
                    assert_eq!(chunks.nchunks(), 2);
                    assert_eq!(chunks.chunk(0).len(), 1);
                    assert_eq!(chunks.chunk(1).len(), 2);
                    held = Some(chunks.chunk(1).clone());
                }
            }
            assert_eq!(staged.chunks.len(), 0);
            assert_eq!(staged.offset, 0);
            Ok(held.unwrap())
        })
        .unwrap();
    drop(session);
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(held);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn staged_keys_deny_before_advancing_or_losing_original_key_owners() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut staged = stream(&session)?;
            let candidate = payload(&session, &[30, 40, 90])?;
            let state = memory.snapshot();
            let pressure = memory.reserve(state.limit_bytes - state.reserved_bytes)?;
            let error = staged
                .compose_batch(&candidate, 3, &session, context)
                .err()
                .unwrap();
            assert!(
                error.to_string().contains("memory reservation denied"),
                "{error}"
            );
            drop(pressure);
            assert_eq!((staged.chunks.len(), staged.offset), (2, 0));
            let error = staged
                .compose_batch(&payload(&session, &[0; 6])?, 6, &session, context)
                .err()
                .unwrap();
            assert!(error.to_string().contains("ended before"), "{error}");
            assert_eq!((staged.chunks.len(), staged.offset), (2, 0));
            let full = staged.compose_batch(
                &payload(&session, &[30, 40, 90, 70, 50])?,
                5,
                &session,
                context,
            )?;
            assert_eq!(full.row_count(), 5);
            assert_eq!(staged.chunks.len(), 0);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
