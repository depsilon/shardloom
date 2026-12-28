//! Compare retained row coordinates against an independent batch walk.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use vortex::array::dtype::Nullability;

fn batch(rows: usize, context: &NativeExecutionContext<'_>) -> Result<Batch> {
    Batch::new(
        PrimitiveArray::from_iter(0..u64::try_from(rows).unwrap()).into_array(),
        &[],
        context,
    )
}

#[test]
#[cfg(debug_assertions)]
fn bound_gather_stream_intervals_do_not_allocate_identity_indices() {
    use crate::local_primitives::{completed_result::CompletedRows, native_relational_observation};
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let delivered = session
        .with_native_execution_context(&token, |context| {
            let column = PrimitiveArray::from_iter([8_u64, 3, 5, 5, 4]).into_array();
            let array = StructArray::from_fields(&[("key", column)])
                .unwrap()
                .into_array();
            let mut output = Vec::new();
            let mut store = |batch| {
                output.push(batch);
                Ok(())
            };
            let mut stream = CompletedRows::streaming_native(
                vec![(
                    "key".into(),
                    DType::Primitive(PType::U64, Nullability::NonNullable),
                )],
                &memory,
                2,
                token.clone(),
                context.float_policy(),
                &mut store,
            )?;
            let work = native_relational_observation::Session::start();
            stream.push_native(array, context)?;
            stream.finish_stream()?;
            drop(stream);
            assert_eq!(work.finish().take_index_bytes, 0);
            assert_eq!(
                output.iter().map(ArrayRef::len).collect::<Vec<_>>(),
                [2, 2, 1]
            );
            let mut actual = Vec::new();
            for array in &output {
                let batch = Batch::new(array.clone(), &["key".into()], context)?;
                for row in 0..array.len() {
                    actual.push(batch.raw_cell(row, 0)?);
                }
            }
            assert_eq!(actual, [8, 3, 5, 5, 4].map(Cell::NonnegativeInteger));
            Ok(output)
        })
        .unwrap();
    assert!(memory.snapshot().reserved_bytes > 0);
    drop(delivered);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn checked_coordinate_width_preserves_last_address_and_semantic_ordinals() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            let mut extents = vec![
                (1_usize, PType::U16),
                (65_536, PType::U16),
                (65_537, PType::U32),
                (500_000, PType::U32),
                (5_000_000, PType::U32),
            ];
            if let Ok(end) = usize::try_from(1_u64 << 32) {
                extents.extend([
                    (end, PType::U32),
                    (end + 1, PType::U64),
                    (usize::MAX, PType::U64),
                ]);
            }
            for (len, width) in extents {
                let rows = [Some(len - 1), None, Some(0), Some(len - 1)];
                let mut visits = 0;
                let positions = take_indices(len, rows.len(), true, context, |i| {
                    assert_eq!(visits, i);
                    visits += 1;
                    Ok(rows[i])
                })?;
                assert_eq!(visits, rows.len());
                assert_eq!(
                    positions.array().dtype(),
                    &DType::Primitive(width, Nullability::Nullable)
                );
                assert!(!positions.checked(len)?.1);
                let prefix = positions.prefix(2, context)?;
                drop(positions);
                assert!(prefix.checked(len - 1).is_err());
                let last = prefix.array().execute_scalar(0, &mut execution).unwrap();
                assert_eq!(last.as_primitive().as_::<usize>(), Some(len - 1));
                assert!(
                    prefix
                        .array()
                        .execute_scalar(1, &mut execution)
                        .unwrap()
                        .is_null()
                );
                let error = take_indices(len, 2, false, context, |i| Ok(Some(len - 1 + i)));
                assert!(
                    error
                        .err()
                        .unwrap()
                        .to_string()
                        .contains("index exceeds native input")
                );
                let logical = index_array(1, false, context, |_| Ok(Some(len - 1)))?;
                assert_eq!(logical.dtype().as_ptype(), PType::U64);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn checked_coordinate_prefix_has_its_own_mask_and_original_extent() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut execution = context.native_session().create_execution_ctx();
            for len in [4_usize, 65536, 65537] {
                let indices = take_indices(len, 4, true, context, |row| {
                    Ok([Some(len - 1), Some(0), None, Some(len - 1)][row])
                })?;
                assert!(indices.prefix(5, context).is_err());
                let head = indices.prefix(2, context)?;
                assert!(head.checked(len + 1).is_err());
                assert!(head.checked(len)?.0.all_valid());
                assert!(!indices.checked(len)?.0.all_valid());
                let empty = indices.prefix(0, context)?;
                assert_eq!(empty.array().len(), 0);
                assert_eq!(empty.array().dtype(), indices.array().dtype());
                assert_eq!(empty.array().buffers()[0].backing_capacity(), 0);
                assert!(!empty.checked(len)?.1);
                assert!(empty.checked(len + 1).is_err());
                let input = PrimitiveArray::from_iter(0..u64::try_from(len).unwrap()).into_array();
                drop(indices);
                let output = take_column(&input, &head, input.dtype(), context)?;
                assert_eq!(output.len(), 2);
                for (slot, expected) in [len - 1, 0].into_iter().enumerate() {
                    let value = output.execute_scalar(slot, &mut execution).unwrap();
                    assert_eq!(value.as_primitive().as_::<usize>(), Some(expected));
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bound_gather_detaches_consecutive_rows_and_sizes_gaps_by_source_extent() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let fields = vec![(
        "key".to_owned(),
        DType::Primitive(PType::U64, Nullability::NonNullable),
    )];
    let keys = vec!["key".to_owned()];
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for len in [13_usize, 65536, 65537] {
                let column = PrimitiveArray::from_iter(0..len as u64).into_array();
                let array = StructArray::from_fields(&[("key", column)])
                    .unwrap()
                    .into_array();
                for (rows, gather) in [
                    (&[1, 2, 3][..], false),
                    (&[len - 2, len - 1], false),
                    (&[], false),
                    (&[len - 1, 0, len - 1], true),
                    (&[len - 1, 0, 4, 1], true),
                ] {
                    #[cfg(debug_assertions)]
                    let work =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let result = take_batch(&array, &fields, rows, context)?;
                    let batch = Batch::new(result, &keys, context)?;
                    assert_eq!(batch.array.len(), rows.len());
                    for (slot, &row) in rows.iter().enumerate() {
                        assert_eq!(
                            batch.raw_cell(slot, 0)?,
                            Cell::NonnegativeInteger(row as u64)
                        );
                    }
                    #[cfg(debug_assertions)]
                    {
                        let width = if len <= 65536 { 2 } else { 4 };
                        let expected = if gather { rows.len() as u64 * width } else { 0 };
                        let work = work.finish();
                        assert_eq!(work.take_index_bytes, expected, "{len} {rows:?}");
                        assert_eq!(work.raw_index_rows_validated, 0);
                        assert_eq!(
                            work.bound_index_rows_reused,
                            if gather { rows.len() as u64 } else { 0 }
                        );
                    }
                    #[cfg(not(debug_assertions))]
                    let _ = gather;
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn row_coordinates_follow_real_extents_through_partial_and_irregular_batches() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let irregular: Vec<_> = (0..77).map(|i| i * 11 % 17).collect();
            for sizes in [
                &irregular[..],
                &[0, 0][..],
                &[0, 1, 0, 1, 1, 0],
                &[3, 3, 0, 3, 2],
                &[2048, 2048, 2048, 2048, 1],
                &[7, 3, 7, 4, 7],
                &[3, 0, 9, 3, 1],
                &[1, 8, 7, 9, 5],
            ] {
                let mut table = Table::new(context.memory())?;
                let mut expected = Vec::new();
                let mut count = 0;
                for &size in sizes {
                    let start = expected.len();
                    expected.extend((0..size).map(|local| (count, local)));
                    count += usize::from(size != 0);
                    assert_eq!(table.push(batch(size, context)?)?, start..expected.len());
                    assert_eq!(table.rows(), expected.len());
                    assert!(table.locate(expected.len()).is_err());
                    assert!(table.locate(usize::MAX).is_err());
                    for (row, &coordinates) in expected.iter().enumerate().rev() {
                        assert_eq!(table.locate(row)?, coordinates, "{sizes:?} row={row}");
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
fn retained_prefix_restarts_coordinate_proof_after_dropping_a_larger_batch() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut table = Table::new(context.memory())?;
            table.push(batch(3, context)?)?;
            table.push(batch(19, context)?)?;
            assert_eq!(table.retain_first_if_unchanged(&[0, 2, 1]), None);
            assert_eq!(table.locate(21)?, (1, 18));
            table.push(batch(7, context)?)?;
            assert_eq!(table.retain_first_if_unchanged(&[0, 1, 25]), None);
            assert_eq!(table.locate(25)?, (2, 3));
            assert_eq!(table.retain_first_if_unchanged(&[0, 1, 2]), Some(24));
            assert!(table.locate(3).is_err());
            table.push(batch(3, context)?)?;
            table.push(batch(1, context)?)?;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            for row in 0..7 {
                assert_eq!(table.locate(row)?, (row / 3, row % 3));
            }
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(counts.row_location_searches, 7);
                assert_eq!(counts.row_location_binary_searches, 0);
            }
            table.push(batch(1, context)?)?;
            #[cfg(debug_assertions)]
            let observation = super::super::native_relational_observation::Session::start();
            assert_eq!(table.locate(7)?, (3, 0));
            #[cfg(debug_assertions)]
            assert_eq!(observation.finish().row_location_binary_searches, 1);
            Ok(())
        })
        .unwrap();
}

#[test]
fn retained_stride_rejects_wrapped_or_missing_interiors() {
    let mut stride = SegmentPositions::default();
    assert!(stride.locate(0).is_none());
    let width = usize::MAX / 2 + 1;
    stride.observe(0, 0, width);
    stride.observe(1, width, width - 1);
    assert_eq!(stride.locate(usize::MAX - 1), Some((1, width - 2)));
    stride.observe(2, 0, 1);
    assert!(stride.locate(0).is_none());
    stride.observe(0, 0, 3);
    stride.observe(1, 6, 3);
    assert!(stride.locate(6).is_none());
}
