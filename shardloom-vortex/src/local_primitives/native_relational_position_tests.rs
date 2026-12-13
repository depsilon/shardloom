//! Compare retained row coordinates against an independent batch walk.

use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;

fn batch(rows: usize, context: &NativeExecutionContext<'_>) -> Result<Batch> {
    Batch::new(
        PrimitiveArray::from_iter(0..u64::try_from(rows).unwrap()).into_array(),
        &[],
        context,
    )
}

#[test]
fn row_coordinates_follow_real_extents_through_partial_and_irregular_batches() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for sizes in [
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
            assert!(!table.retain_first_if_unchanged(&[0, 2, 1]));
            assert_eq!(table.locate(21)?, (1, 18));
            assert!(table.retain_first_if_unchanged(&[0, 1, 2]));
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
