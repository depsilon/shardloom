use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;

#[test]
fn direct_join_aggregate_borrows_match_positions_through_sliced_stages() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let left = (0..4097_usize).map(|n| 7 * n + 12).collect::<Vec<_>>();
    let right = (0..4097_usize).rev().collect::<Vec<_>>();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let baseline = memory.snapshot().reserved_bytes;
            let pressure = memory.reserve(memory.snapshot().limit_bytes - baseline - 1)?;
            let parent = Frame::extend(None, &left, Some(&right), context)?;
            assert!(std::ptr::eq(parent.source_rows(0)?, left.as_slice()));
            assert!(std::ptr::eq(parent.source_rows(1)?, right.as_slice()));
            let ids = [100, 101, 102, 103, 104];
            let added = [6, 3, 3, 4, 2];
            let child = Frame::extend(Some(&parent), &ids, Some(&added), context)?;
            let leaf = Frame::extend(Some(&child), &[2, 3], Some(&[8, 7]), context)?;
            assert!(std::ptr::eq(
                leaf.source_rows(0)?,
                left.get(102..104).unwrap()
            ));
            assert!(std::ptr::eq(
                leaf.source_rows(1)?,
                right.get(102..104).unwrap()
            ));
            assert!(std::ptr::eq(leaf.source_rows(2)?, added.get(2..4).unwrap()));
            assert_eq!(leaf.source_rows(3)?, &[8, 7]);
            assert!(leaf.source_rows(4).is_err());
            let tail = [0, 1];
            assert!(Frame::append(&leaf, &[0]).is_err());
            let shared = Frame::append(&leaf, &tail)?;
            assert!(std::ptr::eq(shared.source_rows(4)?, tail.as_slice()));
            for source in 0..4 {
                assert!(std::ptr::eq(
                    shared.source_rows(source)?,
                    leaf.source_rows(source)?
                ));
            }
            assert_eq!(
                memory.snapshot().reserved_bytes,
                baseline + pressure.bytes()
            );
            drop(pressure);
            // Equal endpoints cannot certify the intervening coordinates.
            let mapped = Frame::extend(Some(&child), &[0, 2, 2, 3], Some(&[5, 4, 3, 2]), context)?;
            assert_eq!(mapped.source_rows(0)?, &[712, 726, 726, 733]);
            assert_eq!(mapped.source_rows(1)?, &[3996, 3994, 3994, 3993]);
            assert_eq!(mapped.source_rows(2)?, &[6, 3, 3, 4]);
            assert!(memory.snapshot().reserved_bytes > baseline);
            let selected = Frame::extend(Some(&mapped), &[1, 2], Some(&[1, 0]), context)?;
            assert_eq!(selected.source_rows(2)?, &[3, 3]);
            assert_eq!(selected.source_rows(3)?, &[4, 3]);
            drop(selected);
            drop(mapped);
            for invalid in [&[4, 5][..], &[0, 8], &[usize::MAX], &[usize::MAX, 0]] {
                let result = Frame::extend(
                    Some(&child),
                    invalid,
                    Some(&added[..invalid.len()]),
                    context,
                );
                assert!(result.is_err());
                assert_eq!(memory.snapshot().reserved_bytes, baseline);
            }
            assert!(Frame::extend(None, &[1], Some(&[]), context).is_err());
            let empty = Frame::extend(Some(&leaf), &[], Some(&[]), context)?;
            for source in 0..5 {
                assert_eq!(empty.source_rows(source)?, &[] as &[usize]);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn direct_join_aggregate_match_frame_refunds_on_denial_and_cancel() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let error = session
        .with_native_execution_context(&token, |context| {
            let parent = Frame::extend(None, &[3, 7], Some(&[4, 2]), context)?;
            let initial = memory.snapshot().reserved_bytes;
            let pressure = memory.reserve(memory.snapshot().limit_bytes - initial - 1)?;
            assert!(Frame::extend(Some(&parent), &[1, 0], Some(&[9, 8]), context).is_err());
            assert_eq!(memory.snapshot().reserved_bytes, initial + pressure.bytes());
            drop(pressure);
            let child = Frame::extend(Some(&parent), &[1, 0], Some(&[9, 8]), context)?;
            assert_eq!(child.source_rows(0)?, &[7, 3]);
            assert_eq!(child.source_rows(1)?, &[2, 4]);
            assert_eq!(child.source_rows(2)?, &[9, 8]);
            drop(child);
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            token.cancel();
            assert!(Frame::extend(None, &[], Some(&[]), context).is_err());
            assert!(Frame::extend(Some(&parent), &[0], Some(&[1]), context).is_err());
            assert!(Frame::extend(Some(&parent), &[1, 0], Some(&[9, 8]), context).is_err());
            assert_eq!(memory.snapshot().reserved_bytes, initial);
            assert_eq!(parent.source_rows(0)?, &[3, 7]);
            Ok(())
        })
        .unwrap_err();
    assert!(error.to_string().contains("execution cancelled"), "{error}");
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn match_gather_drops_dead_coordinates_but_checks_every_parent_row() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let parent = Frame::extend(None, &[3, 1, 5, 7], Some(&[10, 11, 12, 13]), ctx)?;
            let ids = [3, 1, 1, 2];
            let initial = ctx.memory().snapshot().reserved_bytes;
            let full = Frame::extend(Some(&parent), &ids, Some(&ids), ctx)?;
            let bytes = ctx.memory().snapshot().reserved_bytes - initial;
            drop(full);
            let child = Frame::select(Some(&parent), &ids, Some(&ids), ctx, |source| source == 1)?;
            assert!(child.source_rows(0).is_err());
            assert_eq!(child.source_rows(1)?, &[13, 11, 11, 12]);
            assert_eq!(child.source_rows(2)?, &ids);
            assert!(ctx.memory().snapshot().reserved_bytes - initial < bytes);
            let grandchild = Frame::select(Some(&child), &[3, 0], None, ctx, |source| source == 1)?;
            assert_eq!(grandchild.source_rows(1)?, &[12, 13]);
            assert!(grandchild.source_rows(0).is_err());
            drop(grandchild);
            drop(child);
            for bad in [&[2, 4, 0][..], &[4], &[0, usize::MAX, 2]] {
                assert!(Frame::select(Some(&parent), bad, None, ctx, |_| false).is_err());
            }
            let empty = Frame::select(Some(&parent), &ids, None, ctx, |_| false)?;
            assert_eq!(empty.len(), 4);
            assert!(empty.source_rows(0).is_err() && empty.source_rows(1).is_err());
            drop(empty);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn direct_join_aggregate_absent_build_stays_inaccessible_across_later_selections() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let probe = Frame::extend(None, &[3, 4, 8, 9], None, ctx)?;
            assert_eq!(probe.len(), 4);
            assert!(probe.source_rows(1).is_err());
            let slice = Frame::extend(Some(&probe), &[1, 2, 3], Some(&[10, 20, 30]), ctx)?;
            let filtered = Frame::extend(Some(&slice), &[2, 0, 2], None, ctx)?;
            assert_eq!(filtered.source_rows(0)?, &[9, 4, 9]);
            assert_eq!(filtered.source_rows(2)?, &[30, 10, 30]);
            assert!(filtered.source_rows(1).is_err());
            assert!(filtered.source_rows(3).is_err());
            assert!(Frame::extend(Some(&filtered), &[3], None, ctx).is_err());
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
