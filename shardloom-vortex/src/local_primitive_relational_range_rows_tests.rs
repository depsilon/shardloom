// SPDX-License-Identifier: Apache-2.0
use super::super::*;
use super::refine_pages;

#[test]
fn scan_pages_move_once_without_opening_extra_tasks_or_changing_lane_count() {
    let block = 8192;
    let rows = 124_500_u64;
    let mut ranges = split(16, 10);
    let original = ranges.clone();
    let page = refine_pages(&mut ranges, rows, block, 2048);
    assert_eq!(page, 2048);
    assert_eq!(ranges, split(61, 10));
    let visits = |assigned: &[Range<usize>], grain: u64| {
        assigned
            .iter()
            .flat_map(|r| {
                let from = r.start as u64 * grain;
                let to = (r.end as u64 * grain).min(rows);
                (from..to)
                    .step_by(2048)
                    .map(move |at| at..(at + 2048).min(to))
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(visits(&ranges, page), visits(&original, block));
    for (units, lanes, size, step) in [
        (16, 10, rows, 0),
        (16, 10, rows, 3000),
        (16, 10, rows, 8192),
        (16, 10, rows, 16384),
        (16, 4, rows, 2048),
        (16, 1, rows, 2048),
        (10, 10, 81_920, 2048),
    ] {
        let mut ranges = split(units, lanes);
        assert_eq!(refine_pages(&mut ranges, size, block, step), block);
        assert_eq!(ranges, split(units, lanes));
    }
}

#[test]
fn physical_groups_reassign_exact_work_only_when_they_avoid_repeated_visits() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let page = 8192;
            let lens = [6144_u64, 8192, 8192, 8192, 8192, 8192, 8192, 2048];
            let total = lens.iter().sum();
            let Some(mut plan) = admit(&session, total, 7, 4096, 1, ctx)? else {
                return Ok(());
            };
            let before = plan.ranges.clone();
            let granted = plan.workers;
            let memory = ctx.memory().snapshot().reserved_bytes;
            for skipped in [
                vec![page; 7],
                vec![0, page, page, page, page, page, page, page],
                vec![page / 2; 14],
                vec![page / 4; 28],
                vec![page * 2, page, page, page, page, page - 1, 1],
            ] {
                assert!(!plan.align_pages(page, skipped.into_iter(), ctx)?);
                assert_eq!(plan.ranges, before);
            }
            let mut wrong = lens;
            wrong[0] -= 1;
            assert!(plan.align_pages(page, wrong.into_iter(), ctx).is_err());
            assert_eq!(plan.ranges, before);
            assert!(plan.align_pages(page, lens.into_iter(), ctx)?);
            assert_eq!(plan.workers, granted);
            assert_eq!(plan.summary_count(), before.len());
            assert!(plan.ranges.iter().cloned().flatten().eq(0..lens.len()));
            assert_eq!(ctx.memory().snapshot().reserved_bytes, memory);
            Ok(())
        })
        .unwrap();
}

#[test]
fn physical_groups_keep_claims_contiguous_and_preserve_short_last_group() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut lengths = vec![7900_u64; 130];
            lengths.push(1);
            let rows = lengths.iter().sum::<u64>();
            let page = 8192;
            let pages = usize::try_from(rows.div_ceil(page)).unwrap();
            let Some(mut plan) = admit(&session, rows, pages, 4096, 1, ctx)? else {
                return Ok(());
            };
            plan.share_tail(65_536, ctx);
            assert_eq!(plan.schedule, Schedule::Claims);
            let summaries = plan.summary_count();
            assert!(plan.align_pages(page, lengths.iter().copied(), ctx)?);
            assert_eq!(plan.summary_count(), summaries);
            assert_eq!(plan.schedule, Schedule::Claims);
            let mut issued = Vec::new();
            plan.run::<(), _, _>(
                &session,
                ctx,
                |r, _, _| Ok(r),
                None,
                |r| {
                    assert!(!r.is_empty());
                    issued.extend(r);
                    Ok(())
                },
            )?;
            assert!(issued.into_iter().eq(0..lengths.len()));
            Ok(())
        })
        .unwrap();
}

#[test]
fn partial_pages_leave_claims_and_yielding_schedules_intact() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for claim in [true, false] {
                let Some(mut plan) = admit(&session, 1_048_800, 129, 4096, 1, ctx)? else {
                    return Ok(());
                };
                if claim {
                    plan.share_tail(65_536, ctx);
                    assert_eq!(plan.schedule, Schedule::Claims);
                } else {
                    assert!(plan.fit_yielding_reduction(1024, ctx));
                }
                let before = plan.ranges.clone();
                assert_eq!(plan.balance_pages(8192, 2048), 8192);
                assert_eq!(plan.ranges, before);
            }
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn known_group_lengths_improve_the_peak_or_preserve_the_original_boundaries() {
    use super::refine_groups;
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let before = ctx.memory().snapshot().reserved_bytes;
            // Every six-unit sequence using three different lengths including
            // empty groups, under each admissible lane count.
            for mut encoding in 0..3_usize.pow(6) {
                let lengths: [u64; 6] = std::array::from_fn(|_| {
                    let length = [0, 1, 12][encoding % 3];
                    encoding /= 3;
                    length
                });
                let peak = |ranges: &[Range<usize>]| {
                    ranges
                        .iter()
                        .map(|r| lengths[r.clone()].iter().sum::<u64>())
                        .max()
                        .unwrap()
                };
                for lanes in 2..6 {
                    let before = split(6, lanes);
                    let mut after = before.clone();
                    refine_groups(&mut after, lengths.iter().sum(), lengths.into_iter(), ctx)?;
                    assert!(after.iter().all(|r| !r.is_empty()));
                    assert!(after.iter().cloned().flatten().eq(0..6));
                    assert!(after == before || peak(&after) < peak(&before));
                }
            }
            let mut ranges = split(6, 3);
            refine_groups(&mut ranges, 30, [10, 9, 1, 3, 3, 4].into_iter(), ctx)?;
            assert_eq!(ranges, [0..1, 1..3, 3..6]);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn selected_group_sizes_use_the_same_admission_and_reject_inconsistent_counts() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let Some(mut plan) = admit(&session, 40_000, 4, 4096, 1, ctx)? else {
                return Ok(());
            };
            let memory = ctx.memory();
            let before = memory.snapshot().reserved_bytes;
            let pool = Arc::clone(&plan.pool);
            for bad in [[1, 2, 3, 4], [1, u64::MAX, 1, 0], [u64::MAX, 0, 1, 0]] {
                assert!(plan.balance_groups(bad.into_iter(), ctx).is_err());
            }
            assert!(
                plan.balance_groups([0, 0, 40_000].into_iter(), ctx)
                    .is_err()
            );
            plan.balance_groups([20_000, 15_000, 0, 5_000].into_iter(), ctx)?;
            assert_eq!(plan.ranges, [0..1, 1..4]);
            assert_eq!((plan.workers, plan.summary_count()), (2, 2));
            assert!(Arc::ptr_eq(&pool, &plan.pool));
            assert_eq!(memory.snapshot().reserved_bytes, before);
            let mut delivered = Vec::new();
            plan.run::<(), _, _>(
                &session,
                ctx,
                |r, worker, _| {
                    assert_eq!(worker.compute_lanes(), 1);
                    Ok(r)
                },
                None,
                |r| {
                    delivered.push(r);
                    Ok(())
                },
            )?;
            assert_eq!(delivered, [0..1, 1..4]);
            assert_eq!(pool.snapshot().active_workers, 0);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
}

#[test]
fn cancelled_group_planning_publishes_nothing_and_keeps_no_credits() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let token = CancellationToken::default();
    let before = session.memory().snapshot().reserved_bytes;
    let result = session.with_native_execution_context(&token, |ctx| {
        let mut ranges = split(5, 2);
        token.cancel();
        super::refine_groups(&mut ranges, 10, [5, 0, 2, 2, 1].into_iter(), ctx)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, before);
}
