//! Exercise the actual session pool. Hold one range at an explicit gate
//! so a peer must finish unassigned work before the first publication.
use super::super::*;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

#[test]
fn unassigned_tail_keeps_source_order_and_the_original_worker_and_memory_grants() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let Some(mut plan) = admit(&session, 1_000_003, 31, 4096, 1, ctx)? else {
                return Ok(());
            };
            let pool = Arc::clone(&plan.pool);
            let memory = ctx.memory();
            let baseline = memory.snapshot().reserved_bytes;
            assert!(plan.fit_retained(4096, 1024, ctx));
            plan.share_tail(65_536, ctx);
            assert_eq!(plan.workers, 2);
            assert_eq!(plan.ranges, [0..8, 8..16, 16..20, 20..24, 24..28, 28..31]);
            let (tx, rx) = mpsc::channel();
            let ready = Mutex::new(rx);
            let parent = std::thread::current().id();
            let active = Arc::new(AtomicUsize::new(0));
            let current = Arc::clone(&active);
            let mut emitted = vec![];
            let mut lanes = vec![];
            plan.run::<(), _, _>(
                &session,
                ctx,
                move |range, worker, _| {
                    assert_eq!(worker.compute_lanes(), 1);
                    assert!(current.fetch_add(1, Ordering::SeqCst) < 2);
                    let thread = std::thread::current().id();
                    if range.start == 0 {
                        ready
                            .lock()
                            .unwrap()
                            .recv_timeout(Duration::from_secs(10))
                            .map_err(|_| failed("no worker could claim the last range"))?;
                    }
                    if range.end == 31 {
                        tx.send(()).unwrap();
                    }
                    current.fetch_sub(1, Ordering::SeqCst);
                    Ok((range, thread))
                },
                None,
                |(range, lane)| {
                    assert_eq!(std::thread::current().id(), parent);
                    assert!(memory.snapshot().reserved_bytes > baseline);
                    emitted.extend(range);
                    lanes.push(lane);
                    Ok(())
                },
            )?;
            assert!(emitted.into_iter().eq(0..31));
            assert_ne!(lanes[0], parent);
            assert!(lanes[1..].iter().all(|t| *t == parent));
            assert_eq!(active.load(Ordering::SeqCst), 0);
            assert_eq!(pool.snapshot().active_workers, 0);
            assert_eq!(ctx.compute_lanes(), 2);
            assert_eq!(memory.snapshot().reserved_bytes, baseline);
            Ok(())
        })
        .unwrap();
}

#[test]
fn claims_preserve_prior_failures_and_release_completed_and_unclaimed_state() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            for fault in ["initial", "merge", "tail", "panic", "ok"] {
                let Some(mut plan) = admit(&session, 1_048_576, 24, 4096, 1, ctx)? else {
                    return Ok(());
                };
                let memory = ctx.memory();
                let before = memory.snapshot().reserved_bytes;
                assert!(plan.fit_retained(4096, 1024, ctx));
                plan.share_tail(65_536, ctx);
                assert_eq!(plan.schedule, Schedule::Claims);
                assert!(!plan.fit_yielding_reduction(1, ctx));
                assert!(!plan.fit_retained(0, 0, ctx));
                assert_eq!(plan.schedule, Schedule::Claims);
                let mut merged = Vec::new();
                let result = plan.run::<(), _, _>(
                    &session,
                    ctx,
                    move |range, w, _| {
                        if range.start == 0 && fault == "initial" {
                            return Err(failed("first source error"));
                        }
                        if range.start == 15 {
                            assert_ne!(fault, "panic", "injected failure in unassigned work");
                            if fault != "ok" {
                                return Err(failed("late source error"));
                            }
                        }
                        Ok((range.start, w.memory().reserve(1024)?))
                    },
                    None,
                    |(first, _owner)| {
                        if first == 12 && fault == "merge" {
                            return Err(failed("earlier merge error"));
                        }
                        merged.push(first);
                        Ok(())
                    },
                );
                let (expected, prefix): (&str, &[usize]) = match fault {
                    "initial" => ("first source error", &[]),
                    "merge" => ("earlier merge error", &[0, 6]),
                    "tail" => ("late source error", &[0, 6, 12]),
                    "panic" => ("compute worker task panicked", &[0, 6, 12]),
                    _ => ("", &[0, 6, 12, 15, 18, 21]),
                };
                if fault == "ok" {
                    result?;
                } else {
                    let err = result.unwrap_err();
                    assert!(err.to_string().contains(expected), "{err}");
                }
                assert_eq!(merged, prefix);
                assert!(!token.is_cancelled());
                assert_eq!(memory.snapshot().reserved_bytes, before);
                assert_eq!(ctx.compute_lanes(), 2);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn cancelling_a_claim_drains_every_lane_and_releases_the_shared_credits() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let Some(pool) = session.shared_compute_pool(2).unwrap() else {
        return;
    };
    let before = session.memory().snapshot().reserved_bytes;
    let parent = CancellationToken::default();
    let trigger = parent.clone();
    let result = session.with_native_execution_context(&parent, |ctx| {
        let mut plan = admit(&session, 1_048_576, 24, 4096, 1, ctx)?.unwrap();
        assert!(plan.fit_retained(4096, 1024, ctx));
        plan.share_tail(65_536, ctx);
        let result = plan.run::<(), _, _>(
            &session,
            ctx,
            move |range, worker, _| {
                let lease = worker.memory().reserve(1024)?;
                if range.start == 15 {
                    trigger.cancel();
                }
                worker.check_cancelled()?;
                Ok((range.start, lease))
            },
            None,
            |(position, _owner)| {
                assert!(position < 15);
                Ok(())
            },
        );
        assert_eq!(ctx.compute_lanes(), 2);
        assert_eq!(pool.snapshot().active_workers, 0);
        assert_eq!(pool.snapshot().queued_jobs, 0);
        result
    });
    assert!(parent.is_cancelled());
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, before);
}

#[test]
fn a_tail_requires_whole_units_sufficient_work_and_room_for_every_summary() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for (rows, units, credit, state, retained, yield_partials) in [
                (1_000_000, 3, 1, 1024, 0, false),
                (1_000_000, 8, 2, 1024, 0, false),
                (65_535, 8, 1, 1024, 0, false),
                (1_000_000, 8, 1, 8 << 20, 0, false),
                (1_000_000, 8, 1, 1024, u64::MAX, false),
                (1_000_000, 8, 1, 1024, 0, true),
            ] {
                let Some(mut plan) = admit(&session, rows, units, 4096, credit, ctx)? else {
                    return Ok(());
                };
                if yield_partials {
                    assert!(plan.fit_yielding_reduction(1024, ctx));
                }
                let before = plan.ranges.clone();
                if plan.fit_retained(retained, state, ctx) {
                    plan.share_tail(65_536, ctx);
                }
                assert_ne!(plan.schedule, Schedule::Claims);
                assert_eq!(plan.ranges, before);
            }
            Ok(())
        })
        .unwrap();
}
