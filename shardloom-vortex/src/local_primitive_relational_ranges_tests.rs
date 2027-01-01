//! A range is not retired until its output and summary have been accepted.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
thread_local! {
    pub(super) static HANDOFFS: std::cell::RefCell<Option<mpsc::Sender<usize>>> = const {
        std::cell::RefCell::new(None)
    };
}

/// Watch this caller's workers at the real bounded send. Never change the
/// channel depth, scheduling or backpressure to arrange a test interleaving.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(in crate::local_primitives::prepared_relational) fn observe_handoffs<T>(
    run: impl FnOnce(Receiver<usize>, usize) -> T,
) -> T {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            HANDOFFS.take();
        }
    }

    let (sender, receiver) = mpsc::channel();
    HANDOFFS.with_borrow_mut(|current| {
        assert!(current.is_none());
        *current = Some(sender);
    });
    let _reset = Reset;
    run(receiver, BOUNDED_CHANNEL_DEPTH)
}

#[test]
fn a_provider_or_nested_worker_cannot_spend_the_same_lanes_twice() {
    let resident = ResidentVortexSession::for_provider(32 << 20, 4).unwrap();
    let token = CancellationToken::default();
    resident
        .with_native_execution_context(&token, |ctx| {
            assert_eq!(ctx.compute_lanes(), 1);
            assert!(admit(&resident, 65_536, 8, 4096, 1, ctx)?.is_none());
            assert!(ctx.shared_compute_pool(4)?.is_none());
            Ok(())
        })
        .unwrap();

    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&token, |ctx| {
            let grant = ctx.cpu_lanes();
            assert_eq!(ctx.compute_lanes(), grant);
            assert!(ctx.lease_background(grant).is_err());
            let failed: Result<((), usize)> =
                session.with_owned_execution_drivers(ctx, true, || {
                    assert_eq!(ctx.compute_lanes(), 1);
                    assert!(admit(&session, 65_536, 8, 4096, 1, ctx)?.is_none());
                    let ((), nested) =
                        session.with_owned_execution_drivers(ctx, true, || Ok(()))?;
                    assert_eq!(nested, 0);
                    Err(failed("injected driver failure"))
                });
            assert!(
                failed
                    .unwrap_err()
                    .to_string()
                    .contains("injected driver failure")
            );
            assert_eq!(ctx.compute_lanes(), grant);
            let Some(plan) = admit(&session, 65_536, 8, 4096, 1, ctx)? else {
                assert_eq!(grant, 1);
                return Ok(());
            };
            let mut merged = 0;
            let owner = session.clone();
            plan.run::<(), _, _>(
                &session,
                ctx,
                move |range, worker, _| {
                    assert_eq!(worker.cpu_lanes(), 1);
                    assert_eq!(worker.compute_lanes(), 1);
                    assert!(admit(&owner, 65_536, 8, 4096, 1, worker)?.is_none());
                    assert!(worker.shared_compute_pool(4)?.is_none());
                    let ((), nested) =
                        owner.with_owned_execution_drivers(worker, true, || Ok(()))?;
                    assert_eq!(nested, 0);
                    Ok(range.len())
                },
                None,
                |rows| {
                    assert_eq!(ctx.compute_lanes(), 1);
                    assert!(admit(&session, 65_536, 8, 4096, 1, ctx)?.is_none());
                    merged += rows;
                    Ok(())
                },
            )?;
            assert_eq!(merged, 8);
            assert_eq!(ctx.compute_lanes(), grant);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_cursor_obeys_lane_credits_orders_errors_and_releases_pending_batches() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let Some(pool) = session.shared_compute_pool(4).unwrap() else {
        return;
    };
    let _limit = pool.scope_active_worker_limit(1);
    let caller = std::thread::current().id();
    for fail_at in ["cursor", "worker", "both", "merge", "cancel", "none"] {
        let token = CancellationToken::default();
        let call = session.with_native_execution_context(&token, |ctx| {
            let Some(plan) = admit(&session, 65_536, 8, 4096, 1, ctx)? else {
                return Ok(());
            };
            assert_eq!(plan.workers, 2);
            let initial = ctx.memory().snapshot().reserved_bytes;
            let grant = ctx.compute_lanes();
            let mut seen = Vec::new();
            let published = std::cell::Cell::new(0);
            let result = plan.reduce_stream(
                &session,
                ctx,
                |send| {
                    assert_eq!(ctx.compute_lanes(), grant - 1);
                    for i in 0..9 {
                        assert!(i - published.get() < 2);
                        if i == 5 && matches!(fail_at, "cursor" | "both") {
                            return Err(failed("cursor"));
                        }
                        if i == 5 && fail_at == "cancel" {
                            token.cancel();
                        }
                        send((i, ctx.memory().reserve(4096)?))?;
                    }
                    Ok(9)
                },
                move |(i, lease), worker| {
                    assert_eq!(worker.compute_lanes(), 1);
                    if (4..=5).contains(&i) && matches!(fail_at, "worker" | "both") {
                        return Err(failed(if i == 4 { "worker 4" } else { "worker 5" }));
                    }
                    Ok((i, std::thread::current().id() == caller, lease))
                },
                |(i, inline, _lease)| {
                    assert_eq!(inline, i % 2 == 1);
                    assert_eq!(i, published.get());
                    if i == 4 && fail_at == "merge" {
                        return Err(failed("merge"));
                    }
                    seen.push(i);
                    published.set(i + 1);
                    Ok(())
                },
            );
            match fail_at {
                "none" => {
                    assert_eq!(result?, 9);
                    assert_eq!(seen, (0..9).collect::<Vec<_>>());
                }
                "cancel" => assert!(result.is_err() && token.is_cancelled()),
                "worker" | "both" => assert!(result.unwrap_err().to_string().contains("worker 4")),
                name => assert!(result.unwrap_err().to_string().contains(name)),
            }
            assert_eq!(ctx.compute_lanes(), grant);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, initial);
            Ok(())
        });
        if token.is_cancelled() {
            assert!(call.is_err());
        } else {
            call.unwrap();
        }
    }
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn assistance_keeps_every_source_unit_once_and_respects_work_and_memory_limits() {
    use assist::Ownership;
    let session = ResidentVortexSession::new(64 << 20, 6).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let Some(mut plan) = admit(&session, 2_000_000, 3, 4096, 1, ctx)? else {
                return Ok(());
            };
            let original = plan.ranges.clone();
            for (grain, cost) in [(0, 512), (1_000_000, 512), (262_144, 64 << 20)] {
                plan.assist_readers(grain, Some(cost), ctx);
                assert_eq!(plan.schedule, Schedule::Ranges);
                assert_eq!(plan.ranges, original);
            }
            let grant = ctx.compute_lanes().min(6);
            for (fixed, ownership) in [(None, Ownership::Move), (Some(512), Ownership::Split)] {
                let mut plan = admit(&session, 2_000_000, 3, 4096, 1, ctx)?.unwrap();
                plan.assist_readers(262_144, fixed, ctx);
                assert_eq!(
                    plan.schedule,
                    Schedule::Assist {
                        extra: grant.saturating_sub(3),
                        ownership
                    }
                );
                assert_eq!(plan.workers, grant);
                assert_eq!(plan.ranges.len(), grant);
                assert_eq!(plan.summary_count(), grant.min(3));
                assert!(plan.ranges.clone().into_iter().flatten().eq(0..3));
                assert!(plan.ranges.iter().skip(3).all(Range::is_empty));
                // A selected schedule cannot be resplit by a second proof.
                plan.share_tail(1, ctx);
                assert!(!plan.fit_yielding_reduction(1, ctx));
                plan.assist_readers(1, Some(1), ctx);
                assert_eq!(
                    plan.schedule,
                    Schedule::Assist {
                        extra: grant.saturating_sub(3),
                        ownership
                    }
                );
            }
            // A capillary unit can cover two decoder units. Only moving
            // the existing state avoids the extra merge at this size.
            let mut uneven = admit(&session, 3 * 131_072, 3, 4096, 1, ctx)?.unwrap();
            uneven.assist_readers(262_144, Some(512), ctx);
            assert_eq!(uneven.schedule, Schedule::Ranges);
            uneven.assist_readers(262_144, None, ctx);
            assert!(matches!(
                uneven.schedule,
                Schedule::Assist {
                    ownership: Ownership::Move,
                    ..
                }
            ));
            assert_eq!(uneven.summary_count(), grant.min(3));
            assert!(uneven.ranges.into_iter().flatten().eq(0..3));
            let mut many = admit(&session, 20_000_000, 32, 4096, 1, ctx)?.unwrap();
            many.assist_readers(262_144, Some(512), ctx);
            assert_eq!(many.schedule, Schedule::Ranges);
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn movable_state_respects_reader_supply_pool_limits_and_existing_batch_ownership() {
    let session = ResidentVortexSession::new(64 << 20, 5).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let Some(mut plan) = admit(&session, 1 << 20, 3, 4096, 1, ctx)? else {
                return Ok(());
            };
            let mut short = admit(&session, 65_536, 3, 4096, 1, ctx)?.unwrap();
            short.assist_readers(1, None, ctx);
            assert_eq!(short.schedule, Schedule::Ranges);
            let mut cursor = admit(&session, 1 << 20, 3, 4096, 1, ctx)?.unwrap();
            cursor.schedule = Schedule::Batches { depth: 1 };
            cursor.assist_readers(1, None, ctx);
            cursor.share_tail(1, ctx);
            assert_eq!(cursor.schedule, Schedule::Batches { depth: 1 });
            assert!(!cursor.fit_yielding_reduction(1, ctx));
            if ctx.compute_lanes() > 2 {
                let pool = Arc::clone(&plan.pool);
                let _limit = pool.scope_active_worker_limit(1);
                plan.assist_readers(1, None, ctx);
                assert_eq!(plan.schedule, Schedule::Ranges);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn a_fixed_reader_budget_never_turns_more_lanes_into_an_all_or_nothing_decline() {
    let session = ResidentVortexSession::new(128 << 20, 10).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let workspace = 512 << 10;
            let grant = |bytes| Budget::new(workspace, bytes).admit(&session, 131_073, 23, 2, ctx);
            assert!(grant(2 * workspace - 1)?.is_none());
            assert!(grant(0)?.is_none());
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            for capacity in [2, 4, 10, 11] {
                let bytes = capacity * workspace + workspace - 1;
                let mut plan = grant(bytes)?.unwrap();
                let expected = ctx.compute_lanes().min(usize::try_from(capacity).unwrap());
                assert_eq!(plan.workers, expected);
                assert_eq!(plan.task_count(), 2 * expected);
                assert_eq!(plan.mean_rows, 131_073_usize.div_ceil(2 * expected));
                assert!(plan.fit_retained(0, 0, ctx));
                assert_eq!(plan.workers, expected);
                assert!(plan.ranges.into_iter().flatten().eq(0..23));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordered_delivery_charges_open_cursors_once_and_every_live_batch() {
    use crate::native_work_sizing::ReaderCost;
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let cursor = 2 << 20;
            let batch = 128 << 10;
            let cost = ReaderCost::Separate { cursor, batch };
            let shallow = 2 * (cursor + 3 * batch);
            let full = 2 * (cursor + 4 * batch);
            for (limit, slots, lanes) in [
                (shallow - 1, 2, 1),
                (shallow, 1, 2),
                (full - 1, 1, 2),
                (full, 2, 2),
            ] {
                let budget = Budget::delivery(cost, limit);
                assert_eq!(budget.capacity(2, ctx), lanes);
                assert_eq!(budget.for_lanes(lanes, ctx).pending, slots);
            }
            // The same bytes without an independent lifetime proof still
            // have to be affordable for every simultaneous owner.
            assert_eq!(
                Budget::delivery((cursor + batch).into(), full).capacity(2, ctx),
                0
            );
            let memory = ctx.memory();
            let before = memory.snapshot();
            let fixed = 1024;
            let grant = fixed + full + 2 * (fixed + TASK_RESERVATION_BYTES);
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - grant)?;
            let exact = Budget::ordered(cost, u64::MAX).with_state(fixed, fixed);
            assert_eq!(exact.capacity(2, ctx), 2);
            let last = memory.reserve(1)?;
            assert_eq!(exact.capacity(2, ctx), 1);
            drop((pressure, last));
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
}

#[test]
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
fn direct_assisted_and_ordered_admission_price_distinct_live_owners() {
    use crate::native_work_sizing::ReaderCost;
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let cost = ReaderCost::Separate {
                cursor: 512 << 10,
                batch: 128 << 10,
            };
            let two = 2 * cost.live(1);
            assert_eq!(Budget::direct(cost, two - 1).capacity(2, ctx), 1);
            assert_eq!(Budget::direct(cost, two).capacity(2, ctx), 2);
            assert!(Budget::delivery(cost, two).capacity(2, ctx) < 2);
            assert!(Budget::direct(cost.live(1).into(), two).capacity(2, ctx) < 2);
            let both = 2 * cost.live(ASSIST_BATCHES_PER_LANE);
            for limit in [two, both - 1, both] {
                let mut plan = Budget::direct(cost, limit)
                    .admit(&session, 524_288, 2, 1, ctx)?
                    .unwrap();
                plan.assist_readers(32_768, Some(1024), ctx);
                assert_eq!(
                    matches!(plan.schedule, Schedule::Assist { .. }),
                    limit >= both
                );
                assert_eq!(plan.workers, 2);
                assert_eq!(plan.budget.pending, 0);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordered_delivery_resolves_queue_depth_after_the_compute_pool_limit() {
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 3 {
                return Ok(());
            }
            let pool = ctx.shared_compute_pool(3)?.unwrap();
            let before = pool.set_active_worker_limit(1);
            let batch = 256_u64 << 10;
            let plan = Budget::delivery(batch.into(), 9 * batch)
                .admit(&session, 131_072, 3, 1, ctx)?
                .unwrap();
            assert_eq!((plan.workers, plan.ordered_owners()), (2, 4));
            let _ = pool.set_active_worker_limit(before);
            let plan = Budget::delivery(batch.into(), 9 * batch)
                .admit(&session, 131_072, 3, 1, ctx)?
                .unwrap();
            assert_eq!((plan.workers, plan.ordered_owners()), (3, 3));
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordered_delivery_shortens_only_when_an_additional_range_fits() {
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let batch = 512_u64 << 10;
            for (limit, depth, capacity) in [
                (6 * batch - 1, 2, 1),
                (6 * batch, 1, 2),
                (8 * batch - 1, 1, 2),
                (8 * batch, 2, 2),
            ] {
                let budget = Budget::delivery(batch.into(), limit);
                assert_eq!(budget.capacity(2, ctx), capacity);
                assert_eq!(budget.for_lanes(capacity, ctx).pending, depth);
                let plan = budget.admit(&session, 65_536, 2, 1, ctx)?;
                if capacity < 2 {
                    assert!(plan.is_none());
                } else {
                    let plan = plan.unwrap();
                    assert_eq!(plan.output_window::<usize>(ctx)?.0, depth);
                    assert_eq!(plan.ordered_owners(), depth as u64 + 2);
                }
            }
            let memory = ctx.memory();
            let before = memory.snapshot();
            let minimum = 2 * (3 * batch + TASK_RESERVATION_BYTES);
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - minimum)?;
            let budget = Budget::delivery(batch.into(), u64::MAX);
            assert_eq!(budget.pending, 1);
            assert_eq!(budget.capacity(2, ctx), 2);
            let denied = memory.reserve(1)?;
            assert!(Budget::delivery(batch.into(), u64::MAX).capacity(2, ctx) < 2);
            drop((pressure, denied));
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_ordered_cursor_has_one_pending_batch_and_drains_on_each_exit() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    for exit in 0..3 {
        let token = CancellationToken::default();
        let completed = session.with_native_execution_context(&token, |ctx| {
            let batch = 64 << 10;
            let admit =
                |rows, bytes: u64| Budget::pipeline(&session, rows, 8192, bytes.into(), ctx);
            assert!(admit(65_535, batch)?.is_none());
            assert!(admit(65_536, 0)?.is_none());
            assert!(admit(65_536, u64::MAX)?.is_none());
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let memory = ctx.memory();
            let before = memory.snapshot();
            let minimum = 2 * (3 * batch + TASK_RESERVATION_BYTES);
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - minimum)?;
            let plan = admit(65_536, batch)?.unwrap();
            assert_eq!(
                (plan.workers, plan.task_count(), plan.ordered_owners()),
                (2, 1, 3)
            );
            let denied = memory.reserve(1)?;
            assert!(admit(65_536, batch)?.is_none());
            drop((pressure, denied));
            let mut seen = 0;
            let result = plan.run(
                &session,
                ctx,
                |unit, worker, send| {
                    assert_eq!(unit, 0..1);
                    for i in 0..16 {
                        worker.check_cancelled()?;
                        send((i, worker.memory().reserve(4096)?))?;
                    }
                    Ok(())
                },
                Some(&mut |(i, _owner)| {
                    assert_eq!(seen, i);
                    seen += 1;
                    if exit == 0 {
                        return Err(failed("ordered consumer stopped"));
                    }
                    if exit == 1 {
                        token.cancel();
                    }
                    Ok(())
                }),
                |()| Ok(()),
            );
            assert_eq!(result.is_ok(), exit == 2);
            if exit == 2 {
                assert_eq!(seen, 16);
            }
            if exit == 0 {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("ordered consumer stopped")
                );
            }
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        });
        if token.is_cancelled() {
            assert!(matches!(
                completed,
                Err(shardloom_core::ShardLoomError::Cancelled(_))
            ));
        } else {
            completed.unwrap();
        }
    }
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_ordered_cursor_keeps_three_physical_owners_while_the_sink_is_stalled() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |context| {
            let Some(plan) =
                Budget::pipeline(&session, 65_536, 8192, (64_u64 << 10).into(), context)?
            else {
                assert_eq!(context.compute_lanes(), 1);
                return Ok(());
            };
            let memory = context.memory();
            let before = memory.snapshot().reserved_bytes;
            let (attempted, pending) = mpsc::channel();
            let result = plan.run(
                &session,
                context,
                move |_, worker, send| {
                    // Capture the worker's own live reservation separately.
                    // Its executor metadata depends on the build target.
                    let worker_base = worker.memory().snapshot().reserved_bytes;
                    for i in 0..4 {
                        let owner = worker.memory().reserve(4096)?;
                        attempted.send(i).unwrap();
                        send((i, owner, worker_base))?;
                    }
                    Ok(())
                },
                Some(&mut |(row, _owner, worker_base)| {
                    assert_eq!(row, 0);
                    assert!(worker_base >= before + TASK_RESERVATION_BYTES);
                    // The second batch fits. The third is held by the sender.
                    // Wait inside delivery without releasing the first owner.
                    for i in 0..3 {
                        assert_eq!(
                            pending
                                .recv_timeout(std::time::Duration::from_secs(5))
                                .unwrap(),
                            i
                        );
                    }
                    assert_eq!(memory.snapshot().reserved_bytes, worker_base + 3 * 4096);
                    Err(failed("stalled receiver stopped"))
                }),
                |()| panic!("never merge a rejected range"),
            );
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("stalled receiver stopped")
            );
            assert_eq!(pending.try_recv(), Err(mpsc::TryRecvError::Disconnected));
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
}

#[test]
fn reader_credit_and_request_credit_limit_different_parts_of_the_same_grant() {
    let session = ResidentVortexSession::new(64 << 20, 10).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let reader = 512 << 10;
            let private = 131_072;
            let shared = 196_608;
            let budget = Budget::new(reader, reader * 3).with_state(shared, private);
            let lane = reader + private + TASK_RESERVATION_BYTES;
            let memory = ctx.memory();
            let before = memory.snapshot();
            assert_eq!(budget.capacity(19, ctx), 3.min(ctx.compute_lanes()));
            let limit = shared + 2 * (private + TASK_RESERVATION_BYTES);
            assert_eq!(
                Budget::bounded(shared, private, limit).capacity(19, ctx),
                2.min(ctx.compute_lanes())
            );
            assert_eq!(
                Budget::bounded(shared, private, limit - 1).capacity(19, ctx),
                1
            );
            let pressure =
                memory.reserve(before.limit_bytes - before.reserved_bytes - shared - 2 * lane)?;
            assert_eq!(budget.capacity(19, ctx), 2.min(ctx.compute_lanes()));
            if ctx.compute_lanes() >= 2 {
                let grant = budget.admit(&session, 262_144, 19, 1, ctx)?.unwrap();
                assert_eq!(grant.ranges, [0..10, 10..19]);
            }
            let extra = memory.reserve(1)?;
            assert!(budget.admit(&session, 262_144, 19, 1, ctx)?.is_none());
            assert_eq!(budget.capacity(19, ctx), 1);
            assert_eq!(budget.with_state(u64::MAX, 0).capacity(19, ctx), 0);
            assert_eq!(budget.with_state(0, u64::MAX).capacity(19, ctx), 0);
            assert_eq!(
                Budget::ordered(u64::MAX.into(), u64::MAX).capacity(19, ctx),
                0
            );
            drop((extra, pressure));
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_cursor_reserves_decoder_once_but_a_task_and_summary_per_lent_batch() {
    use crate::native_work_sizing::ReaderCost;
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let cost = ReaderCost::Separate {
                cursor: 3 << 20,
                batch: 128 << 10,
            };
            let fixed = 8192;
            let grant = cost.live(2) + fixed + 2 * (fixed + TASK_RESERVATION_BYTES);
            let before = ctx.memory().snapshot();
            let pressure = ctx
                .memory()
                .reserve(before.limit_bytes - before.reserved_bytes - grant)?;
            let borrowed = Budget::lending(cost, Some(fixed));
            let independent = Budget::ordered(cost, u64::MAX).with_state(fixed, fixed);
            assert!(independent.admit(&session, 131_072, 2, 1, ctx)?.is_none());
            let admitted = borrowed
                .admit_batches(&session, 131_072, 8192, ctx)?
                .unwrap();
            assert_eq!(admitted.workers, 2);
            assert_eq!(admitted.schedule, Schedule::Batches { depth: 1 });
            let last = ctx.memory().reserve(1)?;
            assert!(
                borrowed
                    .admit_batches(&session, 131_072, 8192, ctx)?
                    .is_none()
            );
            drop((pressure, last));
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_cursor_and_independent_ranges_leave_the_same_space_for_fixed_summaries() {
    let session = ResidentVortexSession::new(64 << 20, 6).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let rows = 262_145;
            let batch = 65_536;
            let reader = batch * ORDERED_BATCHES_PER_READER;
            let fixed = 8192;
            let budget = super::super::scan_parallel::RangeSink::ExactReduction(Some(fixed))
                .budget(Budget::ordered(batch.into(), 2 * reader));
            assert!(budget.admit_batches(&session, 65_535, 8192, ctx)?.is_none());
            assert!(budget.admit_batches(&session, rows, 0, ctx)?.is_none());
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let before = ctx.memory().snapshot();
            let pressure = ctx.memory().reserve(
                before.limit_bytes
                    - before.reserved_bytes
                    - fixed
                    - 2 * (reader + fixed + TASK_RESERVATION_BYTES),
            )?;
            let mut ranges = budget.admit(&session, rows, 3, 1, ctx)?.unwrap();
            let cursor = budget.admit_batches(&session, rows, 8192, ctx)?.unwrap();
            assert_eq!(ranges.workers, 2);
            assert_eq!(cursor.workers, 2);
            assert_eq!(cursor.schedule, Schedule::Batches { depth: 1 });
            assert_eq!(ranges.schedule, Schedule::Ranges);
            assert!(ranges.fit_retained(0, 0, ctx));
            let extra = ctx.memory().reserve(1)?;
            assert!(!ranges.fit_retained(0, 0, ctx));
            assert!(budget.admit_batches(&session, rows, 8192, ctx)?.is_none());
            assert!(budget.admit(&session, rows, 3, 1, ctx)?.is_none());
            drop((extra, pressure));
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_cursor_group_depth_protects_every_lane_and_both_kinds_of_batch_credit() {
    use crate::{native_work_sizing::ReaderCost, universal_format_io::demanded::OwnedSourceBatch};
    let session = ResidentVortexSession::new(128 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let before = ctx.memory().snapshot();
            let batch = 64 << 10;
            let handle = size_of::<OwnedSourceBatch>() as u64;
            let cursor = 8 << 20;
            let separate = ReaderCost::Separate { cursor, batch };
            let combined = ReaderCost::Combined(cursor);
            let lanes = 2;
            for (cost, grant) in [
                (separate, separate.live(4)),
                (combined, combined.live(2 * ORDERED_BATCHES_PER_READER)),
            ] {
                let budget = Budget::lending(cost, None);
                let exact = grant + lanes * (2 * handle + TASK_RESERVATION_BYTES);
                let pressure = ctx
                    .memory()
                    .reserve(before.limit_bytes - before.reserved_bytes - exact)?;
                assert_eq!(budget.portion_depth(2, ctx), 2);
                let last = ctx.memory().reserve(1)?;
                assert_eq!(budget.portion_depth(2, ctx), 1);
                assert_eq!(budget.capacity(2, ctx), 2);
                drop((last, pressure));
                assert_eq!(budget.portion_depth(2, ctx), 4);
                assert_eq!(Budget::ordered(cost, u64::MAX).portion_depth(2, ctx), 1);
            }
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn one_cursor_bounded_group_spans_keep_enough_estimated_tasks_for_the_grant() {
    let session = ResidentVortexSession::new(128 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            if ctx.compute_lanes() < 2 {
                return Ok(());
            }
            let budget = Budget::lending((64 << 10).into(), None);
            let batch = 8192_usize;
            for units in 8_usize..=35 {
                let mut plan = budget
                    .admit_batches(&session, (units * batch) as u64, batch, ctx)?
                    .unwrap();
                let workers = plan.workers;
                for target in [0, 1, batch, 2 * batch, 4 * batch, 32 * batch] {
                    plan.group_lent_batches(target, batch, ctx);
                    let Schedule::Batches { depth } = plan.schedule else {
                        panic!("lost cursor")
                    };
                    assert!((1..=4).contains(&depth));
                    assert!(depth == 1 || depth * batch <= target);
                    assert!(units.div_ceil(depth) >= workers);
                    assert_eq!(workers, plan.workers);
                }
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn reduction_budget_includes_the_caller_and_repartitions_every_source_unit() {
    let session = ResidentVortexSession::new(32 << 20, 5).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let Some(mut plan) = admit(&session, 65_537, 17, 4096, 1, context)? else {
                return Ok(());
            };
            let available = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
            let initial = plan.workers;
            assert!(!plan.fit_retained(available, 1, context));
            assert!(plan.fit_retained(available / 2, 1, context));
            assert_eq!(plan.workers, initial);
            assert!(!plan.fit_reduction(available / 2, context));
            assert_eq!(plan.workers, initial);
            // An earlier shared estimate survives a smaller state estimate.
            assert!(!plan.fit_reduction(available / 4, context));
            assert!(plan.fit_reduction(available / 5, context));
            assert_eq!(plan.workers, 2);
            assert_eq!(plan.mean_rows, 32_769);
            assert_eq!(plan.ranges, [0..9, 9..17]);
            assert!(plan.fit_reduction(1, context));
            assert_eq!(plan.workers, 2);
            assert_eq!(
                plan.ranges.into_iter().flatten().collect::<Vec<_>>(),
                (0..17).collect::<Vec<_>>()
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn ordered_ranges_honor_grants_and_release_blocked_senders_before_joining() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    let Some(pool) = session.shared_compute_pool(4).unwrap() else {
        return;
    };
    let limit = pool.scope_active_worker_limit(1);
    let parent = CancellationToken::default();
    session
        .with_native_execution_context(&parent, |context| {
            for stop in [None, Some("receiver"), Some("worker"), Some("merge")] {
                let plan = admit(&session, 32_768, 11, 4096, 2, context)?.unwrap();
                assert_eq!(plan.workers, 2);
                assert_eq!(plan.task_count(), 4);
                assert_eq!(plan.ranges, [0..3, 3..6, 6..9, 9..11]);
                let reserved = memory.snapshot().reserved_bytes;
                let mut output = Vec::new();
                let mut merged = Vec::new();
                let started = Arc::new(AtomicUsize::new(0));
                let counter = Arc::clone(&started);
                let caller = std::thread::current().id();
                let result = plan.run(
                    &session,
                    context,
                    move |range, ctx, emit| {
                        assert_ne!(std::thread::current().id(), caller);
                        counter.fetch_add(1, Ordering::Relaxed);
                        for value in range.clone() {
                            ctx.check_cancelled()?;
                            if stop == Some("worker") && value == 4 {
                                return Err(failed("worker sentinel"));
                            }
                            emit(value)?;
                        }
                        Ok(range)
                    },
                    Some(&mut |row| {
                        if stop == Some("receiver") && row == 0 {
                            return Err(failed("receiver sentinel"));
                        }
                        output.push(row);
                        Ok(())
                    }),
                    |range| {
                        if stop == Some("merge") {
                            return Err(failed("merge sentinel"));
                        }
                        merged.push(range);
                        Ok(())
                    },
                );
                if let Some(who) = stop {
                    let error = result.unwrap_err();
                    assert!(
                        error.to_string().contains(&format!("{who} sentinel")),
                        "{who}: {error}"
                    );
                    if who == "worker" {
                        assert_eq!(output, [0, 1, 2, 3]);
                        assert_eq!(merged.len(), 1);
                        assert_eq!(merged[0], 0..3);
                    } else {
                        assert!(started.load(Ordering::Relaxed) <= 2);
                    }
                } else {
                    result?;
                    assert_eq!(output, (0..11).collect::<Vec<_>>());
                    assert_eq!(merged, [0..3, 3..6, 6..9, 9..11]);
                }
                assert_eq!(memory.snapshot().reserved_bytes, reserved);
                assert!(!parent.is_cancelled());
                assert_eq!(pool.active_worker_limit(), 1);
            }
            Ok(())
        })
        .unwrap();
    drop(limit);
    drop(pool);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn memory_limited_ranges_keep_the_callers_lane_on_a_larger_pool() {
    use std::time::Duration;
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    let Some(pool) = session.shared_compute_pool(4).unwrap() else {
        return;
    };
    if pool.worker_count() < 2 {
        return;
    }
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let available = memory.snapshot().limit_bytes - memory.snapshot().reserved_bytes;
            let reader = available / 2 - TASK_RESERVATION_BYTES;
            let plan = admit(&session, 32_768, 20, reader, 2, context)?.unwrap();
            assert_eq!(plan.workers, 2);
            assert_eq!(plan.task_count(), 4);
            let before = memory.snapshot().reserved_bytes;
            let events = Arc::new(AtomicUsize::new(0));
            let entered = Arc::clone(&events);
            let (progress, sibling) = mpsc::sync_channel(1);
            let mut emitted = Vec::new();
            let mut merged = Vec::new();
            plan.run(
                &session,
                context,
                move |range, _, emit| {
                    entered.fetch_add(1, Ordering::SeqCst);
                    for value in range.clone() {
                        emit(value)?;
                    }
                    Ok(range)
                },
                Some(&mut |value| {
                    if value == 0 {
                        // The first range is blocked by a full channel. A
                        // sibling behind the second range must still run.
                        let progress = progress.clone();
                        let task = pool.submit(
                            Budgeted::new(
                                move |_: &WorkerContext, _: &mut MemoryLease| {
                                    progress.send(()).unwrap();
                                    Ok(())
                                },
                                memory.reserve(8)?,
                            ),
                            CancellationToken::default(),
                        )?;
                        sibling.recv_timeout(Duration::from_secs(5)).unwrap();
                        drop(task.join()?);
                        assert_eq!(events.load(Ordering::SeqCst), 1);
                    }
                    emitted.push(value);
                    Ok(())
                }),
                |range| {
                    merged.push(range);
                    Ok(())
                },
            )?;
            assert_eq!(emitted, (0..20).collect::<Vec<_>>());
            assert_eq!(merged, [0..5, 5..10, 10..15, 15..20]);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
    drop((pool, session));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn bounded_pages_can_finish_on_later_workers_without_publishing_early() {
    use std::sync::Mutex;
    use std::time::Duration;

    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for stop in ["complete", "caller", "worker", "both"] {
                let Some(mut plan) = admit(&session, 32_768, 8, 8192, 1, ctx)? else {
                    return Ok(());
                };
                assert!(plan.fit_yielding_reduction(4096, ctx));
                assert_eq!(plan.workers, 2);
                plan.buffer_output(4096, 8192, 16384);
                assert_eq!(
                    plan.schedule,
                    Schedule::Yielding {
                        pages: 4,
                        page_bytes: 8192
                    }
                );
                let before = memory.snapshot().reserved_bytes;
                let (sent, done) = mpsc::sync_channel(1);
                let done = Mutex::new(done);
                let mut output = Vec::new();
                let mut merged = Vec::new();
                let result = plan.run(
                    &session,
                    ctx,
                    move |range, worker, emit| {
                        if range.start == 0 {
                            // A rendezvous on later output would stall here.
                            done.lock()
                                .unwrap()
                                .recv_timeout(Duration::from_secs(5))
                                .unwrap();
                        }
                        for i in range.clone() {
                            emit((i, worker.memory().reserve(8192)?))?;
                        }
                        if range.start != 0 {
                            sent.send(()).unwrap();
                            if matches!(stop, "worker" | "both") {
                                return Err(failed("late producer"));
                            }
                        }
                        Ok(range.start)
                    },
                    Some(&mut |(i, _lease)| {
                        if i == 1 && matches!(stop, "caller" | "both") {
                            return Err(failed("earlier consumer"));
                        }
                        output.push(i);
                        Ok(())
                    }),
                    |i| {
                        merged.push(i);
                        Ok(())
                    },
                );
                match stop {
                    "complete" => {
                        result?;
                        assert_eq!(output, (0..8).collect::<Vec<_>>());
                        assert_eq!(merged, [0, 4]);
                    }
                    "worker" => {
                        assert!(result.unwrap_err().to_string().contains("late producer"));
                        assert_eq!(output, (0..8).collect::<Vec<_>>());
                        assert_eq!(merged, [0]);
                    }
                    _ => {
                        assert!(result.unwrap_err().to_string().contains("earlier consumer"));
                        assert_eq!(output, [0]);
                        assert_eq!(merged, [] as [usize; 0]);
                    }
                }
                assert_eq!(memory.snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn output_depth_respects_lanes_memory_and_capillary_target() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let budget = Budget::bounded(
                8192,
                4096,
                8192 + 4 * (4096 + TASK_RESERVATION_BYTES) + 3 * 512,
            );
            assert_eq!(budget.output_depth(4, 11, 512, ctx), 1);
            assert_eq!(budget.output_depth(4, 11, 513, ctx), 0);
            assert_eq!(budget.output_depth(1, 11, 512, ctx), 0);
            assert_eq!(budget.output_depth(4, 11, u64::MAX, ctx), 0);
            let Some(mut plan) = admit(&session, 65536, 32, 4096, 1, ctx)? else {
                return Ok(());
            };
            plan.buffer_output(2048, 4096, 8192);
            assert_eq!(plan.schedule, Schedule::Ranges);
            assert!(plan.fit_yielding_reduction(4096, ctx));
            plan.buffer_output(2048, 4096, 2047);
            assert_eq!(
                plan.schedule,
                Schedule::Yielding {
                    pages: 0,
                    page_bytes: 4096
                }
            );
            plan.buffer_output(2048, 4096, 8191);
            assert_eq!(
                plan.schedule,
                Schedule::Yielding {
                    pages: 3,
                    page_bytes: 4096
                }
            );
            let before = memory.snapshot();
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - 65535)?;
            assert_eq!(plan.budget.output_depth(plan.workers, 4, 4096, ctx), 0);
            drop(pressure);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn yielding_reductions_use_the_caller_and_release_blocked_partials_on_every_exit() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    let parent = CancellationToken::default();
    let caller = std::thread::current().id();
    session
        .with_native_execution_context(&parent, |ctx| {
            for stop in ["early", "late", "merge", "source", "panic", "complete"] {
                let Some(mut plan) = admit(&session, 32_768, 19, 4096, 1, ctx)? else {
                    return Ok(());
                };
                let before = memory.snapshot().reserved_bytes;
                assert!(plan.fit_yielding_reduction(4096, ctx));
                let expected = plan.ranges.clone();
                let mut yielded = Vec::new();
                let mut merged = Vec::new();
                let result = plan.run(
                    &session,
                    ctx,
                    move |range, worker, emit| {
                        assert_eq!(worker.compute_lanes(), 1);
                        assert_eq!(std::thread::current().id() == caller, range.start == 0);
                        assert!(range.start != 0 || stop != "panic", "caller sentinel");
                        for i in range.clone() {
                            if stop == "source" && i == 1 {
                                return Err(failed("source sentinel"));
                            }
                            emit((i, worker.memory().reserve(31)?))?;
                        }
                        Ok(range)
                    },
                    Some(&mut |(i, _lease)| {
                        assert_eq!(std::thread::current().id(), caller);
                        if stop == "early" && i == 0 {
                            return Err(failed("early sentinel"));
                        }
                        if stop == "late" && i == 18 {
                            return Err(failed("late sentinel"));
                        }
                        yielded.push(i);
                        Ok(())
                    }),
                    |range| {
                        if stop == "merge" {
                            return Err(failed("merge sentinel"));
                        }
                        merged.push(range);
                        Ok(())
                    },
                );
                if stop == "complete" {
                    result?;
                    assert_eq!(yielded, (0..19).collect::<Vec<_>>());
                    assert_eq!(merged, expected);
                } else {
                    let message = result.unwrap_err().to_string();
                    let expected = if stop == "panic" {
                        "worker task panicked".to_string()
                    } else {
                        format!("{stop} sentinel")
                    };
                    assert!(message.contains(&expected), "{message}");
                }
                assert_eq!(memory.snapshot().reserved_bytes, before);
                assert!(!parent.is_cancelled());
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn summary_only_ranges_use_the_calling_lane_under_a_single_pool_worker_grant() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    let Some(pool) = session.shared_compute_pool(4).unwrap() else {
        return;
    };
    let limit = pool.scope_active_worker_limit(1);
    let caller = std::thread::current().id();
    let parent = CancellationToken::default();
    session
        .with_native_execution_context(&parent, |context| {
            let Some(plan) = admit(&session, 32_768, 11, TASK_RESERVATION_BYTES, 2, context)?
            else {
                return Ok(());
            };
            assert_eq!(plan.workers, 2);
            assert_eq!(plan.mean_rows, 8192);
            let mut merged = Vec::new();
            let before = memory.snapshot().reserved_bytes;
            plan.run::<(), _, _>(
                &session,
                context,
                move |range, _, _| Ok((range, std::thread::current().id() == caller)),
                None,
                |partial| {
                    assert_eq!(std::thread::current().id(), caller);
                    merged.push(partial);
                    Ok(())
                },
            )?;
            assert_eq!(
                merged,
                [(0..3, false), (3..6, true), (6..9, false), (9..11, true)]
            );
            assert_eq!(memory.snapshot().reserved_bytes, before);
            assert_eq!(pool.active_worker_limit(), 1);
            assert_eq!(pool.snapshot().peak_active_workers, 1);
            assert!(!parent.is_cancelled());
            Ok(())
        })
        .unwrap();
    drop(limit);
    drop(pool);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn summary_ranges_can_make_progress_together_under_the_same_grant() {
    use std::sync::{Condvar, Mutex};
    use std::time::Duration;

    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let Some(plan) = admit(&session, 32_768, 4, TASK_RESERVATION_BYTES, 1, ctx)? else {
                return Ok(());
            };
            let workers = plan.workers;
            assert_eq!(plan.task_count(), workers);
            let arrived = (Mutex::new(0_usize), Condvar::new());
            let caller = std::thread::current().id();
            let mut lanes = Vec::new();
            plan.run::<(), _, _>(
                &session,
                ctx,
                move |_, _, _| {
                    let (count, ready) = &arrived;
                    let mut count = count.lock().unwrap();
                    *count += 1;
                    ready.notify_all();
                    let (count, _) = ready
                        .wait_timeout_while(count, Duration::from_secs(10), |n| *n < workers)
                        .unwrap();
                    if *count != workers {
                        return Err(failed("admitted reduction lane never started"));
                    }
                    Ok(std::thread::current().id())
                },
                None,
                |lane| {
                    assert!(!lanes.contains(&lane));
                    lanes.push(lane);
                    Ok(())
                },
            )?;
            assert_eq!(lanes.len(), workers);
            assert_eq!(lanes.last(), Some(&caller));
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[derive(Clone, Copy)]
enum WorkerAttempt {
    Deny,
    Cancel,
    Retry,
}

impl WorkerAttempt {
    fn perform(self, ctx: &NativeExecutionContext<'_>, stop: &CancellationToken) -> Result<()> {
        match self {
            Self::Deny => {
                // A mandatory dense page cannot take the entire grant while
                // a result and task slots are live.
                use crate::local_primitives::aggregate_dense_pages::allocate;
                let _page = allocate::<u64>(1 << 20, ctx.memory(), failed)?;
                Ok(())
            }
            Self::Cancel => {
                stop.cancel();
                ctx.check_cancelled()
            }
            Self::Retry => Ok(()),
        }
    }
}

#[test]
fn retained_output_survives_worker_denial_and_cancellation_then_reuses_the_same_lane() {
    use crate::resident_memory_source::ResidentMemorySource;
    use shardloom_core::ShardLoomError;
    use std::thread;

    let session = ResidentVortexSession::for_external_cpu_pool(8 << 20, 2).unwrap();
    let memory = session.memory().clone();
    let Some(pool) = session.shared_compute_pool(2).unwrap() else {
        assert_eq!(session.parallelism(), 1);
        return;
    };
    assert_eq!(pool.worker_count(), 1);
    let retained = ResidentMemorySource::from_int64_range(&session, "n", 7, 3, 4)
        .unwrap()
        .prepare_projection(&["n"], None, None)
        .unwrap()
        .execute_arrays()
        .unwrap();
    let live = memory.snapshot();
    assert!(live.reserved_bytes > 0);
    let mut worker = None;
    for attempt in [
        WorkerAttempt::Deny,
        WorkerAttempt::Cancel,
        WorkerAttempt::Retry,
    ] {
        let token = CancellationToken::default();
        let stop = token.clone();
        let (send, seen) = mpsc::channel();
        let mut merged = Vec::new();
        let previous = pool.snapshot();
        let result = session.with_owned_execution(&token, |context| {
            let plan = admit(&session, 32_768, 2, TASK_RESERVATION_BYTES, 1, context)?
                .expect("two task slots fit alongside the retained result");
            assert!(Arc::ptr_eq(&plan.pool, &pool));
            plan.run::<(), _, _>(
                &session,
                context,
                move |range, ctx, _| {
                    if range.start == 0 {
                        send.send(thread::current().id()).unwrap();
                        attempt.perform(ctx, &stop)?;
                    }
                    Ok(range)
                },
                None,
                |range| {
                    merged.push(range);
                    Ok(())
                },
            )
        });
        let id = seen.try_recv().expect("first range ran on a pool worker");
        assert_ne!(id, thread::current().id());
        assert_eq!(*worker.get_or_insert(id), id);
        match attempt {
            WorkerAttempt::Deny => assert!(matches!(
                result,
                Err(ShardLoomError::MemoryReservationDenied(_))
            )),
            WorkerAttempt::Cancel => assert!(matches!(result, Err(ShardLoomError::Cancelled(_)))),
            WorkerAttempt::Retry => result.unwrap(),
        }
        let success = matches!(attempt, WorkerAttempt::Retry);
        assert_eq!(
            token.is_cancelled(),
            matches!(attempt, WorkerAttempt::Cancel)
        );
        assert_eq!(
            session.snapshot().completed_executions,
            1 + u64::from(success)
        );
        assert_eq!(merged, if success { vec![0..1, 1..2] } else { vec![] });
        let pool_state = pool.snapshot();
        assert_eq!(pool_state.completed_jobs, previous.completed_jobs + 1);
        assert_eq!(pool_state.workers_created, 1);
        assert!(!pool_state.queue_closed);
        assert_eq!(pool_state.active_workers, 0);
        assert_eq!((pool_state.queued_jobs, pool_state.queued_bytes), (0, 0));
        assert_eq!(memory.snapshot().reserved_bytes, live.reserved_bytes);
        assert_eq!(
            memory.snapshot().denied_reservations,
            live.denied_reservations + 1
        );
    }
    eprintln!("retained worker control ran on {worker:?} across denial, cancellation and retry");
    drop((session, pool));
    let values = retained.to_bounded_json(&["n".into()], 4096).unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(values.value()).unwrap(),
        serde_json::json!([{"n":7},{"n":10},{"n":13},{"n":16}])
    );
    drop((retained, values));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn summary_range_failures_preserve_source_order_and_do_not_poison_the_caller() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let memory = session.memory().clone();
    let parent = CancellationToken::default();
    session
        .with_native_execution_context(&parent, |context| {
            for stop in ["both", "merge", "later", "panic", "success"] {
                let Some(plan) = admit(&session, 32_768, 4, TASK_RESERVATION_BYTES, 2, context)?
                else {
                    return Ok(());
                };
                let reserved = memory.snapshot().reserved_bytes;
                let mut merged = Vec::new();
                let result = plan.run::<(), _, _>(
                    &session,
                    context,
                    move |range, _, _| {
                        if range.start == 0 && stop == "both" {
                            return Err(failed("first worker sentinel"));
                        }
                        if range.start == 1 {
                            assert_ne!(stop, "panic", "injected range failure");
                            if stop != "success" {
                                return Err(failed("later range sentinel"));
                            }
                        }
                        Ok(range.start)
                    },
                    None,
                    |first| {
                        if stop == "merge" {
                            return Err(failed("earlier merge sentinel"));
                        }
                        merged.push(first);
                        Ok(())
                    },
                );
                if stop == "success" {
                    result?;
                    assert_eq!(merged, [0, 1, 2, 3]);
                } else {
                    let (expected, completed): (&str, &[usize]) = match stop {
                        "both" => ("first worker sentinel", &[]),
                        "merge" => ("earlier merge sentinel", &[]),
                        "panic" => ("compute worker task panicked", &[0]),
                        _ => ("later range sentinel", &[0]),
                    };
                    let message = result.unwrap_err().to_string();
                    assert!(message.contains(expected), "{message}");
                    assert_eq!(merged, completed);
                }
                assert_eq!(memory.snapshot().reserved_bytes, reserved);
                assert!(!parent.is_cancelled());
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn failed_intake_publishes_only_the_earlier_prefix_and_preserves_its_error() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let memory = ctx.memory();
            for sink in ["summary", "stream", "yield"] {
                for fail in [false, true] {
                    let Some(mut plan) = admit(&session, 32_768, 2, 4096, 1, ctx)? else {
                        return Ok(());
                    };
                    if sink == "yield" {
                        assert!(plan.fit_yielding_reduction(1, ctx));
                    }
                    // Exactly one slot can be granted. Its credit remains
                    // charged until the first summary has been consumed.
                    let before = memory.snapshot();
                    let pressure = memory.reserve(
                        before.limit_bytes - before.reserved_bytes - TASK_RESERVATION_BYTES,
                    )?;
                    let mut output = Vec::new();
                    let mut merged = Vec::new();
                    let mut consume = |i| {
                        output.push(i);
                        Ok(())
                    };
                    let result = plan.run(
                        &session,
                        ctx,
                        move |range, _, emit| {
                            if sink != "summary" {
                                emit(range.start)?;
                            }
                            Ok(range.start)
                        },
                        if sink == "summary" {
                            None
                        } else {
                            Some(&mut consume)
                        },
                        |i| {
                            merged.push(i);
                            if fail {
                                return Err(failed("earlier publication"));
                            }
                            Ok(())
                        },
                    );
                    let error = result.unwrap_err();
                    if fail {
                        assert!(error.to_string().contains("earlier publication"), "{error}");
                    } else {
                        assert!(
                            matches!(
                                error,
                                shardloom_core::ShardLoomError::MemoryReservationDenied(_)
                            ),
                            "{error}"
                        );
                    }
                    assert_eq!(merged, [0]);
                    assert_eq!(output, if sink == "summary" { vec![] } else { vec![0] });
                    drop(pressure);
                    assert!(!token.is_cancelled());
                    assert_eq!(ctx.compute_lanes(), 2);
                    assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                }
            }
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn owned_windows_move_units_once_even_at_eof_and_reject_extra_input() {
    let session = ResidentVortexSession::new(32 << 20, 3).unwrap();
    let token = CancellationToken::default();
    let caller = std::thread::current().id();
    session
        .with_native_execution_context(&token, |ctx| {
            let grant = ctx.compute_lanes();
            for count in 0..=grant + 1 {
                let Some(plan) = admit(&session, 65_536, grant, 4096, 1, ctx)? else {
                    return Ok(());
                };
                let memory = ctx.memory();
                let initial = memory.snapshot().reserved_bytes;
                let units = (0..count)
                    .map(|i| Ok((i, memory.reserve(123)?)))
                    .collect::<Result<Vec<_>>>()?;
                let mut seen = Vec::new();
                let result = plan.run_units(
                    &session,
                    ctx,
                    units,
                    move |(i, lease), worker| {
                        assert_eq!(worker.compute_lanes(), 1);
                        Ok((i, std::thread::current().id() == caller, lease))
                    },
                    |(i, inline, _lease)| {
                        assert_eq!(ctx.compute_lanes(), grant - (count - 1));
                        assert_eq!(inline, i + 1 == count);
                        seen.push(i);
                        Ok(())
                    },
                );
                if count > grant {
                    assert!(result.unwrap_err().to_string().contains("exceeds"));
                    assert_eq!(seen, [] as [usize; 0]);
                } else {
                    result?;
                    assert_eq!(seen, (0..count).collect::<Vec<_>>());
                }
                assert_eq!(ctx.compute_lanes(), grant);
                assert_eq!(memory.snapshot().reserved_bytes, initial);
            }
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn a_cursor_cannot_replace_an_earlier_publication_error_or_continue_submitting() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let token = CancellationToken::default();
    session
        .with_native_execution_context(&token, |ctx| {
            let Some(plan) = admit(&session, 65_536, 2, 4096, 1, ctx)? else {
                return Ok(());
            };
            let initial = ctx.memory().snapshot().reserved_bytes;
            let mut merged = Vec::new();
            let result = plan.reduce_stream(
                &session,
                ctx,
                |send| {
                    send(0)?;
                    let error = send(1).unwrap_err();
                    assert_eq!(send(2).unwrap_err(), error);
                    Err::<(), _>(failed("later decoder error"))
                },
                |i, _| Ok(i),
                |i| {
                    merged.push(i);
                    Err(failed("first merge error"))
                },
            );
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("first merge error")
            );
            assert_eq!(merged, [0]);
            assert!(!token.is_cancelled());
            assert_eq!(ctx.compute_lanes(), 2);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, initial);
            Ok(())
        })
        .unwrap();
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[test]
fn a_rejected_cursor_unit_cannot_be_skipped_by_releasing_memory_and_retrying() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let Some(plan) = admit(&session, 65_536, 2, 4096, 1, ctx)? else {
                return Ok(());
            };
            let before = ctx.memory().snapshot();
            let pressure = ctx
                .memory()
                .reserve(before.limit_bytes - before.reserved_bytes - TASK_RESERVATION_BYTES)?;
            let mut merged = Vec::new();
            let result = plan.reduce_stream(
                &session,
                ctx,
                |send| {
                    send(0)?;
                    let error = send(1).unwrap_err();
                    drop(pressure);
                    assert_eq!(send(2).unwrap_err(), error);
                    Ok(())
                },
                |i, _| Ok(i),
                |i| {
                    merged.push(i);
                    Ok(())
                },
            );
            assert!(matches!(
                result,
                Err(shardloom_core::ShardLoomError::MemoryReservationDenied(_))
            ));
            assert_eq!(merged, [0]);
            assert_eq!(
                ctx.memory().snapshot().reserved_bytes,
                before.reserved_bytes
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn range_merge_keeps_its_task_credit_until_the_summary_is_consumed() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let memory = session.memory().clone();
    let parent = CancellationToken::default();
    session
        .with_native_execution_context(&parent, |context| {
            if context.cpu_lanes() < 2 {
                return Ok(());
            }
            for streaming in [false, true] {
                let plan = admit(&session, 32_768, 2, TASK_RESERVATION_BYTES, 1, context)?
                    .expect("two ranges fit this grant");
                let before = memory.snapshot();
                let pressure = memory.reserve(
                    before.limit_bytes - before.reserved_bytes - 2 * TASK_RESERVATION_BYTES,
                )?;
                let mut batches = Vec::new();
                let mut consume = |index| {
                    batches.push(index);
                    Ok(())
                };
                let mut merged = Vec::new();
                plan.run(
                    &session,
                    context,
                    move |range, _, send| {
                        if streaming {
                            send(range.start)?;
                        }
                        Ok(range.start)
                    },
                    if streaming { Some(&mut consume) } else { None },
                    |index| {
                        merged.push((index, memory.snapshot().reserved_bytes));
                        Ok(())
                    },
                )?;
                assert_eq!(
                    merged,
                    [
                        (0, before.limit_bytes),
                        (1, before.limit_bytes - TASK_RESERVATION_BYTES),
                    ]
                );
                assert_eq!(batches, if streaming { vec![0, 1] } else { vec![] });
                drop(pressure);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn summary_only_ranges_retire_before_reusing_the_last_task_credit() {
    let session = ResidentVortexSession::new(32 << 20, 2).unwrap();
    let memory = session.memory().clone();
    let parent = CancellationToken::default();
    session
        .with_native_execution_context(&parent, |context| {
            let Some(plan) = admit(&session, 32_768, 8, TASK_RESERVATION_BYTES, 2, context)? else {
                return Ok(());
            };
            let snapshot = memory.snapshot();
            let slots = TASK_RESERVATION_BYTES * plan.workers as u64;
            let pressure =
                memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes - slots)?;
            let mut merged = Vec::new();
            plan.run::<(), _, _>(
                &session,
                context,
                |range, _, _| Ok(range),
                None,
                |range| {
                    merged.push(range);
                    Ok(())
                },
            )?;
            assert_eq!(merged, [0..2, 2..4, 4..6, 6..8]);
            let extra = memory.reserve(1)?;
            assert!(admit(&session, 32_768, 8, TASK_RESERVATION_BYTES, 2, context)?.is_none());
            drop((extra, pressure));
            assert_eq!(memory.snapshot().reserved_bytes, snapshot.reserved_bytes);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
