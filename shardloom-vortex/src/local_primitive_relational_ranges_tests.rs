//! A range is not retired until its output and summary have been accepted.
use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};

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
                let result = plan.run(
                    &session,
                    context,
                    move |range, ctx, emit| {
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
