// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;

#[test]
fn one_cursor_drains_the_short_portion_before_a_late_reader_error() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let start = ctx.memory().snapshot().reserved_bytes;
            let mut received = Vec::new();
            for n in 0..=10_u64 {
                received.clear();
                let mut calls = 0;
                let result = portions(
                    ctx,
                    4,
                    |send| {
                        for i in 0..n {
                            send(i)?;
                        }
                        Err::<(), _>(failed("late input"))
                    },
                    &mut |part| {
                        calls += 1;
                        let held = start + bytes::<u64>(4)?;
                        assert_eq!(ctx.memory().snapshot().reserved_bytes, held);
                        part.deliver(|i| {
                            assert_eq!(ctx.memory().snapshot().reserved_bytes, held);
                            received.push(i);
                            Ok(())
                        })?;
                        assert_eq!(ctx.memory().snapshot().reserved_bytes, start);
                        Ok(())
                    },
                );
                assert!(result.unwrap_err().to_string().contains("late input"));
                assert_eq!(received, (0..n).collect::<Vec<_>>());
                assert_eq!(calls, n.div_ceil(4));
                assert_eq!(ctx.memory().snapshot().reserved_bytes, start);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn one_cursor_does_not_submit_more_after_a_failed_portion_or_lose_the_first_error() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let before = ctx.memory().snapshot().reserved_bytes;
            for n in [3, 4, 5, 9] {
                let mut calls = 0;
                let result = portions(
                    ctx,
                    4,
                    |send| {
                        for i in 0..n {
                            let _ = send(i);
                        }
                        Err::<(), _>(failed("late input"))
                    },
                    &mut |part| {
                        calls += 1;
                        part.deliver(|_| Err(failed("consumer stopped")))
                    },
                );
                assert!(result.unwrap_err().to_string().contains("consumer stopped"));
                assert_eq!(calls, 1);
                assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn one_cursor_declines_unfunded_portions_and_releases_cancelled_tails() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    for another_batch in [false, true] {
        let token = CancellationToken::default();
        let cancelled = session.with_native_execution_context(&token, |ctx| {
            let live = ctx.memory().snapshot();
            let hold = ctx
                .memory()
                .reserve(live.limit_bytes - live.reserved_bytes)?;
            let mut seen = 0;
            portions(ctx, 4, |send| (0..7_u64).try_for_each(send), &mut |part| {
                assert!(matches!(part, Payload::One(_)));
                part.deliver(|i| {
                    assert_eq!(seen, i);
                    seen += 1;
                    Ok(())
                })
            })?;
            assert_eq!(seen, 7);
            drop(hold);
            let result = portions(
                ctx,
                4,
                |send| {
                    send(1_u64)?;
                    token.cancel();
                    if another_batch {
                        send(2)?;
                    }
                    Ok(())
                },
                &mut |_| panic!("cancelled tail was submitted"),
            );
            assert!(result.is_err());
            assert_eq!(ctx.memory().snapshot().reserved_bytes, live.reserved_bytes);
            result
        });
        assert!(cancelled.is_err());
    }
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let before = ctx.memory().snapshot().reserved_bytes;
            portions(ctx, 2, |send| send(9_u64), &mut |part| {
                part.deliver(|i| {
                    assert_eq!(i, 9);
                    Ok(())
                })
            })?;
            assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
            Ok(())
        })
        .unwrap();
}
