// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use std::{thread, time::Duration};

fn with_exchange(test: impl FnOnce(&Exchange<usize, usize>)) {
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let start = ctx.memory().snapshot().reserved_bytes;
            let exchange = Exchange::new(ctx, 4)?;
            test(&exchange);
            drop(exchange);
            assert_eq!(ctx.memory().snapshot().reserved_bytes, start);
            Ok(())
        })
        .unwrap();
}

fn wait(exchange: &Exchange<usize, usize>, n: usize) {
    let until = std::time::Instant::now() + Duration::from_secs(5);
    while exchange.available.load(Ordering::Relaxed) < n {
        assert!(std::time::Instant::now() < until, "missing live helper");
        thread::yield_now();
    }
}

#[test]
fn a_late_helper_can_join_after_the_cursor_started_and_order_is_preserved() {
    with_exchange(|exchange| {
        thread::scope(|s| {
            assert!(!exchange.help(|_| panic!()).unwrap());
            let (release, later) = mpsc::channel();
            let mut got = Vec::new();
            let cursor = exchange.reader();
            cursor
                .run(
                    |send| {
                        send(0)?;
                        s.spawn(move || {
                            assert!(
                                exchange
                                    .help(|x| {
                                        assert_eq!(x, 1);
                                        later.recv_timeout(Duration::from_secs(5)).unwrap();
                                        Ok(x)
                                    })
                                    .unwrap()
                            );
                        });
                        wait(exchange, 1);
                        send(1)?;
                        send(2)?;
                        Ok(())
                    },
                    |x| {
                        if x == 2 {
                            release.send(()).unwrap();
                        }
                        Ok(x)
                    },
                    |x| {
                        got.push(x);
                        Ok(())
                    },
                )
                .unwrap();
            drop(cursor);
            assert_eq!(got, [0, 1, 2]);
        });
    });
}

#[test]
fn earlier_failures_win_and_all_helpers_exit_on_error_or_unwind() {
    for second in [false, true] {
        for panic in [false, true] {
            with_exchange(|exchange| {
                thread::scope(|s| {
                    let cursor = exchange.reader();
                    for _ in 0..2 {
                        s.spawn(|| {
                            exchange
                                .help(|_| {
                                    assert!(!panic, "helper panic");
                                    Err(failed("earlier error"))
                                })
                                .unwrap()
                        });
                    }
                    wait(exchange, 2);
                    let err = cursor
                        .run::<()>(
                            |send| {
                                send(1)?;
                                if second {
                                    send(2)?;
                                }
                                Err(failed("later decoder error"))
                            },
                            |_| Err(failed("later operator error")),
                            |_| panic!("cannot publish on error"),
                        )
                        .unwrap_err();
                    if panic {
                        assert!(err.to_string().contains("compute worker task panicked"));
                    } else {
                        assert_eq!(err, failed("earlier error"));
                    }
                    drop(cursor);
                });
            });
        }
    }
}

#[test]
fn one_helper_can_serve_two_cursors_and_never_waits_for_a_queued_reader() {
    with_exchange(|exchange| {
        thread::scope(|s| {
            let first = exchange.reader();
            let second = exchange.reader();
            let helper = s.spawn(|| exchange.help(|x| Ok(x + 1)));
            for (i, owner) in [first, second].into_iter().enumerate() {
                wait(exchange, 1);
                let mut got = None;
                owner
                    .run(
                        |send| send(i),
                        |_| panic!("expected an idle worker"),
                        |x| {
                            got = Some(x);
                            Ok(())
                        },
                    )
                    .unwrap();
                assert_eq!(got, Some(i + 1));
            }
            assert!(helper.join().unwrap().unwrap());
            assert!(!exchange.help(|_| panic!()).unwrap());
            exchange
                .reader()
                .run(
                    |send| send(5),
                    Ok,
                    |x| {
                        assert_eq!(x, 5);
                        Ok(())
                    },
                )
                .unwrap();
        });
    });
}
