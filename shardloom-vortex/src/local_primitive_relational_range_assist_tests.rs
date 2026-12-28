// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::resident_session::ResidentVortexSession;
use shardloom_exec::compute_pool::CancellationToken;
use std::{thread, time::Duration};

fn with_exchange<T, R>(test: impl FnOnce(&Exchange<T, R>)) {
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

fn wait<T, R>(exchange: &Exchange<T, R>, n: usize) {
    let until = std::time::Instant::now() + Duration::from_secs(5);
    while exchange.available.load(Ordering::Relaxed) < n {
        assert!(std::time::Instant::now() < until, "missing live helper");
        thread::yield_now();
    }
}

#[test]
fn a_late_helper_can_join_after_the_cursor_started_and_order_is_preserved() {
    with_exchange::<usize, Vec<usize>>(|exchange| {
        thread::scope(|s| {
            assert!(!exchange.help(|_, _| panic!()).unwrap());
            let (release, later) = mpsc::channel();
            let cursor = exchange.reader();
            let ((), got) = cursor
                .run(
                    Ownership::Split,
                    |send| {
                        send(0)?;
                        s.spawn(move || {
                            assert!(
                                exchange
                                    .help(|prior, x| {
                                        assert_eq!(x, 1);
                                        later.recv_timeout(Duration::from_secs(5)).unwrap();
                                        let mut state = prior.unwrap();
                                        assert_eq!(state, [0]);
                                        state.push(x);
                                        Ok(state)
                                    })
                                    .unwrap()
                            );
                        });
                        wait(exchange, 1);
                        send(1)?;
                        send(2)?;
                        Ok(())
                    },
                    |prior, x| {
                        assert!(prior.is_none());
                        if x == 2 {
                            release.send(()).unwrap();
                        }
                        Ok(vec![x])
                    },
                    |left, right| {
                        left.extend(right);
                        Ok(())
                    },
                )
                .unwrap();
            drop(cursor);
            assert_eq!(got.unwrap(), [0, 1, 2]);
        });
    });
}

#[test]
fn one_noncopyable_owner_crosses_late_and_repeated_transfers_in_input_order() {
    struct Table(Box<[usize; 3]>);
    with_exchange::<usize, Table>(|exchange| {
        thread::scope(|s| {
            let cursor = exchange.reader();
            let table = Table(Box::new([0; 3]));
            let identity = table.0.as_ptr();
            let mut initial = Some(table);
            let (length, state) = cursor
                .run(
                    Ownership::Move,
                    |send| {
                        send(1)?;
                        for _ in 0..2 {
                            s.spawn(|| {
                                exchange
                                    .help(|prior, i| {
                                        let mut table = prior
                                            .expect("later batches require the original table");
                                        assert_eq!(table.0[i - 2], i - 1);
                                        table.0[i - 1] = i;
                                        Ok(table)
                                    })
                                    .unwrap()
                            });
                        }
                        wait(exchange, 2);
                        send(2)?;
                        send(3)?;
                        Ok(3)
                    },
                    |prior, i| {
                        assert!(prior.is_none());
                        assert_eq!(i, 1);
                        let mut table = initial.take().unwrap();
                        table.0[0] = i;
                        Ok(table)
                    },
                    |_, _| panic!("a moved table never needs a merge"),
                )
                .unwrap();
            drop(cursor);
            let state = state.unwrap();
            assert_eq!(state.0.as_ptr(), identity);
            assert_eq!(*state.0, [1, 2, 3]);
            assert_eq!(length, 3);
        });
    });
}

#[test]
fn earlier_failures_win_and_all_helpers_exit_on_error_or_unwind() {
    for ownership in [Ownership::Split, Ownership::Move] {
        for second in [false, true] {
            for panic in [false, true] {
                with_exchange::<usize, usize>(|exchange| {
                    thread::scope(|s| {
                        let cursor = exchange.reader();
                        for _ in 0..2 {
                            s.spawn(|| {
                                exchange
                                    .help(|_, _| {
                                        assert!(!panic, "helper panic");
                                        Err(failed("earlier error"))
                                    })
                                    .unwrap()
                            });
                        }
                        wait(exchange, 2);
                        let err = cursor
                            .run::<()>(
                                ownership,
                                |send| {
                                    send(1)?;
                                    if second {
                                        send(2)?;
                                    }
                                    Err(failed("later decoder error"))
                                },
                                |_, _| Err(failed("later operator error")),
                                |_, _| panic!("cannot publish on error"),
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
}

#[test]
fn one_helper_can_serve_two_cursors_and_never_waits_for_a_queued_reader() {
    with_exchange::<usize, usize>(|exchange| {
        thread::scope(|s| {
            let first = exchange.reader();
            let second = exchange.reader();
            let helper = s.spawn(|| exchange.help(|_, x| Ok(x + 1)));
            for (i, owner) in [first, second].into_iter().enumerate() {
                wait(exchange, 1);
                let ((), got) = owner
                    .run(
                        Ownership::Move,
                        |send| send(i),
                        |_, _| panic!("expected an idle worker"),
                        |_, _| unreachable!(),
                    )
                    .unwrap();
                assert_eq!(got, Some(i + 1));
            }
            assert!(helper.join().unwrap().unwrap());
            assert!(!exchange.help(|_, _| panic!()).unwrap());
        });
    });
}

#[test]
fn inline_zero_or_many_batches_preserve_one_cursor_and_a_late_decoder_error() {
    for count in [0, 1, 257] {
        for fail in [false, true] {
            with_exchange::<usize, usize>(|exchange| {
                let seen = std::cell::Cell::new(0);
                let got = exchange.reader().run(
                    Ownership::Move,
                    |send| {
                        for i in 0..count {
                            send(i)?;
                        }
                        if fail {
                            Err(failed("decoder error"))
                        } else {
                            Ok(count)
                        }
                    },
                    |prior, i| {
                        assert_eq!(prior.unwrap_or(0), i);
                        seen.set(i + 1);
                        Ok(i + 1)
                    },
                    |_, _| panic!("cannot create a second state"),
                );
                assert_eq!(seen.get(), count);
                if fail {
                    assert_eq!(got.unwrap_err(), failed("decoder error"));
                } else {
                    assert_eq!(got.unwrap(), (count, (count != 0).then_some(count)));
                }
            });
        }
    }
}
