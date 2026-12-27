// SPDX-License-Identifier: Apache-2.0
use super::*;
use std::thread;

#[test]
fn late_peers_cannot_reopen_or_split_a_reduction() {
    for n in [0, 1, 5] {
        let pair = Pair::default();
        let mut got = vec![];
        let first = pair
            .run(
                |send| {
                    for x in 0..n {
                        send(x)?;
                    }
                    Ok(n)
                },
                &mut |x| {
                    got.push(x);
                    Ok(())
                },
            )
            .unwrap();
        assert!(first.reduce);
        assert_eq!(first.read, Some(n));
        assert_eq!(got, (0..n).collect::<Vec<_>>());
        let late = pair
            .run::<usize>(|_| panic!("duplicate cursor"), &mut |_| {
                panic!("late delivery")
            })
            .unwrap();
        assert!(!late.reduce && late.read.is_none());
        assert!(pair.run::<()>(|_| panic!(), &mut |_| panic!()).is_err());
    }
}

// Arrange peer entry before the first delivery without a timing condition.
fn overlap(n: usize, fail_at: Option<usize>, read_error: bool) {
    let pair = Pair::default();
    let (opened, start) = mpsc::channel();
    thread::scope(|s| {
        let producer = s.spawn(|| {
            pair.run(
                |send| {
                    opened.send(()).unwrap();
                    while !matches!(*pair.0.lock().unwrap(), Stage::Paired) {
                        thread::yield_now();
                    }
                    for x in 0..n {
                        send(x)?;
                    }
                    if read_error {
                        Err(failed("decoder error"))
                    } else {
                        Ok(n)
                    }
                },
                &mut |_| panic!("inline delivery"),
            )
        });
        start.recv().unwrap();
        let mut got = vec![];
        let result = pair.run::<()>(|_| panic!("duplicate cursor"), &mut |x| {
            if fail_at == Some(x) {
                return Err(failed("operator error"));
            }
            got.push(x);
            Ok(())
        });
        let source = producer.join().unwrap();
        assert_eq!(got, (0..fail_at.unwrap_or(n)).collect::<Vec<_>>());
        if fail_at.is_some() {
            assert_eq!(result.err(), Some(failed("operator error")));
            assert!(!source.unwrap().reduce);
        } else {
            let reduced = result.unwrap();
            assert!(reduced.reduce && reduced.read.is_none());
            if read_error {
                assert_eq!(source.err(), Some(failed("decoder error")));
            } else {
                let source = source.unwrap();
                assert!(!source.reduce);
                assert_eq!(source.read, Some(n));
            }
        }
    });
}

#[test]
fn live_pairs_transfer_once_and_close_on_each_error() {
    for n in [0, 1, 256] {
        overlap(n, None, false);
        overlap(n, None, true);
    }
    for at in [0, 13, 255] {
        overlap(256, Some(at), false);
    }
}
