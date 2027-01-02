//! Membership joins may share ordinals only after the set is complete.

use super::*;
use crate::local_primitives::native_relational_probe_filter::ProbeSelection;

#[test]
fn membership_order_shares_one_proof_after_deduplication_without_a_filter_grant() {
    for kind in [Kind::LeftSemi, Kind::LeftAnti] {
        for low in [i64::MIN, -64, i64::MAX - 127] {
            for descending in [false, true] {
                let mut right = (0..128).map(|i| Some(low + i)).collect::<Vec<_>>();
                if descending {
                    right.reverse();
                }
                right.insert(93, right[9]);
                right.insert(21, None);
                right.push(right[69]);
                let outside = if low == i64::MIN { i64::MAX } else { i64::MIN };
                let left = [
                    Some(low),
                    None,
                    Some(low + 11),
                    Some(outside),
                    Some(low + 127),
                    Some(low + 11),
                ];
                let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
                let memory = session.memory().clone();
                session
                    .with_native_execution_context(&CancellationToken::default(), |context| {
                        let binding = signed_spec(kind);
                        let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                        let base = memory.snapshot().reserved_bytes;
                        for (i, chunk) in right.chunks(17).enumerate() {
                            join.build(signed_input(chunk, i * 17, i % 3), context, 13)?;
                        }
                        let before = memory.snapshot();
                        let pressure =
                            memory.reserve(before.limit_bytes - before.reserved_bytes)?;
                        let shared = join.into_shared(&probe_schema(), context)?;
                        let filters = shared.probe_runtime_filters(context)?;
                        drop(pressure);
                        // The late duplicate forced a hash replay. A full
                        // ordinal proof releases both that index and its keys.
                        assert_eq!(memory.snapshot().reserved_bytes, base);
                        assert_eq!(shared.index.unique_rows(), 128);
                        assert!(shared.index.consecutive().is_some());
                        assert!(before.reserved_bytes > 128 * 8);
                        let work = shared.join_work()?;
                        assert_eq!(
                            (
                                work.runtime_filter.build_keys,
                                work.runtime_filter.retained_bytes,
                                work.skew.considered
                            ),
                            (128, 0, 0)
                        );
                        assert_eq!(work.runtime_filter.admitted, 1);
                        let probe = signed_input(&left, 0, 1);
                        if kind == Kind::LeftSemi {
                            assert_eq!(filters.len(), 1);
                            let selection = apply_membership_mask(&probe, &filters, None, context)?;
                            let ProbeSelection::Complete(mask) = selection else {
                                panic!("complete signed source proof required")
                            };
                            assert_eq!(
                                (0..left.len()).map(|i| mask.value(i)).collect::<Vec<_>>(),
                                [true, false, true, false, true, true]
                            );
                        } else {
                            assert!(filters.is_empty(), "an anti join must preserve nonmembers");
                        }
                        let mut actual = Vec::new();
                        shared.consume_shared(probe, context, 2, &mut |a| {
                            actual.extend(pairs(&a));
                            Ok(())
                        })?;
                        assert_eq!(actual, reference(&left, &right, kind));
                        assert_eq!(shared.join_work()?.runtime_filter.probe_rows, 0);
                        Ok(())
                    })
                    .unwrap();
                drop(session);
                assert_eq!(memory.snapshot().reserved_bytes, 0);
                assert_eq!(memory.snapshot().denied_reservations, 0);
            }
        }
    }
}

#[test]
fn membership_order_declines_holes_late_inversions_and_unsigned_bindings() {
    let dense = (0..128).map(Some).collect::<Vec<Option<i64>>>();
    let mut inversion = dense.clone();
    inversion.swap(121, 122);
    let mut gap = dense.clone();
    gap[124] = Some(200);
    for (right, unsigned) in [(gap, false), (inversion, false), (dense, true)] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let mut schema = probe_schema();
                if unsigned {
                    schema[0].1 = DType::Primitive(PType::U64, Nullability::Nullable);
                }
                let left = [Some(123), None, Some(124), Some(200), Some(121), Some(129)];
                let probes = if unsigned {
                    input(
                        &left.map(|x| x.map(|v| u64::try_from(v).unwrap())),
                        &[0, 1, 2, 3, 4, 5],
                    )
                } else {
                    signed_input(&left, 0, 2)
                };
                for kind in [Kind::LeftSemi, Kind::LeftAnti] {
                    let binding = signed_spec(kind);
                    let mut join = Join::new(&binding, context.memory())?;
                    join.build(signed_input(&right, 0, 0), context, 16)?;
                    join.finish_build(Some(&schema), context)?;
                    assert_eq!(join.join_work()?.runtime_filter.retained_bytes, 256);
                    let mut actual = Vec::new();
                    join.consume(probes.clone(), context, 2, &mut |array| {
                        actual.extend(pairs(&array));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&left, &right, kind));
                    assert_eq!(join.join_work()?.runtime_filter.probe_rows, 5);
                }
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn membership_order_preserves_position_output_and_rechecks_each_physical_batch() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session.with_native_execution_context(&CancellationToken::default(), |context| {
        let right = (0..128).map(Some).collect::<Vec<_>>();
        let left = [Some(127), None, Some(128), Some(0), Some(0)];
        for kind in [Kind::LeftSemi, Kind::LeftAnti] {
            let binding = signed_spec(kind);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            join.build(signed_input(&right, 0, 0), context, 17)?;
            join.finish_build(Some(&probe_schema()), context)?;
            let wrong = input(&[Some(127),None,Some(128),Some(0),Some(u64::MAX)], &[0,1,2,3,4]);
            if kind == Kind::LeftSemi {
                let filters = join.probe_runtime_filters(context)?;
                assert!(matches!(apply_membership_mask(&wrong, &filters, None, context)?, ProbeSelection::Pending(mask) if mask.all_true()));
            }
            let signed = signed_input(&left, 0, 0);
            let mut actual = Vec::new();
            join.consume(wrong, context, 2, &mut |array| {
                actual.extend(pairs(&array));
                Ok(())
            })?;
            let expected = if kind == Kind::LeftSemi { vec![0,3] } else { vec![1,2,4] };
            assert_eq!(actual, expected.into_iter().map(|x| (Some(x),None)).collect::<Vec<_>>());
            let probe = Batch::new(signed,&binding.left_keys,context)?;
            let observation = cost::Session::start();
            let node = cost::node("membership_order",1,false,false);
            let mut frames = Vec::new();
            {
                let _scope = node.scope(Phase::ProbeMatch);
                join.match_positions(&probe, None, context, 2, &mut |rows,build|{
                    assert!(matches!(build, BuildRows::Borrowed(None)));
                    frames.push(rows.to_vec());
                    Ok(())
                })?;
            }
            let work = observation.finish().integer_lookup_work[0];
            assert_eq!((work.probe_rows, work.null_rows, work.matched_rows), (5,1,3));
            // A missing match cannot bring a later page into this one.
            assert_eq!(frames, if kind == Kind::LeftSemi {vec![vec![0],vec![3],vec![4]]} else {vec![vec![1],vec![2]]});
        }
        Ok(())
    }).unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_membership_uses_the_sealed_index_for_both_matches_and_misses() {
    for step in [1_i64, 3, -3, 97, -97] {
        let start = if step > 0 { i64::MIN } else { i64::MAX };
        let at = |i: i64| Some(start + step * i);
        for kind in [Kind::LeftSemi, Kind::LeftAnti] {
            for inversion in [false, true] {
                let mut right: Vec<_> = (0..257).flat_map(|i| [at(i), None, at(i)]).collect();
                if inversion {
                    // A previously unseen key invalidates order. Unlike
                    // an old duplicate it cannot use the first-key interval.
                    right.push(at(272));
                    right.push(at(258));
                }
                let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
                let memory = session.memory().clone();
                session
                    .with_native_execution_context(&CancellationToken::default(), |context| {
                        let spec = signed_spec(kind);
                        let mut join = Join::bound(&spec, &probe_schema(), context.memory())?;
                        assert!(join.consumes_signed_build(&probe_schema()[..1]));
                        assert!(!join.consumes_signed_build(&probe_schema()));
                        for (i, part) in right.chunks(31).enumerate() {
                            join.build(signed_input(part, 0, i % 3), context, 3)?;
                        }
                        let mut join = join.into_shared(&probe_schema(), context)?;
                        let Some(Summary::Signed(keys)) = &join.summary else {
                            panic!("signed semi / anti keys");
                        };
                        assert_eq!(join.right.rows(), 0);
                        assert_eq!(join.index.unique_rows(), if inversion { 259 } else { 257 });
                        assert_eq!(keys.len(), if inversion { 259 } else { 0 });
                        assert_eq!(join.index.consecutive().is_some(), !inversion && step == 1);
                        assert_eq!(join.index.runs().is_some(), !inversion && step != 1);
                        assert_eq!(join.join_work()?.skew.considered, 0);
                        let filters = join.probe_runtime_filters(context)?;
                        assert_eq!(filters.len(), usize::from(kind == Kind::LeftSemi));
                        assert!(
                            join.build(signed_input(&[at(99)], 0, 1), context, 1)
                                .is_err()
                        );
                        let left = [
                            at(0),
                            at(64),
                            None,
                            at(258),
                            at(257),
                            at(272),
                            at(256),
                            Some(start + step.signum()),
                        ];
                        let input = signed_input(&left, 0, 2);
                        let expected = reference(&left, &right, kind);
                        let mut pairs_out = Vec::new();
                        join.consume_shared(input.clone(), context, 3, &mut |data| {
                            pairs_out.extend(pairs(&data));
                            Ok(())
                        })?;
                        assert_eq!(pairs_out, expected);
                        let batch = Batch::new(input, &spec.left_keys, context)?;
                        let mut matched = Vec::new();
                        join.match_positions(&batch, None, context, 2, &mut |parents, build| {
                            assert!(matches!(build, BuildRows::Borrowed(None)));
                            matched.extend(parents.iter().map(|&row| (Some(row as u64), None)));
                            Ok(())
                        })?;
                        assert_eq!(matched, expected);
                        Ok(())
                    })
                    .unwrap();
                drop(session);
                assert_eq!(memory.snapshot().reserved_bytes, 0);
                assert_eq!(memory.snapshot().denied_reservations, 0);
            }
        }
    }
}

#[test]
fn signed_witness_pages_preserve_reverse_ranks_seams_and_unordered_tails() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for step in [1_i64, 3, -3, 97, -97] {
                let start = if step < 0 { i64::MAX } else { i64::MIN };
                let at = |i: i64| Some(start + step * i);
                for kind in [Kind::LeftSemi, Kind::LeftAnti] {
                    for reverse in [false, true] {
                        let spec = signed_spec(kind);
                        let mut join = Join::bound(&spec, &probe_schema(), ctx.memory())?;
                        let build = join.witness_build().unwrap();
                        let mut pages = WitnessPages::new(&mut join, 4, ctx)?;
                        let mut right = Vec::new();
                        for (i, from) in [0, 130, 260, 390].into_iter().enumerate() {
                            // Each successive range starts with the preceding
                            // endpoint, usually inside an existing word.
                            let mut keys: Vec<_> = (from..=from + 130).map(at).collect();
                            if reverse && i == 3 {
                                keys.reverse();
                            }
                            keys.insert(63, None);
                            right.extend_from_slice(&keys);
                            let mut range = build.begin(ctx.memory())?;
                            build.consume(&mut range, signed_input(&keys, 0, i % 3), ctx)?;
                            pages.merge(range.complete(ctx)?, ctx)?;
                        }
                        #[cfg(debug_assertions)]
                        let obs =
                            crate::local_primitives::native_relational_observation::Session::start(
                            );
                        pages.seal(ctx)?;
                        #[cfg(debug_assertions)]
                        assert_eq!(
                            obs.finish().join_combined_witness_keys,
                            if !reverse && step.abs() == 3 { 521 } else { 0 }
                        );
                        assert!(join.build_finished);
                        assert_eq!(join.index.unique_rows(), 521);
                        let shared = join.into_shared(&probe_schema(), ctx)?;
                        let probe = [
                            None,
                            at(0),
                            at(130),
                            at(260),
                            at(514),
                            at(520),
                            at(521),
                            Some(start + step.signum()),
                            at(130),
                        ];
                        let mut actual = Vec::new();
                        shared.consume_shared(
                            signed_input(&probe, 0, 2),
                            ctx,
                            3,
                            &mut |array| {
                                actual.extend(pairs(&array));
                                Ok(())
                            },
                        )?;
                        assert_eq!(actual, reference(&probe, &right, kind));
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
fn signed_witness_pages_keep_count_weights_and_release_optional_storage() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for deny in [false, true] {
                let spec = signed_spec(Kind::Left);
                let mut join = Join::bound(&spec, &probe_schema(), ctx.memory())?;
                assert!(join.bind_counts(CountTarget::Build, ctx)?.is_none());
                let build = join.witness_build().unwrap();
                let mut pages = WitnessPages::new(&mut join, 3, ctx)?;
                let mut total = 0;
                for i in 0..3 {
                    let mut range = build.begin(ctx.memory())?;
                    let input = if i == 1 {
                        vec![None; 409]
                    } else {
                        let start = i * 69;
                        (start..=start + 138)
                            .flat_map(|j| [Some(3 * j), None, Some(3 * j)])
                            .collect()
                    };
                    total += input.len() as u64;
                    build.consume(&mut range, signed_input(&input, 0, 1), ctx)?;
                    let snapshot = memory.snapshot();
                    let pressure = if deny && i == 2 {
                        Some(memory.reserve(snapshot.limit_bytes - snapshot.reserved_bytes)?)
                    } else {
                        None
                    };
                    let range = range.complete(ctx)?;
                    drop(pressure);
                    pages.merge(range, ctx)?;
                }
                #[cfg(debug_assertions)]
                let obs = crate::local_primitives::native_relational_observation::Session::start();
                pages.seal(ctx)?;
                #[cfg(debug_assertions)]
                assert_eq!(
                    obs.finish().join_combined_witness_keys,
                    if deny { 0 } else { 277 }
                );
                assert_eq!(join.count_bound(), Some(total));
                let counts = join.counts().unwrap();
                let index = &join.index;
                for i in 0..277 {
                    let entry = counts.keys.lookup(index, i * 3, ctx)?.unwrap();
                    assert_eq!(*counts.keys.value(entry), if i == 138 { 4 } else { 2 });
                    assert!(counts.keys.lookup(index, i * 3 + 1, ctx)?.is_none());
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 0);
}

#[test]
fn signed_witness_pages_cancel_before_seal_without_publishing_partial_membership() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for cancel_at_seal in [false, true] {
        let token = CancellationToken::default();
        let result = session.with_native_execution_context(&token, |ctx| {
            let spec = signed_spec(Kind::LeftSemi);
            let mut join = Join::bound(&spec, &probe_schema(), ctx.memory())?;
            let build = join.witness_build().unwrap();
            let mut pages = WitnessPages::new(&mut join, 2, ctx)?;
            for offset in [0, 256] {
                let keys = (offset..offset + 256)
                    .map(|i| Some(i * 3))
                    .collect::<Vec<_>>();
                let mut state = build.begin(ctx.memory())?;
                build.consume(&mut state, signed_input(&keys, 0, 0), ctx)?;
                if offset != 0 && !cancel_at_seal {
                    token.cancel();
                    assert!(state.complete(ctx).is_err());
                    drop(pages);
                    assert!(!join.build_finished);
                    return Ok(());
                }
                pages.merge(state.complete(ctx)?, ctx)?;
            }
            token.cancel();
            assert!(pages.seal(ctx).is_err());
            assert!(!join.build_finished);
            Ok(())
        });
        assert!(token.check().is_err());
        if let Err(error) = result {
            assert!(
                error.to_string().to_lowercase().contains("cancel"),
                "{error}"
            );
        }
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn signed_witness_ranges_keep_membership_when_the_key_order_changes() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let k = [
        None,
        Some(i64::MIN),
        Some(-2),
        Some(0),
        Some(0),
        None,
        Some(7),
        Some(7),
        Some(i64::MAX),
        Some(-2),
        Some(5),
        Some(-6),
        Some(0),
    ];
    let probe = [
        Some(0),
        Some(-2),
        Some(i64::MAX),
        Some(3),
        None,
        Some(-6),
        Some(0),
    ];
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            for kind in [Kind::LeftSemi, Kind::LeftAnti] {
                for width in [1, 2, 4, 7] {
                    let spec = signed_spec(kind);
                    let mut join = Join::bound(&spec, &probe_schema(), ctx.memory())?;
                    let build = join.witness_build().unwrap();
                    for (i, rows) in k.chunks(width).enumerate() {
                        let mut partial = build.begin(ctx.memory())?;
                        build.consume(&mut partial, signed_input(rows, 0, i % 3), ctx)?;
                        join.merge_witnesses(partial, ctx)?;
                    }
                    let mut join = join.into_shared(&probe_schema(), ctx)?;
                    assert!(join.witness_build().is_none());
                    assert!(
                        join.merge_witnesses(build.begin(ctx.memory())?, ctx)
                            .is_err()
                    );
                    let mut actual = Vec::new();
                    join.consume_shared(signed_input(&probe, 0, 2), ctx, 2, &mut |array| {
                        actual.extend(pairs(&array));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&probe, &k, kind));
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn signed_membership_refunds_an_unordered_prefix_on_denial_and_cancellation() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let memory = session.memory().clone();
    for cancel in [false, true] {
        let token = CancellationToken::default();
        let result = session.with_native_execution_context(&token, |context| {
            let spec = signed_spec(Kind::LeftAnti);
            let mut join = Join::bound(&spec, &probe_schema(), context.memory())?;
            let base = memory.snapshot().reserved_bytes;
            let keys: Vec<_> = (0..4096).map(Some).collect();
            join.build(signed_input(&keys, 0, 0), context, 32)?;
            assert_eq!(join.index.unique_rows(), 0);
            // Only the distinct i64 keys remain, no source selection or record.
            assert_eq!(memory.snapshot().reserved_bytes - base, 4096 * 8);
            let before = memory.snapshot();
            let _held = memory.reserve(before.limit_bytes - before.reserved_bytes - 4096)?;
            if cancel {
                token.cancel();
            }
            join.build(signed_input(&[Some(-1)], 0, 0), context, 32)
        });
        let error = result.unwrap_err();
        assert_eq!(
            matches!(error, shardloom_core::ShardLoomError::Cancelled(_)),
            cancel
        );
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        assert_eq!(memory.snapshot().denied_reservations, 1);
    }
}

#[test]
fn membership_order_releases_the_sealed_set_when_a_probe_is_cancelled() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let cancel = CancellationToken::default();
    let result = session.with_native_execution_context(&cancel, |context| {
        let binding = signed_spec(Kind::LeftSemi);
        let mut join = Join::new(&binding, context.memory())?;
        join.build(
            signed_input(&(0..1025).map(Some).collect::<Vec<_>>(), 0, 0),
            context,
            32,
        )?;
        let shared = join.into_shared(&probe_schema(), context)?;
        assert_eq!(shared.join_work()?.runtime_filter.retained_bytes, 0);
        cancel.cancel();
        shared.consume_shared(signed_input(&[Some(0)], 0, 0), context, 1, &mut |_| {
            panic!("cancelled probe emitted a row")
        })?;
        Ok(())
    });
    assert!(result.is_err());
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
