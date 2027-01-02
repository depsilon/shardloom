//! Ordered-build proofs share the ordinary join, source mask and ownership.
use super::*;

#[test]
fn a_hot_inner_key_lends_ordered_pages_even_without_build_output() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let keys = (0..167)
                .map(|i| match i % 7 {
                    0 => None,
                    1 => Some(-1),
                    _ => Some(9),
                })
                .collect::<Vec<_>>();
            let probes = [Some(9), None, Some(9), Some(0), Some(-1)];
            for payload in [true, false] {
                let mut binding = signed_spec(Kind::Inner);
                if !payload {
                    binding.columns.truncate(1);
                    binding.fields.truncate(1);
                }
                let mut join = Join::new(&binding, context.memory())?;
                for (i, rows) in keys.chunks(39).enumerate() {
                    join.build(signed_input(rows, 39 * i, i % 3), context, 11)?;
                }
                let shared = join.into_shared(&probe_schema(), context)?;
                assert!(shared.supplies_positions());
                assert!(!shared.at_most_one_position());
                let probe = Batch::new(signed_input(&probes, 0, 1), &binding.left_keys, context)?;
                let initial = memory.snapshot().reserved_bytes;
                for page in [1, 7, 64] {
                    let mut actual = Vec::new();
                    shared.match_positions(&probe, None, context, page, &mut |parents, rows| {
                        assert!(!parents.is_empty() && parents.len() <= page);
                        let BuildRows::Borrowed(build) = rows else {
                            panic!("inner joins cannot extend a build row")
                        };
                        assert_eq!(build.map(<[_]>::len), payload.then_some(parents.len()));
                        actual.extend(
                            parents
                                .iter()
                                .enumerate()
                                .map(|(i, &parent)| (parent, build.map(|indices| indices[i]))),
                        );
                        Ok(())
                    })?;
                    let mut expected = Vec::new();
                    for (i, left) in probes.iter().enumerate() {
                        for (j, right) in keys.iter().enumerate() {
                            if left.is_some() && left == right {
                                expected.push((i, payload.then_some(j)));
                            }
                        }
                    }
                    assert_eq!(actual, expected);
                    assert_eq!(memory.snapshot().reserved_bytes, initial);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_ranges_preserve_duplicate_order_masks_and_outer_completion() {
    for (start, step) in [(i64::MIN, 3_i64), (i64::MAX, -3)] {
        let at = |i| Some(start + i * step);
        let keys: Vec<_> = (0..260)
            .flat_map(|i| std::iter::repeat_n(at(i), if i == 24 { 80 } else { 2 }))
            .collect();
        let probes = [
            at(24),
            None,
            at(0),
            Some(start + step.signum()),
            at(24),
            at(259),
        ];
        for kind in [Kind::Inner, Kind::Left, Kind::Right, Kind::Full] {
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(kind);
                    let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                    #[cfg(debug_assertions)]
                    let work =
                        crate::local_primitives::native_relational_observation::Session::start();
                    for (i, batch) in keys.chunks(39).enumerate() {
                        join.build(signed_input(batch, i * 39, i % 3), context, 9)?;
                    }
                    let shared = join.into_shared(&probe_schema(), context)?;
                    assert!(shared.index.runs().is_some());
                    assert!(!shared.at_most_one_position());
                    assert!(shared.supplies_positions());
                    assert_eq!(shared.index.unique_rows(), 260);
                    assert_eq!(shared.index.representative_rows().nth(25), Some((25, 128)));
                    #[cfg(debug_assertions)]
                    assert_eq!(work.finish().join_build_hash_rows, 0);
                    let rows = signed_input(&probes, 0, 0);
                    let filters = shared.probe_runtime_filters(context)?;
                    if matches!(kind, Kind::Inner | Kind::Right) {
                        assert_eq!(filters.len(), 1);
                        let mask =
                            apply_membership_mask(&rows, &filters, None, context)?.into_mask();
                        assert_eq!(
                            (0..probes.len()).map(|i| mask.value(i)).collect::<Vec<_>>(),
                            [true, false, true, false, true, true]
                        );
                    } else {
                        assert!(filters.is_empty());
                    }
                    let mut actual = Vec::new();
                    shared.consume_shared(rows, context, 7, &mut |a| {
                        actual.extend(pairs(&a));
                        Ok(())
                    })?;
                    shared.finish(context, 9, &mut |a| {
                        actual.extend(pairs(&a));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&probes, &keys, kind));
                    let work = shared.join_work()?;
                    assert_eq!(work.runtime_filter.build_keys, 260);
                    assert_eq!(work.runtime_filter.ordered_range_builds, 1);
                    assert_eq!(work.runtime_filter.ordered_range_rows, keys.len() as u64);
                    // 778 key positions fit in 13 words with a prefix
                    // ordinal each. Only duplicates need the start offsets.
                    let expected = (13 + 3) * 8 + 260 * size_of::<usize>();
                    assert_eq!(work.runtime_filter.ordered_range_bytes, expected as u64);
                    assert_eq!(
                        (work.skew.admitted_groups, work.skew.admitted_rows),
                        (1, 80)
                    );
                    assert_eq!((work.skew.range_visits, work.skew.rows_visited), (2, 160));
                    // A repeated build can fill many pages for one probe.
                    // Compare the borrowed coordinates and the finish tail
                    // separately from the materialized output checked above.
                    let probe =
                        Batch::new(signed_input(&probes, 0, 1), &binding.left_keys, context)?;
                    let mut borrowed = Vec::new();
                    shared.match_positions(&probe, None, context, 7, &mut |parents, build| {
                        assert!(!parents.is_empty() && parents.len() <= 7);
                        for (i, &parent) in parents.iter().enumerate() {
                            let ordinal = match build {
                                BuildRows::Borrowed(Some(rows)) => Some(rows[i]),
                                BuildRows::Nullable(present) => present.rows()[i].get(),
                                BuildRows::Borrowed(None) => panic!("expected build rows"),
                            };
                            borrowed.push((Some(parent as u64), ordinal.map(|r| r as u64)));
                        }
                        Ok(())
                    })?;
                    shared.finish(context, 9, &mut |array| {
                        borrowed.extend(pairs(&array));
                        Ok(())
                    })?;
                    assert_eq!(borrowed, actual);
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn ordered_ranges_index_empty_words_and_boundary_bits_in_both_orders() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (base, direction) in [(i64::MIN, 1_i64), (i64::MAX, -1)] {
                let at = |i| Some(base + i * direction);
                let keys: Vec<_> = (0..64).chain(128..193).chain(320..385).map(at).collect();
                let probes: Vec<_> = (0..=385).map(at).chain([None]).collect();
                let binding = signed_spec(Kind::Inner);
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                for (part, batch) in keys.chunks(37).enumerate() {
                    join.build(signed_input(batch, 37 * part, part % 3), context, 32)?;
                }
                let shared = join.into_shared(&probe_schema(), context)?;
                assert!(shared.at_most_one_position());
                assert_eq!(
                    shared.join_work()?.runtime_filter.ordered_range_bytes,
                    (7 + 1) * 8
                );
                let mut actual = Vec::new();
                shared.consume_shared(signed_input(&probes, 0, 0), context, 17, &mut |a| {
                    actual.extend(pairs(&a));
                    Ok(())
                })?;
                assert_eq!(actual, reference(&probes, &keys, Kind::Inner));
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_ranges_keep_sparse_extremes_and_recheck_a_changed_probe() {
    let mut keys: Vec<_> = (0..142).map(|i| Some(i * 2)).collect();
    keys.insert(0, Some(i64::MIN));
    keys.extend([Some(i64::MAX), Some(i64::MAX)]);
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Inner);
            for unique in [true, false] {
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                let len = keys.len() - usize::from(unique);
                join.build(signed_input(&keys[..len], 0, 0), context, 16)?;
                let shared = join.into_shared(&probe_schema(), context)?;
                assert_eq!(shared.at_most_one_position(), unique);
                assert!(shared.supplies_positions());
                assert!(shared.index.runs().is_some());
                let mut actual = Vec::new();
                shared.consume_shared(
                    input(
                        &[
                            Some(0),
                            Some(13),
                            Some(282),
                            Some(i64::MAX as u64),
                            None,
                            Some(u64::MAX),
                        ],
                        &[0, 1, 2, 3, 4, 5],
                    ),
                    context,
                    1,
                    &mut |batch| {
                        actual.extend(pairs(&batch));
                        Ok(())
                    },
                )?;
                let expected = [
                    (Some(0), Some(1)),
                    (Some(2), Some(142)),
                    (Some(3), Some(143)),
                    (Some(3), Some(144)),
                ];
                assert_eq!(actual, &expected[..4 - usize::from(unique)]);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_range_filters_keep_one_credited_owner_after_cancellation() {
    for (step, bytes) in [(55, 512 * 16), (3, 512 * 8 + (24 + 5) * 8)] {
        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let cancel = CancellationToken::default();
        let result = session.with_native_execution_context(&cancel, |context| {
            let before_join = memory.snapshot().reserved_bytes;
            let binding = signed_spec(Kind::Inner);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            let keys: Vec<_> = (0..512).flat_map(|i| [Some(i * step); 4]).collect();
            join.build(signed_input(&keys, 0, 0), context, 128)?;
            let shared = join.into_shared(&probe_schema(), context)?;
            let initial = memory.snapshot().reserved_bytes;
            let filters = shared.probe_runtime_filters(context)?;
            assert_eq!(initial, memory.snapshot().reserved_bytes);
            let retained = shared.join_work()?.runtime_filter.ordered_range_bytes;
            assert_eq!(retained, bytes);
            drop(shared);
            assert_eq!(memory.snapshot().reserved_bytes, before_join + retained);
            cancel.cancel();
            let applied =
                apply_membership_mask(&signed_input(&[Some(0)], 0, 0), &filters, None, context);
            drop(filters);
            assert_eq!(memory.snapshot().reserved_bytes, before_join);
            applied.map(|_| ())
        });
        assert!(
            result
                .unwrap_err()
                .to_string()
                .to_lowercase()
                .contains("cancel")
        );
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
        assert_eq!(memory.snapshot().denied_reservations, 0);
    }
}

#[test]
fn ordered_ranges_decline_late_reversals_and_nulls() {
    let keys: Vec<_> = (0..257).flat_map(|i| [Some(i * 3); 2]).collect();
    let probes = [keys[7], keys[255], None, keys[510]];
    for late in [None, Some(-17), Some(1), Some(12)] {
        let mut changed = keys.clone();
        changed.push(late);
        check_sequence_build(Kind::Full, &changed, &probes, 257, false);
    }
}

#[test]
fn ordered_ranges_fit_the_grant_for_the_only_join_index() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let base = memory.snapshot().reserved_bytes;
            let binding = signed_spec(Kind::Inner);
            // A duplicate build needs offsets. A unique build uses its rank.
            // 257 keys with stride three cover 769 positions in 13 words.
            let offset = size_of::<usize>() as u64;
            // Count each membership word, its block-local counts and
            // the absolute base for each block except the first.
            for (step, key_bytes) in [
                (3_i64, (13 + 3) * 8),
                (19, (77 + 19) * 8),
                (-25, (101 + 25) * 8),
                (31, (125 + 31) * 8),
                (-55, 257 * 8),
            ] {
                for copies in [2, 1] {
                    let keys: Vec<_> = (0..257)
                        .flat_map(|i| std::iter::repeat_n(Some(i * step), copies))
                        .collect();
                    let probes = [
                        keys[7],
                        keys[255],
                        None,
                        Some(1),
                        keys[0],
                        keys[keys.len() - 1],
                    ];
                    let starts = if copies == 1 { 0 } else { 257 * offset };
                    let required = key_bytes + starts;
                    let preferred = if step.abs() <= 25 {
                        required
                    } else {
                        257 * 8 + starts
                    };
                    let mut grants = vec![19 << 10, required, required - 1, 32 << 10, 40 << 10];
                    if required < preferred {
                        grants.extend([preferred, preferred - 1, required + 1]);
                    }
                    for free in grants {
                        assert_eq!(memory.snapshot().reserved_bytes, base);
                        let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                        join.build(signed_input(&keys, 0, 0), context, 20)?;
                        let before = memory.snapshot();
                        let pressure =
                            memory.reserve(before.limit_bytes - before.reserved_bytes - free)?;
                        let result = join.finish_build(Some(&probe_schema()), context);
                        drop(pressure);
                        let after = memory.snapshot();
                        if free < required {
                            assert!(matches!(
                                result,
                                Err(shardloom_core::ShardLoomError::MemoryReservationDenied(_))
                            ));
                            assert!(join.index.runs().is_none());
                            assert_eq!(after.reserved_bytes, before.reserved_bytes);
                            assert_eq!(after.denied_reservations, before.denied_reservations + 1);
                            continue;
                        }
                        result?;
                        assert!(join.index.runs().is_some());
                        let expected = if free >= preferred {
                            preferred
                        } else {
                            required
                        };
                        assert_eq!(after.reserved_bytes, before.reserved_bytes + expected);
                        assert_eq!(after.denied_reservations, before.denied_reservations);
                        let mut actual = Vec::new();
                        join.consume(signed_input(&probes, 0, 0), context, 5, &mut |a| {
                            actual.extend(pairs(&a));
                            Ok(())
                        })?;
                        assert_eq!(actual, reference(&probes, &keys, Kind::Inner));
                    }
                }
            }
            assert_eq!(memory.snapshot().reserved_bytes, base);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 10);
}

#[test]
fn ordered_ranges_use_only_the_key_bytes_for_a_complete_witness_set() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (step, required) in [
                (3, (13 + 3) * 8),
                (-19, (77 + 19) * 8),
                (25, (101 + 25) * 8),
                (-31, (125 + 31) * 8),
                (-55, 257 * 8),
            ] {
                let mut index = RowIndex::for_set(context.memory())?;
                let mut witnesses = witnesses::Witnesses::new(context.memory())?;
                for ordinal in 0..257 {
                    for _ in 0..2 {
                        witnesses.observe(
                            &mut index,
                            ordinal * step,
                            1u64,
                            |v, x| *v += x,
                            context,
                        )?;
                    }
                }
                let before = memory.snapshot();
                let pressure =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - required)?;
                let keys = witnesses.finish(&mut index, None, context)?;
                index.seal_join(keys, context.cancellation())?;
                drop(pressure);
                assert_eq!(
                    memory.snapshot().reserved_bytes,
                    before.reserved_bytes + required
                );
                let runs = index.runs().unwrap();
                assert_eq!(runs.entry(1), None);
                for i in 0..257 {
                    let entry = runs.entry(i * step).unwrap();
                    assert_eq!(entry, usize::try_from(i).unwrap());
                    assert_eq!(*witnesses.value(entry), 2);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 0);
}
