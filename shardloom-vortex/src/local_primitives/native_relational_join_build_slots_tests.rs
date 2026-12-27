//! A compact unordered key domain is common to ordinary and existence joins.
use super::*;

fn shuffled(base: i64) -> Vec<Option<i64>> {
    (0..16384_i64)
        .map(|row| (row % 257 != 0).then(|| base + (row * 1543 % 2048) * 2))
        .collect()
}

#[test]
fn compact_unordered_build_preserves_pairs_and_limits_exact_hash_probes() {
    let right = shuffled(-2048);
    let left = [
        Some(-2048),
        None,
        Some(0),
        Some(2046),
        Some(13),
        Some(-2),
        Some(0),
    ];
    for kind in [
        Kind::Inner,
        Kind::Left,
        Kind::Right,
        Kind::Full,
        Kind::LeftSemi,
        Kind::LeftAnti,
    ] {
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let binding = signed_spec(kind);
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                #[cfg(debug_assertions)]
                let observation =
                    crate::local_primitives::native_relational_observation::Session::start();
                for (i, rows) in right.chunks(2048).enumerate() {
                    join.build(signed_input(rows, i * 2048, i % 3), context, 256)?;
                }
                #[cfg(debug_assertions)]
                let counts = observation.finish();
                assert!(join.index.has_build_slots());
                let mut observed = Vec::new();
                join.consume(signed_input(&left, 0, 0), context, 17, &mut |batch| {
                    observed.extend(pairs(&batch));
                    Ok(())
                })?;
                join.finish(context, 256, &mut |batch| {
                    observed.extend(pairs(&batch));
                    Ok(())
                })?;
                assert!(!join.index.has_build_slots());
                assert_eq!(observed, reference(&left, &right, kind), "{kind:?}");
                assert_eq!(join.join_work()?.runtime_filter.build_keys, 2048);
                #[cfg(debug_assertions)]
                assert!(
                    counts.row_index_lookups
                        == if matches!(kind, Kind::LeftSemi | Kind::LeftAnti) {
                            0
                        } else {
                            2048
                        },
                    "{kind:?} performed {} build lookups",
                    counts.row_index_lookups
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn merged_summaries_reuse_complete_slots_but_hash_disjoint_ranges() {
    let session = ResidentVortexSession::new(32 << 20, 4).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for start in [i64::MIN, -2055, i64::MAX - 4094] {
                for disjoint in [false, true] {
                    let mut rows = shuffled(start);
                    if disjoint {
                        rows.extend(shuffled(20_000));
                    }
                    let binding = signed_spec(Kind::Left);
                    let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                    assert!(join.bind_counts(CountTarget::Build, context)?.is_none());
                    let build = join.witness_build().unwrap();
                    #[cfg(debug_assertions)]
                    let observation =
                        crate::local_primitives::native_relational_observation::Session::start();
                    for (i, page) in rows.chunks(4096).enumerate() {
                        let mut range = build.begin(context.memory())?;
                        build.consume(&mut range, signed_input(page, i * 4096, 0), context)?;
                        join.merge_witnesses(range, context)?;
                    }
                    join.finish_build(Some(&probe_schema()), context)?;
                    #[cfg(debug_assertions)]
                    assert_eq!(observation.finish().row_index_lookups > 0, disjoint);
                    let report = join.join_work()?.runtime_filter;
                    assert_eq!(report.ordered_range_builds, 0);
                    assert_eq!(join.index.unique_rows(), if disjoint { 4096 } else { 2048 });
                    assert_eq!(
                        join.index.runs().map(|runs| runs.bounds()),
                        (!disjoint).then_some((start, start + 4094))
                    );
                    let keys = &join.counts().unwrap().keys;
                    for key in [start, start + 1, start + 4094, 20_000, 20_001, 24_094] {
                        let expected = rows.iter().filter(|row| **row == Some(key)).count();
                        let actual = keys
                            .lookup(&join.index, key, context)?
                            .map_or(0, |i| *keys.value(i));
                        assert_eq!(actual, expected as u64);
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn summary_page_width_is_independent_of_the_completed_directory_density() {
    // The first page spans far more keys than it contains. Subsequent
    // pages fill the interval. Ordinary joins still need their link index.
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let rows = (0..65_536)
                .map(|i| Some(((i * 1531 + 17) % 32_768) * 3 - 8))
                .collect::<Vec<_>>();
            let binding = signed_spec(Kind::LeftSemi);
            for chunks in [1, 64] {
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                for (i, page) in rows.chunks(1024).take(chunks).enumerate() {
                    join.build(signed_input(page, i * 1024, 0), context, 128)?;
                    assert!(join.index.has_build_slots());
                }
                let before = memory.snapshot().reserved_bytes;
                let shared = join.into_shared(&probe_schema(), context)?;
                assert!(memory.snapshot().reserved_bytes < before);
                assert_eq!(shared.index.runs().is_some(), chunks == 64);
                assert_eq!(shared.index.unique_rows(), (chunks * 1024).min(32_768));
                let left = [Some(-8), Some(-7), None, rows[0], rows[1024], Some(100_000)];
                let mut actual = Vec::new();
                shared.consume_shared(signed_input(&left, 0, 0), context, 8, &mut |batch| {
                    actual.extend(pairs(&batch));
                    Ok(())
                })?;
                assert_eq!(
                    actual,
                    reference(&left, &rows[..chunks * 1024], Kind::LeftSemi)
                );
            }
            let page = Batch::new(
                signed_input(&rows[..1024], 0, 0),
                &binding.right_keys,
                context,
            )?;
            let mut ordinary = RowIndex::new(context.memory())?;
            ordinary.admit_build_slots(page.key(0)?, context.cancellation())?;
            assert!(!ordinary.has_build_slots());
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 0);
}

#[test]
fn later_outliers_and_bucket_growth_never_invalidate_previously_seen_keys() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for base in [i64::MIN, -1000, i64::MAX - 4094] {
                let mut right = shuffled(base);
                right.truncate(2048);
                let later = (100_000..106_000).map(Some).collect::<Vec<_>>();
                let mixed = [
                    Some(base),
                    None,
                    Some(i64::MAX),
                    Some(i64::MIN),
                    Some(103_000),
                    right[1],
                    right[1],
                ];
                let left = [
                    Some(base),
                    right[1],
                    None,
                    Some(i64::MAX),
                    Some(i64::MIN),
                    Some(103_000),
                    Some(-7000),
                ];
                for kind in [Kind::Full, Kind::LeftSemi, Kind::LeftAnti] {
                    let binding = signed_spec(kind);
                    let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                    let mut all = Vec::new();
                    for (encoding, keys) in
                        [right.as_slice(), &later, &mixed].into_iter().enumerate()
                    {
                        join.build(signed_input(keys, all.len(), encoding), context, 256)?;
                        all.extend_from_slice(keys);
                    }
                    let position = join
                        .index
                        .build_entry(right[1].unwrap())
                        .expect("a published entry");
                    assert_eq!(position, 0);
                    assert_eq!(join.index.build_entry(103_000), None);
                    let mut actual = Vec::new();
                    join.consume(signed_input(&left, 0, 1), context, 7, &mut |array| {
                        actual.extend(pairs(&array));
                        Ok(())
                    })?;
                    join.finish(context, 256, &mut |array| {
                        actual.extend(pairs(&array));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&left, &all, kind));
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn changed_build_width_uses_exact_keys_and_keeps_the_order_of_a_hot_list() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Inner);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            let mut right = (0..2048).map(|n| Some(n * 5 % 16)).collect::<Vec<_>>();
            join.build(signed_input(&right, 0, 0), context, 32)?;
            join.build(
                input(&[Some(3), Some(17), None], &[2048, 2049, 2050]),
                context,
                32,
            )?;
            right.extend([Some(3), Some(17), None]);
            let last = [Some(3), Some(17), Some(0)];
            join.build(signed_input(&last, right.len(), 1), context, 32)?;
            right.extend(last);
            let left = [Some(3), Some(17), None, Some(8)];
            let shared = join.into_shared(&probe_schema(), context)?;
            let mut output = Vec::new();
            shared.consume_shared(signed_input(&left, 0, 2), context, 11, &mut |array| {
                output.extend(pairs(&array));
                Ok(())
            })?;
            assert_eq!(output, reference(&left, &right, Kind::Inner));
            assert_eq!(shared.join_work()?.skew.hot_groups, 16);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn slots_are_optional_bounded_and_require_observed_disorder() {
    let mut sparse = shuffled(0);
    sparse[8] = Some(i64::MIN);
    sparse[9] = Some(i64::MAX);
    let ordered = (0..2048).map(Some).collect::<Vec<_>>();
    for (limit, keys, admitted) in [
        (32 << 20, &ordered[..], false),
        (32 << 20, &sparse[..2048], false),
        (32 << 20, &sparse[1024..2047], false),
        (128 << 10, &sparse[1024..3072], false),
        (32 << 20, &sparse[1024..3072], true),
    ] {
        let session = ResidentVortexSession::new(limit, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let binding = signed_spec(Kind::Inner);
                let batch = Batch::new(signed_input(keys, 0, 0), &binding.right_keys, context)?;
                let mut index = RowIndex::new(context.memory())?;
                let before = memory.snapshot();
                index.admit_build_slots(batch.key(0)?, context.cancellation())?;
                assert_eq!(index.has_build_slots(), admitted);
                if admitted {
                    let key = keys[1].unwrap();
                    let bytes = memory.snapshot().reserved_bytes - before.reserved_bytes;
                    assert!((4095 * 4..=4352 * 4).contains(&bytes));
                    assert_eq!(index.build_entry(key), None);
                    index.remember_build_entry(key, u32::MAX as usize);
                    assert_eq!(index.build_entry(key), None);
                    let cancel = CancellationToken::default();
                    cancel.cancel();
                    let mut cancelled = RowIndex::new(context.memory())?;
                    assert!(cancelled.admit_build_slots(batch.key(0)?, &cancel).is_err());
                    assert!(!cancelled.has_build_slots());
                }
                drop(index);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().denied_reservations, 0);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
