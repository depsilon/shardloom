//! Compare the worker proof with exact row pairs and the single-builder
//! directory. Include the first and last keys of successive ranges.

use super::*;

fn assemble<'a>(
    right: &[Option<i64>],
    boundaries: &[usize],
    binding: &'a Spec,
    context: &NativeExecutionContext<'_>,
) -> Result<(Join<'a>, PositionParts)> {
    let mut join = Join::bound(binding, &probe_schema(), context.memory())?;
    let mut parts = PositionParts::new(boundaries.len(), context)?;
    let mut start = 0;
    for &end in boundaries {
        let ready = range(&right[start..end], start, binding, context)?.complete(context)?;
        join.merge_build_range(ready, &mut parts, context)?;
        start = end;
    }
    assert_eq!(start, right.len());
    Ok((join, parts))
}

#[test]
fn ordered_marks_share_duplicates_across_empty_and_single_key_ranges() {
    for (first, gap) in [(i64::MIN, 3_i64), (i64::MAX, -3)] {
        let key = |i| Some(first + gap * i);
        // Two 32-row edges become one hot group. The next group spans a
        // whole worker. Two other hot groups lie strictly inside a worker.
        let right = (0..397_i64)
            .flat_map(|i| {
                std::iter::repeat_n(
                    key(i),
                    match i {
                        11 | 100 => 64,
                        228 => 341,
                        345 => 79,
                        _ => 3,
                    },
                )
            })
            .collect::<Vec<_>>();
        let seam = 100 * 3 + 61 + 32;
        let long = 228 * 3 + 2 * 61;
        let boundaries = [seam, seam, long + 33, long + 199, right.len()];
        let left = [
            key(228),
            key(0),
            Some(first + gap.signum()),
            None,
            key(100),
            key(396),
            key(11),
        ];
        for kind in [Kind::Inner, Kind::Left, Kind::Right, Kind::Full] {
            let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(kind);
                    let (mut join, parts) = assemble(&right, &boundaries, &binding, context)?;
                    join.finish_build_ranges(parts, context)?;
                    let shared = join.into_shared(&probe_schema(), context)?;
                    let work = shared.join_work()?;
                    let expected = (19 + 5) * 8 + 397 * 4;
                    assert_eq!(work.runtime_filter.ordered_range_bytes, expected);
                    assert_eq!((work.skew.hot_groups, work.skew.hot_rows), (4, 548));
                    assert_eq!(
                        (work.skew.admitted_groups, work.skew.admitted_rows),
                        (4, 548)
                    );
                    let mut actual = Vec::new();
                    let rows = signed_input(&left, 0, 1);
                    if matches!(kind, Kind::Inner | Kind::Right) {
                        let filters = shared.probe_runtime_filters(context)?;
                        let mask =
                            apply_membership_mask(&rows, &filters, None, context)?.into_mask();
                        assert_eq!(
                            (0..left.len()).map(|i| mask.value(i)).collect::<Vec<_>>(),
                            [true, true, false, false, true, true, true]
                        );
                    }
                    shared.consume_shared(rows, context, 17, &mut |a| {
                        actual.extend(pairs(&a));
                        Ok(())
                    })?;
                    shared.finish(context, 13, &mut |a| {
                        actual.extend(pairs(&a));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&left, &right, kind));
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn ordered_marks_preserve_every_key_at_all_word_alignments() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Left);
            for step in [-1, 1] {
                // The first 200 distinct keys are consecutive, then leave gaps.
                for skew in 0..64 {
                    let split = 2 * (128 + skew) + skew % 2;
                    let mut right = Vec::new();
                    for i in 0..320_i64 {
                        let offset = if i < 200 { i } else { 200 + (i - 200) * 11 };
                        right.extend([Some(step * offset - 12); 2]);
                    }
                    let (mut join, parts) =
                        assemble(&right, &[split, right.len()], &binding, context)?;
                    join.finish_build_ranges(parts, context)?;
                    assert!(join.build_finished);
                    let shared = join.into_shared(&probe_schema(), context)?;
                    let runs = shared.index.runs().unwrap();
                    assert_eq!(runs.len(), 320);
                    for (i, &value) in right.iter().step_by(2).enumerate() {
                        let key = value.unwrap();
                        assert_eq!(runs.entry(key), Some(i));
                        assert_eq!(runs.range(i), Some(2 * i..2 * i + 2));
                        if i >= 200 {
                            assert_eq!(runs.entry(key + step), None);
                        }
                    }
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_marks_decline_sparse_missing_or_pressured_pages_without_losing_the_proof() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Inner);
            let right = (0..512).map(|i| Some(i / 2)).collect::<Vec<_>>();
            for (split, gap, pressure) in
                [(96, 0, false), (256, i64::MAX - 255, false), (256, 0, true)]
            {
                let mut data = right.clone();
                for key in &mut data[split..] {
                    *key = key.map(|v| v + gap);
                }
                let (mut join, parts) = assemble(&data, &[split, data.len()], &binding, context)?;
                let before = memory.snapshot();
                let held = if pressure {
                    Some(memory.reserve(before.limit_bytes - before.reserved_bytes)?)
                } else {
                    None
                };
                join.finish_build_ranges(parts, context)?;
                assert!(!join.build_finished);
                assert_eq!(join.index.unique_rows(), 0);
                drop(held);
                let shared = join.into_shared(&probe_schema(), context)?;
                let runs = shared.index.runs().unwrap();
                for (row, key) in data.iter().copied().enumerate() {
                    let entry = runs.entry(key.unwrap()).unwrap();
                    assert_eq!(entry, row / 2);
                    assert!(runs.range(entry).unwrap().contains(&row));
                }
            }
            assert_eq!(memory.snapshot().denied_reservations, 0);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_marks_check_interior_and_cancel_before_publication() {
    for invalid in [None, Some(i64::MAX), Some(i64::MIN)] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let binding = signed_spec(Kind::Left);
                let mut data = (0..512).map(|i| Some(i / 2)).collect::<Vec<_>>();
                data[300] = invalid;
                let (mut join, parts) = assemble(&data, &[256, 512], &binding, context)?;
                join.finish_build_ranges(parts, context)?;
                let shared = join.into_shared(&probe_schema(), context)?;
                assert_eq!(shared.join_work()?.runtime_filter.ordered_range_builds, 0);
                let left = [invalid, Some(150), Some(151), None];
                let mut actual = Vec::new();
                shared.consume_shared(signed_input(&left, 0, 0), context, 2, &mut |a| {
                    actual.extend(pairs(&a));
                    Ok(())
                })?;
                assert_eq!(actual, reference(&left, &data, Kind::Left));
                Ok(())
            })
            .unwrap();
        assert_eq!(session.memory().snapshot().reserved_bytes, 0);
    }
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |context| {
        let binding = signed_spec(Kind::Inner);
        let right = (0..512).map(|i| Some(i / 2)).collect::<Vec<_>>();
        let (mut join, parts) = assemble(&right, &[256, 512], &binding, context)?;
        token.cancel();
        let result = join.finish_build_ranges(parts, context);
        #[cfg(feature = "native-plan-observation")]
        context.observe_physical(|work| {
            assert_eq!(work.counts.sealed_builds, 0);
            assert_eq!(work.counts.retained_build_rows, 0);
        })?;
        assert_eq!(join.index.unique_rows(), 0);
        result
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
