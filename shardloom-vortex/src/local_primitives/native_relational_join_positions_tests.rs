//! The workers retain coordinates, including duplicate order across pages.
//! An incomplete or excessively sparse proof cannot publish partial keys.
use super::*;
use crate::local_primitives::native_relational_index::PositionParts;

#[path = "native_relational_join_ordered_tests.rs"]
mod ordered_tests;

fn mixed(base: i64) -> Vec<Option<i64>> {
    (0..1024)
        .map(|i| {
            if i % 139 == 0 {
                return None;
            }
            let value = if i < 45 { 0 } else { i * 97 % 257 };
            Some(base + value * 2)
        })
        .collect()
}

fn range(
    rows: &[Option<i64>],
    offset: usize,
    binding: &Spec,
    context: &NativeExecutionContext<'_>,
) -> Result<BuildRange> {
    let mut part = BuildRange::new(context)?;
    for (i, page) in rows.chunks(141).enumerate() {
        part.push(
            signed_input(page, offset + i * 141, i % 3),
            &binding.right_keys,
            context,
        )?;
    }
    Ok(part)
}

#[test]
fn sealed_mapping_declines_pressure_and_distinguishes_absence_from_unresolved() {
    use crate::local_primitives::native_relational_join::DimensionMap;
    use crate::local_primitives::native_relational_matches::Source;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |context| {
        let binding = signed_spec(Kind::Inner);
        let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
        let mut keys = (-77..81).rev().map(Some).collect::<Vec<_>>();
        keys.insert(3, None);
        join.build(signed_input(&keys, 0, 0), context, keys.len())?;
        let shared = join.into_shared(&probe_schema(), context)?;
        for last in [None, Some(99_i64), Some(-77)] {
            let first = signed_input(&[Some(-77), Some(80), Some(77)], 0, 0);
            let second = signed_input(&[Some(80), last], 3, 0);
            let arrays = [first, second];
            let source =
                Source::try_new(&probe_schema(), &arrays.iter(), context, |_| false)?.unwrap();
            let (values, count) = source.validated_domain(0).unwrap();
            assert_eq!(count, 5);
            assert!(source.validated(0, count - 1).is_none());
            let before = memory.snapshot();
            let read = || shared.map_dimension_keys(values, count, context);
            let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes - 30)?;
            assert!(read()?.is_none());
            drop(pressure);
            match (last, read()?.unwrap()) {
                (Some(-77), DimensionMap::Complete(rows)) => {
                    assert_eq!(rows.values, [158, 0, 4, 0, 158]);
                }
                (None | Some(99), DimensionMap::Selective(rows)) => {
                    assert_eq!(rows.values, [158, 0, 4, 0, DimensionMap::ABSENT]);
                }
                _ => panic!("a sealed domain must resolve every coordinate"),
            }
            assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            if last == Some(-77) {
                token.cancel();
                return read().map(|_| ());
            }
        }
        unreachable!()
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn mixed_position_pages_preserve_order_nulls_membership_and_tail() {
    for base in [i64::MIN, -256, i64::MAX - 512] {
        let mut right = mixed(base);
        right.extend(mixed(base).into_iter().rev());
        let probes = [
            Some(base + 512),
            Some(base),
            None,
            Some(base + 1),
            Some(base),
            Some(base + 190),
        ];
        for kind in [Kind::Inner, Kind::Left, Kind::Right, Kind::Full] {
            let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(kind);
                    let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                    let mut parts = PositionParts::new(3, context)?;
                    for (start, end) in [(0, 1024), (1024, 1024), (1024, 2048)] {
                        let ready = range(&right[start..end], start, &binding, context)?
                            .complete(context)?;
                        join.merge_build_range(ready, &mut parts, context)?;
                    }
                    join.finish_build_ranges(parts, context)?;
                    let shared = join.into_shared(&probe_schema(), context)?;
                    assert!(shared.index.runs().is_some());
                    assert_eq!(shared.index.unique_rows(), 257);
                    let work = shared.join_work()?;
                    assert_eq!(work.runtime_filter.ordered_range_builds, 0);
                    assert_eq!(work.runtime_filter.retained_bytes, 0);
                    let mut seen = vec![false; right.len()];
                    for (entry, first) in shared.index.representative_rows() {
                        let mut rows = shared.index.rows(entry)?.peekable();
                        assert_eq!(rows.peek(), Some(&first));
                        let mut last = None;
                        for row in rows {
                            assert!(right[row].is_some() && right[first] == right[row]);
                            assert!(!seen[row] && last.is_none_or(|n| n < row));
                            last = Some(row);
                            seen[row] = true;
                        }
                    }
                    assert!(seen.iter().zip(&right).all(|(s, key)| *s == key.is_some()));
                    let rows = signed_input(&probes, 0, 0);
                    let filters = shared.probe_runtime_filters(context)?;
                    if matches!(kind, Kind::Inner | Kind::Right) {
                        assert_eq!(filters.len(), 1);
                        let mask =
                            apply_membership_mask(&rows, &filters, None, context)?.into_mask();
                        assert_eq!(
                            (0..probes.len()).map(|i| mask.value(i)).collect::<Vec<_>>(),
                            [true, true, false, false, true, true]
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
                    assert_eq!(actual, reference(&probes, &right, kind));
                    let work = shared.join_work()?;
                    assert_eq!(work.skew.admitted_groups, 1);
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn unique_positions_with_gaps_use_physical_row_numbers() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut right = (0..1024)
                .map(|i| Some((i * 259 % 1024) * 6))
                .collect::<Vec<_>>();
            right[123] = None;
            let binding = signed_spec(Kind::Left);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            let mut parts = PositionParts::new(2, context)?;
            for (i, chunk) in right.chunks(512).enumerate() {
                let ready = range(chunk, i * 512, &binding, context)?.complete(context)?;
                join.merge_build_range(ready, &mut parts, context)?;
            }
            join.finish_build_ranges(parts, context)?;
            let shared = join.into_shared(&probe_schema(), context)?;
            assert!(shared.index.runs().is_some());
            assert!(shared.at_most_one_position());
            assert_eq!(shared.index.unique_rows(), 1023);
            let left = [
                right[773],
                Some(1),
                right[345],
                None,
                Some((123 * 259 % 1024) * 6),
                right[0],
            ];
            let probe = Batch::new(signed_input(&left, 0, 1), &binding.left_keys, context)?;
            let mut actual = Vec::new();
            shared.match_positions(&probe, None, context, 2, &mut |parents, build| {
                for (i, &parent) in parents.iter().enumerate() {
                    let pos = match build {
                        BuildRows::Borrowed(Some(rows)) => Some(rows[i]),
                        BuildRows::Nullable(rows) => rows.rows()[i].get(),
                        BuildRows::Borrowed(None) => panic!("build rows are required"),
                    };
                    actual.push((Some(parent as u64), pos.map(|v| v as u64)));
                }
                Ok(())
            })?;
            assert_eq!(actual, reference(&left, &right, Kind::Left));
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn missing_or_disjoint_position_pages_use_every_original_row() {
    for late in [None, Some(i64::MAX - 512)] {
        let mut right = mixed(i64::MIN);
        right.extend(mixed(late.unwrap_or(i64::MIN)));
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let binding = signed_spec(Kind::Full);
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                let mut parts = PositionParts::new(2, context)?;
                for (i, rows) in right.chunks(1024).enumerate() {
                    let part = range(rows, i * 1024, &binding, context)?;
                    let before = memory.snapshot();
                    let lease = if i == 1 && late.is_none() {
                        Some(memory.reserve(before.limit_bytes - before.reserved_bytes)?)
                    } else {
                        None
                    };
                    let ready = part.complete(context)?;
                    drop(lease);
                    if i == 1 && late.is_none() {
                        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                    } else {
                        assert!(memory.snapshot().reserved_bytes > before.reserved_bytes);
                    }
                    join.merge_build_range(ready, &mut parts, context)?;
                }
                join.finish_build_ranges(parts, context)?;
                let shared = join.into_shared(&probe_schema(), context)?;
                assert!(shared.index.runs().is_none());
                let probes = [Some(i64::MIN), Some(i64::MAX), None];
                let mut actual = Vec::new();
                shared.consume_shared(signed_input(&probes, 0, 1), context, 59, &mut |a| {
                    actual.extend(pairs(&a));
                    Ok(())
                })?;
                shared.finish(context, 59, &mut |a| {
                    actual.extend(pairs(&a));
                    Ok(())
                })?;
                assert_eq!(actual, reference(&probes, &right, Kind::Full));
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn position_pages_use_one_optional_grant_while_worker_pages_are_live() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Inner);
            let base = memory.snapshot().reserved_bytes;
            let right = mixed(-789);
            let live = right.iter().flatten().count();
            let first = *right.iter().flatten().min().unwrap();
            let last = *right.iter().flatten().max().unwrap();
            let width = first.abs_diff(last) + 1;
            let bits = width.div_ceil(64);
            let expected = (bits + 2 * bits.div_ceil(8) - 1) * 8 + (width + live as u64) * 4;
            for admit in [false, true] {
                assert_eq!(memory.snapshot().reserved_bytes, base);
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                let mut parts = PositionParts::new(1, context)?;
                let ready = range(&right, 0, &binding, context)?.complete(context)?;
                join.merge_build_range(ready, &mut parts, context)?;
                let before = memory.snapshot();
                let remaining = expected * 16 - u64::from(!admit);
                let pressure =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - remaining)?;
                let keys = parts.complete(right.len(), context)?;
                assert_eq!(keys.is_some(), admit);
                drop(pressure);
                let with = memory.snapshot().reserved_bytes;
                drop(keys);
                assert_eq!(
                    with - memory.snapshot().reserved_bytes,
                    if admit { expected } else { 0 }
                );
                assert_eq!(memory.snapshot().denied_reservations, 0);
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn cancellation_before_position_publication_releases_every_page() {
    for pending in [false, true] {
        let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
        let memory = session.memory().clone();
        let token = CancellationToken::default();
        let result = session.with_native_execution_context(&token, |context| {
            let binding = signed_spec(Kind::Inner);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            let mut parts = PositionParts::new(1, context)?;
            let part = range(&mixed(1), 0, &binding, context)?;
            if pending {
                token.cancel();
            }
            let ready = part.complete(context)?;
            join.merge_build_range(ready, &mut parts, context)?;
            token.cancel();
            let result = join.finish_build_ranges(parts, context);
            assert_eq!(join.index.unique_rows(), 0);
            result
        });
        assert!(matches!(
            result,
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}
