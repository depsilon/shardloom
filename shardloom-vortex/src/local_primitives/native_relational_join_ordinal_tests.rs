use super::*;
use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;

#[path = "native_relational_join_membership_order_tests.rs"]
mod membership_order_tests;

#[path = "native_relational_join_build_slots_tests.rs"]
mod build_slot_tests;

#[path = "native_relational_join_run_tests.rs"]
mod run_tests;

#[path = "native_relational_join_positions_tests.rs"]
mod position_tests;

fn probe_schema() -> [(String, DType); 2] {
    [
        (
            "key".to_owned(),
            DType::Primitive(PType::I64, Nullability::Nullable),
        ),
        (
            "id".to_owned(),
            DType::Primitive(PType::U32, Nullability::NonNullable),
        ),
    ]
}

#[test]
fn checked_integer_ordinals_share_the_build_with_source_and_join_without_another_grant() {
    for minimum in [i64::MIN, -64, i64::MAX - 127] {
        for reversed in [false, true] {
            let mut right = (0..128).map(|i| Some(minimum + i)).collect::<Vec<_>>();
            if reversed {
                right.reverse();
            }
            right.insert(7, None);
            // A repeated key may follow its first position in either direction.
            // The control below inserts it early in a descending build.
            right.insert(121, Some(minimum + 12));
            let outside = if minimum == i64::MIN {
                i64::MAX
            } else {
                i64::MIN
            };
            let left = [
                Some(minimum + 12),
                None,
                Some(outside),
                Some(minimum + 127),
                Some(minimum),
            ];
            let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
            let memory = session.memory().clone();
            session
                .with_native_execution_context(&CancellationToken::default(), |context| {
                    let binding = signed_spec(Kind::Inner);
                    let mut join = Join::new(&binding, context.memory())?;
                    for (i, rows) in right.chunks(17).enumerate() {
                        join.build(signed_input(rows, 17 * i, i % 3), context, 19)?;
                    }
                    let before = memory.snapshot().reserved_bytes;
                    let shared = join.into_shared(&probe_schema(), context)?;
                    let filters = shared.probe_runtime_filters(context)?;
                    assert_eq!(filters.len(), 1);
                    assert!(filters[0].key_predicate.is_some());
                    let reserved = memory.snapshot().reserved_bytes;
                    let input = signed_input(&left, 0, 1);
                    let mask = apply_membership_mask(&input, &filters, None, context)?.into_mask();
                    assert_eq!(
                        (0..left.len()).map(|i| mask.value(i)).collect::<Vec<_>>(),
                        [true, false, false, true, true]
                    );
                    let mut actual = Vec::new();
                    shared.consume_shared(input, context, 2, &mut |batch| {
                        actual.extend(pairs(&batch));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&left, &right, Kind::Inner));
                    let work = shared.join_work()?.runtime_filter;
                    assert_eq!(
                        (reserved - before, work.retained_bytes, work.probe_rows),
                        (0, 0, 0),
                        "minimum {minimum}, reversed {reversed}"
                    );
                    Ok(())
                })
                .unwrap();
            drop(session);
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn checked_integer_ordinals_reject_late_inversions_holes_and_other_probe_types() {
    let dense = (0..128).map(Some).collect::<Vec<Option<i64>>>();
    let mut swapped = dense.clone();
    swapped.swap(125, 126);
    let mut hole = dense.clone();
    hole[124] = Some(128);
    let mut gap = dense.clone();
    gap[127] = Some(129);
    let mut early_duplicate = dense.clone();
    early_duplicate.reverse();
    early_duplicate.insert(7, None);
    early_duplicate.insert(19, Some(12));
    let mut unsigned = probe_schema();
    unsigned[0].1 = DType::Primitive(PType::U64, Nullability::Nullable);
    for (keys, schema) in [
        (swapped, probe_schema()),
        (hole, probe_schema()),
        (gap, probe_schema()),
        (early_duplicate, probe_schema()),
        (dense, unsigned),
    ] {
        let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
        let memory = session.memory().clone();
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let binding = signed_spec(Kind::Inner);
                let mut join = Join::new(&binding, context.memory())?;
                join.build(signed_input(&keys, 0, 0), context, 17)?;
                let shared = join.into_shared(&schema, context)?;
                let filters = shared.probe_runtime_filters(context)?;
                assert_eq!(shared.join_work()?.runtime_filter.retained_bytes, 256);
                let probes = [
                    Some(124),
                    Some(125),
                    Some(126),
                    None,
                    Some(128),
                    Some(129),
                    Some(12),
                ];
                let batch = if schema == probe_schema() {
                    signed_input(&probes, 0, 2)
                } else {
                    input(
                        &probes.map(|key| key.map(|k| u64::try_from(k).unwrap())),
                        &[0, 1, 2, 3, 4, 5, 6],
                    )
                };
                let mask = apply_membership_mask(&batch, &filters, None, context)?.into_mask();
                for (row, key) in probes.iter().enumerate() {
                    if key.is_some() && keys.contains(key) {
                        assert!(mask.value(row));
                    }
                }
                let mut actual = Vec::new();
                shared.consume_shared(batch, context, 2, &mut |batch| {
                    actual.extend(pairs(&batch));
                    Ok(())
                })?;
                assert_eq!(actual, reference(&probes, &keys, Kind::Inner));
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn checked_integer_ordinals_survive_remap_and_pressure_but_decline_an_incompatible_batch() {
    use crate::local_primitives::native_relational_probe_filter::ProbeSelection;
    use std::sync::Arc;
    use vortex::mask::Mask;
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session.with_native_execution_context(&CancellationToken::default(), |context| {
        let binding = signed_spec(Kind::Inner);
        let mut join = Join::new(&binding, context.memory())?;
        join.build(signed_input(&(0..128).map(Some).collect::<Vec<_>>(), 0, 0), context, 32)?;
        let before = memory.snapshot();
        let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
        let shared = join.into_shared(&probe_schema(), context)?;
        let filters = shared.probe_runtime_filters(context)?;
        let remapped = filters[0].remap(|name| (name == "key").then(|| "alias".to_owned())).unwrap();
        assert!(Arc::ptr_eq(filters[0].membership.as_ref().unwrap(), remapped.membership.as_ref().unwrap()));
        assert_eq!(shared.join_work()?.runtime_filter.admitted, 1);
        assert_eq!(shared.join_work()?.runtime_filter.retained_bytes, 0);
        drop(pressure);
        drop(shared);
        let wrong = input(&[Some(512), None], &[0,1]);
        let pending = apply_membership_mask(&wrong, &filters, None, context)?;
        assert!(matches!(pending, ProbeSelection::Pending(mask) if mask.all_true()));
        drop(filters);
        let alias = StructArray::new(
            FieldNames::from(["alias"]),
            vec![PrimitiveArray::from_option_iter([Some(-1_i64),Some(0),None,Some(127),Some(128)]).into_array()],
            5,
            Validity::NonNullable,
        ).into_array();
        let prior = Mask::from_iter([true,false,true,true,true]);
        let applied = apply_membership_mask(&alias, &[remapped], Some(prior), context)?;
        assert!(matches!(applied, ProbeSelection::Complete(mask) if mask.true_count()==1 && mask.value(3)));
        Ok(())
    }).unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
    assert_eq!(memory.snapshot().denied_reservations, 0);
}

fn check_sequence_build(
    kind: Kind,
    keys: &[Option<i64>],
    probes: &[Option<i64>],
    width: usize,
    implicit: bool,
) {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(kind);
            #[cfg(debug_assertions)]
            let observation =
                crate::local_primitives::native_relational_observation::Session::start();
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            for (part, values) in keys.chunks(width).enumerate() {
                join.build(signed_input(values, part * width, part % 3), context, width)?;
            }
            let shared = join.into_shared(&probe_schema(), context)?;
            let mut actual = Vec::new();
            shared.consume_shared(signed_input(probes, 0, 1), context, 3, &mut |batch| {
                actual.extend(pairs(&batch));
                Ok(())
            })?;
            shared.finish(context, 47, &mut |batch| {
                actual.extend(pairs(&batch));
                Ok(())
            })?;
            assert_eq!(actual, reference(probes, keys, kind));
            let work = shared.join_work()?;
            if implicit {
                assert_eq!(work.runtime_filter.build_keys, keys.len() as u64);
                assert_eq!(work.runtime_filter.consecutive_builds, 1);
                assert_eq!(work.runtime_filter.retained_bytes, 0);
                assert_eq!(work.runtime_filter.admitted, 1);
                assert_eq!(work.skew.hot_groups, 0);
            }
            #[cfg(debug_assertions)]
            {
                let counts = observation.finish();
                assert_eq!(
                    counts.join_build_hash_rows,
                    if implicit { 0 } else { keys.len() as u64 }
                );
                if shared.at_most_one_position() {
                    assert_eq!(counts.join_match_iterators, 0);
                    assert_eq!(counts.join_group_length_checks, 0);
                } else if work.skew.admitted_groups > 0 {
                    assert!(counts.join_match_iterators > 0);
                    assert!(counts.join_group_length_checks > 0);
                    assert!(work.skew.rows_visited > 0);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn consecutive_entries_reuse_the_original_probe_positions_and_duplicate_lists() {
    use crate::local_primitives::native_relational_matches::{Frame, Input, Origin, Source};

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let values = [Some(4), None, Some(5), Some(-1), Some(6), Some(7), Some(3)];
    let positions = [4, 1, 2, 6, 2, 5, 0, 3, 4];
    let left = positions.map(|row| values[row]);
    let right = [Some(6), Some(6), None, Some(5), Some(4), Some(5), Some(4)];
    let observation = cost::Session::start();
    let node = cost::node("matched", 1, false, false);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Left);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            for (i, keys) in right.chunks(3).enumerate() {
                join.build(signed_input(keys, i * 3, 0), context, 2)?;
            }
            let parts = [
                signed_input(&values[..1], 0, 0),
                signed_input(&values[1..5], 1, 0),
                signed_input(&values[5..], 5, 0),
            ];
            let source =
                Source::try_new(&probe_schema()[..1], &parts.iter(), context, |_| false)?.unwrap();
            let keys = [Origin {
                source: 1,
                column: 0,
            }];
            let frame = Frame::extend(None, &positions, Some(&positions), context)?;
            let mut input = Input::new(
                &source,
                std::slice::from_ref(&source),
                &frame,
                &keys,
                context,
            )?;
            input.validate(&keys, &[], None, context)?;
            let probes = input.bind_keys()?;
            assert!(IntegerKey::bind(&probes)?.is_none());
            let _scope = node.scope(Phase::ProbeMatch);
            let shared = join.into_shared(&probe_schema(), context)?;
            assert!(shared.index.ordinals().is_some());
            // The ordinal identifies a chain, never a physical build row.
            assert!(shared.index.consecutive().is_none());
            let mut actual = Vec::new();
            shared.match_positions(&probes, None, context, 2, &mut |rows, build| {
                let BuildRows::Nullable(build) = build else {
                    panic!("expected optional matches")
                };
                for (&row, right) in rows.iter().zip(build.rows()) {
                    actual.push((Some(row as u64), right.get().map(|v| v as u64)));
                }
                Ok(())
            })?;
            assert_eq!(actual, reference(&left, &right, Kind::Left));
            Ok(())
        })
        .unwrap();
    let observed = observation.finish().integer_lookup_work[0];
    assert_eq!(observed.dense_pages, 0);
    assert_eq!(
        (
            observed.admitted,
            observed.directory_slots,
            observed.retained_bytes
        ),
        (1, 0, 0)
    );
    assert_eq!(
        (
            observed.probe_rows,
            observed.null_rows,
            observed.matched_rows
        ),
        (9, 1, 5)
    );
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dense_integer_probe_uses_physical_rows_only_for_complete_consecutive_builds() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let observation = cost::Session::start();
    let node = cost::node("dense", 1, false, false);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Left);
            let left = [
                Some(0),
                Some(-1),
                Some(1),
                Some(2),
                Some(4),
                Some(1),
                Some(i64::MAX),
            ];
            for right in [
                vec![Some(2), Some(1), Some(0)],
                vec![None, Some(2), Some(1), None, Some(0)],
                vec![Some(2), Some(1), Some(1), Some(0), Some(2)],
            ] {
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                join.build(signed_input(&right, 0, 0), context, 2)?;
                let _scope = node.scope(Phase::ProbeMatch);
                let shared = join.into_shared(&probe_schema(), context)?;
                assert_eq!(shared.index.consecutive().is_some(), right.len() == 3);
                let mut probes = left;
                for nullable in [false, true] {
                    if nullable {
                        probes[2] = None;
                    }
                    let batch =
                        Batch::new(signed_input(&probes, 0, 0), &binding.left_keys, context)?;
                    let mut actual = Vec::new();
                    let mut pages = 0;
                    assert!(shared.try_visit_exact(&batch, context, 3, |event| {
                        match event {
                            MatchEvent::End => pages += 1,
                            matches => matches.pairs(|row, build| {
                                actual.push((Some(row as u64), build.map(|r| r as u64)));
                                Ok(())
                            })?,
                        }
                        Ok(())
                    })?);
                    assert_eq!(pages, 3);
                    assert_eq!(actual, reference(&probes, &right, Kind::Left));
                }
            }
            Ok(())
        })
        .unwrap();
    let work = observation.finish().integer_lookup_work[0];
    assert_eq!(
        (work.probe_batches, work.dense_pages, work.null_rows),
        (6, 9, 3)
    );
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn dense_integer_probe_polls_within_a_page_and_releases_the_sealed_build() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let cancellation = CancellationToken::default();
    let mut pairs = 0;
    let result = session.with_native_execution_context(&cancellation, |context| {
        let binding = signed_spec(Kind::Inner);
        let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
        join.build(signed_input(&[Some(0), Some(1)], 0, 0), context, 2)?;
        let shared = join.into_shared(&probe_schema(), context)?;
        let keys = vec![Some(1); 2050];
        let batch = Batch::new(signed_input(&keys, 0, 0), &binding.left_keys, context)?;
        shared.try_visit_exact(&batch, context, 2050, |event| {
            let MatchEvent::Pair(row, Some(1)) = event else {
                panic!("unexpected probe event")
            };
            assert_eq!(row, pairs);
            pairs += 1;
            if row == 0 {
                cancellation.cancel();
            }
            Ok(())
        })?;
        Ok(())
    });
    assert!(result.is_err());
    assert_eq!(pairs, 1024);
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn unique_build_positions_preserve_null_gaps_and_unmatched_rows() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for step in [1_i64, 3] {
                // Both a contiguous key directory and a sparse one can index
                // fewer keys than physical rows. Keep the first NULL as well
                // as one on the far side of a chunk boundary.
                let mut keys = (0..160).rev().map(|i| Some(i * step)).collect::<Vec<_>>();
                keys.insert(0, None);
                keys.insert(83, None);
                let left = [keys[161], None, Some(-1), keys[1], keys[84], keys[1]];
                for kind in [Kind::Inner, Kind::Full] {
                    let binding = signed_spec(kind);
                    let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                    for (i, chunk) in keys.chunks(41).enumerate() {
                        join.build(signed_input(chunk, 41 * i, i % 3), context, 41)?;
                    }
                    #[cfg(debug_assertions)]
                    let work =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let shared = join.into_shared(&probe_schema(), context)?;
                    let probe = Batch::new(signed_input(&left, 0, 1), &binding.left_keys, context)?;
                    let mut actual = Vec::new();
                    shared.match_positions(&probe, None, context, 2, &mut |rows, build| {
                        for (i, &row) in rows.iter().enumerate() {
                            let ordinal = match build {
                                BuildRows::Borrowed(Some(rows)) => Some(rows[i]),
                                BuildRows::Nullable(present) => present.rows()[i].get(),
                                BuildRows::Borrowed(None) => panic!("expected build rows"),
                            };
                            actual.push((Some(row as u64), ordinal.map(|r| r as u64)));
                        }
                        Ok(())
                    })?;
                    shared.finish(context, 17, &mut |array| {
                        actual.extend(pairs(&array));
                        Ok(())
                    })?;
                    assert_eq!(actual, reference(&left, &keys, kind));
                    let observed = shared.join_work()?;
                    assert_eq!(observed.skew.considered, 1);
                    assert_eq!(observed.skew.hot_groups, 0);
                    #[cfg(debug_assertions)]
                    {
                        let counts = work.finish();
                        assert_eq!(counts.join_group_length_checks, 0);
                        assert_eq!(counts.join_match_iterators, 0);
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
fn consecutive_build_lends_only_its_validated_possible_positions_to_a_probe() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let restriction = super::super::output_tests::restriction(context)?;
            let binding = signed_spec(Kind::Inner);
            for (first, step) in [(i64::MIN, 1), (i64::MAX, -1)] {
                let keys: Vec<_> = (0..513).map(|i| Some(first + step * i)).collect();
                let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
                for (i, page) in keys.chunks(67).enumerate() {
                    join.build(signed_input(page, i * 67, i % 3), context, 67)?;
                }
                join.finish_build(Some(&probe_schema()), context)?;
                let right = signed_input(&keys, 0, 0);
                let expected = apply_membership_mask(
                    &right,
                    std::slice::from_ref(&restriction),
                    None,
                    context,
                )?
                .into_mask();
                assert!(expected.value(11) && expected.true_count() < 257);
                join.restrict_output(&restriction, context)?;
                let mut filters = join.probe_runtime_filters(context)?;
                let before = memory.snapshot().reserved_bytes;
                assert!(join.lend_restricted_interval(&mut filters));
                assert_eq!(memory.snapshot().reserved_bytes, before);
                let shared = join.into_shared(&probe_schema(), context)?;
                let probes = [keys[11], None, keys[0], keys[512], keys[11]];
                let input = signed_input(&probes, 0, 1);
                let mut pairs_seen = vec![];
                shared.consume_shared(input.clone(), context, 2, &mut |page| {
                    pairs_seen.extend(pairs(&page));
                    Ok(())
                })?;
                let possible = [Some(11), None, Some(0), Some(512), Some(11)];
                assert_eq!(
                    pairs_seen,
                    possible
                        .iter()
                        .enumerate()
                        .filter_map(|(i, &j)| {
                            let slot = j?;
                            expected
                                .value(slot)
                                .then_some((Some(i as u64), Some(slot as u64)))
                        })
                        .collect::<Vec<_>>()
                );
                drop(shared);
                // The filter still owns the borrowed, paid bits after the join drops.
                let selected = apply_membership_mask(&input, &filters, None, context)?.into_mask();
                for (i, j) in possible.into_iter().enumerate() {
                    assert_eq!(
                        selected.value(i),
                        j.is_some_and(|slot| expected.value(slot))
                    );
                }
            }
            // A duplicate list means entry ordinals and physical rows differ.
            let mut repeated = Join::bound(&binding, &probe_schema(), context.memory())?;
            let rows = (0..512).map(|i| Some(i / 2)).collect::<Vec<_>>();
            repeated.build(signed_input(&rows, 0, 0), context, 512)?;
            repeated.finish_build(Some(&probe_schema()), context)?;
            repeated.restrict_output(&restriction, context)?;
            let mut filters = repeated.probe_runtime_filters(context)?;
            assert!(!repeated.lend_restricted_interval(&mut filters));
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn consecutive_build_keeps_the_row_ordinal_in_both_directions() {
    for (first, step) in [(i64::MIN, 1), (i64::MAX, -1), (-41, 1), (900, -1)] {
        let keys = (0..517).map(|x| Some(first + x * step)).collect::<Vec<_>>();
        let probes = [
            keys[516],
            None,
            Some(first + 518 * step),
            keys[0],
            keys[257],
            keys[0],
        ];
        for kind in [Kind::Inner, Kind::Left, Kind::Right, Kind::Full] {
            check_sequence_build(kind, &keys, &probes, 17, true);
        }
    }
}

#[test]
fn small_ordinal_builds_reuse_only_complete_intervals() {
    for (first, step) in [(i64::MIN, 1), (i64::MAX, -1)] {
        for len in [1, 2, 7, 99, 127, 128, 129] {
            let mut keys = (0..len).map(|i| Some(first + i * step)).collect::<Vec<_>>();
            let probes = [
                Some(first + len * step),
                keys[0],
                None,
                *keys.last().unwrap(),
                keys[0],
            ];
            check_sequence_build(Kind::Full, &keys, &probes, 7, true);
            if len > 2 && len < 128 {
                let last = keys.len() - 1;
                keys[last] = Some(first + len * step);
                check_sequence_build(Kind::Full, &keys, &probes, 7, false);
            }
        }
    }
}

#[test]
fn consecutive_build_replays_each_earlier_row_once_after_a_late_exception() {
    let original = (-300..301).map(Some).collect::<Vec<_>>();
    for bad in [None, Some(-293), Some(9000), Some(i64::MIN), Some(i64::MAX)] {
        let mut keys = original.clone();
        keys[513] = bad;
        check_sequence_build(
            Kind::Full,
            &keys,
            &[Some(-293), None, Some(213), Some(300), bad],
            128,
            false,
        );
    }
    let mut keys = original;
    keys.swap(513, 514);
    check_sequence_build(Kind::Inner, &keys, &[Some(214), Some(213)], 513, false);
    check_sequence_build(Kind::Inner, &keys[..127], &[Some(-293), None], 9, true);
}

#[test]
fn consecutive_build_rechecks_the_bound_probe_at_seal_and_preserves_hot_duplicates() {
    let mut keys = (-64..64).map(Some).collect::<Vec<_>>();
    check_sequence_build(Kind::Inner, &keys, &[keys[127], None, keys[0]], 1, true);
    keys.extend(std::iter::repeat_n(keys[37], 79));
    check_sequence_build(
        Kind::Full,
        &keys,
        &[keys[37], keys[37], None, Some(-88)],
        128,
        false,
    );

    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let binding = signed_spec(Kind::Inner);
            let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
            join.build(signed_input(&[], 0, 0), context, 16)?;
            join.build(signed_input(&keys[..128], 0, 1), context, 16)?;
            join.build(signed_input(&[], 128, 0), context, 16)?;
            let mut changed = probe_schema();
            changed[0].1 = DType::Primitive(PType::U64, Nullability::Nullable);
            let shared = join.into_shared(&changed, context)?;
            assert_eq!(shared.join_work()?.runtime_filter.retained_bytes, 256);
            let mut actual = Vec::new();
            shared.consume_shared(
                input(&[Some(0), Some(63), Some(64), None], &[0, 1, 2, 3]),
                context,
                2,
                &mut |batch| {
                    actual.extend(pairs(&batch));
                    Ok(())
                },
            )?;
            assert_eq!(actual, [(Some(0), Some(64)), (Some(1), Some(127))]);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn consecutive_build_leaves_room_for_a_second_native_owner_and_releases_on_cancellation() {
    let session = ResidentVortexSession::new(16 << 20, 1).unwrap();
    let memory = session.memory().clone();
    let cancel = CancellationToken::default();
    let result = session.with_native_execution_context(&cancel, |context| {
        let binding = signed_spec(Kind::Inner);
        let mut join = Join::bound(&binding, &probe_schema(), context.memory())?;
        let keys = (0..4096_i64).map(Some).collect::<Vec<_>>();
        join.build(signed_input(&keys, 0, 0), context, 128)?;
        let before = memory.snapshot();
        let lease = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
        let shared = join.into_shared(&probe_schema(), context)?;
        assert_eq!(shared.join_work()?.runtime_filter.build_keys, 4096);
        drop(lease);
        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
        cancel.cancel();
        shared.consume_shared(signed_input(&[Some(0)], 0, 0), context, 1, &mut |_| {
            panic!("cancelled build emitted a row")
        })?;
        Ok(())
    });
    assert!(result.is_err());
    drop(session);
    assert_eq!(memory.snapshot().denied_reservations, 0);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn consecutive_build_keeps_exact_numeric_equality_if_a_probe_batch_changes_representation() {
    fn floating(values: &[Option<f64>]) -> ArrayRef {
        StructArray::new(
            FieldNames::from(["key", "id"]),
            vec![
                PrimitiveArray::from_option_iter(values.iter().copied()).into_array(),
                PrimitiveArray::from_iter(0..u32::try_from(values.len()).unwrap()).into_array(),
            ],
            values.len(),
            Validity::NonNullable,
        )
        .into_array()
    }
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.memory().clone();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for (first, probes, expected) in [
                (
                    -64_i64,
                    input(
                        &[Some(0), Some(63), Some(64), None, Some(u64::MAX)],
                        &[0, 1, 2, 3, 4],
                    ),
                    vec![(Some(0), Some(64)), (Some(1), Some(127))],
                ),
                (
                    -64,
                    floating(&[Some(-0.0), Some(4.25), None, Some(-64.0), Some(64.0)]),
                    vec![(Some(0), Some(64)), (Some(3), Some(0))],
                ),
                (
                    9_007_199_254_740_993,
                    floating(&[Some(9_007_199_254_740_992.), Some(9_007_199_254_740_994.)]),
                    vec![(Some(1), Some(1))],
                ),
            ] {
                let keys = (first..first + 128).map(Some).collect::<Vec<_>>();
                let binding = signed_spec(Kind::Inner);
                for bound in [false, true] {
                    let mut join = if bound {
                        Join::bound(&binding, &probe_schema(), context.memory())?
                    } else {
                        Join::new(&binding, context.memory())?
                    };
                    join.build(signed_input(&keys, 0, 0), context, 16)?;
                    let shared = join.into_shared(&probe_schema(), context)?;
                    let mut actual = Vec::new();
                    shared.consume_shared(probes.clone(), context, 2, &mut |a| {
                        actual.extend(pairs(&a));
                        Ok(())
                    })?;
                    assert_eq!(actual, expected);
                }
            }
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
