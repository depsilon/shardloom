use super::*;
use crate::local_primitives::native_relational_probe_filter::apply_membership_mask;

#[path = "native_relational_join_membership_order_tests.rs"]
mod membership_order_tests;

#[path = "native_relational_join_run_tests.rs"]
mod run_tests;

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
                    PositionProbe::Shared(&shared).match_positions(
                        &probe,
                        context,
                        2,
                        &mut |rows, build| {
                            for (i, &row) in rows.iter().enumerate() {
                                let ordinal = match build {
                                    BuildRows::Borrowed(Some(rows)) => Some(rows[i]),
                                    BuildRows::Nullable(present) => present.rows()[i].get(),
                                    BuildRows::Borrowed(None) => panic!("expected build rows"),
                                };
                                actual.push((Some(row as u64), ordinal.map(|r| r as u64)));
                            }
                            Ok(())
                        },
                    )?;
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
    check_sequence_build(Kind::Inner, &keys[..127], &[Some(-293), None], 9, false);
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
