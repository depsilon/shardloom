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
                        for (i, chunk) in right.chunks(17).enumerate() {
                            join.build(signed_input(chunk, i * 17, i % 3), context, 13)?;
                        }
                        let before = memory.snapshot();
                        let pressure =
                            memory.reserve(before.limit_bytes - before.reserved_bytes)?;
                        let shared = join.into_shared(&probe_schema(), context)?;
                        let filters = shared.probe_runtime_filters(context)?;
                        drop(pressure);
                        assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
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
            let mut join = Join::new(&binding,context.memory())?;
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
                PositionProbe::Local(&mut join).match_positions(&probe, context, 2, &mut |rows,build|{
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
