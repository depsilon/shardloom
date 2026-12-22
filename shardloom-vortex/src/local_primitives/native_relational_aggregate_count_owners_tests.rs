//! Completed counts admit only exact directory owners with a final bound.
use super::*;
use crate::local_primitives::{
    native_capacity::ReservedVec,
    native_relational_aggregate::Program,
    native_relational_order::{CompletedPrefix, OrderColumn},
};
use std::sync::Arc;

fn declared(
    dtype: &DType,
    count_only: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<Program> {
    let mut program = Program::new(binding(dtype, true));
    let mut order = ReservedVec::new(context.memory())?;
    order.push(OrderColumn {
        slot: 1,
        descending: true,
        nulls: None,
    })?;
    if !count_only {
        order.push(OrderColumn {
            slot: 0,
            descending: false,
            nulls: None,
        })?;
    }
    program.prefix = Some(CompletedPrefix {
        limit: 37,
        order: Arc::new(order),
    });
    Ok(program)
}

fn ranges(
    program: &Program,
    context: &NativeExecutionContext<'_>,
    unsigned: bool,
) -> Result<[Aggregate<'static>; 2]> {
    let mut states = [
        program.start(context.memory())?,
        program.start(context.memory())?,
    ];
    for (part, state) in states.iter_mut().enumerate() {
        // The overlapping halves use different origins and reverse within
        // each range. Some groups receive only null contributions.
        for round in 0..3 {
            let groups = (0..2048_u64).rev().map(|row| row + part as u64 * 1024);
            let g = if unsigned {
                PrimitiveArray::from_iter(groups.clone().map(|row| u64::MAX - row)).into_array()
            } else {
                PrimitiveArray::from_iter(
                    groups
                        .clone()
                        .map(|row| i64::MIN + i64::try_from(row).unwrap()),
                )
                .into_array()
            };
            let values = PrimitiveArray::from_option_iter(
                groups.map(|row| (row % 5 > round).then_some(11_i64)),
            )
            .into_array();
            let batch = StructArray::from_fields(&[("g", g), ("v", values)])
                .map_err(vortex_error)?
                .into_array();
            state.consume(&batch, context, 257)?;
        }
    }
    Ok(states)
}

#[test]
fn count_owners_match_merged_positions_with_overlaps_shifted_domains_and_unsigned_limits() {
    for unsigned in [false, true] {
        for count_only in [false, true] {
            let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
            session
                .with_native_execution_context(&CancellationToken::default(), |ctx| {
                    let dtype = DType::Primitive(
                        if unsigned { PType::U64 } else { PType::I64 },
                        Nullability::NonNullable,
                    );
                    let program = declared(&dtype, count_only, ctx)?;
                    let [mut left, right] = ranges(&program, ctx, unsigned)?;
                    #[cfg(debug_assertions)]
                    let observer =
                        crate::local_primitives::native_relational_observation::Session::start();
                    let (reduced, groups) = program
                        .merge_completed_counts(&left, &right, ctx, 7)?
                        .expect("complete domains");
                    assert_eq!(groups, 3072);
                    #[cfg(debug_assertions)]
                    {
                        let obs = observer.finish();
                        assert_eq!(obs.aggregate_completed_count_keys, 3072);
                        assert_eq!(obs.aggregate_completed_count_overlaps, 1024);
                        assert_eq!(obs.aggregate_completed_count_winners, 37);
                        assert_eq!(obs.aggregate_merged_count_weights, 37);
                    }
                    let winners = values(&reduced, ctx)?;
                    left.merge_from(right, ctx, 257)?;
                    let mut all = values(&left, ctx)?
                        .into_iter()
                        .enumerate()
                        .collect::<Vec<_>>();
                    assert_eq!(all.len(), 3072);
                    assert!(all.iter().any(|(_, (_, n))| *n == 0));
                    all.sort_by(|a, b| {
                        let (_, (ak, ac)) = *a;
                        let (_, (bk, bc)) = *b;
                        bc.cmp(&ac).then_with(|| {
                            if count_only {
                                a.0.cmp(&b.0)
                            } else {
                                ak.cmp(&bk)
                            }
                        })
                    });
                    all.truncate(37);
                    all.sort_by_key(|e| e.0);
                    assert_eq!(winners, all.into_iter().map(|e| e.1).collect::<Vec<_>>());
                    Ok(())
                })
                .unwrap();
            assert_eq!(session.memory().snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn count_owners_rank_exact_ties_once_in_either_key_direction() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
            let mut program = declared(&dtype, false, ctx)?;
            let mut states = [program.start(ctx.memory())?, program.start(ctx.memory())?];
            // Counter-rotated encounter orders cannot double as key order.
            // Both ranges contribute a non-null value to every key twice.
            for (side, state) in states.iter_mut().enumerate() {
                let rows =
                    (0..4096_i64).map(|i| (i * 47 + 389 * i64::try_from(side).unwrap()) % 4096);
                let batch = input(PrimitiveArray::from_iter(rows).into_array());
                state.consume(&batch, ctx, 257)?;
                state.consume(&batch, ctx, 257)?;
            }
            let expected = values(&states[0], ctx)?;
            for (descending, count_first, limit) in [
                (true, true, 1),
                (false, true, 37),
                (true, false, 37),
                (false, false, 1),
            ] {
                let prefix = program.prefix.as_mut().unwrap();
                prefix.limit = limit;
                let order = &mut Arc::get_mut(&mut prefix.order).unwrap().values;
                order[0].slot = usize::from(count_first);
                order[1].slot = usize::from(!count_first);
                for column in order {
                    column.descending = descending;
                }
                #[cfg(debug_assertions)]
                let observer =
                    crate::local_primitives::native_relational_observation::Session::start();
                let (reduced, groups) = program
                    .merge_completed_counts(&states[0], &states[1], ctx, 7)?
                    .expect("two complete directories");
                #[cfg(debug_assertions)]
                {
                    let work = observer.finish();
                    assert_eq!(work.aggregate_completed_count_keys, 4096);
                    assert_eq!(work.aggregate_completed_count_offers, limit as u64);
                }
                assert_eq!(groups, 4096);
                let winners = expected
                    .iter()
                    .filter_map(|&(key, n)| {
                        let rank = if descending { 4095 - key } else { key };
                        (rank < limit as i128).then_some((key, n * 2))
                    })
                    .collect::<Vec<_>>();
                assert_eq!(winners.len(), limit);
                assert_eq!(values(&reduced, ctx)?, winners);
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn count_owners_sweep_holes_containment_touching_edges_and_distant_extremes() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
            for (first, second, visits) in [
                ((-1024, 2048), (-1024, 2048), 2304),
                ((-1536, 3072), (-512, 1024), 3456),
                ((0, 1024), (1152, 1024), 2304),
                ((i64::MIN, 1024), (i64::MAX - 1023, 1024), 2304),
            ] {
                for domains in [[first, second], [second, first]] {
                    let mut program = declared(&dtype, false, ctx)?;
                    let order = &mut Arc::get_mut(&mut program.prefix.as_mut().unwrap().order)
                        .unwrap()
                        .values;
                    order[0].descending = false;
                    order[1].descending = true;
                    let mut states = [program.start(ctx.memory())?, program.start(ctx.memory())?];
                    let mut expected = BTreeMap::new();
                    for (side, (start, width)) in domains.into_iter().enumerate() {
                        let residue = i64::try_from(side).unwrap();
                        // Leave different holes but keep both endpoints and
                        // enough groups for the dense directory admission.
                        let keys: Vec<i64> = (0..width)
                            .rev()
                            .filter(|&i| {
                                width == 1024 || i == 0 || i == width - 1 || i % 4 != residue
                            })
                            .map(|i| start + i)
                            .collect();
                        let values = keys.iter().map(|&key| {
                            let v = (key.rem_euclid(3) == residue).then_some(7_i64);
                            let next = expected.len();
                            let (count, _) =
                                expected.entry(i128::from(key)).or_insert((0_u64, next));
                            *count += 2 * u64::from(v.is_some());
                            v
                        });
                        let batch = StructArray::from_fields(&[
                            (
                                "g",
                                PrimitiveArray::from_iter(keys.iter().copied()).into_array(),
                            ),
                            ("v", PrimitiveArray::from_option_iter(values).into_array()),
                        ])
                        .map_err(vortex_error)?
                        .into_array();
                        // The first batch admits the keys. Only a subsequent
                        // batch can replace the hash index with an exact domain.
                        states[side].consume(&batch, ctx, 257)?;
                        states[side].consume(&batch, ctx, 257)?;
                    }
                    let (reduced, groups) = program
                        .merge_completed_counts(&states[0], &states[1], ctx, 7)?
                        .expect("both complete directories");
                    assert_eq!(groups, expected.len() as u64);
                    assert!(groups <= visits);
                    let mut all = expected.into_iter().collect::<Vec<_>>();
                    all.sort_unstable_by_key(|&(key, (count, _))| (count, std::cmp::Reverse(key)));
                    all.truncate(37);
                    all.sort_unstable_by_key(|&(_, (_, ordinal))| ordinal);
                    let expected = all
                        .into_iter()
                        .map(|(key, (count, _))| (key, count))
                        .collect::<Vec<_>>();
                    assert!(expected.iter().all(|&(_, count)| count == 0));
                    assert_eq!(values(&reduced, ctx)?, expected);
                }
            }
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn count_owners_preserve_both_inputs_on_declines_and_check_every_sum() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let mut program = declared(&dtype, false, ctx)?;
        let [mut left, right] = ranges(&program, ctx, false)?;
        let initial = ctx.memory().snapshot();
        let hold = ctx
            .memory()
            .reserve(initial.limit_bytes - initial.reserved_bytes - 512)?;
        assert!(
            program
                .merge_completed_counts(&left, &right, ctx, 16)?
                .is_none()
        );
        drop(hold);
        let prefix = program.prefix.take();
        assert!(
            program
                .merge_completed_counts(&left, &right, ctx, 16)?
                .is_none()
        );
        program.prefix = prefix;
        assert_eq!(
            ctx.memory().snapshot().reserved_bytes,
            initial.reserved_bytes
        );
        assert!(
            program
                .merge_completed_counts(&left, &right, ctx, 16)?
                .is_some()
        );
        // Key 2047 occurs in both inputs. An ascending count order makes
        // this overflow a losing group. It must still be checked.
        Arc::get_mut(&mut program.prefix.as_mut().unwrap().order)
            .unwrap()
            .values[0]
            .descending = false;
        if let Some(table) = &mut left.compact {
            table.single_counts_mut()?[0] = u64::MAX;
        } else {
            left.states.values[0].count = u64::MAX;
        }
        let error = program
            .merge_completed_counts(&left, &right, ctx, 16)
            .err()
            .expect("overflow");
        assert!(error.to_string().contains("count overflow"));
        token.cancel();
        program
            .merge_completed_counts(&left, &right, ctx, 16)
            .map(|_| ())
    });
    assert!(result.unwrap_err().to_string().contains("cancel"));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
