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
