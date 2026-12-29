// SPDX-License-Identifier: Apache-2.0
//! The full ordinal order can use the shared workers after proving the domain.
use super::*;
use std::cell::Cell;
use vortex::array::arrays::VarBinViewArray;

fn input(rows: usize) -> ArrayRef {
    let labels = ["z", "two", "zero", "2", "one", "A", ""];
    StructArray::new(
        FieldNames::from(["rank", "label", "row"]),
        vec![
            PrimitiveArray::from_option_iter(
                (0..rows).map(|i| (i % 17 != 0).then_some(i64::try_from((i * 13) % 29).unwrap())),
            )
            .into_array(),
            VarBinViewArray::from_iter_str((0..rows).map(|i| labels[(i * 31) % labels.len()]))
                .into_array(),
            PrimitiveArray::from_iter(0..i64::try_from(rows).unwrap()).into_array(),
        ],
        rows,
        Validity::NonNullable,
    )
    .into_array()
}

#[test]
fn order_range_workers_stable_across_uneven_runs_and_borrowed_batches() {
    let rows = 16_403;
    let data = input(rows);
    let mut binding = spec(&data, &["rank", "label"]);
    binding.keys[0].descending = true;
    binding.keys[0].nulls = Some(NullOrder::Last);
    let mut expected: Vec<_> = (0..rows).collect();
    let labels = ["z", "two", "zero", "2", "one", "A", ""];
    expected.sort_by_key(|&i| {
        (
            if i % 17 == 0 {
                1
            } else {
                -(i64::try_from((i * 13) % 29).unwrap())
            },
            labels[(i * 31) % labels.len()],
            i,
        )
    });
    for requested in [1, 2, 3, 5] {
        let session = ResidentVortexSession::new(64 << 20, requested).unwrap();
        let token = CancellationToken::default();
        session
            .with_native_execution_context(&token, |ctx| {
                let mut sort = Sort::new(&binding, ctx.memory())?;
                for r in [0..7, 7..7, 7..4097, 4097..14_931, 14_931..rows] {
                    sort.build(data.slice(r).map_err(vortex_error)?, ctx)?;
                }
                let workers = Cell::new(1);
                let lanes = ctx.compute_lanes();
                let before = ctx.memory().snapshot().reserved_bytes;
                #[cfg(debug_assertions)]
                let measurement =
                    crate::local_primitives::native_relational_observation::Session::start();
                let ordered = sort.order_with_grant(
                    ctx,
                    Some(native_relational_order::Grant {
                        session: &session,
                        operator_workers: &workers,
                    }),
                )?;
                #[cfg(debug_assertions)]
                {
                    let work = measurement.finish();
                    assert_eq!(work.ranked_order_rows, rows as u64);
                    assert_eq!(work.ranked_order_labels, labels.len() as u64);
                    // Only the adjacent proof can revisit a source key.
                    assert!(
                        work.variable_key_indices <= rows as u64 + 4 * work.order_check_comparisons
                    );
                }
                assert!(ordered.rows().iter().eq(expected.iter().copied()));
                assert_eq!(workers.get(), lanes as u64);
                assert_eq!(ctx.compute_lanes(), lanes);
                assert_eq!(Arc::strong_count(&sort.table), 1);
                drop(ordered);
                assert_eq!(ctx.memory().snapshot().reserved_bytes, before);
                Ok(())
            })
            .unwrap();
    }
}

#[test]
fn order_range_workers_decline_without_spending_required_ordinal_credit() {
    let rows = 16_385;
    let data = input(rows);
    let binding = spec(&data, &["rank", "label"]);
    let session = ResidentVortexSession::new(64 << 20, 4).unwrap();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let mut sort = Sort::new(&binding, ctx.memory())?;
        sort.build(data, ctx)?;
        let required = (rows * size_of::<usize>()) as u64;
        let snapshot = ctx.memory().snapshot();
        let pressure = ctx
            .memory()
            .reserve(snapshot.limit_bytes - snapshot.reserved_bytes - required)?;
        let workers = Cell::new(1);
        #[cfg(debug_assertions)]
        let observation = crate::local_primitives::native_relational_observation::Session::start();
        let result = sort.order_with_grant(
            ctx,
            Some(native_relational_order::Grant {
                session: &session,
                operator_workers: &workers,
            }),
        )?;
        #[cfg(debug_assertions)]
        assert_eq!(observation.finish().ranked_order_rows, 0);
        assert_eq!(workers.get(), 1);
        assert_eq!(result.rows().len(), rows);
        let Ordinals::Permutation(positions) = result else {
            panic!("disordered input requires positions")
        };
        for pair in positions.values.windows(2) {
            assert_eq!(sort.compare_rows(pair[0], pair[1])?, Ordering::Less);
        }
        assert_eq!(
            ctx.memory().snapshot().denied_reservations,
            snapshot.denied_reservations
        );
        drop((positions, pressure));
        assert_eq!(
            ctx.memory().snapshot().reserved_bytes,
            snapshot.reserved_bytes
        );
        token.cancel();
        let Err(error) = sort.order_with_grant(
            ctx,
            Some(native_relational_order::Grant {
                session: &session,
                operator_workers: &workers,
            }),
        ) else {
            panic!("cancelled ordering must not publish a result");
        };
        assert!(matches!(
            error,
            shardloom_core::ShardLoomError::Cancelled(_)
        ));
        assert_eq!(
            ctx.memory().snapshot().reserved_bytes,
            snapshot.reserved_bytes
        );
        Ok(())
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}
