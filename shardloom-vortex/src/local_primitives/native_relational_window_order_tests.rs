// SPDX-License-Identifier: Apache-2.0
//! Stable row numbers and the physical work used to establish their order.

use super::*;

#[test]
fn ranked_order_window_keeps_equal_keys_in_source_order_and_publishes_original_positions() {
    let session = ResidentVortexSession::new(12 << 20, 1).unwrap();
    let mut spec = window_spec(true, true, true, Some(NullOrder::Last));
    spec.groups[0].partition.clear();
    spec.groups[0].order.push(OrderKey {
        key: 0,
        descending: false,
        nulls: Some(NullOrder::First),
    });
    let source = (0_i64..8195).collect::<Vec<_>>();
    let first = source
        .iter()
        .map(|i| (i % 17 != 0).then_some(i * 19 % 71 - 44))
        .collect::<Vec<_>>();
    let second = source
        .iter()
        .map(|i| (i % 13 != 0).then_some(i * 7 % 19))
        .collect::<Vec<_>>();
    let mut positions = (0..source.len()).collect::<Vec<_>>();
    positions.sort_by_key(|&i| (std::cmp::Reverse(first[i]), second[i], i));
    let mut expected = vec![0; source.len()];
    for (i, &pos) in positions.iter().enumerate() {
        expected[pos] = i as u64 + 1;
    }
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut window = Window::new(&spec, ctx.memory())?;
            for r in [0..91, 91..4097, 4097..source.len()] {
                window.build(
                    nullable_input(&source[r.clone()], &second[r.clone()], &first[r]),
                    ctx,
                )?;
            }
            let observed = native_relational_observation::Session::start();
            let mut next = 0;
            window.finish(ctx, 513, &mut |batch| {
                let numbers = output_key(&batch, "rn", ctx)?;
                let ids = output_key(&batch, "source", ctx)?;
                for row in 0..batch.len() {
                    assert_eq!(ids.raw_cell(row)?, Cell::NonnegativeInteger(next as u64));
                    assert_eq!(
                        numbers.raw_cell(row)?,
                        Cell::NonnegativeInteger(expected[next])
                    );
                    next += 1;
                }
                Ok(())
            })?;
            assert_eq!(next, source.len());
            assert_eq!(observed.finish().ranked_order_rows, source.len() as u64);
            Ok(())
        })
        .unwrap();
    assert_eq!(session.memory().snapshot().reserved_bytes, 0);
}

#[test]
fn window_admission_uses_bound_integer_values_and_per_batch_null_masks() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let spec = window_spec(true, true, false, None);
    let rows = (0..8193_i64).collect::<Vec<_>>();
    let parts = rows
        .iter()
        .map(|&i| (i % 17 != 0).then_some(i % 11))
        .collect::<Vec<_>>();
    let sequence = rows.iter().copied().map(Some).collect::<Vec<_>>();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut window = Window::new(&spec, ctx.memory())?;
            let observed = native_relational_observation::Session::start();
            for span in [0..13, 13..4095, 4095..8193] {
                window.build(
                    nullable_input(&rows[span.clone()], &parts[span.clone()], &sequence[span]),
                    ctx,
                )?;
            }
            let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
            let mut expected = (0..rows.len()).collect::<Vec<_>>();
            expected.sort_by_key(|&i| (parts[i], rows[i]));
            assert!(order.rows().iter().eq(expected));
            let counts = observed.finish();
            assert_eq!(
                (counts.key_validation_cells, counts.window_null_checks),
                (0, 0)
            );
            drop(order);

            // A later segment has the same nullable dtype and a different mask.
            // Earlier grants cannot certify the new segment's NULL policy.
            window.build(
                nullable_input(&[8193, 8194], &[Some(4), Some(4)], &[Some(1), None]),
                ctx,
            )?;
            let observed = native_relational_observation::Session::start();
            let err = super::super::order(&window, &spec.groups[0], true, ctx)
                .err()
                .expect("missing null order");
            assert!(
                err.to_string()
                    .contains("window ORDER BY requires explicit NULLS")
            );
            assert_eq!(observed.finish().window_null_checks, 2);
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn stable_partition_order_uses_checked_source_runs_and_rejects_late_disorder() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    for (rows, descending, change) in [
        (8193, false, None),
        (65537, true, None),
        (8193, false, Some(4095)),
        (8193, true, Some(8192)),
    ] {
        let spec = window_spec(true, true, descending, Some(NullOrder::Last));
        let source = (0..i64::try_from(rows).unwrap()).collect::<Vec<_>>();
        let partitions = source.iter().map(|i| Some(i % 13)).collect::<Vec<_>>();
        let mut keys = source
            .iter()
            .map(|i| Some(if descending { -(i / 4) } else { i / 4 }))
            .collect::<Vec<_>>();
        if let Some(i) = change {
            keys[i] = Some(if descending { i64::MAX } else { i64::MIN });
        }
        let mut reference = (0..rows).collect::<Vec<_>>();
        reference.sort_by(|&a, &b| {
            partitions[a].cmp(&partitions[b]).then_with(|| {
                if descending {
                    keys[b].cmp(&keys[a])
                } else {
                    keys[a].cmp(&keys[b])
                }
            })
        });
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut window = Window::new(&spec, ctx.memory())?;
                for span in [0..13, 13..4095, 4095..rows - 1, rows - 1..rows] {
                    window.build(
                        nullable_input(
                            &source[span.clone()],
                            &partitions[span.clone()],
                            &keys[span],
                        ),
                        ctx,
                    )?;
                }
                let before = memory.snapshot();
                let observed = native_relational_observation::Session::start();
                let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
                let work = observed.finish();
                assert!(order.rows().iter().eq(reference.iter().copied()));
                assert_eq!(
                    work.local_selection_capacity_bytes,
                    (rows * if rows <= 65536 { 2 } else { 4 }) as u64
                );
                if change.is_none() {
                    // Global partition disorder, then the order of the thirteen group heads.
                    assert_eq!(work.window_preserved_subsequence_rows, rows as u64);
                    assert_eq!(work.order_checks, 2);
                    assert_eq!(work.ordered_input_rows, 13);
                } else {
                    // A single inversion starts the same local comparison path as a fully shuffled key.
                    assert_eq!(work.window_preserved_subsequence_rows, 0);
                    assert_eq!(work.order_checks, 15);
                }
                drop(order);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn strict_reverse_subsequences_scatter_by_source_position_and_keep_ties_stable() {
    let session = ResidentVortexSession::new(32 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    for (descending, change) in [
        (true, None),
        (false, None),
        (true, Some(1)),
        (false, Some(1025)),
        (true, Some(8192)),
        (true, Some(4096)),
        (false, Some(4097)),
    ] {
        let spec = window_spec(true, true, descending, Some(NullOrder::Last));
        let source = (0_i64..8193).collect::<Vec<_>>();
        let mut groups = source
            .iter()
            .map(|i| (i % 19 != 0).then_some(i % 11))
            .collect::<Vec<_>>();
        let mut keys = source
            .iter()
            .map(|&i| Some(if descending { i } else { -i }))
            .collect::<Vec<_>>();
        if let Some(row) = change {
            match row {
                // Even ties between distinct partitions decline the global proof.
                4096 => keys[row] = keys[row - 1],
                // A late inversion without a tie needs real partition ordering.
                4097 => keys[row] = Some(i64::MAX),
                _ => {
                    groups[row] = groups[row - 1];
                    keys[row] = keys[row - 1];
                }
            }
        }
        let mut reference = (0..source.len()).collect::<Vec<_>>();
        reference.sort_by(|&a, &b| {
            groups[a].cmp(&groups[b]).then_with(|| {
                if descending {
                    keys[b].cmp(&keys[a])
                } else {
                    keys[a].cmp(&keys[b])
                }
            })
        });
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut window = Window::new(&spec, ctx.memory())?;
                for span in [0..1, 1..1025, 1025..8192, 8192..8193] {
                    window.build(
                        nullable_input(&source[span.clone()], &groups[span.clone()], &keys[span]),
                        ctx,
                    )?;
                }
                let before = memory.snapshot();
                let observed = native_relational_observation::Session::start();
                let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
                let work = observed.finish();
                assert!(order.rows().iter().eq(reference.iter().copied()));
                assert_eq!(work.window_preserved_subsequence_rows, 0);
                if change.is_none() {
                    assert_eq!(work.window_reversed_subsequence_rows, 8193);
                    assert_eq!(work.order_checks, 2);
                } else {
                    assert_eq!(work.window_reversed_subsequence_rows, 0);
                    // A non-strict reversal still declines the original view.
                    // A bounded key now shares the stable counting sort, including ties.
                    if change == Some(4097) {
                        assert_eq!(work.counting_order_rows, 0);
                        assert_eq!(work.order_checks, 14);
                    } else {
                        assert_eq!(work.counting_order_rows, 8193);
                        assert_eq!(work.order_checks, 2);
                    }
                }
                drop(order);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
                Ok(())
            })
            .unwrap();
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn reverse_window_positions_keep_only_endpoints_after_domain_validation() {
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let spec = window_spec(true, true, true, Some(NullOrder::First));
    let source = (0..4097_i64).collect::<Vec<_>>();
    let partitions = vec![Some(0); source.len()];
    let values = source.iter().copied().map(Some).collect::<Vec<_>>();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut window = Window::new(&spec, ctx.memory())?;
            for span in [0..31, 31..2049, 2049..4097] {
                window.build(
                    nullable_input(
                        &source[span.clone()],
                        &partitions[span.clone()],
                        &values[span],
                    ),
                    ctx,
                )?;
            }
            let before = memory.snapshot().reserved_bytes;
            let work = native_relational_observation::Session::start();
            let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
            let counts = work.finish();
            assert!(order.rows().iter().eq((0..source.len()).rev()));
            assert!(
                order
                    .rows()
                    .slice(3..100)
                    .slice(4..10)
                    .iter()
                    .eq((4084..4090).rev())
            );
            assert_eq!(order.rows().slice(4097..4097).len(), 0);
            assert_eq!(order.rows().get(4097), None);
            assert_eq!(memory.snapshot().reserved_bytes, before);
            assert_eq!(counts.order_heap_sorts, 0);
            assert_eq!(counts.order_check_comparisons, 4096);
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn ordered_text_partitions_validate_without_hash_storage_or_lookups() {
    use vortex::array::arrays::VarBinViewArray;
    for reverse in [false, true] {
        let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let mut spec = window_spec(false, false, reverse, None);
        spec.columns.clear();
        spec.fields.drain(..3);
        session
            .with_native_execution_context(&CancellationToken::default(), |context| {
                let input = StructArray::new(
                    FieldNames::from(["g", "ord"]),
                    vec![
                        VarBinViewArray::from_iter_str(std::iter::repeat_n(
                            "retained long group",
                            2049,
                        ))
                        .into_array(),
                        PrimitiveArray::from_iter(0..2049_i64).into_array(),
                    ],
                    2049,
                    Validity::NonNullable,
                )
                .into_array();
                let mut window = Window::new(&spec, context.memory())?;
                let observer = native_relational_observation::Session::start();
                window.build(input, context)?;
                let mut row = 0_u64;
                window.finish(context, 157, &mut |batch| {
                    let values = output_key(&batch, "rn", context)?;
                    for i in 0..batch.len() {
                        let expected = if reverse { 2049 - row } else { row + 1 };
                        assert_eq!(values.raw_cell(i)?, Cell::NonnegativeInteger(expected));
                        row += 1;
                    }
                    Ok(())
                })?;
                let work = observer.finish();
                assert_eq!(row, 2049);
                assert_eq!(work.strict_reverse_orders, u64::from(reverse));
                assert_eq!(work.variable_hash_slot_bytes, 0);
                assert_eq!(work.variable_hash_values, 0);
                assert_eq!(work.row_index_lookups, 0);
                assert!(work.window_boundary_comparisons < 24);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn interleaved_window_positions_reuse_only_proved_batch_groups_under_pressure() {
    const N: usize = 8193;
    // A permutation and U16 membership fit. Even a second machine-width
    // buffer would exceed this grant before the groups are published.
    for descending in [false, true] {
        let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
        let memory = session.shared_memory_pool();
        let spec = window_spec(true, true, descending, Some(NullOrder::Last));
        let source = (0..8193_i64).collect::<Vec<_>>();
        let partitions = source.iter().map(|&row| Some(row % 3)).collect::<Vec<_>>();
        let values = source.iter().copied().map(Some).collect::<Vec<_>>();
        session
            .with_native_execution_context(&CancellationToken::default(), |ctx| {
                let mut window = Window::new(&spec, ctx.memory())?;
                for span in [0..4001, 4001..N] {
                    window.build(
                        nullable_input(
                            &source[span.clone()],
                            &partitions[span.clone()],
                            &values[span],
                        ),
                        ctx,
                    )?;
                }
                let before = memory.snapshot();
                let headroom = (N * (size_of::<usize>() + size_of::<u16>()) + 16_384) as u64;
                let pressure =
                    memory.reserve(before.limit_bytes - before.reserved_bytes - headroom)?;
                let observation = native_relational_observation::Session::start();
                let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
                let counts = observation.finish();
                let mut expected = (0..N).collect::<Vec<_>>();
                expected.sort_by_key(|&row| (row % 3, if descending { N - row } else { row }));
                assert!(order.rows().iter().eq(expected));
                assert_eq!(
                    memory.snapshot().denied_reservations,
                    before.denied_reservations
                );
                assert_eq!(counts.key_cache_batches, 2);
                assert_eq!(counts.key_cache_hits, N as u64 - 6);
                assert!(counts.row_index_lookups <= 6, "{counts:?}");
                assert_eq!(counts.order_heap_sorts, 0);
                drop((order, pressure));
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
                Ok(())
            })
            .unwrap();
        drop(session);
        assert_eq!(memory.snapshot().reserved_bytes, 0);
    }
}

#[test]
fn reverse_window_positions_must_preserve_source_ties_and_cross_batch_errors() {
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    let spec = window_spec(true, true, true, Some(NullOrder::First));
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut window = Window::new(&spec, ctx.memory())?;
            window.build(
                nullable_input(&[0, 1, 2], &[Some(0); 3], &[Some(0), Some(1), Some(2)]),
                ctx,
            )?;
            window.build(
                nullable_input(&[3, 4, 5], &[Some(0); 3], &[Some(2), Some(3), Some(4)]),
                ctx,
            )?;
            let mut numbers = Vec::new();
            window.finish(ctx, 2, &mut |batch| {
                let key = output_key(&batch, "rn", ctx)?;
                for row in 0..batch.len() {
                    let Cell::NonnegativeInteger(value) = key.raw_cell(row)? else {
                        panic!("invalid row number")
                    };
                    numbers.push(value);
                }
                Ok(())
            })?;
            assert_eq!(numbers, [6, 5, 3, 4, 2, 1]);
            let spec = window_spec(true, true, true, None);
            let mut window = Window::new(&spec, ctx.memory())?;
            window.build(
                nullable_input(&[0, 1, 2], &[Some(0); 3], &[Some(0), Some(1), Some(2)]),
                ctx,
            )?;
            window.build(nullable_input(&[3], &[Some(0)], &[None]), ctx)?;
            let error = window
                .finish(ctx, 2, &mut |_| panic!("late NULL must precede delivery"))
                .unwrap_err();
            assert!(error.to_string().contains("NULLS FIRST or NULLS LAST"));
            Ok(())
        })
        .unwrap();
}

#[test]
fn checked_prefix_search_is_exact_and_does_not_skip_fallible_or_stored_comparisons() {
    use super::super::super::peers::Domain;
    let session = ResidentVortexSession::new(1 << 20, 1).unwrap();
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            for width in 1..=128 {
                let start = 197;
                let limit = start + width;
                for expected in start + 1..=limit {
                    let actual =
                        Domain::ValidatedResident.run_end(start, limit, context, |at| {
                            assert!(at > start && at < limit);
                            Ok(at < expected)
                        })?;
                    assert_eq!(actual, expected);
                }
            }
            let limit = usize::MAX;
            let end = Domain::ValidatedResident
                .run_end(limit - 500, limit, context, |at| Ok(at < limit - 3))?;
            assert_eq!(end, limit - 3);
            for domain in [
                Domain::Unproven,
                #[cfg(feature = "vortex-write")]
                Domain::ValidatedStored,
            ] {
                let mut calls = Vec::new();
                let failure = domain
                    .run_end(23, 128, context, |at| {
                        calls.push(at);
                        if at == 44 {
                            return Err(super::super::failed("record validation failed"));
                        }
                        Ok(true)
                    })
                    .unwrap_err();
                assert!(failure.to_string().contains("record validation failed"));
                assert!(calls.into_iter().eq(24..=44));
            }
            Ok(())
        })
        .unwrap();
}

#[test]
fn projected_window_keys_skip_the_order_column_and_find_long_peer_runs() {
    const N: usize = 8192;
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let mut spec = window_spec(true, false, false, None);
    spec.keys.push("region".into());
    spec.ordering_keys = 3;
    spec.groups[0].partition = vec![2, 0];
    spec.functions[0] = Function::Rank;
    spec.columns.clear();
    spec.fields.drain(..3);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let mut window = Window::new(&spec, context.memory())?;
            for span in [0..4091, 4091..N] {
                let batch = StructArray::new(
                    FieldNames::from(["g", "ord", "region"]),
                    vec![
                        PrimitiveArray::from_option_iter(
                            span.clone().map(|row| (row % 2 == 0).then_some(8_i64)),
                        )
                        .into_array(),
                        PrimitiveArray::from_iter(
                            span.clone().map(|row| i64::try_from(row / 2048).unwrap()),
                        )
                        .into_array(),
                        PrimitiveArray::from_iter(
                            span.clone()
                                .map(|row| i64::try_from((row / 2) % 2).unwrap()),
                        )
                        .into_array(),
                    ],
                    span.len(),
                    Validity::NonNullable,
                )
                .into_array();
                window.build(batch, context)?;
            }
            let observer = native_relational_observation::Session::start();
            let mut received = 0;
            window.finish(context, 237, &mut |batch| {
                let ranks = output_key(&batch, "rn", context)?;
                for pos in 0..batch.len() {
                    let expected = 1 + 512 * (received / 2048);
                    assert_eq!(
                        ranks.raw_cell(pos)?,
                        Cell::NonnegativeInteger(expected as u64)
                    );
                    received += 1;
                }
                Ok(())
            })?;
            let work = observer.finish();
            assert_eq!(received, N);
            assert_eq!(work.key_cache_batches, 2);
            assert_eq!(work.key_cache_slots, 2 * 3 * 2);
            assert_eq!(work.key_cache_hits, N as u64 - 8, "{work:?}");
            assert!(work.window_boundary_comparisons < 100, "{work:?}");
            assert!(work.window_peer_comparisons < 320, "{work:?}");
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn partition_directories_reset_for_new_dictionary_codes_and_merge_aliases() {
    for partition in [&[0_usize][..], &[0, 2], &[2, 0]] {
        check_partition_directory(partition);
    }
}

fn check_partition_directory(partition: &[usize]) {
    use vortex::array::arrays::{DictArray, VarBinViewArray};
    let session = ResidentVortexSession::new(2 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let mut spec = window_spec(true, false, false, None);
    let paired = partition.len() == 2;
    if paired {
        spec.keys.push("region".into());
        spec.ordering_keys = 3;
        spec.groups[0].partition = partition.to_vec();
    }
    spec.columns.clear();
    spec.fields.drain(..3);
    session
        .with_native_execution_context(&CancellationToken::default(), |context| {
            let observer = native_relational_observation::Session::start();
            let mut window = Window::new(&spec, context.memory())?;
            let mut numbers = std::collections::BTreeMap::new();
            let mut expected = Vec::new();
            for domain in [
                [Some("a"), Some("b"), Some("a"), None],
                [Some("b"), None, Some("c"), Some("a")],
            ] {
                let codes = (0..1024_u16).map(|row| (row % 9 != 0).then_some(row % 4));
                for (row, code) in codes.clone().enumerate() {
                    let value = code.and_then(|code| domain[usize::from(code)]);
                    let region = if paired { row / 4 % 3 } else { 0 };
                    let next = numbers.entry((value, region)).or_insert(0_u64);
                    *next += 1;
                    expected.push(*next);
                }
                let groups = DictArray::try_new(
                    PrimitiveArray::from_option_iter(codes).into_array(),
                    VarBinViewArray::from_iter_nullable_str(domain).into_array(),
                )
                .unwrap()
                .into_array();
                let mut columns = vec![
                    groups,
                    PrimitiveArray::from_iter([5_i64; 1024]).into_array(),
                ];
                let names = if paired {
                    columns.push(
                        PrimitiveArray::from_iter((0..1024_i64).map(|row| row / 4 % 3))
                            .into_array(),
                    );
                    FieldNames::from(["g", "ord", "region"])
                } else {
                    FieldNames::from(["g", "ord"])
                };
                let batch =
                    StructArray::new(names, columns, 1024, Validity::NonNullable).into_array();
                window.build(batch, context)?;
            }
            let mut seen = 0;
            window.finish(context, 63, &mut |batch| {
                let column = output_key(&batch, "rn", context)?;
                for row in 0..batch.len() {
                    assert_eq!(
                        column.raw_cell(row)?,
                        Cell::NonnegativeInteger(expected[seen])
                    );
                    seen += 1;
                }
                Ok(())
            })?;
            let work = observer.finish();
            assert_eq!(seen, expected.len());
            assert_eq!(work.key_cache_batches, 2);
            assert_eq!(work.variable_hash_slot_bytes, 0);
            // Each code resolves against the exact index once per region.
            // Aliases share a logical group across both codebooks.
            let regions = if paired { 3 } else { 1 };
            assert_eq!(work.variable_hash_values, 6 * regions);
            assert_eq!(work.variable_hash_on_demand_values, 6 * regions);
            assert_eq!(work.key_cache_slots, if paired { 2 * 5 * 4 } else { 10 });
            assert!(work.key_cache_hits >= 2048 - 10 * regions, "{work:?}");
            assert!(work.row_index_lookups <= 10 * regions, "{work:?}");
            Ok(())
        })
        .unwrap();
    drop(session);
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
