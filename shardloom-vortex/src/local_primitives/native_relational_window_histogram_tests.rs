// SPDX-License-Identifier: Apache-2.0
//! Dense window order is a property of the retained input, never of a column name.

use super::*;
use crate::local_primitives::{
    native_local_selection::LocalSelection,
    native_relational_batch::{Batch, Table},
    native_relational_order::counting_sort,
};

#[test]
fn counting_order_scatter_handles_both_coordinate_widths_and_signed_limits() {
    let session = ResidentVortexSession::new(64 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    // Exercise both coordinate widths and offsets at both signed limits.
    for (n, first) in [(1031, i64::MIN), (65537, i64::MAX - 65536)] {
        let source = (0..n).collect::<Vec<i64>>();
        let parts = source
            .iter()
            .map(|&i| (i % 17 != 4).then_some(i % 13))
            .collect::<Vec<_>>();
        let keys = source
            .iter()
            .map(|&i| Some(first + (i * 29 % n)))
            .collect::<Vec<_>>();
        for descending in [true, false] {
            let spec = window_spec(true, true, descending, Some(NullOrder::Last));
            let mut expected = (0..source.len()).collect::<Vec<_>>();
            expected.sort_by(|&a, &b| {
                parts[a].cmp(&parts[b]).then_with(|| {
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
                    for range in [0..1, 1..1025, 1025..source.len()] {
                        window.build(
                            nullable_input(
                                &source[range.clone()],
                                &parts[range.clone()],
                                &keys[range],
                            ),
                            ctx,
                        )?;
                    }
                    let before = memory.snapshot();
                    let session = native_relational_observation::Session::start();
                    let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
                    let work = session.finish();
                    assert!(order.rows().iter().eq(expected.iter().copied()));
                    assert_eq!(work.counting_order_rows, u64::try_from(n).unwrap());
                    assert_eq!(work.window_preserved_subsequence_rows, 0);
                    assert_eq!(work.window_reversed_subsequence_rows, 0);
                    assert_eq!(work.ordered_input_rows, 0);
                    // Only the tiny directory of partition identities needs a comparison sort.
                    assert_eq!(work.order_heap_sorts, 1);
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
}

#[test]
fn counting_order_keeps_holes_ties_and_nulls_stable_and_declines_extremes() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let n = 2053_i64;
    let source = (0..n).collect::<Vec<_>>();
    let parts = source.iter().map(|&i| Some(i % 3)).collect::<Vec<_>>();
    for descending in [true, false] {
        for change in [Some(0), Some(i64::MAX), None] {
            let spec = window_spec(true, true, descending, Some(NullOrder::Last));
            let mut keys = source.iter().map(|&i| Some(i * 29 % n)).collect::<Vec<_>>();
            // A repeated zero replaces an interior rank in the *last* batch.
            // Endpoints alone still suggest a complete domain.
            *keys.last_mut().unwrap() = change;
            let mut reference = (0..source.len()).collect::<Vec<_>>();
            reference.sort_by(|&a, &b| {
                parts[a].cmp(&parts[b]).then_with(|| {
                    keys[a].is_none().cmp(&keys[b].is_none()).then_with(|| {
                        if descending {
                            keys[b].cmp(&keys[a])
                        } else {
                            keys[a].cmp(&keys[b])
                        }
                    })
                })
            });
            session
                .with_native_execution_context(&CancellationToken::default(), |ctx| {
                    let mut window = Window::new(&spec, ctx.memory())?;
                    let end = source.len();
                    for range in [0..1023, 1023..end - 1, end - 1..end] {
                        window.build(
                            nullable_input(
                                &source[range.clone()],
                                &parts[range.clone()],
                                &keys[range],
                            ),
                            ctx,
                        )?;
                    }
                    let session = native_relational_observation::Session::start();
                    let order = super::super::order(&window, &spec.groups[0], true, ctx)?;
                    let work = session.finish();
                    if change == Some(i64::MAX) {
                        assert_eq!(work.counting_order_rows, 0);
                        assert!(work.order_heap_sorts > 1);
                    } else {
                        assert_eq!(work.counting_order_rows, u64::try_from(n).unwrap());
                        assert_eq!(work.counting_order_slots, u64::try_from(n + 1).unwrap());
                    }
                    assert!(order.rows().iter().eq(reference.iter().copied()));
                    Ok(())
                })
                .unwrap();
            assert_eq!(memory.snapshot().reserved_bytes, 0);
        }
    }
}

#[test]
fn counting_order_is_exact_across_integer_widths_and_declines_without_spare_credit() {
    let session = ResidentVortexSession::new(8 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let mut table = Table::new(ctx.memory())?;
        for rows in [0..11, 11..506, 506..1017] {
            let rank = rows.map(|i| u8::try_from(i * 31 % 127).unwrap());
            macro_rules! column {
                ($values:expr) => {
                    PrimitiveArray::from_iter(rank.clone().map($values)).into_array()
                };
            }
            let data = [
                ("i8", column!(|x| i8::MIN + i8::try_from(x).unwrap())),
                ("i16", column!(|x| i16::from(x) - 90)),
                ("i32", column!(|x| i32::MAX - 126 + i32::from(x))),
                ("i64", column!(|x| i64::MIN + i64::from(x))),
                ("u8", column!(|x| x)),
                ("u16", column!(u16::from)),
                ("u32", column!(|x| u32::MAX - 126 + u32::from(x))),
                ("u64", column!(|x| u64::MAX - 126 + u64::from(x))),
                ("float", column!(f64::from)),
                ("short", column!(|x| x / 2)),
            ];
            let names = data.each_ref().map(|(name, _)| name.to_string());
            let array = StructArray::from_fields(&data).unwrap().into_array();
            table.push(Batch::for_ordering(array, &names, ctx)?)?;
        }
        let mut scratch = vec![usize::MAX; table.rows()];
        let before = memory.snapshot();
        let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
        assert!(!counting_sort(&table, 0, false, None, &mut scratch, ctx)?);
        assert!(scratch.iter().all(|&value| value == usize::MAX));
        assert_eq!(
            memory.snapshot().denied_reservations,
            before.denied_reservations
        );
        drop(pressure);
        assert!(!counting_sort(&table, 8, false, None, &mut scratch, ctx)?);
        assert!(!counting_sort(&table, 10, false, None, &mut scratch, ctx)?);
        assert!(!counting_sort(
            &table,
            0,
            false,
            None,
            &mut scratch[..1016],
            ctx
        )?);
        assert!(scratch.iter().all(|&value| value == usize::MAX));
        for key in (0..8).chain([9]) {
            for descending in [false, true] {
                let mut expected = (0..table.rows()).collect::<Vec<_>>();
                expected.sort_by_key(|row| {
                    let rank = row * 31 % 127;
                    let value = if key == 9 { rank / 2 } else { rank };
                    if descending { 126 - value } else { value }
                });
                assert!(counting_sort(
                    &table,
                    key,
                    descending,
                    None,
                    &mut scratch,
                    ctx
                )?);
                assert_eq!(scratch, expected);
                assert_eq!(memory.snapshot().reserved_bytes, before.reserved_bytes);
            }
        }
        token.cancel();
        counting_sort(&table, 0, false, None, &mut scratch, ctx).map(drop)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn membership_replacement_requires_a_resident_slot_within_the_admitted_width() {
    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    session
        .with_native_execution_context(&CancellationToken::default(), |ctx| {
            let mut run = LocalSelection::run(3, 0..3);
            assert!(run.replace_position(1, 2).is_err());
            assert!(run.iter().eq(0..3));
            let mut slots = LocalSelection::new(3, ctx)?;
            slots.push(1)?;
            assert!(slots.replace_position(0, 3).is_err());
            assert!(slots.replace_position(1, 2).is_err());
            assert_eq!(slots.get(0), Some(1));
            slots.replace_position(0, 2)?;
            assert_eq!(slots.get(0), Some(2));
            Ok(())
        })
        .unwrap();
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}
