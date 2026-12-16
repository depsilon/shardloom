use super::*;

#[test]
fn ordered_input_check_is_linear_stable_and_keeps_heap_results_for_every_shape() {
    for length in [0, 1, 2, 3, 31, 1024, 4097] {
        let ordered = (0..length).map(|row| (row / 3, row)).collect::<Vec<_>>();
        let mut reversed = ordered.clone();
        reversed.reverse();
        let mut inversion = ordered.clone();
        if length > 1 {
            inversion.swap(length / 2, length / 2 - 1);
        }
        let runs = (0..length).map(|row| ((row / 17) % 5, row)).collect();
        let scrambled = (0..length).map(|row| (row * 31 % 97, row)).collect();
        for input in [ordered.clone(), reversed, inversion, runs, scrambled] {
            let mut expected = input.clone();
            expected.sort_unstable();
            let mut reference = input.clone();
            let mut heap_calls = 0;
            sort(&mut reference, &CancellationToken::default(), |a, b| {
                heap_calls += 1;
                Ok(a.cmp(&b))
            })
            .unwrap();
            let mut actual = input.clone();
            let mut calls = 0;
            let outcome =
                sort_with_order_check(&mut actual, &CancellationToken::default(), true, |a, b| {
                    calls += 1;
                    Ok(a.cmp(&b))
                })
                .unwrap();
            assert_eq!(actual, expected);
            assert_eq!(actual, reference);
            if input.is_sorted() {
                assert_eq!(outcome, ExistingOrder::Preserved);
                assert_eq!(calls, length.saturating_sub(1));
                assert_eq!(actual, input);
            } else if input.windows(2).all(|pair| pair[0] > pair[1]) {
                assert_eq!(outcome, ExistingOrder::StrictReverse);
                assert_eq!(calls, length - 1);
                if length > 3 {
                    assert!(calls < heap_calls);
                }
            } else {
                let descending = input[0] > input[1];
                let change = input
                    .windows(2)
                    .position(|pair| (pair[0] > pair[1]) != descending)
                    .unwrap();
                assert_eq!(calls, change + 1 + heap_calls);
                assert_eq!(outcome, ExistingOrder::Disordered);
            }
        }
    }
}

#[test]
fn ordered_input_decline_preserves_exact_original_comparison_and_error_trace() {
    for failure in [None, Some(1), Some(2), Some(10), Some(137)] {
        let input = (0..257).map(|row| (row % 17, row)).collect::<Vec<_>>();
        let mut original = input.clone();
        let mut original_trace = Vec::new();
        let original_result = sort(&mut original, &CancellationToken::default(), |a, b| {
            original_trace.push((a, b));
            if failure == Some(original_trace.len()) {
                Err(super::super::native_relational_batch::failed(
                    "declared comparison error",
                ))
            } else {
                Ok(a.cmp(&b))
            }
        });
        let mut actual = input;
        let mut actual_trace = Vec::new();
        let actual_result =
            sort_with_order_check(&mut actual, &CancellationToken::default(), false, |a, b| {
                actual_trace.push((a, b));
                if failure == Some(actual_trace.len()) {
                    Err(super::super::native_relational_batch::failed(
                        "declared comparison error",
                    ))
                } else {
                    Ok(a.cmp(&b))
                }
            });
        assert_eq!(actual_trace, original_trace);
        assert_eq!(actual, original);
        assert_eq!(
            actual_result
                .map(|decision| assert_eq!(decision, ExistingOrder::UnprovenDomain))
                .map_err(|error| error.to_string()),
            original_result.map_err(|error| error.to_string())
        );
    }
}

#[test]
fn ordered_input_check_polls_cancellation_on_scan_heap_and_empty_boundaries() {
    for reverse in [false, true] {
        for admitted in [false, true] {
            let mut rows = (0..4097).collect::<Vec<_>>();
            if reverse {
                rows.reverse();
            }
            let token = CancellationToken::default();
            let mut calls = 0;
            let result = sort_with_order_check(&mut rows, &token, admitted, |a, b| {
                calls += 1;
                token.cancel();
                Ok(a.cmp(&b))
            });
            assert!(result.is_err());
            assert!((1..=1024).contains(&calls));
        }
    }
    for length in [0, 1, 2] {
        let token = CancellationToken::default();
        token.cancel();
        let mut rows = (0..length).collect::<Vec<_>>();
        for admitted in [false, true] {
            assert!(
                sort_with_order_check(&mut rows, &token, admitted, |_, _| {
                    panic!("already cancelled")
                })
                .is_err()
            );
        }
    }
    let token = CancellationToken::default();
    assert!(
        sort_with_order_check(&mut [0, 1], &token, true, |a, b| {
            token.cancel();
            Ok(a.cmp(&b))
        })
        .is_err()
    );
}

#[test]
fn integer_subsequence_proof_checks_every_width_block_and_mask_without_extra_credit() {
    use crate::{
        local_primitives::native_relational_batch::{Batch, Table},
        resident_session::ResidentVortexSession,
    };
    use vortex::array::{
        IntoArray as _,
        arrays::{PrimitiveArray, StructArray},
    };

    let session = ResidentVortexSession::new(4 << 20, 1).unwrap();
    let memory = session.shared_memory_pool();
    let token = CancellationToken::default();
    let result = session.with_native_execution_context(&token, |ctx| {
        let mut table = Table::new(ctx.memory())?;
        let block = 1024_u16;
        // "seam" regresses between ordered batches and "late" regresses
        // on the last row. Neither can inherit a preceding batch's order.
        for start in [0, block, 2 * block] {
            let end = start + block;
            macro_rules! column {
                ($values:expr) => {
                    PrimitiveArray::from_iter((start..end).map($values)).into_array()
                };
            }
            let masked = PrimitiveArray::from_option_iter(
                (start..end).map(|i| (i + 1 != 3 * block).then_some(i64::from(i))),
            )
            .into_array();
            let data = [
                ("i8", column!(|_| i8::MIN)),
                ("i16", column!(|i| -i16::try_from(i).unwrap())),
                ("i32", column!(|i| i32::from(i) - 2048)),
                ("i64", column!(|i| i64::MIN + i64::from(i))),
                ("u8", column!(|_| u8::MAX)),
                ("u16", column!(|i| i / 3)),
                ("u32", column!(|i| u32::MAX - u32::from(i))),
                ("u64", column!(|i| u64::MAX - u64::from(i))),
                ("seam", column!(|i| u32::from(i % (2 * block)))),
                (
                    "late",
                    column!(|i| if i + 1 == 3 * block {
                        0_u64
                    } else {
                        u64::from(i)
                    }),
                ),
                ("masked", masked),
                ("real", column!(f64::from)),
            ];
            let names = data.each_ref().map(|(name, _)| name.to_string());
            let data = StructArray::from_fields(&data).unwrap().into_array();
            table.push(Batch::for_ordering(data, &names, ctx)?)?;
        }
        let before = memory.snapshot();
        let pressure = memory.reserve(before.limit_bytes - before.reserved_bytes)?;
        for key in 0..12 {
            for descending in [false, true] {
                let expected = match key {
                    0 | 4 => Some(false),
                    1 | 6 | 7 => Some(!descending),
                    2 | 3 => Some(descending),
                    5 if !descending => Some(false),
                    _ => None,
                };
                assert_eq!(
                    OrderedSubsequences::prove(&table, key, descending, ctx)?
                        .map(|proof| proof.reversed()),
                    expected,
                    "key {key}, descending {descending}"
                );
            }
        }
        assert_eq!(
            memory.snapshot().denied_reservations,
            before.denied_reservations
        );
        drop(pressure);
        token.cancel();
        let cancelled = OrderedSubsequences::prove(&table, 0, false, ctx);
        assert!(matches!(
            cancelled,
            Err(shardloom_core::ShardLoomError::Cancelled(_))
        ));
        cancelled.map(drop)
    });
    assert!(matches!(
        result,
        Err(shardloom_core::ShardLoomError::Cancelled(_))
    ));
    assert_eq!(memory.snapshot().reserved_bytes, 0);
}

#[test]
fn reversing_a_proved_order_borrows_the_original_source_coordinates() {
    for input in [
        Rows::Range { first: 4, len: 5 },
        Rows::Positions(&[4, 9, 11, 22, 101]),
        Rows::U16(&[4, 9, 11, 22, 101]),
        Rows::U32(&[4, 9, 11, 22, 65_536]),
    ] {
        let view = Ordinals::view(input, ExistingOrder::StrictReverse).unwrap();
        let reversed = view.rows();
        assert!(
            reversed
                .iter()
                .eq((0..input.len()).rev().map(|pos| input.at(pos)))
        );
        for start in 0..=input.len() {
            for end in start..=input.len() {
                let slice = reversed.slice(start..end);
                assert_eq!(slice.get(slice.len()), None);
                for pos in 0..slice.len() {
                    assert_eq!(slice.at(pos), input.at(input.len() - 1 - start - pos));
                }
                assert_eq!(slice.slice(0..0).get(0), None);
                if slice.len() > 1 {
                    assert_eq!(
                        slice.slice(1..slice.len()).get(0),
                        input.get(input.len() - 2 - start)
                    );
                }
            }
        }
    }
}

#[test]
fn a_reversed_prefix_with_equal_neighbors_does_not_prove_a_reverse_order() {
    for input in [[5, 4, 3, 2, 2], [8, 7, 7, 6, 5], [4, 4, 3, 2, 1]] {
        let mut rows = input;
        let outcome =
            sort_with_order_check(&mut rows, &CancellationToken::default(), true, |a, b| {
                Ok(a.cmp(&b))
            })
            .unwrap();
        assert_eq!(outcome, ExistingOrder::Disordered);
        assert!(rows.is_sorted());
    }
}
