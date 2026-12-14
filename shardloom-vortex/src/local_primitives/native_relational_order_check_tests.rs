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
fn reversing_a_proved_order_borrows_the_original_source_coordinates() {
    for input in [
        Rows::Range { first: 4, len: 5 },
        Rows::Positions(&[4, 9, 11, 22, 101]),
        Rows::Compact(&[4, 9, 11, 22, 101]),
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
