//! Fallible, cancellable ordinal ordering with no auxiliary allocation.

use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use std::cmp::Ordering;

#[path = "native_relational_order_source.rs"]
mod source;
pub(super) use source::{Ordinals, Rows, order_source, order_with_view};

pub(super) fn compare_key(
    descending: bool,
    nulls: Option<crate::relational_query::VortexRelationalNullOrder>,
    left_null: bool,
    right_null: bool,
    compare: impl FnOnce() -> Result<Ordering>,
) -> Result<Ordering> {
    let values = if left_null || right_null {
        Ordering::Equal
    } else {
        compare()?
    };
    Ok(nulls
        .unwrap_or(crate::relational_query::VortexRelationalNullOrder::Last)
        .compare(descending, left_null, right_null, || values))
}

#[cfg(test)]
#[path = "native_relational_order_check_tests.rs"]
mod order_check_tests;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum ExistingOrder {
    Preserved,
    StrictReverse,
    UnprovenDomain,
    Disordered,
}

/// Record the result only after the original comparison/ordering path completes.
pub(super) fn sort_with_order_evidence<T: Copy>(
    rows: &mut [T],
    context: &crate::resident_session::NativeExecutionContext<'_>,
    comparisons_prevalidated: bool,
    compare: impl FnMut(T, T) -> Result<Ordering>,
) -> Result<ExistingOrder> {
    let outcome = sort_with_order_check(
        rows,
        context.cancellation(),
        comparisons_prevalidated,
        compare,
    )?;
    record_order(context, outcome, rows.len())?;
    Ok(outcome)
}

fn record_order(
    context: &crate::resident_session::NativeExecutionContext<'_>,
    outcome: ExistingOrder,
    rows: usize,
) -> Result<()> {
    use shardloom_core::native_io_decisions::{
        NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
    };
    let (outcome, reason) = match outcome {
        ExistingOrder::Preserved => (
            NativeIoDecisionOutcome::Executed,
            NativeIoDecisionReason::ValidatedExistingOrder,
        ),
        ExistingOrder::UnprovenDomain => (
            NativeIoDecisionOutcome::Declined,
            NativeIoDecisionReason::UnprovenComparisonDomain,
        ),
        // A reversed view still declined reuse of the original order.
        ExistingOrder::StrictReverse | ExistingOrder::Disordered => (
            NativeIoDecisionOutcome::Declined,
            NativeIoDecisionReason::ObservedDisorder,
        ),
    };
    context.record_capability_decision(
        NativeIoCapability::ExistingOrder,
        outcome,
        reason,
        NativeIoObservedWork {
            input_rows: Some(rows as u64),
            ..NativeIoObservedWork::default()
        },
    )
}

/// Check unchanged ordinals only after the caller has validated every compared
/// value and established an infallible comparison domain. An unproven domain
/// goes straight to the original heap, preserving its comparison/error order.
pub(super) fn sort_with_order_check<T: Copy>(
    rows: &mut [T],
    cancellation: &CancellationToken,
    comparisons_prevalidated: bool,
    mut compare: impl FnMut(T, T) -> Result<Ordering>,
) -> Result<ExistingOrder> {
    let outcome = classify_order(
        rows.iter().copied(),
        cancellation,
        comparisons_prevalidated,
        &mut compare,
    )?;
    match outcome {
        ExistingOrder::Preserved => {}
        ExistingOrder::StrictReverse => {
            for i in 0..rows.len() / 2 {
                if i.is_multiple_of(1024) {
                    cancellation.check()?;
                }
                rows.swap(i, rows.len() - 1 - i);
            }
            cancellation.check()?;
        }
        ExistingOrder::UnprovenDomain | ExistingOrder::Disordered => {
            sort(rows, cancellation, compare)?;
        }
    }
    Ok(outcome)
}

fn classify_order<T: Copy>(
    mut rows: impl ExactSizeIterator<Item = T>,
    cancellation: &CancellationToken,
    comparisons_prevalidated: bool,
    mut compare: impl FnMut(T, T) -> Result<Ordering>,
) -> Result<ExistingOrder> {
    if !comparisons_prevalidated {
        return Ok(ExistingOrder::UnprovenDomain);
    }
    cancellation.check()?;
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| counts.order_checks += 1);
    #[cfg(all(test, debug_assertions))]
    let count = rows.len();
    let mut reverse = false;
    if let Some(mut previous) = rows.next() {
        for (index, current) in rows.enumerate() {
            if index.is_multiple_of(1024) {
                cancellation.check()?;
            }
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.order_check_comparisons += 1;
            });
            // The complete comparator includes the owner's stable tie
            // rule. Equality never proves that reversing the rows is safe.
            let descends = compare(previous, current)?.is_gt();
            if index == 0 {
                reverse = descends;
            } else if reverse != descends {
                return Ok(ExistingOrder::Disordered);
            }
            previous = current;
        }
    }
    cancellation.check()?;
    if reverse {
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.strict_reverse_orders += 1;
            counts.strict_reverse_rows += count as u64;
        });
        return Ok(ExistingOrder::StrictReverse);
    }
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| {
        counts.ordered_input_sorts += 1;
        counts.ordered_input_rows += count as u64;
    });
    Ok(ExistingOrder::Preserved)
}

/// Heap ordering is unstable; callers include source ordinals as the final key
/// when stable ties are required. Errors stop before any sorted output is used.
pub(super) fn sort<T: Copy>(
    rows: &mut [T],
    cancellation: &CancellationToken,
    mut compare: impl FnMut(T, T) -> Result<Ordering>,
) -> Result<()> {
    cancellation.check()?;
    #[cfg(all(test, debug_assertions))]
    super::native_relational_observation::record(|counts| counts.order_heap_sorts += 1);
    let mut comparisons = 0usize;
    let mut compare = |left, right| {
        if comparisons.is_multiple_of(1024) {
            cancellation.check()?;
        }
        comparisons = comparisons.wrapping_add(1);
        compare(left, right)
    };
    for root in (0..rows.len() / 2).rev() {
        sift(rows, root, &mut compare)?;
    }
    for end in (1..rows.len()).rev() {
        rows.swap(0, end);
        sift(&mut rows[..end], 0, &mut compare)?;
    }
    cancellation.check()
}

fn sift<T: Copy>(
    rows: &mut [T],
    mut root: usize,
    compare: &mut impl FnMut(T, T) -> Result<Ordering>,
) -> Result<()> {
    // A node has a child exactly while root < floor(len / 2). This also
    // establishes the bounds for 2 * root + 1 without saturating arithmetic.
    while root < rows.len() / 2 {
        let mut child = root * 2 + 1;
        if child + 1 < rows.len() && compare(rows[child], rows[child + 1])?.is_lt() {
            child += 1;
        }
        if !compare(rows[root], rows[child])?.is_lt() {
            break;
        }
        rows.swap(root, child);
        root = child;
    }
    Ok(())
}

/// Reuse the same fallible heap for a prefix of an already validated row
/// domain. `rows` initially contains ordinals 0..K. Only those K slots are
/// retained; the caller's comparator includes stable source ordinals.
pub(super) fn select_prefix(
    rows: &mut [usize],
    total_rows: usize,
    cancellation: &CancellationToken,
    compare: impl FnMut(usize, usize) -> Result<Ordering>,
) -> Result<()> {
    cancellation.check()?;
    if rows.len() > total_rows {
        return Err(super::native_relational_batch::failed(
            "ordering prefix exceeds its source domain",
        ));
    }
    select_prefix_from(rows, rows.len()..total_rows, cancellation, compare)
}

/// The caller supplies the initial K entries and every remaining candidate in
/// source order. Entries may carry borrowed row locations; the heap retains
/// exactly K entries and uses the same comparison/cancellation order as ordinals.
pub(super) fn select_prefix_from<T: Copy>(
    rows: &mut [T],
    candidates: impl Iterator<Item = T>,
    cancellation: &CancellationToken,
    mut compare: impl FnMut(T, T) -> Result<Ordering>,
) -> Result<()> {
    cancellation.check()?;
    if rows.is_empty() {
        return Ok(());
    }
    let mut comparisons = 0usize;
    let mut compare = |left, right| {
        if comparisons.is_multiple_of(1024) {
            cancellation.check()?;
        }
        comparisons = comparisons.wrapping_add(1);
        compare(left, right)
    };
    for root in (0..rows.len() / 2).rev() {
        sift(rows, root, &mut compare)?;
    }
    for row in candidates {
        if compare(row, rows[0])?.is_lt() {
            rows[0] = row;
            sift(rows, 0, &mut compare)?;
        }
    }
    sort(rows, cancellation, compare)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_relational_order_prefix_matches_full_stable_order_and_propagates_failures() {
        for length in [0, 1, 2, 3, 31, 1024, 4097] {
            let mut expected: Vec<_> = (0..length).collect();
            expected.sort_by_key(|row| (row % 17, *row));
            for cap in [0, 1, 2, 5, 31, 257, length] {
                let cap = cap.min(length);
                let mut rows: Vec<_> = (0..cap).collect();
                select_prefix(&mut rows, length, &CancellationToken::default(), |a, b| {
                    Ok((a % 17, a).cmp(&(b % 17, b)))
                })
                .unwrap();
                assert_eq!(rows, expected[..cap]);
            }
        }
        let mut rows: Vec<_> = (0..5).collect();
        let mut calls = 0;
        assert!(
            select_prefix(&mut rows, 4097, &CancellationToken::default(), |a, b| {
                calls += 1;
                if calls == 10 {
                    return Err(super::super::native_relational_batch::failed(
                        "comparison failed",
                    ));
                }
                Ok(a.cmp(&b))
            })
            .is_err()
        );
        assert_eq!(calls, 10);
        let cancel = CancellationToken::default();
        let mut calls = 0;
        assert!(
            select_prefix(&mut rows, 4097, &cancel, |a, b| {
                calls += 1;
                cancel.cancel();
                Ok(a.cmp(&b))
            })
            .is_err()
        );
        assert!(calls <= 1024);
    }

    #[test]
    fn native_relational_order_matches_total_order_and_propagates_comparison_failure_and_cancel() {
        for length in [0, 1, 2, 3, 31, 1024, 4097] {
            let mut rows = (0..length).rev().collect::<Vec<_>>();
            let mut expected = rows.clone();
            expected.sort_by_key(|row| (row % 17, *row));
            sort(&mut rows, &CancellationToken::default(), |a, b| {
                Ok((a % 17, a).cmp(&(b % 17, b)))
            })
            .unwrap();
            assert_eq!(rows, expected);
        }
        let mut rows: Vec<_> = (0..4097).collect();
        let mut calls = 0;
        assert!(
            sort(&mut rows, &CancellationToken::default(), |a, b| {
                calls += 1;
                if calls == 10 {
                    return Err(super::super::native_relational_batch::failed(
                        "comparison failed",
                    ));
                }
                Ok(a.cmp(&b))
            })
            .is_err()
        );
        assert_eq!(calls, 10);
        let cancel = CancellationToken::default();
        let mut calls = 0;
        assert!(
            sort(&mut rows, &cancel, |a, b| {
                calls += 1;
                cancel.cancel();
                Ok(a.cmp(&b))
            })
            .is_err()
        );
        assert!(calls <= 1024);
    }
}
