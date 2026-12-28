//! Stable prefix selection over borrowed source positions. Storage belongs
//! to the caller. Only the final owner needs to sort the surviving positions.

use shardloom_core::Result;
use shardloom_exec::compute_pool::CancellationToken;
use std::cmp::Ordering;

pub(super) const MAX_PREFIX: usize = 16_384;

pub(super) fn bounded_prefix(cap: usize, rows: usize) -> bool {
    cap <= MAX_PREFIX && cap <= rows / 4
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Finish {
    Retain,
    Sort,
}

pub(super) fn sift<T: Copy>(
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

/// Offer an already evaluated value to a bounded order. The evicted
/// entry can lend its storage to the caller's next result.
fn replace_worst<T: Copy>(
    rows: &mut [T],
    row: T,
    compare: &mut impl FnMut(T, T) -> Result<Ordering>,
) -> Result<T> {
    if !compare(row, rows[0])?.is_lt() {
        return Ok(row);
    }
    let old = std::mem::replace(&mut rows[0], row);
    sift(rows, 0, compare)?;
    Ok(old)
}

/// Incremental producers lend one candidate at a time. The caller has
/// already reserved the entire heap. A single offer visits at most its
/// height and the producer checks cancellation between bounded writes.
pub(super) fn offer<T: Copy>(
    rows: &mut Vec<T>,
    limit: usize,
    row: T,
    mut compare: impl FnMut(T, T) -> Result<Ordering>,
) -> Result<Option<T>> {
    debug_assert!(limit != 0 && rows.capacity() >= limit && rows.len() <= limit);
    if rows.len() == limit {
        return replace_worst(rows, row, &mut compare).map(Some);
    }
    let mut child = rows.len();
    rows.push(row);
    while child != 0 {
        let parent = (child - 1) / 2;
        if !compare(rows[parent], rows[child])?.is_lt() {
            break;
        }
        rows.swap(parent, child);
        child = parent;
    }
    Ok(None)
}

/// The caller supplies the initial K entries and every remaining candidate in
/// source order. Entries may carry borrowed row locations; the heap retains
/// exactly K entries and uses the same comparison/cancellation order as ordinals.
pub(super) fn select<T: Copy>(
    rows: &mut [T],
    candidates: impl Iterator<Item = T>,
    cancellation: &CancellationToken,
    finish: Finish,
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
        replace_worst(rows, row, &mut compare)?;
    }
    if finish == Finish::Sort {
        // The retained positions already form a heap.
        for end in (1..rows.len()).rev() {
            rows.swap(0, end);
            sift(&mut rows[..end], 0, &mut compare)?;
        }
    }
    cancellation.check()
}
