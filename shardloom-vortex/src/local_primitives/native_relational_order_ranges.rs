// SPDX-License-Identifier: Apache-2.0
//! Order validated, immutable keys under the existing range grant. The
//! permutation is the only destination. Payloads never travel with the runs.

use super::{OrderColumn, counting_sort, native_order};
use crate::{
    local_primitives::{
        native_capacity::{ReservedVec, bytes},
        native_relational_batch::{Table, failed},
        prepared_relational::ranges,
    },
    owned_buffers::optional_headroom,
    resident_session::{NativeExecutionContext, ResidentVortexSession},
};
use shardloom_core::Result;
use std::{cell::Cell, cmp::Ordering, sync::Arc};

pub(in crate::local_primitives) struct Grant<'a> {
    pub(in crate::local_primitives) session: &'a ResidentVortexSession,
    pub(in crate::local_primitives) operator_workers: &'a Cell<u64>,
}

/// Called by `order_source` only after validating the domain, checking every
/// key and NULL policy, and ruling out an ordered view in either direction.
/// A decline leaves the input permutation intact for the original comparator.
pub(in crate::local_primitives) fn order_ranges(
    table: &Arc<Table>,
    keys: impl ExactSizeIterator<Item = OrderColumn> + Clone,
    rows: &mut [usize],
    grant: Option<Grant<'_>>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if keys.len() == 1
        && let Some(key) = keys.clone().next()
        && counting_sort(table, key.slot, key.descending, key.nulls, rows, context)?
    {
        return Ok(true);
    }
    let Some(grant) = grant else { return Ok(false) };
    if keys.len() == 0
        || (rows.len() as u64) < ranges::MIN_PARALLEL_ROWS
        || context.compute_lanes() < 2
        || rows.len() != table.rows()
    {
        return Ok(false);
    }
    // One ordinal per row across all runs. Account for the complete set
    // before dispatch, since no run can be released until its last winner.
    let shared = bytes::<usize>(rows.len())?.saturating_add(bytes::<OrderColumn>(keys.len())?);
    let per_lane = bytes::<Run>(1)?.saturating_add(bytes::<usize>(1)?);
    let budget = ranges::Budget::bounded(shared, per_lane, optional_headroom(context.memory()));
    let Some(plan) = budget.admit(grant.session, rows.len() as u64, rows.len(), 1, context)? else {
        return Ok(false);
    };
    let lanes = plan.workers;
    let mut columns = ReservedVec::with_capacity(context.memory(), keys.len())?;
    columns.values.extend(keys);
    let order = Arc::new(Order {
        table: Arc::clone(table),
        columns,
    });
    let mut runs = ReservedVec::<Run>::with_capacity(context.memory(), lanes)?;
    let job = Arc::clone(&order);
    plan.run::<(), _, _>(
        grant.session,
        context,
        move |range, worker, _| {
            let mut positions = ReservedVec::with_capacity(worker.memory(), range.len())?;
            for i in range {
                if i.is_multiple_of(1024) {
                    worker.check_cancelled()?;
                }
                positions.values.push(i);
            }
            super::sort(&mut positions.values, worker.cancellation(), |a, b| {
                job.compare(a, b)
            })?;
            Ok(Run { positions, next: 0 })
        },
        None,
        |run| runs.push(run),
    )?;
    if runs.values.len() != lanes || runs.values.iter().any(|r| r.positions.values.is_empty()) {
        return Err(failed("ordering did not return every admitted range"));
    }
    merge(rows, &mut runs.values, &order, context)?;
    grant
        .operator_workers
        .set(grant.operator_workers.get().max(lanes as u64));
    Ok(true)
}

struct Order {
    table: Arc<Table>,
    columns: ReservedVec<OrderColumn>,
}

impl Order {
    fn compare(&self, a: usize, b: usize) -> Result<Ordering> {
        let pair = self.table.pair(a, b)?;
        for key in &self.columns.values {
            let cmp = pair.ordered(key.slot, key.descending, key.nulls)?;
            if !cmp.is_eq() {
                return Ok(cmp);
            }
        }
        // Always use the original source coordinate, including descending
        // keys and equal NULLs on opposite sides of a worker boundary.
        Ok(a.cmp(&b))
    }
}

struct Run {
    positions: ReservedVec<usize>,
    next: usize,
}

impl Run {
    fn head(&self) -> usize {
        self.positions.values[self.next]
    }
}

fn merge(
    rows: &mut [usize],
    runs: &mut [Run],
    order: &Order,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    // The shared heap retains the greatest element. Reverse the complete
    // comparator, including ordinal ties, to publish the least head first.
    let mut heads = ReservedVec::with_capacity(context.memory(), runs.len())?;
    heads.values.extend(0..runs.len());
    let mut comparisons = 0usize;
    let mut repair = |heads: &mut [usize], root, runs: &[Run]| {
        native_order::sift(heads, root, &mut |a, b| {
            if comparisons.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            comparisons = comparisons.wrapping_add(1);
            order.compare(runs[b].head(), runs[a].head())
        })
    };
    for root in (0..heads.values.len() / 2).rev() {
        repair(&mut heads.values, root, runs)?;
    }
    for (i, row) in rows.iter_mut().enumerate() {
        if i.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let run = &mut runs[*heads
            .values
            .first()
            .ok_or_else(|| failed("ordered range ended early"))?];
        *row = run.head();
        run.next += 1;
        if run.next == run.positions.values.len() {
            heads.values.swap_remove(0);
        }
        repair(&mut heads.values, 0, runs)?;
    }
    if !heads.values.is_empty() {
        return Err(failed("ordered range exceeded its destination"));
    }
    context.check_cancelled()
}
