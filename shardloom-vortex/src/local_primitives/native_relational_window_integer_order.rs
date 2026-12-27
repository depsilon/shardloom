//! Order already validated integer partitions in independent source ranges.
//! Every entry carries its original coordinate. Neither partition boundaries
//! nor peer groups are committed until the sorted runs have been joined.

use super::{
    Group, NativeExecutionContext, ReservedVec, Result, Window, failed, native_relational_order,
};
use crate::{
    local_primitives::{
        native_capacity::bytes,
        native_relational_batch::Table,
        native_relational_keys::{KeyColumn, ordinal},
        prepared_relational::ranges,
    },
    owned_buffers::optional_headroom,
    relational_query::VortexRelationalNullOrder as NullOrder,
};
use std::{cmp::Reverse, collections::BinaryHeap, ops::Range, sync::Arc};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct Entry {
    partition: i128,
    order: i128,
    row: usize,
}

type Head = Reverse<(Entry, usize)>;

#[derive(Clone, Copy)]
struct Keys {
    partition: usize,
    order: usize,
    descending: bool,
    null_order: i128,
}

impl Keys {
    fn bind(
        table: &Table,
        group: &Group,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let ([partition], [order]) = (&group.partition[..], &group.order[..]) else {
            return Ok(None);
        };
        for (_, batch) in table.batches() {
            context.check_cancelled()?;
            for key in [*partition, order.key] {
                if !matches!(batch.key_column(key), Some(KeyColumn::Numeric(owner)) if owner.is_integer() && owner.len() == batch.array.len())
                {
                    return Ok(None);
                }
            }
        }
        // Existing per-group validation has rejected implicit NULL placement.
        // Signed and unsigned integers, even after reversal, fit strictly
        // between these sentinels. Partition equality treats all NULLs alike.
        Ok(Some(Self {
            partition: *partition,
            order: order.key,
            descending: order.descending,
            null_order: if order.nulls == Some(NullOrder::First) {
                i128::MIN
            } else {
                i128::MAX
            },
        }))
    }

    fn run(
        self,
        table: &Table,
        range: Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ReservedVec<Entry>> {
        let mut run = ReservedVec::with_capacity(context.memory(), range.len())?;
        let mut next = range.start;
        while next < range.end {
            context.check_cancelled()?;
            let (batch, first) = table.locate_batch(next)?;
            let (Some(KeyColumn::Numeric(partition)), Some(KeyColumn::Numeric(order))) = (
                batch.key_column(self.partition),
                batch.key_column(self.order),
            ) else {
                return Err(failed("window integer order lost its validated keys"));
            };
            let partition = partition.bind_column();
            let order = order.bind_column();
            let count = (batch.array.len() - first).min(range.end - next);
            for local in first..first + count {
                if local.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let key = match ordinal(order, local)? {
                    None => self.null_order,
                    Some(value) if self.descending => -value,
                    Some(value) => value,
                };
                run.values.push(Entry {
                    partition: ordinal(partition, local)?.unwrap_or(i128::MIN),
                    order: key,
                    row: next,
                });
                next += 1;
            }
        }
        native_relational_order::sort(&mut run.values, context.cancellation(), |a, b| {
            Ok(a.cmp(&b))
        })?;
        Ok(run)
    }
}

struct Run {
    entries: ReservedVec<Entry>,
    next: usize,
}

fn merge(
    mut runs: ReservedVec<Run>,
    heads: ReservedVec<Head>,
    output: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let (mut heads, _credit) = heads.into_parts();
    for (index, run) in runs.values.iter().enumerate() {
        if let Some(&entry) = run.entries.values.first() {
            heads.push(Reverse((entry, index)));
        }
    }
    let mut heap = BinaryHeap::from(heads);
    for (i, row) in output.iter_mut().enumerate() {
        if i.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let mut top = heap
            .peek_mut()
            .ok_or_else(|| failed("window order lost a source range"))?;
        let Reverse((entry, index)) = *top;
        *row = entry.row;
        let run = &mut runs.values[index];
        run.next += 1;
        if let Some(&next) = run.entries.values.get(run.next) {
            *top = Reverse((next, index));
        } else {
            std::collections::binary_heap::PeekMut::pop(top);
        }
    }
    if !heap.is_empty() {
        return Err(failed("window order exceeded source cardinality"));
    }
    context.check_cancelled()
}

pub(super) fn try_order(
    window: &Window<'_>,
    group: &Group,
    output: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let rows = output.len();
    let Some(grant) = &window.grant else {
        return Ok(false);
    };
    if (rows as u64) < ranges::MIN_PARALLEL_ROWS || context.compute_lanes() < 2 {
        return Ok(false);
    }
    let Some(keys) = Keys::bind(&window.table, group, context)? else {
        return Ok(false);
    };
    // Every input row contributes exactly one entry, regardless of the
    // lane count. Only the run descriptors, merge heads and tasks scale.
    let budget = optional_headroom(context.memory()).saturating_sub(bytes::<Entry>(rows)?);
    let workspace = bytes::<Run>(1)?
        .saturating_add(bytes::<Head>(1)?)
        .saturating_add(4096);
    let Some(admission) = ranges::admit_with_budget(
        grant.session,
        rows as u64,
        rows,
        workspace,
        budget,
        1,
        context,
    )?
    else {
        return Ok(false);
    };
    let workers = admission.workers;
    let Some(mut runs) = ReservedVec::try_with_capacity(context.memory(), workers)? else {
        return Ok(false);
    };
    let Some(heads) = ReservedVec::try_with_capacity(context.memory(), workers)? else {
        return Ok(false);
    };
    let table = Arc::clone(&window.table);
    admission.run::<(), _, _>(
        grant.session,
        context,
        move |range, ctx, _| keys.run(&table, range, ctx),
        None,
        |entries| runs.push(Run { entries, next: 0 }),
    )?;
    merge(runs, heads, output, context)?;
    grant
        .operator_workers
        .set(grant.operator_workers.get().max(workers as u64));
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.window_integer_order_rows += rows as u64;
    });
    Ok(true)
}
