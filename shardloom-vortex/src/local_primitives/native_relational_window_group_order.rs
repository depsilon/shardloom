//! Stable native partition membership before partition-local ordering.

use super::{Group, Window, failed, native_relational_order};
use crate::{
    local_primitives::{native_capacity::ReservedVec, native_relational_index::RowIndex},
    resident_session::NativeExecutionContext,
};
use shardloom_core::{Result, ShardLoomError};
use std::{cmp::Ordering, hash::Hasher};

#[cfg(test)]
#[path = "native_relational_window_partition_tests.rs"]
mod tests;

#[derive(Clone, Copy)]
struct Partition {
    entry: usize,
    first: usize,
}

struct Partitions {
    index: RowIndex,
    groups: ReservedVec<Partition>,
}

pub(super) fn order(
    window: &Window<'_>,
    group: &Group,
    comparison_domains_prevalidated: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<native_relational_order::Ordinals<'static>> {
    // build() already checked the key domain. Preserve the full per-group
    // NULL check before inspecting source order, including late failures.
    native_relational_order::order_source(
        native_relational_order::Rows::all(window.table.rows()),
        context,
        || {
            if group.order.iter().any(|key| key.nulls.is_none()) {
                for (start, batch) in window.table.batches() {
                    for row in 0..batch.array.len() {
                        let ordinal = start + row;
                        if ordinal.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        for key in &group.order {
                            if key.nulls.is_none() && batch.key_is_null(row, key.key)? {
                                return Err(failed(
                                    "window ORDER BY requires explicit NULLS FIRST or NULLS LAST for null values",
                                ));
                            }
                        }
                    }
                }
            }
            Ok(comparison_domains_prevalidated)
        },
        |left, right| window.compare_row(group, left, right),
        |ordinals| reorder(window, group, ordinals, context),
    )
}

/// Keys and NULLs are validated. The complete source order check found disorder.
/// Temporary membership is retired before the caller starts frame evaluation.
fn reorder(
    window: &Window<'_>,
    group: &Group,
    ordinals: &mut ReservedVec<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if group.partition.is_empty() || ordinals.values.len() < 2 {
        return Ok(false);
    }
    let denied_before = context.memory().snapshot().denied_reservations;
    let mut partitions = match collect(window, group, &ordinals.values, context) {
        Ok(partitions) => partitions,
        Err(ShardLoomError::InvalidOperation(message))
            if message.starts_with("memory reservation denied:")
                && context.memory().snapshot().denied_reservations > denied_before =>
        {
            // Collection has not changed the original ordinal workspace. Its
            // temporary leases drop before the original native sort is used.
            context.check_cancelled()?;
            return Ok(false);
        }
        Err(error) => return Err(error),
    };
    native_relational_order::sort_with_order_evidence(
        &mut partitions.groups.values,
        context,
        true,
        |left, right| {
            Ok(window
                .compare_partition(group, left.first, right.first)?
                .then(left.first.cmp(&right.first)))
        },
    )?;
    let expected = ordinals.values.len();
    ordinals.values.clear();
    for partition in &partitions.groups.values {
        context.check_cancelled()?;
        let start = ordinals.values.len();
        for row in partitions.index.rows(partition.entry)? {
            if ordinals.values.len().is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            // The original workspace already reserves every input ordinal.
            // Exact membership emits each one once, preserving source ties.
            ordinals.values.push(row);
        }
        if ordinals.values.len() - start > 1 {
            native_relational_order::sort_with_order_evidence(
                &mut ordinals.values[start..],
                context,
                true,
                |left, right| {
                    Ok(window
                        .compare_order(group, left, right)?
                        .then(left.cmp(&right)))
                },
            )?;
        }
    }
    debug_assert_eq!(ordinals.values.len(), expected);
    context.check_cancelled()?;
    Ok(true)
}

fn collect(
    window: &Window<'_>,
    group: &Group,
    ordinals: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<Partitions> {
    let mut index = RowIndex::new(context.memory())?;
    let mut groups = ReservedVec::new(context.memory())?;
    for &row in ordinals {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let (batch, local) = window.table.locate_batch(row)?;
        let mut hash = rustc_hash::FxHasher::default();
        for &key in &group.partition {
            if let Some(value) = batch.hash_key(local, key)? {
                hash.write_u8(1);
                hash.write_u64(value);
            } else {
                hash.write_u8(0);
            }
        }
        let entry = index.insert(hash.finish(), row, context.cancellation(), |old| {
            Ok(window.compare_partition(group, old, row)? == Ordering::Equal)
        })?;
        if entry == groups.values.len() {
            groups.push(Partition { entry, first: row })?;
        }
    }
    Ok(Partitions { index, groups })
}
