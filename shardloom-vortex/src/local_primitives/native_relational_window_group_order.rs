//! Stable native partition membership before partition-local ordering.

use super::{Group, Window, failed, native_relational_order};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec, native_local_selection::LocalSelection,
        native_relational_index::RowIndex,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::{Result, ShardLoomError};
use std::{cmp::Ordering, hash::Hasher};

#[path = "native_relational_window_integer_order.rs"]
mod integer_order;

#[cfg(test)]
#[path = "native_relational_window_partition_tests.rs"]
mod tests;

#[derive(Clone, Copy)]
struct Partition {
    entry: usize,
    first: usize,
}

struct Partitions {
    groups: ReservedVec<Partition>,
    offsets: ReservedVec<usize>,
    membership: LocalSelection,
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
                    context.check_cancelled()?;
                    if group
                        .order
                        .iter()
                        .all(|key| key.nulls.is_some() || batch.key_always_present(key.key))
                    {
                        continue;
                    }
                    for row in 0..batch.array.len() {
                        let ordinal = start + row;
                        if ordinal.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        for key in &group.order {
                            #[cfg(all(test, debug_assertions))]
                            if key.nulls.is_none() {
                                super::super::native_relational_observation::record(|counts| {
                                    counts.window_null_checks += 1;
                                });
                            }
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
fn sorted_partitions(
    window: &Window<'_>,
    group: &Group,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Partitions>> {
    let denied_before = context.memory().snapshot().denied_reservations;
    let mut partitions = match collect(window, group, context) {
        Ok(partitions) => partitions,
        Err(ShardLoomError::MemoryReservationDenied(_))
            if context.memory().snapshot().denied_reservations > denied_before =>
        {
            // Collection has not changed the original ordinal workspace. Its
            // temporary leases drop before the original native sort is used.
            context.check_cancelled()?;
            return Ok(None);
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
    Ok(Some(partitions))
}

fn reorder(
    window: &Window<'_>,
    group: &Group,
    ordinals: &mut ReservedVec<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if group.partition.is_empty() {
        return native_relational_order::order_ranges(
            &window.table,
            group
                .order
                .iter()
                .map(|key| native_relational_order::OrderColumn {
                    slot: key.key,
                    descending: key.descending,
                    nulls: key.nulls,
                }),
            &mut ordinals.values,
            window
                .grant
                .as_ref()
                .map(|grant| native_relational_order::Grant {
                    session: grant.session,
                    operator_workers: grant.operator_workers,
                }),
            context,
        );
    }
    reorder_partitions(window, group, ordinals, context)
}

fn reorder_partitions(
    window: &Window<'_>,
    group: &Group,
    ordinals: &mut ReservedVec<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    if ordinals.values.len() < 2 {
        return Ok(false);
    }
    // Admission failure must leave the entire original permutation
    // available to the shared sort.
    debug_assert!(ordinals.values.iter().copied().eq(0..window.table.rows()));
    if integer_order::try_order(window, group, &mut ordinals.values, context)? {
        return Ok(true);
    }
    let Some(partitions) = sorted_partitions(window, group, context)? else {
        return Ok(false);
    };
    let Partitions {
        groups,
        mut offsets,
        membership,
    } = partitions;
    let end = start_offsets(&groups.values, &mut offsets.values, context)?;
    debug_assert_eq!(end, ordinals.values.len());
    // A source in strictly opposite order can scatter backwards into the
    // same destination. Every other input keeps its original tie breaker.
    let proof = match &group.order[..] {
        [key] if groups.values.len() < ordinals.values.len() => {
            native_relational_order::OrderedSubsequences::prove(
                &window.table,
                key.key,
                key.descending,
                context,
            )?
        }
        _ => None,
    };
    // A stable global order also orders each partition's subsequence.
    // Reuse the charged membership for destinations after the proof.
    if proof.is_none()
        && let [key] = &group.order[..]
        && groups.values.len() < ordinals.values.len()
        && native_relational_order::counting_sort(
            &window.table,
            key.key,
            key.descending,
            key.nulls,
            &mut ordinals.values,
            context,
        )?
    {
        scatter_ranked(
            &mut ordinals.values,
            membership,
            &mut offsets.values,
            context,
        )?;
        return Ok(true);
    }
    let reverse = proof
        .as_ref()
        .is_some_and(native_relational_order::OrderedSubsequences::reversed);
    scatter_source(
        &mut ordinals.values,
        membership.rows(),
        &mut offsets.values,
        reverse,
        context,
    )?;
    drop(membership);
    let mut start = 0;
    for part in &groups.values {
        context.check_cancelled()?;
        // Each cursor now points one past its last member.
        let end = offsets.values[part.entry];
        if end - start > 1 {
            if let Some(proof) = &proof {
                proof.record(end - start, context)?;
            } else {
                native_relational_order::sort_with_order_evidence(
                    &mut ordinals.values[start..end],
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
        start = end;
    }
    debug_assert_eq!(start, ordinals.values.len());
    context.check_cancelled()?;
    Ok(true)
}

fn start_offsets(
    groups: &[Partition],
    offsets: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<usize> {
    // Move from counts to write cursors in lexicographic partition order.
    // A stable scatter keeps original ordinals as the tie breaker without
    // a second row pointer or a linked-list allocation per duplicate.
    let mut base = 0;
    for (i, part) in groups.iter().enumerate() {
        if i.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let offset = &mut offsets[part.entry];
        let count = *offset;
        *offset = base;
        base += count;
    }
    Ok(base)
}

fn scatter_source(
    ordinals: &mut [usize],
    entries: native_relational_order::Rows<'_>,
    offsets: &mut [usize],
    reverse: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    for position in 0..entries.len() {
        if position.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let row = if reverse {
            entries.len() - 1 - position
        } else {
            position
        };
        let cursor = &mut offsets[entries.at(row)];
        ordinals[*cursor] = row;
        *cursor += 1;
    }
    Ok(())
}

fn scatter_ranked(
    rows: &mut [usize],
    mut destinations: LocalSelection,
    offsets: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    // Each source row is visited once, so its membership can become
    // its destination as soon as we have advanced the group's cursor.
    for (index, &row) in rows.iter().enumerate() {
        if index.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let cursor = &mut offsets[destinations.rows().at(row)];
        destinations.replace_position(row, *cursor)?;
        *cursor += 1;
    }
    for (row, position) in destinations.rows().iter().enumerate() {
        if row.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        rows[position] = row;
    }
    context.check_cancelled()?;
    Ok(())
}

fn collect(
    window: &Window<'_>,
    group: &Group,
    context: &NativeExecutionContext<'_>,
) -> Result<Partitions> {
    let mut index = RowIndex::new(context.memory())?;
    let mut groups = ReservedVec::new(context.memory())?;
    let mut offsets = ReservedVec::new(context.memory())?;
    // Each entry is a distinct group's insertion index, at most rows - 1.
    // Bind the physical width before allocating or publishing any group.
    let mut membership = LocalSelection::new(window.table.rows(), context)?;
    for (start, batch) in window.table.batches() {
        context.check_cancelled()?;
        // Directory positions and dictionary codes are local to one batch.
        // The exact index, in contrast, owns identities across all batches.
        let mut cache = batch.projected_key_cache(&group.partition, context)?;
        for local in 0..batch.array.len() {
            let row = start + local;
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let probe = cache
                .as_ref()
                .map(|cache| cache.probe(local))
                .transpose()?
                .flatten();
            let entry = if let Some(hit) = probe
                && let Some(entry) = hit.group()
            {
                entry
            } else {
                let mut hash = rustc_hash::FxHasher::default();
                for &key in &group.partition {
                    if let Some(value) = batch.hash_key(local, key)? {
                        hash.write_u8(1);
                        hash.write_u64(value);
                    } else {
                        hash.write_u8(0);
                    }
                }
                let (entry, _) = index
                    .prepare_insert(hash.finish(), context.cancellation(), |old| {
                        Ok(window.compare_partition(group, old, row)? == Ordering::Equal)
                    })?
                    .insert_unique(row, |entry| {
                        groups.push(Partition { entry, first: row })?;
                        offsets.push(0)
                    })?;
                if let (Some(cache), Some(probe)) = (&mut cache, probe) {
                    cache.insert(probe, entry);
                }
                entry
            };
            offsets.values[entry] += 1;
            debug_assert_eq!(membership.len(), row);
            membership.push(entry)?;
        }
    }
    Ok(Partitions {
        groups,
        offsets,
        membership,
    })
}
