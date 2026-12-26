//! Borrow numeric and temporal keys and K row locations after complete ordinary validation.
//! Payload ownership, gathering and the shared stable heap remain unchanged.

use super::{Batch, NativeExecutionContext, Ordering, Result, Sort, failed};
use crate::local_primitives::{
    aggregate_dense_pages::try_allocate,
    native_capacity::bytes,
    native_numeric_owner::{BoundNumericColumn, NativeNumericOwner},
    native_order,
    native_relational_batch::RowPair,
    native_relational_keys::KeyColumn,
    native_relational_order,
};
use vortex::array::match_each_integer_ptype;

/// The first batch is an already sorted, independently held prefix. Its
/// worst key is a safe bound even if intervening pages have better candidates.
/// For ties on the leading key compare the remaining keys at their
/// original coordinates. Complete ties lose by stable encounter order.
pub(super) fn outside_prefix(
    sort: &Sort<'_>,
    page: &Batch,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let Some((_, prefix)) = sort.table.batches().next() else {
        return Ok(false);
    };
    let Some(order) = sort.spec.keys.first() else {
        return Ok(false);
    };
    let (Some(KeyColumn::Numeric(held)), Some(KeyColumn::Numeric(values))) =
        (prefix.key_column(0), page.key_column(0))
    else {
        return Ok(false);
    };
    if !values.is_integer()
        || !values.all_valid()
        || !held.all_valid()
        || held.len() != prefix.array.len()
        || values.len() != page.array.len()
    {
        return Ok(false);
    }
    for key in 0..sort.spec.keys.len() {
        if !prefix.key(key)?.same_flat_order_domain(page.key(key)?) {
            return Ok(false);
        }
    }
    let later_keys = &sort.spec.keys[1..];
    // Bound secondary work. Conditional text, float and nested comparisons
    // retain the original heap order, as do tie-heavy integer blocks.
    let exact = (1..sort.spec.keys.len()).all(|index| {
        matches!(page.key_column(index), Some(KeyColumn::Numeric(column)) if column.is_integer())
    });
    match_each_integer_ptype!(values.ptype(), |T| {
        let Some(&bound) = held.primitive().as_slice::<T>().last() else {
            return Ok(false);
        };
        for (block_index, block) in values.primitive().as_slice::<T>().chunks(1024).enumerate() {
            context.check_cancelled()?;
            let best = if order.descending {
                block.iter().max().map(|v| bound.cmp(v))
            } else {
                block.iter().min().map(|v| v.cmp(&bound))
            };
            if best == Some(Ordering::Less) {
                return Ok(false);
            }
            if best == Some(Ordering::Equal) && !later_keys.is_empty() {
                let mut ties = 0;
                for (at, &value) in block.iter().enumerate() {
                    if value == bound {
                        if !exact || ties == 16 {
                            return Ok(false);
                        }
                        ties += 1;
                        let pair =
                            RowPair::new(page, block_index * 1024 + at, prefix, held.len() - 1);
                        if beats_boundary(&pair, later_keys)? {
                            return Ok(false);
                        }
                    }
                }
            }
        }
    });
    Ok(true)
}

fn beats_boundary(
    pair: &RowPair<'_>,
    later: &[crate::relational_query::VortexRelationalOrderKey],
) -> Result<bool> {
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.sort_boundary_ties_checked += 1;
    });
    for (offset, key) in later.iter().enumerate() {
        let order = pair.ordered(offset + 1, key.descending, key.nulls)?;
        if order != Ordering::Equal {
            return Ok(order.is_lt());
        }
    }
    Ok(false)
}

#[derive(Clone, Copy)]
struct Row {
    ordinal: usize,
    key_base: usize,
    local: usize,
}

/// `Sort::build` has validated each key, including restricted clock times.
/// Temporal values are comparable as signed ticks only inside one order
/// domain. The admission loop checks that domain before borrowing storage.
fn owner(key: &KeyColumn) -> Option<&NativeNumericOwner> {
    match key {
        KeyColumn::Numeric(column)
        | KeyColumn::Date(column)
        | KeyColumn::Timestamp(column)
        | KeyColumn::Temporal { values: column, .. } => Some(column),
        _ => None,
    }
}

/// Return false before changing ordinals if this optional representation is not
/// admitted. All views borrow the Sort, and both leases end before payload gather.
pub(super) fn try_prefix(
    sort: &Sort<'_>,
    ordinals: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    context.check_cancelled()?;
    let width = sort.spec.keys.len();
    if ordinals.is_empty() || ordinals.len() > native_order::MAX_PREFIX || width == 0 {
        return Ok(false);
    }
    let Some((_, first)) = sort.table.batches().next() else {
        return Ok(false);
    };
    // Mixed types retain exact general comparisons and their original failures.
    // This admission reads only already prepared metadata, never input values.
    for (_, batch) in sort.table.batches() {
        context.check_cancelled()?;
        for index in 0..width {
            let key = batch.key(index)?;
            if owner(key).is_none() || !key.same_flat_order_domain(first.key(index)?) {
                return Ok(false);
            }
        }
    }
    let key_count = sort
        .table
        .batches()
        .len()
        .checked_mul(width)
        .ok_or_else(|| failed("bound ordering key count overflow"))?;
    let required = bytes::<BoundNumericColumn<'_>>(key_count)?
        .checked_add(bytes::<Row>(ordinals.len())?)
        .ok_or_else(|| failed("bound ordering metadata capacity overflow"))?;
    let snapshot = context.memory().snapshot();
    if required > snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes) / 16 {
        return Ok(false);
    }
    // Tuple fields drop in declaration order: metadata storage before its credit.
    let Some(mut keys) = try_allocate(key_count, context.memory(), failed)? else {
        return Ok(false);
    };
    let Some(mut heap) = try_allocate(ordinals.len(), context.memory(), failed)? else {
        return Ok(false);
    };
    for (_, batch) in sort.table.batches() {
        context.check_cancelled()?;
        for index in 0..width {
            let values = owner(batch.key(index)?)
                .ok_or_else(|| failed("bound ordering numeric owner changed"))?;
            keys.0.push(values.bind_column());
        }
    }
    let mut candidates = sort
        .table
        .batches()
        .enumerate()
        .flat_map(|(segment, (start, batch))| {
            (0..batch.array.len()).map(move |local| Row {
                ordinal: start + local,
                key_base: segment * width,
                local,
            })
        });
    heap.0.extend(candidates.by_ref().take(ordinals.len()));
    native_relational_order::select_prefix_from(
        &mut heap.0,
        candidates,
        context.cancellation(),
        |left, right| {
            for (index, key) in sort.spec.keys.iter().enumerate() {
                let left_key = &keys.0[left.key_base + index];
                let right_key = &keys.0[right.key_base + index];
                let order = native_relational_order::compare_key(
                    key.descending,
                    key.nulls,
                    left_key.is_null_at(left.local),
                    right_key.is_null_at(right.local),
                    || {
                        #[cfg(all(test, debug_assertions))]
                        crate::local_primitives::native_relational_observation::record(|counts| {
                            counts.sort_numeric_prefix_comparisons += 1;
                        });
                        left_key
                            .compare_same_width(left.local, *right_key, right.local)
                            .ok_or_else(|| failed("bound ordering key type changed"))
                    },
                )?;
                if order != Ordering::Equal {
                    return Ok(order);
                }
            }
            Ok(left.ordinal.cmp(&right.ordinal))
        },
    )?;
    for (ordinal, row) in ordinals.iter_mut().zip(&heap.0) {
        *ordinal = row.ordinal;
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|counts| {
        counts.sort_numeric_prefixes += 1;
        counts.sort_numeric_prefix_rows += sort.table.rows() as u64;
        counts.sort_numeric_prefix_key_views += key_count as u64;
    });
    Ok(true)
}
