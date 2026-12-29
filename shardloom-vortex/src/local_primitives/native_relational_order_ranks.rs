// SPDX-License-Identifier: Apache-2.0
//! Compare a whole validated tuple as one unsigned integer. Each field adds
//! a digit whose radix is its exact domain width plus a NULL slot. This is
//! order preserving only while the product fits. No prefix is sufficient.

use super::{OrderColumn, histogram::Domain, native_order};
use crate::{
    local_primitives::{
        native_capacity::{ReservedVec, bytes, has_headroom},
        native_relational_batch::Table,
        native_relational_keys::{KeyColumn, VariableDomain, label_slot},
    },
    relational_query::VortexRelationalNullOrder as NullOrder,
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;

/// Accept only a complete, previously checked flat domain. Derive all
/// digits in source coordinates before any worker changes its permutation.
pub(super) fn prepare(
    table: &Table,
    keys: impl ExactSizeIterator<Item = OrderColumn> + Clone,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ReservedVec<u64>>> {
    context.check_cancelled()?;
    let n = table.rows();
    if n < 512 || u32::try_from(n).is_err() || !(1..=64).contains(&keys.len()) {
        return Ok(None);
    }
    let Some((_, first)) = table.batches().next() else {
        return Ok(None);
    };
    let mut text = false;
    for key in keys.clone() {
        match first.key_column(key.slot) {
            Some(KeyColumn::Numeric(owner)) if owner.is_integer() => {}
            Some(KeyColumn::Variable(_)) => text = true,
            _ => return Ok(None),
        }
    }
    // The single integer case already has a stable counting sort.
    if !text && keys.len() == 1 {
        return Ok(None);
    }
    let capacity = label_capacity(n);
    let scratch = if text { workspace(n, capacity)? } else { 0 };
    if !has_headroom(context.memory(), bytes::<u64>(n)?.saturating_add(scratch)) {
        return Ok(None);
    }
    let Some(mut ranks) = ReservedVec::try_with_capacity(context.memory(), n)? else {
        return Ok(None);
    };
    for first in (0..n).step_by(1024) {
        context.check_cancelled()?;
        ranks
            .values
            .resize(first.saturating_add(1024).min(n), 0_u64);
    }
    let mut product = 1_u64;
    for key in keys {
        context.check_cancelled()?;
        if matches!(first.key_column(key.slot), Some(KeyColumn::Variable(_))) {
            if !append_text(
                table,
                &key,
                capacity,
                &mut product,
                &mut ranks.values,
                context,
            )? {
                return Ok(None);
            }
        } else {
            let Some(domain) = Domain::prove(table, key.slot, key.descending, key.nulls, context)?
            else {
                return Ok(None);
            };
            let Some(radix) = domain.slots().map(|slots| slots as u64) else {
                return Ok(None);
            };
            let Some(next) = product.checked_mul(radix) else {
                return Ok(None);
            };
            domain.visit(table, key.slot, context, |row, digit| {
                ranks.values[row] = ranks.values[row] * radix + digit as u64;
            })?;
            product = next;
        }
    }
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|work| {
        work.ranked_order_rows += n as u64;
    });
    context.check_cancelled()?;
    Ok(Some(ranks))
}

// At most one label per two rows and a fixed ceiling, even on input
// with no repeated labels. A full directory declines the entire tuple.
fn label_capacity(n: usize) -> usize {
    (n / 4).min(8192).next_power_of_two()
}

#[derive(Clone, Copy)]
struct Label<'a> {
    value: &'a [u8],
    id: u32,
}

fn workspace(n: usize, capacity: usize) -> Result<u64> {
    Ok(bytes::<u32>(n)?
        .saturating_add(bytes::<Label<'_>>(capacity)?)
        .saturating_add(bytes::<u32>(2 * capacity)?))
}

// Borrow distinct bytes until their order is known. The resulting ranks
// hold no buffer or reference to a dictionary or source batch.
fn append_text(
    table: &Table,
    key: &OrderColumn,
    capacity: usize,
    product: &mut u64,
    ranks: &mut [u64],
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    let memory = context.memory();
    let Some(mut labels) = ReservedVec::<Label<'_>>::try_with_capacity(memory, capacity)? else {
        return Ok(false);
    };
    let Some(mut slots) = ReservedVec::<u32>::try_with_capacity(memory, 2 * capacity)? else {
        return Ok(false);
    };
    let Some(mut codes) = ReservedVec::<u32>::try_with_capacity(memory, ranks.len())? else {
        return Ok(false);
    };
    slots.values.resize(2 * capacity, 0);
    for (_, batch) in table.batches() {
        context.check_cancelled()?;
        let Some(KeyColumn::Variable(column)) = batch.key_column(key.slot) else {
            return Ok(false);
        };
        let (domain, _, _, _) = column.membership_domain();
        if !matches!(domain, VariableDomain::Views(_)) {
            return Ok(false);
        }
        for row in 0..batch.array.len() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let Some(index) = column.index(row)? else {
                if key.nulls.is_none() {
                    return Ok(false);
                }
                codes.values.push(0);
                continue;
            };
            let value = domain.borrowed_bytes(index)?;
            let Some(slot) = label_slot(&slots.values, value, |id| {
                labels.values[id as usize - 1].value == value
            }) else {
                return Ok(false);
            };
            if slots.values[slot] == 0 {
                if labels.values.len() == capacity {
                    return Ok(false);
                }
                let id = u32::try_from(labels.values.len() + 1).expect("bounded label directory");
                labels.values.push(Label { value, id });
                slots.values[slot] = id;
            }
            codes.values.push(slots.values[slot]);
        }
    }
    let width = u32::try_from(labels.values.len()).expect("bounded label count");
    let radix = u64::from(width) + 1;
    let Some(next) = product.checked_mul(radix) else {
        return Ok(false);
    };
    native_order::select(
        &mut labels.values,
        std::iter::empty(),
        context.cancellation(),
        native_order::Finish::Sort,
        |a, b| Ok(a.value.cmp(b.value)),
    )?;
    // A physical code is local to one batch. Reuse the hash slots for
    // ranks only after interning every reference by exact byte identity.
    let null_first = matches!(key.nulls, Some(NullOrder::First));
    slots.values[0] = if null_first { 0 } else { width };
    for (rank, label) in labels.values.iter().enumerate() {
        if rank.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        let rank = u32::try_from(rank).expect("bounded label rank");
        let rank = if key.descending {
            width - 1 - rank
        } else {
            rank
        };
        slots.values[label.id as usize] = rank + u32::from(null_first);
    }
    debug_assert_eq!(codes.values.len(), ranks.len());
    for (i, (rank, &code)) in ranks.iter_mut().zip(&codes.values).enumerate() {
        if i.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        *rank = *rank * radix + u64::from(slots.values[code as usize]);
    }
    *product = next;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|work| {
        work.ranked_order_labels += u64::from(width);
    });
    Ok(true)
}
