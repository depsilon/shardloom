// SPDX-License-Identifier: Apache-2.0
//! Stable counting sort for a single, already validated, bounded integer key.
//! Table identity and ordinals are borrowed only for the current operation.

use crate::{
    local_primitives::{
        native_capacity::{ReservedVec, bytes, has_headroom},
        native_relational_batch::{Table, failed},
        native_relational_keys::KeyColumn,
    },
    relational_query::VortexRelationalNullOrder as NullOrder,
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;

pub(super) struct Domain {
    low: i128,
    width: usize,
    descending: bool,
    null_first: bool,
}

impl Domain {
    pub(super) fn slots(&self) -> Option<usize> {
        self.width.checked_add(1)
    }

    pub(super) fn prove(
        table: &Table,
        key: usize,
        descending: bool,
        nulls: Option<NullOrder>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        let mut dtype = None;
        let mut bounds: Option<(i128, i128)> = None;
        for (_, batch) in table.batches() {
            context.check_cancelled()?;
            let Some(KeyColumn::Numeric(owner)) = batch.key_column(key) else {
                return Ok(None);
            };
            if owner.len() != batch.array.len()
                || (!owner.all_valid() && nulls.is_none())
                || *dtype.get_or_insert(owner.ptype()) != owner.ptype()
            {
                return Ok(None);
            }
            let Some((first, length)) =
                owner.bounded_integer_range(table.rows(), context.cancellation())?
            else {
                return Ok(None);
            };
            if length == 0 {
                continue;
            }
            // An exclusive upper endpoint fits even for u64::MAX.
            let end = first + length as i128;
            let (low, high) = bounds.get_or_insert((first, end));
            *low = (*low).min(first);
            *high = (*high).max(end);
            if *high - *low > table.rows() as i128 {
                return Ok(None);
            }
        }
        let Some((low, high)) = bounds else {
            return Ok(None);
        };
        Ok(Some(Self {
            low,
            width: usize::try_from(high - low).expect("bounded integer domain"),
            descending,
            null_first: matches!(nulls, Some(NullOrder::First)),
        }))
    }

    pub(super) fn visit(
        &self,
        table: &Table,
        key: usize,
        context: &NativeExecutionContext<'_>,
        mut consume: impl FnMut(usize, usize),
    ) -> Result<()> {
        for (start, batch) in table.batches() {
            context.check_cancelled()?;
            let Some(KeyColumn::Numeric(values)) = batch.key_column(key) else {
                return Err(failed("proved ordering key lost its integer owner"));
            };
            values.visit_integer(|local, value| {
                if local.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let slot = if let Some(value) = value {
                    let index = usize::try_from(value - self.low).expect("proved integer offset");
                    let index = if self.descending {
                        self.width - 1 - index
                    } else {
                        index
                    };
                    index + usize::from(self.null_first)
                } else if self.null_first {
                    0
                } else {
                    self.width
                };
                consume(start + local, slot);
                Ok(())
            })?;
        }
        Ok(())
    }
}

/// A refusal preserves the complete input permutation. All optional credit
/// expires before the caller partitions, evaluates frames or publishes rows.
pub(in crate::local_primitives) fn counting_sort(
    table: &Table,
    key: usize,
    descending: bool,
    nulls: Option<NullOrder>,
    ordinals: &mut [usize],
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    context.check_cancelled()?;
    // The caller owns a full 0..rows permutation. A bounded prefix or
    // selection must never reorder the excluded rows back into its output.
    let Ok(count) = u32::try_from(table.rows()) else {
        return Ok(false);
    };
    if count < 512 || ordinals.len() != table.rows() {
        return Ok(false);
    }
    let Some(domain) = Domain::prove(table, key, descending, nulls, context)? else {
        return Ok(false);
    };
    let Some(slots) = domain.slots() else {
        return Ok(false);
    };
    // Decline before a known refusal. The shared order may still need
    // required output space, and the grant can change before reservation.
    if !has_headroom(context.memory(), bytes::<u32>(slots)?) {
        return Ok(false);
    }
    let Some(mut starts) = ReservedVec::<u32>::try_with_capacity(context.memory(), slots)? else {
        return Ok(false);
    };
    for low in (0..slots).step_by(1024) {
        context.check_cancelled()?;
        starts.values.resize(low.saturating_add(1024).min(slots), 0);
    }
    domain.visit(table, key, context, |_, slot| starts.values[slot] += 1)?;
    let mut prefix = 0_u32;
    for block in starts.values.chunks_mut(1024) {
        context.check_cancelled()?;
        for next in block {
            let frequency = *next;
            *next = prefix;
            prefix += frequency;
        }
    }
    debug_assert_eq!(prefix, count);
    // Keys choose bucket order. Every row within a bucket is appended
    // in source order, even for DESC, explicit NULL placement and page ties.
    domain.visit(table, key, context, |source, slot| {
        let next = &mut starts.values[slot];
        ordinals[*next as usize] = source;
        *next += 1;
    })?;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|work| {
        work.counting_order_rows += u64::from(count);
        work.counting_order_slots += slots as u64;
    });
    context.check_cancelled()?;
    Ok(true)
}
