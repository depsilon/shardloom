//! A requested order can restrict publication after the producer has
//! completed and checked every value. Sort and the range remain the
//! owners of final ordering and pagination.

use super::{Ordinals, compare_key, native_order};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec,
        native_relational_batch::{Batch, RowPair, Table},
    },
    relational_query::VortexRelationalNullOrder,
    resident_session::NativeExecutionContext,
};
use shardloom_core::Result;
use std::{cmp::Ordering, sync::Arc};

pub(in crate::local_primitives) struct OrderColumn {
    pub(in crate::local_primitives) slot: usize,
    pub(in crate::local_primitives) descending: bool,
    pub(in crate::local_primitives) nulls: Option<VortexRelationalNullOrder>,
}

impl OrderColumn {
    pub(in crate::local_primitives) fn compare<T>(
        &self,
        left: Option<T>,
        right: Option<T>,
        compare: impl FnOnce(T, T) -> Ordering,
    ) -> Result<Ordering> {
        compare_key(
            self.descending,
            self.nulls,
            left.is_none(),
            right.is_none(),
            || {
                Ok(match (left, right) {
                    (Some(a), Some(b)) => compare(a, b),
                    _ => Ordering::Equal,
                })
            },
        )
    }
}

#[derive(Clone)]
pub(in crate::local_primitives) struct CompletedPrefix {
    pub(in crate::local_primitives) limit: usize,
    pub(in crate::local_primitives) order: Arc<ReservedVec<OrderColumn>>,
}

pub(in crate::local_primitives) enum CompletedKey<T> {
    Input(usize),
    Value(T),
}

#[derive(Clone, Copy)]
struct Candidate<'a> {
    batch: &'a Batch,
    local: usize,
    ordinal: usize,
}

impl CompletedPrefix {
    pub(in crate::local_primitives) fn bounded(&self, rows: usize) -> bool {
        self.limit != 0
            && !self.order.values.is_empty()
            && native_order::bounded_prefix(self.limit, rows)
    }

    /// Compare either retained positions or reusable output slots. Only
    /// the original input ordinals decide a tie, regardless of visit order.
    pub(in crate::local_primitives) fn compare<T>(
        &self,
        keys: &[CompletedKey<T>],
        left: usize,
        right: usize,
        input: impl Fn(usize, &OrderColumn) -> Result<Ordering>,
        result: impl Fn(&T, &OrderColumn) -> Result<Ordering>,
    ) -> Result<Ordering> {
        debug_assert_eq!(keys.len(), self.order.values.len());
        for (key, column) in keys.iter().zip(&self.order.values) {
            let compared = match key {
                CompletedKey::Input(slot) => input(*slot, column)?,
                CompletedKey::Value(value) => result(value, column)?,
            };
            if compared != Ordering::Equal {
                return Ok(compared);
            }
        }
        Ok(left.cmp(&right))
    }

    /// Bind each value once and borrow its producer's original coordinates.
    /// A refused reservation leaves every row with the ordinary result owner.
    pub(in crate::local_primitives) fn select<T>(
        &self,
        table: &Table,
        context: &NativeExecutionContext<'_>,
        bind: impl Fn(usize) -> Result<CompletedKey<T>>,
        compare: impl Fn(&T, &OrderColumn, usize, usize) -> Result<Ordering>,
    ) -> Result<Option<Ordinals<'static>>> {
        if !self.bounded(table.rows()) {
            return Ok(None);
        }
        context.check_cancelled()?;
        let order = &self.order.values;
        let memory = context.memory();
        let Some(mut keys) = ReservedVec::try_with_capacity(memory, order.len())? else {
            return Ok(None);
        };
        let Some(mut heap) = ReservedVec::try_with_capacity(memory, self.limit)? else {
            return Ok(None);
        };
        let Some(mut rows) = ReservedVec::try_with_capacity(memory, self.limit)? else {
            return Ok(None);
        };
        for column in order {
            keys.values.push(bind(column.slot)?);
        }

        let mut candidates = table.batches().flat_map(|(start, batch)| {
            (0..batch.array.len()).map(move |local| Candidate {
                batch,
                local,
                ordinal: start + local,
            })
        });
        heap.values.extend(candidates.by_ref().take(self.limit));
        native_order::select(
            &mut heap.values,
            candidates,
            context.cancellation(),
            native_order::Finish::Retain,
            |left, right| {
                self.compare(
                    &keys.values,
                    left.ordinal,
                    right.ordinal,
                    |slot, column| {
                        RowPair::new(left.batch, left.local, right.batch, right.local).ordered(
                            slot,
                            column.descending,
                            column.nulls,
                        )
                    },
                    |value, column| compare(value, column, left.ordinal, right.ordinal),
                )
            },
        )?;
        // Keep encounter order. This also preserves the original tie breaker
        // when several output batches feed the final ordering.
        rows.values
            .extend(heap.values.iter().map(|row| row.ordinal));
        rows.values.sort_unstable();
        context.check_cancelled()?;
        Ok(Some(Ordinals::Permutation(rows)))
    }
}
