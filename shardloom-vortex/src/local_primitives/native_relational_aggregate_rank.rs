// SPDX-License-Identifier: Apache-2.0
//! Bound publication by a completed measure. Partial totals can reverse their
//! order with every contribution, so no input range can discard a group here.

use super::{
    Aggregate, CompletedPrefix, DType, Function, NativeExecutionContext, Nullability, PType,
    Program, ReservedVec, Result, Value, failed, native_payload, output::CompletedCounts,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_order,
    native_relational_batch::Table,
    native_relational_keys::compare_float_keys,
    native_relational_order::{CompletedKey, OrderColumn, Ordinals},
};
use std::cmp::Ordering;

impl Program {
    /// One checked SUM or AVG, optionally accompanied by infallible counts.
    /// The leading key must name that total, even through a column projection.
    pub(in crate::local_primitives) fn admits_total_prefix(&self, leading: usize) -> bool {
        let width = self.groups.len();
        width != 0
            && width == self.group_names.len()
            && leading >= width
            && leading < self.fields.len()
            && self.fields.len() == width + self.measures.len()
            && self.plain_measures().is_some()
            && self.merges_exact_ranges()
            && self.groups.iter().all(|(_, dtype)| {
                matches!(dtype, DType::Primitive(p, _) if p.is_int())
                    || matches!(
                        dtype,
                        DType::Utf8(_) | DType::Binary(_) | DType::Bool(_) | DType::Decimal(..)
                    )
                    || crate::native_temporal::accepts_all_storage_values(dtype)
            })
            && self.measures.iter().enumerate().all(|(slot, measure)| {
                if slot + width == leading {
                    matches!(measure.function, Function::Sum | Function::Avg)
                        && measure.column.is_some()
                        && matches!(
                            (measure.decimal_source, &measure.dtype),
                            (None, DType::Primitive(PType::F64, Nullability::Nullable))
                                | (Some(_), DType::Decimal(_, Nullability::Nullable))
                        )
                } else {
                    measure.function == Function::Count
                }
            })
    }
}

#[derive(Clone, Copy)]
enum Total {
    Number(Option<f64>),
    Decimal(Option<i128>),
}

impl Total {
    fn checked(dtype: &DType, value: Result<Value<'_>>, required: bool) -> Option<Self> {
        match (dtype, value.ok()?) {
            (DType::Primitive(PType::F64, _), Value::Float(v)) if v.is_finite() => {
                Some(Self::Number(Some(v)))
            }
            (DType::Decimal(dtype, _), Value::Decimal(v, actual))
                if Value::decimal_fits(v, actual, *dtype) =>
            {
                Some(Self::Decimal(Some(v)))
            }
            (DType::Decimal(..), Value::Null) if !required => Some(Self::Decimal(None)),
            (DType::Primitive(PType::F64, _), Value::Null) if !required => Some(Self::Number(None)),
            _ => None,
        }
    }

    fn ordered(self, other: Self, column: &OrderColumn) -> Result<Ordering> {
        match (self, other) {
            (Self::Number(a), Self::Number(b)) => column.compare(a, b, compare_float_keys),
            (Self::Decimal(a), Self::Decimal(b)) => column.compare(a, b, |a, b| a.cmp(&b)),
            _ => Err(failed("completed aggregate order changed its result type")),
        }
    }
}

#[derive(Clone, Copy)]
struct Candidate {
    ordinal: usize,
    total: Total,
}

enum ResultKey<'a> {
    Total,
    Count(CompletedCounts<'a>),
}

impl Candidate {
    fn compare(
        self,
        other: Self,
        prefix: &CompletedPrefix,
        table: &Table,
        keys: &[CompletedKey<ResultKey<'_>>],
    ) -> Result<Ordering> {
        prefix.compare(
            keys,
            self.ordinal,
            other.ordinal,
            |key, column| {
                table.pair(self.ordinal, other.ordinal)?.ordered(
                    key,
                    column.descending,
                    column.nulls,
                )
            },
            |key, column| match key {
                ResultKey::Total => self.total.ordered(other.total, column),
                ResultKey::Count(counts) => column.compare(
                    Some(counts.at(self.ordinal)),
                    Some(counts.at(other.ordinal)),
                    |x, y| x.cmp(&y),
                ),
            },
        )
    }
}

impl Aggregate<'_> {
    /// Seal every value, including losing rows, with the ordinary finalizer.
    /// On an unproved conversion or NULL policy, publish the original rows
    /// so the first observable diagnostic still comes from the same owner.
    pub(super) fn select_by_total(
        &self,
        prefix: &CompletedPrefix,
        table: &Table,
        index: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Ordinals<'static>>> {
        context.check_cancelled()?;
        let width = self.spec.groups.len();
        let order = &prefix.order.values;
        let memory = context.memory();
        if !prefix.bounded(table.rows())
            || !native_payload::bounded_view_bytes(table.rows())
            || !table.has_uniform_order_domain(width, context)?
        {
            return Ok(None);
        }
        let needed = bytes::<Candidate>(prefix.limit)?
            .saturating_add(bytes::<usize>(prefix.limit)?)
            .saturating_add(bytes::<CompletedKey<ResultKey<'_>>>(order.len())?);
        if !has_headroom(memory, needed) {
            return Ok(None);
        }
        let Some(mut keys) = ReservedVec::try_with_capacity(memory, order.len())? else {
            return Ok(None);
        };
        let Some(mut heap) = ReservedVec::try_with_capacity(memory, prefix.limit)? else {
            return Ok(None);
        };
        let Some(mut rows) = ReservedVec::try_with_capacity(memory, prefix.limit)? else {
            return Ok(None);
        };
        let mut requires_total = false;
        for column in order {
            keys.values.push(match column.slot.checked_sub(width) {
                None => CompletedKey::Input(column.slot),
                Some(key) if key == index => {
                    requires_total |= column.nulls.is_none();
                    CompletedKey::Value(ResultKey::Total)
                }
                Some(key) => CompletedKey::Value(ResultKey::Count(
                    self.completed_counts(self.canonical_slot(key))?,
                )),
            });
        }
        let measure = &self.spec.measures[index];
        // The other admitted outputs are counts and own no decimal slots.
        let decimal = measure.decimal_source.map(|source| (0, source));
        let slot = self.canonical_slot(index);
        for (start, batch) in table.batches() {
            context.check_cancelled()?;
            if order.iter().any(|key| {
                key.slot < width && key.nulls.is_none() && !batch.key_always_present(key.slot)
            }) || batch.key_checks(width).all(context).is_err()
            {
                context.check_cancelled()?;
                return Ok(None);
            }
            for local in 0..batch.array.len() {
                if local.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                let ordinal = start + local;
                let value = self.finish_scalar_value(slot, ordinal, measure, decimal, context);
                let Some(total) = Total::checked(&measure.dtype, value, requires_total) else {
                    context.check_cancelled()?;
                    return Ok(None);
                };
                native_order::offer(
                    &mut heap.values,
                    prefix.limit,
                    Candidate { ordinal, total },
                    |a, b| a.compare(b, prefix, table, &keys.values),
                )?;
            }
        }
        // The outer sort owns pagination. Keep its original stable tie order.
        rows.values
            .extend(heap.values.iter().map(|row| row.ordinal));
        rows.values.sort_unstable();
        context.check_cancelled()?;
        #[cfg(all(test, debug_assertions))]
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.aggregate_ranked_totals += table.rows() as u64;
            counts.aggregate_ranked_winners += rows.values.len() as u64;
        });
        Ok(Some(Ordinals::Permutation(rows)))
    }
}
