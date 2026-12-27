//! A total order on the group key cannot be changed by a later contribution.
//! Keep a heap of already interned group ordinals. The current worst winner
//! provides a conservative inclusive bound for the *next* input batch. A key
//! outside a worker's first K already loses to K globally distinct keys. The
//! ordinary merge and final sort still own all surviving measures and pagination.

use super::{
    ArrayRef, CompletedPrefix, DType, Function, KeyColumn, NativeExecutionContext, Nullability,
    PType, Program, ReservedVec, Result, Spec, native_payload,
};
use crate::local_primitives::{
    native_capacity::{bytes, has_headroom},
    native_local_selection::{LocalSelection, OrderedSelection},
    native_order,
    native_relational_batch::{Batch, RowPair, Table},
    native_relational_order::OrderColumn,
};
use std::cmp::Ordering;
use vortex::array::arrays::{Struct, struct_::StructArrayExt as _};

#[path = "native_relational_aggregate_text_bound.rs"]
mod text;

#[cfg(test)]
#[path = "native_relational_aggregate_key_bound_tests.rs"]
mod tests;

impl Program {
    /// Only a scan and row-local transforms feed this proof. Their checked
    /// u64 row count bounds every COUNT, and even `u64::MAX` signed i64 values
    /// fit an i128 sum. U64, decimal and floating inputs lack that proof.
    pub(in crate::local_primitives) fn admits_key_bound(&self) -> bool {
        !self.groups.is_empty()
            && self.groups.len() == self.group_names.len()
            && self.fields.len() == self.groups.len() + self.measures.len()
            && match self.groups.as_ref() {
                [(_, DType::Utf8(_)), (_, DType::Primitive(p, _))]
                | [(_, DType::Primitive(p, _)), (_, DType::Utf8(_))] => {
                    p.is_int() && !self.measures.is_empty()
                }
                keys => {
                    keys.iter()
                        .all(|(_, dtype)| matches!(dtype, DType::Primitive(p, _) if p.is_int()))
                        && self
                            .measures
                            .iter()
                            .any(|m| matches!(m.function, Function::Sum | Function::Avg))
                }
            }
            && self.merges_exact_ranges()
            && self.measures.iter().all(|m| {
                m.filter_column.is_none()
                    && m.decimal_source.is_none()
                    && m.decimal_output.is_none()
                    && m.distinct_fields.is_empty()
                    && match m.function {
                        Function::Count => {
                            m.column.is_none() || m.input_ptype.is_some_and(PType::is_int)
                        }
                        Function::Sum | Function::Avg => {
                            m.column.is_some()
                                && m.dtype == DType::Primitive(PType::F64, Nullability::Nullable)
                        }
                        _ => false,
                    }
            })
    }

    pub(in crate::local_primitives) fn orders_all_keys(&self, order: &[OrderColumn]) -> bool {
        order.len() == self.groups.len()
            && (0..order.len()).all(|slot| order.iter().any(|key| key.slot == slot))
    }
}

pub(super) struct Bound {
    prefix: CompletedPrefix,
    // Segment boundaries never move, including when the hash index grows.
    batches: usize,
    heap: Option<ReservedVec<usize>>,
}

impl Bound {
    pub(super) fn new(program: &Program) -> Option<Self> {
        let prefix = program.prefix.as_ref()?;
        (program.admits_key_bound() && program.orders_all_keys(&prefix.order.values)).then(|| {
            Self {
                prefix: prefix.clone(),
                batches: 0,
                heap: None,
            }
        })
    }

    /// Visit only keys appended since the last cutoff. Positions refer to
    /// the ordinary, append-only group table even after rehashing.
    fn cutoff(
        &mut self,
        table: &Table,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<usize>> {
        if !self.prefix.bounded(table.rows()) {
            return Ok(None);
        }
        if self.heap.is_none() {
            let required = bytes::<usize>(self.prefix.limit)?;
            if !has_headroom(context.memory(), required) {
                return Ok(None);
            }
            self.heap = ReservedVec::try_with_capacity(context.memory(), self.prefix.limit)?;
        }
        let Some(heap) = &mut self.heap else {
            return Ok(None);
        };
        let order = &self.prefix.order.values;
        for (start, batch) in table.batches().skip(self.batches) {
            context.check_cancelled()?;
            for local in 0..batch.array.len() {
                if local.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                native_order::offer(
                    &mut heap.values,
                    self.prefix.limit,
                    start + local,
                    |a, b| compare(&table.pair(a, b)?, order),
                )?;
            }
            self.batches += 1;
        }
        debug_assert_eq!(heap.values.len(), self.prefix.limit);
        Ok(heap.values.first().copied())
    }

    /// Only a sealed range can transfer its heap. No later append may use
    /// these ordinals. Restore encounter order for the existing merge.
    pub(super) fn take_winners(
        &mut self,
        table: &Table,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<usize>>> {
        if !self.prefix.bounded(table.rows()) {
            return Ok(None);
        }
        for (_, batch) in table.batches() {
            context.check_cancelled()?;
            if missing_placement(batch, &self.prefix.order.values) {
                return Ok(None);
            }
        }
        if self.cutoff(table, context)?.is_none() {
            return Ok(None);
        }
        let mut positions = self.heap.take();
        if let Some(rows) = &mut positions {
            rows.values.sort_unstable();
        }
        context.check_cancelled()?;
        Ok(positions)
    }

    pub(super) fn select(
        &mut self,
        spec: &Spec,
        table: &Table,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<LocalSelection>> {
        context.check_cancelled()?;
        if array.is_empty()
            || !self.prefix.bounded(table.rows())
            || !has_headroom(context.memory(), bytes::<usize>(array.len())?)
        {
            return Ok(None);
        }
        let Some(worst) = self.cutoff(table, context)? else {
            return Ok(None);
        };
        let (bound, at) = table.locate_batch(worst)?;
        let order = &self.prefix.order.values;
        let input = Batch::for_membership(array.clone(), &spec.group_names, context)?;
        // Preserve every unplaced NULL for the ordinary output validator,
        // even when an earlier column would eliminate the row.
        if missing_placement(&input, order) {
            return Ok(None);
        }
        let first = &order[0];
        let mut positions = OrderedSelection::admitted(array.len(), context)?;
        let mut accept = |row, mut cmp: Ordering| {
            if cmp.is_eq() {
                cmp = compare(&RowPair::new(&input, row, bound, at), &order[1..])?;
            }
            if !cmp.is_gt() {
                positions.append(row, array.len() - row, context)?;
            }
            Ok(())
        };
        match (input.key(first.slot)?, bound.key(first.slot)?) {
            (KeyColumn::Numeric(values), KeyColumn::Numeric(limit)) => {
                // A losing leading integer must not hide an invalid code or
                // offset in a later text key. Numeric keys are already checked.
                if order[1..]
                    .iter()
                    .any(|key| matches!(input.key_column(key.slot), Some(KeyColumn::Variable(_))))
                {
                    input.key_checks(order.len()).all(context)?;
                }
                let limit = limit.integer_ordinal(at)?;
                values.visit_integer(|row, value| {
                    if row.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    accept(row, first.compare(value, limit, |a, b| a.cmp(&b))?)
                })?;
            }
            (KeyColumn::Variable(values), KeyColumn::Variable(limit)) => {
                text::visit(
                    values,
                    limit.utf8_at(at)?,
                    first,
                    array.len(),
                    context,
                    accept,
                )?;
            }
            _ => return Ok(None),
        }
        let selected = positions.finish();
        if selected.len() == array.len() {
            return Ok(None);
        }
        drop(input);
        // A key cutoff can avoid interning a group, but cannot make its
        // measures unobservable. Discharge exactly the ordinary consumer's
        // preparation before dropping even a completely losing batch.
        if !resident_measures(spec, array) && !validate_measures(spec, array, context)? {
            return Ok(None);
        }
        Ok(Some(selected))
    }
}

fn validate_measures(
    spec: &Spec,
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    for measure in &spec.measures {
        let Some(name) = &measure.column else {
            continue;
        };
        context.check_cancelled()?;
        let column = super::logical_field_from_native_array(array, name)?;
        if column.len() != array.len()
            || !matches!(column.dtype(), DType::Primitive(p, _) if Some(*p) == measure.input_ptype)
        {
            return Ok(false);
        }
        // COUNT reads validity only. SUM and AVG require the full checked
        // integer buffer, including its validity. The program has already
        // proved the accumulator cannot overflow for any subset of rows.
        if measure.function == Function::Count {
            super::parent_validity(&column, context)?;
        } else {
            super::keys(&column, context)?;
        }
    }
    context.check_cancelled()?;
    Ok(true)
}

// Plain, resident integer columns have no deferred conversion to discharge.
fn resident_measures(spec: &Spec, array: &ArrayRef) -> bool {
    let Some(fields) = array.as_opt::<Struct>() else {
        return false;
    };
    !array.dtype().is_nullable() && spec.measures.iter().all(|measure| {
        measure.column.as_ref().is_none_or(|name| {
            fields.unmasked_field_by_name(name).is_ok_and(|column| {
                column.len() == array.len()
                    && matches!(column.dtype(), DType::Primitive(p, _) if Some(*p) == measure.input_ptype)
                    && native_payload::resident_leaf(column).is_some_and(|(leaf, _)| {
                        native_payload::primitive_leaf(&leaf).is_some()
                    })
            })
        })
    })
}

pub(super) fn missing_placement(batch: &Batch, order: &[OrderColumn]) -> bool {
    order
        .iter()
        .any(|key| key.nulls.is_none() && !batch.key_always_present(key.slot))
}

fn compare(pair: &RowPair<'_>, order: &[OrderColumn]) -> Result<Ordering> {
    for key in order {
        let comparison = pair.ordered(key.slot, key.descending, key.nulls)?;
        if !comparison.is_eq() {
            return Ok(comparison);
        }
    }
    Ok(Ordering::Equal)
}
