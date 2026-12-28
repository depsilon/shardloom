//! Stable native sorting retains payloads and carries the proven row order.

#[cfg(test)]
#[path = "native_relational_sort_tests.rs"]
mod tests;

#[path = "native_relational_sort_streaming.rs"]
mod streaming;
pub(super) use streaming::{CopyReport, PrefixProgram, StreamingPrefix};

#[path = "native_relational_sort_cutoff.rs"]
mod cutoff;

#[path = "native_relational_sort_numeric.rs"]
mod numeric;

#[path = "native_relational_sort_output.rs"]
mod output;

#[path = "native_relational_sort_validation.rs"]
mod validation;

use super::{
    native_capacity::ReservedVec,
    native_payload::CopyPolicy,
    native_relational_batch::{Batch, Gather, Table, failed},
    native_relational_order::{self, Ordinals, Rows},
    native_relational_set::SharedRef,
    vortex_error,
};
#[cfg(test)]
use crate::relational_query::VortexRelationalNullOrder as NullOrder;
use crate::{relational_query::VortexRelationalOrderKey, resident_session::NativeExecutionContext};
use shardloom_core::Result;
use shardloom_exec::live_memory::LiveMemoryPool;
use std::{cmp::Ordering, sync::Arc};
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames},
    validity::Validity,
};

#[derive(Clone)]
pub(super) struct Spec {
    pub(super) fields: Vec<(String, DType)>,
    pub(super) keys: Vec<VortexRelationalOrderKey>,
    pub(super) names: Vec<String>,
    pub(super) copy_policy: CopyPolicy,
    pub(super) unobserved_fields: Vec<usize>,
}

pub(super) struct Sort<'a> {
    spec: SharedRef<'a, Spec>,
    table: Arc<Table>,
}

impl<'a> Sort<'a> {
    pub(super) fn new(spec: &'a Spec, memory: &LiveMemoryPool) -> Result<Self> {
        Ok(Self {
            spec: SharedRef::Borrowed(spec),
            table: Arc::new(Table::new(memory)?),
        })
    }

    #[cfg(feature = "vortex-write")]
    pub(super) fn rows(&self) -> usize {
        self.table.rows()
    }

    /// Conservative flush estimate, separate from actual shared-pool accounting.
    #[cfg(feature = "vortex-write")]
    pub(super) fn incoming_bytes(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        // Compact records retain their schema credit even when the payload is
        // only one row. Count that owner before choosing when to spill; many
        // small batches can exhaust the grant below a payload-only threshold.
        let metadata_bytes = crate::native_payload_schema::schema_bytes(array.dtype(), context)?;
        let row_bytes = (self.spec.names.len() as u64)
            .checked_add(1)
            .and_then(|keys| keys.checked_mul(32))
            .and_then(|bytes| bytes.checked_mul(array.len() as u64))
            .ok_or_else(|| failed("sort retained input estimate overflow"))?;
        array
            .nbytes()
            .checked_add(row_bytes)
            .and_then(|bytes| bytes.checked_add(metadata_bytes))
            .ok_or_else(|| failed("sort retained input estimate overflow"))
    }

    pub(super) fn build(
        &mut self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let batch = self.checked_batch(array, context)?;
        self.build_table()?.push(batch)?;
        Ok(())
    }

    fn build_table(&mut self) -> Result<&mut Table> {
        Arc::get_mut(&mut self.table)
            .ok_or_else(|| failed("ordering input is still in use by a worker"))
    }

    fn checked_batch(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Batch> {
        let batch = Batch::for_ordering(array, &self.spec.names, context)?;
        batch.sort_checks(&self.spec.keys).all(context)?;
        Ok(batch)
    }

    #[cfg(any(test, feature = "vortex-write"))]
    pub(super) fn ordered_rows(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Ordinals<'static>> {
        self.order_with_grant(context, None)
    }

    fn order_with_grant(
        &self,
        context: &NativeExecutionContext<'_>,
        grant: Option<native_relational_order::Grant<'_>>,
    ) -> Result<Ordinals<'static>> {
        // build() checked every key and NULL policy before retaining these
        // immutable batches. Compare only after admitting the workspace.
        let order = native_relational_order::order_source(
            Rows::all(self.table.rows()),
            context,
            || {
                self.table
                    .has_uniform_order_domain(self.spec.keys.len(), context)
            },
            |left, right| self.compare_rows(left, right),
            |ordinals| {
                native_relational_order::order_ranges(
                    &self.table,
                    self.spec.keys.iter().enumerate().map(|(slot, key)| {
                        native_relational_order::OrderColumn {
                            slot,
                            descending: key.descending,
                            nulls: key.nulls,
                        }
                    }),
                    &mut ordinals.values,
                    grant,
                    context,
                )
            },
        )?;
        #[cfg(all(test, debug_assertions))]
        if let Ordinals::Permutation(rows) = &order {
            super::native_relational_observation::record(|counts| {
                counts.sort_retained_ordinals += rows.values.len() as u64;
            });
        }
        Ok(order)
    }

    fn ordered_prefix(
        &self,
        context: &NativeExecutionContext<'_>,
        limit: usize,
    ) -> Result<ReservedVec<usize>> {
        let mut ordinals = ReservedVec::new(context.memory())?;
        self.select_prefix_into(context, limit, &mut ordinals)?;
        Ok(ordinals)
    }

    /// Every pass uses ordinals local to the current table. Only the
    /// reservation survives a compaction, never the previous row identities.
    fn select_prefix_into(
        &self,
        context: &NativeExecutionContext<'_>,
        limit: usize,
        ordinals: &mut ReservedVec<usize>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let count = limit.min(self.table.rows());
        let additional = count.saturating_sub(ordinals.values.len());
        ordinals.reserve(additional)?;
        ordinals.values.clear();
        for row in 0..count {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            ordinals.values.push(row);
        }
        #[cfg(all(test, debug_assertions))]
        super::native_relational_observation::record(|counts| {
            counts.sort_retained_ordinals += additional as u64;
        });
        if !numeric::try_prefix(self, &mut ordinals.values, context)? {
            native_relational_order::select_prefix(
                &mut ordinals.values,
                self.table.rows(),
                context.cancellation(),
                |left, right| self.compare_rows(left, right),
            )?;
        }
        Ok(())
    }

    fn compare_rows(&self, left: usize, right: usize) -> Result<Ordering> {
        let pair = self.table.pair(left, right)?;
        for (index, key) in self.spec.keys.iter().enumerate() {
            let order = pair.ordered(index, key.descending, key.nulls)?;
            if order != Ordering::Equal {
                return Ok(order);
            }
        }
        Ok(left.cmp(&right))
    }

    pub(super) fn gather_rows(
        &self,
        rows: Rows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        self.gather_prefix(rows, None, context)
    }

    fn gather_prefix(
        &self,
        rows: Rows<'_>,
        prefix: Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        let gather = self.table.gather_ordered(rows, context)?;
        gather_with_prefix(
            &gather,
            &self.spec.fields,
            self.spec.copy_policy,
            &self.spec.unobserved_fields,
            prefix,
            context,
        )
    }

    #[cfg(any(test, feature = "vortex-write"))]
    pub(super) fn finish(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.finish_prefix(context, batch_rows, None, false, consume)
    }

    /// `input_payloads_validated` is supplied only after the existing streaming
    /// ordering detachment has validated every payload before retention.
    pub(super) fn finish_prefix(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        requested: Option<usize>,
        input_payloads_validated: bool,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.finish_with_grant(
            context,
            batch_rows,
            requested,
            input_payloads_validated,
            None,
            consume,
        )
    }

    pub(super) fn finish_with_grant(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        requested: Option<usize>,
        input_payloads_validated: bool,
        grant: Option<native_relational_order::Grant<'_>>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if batch_rows == 0 {
            return Err(failed("sort output batch rows must be positive"));
        }
        let requested = requested.filter(|_| {
            self.spec.copy_policy == CopyPolicy::ValidateValues
                && self.spec.unobserved_fields.is_empty()
                && (input_payloads_validated
                    || self.spec.fields.iter().all(|(_, dtype)| {
                        super::native_payload::is_nested(dtype)
                            || super::result_batch::width(dtype).is_ok()
                    }))
        });
        let bounded =
            requested.filter(|cap| super::native_order::bounded_prefix(*cap, self.table.rows()));
        // Full expression and key evaluation still precede this decision.
        // Unproved payloads need all sorted positions in the original order.
        let payloads_validated =
            input_payloads_validated || (bounded.is_some() && self.covered_payloads(context)?);
        let order = match bounded.filter(|_| payloads_validated) {
            Some(limit) if input_payloads_validated => {
                Ordinals::Permutation(self.ordered_prefix(context, limit)?)
            }
            Some(limit) => native_relational_order::order_with_view(
                Rows::all(self.table.rows()),
                context,
                true,
                |left, right| self.compare_rows(left, right),
                |_, _| self.ordered_prefix(context, limit),
            )?,
            None => self.order_with_grant(context, grant)?,
        };
        let ordinals = order.rows();
        let mut remaining = requested
            .unwrap_or(self.table.rows())
            .min(self.table.rows());
        if payloads_validated {
            return output::finish(
                self,
                ordinals.slice(0..remaining),
                batch_rows,
                context,
                consume,
            );
        }
        // The retained prefix may be empty. Until the complete payload is
        // validated, keep the original field-major error windows and batch size.
        for start in (0..ordinals.len()).step_by(batch_rows) {
            context.check_cancelled()?;
            let part = ordinals.slice(start..start.saturating_add(batch_rows).min(ordinals.len()));
            let retained = remaining.min(part.len());
            remaining -= retained;
            let output =
                self.gather_prefix(part, (retained < part.len()).then_some(retained), context)?;
            #[cfg(all(test, debug_assertions))]
            super::native_relational_observation::record(|counts| {
                counts.sort_output_rows_constructed += output.len() as u64;
                counts.sort_payload_rows_validated += part.len() as u64;
            });
            if !output.is_empty() {
                consume(output)?;
            }
            context.check_cancelled()?;
        }
        Ok(())
    }
}

#[cfg(feature = "vortex-write")]
pub(super) fn gather(
    table: &Table,
    rows: &[Option<usize>],
    fields: &[(String, DType)],
    policy: CopyPolicy,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    gather_with_unobserved_fields(table, rows, fields, policy, &[], context)
}

#[cfg(feature = "vortex-write")]
pub(super) fn gather_with_unobserved_fields(
    table: &Table,
    rows: &[Option<usize>],
    fields: &[(String, DType)],
    policy: CopyPolicy,
    unobserved_fields: &[usize],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let gather = table.gather(rows, false, context)?;
    gather_with_prefix(&gather, fields, policy, unobserved_fields, None, context)
}

pub(super) fn gather_with_prefix(
    gather: &Gather<'_>,
    fields: &[(String, DType)],
    policy: CopyPolicy,
    unobserved_fields: &[usize],
    prefix: Option<usize>,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let mut columns = ReservedVec::new(context.memory())?;
    columns.reserve(fields.len())?;
    for (index, (name, dtype)) in fields.iter().enumerate() {
        columns.values.push(if let Some(retained) = prefix {
            gather.column_prefix(name, dtype, retained, context)?
        } else {
            let policy = if unobserved_fields.contains(&index) {
                CopyPolicy::PreserveUnobserved
            } else {
                policy
            };
            gather.column_with_policy(name, dtype, policy, context)?
        });
    }
    let (columns, _ownership) = columns.into_parts();
    let array = StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        prefix.unwrap_or_else(|| gather.len()),
        Validity::NonNullable,
    )
    .map_err(vortex_error)?;
    Ok(vortex::array::IntoArray::into_array(array))
}
