//! A sealed equality can restrict a repeated producer only when all readers
//! require that equality. Capture after intake, before a replay owner is held.

use super::super::batch_input::Usage;
use super::{ArrayRef, NativeExecutionContext, Result, checked_add};
use crate::local_primitives::{
    native_payload,
    native_relational_batch::take_indices,
    native_relational_index::ProbeMembership,
    native_relational_probe_filter::{ProbeRuntimeFilter, ProbeSelection, apply_membership_mask},
};
use shardloom_exec::live_memory::MemoryLease;
use std::{
    ops::ControlFlow::{self, Break, Continue},
    sync::Arc,
};
use vortex::{array::dtype::DType, mask::AllOr};

pub(in crate::local_primitives::prepared_relational) struct Domain {
    filter: ProbeRuntimeFilter,
    _metadata: MemoryLease,
}

impl Domain {
    pub(in crate::local_primitives::prepared_relational) fn bind(
        probe: &ProbeRuntimeFilter,
        dtype: &DType,
        usage: Usage,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Arc<Self>>> {
        let [name] = probe.probe_columns.as_slice() else {
            return Ok(None);
        };
        // Only use exact membership over validated fixed-width inputs.
        // Losing keys cannot hide a text or other deferred validation error.
        if usage.shared_read().is_none()
            || !dtype.as_struct_fields_opt().is_some_and(|fields| {
                fields
                    .fields()
                    .all(|ty| ty.is_int() || matches!(ty, DType::Decimal(..)))
            })
            || (!probe.empty_build
                && !matches!(
                    probe.admitted_membership(dtype),
                    Some(
                        ProbeMembership::Ordinals(_)
                            | ProbeMembership::Runs(_)
                            | ProbeMembership::Covered { .. }
                    )
                ))
        {
            return Ok(None);
        }
        let bytes = size_of::<Self>() + 2 * size_of::<usize>() + size_of::<String>() + name.len();
        if !crate::owned_buffers::has_headroom(context.memory(), bytes as u64) {
            return Ok(None);
        }
        let Some(metadata) = context.memory().try_reserve(bytes as u64)? else {
            return Ok(None);
        };
        Ok(Some(Arc::new(Self {
            filter: ProbeRuntimeFilter {
                probe_columns: vec![name.clone()],
                empty_build: probe.empty_build,
                membership: probe.membership.clone(),
                key_predicate: None,
            },
            _metadata: metadata,
        })))
    }
}

pub(in crate::local_primitives::prepared_relational) enum Delivery<'a> {
    Raw(super::super::ResidentMemorySource),
    Held(&'a ArrayRef),
    Empty,
}

impl super::Recorder<'_, '_> {
    /// Keep one intake contract for ordered delivery and independent ranges.
    /// Only borrowed, already credited owners can cross the callback.
    pub(in crate::local_primitives::prepared_relational) fn admit_local(
        &mut self,
        source: super::super::ResidentMemorySource,
        domain: Option<&Domain>,
        released: &std::sync::Weak<MemoryLease>,
        report: &mut super::CopyStats,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Delivery<'_>> {
        if let Some(domain) = domain
            && let Break(compact) = self.restrict(domain, &source, report, context)?
        {
            drop(source);
            super::super::batch_input::verify_released(released)?;
            let Some(compact) = compact else {
                return Ok(Delivery::Empty);
            };
            self.flush_capture(context)?;
            self.retain(compact, context)?;
            return self
                .resident
                .values
                .last()
                .map(Delivery::Held)
                .ok_or_else(|| super::failed("restricted replay lost its batch"));
        }
        if self.accepts_local_batch(&source) {
            self.record_local_batch(source, context).map(Delivery::Held)
        } else {
            Ok(Delivery::Raw(source))
        }
    }

    fn restrict(
        &mut self,
        domain: &Domain,
        source: &super::super::ResidentMemorySource,
        report: &mut super::CopyStats,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ControlFlow<Option<ArrayRef>>> {
        context.check_cancelled()?;
        let array = source.batch_array(context)?;
        let total = array.len();
        let mask = if domain.filter.empty_build {
            vortex::mask::Mask::new_false(total)
        } else {
            let ProbeSelection::Complete(mask) =
                apply_membership_mask(array, std::slice::from_ref(&domain.filter), None, context)?
            else {
                return Ok(Continue(()));
            };
            mask
        };
        let rows = mask.true_count();
        let AllOr::Some(bits) = mask.bit_buffer() else {
            if mask.all_false() {
                checked_add(&mut report.excluded, total as u64)?;
                return Ok(Break(None));
            }
            return Ok(Continue(()));
        };
        // Broad batches keep their existing resident transfer or bounded
        // capture. Both consumers still check the original predicate.
        if rows > self.copy_rows || rows > total / 2 {
            return Ok(Continue(()));
        }
        let bytes = self
            .copy_schema_bytes
            .saturating_add(source.input_logical_bytes() as u64)
            .saturating_add((rows as u64).saturating_mul(8));
        if !crate::owned_buffers::has_headroom(context.memory(), bytes) {
            return Ok(Continue(()));
        }
        let mut positions = bits.set_indices();
        let indices = take_indices(total, rows, false, context, |_| {
            positions
                .next()
                .map(Some)
                .ok_or_else(|| super::failed("replay mask lost an input position"))
        })?;
        let compact = native_payload::take_record_with_policy(
            array,
            &indices,
            array.dtype(),
            native_payload::CopyPolicy::PreserveUnobserved,
            context,
        )?;
        checked_add(&mut report.excluded, (total - rows) as u64)?;
        checked_add(&mut report.batches, 1)?;
        checked_add(&mut report.rows, rows as u64)?;
        checked_add(&mut report.buffer_bytes, compact.nbytes())?;
        report.max_batch_rows = report.max_batch_rows.max(rows);
        Ok(Break(Some(compact)))
    }
}
