//! A later join can rule out build positions even when a hidden value
//! prevents filtering either input. Keep the original match sequence,
//! discharge validation in that sequence and transfer only possible rows.

use super::super::{
    native_capacity::{ReservedVec, has_headroom},
    native_payload,
    native_relational_index::ProbeMembership,
    native_relational_probe_filter::{
        ProbeRuntimeFilter, apply_membership_mask, is_infallible_payload_dtype,
    },
};
use super::{
    ArrayRef, DType, IndexInput, Join, Kind, NativeExecutionContext, Pairs, Result, RowCoverage,
    Side, Table, failed, logical_field_from_native_array,
};

use std::sync::Arc;
use vortex::buffer::{BitBuffer, BitBufferMutView};

#[path = "native_relational_join_paired.rs"]
mod paired;

/// Only outer joins track accepted matches for a build tail. An inner
/// join may instead own an immutable selection over the same row space.
pub(super) enum Coverage {
    Matched(RowCoverage),
    Possible(BitBuffer),
    Paired(Box<paired::Keys>),
}

/// The position consumer establishes complete validation for a parent
/// match before lending its probe selection. Original batches still owe
/// the entire selected-value barrier before a pair can be removed.
#[derive(Clone, Copy)]
pub(super) enum ProbeCheck<'a> {
    Batch(&'a ArrayRef),
    Validated,
}

fn safe(dtype: &DType) -> bool {
    is_infallible_payload_dtype(dtype) || crate::native_temporal::accepts_all_storage_values(dtype)
}

impl Join<'_> {
    /// Bind against the sealed, retained table. No new reader request and no
    /// coordinates shared between distinct consumers of the same file.
    pub(in crate::local_primitives) fn restrict_output(
        &mut self,
        filter: &ProbeRuntimeFilter,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if !self.build_finished {
            return Err(failed("join output restriction requires a sealed build"));
        }
        let [key] = &filter.probe_columns[..] else {
            return Ok(());
        };
        if self.coverage.is_some()
            || self.spec.kind != Kind::Inner
            || self.spec.right_keys.is_empty()
            || self.spec.asof.is_some()
            || self.spec.condition.is_some()
            || !filter.selective_for_build()
            || filter.membership.is_none()
            || !self
                .spec
                .visible_columns()
                .any(|(_, side, name)| side == Side::Right && name == key)
        {
            return Ok(());
        }
        // Unknown validation on the build still needs the complete pair
        // page. The probe must validate selected text and decimal values
        // in the original order before pair compaction.
        for ((side, name), (_, dtype)) in self.spec.columns.iter().zip(&self.spec.fields) {
            if safe(dtype) {
                continue;
            }
            match side {
                Side::Left if matches!(dtype, DType::Utf8(_) | DType::Decimal(..)) => {}
                Side::Right
                    if matches!(dtype, DType::Decimal(..) | DType::Utf8(_))
                        && checked_build(&self.right, name, dtype, context, true)? => {}
                _ => return Ok(()),
            }
        }
        let rows = self.right.rows();
        let bytes = rows.div_ceil(8);
        if rows == 0 || !has_headroom(context.memory(), bytes as u64) {
            return Ok(());
        }
        let Some(mut storage) = ReservedVec::try_with_capacity(context.memory(), bytes)? else {
            return Ok(());
        };
        // A sealed inner build never marks new positions while probing.
        // Both consumers share this lease, including on parallel lanes.
        for start in (0..bytes).step_by(8192) {
            context.check_cancelled()?;
            storage.values.resize((start + 8192).min(bytes), 0u8);
        }
        let mut possible = BitBufferMutView::new(&mut storage.values, rows);
        let mut kept = 0;
        for (start, batch) in self.right.batches() {
            context.check_cancelled()?;
            let ty = batch.array.dtype();
            if !ty
                .as_struct_fields_opt()
                .and_then(|f| f.field(key))
                .is_some_and(|t| t.is_int())
                || filter.admitted_membership(ty).is_none()
            {
                return Ok(());
            }
            // A membership decline keeps the original all-true mask. A
            // Bloom positive always goes to the original exact lookup.
            let mask =
                apply_membership_mask(&batch.array, std::slice::from_ref(filter), None, context)?
                    .into_mask();
            kept += mask.true_count();
            for i in 0..mask.len() {
                if i.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                if mask.value(i) {
                    possible.set(start + i);
                }
            }
        }
        if kept <= rows / 2 {
            let (bytes, lease) = storage.into_parts();
            let owner = crate::owned_buffers::retain_credit(bytes.into(), lease);
            self.coverage = Some(Coverage::Possible(BitBuffer::new(owner, rows)));
            #[cfg(feature = "native-plan-observation")]
            context.observe_physical(|work| {
                let b = &mut work.join_filters;
                b.sealed_build_inputs = b.sealed_build_inputs.saturating_add(rows as u64);
                b.sealed_build_selected = b.sealed_build_selected.saturating_add(kept as u64);
            })?;
        }
        Ok(())
    }

    /// Construction of Possible discharges the selected and hidden build
    /// fields. The caller must separately establish all probe obligations.
    pub(in crate::local_primitives) fn checked_output_build(&self) -> bool {
        matches!(self.coverage, Some(Coverage::Possible(_)))
    }

    /// A complete physical sequence maps each signed key to its *row*
    /// ordinal. A hashed first occurrence or a run may have duplicates.
    /// Keep the original bounds, and lend the same immutable selection to
    /// the probe. The join still checks each candidate and exact match.
    pub(in crate::local_primitives) fn lend_restricted_interval(
        &self,
        filters: &mut [ProbeRuntimeFilter],
    ) -> bool {
        let (Some(Coverage::Possible(bits)), Some(range), [filter]) =
            (&self.coverage, self.index.consecutive(), filters)
        else {
            return false;
        };
        if filter.probe_columns != self.spec.left_keys
            || !matches!(
                filter.membership.as_deref(),
                Some(ProbeMembership::Ordinals(_))
            )
            || bits.len() != self.right.rows()
        {
            return false;
        }
        filter.membership = Some(Arc::new(ProbeMembership::Covered {
            range,
            bits: bits.clone(),
        }));
        true
    }

    /// Only the sealed bitmap holds complete build proofs. If a repeated
    /// probe value would otherwise be gathered once for each duplicate, try
    /// the immutable batch once. An invalid *unmatched* value may be legal,
    /// so an inconclusive check leaves the original page validator in charge.
    pub(super) fn early_selection(
        &self,
        check: ProbeCheck<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<&BitBuffer>> {
        let Some(Coverage::Possible(bits)) = &self.coverage else {
            return Ok(None);
        };
        if bits.len() != self.right.rows() {
            return Err(failed("sealed join selection changed extent"));
        }
        if let ProbeCheck::Batch(left) = check {
            for ((side, name), (_, dtype)) in self.spec.columns.iter().zip(&self.spec.fields) {
                if *side != Side::Left || safe(dtype) {
                    continue;
                }
                context.check_cancelled()?;
                if !self.index.has_duplicates()
                    || self.right.rows() < left.len()
                    || !checked_field(left, name, dtype, context, true)?
                {
                    return Ok(None);
                }
            }
        }
        Ok(Some(bits))
    }

    pub(super) fn select_output(
        &self,
        left: &ArrayRef,
        pairs: &mut Pairs,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.select_positions(
            ProbeCheck::Batch(left),
            &mut pairs.left.values,
            &mut pairs.right.values,
            super::SourceRow::get,
            context,
        )
    }

    /// Row publication and lending matched positions owe the same checks
    /// on the complete page, including pairs the downstream join can skip.
    pub(super) fn select_positions<T: Copy>(
        &self,
        check: ProbeCheck<'_>,
        probe: &mut Vec<T>,
        build: &mut Vec<T>,
        position: impl Fn(T) -> Option<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let Some(Coverage::Possible(possible)) = &self.coverage else {
            return Ok(());
        };
        let rows = probe.len();
        if build.len() != rows {
            return Err(failed("restricted join position counts differ"));
        }
        if rows == 0 {
            return Ok(());
        }
        context.check_cancelled()?;
        // The signed and unrestricted temporal domains have no failing
        // values. Build fields were checked before publication. Validate
        // all other fields before changing positions.
        if let ProbeCheck::Batch(left) = check {
            let mut indices = None;
            for ((side, name), (_, dtype)) in self.spec.columns.iter().zip(&self.spec.fields) {
                if *side != Side::Left || safe(dtype) {
                    continue;
                }
                if indices.is_none() {
                    indices = Some(super::take_indices(
                        left.len(),
                        rows,
                        false,
                        context,
                        |i| Ok(position(probe[i])),
                    )?);
                }
                let source = logical_field_from_native_array(left, name)?;
                native_payload::validate_selection(
                    &source,
                    IndexInput::optional(indices.as_ref()),
                    dtype,
                    context,
                )?;
            }
        }
        let mut kept = 0;
        for i in 0..rows {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let ordinal = position(build[i])
                .ok_or_else(|| failed("inner join is missing a build ordinal"))?;
            if possible.value(ordinal) {
                probe[kept] = probe[i];
                build[kept] = build[i];
                kept += 1;
            }
        }
        probe.truncate(kept);
        build.truncate(kept);
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|c| {
            c.join_output_rejections += (rows - kept) as u64;
        });
        Ok(())
    }
}

fn narrow_build(
    table: &Table,
    name: &str,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
) -> Result<bool> {
    checked_build(table, name, dtype, context, false)
}

pub(super) fn checked_build(
    table: &Table,
    name: &str,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    allow_validation: bool,
) -> Result<bool> {
    checked_batches(table.batches(), name, dtype, context, allow_validation)
}

pub(super) fn checked_batches<'a>(
    batches: impl Iterator<Item = (usize, &'a super::Batch)>,
    name: &str,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    allow_validation: bool,
) -> Result<bool> {
    for (_, batch) in batches {
        context.check_cancelled()?;
        if batch.array.is_empty() {
            continue;
        }
        if !checked_field(&batch.array, name, dtype, context, allow_validation)? {
            return Ok(false);
        }
    }
    Ok(true)
}

// This proof is optional. Keep failures on the exact match path so that
// missing or malformed values outside its selection cannot raise an error.
fn checked_field(
    array: &ArrayRef,
    name: &str,
    dtype: &DType,
    context: &NativeExecutionContext<'_>,
    allow_validation: bool,
) -> Result<bool> {
    let Ok(values) = logical_field_from_native_array(array, name) else {
        context.check_cancelled()?;
        return Ok(false);
    };
    if values.dtype() != dtype || values.len() != array.len() {
        return Ok(false);
    }
    if matches!(dtype, DType::Decimal(..))
        && native_payload::covers_narrow_decimals(&values, context)?
    {
        return Ok(true);
    }
    if allow_validation && native_payload::validate_selection(&values, None, dtype, context).is_ok()
    {
        return Ok(true);
    }
    context.check_cancelled()?;
    Ok(false)
}
