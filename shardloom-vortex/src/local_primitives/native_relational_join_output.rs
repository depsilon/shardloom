//! A later join can rule out build positions even when a hidden value
//! prevents filtering either input. Keep the original match sequence,
//! discharge validation in that sequence and transfer only possible rows.

use super::super::{
    native_payload,
    native_relational_probe_filter::{
        ProbeRuntimeFilter, apply_membership_mask, is_infallible_payload_dtype,
    },
};
use super::{
    ArrayRef, DType, IndexInput, Join, Kind, NativeExecutionContext, Pairs, Result, RowCoverage,
    Side, Table, failed, logical_field_from_native_array,
};

#[path = "native_relational_join_paired.rs"]
mod paired;

/// Only outer joins track accepted matches for a build tail. An inner
/// join may instead own an immutable selection over the same row space.
pub(super) enum Coverage {
    Matched(RowCoverage),
    Possible(RowCoverage),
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
        let Some(mut possible) = RowCoverage::try_for_domain(self.right.rows(), context)? else {
            return Ok(());
        };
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
                    possible.insert(start + i);
                }
            }
        }
        if kept <= self.right.rows() / 2 {
            self.coverage = Some(Coverage::Possible(possible));
        }
        Ok(())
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
            if possible.contains(ordinal) {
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
        let values = logical_field_from_native_array(&batch.array, name)?;
        if values.dtype() != dtype || values.len() != batch.array.len() {
            return Ok(false);
        }
        // Unmatched rows do not owe selected-value validation. If a
        // complete proof fails, leave every match and error in place.
        if !(matches!(dtype, DType::Decimal(..)) && native_payload::narrow_coefficients(&values))
            && (!allow_validation
                || native_payload::validate_selection(&values, None, dtype, context).is_err())
        {
            context.check_cancelled()?;
            return Ok(false);
        }
    }
    Ok(true)
}
