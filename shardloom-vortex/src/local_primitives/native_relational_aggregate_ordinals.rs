//! Scalar and grouped measures use the same ordered input. A matched frame
//! supplies source positions. No numeric values or group IDs are copied here.

use super::{
    Mask, NativeExecutionContext, NativeNumericOwner, ReservedVec, Result, failed, update_count,
    vortex_error,
};
use crate::local_primitives::{
    native_local_selection::LocalSelection, native_relational_keys::KeyView,
};

/// A mask addresses the input owner. A validated key view already addresses
/// the matched rows and must never be indexed through the source a second time.
#[derive(Clone, Copy)]
pub(super) enum CountValidity<'a> {
    Mask(&'a Mask),
    Keys(KeyView<'a>),
}

/// Scalar aggregates share one group without allocating an ordinal per row.
pub(super) enum GroupOrdinals<'a> {
    Scalar(usize),
    Grouped(ReservedVec<usize>),
    Known(&'a [usize]),
    // A measure borrows the batch's resolved groups for its entire domain.
    // The very same ordered selection indexes the values and the group IDs.
    Filtered {
        source: &'a GroupOrdinals<'a>,
        rows: LocalSelection,
    },
}

/// A scalar mask adds its cardinality atomically. For sequential group or
/// match updates the valid prefix before the first overflow must survive.
pub(super) struct CountRun {
    weight: u64,
    preserve_prefix: bool,
}

impl CountRun {
    pub(super) fn scalar(weight: u64) -> Self {
        Self {
            weight,
            preserve_prefix: false,
        }
    }

    pub(super) fn apply(self, state: &mut u64) -> Result<()> {
        if let Err(error) = update_count(state, self.weight) {
            if self.preserve_prefix && *state != u64::MAX {
                #[cfg(all(test, debug_assertions))]
                super::super::native_relational_observation::record_count_update(u64::MAX - *state);
                *state = u64::MAX;
            }
            return Err(error);
        }
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record_count_update(self.weight);
        Ok(())
    }
}

impl GroupOrdinals<'_> {
    pub(super) fn select(&self, rows: LocalSelection) -> GroupOrdinals<'_> {
        if matches!(self, Self::Scalar(_)) {
            GroupOrdinals::Scalar(rows.len())
        } else {
            GroupOrdinals::Filtered { source: self, rows }
        }
    }

    pub(super) fn len(&self) -> usize {
        match self {
            Self::Scalar(rows) => *rows,
            Self::Grouped(groups) => groups.values.len(),
            Self::Known(groups) => groups.len(),
            Self::Filtered { rows, .. } => rows.len(),
        }
    }

    pub(super) fn at(&self, row: usize) -> usize {
        debug_assert!(row < self.len());
        match self {
            Self::Scalar(_) => 0,
            Self::Grouped(groups) => groups.values[row],
            Self::Known(groups) => groups[row],
            Self::Filtered { source, rows } => {
                source.at(rows.get(row).expect("filtered group position"))
            }
        }
    }

    /// Combine only adjacent *resolved* group ordinals. The next batch may
    /// repeat a group or assign entirely different codes to the same values.
    /// Source rows can be discontiguous or repeated after a join.
    pub(super) fn count_runs(
        &self,
        column: bool,
        validity: Option<CountValidity<'_>>,
        rows: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
        mut apply: impl FnMut(usize, CountRun) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let validity = if column {
            Some(validity.ok_or_else(|| failed("COUNT validity absent"))?)
        } else {
            None
        };
        let preserve_prefix = rows.is_some()
            || matches!(validity, Some(CountValidity::Keys(_)))
            || !matches!(self, Self::Scalar(_));
        let mut emit = |group, weight: usize| -> Result<()> {
            apply(
                group,
                CountRun {
                    weight: u64::try_from(weight).map_err(vortex_error)?,
                    preserve_prefix,
                },
            )
        };
        let validity = match validity {
            Some(CountValidity::Keys(keys)) => {
                if rows.is_some() || keys.len() != self.len() {
                    return Err(failed("COUNT group ordinals changed row count"));
                }
                return self.count_by(
                    context,
                    |row| {
                        let (values, position) = keys.at(row)?;
                        Ok(!values.is_null(position)?)
                    },
                    emit,
                );
            }
            Some(CountValidity::Mask(mask)) => Some(mask),
            None => None,
        };
        if rows.is_some_and(|rows| rows.len() != self.len())
            || (rows.is_none() && validity.is_some_and(|mask| mask.len() != self.len()))
        {
            return Err(failed("COUNT group ordinals changed row count"));
        }
        if let Self::Scalar(len) = self
            && (rows.is_none() || validity.is_none())
        {
            emit(0, validity.map_or(*len, Mask::true_count))?;
            return context.check_cancelled();
        }

        self.count_by(
            context,
            |row| {
                let Some(validity) = validity else {
                    return Ok(true);
                };
                let source = rows.map_or(row, |rows| rows[row]);
                if source >= validity.len() {
                    return Err(failed("COUNT source row exceeds validity"));
                }
                Ok(validity.value(source))
            },
            emit,
        )
    }

    fn count_by(
        &self,
        context: &NativeExecutionContext<'_>,
        present: impl Fn(usize) -> Result<bool>,
        mut emit: impl FnMut(usize, usize) -> Result<()>,
    ) -> Result<()> {
        let mut current = 0;
        // The weight is bounded by the number of ordinals in this batch.
        let mut weight = 0;
        for (row, group) in self.iter() {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if current != group {
                if weight != 0 {
                    emit(current, weight)?;
                }
                current = group;
                weight = 0;
            }
            weight += usize::from(present(row)?);
        }
        if weight != 0 {
            emit(current, weight)?;
        }
        context.check_cancelled()
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = (usize, usize)> + '_ {
        (0..self.len()).map(|row| (row, self.at(row)))
    }

    pub(super) fn bind_numeric(
        &self,
        owner: &NativeNumericOwner,
        rows: Option<&[usize]>,
    ) -> Result<()> {
        if rows.map_or(owner.len(), <[usize]>::len) != self.len() {
            return Err(failed("numeric group ordinals changed row count"));
        }
        #[cfg(any(all(test, debug_assertions), feature = "native-plan-observation"))]
        if self.len() != 0 {
            observe_computation!(also_debug; aggregate_numeric_bound_batches += 1, aggregate_numeric_bound_rows += self.len() as u64);
        }
        Ok(())
    }

    // Dispatch type and validity once per batch. NULLs still visit the
    // cancellation boundary. Floating inputs retain their original order.
    pub(super) fn visit_integer(
        &self,
        owner: &NativeNumericOwner,
        rows: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
        mut update: impl FnMut(usize, i128) -> Result<()>,
    ) -> Result<()> {
        self.bind_numeric(owner, rows)?;
        let visit = |row: usize, value| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(value) = value {
                update(self.at(row), value)?;
            }
            Ok(())
        };
        match rows {
            Some(rows) => owner.visit_selected_integer(rows, visit),
            None => owner.visit_integer(visit),
        }
    }

    pub(super) fn visit_numeric(
        &self,
        owner: &NativeNumericOwner,
        rows: Option<&[usize]>,
        context: &NativeExecutionContext<'_>,
        mut update: impl FnMut(usize, f64, bool) -> Result<()>,
    ) -> Result<()> {
        self.bind_numeric(owner, rows)?;
        let visit = |row: usize, value, integer| {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            if let Some(value) = value {
                update(self.at(row), value, integer)?;
            }
            Ok(())
        };
        match rows {
            Some(rows) => owner.visit_selected_numeric(rows, visit),
            None => owner.visit_numeric(visit),
        }
    }
}
