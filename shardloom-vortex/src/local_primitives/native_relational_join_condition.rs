//! Evaluate ON over one bounded candidate batch before extending unmatched rows.

use super::super::{
    native_capacity::{bytes, has_headroom},
    native_local_selection::LocalSelection,
    native_relational_batch::Table,
    native_relational_index::Rows as Matches,
    native_relational_keys::KeyColumn,
    native_relational_order::Rows,
};
use super::{
    ArrayRef, Batch, Condition, DType, FieldNames, Join, NativeExecutionContext, ReservedVec,
    Result, Side, Spec, StructArray, Validity, logical_field_from_native_array, take_column,
    take_indices, vortex_error,
};

enum Candidates<'a> {
    All(std::ops::Range<usize>),
    Key(Matches<'a>),
    Empty,
}

impl Candidates<'_> {
    fn next_batch(
        &mut self,
        source_rows: usize,
        limit: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<LocalSelection> {
        context.check_cancelled()?;
        match self {
            Self::All(rows) => {
                let start = rows.start;
                rows.start = start.saturating_add(limit).min(rows.end);
                Ok(LocalSelection::run(source_rows, start..rows.start))
            }
            Self::Key(rows) => {
                LocalSelection::from_increasing(source_rows, limit, context, || Ok(rows.next()))
            }
            Self::Empty => Ok(LocalSelection::run(source_rows, 0..0)),
        }
    }
}

impl Join<'_> {
    pub(super) fn consume_condition(
        &self,
        left: &Batch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        if self.consume_build_filter(left, context, batch_rows, emit)? {
            return Ok(());
        }
        let spec = &self.spec;
        for row in 0..left.array.len() {
            context.check_cancelled()?;
            let mut candidates = if spec.left_keys.is_empty() {
                Candidates::All(0..self.right.rows())
            } else {
                match self.lookup(left, row, context)? {
                    Some(entry) => Candidates::Key(self.index.rows(entry)?),
                    None => Candidates::Empty,
                }
            };
            let mut matched = false;
            loop {
                let batch = candidates.next_batch(self.right.rows(), batch_rows, context)?;
                if batch.is_empty() {
                    break;
                }
                let rows = batch.rows();
                let selected =
                    spec.select_candidates(&left.array, &self.right, row, rows, context)?;
                matched |= !selected.is_empty();
                if matched && spec.short_circuit() {
                    break;
                }
                for position in selected.iter() {
                    emit(row, Some(rows.at(position)))?;
                }
            }
            if spec.keep_unpaired_left(matched) {
                emit(row, None)?;
            }
        }
        Ok(())
    }
    /// Evaluate the same right-only ON expression on coordinates from several
    /// lookups. Never scan unmatched build rows. A probe can span batches and
    /// still contributes just one null extension if every candidate failed.
    fn consume_build_filter(
        &self,
        left: &Batch,
        context: &NativeExecutionContext<'_>,
        limit: usize,
        emit: &mut impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<bool> {
        let spec = &self.spec;
        if limit < 2
            || left.array.len() < 2
            || spec.short_circuit()
            || spec.left_keys.is_empty()
            || !spec.condition.as_ref().is_some_and(|c| c.can_batch_build())
            || !(0..spec.left_keys.len()).all(|key| {
                left.key_column(key)
                    .is_some_and(KeyColumn::validated_storage)
            })
        {
            return Ok(false);
        }
        let limit = limit.min(self.right.rows());
        // The gather, selection and output remain charged by their owners.
        // Admit extra coordinates only if there is room for both buffers.
        if limit < 2 || !has_headroom(context.memory(), bytes::<[usize; 2]>(limit)?) {
            return Ok(false);
        }
        let Some(mut probes) = ReservedVec::try_with_capacity(context.memory(), limit)? else {
            return Ok(false);
        };
        let Some(mut builds) = ReservedVec::try_with_capacity(context.memory(), limit)? else {
            return Ok(false);
        };

        // Only accepted pairs advance this cursor. It skips duplicate probe
        // positions, including duplicates straddling two candidate batches.
        let keep = spec.keep_unpaired_left(false);
        let mut next = 0_usize;
        let mut flush = |probes: &[usize], builds: &[usize]| -> Result<()> {
            let Some(&first) = probes.first() else {
                return Ok(());
            };
            let selected = spec.select_candidates(
                &left.array,
                &self.right,
                first,
                Rows::Positions(builds),
                context,
            )?;
            for position in selected.iter() {
                let row = probes[position];
                if keep {
                    for missing in next..row {
                        if missing.is_multiple_of(1024) {
                            context.check_cancelled()?;
                        }
                        emit(missing, None)?;
                    }
                }
                emit(row, Some(builds[position]))?;
                next = row + 1;
            }
            Ok(())
        };
        for row in 0..left.array.len() {
            context.check_cancelled()?;
            if let Some(entry) = self.lookup(left, row, context)? {
                for build in self.index.rows(entry)? {
                    probes.values.push(row);
                    builds.values.push(build);
                    if builds.values.len() == limit {
                        flush(&probes.values, &builds.values)?;
                        probes.values.clear();
                        builds.values.clear();
                    }
                }
            }
        }
        flush(&probes.values, &builds.values)?;
        if keep {
            for missing in next..left.array.len() {
                if missing.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
                emit(missing, None)?;
            }
        }
        Ok(true)
    }
}

impl Spec {
    /// Results are local to the complete candidate batch, never global build
    /// row numbers. Semi and anti joins need only the first surviving position.
    pub(super) fn select_candidates(
        &self,
        left: &ArrayRef,
        right: &Table,
        row: usize,
        rows: Rows<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<LocalSelection> {
        context.check_cancelled()?;
        let Some(condition) = &self.condition else {
            return Ok(LocalSelection::all(rows.len()));
        };
        condition.evaluate(left, right, row, rows, self.short_circuit(), context)
    }
}

impl Condition {
    pub(super) fn can_batch_build(&self) -> bool {
        // A single infallible field preserves candidate validation order.
        // Mixed sides, multiple fields and strict expressions keep their
        // per-probe boundary.
        matches!(self.columns.as_slice(), [(Side::Right, _)])
            && matches!(
                self.fields.as_slice(),
                [(_, DType::Bool(_) | DType::Utf8(_))]
            )
            && self.expression.is_infallible_for_join_pushdown(true)
    }

    fn evaluate(
        &self,
        left: &ArrayRef,
        right: &Table,
        row: usize,
        rows: Rows<'_>,
        first_only: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<LocalSelection> {
        #[cfg(all(test, debug_assertions))]
        super::super::native_relational_observation::record(|counts| {
            counts.join_condition_batches += 1;
            counts.join_condition_rows += rows.len() as u64;
        });
        let needed = |side| self.columns.iter().any(|(source, _)| *source == side);
        let gather = needed(Side::Right)
            .then(|| right.gather_ordered(rows, context))
            .transpose()?;
        let left_indices = needed(Side::Left)
            .then(|| take_indices(left.len(), rows.len(), false, context, |_| Ok(Some(row))))
            .transpose()?;
        let mut columns = ReservedVec::new(context.memory())?;
        columns.reserve(self.fields.len())?;
        for ((side, name), (_, dtype)) in self.columns.iter().zip(&self.fields) {
            columns.values.push(match side {
                Side::Left => take_column(
                    &logical_field_from_native_array(left, name)?,
                    left_indices.as_ref().expect("left condition field"),
                    dtype,
                    context,
                )?,
                Side::Right => gather
                    .as_ref()
                    .expect("right condition field")
                    .column(name, dtype, context)?,
            });
        }
        let (columns, _ownership) = columns.into_parts();
        drop((gather, left_indices));
        let input = StructArray::try_new(
            self.fields
                .iter()
                .map(|(name, _)| name.as_str())
                .collect::<FieldNames>(),
            columns,
            rows.len(),
            Validity::NonNullable,
        )
        .map_err(vortex_error)
        .map(vortex::array::IntoArray::into_array)?;
        self.expression.filter_matches(&input, context, first_only)
    }
}
