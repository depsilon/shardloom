//! The ordinary join supplies exact, ordered probe positions to a consumer.
//! Inner and outer joins lend each matching pair, including repeats. Outer
//! joins also preserve missing positions. Semi and anti joins lend only the probe.

use super::super::{
    native_local_selection::Take,
    native_relational_keys::KeyView,
    native_relational_matches::{Checked, Origin, ProbeRows},
};
use super::output::ProbeCheck;
use super::{
    Coverage, Join, Kind, NativeExecutionContext, ReservedVec, Result, RowIndex, SourceRow, Spec,
    Table, failed,
};

pub(in crate::local_primitives) enum BuildRows<'a> {
    Borrowed(Option<&'a [usize]>),
    Nullable(NullableBuild<'a>),
}

/// The join owns these positions until its flush returns. Each present
/// ordinal was checked against this exact build before it entered the buffer.
#[derive(Clone, Copy)]
pub(in crate::local_primitives) struct NullableBuild<'a> {
    rows: &'a [SourceRow],
    source_len: usize,
    missing: bool,
}

impl<'a> NullableBuild<'a> {
    pub(in crate::local_primitives) fn rows(self) -> &'a [SourceRow] {
        self.rows
    }

    pub(in crate::local_primitives) fn check_extent(self, len: usize) -> Result<()> {
        if self.source_len != len {
            return Err(failed("native selection source extent changed"));
        }
        Ok(())
    }

    pub(in crate::local_primitives) fn take(
        self,
        len: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Take> {
        self.check_extent(len)?;
        Take::indexed(len, self.rows.len(), self.missing, context, |i| {
            Ok(self.rows[i].get())
        })
    }
}

type MatchConsumer<'a> = dyn FnMut(&[usize], BuildRows<'_>) -> Result<()> + 'a;

/// An input page ends even when no probe found a match. A duplicate
/// chain can fill several output pages before that boundary.
pub(in crate::local_primitives) enum MatchEvent<'a> {
    Pair(usize, Option<usize>),
    /// One exact lookup. Keep the sealed entry intact until its consumer
    /// has decided whether it needs physical rows in duplicate order.
    Bucket {
        probe: usize,
        index: &'a RowIndex,
        entry: usize,
    },
    End,
}

impl MatchEvent<'_> {
    #[inline]
    pub(in crate::local_primitives) fn pairs(
        self,
        mut emit: impl FnMut(usize, Option<usize>) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::Pair(probe, build) => emit(probe, build),
            Self::Bucket {
                probe,
                index,
                entry,
            } => {
                for build in index.rows(entry)? {
                    emit(probe, Some(build))?;
                }
                Ok(())
            }
            Self::End => Err(failed("join page boundary supplied as a match")),
        }
    }
}

#[cfg(feature = "native-plan-observation")]
fn record_restriction(
    inputs: usize,
    kept: usize,
    early: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    context.observe_physical(|work| {
        let c = &mut work.counts;
        c.position_restriction_inputs = c.position_restriction_inputs.saturating_add(inputs as u64);
        c.position_restriction_rows = c.position_restriction_rows.saturating_add(kept as u64);
        if early {
            c.position_writes_avoided = c
                .position_writes_avoided
                .saturating_add((inputs - kept) as u64);
        }
    })
}

enum BuildBuffer {
    Omitted,
    Exact(ReservedVec<usize>),
    Nullable {
        rows: ReservedVec<SourceRow>,
        missing: bool,
    },
}

impl BuildBuffer {
    fn new(spec: &Spec, batch_rows: usize, context: &NativeExecutionContext<'_>) -> Result<Self> {
        if !spec.needs_build_columns() {
            return Ok(Self::Omitted);
        }
        if spec.null_extends_build() {
            let mut rows = ReservedVec::new(context.memory())?;
            rows.reserve(batch_rows)?;
            return Ok(Self::Nullable {
                rows,
                missing: false,
            });
        }
        let mut rows = ReservedVec::new(context.memory())?;
        rows.reserve(batch_rows)?;
        Ok(Self::Exact(rows))
    }

    fn push(&mut self, ordinal: Option<usize>, source_len: usize) -> Result<()> {
        match self {
            Self::Omitted => {}
            Self::Exact(rows) => rows
                .values
                .push(ordinal.ok_or_else(|| failed("required join build coordinate is absent"))?),
            Self::Nullable { rows, missing } => {
                if ordinal.is_some_and(|row| row >= source_len) {
                    return Err(failed("match source ordinal exceeds its native column"));
                }
                *missing |= ordinal.is_none();
                rows.values.push(SourceRow::new(ordinal)?);
            }
        }
        Ok(())
    }

    fn flush(
        &mut self,
        parents: &mut Vec<usize>,
        source_len: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        if parents.is_empty() {
            return Ok(());
        }
        match self {
            Self::Omitted => consume(parents, BuildRows::Borrowed(None))?,
            Self::Exact(rows) => {
                consume(parents, BuildRows::Borrowed(Some(&rows.values)))?;
                rows.values.clear();
            }
            Self::Nullable { rows, missing } => {
                context.check_cancelled()?;
                consume(
                    parents,
                    BuildRows::Nullable(NullableBuild {
                        rows: &rows.values,
                        source_len,
                        missing: *missing,
                    }),
                )?;
                *missing = false;
                rows.values.clear();
            }
        }
        parents.clear();
        Ok(())
    }
}

impl Spec {
    /// The build check determines whether one or many positions are possible.
    /// A membership result has no build values, including validation-only fields.
    pub(in crate::local_primitives) fn admits_positions(&self) -> bool {
        self.asof.is_none()
            && self
                .condition
                .as_ref()
                .is_none_or(|condition| !self.short_circuit() && condition.can_batch_build())
            && !self.left_keys.is_empty()
            && self.left_keys.len() == self.right_keys.len()
            && (self.kind == Kind::Inner
                || self.outer()
                || (self.short_circuit() && !self.needs_build_columns()))
    }

    pub(in crate::local_primitives) fn outer(&self) -> bool {
        self.null_extends_build() || self.tracks_build_matches()
    }

    /// Called only after sealing the ordinary build index.
    pub(super) fn unique_inner(&self, index: &RowIndex) -> bool {
        self.kind == Kind::Inner
            && self.condition.is_none()
            && self.admits_positions()
            && !index.has_duplicates()
    }
}

/// Only a complete, unrestricted, unique inner index may produce a map.
/// Missing and NULL keys both reject a row under ordinary equality. A
/// declined or incomplete lookup never publishes either representation.
pub(in crate::local_primitives) enum DimensionMap {
    Complete(ReservedVec<u32>),
    Selective(ReservedVec<u32>),
}

impl DimensionMap {
    pub(in crate::local_primitives) const ABSENT: u32 = u32::MAX;
}

impl Join<'_> {
    /// Each row of an accepted join contributes one position per match.
    /// Outer joins can repeat either side. Their missing positions and
    /// unmatched build rows retain the ordinary outer join contract.
    pub(in crate::local_primitives) fn supplies_positions(&self) -> bool {
        self.build_finished
            && self.spec.admits_positions()
            && (self.spec.short_circuit() == self.summary.is_some())
    }

    pub(in crate::local_primitives) fn lends_unrestricted_positions(&self) -> bool {
        self.supplies_positions() && self.coverage.is_none()
    }

    pub(in crate::local_primitives) fn unique_inner_positions(&self) -> bool {
        self.lends_unrestricted_positions()
            && self.spec.unique_inner(&self.index)
            && self.spec.needs_build_columns()
    }

    /// Only a unique index allows eliding the duplicate iterator or
    /// assuming a one-to-one upper bound on a probe range.
    pub(in crate::local_primitives) fn at_most_one_position(&self) -> bool {
        self.build_finished
            && self.spec.admits_positions()
            && if self.spec.short_circuit() {
                self.summary.is_some()
            } else {
                self.summary.is_none() && !self.index.has_duplicates()
            }
    }

    /// A repeating build has at least two rows. That fanout also covers
    /// one missing match for a preserved probe. Build tails run once later.
    pub(in crate::local_primitives) fn match_bound(&self, rows: u64) -> Option<u64> {
        if let Some(limit) = self.count_bound() {
            rows.checked_mul(limit)
        } else if self.at_most_one_position() {
            Some(rows)
        } else {
            rows.checked_mul(u64::try_from(self.right_table().rows()).ok()?.max(1))
        }
    }

    /// A full build retains batches prepared from this exact, ordered key list.
    /// Summary indexes can represent another domain and have no such owner.
    pub(in crate::local_primitives) fn retained_key(&self, name: &str) -> Option<usize> {
        if !self.build_finished || self.summary.is_some() {
            return None;
        }
        self.spec.right_keys.iter().position(|key| key == name)
    }

    pub(in crate::local_primitives) fn right_table(&self) -> &Table {
        &self.right
    }

    /// A later restriction may discard pairs before the child validates them.
    /// Its entire probe projection, including hidden fields, must already
    /// have passed the preceding barrier at the same source coordinates.
    pub(in crate::local_primitives) fn accepts_parent(
        &self,
        prior: &[Origin],
        columns: &[Origin],
    ) -> bool {
        match self.coverage {
            None => true,
            Some(Coverage::Matched(_)) => false,
            Some(Coverage::Possible(_) | Coverage::Paired(_)) => {
                columns.len() == self.spec.columns.len()
                    && self
                        .spec
                        .columns
                        .iter()
                        .zip(columns)
                        .all(|((side, _), field)| {
                            *side != super::Side::Left || prior.contains(field)
                        })
            }
        }
    }

    fn restrict_positions(
        &self,
        check: ProbeCheck<'_>,
        parents: &mut Vec<usize>,
        build: &mut ReservedVec<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        #[cfg(feature = "native-plan-observation")]
        let before = parents.len();
        self.select_positions(check, parents, &mut build.values, Some, context)?;
        #[cfg(feature = "native-plan-observation")]
        if before != 0 && matches!(self.coverage, Some(Coverage::Possible(_))) {
            record_restriction(before, parents.len(), false, context)?;
        }
        Ok(())
    }

    // Keep the original page boundaries, including rejected matches.
    // A proved probe can consult the sealed bitmap before writing either
    // coordinate. A long rejected run still checks for cancellation.
    fn screened_positions(
        &self,
        left: &impl ProbeRows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        possible: &vortex::buffer::BitBuffer,
        (mut parents, mut right): (ReservedVec<usize>, BuildBuffer),
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        let integer = self.integer.probe(left)?;
        let mut candidates = 0usize;
        let finish = |candidates: &mut usize,
                      parents: &mut Vec<usize>,
                      right: &mut BuildBuffer,
                      consume: &mut MatchConsumer<'_>| {
            let inputs = std::mem::take(candidates);
            if inputs != 0 {
                #[cfg(all(test, debug_assertions))]
                super::super::native_relational_observation::record(|c| {
                    c.join_output_rejections += (inputs - parents.len()) as u64;
                    c.join_position_writes_avoided += (inputs - parents.len()) as u64;
                });
                #[cfg(feature = "native-plan-observation")]
                record_restriction(inputs, parents.len(), true, context)?;
                right.flush(parents, self.right.rows(), context, consume)?;
            }
            Ok(())
        };
        self.visit_pages(
            left,
            context,
            batch_rows,
            integer.as_ref(),
            |event| match event {
                MatchEvent::End => {
                    finish(&mut candidates, &mut parents.values, &mut right, consume)
                }
                matches => matches.pairs(|position, ordinal| {
                    if candidates.is_multiple_of(1024) {
                        context.check_cancelled()?;
                    }
                    let at = ordinal
                        .filter(|&at| at < possible.len())
                        .ok_or_else(|| failed("inner join requires a valid build ordinal"))?;
                    candidates += 1;
                    if possible.value(at) {
                        right.push(Some(at), self.right.rows())?;
                        parents.values.push(position);
                    }
                    if candidates == batch_rows {
                        finish(&mut candidates, &mut parents.values, &mut right, consume)?;
                    }
                    Ok(())
                }),
            },
        )
    }

    fn flush_positions(
        &self,
        check: Option<ProbeCheck<'_>>,
        parents: &mut Vec<usize>,
        right: &mut BuildBuffer,
        context: &NativeExecutionContext<'_>,
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        if let (Some(check), BuildBuffer::Exact(build)) = (check, &mut *right) {
            self.restrict_positions(check, parents, build, context)?;
        }
        #[cfg(feature = "native-plan-observation")]
        if self.spec.short_circuit() && !parents.is_empty() {
            context.observe_physical(|work| {
                let total = &mut work.counts.position_membership_rows;
                *total = total.saturating_add(parents.len() as u64);
            })?;
        }
        right.flush(parents, self.right.rows(), context, consume)
    }

    pub(in crate::local_primitives) fn match_positions(
        &self,
        left: &impl ProbeRows,
        parent: Option<(Checked<'_>, &[Origin])>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        if !self.supplies_positions() || batch_rows == 0 {
            return Err(failed("exact join position contract is absent"));
        }
        #[cfg(feature = "native-plan-observation")]
        if self.spec.short_circuit() {
            context.observe_physical(|work| {
                let total = &mut work.counts.position_membership_probes;
                *total = total.saturating_add(left.len() as u64);
            })?;
        }
        let mut parents = ReservedVec::new(context.memory())?;
        parents.reserve(batch_rows)?;
        let mut right = BuildBuffer::new(&self.spec, batch_rows, context)?;
        // Keep the same seal, order and row bounds for both consumers. The
        // first probe owns a batch. A later probe borrows only checked views.
        let pair;
        let (check, paired) = match self.coverage {
            Some(Coverage::Possible(_) | Coverage::Paired(_)) => {
                if let Some((proof, fields)) = parent {
                    let input = left.checked_input(proof)?;
                    if !self.accepts_parent(proof.columns(), fields) {
                        return Err(failed("restricted join requires a complete probe proof"));
                    }
                    let view = self
                        .paired_column()
                        .map(|i| input.view(fields[i]))
                        .transpose()?;
                    (Some(ProbeCheck::Validated), view)
                } else {
                    let array = &left
                        .key_batch()
                        .ok_or_else(|| failed("restricted join requires its original probe batch"))?
                        .array;
                    pair = self.pair_column(array, context)?;
                    (
                        Some(ProbeCheck::Batch(array)),
                        pair.as_ref().map(KeyView::Direct),
                    )
                }
            }
            _ => (None, None),
        };
        if let Some(check) = check
            && matches!(right, BuildBuffer::Exact(_))
            && let Some(possible) = self.early_selection(check, context)?
        {
            return self.screened_positions(
                left,
                context,
                batch_rows,
                possible,
                (parents, right),
                consume,
            );
        }
        let mut selection = self.paired_probe(paired)?;
        let flush =
            |parents: &mut Vec<usize>, right: &mut BuildBuffer, consume: &mut MatchConsumer<'_>| {
                self.flush_positions(check, parents, right, context, consume)
            };
        let mut emit = |parents: &mut Vec<usize>,
                        right: &mut BuildBuffer,
                        position,
                        ordinal,
                        consume: &mut MatchConsumer<'_>| {
            if let Some(filter) = &mut selection
                && !filter.possible(position, ordinal, context)?
            {
                return Ok(());
            }
            self.mark_accepted(ordinal);
            right.push(ordinal, self.right.rows())?;
            parents.push(position);
            if parents.len() == batch_rows {
                flush(parents, right, consume)?;
            }
            Ok(())
        };
        if self.spec.condition.is_some() {
            // Use the ordinary ON evaluator and its candidate order. Only
            // the first join is guaranteed to own a physical probe batch.
            let batch = left.key_batch().ok_or_else(|| {
                failed("conditional join positions require a physical probe batch")
            })?;
            self.consume_condition(batch, context, batch_rows, &mut |position, ordinal| {
                emit(&mut parents.values, &mut right, position, ordinal, consume)
            })?;
            flush(&mut parents.values, &mut right, consume)?;
            return context.check_cancelled();
        }
        let integer = self.integer.probe(left)?;
        self.visit_pages(
            left,
            context,
            batch_rows,
            integer.as_ref(),
            |event| match event {
                MatchEvent::End => flush(&mut parents.values, &mut right, consume),
                matches => matches.pairs(|position, ordinal| {
                    emit(&mut parents.values, &mut right, position, ordinal, consume)
                }),
            },
        )
    }

    /// Translate the validated domain in one pass. Directory entries can
    /// differ from physical rows when a build was reordered or contains NULLs.
    pub(in crate::local_primitives) fn map_dimension_keys(
        &self,
        parts: &super::super::native_relational_keys::SegmentedKeys,
        rows: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<DimensionMap>> {
        use super::super::{
            native_capacity::{bytes, has_headroom},
            native_relational_matches::Operand,
        };

        if !self.unique_inner_positions()
            || rows == 0
            || !has_headroom(context.memory(), bytes::<u32>(rows)?)
        {
            return Ok(None);
        }
        let Some(directory) = self.integer.directory() else {
            return Ok(None);
        };
        let Some(values) = Operand::source(parts, rows)? else {
            return Ok(None);
        };
        let Some(mut map) = ReservedVec::try_with_capacity(context.memory(), rows)? else {
            return Ok(None);
        };
        let mut selective = false;
        for row in 0..rows {
            if row.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let entry = values.value(row)?.and_then(|key| directory.entry(key));
            let Some(entry) = entry else {
                selective = true;
                map.values.push(DimensionMap::ABSENT);
                continue;
            };
            let physical = self.index.unique_match(entry)?;
            if physical >= self.right.rows() {
                return Err(failed("match source ordinal exceeds its native column"));
            }
            let Ok(physical) = u32::try_from(physical) else {
                return Ok(None);
            };
            map.values.push(physical);
        }
        context.check_cancelled()?;
        Ok(Some(if !selective {
            DimensionMap::Complete(map)
        } else if self.right.rows() <= DimensionMap::ABSENT as usize {
            DimensionMap::Selective(map)
        } else {
            // The marker could represent a real physical row.
            return Ok(None);
        }))
    }

    pub(in crate::local_primitives) fn duplicate_entries(&self) -> Option<usize> {
        (self.build_finished && self.summary.is_none() && self.index.has_duplicates())
            .then(|| self.index.unique_rows())
    }

    /// Only the sealed integer directory proves that a later key in the same
    /// page cannot fail lookup after a consumer has evaluated an earlier row.
    /// A decline has emitted nothing and leaves the prepared input intact.
    pub(in crate::local_primitives) fn try_visit_exact(
        &self,
        left: &super::Batch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        visit: impl FnMut(MatchEvent<'_>) -> Result<()>,
    ) -> Result<bool> {
        if !self.supplies_positions()
            || !matches!(self.spec.kind, Kind::Inner | Kind::Left)
            || self.spec.condition.is_some()
            || batch_rows == 0
        {
            return Ok(false);
        }
        let Some(integer) = self.integer.probe(left)? else {
            return Ok(false);
        };
        self.visit_pages(left, context, batch_rows, Some(&integer), visit)?;
        Ok(true)
    }

    fn visit_pages(
        &self,
        left: &impl ProbeRows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        integer: Option<&super::integer::Probe<'_>>,
        mut visit: impl FnMut(MatchEvent<'_>) -> Result<()>,
    ) -> Result<()> {
        // Even if no payload is requested, an outer join must preserve
        // absent probes or mark matched rows before finishing the build.
        let probe_only =
            !self.spec.outer() && !self.spec.needs_build_columns() && self.at_most_one_position();
        for start in (0..left.len()).step_by(batch_rows) {
            context.check_cancelled()?;
            let end = start.saturating_add(batch_rows).min(left.len());
            self.consume_equijoin(left, start..end, context, integer, probe_only, &mut visit)?;
            visit(MatchEvent::End)?;
        }
        context.check_cancelled()
    }
}
