//! The ordinary join supplies exact, ordered probe positions to a consumer.
//! Inner joins can lend each ordered match, including repeats. Outer
//! joins require a unique build. Semi and anti joins lend only the probe.

use super::super::{native_local_selection::Take, native_relational_matches::ProbeRows};
use super::{
    Join, Kind, NativeExecutionContext, ReservedVec, Result, RowIndex, SourceRow, Spec, Table,
    failed,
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
            && self.condition.is_none()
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
        self.kind == Kind::Inner && self.admits_positions() && !index.has_duplicates()
    }
}

impl Join<'_> {
    pub(in crate::local_primitives) fn supplies_positions(&self) -> bool {
        self.at_most_one_position()
            || (self.build_finished
                && self.spec.kind == Kind::Inner
                && self.spec.admits_positions()
                && self.membership.is_none())
    }

    /// A duplicate-preserving inner join must keep its complete match
    /// enumeration even when no build field is requested.
    pub(in crate::local_primitives) fn at_most_one_position(&self) -> bool {
        self.build_finished
            && self.spec.admits_positions()
            && if self.spec.short_circuit() {
                self.membership.is_some()
            } else {
                self.membership.is_none() && !self.index.has_duplicates()
            }
    }

    pub(in crate::local_primitives) fn right_table(&self) -> &Table {
        &self.right
    }
}

/// The single-owner probe can still admit integer addressing from its
/// first physical batch. Range probes share the index prepared at seal.
pub(in crate::local_primitives) enum PositionProbe<'a, 'p> {
    Local(&'a mut Join<'p>),
    Shared(&'a Join<'p>),
}

impl PositionProbe<'_, '_> {
    pub(in crate::local_primitives) fn match_positions(
        self,
        left: &impl ProbeRows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        let join = match &self {
            Self::Local(join) => &**join,
            Self::Shared(join) => *join,
        };
        if !join.supplies_positions() || batch_rows == 0 {
            return Err(failed("exact join position contract is absent"));
        }
        let mut parents = ReservedVec::new(context.memory())?;
        parents.reserve(batch_rows)?;
        let mut right = BuildBuffer::new(&join.spec, batch_rows, context)?;
        // Even if no payload is requested, an outer join must preserve
        // absent probes or mark matched rows before finishing the build.
        let probe_only =
            !join.spec.outer() && !join.spec.needs_build_columns() && join.at_most_one_position();
        // As for ordinary output, admit required positions before optional
        // integer addressing. A membership set already owns its lookup.
        let join = match self {
            Self::Local(join) => {
                if join.membership.is_none() {
                    join.integer.prepare_once(
                        &join.spec,
                        &join.right,
                        &join.index,
                        left,
                        context,
                    )?;
                }
                &*join
            }
            Self::Shared(join) => join,
        };
        let integer = join.integer.probe(left)?;
        // Respect both the output capacity and the original input page.
        // A hot key can fill many pages for a single probe. Keep visiting
        // its original ordered chain after each synchronous flush.
        for start in (0..left.len()).step_by(batch_rows) {
            context.check_cancelled()?;
            let end = start.saturating_add(batch_rows).min(left.len());
            join.consume_equijoin(
                left,
                start..end,
                context,
                integer.as_ref(),
                probe_only,
                &mut |position, ordinal| {
                    join.mark_accepted(ordinal);
                    right.push(ordinal, join.right.rows())?;
                    parents.values.push(position);
                    if parents.values.len() == batch_rows {
                        right.flush(&mut parents.values, join.right.rows(), context, consume)?;
                    }
                    Ok(())
                },
            )?;
            right.flush(&mut parents.values, join.right.rows(), context, consume)?;
        }
        context.check_cancelled()
    }
}
