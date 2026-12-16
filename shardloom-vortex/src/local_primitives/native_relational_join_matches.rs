//! The ordinary join supplies exact, ordered probe positions to a consumer.
//! Only a unique build may lend a payload row. Semi and anti joins lend
//! just the selected probe positions, irrespective of build multiplicity.

use super::super::{native_local_selection::Take, native_relational_matches::ProbeRows};
use super::{
    Join, Kind, NativeExecutionContext, ReservedVec, Result, RowIndex, SourceRow, Spec, Table,
    failed,
};

/// A null-extended position has no address in the retained build. Bind it
/// once as a checked native selection, shared by every selected build field.
pub(in crate::local_primitives) enum BuildRows<'a> {
    Borrowed(Option<&'a [usize]>),
    Nullable(Take),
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

    fn push(&mut self, ordinal: Option<usize>) -> Result<()> {
        match self {
            Self::Omitted => {}
            Self::Exact(rows) => rows
                .values
                .push(ordinal.ok_or_else(|| failed("required join build coordinate is absent"))?),
            Self::Nullable { rows, missing } => {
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
                let positions =
                    Take::indexed(source_len, rows.values.len(), *missing, context, |i| {
                        Ok(rows.values[i].get())
                    })?;
                consume(parents, BuildRows::Nullable(positions))?;
                *missing = false;
                rows.values.clear();
            }
        }
        parents.clear();
        Ok(())
    }
}

impl Spec {
    /// These joins emit at most one row per probe after the build check.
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

    pub(in crate::local_primitives) fn match_positions(
        &mut self,
        left: &impl ProbeRows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        if !self.supplies_positions() || batch_rows == 0 {
            return Err(failed("exact join position contract is absent"));
        }
        let mut parents = ReservedVec::new(context.memory())?;
        parents.reserve(batch_rows)?;
        let mut right = BuildBuffer::new(&self.spec, batch_rows, context)?;
        // Even if no payload is requested, an outer join must preserve
        // absent probes or mark matched rows before finishing the build.
        let probe_only = !self.spec.outer() && !self.spec.needs_build_columns();
        // As for ordinary output, admit required positions before optional
        // integer addressing. A membership set already owns its lookup.
        if self.membership.is_none() {
            self.integer
                .prepare_once(&self.spec, &self.right, &self.index, left, context)?;
        }
        let integer = self.integer.probe(left)?;
        self.consume_equijoin(
            left,
            context,
            integer.as_ref(),
            probe_only,
            &mut |position, ordinal| {
                self.mark_accepted(ordinal);
                right.push(ordinal)?;
                parents.values.push(position);
                if parents.values.len() == batch_rows {
                    right.flush(&mut parents.values, self.right.rows(), context, consume)?;
                }
                Ok(())
            },
        )?;
        right.flush(&mut parents.values, self.right.rows(), context, consume)?;
        context.check_cancelled()
    }
}
