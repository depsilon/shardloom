//! Exact unique matches from the existing completed join index. The consumer
//! owns validation barriers; no joined payload arrays are produced here.

use super::super::native_relational_matches::ProbeRows;
use super::{
    Join, Kind, NativeExecutionContext, ReservedVec, Result, RowIndex, Spec, Table, failed,
};

type MatchConsumer<'a> = dyn FnMut(&[usize], &[usize]) -> Result<()> + 'a;

impl Spec {
    /// Called only after sealing the ordinary build index.
    pub(super) fn unique_inner(&self, index: &RowIndex) -> bool {
        self.kind == Kind::Inner
            && self.asof.is_none()
            && self.condition.is_none()
            && !self.left_keys.is_empty()
            && !index.has_duplicates()
    }
}

impl Join<'_> {
    pub(in crate::local_primitives) fn unique_inner(&self) -> bool {
        self.build_finished && self.membership.is_none() && self.spec.unique_inner(&self.index)
    }

    pub(in crate::local_primitives) fn right_table(&self) -> &Table {
        &self.right
    }

    pub(in crate::local_primitives) fn match_unique(
        &mut self,
        left: &impl ProbeRows,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut MatchConsumer<'_>,
    ) -> Result<()> {
        if !self.unique_inner() || batch_rows == 0 {
            return Err(failed("unique join match contract is absent"));
        }
        let mut parents = ReservedVec::new(context.memory())?;
        let mut right = ReservedVec::new(context.memory())?;
        parents.reserve(batch_rows)?;
        right.reserve(batch_rows)?;
        // Match the ordinary admission order: mandatory keys/coordinates first.
        self.integer
            .prepare_once(&self.spec, &self.right, &self.index, left, context)?;
        let integer = self.integer.probe(left)?;
        for position in 0..left.len() {
            if position.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            let entry = if let Some(integer) = &integer {
                integer.entry(position)
            } else {
                left.hash(position, false)?
                    .map(|hash| {
                        self.index.find(hash, context.cancellation(), |right| {
                            let (batch, ordinal) = self.right.locate_batch(right)?;
                            left.equal_batch(position, batch, ordinal, false)
                        })
                    })
                    .transpose()?
                    .flatten()
            };
            if let Some(entry) = entry {
                let ordinal = self
                    .index
                    .rows(entry)?
                    .next()
                    .ok_or_else(|| failed("unique join entry has no row"))?;
                parents.values.push(position);
                right.values.push(ordinal);
                if parents.values.len() == batch_rows {
                    consume(&parents.values, &right.values)?;
                    parents.values.clear();
                    right.values.clear();
                }
            }
        }
        if !parents.values.is_empty() {
            consume(&parents.values, &right.values)?;
        }
        context.check_cancelled()
    }
}
