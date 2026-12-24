//! The adapter supplies generation-bound positions, groups and exact row selections.
//! Native relational operators, never this decoder, choose ranking winners.

use super::{
    Arc, ColumnarReadReport, ColumnarReader, NativeExecutionContext, PreparedColumnarSource,
    Result, failed,
};

use crate::local_primitives::native_capacity::ReservedVec;

#[path = "ranked_admission.rs"]
mod admission;

/// One admitted copy of the demand serves both phases. Only groups that
/// actually deliver rows need an overlap observation. A zero-row group can
/// never qualify for the payload phase.
pub(crate) struct Ranking<'a> {
    demand: &'a PreparedColumnarSource,
    pub(crate) phase: Arc<PreparedColumnarSource>,
    pub(crate) reuse_keys: bool,
    winners: Option<Arc<ReservedVec<u64>>>,
    visits: Vec<Visit>,
    next_group: usize,
    shared_reads: usize,
    shared_hits: u64,
}

#[derive(Default, Clone, Copy)]
struct Visit {
    decoded: bool,
    covered: bool,
}

impl Ranking<'_> {
    pub(crate) fn open(&self, context: &NativeExecutionContext<'_>) -> Result<ColumnarReader> {
        let mut reader = self.phase.open(context)?;
        reader.ranked_positions.clone_from(&self.winners);
        Ok(reader)
    }

    /// Observe one group, irrespective of how many batches it yields.
    /// Prior coverage can make a key visit entirely free of physical reads.
    pub(crate) fn observe(&mut self, reader: &ColumnarReader) -> Result<()> {
        let next_group = reader
            .import_reader
            .as_ref()
            .map_or(reader.next_group, |r| r.next_group);
        if next_group == self.next_group {
            return Ok(());
        }
        let index = next_group
            .checked_sub(1)
            .filter(|_| Arc::ptr_eq(&reader.prepared, &self.phase))
            .ok_or_else(|| failed("ranked batch has no active source group"))?;
        let visit = self
            .visits
            .get_mut(index)
            .ok_or_else(|| failed("ranked batch exceeded its admitted groups"))?;
        let decoded = reader.active.is_some() || reader.import_reader.is_some();
        let covered = reader
            .coverage
            .as_ref()
            .is_some_and(|c| c.hit_fields() != 0);
        self.shared_reads += usize::from(visit.decoded && decoded);
        self.shared_hits += u64::from(visit.covered && covered);
        *visit = Visit { decoded, covered };
        self.next_group = next_group;
        Ok(())
    }

    /// Compact the original, ordered group list in place. The winning set
    /// can only narrow the admitted groups. Keys may repeat across columns,
    /// but source positions must be unique and strictly increasing.
    pub(crate) fn select(
        &mut self,
        positions: &[u64],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        context.check_cancelled()?;
        self.demand
            .source
            .validate_generation_controlled(context.cancellation())?;
        let phase = Arc::get_mut(&mut self.phase)
            .ok_or_else(|| failed("ranked selection requires closing the rank reader"))?;
        let groups = &mut phase.row_groups;
        let mut read = 0;
        let mut kept = 0;
        let mut previous = None;
        for &position in positions {
            context.check_cancelled()?;
            if previous.is_some_and(|old| old >= position) {
                return Err(failed(
                    "selected source positions must be strictly increasing",
                ));
            }
            while let Some(group) = groups.get(read) {
                if position < add(group.first_row, group.rows)? {
                    break;
                }
                read += 1;
                if read.is_multiple_of(1024) {
                    context.check_cancelled()?;
                }
            }
            let group = *groups
                .get(read)
                .filter(|group| position >= group.first_row)
                .ok_or_else(|| failed("selected position is outside the admitted source groups"))?;
            if previous.is_none_or(|row| row < group.first_row) {
                groups[kept] = group;
                self.visits[kept] = self.visits[read];
                kept += 1;
            }
            previous = Some(position);
        }
        phase.region_selection = Some(super::decisions::RegionSelection::selected(
            groups.len(),
            kept,
        )?);
        groups.truncate(kept);
        self.visits.truncate(kept);
        if self.reuse_keys {
            let mut winners = ReservedVec::new(context.memory())?;
            winners.reserve(positions.len())?;
            winners.values.extend_from_slice(positions);
            self.winners = Some(Arc::new(winners));
            // Keep the key indices at the front until the complement has
            // been formed. The original grant holds both disjoint sets.
            let keys = phase.projection.len();
            for &index in &self.demand.projection {
                if !phase.projection[..keys].contains(&index) {
                    phase.projection.push(index);
                }
            }
            phase.projection.drain(..keys);
        } else {
            phase.projection.clear();
            phase.projection.extend_from_slice(&self.demand.projection);
        }
        self.next_group = 0;
        Ok(())
    }

    /// Source identity and admission metadata belong to the full demand.
    /// Phase work accumulates exactly like work from disjoint read ranges,
    /// except a physical group or covered region may be visited twice.
    pub(crate) fn finish(
        &self,
        rank: &ColumnarReadReport,
        mut payload: ColumnarReadReport,
    ) -> Result<ColumnarReadReport> {
        payload.merge_range(rank)?;
        if self.reuse_keys {
            // Both projections consist of disjoint primitive leaves.
            payload.projected_columns = self.demand.projection.len();
            payload.physical_leaf_columns = payload
                .physical_leaf_columns
                .checked_add(rank.physical_leaf_columns)
                .filter(|&n| n == payload.projected_columns)
                .ok_or_else(|| failed("ranked projection changed its physical leaves"))?;
        }
        payload.row_groups_read = payload
            .row_groups_read
            .checked_sub(self.shared_reads)
            .ok_or_else(|| failed("ranked group overlap exceeds physical reads"))?;
        payload.native_coverage_regions = payload
            .native_coverage_regions
            .checked_sub(self.shared_hits)
            .ok_or_else(|| failed("ranked region overlap exceeds covered regions"))?;
        Ok(payload)
    }
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| failed("ranked source extent or byte count overflow"))
}
