//! The adapter supplies generation-bound positions, groups and exact row selections.
//! Native relational operators, never this decoder, choose ranking winners.

use super::{
    Arc, ColumnarReadReport, ColumnarReader, NativeExecutionContext, PreparedColumnarSource,
    Result, failed,
};

use crate::local_primitives::native_capacity::ReservedVec;

#[path = "ranked_admission.rs"]
mod admission;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Retrieval {
    Regions,
    DisjointRegions,
    SelectedRows,
}

/// One admitted copy of the demand serves both phases. Only groups that
/// actually deliver rows need an overlap observation. A zero-row group can
/// never qualify for the payload phase.
pub(crate) struct Ranking<'a> {
    demand: &'a PreparedColumnarSource,
    pub(crate) phase: Arc<PreparedColumnarSource>,
    retrieval: Retrieval,
    positions: Option<ReservedVec<u64>>,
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

/// A ranked reader may visit one physical group through several batches.
/// Workers own disjoint spans. Return group observations with the read
/// report so only the coordinator accounts for overlap between phases.
pub(crate) struct RankRanges {
    phase: Arc<PreparedColumnarSource>,
    winners: Option<Arc<ReservedVec<u64>>>,
}

pub(crate) struct RangeVisits {
    start: usize,
    previous: usize,
    visits: ReservedVec<Visit>,
}

fn observation(reader: &ColumnarReader) -> (usize, Visit) {
    let next = reader.cursor.next_group;
    let decoded = reader.active.is_some() || reader.prepared.source.chunks.is_none();
    let covered = reader
        .coverage
        .as_ref()
        .is_some_and(|c| c.hit_fields() != 0);
    (next, Visit { decoded, covered })
}

impl RankRanges {
    pub(crate) fn open(
        &self,
        range: std::ops::Range<usize>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(ColumnarReader, RangeVisits)> {
        let mut visits = ReservedVec::new(context.memory())?;
        visits.reserve(range.len())?;
        visits.values.resize(range.len(), Visit::default());
        let start = range.start;
        let mut reader = self
            .phase
            .open_row_group_range(range, None, false, false, context)?;
        reader.ranked_positions.clone_from(&self.winners);
        Ok((
            reader,
            RangeVisits {
                start,
                previous: start,
                visits,
            },
        ))
    }
}

impl RangeVisits {
    pub(crate) fn observe(&mut self, reader: &ColumnarReader) -> Result<()> {
        let (next, visit) = observation(reader);
        if next != self.previous {
            let slot = next
                .checked_sub(self.start + 1)
                .and_then(|i| self.visits.values.get_mut(i))
                .ok_or_else(|| failed("ranked reader left its assigned groups"))?;
            *slot = visit;
            self.previous = next;
        }
        Ok(())
    }
}

impl Ranking<'_> {
    pub(crate) fn reuses_keys(&self) -> bool {
        self.retrieval != Retrieval::Regions
    }

    pub(crate) fn ranges(&self) -> RankRanges {
        RankRanges {
            phase: Arc::clone(&self.phase),
            winners: self.winners.clone(),
        }
    }

    pub(crate) fn merge_visits(&mut self, visits: &RangeVisits) -> Result<()> {
        if visits.start != self.next_group {
            return Err(failed("ranked groups completed out of source order"));
        }
        for &visit in &visits.visits.values {
            self.record(self.next_group + 1, visit)?;
        }
        Ok(())
    }

    pub(crate) fn open(&self, context: &NativeExecutionContext<'_>) -> Result<ColumnarReader> {
        let mut reader = self.phase.open(context)?;
        reader.ranked_positions.clone_from(&self.winners);
        Ok(reader)
    }

    /// Prior coverage can make a key visit entirely free of physical reads.
    pub(crate) fn observe(&mut self, reader: &ColumnarReader) -> Result<()> {
        if !Arc::ptr_eq(&reader.prepared, &self.phase) {
            return Err(failed("ranked batch changed its source"));
        }
        let (next, visit) = observation(reader);
        if next == self.next_group {
            return Ok(());
        }
        self.record(next, visit)
    }

    fn record(&mut self, next: usize, visit: Visit) -> Result<()> {
        let previous = next
            .checked_sub(1)
            .and_then(|i| self.visits.get_mut(i))
            .ok_or_else(|| failed("ranked batch exceeded its admitted groups"))?;
        self.shared_reads += usize::from(previous.decoded && visit.decoded);
        self.shared_hits += u64::from(previous.covered && visit.covered);
        *previous = visit;
        self.next_group = next;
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
        let reuse_keys = self.reuses_keys();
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
        if self.retrieval == Retrieval::SelectedRows {
            let mut winners = self
                .positions
                .take()
                .filter(|owner| owner.values.capacity() >= positions.len())
                .ok_or_else(|| failed("ranked winners exceed their admitted capacity"))?;
            winners.values.extend_from_slice(positions);
            self.winners = Some(Arc::new(winners));
        }
        if reuse_keys {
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
        if self.reuses_keys() {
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
