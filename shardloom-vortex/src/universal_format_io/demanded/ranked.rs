//! The adapter supplies generation-bound positions and whole-group selections.
//! Native relational operators, never this decoder, choose ranking winners.

use super::{
    Arc, ColumnarReadReport, ColumnarReader, NativeExecutionContext, PreparedColumnarSource,
    ProjectionMask, Result, failed,
};

impl PreparedColumnarSource {
    /// Allocation-free structural admission. Cost and generation checks still
    /// belong to `prepare_ranking`, before the once-only producer is started.
    pub(crate) fn can_rank_columns(&self, includes: impl Fn(&str) -> bool) -> bool {
        self.source.other.is_none()
            && self.max_rows.is_none()
            && self.row_groups.len() > 1
            && self
                .projection
                .iter()
                .any(|&index| !includes(self.source.metadata().schema().field(index).name()))
    }

    fn avoids_chunk_reads(
        &self,
        projection: &[usize],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<bool> {
        let mut complete_bytes = 0;
        let mut rank_bytes = 0;
        let mut payload_groups = Vec::new();
        payload_groups
            .try_reserve_exact(self.row_groups.len())
            .map_err(failed)?;
        // Bind roots once per physical file, including when statistics have
        // removed intervening groups or different files use different leaves.
        for groups in self.row_groups.chunk_by(|a, b| a.file == b.file) {
            context.check_cancelled()?;
            let metadata = &self.source.files[groups[0].file].metadata;
            let keys = ProjectionMask::roots(metadata.parquet_schema(), projection.iter().copied());
            let full =
                ProjectionMask::roots(metadata.parquet_schema(), self.projection.iter().copied());
            for group in groups {
                context.check_cancelled()?;
                let mut payload_bytes = 0;
                for (index, column) in metadata
                    .metadata()
                    .row_group(group.index)
                    .columns()
                    .iter()
                    .enumerate()
                {
                    let bytes = u64::try_from(column.compressed_size()).map_err(failed)?;
                    if full.leaf_included(index) {
                        payload_bytes = add(payload_bytes, bytes)?;
                    }
                    if keys.leaf_included(index) {
                        rank_bytes = add(rank_bytes, bytes)?;
                    }
                }
                complete_bytes = add(complete_bytes, payload_bytes)?;
                payload_groups.push(payload_bytes);
            }
        }
        // At most one winning group per position. Include possible key
        // rereads and partition only the largest costs needed for that bound.
        let bytes = maximum_read_bytes(rank_bytes, &mut payload_groups, prefix)?;
        context.check_cancelled()?;
        Ok(bytes < complete_bytes)
    }

    pub(crate) fn prepare_ranking(
        &self,
        columns: &[String],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Ranking<'_>>> {
        context.check_cancelled()?;
        if self.source.other.is_some()
            || self.max_rows.is_some()
            || self.row_groups.len() <= 1
            || columns.is_empty()
        {
            return Ok(None);
        }
        let fields = self.source.metadata().schema().fields();
        if columns.iter().any(|name| {
            !self
                .projection
                .iter()
                .any(|&index| fields[index].name() == name)
        }) {
            return Err(failed(
                "ranking demand references an unadmitted source column",
            ));
        }
        if !self.can_rank_columns(|name| columns.iter().any(|column| column == name)) {
            return Ok(None);
        }
        // Ranking is optional until the source is opened. Refusing its extra
        // metadata leaves the original prepared source available for streaming.
        let Ok(credit) = context.memory().reserve(self.metadata.bytes()) else {
            return Ok(None);
        };
        let mut projection = Vec::new();
        projection
            .try_reserve_exact(self.projection.len())
            .map_err(failed)?;
        projection.extend(
            self.projection
                .iter()
                .copied()
                .filter(|&index| columns.iter().any(|name| fields[index].name() == name)),
        );
        if !self.avoids_chunk_reads(&projection, prefix, context)? {
            return Ok(None);
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        // The existing demand grant covers a complete projection, one group
        // descriptor and its two access flags per physical group. Keep the
        // full projection capacity for the later payload transition.
        let mut visits = Vec::new();
        visits
            .try_reserve_exact(self.row_groups.len())
            .map_err(failed)?;
        visits.resize(self.row_groups.len(), Visit::default());
        Ok(Some(Ranking {
            demand: self,
            phase: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection,
                row_groups: self.row_groups.clone(),
                max_rows: None,
                metadata: credit,
                region_selection: self.region_selection,
            }),
            visits,
            next_group: 0,
            shared_reads: 0,
            shared_hits: 0,
        }))
    }
}

/// One admitted copy of the demand serves both phases. Only groups that
/// actually deliver rows need an overlap observation. A zero-row group can
/// never qualify for the payload phase.
pub(crate) struct Ranking<'a> {
    demand: &'a PreparedColumnarSource,
    pub(crate) phase: Arc<PreparedColumnarSource>,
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
    /// Observe one group, irrespective of how many batches it yields.
    /// Prior coverage can make a key visit entirely free of physical reads.
    pub(crate) fn observe(&mut self, reader: &ColumnarReader) -> Result<()> {
        if reader.next_group == self.next_group {
            return Ok(());
        }
        let index = reader
            .next_group
            .checked_sub(1)
            .filter(|_| Arc::ptr_eq(&reader.prepared, &self.phase))
            .ok_or_else(|| failed("ranked batch has no active source group"))?;
        let visit = self
            .visits
            .get_mut(index)
            .ok_or_else(|| failed("ranked batch exceeded its admitted groups"))?;
        let decoded = reader.active.is_some();
        let covered = reader
            .coverage
            .as_ref()
            .is_some_and(|c| c.hit_fields() != 0);
        self.shared_reads += usize::from(visit.decoded && decoded);
        self.shared_hits += u64::from(visit.covered && covered);
        *visit = Visit { decoded, covered };
        self.next_group = reader.next_group;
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
        phase.projection.clear();
        phase.projection.extend_from_slice(&self.demand.projection);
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

fn maximum_read_bytes(rank: u64, payload: &mut [u64], prefix: usize) -> Result<u64> {
    if prefix > 0 && prefix < payload.len() {
        payload.select_nth_unstable_by(prefix, |left, right| right.cmp(left));
    }
    payload
        .iter()
        .take(prefix)
        .try_fold(rank, |sum, bytes| add(sum, *bytes))
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| failed("ranked source extent or byte count overflow"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ranked_cost_preserves_the_complete_worst_case_for_every_prefix() {
        for counts in [
            vec![],
            vec![18],
            vec![7, 5, 6, 7, 0, 3],
            (0..89).map(|i| (i * 17) % 21).collect(),
        ] {
            let mut ordered = counts.clone();
            ordered.sort_unstable_by(|a, b| b.cmp(a));
            for prefix in 0..=counts.len() + 2 {
                let expected = 19 + ordered.iter().take(prefix).sum::<u64>();
                assert_eq!(
                    maximum_read_bytes(19, &mut counts.clone(), prefix).unwrap(),
                    expected
                );
            }
        }
        assert!(maximum_read_bytes(1, &mut [0, u64::MAX, 1], 1).is_err());
        assert_eq!(
            maximum_read_bytes(u64::MAX, &mut [1, 2], 0).unwrap(),
            u64::MAX
        );
    }
}
