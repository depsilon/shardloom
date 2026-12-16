//! Physical costs and credits for one optional ranked source admission.
//! A refusal leaves the original producer unopened.

use super::super::{
    Arc, NativeExecutionContext, PreparedColumnarSource, ProjectionMask, Result, SourceGroup,
    failed, ipc,
};
use super::{Ranking, Visit, add};

/// Both layouts must save bytes even if each winner occupies a different
/// group. Include key rereads and the work needed to discover the groups.
struct ReadCost {
    complete: u64,
    keys: u64,
    payload: Vec<u64>,
}

impl ReadCost {
    fn new(count: usize) -> Result<Self> {
        let mut payload = Vec::new();
        payload.try_reserve_exact(count).map_err(failed)?;
        Ok(Self {
            complete: 0,
            keys: 0,
            payload,
        })
    }

    fn group(&mut self, keys: u64, complete: u64) -> Result<()> {
        self.keys = add(self.keys, keys)?;
        self.complete = add(self.complete, complete)?;
        self.payload.push(complete);
        Ok(())
    }

    fn saves_bytes(mut self, prefix: usize, directory_bytes: u64) -> Result<bool> {
        let keys = add(self.keys, directory_bytes)?;
        Ok(maximum_read_bytes(keys, &mut self.payload, prefix)? < self.complete)
    }
}

impl PreparedColumnarSource {
    /// Allocation-free structural admission. Cost and generation checks still
    /// belong to `prepare_ranking`, before the once-only producer is started.
    pub(crate) fn can_rank_columns(&self, includes: impl Fn(&str) -> bool) -> bool {
        self.rank_group_count().is_some()
            && self
                .projection
                .iter()
                .any(|&index| !includes(self.source.schema.field(index).name()))
    }

    fn rank_group_count(&self) -> Option<usize> {
        if self.max_rows.is_some() {
            return None;
        }
        let source = &self.source;
        if source.physical_parquet {
            return Some(self.row_groups.len()).filter(|&n| n > 1);
        }
        if source.format != "arrow-ipc" || source.table.is_some() {
            return None;
        }
        // The byte bound uses physical root ordinals. Virtual columns and
        // per-file remappings continue through the ordinary alignment path.
        if source.files.iter().any(|file| {
            let local = file.schema.fields();
            let fields = source.schema.fields();
            local.len() != fields.len()
                || local
                    .iter()
                    .zip(fields)
                    .any(|(a, b)| a.name() != b.name() || a.data_type() != b.data_type())
        }) {
            return None;
        }
        ipc::file_batch_count(&source.files).filter(|&n| n > 1)
    }

    fn parquet_cost(
        &self,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
        cost: &mut ReadCost,
    ) -> Result<()> {
        // Bind roots once per physical file, including when statistics have
        // removed intervening groups or different files use different leaves.
        for groups in self.row_groups.chunk_by(|a, b| a.file == b.file) {
            context.check_cancelled()?;
            let metadata = self.source.parquet_file(groups[0].file).metadata;
            let keys = ProjectionMask::roots(metadata.parquet_schema(), projection.iter().copied());
            let full =
                ProjectionMask::roots(metadata.parquet_schema(), self.projection.iter().copied());
            for group in groups {
                context.check_cancelled()?;
                let mut payload_bytes = 0;
                let mut rank_bytes = 0;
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
                cost.group(rank_bytes, payload_bytes)?;
            }
        }
        Ok(())
    }

    fn indexed_groups(
        &self,
        count: usize,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
        cost: &mut ReadCost,
        directory_bytes: &mut u64,
    ) -> Result<Vec<SourceGroup>> {
        let width = self.source.schema.fields().len();
        let mut sizes = Vec::new();
        sizes.try_reserve_exact(width).map_err(failed)?;
        sizes.resize(width, 0);
        let mut groups = Vec::new();
        groups.try_reserve_exact(count).map_err(failed)?;
        self.source
            .validate_generation_controlled(context.cancellation())?;
        let (_, bytes) = ipc::visit_directories(
            &self.source.files,
            context,
            Some(&mut sizes),
            |group, block, sizes| {
                if groups.len() >= count {
                    return Err(failed("IPC directory exceeds its admitted batch count"));
                }
                cost.group(
                    ipc::projected_bytes(block, sizes, projection)?,
                    ipc::projected_bytes(block, sizes, &self.projection)?,
                )?;
                groups.push(group);
                Ok(())
            },
        )?;
        self.source
            .validate_generation_controlled(context.cancellation())?;
        if groups.len() != count {
            return Err(failed("incomplete IPC directory"));
        }
        *directory_bytes = bytes;
        Ok(groups)
    }

    fn ranking_bytes(&self, count: usize) -> Result<u64> {
        // The original demand grant already includes Parquet group slots.
        // An IPC footer has no row coordinates. Charge the group inventory,
        // visit flags, cost vector and reusable physical field sizes first.
        let bytes = self.metadata.bytes();
        if self.source.physical_parquet {
            return Ok(bytes);
        }
        let per_group = size_of::<SourceGroup>() + size_of::<Visit>() + size_of::<u64>();
        let extra = count
            .checked_mul(per_group)
            .and_then(|n| {
                self.source
                    .schema
                    .fields()
                    .len()
                    .checked_mul(size_of::<u64>())?
                    .checked_add(n)
            })
            .ok_or_else(|| failed("IPC ranking metadata overflow"))?;
        add(bytes, u64::try_from(extra).map_err(failed)?)
    }

    pub(crate) fn prepare_ranking(
        &self,
        columns: &[String],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
        directory_bytes: &mut u64,
    ) -> Result<Option<Ranking<'_>>> {
        *directory_bytes = 0;
        context.check_cancelled()?;
        let Some(count) = self.rank_group_count() else {
            return Ok(None);
        };
        if columns.is_empty() {
            return Ok(None);
        }
        let fields = self.source.schema.fields();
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
        if prefix >= count
            || self
                .projection
                .iter()
                .all(|&index| columns.iter().any(|name| fields[index].name() == name))
        {
            return Ok(None);
        }
        if !self.source.physical_parquet
            && !ipc::directory_may_save(&self.source.files, count, prefix, context)?
        {
            return Ok(None);
        }
        // Ranking is optional until the source is opened. Refusing its extra
        // metadata leaves the original prepared source available for streaming.
        let Ok(credit) = context.memory().reserve(self.ranking_bytes(count)?) else {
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
        let mut cost = ReadCost::new(count)?;
        let indexed = !self.source.physical_parquet;
        let indexed_groups = if indexed {
            Some(self.indexed_groups(count, &projection, context, &mut cost, directory_bytes)?)
        } else {
            self.parquet_cost(&projection, context, &mut cost)?;
            None
        };
        let saves_bytes = cost.saves_bytes(prefix, *directory_bytes)?;
        context.check_cancelled()?;
        if !saves_bytes {
            return Ok(None);
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        // Keep the full projection capacity for the later payload transition.
        let mut visits = Vec::new();
        visits.try_reserve_exact(count).map_err(failed)?;
        visits.resize(count, Visit::default());
        Ok(Some(Ranking {
            demand: self,
            phase: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection,
                row_groups: indexed_groups.unwrap_or_else(|| self.row_groups.clone()),
                indexed_file_batches: indexed.then_some(count),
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

fn maximum_read_bytes(rank: u64, payload: &mut [u64], prefix: usize) -> Result<u64> {
    if prefix > 0 && prefix < payload.len() {
        payload.select_nth_unstable_by(prefix, |left, right| right.cmp(left));
    }
    payload
        .iter()
        .take(prefix)
        .try_fold(rank, |sum, bytes| add(sum, *bytes))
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
