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
        // Ranking needs the per-column byte proof from the Parquet or IPC
        // directory. Stripe totals alone cannot price a second payload read.
        if !self.source.physical_parquet
            && !matches!(
                self.source.regions,
                super::super::source::RegionAccess::Messages(_)
            )
        {
            return None;
        }
        self.evidence().independent_group_count()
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

    /// A reader with exact row selection can fetch only the non-key fields.
    /// Even when winners span every group, the two disjoint projections read
    /// each column chunk at most once. Require at least a halving of integer
    /// field rows at the decoder boundary. Rich fields still need validation
    /// of every decoded row, including the losers.
    fn admits_selected_payload(&self, keys: usize, prefix: usize) -> bool {
        if !self.source.physical_parquet
            || prefix > 16_384
            || !self
                .projection
                .iter()
                .all(|&index| self.source.schema.field(index).data_type().is_integer())
        {
            return false;
        }
        let rows: u128 = self.row_groups.iter().map(|g| u128::from(g.rows)).sum();
        crate::local_primitives::prepared_relational::ranked::sparse_integer_payload(
            rows,
            self.projection.len(),
            keys,
            prefix,
        )
    }

    fn validate_rank_columns(&self, columns: &[String]) -> Result<()> {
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
        Ok(())
    }

    pub(crate) fn prepare_ranking(
        &self,
        columns: &[String],
        prefix: usize,
        can_reuse_keys: bool,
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
        self.validate_rank_columns(columns)?;
        let reuse_keys = prefix >= count
            && can_reuse_keys
            && self.admits_selected_payload(columns.len(), prefix);
        if (prefix >= count && !reuse_keys)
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
        let indexed = !self.source.physical_parquet;
        let indexed_groups = if reuse_keys {
            None
        } else {
            let mut cost = ReadCost::new(count)?;
            let groups = if indexed {
                let width = self.source.schema.fields().len();
                let mut sizes = Vec::new();
                sizes.try_reserve_exact(width).map_err(failed)?;
                sizes.resize(width, 0);
                Some(self.indexed_groups(
                    count,
                    ipc::Directory::Costs(&mut sizes),
                    context,
                    |block, sizes| {
                        cost.group(
                            ipc::projected_bytes(block, sizes, &projection)?,
                            ipc::projected_bytes(block, sizes, &self.projection)?,
                        )
                    },
                    directory_bytes,
                )?)
            } else {
                self.parquet_cost(&projection, context, &mut cost)?;
                None
            };
            if !cost.saves_bytes(prefix, *directory_bytes)? {
                return Ok(None);
            }
            groups
        };
        context.check_cancelled()?;
        self.source
            .validate_generation_controlled(context.cancellation())?;
        // Keep the full projection capacity for the later payload transition.
        let mut visits = Vec::new();
        visits.try_reserve_exact(count).map_err(failed)?;
        visits.resize(count, Visit::default());
        Ok(Some(Ranking {
            demand: self,
            reuse_keys,
            winners: None,
            phase: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection,
                row_groups: indexed_groups.unwrap_or_else(|| self.row_groups.clone()),
                indexed_file_batches: indexed
                    .then(|| super::super::independent::BatchDirectory::messages(count)),
                scope: super::super::evidence::Scope::Ranked,
                max_rows: None,
                metadata: credit,
                region_selection: self.region_selection,
                prefer_dictionary_on_miss: false,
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
