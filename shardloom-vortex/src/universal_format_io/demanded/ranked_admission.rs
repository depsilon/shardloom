//! Physical costs and credits for one optional ranked source admission.
//! A refusal leaves the original producer unopened.

use super::super::{
    Arc, NativeExecutionContext, PreparedColumnarSource, Result, SourceGroup, failed,
    projected_read::{PayloadAccess, PricedProjection, ReadBound},
};
use super::{Ranking, Retrieval, Visit, add};
use crate::local_primitives::prepared_relational::ranked::{
    MAX_RANKED_PREFIX, sparse_integer_payload,
};

/// Region retrieval must save bytes even if each winner occupies a different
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

    fn group(&mut self, keys: u64, payload: u64, complete: u64) -> Result<()> {
        if keys > complete || payload > complete {
            return Err(failed("rank charge exceeds the complete projection"));
        }
        self.keys = add(self.keys, keys)?;
        self.complete = add(self.complete, complete)?;
        self.payload.push(payload);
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
        self.priced_projection().is_some()
            && self
                .projection
                .iter()
                .any(|&index| !includes(self.source.schema.field(index).name()))
    }

    fn ranking_bytes(&self, count: usize, extra_directory: bool) -> Result<u64> {
        // Held regions already paid for group slots. A newly acquired
        // directory must fund its visits, prices and scratch as well.
        let bytes = self.metadata.bytes();
        if !extra_directory {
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
            .ok_or_else(|| failed("ranked directory metadata overflow"))?;
        add(bytes, u64::try_from(extra).map_err(failed)?)
    }

    fn retrieval(
        &self,
        access: PayloadAccess<'_>,
        count: usize,
        key_count: usize,
        prefix: usize,
        reusable: bool,
    ) -> Option<Retrieval> {
        if prefix > MAX_RANKED_PREFIX {
            return None;
        }
        // A short prefix can still cover most of the source. Check the
        // stronger row operation before committing to whole-region reads.
        let regions = (prefix < count).then_some(Retrieval::Regions);
        let (groups, ordinary) = match access {
            PayloadAccess::Regions => return regions,
            PayloadAccess::IndependentColumns(groups) => (groups, regions),
            PayloadAccess::SharedFraming(groups) if prefix < count => (groups, None),
            PayloadAccess::SharedFraming(_) => return None,
        };
        if !reusable
            || !self.projection.iter().all(|&index| {
                let field = self.source.schema.field(index);
                field.data_type().is_integer() && field.metadata().is_empty()
            })
        {
            return ordinary;
        }
        let rows = groups.iter().map(|g| u128::from(g.rows)).sum();
        if prefix > 0 && sparse_integer_payload(rows, self.projection.len(), key_count, prefix) {
            return Some(Retrieval::SelectedRows);
        }
        if matches!(access, PayloadAccess::SharedFraming(_)) {
            return Some(Retrieval::DisjointRegions);
        }
        ordinary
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

    /// Independent columns with reusable keys read each physical chunk
    /// at most once. Their sparse admission already proved a reduction
    /// in decoded cells. Shared framing needs the full byte comparison.
    fn rank_groups(
        &self,
        priced: &PricedProjection<'_>,
        projection: &[usize],
        prefix: usize,
        retrieval: Retrieval,
        context: &NativeExecutionContext<'_>,
        directory_bytes: &mut u64,
    ) -> Result<Option<Vec<SourceGroup>>> {
        if retrieval == Retrieval::SelectedRows
            && matches!(priced.payload, PayloadAccess::IndependentColumns(_))
        {
            context.check_cancelled()?;
            self.source
                .validate_generation_controlled(context.cancellation())?;
            return Ok(Some(self.row_groups.clone()));
        }
        let mut cost = ReadCost::new(priced.count)?;
        let groups = match priced.measure(
            projection,
            context,
            |keys, payload, all| cost.group(keys, payload, all),
            directory_bytes,
        ) {
            Ok(groups) => groups,
            Err(shardloom_core::ShardLoomError::MemoryReservationDenied(_)) => {
                context.check_cancelled()?;
                self.source
                    .validate_generation_controlled(context.cancellation())?;
                return Ok(None);
            }
            Err(error) => return Err(error),
        };
        context.check_cancelled()?;
        self.source
            .validate_generation_controlled(context.cancellation())?;
        if cost.payload.len() != priced.count || !cost.saves_bytes(prefix, *directory_bytes)? {
            return Ok(None);
        }
        Ok(Some(groups.unwrap_or_else(|| self.row_groups.clone())))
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
        let Some(priced) = self.priced_projection() else {
            return Ok(None);
        };
        if columns.is_empty() {
            return Ok(None);
        }
        let count = priced.count;
        let fields = self.source.schema.fields();
        self.validate_rank_columns(columns)?;
        if self
            .projection
            .iter()
            .all(|&index| columns.iter().any(|name| fields[index].name() == name))
        {
            return Ok(None);
        }
        let Some(retrieval) =
            self.retrieval(priced.payload, count, columns.len(), prefix, can_reuse_keys)
        else {
            return Ok(None);
        };
        if !context.memory().owns(&self.metadata)
            || !context.memory().owns(&self.source.metadata_credit)
        {
            return Err(failed("ranking changed its bound memory owner"));
        }
        if let Some(ReadBound { total, unavoidable }) = priced.bound(context)? {
            // The largest k of n regions cost at least k/n of the whole.
            if u128::from(total.saturating_sub(unavoidable)) * count as u128
                <= u128::from(total) * prefix as u128
            {
                return Ok(None);
            }
        }
        let directory = priced.directory();
        let Some(credit) = context
            .memory()
            .try_reserve(self.ranking_bytes(count, directory.is_some())?)?
        else {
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
        let Some(groups) = self.rank_groups(
            &priced,
            &projection,
            prefix,
            retrieval,
            context,
            directory_bytes,
        )?
        else {
            return Ok(None);
        };
        // Keep the full projection capacity for the later payload transition.
        let mut visits = Vec::new();
        visits.try_reserve_exact(count).map_err(failed)?;
        visits.resize(count, Visit::default());
        // Reserve the positions now. Once any key has been consumed,
        // a denial must never cause a second producer to start.
        let positions = if retrieval == Retrieval::SelectedRows {
            let Some(positions) = super::ReservedVec::try_with_capacity(context.memory(), prefix)?
            else {
                return Ok(None);
            };
            Some(positions)
        } else {
            None
        };
        Ok(Some(Ranking {
            demand: self,
            retrieval,
            positions,
            winners: None,
            phase: Arc::new(Self {
                source: Arc::clone(&self.source),
                projection,
                row_groups: groups,
                indexed_file_batches: directory,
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
