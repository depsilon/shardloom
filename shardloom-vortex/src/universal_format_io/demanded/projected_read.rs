//! Bind physical column prices, coordinates and the strongest payload
//! operation proved by the actual reader. No relational eligibility here.
use super::{
    NativeExecutionContext, PreparedColumnarSource, ProjectionMask, Result, SourceGroup,
    evidence::IndependentRegions, failed, independent::BatchDirectory, ipc,
};

#[derive(Clone, Copy)]
pub(super) enum PayloadAccess<'a> {
    Regions,
    /// Disjoint fields read disjoint physical bytes. A sparse read pays
    /// for each selected chunk even when it decodes just one position.
    IndependentColumns(&'a [SourceGroup]),
    /// Both projections must pay the common framing cost per region.
    /// Admission requires a disjoint projection and a strict byte saving.
    SharedFraming(&'a [SourceGroup]),
}

pub(super) struct PricedProjection<'a> {
    source: &'a PreparedColumnarSource,
    pub(super) count: usize,
    pub(super) payload: PayloadAccess<'a>,
    directory: Directory,
}

enum Directory {
    Chunks,
    Messages,
    Stripes,
}

pub(super) struct ReadBound {
    pub(super) total: u64,
    pub(super) unavoidable: u64,
}

impl PreparedColumnarSource {
    pub(super) fn priced_projection(&self) -> Option<PricedProjection<'_>> {
        let (directory, count, payload) = match self.evidence().independent_regions()? {
            IndependentRegions::Held(groups) if self.source.direct_chunks() => (
                Directory::Chunks,
                groups.len(),
                PayloadAccess::IndependentColumns(groups),
            ),
            IndependentRegions::Held(groups) if super::orc::can_price(self) => (
                Directory::Stripes,
                groups.len(),
                PayloadAccess::SharedFraming(groups),
            ),
            IndependentRegions::Indexed(n)
                if self
                    .source
                    .files
                    .iter()
                    .all(super::generic::File::has_count_directory) =>
            {
                (Directory::Messages, n, PayloadAccess::Regions)
            }
            // Region totals alone cannot price separate projections.
            IndependentRegions::Held(_) | IndependentRegions::Indexed(_) => return None,
        };
        Some(PricedProjection {
            source: self,
            count,
            payload,
            directory,
        })
    }

    fn chunk_costs(
        &self,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
        group_cost: &mut impl FnMut(u64, u64, u64) -> Result<()>,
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
                let mut payload_bytes = 0_u64;
                let mut rank_bytes = 0_u64;
                for (index, column) in metadata
                    .metadata()
                    .row_group(group.index)
                    .columns()
                    .iter()
                    .enumerate()
                {
                    let bytes = u64::try_from(column.compressed_size()).map_err(failed)?;
                    if full.leaf_included(index) {
                        payload_bytes = payload_bytes
                            .checked_add(bytes)
                            .ok_or_else(|| failed("payload byte count overflow"))?;
                    }
                    if keys.leaf_included(index) {
                        rank_bytes = rank_bytes
                            .checked_add(bytes)
                            .ok_or_else(|| failed("key byte count overflow"))?;
                    }
                }
                // Whole-region retrieval rereads the keys as well.
                group_cost(rank_bytes, payload_bytes, payload_bytes)?;
            }
        }
        Ok(())
    }
}
impl PricedProjection<'_> {
    pub(super) fn directory(&self) -> Option<BatchDirectory> {
        match self.directory {
            Directory::Chunks | Directory::Stripes => None,
            Directory::Messages => Some(BatchDirectory::messages(self.count)),
        }
    }

    pub(super) fn bound(&self, context: &NativeExecutionContext<'_>) -> Result<Option<ReadBound>> {
        match self.directory {
            Directory::Chunks | Directory::Stripes => Ok(None),
            Directory::Messages => {
                ipc::directory_cost(&self.source.source.files, context).map(Some)
            }
        }
    }

    pub(super) fn measure(
        &self,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
        mut group_cost: impl FnMut(u64, u64, u64) -> Result<()>,
        directory_bytes: &mut u64,
    ) -> Result<Option<Vec<SourceGroup>>> {
        match self.directory {
            Directory::Stripes => {
                super::orc::price(
                    self.source,
                    projection,
                    context,
                    group_cost,
                    directory_bytes,
                )?;
                Ok(None)
            }
            Directory::Chunks => {
                self.source
                    .chunk_costs(projection, context, &mut group_cost)?;
                Ok(None)
            }
            Directory::Messages => {
                let width = self.source.source.schema.fields().len();
                let mut sizes = Vec::new();
                sizes.try_reserve_exact(width).map_err(failed)?;
                sizes.resize(width, 0);
                self.source
                    .indexed_groups(
                        self.count,
                        ipc::Directory::Costs(&mut sizes),
                        context,
                        |block, sizes| {
                            let full = ipc::projected_bytes(block, sizes, &self.source.projection)?;
                            group_cost(ipc::projected_bytes(block, sizes, projection)?, full, full)
                        },
                        directory_bytes,
                    )
                    .map(Some)
            }
        }
    }
}
