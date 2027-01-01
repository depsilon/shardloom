//! Bind physical column prices, coordinates and the strongest payload
//! operation proved by the actual reader. No relational eligibility here.
use super::{
    NativeExecutionContext, PreparedColumnarSource, ProjectionMask, Result, SourceGroup,
    evidence::IndependentRegions, failed, independent::BatchDirectory, ipc,
};

#[derive(Clone, Copy)]
pub(super) enum PayloadAccess<'a> {
    Regions,
    SelectedRows(&'a [SourceGroup]),
}

pub(super) struct PricedProjection<'a> {
    source: &'a PreparedColumnarSource,
    pub(super) count: usize,
    pub(super) payload: PayloadAccess<'a>,
    directory: Directory,
}

enum Directory {
    Held,
    Indexed,
}

pub(super) struct ReadBound {
    pub(super) total: u64,
    pub(super) unavoidable: u64,
}

impl PreparedColumnarSource {
    pub(super) fn input_columns(
        &self,
        group: SourceGroup,
    ) -> Option<super::early_filter::InputColumns<'_>> {
        let projection = self.evidence().key_first()?;
        let file = self.source.parquet_file(group.file);
        Some(super::early_filter::InputColumns {
            logical: &self.source.schema,
            projection,
            physical: file.metadata.schema(),
            decoded: file.encoded_metadata.unwrap_or(file.metadata).schema(),
            partitions: file.partitions,
        })
    }

    pub(super) fn priced_projection(&self) -> Option<PricedProjection<'_>> {
        let (directory, count, payload) = match self.evidence().independent_regions()? {
            IndependentRegions::Held(groups) if self.source.direct_chunks() => (
                Directory::Held,
                groups.len(),
                PayloadAccess::SelectedRows(groups),
            ),
            IndependentRegions::Indexed(n) => (Directory::Indexed, n, PayloadAccess::Regions),
            // Region totals alone cannot price separate projections.
            IndependentRegions::Held(_) => return None,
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
        group_cost: &mut impl FnMut(u64, u64) -> Result<()>,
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
                group_cost(rank_bytes, payload_bytes)?;
            }
        }
        Ok(())
    }
}
impl PricedProjection<'_> {
    pub(super) fn directory(&self) -> Option<BatchDirectory> {
        match self.directory {
            Directory::Held => None,
            Directory::Indexed => Some(BatchDirectory::messages(self.count)),
        }
    }

    pub(super) fn bound(&self, context: &NativeExecutionContext<'_>) -> Result<Option<ReadBound>> {
        match self.directory {
            Directory::Held => Ok(None),
            Directory::Indexed => ipc::directory_cost(&self.source.source.files, context).map(Some),
        }
    }

    pub(super) fn measure(
        &self,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
        mut group_cost: impl FnMut(u64, u64) -> Result<()>,
        directory_bytes: &mut u64,
    ) -> Result<Option<Vec<SourceGroup>>> {
        match self.directory {
            Directory::Held => {
                self.source
                    .chunk_costs(projection, context, &mut group_cost)?;
                Ok(None)
            }
            Directory::Indexed => {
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
                            group_cost(
                                ipc::projected_bytes(block, sizes, projection)?,
                                ipc::projected_bytes(block, sizes, &self.source.projection)?,
                            )
                        },
                        directory_bytes,
                    )
                    .map(Some)
            }
        }
    }
}
