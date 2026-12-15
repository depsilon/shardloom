//! Admit a Parquet decoder before reading pages. Projection, row selection
//! and provider workspace are independent of the byte transport.
use super::{
    ArrowReaderMetadata, MemoryLease, OwnedLocalRead, ProjectionMask, Result, SourceGroup,
    batch_work, failed,
    selection::{Cursor, GroupSelection},
};
use parquet::{
    arrow::arrow_reader::{ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder},
    file::{metadata::RowGroupMetaData, reader::ChunkReader},
};
use shardloom_exec::live_memory::LiveMemoryPool;

/// The reader releases provider buffers before returning its workspace.
pub(super) struct PhysicalReader {
    pub(super) batches: ParquetRecordBatchReader,
    _workspace: MemoryLease,
}

impl PhysicalReader {
    /// A table control file has no projected data fields or selected groups.
    /// The provider visits one group at a time under the largest group grant.
    pub(super) fn controls(
        input: OwnedLocalRead,
        metadata: ArrowReaderMetadata,
        memory: &LiveMemoryPool,
    ) -> Result<Self> {
        let mask = ProjectionMask::all();
        let capacity =
            metadata
                .metadata()
                .row_groups()
                .iter()
                .try_fold(8192, |maximum, group| {
                    batch_work::parquet_workspace(group, &mask).map(|bytes| maximum.max(bytes))
                })?;
        let workspace = memory.reserve(capacity)?;
        let batches = ParquetRecordBatchReaderBuilder::new_with_metadata(input, metadata)
            .build()
            .map_err(failed)?;
        Ok(Self {
            batches,
            _workspace: workspace,
        })
    }
}

pub(super) enum Rows {
    Full,
    Prefix(u64),
    Sparse(GroupSelection),
}

impl Rows {
    pub(super) fn for_limit(limit: Option<u64>, served: u64) -> Self {
        limit.map_or(Self::Full, |n| Self::Prefix(n.saturating_sub(served)))
    }

    /// Reserve dictionary and page workspace before requesting any column.
    /// Selected chunk bytes carry their own leases. A sparse extent carries
    /// the original physical positions through the last decoded row.
    pub(super) fn open<T: ChunkReader + 'static>(
        self,
        metadata: &ArrowReaderMetadata,
        group: SourceGroup,
        projection: &[usize],
        batch_rows: usize,
        memory: &LiveMemoryPool,
        read: impl FnOnce(&RowGroupMetaData, &ProjectionMask) -> Result<T>,
    ) -> Result<(PhysicalReader, u64, Option<Cursor>)> {
        let mask = ProjectionMask::roots(metadata.parquet_schema(), projection.iter().copied());
        let physical = metadata.metadata().row_group(group.index);
        let workspace = memory.reserve(batch_work::parquet_workspace(physical, &mask)?)?;
        let input = read(physical, &mask)?;
        let mut builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(input, metadata.clone())
                .with_projection(mask)
                .with_row_groups(vec![group.index])
                .with_batch_size(batch_rows);
        let mut cursor = None;
        let expected = match self {
            Self::Full => group.rows,
            Self::Prefix(limit) => {
                let count = limit.min(group.rows);
                builder = builder.with_limit(usize::try_from(count).map_err(failed)?);
                count
            }
            Self::Sparse(positions) => {
                let count = positions.count();
                let (selection, owner) = positions.into_reader(group.first_row, group.rows)?;
                builder = builder.with_row_selection(selection);
                cursor = Some(owner);
                count
            }
        };
        let batches = builder.build().map_err(failed)?;
        Ok((
            PhysicalReader {
                batches,
                _workspace: workspace,
            },
            expected,
            cursor,
        ))
    }
}
