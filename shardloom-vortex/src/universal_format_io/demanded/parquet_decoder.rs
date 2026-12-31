//! One selected-chunk decoder for ordinary demand, filter keys and surviving payload.
use super::{
    BatchRowSelection, ColumnarReader, NativeExecutionContext, RecordBatch, Result, SourceGroup,
    WrappedAlignment, batch_work, chunks,
    early_filter::{Stage1Result, StagedKeyStream},
    failed,
    parquet_reader::{PhysicalReader, Rows},
    selection::Cursor,
};
use std::borrow::Cow;

/// Logical demand may include virtual fields. Filter plans resolve both sets of
/// physical roots before opening either reader.
pub(super) enum Read<'a> {
    Demand,
    Keys(&'a [usize]),
    Payload(Stage1Result),
}

pub(super) struct Decoder {
    reader: PhysicalReader,
    first_row: u64,
    expected_rows: u64,
    emitted_rows: u64,
    sparse_cursor: Option<Cursor>,
    pub(super) wrapped_alignment: Option<WrappedAlignment>,
    cost: shardloom_exec::adaptive_work::WorkCost,
    pub(super) staged: Option<StagedKeyStream>,
}

impl ColumnarReader {
    /// Commit to this group's physical reads once the projected layout
    /// satisfies every key, projection and validation obligation.
    pub(super) fn stage_keys(
        &mut self,
        group: SourceGroup,
        plan: super::early_filter::EarlyFilterPlan,
        session: &super::ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Stage1Result> {
        let mut keys = Decoder::open(self, group, Read::Keys(&plan.key_indices), context)?;
        super::early_filter::run_stage1(self, plan, group, session, context, |sizing| {
            keys.next_keys(sizing, session, context)
        })
    }
}

impl Decoder {
    fn next_keys(
        &mut self,
        sizing: &mut batch_work::Sizing,
        session: &super::ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(super::ResidentMemorySource, u64)>> {
        loop {
            let Some((batch, positions)) = self.next(sizing, context)? else {
                return Ok(None);
            };
            let first = positions.contiguous_first()?;
            if batch.num_rows() == 0 {
                continue;
            }
            let source = super::ResidentMemorySource::from_local_arrow_with_ownership(
                session,
                batch,
                context,
                crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ControlledParquet,
            )?;
            return Ok(Some((source, first)));
        }
    }

    pub(super) fn open(
        source: &mut ColumnarReader,
        group: SourceGroup,
        read: Read<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self> {
        context.check_cancelled()?;
        let file = source.prepared.source.parquet_file(group.file);
        let metadata = if source.coverage.is_some() {
            file.metadata
        } else {
            file.encoded_metadata.unwrap_or(file.metadata)
        };
        let mut wrapped_alignment = None;
        let mut rows = Rows::Full;
        let mut staged = None;
        let projection = match read {
            Read::Demand => {
                rows = if let Some(winners) = &source.ranked_positions {
                    Rows::Sparse(super::selection::GroupSelection::winners(
                        &winners.values,
                        group.first_row,
                        group.rows,
                        context,
                    )?)
                } else {
                    Rows::for_limit(source.prepared.max_rows, source.cursor.rows)
                };
                let requested = source.coverage.as_ref().map_or(
                    source.prepared.projection.as_slice(),
                    super::coverage::ReaderCoverage::missing,
                );
                if !source.prepared.source.direct_chunks() {
                    let target = source.cursor.binding.target(
                        &source.prepared,
                        requested,
                        context.memory(),
                    )?;
                    wrapped_alignment = Some(WrappedAlignment {
                        target,
                        file_index: group.file,
                    });
                }
                source.prepared.source.projection_for(&file, requested)
            }
            Read::Keys(indices) => Cow::Borrowed(indices),
            Read::Payload(filtered) => {
                if filtered.positions.count() == 0 || filtered.positions.count() > group.rows {
                    return Err(failed("invalid surviving payload extent"));
                }
                if filtered.positions.count() < group.rows {
                    rows = Rows::Sparse(filtered.positions);
                }
                staged = Some(filtered.staged);
                Cow::Owned(filtered.payload_indices)
            }
        };
        let (reader, expected_rows, sparse_cursor) = rows.open(
            metadata,
            group,
            &projection,
            batch_work::MAX_ROWS,
            context.memory(),
            |physical, mask| {
                let input = &source
                    .input
                    .as_ref()
                    .filter(|(index, _)| *index == group.file)
                    .ok_or_else(|| failed("selected file reader does not match its group"))?
                    .1;
                let chunks =
                    chunks::SelectedChunks::read(input, physical, mask, group, context, false)?;
                source.selected_chunk_bytes_read = source
                    .selected_chunk_bytes_read
                    .checked_add(chunks.total_bytes())
                    .ok_or_else(|| failed("selected chunk bytes overflow"))?;
                Ok(chunks)
            },
        )?;
        let cost = batch_work::projected_cost(
            metadata.schema(),
            &projection,
            wrapped_alignment.as_ref().map(|a| a.target.schema.as_ref()),
            file.partitions,
        )?;
        Ok(Self {
            reader,
            first_row: group.first_row,
            expected_rows,
            emitted_rows: 0,
            sparse_cursor,
            wrapped_alignment,
            cost,
            staged,
        })
    }

    pub(super) fn next(
        &mut self,
        sizing: &mut batch_work::Sizing,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(RecordBatch, BatchRowSelection)>> {
        context.check_cancelled()?;
        if self.expected_rows == 0 {
            return Ok(None);
        }
        let selected = sizing.select(
            context.memory(),
            self.cost,
            self.expected_rows - self.emitted_rows,
            batch_work::MAX_ROWS,
        )?;
        if let Some(selected) = selected {
            self.reader
                .batches
                .set_batch_size(usize::try_from(selected.units()).map_err(failed)?)
                .map_err(failed)?;
        }
        let Some(batch) = self.reader.batches.next() else {
            if let Some(keys) = &self.staged {
                keys.check_complete()?;
            }
            if self.emitted_rows != self.expected_rows {
                return Err(failed(
                    "decoder did not complete its admitted source extent",
                ));
            }
            return Ok(None);
        };
        let batch = batch.map_err(failed)?;
        let sequential_first_row = self
            .first_row
            .checked_add(self.emitted_rows)
            .ok_or_else(|| failed("source position overflow"))?;
        self.emitted_rows = self
            .emitted_rows
            .checked_add(batch.num_rows() as u64)
            .filter(|rows| *rows <= self.expected_rows)
            .ok_or_else(|| failed("decoder exceeded its admitted source extent"))?;
        context.check_cancelled()?;
        let selection = if let Some(cursor) = &mut self.sparse_cursor {
            cursor.take(batch.num_rows())?
        } else {
            BatchRowSelection::contiguous(sequential_first_row, batch.num_rows())
        };
        if let Some(selected) = selected.filter(|_| batch.num_rows() > 0) {
            sizing.complete(selected, &batch);
            context
                .record_adaptive_work(crate::native_work_sizing::Owner::ColumnarDecode, selected);
        }
        Ok(Some((batch, selection)))
    }
}
