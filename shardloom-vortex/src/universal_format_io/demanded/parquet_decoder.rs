//! One selected-chunk decoder for ordinary demand, filter keys and surviving payload.
use super::{
    BatchRowSelection, ColumnarReader, GroupRanges, MemoryLease, NativeExecutionContext,
    ProjectionMask, RecordBatch, Result, SourceGroup, WrappedAlignment, batch_work, chunks,
    early_filter::{Stage1Result, StagedKeyStream},
    failed, generic,
};
use parquet::arrow::arrow_reader::{
    ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
};
use std::{borrow::Cow, sync::Arc};

/// Logical demand may include virtual fields. Filter plans resolve both sets of
/// physical roots before opening either reader.
pub(super) enum Read<'a> {
    Demand,
    Keys(&'a [usize]),
    Payload(Stage1Result),
}

enum Rows {
    Full,
    Prefix(u64),
    Sparse(GroupRanges, u64),
}

impl Rows {
    fn build(
        self,
        group: SourceGroup,
        mut builder: ParquetRecordBatchReaderBuilder<chunks::SelectedChunks>,
    ) -> Result<(ParquetRecordBatchReader, u64, Option<SparseRangeCursor>)> {
        let mut cursor = None;
        let expected = match self {
            Self::Full => group.rows,
            Self::Prefix(limit) => {
                let count = limit.min(group.rows);
                builder = builder.with_limit(usize::try_from(count).map_err(failed)?);
                count
            }
            Self::Sparse(ranges, count) => {
                let selection = RowSelection::from_consecutive_ranges(
                    ranges.value().iter().cloned(),
                    usize::try_from(group.rows).map_err(failed)?,
                );
                builder = builder.with_row_selection(selection);
                cursor = Some(SparseRangeCursor {
                    group_first_row: group.first_row,
                    ranges,
                    range_idx: 0,
                    range_offset: 0,
                });
                count
            }
        };
        Ok((builder.build().map_err(failed)?, expected, cursor))
    }
}

struct SparseRangeCursor {
    group_first_row: u64,
    ranges: GroupRanges,
    range_idx: usize,
    range_offset: usize,
}

impl SparseRangeCursor {
    fn next_batch_selection(&mut self, rows: usize) -> Result<BatchRowSelection> {
        let mut remaining = rows;
        let mut out: Vec<std::ops::Range<u64>> = Vec::new();
        while remaining > 0 {
            let range = self
                .ranges
                .value()
                .get(self.range_idx)
                .ok_or_else(|| failed("sparse decoder range cursor exhausted"))?;
            let start = range.start + self.range_offset;
            let available = range.end.saturating_sub(start);
            let take = remaining.min(available);
            if take == 0 {
                self.range_idx += 1;
                self.range_offset = 0;
                continue;
            }
            let end = start + take;
            let abs_start = self
                .group_first_row
                .checked_add(start as u64)
                .ok_or_else(|| failed("source position overflow"))?;
            let abs_end = self
                .group_first_row
                .checked_add(end as u64)
                .ok_or_else(|| failed("source position overflow"))?;
            if let Some(last) = out.last_mut()
                && last.end == abs_start
            {
                last.end = abs_end;
            } else {
                out.push(abs_start..abs_end);
            }
            remaining -= take;
            if end == range.end {
                self.range_idx += 1;
                self.range_offset = 0;
            } else {
                self.range_offset += take;
            }
        }
        Ok(BatchRowSelection::Sparse {
            ranges: Arc::from(out),
            rows: rows as u64,
        })
    }
}

pub(super) struct Decoder {
    reader: ParquetRecordBatchReader,
    _credit: MemoryLease,
    first_row: u64,
    expected_rows: u64,
    emitted_rows: u64,
    sparse_cursor: Option<SparseRangeCursor>,
    pub(super) wrapped_alignment: Option<WrappedAlignment>,
    cost: shardloom_exec::adaptive_work::WorkCost,
    pub(super) staged: Option<StagedKeyStream>,
}

impl Decoder {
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
                if let Some(limit) = source.prepared.max_rows {
                    rows = Rows::Prefix(limit.saturating_sub(source.served_rows));
                }
                let requested = source.coverage.as_ref().map_or(
                    source.prepared.projection.as_slice(),
                    super::coverage::ReaderCoverage::missing,
                );
                if source.prepared.source.other.is_some() {
                    let target =
                        source
                            .binding
                            .target(&source.prepared, requested, context.memory())?;
                    wrapped_alignment = Some(WrappedAlignment {
                        target,
                        file_index: group.file,
                    });
                    Cow::Owned(generic::schema::local_projection(
                        file.metadata.schema(),
                        &source.prepared.source.schema(),
                        requested,
                    ))
                } else {
                    Cow::Borrowed(requested)
                }
            }
            Read::Keys(indices) => Cow::Borrowed(indices),
            Read::Payload(filtered) => {
                if filtered.survivors == 0 || filtered.survivors > group.rows {
                    return Err(failed("invalid surviving payload extent"));
                }
                if filtered.survivors < group.rows {
                    rows = Rows::Sparse(filtered.surviving_ranges, filtered.survivors);
                }
                staged = Some(filtered.staged);
                Cow::Owned(filtered.payload_indices)
            }
        };
        let mask = ProjectionMask::roots(metadata.parquet_schema(), projection.iter().copied());
        let group_metadata = metadata.metadata().row_group(group.index);
        // Page and dictionary workspace remains independent of the next
        // adaptive row target. Selected I/O retains its own buffer leases.
        let workspace = batch_work::parquet_workspace(group_metadata, &mask)?;
        let credit = context.memory().reserve(workspace)?;
        let input = &source
            .input
            .as_ref()
            .filter(|(index, _)| *index == group.file)
            .ok_or_else(|| failed("selected file reader does not match its group"))?
            .1;
        let chunks = chunks::SelectedChunks::read(input, group_metadata, &mask, context.memory())?;
        source.selected_chunk_bytes_read = source
            .selected_chunk_bytes_read
            .checked_add(chunks.total_bytes())
            .ok_or_else(|| failed("selected chunk bytes overflow"))?;
        let cost = batch_work::projected_cost(
            metadata.schema(),
            &projection,
            wrapped_alignment.as_ref().map(|a| a.target.schema.as_ref()),
            file.partitions,
        )?;
        let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(chunks, metadata.clone())
            .with_projection(mask)
            .with_row_groups(vec![group.index])
            .with_batch_size(batch_work::MAX_ROWS);
        let (reader, expected_rows, sparse_cursor) = rows.build(group, builder)?;
        Ok(Self {
            reader,
            _credit: credit,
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
    ) -> Result<Option<(RecordBatch, u64, BatchRowSelection)>> {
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
                .set_batch_size(usize::try_from(selected.units()).map_err(failed)?)
                .map_err(failed)?;
        }
        let Some(batch) = self.reader.next() else {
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
            cursor.next_batch_selection(batch.num_rows())?
        } else {
            BatchRowSelection::Contiguous {
                first_row: sequential_first_row,
                rows: batch.num_rows() as u64,
            }
        };
        let first_row = selection.first_row();
        if let Some(selected) = selected.filter(|_| batch.num_rows() > 0) {
            sizing.complete(selected, &batch);
            context
                .record_adaptive_work(crate::native_work_sizing::Owner::ColumnarDecode, selected);
        }
        Ok(Some((batch, first_row, selection)))
    }
}
