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
    keys: bool,
    emitted_rows: u64,
    sparse_cursor: Option<Cursor>,
    pub(super) wrapped_alignment: Option<WrappedAlignment>,
    cost: shardloom_exec::adaptive_work::WorkCost,
    pub(super) staged: Option<StagedKeyStream>,
}

/// Physical binding for flat projected chunks. No logical selection or
/// memory policy is specific to this reader.
pub(super) struct ProjectedChunks;

impl super::projected_selection::ProjectedRead for ProjectedChunks {
    type Keys = Decoder;
    type Payload = Decoder;

    fn columns<'a>(
        &'a self,
        source: &'a super::PreparedColumnarSource,
        group: SourceGroup,
    ) -> Option<super::early_filter::InputColumns<'a>> {
        let projection = source.evidence().key_first()?;
        let file = source.source.parquet_file(group.file);
        Some(super::early_filter::InputColumns {
            logical: &source.source.schema,
            projection,
            physical: file.metadata.schema(),
            decoded: file.encoded_metadata.unwrap_or(file.metadata).schema(),
            partitions: file.partitions,
        })
    }

    fn cost(
        &self,
        source: &super::PreparedColumnarSource,
        group: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<super::early_filter::ProjectionCost>> {
        use arrow_schema::DataType;
        let file = source.source.parquet_file(group.file);
        let metadata = file.encoded_metadata.unwrap_or(file.metadata);
        let schema = metadata.schema();
        let physical = metadata.metadata().row_group(group.index);
        let mask = super::ProjectionMask::roots(metadata.parquet_schema(), roots.iter().copied());
        let mut cursor = batch_work::parquet_workspace(physical, &mask)?;
        let mut count = 0;
        let mut variable_bytes = 0_u64;
        for (leaf, column) in physical.columns().iter().enumerate() {
            if !mask.leaf_included(leaf) {
                continue;
            }
            context.check_cancelled()?;
            count += 1;
            let wire = u64::try_from(column.compressed_size()).map_err(failed)?;
            cursor = cursor.saturating_add(wire);
            let root = metadata.parquet_schema().get_column_root_idx(leaf);
            let dtype = schema.field(root).data_type();
            if dtype.primitive_width().is_none()
                && !matches!(dtype, DataType::Boolean | DataType::FixedSizeBinary(_))
            {
                // Wire bytes can be orders of magnitude smaller than the
                // repeated strings. Never infer a value bound from them.
                let Some(bytes) = column
                    .unencoded_byte_array_data_bytes()
                    .and_then(|n| u64::try_from(n).ok())
                else {
                    return Ok(None);
                };
                let values = match dtype {
                    DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Binary
                    | DataType::LargeBinary => bytes,
                    DataType::Dictionary(..) => bytes.saturating_add(
                        u64::try_from(column.uncompressed_size())
                            .map_err(failed)?
                            .saturating_mul(3),
                    ),
                    // A view with unbounded external handles has no fixed
                    // descriptor proof at this boundary.
                    _ => return Ok(None),
                };
                variable_bytes = variable_bytes.saturating_add(values);
            }
        }
        if count != roots.len() {
            return Ok(None);
        }
        cursor = cursor.saturating_add(chunks::SelectedChunks::directory_bytes(count)?);
        let cost = batch_work::projected_cost(schema, roots, None, file.partitions)?;
        let rows = group.rows.min(batch_work::MAX_ROWS as u64);
        let mut header = crate::native_payload_schema::names_bytes(roots.len(), |i| {
            schema.field(roots[i]).name()
        })?;
        for &root in roots {
            header =
                header.saturating_add(crate::native_payload_schema::arrow_file_metadata_bytes(
                    schema.field(root),
                    context,
                )?);
        }
        // The ordinary intake caps transferable allocations at their
        // aligned copy cost. Include decoded and gathered validity, offsets,
        // alignment and transient copies of variable payload.
        let window = cost
            .fixed_bytes
            .saturating_add(cost.bytes_per_unit.saturating_mul(rows))
            .saturating_add(variable_bytes.saturating_mul(2));
        Ok(Some(super::early_filter::ProjectionCost {
            cursor,
            window,
            metadata: header,
            windows: group.rows.div_ceil(batch_work::MAX_ROWS as u64),
            max_rows: rows,
        }))
    }

    fn keys(
        &self,
        reader: &mut ColumnarReader,
        group: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self::Keys> {
        Decoder::open(reader, group, Read::Keys(roots), context)
    }

    fn next(
        &self,
        keys: &mut Decoder,
        sizing: &mut batch_work::Sizing,
        session: &super::ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(super::ResidentMemorySource, u64)>> {
        keys.next_keys(sizing, session, context)
    }

    fn payload(
        &self,
        reader: &mut ColumnarReader,
        group: SourceGroup,
        selected: Stage1Result,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Decoder> {
        Decoder::open(reader, group, Read::Payload(selected), context)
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
        let keys = matches!(read, Read::Keys(_));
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
            keys,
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
        let remaining = self.expected_rows - self.emitted_rows;
        let selected = if self.keys {
            batch_work::Sizing::key_window(context.memory(), self.cost, remaining)?
        } else {
            sizing.select(context.memory(), self.cost, remaining, batch_work::MAX_ROWS)?
        };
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
        if self.keys && selected.is_some_and(|shape| batch.num_rows() as u64 != shape.units()) {
            return Err(failed(
                "projected keys changed their admitted window extent",
            ));
        }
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
