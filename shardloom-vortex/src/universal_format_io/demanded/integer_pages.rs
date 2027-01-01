//! Physical binding for flat, complete Parquet integer blocks. Page
//! boundaries, definitions and the projection mask never leave the reader.

use super::{
    Arc, ColumnarReadReport, DataType, NativeExecutionContext, PreparedColumnarSource,
    ProjectionMask, Result, batch_work, chunks, failed,
};
use crate::local_primitives::native_integer::Destination;
use parquet::{
    arrow::physical_values::Reader,
    basic::{ConvertedType, Encoding, LogicalType, Type},
    file::serialized_reader::SerializedPageReader,
};
use std::ops::Range;

mod values;
use values::Values;

/// Shared cancellation and decode bound. Repeated codes never expand
/// into one buffer entry per logical value.
const TILE_ROWS: usize = 1024;

pub(super) struct Binding {
    mask: ProjectionMask,
    _credit: super::MemoryLease,
}

impl PreparedColumnarSource {
    pub(super) fn bind_pages(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(Binding, u64)>> {
        if !self.source.direct_chunks() {
            return Ok(None);
        }
        let file = self.source.parquet_file(0);
        let schema = file.metadata.parquet_schema();
        if schema.num_columns() != file.metadata.schema().fields().len()
            || file.metadata.schema() != &self.source.schema
        {
            return Ok(None);
        }
        for &index in &self.projection {
            let field = self.source.schema.field(index);
            let desc = schema.column(index);
            let (logical, converted) = match desc.physical_type() {
                Type::INT32 => (LogicalType::integer(32, true), ConvertedType::INT_32),
                Type::INT64 => (LogicalType::integer(64, true), ConvertedType::INT_64),
                _ => return Ok(None),
            };
            if desc.logical_type_ref().is_some_and(|ty| ty != &logical)
                || ![ConvertedType::NONE, converted].contains(&desc.converted_type())
                || schema.get_column_root_idx(index) != index
                || desc.path().parts().len() != 1
                || desc.max_rep_level() != 0
                || desc.max_def_level() != i16::from(field.is_nullable())
                || !matches!(
                    (desc.physical_type(), field.data_type()),
                    (Type::INT32, DataType::Int32) | (Type::INT64, DataType::Int64)
                )
            {
                return Ok(None);
            }
        }
        let Some(credit) = context.memory().try_reserve(schema.num_columns() as u64)? else {
            return Ok(None);
        };
        let mask = ProjectionMask::leaves(schema, self.projection.iter().copied());
        let mut has_codes = false;
        let mut workspace = 0;
        for group in &self.row_groups {
            context.check_cancelled()?;
            let physical = file.metadata.metadata().row_group(group.index);
            let mut bytes = batch_work::parquet_workspace(physical, &mask)?;
            for &index in &self.projection {
                let chunk = physical.column(index);
                if chunk.num_values() != physical.num_rows()
                    || chunk.encodings().any(|e| {
                        !matches!(
                            e,
                            Encoding::PLAIN
                                | Encoding::PLAIN_DICTIONARY
                                | Encoding::RLE_DICTIONARY
                                | Encoding::RLE
                        )
                    })
                {
                    return Ok(None);
                }
                has_codes |= chunk.dictionary_page_offset().is_some()
                    && chunk.encodings().any(|e| {
                        matches!(e, Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY)
                    });
                bytes =
                    bytes.saturating_add(u64::try_from(chunk.compressed_size()).map_err(failed)?);
            }
            workspace = workspace.max(bytes);
        }
        // Charge held chunks and decode buffers independently at use. Price
        // the largest simultaneous live set before committing the producer.
        workspace = workspace.saturating_add(scratch_bytes(self.projection.len()) + 64 * 1024);
        Ok(has_codes.then_some((
            Binding {
                mask,
                _credit: credit,
            },
            workspace,
        )))
    }

    pub(super) fn read_pages(
        self: &Arc<Self>,
        groups: Range<usize>,
        plan: &Binding,
        totals: &mut [Destination],
        context: &NativeExecutionContext<'_>,
        #[cfg(any(test, feature = "native-plan-observation"))]
        work: &mut super::integer_input::Work,
        #[cfg(test)] cancel_after_rows: Option<u64>,
    ) -> Result<ColumnarReadReport> {
        let mut reader = self.open_row_group_range(groups, None, false, false, context)?;
        let file = self.source.parquet_file(0);
        let input =
            context.local_source_reader(Arc::clone(file.identity), Arc::clone(&reader.metrics))?;
        let width = self.projection.len();
        let _scratch = context.memory().reserve(scratch_bytes(width))?;
        let mut levels = Vec::new();
        levels.try_reserve_exact(TILE_ROWS).map_err(failed)?;
        while let Some(group) = reader
            .cursor
            .next_selected_group(self, context.cancellation())?
        {
            context.check_cancelled()?;
            let physical = file.metadata.metadata().row_group(group.index);
            let rows = usize::try_from(group.rows).map_err(failed)?;
            let _workspace = context
                .memory()
                .reserve(batch_work::parquet_workspace(physical, &plan.mask)?)?;
            let chunks = Arc::new(chunks::SelectedChunks::read(
                &input, physical, &plan.mask, group, context, true,
            )?);
            reader.selected_chunk_bytes_read = reader
                .selected_chunk_bytes_read
                .checked_add(chunks.total_bytes())
                .ok_or_else(|| failed("selected chunk bytes overflow"))?;
            let mut decoders = Vec::new();
            decoders.try_reserve_exact(width).map_err(failed)?;
            for &index in &self.projection {
                let chunk = physical.column(index);
                let pages = SerializedPageReader::new(Arc::clone(&chunks), chunk, rows, None)
                    .map_err(failed)?;
                decoders.push(Reader::<Values>::new(
                    chunk.column_descr_ptr(),
                    Box::new(pages),
                ));
            }
            // Preserve physical column order within each bounded record tile.
            // One recycled definition buffer covers every nullable column.
            for start in (0..rows).step_by(TILE_ROWS) {
                let size = (rows - start).min(TILE_ROWS);
                for (decoder, total) in decoders.iter_mut().zip(&mut *totals) {
                    context.check_cancelled()?;
                    levels.clear();
                    let (records, valid, decoded) = decoder
                        .read_records(size, Some(&mut levels), None, total)
                        .map_err(failed)?;
                    total.account(records, valid).map_err(failed)?;
                    if records != size || decoded != size {
                        return Err(failed("integer page ended before the admitted group"));
                    }
                }
                #[cfg(test)]
                if cancel_after_rows == Some(reader.cursor.decoded_rows + (start + size) as u64) {
                    // Exercise the next ordinary cancellation boundary after real decode.
                    context.cancellation().cancel();
                }
            }
            for mut decoder in decoders {
                levels.clear();
                if decoder
                    .read_records(1, Some(&mut levels), None, &mut Destination::new(false))
                    .map_err(failed)?
                    .0
                    != 0
                {
                    return Err(failed("integer page exceeded the admitted group"));
                }
                let values = decoder.into_value_decoder();
                values.finish().map_err(failed)?;
                #[cfg(any(test, feature = "native-plan-observation"))]
                work.merge(values.work());
            }
            context.check_cancelled()?;
            if let Some(retained) = chunks.stage_verified(context) {
                reader.coverage_retained_bytes = reader.coverage_retained_bytes.max(retained);
            }
            reader.cursor.decoded_rows = reader
                .cursor
                .decoded_rows
                .checked_add(group.rows)
                .ok_or_else(|| failed("integer row count overflow"))?;
            reader.cursor.row_groups_read += 1;
        }
        reader.cursor.ended = true;
        reader.report()
    }
}

pub(super) fn scratch_bytes(columns: usize) -> u64 {
    // One 1024-index tile per active decoder plus reader, level and
    // compression state. Uncompressed page bytes have a separate owner.
    (columns as u64) * (8192 + size_of::<Reader<Values>>() as u64)
        + (TILE_ROWS * size_of::<i16>()) as u64
}
