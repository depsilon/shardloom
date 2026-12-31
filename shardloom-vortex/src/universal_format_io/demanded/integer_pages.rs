//! Bind a complete physical projection before reading its first byte. The
//! decoder contributes value totals, never logical aggregate decisions.

use super::{
    Arc, ColumnarReadReport, DataType, IntegerColumn, NativeExecutionContext,
    PreparedColumnarSource, ProjectionMask, Result, batch_work, chunks, failed,
};
use crate::{
    local_primitives::native_capacity::ReservedVec, resident_session::columnar_coverage::Region,
};
use parquet::{
    arrow::physical_values::Reader,
    basic::{ConvertedType, Encoding, LogicalType, Type},
    file::serialized_reader::SerializedPageReader,
};
use std::ops::Range;
use vortex::array::dtype::PType;

mod values;
use values::{Destination, Values};

/// Shared cancellation and decode bound. Repeated codes never expand
/// into one buffer entry per logical value.
const TILE_ROWS: usize = 1024;

pub(crate) struct Plan {
    pub(crate) workspace: u64,
    // Projected leaves in physical order, each with one source fact slot.
    pub(crate) slots: ReservedVec<usize>,
    extrema: ReservedVec<bool>,
    mask: ProjectionMask,
    _binding: super::MemoryLease,
    #[cfg(test)]
    pub(super) cancel_after_rows: Option<u64>,
}

pub(crate) struct Partial {
    pub(crate) totals: ReservedVec<Destination>,
    pub(crate) report: ColumnarReadReport,
    #[cfg(test)]
    pub(super) work: values::Work,
}

impl PreparedColumnarSource {
    fn integer_slots(
        &self,
        columns: &[IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ReservedVec<usize>>> {
        let file = self.source.parquet_file(0);
        let schema = file.metadata.parquet_schema();
        if schema.num_columns() != file.metadata.schema().fields().len()
            || file.metadata.schema() != &self.source.schema
            || !self.projection.is_sorted_by(|a, b| a < b)
        {
            return Ok(None);
        }
        let Some(mut slots) = ReservedVec::try_with_capacity(context.memory(), columns.len())?
        else {
            return Ok(None);
        };
        for &index in &self.projection {
            let field = self.source.schema.field(index);
            let Some(slot) = columns
                .iter()
                .position(|column| column.name == field.name())
            else {
                return Ok(None);
            };
            let desc = schema.column(index);
            let (logical, converted) = match desc.physical_type() {
                Type::INT32 => (LogicalType::integer(32, true), ConvertedType::INT_32),
                Type::INT64 => (LogicalType::integer(64, true), ConvertedType::INT_64),
                _ => return Ok(None),
            };
            if desc.logical_type_ref().is_some_and(|ty| ty != &logical)
                || ![ConvertedType::NONE, converted].contains(&desc.converted_type())
                || !field.metadata().is_empty()
                || schema.get_column_root_idx(index) != index
                || desc.path().parts().len() != 1
                || desc.max_rep_level() != 0
                || desc.max_def_level() != i16::from(field.is_nullable())
                || !matches!(
                    (desc.physical_type(), field.data_type(), columns[slot].ptype),
                    (Type::INT32, DataType::Int32, PType::I32)
                        | (Type::INT64, DataType::Int64, PType::I64)
                )
            {
                return Ok(None);
            }
            slots.push(slot)?;
        }
        Ok(Some(slots))
    }

    pub(crate) fn integer_page_plan(
        &self,
        columns: &[IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Plan>> {
        if !self.source.physical_parquet
            || !self.supports_integer_metadata()
            || !self.source.collection.is_single_file()
            || self.source.files.len() != 1
            || !self.evidence().unrestricted()
            || self.row_groups.is_empty()
            || self.row_groups.len() != self.source.row_groups_total
            || self.projection.len() != columns.len()
            || columns.is_empty()
        {
            return Ok(None);
        }
        if !context.memory().owns(&self.metadata)
            || !context.memory().owns(&self.source.metadata_credit)
        {
            return Err(failed("integer pages require the held metadata owner"));
        }
        let Some(slots) = self.integer_slots(columns, context)? else {
            return Ok(None);
        };
        let file = self.source.parquet_file(0);
        let schema = file.metadata.parquet_schema();
        // Root and leaf ordinals were proved identical. Hold the leaf mask
        // and binding for the last worker, including unrelated schema width.
        let Some(binding) = context
            .memory()
            .try_reserve(schema.num_columns() as u64 + size_of::<Plan>() as u64 + 64)?
        else {
            return Ok(None);
        };
        let mask = ProjectionMask::leaves(schema, self.projection.iter().copied());
        let Some(mut extrema) =
            ReservedVec::try_with_capacity(context.memory(), slots.values.len())?
        else {
            return Ok(None);
        };
        for &slot in &slots.values {
            extrema.push(columns[slot].needs_bounds)?;
        }
        let mut has_codes = false;
        let mut workspace = 0;
        for group in &self.row_groups {
            context.check_cancelled()?;
            if let Some((store, operation)) = context.columnar_coverage()
                && store.has_native_field(
                    file.identity,
                    Region::from(*group),
                    &self.projection,
                    operation,
                )
            {
                // A completed native field takes priority over a physical reread.
                return Ok(None);
            }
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
        workspace = workspace.saturating_add(scratch_bytes(columns.len()) + 64 * 1024);
        let live = context.memory().snapshot();
        if !has_codes || workspace > live.limit_bytes.saturating_sub(live.reserved_bytes) {
            return Ok(None);
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        Ok(Some(Plan {
            workspace,
            slots,
            extrema,
            mask,
            _binding: binding,
            #[cfg(test)]
            cancel_after_rows: None,
        }))
    }

    pub(crate) fn read_integer_pages(
        self: &Arc<Self>,
        groups: Range<usize>,
        plan: &Plan,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Partial> {
        let mut reader = self.open_row_group_range(groups.clone(), None, false, false, context)?;
        let file = self.source.parquet_file(0);
        let input =
            context.local_source_reader(Arc::clone(file.identity), Arc::clone(&reader.metrics))?;
        let width = self.projection.len();
        #[cfg(test)]
        let mut work = values::Work::default();
        let mut totals = ReservedVec::try_with_capacity(context.memory(), width)?
            .ok_or_else(|| failed("integer partial exceeds its memory grant"))?;
        for &extrema in &plan.extrema.values {
            totals.push(Destination::new(extrema))?;
        }
        let _scratch = context.memory().reserve(scratch_bytes(width))?;
        let mut levels = Vec::new();
        levels.try_reserve_exact(TILE_ROWS).map_err(failed)?;
        for group in &self.row_groups[groups] {
            context.check_cancelled()?;
            let physical = file.metadata.metadata().row_group(group.index);
            let rows = usize::try_from(group.rows).map_err(failed)?;
            let _workspace = context
                .memory()
                .reserve(batch_work::parquet_workspace(physical, &plan.mask)?)?;
            let chunks = Arc::new(chunks::SelectedChunks::read(
                &input, physical, &plan.mask, *group, context, true,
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
                for (decoder, total) in decoders.iter_mut().zip(&mut totals.values) {
                    context.check_cancelled()?;
                    levels.clear();
                    let (records, _, decoded) = decoder
                        .read_records(size, Some(&mut levels), None, total)
                        .map_err(failed)?;
                    if records != size || decoded != size {
                        return Err(failed("integer page ended before the admitted group"));
                    }
                }
                #[cfg(test)]
                if plan.cancel_after_rows == Some(reader.rows + (start + size) as u64) {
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
                #[cfg(test)]
                work.merge(values.work());
            }
            context.check_cancelled()?;
            if let Some(retained) = chunks.stage_verified(context) {
                reader.coverage_retained_bytes = reader.coverage_retained_bytes.max(retained);
            }
            reader.rows = reader
                .rows
                .checked_add(group.rows)
                .ok_or_else(|| failed("integer row count overflow"))?;
            reader.decoded_groups += 1;
            reader.next_group += 1;
        }
        self.source
            .validate_generation_controlled(context.cancellation())?;
        reader.ended = true;
        Ok(Partial {
            totals,
            report: reader.report()?,
            #[cfg(test)]
            work,
        })
    }
}

pub(super) fn scratch_bytes(columns: usize) -> u64 {
    // One 1024-index tile per active decoder plus reader, level and
    // compression state. Uncompressed page bytes have a separate owner.
    (columns as u64) * (8192 + size_of::<Reader<Values>>() as u64)
        + (TILE_ROWS * size_of::<i16>()) as u64
}
