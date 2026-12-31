//! Translate one held schema, then choose physical encoders once. No input
//! cursor, native array or producer callback is stored with the writer.

use super::{
    ArrayRef, ArrowWriter, CappedWriter, CodecWriter, CompatibilityWork, DataType,
    PreparedCompatibilityExport, Result, Writer, error, usize_to_u64, vortex_error,
};
use crate::writer_physical::{Objective, Scope, numeric_objective};
use parquet::{
    arrow::{ArrowSchemaConverter, arrow_writer::ArrowWriterOptions},
    basic::{Compression, Encoding, Type},
    file::properties::{EnabledStatistics, WriterProperties},
    schema::types::SchemaDescriptor,
};
use shardloom_exec::live_memory::MemoryLease;
use std::sync::Arc;
use vortex::array::arrays::{Struct, struct_::StructArrayExt as _};

// Pinned provider's interner starts with 4096 entries, irrespective of page target.
const INTERNER: u64 = 96 * 1024;

pub(super) struct Pending<'a> {
    sink: CappedWriter<'a>,
    schema: SchemaDescriptor,
    page_bytes: u64,
}

fn grow(owner: &mut MemoryLease, overhead: &mut u64, bytes: u64) -> Result<()> {
    let reserved = owner
        .bytes()
        .checked_add(bytes)
        .ok_or_else(|| error("Parquet encoder workspace overflow"))?;
    owner.resize(reserved)?;
    *overhead = overhead
        .checked_add(bytes)
        .ok_or_else(|| error("Parquet writer overhead overflow"))?;
    Ok(())
}

impl<'a> Pending<'a> {
    pub(super) fn prepare(
        export: &PreparedCompatibilityExport,
        sink: CappedWriter<'a>,
        owner: &mut MemoryLease,
        overhead: &mut u64,
    ) -> Result<Self> {
        // Hold the translated schema in addition to the prepared root. Count
        // physical leaves here, including nested children, exactly as encoded.
        grow(owner, overhead, export.schema_metadata.bytes())?;
        let schema = ArrowSchemaConverter::new()
            .convert(&export.schema)
            .map_err(vortex_error)?;
        let leaves = usize_to_u64(schema.num_columns())?;
        let page_bytes =
            (owner.pool().snapshot().limit_bytes / 64 / leaves.max(1)).clamp(1024, 64 * 1024);
        let pages = leaves
            .checked_mul(8192 + page_bytes * 2)
            .ok_or_else(|| error("Parquet page admission overflow"))?;
        grow(owner, overhead, pages)?;
        Ok(Self {
            sink,
            schema,
            page_bytes,
        })
    }
}

impl Writer<'_> {
    /// The first nonempty validation window already owns its input. Borrow
    /// only its fixed-width children. Empty results keep the same schema.
    pub(super) fn bind(
        &mut self,
        export: &PreparedCompatibilityExport,
        first: Option<&ArrayRef>,
        owner: &mut MemoryLease,
        work: &mut CompatibilityWork,
    ) -> Result<()> {
        let CodecWriter::PendingParquet(slot) = &mut self.codec else {
            return Ok(());
        };
        let Pending {
            sink,
            schema,
            page_bytes,
        } = slot
            .take()
            .ok_or_else(|| error("Parquet writer was already consumed"))?;
        let first = first.and_then(|batch| batch.as_opt::<Struct>());
        let target = usize::try_from(page_bytes).map_err(vortex_error)?;
        let mut properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_page_size_limit(target)
            .set_data_page_size_limit(target)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_write_batch_size(export.limits.batch_rows)
            .set_max_row_group_row_count(Some(65_536))
            .set_data_page_row_count_limit(8192);
        let mut dictionaries = 0_u64;
        let mut separated = 0_u64;
        for (index, column) in schema.columns().iter().enumerate() {
            export.limits.check()?;
            if column.physical_type() == Type::BOOLEAN {
                // The pinned provider never builds a boolean dictionary.
                continue;
            }
            let root = schema.get_column_root_idx(index);
            if column.physical_type() == Type::INT64
                && column.path().parts().len() == 1
                && let DataType::Decimal128(precision @ 10..=18, scale) =
                    export.schema.field(root).data_type()
                && column.type_precision() == i32::from(*precision)
                && column.type_scale() == i32::from(*scale)
                && let Some(values) = first
                    .as_ref()
                    .and_then(|batch| batch.unmasked_field_opt(root))
                && numeric_objective(values, Scope::FirstBatch).map_err(vortex_error)?
                    == Objective::SeparateBytes
            {
                let path = column.path();
                properties = properties
                    .set_column_dictionary_enabled(path.clone(), false)
                    .set_column_encoding(path.clone(), Encoding::BYTE_STREAM_SPLIT);
                separated += 1;
            } else {
                dictionaries += 1;
            }
        }
        // Admit only actual interner candidates. Keep plain encoding under
        // pressure, including when a concurrent reservation wins the grant.
        let cost = dictionaries
            .checked_mul(INTERNER)
            .ok_or_else(|| error("Parquet dictionary admission overflow"))?;
        if cost > 0
            && cost <= owner.pool().snapshot().limit_bytes / 8
            && let Some(mut grant) = owner.pool().try_reserve(cost)?
        {
            owner.absorb(&mut grant)?;
            self.overhead = self
                .overhead
                .checked_add(cost)
                .ok_or_else(|| error("Parquet dictionary workspace overflow"))?;
        } else {
            dictionaries = 0;
        }
        self.initial = owner.bytes();
        work.writer_reserved_bytes = work.writer_reserved_bytes.max(self.initial);
        work.parquet_encoder_reserved_bytes = self.overhead;
        let leaves = schema.num_columns();
        work.parquet_physical_columns = usize_to_u64(leaves)?;
        work.parquet_dictionary_columns = dictionaries;
        work.parquet_byte_stream_split_columns = separated;
        work.parquet_page_bytes = page_bytes;
        let options = ArrowWriterOptions::new()
            .with_properties(properties.set_dictionary_enabled(dictionaries > 0).build())
            .with_parquet_schema(schema);
        self.codec = CodecWriter::Parquet {
            writer: Box::new(
                ArrowWriter::try_new_with_options(sink, Arc::clone(&export.schema), options)
                    .map_err(vortex_error)?,
            ),
            leaves,
        };
        Ok(())
    }
}
