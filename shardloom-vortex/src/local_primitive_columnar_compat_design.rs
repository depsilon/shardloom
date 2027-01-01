//! Translate one held schema, then choose physical encoders once. No input
//! cursor, native array or producer callback is stored with the writer.

use super::{
    ArrayRef, ArrowWriter, CappedWriter, CodecWriter, CompatibilityWork, DataType,
    PreparedCompatibilityExport, Result, Writer, error, usize_to_u64, vortex_error,
};
use crate::local_primitives::native_capacity::ReservedVec;
use crate::writer_physical::{Objective, Scope, numeric_objective};
use parquet::{
    arrow::{ArrowSchemaConverter, arrow_writer::ArrowWriterOptions},
    basic::{Compression, Encoding, Type},
    file::properties::{EnabledStatistics, WriterProperties, WriterPropertiesBuilder},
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

/// Leave space for one whole conversion and its footer wherever possible.
/// A large window can still be split by the existing conversion sizer when
/// no optional interner fits. The snapshot guides shape, never ownership.
fn dictionary_slots(
    owner: &MemoryLease,
    overhead: u64,
    schema: &SchemaDescriptor,
    first_bytes: u64,
) -> Result<u64> {
    let memory = owner.pool().snapshot();
    let footer = super::CompatibilityLimits::metadata_for_batches(
        schema.num_columns(),
        usize::from(first_bytes > 0),
    )?;
    let Ok(envelope) = super::sizing::required_bytes(0, first_bytes, footer, overhead) else {
        return Ok(0);
    };
    let additional = envelope.saturating_sub(owner.bytes());
    let headroom = memory
        .limit_bytes
        .saturating_sub(memory.reserved_bytes)
        .saturating_sub(additional);
    Ok(headroom.min(memory.limit_bytes / 8) / INTERNER)
}

fn objective(
    export: &PreparedCompatibilityExport,
    root: usize,
    first: Option<&ArrayRef>,
) -> Result<Objective> {
    #[cfg(feature = "vortex-write")]
    if let Some(profile) = &export.plan.replay_profile {
        return Ok(match profile.field(root) {
            Some(facts) => facts.objective(),
            None => Objective::Existing,
        });
    }
    #[cfg(not(feature = "vortex-write"))]
    let _ = (export, root);
    match first {
        Some(values) => numeric_objective(values, Scope::FirstBatch).map_err(vortex_error),
        None => Ok(Objective::Existing),
    }
}

/// Translate objectives only for unambiguous flat paths. The prepared
/// root schema already rejects duplicate names. Nested leaves still count
/// toward both the provider's default plan and the live grants.
fn encoders(
    mut properties: WriterPropertiesBuilder,
    schema: &SchemaDescriptor,
    export: &PreparedCompatibilityExport,
    first: Option<(&ArrayRef, u64)>,
    owner: &mut MemoryLease,
    overhead: &mut u64,
    work: &mut CompatibilityWork,
) -> Result<WriterProperties> {
    let (first, first_bytes) = first.map_or((None, 0), |(batch, bytes)| {
        (batch.as_opt::<Struct>(), bytes)
    });
    let mut candidates = 0_u64;
    let mut separated = 0_u64;
    let slots = dictionary_slots(owner, *overhead, schema, first_bytes)?;
    // If every leaf fits, the provider retains its original dictionary
    // policy. Otherwise keep only measured preferences, in schema order.
    // Even the optional list is reserved before it can be allocated.
    let mut preferred =
        if slots > 0 && slots < usize_to_u64(schema.num_columns())? && first.is_some() {
            ReservedVec::<usize>::try_with_capacity(
                owner.pool(),
                usize::try_from(slots).map_err(vortex_error)?,
            )?
        } else {
            None
        };
    for (index, column) in schema.columns().iter().enumerate() {
        export.limits.check()?;
        if column.physical_type() == Type::BOOLEAN {
            continue;
        }
        let root = schema.get_column_root_idx(index);
        let can_prefer = preferred
            .as_ref()
            .is_some_and(|p| p.values.len() < p.values.capacity());
        let dtype = export.schema.field(root).data_type();
        let can_split = column.physical_type() == Type::INT64
            && matches!(dtype, DataType::Decimal128(precision @ 10..=18, scale)
                    if column.type_precision() == i32::from(*precision)
                    && column.type_scale() == i32::from(*scale));
        if column.path().parts().len() == 1
            && (can_split
                || (can_prefer
                    && (dtype.is_integer() || matches!(dtype, DataType::Decimal128(..)))))
        {
            let values = first
                .as_ref()
                .and_then(|batch| batch.unmasked_field_opt(root));
            match objective(export, root, values)? {
                Objective::SeparateBytes if can_split => {
                    let path = column.path();
                    properties = properties
                        .set_column_dictionary_enabled(path.clone(), false)
                        .set_column_encoding(path.clone(), Encoding::BYTE_STREAM_SPLIT);
                    separated += 1;
                    continue;
                }
                Objective::PreferDictionary if can_prefer => {
                    if let Some(indices) = &mut preferred {
                        indices.push(index)?;
                    }
                }
                _ => {}
            }
        }
        candidates += 1;
    }
    let all = candidates <= slots;
    let selected = preferred.as_ref().map_or(&[][..], |p| p.values.as_slice());
    let mut dictionaries = if all {
        candidates
    } else {
        usize_to_u64(selected.len())?
    };
    let cost = dictionaries
        .checked_mul(INTERNER)
        .ok_or_else(|| error("Parquet dictionary admission overflow"))?;
    if cost > 0
        && let Some(mut grant) = owner.pool().try_reserve(cost)?
    {
        owner.absorb(&mut grant)?;
        *overhead = overhead
            .checked_add(cost)
            .ok_or_else(|| error("Parquet dictionary workspace overflow"))?;
        if !all {
            for &index in selected {
                properties = properties
                    .set_column_dictionary_enabled(schema.column(index).path().clone(), true);
            }
        }
    } else {
        dictionaries = 0;
    }
    drop(preferred);

    work.parquet_dictionary_columns = dictionaries;
    work.parquet_byte_stream_split_columns = separated;
    Ok(properties
        .set_dictionary_enabled(all && dictionaries > 0)
        .build())
}

impl Writer<'_> {
    /// The first nonempty validation window already owns its input. Borrow
    /// only its fixed-width children. Empty results keep the same schema.
    pub(super) fn bind(
        &mut self,
        export: &PreparedCompatibilityExport,
        first: Option<(&ArrayRef, u64)>,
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
        let target = usize::try_from(page_bytes).map_err(vortex_error)?;
        let properties = WriterProperties::builder()
            .set_compression(Compression::SNAPPY)
            .set_dictionary_page_size_limit(target)
            .set_data_page_size_limit(target)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_write_batch_size(export.limits.batch_rows)
            .set_max_row_group_row_count(Some(65_536))
            .set_data_page_row_count_limit(8192);
        let properties = encoders(
            properties,
            &schema,
            export,
            first,
            owner,
            &mut self.overhead,
            work,
        )?;
        self.initial = owner.bytes();
        work.writer_reserved_bytes = work.writer_reserved_bytes.max(self.initial);
        work.parquet_encoder_reserved_bytes = self.overhead;
        let leaves = schema.num_columns();
        work.parquet_physical_columns = usize_to_u64(leaves)?;
        work.parquet_page_bytes = page_bytes;
        let options = ArrowWriterOptions::new()
            .with_properties(properties)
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
