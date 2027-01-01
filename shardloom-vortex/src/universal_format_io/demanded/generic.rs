//! Format adapters feed the same demand-bound native producer. Providers
//! decode formats only; predicates and every relational operator stay native.
//!
//! Projection is applied by IPC/ORC/Avro providers and by text construction.
//! The reader advances over admitted regions, including selected ORC stripes.
//! Region exclusion uses the same policy before either physical read.
//! Provider workspaces and retained batches have independent lifetimes.

use super::{
    ColumnarCursor, ColumnarReadReport, LocalColumnarSource, LocalReadMetrics,
    NativeExecutionContext, OwnedLocalRead, PreparedColumnarSource, Result, failed,
};
use crate::source_identity::SourceIdentity;
use crate::universal_format_io::owned_batch::OwnedBatch;
use crate::universal_format_io::text_stream::TextSource;
use arrow_schema::SchemaRef;
use shardloom_exec::{
    adaptive_work::{WorkCost, WorkShape},
    compute_pool::CancellationToken,
    live_memory::{LiveMemoryPool, MemoryLease},
};
use std::{
    io::{Read, Seek, SeekFrom},
    sync::{Arc, atomic::Ordering},
};

#[path = "generic_decoder.rs"]
pub(super) mod decoder;
#[path = "generic_schema.rs"]
pub(super) mod schema;
use decoder::Decoder;
#[path = "table.rs"]
mod table;
pub(super) use table::{FileMapping, Snapshot};
#[path = "admission.rs"]
mod admission;
pub(super) use admission::{Admission, admit};

type TextFactory<'a> = dyn Fn(
        &OwnedLocalRead,
        &LiveMemoryPool,
        &CancellationToken,
    ) -> Result<(Arc<TextSource>, Option<String>)>
    + 'a;

impl LocalColumnarSource {
    pub(super) fn has_deletes(&self) -> bool {
        self.table
            .as_ref()
            .is_some_and(|snapshot| snapshot.has_deletes())
    }

    pub(super) fn table_mapping(&self, index: usize, projection: &[usize]) -> Option<&FileMapping> {
        // A visible row offset can depend on deletes in earlier files.
        if self.has_deletes() {
            return None;
        }
        let file = self.files.get(index)?;
        file.table
            .as_ref()
            .filter(|mapping| mapping.permits_exclusion(&self.schema, &file.schema, projection))
    }

    pub(super) fn row_count_hint(&self, cancellation: &CancellationToken) -> Result<Option<usize>> {
        if self.table.is_some() {
            return Ok(None);
        }
        let mut rows = 0_u64;
        for file in &self.files {
            cancellation.check()?;
            let count = if let Some(held) = file.held_facts() {
                held.count(cancellation)?
            } else {
                file.text.as_ref().map(|text| text.rows() as u64)
            };
            let Some(count) = count else { return Ok(None) };
            rows = add(rows, count)?;
        }
        usize::try_from(rows).map(Some).map_err(failed)
    }
}

/// A provider lends already validated metadata; a name-mapped projection
/// still needs to prove each field against every file in the collection.
#[derive(Clone, Copy)]
pub(super) enum HeldFacts<'a> {
    Chunks(&'a super::ArrowReaderMetadata),
    Stripes(&'a orc_rust::reader::metadata::FileMetadata),
}

impl HeldFacts<'_> {
    pub(super) fn regions(self) -> usize {
        match self {
            Self::Chunks(metadata) => metadata.metadata().num_row_groups(),
            Self::Stripes(metadata) => metadata.stripe_metadatas().len(),
        }
    }

    pub(super) fn region_rows(self, index: usize) -> Result<u64> {
        match self {
            Self::Chunks(metadata) => {
                u64::try_from(metadata.metadata().row_group(index).num_rows()).map_err(failed)
            }
            Self::Stripes(metadata) => Ok(metadata.stripe_metadatas()[index].number_of_rows()),
        }
    }

    pub(super) fn stats(
        self,
        index: usize,
        schema: &arrow_schema::Schema,
        name: &str,
        rows: u64,
    ) -> Option<shardloom_core::SegmentStats> {
        match self {
            Self::Chunks(metadata) => super::statistics::chunk_stats(metadata, index, name, rows),
            Self::Stripes(metadata) => super::orc::stripe_stats(metadata, index, schema, name),
        }
    }

    pub(super) fn count(self, cancellation: &CancellationToken) -> Result<Option<u64>> {
        match self {
            Self::Chunks(metadata) => {
                super::metadata_count::file_rows(metadata.metadata(), cancellation).map(Some)
            }
            Self::Stripes(metadata) => metadata.exact_number_of_rows().map_err(failed),
        }
    }

    pub(super) fn integer(
        self,
        field: &arrow_schema::Field,
        needs_sum: bool,
        cancellation: &CancellationToken,
    ) -> Result<Option<super::IntegerFacts>> {
        match self {
            Self::Chunks(metadata) => {
                super::statistics::integer_facts(metadata, field, needs_sum, cancellation)
            }
            Self::Stripes(metadata) => super::orc::integer_facts(metadata, field, cancellation),
        }
    }
}

impl File {
    pub(super) fn held_facts(&self) -> Option<HeldFacts<'_>> {
        self.parquet
            .as_ref()
            .map(HeldFacts::Chunks)
            .or_else(|| self.orc.as_deref().map(HeldFacts::Stripes))
    }

    /// A sealed frame reader can lend its first owned batch without
    /// re-opening the source or losing the physical allocation envelope.
    pub(super) fn profile_on_first_frame(&self) -> bool {
        self.ipc.is_some()
    }

    pub(super) fn has_count_directory(&self) -> bool {
        self.ipc
            .as_ref()
            .and_then(|m| m.independent_batches())
            .is_some()
    }

    /// Admission validated the ORC footer against the stripes. Parquet
    /// keeps a separate declared file count. Never visit the footer again
    /// to qualify a scan for an optional delivery window.
    pub(super) fn confirms_rows(&self, rows: u64) -> bool {
        if let Some(meta) = &self.parquet {
            u64::try_from(meta.metadata().file_metadata().num_rows()).ok() == Some(rows)
        } else {
            self.orc
                .as_ref()
                .is_some_and(|meta| rows > 0 && meta.number_of_rows() == rows)
        }
    }
}

pub(super) struct File {
    pub(super) identity: Arc<SourceIdentity>,
    pub(super) text: Option<Arc<TextSource>>,
    pub(super) schema: SchemaRef,
    ipc: Option<Arc<super::ipc::Metadata>>,
    pub(super) parquet: Option<super::ArrowReaderMetadata>,
    pub(super) encoded_parquet: Option<super::ArrowReaderMetadata>,
    pub(super) orc: Option<Arc<orc_rust::reader::metadata::FileMetadata>>,
    // Drop the physical schema before its retained provider structure credit.
    avro: Option<decoder::AvroMetadata>,
    table: Option<table::FileMapping>,
}

impl File {
    pub(super) fn avro_header(&self) -> Result<&arrow_avro::reader::HeaderInfo> {
        self.avro
            .as_ref()
            .map(|m| &m.header)
            .ok_or_else(|| failed("Avro header owner missing"))
    }

    pub(super) fn ipc_metadata(&self) -> Result<&Arc<super::ipc::Metadata>> {
        self.ipc
            .as_ref()
            .ok_or_else(|| failed("IPC metadata owner missing"))
    }
}

/// Decide on the reader's logical string layout before constructing any
/// encoded view of it. A file with no hint already owns the correct schema.
pub(super) fn preparation_layout(
    source: Arc<LocalColumnarSource>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<LocalColumnarSource>> {
    preparation_layout_with_row_count_hint(source, None, memory, cancellation)
}

pub(in crate::universal_format_io::demanded) fn preparation_layout_with_row_count_hint(
    mut source: Arc<LocalColumnarSource>,
    row_count_override: Option<usize>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
) -> Result<Arc<LocalColumnarSource>> {
    if source.chunks.is_none() || source.direct_chunks() {
        return Ok(source);
    }
    cancellation.check()?;
    let single = source.collection.is_single_file();
    let owned = Arc::get_mut(&mut source)
        .ok_or_else(|| failed("preparation layout requires exclusive source admission"))?;
    let rows = match row_count_override {
        Some(rows) => Some(rows),
        None => owned.row_count_hint(cancellation)?,
    };
    let large =
        rows.is_some_and(|n| n >= super::super::PRODUCT_COLUMNAR_LARGE_STREAM_ROW_THRESHOLD);
    let mut any_encoded = false;
    let mut changed = false;
    for file in &mut owned.files {
        cancellation.check()?;
        if single || large {
            let (status, replaced) =
                prepare_schema(file, rows, memory, cancellation, &mut owned.metadata_credit)?;
            owned.preparation_dictionary_status = Some(status);
            changed |= replaced;
        }
        bind_encoded_parquet_metadata(file, memory, cancellation, &mut owned.metadata_credit)?;
        any_encoded |= file.encoded_parquet.is_some();
    }
    if single {
        owned.schema = Arc::clone(
            &owned
                .files
                .first()
                .ok_or_else(|| failed("missing preparation file"))?
                .schema,
        );
    } else if changed {
        let mut merged = None;
        for (file, collected) in owned.files.iter().zip(&owned.collection.files) {
            cancellation.check()?;
            let discovered = schema::with_partitions(&file.schema, &collected.partitions)?;
            merged = Some(schema::merge(
                merged.as_ref(),
                &discovered,
                owned.collection.union_by_name,
            )?);
        }
        owned.schema = merged.ok_or_else(|| failed("missing preparation file"))?;
    } else if !large {
        owned.preparation_dictionary_status = Some(if any_encoded {
            "parquet_arrow_reader_requested_dictionary_preservation_for_string_derived_columns"
        } else {
            "parquet_arrow_reader_preserves_physical_columnar_values_when_provider_surfaces_dictionary"
        });
    }
    owned.validate_generation_controlled(cancellation)?;
    Ok(source)
}

fn prepare_schema(
    file: &mut File,
    rows: Option<usize>,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    metadata_credit: &mut MemoryLease,
) -> Result<(&'static str, bool)> {
    let old = file
        .parquet
        .as_ref()
        .ok_or_else(|| failed("missing preparation metadata"))?;
    // Planning itself can allocate a candidate layout. Retain its credit
    // only if that layout will outlive this call.
    let mut replacement = memory.reserve(
        schema_bytes(&file.schema, (memory, cancellation).into())?
            .checked_mul(3)
            .ok_or_else(|| failed("preparation schema capacity overflow"))?,
    )?;
    let plan = super::super::parquet_dictionary_schema_plan_with_metadata(
        &file.schema,
        rows,
        Some(old.metadata()),
    );
    let Some(hint) = &plan.schema_hint else {
        return Ok((plan.dictionary_preservation_status, false));
    };
    let metadata = super::ArrowReaderMetadata::try_new(
        Arc::clone(old.metadata()),
        super::super::parquet_reader_options_with_optional_schema_hint(Some(hint)),
    )
    .map_err(super::source::metadata_admission::source_error)?;
    file.schema = Arc::clone(metadata.schema());
    file.parquet = Some(metadata);
    metadata_credit.absorb(&mut replacement)?;
    Ok((plan.dictionary_preservation_status, true))
}

fn bind_encoded_parquet_metadata(
    file: &mut File,
    memory: &LiveMemoryPool,
    cancellation: &CancellationToken,
    metadata_credit: &mut MemoryLease,
) -> Result<()> {
    let meta = file
        .parquet
        .as_ref()
        .ok_or_else(|| failed("missing Parquet metadata"))?;
    let Some(hint) = super::super::demanded_parquet_dictionary_schema_hint(
        meta.schema().as_ref(),
        meta.metadata().as_ref(),
    ) else {
        return Ok(());
    };
    let mut replacement =
        memory.reserve(schema_bytes(&hint, (memory, cancellation).into())?.saturating_mul(2))?;
    let encoded = super::ArrowReaderMetadata::try_new(
        Arc::clone(meta.metadata()),
        super::super::parquet_reader_options_with_optional_schema_hint(Some(&hint)),
    )
    .map_err(super::source::metadata_admission::source_error)?;
    file.encoded_parquet = Some(encoded);
    metadata_credit.absorb(&mut replacement)?;
    Ok(())
}

pub(super) fn schema_bytes(
    schema: &SchemaRef,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<u64> {
    let base = add(8192, schema::metadata_bytes(schema)?)?;
    schema.fields().iter().try_fold(base, |sum, field| {
        add(
            add(sum, field.name().len() as u64 * 4 + 1024)?,
            crate::native_payload_schema::arrow_file_metadata_bytes(field, scope)?,
        )
    })
}

/// Keep the decoder's evidence attached to this one delivered batch.
pub(super) struct Decoded {
    pub(super) batch: OwnedBatch,
    pub(super) first: u64,
}

impl Decoded {
    fn ordinary(self) -> (OwnedBatch, u64) {
        (self.batch, self.first)
    }
}

/// Consumption controls the lifetime of the physical owner. It does not
/// grant transfer of any particular allocation.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Intake {
    Export,
    Preparation,
    Query,
}

pub(super) struct Reader {
    active: Option<Decoder>,
    pub(super) binding: schema::Binding,
    cost: Option<WorkCost>,
    pub(super) sizing: super::batch_work::Sizing,
    next_file: usize,
    pub(super) next_group: usize,
    pub(super) group_end: usize,
    batch_rows: usize,
    active_region: Option<super::SourceGroup>,
    region_rows: u64,
    pub(super) row_groups_read: usize,
    pub(super) rows: u64,
    pub(super) decoded_rows: u64,
    intake: Intake,
    pub(super) ended: bool,
    pub(super) mandatory_predicate: Option<(super::PredicateExpr, bool)>,
    pub(super) runtime_predicate: Option<super::PredicateExpr>,
    pub(super) row_groups_pruned: u64,
}

impl Reader {
    pub(super) fn new() -> Self {
        Self {
            active: None,
            binding: schema::Binding::default(),
            cost: None,
            sizing: super::batch_work::Sizing::default(),
            next_file: 0,
            next_group: 0,
            group_end: usize::MAX,
            batch_rows: super::batch_work::MAX_ROWS,
            active_region: None,
            region_rows: 0,
            row_groups_read: 0,
            rows: 0,
            decoded_rows: 0,
            mandatory_predicate: None,
            runtime_predicate: None,
            row_groups_pruned: 0,
            intake: Intake::Export,
            ended: false,
        }
    }

    pub(super) fn for_groups(groups: std::ops::Range<usize>) -> Self {
        Self {
            next_group: groups.start,
            group_end: groups.end,
            ..Self::new()
        }
    }

    /// Complete tasks and the sequential owner use the same batch contract.
    pub(super) fn for_preparation(groups: std::ops::Range<usize>, batch_rows: usize) -> Self {
        Self {
            intake: Intake::Preparation,
            batch_rows,
            ..Self::for_groups(groups)
        }
    }

    #[cfg(test)]
    pub(super) fn next(
        &mut self,
        prepared: &PreparedColumnarSource,
        metrics: &Arc<LocalReadMetrics>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(OwnedBatch, u64)>> {
        Ok(self
            .next_query(prepared, metrics, context, None)?
            .map(Decoded::ordinary))
    }

    pub(super) fn next_query(
        &mut self,
        prepared: &PreparedColumnarSource,
        metrics: &Arc<LocalReadMetrics>,
        context: &NativeExecutionContext<'_>,
        positions: Option<&[u64]>,
    ) -> Result<Option<Decoded>> {
        self.next_with(
            prepared,
            (Intake::Query, positions),
            context.memory(),
            context.cancellation(),
            &mut |identity| context.local_source_reader(identity, Arc::clone(metrics)),
            &mut |shape| {
                context
                    .record_adaptive_work(crate::native_work_sizing::Owner::ColumnarDecode, shape);
            },
        )
    }

    pub(super) fn next_preparation(
        &mut self,
        prepared: &PreparedColumnarSource,
        metrics: &Arc<LocalReadMetrics>,
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
    ) -> Result<Option<(OwnedBatch, u64)>> {
        self.next_with(
            prepared,
            (self.intake, None),
            memory,
            cancellation,
            &mut |identity| {
                OwnedLocalRead::sequential(identity, memory, cancellation, Arc::clone(metrics))
            },
            &mut |_| {},
        )
        .map(|batch| batch.map(Decoded::ordinary))
    }

    /// The scheduler hands out contiguous groups. One decoder owns the
    /// whole assignment, so block boundaries do not rebind the schema.
    fn record_range(
        &mut self,
        prepared: &PreparedColumnarSource,
        input: &OwnedLocalRead,
    ) -> Result<Option<std::ops::Range<u64>>> {
        let Some(region) = &mut self.active_region else {
            return Ok(None);
        };
        let end = self.group_end.min(prepared.row_groups.len());
        let next = prepared.row_groups.get(end);
        let first = region.index as u64;
        let last = next.map_or(input.len(), |group| group.index as u64);
        if first >= last || last > input.len() || prepared.source.files.len() != 1 {
            return Err(failed("invalid record range for held source"));
        }
        for group in &prepared.row_groups[self.next_group..end] {
            if group.first_row != add(region.first_row, region.rows)? {
                return Err(failed("noncontiguous record range"));
            }
            region.rows = add(region.rows, group.rows)?;
        }
        self.row_groups_read = self
            .row_groups_read
            .checked_add(1 + end - self.next_group)
            .ok_or_else(|| failed("read group count overflow"))?;
        self.next_group = end;
        Ok(Some(first..last))
    }

    /// Emit one contiguous winning span or advance one losing interval.
    /// The outer loop rechecks cancellation and generation at each step.
    fn ranked_window(
        decoder: &mut Decoder,
        region: super::SourceGroup,
        offset: &mut u64,
        positions: &[u64],
        limit: usize,
    ) -> Result<bool> {
        let start = add(region.first_row, *offset)?;
        let remaining = region
            .rows
            .checked_sub(*offset)
            .ok_or_else(|| failed("ranked reader advanced past its region"))?;
        if remaining == 0 {
            // Require the decoder's EOF before starting the next region.
            return Ok(true);
        }
        let limit = limit
            .min(1024)
            .min(usize::try_from(remaining).unwrap_or(usize::MAX));
        let next = positions.partition_point(|&position| position < start);
        let upcoming = &positions[next..];
        let gap = upcoming.first().map_or(remaining, |&first| first - start);
        if gap != 0 {
            let skip = limit.min(usize::try_from(gap).unwrap_or(usize::MAX));
            decoder.set_batch_size(limit)?;
            decoder.skip_rows(skip)?;
            *offset = add(*offset, skip as u64)?;
            return Ok(false);
        }
        let contiguous = upcoming
            .iter()
            .take(limit)
            .copied()
            .zip(start..)
            .take_while(|(position, expected)| position == expected)
            .count();
        decoder.set_batch_size(contiguous)?;
        Ok(true)
    }

    #[allow(clippy::too_many_lines)]
    fn next_with(
        &mut self,
        prepared: &PreparedColumnarSource,
        (intake, positions): (Intake, Option<&[u64]>),
        memory: &LiveMemoryPool,
        cancellation: &CancellationToken,
        open: &mut impl FnMut(Arc<SourceIdentity>) -> Result<OwnedLocalRead>,
        record: &mut impl FnMut(WorkShape),
    ) -> Result<Option<Decoded>> {
        let source = &prepared.source;
        loop {
            cancellation.check()?;
            if self.next_file == 0 {
                prepared
                    .source
                    .validate_generation_controlled(cancellation)?;
            } else {
                source.files[self.next_file - 1].identity.validate()?;
            }
            if prepared.max_rows.is_some_and(|limit| self.rows >= limit) {
                self.active.take();
                self.ended = true;
                prepared
                    .source
                    .validate_generation_controlled(cancellation)?;
                return Ok(None);
            }
            if let Some(active) = &mut self.active {
                let block_rows = active.prepare_rows()?;
                let handoff = active.handoff(intake);
                if active.can_resize()
                    && let Some(limit) = prepared.max_rows
                {
                    active
                        .set_batch_size(usize::try_from(limit - self.rows).unwrap_or(usize::MAX))?;
                }
                let selected = self
                    .cost
                    .map(|cost| {
                        let remaining = block_rows.unwrap_or_else(|| {
                            self.active_region
                                .map_or(u64::MAX, |region| region.rows - self.region_rows)
                        });
                        let remaining = prepared
                            .max_rows
                            .map_or(remaining, |limit| remaining.min(limit - self.rows));
                        self.sizing.select(memory, cost, remaining, self.batch_rows)
                    })
                    .transpose()?
                    .flatten();
                if let Some(positions) = positions {
                    let region = self
                        .active_region
                        .ok_or_else(|| failed("ranked reader has no region"))?;
                    let limit = selected.map_or(Ok(self.batch_rows), |shape| {
                        usize::try_from(shape.units()).map_err(failed)
                    })?;
                    if !Self::ranked_window(
                        active,
                        region,
                        &mut self.region_rows,
                        positions,
                        limit,
                    )? {
                        continue;
                    }
                } else if let Some(selected) = selected {
                    active.set_batch_size(usize::try_from(selected.units()).map_err(failed)?)?;
                }
                if let Some((batch, payload)) = active.next_physical(memory)? {
                    let actual_rows = batch.num_rows();
                    // A zero-column table batch advances physical positions
                    // without decoding any data pages.
                    if source.table.is_none() || batch.num_columns() > 0 {
                        self.decoded_rows = add(self.decoded_rows, actual_rows as u64)?;
                    }
                    let rows = if source.table.is_some() {
                        actual_rows
                    } else {
                        prepared.max_rows.map_or(actual_rows, |limit| {
                            actual_rows
                                .min(usize::try_from(limit - self.rows).unwrap_or(usize::MAX))
                        })
                    };
                    let batch = if rows == actual_rows {
                        batch
                    } else {
                        batch.map(|batch| {
                            Ok::<_, shardloom_core::ShardLoomError>(batch.slice(0, rows))
                        })?
                    };
                    // Physical coordinates include earlier files and skipped groups.
                    // Only deletes compress the visible source sequence.
                    let physical_first = self.active_region.map_or(Ok(self.rows), |region| {
                        add(region.first_row, self.region_rows)
                    })?;
                    let first = if source.has_deletes() {
                        self.rows
                    } else {
                        physical_first
                    };
                    self.region_rows = add(self.region_rows, rows as u64)?;
                    if self
                        .active_region
                        .is_some_and(|region| self.region_rows > region.rows)
                    {
                        return Err(failed("decoder exceeded its admitted source extent"));
                    }
                    // Retained Arrow buffers receive credits before native
                    // handoff; upstream decode temporaries are not an RSS bound.
                    let bound = self.binding.active()?;
                    let target = Arc::clone(&bound.schema);
                    let partitions =
                        &prepared.source.collection.files[self.next_file - 1].partitions;
                    // Only an untouched physical batch may carry its own allocation
                    // proof across alignment. In particular a prefix can keep a
                    // much larger allocation alive, even when its offset is zero.
                    let handoff = if intake != Intake::Export
                        && source.table.is_none()
                        && partitions.is_empty()
                        && prepared.max_rows.is_none()
                        && rows == actual_rows
                        && batch.schema_ref() == &target
                        && let Some(proof) = payload
                    {
                        schema::Handoff::PrivateLeased(proof)
                    } else {
                        handoff
                    };
                    let batch = if let Some(table) = &source.table {
                        let mapping = source.files[self.next_file - 1]
                            .table
                            .as_ref()
                            .ok_or_else(|| failed("table field mapping is absent"))?;
                        mapping.apply(
                            table,
                            self.next_file - 1,
                            batch,
                            target,
                            &prepared.projection,
                            physical_first,
                            memory,
                            cancellation,
                        )?
                    } else {
                        schema::align(batch, target, partitions, memory, handoff)?
                    };
                    let batch = if source.table.is_some() {
                        if let Some(limit) = prepared.max_rows {
                            let rows = batch
                                .num_rows()
                                .min(usize::try_from(limit - self.rows).unwrap_or(usize::MAX));
                            batch.map(|batch| {
                                Ok::<_, shardloom_core::ShardLoomError>(batch.slice(0, rows))
                            })?
                        } else {
                            batch
                        }
                    } else {
                        batch
                    };
                    self.rows = add(self.rows, batch.num_rows() as u64)?;
                    let batch = bound.retain(batch);
                    source.files[self.next_file - 1].identity.validate()?;
                    cancellation.check()?;
                    if let Some(selected) = selected.filter(|_| actual_rows > 0) {
                        active.complete_batch(&mut self.sizing, selected, &batch);
                        record(selected);
                    }
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    let batch = match handoff {
                        schema::Handoff::PrivateLeased(proof) => batch.with_payload(proof, memory),
                        _ => batch,
                    };
                    return Ok(Some(Decoded {
                        batch: batch.retain(prepared.source.clone()),
                        first,
                    }));
                }
                if self
                    .active_region
                    .is_some_and(|region| self.region_rows != region.rows)
                {
                    return Err(failed(
                        "decoder did not complete its admitted source extent",
                    ));
                }
            }
            // Selection advances once per region, including when a decoder can
            // move between discontiguous regions without reopening its file.
            let region = if source.regions.held() || prepared.indexed_file_batches.is_some() {
                let Some(region) = self.next_selected_group(prepared, cancellation)? else {
                    self.active.take();
                    self.ended = true;
                    source.validate_generation_controlled(cancellation)?;
                    return Ok(None);
                };
                Some(region)
            } else {
                None
            };
            self.region_rows = 0;
            if let (Some(previous), Some(next), Some(active)) =
                (self.active_region, region, &mut self.active)
                && previous.file == next.file
                && active.select_region(next.index)?
            {
                self.row_groups_read = self
                    .row_groups_read
                    .checked_add(1)
                    .ok_or_else(|| failed("read group count overflow"))?;
                self.active_region = region;
                continue;
            }
            self.active.take();
            self.active_region = region;
            let file_index = self
                .active_region
                .map_or(self.next_file, |region| region.file);
            let Some(file) = source.files.get(file_index) else {
                self.ended = true;
                prepared
                    .source
                    .validate_generation_controlled(cancellation)?;
                return Ok(None);
            };
            self.next_file = file_index + 1;
            let projection = if let Some(table) = &file.table {
                table.projection(&file.schema, &prepared.projection)?
            } else {
                schema::local_projection(&file.schema, &source.schema, &prepared.projection)
            };
            let input = open(Arc::clone(&file.identity))?;
            let record_range = if source.regions == super::source::RegionAccess::Records {
                self.record_range(prepared, &input)?
            } else {
                None
            };
            let target = self
                .binding
                .target(prepared, &prepared.projection, memory)?;
            self.cost = if file.parquet.is_some() || file.orc.is_some() || file.avro.is_some() {
                let cost = super::batch_work::projected_cost(
                    &file.schema,
                    &projection,
                    Some(&target.schema),
                    &prepared.source.collection.files[file_index].partitions,
                )?;
                Some(
                    if let (Some(_), Some(table)) = (&file.table, &source.table) {
                        table::FileMapping::cost(table, file_index, cost)?
                    } else {
                        cost
                    },
                )
            } else {
                None
            };
            let mut decoder = match source.format {
                "parquet" => {
                    let metadata = file
                        .parquet
                        .as_ref()
                        .ok_or_else(|| failed("Parquet metadata owner missing"))?;
                    let region = self
                        .active_region
                        .as_mut()
                        .ok_or_else(|| failed("Parquet region owner missing"))?;
                    // A table's visible prefix is resolved after deletes and
                    // mapping. Its physical reader must retain the full extent.
                    let limit = prepared.max_rows.filter(|_| source.table.is_none());
                    let selection = super::parquet_reader::Rows::for_limit(limit, self.rows);
                    let (reader, rows, _) = selection.open(
                        metadata,
                        *region,
                        &projection,
                        self.batch_rows,
                        memory,
                        |_, _| Ok(input),
                    )?;
                    region.rows = rows;
                    self.row_groups_read = self
                        .row_groups_read
                        .checked_add(1)
                        .ok_or_else(|| failed("read group count overflow"))?;
                    Decoder::Parquet(reader)
                }
                "arrow-ipc" => {
                    let reader = super::ipc::Reader::new(
                        input,
                        Arc::clone(file.ipc_metadata()?),
                        &projection,
                        memory,
                        cancellation,
                        intake != Intake::Export && source.table.is_none(),
                    )?;
                    Decoder::Ipc(reader)
                }
                "avro" => {
                    // A full physical projection needs no generated reader
                    // schema or resolution plan. Alignment still applies the
                    // logical field order and partitions after decoding.
                    let projection =
                        (!projection.iter().copied().eq(0..file.schema.fields().len()))
                            .then_some(projection);
                    let metadata = file.avro_header()?;
                    decoder::avro(
                        input,
                        Some(metadata),
                        record_range,
                        prepared.max_rows,
                        projection,
                        memory,
                        cancellation,
                    )?
                }
                "orc" => {
                    let metadata = file
                        .orc
                        .as_ref()
                        .ok_or_else(|| failed("ORC metadata owner missing"))?;
                    let mut builder = orc_rust::ArrowReaderBuilder::new_with_metadata(
                        input,
                        Arc::clone(metadata),
                    );
                    // A complete projection uses the provider's identity mask.
                    // Otherwise bind names once, including nested root columns.
                    if projection.len() != file.schema.fields().len() {
                        builder = builder.with_projection(super::orc::projection(
                            metadata,
                            &file.schema,
                            &projection,
                        ));
                    }
                    Decoder::orc(builder, memory, cancellation)?
                }
                "csv" | "tsv" | "json" | "jsonl" => {
                    let text = file
                        .text
                        .as_ref()
                        .ok_or_else(|| failed("text provider missing"))?;
                    let rows = match self.active_region {
                        Some(region) => {
                            usize::try_from(region.first_row).map_err(failed)?
                                ..usize::try_from(add(region.first_row, region.rows)?)
                                    .map_err(failed)?
                        }
                        None => 0..text.rows(),
                    };
                    let input = cursor(input).bounded(record_range)?;
                    let reader = text.open_with_reader(
                        &projection,
                        super::batch_work::MAX_ROWS,
                        cancellation,
                        input,
                        rows,
                    )?;
                    Decoder::Text(
                        reader.with_downstream_cost(super::batch_work::alignment_cost(
                            &target.schema,
                            &prepared.source.collection.files[file_index].partitions,
                        )?),
                    )
                }
                _ => return Err(failed("generic source adapter missing")),
            };
            // A prefix is already bounded by the shared remaining-row sizing
            // and completion checks. Never start another stripe after its end.
            if let Some(region) = self.active_region
                && decoder.select_region(region.index)?
            {
                self.row_groups_read = self
                    .row_groups_read
                    .checked_add(1)
                    .ok_or_else(|| failed("read group count overflow"))?;
            }
            self.active = Some(decoder);
        }
    }

    pub(super) fn report(
        &self,
        prepared: &PreparedColumnarSource,
        metrics: &Arc<LocalReadMetrics>,
    ) -> Result<ColumnarReadReport> {
        if !self.ended || self.active.is_some() {
            return Err(failed("source did not reach its declared end"));
        }
        let source = &prepared.source;
        let physical_leaf_columns = if source.chunks.is_some() {
            prepared.projected_chunk_leaves()
        } else {
            source.files.iter().try_fold(0, |maximum, file| {
                let projection = if let Some(mapping) = &file.table {
                    mapping.projection(&file.schema, &prepared.projection)?
                } else {
                    schema::local_projection(&file.schema, &source.schema, &prepared.projection)
                };
                Ok::<_, shardloom_core::ShardLoomError>(
                    maximum.max(
                        projection
                            .iter()
                            .map(|&index| {
                                schema::physical_leaves(file.schema.field(index).data_type())
                            })
                            .sum(),
                    ),
                )
            })?
        };
        Ok(ColumnarReadReport {
            format: source.format,
            table_snapshot: source
                .table
                .as_ref()
                .map(|table| super::TableSnapshotReadReport {
                    format: table.format,
                    protocol_version: table.version,
                    snapshot: table.id.clone(),
                    location: table.root.to_string_lossy().into_owned(),
                }),
            projected_columns: prepared.projection.len(),
            available_columns: source.schema.fields().len(),
            physical_leaf_columns,
            row_groups_total: prepared
                .indexed_file_batches
                .map_or(source.row_groups_total, |directory| directory.total),
            row_groups_read: self.row_groups_read,
            rows_decoded: self.decoded_rows,
            native_coverage_field_rows: 0,
            native_coverage_regions: 0,
            native_coverage_retained_bytes: 0,
            requested_prefix_rows: prepared.max_rows,
            files: source.files.len(),
            fingerprint_read_bytes: prepared.source.fingerprint_read_bytes,
            content_fingerprints: prepared.source.content_fingerprints.clone(),
            // This report describes the admitted source. Worker merges add
            // payload work but preserve the single shared admission cost.
            metadata_read_bytes: add(
                prepared.source.metadata_read_bytes,
                prepared
                    .indexed_file_batches
                    .map_or(0, |directory| directory.bytes),
            )?,
            schema_discovery_read_bytes: source.schema_discovery_read_bytes,
            data_read_bytes: metrics.bytes.load(Ordering::Relaxed),
            data_read_requests: metrics.requests.load(Ordering::Relaxed),
            parquet_selected_chunks: source.chunks.is_some(),
            key_filter_rows_decoded: 0,
            key_filter_rows_selected: 0,
            payload_rows_decoded: 0,
            row_groups_pruned: self.row_groups_pruned,
            payload_columns_skipped_row_groups: 0,
            selected_chunk_bytes_read: 0,
            adaptive_decode: self.sizing.report(),
        })
    }
}

fn cursor(input: OwnedLocalRead) -> ColumnarCursor {
    ColumnarCursor { input, position: 0 }
}

impl ColumnarCursor {
    fn bounded(mut self, range: Option<std::ops::Range<u64>>) -> Result<std::io::Take<Self>> {
        let range = range.unwrap_or(self.position..self.input.len());
        if range.start < self.position || range.end > self.input.len() || range.end < range.start {
            return Err(failed("invalid held record stream range"));
        }
        self.position = range.start;
        Ok(self.take(range.end - range.start))
    }
}

impl Seek for ColumnarCursor {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        let next = match position {
            SeekFrom::Start(value) => i128::from(value),
            SeekFrom::Current(value) => i128::from(self.position) + i128::from(value),
            SeekFrom::End(value) => i128::from(self.input.len()) + i128::from(value),
        };
        let next = u64::try_from(next).map_err(std::io::Error::other)?;
        if next > self.input.len() {
            return Err(std::io::Error::other("source seek exceeds its held extent"));
        }
        self.position = next;
        Ok(next)
    }
}

impl orc_rust::reader::ChunkReader for OwnedLocalRead {
    type T = ColumnarCursor;
    fn len(&self) -> u64 {
        self.len()
    }
    fn get_read(&self, position: u64) -> std::io::Result<Self::T> {
        if position > self.len() {
            return Err(std::io::Error::other(
                "source offset exceeds its held extent",
            ));
        }
        Ok(ColumnarCursor {
            input: self.clone(),
            position,
        })
    }
    fn get_bytes(&self, position: u64, length: u64) -> std::io::Result<bytes::Bytes> {
        self.bytes(
            position,
            usize::try_from(length).map_err(std::io::Error::other)?,
        )
        .map_err(std::io::Error::other)
    }
}

fn add(left: u64, right: u64) -> Result<u64> {
    left.checked_add(right)
        .ok_or_else(|| failed("source work counter overflow"))
}
