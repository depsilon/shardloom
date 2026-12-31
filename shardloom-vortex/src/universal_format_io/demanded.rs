//! Local columnar adapters consume the common bound source-demand contract.
//! Parquet supplies metadata and decoding only; native operators own evaluation.

use crate::{
    local_primitives::native_relational_probe_filter::SourceFilterSatisfaction,
    resident_memory_source::ResidentMemorySource,
    resident_session::{
        LocalReadMetrics, NativeExecutionContext, OwnedLocalRead, ResidentVortexSession,
    },
};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::{
    arrow::{ProjectionMask, arrow_reader::ArrowReaderMetadata},
    errors::{ParquetError, Result as ParquetResult},
    file::reader::{ChunkReader, Length},
};
use shardloom_core::{PredicateExpr, Result, ShardLoomError};
use shardloom_exec::{compute_pool::CancellationToken, live_memory::MemoryLease};
use shardloom_plan::{ProjectionRequest, SourceDemand};
use std::{
    collections::BTreeSet,
    io::Read,
    sync::{Arc, atomic::Ordering},
};

mod batch_work;
#[cfg(test)]
mod chrysalis_attribution_tests;
mod chunks;
mod complete;
#[cfg(test)]
mod complete_tests;
#[cfg(test)]
mod contract_tests;
mod coverage;
#[cfg(test)]
mod coverage_tests;
mod decisions;
mod early_filter;
mod generic;
pub(crate) use generic::decoder::ExactPayload;
mod independent;
mod integer_metadata;
pub(crate) mod integer_pages;
mod ipc;
mod metadata_count;
pub(crate) use integer_metadata::{IntegerColumn, IntegerFacts};
mod parquet_decoder;
mod parquet_reader;
use parquet_decoder::Decoder;
mod orc;
mod ranked;
mod selection;
pub(crate) use ranked::Ranking;
use selection::BatchRowSelection;
mod source;
mod statistics;
#[cfg(test)]
mod table_fixture;
#[cfg(test)]
mod table_tests;
pub use source::LocalColumnarSource;
pub(super) use source::metadata_admission::load as parquet_metadata;

/// Bind the same local inventory as a query, without demand, decoder, batch
/// index, encoded-layout hints or content fingerprinting.
pub(super) fn inspect_schema(
    path: &std::path::Path,
    format: &str,
    session: &ResidentVortexSession,
    cancellation: &CancellationToken,
) -> Result<shardloom_exec::live_memory::Budgeted<arrow_schema::SchemaRef>> {
    let inventory = generic::admit(
        path,
        format,
        false,
        session.memory(),
        cancellation,
        generic::Admission::Inspection,
    )?;
    // This inventory has no decoder state. Only a separately admitted schema
    // may escape inspection. Keep every generation pinned through the handoff.
    let schema = super::metadata::retain(
        &inventory.schema,
        generic::schema::metadata_bytes(&inventory.schema)?,
        session,
        cancellation,
    )?;
    inventory.validate_generation_controlled(cancellation)?;
    Ok(schema)
}

impl LocalColumnarSource {
    pub(crate) fn prepare(
        self: &Arc<Self>,
        demand: &SourceDemand,
        session: &ResidentVortexSession,
        cancellation: &CancellationToken,
    ) -> Result<Arc<PreparedColumnarSource>> {
        cancellation.check()?;
        if demand.max_rows.is_some() && demand.predicates.iter().any(Option::is_some) {
            return Err(failed("source prefix requires an unfiltered input demand"));
        }
        if !session.shared_memory_pool().owns(&self.metadata_credit) {
            return Err(failed(
                "local source metadata belongs to a different memory owner",
            ));
        }
        self.validate_generation_controlled(cancellation)?;
        let schema = self.schema();
        let fields = schema.fields();
        let groups = self.row_groups_total;
        let count = fields
            .len()
            .checked_add(groups)
            .ok_or_else(|| failed("demand metadata overflow"))?;
        let credit = session.reserve_input_scratch(
            (count as u64)
                .checked_mul(4096)
                .ok_or_else(|| failed("demand metadata overflow"))?,
        )?;
        let all = matches!(demand.projection, ProjectionRequest::All);
        let mut wanted = BTreeSet::new();
        if let ProjectionRequest::Columns(columns) = &demand.projection {
            wanted.extend(columns.iter().map(shardloom_core::ColumnRef::as_str));
        }
        for predicate in demand.predicates.iter().flatten() {
            predicate_columns(predicate, &mut wanted);
        }

        // Bind output and hidden keys in a single source-order traversal.
        // Wildcards still validate every predicate. Repeated references and
        // repeated physical names cannot hide an unknown request.
        let mut matched = BTreeSet::new();
        let mut projection = Vec::new();
        projection
            .try_reserve_exact(if all {
                fields.len()
            } else {
                wanted.len().min(fields.len())
            })
            .map_err(failed)?;
        for (index, field) in fields.iter().enumerate() {
            if index.is_multiple_of(1024) {
                cancellation.check()?;
            }
            let name = field.name().as_str();
            if wanted.contains(name) {
                matched.insert(name);
            } else if !all {
                continue;
            }
            projection.push(index);
        }
        if matched.len() != wanted.len() {
            return Err(failed("demand references an unknown source column"));
        }
        if projection.is_empty() {
            return Err(failed("native input requires a row-bearing source column"));
        }
        let row_groups = self.prepare_row_groups(
            demand.max_rows,
            &demand.predicates,
            &projection,
            cancellation,
        )?;
        let region_selection = decisions::RegionSelection::demand(self, demand, row_groups.len())?;
        cancellation.check()?;
        Ok(Arc::new(PreparedColumnarSource {
            source: Arc::clone(self),
            projection,
            row_groups,
            indexed_file_batches: None,
            max_rows: demand.max_rows,
            metadata: credit,
            region_selection,
            prefer_dictionary_on_miss: false,
        }))
    }

    /// Ordered physical regions are independent of per-file logical alignment.
    /// Every consumer must exclude a region before the shared source can omit it.
    fn prepare_row_groups(
        &self,
        max_rows: Option<u64>,
        predicates: &[Option<PredicateExpr>],
        projection: &[usize],
        cancellation: &CancellationToken,
    ) -> Result<Vec<SourceGroup>> {
        if self.regions == source::RegionAccess::Stripes {
            return orc::prepare_groups(self, max_rows, predicates, cancellation);
        }
        let mut row_groups = Vec::new();
        let table = self.table.as_ref().map(|_| self);
        let filtered = !predicates.is_empty() && predicates.iter().all(Option::is_some);
        let mut source_rows = 0_u64;
        let schema = self.schema();
        'files: for (file_index, metadata) in self.parquet_metadata().enumerate() {
            cancellation.check()?;
            let mapping = match table {
                _ if !filtered => None,
                Some(source) => source
                    .table_mapping(file_index, projection)
                    .map(statistics::Mapping::Table),
                None => Some(statistics::Mapping::File(
                    &self.collection.files[file_index].partitions,
                )),
            };
            for index in 0..metadata.metadata().num_row_groups() {
                cancellation.check()?;
                if table.is_none() && max_rows.is_some_and(|limit| source_rows >= limit) {
                    break 'files;
                }
                let first_row = source_rows;
                let rows = u64::try_from(metadata.metadata().row_group(index).num_rows())
                    .map_err(failed)?;
                source_rows = source_rows
                    .checked_add(rows)
                    .ok_or_else(|| failed("source row count overflow"))?;
                if let Some(mapping) = mapping
                    && predicates.iter().flatten().all(|predicate| {
                        statistics::excluded(metadata, index, predicate, &schema, mapping)
                    })
                {
                    continue;
                }
                row_groups.try_reserve(1).map_err(failed)?;
                row_groups.push(SourceGroup {
                    file: file_index,
                    index,
                    first_row,
                    rows,
                });
            }
        }
        cancellation.check()?;
        Ok(row_groups)
    }
}

pub(super) fn predicate_columns<'a>(predicate: &'a PredicateExpr, names: &mut BTreeSet<&'a str>) {
    if let Some(column) = predicate.column() {
        names.insert(column.as_str());
    }
    if let PredicateExpr::And(children) = predicate {
        for child in children {
            predicate_columns(child, names);
        }
    }
}

pub(crate) struct PreparedColumnarSource {
    pub(crate) source: Arc<LocalColumnarSource>,
    projection: Vec<usize>,
    row_groups: Vec<SourceGroup>,
    // Coordinates belong to the admitted read. Keep the original
    // physical total even if selection retains no groups.
    indexed_file_batches: Option<independent::BatchDirectory>,
    max_rows: Option<u64>,
    metadata: MemoryLease,
    region_selection: Option<decisions::RegionSelection>,
    prefer_dictionary_on_miss: bool,
}

/// Positions include excluded groups and preceding files in the held inventory.
/// They identify rows only within this source generation, not durable row IDs.
#[derive(Clone, Copy)]
struct SourceGroup {
    file: usize,
    // Physical batch/stripe ordinal for indexed formats. A record stream
    // instead addresses a group by the byte offset of its first record.
    index: usize,
    first_row: u64,
    rows: u64,
}

impl PreparedColumnarSource {
    pub(crate) fn empty_schema(
        &self,
        session: &ResidentVortexSession,
        cancellation: &CancellationToken,
    ) -> Result<ResidentMemorySource> {
        let schema = Arc::new(
            self.source
                .schema()
                .project(&self.projection)
                .map_err(failed)?,
        );
        session.with_native_execution_context(cancellation, |context| {
            ResidentMemorySource::from_local_arrow_with_ownership(
                session,
                RecordBatch::new_empty(schema),
                context,
                crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ValidatedCopy,
            )
        })
    }

    pub(crate) fn open(
        self: &Arc<Self>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReader> {
        self.open_row_group_range(0..self.row_groups.len(), None, false, true, context)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_with_filters(
        self: &Arc<Self>,
        mandatory_predicate: Option<(PredicateExpr, bool)>,
        runtime_predicate: Option<PredicateExpr>,
        empty_short_circuit: bool,
        probe_filters: Arc<
            [crate::local_primitives::native_relational_probe_filter::ProbeRuntimeFilter],
        >,
        residual_present: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReader> {
        self.open_row_group_range_with_filters(
            0..self.row_groups.len(),
            mandatory_predicate,
            runtime_predicate,
            empty_short_circuit,
            probe_filters,
            residual_present,
            true,
            context,
        )
    }

    pub(crate) fn open_row_group_range(
        self: &Arc<Self>,
        group_range: std::ops::Range<usize>,
        runtime_predicate: Option<PredicateExpr>,
        empty_short_circuit: bool,
        record_region_selection: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReader> {
        self.open_row_group_range_with_filters(
            group_range,
            None,
            runtime_predicate,
            empty_short_circuit,
            Arc::from([]),
            false,
            record_region_selection,
            context,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_row_group_range_with_filters(
        self: &Arc<Self>,
        group_range: std::ops::Range<usize>,
        mandatory_predicate: Option<(PredicateExpr, bool)>,
        runtime_predicate: Option<PredicateExpr>,
        empty_short_circuit: bool,
        probe_filters: Arc<
            [crate::local_primitives::native_relational_probe_filter::ProbeRuntimeFilter],
        >,
        residual_present: bool,
        record_region_selection: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReader> {
        context.check_cancelled()?;
        let start = group_range.start.min(self.row_groups.len());
        let end = group_range.end.clamp(start, self.row_groups.len());
        let metrics = Arc::new(LocalReadMetrics::default());
        Ok(ColumnarReader {
            prepared: Arc::clone(self),
            ranked_positions: None,
            input: None,
            metrics,
            next_group: start,
            end_group: end,
            active: None,
            rows: 0,
            ended: false,
            import_reader: (!self.source.has_column_chunks()).then(|| {
                // ORC already owns its stripe coordinates from admission.
                // Indexed streams acquire those coordinates at range planning.
                if self.has_bound_regions() || self.indexed_file_batches.is_some() {
                    generic::Reader::for_groups(start..end)
                } else {
                    generic::Reader::new()
                }
            }),
            binding: generic::schema::Binding::default(),
            sizing: batch_work::Sizing::default(),
            key_sizing: batch_work::Sizing::default(),
            pending_selection: if record_region_selection {
                self.region_selection
            } else {
                None
            },
            coverage: None,
            served_rows: 0,
            decoded_groups: 0,
            coverage_field_rows: 0,
            coverage_regions: 0,
            coverage_retained_bytes: 0,
            mandatory_predicate,
            runtime_predicate,
            empty_short_circuit,
            key_filter_rows_decoded: 0,
            key_filter_rows_selected: 0,
            payload_rows_decoded: 0,
            row_groups_pruned: 0,
            payload_columns_skipped_row_groups: 0,
            selected_chunk_bytes_read: 0,
            probe_filters,
            residual_present,
            early_filter_disabled: false,
            early_filter_groups_evaluated: 0,
            next_position: 0,
        })
    }

    /// A staged read needs an independent payload column and unrestricted
    /// input order. The provider still has to prove each key, payload type,
    /// selection and physical mapping before it can skip any values.
    pub(crate) fn can_stage_payload(&self) -> bool {
        self.source.has_column_chunks()
            && self.max_rows.is_none()
            // A runtime key need not appear in the projected payload.
            && self.source.schema.fields().len() > 1
            && !self.row_groups.is_empty()
    }

    /// The physical row groups or stripes were bound at source admission.
    /// Other readers acquire their directory separately for an admitted take.
    pub(crate) fn has_bound_regions(&self) -> bool {
        self.source.regions.held() && self.source.table.is_none()
    }

    #[must_use]
    pub(crate) fn row_group_count(&self) -> usize {
        self.row_groups.len()
    }

    /// In read order. Absolute offsets can have gaps after pruning.
    pub(crate) fn selected_group_rows(&self) -> impl ExactSizeIterator<Item = u64> + Clone {
        self.row_groups.iter().map(|group| group.rows)
    }

    #[must_use]
    pub(crate) fn total_selected_rows(&self) -> u64 {
        let sum: u64 = self.selected_group_rows().sum();
        self.max_rows.map_or(sum, |limit| sum.min(limit))
    }

    #[must_use]
    pub(crate) const fn max_rows(&self) -> Option<u64> {
        self.max_rows
    }

    #[must_use]
    pub(crate) fn max_selected_row_group_workspace_estimate(&self) -> u64 {
        if !self.source.has_column_chunks() {
            return 0;
        }
        let mut max_bytes = 64 * 1024_u64;
        for groups in self.row_groups.chunk_by(|a, b| a.file == b.file) {
            let file = self.source.parquet_file(groups[0].file);
            let projection = self.source.projection_for(&file, &self.projection);
            let mask =
                ProjectionMask::roots(file.metadata.parquet_schema(), projection.iter().copied());
            for group in groups {
                if let Ok(workspace) = batch_work::parquet_workspace(
                    file.metadata.metadata().row_group(group.index),
                    &mask,
                ) {
                    max_bytes = max_bytes.max(workspace);
                }
            }
        }
        max_bytes
    }

    pub(crate) fn complete_region_selection(
        &self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let Some(selection) = self.region_selection {
            selection.complete(context)?;
        }
        Ok(())
    }
}

pub use crate::local_primitives::prepared_relational::TableSnapshotReadReport;

/// Execution reads plus the retained source's initial metadata-admission work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnarReadReport {
    pub format: &'static str,
    pub table_snapshot: Option<TableSnapshotReadReport>,
    /// True only for the certified selected-chunk/statistics Parquet owner.
    pub parquet_selected_chunks: bool,
    pub projected_columns: usize,
    pub available_columns: usize,
    pub physical_leaf_columns: usize,
    pub row_groups_total: usize,
    pub row_groups_read: usize,
    pub rows_decoded: u64,
    /// Exact row/field pairs delivered from prior completed native realizations.
    pub native_coverage_field_rows: u64,
    /// Selected regions with at least one previously realized demanded field.
    pub native_coverage_regions: u64,
    /// Maximum observed session coverage capacity plus map metadata while this
    /// reader ran. Includes pending regions; not a final snapshot or process RSS.
    pub native_coverage_retained_bytes: u64,
    /// Requested source-order prefix, independently of physical chunk bytes.
    pub requested_prefix_rows: Option<u64>,
    pub files: usize,
    /// Additional physical reads for content identity. Bytes already read for
    /// text discovery count only in `schema_discovery_read_bytes`.
    pub fingerprint_read_bytes: u64,
    pub content_fingerprints: Vec<String>,
    /// Initial source-admission reads plus any IPC headers read to prove
    /// metadata-only cardinality. Reusing a descriptor repeats its original
    /// admission measurement. Only the batch headers are read again.
    pub metadata_read_bytes: u64,
    /// Explicit complete text schema-discovery work; never metadata-only I/O.
    pub schema_discovery_read_bytes: u64,
    /// Positional execution reads, excluding separately reported admission and
    /// metadata-only count reads.
    pub data_read_bytes: u64,
    pub data_read_requests: u64,
    pub key_filter_rows_decoded: u64,
    pub key_filter_rows_selected: u64,
    pub payload_rows_decoded: u64,
    pub row_groups_pruned: u64,
    pub payload_columns_skipped_row_groups: u64,
    pub selected_chunk_bytes_read: u64,
    /// Completed provider row targets, independent of decoded row counts and
    /// retained page/stripe workspaces. No completion is recorded for EOF.
    pub adaptive_decode: shardloom_exec::adaptive_work::AdaptiveWorkReport,
}

/// Ownership, original coordinates and validated filters travel together
/// through both the local reader and an ordered row-group handoff.
pub(crate) struct OwnedSourceBatch {
    pub(crate) source: ResidentMemorySource,
    pub(crate) selection: BatchRowSelection,
    pub(crate) filter_status: SourceFilterSatisfaction,
}

impl OwnedSourceBatch {
    fn contiguous(source: ResidentMemorySource, first: u64) -> Self {
        let selection = BatchRowSelection::contiguous(first, source.row_count());
        Self {
            source,
            selection,
            filter_status: SourceFilterSatisfaction::default(),
        }
    }
}

#[allow(clippy::struct_excessive_bools)]
pub(crate) struct ColumnarReader {
    ranked_positions: Option<Arc<crate::local_primitives::native_capacity::ReservedVec<u64>>>,
    prepared: Arc<PreparedColumnarSource>,
    input: Option<(usize, OwnedLocalRead)>,
    metrics: Arc<LocalReadMetrics>,
    next_group: usize,
    end_group: usize,
    active: Option<Decoder>,
    rows: u64,
    ended: bool,
    import_reader: Option<generic::Reader>,
    binding: generic::schema::Binding,
    sizing: batch_work::Sizing,
    // Key widths must not inherit the high-water mark of a wide payload.
    key_sizing: batch_work::Sizing,
    pending_selection: Option<decisions::RegionSelection>,
    coverage: Option<coverage::ReaderCoverage>,
    served_rows: u64,
    decoded_groups: usize,
    coverage_field_rows: u64,
    coverage_regions: u64,
    coverage_retained_bytes: u64,
    mandatory_predicate: Option<(PredicateExpr, bool)>,
    runtime_predicate: Option<PredicateExpr>,
    empty_short_circuit: bool,
    key_filter_rows_decoded: u64,
    key_filter_rows_selected: u64,
    payload_rows_decoded: u64,
    row_groups_pruned: u64,
    payload_columns_skipped_row_groups: u64,
    selected_chunk_bytes_read: u64,
    probe_filters:
        Arc<[crate::local_primitives::native_relational_probe_filter::ProbeRuntimeFilter]>,
    residual_present: bool,
    early_filter_disabled: bool,
    early_filter_groups_evaluated: usize,
    next_position: u64,
}

struct WrappedAlignment {
    target: generic::schema::Projected,
    file_index: usize,
}

impl ColumnarReader {
    /// Consume private reader output before it can escape or be replaced by a
    /// caller. The shared intake still proves each buffer's allocation and may
    /// copy unsuitable regions; decoder provenance is not blanket adoption.
    pub(crate) fn next_native(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ResidentMemorySource>> {
        self.next_native_batch(session, context)
            .map(|next| next.map(|batch| batch.source))
    }

    pub(crate) fn selected_only(&self) -> bool {
        self.ranked_positions.is_some() && self.coverage.is_none()
    }

    pub(crate) fn next_native_located(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ResidentMemorySource, u64)>> {
        self.next_native_batch(session, context)?
            .map(|batch| {
                let first = if let Some(winners) = &self.ranked_positions
                    && self.coverage.is_none()
                {
                    batch.selection.match_winners(&winners.values)?
                } else {
                    batch.selection.contiguous_first()?
                };
                Ok((batch.source, first))
            })
            .transpose()
    }

    pub(crate) fn next_native_batch(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<OwnedSourceBatch>> {
        let next = if self.empty_short_circuit {
            self.prepared
                .source
                .validate_generation_controlled(context.cancellation())?;
            if let Some(reader) = &mut self.import_reader {
                reader.mark_ended();
            }
            None
        } else if self.import_reader.is_some() {
            if let Some(generic::Decoded {
                batch: owned,
                first,
                ownership,
            }) = self.next_import(context)?
            {
                let (batch, owner) = owned.into_parts();
                let source = ResidentMemorySource::from_local_arrow_with_ownership(
                    session, batch, context, ownership,
                )?;
                drop(owner);
                Some(OwnedSourceBatch::contiguous(source, first))
            } else {
                None
            }
        } else {
            self.next_parquet_native(session, context)?
        };
        if let Some(batch) = &next {
            batch
                .selection
                .advance(batch.source.row_count(), &mut self.next_position)?;
        } else {
            // A cancelled, failed or abandoned read cannot publish its exclusions.
            // Workers leave the shared selection with the range coordinator.
            if let Some(selection) = self.pending_selection {
                selection.complete(context)?;
                self.pending_selection = None;
            }
            self.ended = true;
        }
        Ok(next)
    }

    fn next_import(
        &mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<generic::Decoded>> {
        self.import_reader
            .as_mut()
            .ok_or_else(|| failed("source has no import reader"))?
            .next_query(&self.prepared, &self.metrics, context)
    }

    pub(crate) fn report(&self) -> Result<ColumnarReadReport> {
        if let Some(reader) = &self.import_reader {
            return reader.report(&self.prepared, &self.metrics);
        }
        if !self.ended || self.active.is_some() || self.input.is_some() || self.coverage.is_some() {
            return Err(failed("source did not reach its declared end"));
        }
        let file_count = self.prepared.source.files.len();
        let mut physical_leaf_columns = 0usize;
        for file_index in 0..file_count {
            let file = self.prepared.source.parquet_file(file_index);
            let physical_projection = self
                .prepared
                .source
                .projection_for(&file, &self.prepared.projection);
            let mask = ProjectionMask::roots(
                file.metadata.parquet_schema(),
                physical_projection.iter().copied(),
            );
            let leaves = (0..file.metadata.parquet_schema().num_columns())
                .filter(|&i| mask.leaf_included(i))
                .count();
            physical_leaf_columns = physical_leaf_columns.max(leaves);
        }
        Ok(ColumnarReadReport {
            format: "parquet",
            table_snapshot: None,
            parquet_selected_chunks: true,
            projected_columns: self.prepared.projection.len(),
            available_columns: self.prepared.source.schema.fields().len(),
            physical_leaf_columns,
            row_groups_total: self.prepared.source.row_groups_total,
            row_groups_read: self.decoded_groups,
            rows_decoded: self.rows,
            native_coverage_field_rows: self.coverage_field_rows,
            native_coverage_regions: self.coverage_regions,
            native_coverage_retained_bytes: self.coverage_retained_bytes,
            requested_prefix_rows: self.prepared.max_rows,
            files: file_count,
            fingerprint_read_bytes: self.prepared.source.fingerprint_read_bytes,
            content_fingerprints: self.prepared.source.content_fingerprints.clone(),
            metadata_read_bytes: self.prepared.source.metadata_read_bytes,
            schema_discovery_read_bytes: self.prepared.source.schema_discovery_read_bytes,
            data_read_bytes: self.metrics.bytes.load(Ordering::Relaxed),
            data_read_requests: self.metrics.requests.load(Ordering::Relaxed),
            key_filter_rows_decoded: self.key_filter_rows_decoded,
            key_filter_rows_selected: self.key_filter_rows_selected,
            payload_rows_decoded: self.payload_rows_decoded,
            row_groups_pruned: self.row_groups_pruned,
            payload_columns_skipped_row_groups: self.payload_columns_skipped_row_groups,
            selected_chunk_bytes_read: self.selected_chunk_bytes_read,
            adaptive_decode: {
                let mut report = self.sizing.report();
                report.merge(&self.key_sizing.report());
                report
            },
        })
    }
}

impl ColumnarReadReport {
    pub(crate) fn merge_range(&mut self, other: &Self) -> Result<()> {
        self.row_groups_read = self
            .row_groups_read
            .checked_add(other.row_groups_read)
            .ok_or_else(|| failed("merged row group count overflow"))?;
        self.rows_decoded = self
            .rows_decoded
            .checked_add(other.rows_decoded)
            .ok_or_else(|| failed("merged decoded rows overflow"))?;
        self.native_coverage_field_rows = self
            .native_coverage_field_rows
            .checked_add(other.native_coverage_field_rows)
            .ok_or_else(|| failed("merged coverage field rows overflow"))?;
        self.native_coverage_regions = self
            .native_coverage_regions
            .checked_add(other.native_coverage_regions)
            .ok_or_else(|| failed("merged coverage regions overflow"))?;
        self.native_coverage_retained_bytes = self
            .native_coverage_retained_bytes
            .max(other.native_coverage_retained_bytes);
        self.data_read_bytes = self
            .data_read_bytes
            .checked_add(other.data_read_bytes)
            .ok_or_else(|| failed("merged read bytes overflow"))?;
        self.data_read_requests = self
            .data_read_requests
            .checked_add(other.data_read_requests)
            .ok_or_else(|| failed("merged read requests overflow"))?;
        self.key_filter_rows_decoded = self
            .key_filter_rows_decoded
            .checked_add(other.key_filter_rows_decoded)
            .ok_or_else(|| failed("merged key filter rows decoded overflow"))?;
        self.key_filter_rows_selected = self
            .key_filter_rows_selected
            .checked_add(other.key_filter_rows_selected)
            .ok_or_else(|| failed("merged key filter rows selected overflow"))?;
        self.payload_rows_decoded = self
            .payload_rows_decoded
            .checked_add(other.payload_rows_decoded)
            .ok_or_else(|| failed("merged payload rows decoded overflow"))?;
        self.row_groups_pruned = self
            .row_groups_pruned
            .checked_add(other.row_groups_pruned)
            .ok_or_else(|| failed("merged row groups pruned overflow"))?;
        self.payload_columns_skipped_row_groups = self
            .payload_columns_skipped_row_groups
            .checked_add(other.payload_columns_skipped_row_groups)
            .ok_or_else(|| failed("merged payload skipped row groups overflow"))?;
        self.selected_chunk_bytes_read = self
            .selected_chunk_bytes_read
            .checked_add(other.selected_chunk_bytes_read)
            .ok_or_else(|| failed("merged selected chunk bytes overflow"))?;
        self.adaptive_decode.merge(&other.adaptive_decode);
        Ok(())
    }
}

impl Length for OwnedLocalRead {
    fn len(&self) -> u64 {
        self.len()
    }
}
impl ChunkReader for OwnedLocalRead {
    type T = ColumnarCursor;
    fn get_read(&self, start: u64) -> ParquetResult<Self::T> {
        if start > self.len() {
            return Err(ParquetError::General(
                "source cursor exceeds its held length".into(),
            ));
        }
        Ok(ColumnarCursor {
            input: self.clone(),
            position: start,
        })
    }
    fn get_bytes(&self, start: u64, length: usize) -> ParquetResult<Bytes> {
        self.bytes(start, length)
            .map_err(|error| ParquetError::External(Box::new(error)))
    }
}

pub(crate) struct ColumnarCursor {
    input: OwnedLocalRead,
    position: u64,
}
impl Read for ColumnarCursor {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let count = self
            .input
            .read_at(buffer, self.position)
            .map_err(std::io::Error::other)?;
        self.position = self
            .position
            .checked_add(count as u64)
            .ok_or_else(|| std::io::Error::other("source offset overflow"))?;
        Ok(count)
    }
}

fn failed(error: impl std::fmt::Display) -> ShardLoomError {
    ShardLoomError::InvalidOperation(format!(
        "native columnar source demand: {error}; no fallback execution was attempted"
    ))
}
