//! Local columnar adapters consume the common bound source-demand contract.
//! Parquet supplies metadata and decoding only; native operators own evaluation.

use crate::{
    resident_memory_source::ResidentMemorySource,
    resident_session::{
        LocalReadMetrics, NativeExecutionContext, OwnedLocalRead, ResidentVortexSession,
    },
};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use bytes::Bytes;
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{
            ArrowReaderMetadata, ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder,
        },
    },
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
#[cfg(all(feature = "vortex-local-primitives", unix))]
mod early_filter;
mod generic;
mod ipc;
mod metadata_count;
mod orc;
mod ranked;
mod source;
mod statistics;
#[cfg(test)]
mod table_tests;
pub use source::LocalColumnarSource;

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
        let mut wanted = BTreeSet::new();
        match &demand.projection {
            ProjectionRequest::All => {
                wanted.extend(fields.iter().map(|field| field.name().as_str()));
            }
            ProjectionRequest::Columns(columns) => {
                wanted.extend(columns.iter().map(shardloom_core::ColumnRef::as_str));
            }
        }
        for predicate in demand.predicates.iter().flatten() {
            predicate_columns(predicate, &mut wanted);
        }
        if wanted
            .iter()
            .any(|name| !fields.iter().any(|field| field.name() == name))
        {
            return Err(failed("demand references an unknown source column"));
        }
        let projection: Vec<_> = fields
            .iter()
            .enumerate()
            .filter_map(|(i, field)| wanted.contains(field.name().as_str()).then_some(i))
            .collect();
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
            max_rows: demand.max_rows,
            metadata: credit,
            region_selection,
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
        if let Some(source) = &self.other
            && source.format == "orc"
        {
            return orc::prepare_groups(self, max_rows, predicates, cancellation);
        }
        let mut row_groups = Vec::new();
        let table = self.other.as_ref().filter(|source| source.table.is_some());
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
    max_rows: Option<u64>,
    metadata: MemoryLease,
    region_selection: Option<decisions::RegionSelection>,
}

/// Positions include excluded groups and preceding files in the held inventory.
/// They identify rows only within this source generation, not durable row IDs.
#[derive(Clone, Copy)]
struct SourceGroup {
    file: usize,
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
        self.open_with_runtime_filters(None, false, context)
    }

    pub(crate) fn open_with_runtime_filters(
        self: &Arc<Self>,
        runtime_predicate: Option<PredicateExpr>,
        empty_short_circuit: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReader> {
        self.open_row_group_range(
            0..self.row_groups.len(),
            runtime_predicate,
            empty_short_circuit,
            true,
            context,
        )
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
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
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        {
            self.open_row_group_range_with_probe_filters(
                group_range,
                runtime_predicate,
                empty_short_circuit,
                Arc::from([]),
                false,
                record_region_selection,
                context,
            )
        }
        #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
        {
            context.check_cancelled()?;
            let start = group_range.start.min(self.row_groups.len());
            let end = group_range.end.clamp(start, self.row_groups.len());
            let metrics = Arc::new(LocalReadMetrics::default());
            Ok(ColumnarReader {
                prepared: Arc::clone(self),
                input: None,
                metrics,
                next_group: start,
                end_group: end,
                active: None,
                rows: 0,
                ended: false,
                other: (!self.is_parquet()).then(generic::Reader::new),
                sizing: batch_work::Sizing::default(),
                decisions_recorded: !record_region_selection,
                coverage: None,
                served_rows: 0,
                decoded_groups: 0,
                coverage_field_rows: 0,
                coverage_regions: 0,
                coverage_retained_bytes: 0,
                runtime_predicate,
                empty_short_circuit,
                key_filter_rows_decoded: 0,
                key_filter_rows_selected: 0,
                payload_rows_decoded: 0,
                row_groups_pruned: 0,
                payload_columns_skipped_row_groups: 0,
                selected_chunk_bytes_read: 0,
                last_batch_selection: BatchRowSelection::Contiguous {
                    first_row: 0,
                    rows: 0,
                },
                last_batch_filter_satisfaction: BatchFilterSatisfaction::default(),
            })
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn open_row_group_range_with_probe_filters(
        self: &Arc<Self>,
        group_range: std::ops::Range<usize>,
        runtime_predicate: Option<PredicateExpr>,
        empty_short_circuit: bool,
        probe_filters: Arc<
            [crate::local_primitives::native_relational_probe_filter::ProbeRuntimeFilter],
        >,
        residual_present: bool,
        record_region_selection: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReader> {
        self.open_row_group_range_with_filters(
            group_range,
            None,
            runtime_predicate,
            empty_short_circuit,
            probe_filters,
            residual_present,
            record_region_selection,
            context,
        )
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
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
            input: None,
            metrics,
            next_group: start,
            end_group: end,
            active: None,
            rows: 0,
            ended: false,
            other: (!self.is_parquet()).then(generic::Reader::new),
            sizing: batch_work::Sizing::default(),
            decisions_recorded: !record_region_selection,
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
            last_batch_selection: BatchRowSelection::Contiguous {
                first_row: 0,
                rows: 0,
            },
            last_batch_filter_satisfaction: BatchFilterSatisfaction::default(),
        })
    }

    #[must_use]
    pub(crate) fn is_parquet(&self) -> bool {
        self.source.is_parquet()
    }

    #[must_use]
    pub(crate) fn row_group_count(&self) -> usize {
        self.row_groups.len()
    }

    #[must_use]
    pub(crate) fn total_selected_rows(&self) -> u64 {
        let sum: u64 = self.row_groups.iter().map(|group| group.rows).sum();
        self.max_rows.map_or(sum, |limit| sum.min(limit))
    }

    #[must_use]
    pub(crate) const fn max_rows(&self) -> Option<u64> {
        self.max_rows
    }

    #[must_use]
    pub(crate) fn max_selected_row_group_workspace_estimate(&self) -> u64 {
        if !self.is_parquet() {
            return 0;
        }
        let mut max_bytes = 64 * 1024_u64;
        let logical_schema = self.source.schema();
        let wrapped = self.source.other.is_some();
        for group in &self.row_groups {
            let file = self.source.parquet_file(group.file);
            let physical_projection = if wrapped {
                generic::schema::local_projection(
                    file.metadata.schema(),
                    &logical_schema,
                    &self.projection,
                )
            } else {
                self.projection.clone()
            };
            let mask = ProjectionMask::roots(
                file.metadata.parquet_schema(),
                physical_projection.iter().copied(),
            );
            if let Ok(workspace) = batch_work::parquet_workspace(
                file.metadata.metadata().row_group(group.index),
                &mask,
            ) {
                max_bytes = max_bytes.max(workspace);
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
    /// Full-byte identity work during admission, separate from demanded reads.
    pub fingerprint_read_bytes: u64,
    pub content_fingerprints: Vec<String>,
    /// Initial source-admission reads, before execution. Repeated executions of
    /// the same descriptor repeat this fact, not a claim of new metadata I/O.
    pub metadata_read_bytes: u64,
    /// Explicit complete text schema-discovery work; never metadata-only I/O.
    pub schema_discovery_read_bytes: u64,
    /// Positional execution reads, excluding separately reported binding reads.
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

/// Exact physical row coordinates covered by a delivered columnar batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum BatchRowSelection {
    Contiguous {
        first_row: u64,
        rows: u64,
    },
    Sparse {
        ranges: Arc<[std::ops::Range<u64>]>,
        rows: u64,
    },
}

impl BatchRowSelection {
    pub(crate) fn first_row(&self) -> u64 {
        match self {
            Self::Contiguous { first_row, .. } => *first_row,
            Self::Sparse { ranges, .. } => ranges.first().map_or(0, |range| range.start),
        }
    }
}

/// Exact Stage-1 predicate/filter evaluation provenance for a delivered batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BatchFilterSatisfaction {
    pub(crate) mandatory_predicate_satisfied: bool,
    pub(crate) probe_filters_satisfied: bool,
}

#[allow(clippy::struct_excessive_bools)]
pub(crate) struct ColumnarReader {
    prepared: Arc<PreparedColumnarSource>,
    input: Option<(usize, OwnedLocalRead)>,
    metrics: Arc<LocalReadMetrics>,
    next_group: usize,
    end_group: usize,
    active: Option<Decoder>,
    rows: u64,
    ended: bool,
    other: Option<generic::Reader>,
    sizing: batch_work::Sizing,
    decisions_recorded: bool,
    coverage: Option<coverage::ReaderCoverage>,
    served_rows: u64,
    decoded_groups: usize,
    coverage_field_rows: u64,
    coverage_regions: u64,
    coverage_retained_bytes: u64,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    mandatory_predicate: Option<(PredicateExpr, bool)>,
    runtime_predicate: Option<PredicateExpr>,
    empty_short_circuit: bool,
    key_filter_rows_decoded: u64,
    key_filter_rows_selected: u64,
    payload_rows_decoded: u64,
    row_groups_pruned: u64,
    payload_columns_skipped_row_groups: u64,
    selected_chunk_bytes_read: u64,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    probe_filters:
        Arc<[crate::local_primitives::native_relational_probe_filter::ProbeRuntimeFilter]>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    residual_present: bool,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    early_filter_disabled: bool,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    early_filter_groups_evaluated: usize,
    last_batch_selection: BatchRowSelection,
    last_batch_filter_satisfaction: BatchFilterSatisfaction,
}

struct WrappedAlignment {
    target_schema: arrow_schema::SchemaRef,
    partitions: Vec<(String, Option<String>)>,
}

// One owner follows the original group coordinates from key filtering to
// the last decoded payload batch. Never duplicate the backing vector.
type GroupRanges = shardloom_exec::live_memory::Budgeted<Vec<std::ops::Range<usize>>>;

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

struct Decoder {
    reader: ParquetRecordBatchReader,
    _credit: MemoryLease,
    first_row: u64,
    group_rows: u64,
    expected_rows: u64,
    emitted_rows: u64,
    filtered_selection: bool,
    sparse_cursor: Option<SparseRangeCursor>,
    wrapped_alignment: Option<WrappedAlignment>,
    cost: shardloom_exec::adaptive_work::WorkCost,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    staged: Option<early_filter::StagedKeyStream>,
}

impl Decoder {
    fn next(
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
            if self.emitted_rows != self.expected_rows || self.expected_rows > self.group_rows {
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

impl ColumnarReader {
    /// Consume private reader output before it can escape or be replaced by a
    /// caller. The shared intake still proves each buffer's allocation and may
    /// copy unsuitable regions; decoder provenance is not blanket adoption.
    pub(crate) fn next_native(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ResidentMemorySource>> {
        self.next_native_located(session, context)
            .map(|next| next.map(|(source, _)| source))
    }

    pub(crate) fn next_native_located(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ResidentMemorySource, u64)>> {
        self.next_native_with_selection(session, context)
            .map(|next| next.map(|(source, selection, _)| (source, selection.first_row())))
    }

    pub(crate) fn next_native_with_selection(
        &mut self,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<
        Option<(
            ResidentMemorySource,
            BatchRowSelection,
            BatchFilterSatisfaction,
        )>,
    > {
        self.last_batch_filter_satisfaction = BatchFilterSatisfaction::default();
        if self.empty_short_circuit {
            self.prepared
                .source
                .validate_generation_controlled(context.cancellation())?;
            self.ended = true;
            if let Some(other) = &mut self.other {
                other.mark_ended();
            }
            if !self.decisions_recorded {
                if let Some(selection) = self.prepared.region_selection {
                    selection.complete(context)?;
                }
                self.decisions_recorded = true;
            }
            return Ok(None);
        }
        if self.is_parquet_native_path() {
            return self.next_parquet_native(session, context).map(|next| {
                next.map(|(source, _)| {
                    (
                        source,
                        self.last_batch_selection.clone(),
                        self.last_batch_filter_satisfaction,
                    )
                })
            });
        }
        self.next(context)?
            .map(|(batch, first_row)| {
                let rows = batch.num_rows() as u64;
                let (batch, owner) = batch.into_parts();
                let result = ResidentMemorySource::from_local_arrow_with_ownership(
                    session,
                    batch,
                    context,
                    crate::vortex_ingest::arrow_ownership::ArrowOwnershipPolicy::ControlledOwnedReader,
                )
                .map(|source| {
                    let selection = BatchRowSelection::Contiguous { first_row, rows };
                    self.last_batch_selection = selection.clone();
                    (source, selection, BatchFilterSatisfaction::default())
                });
                drop(owner);
                result
            })
            .transpose()
    }

    fn is_parquet_native_path(&self) -> bool {
        self.other.is_none()
    }

    fn next(
        &mut self,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(super::owned_batch::OwnedBatch, u64)>> {
        let next = self.other.as_mut().expect("non-Parquet reader").next(
            &self.prepared,
            &self.metrics,
            context,
        )?;
        if next.is_none() && !self.decisions_recorded {
            if let Some(selection) = self.prepared.region_selection {
                selection.complete(context)?;
            }
            self.decisions_recorded = true;
        }
        Ok(next)
    }

    fn open_decoder(
        &mut self,
        source_group: SourceGroup,
        projection: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.open_decoder_with_selection(source_group, projection, None, context)
    }

    fn open_decoder_with_selection(
        &mut self,
        source_group: SourceGroup,
        projection: &[usize],
        selection: Option<(parquet::arrow::arrow_reader::RowSelection, u64)>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.open_decoder_inner(
            source_group,
            projection,
            selection,
            None,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            None,
            context,
        )
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    #[allow(clippy::too_many_arguments)]
    fn open_decoder_with_staged(
        &mut self,
        source_group: SourceGroup,
        physical_payload_projection: &[usize],
        selection: Option<(parquet::arrow::arrow_reader::RowSelection, u64)>,
        sparse_ranges: Option<GroupRanges>,
        staged: Option<early_filter::StagedKeyStream>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        self.open_decoder_inner(
            source_group,
            physical_payload_projection,
            selection,
            sparse_ranges,
            staged,
            context,
        )
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn open_decoder_inner(
        &mut self,
        source_group: SourceGroup,
        projection: &[usize],
        selection: Option<(parquet::arrow::arrow_reader::RowSelection, u64)>,
        sparse_ranges: Option<GroupRanges>,
        #[cfg(all(feature = "vortex-local-primitives", unix))] staged: Option<
            early_filter::StagedKeyStream,
        >,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let filtered_selection = selection.is_some() || staged.is_some();
        #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
        let filtered_selection = selection.is_some();
        if let Some((_, 0)) = selection {
            // Zero surviving rows: close extent cleanly without opening payload reader.
            return Ok(());
        }
        let file_index = source_group.file;
        let group_index = source_group.index;
        let file = self.prepared.source.parquet_file(file_index);
        let input = &self.input.as_ref().expect("selected file reader").1;
        let decode_meta = if self.coverage.is_some() {
            file.metadata
        } else {
            file.encoded_metadata.unwrap_or(file.metadata)
        };
        let logical_schema = self.prepared.source.schema();
        let is_wrapped = self.prepared.source.other.is_some();
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        let has_staged = staged.is_some();
        #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
        let has_staged = false;
        let (physical_projection, wrapped_alignment) = if !has_staged && is_wrapped {
            let physical = generic::schema::local_projection(
                file.metadata.schema(),
                &logical_schema,
                projection,
            );
            let target_schema = Arc::new(logical_schema.project(projection).map_err(failed)?);
            (
                physical,
                Some(WrappedAlignment {
                    target_schema,
                    partitions: file.partitions.to_vec(),
                }),
            )
        } else {
            (projection.to_vec(), None)
        };
        let mask = ProjectionMask::roots(
            decode_meta.parquet_schema(),
            physical_projection.iter().copied(),
        );
        let group = decode_meta.metadata().row_group(group_index);
        // Admission is based on declared uncompressed selected chunks. It
        // precedes decoder construction but does not intercept allocations
        // inside the upstream decoder and is not an RSS bound.
        let workspace = batch_work::parquet_workspace(group, &mask)?;
        let credit = context.memory().reserve(workspace)?;
        let chunks = chunks::SelectedChunks::read(input, group, &mask, context.memory())?;
        self.selected_chunk_bytes_read = self
            .selected_chunk_bytes_read
            .checked_add(chunks.total_bytes())
            .ok_or_else(|| failed("selected chunk bytes overflow"))?;
        let physical_schema = decode_meta
            .schema()
            .project(&physical_projection)
            .map_err(failed)?;
        let cost = if let Some(alignment) = &wrapped_alignment {
            batch_work::cost(
                &physical_schema,
                &alignment.target_schema,
                &alignment.partitions,
            )?
        } else {
            batch_work::cost(&physical_schema, &physical_schema, &[])?
        };
        let mut builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(chunks, decode_meta.clone())
                .with_projection(mask)
                .with_row_groups(vec![group_index])
                .with_batch_size(batch_work::MAX_ROWS);
        let sparse_cursor =
            sparse_ranges
                .filter(|_| selection.is_some())
                .map(|ranges| SparseRangeCursor {
                    group_first_row: source_group.first_row,
                    ranges,
                    range_idx: 0,
                    range_offset: 0,
                });
        let expected_rows = if let Some((row_selection, selected_rows)) = selection {
            builder = builder.with_row_selection(row_selection);
            selected_rows
        } else {
            if let Some(limit) = self.prepared.max_rows {
                builder = builder.with_limit(
                    usize::try_from(limit.saturating_sub(self.served_rows)).map_err(failed)?,
                );
            }
            self.prepared.max_rows.map_or(source_group.rows, |limit| {
                source_group
                    .rows
                    .min(limit.saturating_sub(self.served_rows))
            })
        };
        let reader = builder.build().map_err(failed)?;
        self.active = Some(Decoder {
            reader,
            _credit: credit,
            first_row: source_group.first_row,
            group_rows: source_group.rows,
            expected_rows,
            emitted_rows: 0,
            filtered_selection,
            sparse_cursor,
            wrapped_alignment,
            cost,
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            staged,
        });
        self.decoded_groups += 1;
        Ok(())
    }

    pub(crate) fn report(&self) -> Result<ColumnarReadReport> {
        if let Some(other) = &self.other {
            return other.report(&self.prepared, &self.metrics);
        }
        if !self.ended || self.active.is_some() || self.input.is_some() || self.coverage.is_some() {
            return Err(failed("source did not reach its declared end"));
        }
        let logical_schema = self.prepared.source.schema();
        let wrapped = self.prepared.source.other.is_some();
        let file_count = self.prepared.source.parquet_file_count();
        let mut physical_leaf_columns = 0usize;
        for file_index in 0..file_count {
            let file = self.prepared.source.parquet_file(file_index);
            let physical_projection = if wrapped {
                generic::schema::local_projection(
                    file.metadata.schema(),
                    &logical_schema,
                    &self.prepared.projection,
                )
            } else {
                self.prepared.projection.clone()
            };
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
            available_columns: logical_schema.fields().len(),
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
            schema_discovery_read_bytes: self
                .prepared
                .source
                .physical_schema_discovery_read_bytes(),
            data_read_bytes: self.metrics.bytes.load(Ordering::Relaxed),
            data_read_requests: self.metrics.requests.load(Ordering::Relaxed),
            key_filter_rows_decoded: self.key_filter_rows_decoded,
            key_filter_rows_selected: self.key_filter_rows_selected,
            payload_rows_decoded: self.payload_rows_decoded,
            row_groups_pruned: self.row_groups_pruned,
            payload_columns_skipped_row_groups: self.payload_columns_skipped_row_groups,
            selected_chunk_bytes_read: self.selected_chunk_bytes_read,
            adaptive_decode: self.sizing.report(),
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
