//! Once-per-execution producers and explicitly retained native source replay.

use super::{
    ArrayRef, BATCH_ROWS, CancellationToken, CollectedVortexRelational, ExecutedVortexRelational,
    Metrics, NativeExecutionContext, PreparedVortexRelational, ReservedVec, ResidentMemorySource,
    ResidentVortexSession, Result, VortexRelationalPlan,
};
use std::cell::{Cell, RefCell};

use super::replay;
use crate::vortex_ingest::ArrowCopyReasons;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_batch_ranked.rs"]
mod ranked;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_batch_metadata_count.rs"]
mod metadata_count;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_batch_parallel.rs"]
pub(super) mod parallel;

pub(super) struct Source {
    pub(super) uri: shardloom_core::DatasetUri,
    pub(super) schema: ResidentMemorySource,
    pub(super) usage: Usage,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) local:
        Option<std::sync::Arc<crate::universal_format_io::demanded::PreparedColumnarSource>>,
}

impl Source {
    pub(super) fn external(&self) -> bool {
        matches!(
            self,
            Self {
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                local: None,
                ..
            }
        )
    }
}

/// Requirements derived from statically visible native relations before demand.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct Usage {
    uses: usize,
    replay: ReplayRequirement,
    detach_before_consume: bool,
    validate_if_unread: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
enum ReplayRequirement {
    #[default]
    None,
    Record,
    Prefill,
}

impl Usage {
    pub(super) fn replay() -> Self {
        Self {
            replay: ReplayRequirement::Record,
            ..Self::default()
        }
    }

    pub(super) fn requires_replay(self) -> bool {
        self.replay != ReplayRequirement::None
    }

    /// A complete first pass can be recorded in order. Multiple consumers
    /// still require separate application of their predicates and limits.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn records_complete_read(self) -> bool {
        self.uses >= 2
            && self.replay == ReplayRequirement::Record
            && !self.detach_before_consume
            && !self.validate_if_unread
    }

    /// Nested reads must finish the raw producer before evaluating either
    /// branch. Its immutable batches can then serve independent consumers.
    fn prefills(self) -> bool {
        self.replay == ReplayRequirement::Prefill
    }

    /// Only for an engine-owned descriptor whose entire pair of direct
    /// scans became one physical scan under a complete static consumer.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn shared_read(self) -> Option<Self> {
        (self.uses == 2 && self.records_complete_read()).then_some(Self {
            uses: 1,
            ..Self::default()
        })
    }

    pub(super) fn admits_independent_read(self) -> bool {
        self.uses == 1
            && !self.requires_replay()
            && !self.detach_before_consume
            && !self.validate_if_unread
    }

    /// Repeated binding of a subtree adds requirements, not source occurrences.
    pub(super) fn extend(&mut self, other: Self) {
        self.uses = self.uses.max(other.uses);
        self.replay = self.replay.max(other.replay);
        self.detach_before_consume |= other.detach_before_consume;
        self.validate_if_unread |= other.validate_if_unread;
    }

    fn combine(mut self, other: Self) -> Self {
        // Keep a pair distinct from three or more readers. A shared
        // predicate is safe only when it covers every source occurrence.
        let uses = (self.uses + other.uses).min(3);
        self.extend(other);
        self.uses = uses;
        if uses > 1 {
            self.replay = self.replay.max(ReplayRequirement::Record);
        }
        self
    }
}

pub(super) use super::super::native_relational_probe_filter::SourceFilterSatisfaction;

type ColumnProvider<'a> =
    dyn FnMut(&ResidentVortexSession) -> Result<Option<ResidentMemorySource>> + 'a;

type ColumnsBySource<'a> = dyn FnMut(
        &shardloom_core::DatasetUri,
        u64,
        &ResidentVortexSession,
    ) -> Result<Option<ResidentMemorySource>>
    + 'a;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
type ArrowProvider<'a> = dyn FnMut() -> Result<Option<arrow_array::RecordBatch>> + 'a;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
type ArrowSources<'a> =
    dyn FnMut(&shardloom_core::DatasetUri, u64) -> Result<Option<arrow_array::RecordBatch>> + 'a;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
type ArrowIpcSources<'a> = dyn FnMut(
        &shardloom_core::DatasetUri,
        u64,
    ) -> Result<Option<shardloom_exec::live_memory::Budgeted<Vec<u8>>>>
    + 'a;

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
type ArrowIpcRowObserver<'a> = dyn FnMut(usize) -> Result<()> + 'a;

pub(super) enum Provider<'a> {
    Columns(&'a mut ColumnProvider<'a>),
    ColumnsBySource(&'a mut ColumnsBySource<'a>),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Arrow(&'a mut ArrowProvider<'a>),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    ArrowSources(&'a mut ArrowSources<'a>),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    ArrowIpcSources {
        input: &'a mut ArrowIpcSources<'a>,
        on_rows: &'a mut ArrowIpcRowObserver<'a>,
    },
}

impl Provider<'_> {
    fn next(
        &mut self,
        uri: &shardloom_core::DatasetUri,
        ordinal: u64,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ResidentMemorySource>> {
        context.check_cancelled()?;
        match self {
            Self::Columns(input) => input(session),
            Self::ColumnsBySource(input) => input(uri, ordinal, session),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Self::Arrow(input) => input()?
                .map(|batch| {
                    ResidentMemorySource::from_arrow_in_context(session, batch, context, true)
                })
                .transpose(),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Self::ArrowSources(input) => input(uri, ordinal)?
                .map(|batch| {
                    ResidentMemorySource::from_arrow_in_context(session, batch, context, true)
                })
                .transpose(),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Self::ArrowIpcSources { input, on_rows } => input(uri, ordinal)?
                .map(|budgeted_bytes| {
                    let source = ResidentMemorySource::from_arrow_ipc_stream_in_context(
                        session,
                        budgeted_bytes.value(),
                        context,
                        true,
                    )?;
                    drop(budgeted_bytes);
                    on_rows(source.row_count())?;
                    Ok(source)
                })
                .transpose(),
        }
    }

    fn has_transport_bounds(&self) -> bool {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if matches!(self, Self::ArrowIpcSources { .. }) {
            return true;
        }
        matches!(self, Self::Columns(_) | Self::ColumnsBySource(_))
    }
}

/// Selected local table state, independently of its physical file decoder.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct TableSnapshotReadReport {
    pub format: &'static str,
    /// Iceberg format version, Delta minimum reader version, or Hudi table version.
    pub protocol_version: u32,
    pub snapshot: String,
    pub location: String,
}

/// Successful completion evidence for finite native batch sources.
/// Logical bytes describe input values/offsets/validity/names, not capacity or RSS.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutedVortexBatchInput {
    /// Physical work summed across owned columnar source producers. Execution
    /// reads exclude the separately counted metadata binding reads. Columns and
    /// regions are counts, not bytes or a claim about upstream decoder RSS.
    pub columnar_sources: u64,
    pub columnar_parquet_sources: u64,
    pub columnar_source_formats: Vec<String>,
    pub table_snapshots: Vec<TableSnapshotReadReport>,
    pub columnar_schema_discovery_read_bytes: u64,
    pub columnar_files: u64,
    pub columnar_projected_columns: u64,
    pub columnar_available_columns: u64,
    pub columnar_physical_leaf_columns: u64,
    pub columnar_row_groups_total: u64,
    pub columnar_row_groups_read: u64,
    pub columnar_rows_decoded: u64,
    /// Exact field/row pairs reused from earlier successful native operations.
    pub columnar_native_coverage_field_rows: u64,
    pub columnar_native_coverage_regions: u64,
    /// Maximum observed optional session map/backing charge, including pending
    /// regions. Separate from producer delivery ownership and process RSS.
    pub columnar_native_coverage_retained_bytes: u64,
    /// Sources whose declared end is a bound source-order prefix. The sum of
    /// requested prefix lengths can exceed decoded rows for short sources.
    pub columnar_prefix_sources: u64,
    pub columnar_requested_prefix_rows: u64,
    pub columnar_metadata_read_bytes: u64,
    /// Additional full-byte identity reads and sorted per-file FNV-64 digests.
    /// Text discovery can certify the same bytes without a separate read.
    /// Repeated executions report the retained admission fact, not new reads.
    pub columnar_fingerprint_read_bytes: u64,
    pub columnar_content_fingerprints: Vec<String>,
    pub columnar_data_read_bytes: u64,
    pub columnar_data_read_requests: u64,
    /// Exact source cardinality completed from held metadata. These rows were
    /// neither delivered as input batches nor decoded or value-validated.
    pub metadata_count_sources: u64,
    pub metadata_count_rows: u64,
    /// Two-phase source demand. Existing group counts remain distinct groups;
    /// these phase counts are actual visits, and decoded rows include rereads.
    pub ranked_sources: u64,
    /// The returned ordering itself used ranked reads through direct aliases
    /// and limits. A ranked source inside another operator is not sufficient.
    pub ranked_output: bool,
    pub ranked_rank_columns: u64,
    pub ranked_rank_rows: u64,
    pub ranked_payload_rows: u64,
    pub ranked_rank_groups: u64,
    pub ranked_payload_groups: u64,
    pub ranked_rank_read_bytes: u64,
    pub ranked_payload_read_bytes: u64,
    pub ranked_selected_rows: u64,
    /// Number of distinct declared sources that reached their own explicit end.
    pub sources: usize,
    pub payload_batches: u64,
    pub rows: u64,
    pub input_logical_bytes: u64,
    pub intake_payload_bytes_copied: u64,
    /// Referenced Arrow buffer bytes copied into the shared native allocation.
    /// Caller storage and metadata are excluded; this is not process RSS.
    pub intake_columnar_buffer_bytes_copied: u64,
    /// Completed input copies by first failed proof, before any operator-owned copies.
    pub intake_columnar_copy_reasons: ArrowCopyReasons,
    /// Visible bytes and regions adopted from the private reader, after unique
    /// standard-allocation proof. Public producers always retain copy intake.
    pub intake_columnar_buffer_bytes_transferred: u64,
    pub intake_columnar_buffer_regions_transferred: u64,
    /// Complete retained allocation capacities, not visible length or RSS.
    pub intake_columnar_allocation_bytes_transferred: u64,
    pub max_batch_rows: usize,
    pub max_retained_input_batches: usize,
    pub max_retained_input_logical_bytes: u64,
    pub end_of_input_observed: bool,
    /// Every delivered native batch owns compact output independently of input.
    pub output_ownership_detached: bool,
    /// Compact copies at ordering retention boundaries, including nested sorts.
    pub ordering_batches_detached: u64,
    /// Actual retained-row copies at ordering boundaries, including repeated
    /// prefix compaction. Excludes validated rows that were never copied;
    /// this is neither distinct source rows nor bytes.
    pub ordering_rows_detached: u64,
    /// Byte extents written to owned payload buffers at ordering retention
    /// copies, including nested children, validity, offsets and repeat compaction.
    /// Includes key columns when copied as payload. Excludes separately built
    /// keys, metadata, provider scratch, spill internals and delivery.
    pub ordering_payload_buffer_bytes_copied: u64,
    /// Incoming batches handled by bounded streamed ordering, including empty
    /// batches if the upstream operator delivers them to ordering.
    pub ordering_prefix_batches: u64,
    /// Complete payload rows validated by bounded streamed ordering before
    /// key observation or discard, including repeated composed stages.
    pub ordering_prefix_rows_validated: u64,
    /// Largest payload-buffer byte extent held by one bounded ordering stage
    /// between callbacks. Not a sum across stages or the inclusive memory peak.
    /// Zero when bounded ordering retains no payload or is not selected.
    pub ordering_prefix_peak_retained_buffer_bytes: u64,
    /// Build batches compacted by joins in a streamed execution. Counts each
    /// retention boundary, including ordinary sources in the same plan.
    pub join_build_batches_detached: u64,
    /// Rows copied at those build boundaries, not distinct source rows or bytes.
    pub join_build_rows_detached: u64,
    /// Nonempty batches compacted at window retention boundaries in a streamed
    /// plan, including ordinary sources and repeated composed window stages.
    pub window_batches_detached: u64,
    /// Rows copied at those boundaries, not distinct source rows or bytes.
    pub window_rows_detached: u64,
    /// Source batches copied and released before a nested subquery demand.
    pub subquery_outer_batches_detached: u64,
    pub subquery_outer_rows_detached: u64,
    /// Nonempty batches compacted at subquery state retention boundaries.
    pub subquery_build_batches_detached: u64,
    pub subquery_build_rows_detached: u64,
    /// Conditionally unused sources drained without evaluating query operators.
    pub subquery_validation_sources: u64,
    pub subquery_validation_batches: u64,
    pub subquery_validation_rows: u64,
    /// Sources retained for reuse, independently of original producer owners.
    pub replay_sources: u64,
    /// Scans of completed replay. Excludes direct consumption during recording,
    /// but includes the first query read when raw replay was completed first.
    pub replay_passes: u64,
    pub replay_rows: u64,
    /// Compact copies into native replay ownership before releasing each input.
    pub replay_batches_detached: u64,
    pub replay_rows_detached: u64,
    /// Native buffer bytes retained by initial replay copies, not capacity/RSS
    /// or subsequent spill serialization and operator copy traffic.
    pub replay_buffer_bytes_copied: u64,
    /// Sources whose completed replay owner is an actual native spill run.
    pub replay_spilled_sources: u64,
    /// Raw sources completed into replay before their first query consumption.
    pub replay_prefilled_sources: u64,
    /// Additive Track A/B counters; 0 when the corresponding optimization did not run.
    pub parallel_range_workers: u64,
    pub source_workers: u64,
    pub operator_workers: u64,
    pub parallel_range_tasks: u64,
    pub parallel_range_declined_sources: u64,
    pub persistent_aggregate_states: u64,
    pub aggregate_batches_consumed: u64,
    pub aggregate_partial_groups_emitted: u64,
    pub aggregate_partial_groups_merged: u64,
    pub aggregate_final_groups: u64,
    pub columnar_key_filter_rows_decoded: u64,
    pub columnar_key_filter_rows_selected: u64,
    pub columnar_payload_rows_decoded: u64,
    pub columnar_row_groups_pruned: u64,
    pub columnar_payload_columns_skipped_row_groups: u64,
    pub columnar_selected_chunk_bytes_read: u64,
}

impl Default for ExecutedVortexBatchInput {
    fn default() -> Self {
        Self {
            columnar_sources: 0,
            columnar_parquet_sources: 0,
            columnar_source_formats: Vec::new(),
            table_snapshots: Vec::new(),
            columnar_schema_discovery_read_bytes: 0,
            columnar_files: 0,
            columnar_projected_columns: 0,
            columnar_available_columns: 0,
            columnar_physical_leaf_columns: 0,
            columnar_row_groups_total: 0,
            columnar_row_groups_read: 0,
            columnar_rows_decoded: 0,
            columnar_native_coverage_field_rows: 0,
            columnar_native_coverage_regions: 0,
            columnar_native_coverage_retained_bytes: 0,
            columnar_prefix_sources: 0,
            columnar_requested_prefix_rows: 0,
            columnar_metadata_read_bytes: 0,
            columnar_fingerprint_read_bytes: 0,
            columnar_content_fingerprints: Vec::new(),
            columnar_data_read_bytes: 0,
            columnar_data_read_requests: 0,
            metadata_count_sources: 0,
            metadata_count_rows: 0,
            ranked_sources: 0,
            ranked_output: false,
            ranked_rank_columns: 0,
            ranked_rank_rows: 0,
            ranked_payload_rows: 0,
            ranked_rank_groups: 0,
            ranked_payload_groups: 0,
            ranked_rank_read_bytes: 0,
            ranked_payload_read_bytes: 0,
            ranked_selected_rows: 0,
            sources: 0,
            payload_batches: 0,
            rows: 0,
            input_logical_bytes: 0,
            intake_payload_bytes_copied: 0,
            intake_columnar_buffer_bytes_copied: 0,
            intake_columnar_copy_reasons: ArrowCopyReasons::default(),
            intake_columnar_buffer_bytes_transferred: 0,
            intake_columnar_buffer_regions_transferred: 0,
            intake_columnar_allocation_bytes_transferred: 0,
            max_batch_rows: 0,
            max_retained_input_batches: 0,
            max_retained_input_logical_bytes: 0,
            end_of_input_observed: false,
            output_ownership_detached: true,
            ordering_batches_detached: 0,
            ordering_rows_detached: 0,
            ordering_payload_buffer_bytes_copied: 0,
            ordering_prefix_batches: 0,
            ordering_prefix_rows_validated: 0,
            ordering_prefix_peak_retained_buffer_bytes: 0,
            join_build_batches_detached: 0,
            join_build_rows_detached: 0,
            window_batches_detached: 0,
            window_rows_detached: 0,
            subquery_outer_batches_detached: 0,
            subquery_outer_rows_detached: 0,
            subquery_build_batches_detached: 0,
            subquery_build_rows_detached: 0,
            subquery_validation_sources: 0,
            subquery_validation_batches: 0,
            subquery_validation_rows: 0,
            replay_sources: 0,
            replay_passes: 0,
            replay_rows: 0,
            replay_batches_detached: 0,
            replay_rows_detached: 0,
            replay_buffer_bytes_copied: 0,
            replay_spilled_sources: 0,
            replay_prefilled_sources: 0,
            parallel_range_workers: 0,
            source_workers: 0,
            operator_workers: 0,
            parallel_range_tasks: 0,
            parallel_range_declined_sources: 0,
            persistent_aggregate_states: 0,
            aggregate_batches_consumed: 0,
            aggregate_partial_groups_emitted: 0,
            aggregate_partial_groups_merged: 0,
            aggregate_final_groups: 0,
            columnar_key_filter_rows_decoded: 0,
            columnar_key_filter_rows_selected: 0,
            columnar_payload_rows_decoded: 0,
            columnar_row_groups_pruned: 0,
            columnar_payload_columns_skipped_row_groups: 0,
            columnar_selected_chunk_bytes_read: 0,
        }
    }
}

/// An execution-scoped input provider. Each terminal method consumes this adapter;
/// the prepared plan retains schema and reuse declarations, never input payload.
pub struct VortexRelationalBatchInput<'p, 'i> {
    prepared: &'p PreparedVortexRelational,
    input: Provider<'i>,
}

impl PreparedVortexRelational {
    /// Attach one source to an already bound plan with one single-use batch URI. Each call
    /// must transfer a private `from_batch_columns` source from the supplied
    /// session; `None` proves end-of-input. The callback must not reenter query
    /// admission. Its errors prevent a successful final report/publication.
    /// # Errors
    /// Rejects a provider unless the plan declares exactly one streaming source.
    pub fn with_batch_input<'p, 'i>(
        &'p self,
        input: &'i mut ColumnProvider<'i>,
    ) -> Result<VortexRelationalBatchInput<'p, 'i>> {
        self.validate_single_batch_provider()?;
        Ok(VortexRelationalBatchInput {
            prepared: self,
            input: Provider::Columns(input),
        })
    }

    /// Attach a provider for all declared streaming sources. Demand identifies
    /// the source URI and its zero-based batch ordinal; each source starts at
    /// zero and must independently return `None` after its last batch. A source
    /// is consumed once per execution. Ownership and callback restrictions are
    /// the same as for [`Self::with_batch_input`].
    /// # Errors
    /// Rejects a provider when the plan has no streaming source declarations.
    pub fn with_batch_inputs<'p, 'i>(
        &'p self,
        input: &'i mut ColumnsBySource<'i>,
    ) -> Result<VortexRelationalBatchInput<'p, 'i>> {
        self.validate_batch_provider(true)?;
        Ok(VortexRelationalBatchInput {
            prepared: self,
            input: Provider::ColumnsBySource(input),
        })
    }

    /// Import one caller-owned Arrow batch for each native source demand. The
    /// exact declared schema is required even for empty batches. Copies and
    /// private ownership use the existing shared grant without row/JSON conversion.
    /// Declared repeated scans use the same credited native replay as column inputs.
    /// The producer's batch must fit
    /// the available allocation, but has no synthetic row or logical-byte cap.
    /// `None` is required to certify complete input. Producer callbacks must not
    /// reenter this session while its execution is active.
    /// # Errors
    /// Rejects anything other than one streaming declaration before demand.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn with_arrow_batch_input<'p, 'i>(
        &'p self,
        input: &'i mut ArrowProvider<'i>,
    ) -> Result<VortexRelationalBatchInput<'p, 'i>> {
        self.validate_single_batch_provider()?;
        Ok(VortexRelationalBatchInput {
            prepared: self,
            input: Provider::Arrow(input),
        })
    }

    /// Import caller-owned Arrow batches by source URI and zero-based ordinal.
    /// Each declared source must independently reach `None`; repeated scans use
    /// native replay rather than reopening the producer. Schema, ownership,
    /// allocation and callback rules match [`Self::with_arrow_batch_input`].
    /// # Errors
    /// Rejects a provider when the plan has no streaming source declarations.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn with_arrow_batch_inputs<'p, 'i>(
        &'p self,
        input: &'i mut ArrowSources<'i>,
    ) -> Result<VortexRelationalBatchInput<'p, 'i>> {
        self.validate_batch_provider(true)?;
        Ok(VortexRelationalBatchInput {
            prepared: self,
            input: Provider::ArrowSources(input),
        })
    }

    /// Import bounded binary Arrow IPC streams by source URI and zero-based
    /// ordinal while reusing the active native execution context.
    /// # Errors
    /// Rejects a provider when the plan has no streaming source declarations.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn with_arrow_ipc_batch_inputs<'p, 'i>(
        &'p self,
        input: &'i mut ArrowIpcSources<'i>,
        on_rows: &'i mut ArrowIpcRowObserver<'i>,
    ) -> Result<VortexRelationalBatchInput<'p, 'i>> {
        self.validate_batch_provider(true)?;
        Ok(VortexRelationalBatchInput {
            prepared: self,
            input: Provider::ArrowIpcSources { input, on_rows },
        })
    }

    pub(super) fn validate_batch_provider(&self, supplied: bool) -> Result<()> {
        if self.batch_sources.iter().any(Source::external) != supplied {
            return Err(failed(if supplied {
                "an input provider requires a declared streaming batch source"
            } else {
                "streaming input requires with_batch_input for this execution"
            }));
        }
        Ok(())
    }

    fn validate_single_batch_provider(&self) -> Result<()> {
        self.validate_batch_provider(true)?;
        if self
            .batch_sources
            .iter()
            .filter(|source| source.external())
            .count()
            != 1
        {
            return Err(failed(
                "this provider requires exactly one streaming source; use with_batch_inputs for multiple sources",
            ));
        }
        Ok(())
    }
}

/// A borrowed execution-scoped source, erased only to keep provider lifetimes
/// out of schema binding. It carries no alternate array representation.
pub(super) trait Input {
    fn require_usage(&self, index: usize, usage: Usage) -> Result<()>;

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn delivering_resident_replay(&self, index: usize) -> bool;

    /// Complete an eligible owned source without opening its payload reader.
    /// A schema or producer row hint cannot supply this capability.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn metadata_aggregate(
        &self,
        index: usize,
        columns: &mut [crate::universal_format_io::demanded::IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>>;

    fn run(
        &self,
        index: usize,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consume: &mut dyn FnMut(&ArrayRef) -> Result<()>,
    ) -> Result<()>;

    #[allow(clippy::too_many_arguments)]
    fn run_with_probe_filters(
        &self,
        index: usize,
        mandatory_predicate: Option<(&shardloom_core::PredicateExpr, bool)>,
        probe_filters: &[super::super::native_relational_probe_filter::ProbeRuntimeFilter],
        residual_present: bool,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consume: &mut dyn FnMut(SourceFilterSatisfaction, &ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let _ = (mandatory_predicate, probe_filters, residual_present);
        self.run(index, context, metrics, &mut |array| {
            consume(SourceFilterSatisfaction::default(), array)
        })
    }

    /// Optional source capability, independent of input format. Ranking remains
    /// in the common native consumer; the source owns positions and read phases.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn run_ranked(
        &self,
        index: usize,
        columns: &[String],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn RankedConsumer,
    ) -> Result<bool>;

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn with_execution(
        &self,
        run: &mut dyn for<'e, 'p, 'i> FnMut(&'e Execution<'p, 'i>) -> Result<()>,
    ) -> Result<()>;

    fn completed(
        &self,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
    ) -> Result<ExecutedVortexBatchInput>;
}

pub(super) trait RankedConsumer {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn key_program(
        &mut self,
        _: &NativeExecutionContext<'_>,
    ) -> Result<Option<super::ranked::KeyProgram>> {
        Ok(None)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn merge_keys(
        &mut self,
        _: super::ranked::KeyPartial,
        _: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        Err(failed("ranked consumer did not admit key partitions"))
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn can_reuse_keys(&self) -> bool {
        false
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn rank(
        &mut self,
        array: &ArrayRef,
        first_row: u64,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()>;
    fn select(&mut self, context: &NativeExecutionContext<'_>, reuse_keys: bool) -> Result<&[u64]>;
    fn payload(
        &mut self,
        array: &ArrayRef,
        first_row: u64,
        selected_only: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()>;
    fn complete(&self) -> Result<()>;
}

pub(super) struct Execution<'p, 'i> {
    prepared: &'p PreparedVortexRelational,
    provider: RefCell<Option<Provider<'i>>>,
    // The provider borrow ends after each request. This separate lease prevents
    // nested demand from retaining one original producer batch while opening another.
    original_owner: RefCell<()>,
    states: ReservedVec<SourceState>,
    report: RefCell<ExecutedVortexBatchInput>,
}

/// A failed or cancelled read stays in Reading until the execution drops.
/// Only a complete producer may lend its replay to another consumer.
#[derive(Clone, Copy, PartialEq, Eq)]
enum ProducerPhase {
    Ready,
    Reading,
    Complete,
}

struct SourceState {
    phase: Cell<ProducerPhase>,
    next_batch: Cell<u64>,
    usage: Cell<Usage>,
    replay: RefCell<Option<replay::Completed>>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    domain: RefCell<Option<std::sync::Arc<replay::domain::Domain>>>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    resident_delivery: Cell<bool>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    local_reader: RefCell<Option<crate::universal_format_io::demanded::ColumnarReader>>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    directory_read: Cell<bool>,
}

impl SourceState {
    fn started(&self) -> bool {
        self.phase.get() != ProducerPhase::Ready
    }

    fn complete(&self) -> bool {
        self.phase.get() == ProducerPhase::Complete
    }

    fn begin(&self, duplicate: &'static str) -> Result<()> {
        if self.started() {
            return Err(failed(duplicate));
        }
        self.phase.set(ProducerPhase::Reading);
        Ok(())
    }

    // This proof belongs to a single source and callback scope. Restore
    // it on all exits, including nested reads of an already completed replay.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn lending_replay(&self) -> impl Drop + '_ {
        struct Restore<'a>(&'a Cell<bool>, bool);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                self.0.set(self.1);
            }
        }
        Restore(
            &self.resident_delivery,
            self.resident_delivery.replace(true),
        )
    }

    fn advance(&self) -> Result<()> {
        self.next_batch.set(
            self.next_batch
                .get()
                .checked_add(1)
                .ok_or_else(|| failed("input batch ordinal overflow"))?,
        );
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Consumption {
    Query,
    Prefill,
    Validate,
}

impl<'p, 'i> Execution<'p, 'i> {
    pub(super) fn new(
        prepared: &'p PreparedVortexRelational,
        provider: Option<Provider<'i>>,
    ) -> Result<Self> {
        let mut states = ReservedVec::new(prepared.session.memory())?;
        states.reserve(prepared.batch_sources.len())?;
        for source in &prepared.batch_sources {
            states.values.push(SourceState {
                phase: Cell::new(ProducerPhase::Ready),
                next_batch: Cell::new(0),
                usage: Cell::new(source.usage),
                replay: RefCell::new(None),
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                domain: RefCell::new(None),
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                resident_delivery: Cell::new(false),
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                local_reader: RefCell::new(None),
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                directory_read: Cell::new(false),
            });
        }
        Ok(Self {
            prepared,
            provider: RefCell::new(provider),
            original_owner: RefCell::new(()),
            states,
            report: RefCell::new(ExecutedVortexBatchInput::default()),
        })
    }

    /// Arm only the original execution that owns the two complete scans.
    /// A dynamic rebind can introduce another consumer after this point.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub(super) fn restrict_replay(
        &self,
        index: usize,
        filter: &super::native_relational_probe_filter::ProbeRuntimeFilter,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        if let super::PreparedRoot::Bound(_) = &self.prepared.root
            && let Some(state) = self.states.values.get(index)
            && !state.started()
            && state.domain.borrow().is_none()
            && let Some(declaration) = self.prepared.batch_sources.get(index)
            && !declaration.external()
            && declaration.usage.shared_read().is_some()
        {
            let proof = replay::domain::Domain::bind(
                filter,
                declaration.schema.dtype(),
                state.usage.get(),
                context,
            )?;
            *state.domain.borrow_mut() = proof;
        }
        Ok(())
    }

    fn record_input(
        &self,
        source: &ResidentMemorySource,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        use shardloom_core::native_io_decisions::{
            NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason,
            NativeIoObservedWork,
        };
        let rows = source.row_count();
        let bytes = source.input_logical_bytes() as u64;
        let mut report = self.report.borrow_mut();
        checked_add(&mut report.payload_batches, 1)?;
        checked_add(&mut report.rows, rows as u64)?;
        checked_add(&mut report.input_logical_bytes, bytes)?;
        checked_add(
            &mut report.intake_payload_bytes_copied,
            source.intake_payload_bytes_copied(),
        )?;
        checked_add(
            &mut report.intake_columnar_buffer_bytes_copied,
            source.intake_columnar_buffer_bytes_copied(),
        )?;
        report
            .intake_columnar_copy_reasons
            .merge(source.intake_columnar_copy_reasons());
        checked_add(
            &mut report.intake_columnar_buffer_bytes_transferred,
            source.intake_columnar_buffer_bytes_transferred(),
        )?;
        checked_add(
            &mut report.intake_columnar_buffer_regions_transferred,
            source.intake_columnar_buffer_regions_transferred(),
        )?;
        checked_add(
            &mut report.intake_columnar_allocation_bytes_transferred,
            source.intake_columnar_allocation_bytes_transferred(),
        )?;
        report.max_batch_rows = report.max_batch_rows.max(rows);
        report.max_retained_input_batches = 1;
        report.max_retained_input_logical_bytes =
            report.max_retained_input_logical_bytes.max(bytes);
        let transferred = source.intake_columnar_buffer_bytes_transferred();
        let copied = source.intake_columnar_buffer_bytes_copied();
        // A mixed batch may transfer some private allocations and copy others.
        // Report both actual boundary outcomes without treating absent transfer
        // observations for native-array producers as a decline.
        if transferred > 0 {
            context.record_capability_decision(
                NativeIoCapability::RepresentationRetention,
                NativeIoDecisionOutcome::Executed,
                NativeIoDecisionReason::OwnedRepresentation,
                NativeIoObservedWork {
                    transferred_buffer_bytes: Some(transferred),
                    ..NativeIoObservedWork::default()
                },
            )?;
        }
        if copied > 0 {
            context.record_capability_decision(
                NativeIoCapability::RepresentationRetention,
                NativeIoDecisionOutcome::Declined,
                NativeIoDecisionReason::RequiredRepresentationCopy,
                NativeIoObservedWork {
                    copied_buffer_bytes: Some(copied),
                    ..NativeIoObservedWork::default()
                },
            )?;
        }
        Ok(())
    }

    fn next_input(
        &self,
        declaration: &Source,
        state: &SourceState,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
    ) -> Result<(
        Option<(ResidentMemorySource, SourceFilterSatisfaction)>,
        bool,
    )> {
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = metrics;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let Some(source) = &declaration.local {
            #[cfg(test)]
            let _cost = super::super::native_relational_grouped_cost::scope(
                super::super::native_relational_grouped_cost::Phase::SourceIntake,
            );
            let mut owner = state
                .local_reader
                .try_borrow_mut()
                .map_err(|_| failed("local source reader is already active"))?;
            if owner.is_none() {
                *owner = Some(source.open(context)?);
            }
            let reader = owner.as_mut().expect("local reader initialized");
            if let Some(batch) = reader.next_native_batch(&self.prepared.session, context)? {
                return Ok((Some((batch.source, batch.filter_status)), false));
            }
            let observed = reader.report()?;
            // A visible table batch crosses the Arrow boundary even if every
            // value came from a partition. An empty snapshot emits no batch.
            if observed.table_snapshot.is_some() && state.next_batch.get() > 0 {
                metrics.table_batch_converted.set(true);
            }
            // Drop every provider cursor before the operation's final I/O drain.
            owner.take();
            self.record_columnar_input(observed)?;
            return Ok((None, false));
        }
        let mut input = self
            .provider
            .try_borrow_mut()
            .map_err(|_| failed("streaming input provider is already active"))?;
        let input = input
            .as_mut()
            .ok_or_else(|| failed("external input provider is absent"))?;
        let next = input.next(
            &declaration.uri,
            state.next_batch.get(),
            &self.prepared.session,
            context,
        )?;
        Ok((
            next.map(|source| (source, SourceFilterSatisfaction::default())),
            input.has_transport_bounds(),
        ))
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    #[allow(clippy::too_many_lines)]
    fn record_columnar_input(
        &self,
        observed: crate::universal_format_io::demanded::ColumnarReadReport,
    ) -> Result<()> {
        let mut report = self.report.borrow_mut();
        checked_add(&mut report.columnar_sources, 1)?;
        if let Some(snapshot) = observed.table_snapshot {
            report
                .table_snapshots
                .try_reserve(1)
                .map_err(|error| failed(&error.to_string()))?;
            report.table_snapshots.push(snapshot);
        }
        if observed.parquet_selected_chunks {
            checked_add(&mut report.columnar_parquet_sources, 1)?;
        }
        if !report
            .columnar_source_formats
            .iter()
            .any(|format| format == observed.format)
        {
            report
                .columnar_source_formats
                .try_reserve(1)
                .map_err(|error| failed(&error.to_string()))?;
            report
                .columnar_source_formats
                .push(observed.format.to_owned());
            report.columnar_source_formats.sort();
        }
        checked_add(
            &mut report.columnar_schema_discovery_read_bytes,
            observed.schema_discovery_read_bytes,
        )?;
        checked_add(&mut report.columnar_files, observed.files as u64)?;
        checked_add(
            &mut report.columnar_fingerprint_read_bytes,
            observed.fingerprint_read_bytes,
        )?;
        report
            .columnar_content_fingerprints
            .extend(observed.content_fingerprints);
        checked_add(
            &mut report.columnar_projected_columns,
            observed.projected_columns as u64,
        )?;
        checked_add(
            &mut report.columnar_available_columns,
            observed.available_columns as u64,
        )?;
        checked_add(
            &mut report.columnar_physical_leaf_columns,
            observed.physical_leaf_columns as u64,
        )?;
        checked_add(
            &mut report.columnar_row_groups_total,
            observed.row_groups_total as u64,
        )?;
        checked_add(
            &mut report.columnar_row_groups_read,
            observed.row_groups_read as u64,
        )?;
        checked_add(&mut report.columnar_rows_decoded, observed.rows_decoded)?;
        checked_add(
            &mut report.columnar_native_coverage_field_rows,
            observed.native_coverage_field_rows,
        )?;
        checked_add(
            &mut report.columnar_native_coverage_regions,
            observed.native_coverage_regions,
        )?;
        report.columnar_native_coverage_retained_bytes = report
            .columnar_native_coverage_retained_bytes
            .max(observed.native_coverage_retained_bytes);
        if let Some(rows) = observed.requested_prefix_rows {
            checked_add(&mut report.columnar_prefix_sources, 1)?;
            checked_add(&mut report.columnar_requested_prefix_rows, rows)?;
        }
        checked_add(
            &mut report.columnar_metadata_read_bytes,
            observed.metadata_read_bytes,
        )?;
        checked_add(
            &mut report.columnar_data_read_bytes,
            observed.data_read_bytes,
        )?;
        checked_add(
            &mut report.columnar_data_read_requests,
            observed.data_read_requests,
        )?;
        checked_add(
            &mut report.columnar_key_filter_rows_decoded,
            observed.key_filter_rows_decoded,
        )?;
        checked_add(
            &mut report.columnar_key_filter_rows_selected,
            observed.key_filter_rows_selected,
        )?;
        checked_add(
            &mut report.columnar_payload_rows_decoded,
            observed.payload_rows_decoded,
        )?;
        checked_add(
            &mut report.columnar_row_groups_pruned,
            observed.row_groups_pruned,
        )?;
        checked_add(
            &mut report.columnar_payload_columns_skipped_row_groups,
            observed.payload_columns_skipped_row_groups,
        )?;
        checked_add(
            &mut report.columnar_selected_chunk_bytes_read,
            observed.selected_chunk_bytes_read,
        )?;
        Ok(())
    }

    fn consume_replay(
        &self,
        state: &SourceState,
        declaration: &Source,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consume: &mut dyn FnMut(&ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if !state.complete() || !state.usage.get().requires_replay() {
            return Err(failed(
                "source reuse must be declared before its first input demand and requires completed input",
            ));
        }
        let replay = state
            .replay
            .try_borrow()
            .map_err(|_| failed("streaming replay is already active"))?;
        let replay = replay
            .as_ref()
            .ok_or_else(|| failed("completed streaming replay is absent"))?;
        let mut rows = 0;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        let _owner =
            matches!(replay, replay::Completed::Resident(_)).then(|| state.lending_replay());
        replay.run(declaration.schema.dtype(), metrics, context, &mut |array| {
            consume(array)?;
            checked_add(&mut rows, array.len() as u64)
        })?;
        self.record_replay_pass(rows)
    }

    fn record_replay_pass(&self, rows: u64) -> Result<()> {
        let mut report = self.report.borrow_mut();
        checked_add(&mut report.replay_passes, 1)?;
        checked_add(&mut report.replay_rows, rows)
    }
}

impl Execution<'_, '_> {
    fn validate_input(
        &self,
        declaration: &Source,
        source: &ResidentMemorySource,
        transport_bounds: bool,
    ) -> Result<()> {
        if !source.belongs_to_session(&self.prepared.session)
            || source.dtype() != declaration.schema.dtype()
            || (transport_bounds
                && (source.row_count() > crate::resident_memory_source::MAX_BATCH_ROWS
                    || source.input_logical_bytes() > 32 * 1024 * 1024))
        {
            return Err(failed(
                "input changed its declared schema, session or finite batch bounds",
            ));
        }
        Ok(())
    }

    fn record_copied(
        &self,
        copied: &replay::CopyStats,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        record_replay_capture(copied, context)?;
        let mut report = self.report.borrow_mut();
        checked_add(&mut report.replay_batches_detached, copied.batches)?;
        checked_add(&mut report.replay_rows_detached, copied.rows)?;
        checked_add(&mut report.replay_buffer_bytes_copied, copied.buffer_bytes)
    }

    fn finish_producer(
        &self,
        state: &SourceState,
        replay: Option<replay::Completed>,
        consumption: Consumption,
    ) -> Result<()> {
        if state.phase.get() != ProducerPhase::Reading {
            return Err(failed("only an active producer can reach end-of-input"));
        }
        let mut report = self.report.borrow_mut();
        if let Some(replay) = replay {
            checked_add(&mut report.replay_sources, 1)?;
            checked_add(
                &mut report.replay_spilled_sources,
                u64::from(replay.is_spilled()),
            )?;
            *state.replay.borrow_mut() = Some(replay);
        }
        match consumption {
            Consumption::Query => {}
            Consumption::Prefill => {
                checked_add(&mut report.replay_prefilled_sources, 1)?;
            }
            Consumption::Validate => {
                checked_add(&mut report.subquery_validation_sources, 1)?;
            }
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        state.domain.borrow_mut().take();
        state.phase.set(ProducerPhase::Complete);
        Ok(())
    }

    /// Called only once a scan has been demanded. Serial and worker
    /// consumers both read the completed, unfiltered source.
    fn prefill_if_needed(
        &self,
        index: usize,
        state: &SourceState,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
    ) -> Result<()> {
        if !state.started() && state.usage.get().prefills() {
            self.run_producer(index, context, metrics, Consumption::Prefill, &mut |_| {
                Ok(())
            })?;
        }
        Ok(())
    }

    fn run_producer(
        &self,
        index: usize,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consumption: Consumption,
        consume: &mut dyn FnMut(&ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.run_producer_with_probe_state(
            index,
            None,
            None,
            false,
            &[],
            false,
            context,
            metrics,
            consumption,
            &mut |_, array| consume(array),
        )
    }

    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn run_producer_with_probe_state(
        &self,
        index: usize,
        mandatory_predicate: Option<(shardloom_core::PredicateExpr, bool)>,
        runtime_predicate: Option<shardloom_core::PredicateExpr>,
        empty_short_circuit: bool,
        probe_filters: &[super::super::native_relational_probe_filter::ProbeRuntimeFilter],
        residual_present: bool,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consumption: Consumption,
        consume: &mut dyn FnMut(SourceFilterSatisfaction, &ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = (
            mandatory_predicate,
            runtime_predicate,
            empty_short_circuit,
            probe_filters,
            residual_present,
        );
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("streaming input source index is absent"))?;
        let declaration = self
            .prepared
            .batch_sources
            .get(index)
            .ok_or_else(|| failed("streaming input declaration is absent"))?;
        context.check_cancelled()?;
        // This execution and its lease stay on the caller. Reject nested
        // demand before changing the state, opening a reader or starting
        // range workers. Each delivery still takes its own lease so detached
        // consumers can run their nested inputs after releasing the batch.
        drop(self.acquire_batch()?);
        state.begin("a streaming producer cannot be opened twice")?;
        let usage = state.usage.get();
        let schema = (usage.requires_replay() && consumption != Consumption::Validate)
            .then(|| replay::Schema::new(declaration.schema.dtype(), context))
            .transpose()?;
        let mut recorder = schema
            .as_ref()
            .map(|schema| replay::Recorder::new(schema, metrics, context))
            .transpose()?;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if state.local_reader.borrow().is_none()
            && let Some(prepared_input) = &declaration.local
        {
            let recording = schema.as_ref().filter(|_| {
                metrics.spill.is_none()
                    && mandatory_predicate.is_none()
                    && runtime_predicate.is_none()
                    && probe_filters.is_empty()
                    && !residual_present
            });
            let ordered = consumption == Consumption::Query
                || (consumption == Consumption::Prefill && recording.is_some());
            if !empty_short_circuit
                && ordered
                && let Some((admission, reader)) = parallel::admit_ranges(
                    self,
                    state,
                    prepared_input,
                    parallel::Consumer::Ordered(recording),
                    context,
                )?
            {
                parallel::run_streaming_ranges(
                    self,
                    &reader,
                    admission,
                    mandatory_predicate,
                    runtime_predicate,
                    probe_filters,
                    residual_present,
                    context,
                    &mut |source, filter_status| {
                        let owner = self.acquire_batch()?;
                        self.deliver_input(
                            declaration,
                            state,
                            source,
                            filter_status,
                            false,
                            owner,
                            &mut recorder,
                            consumption,
                            context,
                            consume,
                        )
                    },
                )?;
                return self.complete_delivery(state, recorder, consumption, context);
            }
            if !empty_short_circuit && prepared_input.has_bound_regions() && ordered {
                let mut report = self.report.borrow_mut();
                checked_add(&mut report.parallel_range_declined_sources, 1)?;
            }
            if !probe_filters.is_empty()
                || empty_short_circuit
                || runtime_predicate.is_some()
                || mandatory_predicate.is_some()
            {
                let mut owner = state
                    .local_reader
                    .try_borrow_mut()
                    .map_err(|_| failed("local source reader is already active"))?;
                *owner = Some(prepared_input.open_with_filters(
                    mandatory_predicate,
                    runtime_predicate,
                    empty_short_circuit,
                    std::sync::Arc::from(probe_filters),
                    residual_present,
                    context,
                )?);
            }
        }
        loop {
            context.check_cancelled()?;
            let owner = self.acquire_batch()?;
            let (next, transport_bounds) = self.next_input(declaration, state, context, metrics)?;
            context.check_cancelled()?;
            let Some((source, filter_status)) = next else {
                return self.complete_delivery(state, recorder, consumption, context);
            };
            self.deliver_input(
                declaration,
                state,
                source,
                filter_status,
                transport_bounds,
                owner,
                &mut recorder,
                consumption,
                context,
                consume,
            )?;
        }
    }

    fn acquire_batch(&self) -> Result<std::cell::RefMut<'_, ()>> {
        self.original_owner.try_borrow_mut().map_err(|_| {
            failed("nested input demand requires releasing the original source batch first")
        })
    }

    fn complete_delivery(
        &self,
        state: &SourceState,
        recorder: Option<replay::Recorder<'_, '_>>,
        consumption: Consumption,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let replay = recorder.map(|value| value.finish(context)).transpose()?;
        context.check_cancelled()?;
        self.finish_producer(state, replay, consumption)
    }

    /// The caller owns the next ordinal, replay and cancellation boundary.
    /// Readers can run ahead but never publish replay or run a consumer.
    #[allow(clippy::too_many_arguments)]
    fn deliver_input(
        &self,
        declaration: &Source,
        state: &SourceState,
        source: ResidentMemorySource,
        filter_status: SourceFilterSatisfaction,
        transport_bounds: bool,
        owner: std::cell::RefMut<'_, ()>,
        recorder: &mut Option<replay::Recorder<'_, '_>>,
        consumption: Consumption,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(SourceFilterSatisfaction, &ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let usage = state.usage.get();
        self.validate_input(declaration, &source, transport_bounds)?;
        let released = source.batch_release_witness()?;
        self.record_input(&source, context)?;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        let source = if !declaration.external()
            && (consumption == Consumption::Prefill || !usage.detach_before_consume)
            && let Some(recorder) = recorder.as_mut()
        {
            use replay::domain::Delivery;
            let mut copied = replay::CopyStats::default();
            let domain = state.domain.borrow();
            match recorder.admit_local(
                source,
                domain.as_deref(),
                &released,
                &mut copied,
                context,
            )? {
                Delivery::Raw(source) => source,
                Delivery::Empty => return state.advance(),
                Delivery::Held(array) => {
                    if copied.rows != 0 {
                        self.record_copied(&copied, context)?;
                    }
                    if consumption == Consumption::Query {
                        let _owner = state.lending_replay();
                        consume(filter_status, array)?;
                    }
                    drop(owner);
                    return state.advance();
                }
            }
        } else {
            source
        };
        let array = source.batch_array(context)?;
        if let Some(recorder) = recorder.as_mut() {
            let mut copied = replay::CopyStats::default();
            recorder.build(array, &mut copied, context)?;
            self.record_copied(&copied, context)?;
        }
        if consumption == Consumption::Query && usage.detach_before_consume {
            let detached = super::super::native_payload::detach_with_policy(
                array,
                super::super::native_payload::CopyPolicy::PreserveUnobserved,
                context,
            )?;
            {
                let mut report = self.report.borrow_mut();
                checked_add(&mut report.subquery_outer_batches_detached, 1)?;
                checked_add(&mut report.subquery_outer_rows_detached, array.len() as u64)?;
            }
            drop(source);
            verify_released(&released)?;
            drop(owner);
            consume(SourceFilterSatisfaction::default(), &detached)?;
        } else {
            let result = match consumption {
                Consumption::Query => consume(filter_status, array),
                Consumption::Prefill => Ok(()),
                Consumption::Validate => {
                    let mut report = self.report.borrow_mut();
                    checked_add(&mut report.subquery_validation_batches, 1)?;
                    checked_add(&mut report.subquery_validation_rows, array.len() as u64)
                }
            };
            drop(source);
            result?;
            verify_released(&released)?;
            drop(owner);
        }
        state.advance()
    }
}

pub(super) fn record_replay_capture(
    copied: &replay::CopyStats,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    use shardloom_core::native_io_decisions::{
        NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
    };
    if copied.buffer_bytes > 0 {
        context.record_capability_decision(
            NativeIoCapability::RepresentationRetention,
            NativeIoDecisionOutcome::Declined,
            NativeIoDecisionReason::RequiredRepresentationCopy,
            NativeIoObservedWork {
                input_rows: Some(copied.rows),
                copied_buffer_bytes: Some(copied.buffer_bytes),
                ..NativeIoObservedWork::default()
            },
        )?;
    }
    Ok(())
}

pub(super) fn verify_released(
    released: &std::sync::Weak<shardloom_exec::live_memory::MemoryLease>,
) -> Result<()> {
    if released.strong_count() != 0 {
        return Err(failed(
            "input aliases remain live after consumption; transfer private batches",
        ));
    }
    Ok(())
}

impl Input for Execution<'_, '_> {
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn metadata_aggregate(
        &self,
        index: usize,
        columns: &mut [crate::universal_format_io::demanded::IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        self.consume_metadata(index, columns, context)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn run_ranked(
        &self,
        index: usize,
        columns: &[String],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn RankedConsumer,
    ) -> Result<bool> {
        self.consume_ranked(index, columns, prefix, context, consume)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn with_execution(
        &self,
        run: &mut dyn for<'e, 'p, 'i> FnMut(&'e Execution<'p, 'i>) -> Result<()>,
    ) -> Result<()> {
        run(self)
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn delivering_resident_replay(&self, index: usize) -> bool {
        self.states
            .values
            .get(index)
            .is_some_and(|state| state.resident_delivery.get())
    }

    fn require_usage(&self, index: usize, usage: Usage) -> Result<()> {
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("streaming input source index is absent"))?;
        let mut current = state.usage.get();
        if state.started() {
            if usage.requires_replay() && !current.requires_replay() {
                return Err(failed(
                    "source reuse must be declared before its first input demand",
                ));
            }
            if !state.complete()
                && ((usage.detach_before_consume && !current.detach_before_consume)
                    || (usage.prefills() && !current.prefills()))
            {
                return Err(failed(
                    "nested streaming source roles must be declared before first input demand",
                ));
            }
        }
        current.extend(usage);
        state.usage.set(current);
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn run_with_probe_filters(
        &self,
        index: usize,
        mandatory_predicate: Option<(&shardloom_core::PredicateExpr, bool)>,
        probe_filters: &[super::super::native_relational_probe_filter::ProbeRuntimeFilter],
        residual_present: bool,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consume: &mut dyn FnMut(SourceFilterSatisfaction, &ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if (!probe_filters.is_empty() || mandatory_predicate.is_some())
            && let (Some(state), Some(declaration)) = (
                self.states.values.get(index),
                self.prepared.batch_sources.get(index),
            )
            && !state.started()
            && state.usage.get().admits_independent_read()
            && let Some(source) = &declaration.local
        {
            let dtype = declaration.schema.dtype();
            let empty = super::scan::empty_probe(dtype, residual_present, probe_filters);
            let runtime_pred = (!empty)
                .then(|| super::scan::admitted_runtime_predicate(probe_filters, dtype))
                .flatten();
            let has_membership = !empty
                && source.is_parquet()
                && source.max_rows().is_none()
                && probe_filters
                    .iter()
                    .any(|filter| filter.admitted_membership(dtype).is_some());
            let has_mandatory = !empty
                && source.is_parquet()
                && source.max_rows().is_none()
                && mandatory_predicate.is_some();
            if empty || runtime_pred.is_some() || has_membership || has_mandatory {
                context.check_cancelled()?;
                return self.run_producer_with_probe_state(
                    index,
                    mandatory_predicate.map(|(pred, complete)| (pred.clone(), complete)),
                    runtime_pred,
                    empty,
                    probe_filters,
                    residual_present,
                    context,
                    metrics,
                    Consumption::Query,
                    consume,
                );
            }
        }
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = (mandatory_predicate, probe_filters, residual_present);
        self.run(index, context, metrics, &mut |array| {
            consume(SourceFilterSatisfaction::default(), array)
        })
    }

    fn run(
        &self,
        index: usize,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        consume: &mut dyn FnMut(&ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("streaming input source index is absent"))?;
        let declaration = self
            .prepared
            .batch_sources
            .get(index)
            .ok_or_else(|| failed("streaming input declaration is absent"))?;
        context.check_cancelled()?;
        self.prefill_if_needed(index, state, context, metrics)?;
        if state.started() {
            self.consume_replay(state, declaration, context, metrics, consume)
        } else {
            self.run_producer(index, context, metrics, Consumption::Query, consume)
        }
    }

    fn completed(
        &self,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
    ) -> Result<ExecutedVortexBatchInput> {
        for (index, state) in self.states.values.iter().enumerate() {
            if !state.started() && state.usage.get().validate_if_unread {
                self.run_producer(index, context, metrics, Consumption::Validate, &mut |_| {
                    Ok(())
                })?;
            }
        }
        if self.states.values.is_empty() || self.states.values.iter().any(|state| !state.complete())
        {
            return Err(failed(
                "streaming input did not reach explicit end-of-input",
            ));
        }
        let mut report = self.report.borrow().clone();
        report.sources = self.states.values.len();
        report.end_of_input_observed = true;
        if report.payload_batches > 0 || report.rows > 0 || report.columnar_rows_decoded > 0 {
            report.source_workers = report.source_workers.max(1);
            report.operator_workers = report.operator_workers.max(1);
        }
        // Completed replay owners must not survive cleanup/certification.
        for state in &self.states.values {
            state
                .replay
                .try_borrow_mut()
                .map_err(|_| failed("streaming replay remains active at completion"))?
                .take();
        }
        Ok(report)
    }
}

impl VortexRelationalBatchInput<'_, '_> {
    /// Execute each finite input once and stage every admitted local destination.
    /// Multiple destinations retain the native result under the existing query
    /// memory/spill policy; publication follows input completion and certification.
    /// # Errors
    /// Propagates source, schema, resource, cancellation, adapter and commit failures.
    /// Late commit failures preserve already published complete targets.
    #[cfg(feature = "vortex-write")]
    pub fn write_many_controlled(
        self,
        targets: &[(
            std::path::PathBuf,
            super::super::VortexLocalPrimitiveRowExportFormat,
        )],
        overwrite: bool,
        cancellation: &CancellationToken,
    ) -> Result<super::WrittenVortexRelationalFanout> {
        self.prepared
            .write_many_with_input(targets, overwrite, cancellation, self.input)
    }

    /// Retain a complete native result after consuming the source exactly once.
    /// All retained output must fit the shared allocation. No row bridge occurs.
    /// # Errors
    /// Propagates input, schema, ownership, cancellation and resource failures.
    pub fn execute_native(
        self,
        cancellation: &CancellationToken,
    ) -> Result<super::ExecutedOwnedVortexRelational> {
        self.prepared
            .retain_complete_result(cancellation, Some(self.input), |_, _| Ok(()))
    }

    /// Deliver Arrow batches incrementally from the same admitted native query.
    /// Batches are provisional until source completion and final certification.
    /// # Errors
    /// Propagates input, consumer, conversion, cancellation and resource failures.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn for_each_arrow_batch(
        self,
        cancellation: &CancellationToken,
        consume: impl FnMut(arrow_array::RecordBatch) -> Result<()>,
    ) -> Result<super::ExecutedVortexArrowRelational> {
        self.prepared
            .for_each_arrow_batch_with_input(cancellation, Some(self.input), consume)
    }

    /// Preserve ordinary source demand when an output window was requested.
    /// Actual batch sources are excluded by the prepared-plan policy.
    /// # Errors
    /// Propagates input, policy, consumer, cancellation and resource failures.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn for_each_arrow_batch_with_output_window(
        self,
        cancellation: &CancellationToken,
        requested: impl FnOnce() -> bool,
        initialize: impl FnOnce(Option<super::OutputCreditWindow>) -> Result<()>,
        consume: impl FnMut(arrow_array::RecordBatch) -> Result<()>,
    ) -> Result<super::ExecutedVortexArrowRelational> {
        self.prepared
            .for_each_arrow_batch_with_input_and_output_window(
                cancellation,
                Some(self.input),
                requested,
                initialize,
                consume,
            )
    }

    /// Deliver independently owned native batches; success requires source end.
    /// # Errors
    /// Propagates input, consumer, cancellation, schema and resource failures.
    pub fn for_each_batch(
        self,
        cancellation: &CancellationToken,
        consume: impl FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.prepared.for_each_batch_with_input(
            cancellation,
            BATCH_ROWS,
            super::FileScanBatching::Native,
            Some(self.input),
            consume,
        )
    }

    /// Materialize bounded JSON batches through the same native operation.
    /// # Errors
    /// Rejects invalid delivery bounds and propagates every execution failure.
    pub fn for_each_json_batch(
        self,
        cancellation: &CancellationToken,
        batch_rows: usize,
        max_batch_bytes: usize,
        consume: impl FnMut(super::super::collect::SerializedVortexResultBatch) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.prepared.for_each_json_batch_with_input(
            cancellation,
            batch_rows,
            max_batch_bytes,
            Some(self.input),
            consume,
        )
    }

    /// Materialize bounded binary Arrow IPC stream batches through the same native operation.
    /// # Errors
    /// Rejects invalid delivery bounds, unsupported Arrow schemas, cancellation, and failures.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn for_each_arrow_ipc_batch(
        self,
        cancellation: &CancellationToken,
        batch_rows: usize,
        max_batch_bytes: usize,
        consume: impl FnMut(crate::resident_session::SerializedArrowIpcBatch) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.prepared.for_each_arrow_ipc_batch_with_input(
            cancellation,
            batch_rows,
            max_batch_bytes,
            Some(self.input),
            consume,
        )
    }

    /// Collect a small complete result, after observing all source input.
    /// # Errors
    /// Rejects output above 65,536 rows or 8 MiB and every execution failure.
    pub fn collect_jsonl(
        self,
        cancellation: &CancellationToken,
    ) -> Result<CollectedVortexRelational> {
        self.prepared
            .collect_jsonl_with_input(cancellation, Some(self.input))
    }

    /// Publish one admitted local output only after input and sink completion.
    /// # Errors
    /// Propagates schema, destination, cancellation, input and sink failures.
    #[cfg(feature = "vortex-write")]
    pub fn write_controlled(
        self,
        path: &std::path::Path,
        format: super::super::VortexLocalPrimitiveRowExportFormat,
        overwrite: bool,
        cancellation: &CancellationToken,
    ) -> Result<super::WrittenVortexRelational> {
        self.prepared
            .write_with_input(path, format, overwrite, cancellation, Some(self.input))
    }
}

/// Check the complete lowered shape before any binding that could execute rows.
pub(super) fn classify(
    plan: &VortexRelationalPlan,
    uri: &shardloom_core::DatasetUri,
) -> Result<Usage> {
    let usage = source_usage(plan, uri, 0, false, false)?.usage;
    if usage.uses == 0 {
        Err(failed(
            "streaming plan does not use its declared batch source",
        ))
    } else {
        Ok(usage)
    }
}

/// Dynamic lowering binds native subtrees separately. Resolved relations no
/// longer contain source scans; execution-scoped ownership checks protect those
/// references and final completion checks every declared source.
pub(super) fn classify_dynamic(
    plan: &VortexRelationalPlan,
    uri: &shardloom_core::DatasetUri,
    outer_scope: bool,
) -> Result<Usage> {
    Ok(source_usage(plan, uri, 0, true, outer_scope)?.usage)
}

/// Transient evidence used only while inspecting a static declaration.
/// A completed materialization owns its result before a consumer can read
/// the first row. Multiple references to that very definition can therefore
/// share one producer pass. Independent definitions may contain equal scans.
#[derive(Default)]
struct Reads<'a> {
    usage: Usage,
    owner: Option<&'a std::sync::Arc<VortexRelationalPlan>>,
}

impl Reads<'_> {
    fn raw(usage: Usage) -> Self {
        Self { usage, owner: None }
    }

    fn same_owner(&self, other: &Self) -> bool {
        matches!((self.owner, other.owner), (Some(a), Some(b)) if std::sync::Arc::ptr_eq(a, b))
    }

    fn combine(self, other: Self) -> Self {
        if self.usage.uses == 0 {
            return other;
        }
        if other.usage.uses == 0 || self.same_owner(&other) {
            return self;
        }
        Self::raw(self.usage.combine(other.usage))
    }
}

#[allow(clippy::too_many_lines)] // Keep the exhaustive plan variants under one source-replay admission rule.
fn source_usage<'a>(
    plan: &'a VortexRelationalPlan,
    uri: &shardloom_core::DatasetUri,
    depth: usize,
    dynamic: bool,
    outer_scope: bool,
) -> Result<Reads<'a>> {
    if depth > 24 {
        return Err(failed("recursive streaming plan exceeds 24 levels"));
    }
    let operator = match plan {
        VortexRelationalPlan::Input(_) => "unbound declaration input",
        VortexRelationalPlan::Materialized(input) => {
            let mut reads = source_usage(input, uri, depth + 1, dynamic, outer_scope)?;
            if !dynamic && !outer_scope && reads.usage.admits_independent_read() {
                reads.owner = Some(input);
            }
            return Ok(reads);
        }
        VortexRelationalPlan::Recursive(recursive) => {
            let anchor =
                source_usage(&recursive.anchor, uri, depth + 1, dynamic, outer_scope)?.usage;
            let mut step =
                source_usage(&recursive.step, uri, depth + 1, dynamic, outer_scope)?.usage;
            if step.uses > 0 {
                step.replay = step.replay.max(ReplayRequirement::Record);
                if anchor.uses == 0 {
                    step.validate_if_unread = true;
                }
            }
            let shared = anchor.uses > 0 && step.uses > 0;
            let mut usage = anchor.combine(step);
            if shared {
                // Detach a shared producer before anchor consumption so later
                // frontier iterations never reopen it while it is active.
                usage.replay = usage.replay.max(ReplayRequirement::Prefill);
            }
            return Ok(Reads::raw(usage));
        }
        VortexRelationalPlan::RecursiveInput(_) => return Ok(Reads::default()),
        VortexRelationalPlan::Scan(scan) => {
            return Ok(Reads::raw(Usage {
                uses: usize::from(&scan.source_uri == uri),
                ..Usage::default()
            }));
        }
        VortexRelationalPlan::Project(project) => {
            return source_usage(&project.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Filter(filter) => {
            return source_usage(&filter.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Sort(sort) => {
            return source_usage(&sort.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Limit(limit) => {
            return source_usage(&limit.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Pipeline(pipeline) => {
            return source_usage(&pipeline.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Aggregate(aggregate) => {
            return source_usage(&aggregate.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Window(window) => {
            return source_usage(&window.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::GapFill(fill) => {
            // The existing sort consumes its finite source exactly once. Grid
            // expansion reads owned sorted batches and never reopens the source.
            return source_usage(&fill.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Join(join) => {
            let left = source_usage(&join.left, uri, depth + 1, dynamic, outer_scope)?;
            let right = source_usage(&join.right, uri, depth + 1, dynamic, outer_scope)?;
            return Ok(left.combine(right));
        }
        VortexRelationalPlan::AsOfJoin(join) => {
            let left = source_usage(&join.left, uri, depth + 1, dynamic, outer_scope)?;
            let right = source_usage(&join.right, uri, depth + 1, dynamic, outer_scope)?;
            return Ok(left.combine(right));
        }
        VortexRelationalPlan::Set(set) => {
            let left = source_usage(&set.left, uri, depth + 1, dynamic, outer_scope)?;
            let right = source_usage(&set.right, uri, depth + 1, dynamic, outer_scope)?;
            return Ok(left.combine(right));
        }
        VortexRelationalPlan::Subquery(query) | VortexRelationalPlan::CorrelatedSubquery(query) => {
            let parameterized = matches!(plan, VortexRelationalPlan::CorrelatedSubquery(_));
            let conditional = parameterized
                || query.evaluation_guard.is_some()
                || matches!(
                    query.kind,
                    crate::relational_query::VortexRelationalSubqueryKind::Scalar
                );
            let input = source_usage(&query.input, uri, depth + 1, dynamic, outer_scope)?;
            let inner = source_usage(
                &query.relation,
                uri,
                depth + 1,
                dynamic,
                outer_scope || parameterized,
            )?;
            if !parameterized && input.same_owner(&inner) {
                // The outer producer has reached end-of-input before an
                // inner read can start. Its aliases read the retained value.
                return Ok(input);
            }
            let (mut input, mut inner) = (input.usage, inner.usage);
            if conditional {
                input.detach_before_consume |= input.uses > 0;
                inner.validate_if_unread |= inner.uses > 0;
            }
            if parameterized && inner.uses > 0 {
                inner.replay = inner.replay.max(ReplayRequirement::Record);
            }
            // The producer cannot be reopened or replayed while its original
            // scan is active. Complete shared raw input before either query read.
            let shared = input.uses > 0 && inner.uses > 0;
            let mut usage = input.combine(inner);
            if shared {
                usage.replay = ReplayRequirement::Prefill;
            }
            return Ok(Reads::raw(usage));
        }
        VortexRelationalPlan::Outer if outer_scope => return Ok(Reads::default()),
        VortexRelationalPlan::Outer => "correlated source",
        VortexRelationalPlan::Unary(unary)
            if super::super::prepared_unary::supports(unary.request.kind)
                && (dynamic
                    || unary.request.kind != super::VortexQueryPrimitiveKind::PivotRows) =>
        {
            // Existing unary state consumes finite native batches. Pivot still
            // requires execution-time schema discovery through the dynamic path.
            return source_usage(&unary.input, uri, depth + 1, dynamic, outer_scope);
        }
        VortexRelationalPlan::Unary(_) => "unary stateful operator",
        VortexRelationalPlan::ExecutionResult(_) if dynamic => return Ok(Reads::default()),
        VortexRelationalPlan::DeferredSubquery(reference) if dynamic => {
            if let Some(sources) = &reference.sources {
                return Ok(Reads::raw(Usage {
                    uses: usize::from(sources.contains(uri)),
                    ..Usage::default()
                }));
            }
            "dynamic schema"
        }
        VortexRelationalPlan::ExecutionResult(_) | VortexRelationalPlan::DeferredSubquery(_) => {
            "dynamic schema"
        }
    };
    Err(failed(&format!(
        "streaming input does not admit {operator}; choose explicit resident mode"
    )))
}

fn checked_add(total: &mut u64, value: u64) -> Result<()> {
    *total = total
        .checked_add(value)
        .ok_or_else(|| failed("input completion counter overflow"))?;
    Ok(())
}

pub(super) fn failed(reason: &str) -> shardloom_core::ShardLoomError {
    shardloom_core::ShardLoomError::InvalidOperation(format!(
        "SL-NATIVE-BATCH: {reason}; no fallback execution was attempted"
    ))
}
