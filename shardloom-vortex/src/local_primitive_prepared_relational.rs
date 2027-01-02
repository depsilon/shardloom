//! Prepared native relational trees sharing one resource and source admission.

#[cfg(test)]
use super::native_relational_join_cost::{self as join_cost, Phase as JoinPhase};
#[cfg(all(test, feature = "vortex-write"))]
use super::result_batch;
use super::{
    LocalVortexScanPlan, MaterializedPredicateEvaluator, VortexLocalPrimitiveExecutionPolicy,
    VortexQueryPrimitiveKind, VortexQueryPrimitiveRequest,
    native_capacity::ReservedVec,
    native_local_selection::LocalSelection,
    native_payload::detach as detach_batch,
    native_relational_aggregate,
    native_relational_batch::{failed, take_column},
    native_relational_expression, native_relational_join, native_relational_probe_filter,
    native_relational_set::RowSet,
    native_relational_sort, native_relational_subquery, native_relational_window,
    prepared_unary::{BoundUnary, CompletedPivot, PivotSpillReport},
    vortex_error,
};
use crate::{
    relational_query::{VortexRelationalPlan, VortexRelationalSetKind as SetKind},
    resident_memory_source::{PreparedMemoryProjection, ResidentMemorySource},
    resident_session::{
        NativeExecutionContext, OwnedVortexResultBatch, PreparedVortexSource,
        ResidentSessionSnapshot, ResidentVortexSession,
    },
};
use shardloom_core::{NativeIoCertificate, Result};
use shardloom_exec::{
    compute_pool::CancellationToken,
    live_memory::{Budgeted, MemoryLease},
};
use std::{
    cell::{Cell, RefCell},
    path::PathBuf,
};
use vortex::array::VortexSessionExecute as _;
use vortex::array::{
    ArrayRef,
    arrays::StructArray,
    dtype::{DType, FieldNames, Nullability},
    validity::Validity,
};

#[path = "local_primitive_relational_application.rs"]
mod application;
#[path = "local_primitive_relational_batch_input.rs"]
mod batch_input;
#[path = "local_primitive_relational_bind.rs"]
mod bind;
#[path = "local_primitive_relational_grouping.rs"]
mod grouping;
#[path = "local_primitive_relational_join_aggregate.rs"]
mod join_aggregate;
#[path = "local_primitive_relational_join_probe.rs"]
mod join_probe;
#[path = "local_primitive_relational_batch_replay.rs"]
mod replay;
#[path = "local_primitive_relational_request_plan.rs"]
pub(super) mod request_plan;
#[path = "local_primitive_relational_retained.rs"]
mod retained;
pub use batch_input::{
    ExecutedVortexBatchInput, TableSnapshotReadReport, VortexRelationalBatchInput,
};
pub use bind::validate_memory_source_uri;
pub(super) use bind::{
    arithmetic_dtype as scalar_arithmetic_dtype, literal_dtype as scalar_literal_dtype,
};
#[path = "local_primitive_relational_dynamic.rs"]
mod dynamic;
pub use dynamic::{
    prepare_relational_with_dynamic_inputs, prepare_relational_with_dynamic_inputs_in_session,
    prepare_relational_with_dynamic_inputs_in_session_controlled,
    prepare_relational_with_dynamic_schema,
};
#[path = "local_primitive_relational_correlated.rs"]
mod correlated;
#[path = "local_primitive_relational_cyclic_exists.rs"]
mod cyclic_exists;
#[path = "local_primitive_relational_group_completion.rs"]
mod group_completion;
#[path = "local_primitive_relational_group_domain.rs"]
mod group_domain;
#[path = "local_primitive_relational_join_stage.rs"]
mod join_stage;
#[path = "local_primitive_relational_join_witnesses.rs"]
mod join_witnesses;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_metadata_count.rs"]
mod metadata_count;
#[path = "local_primitive_native_pipeline.rs"]
mod native_pipeline;
#[path = "local_primitive_relational_observation.rs"]
mod observation;
#[cfg(feature = "native-plan-observation")]
#[path = "local_primitive_native_plan_observation.rs"]
mod plan_observation;
#[path = "local_primitive_relational_probe_domain.rs"]
mod probe_domain;
#[path = "local_primitive_relational_provider.rs"]
mod provider;
#[path = "local_primitive_relational_ranges.rs"]
pub(crate) mod ranges;
#[path = "local_primitive_relational_ranked.rs"]
pub(crate) mod ranked;
#[path = "local_primitive_relational_report.rs"]
mod report;
#[path = "local_primitive_relational_sample_preparation.rs"]
mod sample_preparation;
#[path = "local_primitive_relational_scan.rs"]
mod scan;
#[path = "local_primitive_relational_scan_parallel.rs"]
mod scan_parallel;
#[path = "local_primitive_relational_source_path.rs"]
mod source_path;
#[path = "local_primitive_relational_transform.rs"]
mod transform;

#[path = "local_primitive_relational_payload_policy.rs"]
mod payload_policy;
#[path = "local_primitive_relational_writer.rs"]
mod writer;
#[cfg(feature = "vortex-write")]
pub use writer::{
    VortexRelationalOutputReplay, WrittenVortexRelational, WrittenVortexRelationalFanout,
};
#[cfg(feature = "vortex-write")]
#[path = "local_primitive_relational_spill_policy.rs"]
mod spill_policy;
#[cfg(feature = "vortex-write")]
use spill_policy::BoundSpill;
#[cfg(feature = "vortex-write")]
#[path = "local_primitive_produced_fanout.rs"]
mod produced_fanout;
#[cfg(feature = "vortex-write")]
pub use produced_fanout::{WrittenNativeProducedFanout, write_produced_many_controlled};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_arrow.rs"]
mod arrow;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub use arrow::ExecutedVortexArrowRelational;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_credit_window.rs"]
mod credit_window;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub use credit_window::{OutputConsumer, OutputCreditWindow};
#[cfg(all(test, feature = "vortex-write"))]
#[path = "local_primitive_relational_tests.rs"]
mod tests;

const BATCH_ROWS: usize = 2048;

/// The report and certificate describe the same execution as delivered batches.
pub struct ExecutedVortexRelational {
    /// Actual action-local retention and recursive frontier work.
    pub composition: crate::relational_query::VortexRelationalCompositionReport,
    /// Caller-selected maximum recursive-term evaluations per relation.
    pub recursion_limit: shardloom_core::RecursionLimit,
    /// Complete metrics from this execution. A writer exposes them only after
    /// successful publication; failed actions never return a completed report.
    pub observations: Vec<CompletedVortexRelationalObservation>,
    _observation_metadata: Option<MemoryLease>,
    _pipeline_metadata: [Option<MemoryLease>; 4],
    _file_scan_metadata: Option<MemoryLease>,
    /// A primitive report only when one file kernel produced the entire result.
    /// Composed plans, projections, memory and streaming inputs use the complete
    /// pipeline certificate; nested kernels contribute their own evidence there.
    pub primitive_execution: Option<super::VortexLocalPrimitiveExecutionReport>,
    pub(super) unary_completion: Option<super::prepared_unary::Completion>,
    /// Legacy field retained for report compatibility. Identifies the unified
    /// native operator pipeline; it is not a performance attribution.
    pub provider_selection_reason: &'static str,
    pub resources: shardloom_core::ExecutionResources,
    /// Immutable semantics selected by the owner of this execution.
    pub float_policy: shardloom_core::FloatPolicy,
    pub output_rows: u64,
    pub output_batches: u64,
    pub max_output_batch_rows: usize,
    pub output_buffer_bytes: u64,
    pub scan_rows_delivered: u64,
    pub scan_batches: u64,
    pub prepared_sources: usize,
    /// Held file sources for this plan, excluding memory and batch inputs.
    /// Session-lifetime open counters may include unrelated earlier plans.
    pub prepared_file_sources: usize,
    /// Data-dependent declarations are lowered afresh inside this execution.
    pub schema_binding_deferred: bool,
    pub dynamic_schema_stages: u64,
    /// Sparse pivots executed through complete-state native replacement runs.
    pub spilled_pivot_stages: u64,
    pub spilled_pivot_input_rows: u64,
    /// Distinct indices and cells before the output limit, summed across stages.
    pub spilled_pivot_index_rows: u64,
    pub spilled_pivot_domains: u64,
    pub spilled_pivot_cells: u64,
    /// Native blocks loaded by online, margin and output lookups; excludes merge scans.
    pub spilled_pivot_lookup_blocks: u64,
    /// Actual held-reader opens, including completion and output reopenings.
    pub spilled_pivot_reader_opens: u64,
    /// General aggregate nodes executed through the explicit native spill strategy.
    pub ordered_aggregate_stages: u64,
    /// Rows consumed by those aggregate nodes, summed across composed stages.
    pub ordered_aggregate_input_rows: u64,
    /// Additional nonnull distinct records, with duplicate measure aliases shared.
    pub ordered_aggregate_distinct_rows: u64,
    /// Nonnull native sorted-value records serving exact quantiles; shared levels reuse records.
    /// Records shared with DISTINCT are counted by both semantic counters; counters are not
    /// disjoint physical row or byte totals.
    pub ordered_aggregate_quantile_rows: u64,
    /// Distinct set nodes using the bounded native ordering strategy.
    pub ordered_set_stages: u64,
    pub ordered_set_input_rows: u64,
    /// Complete null-equal key groups across both source sides.
    pub ordered_set_groups: u64,
    pub ordered_set_output_rows: u64,
    /// Unary membership nodes using a pressure-capable native strategy. Actual
    /// file activity remains in `spill`; small instances can stay resident.
    pub spillable_unary_membership_stages: u64,
    /// Rows delivered to these nodes, including an unevaluated drained suffix.
    pub spillable_unary_input_rows: u64,
    /// Passing keys actually observed, excluding the drained prefix-limit suffix.
    pub spillable_unary_observed_rows: u64,
    /// Exact distinct keys among the observed rows, summed across these nodes.
    pub spillable_unary_groups: u64,
    /// Requested prefix identities retained for future-dependent duplicate masks.
    pub spillable_unary_identity_rows: u64,
    /// Rows emitted by these nodes before downstream consumption.
    pub spillable_unary_output_rows: u64,
    /// Replacement-state blocks loaded for lookup and final state traversal.
    pub spillable_unary_lookup_blocks: u64,
    /// Replacement-state readers opened; excludes identity/output ordering I/O.
    pub spillable_unary_reader_opens: u64,
    /// Sampling nodes admitted to the finite native population strategy.
    /// Actual file activity remains in `spill`; small populations stay resident.
    pub spillable_sampling_stages: u64,
    pub spillable_sampling_input_rows: u64,
    /// Passing rows retained logically across resident buffers and native runs.
    pub spillable_sampling_population_rows: u64,
    pub spillable_sampling_output_rows: u64,
    /// Replacement draws, including repeated selected rows.
    pub spillable_sampling_replacement_draws: u64,
    /// Positional blocks loaded for replacement; excludes ordering merge scans.
    pub spillable_sampling_lookup_blocks: u64,
    /// Completed predicate inner builds using the native spill-capable strategy.
    /// Each selected parameter can build one instance; small key sets stay resident.
    pub spillable_subquery_stages: u64,
    /// Completed predicate inner populations retained in an actual native run.
    /// Excludes source replay, inner operators and output replay spill.
    pub spilled_subquery_stages: u64,
    pub spillable_subquery_input_rows: u64,
    /// Rows retained after complete key validation and null-correlation exclusion.
    pub spillable_subquery_indexed_rows: u64,
    /// Selected outer rows evaluated against those completed inner builds.
    pub spillable_subquery_probe_rows: u64,
    /// Exact-correlation candidate visits, including complete-key hash collisions.
    pub spillable_subquery_candidate_rows: u64,
    /// Positional blocks loaded; excludes source replay and ordering merge scans.
    pub spillable_subquery_lookup_blocks: u64,
    /// Join nodes executed through the explicit ordered native spill strategy.
    pub ordered_join_stages: u64,
    pub ordered_join_build_rows: u64,
    pub ordered_join_probe_rows: u64,
    /// Exact-key candidates before ON, including evaluated semi/anti batches.
    pub ordered_join_candidate_rows: u64,
    /// Right/Full matched positions recorded before adjacent deduplication.
    pub ordered_join_match_records: u64,
    /// Bounded lookup blocks loaded, including resident and native-run blocks.
    pub ordered_join_lookup_blocks: u64,
    /// Analytic window nodes using the explicit bounded native spill strategy.
    pub ordered_window_stages: u64,
    pub ordered_window_input_rows: u64,
    pub ordered_window_groups: u64,
    pub ordered_window_partitions: u64,
    /// Peer starts and partition-end sentinels written to native ordinal records.
    pub ordered_window_peer_records: u64,
    /// Frame bounds recorded for exact DISTINCT and extrema evaluation.
    pub ordered_window_bounds_rows: u64,
    pub ordered_window_distinct_intervals: u64,
    pub ordered_window_distinct_events: u64,
    pub ordered_window_extrema_summary_rows: u64,
    /// Bounded key, summary and result blocks loaded by native window lookups.
    pub ordered_window_lookup_blocks: u64,
    pub output_columns: Vec<String>,
    // Only terminal writers retain this. Collection and streaming have their
    // own typed owners and must not serialize their schema a second time.
    written_schema: Option<std::sync::Arc<Budgeted<String>>>,
    pub source_workers: u64,
    pub operator_workers: u64,
    /// Physical decoder work inside upstream providers is not measured here.
    pub bytes_decoded: Option<u64>,
    pub native_io_certificate: NativeIoCertificate,
    /// Cumulative observations of the shared session, not per-plan counters.
    pub runtime: ResidentSessionSnapshot,
    pub spill: Option<crate::relational_query::VortexRelationalSpillReport>,
    /// Present only after a streaming source's explicit end-of-input was observed.
    pub input: Option<ExecutedVortexBatchInput>,
    _metadata: MemoryLease,
}

impl ExecutedVortexRelational {
    /// Logical output schema resolved by the producer for a completed write.
    /// It describes the rows handed to the sink, even for dynamic or empty results.
    #[must_use]
    pub fn written_schema_json(&self) -> Option<&str> {
        self.written_schema
            .as_ref()
            .map(|schema| schema.value().as_str())
    }

    // A producer may return before its sink flushes buffered arrays or copies
    // file-backed object payloads. Only the terminal owner can close the shared
    // I/O scope and detach the completed scan evidence.
    #[allow(clippy::used_underscore_binding)] // Install the retained credit only after terminal completion.
    fn finish_file_evidence(mut self, context: &NativeExecutionContext<'_>) -> Result<Self> {
        self._file_scan_metadata =
            context.finish_file_certificate(&mut self.native_io_certificate)?;
        Ok(self)
    }
}

/// One explicitly named plan-position observation with the exact native schema.
pub struct CompletedVortexRelationalObservation {
    pub name: String,
    pub result_jsonl: Budgeted<String>,
    pub result_schema_json: Budgeted<String>,
    _metadata: MemoryLease,
}

/// Complete small collection; streaming delivery has an independent row bound.
pub struct CollectedVortexRelational {
    pub timing: super::query_timing::QueryTiming,
    pub execution: ExecutedVortexRelational,
    pub result_jsonl: Budgeted<String>,
    pub result_schema_json: Budgeted<String>,
}

pub struct ExecutedOwnedVortexRelational {
    pub execution: ExecutedVortexRelational,
    pub result: OwnedVortexResultBatch,
}

impl ExecutedOwnedVortexRelational {
    pub(super) fn into_projection_result(self) -> OwnedVortexResultBatch {
        let ExecutedVortexRelational {
            native_io_certificate,
            _file_scan_metadata: metadata,
            ..
        } = self.execution;
        self.result
            .with_file_scan_evidence(native_io_certificate.file_scans, metadata)
    }
}

impl ExecutedVortexRelational {
    /// Admitted state of a root unary operation, when one produced this result.
    #[must_use]
    pub fn unary_state_budget(&self) -> Option<&super::VortexLocalPrimitiveStateBudgetReport> {
        self.unary_completion
            .as_ref()
            .map(|completed| &completed.state)
    }

    /// The legacy projection API returns the certificate alongside its JSON
    /// schema. Move the evidence leases with that result on report teardown.
    pub(super) fn into_collected_rows(
        self,
        values_json: Budgeted<String>,
        schema: Budgeted<String>,
        source_order_limit: Option<usize>,
        timing: super::query_timing::QueryTiming,
        runtime: ResidentSessionSnapshot,
    ) -> Result<super::collect::CollectedVortexRows> {
        let Self {
            output_columns,
            output_rows,
            mut native_io_certificate,
            _metadata: mut metadata,
            _file_scan_metadata: scan,
            _pipeline_metadata: pipeline,
            ..
        } = self;
        let (schema, mut ownership) = schema.into_parts();
        ownership.absorb(&mut metadata)?;
        for mut lease in pipeline.into_iter().flatten().chain(scan) {
            ownership.absorb(&mut lease)?;
        }
        super::collect::certify_json_delivery(
            &mut native_io_certificate,
            output_rows,
            super::collect::JsonDelivery::Array,
        )?;
        Ok(super::collect::CollectedVortexRows {
            timing: Some(timing),
            rows: output_rows,
            projected_columns: output_columns,
            source_order_limit,
            values_json,
            result_schema_json: Budgeted::new(schema, ownership),
            runtime,
            native_io_certificate,
        })
    }
}

/// Only a root primitive can expose a specialized public row encoding.
/// Never infer this from the name of a projected column or an inner limit.
#[derive(Clone, Copy)]
enum PrimitiveDelivery {
    CountAll,
    CountWhere,
    Projection { source_order_limit: Option<usize> },
}

impl PrimitiveDelivery {
    fn for_request(request: &VortexQueryPrimitiveRequest) -> Option<Self> {
        use VortexQueryPrimitiveKind as Kind;
        match request.kind {
            Kind::CountAll => Some(Self::CountAll),
            Kind::CountWhere => Some(Self::CountWhere),
            Kind::ProjectColumns | Kind::FilterPredicate | Kind::FilterAndProject => {
                Some(Self::Projection {
                    source_order_limit: request.source_order_limit,
                })
            }
            _ => None,
        }
    }
}

/// Source identities and schemas are retained; operator populations are fresh.
/// An admitted immutable sampling root may retain credited scalar calibration.
pub struct PreparedVortexRelational {
    session: ResidentVortexSession,
    primitive_delivery: Option<PrimitiveDelivery>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    metadata_count_required: bool,
    sources: Vec<PreparedVortexSource>,
    repeated_files: Vec<usize>,
    memory_sources: Vec<(shardloom_core::DatasetUri, ResidentMemorySource)>,
    #[cfg(feature = "vortex-write")]
    owned_array_sources: Vec<(
        shardloom_core::DatasetUri,
        crate::owned_array_source::OwnedArraySource,
    )>,
    batch_sources: Vec<batch_input::Source>,
    source_paths: Vec<PathBuf>,
    root: PreparedRoot,
    policy: VortexLocalPrimitiveExecutionPolicy,
    #[cfg(feature = "native-plan-observation")]
    product_search: crate::native_physical_observation::ProductSearch,
    binding_metadata: MemoryLease,
    #[cfg(feature = "vortex-write")]
    spill: Option<BoundSpill>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    preparation_sources:
        Vec<std::sync::Arc<crate::prepared_source_binding::LocalPreparationIdentity>>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    _preparation_metadata: Option<MemoryLease>,
}

type DynamicLowerer =
    dyn Fn(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan> + Send;

enum PreparedRoot {
    Bound(Box<Node>),
    Dynamic(Box<DynamicLowerer>),
}

enum SubqueryRelation {
    Bound(Box<Node>),
    Dynamic(DeferredRelation),
}

struct DeferredRelation {
    lower: Box<DynamicLowerer>,
    source_scope: Option<std::sync::Arc<[bind::SourceIndex]>>,
    source_metadata: Option<std::sync::Arc<MemoryLease>>,
}

struct Node {
    fields: Vec<(String, DType)>,
    kind: NodeKind,
}

impl Node {
    /// Completion boundaries remain observable even when a consumer requests
    /// zero rows. In particular, a LIMIT cannot certify a partial fixpoint or
    /// hide validation of an explicitly retained definition.
    fn requires_completion(&self) -> bool {
        match self.semantic_kind() {
            NodeKind::Pipeline { input, stages } => {
                stages.iter().any(|stage| stage.kind.requires_completion())
                    || input.requires_completion()
            }
            NodeKind::Project { input, .. }
            | NodeKind::Filter { input, .. }
            | NodeKind::Sort { input, .. }
            | NodeKind::Limit { input, .. }
            | NodeKind::Aggregate { input, .. }
            | NodeKind::Window { input, .. }
            | NodeKind::GapFill { input, .. }
            | NodeKind::Unary { input, .. } => input.requires_completion(),
            NodeKind::Join { left, right, .. } | NodeKind::Set { left, right, .. } => {
                left.requires_completion() || right.requires_completion()
            }
            NodeKind::Subquery {
                input, relation, ..
            } => {
                input.requires_completion()
                    || matches!(relation, SubqueryRelation::Bound(relation) if relation.requires_completion())
            }
            NodeKind::Unadmitted
            | NodeKind::FileKernel(_)
            | NodeKind::Retained(_)
            | NodeKind::Recursive { .. } => true,
            NodeKind::Scan { .. }
            | NodeKind::Outer
            | NodeKind::RecursiveInput(_)
            | NodeKind::CompletedPivot { .. } => false,
        }
    }

    /// Propagate only conservative bounds from already held metadata. An
    /// overflowing or unknown bound stays unknown; no input is sampled/replayed.
    fn upper_rows(&self, sources: &[PreparedVortexSource]) -> Option<u64> {
        use crate::relational_query::VortexRelationalJoinKind as JoinKind;
        match self.semantic_kind() {
            NodeKind::Unadmitted | NodeKind::FileKernel(_) => None,
            NodeKind::CompletedPivot { rows, .. } => Some(*rows as u64),
            NodeKind::Retained(binding) => binding.upper_rows(sources),
            // Row expansion is not bounded by source cardinality.
            NodeKind::GapFill { .. } | NodeKind::Recursive { .. } | NodeKind::RecursiveInput(_) => {
                None
            }
            NodeKind::Outer => Some(1),
            NodeKind::Scan { source, .. } => match source {
                ScanSource::File(index) => Some(sources[*index].file().row_count()),
                ScanSource::Memory(projection) => Some(projection.source_rows() as u64),
                #[cfg(feature = "vortex-write")]
                ScanSource::OwnedArray { rows, .. } => Some(*rows),
                ScanSource::Batch { .. } => None,
            },
            NodeKind::Project { input, .. }
            | NodeKind::Filter { input, .. }
            | NodeKind::Sort { input, .. }
            | NodeKind::Window { input, .. }
            | NodeKind::Subquery { input, .. } => input.upper_rows(sources),
            NodeKind::Unary { input, operation } => {
                operation.upper_output_rows(input.upper_rows(sources))
            }
            NodeKind::Aggregate {
                input,
                spec,
                expansion,
                ..
            } => {
                if let Some(expansion) = expansion {
                    expansion.upper_rows(input.upper_rows(sources))
                } else if spec.groups.is_empty() {
                    Some(1)
                } else {
                    input.upper_rows(sources)
                }
            }
            NodeKind::Limit {
                input,
                offset,
                count,
            } => Some(input.upper_rows(sources).map_or(*count as u64, |rows| {
                rows.saturating_sub(*offset as u64).min(*count as u64)
            })),
            NodeKind::Pipeline { input, stages } => {
                let mut rows = input.upper_rows(sources);
                for stage in stages {
                    if let PipelineKind::Limit { offset, count } = stage.kind {
                        rows = Some(rows.map_or(count as u64, |rows| {
                            rows.saturating_sub(offset as u64).min(count as u64)
                        }));
                    }
                }
                rows
            }
            NodeKind::Set {
                left, right, kind, ..
            } => match kind {
                SetKind::UnionAll | SetKind::UnionDistinct => left
                    .upper_rows(sources)?
                    .checked_add(right.upper_rows(sources)?),
                SetKind::Except => left.upper_rows(sources),
                SetKind::Intersect => match (left.upper_rows(sources), right.upper_rows(sources)) {
                    (Some(left), Some(right)) => Some(left.min(right)),
                    (left, right) => left.or(right),
                },
            },
            NodeKind::Join { left, right, spec } => {
                if spec.asof.is_some()
                    || matches!(spec.kind, JoinKind::LeftSemi | JoinKind::LeftAnti)
                {
                    return left.upper_rows(sources);
                }
                let left = left.upper_rows(sources)?;
                let right = right.upper_rows(sources)?;
                match spec.kind {
                    JoinKind::Inner | JoinKind::Cross => left.checked_mul(right),
                    JoinKind::Left => left.checked_mul(right.max(1)),
                    JoinKind::Right => left.max(1).checked_mul(right),
                    JoinKind::Full => left
                        .checked_mul(right)?
                        .checked_add(left)?
                        .checked_add(right),
                    JoinKind::LeftSemi | JoinKind::LeftAnti => Some(left),
                }
            }
        }
    }
}

enum ScanSource {
    File(usize),
    Memory(Box<PreparedMemoryProjection>),
    #[cfg(feature = "vortex-write")]
    OwnedArray {
        index: usize,
        rows: u64,
    },
    Batch {
        index: usize,
        projection: std::sync::Arc<PreparedMemoryProjection>,
    },
}

enum NodeKind {
    /// An interrupted or absent physical admission must never execute.
    Unadmitted,
    FileKernel(Box<native_pipeline::FileKernel>),
    Retained(retained::Binding),
    Recursive {
        identity: crate::relational_query::VortexRelationalRecursionId,
        anchor: Box<Node>,
        step: Box<Node>,
        distinct: bool,
    },
    RecursiveInput(crate::relational_query::VortexRelationalRecursionId),
    Pipeline {
        input: Box<Node>,
        stages: Vec<PipelineStage>,
    },
    CompletedPivot {
        operation: Box<BoundUnary>,
        result: Box<RefCell<Option<CompletedPivot>>>,
        rows: usize,
    },
    Outer,
    Unary {
        input: Box<Node>,
        operation: Box<BoundUnary>,
    },
    Aggregate {
        input: Box<Node>,
        spec: native_relational_aggregate::Program,
        #[cfg(feature = "vortex-write")]
        spill_set: Option<Box<bind::SpillSet>>,
        expansion: Option<Box<grouping::Spec>>,
        // An immediate total sort makes group insertion order unobservable.
        count_partial: bool,
    },
    Project {
        input: Box<Node>,
        expressions: BoundExpressions,
    },
    Filter {
        input: Box<Node>,
        predicate: BoundPredicate,
    },
    Sort {
        input: Box<Node>,
        spec: native_relational_sort::Spec,
        output_prefix: Option<usize>,
    },
    Limit {
        input: Box<Node>,
        offset: usize,
        count: usize,
    },
    Scan {
        source: ScanSource,
        source_uri: shardloom_core::DatasetUri,
        // Validated predicate semantics survive scan pushdown for native
        // provider selection; the executable Vortex filter stays in `plan`.
        predicate: Option<shardloom_core::PredicateExpr>,
        // True only for typed predicates admitted using this held file's facts.
        finite_float_predicate: bool,
        // Installed only by the physical compiler, after demand and
        // predicate rewrites have settled on their final field order.
        file_expressions: Option<std::sync::Arc<super::BoundScanExpressions>>,
        // Keep the scan descriptor out of every node in a worker plan.
        plan: Box<LocalVortexScanPlan>,
        columns: Vec<String>,
        residual: Option<MaterializedPredicateEvaluator>,
    },
    Join {
        left: Box<Node>,
        right: Box<Node>,
        spec: native_relational_join::Spec,
    },
    Set {
        left: Box<Node>,
        right: Box<Node>,
        kind: SetKind,
        names: Vec<String>,
    },
    Window {
        input: Box<Node>,
        spec: std::sync::Arc<native_relational_window::Spec>,
    },
    GapFill {
        input: Box<Node>,
        spec: Box<super::native_relational_gap_fill::Spec>,
    },
    Subquery {
        input: Box<Node>,
        relation: SubqueryRelation,
        spec: std::sync::Arc<native_relational_subquery::Spec>,
        parameterized: bool,
        initialize_on_demand: bool,
    },
}

// Binding owns each program exclusively while narrowing demand. Once
// prepared, the caller and range workers share its exact compiled kernels.
type BoundExpressions = std::sync::Arc<Vec<native_relational_expression::Expression>>;
type BoundPredicate = std::sync::Arc<native_relational_expression::Expression>;

struct PipelineStage {
    fields: Vec<(String, DType)>,
    kind: PipelineKind,
}

enum PipelineKind {
    Project(BoundExpressions),
    Filter(BoundPredicate),
    Limit { offset: usize, count: usize },
    Observe(Box<BoundObservation>),
    ApplicationBatch(Box<application::Spec>),
}

impl PipelineKind {
    fn requires_completion(&self) -> bool {
        matches!(self, Self::Observe(_) | Self::ApplicationBatch(_))
    }
}

type BoundProjection = (Vec<(String, DType)>, BoundExpressions);

struct BoundObservation {
    name: String,
    projection: Option<BoundProjection>,
    spec: native_relational_aggregate::Spec,
}

/// Bind a static-schema plan and source generations without reading payload rows.
/// Use [`prepare_relational_with_dynamic_schema`] when a frontend must discover
/// data-dependent fields before building its downstream plan.
/// # Errors
/// Rejects unsupported types, ambiguous names, invalid CPU/memory policies,
/// incompatible keys, excessive plan metadata and inaccessible native sources.
pub fn prepare_relational(
    plan: &VortexRelationalPlan,
    policy: VortexLocalPrimitiveExecutionPolicy,
) -> Result<PreparedVortexRelational> {
    if policy.max_parallelism == 0
        || policy.resource_envelope.max_parallelism != policy.max_parallelism
        || policy.resource_envelope.memory_budget_bytes == 0
    {
        return Err(failed("requires consistent positive CPU and memory grants"));
    }
    let session = ResidentVortexSession::new(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
    )?;
    prepare_relational_in_session(plan, policy, &session)
}

/// Source schemas for frontend lowering, sharing the eventual prepared readers.
/// Asking for columns reads file metadata only; it never evaluates query rows.
pub struct VortexRelationalPreparation<'a> {
    binding: bind::Binder<'a>,
}

impl VortexRelationalPreparation<'_> {
    /// The current action's cancellation owner. Dynamic lowering must use this
    /// token instead of retaining a token from an earlier preparation/action.
    #[must_use]
    pub fn cancellation_token(&self) -> shardloom_exec::compute_pool::CancellationToken {
        self.binding.cancellation_token()
    }

    /// Register an already admitted native file without reopening its provider.
    /// # Errors
    /// Rejects a changed source, mismatched URI or a different resource owner.
    pub fn register_prepared_source(
        &mut self,
        uri: &shardloom_core::DatasetUri,
        source: PreparedVortexSource,
    ) -> Result<()> {
        self.binding.seed_source(uri, source)
    }

    /// Retain this preparation's existing reservation owner for an input adapter.
    /// Cloning the handle creates no additional grant. Imported buffers, retained
    /// sources and adapter scratch then compete for the same live capacity.
    #[must_use]
    pub fn shared_memory_pool(&self) -> shardloom_exec::live_memory::LiveMemoryPool {
        self.binding.shared_memory_pool()
    }

    /// Admit source-adapter scratch under the same grant as the eventual plan.
    /// This does not open a source or evaluate rows. A control transport can use
    /// a zero-byte lease as an owner before starting its credited reader.
    /// # Errors
    /// Rejects growth beyond the preparation's shared memory grant.
    pub fn reserve_input_scratch(&self, bytes: u64) -> Result<MemoryLease> {
        self.binding.reserve_input_scratch(bytes)
    }

    /// Normalize a declared input into native memory owned by this preparation.
    /// The adapter constructs arrays only; the returned URI is consumed by the
    /// ordinary relational scan, operators, resource controls and writers.
    /// # Errors
    /// Rejects duplicate/non-memory URIs, foreign ownership and adapter failures.
    pub fn register_memory_source(
        &mut self,
        uri: shardloom_core::DatasetUri,
        build: impl FnOnce(&ResidentVortexSession) -> Result<ResidentMemorySource>,
    ) -> Result<()> {
        self.binding.register_memory_source(uri, build)
    }

    /// Bind an already-materialized in-session `OwnedArraySource` for zero-serialization
    /// relational queries.
    ///
    /// # Errors
    /// Rejects foreign, duplicate, or out-of-policy sources or exceeding source count bounds.
    #[cfg(feature = "vortex-write")]
    pub fn register_owned_array_source(
        &mut self,
        uri: shardloom_core::DatasetUri,
        source: crate::owned_array_source::OwnedArraySource,
    ) -> Result<()> {
        self.binding.register_owned_array_source(uri, source)
    }

    /// Declare a streaming source without opening its producer. Build a
    /// typed empty owner with `ResidentMemorySource::from_batch_columns`.
    /// The complete lowered plan admits Scan/Filter/Project/Sort/Aggregate and
    /// draining Limit/Offset. Stateful operators share the query grant; native
    /// ordering and general aggregation support an explicit spill policy.
    /// # Errors
    /// Rejects duplicate URIs, excess declarations, nonempty schemas and foreign ownership.
    pub fn register_batch_source(
        &mut self,
        uri: shardloom_core::DatasetUri,
        build_schema: impl FnOnce(&ResidentVortexSession) -> Result<ResidentMemorySource>,
    ) -> Result<()> {
        self.binding.register_batch_source(uri, build_schema)
    }

    /// Register an already-admitted local columnar source without decoding data.
    /// The bound native plan determines its physical demand before execution.
    /// # Errors
    /// Rejects duplicate sources, unsupported schema, cancellation and pressure.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn register_local_source(
        &mut self,
        uri: shardloom_core::DatasetUri,
        source: std::sync::Arc<crate::universal_format_io::demanded::LocalColumnarSource>,
    ) -> Result<()> {
        self.binding.register_local_source(uri, source)
    }

    /// Resolve public column names from the retained native source schema,
    /// excluding private derived metadata just as an all-column scan does.
    /// A scalar Vortex file has no named columns. Its exact cardinality is still
    /// available to a count without inventing a value column.
    /// # Errors
    /// Rejects unavailable sources, unsupported schemas and denied metadata capacity.
    pub fn source_columns(&mut self, uri: &shardloom_core::DatasetUri) -> Result<Vec<String>> {
        self.binding.source_columns(uri)
    }

    /// Inspect the referenced fields of an admitted file through this binder's
    /// retained source. No payload or separate reader is needed.
    /// # Errors
    /// Rejects non-file inputs, unavailable fields and changed generations.
    pub fn file_requires_relational(
        &mut self,
        request: &VortexQueryPrimitiveRequest,
    ) -> Result<bool> {
        self.binding.file_requires_relational(request)
    }

    /// Lower a primitive declaration over its admitted source into shared native
    /// operators. This reads schema only and never persists compatibility input.
    /// # Errors
    /// Rejects invalid payloads, unavailable sources and unsupported expressions.
    pub fn primitive_plan(
        &mut self,
        request: &VortexQueryPrimitiveRequest,
        input: VortexRelationalPlan,
    ) -> Result<VortexRelationalPlan> {
        self.binding.primitive_plan(request, input)
    }
}

/// Lower a frontend against native file schemas without reopening those sources
/// when binding the resulting relational tree. No payload rows are read here.
/// # Errors
/// Propagates frontend, schema, source generation and resource admission failures.
pub fn prepare_relational_with_schema(
    policy: VortexLocalPrimitiveExecutionPolicy,
    lower: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan>,
) -> Result<PreparedVortexRelational> {
    if policy.max_parallelism == 0
        || policy.resource_envelope.max_parallelism != policy.max_parallelism
        || policy.resource_envelope.memory_budget_bytes == 0
    {
        return Err(failed("requires consistent positive CPU and memory grants"));
    }
    let session = ResidentVortexSession::new(
        policy.resource_envelope.memory_budget_bytes,
        policy.max_parallelism,
    )?;
    prepare_relational_with_owner(policy, session, None, lower, &CancellationToken::default())
}

/// Lower a frontend inside an existing session's allocation. Input conversion,
/// previously retained results and this plan compete for the same memory credits.
/// No additional runtime or resource grant is created.
/// # Errors
/// Rejects inconsistent resource policy, a session exceeding the requested grant,
/// frontend errors, source changes and native preparation failures.
pub fn prepare_relational_with_schema_in_session(
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    lower: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan>,
) -> Result<PreparedVortexRelational> {
    prepare_relational_with_schema_in_session_controlled(
        policy,
        session,
        lower,
        &CancellationToken::default(),
    )
}

/// Lower a frontend using the caller's allocation and cancellation owner.
/// # Errors
/// Rejects cancellation, resource denial and all ordinary native binding failures.
pub fn prepare_relational_with_schema_in_session_controlled(
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
    lower: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan>,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational> {
    prepare_relational_with_owner(policy, session.clone(), None, lower, cancellation)
}

/// Lower against an already admitted source and retain its generation and grant.
/// # Errors
/// Rejects source/request/resource mismatch and all ordinary relational bind errors.
pub fn prepare_relational_from_source(
    uri: shardloom_core::DatasetUri,
    source: PreparedVortexSource,
    policy: VortexLocalPrimitiveExecutionPolicy,
    lower: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan>,
) -> Result<PreparedVortexRelational> {
    prepare_relational_from_source_controlled(
        uri,
        source,
        policy,
        lower,
        &CancellationToken::default(),
    )
}

/// Bind a retained source with the caller's cancellation and deadline owner.
/// # Errors
/// Rejects cancellation, source/request/resource mismatch and native bind errors.
pub fn prepare_relational_from_source_controlled(
    uri: shardloom_core::DatasetUri,
    source: PreparedVortexSource,
    policy: VortexLocalPrimitiveExecutionPolicy,
    lower: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan>,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational> {
    cancellation.check()?;
    let session = source.retained_session();
    prepare_relational_with_owner(
        policy,
        session,
        None,
        move |schemas| {
            schemas.register_prepared_source(&uri, source)?;
            lower(schemas)
        },
        cancellation,
    )
}

/// Bind a frontend declaration under its admitted session. An explicit primitive
/// supplies the delivery contract and optional spill grant. The complete lowered
/// plan determines operator eligibility, names, demand and result values.
///
/// # Errors
/// Rejects invalid grants, cancellation, unsupported declarations, mismatched
/// sources and unavailable required native metadata before returning a handle.
pub fn prepare_relational_with_owner(
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: ResidentVortexSession,
    primitive: Option<&VortexQueryPrimitiveRequest>,
    lower: impl FnOnce(&mut VortexRelationalPreparation<'_>) -> Result<VortexRelationalPlan>,
    cancellation: &CancellationToken,
) -> Result<PreparedVortexRelational> {
    cancellation.check()?;
    validate_session_policy(policy, &session)?;
    #[cfg(feature = "vortex-write")]
    let spill = primitive
        .map(|request| BoundSpill::from_request(request, &session))
        .transpose()?
        .flatten();
    #[cfg(feature = "vortex-write")]
    let cancellation = &BoundSpill::token(spill.as_ref(), cancellation);
    cancellation.check()?;
    let mut preparation = VortexRelationalPreparation {
        binding: bind::Binder::new_with_cancellation(&session, cancellation)?,
    };
    #[cfg(feature = "vortex-write")]
    let spill_request = spill.as_ref().and(primitive);
    #[cfg(not(feature = "vortex-write"))]
    let spill_request = None;
    let file_kernels = native_pipeline::FileKernels::Equivalent(spill_request);
    let primitive_delivery = primitive.and_then(PrimitiveDelivery::for_request);
    let plan = lower(&mut preparation)?;
    cancellation.check()?;
    preparation.binding.validate_batch_plan(&plan)?;
    let mut root = preparation
        .binding
        .bind_root_with_spill(&plan, spill_request)?;
    let bind::BoundSources {
        sources,
        repeated_files,
        source_paths,
        memory_sources,
        #[cfg(feature = "vortex-write")]
        owned_array_sources,
        batch_sources,
        #[cfg(feature = "native-plan-observation")]
        product_search,
        metadata,
    } = preparation.binding.finish()?;
    #[cfg(feature = "vortex-write")]
    let owned_is_empty = owned_array_sources.is_empty();
    #[cfg(not(feature = "vortex-write"))]
    let owned_is_empty = true;
    if sources.is_empty() && batch_sources.is_empty() && owned_is_empty && memory_sources.len() == 1
    {
        root.admit_sampling_preparation(session.memory())?;
    }
    native_pipeline::compile(
        &mut root,
        &sources,
        &session,
        policy,
        file_kernels,
        cancellation,
    )?;
    // Direct compatibility sources establish their exact-count capability at
    // execution. Only an all-file native primitive promises a held footer.
    if !sources.is_empty()
        && batch_sources.is_empty()
        && matches!(primitive_delivery, Some(PrimitiveDelivery::CountAll))
        && !matches!(&root.kind, NodeKind::FileKernel(kernel) if kernel.operation.is_metadata_count())
    {
        return Err(failed("count-all requires an admitted metadata provider"));
    }
    Ok(PreparedVortexRelational {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        metadata_count_required: false,
        primitive_delivery,
        session,
        sources,
        repeated_files,
        memory_sources,
        #[cfg(feature = "vortex-write")]
        owned_array_sources,
        batch_sources,
        source_paths,
        root: PreparedRoot::Bound(Box::new(root)),
        policy,
        #[cfg(feature = "native-plan-observation")]
        product_search,
        binding_metadata: metadata,
        #[cfg(feature = "vortex-write")]
        spill,
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        preparation_sources: Vec::new(),
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        _preparation_metadata: None,
    })
}

/// Reuse a resident session, including exact same-path source references.
/// # Errors
/// In addition to plan admission, rejects a session wider than the requested grant.
pub fn prepare_relational_in_session(
    plan: &VortexRelationalPlan,
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
) -> Result<PreparedVortexRelational> {
    validate_session_policy(policy, session)?;
    let mut binding = bind::Binder::new(session)?;
    let mut root = binding.bind_root(plan)?;
    let bind::BoundSources {
        sources,
        repeated_files,
        source_paths,
        memory_sources,
        #[cfg(feature = "vortex-write")]
        owned_array_sources,
        batch_sources,
        #[cfg(feature = "native-plan-observation")]
        product_search,
        metadata,
    } = binding.finish()?;
    #[cfg(feature = "vortex-write")]
    let owned_is_empty = owned_array_sources.is_empty();
    #[cfg(not(feature = "vortex-write"))]
    let owned_is_empty = true;
    if sources.is_empty() && batch_sources.is_empty() && owned_is_empty && memory_sources.len() == 1
    {
        root.admit_sampling_preparation(session.memory())?;
    }
    native_pipeline::compile(
        &mut root,
        &sources,
        session,
        policy,
        native_pipeline::FileKernels::Equivalent(None),
        &CancellationToken::default(),
    )?;
    Ok(PreparedVortexRelational {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        metadata_count_required: false,
        primitive_delivery: None,
        session: session.clone(),
        sources,
        repeated_files,
        memory_sources,
        #[cfg(feature = "vortex-write")]
        owned_array_sources,
        batch_sources,
        source_paths,
        root: PreparedRoot::Bound(Box::new(root)),
        policy,
        #[cfg(feature = "native-plan-observation")]
        product_search,
        binding_metadata: metadata,
        #[cfg(feature = "vortex-write")]
        spill: None,
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        preparation_sources: Vec::new(),
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        _preparation_metadata: None,
    })
}

/// Check a caller-owned session before an adapter inspects or prepares inputs.
/// This does not access sources, allocate another grant or execute a plan.
/// # Errors
/// Rejects inconsistent policy or a session exceeding the requested allocation.
pub fn validate_session_policy(
    policy: VortexLocalPrimitiveExecutionPolicy,
    session: &ResidentVortexSession,
) -> Result<()> {
    if policy.max_parallelism == 0
        || policy.max_parallelism != policy.resource_envelope.max_parallelism
        || session.parallelism() > policy.max_parallelism
        || session.memory().snapshot().limit_bytes > policy.resource_envelope.memory_budget_bytes
    {
        return Err(failed("session exceeds the requested resource grant"));
    }
    Ok(())
}

#[derive(Clone, Copy, Default)]
enum FileScanBatching {
    /// Preserve shared encoded buffers across native result batches.
    #[default]
    Native,
    /// Bound file reads before a consumer materializes each output batch.
    Output,
}

/// The bound producer determines which batches a join may retain.
/// A scan can lend a record only while the matching replay owns its
/// buffers. Other batches from that same scan still need a copy.
#[derive(Clone, Copy)]
enum BuildRetention {
    Native,
    Detach,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Replay(usize),
}

impl BuildRetention {
    /// A completed dimension can exclude build rows after their source
    /// obligations have run. Apply that proof to the row owner once. A lazy
    /// take here would leave each later probe to gather through it again.
    fn hold_selected(
        self,
        array: ArrayRef,
        filter: Option<&native_relational_probe_filter::ProbeRuntimeFilter>,
        context: &NativeExecutionContext<'_>,
        resident: impl FnOnce(usize) -> bool,
    ) -> Result<Option<(ArrayRef, bool)>> {
        use super::{native_payload, native_relational_batch::take_indices};
        use native_relational_probe_filter::apply_membership_mask;
        let Some(filter) = filter else {
            return self.hold(array, context, resident).map(Some);
        };
        context.check_cancelled()?;
        // A replay owner is shared with independent consumers. Its normal
        // registration must never be bypassed by a private restriction.
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if matches!(self, Self::Replay(_)) {
            return self.hold(array, context, resident).map(Some);
        }
        let mask =
            apply_membership_mask(&array, std::slice::from_ref(filter), None, context)?.into_mask();
        if mask.all_false() {
            return context.check_cancelled().map(|()| None);
        }
        let rows = mask.true_count();
        if mask.all_true() || (matches!(self, Self::Native) && rows > array.len() / 2) {
            return self.hold(array, context, resident).map(Some);
        }
        // Only short-lived sources have a mandatory copy. Do not spend
        // a native owner's remaining grant on optional compaction.
        let policy = if matches!(self, Self::Native) {
            let Ok(cost) = crate::native_work_sizing::dtype_cost(array.dtype(), 2, context) else {
                return self.hold(array, context, resident).map(Some);
            };
            let bytes = cost
                .fixed_bytes
                .saturating_add(cost.bytes_per_unit.saturating_mul(rows as u64));
            if !crate::owned_buffers::has_headroom(context.memory(), bytes) {
                return self.hold(array, context, resident).map(Some);
            }
            native_payload::CopyPolicy::PreserveUnobserved
        } else {
            native_payload::CopyPolicy::ValidateValues
        };
        let vortex::mask::AllOr::Some(bits) = mask.bit_buffer() else {
            return Err(failed("partial build selection has no bit buffer"));
        };
        let mut positions = bits.set_indices();
        let selected = take_indices(array.len(), rows, false, context, |_| {
            positions
                .next()
                .map(Some)
                .ok_or_else(|| failed("build selection lost a position"))
        })?;
        let held = native_payload::take_record_with_policy(
            &array,
            &selected,
            array.dtype(),
            policy,
            context,
        )?;
        Ok(Some((held, true)))
    }

    fn hold(
        self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        resident: impl FnOnce(usize) -> bool,
    ) -> Result<(ArrayRef, bool)> {
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = resident;
        match self {
            Self::Native => Ok((
                super::native_payload::compact_retained_record(array, context)?,
                false,
            )),
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Self::Replay(index) if resident(index) => {
                // The record schema and its backing arrays have independent lifetimes.
                context.check_cancelled()?;
                let metadata =
                    crate::native_payload_schema::reserve_schema(array.dtype(), context)?;
                let held = array
                    .with_retained_owner(std::sync::Arc::new(metadata))
                    .map_err(vortex_error)?;
                Ok((held, false))
            }
            _ => Ok((detach_batch(&array, context)?, true)),
        }
    }
}

#[derive(Clone, Copy)]
enum JoinBuildInput {
    Consume,
    Retain(BuildRetention),
}

impl JoinBuildInput {
    fn receive(
        self,
        array: ArrayRef,
        metrics: &Metrics<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        self.receive_selected(array, None, metrics, context)?
            .ok_or_else(|| failed("unfiltered join input lost a batch"))
    }

    fn receive_selected(
        self,
        array: ArrayRef,
        filter: Option<&native_relational_probe_filter::ProbeRuntimeFilter>,
        metrics: &Metrics<'_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        let Self::Retain(policy) = self else {
            return Ok(Some(array));
        };
        let Some((held, detached)) = policy.hold_selected(array, filter, context, |index| {
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            return metrics
                .input
                .is_some_and(|input| input.delivering_resident_replay(index));
            #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
            {
                let _ = index;
                false
            }
        })?
        else {
            return Ok(None);
        };
        if detached {
            add(&metrics.join_build_batches_detached, 1)?;
            add(&metrics.join_build_rows_detached, held.len() as u64)?;
        }
        Ok(Some(held))
    }
}

#[derive(Default)]
struct OrderingMetrics {
    batches_detached: Cell<u64>,
    rows_detached: Cell<u64>,
    payload_buffer_bytes_copied: Cell<u64>,
    prefix_batches: Cell<u64>,
    prefix_rows_validated: Cell<u64>,
    prefix_peak_retained_buffer_bytes: Cell<u64>,
}

#[derive(Default)]
struct Metrics<'a> {
    pipeline: native_pipeline::Evidence,
    application: RefCell<Option<ReservedVec<application::Observation>>>,
    composition: retained::State,
    observations: RefCell<Option<ReservedVec<CompletedVortexRelationalObservation>>>,
    #[cfg(feature = "vortex-write")]
    spill: Option<super::native_relational_spill::State>,
    scan_rows: Cell<u64>,
    scan_batches: Cell<u64>,
    scans_started: Cell<u64>,
    scans_pruned: Cell<u64>,
    data_scans: Cell<u64>,
    metadata_integer_columns: Cell<u64>,
    metadata_integer_rows: Cell<u64>,
    table_batch_converted: Cell<bool>,
    file_scan_batching: Cell<FileScanBatching>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    ordered_input: Cell<Option<usize>>,
    residual_batches: Cell<u64>,
    unary_stages: Cell<u64>,
    last_unary: Cell<Option<(super::prepared_unary::StateUsage, usize)>>,
    unary_state_items: Cell<u64>,
    unary_population_retention: Cell<u64>,
    schema_discovery_stages: Cell<u64>,
    spilled_pivot_stages: Cell<u64>,
    spilled_pivot_input_rows: Cell<u64>,
    spilled_pivot_index_rows: Cell<u64>,
    spilled_pivot_domains: Cell<u64>,
    spilled_pivot_cells: Cell<u64>,
    spilled_pivot_lookup_blocks: Cell<u64>,
    spilled_pivot_reader_opens: Cell<u64>,
    ordered_aggregate_stages: Cell<u64>,
    ordered_aggregate_input_rows: Cell<u64>,
    ordered_aggregate_distinct_rows: Cell<u64>,
    ordered_aggregate_quantile_rows: Cell<u64>,
    ordered_set_stages: Cell<u64>,
    ordered_set_input_rows: Cell<u64>,
    ordered_set_groups: Cell<u64>,
    ordered_set_output_rows: Cell<u64>,
    spillable_unary_membership_stages: Cell<u64>,
    spillable_unary_input_rows: Cell<u64>,
    spillable_unary_observed_rows: Cell<u64>,
    spillable_unary_groups: Cell<u64>,
    spillable_unary_identity_rows: Cell<u64>,
    spillable_unary_output_rows: Cell<u64>,
    spillable_unary_lookup_blocks: Cell<u64>,
    spillable_unary_reader_opens: Cell<u64>,
    spillable_sampling_stages: Cell<u64>,
    spillable_sampling_input_rows: Cell<u64>,
    spillable_sampling_population_rows: Cell<u64>,
    spillable_sampling_output_rows: Cell<u64>,
    spillable_sampling_replacement_draws: Cell<u64>,
    spillable_sampling_lookup_blocks: Cell<u64>,
    spillable_subquery_stages: Cell<u64>,
    spilled_subquery_stages: Cell<u64>,
    spillable_subquery_input_rows: Cell<u64>,
    spillable_subquery_indexed_rows: Cell<u64>,
    spillable_subquery_probe_rows: Cell<u64>,
    spillable_subquery_candidate_rows: Cell<u64>,
    spillable_subquery_lookup_blocks: Cell<u64>,
    ordered_join_stages: Cell<u64>,
    ordered_join_build_rows: Cell<u64>,
    ordered_join_probe_rows: Cell<u64>,
    ordered_join_candidate_rows: Cell<u64>,
    ordered_join_match_records: Cell<u64>,
    ordered_join_lookup_blocks: Cell<u64>,
    ordered_window_stages: Cell<u64>,
    ordered_window_input_rows: Cell<u64>,
    ordered_window_groups: Cell<u64>,
    ordered_window_partitions: Cell<u64>,
    ordered_window_peer_records: Cell<u64>,
    ordered_window_bounds_rows: Cell<u64>,
    ordered_window_distinct_intervals: Cell<u64>,
    ordered_window_distinct_events: Cell<u64>,
    ordered_window_extrema_summary_rows: Cell<u64>,
    ordered_window_lookup_blocks: Cell<u64>,
    input: Option<&'a dyn batch_input::Input>,
    ordering: OrderingMetrics,
    join_build_batches_detached: Cell<u64>,
    join_build_rows_detached: Cell<u64>,
    window_batches_detached: Cell<u64>,
    window_rows_detached: Cell<u64>,
    subquery_build_batches_detached: Cell<u64>,
    subquery_build_rows_detached: Cell<u64>,
    source_workers: Cell<u64>,
    operator_workers: Cell<u64>,
}

impl Metrics<'_> {
    #[cfg(feature = "vortex-write")]
    fn record_ordered_aggregate(
        &self,
        report: &super::native_relational_aggregate_spill::Report,
    ) -> Result<()> {
        add(&self.ordered_aggregate_stages, 1)?;
        add(&self.ordered_aggregate_input_rows, report.input_rows)?;
        add(&self.ordered_aggregate_distinct_rows, report.distinct_rows)?;
        add(&self.ordered_aggregate_quantile_rows, report.quantile_rows)
    }

    fn record_subquery(&self, report: &super::native_relational_subquery::Report) -> Result<()> {
        add(&self.spillable_subquery_stages, report.stages)?;
        add(&self.spilled_subquery_stages, report.spilled_stages)?;
        add(&self.spillable_subquery_input_rows, report.input_rows)?;
        add(&self.spillable_subquery_indexed_rows, report.indexed_rows)?;
        add(&self.spillable_subquery_probe_rows, report.probe_rows)?;
        add(
            &self.spillable_subquery_candidate_rows,
            report.candidate_rows,
        )?;
        add(&self.spillable_subquery_lookup_blocks, report.lookup_blocks)
    }

    fn detach_subquery_build(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if self.input.is_none() {
            return super::native_payload::compact_retained_record(array, context);
        }
        if array.is_empty() {
            return Ok(array);
        }
        let detached = super::native_payload::detach_with_policy(
            &array,
            super::native_payload::CopyPolicy::PreserveUnobserved,
            context,
        )?;
        self.record_detached_subquery_build(array.len())?;
        Ok(detached)
    }

    fn record_detached_subquery_build(&self, rows: usize) -> Result<()> {
        if self.input.is_some() && rows != 0 {
            add(&self.subquery_build_batches_detached, 1)?;
            add(&self.subquery_build_rows_detached, rows as u64)?;
        }
        Ok(())
    }

    fn record_pivot_spill(&self, report: PivotSpillReport) -> Result<()> {
        add(&self.spilled_pivot_stages, report.stages)?;
        add(&self.spilled_pivot_input_rows, report.input_rows)?;
        add(&self.spilled_pivot_index_rows, report.index_rows)?;
        add(&self.spilled_pivot_domains, report.domains)?;
        add(&self.spilled_pivot_cells, report.cells)?;
        add(&self.spilled_pivot_lookup_blocks, report.lookup_blocks)?;
        add(&self.spilled_pivot_reader_opens, report.reader_opens)
    }

    fn detach_window_input(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if self.input.is_none() {
            return super::native_payload::compact_retained_record(array, context);
        }
        if array.is_empty() {
            return Ok(array);
        }
        let detached = super::native_payload::detach_with_policy(
            &array,
            super::native_payload::CopyPolicy::PreserveUnobserved,
            context,
        )?;
        add(&self.window_batches_detached, 1)?;
        add(&self.window_rows_detached, array.len() as u64)?;
        Ok(detached)
    }

    fn record_unary(&self, state_items: usize, all_input_retained: bool) -> Result<()> {
        add(&self.unary_stages, 1)?;
        add(&self.unary_state_items, state_items as u64)?;
        add(
            &self.unary_population_retention,
            u64::from(all_input_retained),
        )
    }

    // A streamed build requires checked input. Unverified or short-lived
    // batches must detach before a retaining consumer can keep them.
    fn detaches_join_build(&self) -> bool {
        self.input.is_some()
    }

    fn build_retention(&self) -> BuildRetention {
        if self.detaches_join_build() {
            BuildRetention::Detach
        } else {
            BuildRetention::Native
        }
    }

    fn detach_join_build(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        JoinBuildInput::Retain(self.build_retention()).receive(array, self, context)
    }
}

fn add(counter: &Cell<u64>, value: u64) -> Result<()> {
    counter.set(
        counter
            .get()
            .checked_add(value)
            .ok_or_else(|| failed("execution counter overflow"))?,
    );
    Ok(())
}

impl PreparedVortexRelational {
    const EXECUTION_METADATA_BASE: u64 = 65_536;

    /// Check the fixed cost of completing a relation before consuming a
    /// non-replayable input during preparation. The input adapter can release
    /// scratch before execution, so this reservation does not span both
    /// phases. The actual result still pays for all sources and fields.
    /// # Errors
    /// Returns the session's admission error if even the fixed cost cannot fit.
    pub fn preflight_resident_input(session: &ResidentVortexSession) -> Result<()> {
        drop(session.memory().reserve(Self::EXECUTION_METADATA_BASE)?);
        Ok(())
    }

    /// Permit native ordering, aggregate, join and analytic window runs in the existing grant.
    /// This validates configuration only; execution validates the workspace.
    /// # Errors
    /// Rejects invalid configuration and a buffer threshold beyond the query grant.
    #[cfg(feature = "vortex-write")]
    pub fn with_spill(
        self,
        policy: crate::relational_query::VortexRelationalSpillPolicy,
    ) -> Result<Self> {
        self.bind_spill(|session| BoundSpill::relational(session, policy).map(Some))
    }

    /// Retain an explicit sort or aggregate grant when its source requires
    /// dynamic binding. The operator and all destinations share the original
    /// quota and cancellation. A declaration without spill confers no permission.
    /// # Errors
    /// Rejects a conflicting or invalid grant before execution.
    #[cfg(feature = "vortex-write")]
    pub fn with_primitive_spill(self, request: &VortexQueryPrimitiveRequest) -> Result<Self> {
        self.bind_spill(|session| BoundSpill::from_request(request, session))
    }

    #[cfg(feature = "vortex-write")]
    fn bind_spill(
        mut self,
        bind: impl FnOnce(&ResidentVortexSession) -> Result<Option<BoundSpill>>,
    ) -> Result<Self> {
        if self.spill.as_ref().is_some_and(BoundSpill::is_primitive) {
            return Err(failed(
                "a bound primitive already owns its spill quota and cancellation",
            ));
        }
        let Some(spill) = bind(&self.session)? else {
            return Ok(self);
        };
        self.spill = Some(spill);
        // Select spill-capable operators in the same plan before execution.
        // No failed kernel can retry through a different executor.
        if let PreparedRoot::Bound(root) = &mut self.root {
            bind::restore_set_input(root, &mut self.batch_sources)?;
            native_pipeline::compile(
                root,
                &self.sources,
                &self.session,
                self.policy,
                native_pipeline::FileKernels::MetadataOnly,
                &CancellationToken::default(),
            )?;
        }
        self.disable_sampling_preparation();
        Ok(self)
    }

    /// Attach the original compatibility generations to this normalized native plan.
    /// Checks cover collection, every writer's final commit and output aliases.
    /// # Errors
    /// Rejects changed preparation identities or metadata beyond the shared grant.
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    pub fn with_preparation_sources(
        mut self,
        sources: Vec<std::sync::Arc<crate::prepared_source_binding::LocalPreparationIdentity>>,
    ) -> Result<Self> {
        if sources.len() > 128 {
            return Err(failed(
                "relational preparation exceeds 128 compatibility sources",
            ));
        }
        // Each identity has a <=64-KiB binding, two digests and a held descriptor.
        let metadata = self
            .session
            .memory()
            .reserve(sources.len() as u64 * 131_072)?;
        for source in &sources {
            source.validate_generation()?;
        }
        if !sources.is_empty() {
            self.disable_sampling_preparation();
        }
        Ok(Self {
            preparation_sources: sources,
            _preparation_metadata: Some(metadata),
            ..self
        })
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn validate_preparation_sources(&self, cancellation: &CancellationToken) -> Result<()> {
        for source in &self.preparation_sources {
            source.validate_generation_controlled(cancellation)?;
        }
        for source in &self.batch_sources {
            if let Some(source) = &source.local {
                source
                    .source
                    .validate_for_session(&self.session, cancellation)?;
            }
        }
        Ok(())
    }

    #[must_use]
    pub fn snapshot(&self) -> ResidentSessionSnapshot {
        self.session.snapshot()
    }

    /// Metadata-only schema query. A dynamic declaration returns `None`; its
    /// authoritative schema accompanies the actual execution's native batches.
    #[must_use]
    pub fn output_dtype(&self) -> Option<DType> {
        match &self.root {
            PreparedRoot::Bound(root) => Some(DType::struct_(
                root.fields.clone(),
                Nullability::NonNullable,
            )),
            PreparedRoot::Dynamic(_) => None,
        }
    }

    /// Serialize admitted output metadata without starting a consumer or reading
    /// rows. Data-dependent schemas stay unavailable until execution completes.
    /// # Errors
    /// Returns schema serialization or shared memory admission errors.
    pub fn output_schema_json(
        &self,
    ) -> Result<Option<shardloom_exec::live_memory::Budgeted<String>>> {
        self.output_dtype()
            .map(|dtype| {
                super::collect::serialize_result_schema(&dtype, &self.session.shared_memory_pool())
            })
            .transpose()
    }

    /// Synchronously consume bounded native batches. Even an empty result has a
    /// typed batch. Batches remain provisional until final source validation.
    /// # Errors
    /// Propagates consumer errors, cancellation, source changes and resource denial.
    pub fn for_each_batch(
        &self,
        cancellation: &CancellationToken,
        consume: impl FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.for_each_batch_with_input(
            cancellation,
            BATCH_ROWS,
            FileScanBatching::Native,
            None,
            consume,
        )
    }

    fn for_each_batch_with_input(
        &self,
        cancellation: &CancellationToken,
        batch_rows: usize,
        file_scan_batching: FileScanBatching,
        input: Option<batch_input::Provider<'_>>,
        consume: impl FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.for_each_batch_with_input_and_initialize(
            cancellation,
            batch_rows,
            file_scan_batching,
            input,
            || Ok(|_, _| Ok(())),
            consume,
        )
    }

    /// Policy initialization belongs to the complete native call, before any
    /// source or output demand. Ordinary callers have no additional policy.
    fn for_each_batch_with_input_and_initialize<C: FnOnce(u64, u64) -> Result<()>>(
        &self,
        cancellation: &CancellationToken,
        batch_rows: usize,
        file_scan_batching: FileScanBatching,
        input: Option<batch_input::Provider<'_>>,
        initialize: impl FnOnce() -> Result<C>,
        mut consume: impl FnMut(ArrayRef, &NativeExecutionContext<'_>) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        #[cfg(feature = "vortex-write")]
        let cancellation = &BoundSpill::token(self.spill.as_ref(), cancellation);
        let sampling = self.begin_sampling_call()?;
        #[cfg(feature = "output-window-observation")]
        let mut observed_engine = crate::output_window_observation::engine_scope();
        cancellation.check()?;
        self.validate_batch_provider(input.is_some())?;
        let complete = initialize()?;
        let mut execution =
            self.session
                .with_sources_execution(&self.sources, cancellation, |context| {
                    self.consume_in_context(
                        context,
                        batch_rows,
                        file_scan_batching,
                        input,
                        complete,
                        &mut |array| {
                            #[cfg(feature = "output-window-observation")]
                            let mut observed_sink =
                                crate::output_window_observation::sink_scope(array.len());
                            let result = consume(array, context);
                            #[cfg(feature = "output-window-observation")]
                            if result.is_ok() {
                                observed_sink.complete();
                            }
                            result
                        },
                    )?
                    .finish_file_evidence(context)
                })?;
        execution.runtime = self.snapshot();
        #[cfg(feature = "output-window-observation")]
        observed_engine.complete();
        sampling.complete();
        Ok(execution)
    }

    /// Materialize one bounded JSON batch at a time through the existing native
    /// consumer. No query replay or complete-result collection occurs. Delivered
    /// batches are provisional until this call's final source validation succeeds.
    /// # Errors
    /// Rejects invalid batch bounds, a batch above its byte bound, cancellation,
    /// consumer failures and source changes. Retained batches keep their credits.
    pub fn for_each_json_batch(
        &self,
        cancellation: &CancellationToken,
        batch_rows: usize,
        max_batch_bytes: usize,
        consume: impl FnMut(super::collect::SerializedVortexResultBatch) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.for_each_json_batch_with_input(
            cancellation,
            batch_rows,
            max_batch_bytes,
            None,
            consume,
        )
    }

    fn for_each_json_batch_with_input(
        &self,
        cancellation: &CancellationToken,
        batch_rows: usize,
        max_batch_bytes: usize,
        input: Option<batch_input::Provider<'_>>,
        mut consume: impl FnMut(super::collect::SerializedVortexResultBatch) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        let sampling = self.sampling_failure_guard();
        if batch_rows == 0
            || batch_rows > BATCH_ROWS
            || max_batch_bytes == 0
            || max_batch_bytes > 8 * 1024 * 1024
        {
            return Err(failed("JSON batches require 1..=2,048 rows and 1..=8 MiB"));
        }
        let mut execution = self.for_each_batch_with_input(
            cancellation,
            batch_rows,
            FileScanBatching::Output,
            input,
            |array, context| {
                let mut sink =
                    super::collect::JsonRows::new(context.memory(), max_batch_bytes, false)?;
                sink.append_native(&array, context)?;
                let result_schema_json =
                    super::collect::serialize_result_schema(array.dtype(), context)?;
                consume(super::collect::SerializedVortexResultBatch {
                    rows: array.len(),
                    values_json: sink.finish()?,
                    result_schema_json,
                })
            },
        )?;
        super::collect::certify_json_delivery(
            &mut execution.native_io_certificate,
            execution.output_rows,
            super::collect::JsonDelivery::Batches,
        )?;
        execution
            .native_io_certificate
            .sink_requirement_report
            .max_chunk_size = Some(batch_rows as u64);
        execution.runtime = self.snapshot();
        sampling.complete();
        Ok(execution)
    }

    fn consume_in_context(
        &self,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        file_scan_batching: FileScanBatching,
        input: Option<batch_input::Provider<'_>>,
        complete: impl FnOnce(u64, u64) -> Result<()>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.with_bound_root(context, input, |root, metrics| {
            // Dynamic schema discovery has its own internal native work units.
            // This policy applies to the now-bound terminal consumption.
            metrics.file_scan_batching.set(file_scan_batching);
            self.consume_bound_with_completion(
                root, context, metrics, batch_rows, consume, complete,
            )
            .map(|(execution, ())| execution)
        })
    }

    #[allow(clippy::too_many_lines)] // Execution, final validation, cleanup and certificate share one source lifetime.
    fn consume_bound(
        &self,
        root: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<ExecutedVortexRelational> {
        self.consume_bound_with_completion(root, context, metrics, batch_rows, consume, |_, _| {
            Ok(())
        })
        .map(|(execution, ())| execution)
    }

    // Finish provisional consumers while the query's single native spill owner
    // remains live. Only successful completion and cleanup can be certified.
    #[allow(clippy::too_many_arguments, clippy::too_many_lines)]
    fn consume_bound_with_completion<T>(
        &self,
        root: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
        complete: impl FnOnce(u64, u64) -> Result<T>,
    ) -> Result<(ExecutedVortexRelational, T)> {
        #[cfg(feature = "native-plan-observation")]
        let computation = crate::native_physical_observation::Scope::enter();
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.validate_preparation_sources(context.cancellation())?;
        let metadata_bytes = Self::EXECUTION_METADATA_BASE
            + self.sources.len() as u64 * 4096
            + root.fields.len() as u64 * 1024;
        #[cfg(feature = "vortex-write")]
        let metadata_bytes = metadata_bytes
            .checked_add(
                self.spill
                    .as_ref()
                    .map_or(0, |spill| spill.policy.workspace.as_os_str().len() as u64),
            )
            .ok_or_else(|| failed("spill report metadata capacity overflow"))?;
        let metadata = context.memory().reserve(metadata_bytes)?;
        for &index in &self.repeated_files {
            context.admit_repeated_scan(&self.sources[index])?;
        }
        metrics.pipeline.begin_root(root);
        #[cfg(feature = "native-plan-observation")]
        let observed_shape = plan_observation::observe(root);
        let mut rows = 0u64;
        let mut batches = 0u64;
        let mut bytes = 0u64;
        let mut max_rows = 0usize;
        let dtype = DType::struct_(root.fields.clone(), Nullability::NonNullable);
        let nested = root
            .fields
            .iter()
            .any(|(_, dtype)| super::native_payload::is_nested(dtype));
        let unobserved_fields = root.unobserved_fields(context)?;
        let emitted = Cell::new(false);
        let mut emit = |array: ArrayRef| {
            context.check_cancelled()?;
            if array.dtype() != &dtype || array.len() > batch_rows {
                return Err(failed("producer changed its bound schema or batch size"));
            }
            let array = if nested || !self.batch_sources.is_empty() {
                super::native_payload::detach_with_unobserved_fields(
                    &array,
                    &unobserved_fields.values,
                    context,
                )?
            } else {
                array
            };
            rows = rows
                .checked_add(array.len() as u64)
                .ok_or_else(|| failed("output row count overflow"))?;
            batches = batches
                .checked_add(1)
                .ok_or_else(|| failed("output batch count overflow"))?;
            bytes = bytes
                .checked_add(array.nbytes())
                .ok_or_else(|| failed("output byte count overflow"))?;
            max_rows = max_rows.max(array.len());
            emitted.set(true);
            consume(array)?;
            context.check_cancelled()
        };
        self.run(root, context, metrics, batch_rows, None, &mut emit)?;
        if !self.repeated_files.is_empty() {
            context.finish_repeated_scans()?;
        }
        let provider = metrics.pipeline.take_root_execution(root);
        let mut input = metrics
            .input
            .map(|input| input.completed(context, metrics))
            .transpose()?;
        let had_execution_work = metrics.scans_started.get() > 0
            || input.as_ref().is_some_and(|i| {
                i.payload_batches > 0 || i.rows > 0 || i.columnar_rows_decoded > 0
            });
        let source_workers = metrics
            .source_workers
            .get()
            .max(input.as_ref().map_or(0, |i| i.source_workers))
            .max(u64::from(had_execution_work));
        let operator_workers = metrics
            .operator_workers
            .get()
            .max(input.as_ref().map_or(0, |i| i.operator_workers))
            .max(u64::from(had_execution_work));
        if let Some(input) = &mut input {
            input.source_workers = source_workers;
            input.operator_workers = operator_workers;
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            if input.ranked_sources == 1 {
                input.ranked_output = ranked::orders_output(root);
            }
            input.ordering_batches_detached = metrics.ordering.batches_detached.get();
            input.ordering_rows_detached = metrics.ordering.rows_detached.get();
            input.ordering_payload_buffer_bytes_copied =
                metrics.ordering.payload_buffer_bytes_copied.get();
            input.ordering_prefix_batches = metrics.ordering.prefix_batches.get();
            input.ordering_prefix_rows_validated = metrics.ordering.prefix_rows_validated.get();
            input.ordering_prefix_peak_retained_buffer_bytes =
                metrics.ordering.prefix_peak_retained_buffer_bytes.get();
            input.join_build_batches_detached = metrics.join_build_batches_detached.get();
            input.join_build_rows_detached = metrics.join_build_rows_detached.get();
            input.window_batches_detached = metrics.window_batches_detached.get();
            input.window_rows_detached = metrics.window_rows_detached.get();
            input.subquery_build_batches_detached = metrics.subquery_build_batches_detached.get();
            input.subquery_build_rows_detached = metrics.subquery_build_rows_detached.get();
        }
        // No input schema sampling, and no missing-schema sentinel for empty output.
        if !emitted.get() {
            let array = super::native_payload::empty_record(&dtype, context)?;
            emit(array)?;
        }
        context.check_cancelled()?;
        let unary_completion = match (&root.kind, metrics.last_unary.get()) {
            (
                NodeKind::Unary { operation, .. } | NodeKind::CompletedPivot { operation, .. },
                Some((usage, before_limit)),
            ) => Some(operation.completion(usage, before_limit, rows)?),
            _ => None,
        };
        let completed = complete(rows, batches)?;
        context.check_cancelled()?;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.validate_preparation_sources(context.cancellation())?;
        metrics.composition.clear()?;
        #[cfg(feature = "vortex-write")]
        let spill = metrics
            .spill
            .as_ref()
            .map(super::native_relational_spill::State::finish)
            .transpose()?;
        #[cfg(not(feature = "vortex-write"))]
        let spill: Option<crate::relational_query::VortexRelationalSpillReport> = None;
        let (primitive_execution, certificate) = provider.map_or((None, None), |provider| {
            (provider.report, provider.certificate)
        });
        #[cfg(feature = "vortex-write")]
        let owned_array_sources = self.owned_array_sources.len();
        #[cfg(not(feature = "vortex-write"))]
        let owned_array_sources = 0;
        let mut certificate = match certificate {
            Some(certificate) => certificate,
            None => report::certificate(
                metrics,
                rows,
                batch_rows,
                self.sources.len(),
                self.memory_sources.len() + owned_array_sources,
                input.as_ref(),
                spill.as_ref(),
            )?,
        };
        certificate
            .source_pushdown_report
            .proof_basis
            .push_str(" float_policy=");
        certificate
            .source_pushdown_report
            .proof_basis
            .push_str(context.float_policy().as_str());
        let composition = metrics.composition.report();
        report::append_composition(&mut certificate, &composition, context.recursion_limit());
        context
            .append_adaptive_work_certificate(&mut certificate.source_pushdown_report.proof_basis);
        context.append_capability_decisions(&mut certificate)?;
        context.append_native_join_work(&mut certificate)?;
        context.append_native_count_partial_work(&mut certificate)?;
        context.append_variant_expression_certificate(&mut certificate)?;
        context.append_dictionary_expression_certificate(&mut certificate)?;
        application::append_certificate(&mut certificate, metrics)?;
        let pipeline_metadata = metrics.pipeline.append_certificate(&mut certificate);
        #[cfg(feature = "native-plan-observation")]
        if let Some((shape, physical)) = observed_shape {
            let proof = &mut certificate.source_pushdown_report.proof_basis;
            proof.push_str(" native_bound_shape_v1=");
            proof.push_str(&shape);
            proof.push_str(" native_physical_shape_v1=");
            proof.push_str(&physical);
        }
        #[cfg(feature = "native-plan-observation")]
        {
            let mut completed = crate::native_physical_observation::Work::default();
            context.observe_physical(|work| completed = *work)?;
            crate::native_physical_observation::record(|work| {
                work.publication_batches = batches;
                work.publication_rows = rows;
            });
            completed.product_search = self.product_search;
            computation.complete(&mut completed);
            let proof = &mut certificate.source_pushdown_report.proof_basis;
            proof.push_str(" native_completed_v1=");
            proof.push_str(&serde_json::to_string(&completed).map_err(super::vortex_error)?);
        }
        let (observations, observation_metadata) =
            metrics.observations.borrow_mut().take().map_or_else(
                || (vec![], None),
                |observations| {
                    let (values, lease) = observations.into_parts();
                    (values, Some(lease))
                },
            );
        Ok((
            ExecutedVortexRelational {
                composition,
                recursion_limit: context.recursion_limit(),
                observations,
                _observation_metadata: observation_metadata,
                _pipeline_metadata: pipeline_metadata,
                _file_scan_metadata: None,
                primitive_execution,
                unary_completion,
                provider_selection_reason: native_pipeline::NAME,
                resources: self.policy.resource_envelope.declared_resources,
                float_policy: context.float_policy(),
                output_rows: rows,
                output_batches: batches,
                max_output_batch_rows: max_rows,
                output_buffer_bytes: bytes,
                scan_rows_delivered: metrics.scan_rows.get(),
                scan_batches: metrics.scan_batches.get(),
                prepared_sources: self.sources.len()
                    + self.memory_sources.len()
                    + self.batch_sources.len()
                    + owned_array_sources,
                prepared_file_sources: self.sources.len(),
                schema_binding_deferred: matches!(self.root, PreparedRoot::Dynamic(_)),
                dynamic_schema_stages: metrics.schema_discovery_stages.get(),
                spilled_pivot_stages: metrics.spilled_pivot_stages.get(),
                spilled_pivot_input_rows: metrics.spilled_pivot_input_rows.get(),
                spilled_pivot_index_rows: metrics.spilled_pivot_index_rows.get(),
                spilled_pivot_domains: metrics.spilled_pivot_domains.get(),
                spilled_pivot_cells: metrics.spilled_pivot_cells.get(),
                spilled_pivot_lookup_blocks: metrics.spilled_pivot_lookup_blocks.get(),
                spilled_pivot_reader_opens: metrics.spilled_pivot_reader_opens.get(),
                ordered_aggregate_stages: metrics.ordered_aggregate_stages.get(),
                ordered_aggregate_input_rows: metrics.ordered_aggregate_input_rows.get(),
                ordered_aggregate_distinct_rows: metrics.ordered_aggregate_distinct_rows.get(),
                ordered_aggregate_quantile_rows: metrics.ordered_aggregate_quantile_rows.get(),
                ordered_set_stages: metrics.ordered_set_stages.get(),
                ordered_set_input_rows: metrics.ordered_set_input_rows.get(),
                ordered_set_groups: metrics.ordered_set_groups.get(),
                ordered_set_output_rows: metrics.ordered_set_output_rows.get(),
                spillable_unary_membership_stages: metrics.spillable_unary_membership_stages.get(),
                spillable_unary_input_rows: metrics.spillable_unary_input_rows.get(),
                spillable_unary_observed_rows: metrics.spillable_unary_observed_rows.get(),
                spillable_unary_groups: metrics.spillable_unary_groups.get(),
                spillable_unary_identity_rows: metrics.spillable_unary_identity_rows.get(),
                spillable_unary_output_rows: metrics.spillable_unary_output_rows.get(),
                spillable_unary_lookup_blocks: metrics.spillable_unary_lookup_blocks.get(),
                spillable_unary_reader_opens: metrics.spillable_unary_reader_opens.get(),
                spillable_sampling_stages: metrics.spillable_sampling_stages.get(),
                spillable_sampling_input_rows: metrics.spillable_sampling_input_rows.get(),
                spillable_sampling_population_rows: metrics
                    .spillable_sampling_population_rows
                    .get(),
                spillable_sampling_output_rows: metrics.spillable_sampling_output_rows.get(),
                spillable_sampling_replacement_draws: metrics
                    .spillable_sampling_replacement_draws
                    .get(),
                spillable_sampling_lookup_blocks: metrics.spillable_sampling_lookup_blocks.get(),
                spillable_subquery_stages: metrics.spillable_subquery_stages.get(),
                spilled_subquery_stages: metrics.spilled_subquery_stages.get(),
                spillable_subquery_input_rows: metrics.spillable_subquery_input_rows.get(),
                spillable_subquery_indexed_rows: metrics.spillable_subquery_indexed_rows.get(),
                spillable_subquery_probe_rows: metrics.spillable_subquery_probe_rows.get(),
                spillable_subquery_candidate_rows: metrics.spillable_subquery_candidate_rows.get(),
                spillable_subquery_lookup_blocks: metrics.spillable_subquery_lookup_blocks.get(),
                ordered_join_stages: metrics.ordered_join_stages.get(),
                ordered_join_build_rows: metrics.ordered_join_build_rows.get(),
                ordered_join_probe_rows: metrics.ordered_join_probe_rows.get(),
                ordered_join_candidate_rows: metrics.ordered_join_candidate_rows.get(),
                ordered_join_match_records: metrics.ordered_join_match_records.get(),
                ordered_join_lookup_blocks: metrics.ordered_join_lookup_blocks.get(),
                ordered_window_stages: metrics.ordered_window_stages.get(),
                ordered_window_input_rows: metrics.ordered_window_input_rows.get(),
                ordered_window_groups: metrics.ordered_window_groups.get(),
                ordered_window_partitions: metrics.ordered_window_partitions.get(),
                ordered_window_peer_records: metrics.ordered_window_peer_records.get(),
                ordered_window_bounds_rows: metrics.ordered_window_bounds_rows.get(),
                ordered_window_distinct_intervals: metrics.ordered_window_distinct_intervals.get(),
                ordered_window_distinct_events: metrics.ordered_window_distinct_events.get(),
                ordered_window_extrema_summary_rows: metrics
                    .ordered_window_extrema_summary_rows
                    .get(),
                ordered_window_lookup_blocks: metrics.ordered_window_lookup_blocks.get(),
                output_columns: root.fields.iter().map(|(name, _)| name.clone()).collect(),
                written_schema: None,
                source_workers,
                operator_workers,
                bytes_decoded: None,
                native_io_certificate: certificate,
                runtime: self.snapshot(),
                spill,
                input,
                _metadata: metadata,
            },
            completed,
        ))
    }

    fn run(
        &self,
        node: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.run_with_probe_filters(node, context, metrics, batch_rows, parameter, &[], consume)
    }

    #[allow(clippy::too_many_arguments)]
    fn run_with_probe_filters(
        &self,
        node: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        probe_filters: &[native_relational_probe_filter::ProbeRuntimeFilter],
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        context.check_cancelled()?;
        let input = source_path::Input::resolve(self, node, probe_filters, false);
        self.run_input(&input, context, metrics, batch_rows, parameter, consume)
    }

    fn run_input(
        &self,
        input: &source_path::Input<'_, '_>,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        native_pipeline::record_operator(metrics)?;
        if let Some(path) = &input.scan
            && (path.steps.is_empty() || path.use_probe_scan())
        {
            return scan::run(path, self, context, metrics, batch_rows, consume);
        }
        let node = input.node;
        let kind = &node.kind;
        let fields = &node.fields;
        let probe_filters = input.filters;
        let input_domain = input.group_domain;
        match kind {
            NodeKind::FileKernel(kernel) => {
                Self::run_file_kernel_node(kernel, context, metrics, batch_rows, consume)
            }
            NodeKind::Unary { input, operation } => self.run_unary_node(
                input, operation, context, metrics, batch_rows, parameter, consume,
            ),
            NodeKind::Aggregate {
                input,
                spec,
                expansion,
                count_partial,
                ..
            } => self.run_aggregate_node(
                input,
                spec,
                expansion.as_deref(),
                *count_partial,
                input_domain,
                None,
                context,
                metrics,
                batch_rows,
                parameter,
                consume,
            ),
            NodeKind::Project { .. }
            | NodeKind::Filter { .. }
            | NodeKind::Sort { .. }
            | NodeKind::Limit { .. } => self.run_transform(
                kind,
                fields,
                context,
                metrics,
                batch_rows,
                parameter,
                probe_filters,
                consume,
            ),
            NodeKind::Pipeline { input, stages } => self.run_pipeline(
                input,
                stages,
                context,
                metrics,
                batch_rows,
                parameter,
                probe_filters,
                consume,
            ),
            NodeKind::Scan { .. } => unreachable!("direct scans resolve at the input boundary"),
            NodeKind::Join { left, right, spec } => self.run_join_node(
                left,
                right,
                spec,
                context,
                metrics,
                batch_rows,
                parameter,
                probe_filters,
                consume,
            ),
            NodeKind::Set { .. } => self.run_set(
                kind,
                fields,
                context,
                metrics,
                batch_rows,
                parameter,
                probe_filters,
                consume,
            ),
            NodeKind::Retained(binding) => self.run_retained_filtered(
                binding,
                None,
                fields,
                context,
                metrics,
                batch_rows,
                probe_filters,
                consume,
            ),
            _ => self.run_aux_node_kind(node, context, metrics, batch_rows, parameter, consume),
        }
    }

    #[inline(never)]
    fn run_aux_node_kind(
        &self,
        node: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let kind = &node.kind;
        let fields = &node.fields;
        match kind {
            NodeKind::Unadmitted => Err(failed(
                "native_pipeline_missing_operator: no native implementation was admitted",
            )),
            NodeKind::Recursive { .. } => Err(failed(
                "recursive relation must execute through its action-owned retention boundary",
            )),
            NodeKind::RecursiveInput(identity) => metrics
                .composition
                .frontier(identity)?
                .run(context, metrics, batch_rows, consume),
            NodeKind::CompletedPivot {
                operation, result, ..
            } => {
                let result = result
                    .borrow_mut()
                    .take()
                    .ok_or_else(|| failed("dynamic pivot result was consumed twice"))?;
                metrics
                    .last_unary
                    .set(Some((result.usage(), result.pre_limit_rows())));
                let report = result.emit_report(
                    operation,
                    context,
                    batch_rows,
                    #[cfg(all(feature = "vortex-write", unix))]
                    metrics.spill.as_ref(),
                    consume,
                )?;
                metrics.record_pivot_spill(report)
            }
            NodeKind::Outer => {
                let array = parameter.ok_or_else(|| failed("outer row binding is absent"))?;
                if array.len() != 1
                    || array.dtype() != &DType::struct_(fields.clone(), Nullability::NonNullable)
                {
                    return Err(failed("outer row binding changed its prepared schema"));
                }
                consume(array.clone())
            }
            NodeKind::Subquery { .. } => {
                self.run_subquery(node, context, metrics, batch_rows, parameter, consume)
            }
            NodeKind::GapFill { input, spec } => self.run_gap_fill_node(
                input, spec, context, metrics, batch_rows, parameter, consume,
            ),
            NodeKind::Window { input, spec } => self.run_window_node(
                input, spec, context, metrics, batch_rows, parameter, consume,
            ),
            _ => unreachable!("all other NodeKind variants dispatch directly in run_input"),
        }
    }

    #[inline(never)]
    fn run_file_kernel_node(
        kernel: &native_pipeline::FileKernel,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let executed = kernel
            .operation
            .consume(context, metrics, batch_rows, consume)?;
        if kernel.uses_finite_float_predicate() {
            add(&metrics.pipeline.finite_float_scans, 1)?;
        }
        metrics
            .pipeline
            .record(executed, kernel.admission_reason, context)
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn run_unary_node(
        &self,
        input: &Node,
        operation: &BoundUnary,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(all(feature = "vortex-write", unix))]
        if let Some(spill) = &metrics.spill
            && operation.sampling_spill_supported(input.upper_rows(&self.sources))
        {
            let (usage, report) = operation.consume_relation_sampling(
                context,
                spill,
                batch_rows,
                |accept| self.run(input, context, metrics, batch_rows, parameter, accept),
                consume,
            )?;
            metrics.record_unary(usage.items, usage.all_input_retained)?;
            add(&metrics.spillable_sampling_stages, 1)?;
            add(&metrics.spillable_sampling_input_rows, report.input_rows)?;
            add(
                &metrics.spillable_sampling_population_rows,
                report.population_rows,
            )?;
            add(&metrics.spillable_sampling_output_rows, report.output_rows)?;
            add(
                &metrics.spillable_sampling_replacement_draws,
                report.replacement_draws,
            )?;
            return add(
                &metrics.spillable_sampling_lookup_blocks,
                report.lookup_blocks,
            );
        }
        #[cfg(all(feature = "vortex-write", unix))]
        if let Some(spill) = &metrics.spill
            && operation.membership_spill_supported()
        {
            let (usage, report) = operation.consume_relation_membership(
                context,
                spill,
                batch_rows,
                |accept| self.run(input, context, metrics, batch_rows, parameter, accept),
                consume,
            )?;
            metrics.record_unary(usage.items, usage.all_input_retained)?;
            add(&metrics.spillable_unary_membership_stages, 1)?;
            add(&metrics.spillable_unary_input_rows, report.input_rows)?;
            add(&metrics.spillable_unary_observed_rows, report.observed_rows)?;
            add(&metrics.spillable_unary_groups, report.groups)?;
            add(&metrics.spillable_unary_identity_rows, report.identity_rows)?;
            add(&metrics.spillable_unary_output_rows, report.output_rows)?;
            add(&metrics.spillable_unary_lookup_blocks, report.lookup_blocks)?;
            return add(&metrics.spillable_unary_reader_opens, report.reader_opens);
        }
        let (usage, before_limit) = operation.consume_relation(
            context,
            input.upper_rows(&self.sources),
            batch_rows,
            |accept| self.run(input, context, metrics, batch_rows, parameter, accept),
            consume,
        )?;
        metrics.last_unary.set(Some((usage, before_limit)));
        metrics.record_unary(usage.items, usage.all_input_retained)
    }

    /// Producers with an existing direct state transfer take precedence
    /// over scan transforms and the ordinary projected input path.
    fn reduce_producer(
        &self,
        input: &Node,
        spec: &native_relational_aggregate::Program,
        count_partial: bool,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
    ) -> Result<Option<native_relational_aggregate::Aggregate<'static>>> {
        if !count_partial
            && let NodeKind::Unary {
                input: source,
                operation,
            } = &input.kind
            && let Some((aggregate, rows)) =
                operation.consume_list_groups(spec, context, batch_rows, |accept| {
                    self.run(source, context, metrics, batch_rows, None, accept)
                })?
        {
            let usage = super::prepared_unary::StateUsage::default();
            metrics.last_unary.set(Some((usage, rows)));
            metrics.record_unary(usage.items, usage.all_input_retained)?;
            return Ok(Some(aggregate));
        }
        join_aggregate::Plan::admit(input, spec, context)?
            .map(|plan| plan.run(self, spec, context, metrics, batch_rows, count_partial))
            .transpose()
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn run_aggregate_node(
        &self,
        input: &Node,
        spec: &native_relational_aggregate::Program,
        expansion: Option<&grouping::Spec>,
        count_partial: bool,
        domain: Option<&group_domain::Filter>,
        predicate: Option<&BoundPredicate>,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let direct = expansion.is_none() && parameter.is_none();
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if direct
            && predicate.is_none()
            && domain.is_none()
            && let Some(aggregate) = metadata_count::complete(input, spec, metrics, context)?
        {
            return aggregate.finish(context, batch_rows, consume);
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if self.metadata_count_required {
            return Err(failed(
                "zero_decode count requires exact held source metadata; choose bounded materialization",
            ));
        }
        let exact = direct && spec.plain_measures().is_some() && spec.merges_exact_ranges();
        #[cfg(feature = "vortex-write")]
        let exact = exact && metrics.spill.is_none();
        let input_rows = self.aggregate_scan_rows(input, batch_rows, exact, context);
        let produce = |accept: &mut dyn FnMut(ArrayRef) -> Result<()>| {
            grouping::produce(
                expansion,
                context,
                |accept| self.run(input, context, metrics, input_rows, parameter, accept),
                accept,
            )
        };
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &metrics.spill {
            let report = super::native_relational_aggregate_spill::run(
                spec.plain_measures().ok_or_else(|| {
                    failed("ordered aggregate requires the original filtered set input")
                })?,
                expansion.map_or(&input.fields, |spec| &spec.fields),
                spill,
                context,
                batch_rows,
                produce,
                consume,
            )?;
            return metrics.record_ordered_aggregate(&report);
        }
        let mut finish = |aggregate: native_relational_aggregate::Aggregate<'_>| {
            group_completion::finish_single(
                &aggregate, spec, predicate, context, batch_rows, consume,
            )
        };
        if direct {
            if let Some(state) =
                self.reduce_producer(input, spec, count_partial, context, metrics, batch_rows)?
            {
                return finish(state);
            }
            if let Some(aggregate) = scan_parallel::run_parallel_aggregate(
                self,
                input,
                spec,
                count_partial,
                domain,
                context,
                metrics,
                input_rows,
            )? {
                return match aggregate {
                    group_completion::Reduction::Single(state) => finish(state),
                    group_completion::Reduction::Ordered(groups) => {
                        group_completion::finish_ordered(
                            self, groups, spec, predicate, context, metrics, batch_rows, consume,
                        )
                    }
                };
            }
        }
        let mut aggregate = spec.start(context.memory())?;
        if direct
            && !count_partial
            && domain.is_none()
            && self.reduce_decimal_input(
                input,
                spec,
                context,
                metrics,
                input_rows,
                &mut aggregate,
            )?
        {
            return finish(aggregate);
        }
        metrics.with_ordered_input(input, direct && domain.is_none() && !spec.mergeable, || {
            produce(&mut |array| {
                let Some(array) = group_domain::select(domain, array, context)? else {
                    return Ok(());
                };
                aggregate.consume_batch(&array, context, batch_rows, count_partial)
            })
        })?;
        finish(aggregate)
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn run_gap_fill_node(
        &self,
        input: &Node,
        spec: &super::native_relational_gap_fill::Spec,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let mut fill = super::native_relational_gap_fill::GapFill::new(spec);
        let mut output = super::native_relational_output_buffer::OutputBuffer::new(
            spec.dtype.clone(),
            batch_rows,
            super::native_payload::CopyPolicy::ValidateValues,
            context,
        )?;
        let mut emit = |array| output.push(array, context, consume);
        self.run(
            input,
            context,
            metrics,
            batch_rows,
            parameter,
            &mut |array| fill.build(array, context, batch_rows, &mut emit),
        )?;
        fill.finish(context, batch_rows, &mut emit)?;
        output.flush(context, consume)
    }

    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn run_window_node(
        &self,
        input: &Node,
        spec: &std::sync::Arc<native_relational_window::Spec>,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &metrics.spill {
            let report = native_relational_window::spill::run(
                spec,
                &input.fields,
                spill,
                context,
                batch_rows,
                |accept| self.run(input, context, metrics, batch_rows, parameter, accept),
                consume,
            )?;
            add(&metrics.ordered_window_stages, 1)?;
            add(&metrics.ordered_window_input_rows, report.input_rows)?;
            add(&metrics.ordered_window_groups, report.groups)?;
            add(&metrics.ordered_window_partitions, report.partitions)?;
            add(&metrics.ordered_window_peer_records, report.peer_records)?;
            add(&metrics.ordered_window_bounds_rows, report.bounds_rows)?;
            add(
                &metrics.ordered_window_distinct_intervals,
                report.distinct_intervals,
            )?;
            add(
                &metrics.ordered_window_distinct_events,
                report.distinct_events,
            )?;
            add(
                &metrics.ordered_window_extrema_summary_rows,
                report.extrema_summary_rows,
            )?;
            add(&metrics.ordered_window_lookup_blocks, report.lookup_blocks)?;
            if metrics.input.is_some() {
                add(
                    &metrics.window_batches_detached,
                    report.input_batches_detached,
                )?;
                add(&metrics.window_rows_detached, report.input_rows)?;
            }
            return Ok(());
        }
        let mut window = native_relational_window::Window::start(
            spec,
            &self.session,
            &metrics.operator_workers,
            context.memory(),
        )?;
        self.run(
            input,
            context,
            metrics,
            batch_rows,
            parameter,
            &mut |array| window.build(metrics.detach_window_input(array, context)?, context),
        )?;
        window.finish(context, batch_rows, consume)
    }

    // Check validation against the actual bound producer. A simple column
    // projection can retain already admitted values while a consumer is
    // inside resident replay. A copied tail still uses ordinary detachment.
    fn join_build_input(
        &self,
        join: &native_relational_join::Join<'_>,
        right: &Node,
        metrics: &Metrics<'_>,
    ) -> JoinBuildInput {
        // A private decoder checked these unchanged fields before the
        // filter. A signed summary owns its scalar state by callback exit.
        if join.summarizes_signed_keys()
            && metrics.detaches_join_build()
            && right.fields.iter().all(|(name, dtype)| {
                join_probe::intake_validated(dtype)
                    && source_path::physical_column(right, name).is_some_and(|(source, field)| {
                        let NodeKind::Scan {
                            source: ScanSource::Batch { index, .. },
                            residual: None,
                            file_expressions: None,
                            ..
                        } = source.kind
                        else {
                            return false;
                        };
                        self.batch_sources
                            .get(*index)
                            .is_some_and(|s| !s.external())
                            && source.fields.iter().any(|(n, t)| n == field && t == dtype)
                    })
            })
        {
            return JoinBuildInput::Consume;
        }
        // A summary owns its signed key and payload. Other columns can
        // travel through a filter without making that key unsplittable.
        // Native owners need no detachment when the extra fields have
        // no value checks. Counts already own their validation contract.
        if !metrics.detaches_join_build()
            && join.summarizes_signed_keys()
            && (join.count_bound().is_some()
                || right
                    .fields
                    .iter()
                    .all(|(_, dtype)| join_probe::safe_storage(dtype)))
        {
            return JoinBuildInput::Consume;
        }
        if join.consumes_signed_build(&right.fields)
            && matches!(source_path::fact_probe_filter_target(right),
                source_path::FactProbeFilterTarget::ColumnarBatch(index)
                    if self.batch_sources.get(index).is_some_and(|source| !source.external()))
        {
            return JoinBuildInput::Consume;
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if metrics.input.is_some()
            && metrics.spill.is_none()
            && let Some(index) = source_path::projected_batch(right)
            && self
                .batch_sources
                .get(index)
                .is_some_and(|source| !source.external() && source.usage.requires_replay())
            && right
                .fields
                .iter()
                .all(|(_, dtype)| join_probe::intake_validated(dtype))
        {
            return JoinBuildInput::Retain(BuildRetention::Replay(index));
        }
        JoinBuildInput::Retain(metrics.build_retention())
    }

    #[inline(never)]
    #[allow(clippy::too_many_lines, clippy::too_many_arguments)]
    fn run_join_node(
        &self,
        left: &Node,
        right: &Node,
        spec: &native_relational_join::Spec,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        probe_filters: &[native_relational_probe_filter::ProbeRuntimeFilter],
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &metrics.spill {
            #[cfg(test)]
            let _cost = join_cost::scope(JoinPhase::OrderedExcluded);
            let report = if spec.asof.is_some() {
                native_relational_join::asof::spill::run(
                    spec,
                    &right.fields,
                    spill,
                    context,
                    batch_rows,
                    |accept| self.run(right, context, metrics, batch_rows, parameter, accept),
                    |accept| self.run(left, context, metrics, batch_rows, parameter, accept),
                    consume,
                )?
            } else {
                native_relational_join::spill::run(
                    spec,
                    &right.fields,
                    spill,
                    context,
                    batch_rows,
                    |accept| self.run(right, context, metrics, batch_rows, parameter, accept),
                    |accept| self.run(left, context, metrics, batch_rows, parameter, accept),
                    consume,
                )?
            };
            add(&metrics.ordered_join_stages, 1)?;
            add(&metrics.ordered_join_build_rows, report.build_rows)?;
            add(&metrics.ordered_join_probe_rows, report.probe_rows)?;
            add(&metrics.ordered_join_candidate_rows, report.candidate_rows)?;
            add(&metrics.ordered_join_match_records, report.match_records)?;
            add(&metrics.ordered_join_lookup_blocks, report.lookup_blocks)?;
            if metrics.input.is_some() {
                add(
                    &metrics.join_build_batches_detached,
                    report.build_batches_detached,
                )?;
                add(&metrics.join_build_rows_detached, report.build_rows)?;
            }
            return Ok(());
        }
        if spec.asof.is_some() {
            #[cfg(test)]
            let _cost = join_cost::scope(JoinPhase::AsOfExcluded);
            let mut join = native_relational_join::asof::Join::new(spec, context.memory())?;
            self.run(
                right,
                context,
                metrics,
                batch_rows,
                parameter,
                &mut |array| join.build(metrics.detach_join_build(array, context)?, context),
            )?;
            join.seal(context)?;
            return self.run(
                left,
                context,
                metrics,
                batch_rows,
                parameter,
                &mut |array| join.consume(array, context, batch_rows, consume),
            );
        }
        if let Some(cyclic) = cyclic_exists::Plan::admit(left, right, spec, self) {
            #[cfg(test)]
            let _cost = join_cost::scope(JoinPhase::CyclicExcluded);
            return cyclic.run(self, context, metrics, batch_rows, parameter, consume);
        }
        let pair = if parameter.is_none() && probe_filters.is_empty() {
            join_witnesses::Pair::admit(self, left, right, spec)
        } else {
            None
        };
        let (left, right, spec) = match &pair {
            Some(pair) => (pair.probe, pair.build, &pair.combined),
            None => (left, right, spec),
        };
        let stages = join_stage::Execution {
            prepared: self,
            context,
            metrics,
            batch_rows,
            parameter,
        };
        let (sealed, earlier) = stages.schedule(left, right, spec, pair.as_ref(), probe_filters)?;
        if let Some(earlier) = earlier {
            stages.probe_after(sealed, earlier, consume)
        } else {
            stages.probe(sealed, consume)
        }
    }

    #[inline(never)]
    #[allow(clippy::too_many_lines)] // Keep streaming, authorized spill and resident membership under the same alignment boundary.
    #[allow(clippy::too_many_arguments)]
    fn run_set(
        &self,
        kind: &NodeKind,
        fields: &[(String, DType)],
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        probe_filters: &[native_relational_probe_filter::ProbeRuntimeFilter],
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let NodeKind::Set {
            left,
            right,
            kind,
            names,
        } = kind
        else {
            return Err(failed("set execution requires a bound set node"));
        };
        if *kind == SetKind::UnionAll {
            for input in [left, right] {
                let branch_filters = remap_set_probe_filters(fields, &input.fields, probe_filters);
                self.run_with_probe_filters(
                    input,
                    context,
                    metrics,
                    batch_rows,
                    parameter,
                    &branch_filters,
                    &mut |array| consume(cast_batch(&array, &input.fields, fields, context)?),
                )?;
            }
            return Ok(());
        }
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &metrics.spill {
            let report = super::native_relational_set_spill::run(
                *kind,
                fields,
                spill,
                context,
                batch_rows,
                |is_left, accept| {
                    let input = if is_left { left } else { right };
                    self.run(
                        input,
                        context,
                        metrics,
                        batch_rows,
                        parameter,
                        &mut |array| accept(cast_batch(&array, &input.fields, fields, context)?),
                    )
                },
                consume,
            )?;
            add(&metrics.ordered_set_stages, 1)?;
            add(&metrics.ordered_set_input_rows, report.input_rows)?;
            add(&metrics.ordered_set_groups, report.groups)?;
            add(&metrics.ordered_set_output_rows, report.output_rows)?;
            return Ok(());
        }
        let mut output = RowSet::new(fields, names, context.memory())?;
        if *kind == SetKind::UnionDistinct {
            for input in [left, right] {
                self.run(
                    input,
                    context,
                    metrics,
                    batch_rows,
                    parameter,
                    &mut |array| {
                        let array = cast_batch(&array, &input.fields, fields, context)?;
                        output
                            .insert_batch(array, None, context, batch_rows, Some(consume))
                            .map(|_| ())
                    },
                )?;
            }
        } else {
            let mut membership = RowSet::new(fields, names, context.memory())?;
            self.run(
                right,
                context,
                metrics,
                batch_rows,
                parameter,
                &mut |array| {
                    let array = cast_batch(&array, &right.fields, fields, context)?;
                    membership
                        .insert_batch(array, None, context, batch_rows, None)
                        .map(|_| ())
                },
            )?;
            self.run(
                left,
                context,
                metrics,
                batch_rows,
                parameter,
                &mut |array| {
                    let array = cast_batch(&array, &left.fields, fields, context)?;
                    output
                        .insert_batch(
                            array,
                            Some((&membership, *kind == SetKind::Intersect)),
                            context,
                            batch_rows,
                            Some(consume),
                        )
                        .map(|_| ())
                },
            )?;
        }
        Ok(())
    }

    /// Render complete small results directly from native batches in this call.
    /// # Errors
    /// Denies results above 65,536 rows or 8 MiB, and propagates execution failures.
    pub fn collect_jsonl(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<CollectedVortexRelational> {
        self.collect_jsonl_with_input(cancellation, None)
    }

    fn collect_jsonl_with_input(
        &self,
        cancellation: &CancellationToken,
        input: Option<batch_input::Provider<'_>>,
    ) -> Result<CollectedVortexRelational> {
        let started = std::time::Instant::now();
        let sampling = self.sampling_failure_guard();
        let mut sink = super::collect::JsonRows::new(self.session.memory(), 8 * 1024 * 1024, true)?;
        let mut execution = self.for_each_batch_with_input(
            cancellation,
            BATCH_ROWS,
            FileScanBatching::Output,
            input,
            |array, context| {
                #[cfg(test)]
                let _cost = join_cost::scope(JoinPhase::SinkExcluded);
                sink.append_native(&array, context)
            },
        )?;
        #[cfg(test)]
        sample_preparation::BEFORE_JSON_COMPLETION.with_borrow_mut(|slot| {
            if let Some(before) = slot.take() {
                before();
            }
        });
        let (result_jsonl, result_schema_json, timing) =
            sink.finish_with_timing(&mut execution.native_io_certificate, started)?;
        execution.runtime = self.snapshot();
        sampling.complete();
        Ok(CollectedVortexRelational {
            timing,
            execution,
            result_jsonl,
            result_schema_json,
        })
    }

    pub(super) fn primitive_writer_metadata(
        &self,
        request: &VortexQueryPrimitiveRequest,
    ) -> Result<(u64, super::VortexLocalPrimitivePhysicalPolicyReport)> {
        if self.sources.is_empty()
            || !self.memory_sources.is_empty()
            || !self.batch_sources.is_empty()
        {
            return Err(failed(
                "native primitive output requires a bound file input",
            ));
        }
        let rows = self.sources.iter().try_fold(0_u64, |n, source| {
            n.checked_add(source.file().row_count())
                .ok_or_else(|| failed("primitive input row count overflow"))
        })?;
        let (_, physical) = self
            .policy
            .with_writer_sink_physical_policy_for_request(request);
        Ok((rows, physical))
    }

    /// Deliver the single native count scalar and its bounded public encoding.
    /// The source is consumed once. A footer count never reads any data pages.
    ///
    /// # Errors
    /// Rejects anything other than one `UInt64` count, changed source generations,
    /// cancellation or an insufficient grant. Returns no partial result.
    pub fn collect_count_rows(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<(u64, CollectedVortexRelational)> {
        use vortex::array::dtype::PType;
        if !matches!(
            self.primitive_delivery,
            Some(PrimitiveDelivery::CountAll | PrimitiveDelivery::CountWhere)
        ) {
            return Err(failed("count delivery requires a prepared count primitive"));
        }
        let started = std::time::Instant::now();
        let mut completed = None;
        let mut execution = self.for_each_batch(cancellation, |array, context| {
            if completed.is_some()
                || array.len() != 1
                || array
                    .dtype()
                    .as_struct_fields_opt()
                    .is_none_or(|fields| fields.nfields() != 1)
            {
                return Err(failed("count delivery requires a single native scalar"));
            }
            let field = super::logical_field_from_native_array(&array, "count_all")?;
            if !matches!(field.dtype(), DType::Primitive(PType::U64, _)) {
                return Err(failed("count delivery requires a UInt64 field"));
            }
            let mut ctx = context.native_session().create_execution_ctx();
            let count = field
                .execute_scalar(0, &mut ctx)
                .map_err(vortex_error)?
                .as_primitive()
                .as_::<u64>()
                .ok_or_else(|| failed("count scalar is null"))?;
            // Charge and render inside the terminal consumer. A refusal must
            // precede final generation validation and successful completion.
            completed = Some((
                count,
                super::collect::render_count_rows(count, &self.session)?,
            ));
            Ok(())
        })?;
        let (count, mut rows) = completed.ok_or_else(|| failed("count result is absent"))?;
        rows.timing.execution = started
            .elapsed()
            .saturating_sub(rows.timing.result_serialization);
        if execution
            .primitive_execution
            .as_ref()
            .is_some_and(|report| report.primitive_kind == VortexQueryPrimitiveKind::CountWhere)
        {
            execution.runtime.provider_background_workers =
                usize::try_from(execution.source_workers.saturating_sub(1))
                    .map_err(vortex_error)?;
        }
        Ok((
            count,
            CollectedVortexRelational {
                timing: rows.timing,
                execution,
                result_jsonl: rows.result_jsonl,
                result_schema_json: rows.result_schema_json,
            },
        ))
    }

    /// Deliver a complete bounded JSON array from this prepared operation.
    /// Native ownership, generation checks and the result grant span serialization.
    ///
    /// # Errors
    /// Rejects cancellation, source mutation, unsupported JSON fields or a
    /// result above the row, retained-buffer or serialized-output limit.
    pub fn collect_bounded_rows(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<super::collect::CollectedVortexRows> {
        self.complete_json_array(cancellation, || {})
    }

    pub(super) fn complete_json_array(
        &self,
        cancellation: &CancellationToken,
        after_scan: impl FnOnce(),
    ) -> Result<super::collect::CollectedVortexRows> {
        use std::time::Instant;
        let Some(PrimitiveDelivery::Projection { source_order_limit }) = self.primitive_delivery
        else {
            return Err(failed(
                "projection delivery requires a prepared projection or filter",
            ));
        };
        let started = Instant::now();
        let completed = self.retain_projection(cancellation)?;
        after_scan();
        cancellation.check()?;
        let serialization = Instant::now();
        let values = completed.result.render_admitted_json_controlled(
            &completed.execution.output_columns,
            super::collect::MAX_JSON_BYTES,
            cancellation,
        )?;
        let schema = super::collect::serialize_result_schema(
            completed.result.dtype(),
            (self.session.memory(), cancellation),
        )?;
        let elapsed = serialization.elapsed();
        drop(completed.result);
        cancellation.check()?;
        for source in &self.sources {
            source.validate_generation()?;
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.validate_preparation_sources(cancellation)?;
        cancellation.check()?;
        completed.execution.into_collected_rows(
            values,
            schema,
            source_order_limit,
            super::query_timing::QueryTiming::from_elapsed(started.elapsed(), elapsed),
            self.snapshot(),
        )
    }

    /// Retain complete small native results; each final buffer owns its credits.
    /// # Errors
    /// Denies results above the small collection boundary; use streaming or a writer.
    pub fn execute_owned(&self) -> Result<ExecutedOwnedVortexRelational> {
        self.retain_complete_result(&CancellationToken::default(), None, |rows, bytes| {
            if rows > 65_536 || bytes > 8 * 1024 * 1024 {
                return Err(failed(
                    "small collection exceeds 65536 rows or 8 MiB; use streaming output",
                ));
            }
            Ok(())
        })
    }

    /// Retain complete native batches under the existing shared allocation.
    /// This explicit materialization has no synthetic row or logical-byte limit;
    /// live input, operator state and retained output must fit the admitted grant.
    /// Use `for_each_batch` when the consumer can release batches incrementally.
    /// No Python rows, JSON, intermediate file or query replay is involved.
    /// # Errors
    /// Propagates cancellation, source changes, arithmetic overflow and shared
    /// resource denial. Failed executions publish no partially completed result.
    pub fn execute_native(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<ExecutedOwnedVortexRelational> {
        self.retain_complete_result(cancellation, None, |_, _| Ok(()))
    }

    pub(super) fn retain_projection(
        &self,
        cancellation: &CancellationToken,
    ) -> Result<ExecutedOwnedVortexRelational> {
        self.retain_complete_result(cancellation, None, super::collect::check_projection_result)
    }

    fn retain_complete_result(
        &self,
        cancellation: &CancellationToken,
        input: Option<batch_input::Provider<'_>>,
        check: fn(usize, u64) -> Result<()>,
    ) -> Result<ExecutedOwnedVortexRelational> {
        let sampling = self.sampling_failure_guard();
        let mut arrays = ReservedVec::new(self.session.memory())?;
        let mut rows = 0usize;
        let mut bytes = 0u64;
        let mut execution = self.for_each_batch_with_input(
            cancellation,
            BATCH_ROWS,
            FileScanBatching::Native,
            input,
            |array, _| {
                rows = rows
                    .checked_add(array.len())
                    .ok_or_else(|| failed("collection row overflow"))?;
                bytes = bytes
                    .checked_add(array.nbytes())
                    .ok_or_else(|| failed("collection byte overflow"))?;
                check(rows, bytes)?;
                arrays.push(array)
            },
        )?;
        let (mut arrays, ownership) = arrays.into_parts();
        #[cfg(test)]
        sample_preparation::BEFORE_RESULT_OWNERSHIP.with_borrow_mut(|slot| {
            if let Some(before) = slot.take() {
                before(&mut arrays);
            }
        });
        #[cfg(not(test))]
        let _ = &mut arrays;
        let result = self.session.own_completed_arrays(arrays, ownership)?;
        execution.runtime = self.snapshot();
        sampling.complete();
        Ok(ExecutedOwnedVortexRelational { execution, result })
    }
}

fn cast_batch(
    array: &ArrayRef,
    source: &[(String, DType)],
    fields: &[(String, DType)],
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    // The set binder aligns every field, including hidden validation-only
    // columns. No row is removed or reordered at this boundary.
    context.check_cancelled()?;
    let mut columns = ReservedVec::new(context.memory())?;
    columns.reserve(fields.len())?;
    for ((name, _), (_, dtype)) in source.iter().zip(fields) {
        columns.values.push(take_column(
            &super::logical_field_from_native_array(array, name)?,
            None,
            dtype,
            context,
        )?);
    }
    let (columns, _ownership) = columns.into_parts();
    StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        array.len(),
        Validity::NonNullable,
    )
    .map_err(vortex_error)
    .map(vortex::array::IntoArray::into_array)
}

fn remap_set_probe_filters(
    node_fields: &[(String, DType)],
    input_fields: &[(String, DType)],
    probe_filters: &[native_relational_probe_filter::ProbeRuntimeFilter],
) -> Vec<native_relational_probe_filter::ProbeRuntimeFilter> {
    probe_filters
        .iter()
        .filter_map(|filter| {
            filter.remap(|name| {
                node_fields.iter().zip(input_fields).find_map(
                    |((out_name, out_dtype), (in_name, in_dtype))| {
                        (out_name == name && out_dtype == in_dtype).then(|| in_name.clone())
                    },
                )
            })
        })
        .collect()
}
