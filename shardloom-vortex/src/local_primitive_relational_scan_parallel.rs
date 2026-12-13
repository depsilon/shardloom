//! Shared bounded parallel execution across Parquet, Vortex file, and owned-array sources.

use super::super::native_relational_aggregate::{Aggregate, Spec as AggregateSpec};
use super::super::native_relational_probe_filter::ProbeRuntimeFilter;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::batch_input;
use super::source_path::{self, Probes, Step};
use super::{
    ArrayRef, DType, LocalVortexScanPlan, MaterializedPredicateEvaluator, Metrics,
    NativeExecutionContext, Node, NodeKind, PreparedVortexRelational, PreparedVortexSource, Result,
    ScanSource, add, failed, scan, transform, vortex_error,
};
use crate::native_work_sizing::{Owner, Rows};
use crate::resident_session::WorkerExecutionDelta;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use shardloom_core::PredicateExpr;
use shardloom_core::{
    native_file_scan::NativeFileScanRoute,
    native_io_decisions::{
        NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
    },
};
use shardloom_exec::{
    compute_pool::{CancellationToken, ComputePool, ComputeTask, WorkerContext},
    live_memory::{Budgeted, MemoryLease},
};
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::{
    Arc,
    atomic::AtomicBool,
    mpsc::{self, Receiver},
};
use vortex::io::runtime::BlockingRuntime as _;

const MIN_PARALLEL_ROWS: u64 = 16_384;
const SPLIT_ROWS: u64 = 8_192;
const TASK_RESERVATION_BYTES: u64 = 4096;
const BOUNDED_CHANNEL_DEPTH: usize = 2;
const PER_WORKER_VORTEX_BUDGET_BYTES: u64 = 512 * 1024;

enum WorkerTransformKind {
    Project(Vec<super::native_relational_expression::Expression>),
    Filter(super::native_relational_expression::Expression),
}

pub(super) struct WorkerTransform {
    fields: Vec<(String, DType)>,
    kind: WorkerTransformKind,
}

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) struct ParallelAggregatePlan {
    pub(super) source_index: usize,
    pub(super) projection: Arc<super::PreparedMemoryProjection>,
    pub(super) mandatory_predicate: Option<(PredicateExpr, bool)>,
    pub(super) residual: Option<MaterializedPredicateEvaluator>,
    pub(super) columns: Vec<String>,
    pub(super) scan_fields: Vec<(String, DType)>,
    pub(super) transforms: Vec<WorkerTransform>,
    pub(super) spec: Arc<AggregateSpec>,
    pub(super) count_partial: bool,
    pub(super) batch_rows: usize,
    pub(super) scan_rows: usize,
    pub(super) finite_float_predicate: bool,
}

type VortexParallelRangePlan = Option<(Arc<ComputePool>, usize, Vec<Range<u64>>)>;
type ParallelVortexRangeResult = (
    (Aggregate<'static>, scan::ScanBatchCounts, u64),
    WorkerExecutionDelta,
);

#[allow(clippy::large_enum_variant)]
pub(super) enum ParallelAggregateOutcome {
    Completed(Aggregate<'static>),
    ConsumedIntoCaller,
    NotAdmitted,
}

struct SourceChain<'n, 'p> {
    source: &'n ScanSource,
    plan: &'n LocalVortexScanPlan,
    columns: &'n [String],
    fields: &'n [(String, DType)],
    residual: Option<&'n MaterializedPredicateEvaluator>,
    finite_float_predicate: bool,
    steps: Vec<Step<'n>>,
    probes: Probes<'p>,
}

impl<'n, 'p> SourceChain<'n, 'p> {
    fn build(input: &'n Node, probes: &'p [ProbeRuntimeFilter]) -> Option<Self> {
        let mut probes = Probes::Borrowed(probes);
        let mut steps = Vec::new();
        let source = source_path::walk(&input.kind, &input.fields, |step| {
            step.propagate(&mut probes);
            steps.push(step);
            Some(())
        })?;
        let NodeKind::Scan {
            source: target,
            plan,
            columns,
            residual,
            finite_float_predicate,
            ..
        } = source.kind
        else {
            return None;
        };
        Some(Self {
            source: target,
            plan,
            columns,
            fields: source.fields,
            residual: residual.as_ref(),
            finite_float_predicate: *finite_float_predicate,
            steps,
            probes,
        })
    }

    /// Only worker tasks need owned expressions. Keep scan plans, fields and
    /// steps borrowed until the source and available resources admit workers.
    fn worker_transforms(&self) -> Option<Vec<WorkerTransform>> {
        let mut transforms = Vec::new();
        for step in self.steps.iter().rev() {
            let (fields, kind) = match *step {
                Step::ProjectionKernel => continue,
                Step::Project(fields, expressions) => {
                    let cloned = expressions
                        .iter()
                        .map(
                            super::native_relational_expression::Expression::try_clone_for_parallel,
                        )
                        .collect::<Option<Vec<_>>>()?;
                    (fields, WorkerTransformKind::Project(cloned))
                }
                Step::Filter(fields, predicate) => (
                    fields,
                    WorkerTransformKind::Filter(predicate.try_clone_for_parallel()?),
                ),
            };
            transforms.push(WorkerTransform {
                fields: fields.to_vec(),
                kind,
            });
        }
        Some(transforms)
    }

    fn record_projections(&self, metrics: &Metrics<'_>) -> Result<()> {
        for step in &self.steps {
            if let Step::ProjectionKernel = step {
                metrics.pipeline.record_projection_scan()?;
            }
        }
        Ok(())
    }
}

pub(super) fn apply_worker_transforms(
    transforms: &[WorkerTransform],
    mut array: ArrayRef,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    for stage in transforms {
        context.check_cancelled()?;
        array = match &stage.kind {
            WorkerTransformKind::Project(expressions) => {
                transform::project_array(&stage.fields, expressions, &array, context)?
            }
            WorkerTransformKind::Filter(predicate) => {
                let Some(selected) =
                    transform::filter_array(predicate, &stage.fields, &array, context)?
                else {
                    return Ok(());
                };
                selected
            }
        };
    }
    consume(array)
}

fn admit_vortex_parallel(
    row_count: u64,
    prepared: &PreparedVortexRelational,
    context: &NativeExecutionContext<'_>,
) -> Result<VortexParallelRangePlan> {
    if row_count < MIN_PARALLEL_ROWS || context.cpu_lanes() <= 1 {
        return Ok(None);
    }
    let Some(pool) = prepared.session.shared_compute_pool(context.cpu_lanes())? else {
        return Ok(None);
    };
    let snap = context.memory().snapshot();
    let available = snap.limit_bytes.saturating_sub(snap.reserved_bytes);
    let max_by_memory =
        usize::try_from(available / PER_WORKER_VORTEX_BUDGET_BYTES).unwrap_or(usize::MAX);
    let chunks = usize::try_from(row_count.div_ceil(SPLIT_ROWS)).unwrap_or(usize::MAX);
    let workers = context.cpu_lanes().min(chunks).min(max_by_memory);
    if workers < 2 {
        return Ok(None);
    }
    let ranges = partition_row_ranges(row_count, workers);
    if ranges.len() < 2 {
        return Ok(None);
    }
    Ok(Some((pool, workers, ranges)))
}

fn partition_row_ranges(row_count: u64, workers: usize) -> Vec<Range<u64>> {
    let chunks = usize::try_from(row_count.div_ceil(SPLIT_ROWS)).unwrap_or(usize::MAX);
    let count = workers.min(chunks).max(1);
    let base = chunks / count;
    let rem = chunks % count;
    let mut ranges = Vec::with_capacity(count);
    let mut chunk_start = 0usize;
    for idx in 0..count {
        let len = base + usize::from(idx < rem);
        let chunk_end = chunk_start + len;
        let start = (chunk_start as u64) * SPLIT_ROWS;
        let end = ((chunk_end as u64) * SPLIT_ROWS).min(row_count);
        if start < end {
            ranges.push(start..end);
        }
        chunk_start = chunk_end;
    }
    ranges
}

fn resolve_file_plan(
    source_file: &PreparedVortexSource,
    base_plan: &LocalVortexScanPlan,
    probe_filters: &[ProbeRuntimeFilter],
) -> Result<LocalVortexScanPlan> {
    if let Some(pred) = scan::selective_file_predicate(source_file, probe_filters) {
        scan::plan_with_runtime_predicate(base_plan, pred, source_file.dtype())
    } else {
        Ok(base_plan.clone())
    }
}

#[allow(clippy::too_many_arguments)]
fn run_vortex_file_worker_batches(
    file: &vortex::file::VortexFile,
    plan: &LocalVortexScanPlan,
    range: Range<u64>,
    columns: &[String],
    residual: Option<&MaterializedPredicateEvaluator>,
    probe_filters: &[ProbeRuntimeFilter],
    scan_fields: &[(String, DType)],
    scan_rows: usize,
    batch_rows: usize,
    wctx: &NativeExecutionContext<'_>,
    counts: &mut scan::ScanBatchCounts,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<u64> {
    let mut builder = file
        .scan()
        .map_err(vortex_error)?
        .with_ordered(true)
        .with_concurrency(1)
        .with_natural_splits([0, file.row_count()].into());
    if let Some(filter) = &plan.filter {
        builder = builder.with_filter(super::super::bind_vortex_scan_expr(file, filter)?);
    }
    if let Some(projection) = &plan.projection {
        builder = builder.with_projection(super::super::bind_vortex_scan_expr(file, projection)?);
    }
    let prepared_scan = builder.prepare().map_err(vortex_error)?;
    let mut sizing = Rows::from_fields(Owner::Scan, scan_fields, scan_rows, 2, wctx)?;
    let mut pos = range.start;
    let mut delivered = 0_u64;
    while pos < range.end {
        wctx.check_cancelled()?;
        let selected = sizing.select(range.end - pos, wctx)?;
        let sub_end = pos + selected.rows as u64;
        let mut tasks = prepared_scan
            .execute(Some(pos..sub_end))
            .map_err(vortex_error)?;
        if tasks.len() != 1 {
            return Err(failed("native scan range changed its admitted task count"));
        }
        let task = tasks
            .pop()
            .ok_or_else(|| failed("native scan task is absent"))?;
        if let Some(array) = wctx.runtime().block_on(task).map_err(vortex_error)? {
            delivered = delivered
                .checked_add(array.len() as u64)
                .ok_or_else(|| failed("native scan delivered row count overflow"))?;
            scan::accept_scan_batch_counts(
                &array,
                columns,
                residual,
                probe_filters,
                scan_fields,
                wctx,
                counts,
                batch_rows,
                consume,
            )?;
        }
        sizing.complete(selected, None, wctx);
        pos = sub_end;
    }
    Ok(delivered)
}

#[cfg(feature = "vortex-write")]
#[allow(clippy::too_many_arguments)]
fn run_owned_array_worker_batches(
    owned: &crate::owned_array_source::OwnedArraySource,
    plan: &LocalVortexScanPlan,
    range: Range<u64>,
    columns: &[String],
    residual: Option<&MaterializedPredicateEvaluator>,
    probe_filters: &[ProbeRuntimeFilter],
    scan_fields: &[(String, DType)],
    scan_rows: usize,
    batch_rows: usize,
    wctx: &NativeExecutionContext<'_>,
    counts: &mut scan::ScanBatchCounts,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<u64> {
    use vortex::layout::scan::split_by::SplitBy;

    let (mut builder, scan_stats) = owned.scan_with_stats(wctx.native_session());
    builder = builder
        .with_ordered(true)
        .with_concurrency(1)
        .with_row_range(range)
        .with_split_by(SplitBy::RowCount(scan_rows.max(1)));
    if let Some(filter) = &plan.filter {
        let bound = filter
            .bind(owned.dtype())
            .and_then(|expr| expr.optimize_recursive())
            .map_err(vortex_error)?;
        builder = builder.with_filter(bound);
    }
    if let Some(projection) = &plan.projection {
        let bound = projection
            .bind(owned.dtype())
            .and_then(|expr| expr.optimize_recursive())
            .map_err(vortex_error)?;
        builder = builder.with_projection(bound);
    }
    let iter = builder
        .into_array_iter(wctx.runtime())
        .map_err(vortex_error)?;
    for chunk in iter {
        wctx.check_cancelled()?;
        let array = chunk.map_err(vortex_error)?;
        if !array.is_empty() {
            scan::accept_scan_batch_counts(
                &array,
                columns,
                residual,
                probe_filters,
                scan_fields,
                wctx,
                counts,
                batch_rows,
                consume,
            )?;
        }
    }
    Ok(scan_stats.excluded_zones())
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn run_parallel_aggregate(
    prepared: &PreparedVortexRelational,
    input: &Node,
    spec: &AggregateSpec,
    aggregate: &mut Aggregate<'_>,
    count_partial: bool,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
) -> Result<ParallelAggregateOutcome> {
    if context.cpu_lanes() <= 1 {
        return Ok(ParallelAggregateOutcome::NotAdmitted);
    }
    let scan_rows = scan::scan_batch_rows(metrics, batch_rows);
    let Some(chain) = SourceChain::build(input, &[]) else {
        return Ok(ParallelAggregateOutcome::NotAdmitted);
    };
    let plan = chain.plan;
    match chain.source {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        ScanSource::Batch {
            index: source_index,
            projection,
        } => {
            let Some(shared_spec) = spec.try_clone_for_parallel_merge() else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let Some(input_provider) = metrics.input else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let Some(transforms) = chain.worker_transforms() else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let plan = Arc::new(ParallelAggregatePlan {
                source_index: *source_index,
                projection: Arc::clone(projection),
                mandatory_predicate: plan
                    .pushdown_predicate
                    .as_ref()
                    .map(|pred| (pred.clone(), chain.residual.is_none())),
                residual: chain.residual.cloned(),
                columns: chain.columns.to_vec(),
                scan_fields: chain.fields.to_vec(),
                transforms,
                spec: shared_spec,
                count_partial,
                batch_rows,
                scan_rows,
                finite_float_predicate: chain.finite_float_predicate,
            });
            let mut completed = None;
            input_provider.with_execution(&mut |execution| {
                completed = batch_input::parallel::run_parallel_parquet_aggregate(
                    execution, &plan, context, metrics,
                )?;
                Ok(())
            })?;
            match completed {
                Some(completed) => Ok(ParallelAggregateOutcome::Completed(completed)),
                None => Ok(ParallelAggregateOutcome::NotAdmitted),
            }
        }
        ScanSource::File(source_index) => {
            let source_file = &prepared.sources[*source_index];
            let Some((pool, workers, ranges)) =
                admit_vortex_parallel(source_file.file().row_count(), prepared, context)?
            else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let Some(transforms) = chain.worker_transforms() else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let transforms = Arc::new(transforms);
            let columns: Arc<[String]> = Arc::from(chain.columns);
            let scan_fields: Arc<[(String, DType)]> = Arc::from(chain.fields);
            let residual = chain.residual.cloned();
            let shared_spec = spec.try_clone_for_parallel_merge();
            let effective_plan = plan;
            if let Some(shared_spec) = shared_spec {
                let merged =
                    source_file.with_admitted_native_execution(context, |file, context| {
                        let observation =
                            super::super::native_file_scan_evidence::Observation::plan(
                                source_file,
                                effective_plan,
                                NativeFileScanRoute::RelationalScan,
                                context,
                            )?;
                        let pruning_checks = u64::from(effective_plan.filter.is_some());
                        add(&metrics.scans_started, 1)?;
                        if let Some(filter) = &effective_plan.filter {
                            let excluded =
                            crate::local_primitives::file_pruning::can_prune_file_with_predicate(
                                file,
                                filter,
                                effective_plan.pushdown_predicate.as_ref(),
                            )?;
                            context.record_capability_decision(
                                NativeIoCapability::RegionExclusion,
                                if excluded {
                                    NativeIoDecisionOutcome::Executed
                                } else {
                                    NativeIoDecisionOutcome::Declined
                                },
                                if excluded {
                                    NativeIoDecisionReason::ExclusionProved
                                } else {
                                    NativeIoDecisionReason::ExclusionNotProved
                                },
                                NativeIoObservedWork {
                                    regions: Some(1),
                                    excluded_regions: Some(u64::from(excluded)),
                                    ..NativeIoObservedWork::default()
                                },
                            )?;
                            if excluded {
                                add(&metrics.scans_pruned, 1)?;
                                observation.complete(source_file, context, 0, 0, 1, 1)?;
                                metrics
                                    .source_workers
                                    .set(metrics.source_workers.get().max(1));
                                metrics
                                    .operator_workers
                                    .set(metrics.operator_workers.get().max(1));
                                return Aggregate::new_shared(shared_spec, context.memory());
                            }
                        }
                        add(&metrics.data_scans, 1)?;
                        let child_flag = Arc::new(AtomicBool::new(false));
                        let child_token = CancellationToken::from_shared_flag_with_parent(
                            child_flag,
                            context.cancellation(),
                        );
                        let scope = prepared
                            .session
                            .worker_execution_scope(context, child_token.clone())?;
                        let mut submit_range = |range: Range<u64>| -> Result<
                            ComputeTask<ParallelVortexRangeResult>,
                        > {
                            let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
                            let task_scope = scope.clone();
                            let task_file = file.clone();
                            let task_plan = effective_plan.clone();
                            let task_columns = Arc::clone(&columns);
                            let task_residual = residual.clone();
                            let task_fields = Arc::clone(&scan_fields);
                            let task_transforms = Arc::clone(&transforms);
                            let task_spec = Arc::clone(&shared_spec);
                            let cancel = child_token.clone();
                            pool.submit(
                                Budgeted::new(
                                    move |_worker: &WorkerContext, _lease: &mut MemoryLease| {
                                        task_scope.with_context(|wctx| {
                                            let mut worker_agg =
                                                Aggregate::new_shared(task_spec, wctx.memory())?;
                                            let mut counts = scan::ScanBatchCounts::default();
                                            let delivered = run_vortex_file_worker_batches(
                                                &task_file,
                                                &task_plan,
                                                range,
                                                &task_columns,
                                                task_residual.as_ref(),
                                                &[],
                                                &task_fields,
                                                scan_rows,
                                                batch_rows,
                                                wctx,
                                                &mut counts,
                                                &mut |array| {
                                                    apply_worker_transforms(
                                                        &task_transforms,
                                                        array,
                                                        wctx,
                                                        &mut |final_batch| {
                                                            if count_partial {
                                                                worker_agg.consume_reordered_count(
                                                                    &final_batch,
                                                                    wctx,
                                                                    batch_rows,
                                                                )
                                                            } else {
                                                                worker_agg.consume(
                                                                    &final_batch,
                                                                    wctx,
                                                                    batch_rows,
                                                                )
                                                            }
                                                        },
                                                    )
                                                },
                                            )?;
                                            Ok((worker_agg, counts, delivered))
                                        })
                                    },
                                    lease,
                                ),
                                cancel,
                            )
                        };
                        let (merged_agg, merged_counts, total_delivered) =
                            run_parallel_aggregate_ranges(
                                workers,
                                ranges,
                                &child_token,
                                context,
                                batch_rows,
                                "parallel file aggregate yielded no state",
                                &mut submit_range,
                            )?;
                        observation.complete(
                            source_file,
                            context,
                            total_delivered,
                            1,
                            pruning_checks,
                            0,
                        )?;
                        merged_counts.merge_into(metrics)?;
                        if chain.finite_float_predicate {
                            add(&metrics.pipeline.finite_float_scans, 1)?;
                        }
                        metrics
                            .source_workers
                            .set(metrics.source_workers.get().max(workers as u64));
                        metrics
                            .operator_workers
                            .set(metrics.operator_workers.get().max(workers as u64));
                        Ok(merged_agg)
                    })?;
                chain.record_projections(metrics)?;
                Ok(ParallelAggregateOutcome::Completed(merged))
            } else {
                // Float SUM/AVG or non-mergeable aggregate: ordered parallel source decode -> serial operator.
                source_file.with_admitted_native_execution(context, |file, context| {
                    let observation = super::super::native_file_scan_evidence::Observation::plan(
                        source_file,
                        effective_plan,
                        NativeFileScanRoute::RelationalScan,
                        context,
                    )?;
                    let pruning_checks = u64::from(effective_plan.filter.is_some());
                    add(&metrics.scans_started, 1)?;
                    if let Some(filter) = &effective_plan.filter {
                        let excluded =
                            crate::local_primitives::file_pruning::can_prune_file_with_predicate(
                                file,
                                filter,
                                effective_plan.pushdown_predicate.as_ref(),
                            )?;
                        context.record_capability_decision(
                            NativeIoCapability::RegionExclusion,
                            if excluded {
                                NativeIoDecisionOutcome::Executed
                            } else {
                                NativeIoDecisionOutcome::Declined
                            },
                            if excluded {
                                NativeIoDecisionReason::ExclusionProved
                            } else {
                                NativeIoDecisionReason::ExclusionNotProved
                            },
                            NativeIoObservedWork {
                                regions: Some(1),
                                excluded_regions: Some(u64::from(excluded)),
                                ..NativeIoObservedWork::default()
                            },
                        )?;
                        if excluded {
                            add(&metrics.scans_pruned, 1)?;
                            observation.complete(source_file, context, 0, 0, 1, 1)?;
                            metrics
                                .source_workers
                                .set(metrics.source_workers.get().max(1));
                            metrics
                                .operator_workers
                                .set(metrics.operator_workers.get().max(1));
                            return Ok(());
                        }
                    }
                    add(&metrics.data_scans, 1)?;
                    let mut merged_counts = scan::ScanBatchCounts::default();
                    let mut total_delivered = 0_u64;
                    stream_vortex_file_ranges(
                        file,
                        effective_plan,
                        &pool,
                        workers,
                        ranges,
                        &columns,
                        residual.as_ref(),
                        &[],
                        &scan_fields,
                        &transforms,
                        scan_rows,
                        batch_rows,
                        prepared,
                        context,
                        &mut |counts, delivered| {
                            total_delivered =
                                total_delivered.checked_add(delivered).ok_or_else(|| {
                                    failed("native scan delivered row count overflow")
                                })?;
                            merge_scan_counts(&mut merged_counts, counts)
                        },
                        &mut |final_batch| {
                            if count_partial {
                                aggregate.consume_reordered_count(&final_batch, context, batch_rows)
                            } else {
                                aggregate.consume(&final_batch, context, batch_rows)
                            }
                        },
                    )?;
                    observation.complete(
                        source_file,
                        context,
                        total_delivered,
                        1,
                        pruning_checks,
                        0,
                    )?;
                    merged_counts.merge_into(metrics)?;
                    if chain.finite_float_predicate {
                        add(&metrics.pipeline.finite_float_scans, 1)?;
                    }
                    metrics
                        .source_workers
                        .set(metrics.source_workers.get().max(workers as u64));
                    metrics
                        .operator_workers
                        .set(metrics.operator_workers.get().max(1));
                    Ok(())
                })?;
                chain.record_projections(metrics)?;
                Ok(ParallelAggregateOutcome::ConsumedIntoCaller)
            }
        }
        #[cfg(feature = "vortex-write")]
        ScanSource::OwnedArray {
            index: source_index,
            ..
        } => {
            let owned = &prepared.owned_array_sources[*source_index].1;
            let Some((pool, workers, ranges)) =
                admit_vortex_parallel(owned.row_count(), prepared, context)?
            else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let Some(transforms) = chain.worker_transforms() else {
                return Ok(ParallelAggregateOutcome::NotAdmitted);
            };
            let transforms = Arc::new(transforms);
            let columns: Arc<[String]> = Arc::from(chain.columns);
            let scan_fields: Arc<[(String, DType)]> = Arc::from(chain.fields);
            let residual = chain.residual.cloned();
            let shared_spec = spec.try_clone_for_parallel_merge();
            add(&metrics.scans_started, 1)?;
            add(&metrics.data_scans, 1)?;
            if let Some(shared_spec) = shared_spec {
                let child_flag = Arc::new(AtomicBool::new(false));
                let child_token = CancellationToken::from_shared_flag_with_parent(
                    child_flag,
                    context.cancellation(),
                );
                let scope = prepared
                    .session
                    .worker_execution_scope(context, child_token.clone())?;
                let mut submit_range =
                    |range: Range<u64>| -> Result<ComputeTask<ParallelVortexRangeResult>> {
                        let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
                        let task_scope = scope.clone();
                        let task_owned = owned.clone();
                        let task_plan = plan.clone();
                        let task_columns = Arc::clone(&columns);
                        let task_residual = residual.clone();
                        let task_fields = Arc::clone(&scan_fields);
                        let task_transforms = Arc::clone(&transforms);
                        let task_spec = Arc::clone(&shared_spec);
                        let cancel = child_token.clone();
                        pool.submit(
                            Budgeted::new(
                                move |_worker: &WorkerContext, _lease: &mut MemoryLease| {
                                    task_scope.with_context(|wctx| {
                                        let mut worker_agg =
                                            Aggregate::new_shared(task_spec, wctx.memory())?;
                                        let mut counts = scan::ScanBatchCounts::default();
                                        let pruned = run_owned_array_worker_batches(
                                            &task_owned,
                                            &task_plan,
                                            range,
                                            &task_columns,
                                            task_residual.as_ref(),
                                            &[],
                                            &task_fields,
                                            scan_rows,
                                            batch_rows,
                                            wctx,
                                            &mut counts,
                                            &mut |array| {
                                                apply_worker_transforms(
                                                    &task_transforms,
                                                    array,
                                                    wctx,
                                                    &mut |final_batch| {
                                                        if count_partial {
                                                            worker_agg.consume_reordered_count(
                                                                &final_batch,
                                                                wctx,
                                                                batch_rows,
                                                            )
                                                        } else {
                                                            worker_agg.consume(
                                                                &final_batch,
                                                                wctx,
                                                                batch_rows,
                                                            )
                                                        }
                                                    },
                                                )
                                            },
                                        )?;
                                        Ok((worker_agg, counts, pruned))
                                    })
                                },
                                lease,
                            ),
                            cancel,
                        )
                    };
                let (merged_agg, merged_counts, total_pruned) = run_parallel_aggregate_ranges(
                    workers,
                    ranges,
                    &child_token,
                    context,
                    batch_rows,
                    "parallel owned-array aggregate yielded no state",
                    &mut submit_range,
                )?;
                if plan.filter.is_some() && owned.has_zone_maps() {
                    let regions = owned.row_count().div_ceil(SPLIT_ROWS);
                    context.record_capability_decision(
                        NativeIoCapability::RegionExclusion,
                        if total_pruned > 0 {
                            NativeIoDecisionOutcome::Executed
                        } else {
                            NativeIoDecisionOutcome::Declined
                        },
                        if total_pruned > 0 {
                            NativeIoDecisionReason::ExclusionProved
                        } else {
                            NativeIoDecisionReason::ExclusionNotProved
                        },
                        NativeIoObservedWork {
                            regions: Some(regions),
                            excluded_regions: Some(total_pruned),
                            ..NativeIoObservedWork::default()
                        },
                    )?;
                }
                merged_counts.merge_into(metrics)?;
                if chain.finite_float_predicate {
                    add(&metrics.pipeline.finite_float_scans, 1)?;
                }
                metrics
                    .source_workers
                    .set(metrics.source_workers.get().max(workers as u64));
                metrics
                    .operator_workers
                    .set(metrics.operator_workers.get().max(workers as u64));
                Ok(ParallelAggregateOutcome::Completed(merged_agg))
            } else {
                let mut merged_counts = scan::ScanBatchCounts::default();
                let mut total_pruned = 0_u64;
                stream_owned_array_ranges(
                    owned,
                    plan,
                    &pool,
                    workers,
                    ranges,
                    &columns,
                    residual.as_ref(),
                    &[],
                    &scan_fields,
                    &transforms,
                    scan_rows,
                    batch_rows,
                    prepared,
                    context,
                    &mut |counts, pruned| {
                        total_pruned += pruned;
                        merge_scan_counts(&mut merged_counts, counts)
                    },
                    &mut |final_batch| {
                        if count_partial {
                            aggregate.consume_reordered_count(&final_batch, context, batch_rows)
                        } else {
                            aggregate.consume(&final_batch, context, batch_rows)
                        }
                    },
                )?;
                if plan.filter.is_some() && owned.has_zone_maps() {
                    let regions = owned.row_count().div_ceil(SPLIT_ROWS);
                    context.record_capability_decision(
                        NativeIoCapability::RegionExclusion,
                        if total_pruned > 0 {
                            NativeIoDecisionOutcome::Executed
                        } else {
                            NativeIoDecisionOutcome::Declined
                        },
                        if total_pruned > 0 {
                            NativeIoDecisionReason::ExclusionProved
                        } else {
                            NativeIoDecisionReason::ExclusionNotProved
                        },
                        NativeIoObservedWork {
                            regions: Some(regions),
                            excluded_regions: Some(total_pruned),
                            ..NativeIoObservedWork::default()
                        },
                    )?;
                }
                merged_counts.merge_into(metrics)?;
                if chain.finite_float_predicate {
                    add(&metrics.pipeline.finite_float_scans, 1)?;
                }
                metrics
                    .source_workers
                    .set(metrics.source_workers.get().max(workers as u64));
                metrics
                    .operator_workers
                    .set(metrics.operator_workers.get().max(1));
                Ok(ParallelAggregateOutcome::ConsumedIntoCaller)
            }
        }
        _ => Ok(ParallelAggregateOutcome::NotAdmitted),
    }
}

fn run_parallel_aggregate_ranges(
    workers: usize,
    ranges: Vec<Range<u64>>,
    child_token: &CancellationToken,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    empty_error: &str,
    submit_range: &mut dyn FnMut(Range<u64>) -> Result<ComputeTask<ParallelVortexRangeResult>>,
) -> Result<(Aggregate<'static>, scan::ScanBatchCounts, u64)> {
    let mut active: VecDeque<ComputeTask<ParallelVortexRangeResult>> =
        VecDeque::with_capacity(workers);
    let mut range_iter = ranges.into_iter();
    for _ in 0..workers {
        let Some(range) = range_iter.next() else {
            break;
        };
        match submit_range(range) {
            Ok(task) => active.push_back(task),
            Err(error) => {
                child_token.cancel();
                while let Some(task) = active.pop_front() {
                    let _ = task.join();
                }
                return Err(error);
            }
        }
    }
    let mut merged_agg: Option<Aggregate<'static>> = None;
    let mut merged_counts = scan::ScanBatchCounts::default();
    let mut total_extra = 0_u64;
    while let Some(task) = active.pop_front() {
        if let Some(next_range) = range_iter.next() {
            match submit_range(next_range) {
                Ok(next_task) => active.push_back(next_task),
                Err(error) => {
                    child_token.cancel();
                    let _ = task.join();
                    while let Some(rest) = active.pop_front() {
                        let _ = rest.join();
                    }
                    return Err(error);
                }
            }
        }
        if let Err(error) = context.check_cancelled() {
            child_token.cancel();
            let _ = task.join();
            while let Some(rest) = active.pop_front() {
                let _ = rest.join();
            }
            return Err(error);
        }
        let joined = match task.join() {
            Ok(done) => done,
            Err(error) => {
                child_token.cancel();
                while let Some(rest) = active.pop_front() {
                    let _ = rest.join();
                }
                return Err(error);
            }
        };
        let (((worker_agg, worker_counts, extra), delta), lease) = joined.into_parts();
        drop(lease);
        let step = (|| -> Result<()> {
            context.merge_worker_delta(delta)?;
            total_extra = total_extra
                .checked_add(extra)
                .ok_or_else(|| failed("native scan row counter overflow"))?;
            merge_scan_counts(&mut merged_counts, worker_counts)?;
            match &mut merged_agg {
                None => merged_agg = Some(worker_agg),
                Some(existing) => {
                    existing.merge_from(worker_agg, context, batch_rows)?;
                }
            }
            Ok(())
        })();
        if let Err(error) = step {
            child_token.cancel();
            while let Some(rest) = active.pop_front() {
                let _ = rest.join();
            }
            return Err(error);
        }
    }
    let merged = merged_agg.ok_or_else(|| failed(empty_error))?;
    Ok((merged, merged_counts, total_extra))
}

fn merge_scan_counts(dst: &mut scan::ScanBatchCounts, src: scan::ScanBatchCounts) -> Result<()> {
    dst.scan_rows = dst
        .scan_rows
        .checked_add(src.scan_rows)
        .ok_or_else(|| failed("scan row counter overflow"))?;
    dst.scan_batches = dst
        .scan_batches
        .checked_add(src.scan_batches)
        .ok_or_else(|| failed("scan batch counter overflow"))?;
    dst.scans_started = dst
        .scans_started
        .checked_add(src.scans_started)
        .ok_or_else(|| failed("scan counter overflow"))?;
    dst.data_scans = dst
        .data_scans
        .checked_add(src.data_scans)
        .ok_or_else(|| failed("data scan counter overflow"))?;
    dst.residual_batches = dst
        .residual_batches
        .checked_add(src.residual_batches)
        .ok_or_else(|| failed("residual batch counter overflow"))?;
    Ok(())
}

type StreamTask<S> = (
    Receiver<Result<ArrayRef>>,
    ComputeTask<((scan::ScanBatchCounts, S), WorkerExecutionDelta)>,
);

fn teardown_ordered_streams<S: Send + 'static>(
    child_token: &CancellationToken,
    current_rx: Option<Receiver<Result<ArrayRef>>>,
    current_task: Option<ComputeTask<((scan::ScanBatchCounts, S), WorkerExecutionDelta)>>,
    mut pending: VecDeque<StreamTask<S>>,
) {
    child_token.cancel();
    drop(current_rx);
    for (rx, _) in &mut pending {
        let (_, dummy_rx) = mpsc::sync_channel(0);
        let real_rx = std::mem::replace(rx, dummy_rx);
        drop(real_rx);
    }
    if let Some(task) = current_task {
        let _ = task.join();
    }
    while let Some((rx, task)) = pending.pop_front() {
        drop(rx);
        let _ = task.join();
    }
}

#[allow(clippy::too_many_arguments)]
fn run_ordered_streams<S: Send + 'static>(
    workers: usize,
    child_token: &CancellationToken,
    context: &NativeExecutionContext<'_>,
    submit_next: &mut dyn FnMut() -> Result<Option<StreamTask<S>>>,
    on_summary: &mut dyn FnMut(scan::ScanBatchCounts, S) -> Result<()>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let mut active: VecDeque<StreamTask<S>> = VecDeque::with_capacity(workers);
    for _ in 0..workers {
        match submit_next() {
            Ok(Some(task)) => active.push_back(task),
            Ok(None) => break,
            Err(error) => {
                teardown_ordered_streams(child_token, None, None, active);
                return Err(error);
            }
        }
    }
    while let Some((rx, task)) = active.pop_front() {
        match submit_next() {
            Ok(Some(next_task)) => active.push_back(next_task),
            Ok(None) => {}
            Err(error) => {
                teardown_ordered_streams(child_token, Some(rx), Some(task), active);
                return Err(error);
            }
        }
        loop {
            if let Err(error) = context.check_cancelled() {
                teardown_ordered_streams(child_token, Some(rx), Some(task), active);
                return Err(error);
            }
            match rx.recv() {
                Ok(Ok(batch)) => {
                    if let Err(error) = consume(batch) {
                        teardown_ordered_streams(child_token, Some(rx), Some(task), active);
                        return Err(error);
                    }
                }
                Ok(Err(error)) => {
                    teardown_ordered_streams(child_token, Some(rx), Some(task), active);
                    return Err(error);
                }
                Err(_) => break,
            }
        }
        let joined = match task.join() {
            Ok(done) => done,
            Err(error) => {
                teardown_ordered_streams(child_token, None, None, active);
                return Err(error);
            }
        };
        let (((counts, summary), delta), lease) = joined.into_parts();
        drop(lease);
        if let Err(error) = context
            .merge_worker_delta(delta)
            .and_then(|()| on_summary(counts, summary))
        {
            teardown_ordered_streams(child_token, None, None, active);
            return Err(error);
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn stream_vortex_file_ranges(
    file: &vortex::file::VortexFile,
    plan: &LocalVortexScanPlan,
    pool: &ComputePool,
    workers: usize,
    ranges: Vec<Range<u64>>,
    columns: &Arc<[String]>,
    residual: Option<&MaterializedPredicateEvaluator>,
    probe_filters: &[ProbeRuntimeFilter],
    scan_fields: &Arc<[(String, DType)]>,
    transforms: &Arc<Vec<WorkerTransform>>,
    scan_rows: usize,
    batch_rows: usize,
    prepared: &PreparedVortexRelational,
    context: &NativeExecutionContext<'_>,
    on_summary: &mut dyn FnMut(scan::ScanBatchCounts, u64) -> Result<()>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let child_flag = Arc::new(AtomicBool::new(false));
    let child_token =
        CancellationToken::from_shared_flag_with_parent(child_flag, context.cancellation());
    let scope = prepared
        .session
        .worker_execution_scope(context, child_token.clone())?;
    let shared_filters: Arc<[ProbeRuntimeFilter]> = Arc::from(probe_filters);
    let mut range_iter = ranges.into_iter();
    let mut submit_next = || -> Result<Option<StreamTask<u64>>> {
        let Some(range) = range_iter.next() else {
            return Ok(None);
        };
        let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
        let (tx, rx) = mpsc::sync_channel::<Result<ArrayRef>>(BOUNDED_CHANNEL_DEPTH);
        let task_scope = scope.clone();
        let task_file = file.clone();
        let task_plan = plan.clone();
        let task_columns = Arc::clone(columns);
        let task_residual = residual.cloned();
        let task_filters = Arc::clone(&shared_filters);
        let task_fields = Arc::clone(scan_fields);
        let task_transforms = Arc::clone(transforms);
        let cancel = child_token.clone();
        let task = pool.submit(
            Budgeted::new(
                move |_worker: &WorkerContext, _lease: &mut MemoryLease| {
                    task_scope.with_context(|wctx| {
                        let mut counts = scan::ScanBatchCounts::default();
                        let res = run_vortex_file_worker_batches(
                            &task_file,
                            &task_plan,
                            range,
                            &task_columns,
                            task_residual.as_ref(),
                            &task_filters,
                            &task_fields,
                            scan_rows,
                            batch_rows,
                            wctx,
                            &mut counts,
                            &mut |array| {
                                apply_worker_transforms(
                                    &task_transforms,
                                    array,
                                    wctx,
                                    &mut |final_batch| {
                                        if tx.send(Ok(final_batch)).is_err() {
                                            return Err(failed(
                                                "parallel scan consumer stopped early",
                                            ));
                                        }
                                        Ok(())
                                    },
                                )
                            },
                        );
                        match res {
                            Ok(delivered) => Ok((counts, delivered)),
                            Err(error) => {
                                let _ = tx.send(Err(error.clone()));
                                Err(error)
                            }
                        }
                    })
                },
                lease,
            ),
            cancel,
        )?;
        Ok(Some((rx, task)))
    };
    run_ordered_streams(
        workers,
        &child_token,
        context,
        &mut submit_next,
        on_summary,
        consume,
    )
}

#[cfg(feature = "vortex-write")]
#[allow(clippy::too_many_arguments)]
fn stream_owned_array_ranges(
    owned: &crate::owned_array_source::OwnedArraySource,
    plan: &LocalVortexScanPlan,
    pool: &ComputePool,
    workers: usize,
    ranges: Vec<Range<u64>>,
    columns: &Arc<[String]>,
    residual: Option<&MaterializedPredicateEvaluator>,
    probe_filters: &[ProbeRuntimeFilter],
    scan_fields: &Arc<[(String, DType)]>,
    transforms: &Arc<Vec<WorkerTransform>>,
    scan_rows: usize,
    batch_rows: usize,
    prepared: &PreparedVortexRelational,
    context: &NativeExecutionContext<'_>,
    on_summary: &mut dyn FnMut(scan::ScanBatchCounts, u64) -> Result<()>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let child_flag = Arc::new(AtomicBool::new(false));
    let child_token =
        CancellationToken::from_shared_flag_with_parent(child_flag, context.cancellation());
    let scope = prepared
        .session
        .worker_execution_scope(context, child_token.clone())?;
    let shared_filters: Arc<[ProbeRuntimeFilter]> = Arc::from(probe_filters);
    let mut range_iter = ranges.into_iter();
    let mut submit_next = || -> Result<Option<StreamTask<u64>>> {
        let Some(range) = range_iter.next() else {
            return Ok(None);
        };
        let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
        let (tx, rx) = mpsc::sync_channel::<Result<ArrayRef>>(BOUNDED_CHANNEL_DEPTH);
        let task_scope = scope.clone();
        let task_owned = owned.clone();
        let task_plan = plan.clone();
        let task_columns = Arc::clone(columns);
        let task_residual = residual.cloned();
        let task_filters = Arc::clone(&shared_filters);
        let task_fields = Arc::clone(scan_fields);
        let task_transforms = Arc::clone(transforms);
        let cancel = child_token.clone();
        let task = pool.submit(
            Budgeted::new(
                move |_worker: &WorkerContext, _lease: &mut MemoryLease| {
                    task_scope.with_context(|wctx| {
                        let mut counts = scan::ScanBatchCounts::default();
                        let res = run_owned_array_worker_batches(
                            &task_owned,
                            &task_plan,
                            range,
                            &task_columns,
                            task_residual.as_ref(),
                            &task_filters,
                            &task_fields,
                            scan_rows,
                            batch_rows,
                            wctx,
                            &mut counts,
                            &mut |array| {
                                apply_worker_transforms(
                                    &task_transforms,
                                    array,
                                    wctx,
                                    &mut |final_batch| {
                                        if tx.send(Ok(final_batch)).is_err() {
                                            return Err(failed(
                                                "parallel scan consumer stopped early",
                                            ));
                                        }
                                        Ok(())
                                    },
                                )
                            },
                        );
                        match res {
                            Ok(pruned) => Ok((counts, pruned)),
                            Err(error) => {
                                let _ = tx.send(Err(error.clone()));
                                Err(error)
                            }
                        }
                    })
                },
                lease,
            ),
            cancel,
        )?;
        Ok(Some((rx, task)))
    };
    run_ordered_streams(
        workers,
        &child_token,
        context,
        &mut submit_next,
        on_summary,
        consume,
    )
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(super) fn try_run_parallel_join<'a>(
    prepared: &PreparedVortexRelational,
    left: &Node,
    join: super::native_relational_join::Join<'a>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    left_filters: &[ProbeRuntimeFilter],
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<Option<super::native_relational_join::Join<'a>>> {
    use crate::local_primitives::native_capacity::ReservedVec;

    type JoinStreamTask = StreamTask<(u64, Option<ReservedVec<bool>>)>;

    enum AdmittedJoinPlan<'a> {
        File {
            source_file: &'a PreparedVortexSource,
            pool: Arc<ComputePool>,
            workers: usize,
            ranges: Vec<Range<u64>>,
        },
        #[cfg(feature = "vortex-write")]
        OwnedArray {
            owned: &'a crate::owned_array_source::OwnedArraySource,
            pool: Arc<ComputePool>,
            workers: usize,
            ranges: Vec<Range<u64>>,
        },
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        Batch {
            source_index: usize,
            projection: &'a Arc<super::PreparedMemoryProjection>,
        },
    }
    if context.cpu_lanes() <= 1 {
        return Ok(Some(join));
    }
    let scan_rows = scan::scan_batch_rows(metrics, batch_rows);
    let Some(chain) = SourceChain::build(left, left_filters) else {
        return Ok(Some(join));
    };
    let scan_filters = chain.probes.as_ref();
    let plan = chain.plan;
    let residual = chain.residual;
    let finite_float_predicate = chain.finite_float_predicate;
    // Admit before sealing so serial sources pay no second build or match cost.
    let admitted_plan = match chain.source {
        ScanSource::File(index) => {
            let source_file = &prepared.sources[*index];
            if scan::empty_probe(source_file.dtype(), residual.is_some(), scan_filters) {
                return Ok(Some(join));
            }
            let Some((pool, workers, ranges)) =
                admit_vortex_parallel(source_file.file().row_count(), prepared, context)?
            else {
                return Ok(Some(join));
            };
            AdmittedJoinPlan::File {
                source_file,
                pool,
                workers,
                ranges,
            }
        }
        #[cfg(feature = "vortex-write")]
        ScanSource::OwnedArray { index, .. } => {
            let owned = &prepared.owned_array_sources[*index].1;
            if scan::empty_probe(owned.dtype(), residual.is_some(), scan_filters) {
                return Ok(Some(join));
            }
            let Some((pool, workers, ranges)) =
                admit_vortex_parallel(owned.row_count(), prepared, context)?
            else {
                return Ok(Some(join));
            };
            AdmittedJoinPlan::OwnedArray {
                owned,
                pool,
                workers,
                ranges,
            }
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        ScanSource::Batch {
            index: source_index,
            projection,
        } => {
            let Some(input_provider) = metrics.input else {
                return Ok(Some(join));
            };
            let mut can_admit = false;
            input_provider.with_execution(&mut |execution| {
                can_admit = batch_input::parallel::can_admit_parallel_parquet_join(
                    execution,
                    *source_index,
                    residual.is_none(),
                    scan_filters,
                    context,
                )?;
                Ok(())
            })?;
            if !can_admit {
                return Ok(Some(join));
            }
            AdmittedJoinPlan::Batch {
                source_index: *source_index,
                projection,
            }
        }
        _ => return Ok(Some(join)),
    };

    let Some(transforms) = chain.worker_transforms() else {
        return Ok(Some(join));
    };
    let transforms = Arc::new(transforms);

    let mut sealed_join = match join.try_into_sealed_parallel(&left.fields, context)? {
        Ok(sealed) => Arc::new(sealed),
        Err(join) => return Ok(Some(join)),
    };

    match admitted_plan {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        AdmittedJoinPlan::Batch {
            source_index,
            projection,
        } => {
            let Some(input_provider) = metrics.input else {
                unreachable!("verified above");
            };
            let mandatory_predicate = plan
                .pushdown_predicate
                .as_ref()
                .map(|pred| (pred.clone(), residual.is_none()));
            let mut matched_vecs = None;
            input_provider.with_execution(&mut |execution| {
                matched_vecs = batch_input::parallel::run_parallel_parquet_join(
                    execution,
                    source_index,
                    projection,
                    mandatory_predicate.as_ref(),
                    residual,
                    scan_filters,
                    chain.columns,
                    chain.fields,
                    &transforms,
                    &sealed_join,
                    scan_rows,
                    batch_rows,
                    finite_float_predicate,
                    context,
                    metrics,
                    consume,
                )?;
                Ok(())
            })?;
            if let Some(matched_vecs) = matched_vecs {
                let sealed_mut = Arc::get_mut(&mut sealed_join)
                    .ok_or_else(|| failed("parallel join workers still retain sealed state"))?;
                for m in matched_vecs {
                    sealed_mut.merge_matched(&m.values)?;
                }
                sealed_join.finish(context, batch_rows, consume)?;
                context.record_native_join_work(&sealed_join.join_work()?)?;
                return Ok(None);
            }
            let sealed_mut = Arc::get_mut(&mut sealed_join)
                .ok_or_else(|| failed("parallel join state unexpectedly shared"))?;
            prepared.run_with_probe_filters(
                left,
                context,
                metrics,
                batch_rows,
                None,
                left_filters,
                &mut |array| {
                    sealed_mut
                        .consume_serial(array, context, batch_rows, consume)
                        .map(|_| ())
                },
            )?;
            sealed_join.finish(context, batch_rows, consume)?;
            context.record_native_join_work(&sealed_join.join_work()?)?;
            Ok(None)
        }
        AdmittedJoinPlan::File {
            source_file,
            pool,
            workers,
            ranges,
        } => {
            let columns: Arc<[String]> = Arc::from(chain.columns);
            let scan_fields: Arc<[(String, DType)]> = Arc::from(chain.fields);
            let shared_filters: Arc<[ProbeRuntimeFilter]> = Arc::from(scan_filters);
            let residual = residual.cloned();
            let effective_plan = resolve_file_plan(source_file, plan, &shared_filters)?;

            let matched_vecs: Vec<ReservedVec<bool>> = source_file.with_admitted_native_execution(
                context,
                |file, context| {
                    let observation = super::super::native_file_scan_evidence::Observation::plan(
                        source_file,
                        &effective_plan,
                        NativeFileScanRoute::RelationalScan,
                        context,
                    )?;
                    let pruning_checks = u64::from(effective_plan.filter.is_some());
                    add(&metrics.scans_started, 1)?;
                    if let Some(filter) = &effective_plan.filter {
                        let excluded =
                            crate::local_primitives::file_pruning::can_prune_file_with_predicate(
                                file,
                                filter,
                                effective_plan.pushdown_predicate.as_ref(),
                            )?;
                        context.record_capability_decision(
                            NativeIoCapability::RegionExclusion,
                            if excluded {
                                NativeIoDecisionOutcome::Executed
                            } else {
                                NativeIoDecisionOutcome::Declined
                            },
                            if excluded {
                                NativeIoDecisionReason::ExclusionProved
                            } else {
                                NativeIoDecisionReason::ExclusionNotProved
                            },
                            NativeIoObservedWork {
                                regions: Some(1),
                                excluded_regions: Some(u64::from(excluded)),
                                ..NativeIoObservedWork::default()
                            },
                        )?;
                        if excluded {
                            add(&metrics.scans_pruned, 1)?;
                            observation.complete(source_file, context, 0, 0, 1, 1)?;
                            return Ok(Vec::new());
                        }
                    }
                    add(&metrics.data_scans, 1)?;
                    let child_flag = Arc::new(AtomicBool::new(false));
                    let child_token = CancellationToken::from_shared_flag_with_parent(
                        child_flag,
                        context.cancellation(),
                    );
                    let scope = prepared
                        .session
                        .worker_execution_scope(context, child_token.clone())?;
                    let mut range_iter = ranges.into_iter();
                    let mut submit_next = || -> Result<Option<JoinStreamTask>> {
                            let Some(range) = range_iter.next() else {
                                return Ok(None);
                            };
                            let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
                            let (tx, rx) =
                                mpsc::sync_channel::<Result<ArrayRef>>(BOUNDED_CHANNEL_DEPTH);
                            let task_scope = scope.clone();
                            let task_file = file.clone();
                            let task_plan = effective_plan.clone();
                            let task_columns = Arc::clone(&columns);
                            let task_residual = residual.clone();
                            let task_filters = Arc::clone(&shared_filters);
                            let task_fields = Arc::clone(&scan_fields);
                            let task_transforms = Arc::clone(&transforms);
                            let task_join = Arc::clone(&sealed_join);
                            let cancel = child_token.clone();
                            let task = pool.submit(
                                Budgeted::new(
                                    move |_worker: &WorkerContext, _lease: &mut MemoryLease| {
                                        task_scope.with_context(|wctx| {
                                            let mut counts = scan::ScanBatchCounts::default();
                                            let mut worker_matched =
                                                task_join.new_worker_matched(wctx.memory())?;
                                            let res = run_vortex_file_worker_batches(
                                                &task_file,
                                                &task_plan,
                                                range,
                                                &task_columns,
                                                task_residual.as_ref(),
                                                &task_filters,
                                                &task_fields,
                                                scan_rows,
                                                batch_rows,
                                                wctx,
                                                &mut counts,
                                                &mut |array| {
                                                    apply_worker_transforms(
                                                        &task_transforms,
                                                        array,
                                                        wctx,
                                                        &mut |final_batch| {
                                                            task_join.consume_sealed(
                                                                final_batch,
                                                                worker_matched
                                                                    .as_mut()
                                                                    .map(|v| v.values.as_mut_slice()),
                                                                wctx,
                                                                batch_rows,
                                                                &mut |out_batch| {
                                                                    tx.send(Ok(out_batch))
                                                                        .map_err(|_| {
                                                                            failed(
                                                                                "parallel join consumer stopped early",
                                                                            )
                                                                        })
                                                                },
                                                            )?;
                                                            Ok(())
                                                        },
                                                    )
                                                },
                                            );
                                            match res {
                                                Ok(delivered) => {
                                                    Ok((counts, (delivered, worker_matched)))
                                                }
                                                Err(error) => {
                                                    let _ = tx.send(Err(error.clone()));
                                                    Err(error)
                                                }
                                            }
                                        })
                                    },
                                    lease,
                                ),
                                cancel,
                            )?;
                            Ok(Some((rx, task)))
                        };
                    let mut merged_counts = scan::ScanBatchCounts::default();
                    let mut total_delivered = 0_u64;
                    let mut collected_matched = Vec::new();
                    run_ordered_streams(
                        workers,
                        &child_token,
                        context,
                        &mut submit_next,
                        &mut |counts, (delivered, worker_matched)| {
                            total_delivered = total_delivered
                                .checked_add(delivered)
                                .ok_or_else(|| failed("native scan delivered row count overflow"))?;
                            if let Some(m) = worker_matched {
                                collected_matched.push(m);
                            }
                            merge_scan_counts(&mut merged_counts, counts)
                        },
                        consume,
                    )?;
                    observation.complete(
                        source_file,
                        context,
                        total_delivered,
                        1,
                        pruning_checks,
                        0,
                    )?;
                    merged_counts.merge_into(metrics)?;
                    if finite_float_predicate {
                        add(&metrics.pipeline.finite_float_scans, 1)?;
                    }
                    metrics
                        .source_workers
                        .set(metrics.source_workers.get().max(workers as u64));
                    metrics
                        .operator_workers
                        .set(metrics.operator_workers.get().max(workers as u64));
                    Ok(collected_matched)
                },
            )?;
            let sealed_mut = Arc::get_mut(&mut sealed_join)
                .ok_or_else(|| failed("parallel join workers still retain sealed state"))?;
            for m in matched_vecs {
                sealed_mut.merge_matched(&m.values)?;
            }
            sealed_join.finish(context, batch_rows, consume)?;
            context.record_native_join_work(&sealed_join.join_work()?)?;
            chain.record_projections(metrics)?;
            Ok(None)
        }
        #[cfg(feature = "vortex-write")]
        AdmittedJoinPlan::OwnedArray {
            owned,
            pool,
            workers,
            ranges,
        } => {
            let columns: Arc<[String]> = Arc::from(chain.columns);
            let scan_fields: Arc<[(String, DType)]> = Arc::from(chain.fields);
            let shared_filters: Arc<[ProbeRuntimeFilter]> = Arc::from(scan_filters);
            let residual = residual.cloned();
            let effective_plan = if let Some(pred) =
                scan::admitted_runtime_predicate(&shared_filters, owned.dtype())
            {
                scan::plan_with_runtime_predicate(plan, pred, owned.dtype())?
            } else {
                plan.clone()
            };
            add(&metrics.scans_started, 1)?;
            add(&metrics.data_scans, 1)?;
            let child_flag = Arc::new(AtomicBool::new(false));
            let child_token =
                CancellationToken::from_shared_flag_with_parent(child_flag, context.cancellation());
            let scope = prepared
                .session
                .worker_execution_scope(context, child_token.clone())?;
            let mut range_iter = ranges.into_iter();
            let mut submit_next = || -> Result<Option<JoinStreamTask>> {
                let Some(range) = range_iter.next() else {
                    return Ok(None);
                };
                let lease = context.memory().reserve(TASK_RESERVATION_BYTES)?;
                let (tx, rx) = mpsc::sync_channel::<Result<ArrayRef>>(BOUNDED_CHANNEL_DEPTH);
                let task_scope = scope.clone();
                let task_owned = owned.clone();
                let task_plan = effective_plan.clone();
                let task_columns = Arc::clone(&columns);
                let task_residual = residual.clone();
                let task_filters = Arc::clone(&shared_filters);
                let task_fields = Arc::clone(&scan_fields);
                let task_transforms = Arc::clone(&transforms);
                let task_join = Arc::clone(&sealed_join);
                let cancel = child_token.clone();
                let task = pool.submit(
                        Budgeted::new(
                            move |_worker: &WorkerContext, _lease: &mut MemoryLease| {
                                task_scope.with_context(|wctx| {
                                    let mut counts = scan::ScanBatchCounts::default();
                                    let mut worker_matched =
                                        task_join.new_worker_matched(wctx.memory())?;
                                    let res = run_owned_array_worker_batches(
                                        &task_owned,
                                        &task_plan,
                                        range,
                                        &task_columns,
                                        task_residual.as_ref(),
                                        &task_filters,
                                        &task_fields,
                                        scan_rows,
                                        batch_rows,
                                        wctx,
                                        &mut counts,
                                        &mut |array| {
                                            apply_worker_transforms(
                                                &task_transforms,
                                                array,
                                                wctx,
                                                &mut |final_batch| {
                                                    task_join.consume_sealed(
                                                        final_batch,
                                                        worker_matched
                                                            .as_mut()
                                                            .map(|v| v.values.as_mut_slice()),
                                                        wctx,
                                                        batch_rows,
                                                        &mut |out_batch| {
                                                            tx.send(Ok(out_batch)).map_err(|_| {
                                                                failed(
                                                                    "parallel join consumer stopped early",
                                                                )
                                                            })
                                                        },
                                                    )?;
                                                    Ok(())
                                                },
                                            )
                                        },
                                    );
                                    match res {
                                        Ok(pruned) => Ok((counts, (pruned, worker_matched))),
                                        Err(error) => {
                                            let _ = tx.send(Err(error.clone()));
                                            Err(error)
                                        }
                                    }
                                })
                            },
                            lease,
                        ),
                        cancel,
                    )?;
                Ok(Some((rx, task)))
            };
            let mut merged_counts = scan::ScanBatchCounts::default();
            let mut total_pruned = 0_u64;
            let mut matched_vecs = Vec::new();
            run_ordered_streams(
                workers,
                &child_token,
                context,
                &mut submit_next,
                &mut |counts, (pruned, worker_matched)| {
                    total_pruned += pruned;
                    if let Some(m) = worker_matched {
                        matched_vecs.push(m);
                    }
                    merge_scan_counts(&mut merged_counts, counts)
                },
                consume,
            )?;
            if effective_plan.filter.is_some() && owned.has_zone_maps() {
                let regions = owned.row_count().div_ceil(SPLIT_ROWS);
                context.record_capability_decision(
                    NativeIoCapability::RegionExclusion,
                    if total_pruned > 0 {
                        NativeIoDecisionOutcome::Executed
                    } else {
                        NativeIoDecisionOutcome::Declined
                    },
                    if total_pruned > 0 {
                        NativeIoDecisionReason::ExclusionProved
                    } else {
                        NativeIoDecisionReason::ExclusionNotProved
                    },
                    NativeIoObservedWork {
                        regions: Some(regions),
                        excluded_regions: Some(total_pruned),
                        ..NativeIoObservedWork::default()
                    },
                )?;
            }
            merged_counts.merge_into(metrics)?;
            if finite_float_predicate {
                add(&metrics.pipeline.finite_float_scans, 1)?;
            }
            metrics
                .source_workers
                .set(metrics.source_workers.get().max(workers as u64));
            metrics
                .operator_workers
                .set(metrics.operator_workers.get().max(workers as u64));
            let sealed_mut = Arc::get_mut(&mut sealed_join)
                .ok_or_else(|| failed("parallel join workers still retain sealed state"))?;
            for m in matched_vecs {
                sealed_mut.merge_matched(&m.values)?;
            }
            sealed_join.finish(context, batch_rows, consume)?;
            context.record_native_join_work(&sealed_join.join_work()?)?;
            Ok(None)
        }
    }
}
