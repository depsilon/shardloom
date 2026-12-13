//! A bounded physical range feeds the same ordered operators on every source.
//! The prepared declaration decides eligibility before any source starts or
//! join is sealed. The readers own only layout-specific operations and proof.

use super::super::{
    native_relational_aggregate::{Aggregate, Spec as AggregateSpec},
    native_relational_join::SealedJoin,
    native_relational_probe_filter::ProbeRuntimeFilter,
};
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::batch_input::parallel as parquet;
use super::{
    ArrayRef, DType, LocalVortexScanPlan, MaterializedPredicateEvaluator, Metrics,
    NativeExecutionContext, Node, NodeKind, PreparedVortexRelational, PreparedVortexSource,
    ReservedVec, Result, ScanSource, add, failed, ranges, scan,
    source_path::{self, Probes, Step},
    transform,
};
use std::{ops::Range, sync::Arc};

const SPLIT_ROWS: u64 = scan::SCAN_ROWS as u64;
const PER_WORKER_VORTEX_BUDGET_BYTES: u64 = 512 * 1024;

enum WorkerTransformKind {
    Project(Vec<super::native_relational_expression::Expression>),
    Filter(super::native_relational_expression::Expression),
}

struct WorkerTransform {
    fields: Vec<(String, DType)>,
    kind: WorkerTransformKind,
}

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

fn apply_worker_transforms(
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

enum Target<'a> {
    File(&'a PreparedVortexSource),
    #[cfg(feature = "vortex-write")]
    Owned(&'a crate::owned_array_source::OwnedArraySource),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Batch(parquet::OperatorInput),
}

struct Admitted<'a> {
    target: Target<'a>,
    ranges: ranges::Admission,
    transforms: Vec<WorkerTransform>,
}

impl SourceChain<'_, '_> {
    fn admit<'a>(
        &self,
        prepared: &'a PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
    ) -> Result<Option<Admitted<'a>>> {
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = metrics;
        let vortex = |rows: u64, dtype: &DType| {
            if scan::empty_probe(dtype, self.residual.is_some(), &self.probes) {
                return Ok(None);
            }
            let splits = usize::try_from(rows.div_ceil(SPLIT_ROWS)).unwrap_or(usize::MAX);
            ranges::admit(
                &prepared.session,
                rows,
                splits,
                PER_WORKER_VORTEX_BUDGET_BYTES,
                1,
                context,
            )
        };
        let Some((ranges, target)) = (match self.source {
            ScanSource::File(index) => {
                let file = &prepared.sources[*index];
                vortex(file.file().row_count(), file.dtype())?
                    .map(|ranges| (ranges, Target::File(file)))
            }
            #[cfg(feature = "vortex-write")]
            ScanSource::OwnedArray { index, .. } => {
                let owned = &prepared.owned_array_sources[*index].1;
                vortex(owned.row_count(), owned.dtype())?
                    .map(|ranges| (ranges, Target::Owned(owned)))
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            ScanSource::Batch { index, projection } => {
                let Some(input) = metrics.input else {
                    return Ok(None);
                };
                parquet::admit_operator(
                    input,
                    *index,
                    projection,
                    self.plan.pushdown_predicate.as_ref(),
                    self.residual.is_some(),
                    &self.probes,
                    context,
                )?
                .map(|(ranges, input)| (ranges, Target::Batch(input)))
            }
            _ => None,
        }) else {
            return Ok(None);
        };
        Ok(self.worker_transforms().map(|transforms| Admitted {
            target,
            ranges,
            transforms,
        }))
    }
}

/// Copy bound expressions and projection fields once and share them with all ranges.
struct WorkerScan {
    transforms: Vec<WorkerTransform>,
    columns: Vec<String>,
    fields: Vec<(String, DType)>,
    residual: Option<MaterializedPredicateEvaluator>,
    probes: Vec<ProbeRuntimeFilter>,
    scan_rows: usize,
    batch_rows: usize,
}

enum Reader {
    File(vortex::file::VortexFile, Box<LocalVortexScanPlan>),
    #[cfg(feature = "vortex-write")]
    Owned(
        crate::owned_array_source::OwnedArraySource,
        LocalVortexScanPlan,
    ),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Batch(parquet::OperatorInput),
}

#[derive(Default)]
#[cfg_attr(
    not(all(feature = "vortex-write", feature = "universal-format-io")),
    derive(Clone, Copy)
)]
struct Read {
    counts: scan::ScanBatchCounts,
    delivered: u64,
    #[cfg(feature = "vortex-write")]
    pruned: u64,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    input: Option<Box<parquet::Receipt>>,
}

#[derive(Default)]
struct Totals {
    counts: scan::ScanBatchCounts,
    delivered: u64,
    #[cfg(feature = "vortex-write")]
    pruned: u64,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    input: parquet::Completion,
}

impl Totals {
    fn merge(&mut self, read: Read) -> Result<()> {
        self.counts.merge(read.counts)?;
        self.delivered = self
            .delivered
            .checked_add(read.delivered)
            .ok_or_else(|| failed("delivered row count overflow"))?;
        #[cfg(feature = "vortex-write")]
        {
            self.pruned = self
                .pruned
                .checked_add(read.pruned)
                .ok_or_else(|| failed("excluded zone count overflow"))?;
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if let Some(input) = read.input {
            self.input.merge(*input)?;
        }
        Ok(())
    }
}

fn row_range(splits: Range<usize>, rows: u64) -> Range<u64> {
    let row = |split: usize| (split as u64).saturating_mul(SPLIT_ROWS).min(rows);
    row(splits.start)..row(splits.end)
}

impl WorkerScan {
    fn read(
        &self,
        reader: &Reader,
        units: Range<usize>,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<Read> {
        let mut read = Read::default();
        let delivery = scan::Delivery {
            fields: &self.fields,
            columns: &self.columns,
            residual: self.residual.as_ref(),
            probes: &self.probes,
            batch_rows: self.batch_rows,
        };
        let mut apply = |array| apply_worker_transforms(&self.transforms, array, context, consume);
        let mut accept = |array| delivery.accept(&array, context, &mut read.counts, &mut apply);
        match reader {
            Reader::File(file, plan) => {
                read.delivered = scan::read_file_range(
                    file,
                    plan,
                    &self.fields,
                    row_range(units, file.row_count()),
                    context,
                    self.scan_rows,
                    &mut accept,
                )?;
            }
            #[cfg(feature = "vortex-write")]
            Reader::Owned(owned, plan) => {
                (read.delivered, read.pruned) = scan::read_owned_range(
                    owned,
                    plan,
                    row_range(units, owned.row_count()),
                    context,
                    self.scan_rows,
                    &mut accept,
                )?;
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Reader::Batch(input) => {
                read.input = Some(Box::new(input.read(
                    units,
                    self.scan_rows,
                    delivery,
                    context,
                    &mut read.counts,
                    &mut apply,
                )?));
            }
        }
        Ok(read)
    }
}

/// One state per source range. Only the operator determines whether it can
/// merge partials or must see selected batches in original order.
trait Operator: Send + Sync + 'static {
    const ORDERED_CONSUMER: bool = false;
    type State: Send + 'static;
    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State>;
    fn consume(
        &self,
        state: &mut Self::State,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()>;
}

struct Ordered;

impl Operator for Ordered {
    const ORDERED_CONSUMER: bool = true;
    type State = ();
    fn begin(&self, _: &NativeExecutionContext<'_>) -> Result<()> {
        Ok(())
    }
    fn consume(
        &self,
        (): &mut (),
        array: ArrayRef,
        _: &NativeExecutionContext<'_>,
        _: usize,
        emit: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        emit(array)
    }
}

struct PartialAggregate {
    spec: Arc<AggregateSpec>,
    count_partial: bool,
}

impl Operator for PartialAggregate {
    type State = Aggregate<'static>;
    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State> {
        Aggregate::new_shared(Arc::clone(&self.spec), context.memory())
    }
    fn consume(
        &self,
        state: &mut Self::State,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        _: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        state.consume_batch(&array, context, batch_rows, self.count_partial)
    }
}

impl Operator for Arc<SealedJoin> {
    type State = Option<ReservedVec<bool>>;
    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State> {
        self.new_worker_matched(context.memory())
    }
    fn consume(
        &self,
        state: &mut Self::State,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.consume_sealed(
            array,
            state.as_mut().map(|bits| bits.values.as_mut_slice()),
            context,
            batch_rows,
            emit,
        )?;
        Ok(())
    }
}

impl Admitted<'_> {
    #[allow(clippy::too_many_arguments)]
    fn execute<O: Operator>(
        self,
        chain: &SourceChain<'_, '_>,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        operator: O,
        consume: Option<&mut dyn FnMut(ArrayRef) -> Result<()>>,
        mut merge: impl FnMut(O::State, &mut Totals) -> Result<()>,
    ) -> Result<()> {
        let Self {
            target,
            ranges,
            transforms,
        } = self;
        let workers = ranges.workers as u64;
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        let tasks = ranges.task_count() as u64;
        let run = |reader: Reader, ctx: &NativeExecutionContext<'_>| -> Result<Totals> {
            let work = WorkerScan {
                transforms,
                fields: chain.fields.to_vec(),
                columns: chain.columns.to_vec(),
                residual: chain.residual.cloned(),
                probes: chain.probes.to_vec(),
                scan_rows: scan::scan_batch_rows(metrics, batch_rows),
                batch_rows,
            };
            let mut totals = Totals::default();
            ranges.run(
                &prepared.session,
                ctx,
                move |range, ctx, emit| {
                    let mut state = operator.begin(ctx)?;
                    let read = work.read(&reader, range, ctx, &mut |array| {
                        operator.consume(&mut state, array, ctx, batch_rows, emit)
                    })?;
                    Ok((read, state))
                },
                consume,
                |(read, state)| {
                    totals.merge(read)?;
                    merge(state, &mut totals)
                },
            )?;
            totals.counts.merge_into(metrics)?;
            metrics
                .source_workers
                .set(metrics.source_workers.get().max(workers));
            let operator_workers = if O::ORDERED_CONSUMER { 1 } else { workers };
            metrics
                .operator_workers
                .set(metrics.operator_workers.get().max(operator_workers));
            Ok(totals)
        };
        match target {
            Target::File(source) => {
                let updated = scan::file_plan(source, chain.plan, &chain.probes)?;
                let plan = updated.as_ref().unwrap_or(chain.plan);
                scan::with_file(source, plan, context, metrics, |file, ctx| {
                    Ok(run(Reader::File(file.clone(), Box::new(plan.clone())), ctx)?.delivered)
                })?;
            }
            #[cfg(feature = "vortex-write")]
            Target::Owned(source) => {
                let updated = scan::owned_plan(source, chain.plan, &chain.probes)?;
                let plan = updated.as_ref().unwrap_or(chain.plan);
                scan::with_owned(source, plan, true, context, metrics, || {
                    let totals = run(Reader::Owned(source.clone(), plan.clone()), context)?;
                    Ok((totals.delivered, totals.pruned))
                })?;
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Target::Batch(reader) => {
                let provider = metrics
                    .input
                    .ok_or_else(|| failed("admitted input provider disappeared"))?;
                reader.execute(provider, workers, tasks, context, |source| {
                    Ok(run(Reader::Batch(source), context)?.input)
                })?;
            }
        }
        if chain.finite_float_predicate {
            add(&metrics.pipeline.finite_float_scans, 1)?;
        }
        chain.record_projections(metrics)
    }
}

#[allow(clippy::too_many_arguments)]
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

    let Some(chain) = SourceChain::build(input, &[]) else {
        return Ok(ParallelAggregateOutcome::NotAdmitted);
    };
    // A borrowed producer must release its batch on the consuming thread.
    // Ordered reductions over those batches use the ordinary streaming scan.
    if matches!(chain.source, ScanSource::Batch { .. }) && !spec.admits_parallel_range_merge() {
        return Ok(ParallelAggregateOutcome::NotAdmitted);
    }
    let Some(admitted) = chain.admit(prepared, context, metrics)? else {
        return Ok(ParallelAggregateOutcome::NotAdmitted);
    };
    if let Some(spec) = spec.try_clone_for_parallel_merge() {
        let mut merged: Option<Aggregate<'static>> = None;
        admitted.execute(
            &chain,
            prepared,
            context,
            metrics,
            batch_rows,
            PartialAggregate {
                spec,
                count_partial,
            },
            None,
            |partial, totals| {
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                let emitted = partial.partial_group_count();
                let count = if let Some(existing) = &mut merged {
                    existing.merge_from(partial, context, batch_rows)?
                } else {
                    merged = Some(partial);
                    0
                };
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                totals.input.record_groups(
                    emitted,
                    count,
                    merged.as_ref().map_or(0, Aggregate::partial_group_count),
                )?;
                #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
                let _ = (count, totals);
                Ok(())
            },
        )?;
        // A metadata-excluded scan never needs to construct a worker state.
        if let Some(merged) = merged {
            return Ok(ParallelAggregateOutcome::Completed(merged));
        }
    } else {
        admitted.execute(
            &chain,
            prepared,
            context,
            metrics,
            batch_rows,
            Ordered,
            Some(&mut |array| aggregate.consume_batch(&array, context, batch_rows, count_partial)),
            |(), _| Ok(()),
        )?;
    }
    Ok(ParallelAggregateOutcome::ConsumedIntoCaller)
}

#[allow(clippy::too_many_arguments)]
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
    if context.cpu_lanes() <= 1 {
        return Ok(Some(join));
    }
    let Some(chain) = SourceChain::build(left, left_filters) else {
        return Ok(Some(join));
    };
    let Some(admitted) = chain.admit(prepared, context, metrics)? else {
        return Ok(Some(join));
    };
    let mut sealed = match join.try_into_sealed_parallel(&left.fields, context)? {
        Ok(sealed) => Arc::new(sealed),
        Err(join) => return Ok(Some(join)),
    };
    let mut matches = Vec::new();
    admitted.execute(
        &chain,
        prepared,
        context,
        metrics,
        batch_rows,
        Arc::clone(&sealed),
        Some(consume),
        |matched, _| {
            if let Some(bits) = matched {
                matches.push(bits);
            }
            Ok(())
        },
    )?;
    let state = Arc::get_mut(&mut sealed)
        .ok_or_else(|| failed("parallel join workers still retain sealed state"))?;
    for matched in matches {
        state.merge_matched(&matched.values)?;
    }
    state.finish(context, batch_rows, consume)?;
    context.record_native_join_work(&state.join_work()?)?;
    Ok(None)
}
