//! A bounded physical range feeds the same ordered operators on every source.
//! The prepared declaration decides eligibility before any source starts or
//! join is sealed. The readers own only layout-specific operations and proof.

use super::super::{
    native_relational_aggregate::{Aggregate, OrderedGroups, Program as AggregateProgram},
    native_relational_join::{Join, WitnessBuild, WitnessPages, WitnessRange},
    native_relational_probe_filter::ProbeRuntimeFilter,
};
#[cfg(feature = "vortex-write")]
use super::LocalVortexScanPlan;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use super::batch_input::parallel as columnar;
use super::{
    ArrayRef, DType, MaterializedPredicateEvaluator, Metrics, NativeExecutionContext, Node,
    PreparedVortexRelational, PreparedVortexSource, Result, ScanSource, failed,
    group_completion::Reduction,
    ranges, scan,
    source_path::{self, ScanPath, WorkerSteps},
};
use std::{ops::Range, sync::Arc};

#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
#[path = "local_primitive_relational_scan_assist.rs"]
mod assist;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
use ranges::Schedule;
#[path = "local_primitive_relational_scan_build.rs"]
mod build;
pub(super) use build::try_build_records;
#[path = "local_primitive_relational_scan_prefix.rs"]
mod prefix;
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) use prefix::Partial as PrefixPartial;
pub(super) use prefix::try_prefix;

const SPLIT_ROWS: u64 = scan::SCAN_ROWS as u64;
pub(super) const PER_WORKER_VORTEX_BUDGET_BYTES: u64 = 512 * 1024;

enum Target<'a> {
    File(&'a PreparedVortexSource, RangeSink),
    #[cfg(feature = "vortex-write")]
    Owned(&'a crate::owned_array_source::OwnedArraySource),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Batch(columnar::OperatorInput),
}

pub(super) struct Admitted<'a> {
    target: Target<'a>,
    ranges: ranges::Admission,
    transforms: WorkerSteps,
}

/// Publication determines whether a source may be recorded on the workers.
/// A streaming sink can stop early. A blocking sink must consume every unit
/// before it publishes, even if no rows survive this consumer's predicates.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum RangeSink {
    Streaming,
    Blocking,
    ExactReduction(Option<u64>),
}

impl RangeSink {
    /// Widen a filtered read only for an exact reduction or a blocking
    /// ordered consumer. Streaming and order-sensitive reductions keep
    /// their original page boundaries, as do explicit smaller requests.
    pub(super) fn filtered_slots(self, requested: usize, workers: u64, ordered: bool) -> u64 {
        if requested != super::BATCH_ROWS {
            return 0;
        }
        match self {
            Self::ExactReduction(_) => workers,
            Self::Blocking if ordered => workers.saturating_mul(ranges::ORDERED_BATCHES_PER_READER),
            _ => 0,
        }
    }

    /// Each reader's fixed summary can overlap the receiver's state.
    /// Dynamic groups and DISTINCT retain their allocation owners.
    pub(super) fn budget(self, reader: ranges::Budget) -> ranges::Budget {
        match self {
            Self::ExactReduction(Some(bytes)) => reader.with_state(bytes, bytes),
            _ => reader,
        }
    }
}

impl ScanPath<'_, '_> {
    pub(super) fn admit_reduction<'a>(
        &self,
        prepared: &'a PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        spec: &AggregateProgram,
    ) -> Result<Option<Admitted<'a>>> {
        let sink = if spec.merges_exact_ranges() {
            RangeSink::ExactReduction(spec.fixed_summary_bytes())
        } else {
            RangeSink::Streaming
        };
        self.admit_ranges(prepared, context, metrics, sink)
    }

    fn admit_ranges<'a>(
        &self,
        prepared: &'a PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        sink: RangeSink,
    ) -> Result<Option<Admitted<'a>>> {
        self.admit_with_limits(
            prepared,
            context,
            metrics,
            sink,
            ranges::Budget::new(PER_WORKER_VORTEX_BUDGET_BYTES, u64::MAX),
        )
    }

    fn admit_with_limits<'a>(
        &self,
        prepared: &'a PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        sink: RangeSink,
        reader: ranges::Budget,
    ) -> Result<Option<Admitted<'a>>> {
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = metrics;
        if self.plan.source_order_limit.is_some()
            || self.plan.source_order_offset != 0
            || matches!(self.file_probe, scan::FileProbe::Exclude)
        {
            return Ok(None);
        }
        let vortex = |rows: u64| {
            let splits = usize::try_from(rows.div_ceil(SPLIT_ROWS)).unwrap_or(usize::MAX);
            sink.budget(reader)
                .admit(&prepared.session, rows, splits, 1, context)
        };
        let Some((ranges, target)) = (match self.source {
            ScanSource::File(index) => {
                let file = &prepared.sources[*index];
                vortex(file.file().row_count())?.map(|ranges| (ranges, Target::File(file, sink)))
            }
            #[cfg(feature = "vortex-write")]
            ScanSource::OwnedArray { index, .. } => {
                let owned = &prepared.owned_array_sources[*index].1;
                if scan::empty_probe(owned.dtype(), self.residual.is_some(), &self.probes) {
                    return Ok(None);
                }
                vortex(owned.row_count())?.map(|ranges| (ranges, Target::Owned(owned)))
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            ScanSource::Batch { index, projection } => columnar::admit_operator(
                metrics,
                *index,
                projection,
                self.plan.pushdown_predicate.as_ref(),
                self.residual.is_some(),
                &self.probes,
                sink,
                context,
            )?
            .map(|(ranges, input)| (ranges, Target::Batch(input))),
            _ => None,
        }) else {
            return Ok(None);
        };
        Ok(Some(Admitted {
            target,
            ranges,
            transforms: self.worker_transforms(),
        }))
    }
}

/// Copy bound expressions and projection fields once and share them with all ranges.
struct WorkerScan {
    transforms: WorkerSteps,
    columns: Vec<String>,
    fields: Vec<(String, DType)>,
    residual: Option<MaterializedPredicateEvaluator>,
    probes: Arc<[ProbeRuntimeFilter]>,
    scan_rows: usize,
    split_rows: u64,
    batch_rows: usize,
}

enum Reader {
    File(Box<scan::FileScan>, u64),
    #[cfg(feature = "vortex-write")]
    Owned(
        crate::owned_array_source::OwnedArraySource,
        Box<LocalVortexScanPlan>,
    ),
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    Batch(columnar::OperatorInput),
}

impl Reader {
    fn page_rows(&self, requested: usize) -> usize {
        match self {
            Self::File(scan, _) => scan.page_rows(requested),
            #[cfg(feature = "vortex-write")]
            Self::Owned(..) => requested,
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Self::Batch(_) => requested,
        }
    }

    /// Exact reductions can move boundaries after the grant is final.
    /// Neither a cursor nor a reader with zone-aligned exclusions can
    /// expose arbitrary subdivisions of its physical units.
    fn balance_ranges(
        &self,
        admission: &mut ranges::Admission,
        scan_rows: usize,
        exact: bool,
        context: &NativeExecutionContext<'_>,
    ) -> Result<u64> {
        if !exact {
            return Ok(SPLIT_ROWS);
        }
        context.check_cancelled()?;
        let rows = match self {
            Self::File(_, rows) => *rows,
            #[cfg(feature = "vortex-write")]
            Self::Owned(owned, _) => {
                if owned.has_zone_maps() {
                    return Ok(SPLIT_ROWS);
                }
                owned.row_count()
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Self::Batch(input) => {
                input.balance_ranges(admission, context)?;
                return Ok(SPLIT_ROWS);
            }
        };
        if rows != admission.rows {
            return Ok(SPLIT_ROWS);
        }
        Ok(admission.balance_pages(SPLIT_ROWS, scan_rows))
    }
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
    input: Option<Box<columnar::Receipt>>,
}

#[derive(Default)]
struct Totals {
    counts: scan::ScanBatchCounts,
    delivered: u64,
    #[cfg(feature = "vortex-write")]
    pruned: u64,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    input: columnar::Completion,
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

fn row_range(splits: Range<usize>, rows: u64, split_rows: u64) -> Range<u64> {
    let row = |split: usize| (split as u64).saturating_mul(split_rows).min(rows);
    row(splits.start)..row(splits.end)
}

/// An immutable replay can lend its buffers to a retained operator.
/// The source index belongs to this delivery, even for a sliced projection.
/// A copied tail from the same reader carries no such claim.
struct ScanBatch {
    array: ArrayRef,
    resident: Option<usize>,
}

struct WorkUnit {
    range: Range<usize>,
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    batch: Option<columnar::Payload>,
}

impl From<Range<usize>> for WorkUnit {
    fn from(range: Range<usize>) -> Self {
        Self {
            range,
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            batch: None,
        }
    }
}

impl WorkerScan {
    #[allow(clippy::too_many_arguments)]
    fn run<B: Send + 'static, O: Operator<B>>(
        self,
        reader: Reader,
        ranges: ranges::Admission,
        workers: u64,
        prepared: &PreparedVortexRelational,
        ctx: &NativeExecutionContext<'_>,
        batch_rows: usize,
        operator: O,
        consume: Option<&mut dyn FnMut(B) -> Result<()>>,
        merge: &mut impl FnMut(O::State, &mut Totals) -> Result<()>,
    ) -> Result<(Totals, u64, u64)> {
        let mut totals = Totals::default();
        let mut accept = |(read, state): (Read, O::State)| {
            totals.merge(read)?;
            merge(state, &mut totals)
        };
        let (source_workers, operator_workers) = match reader {
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Reader::Batch(input) if ranges.schedule == Schedule::Batches => {
                let reader = Arc::new(Reader::Batch(input));
                let Reader::Batch(cursor) = reader.as_ref() else {
                    return Err(failed("batch reduction lost its input cursor"));
                };
                let shared = Arc::clone(&reader);
                let report = ranges.reduce_stream(
                    &prepared.session,
                    ctx,
                    |send| cursor.read_range(0..1, ctx, send),
                    move |batch, ctx| {
                        let unit = WorkUnit {
                            range: 0..1,
                            batch: Some(columnar::Payload::One(batch)),
                        };
                        operator.run_range(&self, &shared, unit, ctx, batch_rows, &mut |_| {
                            Err(failed("batch reduction emitted output"))
                        })
                    },
                    &mut accept,
                )?;
                totals.input.merge(report)?;
                (1, workers.min(totals.input.partials))
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Reader::Batch(input) if matches!(ranges.schedule, Schedule::Assist { .. }) => {
                let helpers = self.run_assisted(
                    input,
                    ranges,
                    prepared,
                    ctx,
                    batch_rows,
                    operator,
                    &mut accept,
                )?;
                (workers, workers + helpers)
            }
            reader => {
                ranges.run(
                    &prepared.session,
                    ctx,
                    move |range, ctx, emit| {
                        operator.run_range(&self, &reader, range.into(), ctx, batch_rows, emit)
                    },
                    consume,
                    &mut accept,
                )?;
                (workers, if O::ORDERED_CONSUMER { 1 } else { workers })
            }
        };
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        {
            totals.input.operator_workers = operator_workers;
        }
        Ok((totals, source_workers, operator_workers))
    }

    fn read(
        &self,
        reader: &Reader,
        units: WorkUnit,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ScanBatch) -> Result<()>,
    ) -> Result<Read> {
        let mut read = Read::default();
        let delivery = scan::Delivery {
            fields: &self.fields,
            columns: &self.columns,
            residual: self.residual.as_ref(),
            probes: &self.probes,
            batch_rows: self.batch_rows,
        };
        let mut apply = |array, resident| {
            self.transforms.apply(array, context, &mut |array| {
                consume(ScanBatch { array, resident })
            })
        };
        let mut accept = |array| {
            delivery.accept(&array, context, &mut read.counts, &mut |array| {
                apply(array, None)
            })
        };
        match reader {
            Reader::File(scan, rows) => {
                read.delivered = scan::read_file_range(
                    scan,
                    &self.fields,
                    scan.extents(
                        units.range.clone(),
                        row_range(units.range, *rows, self.split_rows),
                    ),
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
                    row_range(units.range, owned.row_count(), self.split_rows),
                    context,
                    self.scan_rows,
                    &mut accept,
                )?;
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Reader::Batch(input) => {
                read.input = Some(Box::new(input.read(
                    (units.range, units.batch),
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
trait Operator<Output = ArrayRef>: Send + Sync + 'static {
    const ORDERED_CONSUMER: bool = false;
    type State: Send + 'static;
    fn merges_exact_ranges(&self) -> bool {
        false
    }

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State>;

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn combine(
        &self,
        _left: &mut Self::State,
        _right: Self::State,
        _context: &NativeExecutionContext<'_>,
        _batch_rows: usize,
    ) -> Result<()> {
        Err(failed("operator does not admit shared reduction"))
    }

    fn run_range(
        &self,
        work: &WorkerScan,
        reader: &Reader,
        range: WorkUnit,
        ctx: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut dyn FnMut(Output) -> Result<()>,
    ) -> Result<(Read, Self::State)> {
        let mut state = self.begin(ctx)?;
        let read = work.read(reader, range, ctx, &mut |array| {
            self.consume(&mut state, array, ctx, batch_rows, emit)
        })?;
        Ok((read, self.seal(state, ctx, batch_rows)?))
    }
    fn seal(
        &self,
        state: Self::State,
        _: &NativeExecutionContext<'_>,
        _: usize,
    ) -> Result<Self::State> {
        Ok(state)
    }
    fn consume(
        &self,
        state: &mut Self::State,
        batch: ScanBatch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut dyn FnMut(Output) -> Result<()>,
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
        ScanBatch { array, .. }: ScanBatch,
        _: &NativeExecutionContext<'_>,
        _: usize,
        emit: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        emit(array)
    }
}

struct PartialAggregate<F> {
    spec: AggregateProgram,
    reduce: F,
}

impl<F> Operator for PartialAggregate<F>
where
    F: Fn(&mut Aggregate<'static>, ArrayRef, &NativeExecutionContext<'_>, usize) -> Result<()>
        + Send
        + Sync
        + 'static,
{
    type State = Aggregate<'static>;

    fn merges_exact_ranges(&self) -> bool {
        self.spec.merges_exact_ranges()
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn combine(
        &self,
        left: &mut Self::State,
        right: Self::State,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        left.merge_from(right, context, batch_rows).map(|_| ())
    }

    fn seal(
        &self,
        state: Self::State,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<Self::State> {
        self.spec.seal_range(state, context, batch_rows)
    }

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State> {
        self.spec.start(context.memory())
    }
    fn consume(
        &self,
        state: &mut Self::State,
        ScanBatch { array, .. }: ScanBatch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        _: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        (self.reduce)(state, array, context, batch_rows)
    }
}

impl Operator for WitnessBuild {
    type State = WitnessRange;

    fn seal(
        &self,
        state: Self::State,
        context: &NativeExecutionContext<'_>,
        _: usize,
    ) -> Result<Self::State> {
        state.complete(context)
    }

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Self::State> {
        self.begin(context.memory())
    }

    fn consume(
        &self,
        state: &mut Self::State,
        ScanBatch { array, .. }: ScanBatch,
        context: &NativeExecutionContext<'_>,
        _: usize,
        _: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.consume(state, array, context)
    }
}

impl Operator for Arc<Join<'static>> {
    type State = ();
    fn begin(&self, _: &NativeExecutionContext<'_>) -> Result<()> {
        Ok(())
    }
    fn consume(
        &self,
        (): &mut (),
        ScanBatch { array, .. }: ScanBatch,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        emit: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.consume_shared(array, context, batch_rows, emit)?;
        Ok(())
    }
}

impl Admitted<'_> {
    // The first recording owns its batches through publication.
    fn share_tail(
        &mut self,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
    ) {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if matches!(&self.target, Target::Batch(input) if !input.permits_claims()) {
            return;
        }
        self.ranges.share_tail(
            prepared.policy.resource_envelope.capillary_unit_target_rows,
            context,
        );
    }

    pub(super) fn source_rows(&self) -> u64 {
        self.ranges.rows
    }

    fn reduction_plan(
        self,
        context: &NativeExecutionContext<'_>,
        spec: &AggregateProgram,
        target_rows: usize,
    ) -> Self {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        {
            let mut plan = self;
            if spec.merges_exact_ranges()
                && let Target::Batch(input) = &plan.target
                && input.lends_batches()
            {
                plan.ranges
                    .assist_readers(target_rows, spec.fixed_summary_bytes(), context);
            }
            plan
        }
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        {
            let _ = (context, spec, target_rows);
            self
        }
    }

    /// One merge protocol for a scan with or without a sealed join.
    /// Only the batch consumer differs. Both return range-owned state.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn reduce(
        self,
        chain: &ScanPath<'_, '_>,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        spec: &AggregateProgram,
        terminal: bool,
        reduce: impl Fn(
            &mut Aggregate<'static>,
            ArrayRef,
            &NativeExecutionContext<'_>,
            usize,
        ) -> Result<()>
        + Send
        + Sync
        + 'static,
    ) -> Result<Reduction> {
        let mut merged: Option<Aggregate<'static>> = None;
        let mut plan = self.reduction_plan(
            context,
            spec,
            prepared.policy.resource_envelope.capillary_unit_target_rows,
        );
        if spec.fixed_summary_bytes().is_some() {
            plan.share_tail(prepared, context);
        }
        // A cursor's physical row count does not predict its last batch.
        // Only fixed ranges can use the terminal merge shortcut.
        let mut remaining = Some(plan.ranges.summary_count());
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if plan.ranges.schedule == Schedule::Batches {
            remaining = None;
        }
        // A join may owe unmatched rows after probing. A cursor may
        // produce more summaries than a bounded directory can hold.
        let mut ordered = if terminal && plan.source_rows() >= ranges::MIN_PARALLEL_ROWS {
            OrderedGroups::admit(spec, remaining.unwrap_or(0), context)?
        } else {
            None
        };
        plan.execute(
            chain,
            prepared,
            context,
            metrics,
            batch_rows,
            PartialAggregate {
                spec: spec.clone(),
                reduce,
            },
            None,
            |partial, totals| {
                #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                let emitted = partial.partial_group_count();
                if let Some(n) = &mut remaining {
                    *n -= 1;
                }
                let partial = if let Some(mut runs) = ordered.take() {
                    let prior = runs.len();
                    if let Some(unordered) = runs.offer(spec, partial)? {
                        merged = runs.merge(context, batch_rows)?;
                        unordered
                    } else {
                        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                        totals.input.record_groups(
                            emitted,
                            if prior == 0 { 0 } else { emitted },
                            runs.len() as u64,
                        )?;
                        #[cfg(not(all(
                            feature = "vortex-write",
                            feature = "universal-format-io"
                        )))]
                        let _ = prior;
                        ordered = Some(runs);
                        return Ok(());
                    }
                } else {
                    partial
                };
                if remaining == Some(0)
                    && terminal
                    && let Some(existing) = &merged
                    && let Some((winners, groups)) =
                        spec.merge_completed_counts(existing, &partial, context, batch_rows)?
                {
                    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
                    totals.input.record_groups(emitted, emitted, groups)?;
                    #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
                    let _ = groups;
                    merged = Some(winners);
                    return Ok(());
                }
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
        if let Some(runs) = ordered {
            return runs.seal(context).map(Reduction::Ordered);
        }
        // Empty, excluded inputs still owe scalar COUNT and other empty results.
        merged
            .map_or_else(|| spec.start(context.memory()), Ok)
            .map(Reduction::Single)
    }

    #[allow(clippy::too_many_arguments)]
    fn execute<B: Send + 'static, O: Operator<B>>(
        self,
        chain: &ScanPath<'_, '_>,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        operator: O,
        consume: Option<&mut dyn FnMut(B) -> Result<()>>,
        mut merge: impl FnMut(O::State, &mut Totals) -> Result<()>,
    ) -> Result<()> {
        let summaries = self.ranges.summary_count();
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        let batches = self.ranges.schedule == Schedule::Batches;
        let workers = self.ranges.workers.min(summaries) as u64;
        let Self {
            target,
            ranges,
            transforms,
        } = self;
        let delivery_rows = chain.delivery_rows(batch_rows);
        let requested = scan::scan_batch_rows(metrics, delivery_rows);
        let exact = operator.merges_exact_ranges();
        let run = |mut ranges: ranges::Admission,
                   reader: Reader,
                   probes: Arc<[ProbeRuntimeFilter]>,
                   ctx: &NativeExecutionContext<'_>|
         -> Result<Totals> {
            let scan_rows = reader.page_rows(requested);
            let split_rows = reader.balance_ranges(&mut ranges, scan_rows, exact, ctx)?;
            let work = WorkerScan {
                transforms,
                fields: chain.fields.to_vec(),
                columns: chain.columns.to_vec(),
                residual: chain.residual.cloned(),
                probes,
                scan_rows,
                split_rows,
                batch_rows: delivery_rows,
            };
            let (totals, source_workers, operator_workers) = work.run(
                reader, ranges, workers, prepared, ctx, batch_rows, operator, consume, &mut merge,
            )?;
            totals.counts.merge_into(metrics)?;
            metrics
                .source_workers
                .set(metrics.source_workers.get().max(source_workers));
            metrics
                .operator_workers
                .set(metrics.operator_workers.get().max(operator_workers));
            Ok(totals)
        };
        match target {
            Target::File(source, sink) => {
                let slots = sink.filtered_slots(requested, workers, O::ORDERED_CONSUMER);
                scan::with_file(
                    source,
                    chain,
                    context,
                    metrics,
                    slots,
                    |mut scan, range, ctx| {
                        let mut ranges = ranges;
                        if exact && matches!(sink, RangeSink::ExactReduction(_)) {
                            scan.align_groups(source, chain, requested, &mut ranges, ctx)?;
                        }
                        let probes = chain.file_probe.remaining(&chain.probes);
                        Ok(run(
                            ranges,
                            Reader::File(Box::new(scan), range.end),
                            Arc::from(probes),
                            ctx,
                        )?
                        .delivered)
                    },
                )?;
            }
            #[cfg(feature = "vortex-write")]
            Target::Owned(source) => {
                let (updated, pending) = scan::owned_plan(source, chain.plan, &chain.probes);
                let plan = updated.as_ref().unwrap_or(chain.plan);
                scan::with_owned(source, plan, true, context, metrics, || {
                    let totals = run(
                        ranges,
                        Reader::Owned(source.clone(), Box::new(plan.clone())),
                        Arc::from(pending),
                        context,
                    )?;
                    Ok((totals.delivered, totals.pruned))
                })?;
            }
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            Target::Batch(reader) => {
                let provider = metrics
                    .input
                    .ok_or_else(|| failed("admitted input provider disappeared"))?;
                let (physical, tasks) = if batches {
                    (0, 0)
                } else {
                    (workers, summaries as u64)
                };
                reader.execute(provider, physical, tasks, context, |source| {
                    let probes = source.consumer_probes(&chain.probes);
                    Ok(run(ranges, Reader::Batch(source), probes, context)?.input)
                })?;
            }
        }
        chain.finish(metrics)
    }
}

/// Overlap native file reads with one ordered consumer. Borrowed batches
/// must be released on the producing thread. Keep those and any scan whose
/// range split could cut an output batch with the original streaming scan.
pub(super) fn try_ordered_scan(
    prepared: &PreparedVortexRelational,
    input: &Node,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<bool> {
    use crate::native_work_sizing::fields_cost;
    use crate::owned_buffers::optional_headroom;

    let rows = scan::scan_batch_rows(metrics, batch_rows);
    if context.cpu_lanes() <= 1 || rows == 0 || !scan::SCAN_ROWS.is_multiple_of(rows) {
        return Ok(false);
    }
    let Some(chain) = ScanPath::build(prepared, input, &[]) else {
        return Ok(false);
    };
    if !matches!(chain.source, ScanSource::File(_)) {
        return Ok(false);
    }
    // Use the scan's schema cost, including metadata and validity. This
    // estimates scheduling headroom only. The same allocator still admits
    // actual variable values and decode workspace on every range.
    let cost = fields_cost(chain.fields, 2, context)?;
    let estimate = cost
        .fixed_bytes
        .saturating_add(cost.bytes_per_unit.saturating_mul(rows as u64))
        .max(PER_WORKER_VORTEX_BUDGET_BYTES);
    let Some(admitted) = chain.admit_with_limits(
        prepared,
        context,
        metrics,
        RangeSink::Blocking,
        ranges::Budget::ordered(estimate, optional_headroom(context.memory())),
    )?
    else {
        return Ok(false);
    };
    admitted.ordered(&chain, prepared, context, metrics, batch_rows, consume)?;
    Ok(true)
}

impl Admitted<'_> {
    fn ordered(
        self,
        chain: &ScanPath<'_, '_>,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        self.execute(
            chain,
            prepared,
            context,
            metrics,
            batch_rows,
            Ordered,
            Some(consume),
            |(), _| Ok(()),
        )
    }
}

/// An admitted terminal projection has the same consumer whether its
/// source can be split or only a single borrowed page can be delivered.
#[allow(clippy::too_many_arguments)]
pub(super) fn run_scan_aggregate(
    prepared: &PreparedVortexRelational,
    input: &Node,
    spec: &AggregateProgram,
    count_partial: bool,
    domain: Option<&super::group_domain::Filter>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
) -> Result<Option<Reduction>> {
    let (source, projection) = if !count_partial && domain.is_none() {
        super::transform::AggregateProjection::bind(input, spec)
    } else {
        (input, None)
    };
    let reduced = run_parallel_aggregate(
        prepared,
        source,
        projection.as_ref(),
        spec,
        count_partial,
        domain,
        context,
        metrics,
        batch_rows,
    )?;
    let Some(projection) = projection.filter(|_| reduced.is_none()) else {
        return Ok(reduced);
    };
    let mut state = spec.start(context.memory())?;
    prepared.run(source, context, metrics, batch_rows, None, &mut |array| {
        projection.consume(&mut state, &array, context, batch_rows)
    })?;
    Ok(Some(Reduction::Single(state)))
}

#[allow(clippy::too_many_arguments)]
fn run_parallel_aggregate(
    prepared: &PreparedVortexRelational,
    input: &Node,
    projection: Option<&Arc<super::transform::AggregateProjection>>,
    spec: &AggregateProgram,
    count_partial: bool,
    domain: Option<&super::group_domain::Filter>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
) -> Result<Option<Reduction>> {
    if context.cpu_lanes() <= 1 {
        return Ok(None);
    }

    let Some(chain) = ScanPath::build(prepared, input, &[]) else {
        if projection.is_some() || domain.is_some() || !spec.merges_exact_ranges() {
            return Ok(None);
        }
        return super::join_stage::Execution {
            prepared,
            context,
            metrics,
            batch_rows,
            parameter: None,
        }
        .reduce_probe(input, spec, count_partial)
        .map(|state| state.map(Reduction::Single));
    };
    // A borrowed producer must release its batch on the consuming thread.
    // Ordered reductions over those batches use the ordinary streaming scan.
    if matches!(chain.source, ScanSource::Batch { .. }) && !spec.mergeable {
        return Ok(None);
    }
    let Some(admitted) = chain.admit_reduction(prepared, context, metrics, spec)? else {
        return Ok(None);
    };
    if spec.mergeable {
        // Only a plain scan has a population estimate in the domain being
        // grouped. Never lend an upstream population to a selective operator.
        let unfiltered = domain.is_none()
            && chain.plan.filter.is_none()
            && chain.plan.pushdown_predicate.is_none()
            && chain.plan.residual_predicate.is_none()
            && chain.plan.source_order_offset == 0
            && chain.residual.is_none()
            && chain.probes.is_empty()
            && !chain
                .steps
                .iter()
                .any(|step| matches!(step, source_path::Step::Filter(..)));
        let range_rows = if unfiltered {
            admitted.ranges.mean_rows
        } else {
            0
        };
        let domain = domain.cloned();
        let projection = projection.cloned();
        return admitted
            .reduce(
                &chain,
                prepared,
                context,
                metrics,
                batch_rows,
                spec,
                true,
                move |state, array, context, batch_rows| {
                    if let Some(projection) = &projection {
                        return projection.consume(state, &array, context, batch_rows);
                    }
                    let Some(array) = super::group_domain::select(domain.as_ref(), array, context)?
                    else {
                        return Ok(());
                    };
                    state.consume_range_batch(
                        &array,
                        context,
                        batch_rows,
                        count_partial,
                        range_rows,
                    )
                },
            )
            .map(Some);
    }
    let mut aggregate = spec.start(context.memory())?;
    admitted.ordered(
        &chain,
        prepared,
        context,
        metrics,
        batch_rows,
        &mut |array| {
            debug_assert!(domain.is_none());
            aggregate.consume_batch(&array, context, batch_rows, count_partial)
        },
    )?;
    Ok(Some(Reduction::Single(aggregate)))
}

/// A signed join summary is a blocking, exact reduction. Merge in
/// source order, then seal one shared index for all probe workers.
pub(super) fn try_build_witnesses(
    stage: &super::join_stage::Execution<'_, '_, '_>,
    chain: &ScanPath<'_, '_>,
    join: &mut Join<'_>,
) -> Result<bool> {
    let context = stage.context;
    let Some(build) = join.witness_build() else {
        return Ok(false);
    };
    let Some(mut admitted) =
        chain.admit_ranges(stage.prepared, context, stage.metrics, RangeSink::Blocking)?
    else {
        return Ok(false);
    };
    let directory_bytes = build.directory_bytes(admitted.source_rows());
    if !admitted.ranges.fit_retained(directory_bytes, 0, context) {
        return Ok(false);
    }
    admitted.share_tail(stage.prepared, context);
    let mut pages = WitnessPages::new(join, admitted.ranges.summary_count(), context)?;
    super::native_pipeline::record_operator(stage.metrics)?;
    admitted.execute(
        chain,
        stage.prepared,
        context,
        stage.metrics,
        stage.batch_rows,
        build,
        None,
        |partial, _| pages.merge(partial, context),
    )?;
    pages.seal(context)?;
    Ok(true)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn try_run_parallel_join<'a>(
    prepared: &PreparedVortexRelational,
    input: &source_path::Input<'_, '_>,
    join: Join<'a>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<Option<Join<'a>>> {
    if context.cpu_lanes() <= 1 {
        return Ok(Some(join));
    }
    let Some(chain) = input.scan.as_ref() else {
        return Ok(Some(join));
    };
    let Some(admitted) = chain.admit_ranges(prepared, context, metrics, RangeSink::Streaming)?
    else {
        return Ok(Some(join));
    };
    let join = Arc::new(join.into_shared(&input.node.fields, context)?);
    admitted.execute(
        chain,
        prepared,
        context,
        metrics,
        batch_rows,
        Arc::clone(&join),
        Some(consume),
        |(), _| Ok(()),
    )?;
    join.finish(context, batch_rows, consume)?;
    context.record_native_join_work(&join.join_work()?)?;
    Ok(None)
}
