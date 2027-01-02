// SPDX-License-Identifier: Apache-2.0
//! Independently readable units and input ownership for ordered local reads.
//! The operator, worker admission and scheduling are shared with native scans.

use super::super::{PreparedMemoryProjection, ranges, scan, scan_parallel::RangeSink};
use super::{
    Consumption, Execution, Metrics, ResidentMemorySource, SourceState, checked_add, failed,
    replay, verify_released,
};
use crate::local_primitives::native_relational_probe_filter::ProbeRuntimeFilter;
use crate::native_work_sizing::{Owner, ReaderCost, Rows};
use crate::resident_session::{NativeExecutionContext, ResidentVortexSession};
use crate::universal_format_io::demanded::{
    ColumnarReadReport, OwnedSourceBatch, PreparedColumnarSource,
};
use crate::vortex_ingest::ArrowCopyReasons;
use shardloom_core::{PredicateExpr, Result};
use std::{ops::Range, sync::Arc};
use vortex::array::{ArrayRef, dtype::DType};

#[derive(Default)]
pub(super) struct WorkerSourceStats {
    batches: u64,
    rows: u64,
    input_logical_bytes: u64,
    intake_payload_bytes_copied: u64,
    intake_columnar_buffer_bytes_copied: u64,
    intake_columnar_copy_reasons: ArrowCopyReasons,
    intake_columnar_buffer_bytes_transferred: u64,
    intake_columnar_buffer_regions_transferred: u64,
    intake_columnar_allocation_bytes_transferred: u64,
    max_batch_rows: usize,
    max_batch_logical_bytes: u64,
}

impl WorkerSourceStats {
    fn combine(&mut self, stats: &Self) -> Result<()> {
        let merged_stats = self;
        checked_add(&mut merged_stats.batches, stats.batches)?;
        checked_add(&mut merged_stats.rows, stats.rows)?;
        checked_add(
            &mut merged_stats.input_logical_bytes,
            stats.input_logical_bytes,
        )?;
        checked_add(
            &mut merged_stats.intake_payload_bytes_copied,
            stats.intake_payload_bytes_copied,
        )?;
        checked_add(
            &mut merged_stats.intake_columnar_buffer_bytes_copied,
            stats.intake_columnar_buffer_bytes_copied,
        )?;
        merged_stats
            .intake_columnar_copy_reasons
            .merge(&stats.intake_columnar_copy_reasons);
        checked_add(
            &mut merged_stats.intake_columnar_buffer_bytes_transferred,
            stats.intake_columnar_buffer_bytes_transferred,
        )?;
        checked_add(
            &mut merged_stats.intake_columnar_buffer_regions_transferred,
            stats.intake_columnar_buffer_regions_transferred,
        )?;
        checked_add(
            &mut merged_stats.intake_columnar_allocation_bytes_transferred,
            stats.intake_columnar_allocation_bytes_transferred,
        )?;
        merged_stats.max_batch_rows = merged_stats.max_batch_rows.max(stats.max_batch_rows);
        merged_stats.max_batch_logical_bytes = merged_stats
            .max_batch_logical_bytes
            .max(stats.max_batch_logical_bytes);
        Ok(())
    }

    pub(super) fn observe(
        &mut self,
        source: &crate::resident_memory_source::ResidentMemorySource,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let rows = source.row_count();
        let bytes = source.input_logical_bytes() as u64;
        checked_add(&mut self.batches, 1)?;
        checked_add(&mut self.rows, rows as u64)?;
        checked_add(&mut self.input_logical_bytes, bytes)?;
        checked_add(
            &mut self.intake_payload_bytes_copied,
            source.intake_payload_bytes_copied(),
        )?;
        checked_add(
            &mut self.intake_columnar_buffer_bytes_copied,
            source.intake_columnar_buffer_bytes_copied(),
        )?;
        self.intake_columnar_copy_reasons
            .merge(source.intake_columnar_copy_reasons());
        checked_add(
            &mut self.intake_columnar_buffer_bytes_transferred,
            source.intake_columnar_buffer_bytes_transferred(),
        )?;
        checked_add(
            &mut self.intake_columnar_buffer_regions_transferred,
            source.intake_columnar_buffer_regions_transferred(),
        )?;
        checked_add(
            &mut self.intake_columnar_allocation_bytes_transferred,
            source.intake_columnar_allocation_bytes_transferred(),
        )?;
        let transferred = source.intake_columnar_buffer_bytes_transferred();
        let copied = source.intake_columnar_buffer_bytes_copied();
        if transferred > 0 {
            context.record_capability_decision(
                shardloom_core::native_io_decisions::NativeIoCapability::RepresentationRetention,
                shardloom_core::native_io_decisions::NativeIoDecisionOutcome::Executed,
                shardloom_core::native_io_decisions::NativeIoDecisionReason::OwnedRepresentation,
                shardloom_core::native_io_decisions::NativeIoObservedWork {
                    transferred_buffer_bytes: Some(transferred),
                    ..shardloom_core::native_io_decisions::NativeIoObservedWork::default()
                },
            )?;
        }
        if copied > 0 {
            context.record_capability_decision(
                shardloom_core::native_io_decisions::NativeIoCapability::RepresentationRetention,
                shardloom_core::native_io_decisions::NativeIoDecisionOutcome::Declined,
                shardloom_core::native_io_decisions::NativeIoDecisionReason::RequiredRepresentationCopy,
                shardloom_core::native_io_decisions::NativeIoObservedWork {
                    copied_buffer_bytes: Some(copied),
                    ..shardloom_core::native_io_decisions::NativeIoObservedWork::default()
                },
            )?;
        }
        self.max_batch_rows = self.max_batch_rows.max(rows);
        self.max_batch_logical_bytes = self.max_batch_logical_bytes.max(bytes);
        Ok(())
    }

    pub(super) fn merge_into(
        &self,
        report: &mut super::ExecutedVortexBatchInput,
        next_batch: &std::cell::Cell<u64>,
    ) -> Result<()> {
        checked_add(&mut report.payload_batches, self.batches)?;
        checked_add(&mut report.rows, self.rows)?;
        checked_add(&mut report.input_logical_bytes, self.input_logical_bytes)?;
        checked_add(
            &mut report.intake_payload_bytes_copied,
            self.intake_payload_bytes_copied,
        )?;
        checked_add(
            &mut report.intake_columnar_buffer_bytes_copied,
            self.intake_columnar_buffer_bytes_copied,
        )?;
        report
            .intake_columnar_copy_reasons
            .merge(&self.intake_columnar_copy_reasons);
        checked_add(
            &mut report.intake_columnar_buffer_bytes_transferred,
            self.intake_columnar_buffer_bytes_transferred,
        )?;
        checked_add(
            &mut report.intake_columnar_buffer_regions_transferred,
            self.intake_columnar_buffer_regions_transferred,
        )?;
        checked_add(
            &mut report.intake_columnar_allocation_bytes_transferred,
            self.intake_columnar_allocation_bytes_transferred,
        )?;
        report.max_batch_rows = report.max_batch_rows.max(self.max_batch_rows);
        report.max_retained_input_batches = report.max_retained_input_batches.max(1);
        report.max_retained_input_logical_bytes = report
            .max_retained_input_logical_bytes
            .max(self.max_batch_logical_bytes);
        next_batch.set(
            next_batch
                .get()
                .checked_add(self.batches)
                .ok_or_else(|| failed("input batch ordinal overflow"))?,
        );
        Ok(())
    }
}

impl Execution<'_, '_> {
    pub(super) fn record_directory(&self, state: &SourceState, bytes: u64) -> Result<()> {
        if bytes != 0 {
            if state.directory_read.replace(true) {
                return Err(failed("source directory opened twice"));
            }
            checked_add(
                &mut self.report.borrow_mut().columnar_metadata_read_bytes,
                bytes,
            )?;
        }
        Ok(())
    }
}

/// Both ordered delivery and a blocking reduction can record the complete
/// unfiltered stream. A consumer that can stop early cannot publish replay.
#[derive(Clone, Copy)]
pub(super) enum Consumer<'a> {
    Operator {
        sink: RangeSink,
        recording: Option<&'a replay::Schema>,
        spilling: bool,
    },
    Ordered {
        recording: Option<&'a replay::Schema>,
        blocking: bool,
    },
}

impl Consumer<'_> {
    fn budget(self, cost: ReaderCost, limit: u64) -> ranges::Budget {
        let cost = cost.with_minimum_batch(64 * 1024);
        match self {
            Self::Ordered { .. } => ranges::Budget::delivery(cost, limit),
            Self::Operator {
                sink,
                recording: None,
                spilling: false,
            } if matches!(
                sink,
                RangeSink::ExactReduction(_) | RangeSink::DirectReduction
            ) =>
            {
                sink.budget(ranges::Budget::direct(cost, limit))
            }
            Self::Operator { sink, .. } => sink.budget(ranges::Budget::ordered(cost, limit)),
        }
    }
}

pub(super) fn admit_ranges(
    execution: &Execution<'_, '_>,
    state: &SourceState,
    prepared: &Arc<PreparedColumnarSource>,
    consumer: Consumer<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<(ranges::Admission, Arc<PreparedColumnarSource>)>> {
    if context.cpu_lanes() <= 1 || !state.can_bind_regions() {
        return Ok(None);
    }
    let ordered = matches!(consumer, Consumer::Ordered { .. });
    let (Consumer::Ordered { recording, .. } | Consumer::Operator { recording, .. }) = consumer;
    let usage = state.usage.get();
    let replay = if usage.admits_independent_read() {
        None
    } else if let Some(schema) = recording
        && (usage.records_complete_read() || (usage.prefills() && ordered))
        && prepared.supports_ordered_replay()
    {
        Some(schema)
    } else {
        return Ok(None);
    };
    let mut directory_bytes = 0;
    // One region can lend whole batches to exact consumers or feed
    // one ordered blocking receiver. A recorder retains its own input.
    if prepared.has_bound_regions()
        && prepared.row_group_count() == 1
        && prepared.max_rows().is_none()
    {
        let session = &execution.prepared.session;
        let rows = prepared.total_selected_rows();
        let plan = match consumer {
            Consumer::Ordered { blocking: true, .. } if replay.is_none() => {
                ranges::Budget::pipeline(
                    session,
                    rows,
                    scan::SCAN_ROWS,
                    prepared.bound_workspace(context)?,
                    context,
                )?
            }
            Consumer::Operator {
                sink: RangeSink::ExactReduction(summary),
                recording: None,
                spilling: false,
            } => ranges::Budget::lending(prepared.bound_workspace(context)?, summary)
                .admit_batches(session, rows, scan::SCAN_ROWS, context)?,
            _ => None,
        };
        return Ok(plan.map(|plan| (plan, Arc::clone(prepared))));
    }
    let read = prepared.independent_read(context, &mut directory_bytes, |units, bytes| {
        consumer
            .budget(bytes.into(), u64::MAX)
            .capacity(units, context)
            >= 2
    })?;
    execution.record_directory(state, directory_bytes)?;
    let Some(read) = read else {
        return Ok(None);
    };
    let rows = read.source.total_selected_rows();
    let reader_budget = replay.map_or(u64::MAX, |schema| {
        schema.parallel_reader_budget(rows, context)
    });
    let admission = consumer.budget(read.workspace, reader_budget).admit(
        &execution.prepared.session,
        rows,
        read.source.row_group_count(),
        if ordered { 2 } else { 1 },
        context,
    )?;
    if directory_bytes != 0 && admission.is_none() {
        checked_add(
            &mut execution
                .report
                .borrow_mut()
                .parallel_range_declined_sources,
            1,
        )?;
    }
    Ok(admission.map(|admission| (admission, read.source)))
}

/// Physical ownership of an independently readable span. Both a streaming
/// consumer and a worker-local operator get the same selection and status.
struct SourceRanges {
    source: Arc<PreparedColumnarSource>,
    selection_limit: (u64, u64),
    session: ResidentVortexSession,
    mandatory: Option<(PredicateExpr, bool)>,
    runtime: Option<PredicateExpr>,
    probes: Arc<[ProbeRuntimeFilter]>,
    residual_present: bool,
}

impl SourceRanges {
    fn read(
        &self,
        range: Range<usize>,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(OwnedSourceBatch) -> Result<()>,
    ) -> Result<ColumnarReadReport> {
        let mut reader = self.source.open_row_group_range_with_filters(
            range,
            self.mandatory.clone(),
            self.runtime.clone(),
            false,
            Arc::clone(&self.probes),
            self.residual_present,
            false,
            context,
        )?;
        reader.limit_selection(self.selection_limit);
        while let Some(batch) = reader.next_native_batch(&self.session, context)? {
            consume(batch)?;
        }
        reader.report()
    }
}

pub(super) fn merge_read(
    merged: &mut Option<ColumnarReadReport>,
    report: ColumnarReadReport,
) -> Result<()> {
    if let Some(existing) = merged {
        existing.merge_range(&report)?;
    } else {
        *merged = Some(report);
    }
    Ok(())
}

pub(super) fn record_workers(
    execution: &Execution<'_, '_>,
    workers: u64,
    tasks: u64,
    operator_workers: u64,
) -> Result<()> {
    let mut summary = execution.report.borrow_mut();
    summary.parallel_range_workers = summary.parallel_range_workers.max(workers);
    summary.source_workers = summary.source_workers.max(workers);
    summary.operator_workers = summary.operator_workers.max(operator_workers);
    checked_add(&mut summary.parallel_range_tasks, tasks)
}

#[allow(clippy::too_many_arguments)]
fn record_ranges(
    execution: &Execution<'_, '_>,
    prepared: &PreparedColumnarSource,
    workers: u64,
    tasks: u64,
    operator_workers: u64,
    reads: Option<ColumnarReadReport>,
    context: &NativeExecutionContext<'_>,
) -> Result<()> {
    let report = reads.ok_or_else(|| failed("parallel range scan yielded no report"))?;
    prepared.complete_region_selection(context)?;
    record_workers(execution, workers, tasks, operator_workers)?;
    execution.record_columnar_input(report)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_streaming_ranges(
    execution: &Execution<'_, '_>,
    prepared: &Arc<PreparedColumnarSource>,
    admission: ranges::Admission,
    mandatory: Option<(PredicateExpr, bool)>,
    runtime: Option<PredicateExpr>,
    probes: &[ProbeRuntimeFilter],
    residual_present: bool,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ResidentMemorySource, super::SourceFilterSatisfaction) -> Result<()>,
) -> Result<()> {
    let workers = admission.workers as u64;
    let tasks = admission.task_count() as u64;
    let ranges = SourceRanges {
        source: Arc::clone(prepared),
        selection_limit: admission.selection_limit(context),
        session: execution.prepared.session.clone(),
        mandatory,
        runtime,
        probes: Arc::from(probes),
        residual_present,
    };
    let mut reads = None;
    let mut min_first_row = 0;
    admission.run(
        &execution.prepared.session,
        context,
        move |range, ctx, emit| ranges.read(range, ctx, emit),
        Some(&mut |batch| {
            let OwnedSourceBatch {
                source,
                selection,
                filter_status,
            } = batch;
            selection.advance(source.row_count(), &mut min_first_row)?;
            drop(selection);
            context.check_cancelled()?;
            consume(source, filter_status)
        }),
        |report| merge_read(&mut reads, report),
    )?;
    if tasks == 1 {
        // Overlap does not make the sole cursor or its receiver parallel
        // ranges. Each still executes on one lane.
        let report = reads.ok_or_else(|| failed("ordered reader yielded no report"))?;
        prepared.complete_region_selection(context)?;
        return execution.record_columnar_input(report);
    }
    record_ranges(execution, prepared, workers, tasks, 1, reads, context)
}

pub(in crate::local_primitives::prepared_relational) struct OperatorInput {
    index: usize,
    declaration: Arc<PreparedColumnarSource>,
    projection: Arc<PreparedMemoryProjection>,
    source: Units,
}

// Only physical reads acquire a source cursor. A completed replay has
// already validated its values and holds the original allocation credits.
// Its units are complete native batches, including any compacted tail.
enum Units {
    Physical {
        groups: Box<SourceRanges>,
        dtype: DType,
        recording: Option<Arc<replay::Schema>>,
    },
    Resident {
        batches: Arc<super::ReservedVec<ArrayRef>>,
        rows: u64,
    },
}

fn admit_resident(
    execution: &Execution<'_, '_>,
    state: &SourceState,
    sink: RangeSink,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<(ranges::Admission, Units)>> {
    let usage = state.usage.get();
    if !(usage.records_complete_read() || usage.prefills()) {
        return Ok(None);
    }
    let replay = state
        .replay
        .try_borrow()
        .map_err(|_| failed("streaming replay is already active"))?;
    let Some(replay::Completed::Resident(batches)) = replay.as_ref() else {
        return Ok(None);
    };
    let units = batches.values.len();
    if units < 2 {
        return Ok(None);
    }
    let mut rows = 0;
    for (index, batch) in batches.values.iter().enumerate() {
        if index.is_multiple_of(1024) {
            context.check_cancelled()?;
        }
        checked_add(&mut rows, batch.len() as u64)?;
    }
    // Keep room for downstream state, in addition to the bounded working
    // set of each scan. Actual buffers remain subject to their own grants.
    let workspace = super::super::scan_parallel::PER_WORKER_VORTEX_BUDGET_BYTES;
    let budget = sink.budget(ranges::Budget::new(
        workspace,
        crate::owned_buffers::optional_headroom(context.memory()),
    ));
    let admission = budget.admit(&execution.prepared.session, rows, units, 1, context)?;
    Ok(admission.map(|ranges| {
        (
            ranges,
            Units::Resident {
                batches: Arc::clone(batches),
                rows,
            },
        )
    }))
}

#[allow(clippy::too_many_arguments)]
pub(in crate::local_primitives::prepared_relational) fn admit_operator(
    metrics: &Metrics<'_>,
    index: usize,
    projection: &Arc<PreparedMemoryProjection>,
    mandatory: Option<&PredicateExpr>,
    residual_present: bool,
    probes: &[ProbeRuntimeFilter],
    sink: RangeSink,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<(ranges::Admission, OperatorInput)>> {
    let Some(input) = metrics.input else {
        return Ok(None);
    };
    let mut result = None;
    input.with_execution(&mut |execution| {
        let Some(state) = execution.states.values.get(index) else {
            return Ok(());
        };
        let Some(declaration) = execution.prepared.batch_sources.get(index) else {
            return Ok(());
        };
        let Some(prepared) = &declaration.local else {
            return Ok(());
        };
        let dtype = declaration.schema.dtype();
        if scan::empty_probe(dtype, residual_present, probes) {
            return Ok(());
        }
        // Admission here follows actual scan demand, after exclusion
        // checks. A decline still consumes the same completed replay.
        if state.usage.get().prefills()
            && context.compute_lanes() > 1
            && metrics.spill.is_none()
            && prepared.supports_ordered_replay()
        {
            execution.prefill_if_needed(index, state, context, metrics)?;
        }
        let (admission, source) = if matches!(state.next_read()?, super::NextRead::Replay) {
            let Some(admitted) = admit_resident(execution, state, sink, context)? else {
                return Ok(());
            };
            admitted
        } else {
            let recording = (!matches!(sink, RangeSink::Streaming | RangeSink::DirectReduction)
                && metrics.spill.is_none()
                && state.usage.get().records_complete_read()
                && prepared.supports_ordered_replay())
            .then(|| replay::Schema::new(dtype, context))
            .transpose()?;
            let consumer = Consumer::Operator {
                sink,
                recording: recording.as_ref(),
                spilling: metrics.spill.is_some(),
            };
            let Some((admission, source)) =
                admit_ranges(execution, state, prepared, consumer, context)?
            else {
                return Ok(());
            };
            // Capture owns the complete source. Only this consumer sees its
            // predicates, and only after the raw batch has been recorded.
            // Independent reads still let the reader discharge those checks.
            let filters = recording.is_none();
            let reader_probes = if filters { probes } else { &[] };
            let groups = SourceRanges {
                source,
                selection_limit: admission.selection_limit(context),
                session: execution.prepared.session.clone(),
                mandatory: mandatory
                    .filter(|_| filters)
                    .map(|pred| (pred.clone(), !residual_present)),
                runtime: scan::admitted_runtime_predicate(reader_probes, dtype),
                probes: Arc::from(reader_probes),
                residual_present: filters && residual_present,
            };
            (
                admission,
                Units::Physical {
                    groups: Box::new(groups),
                    dtype: dtype.clone(),
                    recording: recording.map(Arc::new),
                },
            )
        };
        result = Some((
            admission,
            OperatorInput {
                index,
                declaration: Arc::clone(prepared),
                projection: Arc::clone(projection),
                source,
            },
        ));
        Ok(())
    })?;
    Ok(result)
}

/// A worker owns its segment until the reduction succeeds. The caller
/// accepts segments in original range order, even if their tasks finish
/// in reverse. Empty ranges contribute no coordinates.
struct Capture {
    batches: super::ReservedVec<ArrayRef>,
    copied: replay::CopyStats,
    positions: Option<Range<u64>>,
}

impl Capture {
    fn observe(positions: &mut Option<Range<u64>>, batch: &OwnedSourceBatch) -> Result<()> {
        if batch.filter_status.mandatory_predicate_satisfied
            || batch.filter_status.probe_filters_satisfied
        {
            return Err(failed("source replay cannot record a filtered batch"));
        }
        let span = positions.get_or_insert_with(|| batch.selection.first_row()..0);
        batch
            .selection
            .advance(batch.source.row_count(), &mut span.end)
    }

    fn append(&mut self, mut next: Self) -> Result<()> {
        if let Some(span) = next.positions {
            if let Some(prior) = &mut self.positions {
                if prior.end > span.start {
                    return Err(failed("source replay ranges overlap"));
                }
                prior.end = span.end;
            } else {
                self.positions = Some(span);
            }
        }
        self.batches.reserve(next.batches.values.len())?;
        self.batches.values.append(&mut next.batches.values);
        checked_add(&mut self.copied.batches, next.copied.batches)?;
        checked_add(&mut self.copied.rows, next.copied.rows)?;
        checked_add(&mut self.copied.buffer_bytes, next.copied.buffer_bytes)?;
        self.copied.max_batch_rows = self.copied.max_batch_rows.max(next.copied.max_batch_rows);
        Ok(())
    }
}

pub(in crate::local_primitives::prepared_relational) struct Receipt {
    stats: WorkerSourceStats,
    read: Option<ColumnarReadReport>,
    capture: Option<Box<Capture>>,
}

impl Receipt {
    pub(in crate::local_primitives::prepared_relational) fn append_reduction(
        &mut self,
        other: &Self,
    ) -> Result<()> {
        if other.read.is_some() || other.capture.is_some() {
            return Err(failed("assisted reduction changed its source ownership"));
        }
        self.stats.combine(&other.stats)
    }
}

pub(in crate::local_primitives::prepared_relational) enum Payload<T = OwnedSourceBatch> {
    One(T),
    Portion(super::ReservedVec<T>),
}

impl<T> Payload<T> {
    pub(in crate::local_primitives::prepared_relational) fn deliver(
        self,
        mut accept: impl FnMut(T) -> Result<()>,
    ) -> Result<()> {
        match self {
            Self::One(batch) => accept(batch),
            Self::Portion(portion) => portion.values.into_iter().try_for_each(accept),
        }
    }
}

#[derive(Default)]
pub(in crate::local_primitives::prepared_relational) struct Completion {
    capture: Option<Box<Capture>>,
    read: Option<ColumnarReadReport>,
    stats: WorkerSourceStats,
    groups: Option<(u64, u64, u64)>,
    pub(in crate::local_primitives::prepared_relational) partials: u64,
    pub(in crate::local_primitives::prepared_relational) operator_workers: u64,
}

impl Completion {
    fn finish_capture(
        &mut self,
        recording: bool,
        execution: &Execution<'_, '_>,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<replay::Completed>> {
        if recording != self.capture.is_some() {
            return Err(failed("parallel source replay lost its recording"));
        }
        let Some(capture) = self.capture.take() else {
            return Ok(None);
        };
        let mut rows = 0;
        for (i, array) in capture.batches.values.iter().enumerate() {
            if i.is_multiple_of(1024) {
                context.check_cancelled()?;
            }
            checked_add(&mut rows, array.len() as u64)?;
        }
        if rows != self.stats.rows {
            return Err(failed("parallel source replay lost its row count"));
        }
        execution.record_copied(&capture.copied, context)?;
        Ok(Some(replay::Completed::Resident(Arc::new(capture.batches))))
    }

    pub(in crate::local_primitives::prepared_relational) fn merge(
        &mut self,
        receipt: Receipt,
    ) -> Result<()> {
        if let Some(read) = receipt.read {
            merge_read(&mut self.read, read)?;
        }
        if let Some(next) = receipt.capture {
            if let Some(first) = self.capture.as_mut() {
                first.append(*next)?;
            } else {
                self.capture = Some(next);
            }
        }
        self.stats.combine(&receipt.stats)
    }

    pub(in crate::local_primitives::prepared_relational) fn record_groups(
        &mut self,
        emitted: u64,
        merged: u64,
        total: u64,
    ) -> Result<()> {
        checked_add(&mut self.partials, 1)?;
        let counts = self.groups.get_or_insert((0, 0, 0));
        checked_add(&mut counts.0, emitted)?;
        checked_add(&mut counts.1, merged)?;
        counts.2 = total;
        Ok(())
    }
}

impl OperatorInput {
    pub(in crate::local_primitives::prepared_relational) fn balance_ranges(
        &self,
        admission: &mut ranges::Admission,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        match &self.source {
            Units::Physical { groups, .. } => {
                admission.balance_groups(groups.source.selected_group_rows(), context)
            }
            Units::Resident { batches, .. } => {
                admission.balance_groups(batches.values.iter().map(|a| a.len() as u64), context)
            }
        }
    }

    /// First recordings retain the original batch. Replay can partition
    /// completed arrays, but it cannot lend an open decoder.
    pub(in crate::local_primitives::prepared_relational) fn permits_claims(&self) -> bool {
        !matches!(
            self.source,
            Units::Physical {
                recording: Some(_),
                ..
            }
        )
    }

    pub(in crate::local_primitives::prepared_relational) fn lends_batches(&self) -> bool {
        matches!(
            self.source,
            Units::Physical {
                recording: None,
                ..
            }
        )
    }

    pub(in crate::local_primitives::prepared_relational) fn consumer_probes(
        &self,
        probes: &[ProbeRuntimeFilter],
    ) -> Arc<[ProbeRuntimeFilter]> {
        match &self.source {
            Units::Physical {
                groups,
                recording: None,
                ..
            } => Arc::clone(&groups.probes),
            // A raw read and its subsequent consumers can have different probes.
            Units::Resident { .. }
            | Units::Physical {
                recording: Some(_), ..
            } => Arc::from(probes),
        }
    }

    pub(in crate::local_primitives::prepared_relational) fn read_range(
        &self,
        range: Range<usize>,
        context: &NativeExecutionContext<'_>,
        send: &mut dyn FnMut(OwnedSourceBatch) -> Result<()>,
    ) -> Result<Receipt> {
        let Units::Physical {
            groups,
            recording: None,
            ..
        } = &self.source
        else {
            return Err(failed("batch handoff requires one independent cursor"));
        };
        Ok(Receipt {
            stats: WorkerSourceStats::default(),
            read: Some(groups.read(range, context, send)?),
            capture: None,
        })
    }

    pub(in crate::local_primitives::prepared_relational) fn read(
        &self,
        (range, batch): (Range<usize>, Option<Payload>),
        scan_rows: usize,
        delivery: scan::Delivery<'_>,
        context: &NativeExecutionContext<'_>,
        counts: &mut scan::ScanBatchCounts,
        consume: &mut dyn FnMut(ArrayRef, Option<usize>) -> Result<()>,
    ) -> Result<Receipt> {
        let mut sizing = Rows::from_fields(Owner::Scan, delivery.fields, scan_rows, 2, context)?;
        let mut stats = WorkerSourceStats::default();
        let (groups, dtype, recording) = match &self.source {
            Units::Physical {
                groups,
                dtype,
                recording,
            } => (groups, dtype, recording),
            Units::Resident { batches, .. } => {
                let selected = batches
                    .values
                    .get(range)
                    .ok_or_else(|| failed("resident replay range exceeds completed input"))?;
                for array in selected {
                    context.check_cancelled()?;
                    checked_add(&mut stats.rows, array.len() as u64)?;
                    checked_add(&mut stats.batches, 1)?;
                    // A different consumer can have a different predicate.
                    // Raw replay never discharges it or any runtime probe.
                    delivery.accept_input(
                        &self.projection,
                        super::SourceFilterSatisfaction::default(),
                        array,
                        &mut sizing,
                        context,
                        counts,
                        &mut |array| consume(array, Some(self.index)),
                    )?;
                }
                return Ok(Receipt {
                    stats,
                    read: None,
                    capture: None,
                });
            }
        };
        let mut recorder = recording
            .as_ref()
            .map(|schema| schema.range_recorder(context))
            .transpose()?;
        let mut copied = replay::CopyStats::default();
        let mut positions: Option<Range<u64>> = None;
        let mut accept = |batch: OwnedSourceBatch| {
            context.check_cancelled()?;
            if recorder.is_some() {
                Capture::observe(&mut positions, &batch)?;
            }
            let source = batch.source;
            if !source.belongs_to_session(&groups.session) || source.dtype() != dtype {
                return Err(failed(
                    "parallel range input changed its declared schema or session",
                ));
            }
            let released = source.batch_release_witness()?;
            stats.observe(&source, context)?;
            let mut deliver = |array, resident| {
                delivery.accept_input(
                    &self.projection,
                    batch.filter_status,
                    array,
                    &mut sizing,
                    context,
                    counts,
                    &mut |array| consume(array, resident),
                )
            };
            if let Some(recorder) = &mut recorder {
                if recorder.accepts_local_batch(&source) {
                    let held = recorder.record_local_batch(source, context)?;
                    return deliver(held, Some(self.index));
                }
                recorder.build(source.batch_array(context)?, &mut copied, context)?;
            }
            deliver(source.batch_array(context)?, None)?;
            drop(source);
            verify_released(&released)
        };
        let read = if let Some(batch) = batch {
            batch.deliver(accept)?;
            None
        } else {
            Some(groups.read(range, context, &mut accept)?)
        };
        let capture = if let Some(recorder) = recorder {
            Some(Box::new(Capture {
                batches: recorder.finish_range(context)?,
                copied,
                positions,
            }))
        } else {
            None
        };
        Ok(Receipt {
            stats,
            read,
            capture,
        })
    }

    /// Admission already chose exact source units, the owning source and the
    /// worker grant. Claim the producer once, after the operator is ready.
    pub(in crate::local_primitives::prepared_relational) fn execute(
        self,
        input: &dyn super::Input,
        workers: u64,
        tasks: u64,
        context: &NativeExecutionContext<'_>,
        read: impl FnOnce(Self) -> Result<Completion>,
    ) -> Result<()> {
        let mut run = Some((self, read));
        input.with_execution(&mut |execution| {
            let (reader, read) = run
                .take()
                .ok_or_else(|| failed("range execution invoked twice"))?;
            let index = reader.index;
            let state = execution
                .states
                .values
                .get(index)
                .ok_or_else(|| failed("admitted parallel source state is absent"))?;
            let prepared = execution
                .prepared
                .batch_sources
                .get(index)
                .and_then(|source| source.local.as_ref())
                .filter(|source| Arc::ptr_eq(source, &reader.declaration))
                .ok_or_else(|| failed("admitted parallel source changed before execution"))?;
            let replay = match &reader.source {
                Units::Physical { .. } => {
                    state.begin("a streaming producer cannot be opened twice")?;
                    None
                }
                Units::Resident { batches, rows, .. } => {
                    let retained = state
                        .replay
                        .try_borrow()
                        .map_err(|_| failed("streaming replay is already active"))?;
                    let Some(replay::Completed::Resident(owner)) = retained.as_ref() else {
                        return Err(failed("completed streaming replay is absent"));
                    };
                    if !state.complete() || !Arc::ptr_eq(batches, owner) {
                        return Err(failed("admitted resident replay changed before execution"));
                    }
                    Some((retained, *rows, batches.values.len() as u64))
                }
            };
            let recording = matches!(
                &reader.source,
                Units::Physical {
                    recording: Some(_),
                    ..
                }
            );
            let mut completed = read(reader)?;
            {
                let mut report = execution.report.borrow_mut();
                if tasks == 0 {
                    report.source_workers = report.source_workers.max(1);
                }
                if replay.is_none() {
                    completed.stats.merge_into(&mut report, &state.next_batch)?;
                }
                if let Some((emitted, merged, total)) = completed.groups {
                    checked_add(&mut report.persistent_aggregate_states, completed.partials)?;
                    checked_add(
                        &mut report.aggregate_batches_consumed,
                        completed.stats.batches,
                    )?;
                    checked_add(&mut report.aggregate_partial_groups_emitted, emitted)?;
                    checked_add(&mut report.aggregate_partial_groups_merged, merged)?;
                    checked_add(&mut report.aggregate_final_groups, total)?;
                }
            }
            if let Some((retained, rows, batches)) = replay {
                if completed.read.is_some()
                    || (completed.stats.rows, completed.stats.batches) != (rows, batches)
                {
                    return Err(failed(
                        "resident replay did not consume the entire completed input",
                    ));
                }
                retained
                    .as_ref()
                    .ok_or_else(|| failed("completed streaming replay is absent"))?
                    .record_pass(rows, context)?;
                return execution.record_replay_pass(rows);
            }
            record_ranges(
                execution,
                prepared,
                workers,
                tasks,
                completed.operator_workers,
                completed.read.take(),
                context,
            )?;
            let captured = completed.finish_capture(recording, execution, context)?;
            execution.finish_producer(state, captured, Consumption::Query)
        })?;
        if run.is_some() {
            return Err(failed("admitted parallel source was not executed"));
        }
        Ok(())
    }
}
