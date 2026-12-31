//! Share range admission with ordinary reductions. Keys reduce locally.
//! Sparse payload batches flow back to the one consumer in group order.
//! The physical owner supplies coordinates, coverage and selection.

use super::super::super::ranges;
use super::super::{ResidentMemorySource, SourceState, parallel};
use super::{
    ColumnarReadReport, Execution, NativeExecutionContext, RankedConsumer, Ranking, Result, failed,
    verify_released,
};

type Payload = (ResidentMemorySource, u64, bool);

impl Execution<'_, '_> {
    pub(super) fn try_rank_ranges(
        &self,
        source: &mut Ranking<'_>,
        state: &SourceState,
        context: &NativeExecutionContext<'_>,
        consumer: &mut dyn RankedConsumer,
        payload: bool,
    ) -> Result<Option<ColumnarReadReport>> {
        // Exact, disjoint key and payload projections are a reader proof.
        // Retain the serial lifecycle for unpriced groups and richer values.
        if !source.reuse_keys || context.cpu_lanes() <= 1 || source.phase.row_group_count() < 2 {
            return Ok(None);
        }
        let session = &self.prepared.session;
        let batch = source.phase.max_selected_row_group_workspace_estimate();
        let budget = if payload {
            ranges::Budget::delivery(batch, u64::MAX, source.phase.row_group_count(), context)
        } else {
            ranges::Budget::ordered(batch, u64::MAX)
        };
        let Some(mut admission) = budget.admit(
            session,
            source.phase.total_selected_rows(),
            source.phase.row_group_count(),
            if payload { 2 } else { 1 },
            context,
        )?
        else {
            return Ok(None);
        };

        let mut merge = None;
        let mut output = None;
        let program = if payload {
            output = Some(consumer);
            None
        } else {
            let Some(program) = consumer.key_program(context)? else {
                return Ok(None);
            };
            if !admission.fit_ranked_keys(self.prepared, program.workspace, context) {
                return Ok(None);
            }
            merge = Some(consumer);
            Some(program)
        };
        let workers = admission.workers as u64;
        let tasks = admission.task_count() as u64;
        let ranges = source.ranges();
        let shared = session.clone();
        let _owner = self
            .original_owner
            .try_borrow_mut()
            .map_err(|_| failed("ranked input requires releasing the original source batch"))?;
        let mut reads = None;
        let mut accept = |(batch, first, selected): Payload| {
            context.check_cancelled()?;
            let released = batch.batch_release_witness()?;
            self.record_input(&batch, context)?;
            output
                .as_deref_mut()
                .ok_or_else(|| failed("key reduction emitted a payload"))?
                .payload(batch.batch_array(context)?, first, selected, context)?;
            drop(batch);
            verify_released(&released)
        };
        admission.run(
            session,
            context,
            move |range, ctx, emit| {
                let (mut reader, mut visits) = ranges.open(range, ctx)?;
                let mut stats = parallel::WorkerSourceStats::default();
                let mut partial = program.as_ref().map(|p| p.start(ctx)).transpose()?;
                while let Some((batch, first)) = reader.next_native_located(&shared, ctx)? {
                    ctx.check_cancelled()?;
                    visits.observe(&reader)?;
                    if !batch.belongs_to_session(&shared) {
                        return Err(failed("ranked input changed its native memory owner"));
                    }
                    if let (Some(program), Some(local)) = (&program, &mut partial) {
                        let released = batch.batch_release_witness()?;
                        stats.observe(&batch, ctx)?;
                        program.consume(local, batch.batch_array(ctx)?, first, ctx)?;
                        drop(batch);
                        verify_released(&released)?;
                    } else {
                        emit((batch, first, reader.selected_only()))?;
                    }
                }
                Ok((reader.report()?, visits, stats, partial))
            },
            if payload { Some(&mut accept) } else { None },
            |(report, visits, stats, partial)| {
                if let Some(partial) = partial {
                    stats.merge_into(&mut self.report.borrow_mut(), &state.next_batch)?;
                    merge
                        .as_deref_mut()
                        .ok_or_else(|| failed("payload emitted a key reduction"))?
                        .merge_keys(partial, context)?;
                }
                source.merge_visits(&visits)?;
                parallel::merge_read(&mut reads, report)
            },
        )?;
        let report = reads.ok_or_else(|| failed("ranked ranges have no read report"))?;
        source.phase.complete_region_selection(context)?;
        parallel::record_workers(self, workers, tasks, if payload { 1 } else { workers })?;
        Ok(Some(report))
    }
}
