//! Scalar counts and integer measures share one source claim. A decline
//! is possible only before ownership passes to the admitted producer.

use super::super::ranges;
use super::{
    Consumption, Execution, NativeExecutionContext, Result, checked_add, failed, parallel,
};
use crate::local_primitives::native_integer::{Completion, IntegerColumn, IntegerFacts};
use crate::universal_format_io::demanded::{ColumnarReadReport, IntegerInput, IntegerPartial};
use shardloom_core::native_io_decisions::{
    NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
};
use std::sync::Arc;

impl Execution<'_, '_> {
    pub(super) fn consume_integer(
        &self,
        index: usize,
        columns: &mut [IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Completion>> {
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("integer aggregate input source index is absent"))?;
        let declaration = self
            .prepared
            .batch_sources
            .get(index)
            .ok_or_else(|| failed("integer aggregate input declaration is absent"))?;
        context.check_cancelled()?;
        if state.started()
            || state.directory_read.get()
            || state.local_reader.borrow().is_some()
            || !state.usage.get().admits_independent_read()
        {
            if columns.is_empty() {
                decline(context, NativeIoDecisionReason::SharedSourceUsage)?;
            }
            return Ok(None);
        }
        let Some(source) = &declaration.local else {
            if columns.is_empty() {
                decline(context, NativeIoDecisionReason::SourceCapabilityUnavailable)?;
            }
            return Ok(None);
        };
        let _owner = self.original_owner.try_borrow_mut().map_err(|_| {
            failed("integer aggregate requires releasing the original source batch")
        })?;
        let (completion, report) =
            if let Some((rows, report)) = source.exact_metadata(columns, context)? {
                context.check_cancelled()?;
                state.begin("an integer source cannot be completed twice")?;
                (Completion::Metadata(rows), report)
            } else {
                let Some(plan) = source.bind_integers(columns, context)? else {
                    if columns.is_empty() {
                        decline(context, NativeIoDecisionReason::SourceCapabilityUnavailable)?;
                    }
                    return Ok(None);
                };
                let rows = plan.rows;
                let report = self.reduce_input(state, plan, columns, context)?;
                (Completion::Encoded(rows), report)
            };
        let rows = completion.rows();
        self.record_columnar_input(report)?;
        if columns.is_empty() {
            let mut report = self.report.borrow_mut();
            checked_add(&mut report.metadata_count_sources, 1)?;
            checked_add(&mut report.metadata_count_rows, rows)?;
        }
        self.finish_producer(state, None, Consumption::Query)?;
        if columns.is_empty() {
            context.record_capability_decision(
                NativeIoCapability::MetadataCount,
                NativeIoDecisionOutcome::Executed,
                NativeIoDecisionReason::ExactHeldMetadata,
                NativeIoObservedWork {
                    input_rows: Some(rows),
                    output_rows: Some(1),
                    ..NativeIoObservedWork::default()
                },
            )?;
        }
        Ok(Some(completion))
    }

    fn reduce_input(
        &self,
        state: &super::SourceState,
        plan: IntegerInput,
        columns: &mut [IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<ColumnarReadReport> {
        let plan = Arc::new(plan);
        let source = &plan.source;
        let session = &self.prepared.session;
        let rows = plan.rows;
        let units = source.row_group_count();
        let admission = ranges::Budget::new(plan.workspace, u64::MAX)
            .admit(session, rows, units, 1, context)?;
        context.check_cancelled()?;
        state.begin("an integer source cannot be completed twice")?;
        // An incomplete set of file facts cannot contribute to a range.
        for column in &mut *columns {
            column.facts = IntegerFacts::default();
        }
        let mut report = None;
        let mut merge =
            |part: IntegerPartial| parallel::merge_read(&mut report, plan.merge(columns, part)?);
        if let Some(mut admission) = admission {
            admission.balance_groups(source.selected_group_rows(), context)?;
            admission.share_tail(
                self.prepared
                    .policy
                    .resource_envelope
                    .capillary_unit_target_rows,
                context,
            );
            let workers = admission.workers as u64;
            let tasks = admission.task_count() as u64;
            let binding = Arc::clone(&plan);
            admission.run::<(), _, _>(
                session,
                context,
                move |range, ctx, _| binding.read(range, ctx),
                None,
                merge,
            )?;
            parallel::record_workers(self, workers, tasks, workers)?;
        } else {
            merge(plan.read(0..units, context)?)?;
        }
        context.check_cancelled()?;
        let report = report.ok_or_else(|| failed("integer source produced no report"))?;
        if report.rows_decoded != rows || report.row_groups_read != units {
            return Err(failed(
                "integer source population does not match its declaration",
            ));
        }
        source.complete_region_selection(context)?;
        Ok(report)
    }
}

fn decline(context: &NativeExecutionContext<'_>, reason: NativeIoDecisionReason) -> Result<()> {
    context.record_capability_decision(
        NativeIoCapability::MetadataCount,
        NativeIoDecisionOutcome::Declined,
        reason,
        NativeIoObservedWork::default(),
    )
}
