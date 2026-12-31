//! Scalar integer facts from independent, complete source ranges. The
//! existing producer owns admission, ordered reduction and completion.

use super::super::ranges;
use super::{Consumption, Execution, NativeExecutionContext, Result, failed, parallel};
use crate::universal_format_io::demanded::{IntegerColumn, IntegerFacts, integer_pages::Partial};
use std::sync::Arc;

impl Execution<'_, '_> {
    pub(in crate::local_primitives::prepared_relational) fn consume_integer_pages(
        &self,
        index: usize,
        columns: &mut [IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("integer input state is absent"))?;
        if state.started()
            || state.directory_read.get()
            || state.local_reader.borrow().is_some()
            || !state.usage.get().admits_independent_read()
        {
            return Ok(None);
        }
        let Some(source) = self
            .prepared
            .batch_sources
            .get(index)
            .and_then(|s| s.local.as_ref())
        else {
            return Ok(None);
        };
        let Some(plan) = source.integer_page_plan(columns, context)? else {
            return Ok(None);
        };
        let _owner = self
            .original_owner
            .try_borrow_mut()
            .map_err(|_| failed("integer reduction requires releasing the original batch"))?;
        let session = &self.prepared.session;
        let rows = source.total_selected_rows();
        let units = source.row_group_count();
        let admission = ranges::Budget::new(plan.workspace, u64::MAX)
            .admit(session, rows, units, 1, context)?;
        context.check_cancelled()?;
        state.begin("an integer source cannot be completed twice")?;
        for column in &mut *columns {
            column.facts = IntegerFacts::default();
        }
        let plan = Arc::new(plan);
        let mut report = None;
        let mut merge = |part: Partial| {
            if part.totals.values.len() != columns.len() {
                return Err(failed("incomplete integer source partial"));
            }
            for (&slot, total) in plan.slots.values.iter().zip(&part.totals.values) {
                let facts = total.reduction.facts();
                if facts.count > part.report.rows_decoded
                    || (columns[slot].needs_bounds && facts.count != 0 && facts.bounds.is_none())
                {
                    return Err(failed("integer population exceeds its source range"));
                }
                columns[slot]
                    .facts
                    .merge(facts)
                    .ok_or_else(|| failed("integer population overflow"))?;
            }
            parallel::merge_read(&mut report, part.report)
        };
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
            let held = Arc::clone(source);
            let binding = Arc::clone(&plan);
            admission.run::<(), _, _>(
                session,
                context,
                move |range, ctx, _| held.read_integer_pages(range, &binding, ctx),
                None,
                merge,
            )?;
            parallel::record_workers(self, workers, tasks, workers)?;
        } else {
            merge(source.read_integer_pages(0..units, &plan, context)?)?;
        }
        context.check_cancelled()?;
        let report = report.ok_or_else(|| failed("integer source produced no report"))?;
        if report.rows_decoded != rows || report.row_groups_read != units {
            return Err(failed(
                "integer source population does not match its declaration",
            ));
        }
        source.complete_region_selection(context)?;
        self.record_columnar_input(report)?;
        self.finish_producer(state, None, Consumption::Query)?;
        Ok(Some(rows))
    }
}
