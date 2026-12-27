//! Two-phase reads stay under the existing once-only source lifecycle owner.

use super::{
    Consumption, Execution, NativeExecutionContext, RankedConsumer, Result, checked_add, failed,
    verify_released,
};
use crate::universal_format_io::demanded::{ColumnarReadReport, Ranking};

#[path = "local_primitive_relational_batch_ranked_ranges.rs"]
mod parallel_ranges;

impl Execution<'_, '_> {
    pub(super) fn consume_ranked(
        &self,
        index: usize,
        columns: &[String],
        prefix: usize,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn RankedConsumer,
    ) -> Result<bool> {
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("ranked input source index is absent"))?;
        let declaration = self
            .prepared
            .batch_sources
            .get(index)
            .ok_or_else(|| failed("ranked input declaration is absent"))?;
        if state.started.get()
            || state.directory_read.get()
            || !state.usage.get().admits_independent_read()
            || prefix > 16_384
        {
            return Ok(false);
        }
        let Some(source) = &declaration.local else {
            return Ok(false);
        };
        // A directory probe is real metadata work even when the resulting
        // bound prevents the second read. Charge it to this producer once.
        let mut directory_bytes = 0;
        let candidate = source.prepare_ranking(
            columns,
            prefix,
            consume.can_reuse_keys(),
            context,
            &mut directory_bytes,
        )?;
        self.record_directory(state, directory_bytes)?;
        let Some(mut rank) = candidate else {
            return Ok(false);
        };
        context.check_cancelled()?;
        if state.started.replace(true) {
            return Err(failed("a ranked producer cannot be opened twice"));
        }
        let ranked = match self.try_rank_ranges(&mut rank, state, context, consume, false)? {
            Some(report) => report,
            None => self.rank_phase(&mut rank, context, &mut |array, first, _| {
                consume.rank(array, first, context)
            })?,
        };
        // The previous reader and every original batch are closed before the
        // same held generation admits any selected-payload read.
        let positions = consume.select(context, rank.reuse_keys)?;
        if positions.len() > prefix {
            return Err(failed("ranked selection exceeds its admitted prefix"));
        }
        let selected_rows = positions.len() as u64;
        rank.select(positions, context)?;
        let selected = match self.try_rank_ranges(&mut rank, state, context, consume, true)? {
            Some(report) => report,
            None => self.rank_phase(&mut rank, context, &mut |array, first, selected_only| {
                consume.payload(array, first, selected_only, context)
            })?,
        };
        consume.complete()?;
        context.check_cancelled()?;
        source
            .source
            .validate_generation_controlled(context.cancellation())?;
        {
            let mut report = self.report.borrow_mut();
            checked_add(&mut report.ranked_sources, 1)?;
            checked_add(
                &mut report.ranked_rank_columns,
                ranked.projected_columns as u64,
            )?;
            checked_add(&mut report.ranked_rank_rows, ranked.rows_decoded)?;
            checked_add(&mut report.ranked_payload_rows, selected.rows_decoded)?;
            checked_add(
                &mut report.ranked_rank_groups,
                ranked.row_groups_read as u64,
            )?;
            checked_add(
                &mut report.ranked_payload_groups,
                selected.row_groups_read as u64,
            )?;
            checked_add(&mut report.ranked_rank_read_bytes, ranked.data_read_bytes)?;
            checked_add(
                &mut report.ranked_payload_read_bytes,
                selected.data_read_bytes,
            )?;
            checked_add(&mut report.ranked_selected_rows, selected_rows)?;
        }
        self.record_columnar_input(rank.finish(&ranked, selected)?)?;
        self.finish_producer(state, None, Consumption::Query)?;
        Ok(true)
    }

    fn rank_phase(
        &self,
        source: &mut Ranking<'_>,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(&super::ArrayRef, u64, bool) -> Result<()>,
    ) -> Result<ColumnarReadReport> {
        let mut reader = source.open(context)?;
        loop {
            context.check_cancelled()?;
            let owner = self
                .original_owner
                .try_borrow_mut()
                .map_err(|_| failed("ranked input requires releasing the original source batch"))?;
            let Some((batch, first)) =
                reader.next_native_located(&self.prepared.session, context)?
            else {
                return reader.report();
            };
            source.observe(&reader)?;
            if !batch.belongs_to_session(&self.prepared.session) {
                return Err(failed("ranked input changed its native memory owner"));
            }
            let released = batch.batch_release_witness()?;
            self.record_input(&batch, context)?;
            let result = consume(batch.batch_array(context)?, first, reader.selected_only());
            drop(batch);
            result?;
            verify_released(&released)?;
            drop(owner);
        }
    }
}
