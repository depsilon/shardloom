//! Metadata completion shares the once-only input and generation lifecycle.

use super::{Consumption, Execution, NativeExecutionContext, Result, checked_add, failed};
use shardloom_core::native_io_decisions::{
    NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
};

impl Execution<'_, '_> {
    pub(super) fn consume_metadata(
        &self,
        index: usize,
        columns: &mut [crate::universal_format_io::demanded::IntegerColumn<'_>],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<u64>> {
        let state = self
            .states
            .values
            .get(index)
            .ok_or_else(|| failed("metadata aggregate input source index is absent"))?;
        let declaration = self
            .prepared
            .batch_sources
            .get(index)
            .ok_or_else(|| failed("metadata aggregate input declaration is absent"))?;
        context.check_cancelled()?;
        if state.started() || !state.usage.get().admits_independent_read() {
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
            failed("metadata aggregate requires releasing the original source batch")
        })?;
        let Some((rows, report)) = source.exact_metadata(columns, context)? else {
            if columns.is_empty() {
                decline(context, NativeIoDecisionReason::SourceCapabilityUnavailable)?;
            }
            return Ok(None);
        };
        context.check_cancelled()?;
        state.begin("a metadata aggregate source cannot be completed twice")?;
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
        Ok(Some(rows))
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
