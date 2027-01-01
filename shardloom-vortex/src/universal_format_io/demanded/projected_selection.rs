//! Bind key and payload access as one physical operation. Only the admission
//! boundary can decline. Once admitted, a short read or an error is terminal.
use super::{
    Arc, ColumnarReader, NativeExecutionContext, PreparedColumnarSource, ResidentMemorySource,
    ResidentVortexSession, Result, SourceGroup, batch_work,
    early_filter::{self, EarlyFilterPlan, Grant, InputColumns, ProjectionCost, Stage1Result},
    failed,
};

pub(super) trait ProjectedRead {
    type Keys;
    type Payload;

    fn columns<'a>(
        &'a self,
        source: &'a PreparedColumnarSource,
        group: SourceGroup,
    ) -> Option<InputColumns<'a>>;

    fn cost(
        &self,
        source: &PreparedColumnarSource,
        group: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ProjectionCost>>;

    fn keys(
        &self,
        reader: &mut ColumnarReader,
        group: SourceGroup,
        roots: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self::Keys>;

    fn next(
        &self,
        keys: &mut Self::Keys,
        sizing: &mut batch_work::Sizing,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<(ResidentMemorySource, u64)>>;

    fn payload(
        &self,
        reader: &mut ColumnarReader,
        group: SourceGroup,
        selected: Stage1Result,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Self::Payload>;
}

pub(super) struct Selection<P> {
    source: Arc<PreparedColumnarSource>,
    operation: P,
    group: SourceGroup,
    plan: EarlyFilterPlan,
    grant: Grant,
}

impl ColumnarReader {
    pub(super) fn admit_selection<P: ProjectedRead>(
        &self,
        operation: P,
        group: SourceGroup,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Selection<P>>> {
        let source = &self.prepared;
        if self.early_filter_disabled
            || source.max_rows.is_some()
            || self.ranked_positions.is_some()
        {
            return Ok(None);
        }
        let Some(columns) = operation.columns(source, group) else {
            return Ok(None);
        };
        let Some(plan) = self.filter_plan(group.rows, columns, context.float_policy()) else {
            return Ok(None);
        };
        let Some(key) = operation.cost(source, group, &plan.key_indices, context)? else {
            return Ok(None);
        };
        let Some(payload) = operation.cost(source, group, &plan.payload_indices, context)? else {
            return Ok(None);
        };
        let Some(grant) = plan.admit(group.rows, &key, &payload, self.selection_limit, context)?
        else {
            return Ok(None);
        };
        Ok(Some(Selection {
            source: Arc::clone(source),
            operation,
            group,
            plan,
            grant,
        }))
    }
}

impl<P: ProjectedRead> Selection<P> {
    pub(super) fn read_keys(
        self,
        reader: &mut ColumnarReader,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<(P, SourceGroup, Stage1Result)> {
        if !Arc::ptr_eq(&self.source, &reader.prepared) {
            return Err(failed("projected reader changed its admitted source"));
        }
        context.check_cancelled()?;
        let mut keys = self
            .operation
            .keys(reader, self.group, &self.plan.key_indices, context)?;
        let result = early_filter::run_stage1(
            reader,
            self.plan,
            self.grant,
            self.group,
            session,
            context,
            |sizing| self.operation.next(&mut keys, sizing, session, context),
        )?;
        Ok((self.operation, self.group, result))
    }

    pub(super) fn start(
        self,
        reader: &mut ColumnarReader,
        session: &ResidentVortexSession,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<P::Payload>> {
        let (operation, group, result) = self.read_keys(reader, session, context)?;
        context.check_cancelled()?;
        let payload = if result.positions.count() == 0 {
            reader.payload_columns_skipped_row_groups = reader
                .payload_columns_skipped_row_groups
                .checked_add(1)
                .ok_or_else(|| failed("payload skipped row groups overflow"))?;
            None
        } else {
            Some(operation.payload(reader, group, result, context)?)
        };
        reader.cursor.row_groups_read += 1;
        Ok(payload)
    }
}
