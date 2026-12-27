//! Prepare retained build records inside the same range grant as the scan.
//! Return owned state rather than sending borrowed batches to a second stage.

use super::super::{BuildRetention, add, join_stage::Execution, native_pipeline};
use super::{ArrayRef, Join, NativeExecutionContext, Node, Operator, Result, ScanPath};
use crate::local_primitives::{
    native_relational_index::PositionParts, native_relational_join::BuildRange,
};

struct Build {
    keys: Vec<String>,
    retention: BuildRetention,
}

impl Operator for Build {
    type State = BuildRange;

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<BuildRange> {
        BuildRange::new(context)
    }

    fn seal(
        &self,
        state: BuildRange,
        context: &NativeExecutionContext<'_>,
        _: usize,
    ) -> Result<BuildRange> {
        state.complete(context)
    }

    fn consume(
        &self,
        state: &mut BuildRange,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        _: usize,
        _: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if !array.is_empty() {
            state.push(self.retention.hold(array, context)?, &self.keys, context)?;
        }
        Ok(())
    }
}

pub(in crate::local_primitives::prepared_relational) fn try_build_records(
    stage: &Execution<'_, '_, '_>,
    right: &Node,
    join: &mut Join<'_>,
) -> Result<bool> {
    let context = stage.context;
    #[cfg(test)]
    if super::super::join_cost::is_active() {
        return Ok(false);
    }
    if context.compute_lanes() < 2 || stage.parameter.is_some() {
        return Ok(false);
    }
    let Some(keys) = join.range_keys(&right.fields) else {
        return Ok(false);
    };
    let Some(chain) = ScanPath::build(stage.prepared, right, &[]) else {
        return Ok(false);
    };
    let Some(mut admitted) = chain.admit(stage.prepared, context, stage.metrics)? else {
        return Ok(false);
    };
    // Allow for the full projected table, a key owner and a possible
    // change from ordered keys to hash entries with growth overlap.
    // The payload, directory and table still debit the shared pool.
    let Ok(cost) = crate::native_work_sizing::fields_cost(&right.fields, 2, context) else {
        return Ok(false);
    };
    let rows = admitted.source_rows();
    let records = rows.div_ceil(stage.batch_rows.max(1) as u64);
    let retained = records
        .saturating_mul(cost.fixed_bytes)
        .saturating_add(rows.saturating_mul(cost.bytes_per_unit.saturating_add(96)));
    let page = cost.fixed_bytes.saturating_add(
        cost.bytes_per_unit
            .saturating_mul(super::scan::SCAN_ROWS as u64),
    );
    if !admitted.ranges.fit_retained(retained, page, context) {
        return Ok(false);
    }
    let metrics = stage.metrics;
    let build = Build {
        keys: keys.to_vec(),
        retention: metrics.build_retention(),
    };
    let mut parts = PositionParts::new(admitted.ranges.task_count(), context)?;
    native_pipeline::record_operator(metrics)?;
    admitted.execute(
        &chain,
        stage.prepared,
        context,
        metrics,
        stage.batch_rows,
        build,
        None,
        |range, _| {
            let (batches, rows) = join.merge_build_range(range, &mut parts, context)?;
            if metrics.detaches_join_build() {
                add(&metrics.join_build_batches_detached, batches)?;
                add(&metrics.join_build_rows_detached, rows)?;
            }
            Ok(())
        },
    )?;
    join.finish_build_ranges(parts, context)?;
    Ok(true)
}
