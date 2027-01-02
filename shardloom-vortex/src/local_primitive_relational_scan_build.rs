//! Prepare retained build records inside the same range grant as the scan.
//! Return owned state rather than sending borrowed batches to a second stage.

use super::super::{
    BuildRetention, add, join_probe::Domains, join_stage::Execution, native_pipeline,
};
use super::{ArrayRef, Join, NativeExecutionContext, Node, Operator, Result, ScanBatch, ScanPath};
use crate::local_primitives::{
    native_relational_index::PositionParts, native_relational_join::BuildRange,
    native_relational_probe_filter::ProbeRuntimeFilter,
};

struct Build {
    keys: Vec<String>,
    retention: BuildRetention,
    filter: Option<ProbeRuntimeFilter>,
    domains: Option<Domains>,
}

struct Partial {
    range: BuildRange,
    detached_batches: u64,
    detached_rows: u64,
}

impl Operator for Build {
    type State = Partial;

    fn begin(&self, context: &NativeExecutionContext<'_>) -> Result<Partial> {
        Ok(Partial {
            range: BuildRange::new(context)?,
            detached_batches: 0,
            detached_rows: 0,
        })
    }

    fn seal(
        &self,
        mut state: Partial,
        context: &NativeExecutionContext<'_>,
        _: usize,
    ) -> Result<Partial> {
        state.range = state.range.complete(context)?;
        Ok(state)
    }

    fn consume(
        &self,
        state: &mut Partial,
        ScanBatch { array, resident }: ScanBatch,
        context: &NativeExecutionContext<'_>,
        _: usize,
        _: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if array.is_empty() {
            return Ok(());
        }
        let Some((held, detached)) =
            self.retention
                .hold_selected(array, self.filter.as_ref(), context, |index| {
                    resident == Some(index)
                })?
        else {
            return Ok(());
        };
        let rows = held.len() as u64;
        let held = match &self.domains {
            Some(domains) => domains.select(held, context)?,
            None => held,
        };
        if !held.is_empty() {
            state.range.push(held, &self.keys, context)?;
        }
        if detached {
            // Both are bounded by the range's checked nonempty row count.
            state.detached_batches += 1;
            state.detached_rows += rows;
        }
        Ok(())
    }
}

pub(in crate::local_primitives::prepared_relational) fn try_build_records(
    stage: &Execution<'_, '_, '_>,
    chain: &ScanPath<'_, '_>,
    right: &Node,
    join: &mut Join<'_>,
    retention: BuildRetention,
    filter: Option<&ProbeRuntimeFilter>,
    domains: Option<&Domains>,
) -> Result<bool> {
    let context = stage.context;
    let Some(keys) = join.range_keys(&right.fields) else {
        return Ok(false);
    };
    let Some(mut admitted) = chain.admit_ranges(
        stage.prepared,
        context,
        stage.metrics,
        super::RangeSink::Blocking,
    )?
    else {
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
        retention,
        filter: filter.cloned(),
        domains: domains.cloned(),
    };
    let mut parts = PositionParts::new(admitted.ranges.task_count(), context)?;
    native_pipeline::record_operator(metrics)?;
    admitted.execute(
        chain,
        stage.prepared,
        context,
        metrics,
        stage.batch_rows,
        build,
        None,
        |partial, _| {
            join.merge_build_range(partial.range, &mut parts, context)?;
            add(
                &metrics.join_build_batches_detached,
                partial.detached_batches,
            )?;
            add(&metrics.join_build_rows_detached, partial.detached_rows)
        },
    )?;
    join.finish_build_ranges(parts, context)?;
    Ok(true)
}
