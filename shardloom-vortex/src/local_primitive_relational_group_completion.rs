//! Complete disjoint group ranges only after the input and all edge
//! contributions have been checked. The caller publishes in group order.
use super::{
    ArrayRef, BoundPredicate, Metrics, NativeExecutionContext, Node, NodeKind,
    PreparedVortexRelational, Result, native_pipeline,
    native_relational_aggregate::{Aggregate, CompletedGroups, Program},
    ranges, transform,
};
use crate::native_work_sizing::fields_cost;
use std::sync::Arc;

// Single already travels by value on the common path. Boxing it would
// add an allocation to every scan to shrink the rare ordered variant.
#[allow(clippy::large_enum_variant)]
pub(super) enum Reduction {
    Single(Aggregate<'static>),
    Ordered(CompletedGroups),
}

impl PreparedVortexRelational {
    /// Only the row-local predicate can travel with a finalized group.
    /// Keep effects, observations, offsets and all later consumers ordered.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn try_group_filter(
        &self,
        grouped: &Node,
        predicate: &BoundPredicate,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<bool> {
        let NodeKind::Aggregate {
            input,
            spec,
            expansion: None,
            count_partial,
            ..
        } = &grouped.kind
        else {
            return Ok(false);
        };
        #[cfg(feature = "vortex-write")]
        if metrics.spill.is_some() {
            return Ok(false);
        }
        if parameter.is_some() || context.compute_lanes() <= 1 || !spec.admits_ordered_completion()
        {
            return Ok(false);
        }
        context.check_cancelled()?;
        native_pipeline::record_operator(metrics)?;
        self.run_aggregate_node(
            input,
            spec,
            None,
            *count_partial,
            None,
            Some(predicate),
            context,
            metrics,
            batch_rows,
            None,
            consume,
        )?;
        Ok(true)
    }
}

pub(super) fn finish_single(
    aggregate: &Aggregate<'_>,
    spec: &Program,
    predicate: Option<&BoundPredicate>,
    context: &NativeExecutionContext<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    if let Some(predicate) = predicate {
        return aggregate.finish(context, batch_rows, &mut |array| {
            transform::apply_filter(predicate, &spec.fields, &array, context, consume)
        });
    }
    aggregate.finish_with_prefix(spec.prefix.as_ref(), context, batch_rows, consume)
}

#[allow(clippy::too_many_arguments)]
pub(super) fn finish_ordered(
    prepared: &PreparedVortexRelational,
    groups: CompletedGroups,
    spec: &Program,
    predicate: Option<&BoundPredicate>,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let count = groups.len();
    // Without a local consumer the caller already owes every batch.
    let Some(predicate) = predicate else {
        return groups.finish(0..count, context, batch_rows, consume);
    };
    let mut ordered = || {
        groups.finish(0..count, context, batch_rows, &mut |array| {
            transform::apply_filter(predicate, &spec.fields, &array, context, consume)
        })
    };
    let pages = count.div_ceil(batch_rows);
    if pages < 2 || (count as u64) < ranges::MIN_PARALLEL_ROWS {
        return ordered();
    }
    let cost = fields_cost(&spec.fields, 4, context)?;
    let workspace = cost
        .fixed_bytes
        .saturating_add(cost.bytes_per_unit.saturating_mul(batch_rows as u64));
    let Some(mut grant) = ranges::admit(
        &prepared.session,
        count as u64,
        pages,
        workspace,
        1,
        context,
    )?
    else {
        return ordered();
    };
    if !grant.fit_yielding_reduction(4096, context) {
        return ordered();
    }
    grant.buffer_output(
        batch_rows,
        workspace,
        prepared.policy.resource_envelope.capillary_unit_target_rows,
    );
    let lanes = grant.workers as u64;
    let groups = Arc::new(groups);
    let predicate = Arc::clone(predicate);
    // Count the actual ordered handoff on the caller. Worker-local observations
    // cannot account for output produced by another lane.
    #[cfg(all(test, debug_assertions))]
    let consume = &mut |array: ArrayRef| {
        crate::local_primitives::native_relational_observation::record(|counts| {
            counts.ordered_range_selected_groups += array.len() as u64;
        });
        consume(array)
    };
    let spec = spec.clone();
    grant.run(
        &prepared.session,
        context,
        move |range, worker, emit| {
            let start = range.start * batch_rows;
            let end = count.min(range.end.saturating_mul(batch_rows));
            groups.finish(start..end, worker, batch_rows, &mut |array| {
                transform::apply_filter(&predicate, &spec.fields, &array, worker, emit)
            })
        },
        Some(consume),
        |()| Ok(()),
    )?;
    #[cfg(all(test, debug_assertions))]
    crate::local_primitives::native_relational_observation::record(|c| {
        c.ordered_range_output_groups += count as u64;
    });
    metrics
        .operator_workers
        .set(metrics.operator_workers.get().max(lanes));
    Ok(())
}
