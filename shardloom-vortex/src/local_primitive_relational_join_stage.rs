//! Ordinary native join stages. A completed index may lend its necessary
//! probe domain to a later build without duplicating either input or probe.

use super::{
    ArrayRef, JoinBuildInput, Metrics, NativeExecutionContext, Node, NodeKind,
    PreparedVortexRelational, Result, join_probe, join_witnesses, native_pipeline,
    native_relational_aggregate::{Aggregate, Program},
    native_relational_join::{self, Join, Spec},
    native_relational_probe_filter::ProbeRuntimeFilter,
    probe_domain, scan_parallel, source_path,
};
#[cfg(test)]
use super::{JoinPhase, join_cost};

pub(super) struct Execution<'p, 'c, 'm> {
    pub(super) prepared: &'p PreparedVortexRelational,
    pub(super) context: &'p NativeExecutionContext<'c>,
    pub(super) metrics: &'p Metrics<'m>,
    pub(super) batch_rows: usize,
    pub(super) parameter: Option<&'p ArrayRef>,
}

pub(super) struct Sealed<'a> {
    left: &'a Node,
    join: Join<'a>,
    captured: Option<probe_domain::Captured>,
    pub(super) filters: Vec<ProbeRuntimeFilter>,
    #[cfg(test)]
    cost: join_cost::Node,
}

#[cfg(test)]
fn cost_node(spec: &Spec) -> join_cost::Node {
    use crate::relational_query::VortexRelationalJoinKind as Kind;
    let kind = match spec.kind {
        Kind::Inner => "inner",
        Kind::Left => "left",
        Kind::Right => "right",
        Kind::Full => "full",
        Kind::LeftSemi => "left_semi",
        Kind::LeftAnti => "left_anti",
        Kind::Cross => "cross",
    };
    join_cost::node(
        kind,
        spec.right_keys.len(),
        matches!(spec.kind, Kind::LeftSemi | Kind::LeftAnti)
            && spec.condition.is_none()
            && !spec.right_keys.is_empty(),
        spec.condition.is_some(),
    )
}

impl Execution<'_, '_, '_> {
    fn build_input(
        &self,
        join: &mut Join<'_>,
        right: &Node,
        pair: Option<&join_witnesses::Pair<'_>>,
    ) -> Result<JoinBuildInput> {
        let Some(pair) = pair else {
            return Ok(self.prepared.join_build_input(join, right, self.metrics));
        };
        join.exclude_ordered(
            pair.predicate.clone(),
            pair.op,
            pair.reversed,
            self.context.memory(),
        )?;
        // Both sets of bounds own their integers before the callback returns.
        Ok(JoinBuildInput::Consume)
    }

    pub(super) fn build<'a>(
        &self,
        left: &'a Node,
        right: &Node,
        spec: &'a Spec,
        pair: Option<&join_witnesses::Pair<'_>>,
        probe_filters: &[ProbeRuntimeFilter],
        domain: Option<&super::group_domain::Filter>,
    ) -> Result<Sealed<'a>> {
        let Self {
            prepared,
            context,
            metrics,
            batch_rows,
            parameter,
        } = *self;
        #[cfg(test)]
        let cost = cost_node(spec);
        #[cfg(test)]
        let setup_cost = cost.scope(JoinPhase::Setup);
        let mut join = native_relational_join::Join::bound(spec, &left.fields, context.memory())?;
        let build_input = self.build_input(&mut join, right, pair)?;
        let mut filters =
            join_probe::input_filters(prepared, metrics, left, right, spec, probe_filters);
        let mut build_filters = std::mem::take(&mut filters.build);
        let captured = if pair.is_none() && parameter.is_none() && domain.is_none() {
            self.capture_probe(left, right, spec, &mut build_filters)?
        } else {
            None
        };
        #[cfg(test)]
        drop(setup_cost);
        #[cfg(test)]
        let build_input_cost = cost.scope(JoinPhase::BuildInput);
        context.check_cancelled()?;
        let parallel = matches!(build_input, JoinBuildInput::Consume)
            && domain.is_none()
            && build_filters.is_empty()
            && probe_filters.is_empty()
            && spec.condition.is_some()
            && scan_parallel::try_build_witnesses(self, right, &mut join)?;
        if !parallel {
            let mut input = source_path::Input::resolve(prepared, right, &build_filters, false);
            // A grouped consumer receives evidence before reduction. A
            // neighbouring join uses it only on checked build batches below.
            let (grouped, sibling) = match domain {
                Some(d) if d.for_join() => (None, domain),
                _ => (domain, None),
            };
            input.group_domain = grouped;
            prepared.run_input(
                &input,
                context,
                metrics,
                batch_rows,
                parameter,
                &mut |array| {
                    #[cfg(test)]
                    cost.input(true, array.len());
                    #[cfg(test)]
                    let _build_cost = cost.scope(JoinPhase::BuildState);
                    let Some(array) = super::group_domain::select(sibling, array, context)? else {
                        return Ok(());
                    };
                    let array = {
                        #[cfg(test)]
                        let _detach_cost = cost.scope(JoinPhase::BuildDetach);
                        build_input.receive(array, metrics, context)?
                    };
                    let array = filters.select(&right.fields, array, context)?;
                    if !array.is_empty() {
                        join.build(array, context, batch_rows)?;
                    }
                    Ok(())
                },
            )?;
        }
        #[cfg(test)]
        drop(build_input_cost);
        #[cfg(test)]
        let seal_cost = cost.scope(JoinPhase::Seal);
        join.finish_build(Some(&left.fields), context)?;
        if let Some(filter) = filters.after_match {
            join.restrict_output(&filter, context)?;
        } else if !probe_filters.is_empty() {
            // Ordinary detached batches and private resident replay both
            // validated the retained decimal columns before publication.
            let checked =
                metrics.detaches_join_build() && !matches!(build_input, JoinBuildInput::Consume);
            join.restrict_pairs(probe_filters, checked, context)?;
        }
        #[cfg(test)]
        drop(seal_cost);
        let mut left_filters = if captured.is_none() {
            join.probe_runtime_filters(context)?
        } else {
            Vec::new()
        };
        left_filters.extend(filters.probe);

        Ok(Sealed {
            left,
            join,
            captured,
            filters: left_filters,
            #[cfg(test)]
            cost,
        })
    }

    /// An ordinary join may have a calculated projection, predicate or
    /// decimal measure that needs its output values, rather than positions.
    /// Keep that work on the probe's owner through the exact reduction.
    pub(super) fn reduce_probe(
        &self,
        node: &Node,
        program: &Program,
        count_partial: bool,
    ) -> Result<Option<Aggregate<'static>>> {
        use crate::relational_query::VortexRelationalJoinKind as Kind;
        #[cfg(test)]
        if join_cost::is_active() {
            return Ok(None);
        }
        let Some((NodeKind::Join { left, right, spec }, after)) =
            source_path::WorkerSteps::after_join(node)
        else {
            return Ok(None);
        };
        // Do not bypass a nested join's domain, paired witnesses, or a
        // cyclic membership plan. The scan can remove rows but cannot expand.
        if !matches!(
            spec.kind,
            Kind::Inner | Kind::Left | Kind::Right | Kind::Full
        ) || !spec.admits_positions()
            || !source_path::bounded_by_scan(left)
        {
            return Ok(None);
        }
        let Self {
            prepared,
            context,
            metrics,
            batch_rows,
            ..
        } = *self;
        context.check_cancelled()?;
        native_pipeline::record_operator(metrics)?;
        let sealed = self.build(left, right, spec, None, &[], None)?;
        let output = move |state: &mut Aggregate<'static>,
                           array: ArrayRef,
                           ctx: &NativeExecutionContext<'_>,
                           rows: usize| {
            after.apply(array, ctx, &mut |array| {
                state.consume_batch(&array, ctx, rows, count_partial)
            })
        };
        if sealed.captured.is_none()
            && let Some(chain) = source_path::ScanPath::build(prepared, left, &sealed.filters)
            && let Some(admitted) = chain.admit(prepared, context, metrics)?
            && sealed.join.match_bound(admitted.source_rows()).is_some()
        {
            let join = std::sync::Arc::new(sealed.join.into_shared(&left.fields, context)?);
            let worker = std::sync::Arc::clone(&join);
            let output = std::sync::Arc::new(output);
            let apply = std::sync::Arc::clone(&output);
            let mut state = admitted.reduce(
                &chain,
                prepared,
                context,
                metrics,
                batch_rows,
                program,
                false,
                move |state, array, ctx, rows| {
                    worker
                        .consume_shared(array, ctx, rows, &mut |joined| {
                            apply(state, joined, ctx, rows)
                        })
                        .map(|_| ())
                },
            )?;
            // All ranges have published their match bits. Only the caller
            // appends unmatched build rows and finalizes the result.
            join.finish(context, batch_rows, &mut |array| {
                output(&mut state, array, context, batch_rows)
            })?;
            context.record_native_join_work(&join.join_work()?)?;
            return Ok(Some(state));
        }
        // The build may have consumed a single-use input. Keep that index
        // and any captured probe if the source cannot lend independent ranges.
        let mut state = program.start(context.memory())?;
        self.probe(sealed, &mut |array| {
            output(&mut state, array, context, batch_rows)
        })?;
        Ok(Some(state))
    }

    pub(super) fn probe(
        &self,
        sealed: Sealed<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let Self {
            prepared,
            context,
            metrics,
            batch_rows,
            parameter,
        } = *self;
        let Sealed {
            left,
            join,
            captured,
            filters: left_filters,
            #[cfg(test)]
            cost,
        } = sealed;
        if let Some(probe) = captured {
            return self.complete(
                join,
                #[cfg(test)]
                cost,
                consume,
                |accept| probe.run(metrics, context, accept),
            );
        }
        #[cfg(test)]
        let join_cost_active = join_cost::is_active();
        #[cfg(not(test))]
        let join_cost_active = false;
        context.check_cancelled()?;
        let try_workers = context.cpu_lanes() > 1 && parameter.is_none() && !join_cost_active;
        let input = source_path::Input::resolve(prepared, left, &left_filters, try_workers);
        let join = if try_workers {
            match scan_parallel::try_run_parallel_join(
                prepared, &input, join, context, metrics, batch_rows, consume,
            )? {
                Some(returned) => returned,
                None => return Ok(()),
            }
        } else {
            join
        };

        self.complete(
            join,
            #[cfg(test)]
            cost,
            consume,
            |accept| prepared.run_input(&input, context, metrics, batch_rows, parameter, accept),
        )
    }

    pub(super) fn probe_after(
        &self,
        sealed: Sealed<'_>,
        mut earlier: Sealed<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        // Restore any later restrictions on the original probe fields.
        // The earlier build is already sealed. Its rows remain available
        // even if a later predicate would have pruned that build.
        if !sealed.filters.is_empty()
            && let super::NodeKind::Join { left, right, spec } = &sealed.left.kind
        {
            let mapped = join_probe::input_filters(
                self.prepared,
                self.metrics,
                left,
                right,
                spec,
                &sealed.filters,
            );
            earlier.filters.extend(mapped.into_proven_probes());
        }
        self.complete(
            sealed.join,
            #[cfg(test)]
            sealed.cost,
            consume,
            |accept| self.probe(earlier, accept),
        )
    }

    fn complete(
        &self,
        mut join: Join<'_>,
        #[cfg(test)] cost: join_cost::Node,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
        feed: impl FnOnce(&mut dyn FnMut(ArrayRef) -> Result<()>) -> Result<()>,
    ) -> Result<()> {
        let context = self.context;
        let batch_rows = self.batch_rows;
        #[cfg(test)]
        let probe_input_cost = cost.scope(JoinPhase::ProbeInput);
        feed(&mut |array| {
            #[cfg(test)]
            cost.input(false, array.len());
            #[cfg(test)]
            let _probe_cost = cost.scope(JoinPhase::ProbeMatch);
            join.consume(array, context, batch_rows, consume)
                .map(|_| ())
        })?;
        #[cfg(test)]
        drop(probe_input_cost);
        #[cfg(test)]
        let finish_cost = cost.scope(JoinPhase::OuterFinish);
        join.finish(context, batch_rows, consume)?;
        #[cfg(test)]
        drop(finish_cost);
        context.record_native_join_work(&join.join_work()?)
    }
}
