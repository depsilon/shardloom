//! Shared native join stages. A completed index may lend its necessary
//! probe domain to a later build without duplicating either input or probe.

use super::{
    ArrayRef, JoinBuildInput, Metrics, NativeExecutionContext, Node, NodeKind,
    PreparedVortexRelational, Result, join_probe, join_witnesses, native_pipeline,
    native_relational_aggregate::{Aggregate, Program},
    native_relational_join::{self, CountTarget, Join, Spec},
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

/// Position consumers bind fact filters once the complete chain and its
/// representation are known. Row consumers can instead capture their
/// probe and propagate filters immediately.
#[derive(Clone, Copy)]
enum Consumer<'a> {
    Rows {
        pair: Option<&'a join_witnesses::Pair<'a>>,
        filters: &'a [ProbeRuntimeFilter],
    },
    Positions(Option<CountTarget>),
    Contributions(&'a super::BoundPredicate),
}

impl<'a> Consumer<'a> {
    fn downstream(self) -> &'a [ProbeRuntimeFilter] {
        match self {
            Self::Rows { filters, .. } => filters,
            Self::Positions(_) | Self::Contributions(_) => &[],
        }
    }
}

/// One pass over a build input, whether its consumer needs ordered rows,
/// match coordinates or a conditional count. Source proofs and retained
/// row restrictions have distinct validation boundaries.
struct Build<'a> {
    right: &'a Node,
    input: JoinBuildInput,
    filters: &'a mut join_probe::Filters,
    restriction: Option<&'a super::group_domain::Restriction>,
    deferred: Option<CountTarget>,
    #[cfg(test)]
    cost: join_cost::Node,
}

struct ProbePlan<'n> {
    producer: &'n NodeKind,
    membership: Option<MembershipPlan<'n>>,
    after: source_path::WorkerSteps,
}

/// Once a build has started it must never be rebound, including when
/// a consumer cannot secure a parallel grant. The original probe may
/// already have been captured while building the next stage.
pub(super) struct SealedProbe<'n> {
    pub(super) fact: &'n Node,
    pub(super) filters: Vec<ProbeRuntimeFilter>,
    pub(super) capture: Option<probe_domain::Captured>,
    pub(super) execution: super::join_aggregate::Probe,
}

struct MembershipPlan<'n> {
    spec: &'n std::sync::Arc<super::native_relational_subquery::Spec>,
    relation: &'n Node,
    before: source_path::WorkerSteps,
}

pub(super) struct Sealed<'a> {
    pub(super) left: &'a Node,
    pub(super) join: Join<'a>,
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
    fn try_parallel_build(
        &self,
        input: JoinBuildInput,
        right: &Node,
        join: &mut Join<'_>,
        build_filters: &[ProbeRuntimeFilter],
        retained: Option<&ProbeRuntimeFilter>,
    ) -> Result<bool> {
        #[cfg(test)]
        if join_cost::is_active() {
            return Ok(false);
        }
        if self.context.compute_lanes() < 2 || self.parameter.is_some() {
            return Ok(false);
        }
        // Resolve only proven source restrictions, exactly as Input::resolve
        // does for a serial build. A later predicate or a hidden-column
        // validation callback still owns its original position.
        let Some(chain) = source_path::ScanPath::build(self.prepared, right, build_filters) else {
            return Ok(false);
        };
        match input {
            JoinBuildInput::Consume => scan_parallel::try_build_witnesses(self, &chain, join),
            JoinBuildInput::Retain(retention) => {
                scan_parallel::try_build_records(self, &chain, right, join, retention, retained)
            }
        }
    }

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

    pub(super) fn schedule<'a>(
        &self,
        left: &'a Node,
        right: &'a Node,
        spec: &'a Spec,
        pair: Option<&join_witnesses::Pair<'_>>,
        filters: &[ProbeRuntimeFilter],
    ) -> Result<(Sealed<'a>, Option<Sealed<'a>>)> {
        let (sealed, mut earlier) =
            self.prepare(left, right, spec, Consumer::Rows { pair, filters })?;
        // Restore any later restrictions on the original probe fields.
        // The earlier build is already sealed. Its rows remain available
        // even if a later predicate would have pruned that build.
        if let Some(earlier) = &mut earlier
            && !sealed.filters.is_empty()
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
        Ok((sealed, earlier))
    }

    /// The caller restores logical order even when a dimension built first.
    /// A restriction never removes an equality test from either stage.
    pub(super) fn prepare_positions<'a>(
        &self,
        left: &'a Node,
        right: &'a Node,
        spec: &'a Spec,
        count: Option<CountTarget>,
    ) -> Result<(Sealed<'a>, Option<Sealed<'a>>)> {
        self.prepare(left, right, spec, Consumer::Positions(count))
    }

    fn prepare<'a>(
        &self,
        left: &'a Node,
        right: &'a Node,
        spec: &'a Spec,
        consumer: Consumer<'_>,
    ) -> Result<(Sealed<'a>, Option<Sealed<'a>>)> {
        let early = if self.parameter.is_none()
            && matches!(left.kind, NodeKind::Join { .. })
            && !matches!(
                consumer,
                Consumer::Rows { pair: Some(_), .. }
                    | Consumer::Positions(Some(_))
                    | Consumer::Contributions(_)
            ) {
            super::group_domain::schedule(self.prepared, left, right, spec, consumer.downstream())
        } else {
            None
        };
        let (earlier, domain) = if let Some(choice) = early {
            if matches!(consumer, Consumer::Rows { .. }) {
                native_pipeline::record_operator(self.metrics)?;
            }
            let first = match consumer {
                Consumer::Rows { .. } => Consumer::Rows {
                    pair: None,
                    filters: &[],
                },
                Consumer::Positions(_) | Consumer::Contributions(_) => Consumer::Positions(None),
            };
            let mut stage =
                self.build(choice.detail, choice.dimension, choice.inner, first, None)?;
            if matches!(consumer, Consumer::Positions(_)) && choice.needs_key_filter() {
                // Only an equality restriction needs a key summary. Move
                // it with the sealed stage for use by the same fact scan.
                stage.filters = stage.join.probe_runtime_filters(self.context)?;
            }
            let domain = choice.bind(&stage.join, &stage.filters, self.context)?;
            (Some(stage), domain)
        } else {
            (None, None)
        };
        let sealed = self.build(left, right, spec, consumer, domain.as_ref())?;
        Ok((sealed, earlier))
    }

    /// Seal the complete population before applying any dimensional
    /// restriction. The original inner joins still own their validations,
    /// exact indexes, fanout and final publication.
    pub(super) fn seal_contributions<'a>(
        &self,
        pair: &'a join_witnesses::Pair<'a>,
        fields: &[(String, super::DType); 2],
    ) -> Result<(Join<'a>, super::join_aggregate::Probe)> {
        use crate::local_primitives::native_capacity::ReservedVec;
        let owner = self.build(
            pair.probe,
            pair.build,
            &pair.combined,
            Consumer::Contributions(pair.predicate),
            None,
        )?;
        let mut joins = ReservedVec::new(self.context.memory())?;
        let mut probe = pair.probe;
        while let NodeKind::Join { left, right, spec } = &probe.kind {
            self.context.check_cancelled()?;
            native_pipeline::record_operator(self.metrics)?;
            let stage = self.build(left, right, spec, Consumer::Positions(None), None)?;
            joins.push(stage.join.into_shared(&left.fields, self.context)?)?;
            probe = left;
        }
        let execution = super::join_aggregate::Probe::from_values(
            joins,
            fields,
            source_path::WorkerSteps::default(),
            false,
            self.context,
        )?;
        Ok((owner.join, execution))
    }

    fn bind_input(
        &self,
        join: &mut Join<'_>,
        left: &Node,
        right: &Node,
        spec: &Spec,
        consumer: Consumer<'_>,
    ) -> Result<(JoinBuildInput, Option<CountTarget>, join_probe::Filters)> {
        match consumer {
            Consumer::Rows { pair, filters } => Ok((
                self.build_input(join, right, pair)?,
                None,
                join_probe::input_filters(self.prepared, self.metrics, left, right, spec, filters),
            )),
            Consumer::Contributions(predicate) => {
                join.count_selected(predicate.clone(), self.context.memory())?;
                Ok((
                    JoinBuildInput::Consume,
                    None,
                    join_probe::Filters::default(),
                ))
            }
            Consumer::Positions(target) => {
                let deferred = match target {
                    Some(target) => join.bind_counts(target, self.context)?,
                    None => None,
                };
                Ok((
                    self.prepared.join_build_input(join, right, self.metrics),
                    deferred,
                    join_probe::Filters::default(),
                ))
            }
        }
    }

    fn build<'a>(
        &self,
        left: &'a Node,
        right: &Node,
        spec: &'a Spec,
        consumer: Consumer<'_>,
        restriction: Option<&super::group_domain::Restriction>,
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
        let (build_input, deferred, mut filters) =
            self.bind_input(&mut join, left, right, spec, consumer)?;
        let can_capture = restriction.is_none()
            && parameter.is_none()
            && matches!(consumer, Consumer::Rows { pair: None, .. });
        let captured = if can_capture {
            self.capture_probe(left, right, spec, &mut filters.build)?
        } else {
            None
        };
        #[cfg(test)]
        drop(setup_cost);
        #[cfg(test)]
        let build_input_cost = cost.scope(JoinPhase::BuildInput);
        let build = Build {
            right,
            input: build_input,
            filters: &mut filters,
            restriction,
            deferred,
            #[cfg(test)]
            cost,
        };
        self.populate(&mut join, build)?;
        #[cfg(test)]
        drop(build_input_cost);
        #[cfg(test)]
        let seal_cost = cost.scope(JoinPhase::Seal);
        if let Some(target) = deferred {
            let workers =
                join.resolve_count_condition(target, &prepared.session, context, batch_rows)?;
            metrics
                .operator_workers
                .set(metrics.operator_workers.get().max(workers));
        }
        join.finish_build(Some(&left.fields), context)?;
        let probe_filters = consumer.downstream();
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
        let mut left_filters = if captured.is_none() && matches!(consumer, Consumer::Rows { .. }) {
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

    fn populate(&self, join: &mut Join<'_>, build: Build<'_>) -> Result<()> {
        let Self {
            prepared,
            context,
            metrics,
            batch_rows,
            parameter,
        } = *self;
        let Build {
            right,
            input: build_input,
            filters,
            restriction,
            deferred,
            #[cfg(test)]
            cost,
        } = build;
        let (domain, retained) = super::group_domain::Restriction::for_build(restriction);
        context.check_cancelled()?;
        let probes = std::mem::take(&mut filters.build);
        if deferred.is_none()
            && domain.is_none()
            && !filters.requires_build_callback()
            && self.try_parallel_build(build_input, right, join, &probes, retained)?
        {
            return Ok(());
        }
        let mut input = source_path::Input::resolve(prepared, right, &probes, false);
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
                    let Some(held) =
                        build_input.receive_selected(array, retained, metrics, context)?
                    else {
                        return Ok(());
                    };
                    held
                };
                let array = filters.select(&right.fields, array, context)?;
                if deferred.is_some() {
                    join.hold_build(array, context)?;
                } else if !array.is_empty() {
                    join.build(array, context, batch_rows)?;
                }
                Ok(())
            },
        )
    }

    /// Check the entire probe side before consuming a single-use build.
    /// Only the last join may append unmatched build rows after the workers.
    /// A paired witness is a single membership predicate with no fanout.
    /// A one-key semi/anti join can reuse its existing immutable summary.
    /// Leave multi-key existence rewrites with their own admission proof.
    fn range_chain<'n>(mut left: &'n Node, spec: &Spec, paired: bool) -> Option<&'n Node> {
        use crate::relational_query::VortexRelationalJoinKind as Kind;
        let eligible = |join: &Spec| {
            (join.kind == Kind::Inner
                || (matches!(join.kind, Kind::LeftSemi | Kind::LeftAnti)
                    && join.left_keys.len() == 1))
                && join.admits_positions()
        };
        if !(paired || eligible(spec) || spec.outer() && spec.admits_positions()) {
            return None;
        }
        while let NodeKind::Join {
            left: input, spec, ..
        } = &left.kind
        {
            if !eligible(spec) {
                return None;
            }
            left = input;
        }
        source_path::bounded_by_scan(left).then_some(left)
    }

    /// Resolve all worker transforms before the first build. The resident
    /// predicate is sealed only after the remaining chain has been admitted.
    fn probe_plan<'n>(&self, node: &'n Node) -> Option<ProbePlan<'n>> {
        use super::{SubqueryRelation, native_relational_subquery, source_path::WorkerSteps};
        if self.parameter.is_some() {
            return None;
        }
        let (kind, after) = WorkerSteps::after_probe(node)?;
        // Validate both sides of the boundary before starting a single-use
        // build. A guard, a parameter or an ordered spill keeps its owner.
        let (producer, membership) = match kind {
            NodeKind::Subquery {
                input,
                relation: SubqueryRelation::Bound(relation),
                spec,
                parameterized: false,
                initialize_on_demand: false,
            } if spec.guard.is_none()
                && matches!(
                    spec.kind,
                    native_relational_subquery::Kind::In | native_relational_subquery::Kind::Exists
                ) =>
            {
                #[cfg(feature = "vortex-write")]
                if self.metrics.spill.is_some() {
                    return None;
                }
                let (producer, before) = if source_path::bounded_by_scan(input) {
                    (kind, WorkerSteps::default())
                } else if let Some((join, before)) = WorkerSteps::after_probe(input)
                    && matches!(join, NodeKind::Join { .. })
                {
                    (join, before)
                } else {
                    return None;
                };
                (
                    producer,
                    Some(MembershipPlan {
                        spec,
                        relation,
                        before,
                    }),
                )
            }
            NodeKind::Join { .. } => (kind, None),
            _ => return None,
        };
        Some(ProbePlan {
            producer,
            membership,
            after,
        })
    }

    /// Establish one set of indexes and input obligations for either
    /// range-local reduction or delivery of ordered result pages.
    pub(super) fn seal_probe<'n>(
        &self,
        node: &'n Node,
        count_partial: bool,
    ) -> Result<Option<SealedProbe<'n>>> {
        use super::join_aggregate::Probe;
        use crate::local_primitives::native_capacity::ReservedVec;
        #[cfg(test)]
        if join_cost::is_active() {
            return Ok(None);
        }
        let Some(ProbePlan {
            producer,
            membership,
            mut after,
        }) = self.probe_plan(node)
        else {
            return Ok(None);
        };
        let Self {
            prepared,
            context,
            metrics,
            batch_rows,
            ..
        } = *self;
        let pair = match producer {
            NodeKind::Join { left, right, spec } => {
                join_witnesses::Pair::admit(prepared, left, right, spec)
            }
            _ => None,
        };
        let (fact, pending) = match (&pair, producer) {
            (Some(p), _) => (p.probe, Some((p.build, &p.combined))),
            (None, NodeKind::Join { left, right, spec }) => {
                (left.as_ref(), Some((right.as_ref(), spec)))
            }
            (None, NodeKind::Subquery { input, .. }) => (input.as_ref(), None),
            _ => return Ok(None),
        };
        let source = if let Some((_, spec)) = pending {
            let Some(source) = Self::range_chain(fact, spec, pair.is_some()) else {
                return Ok(None);
            };
            source
        } else {
            fact
        };
        if let Some(MembershipPlan {
            spec,
            relation,
            before,
        }) = membership
        {
            context.check_cancelled()?;
            native_pipeline::record_operator(metrics)?;
            let index = prepared
                .complete_subquery(spec, relation, context, metrics, batch_rows, None)?
                .into_shared(spec)?;
            after.prepend_membership(before, index);
        }
        let mut fact = fact;
        let mut witnesses = pair.as_ref();
        let mut joins = ReservedVec::new(context.memory())?;
        let mut filters = Vec::new();
        let capture = if let Some((mut build, mut current)) = pending {
            loop {
                context.check_cancelled()?;
                native_pipeline::record_operator(metrics)?;
                let (sealed, earlier) =
                    self.schedule(fact, build, current, witnesses.take(), &filters)?;
                joins.push(sealed.join.into_shared(&fact.fields, context)?)?;
                let captured;
                if let Some(inner) = earlier {
                    // An early build replaced exactly the next scheduled stage.
                    // Its original probe, including restored filters, stays live.
                    fact = inner.left;
                    joins.push(inner.join.into_shared(&fact.fields, context)?)?;
                    filters = inner.filters;
                    captured = inner.captured;
                } else {
                    filters = sealed.filters;
                    captured = sealed.captured;
                }
                let NodeKind::Join { left, right, spec } = &fact.kind else {
                    break captured;
                };
                fact = left;
                build = right;
                current = spec;
            }
        } else {
            None
        };
        if !std::ptr::eq(fact, source) {
            return Err(super::failed("sealed join lost its admitted probe source"));
        }
        let execution = Probe::from_values(joins, &source.fields, after, count_partial, context)?;
        Ok(Some(SealedProbe {
            fact: source,
            filters,
            capture,
            execution,
        }))
    }

    pub(super) fn reduce_probe(
        &self,
        node: &Node,
        program: &Program,
        count_partial: bool,
    ) -> Result<Option<Aggregate<'static>>> {
        use shardloom_core::native_join_work::NativeJoinAggregateWork;

        let Some(SealedProbe {
            fact,
            filters,
            capture,
            mut execution,
        }) = self.seal_probe(node, count_partial)?
        else {
            return Ok(None);
        };
        let Self {
            prepared,
            context,
            metrics,
            batch_rows,
            ..
        } = *self;
        execution.bind_projected(node, fact, program, filters.len(), context)?;
        let input = source_path::Input::resolve(prepared, fact, &filters, capture.is_none());
        if capture.is_none()
            && let Some(chain) = &input.scan
            && let Some(admitted) = chain.admit_reduction(prepared, context, metrics, program)?
            && execution.bounded_matches(admitted.source_rows())
        {
            return execution
                .reduce(
                    chain, admitted, prepared, program, context, metrics, batch_rows,
                )
                .map(Some);
        }
        // A decline cannot start any of the builds again.
        let mut state = program.start(context.memory())?;
        let mut work = NativeJoinAggregateWork::default();
        let mut consume =
            |array| execution.consume(&mut state, array, context, batch_rows, &mut work);
        if let Some(held) = capture {
            held.run(metrics, context, &mut consume)?;
        } else {
            prepared.run_input(&input, context, metrics, batch_rows, None, &mut consume)?;
        }
        execution.finish(&mut state, context, batch_rows)?;
        execution.record_matches(context, work)?;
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
        earlier: Sealed<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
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
