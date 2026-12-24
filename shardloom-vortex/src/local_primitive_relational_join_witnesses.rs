//! Adjacent ordered semi/anti probes can learn from the same held scan.
//! Each join keeps its own witness table and its own predicate. Neither
//! the input nor the filtered array escapes a single delivery callback.

use super::{
    ArrayRef, Metrics, NativeExecutionContext, Node, NodeKind, PreparedVortexRelational, Result,
    ScanSource, native_pipeline,
    native_relational_join::{Join, Spec},
    scan,
    source_path::{self, ScanPath, Step},
    transform,
};
#[cfg(test)]
use super::{JoinPhase, join_cost};
use crate::relational_query::VortexRelationalJoinKind as Kind;

pub(super) struct Pair<'a> {
    probe: &'a Node,
    inner: &'a Spec,
    scan: ScanPath<'a, 'static>,
    other: ScanPath<'a, 'static>,
}

fn simple(path: &ScanPath<'_, '_>) -> bool {
    let plan = path.plan;
    plan.filter.is_none()
        && plan.pushdown_predicate.is_none()
        && plan.residual_predicate.is_none()
        && plan.source_order_limit.is_none()
        && plan.source_order_offset == 0
        && plan.embedded_derived_column_rewrites.is_empty()
        && path.residual.is_none()
        && !path.finite_float_predicate
        && path.fields.len() == path.columns.len()
        && path
            .fields
            .iter()
            .zip(path.columns)
            .all(|((name, dtype), source)| {
                name == source
                    && (dtype.is_int() || crate::native_temporal::accepts_all_storage_values(dtype))
            })
        && path.steps.iter().all(|step| match step {
            Step::ProjectionKernel(_) => true,
            Step::Filter(_, predicate) => predicate.is_infallible_for_join_pushdown(true),
            Step::Project(_, expressions) => transform::column_projection(expressions),
        })
}

impl<'a> Pair<'a> {
    pub(super) fn admit(
        prepared: &PreparedVortexRelational,
        left: &'a Node,
        right: &'a Node,
        spec: &Spec,
    ) -> Option<Self> {
        if spec.kind != Kind::LeftAnti {
            return None;
        }
        let NodeKind::Join {
            left: probe,
            right: inner_build,
            spec: inner,
        } = &left.kind
        else {
            return None;
        };
        if inner.kind != Kind::LeftSemi {
            return None;
        }
        spec.ordered_witnesses(&left.fields)?;
        inner.ordered_witnesses(&probe.fields)?;
        let outer = ScanPath::build(prepared, right, &[])?;
        let inner_path = ScanPath::build(prepared, inner_build, &[])?;
        match (outer.source, inner_path.source) {
            (ScanSource::File(a), ScanSource::File(b)) if a == b => {}
            (ScanSource::Batch { index: a, .. }, ScanSource::Batch { index: b, .. })
                if a == b && !prepared.batch_sources.get(*a)?.external() => {}
            _ => return None,
        }
        if !simple(&outer)
            || !simple(&inner_path)
            || !inner_path
                .fields
                .iter()
                .all(|field| outer.fields.contains(field))
        {
            return None;
        }
        Some(Self {
            probe,
            inner,
            scan: outer,
            other: inner_path,
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn run(
        mut self,
        prepared: &PreparedVortexRelational,
        mut outer: Join<'_>,
        left: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
        #[cfg(test)] outer_cost: join_cost::Node,
    ) -> Result<()> {
        #[cfg(test)]
        let build_cost = outer_cost.scope(JoinPhase::BuildInput);
        #[cfg(test)]
        let inner_cost = join_cost::node("left_semi", self.inner.right_keys.len(), false, true);
        let mut inner = Join::bound(self.inner, &self.probe.fields, context.memory())?;
        // Move the original branch transforms behind the common scan. It
        // must deliver the complete source before either filter can run.
        let steps = std::mem::take(&mut self.scan.steps);
        native_pipeline::record_operator(metrics)?;
        scan::run(
            &self.scan,
            prepared,
            context,
            metrics,
            batch_rows,
            &mut |array| {
                source_path::apply(
                    steps.iter().rev().copied(),
                    array.clone(),
                    context,
                    &mut |batch| {
                        #[cfg(test)]
                        outer_cost.input(true, batch.len());
                        #[cfg(test)]
                        let _scope = outer_cost.scope(JoinPhase::BuildState);
                        outer.build(batch, context, batch_rows)
                    },
                )?;
                source_path::apply(
                    self.other.steps.iter().rev().copied(),
                    array,
                    context,
                    &mut |batch| {
                        #[cfg(test)]
                        inner_cost.input(true, batch.len());
                        #[cfg(test)]
                        let _scope = inner_cost.scope(JoinPhase::BuildState);
                        inner.build(batch, context, batch_rows)
                    },
                )
            },
        )?;
        self.scan.steps = steps;
        self.scan.finish(metrics)?;
        self.other.finish(metrics)?;
        #[cfg(test)]
        drop(build_cost);
        outer.finish_build(Some(&left.fields), context)?;
        inner.finish_build(Some(&self.probe.fields), context)?;
        // The anti join necessarily keeps missing probes. No positive
        // membership filter is valid for it. The inner join owns the
        // ordinary probe filter, worker admission and output ordering.
        native_pipeline::record_operator(metrics)?;
        prepared.probe_join(
            self.probe,
            inner,
            Vec::new(),
            context,
            metrics,
            batch_rows,
            None,
            &mut |batch| {
                #[cfg(test)]
                outer_cost.input(false, batch.len());
                #[cfg(test)]
                let _scope = outer_cost.scope(JoinPhase::ProbeMatch);
                outer
                    .consume(batch, context, batch_rows, consume)
                    .map(|_| ())
            },
            #[cfg(test)]
            inner_cost,
        )?;
        outer.finish(context, batch_rows, consume)?;
        context.record_native_join_work(&outer.join_work()?)
    }
}
