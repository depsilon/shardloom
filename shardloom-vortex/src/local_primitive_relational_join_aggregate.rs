//! A chain of exact matches can feed its existing aggregate. A unique
//! build lends both sides, including nullable positions at the last stage.
//! A semi or anti join lends only probe rows.
//! Physical or uniqueness declines reuse every completed build.

use super::join_probe::ProbeValidation;
use super::source_path::{self, FactProbeFilterTarget, fact_probe_filter_target};
use super::{Metrics, Node, NodeKind, PipelineKind, PreparedVortexRelational, transform};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec,
        native_relational_aggregate::{Aggregate, Function, Program, Spec as AggregateSpec},
        native_relational_batch::failed,
        native_relational_expression::Kind as ExpressionKind,
        native_relational_join::{Join, Spec},
        native_relational_matches::{Origin, Source},
        native_relational_probe_filter::ProbeRuntimeFilter,
    },
    relational_query::VortexRelationalSide as Side,
    resident_session::NativeExecutionContext,
};
use shardloom_core::{
    Result,
    native_join_work::{NativeJoinAggregateWork, NativeJoinWork},
};
use std::sync::Arc;
use vortex::array::{
    ArrayRef,
    dtype::{DType, Nullability, PType},
};

#[path = "local_primitive_relational_join_aggregate_probe.rs"]
mod probe;
use probe::{Probe, Reduction};

struct Stage<'a> {
    node: &'a Node,
    right: &'a Node,
    spec: &'a Spec,
    probe: ReservedVec<Origin>,
    validation: ReservedVec<Origin>,
}

pub(super) struct Plan<'a> {
    input: &'a Node,
    fact: &'a Node,
    stages: ReservedVec<Stage<'a>>,
    groups: ReservedVec<Origin>,
    measures: ReservedVec<Option<Origin>>,
}

struct Sealed<'a> {
    joins: ReservedVec<Join<'a>>,
    dimensions: ReservedVec<Source>,
    filters: Vec<ProbeRuntimeFilter>,
    work: NativeJoinAggregateWork,
    direct: bool,
}

/// A serial probe retains the completed builds through the unmatched
/// tail. It uses the same position reduction and page contract as workers.
struct Local<'a> {
    stages: ReservedVec<Stage<'a>>,
    joins: ReservedVec<Join<'a>>,
    fact: &'a Node,
    input: &'a Node,
    reduction: Option<Reduction>,
    work: NativeJoinAggregateWork,
    count_partial: bool,
}

impl Local<'_> {
    fn consume(
        &mut self,
        array: ArrayRef,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let array = if let Some(reduction) = &self.reduction {
            let Some(array) = reduction.consume(
                (&self.fact.fields, array),
                Probe::local(&self.stages.values, &mut self.joins.values)?,
                aggregate,
                context,
                batch_rows,
                &mut self.work,
            )?
            else {
                return Ok(());
            };
            array
        } else {
            array
        };
        self.work.merge(NativeJoinAggregateWork {
            source_batches_declined: 1,
            ..Default::default()
        })?;
        probe::ordinary_pages(
            array,
            &self.fact.fields,
            batch_rows,
            context,
            &mut |array| {
                Plan::ordinary(
                    &self.stages.values,
                    self.input,
                    &mut self.joins.values,
                    (self.fact, array),
                    context,
                    batch_rows,
                    &mut |array| {
                        aggregate.consume_batch(&array, context, batch_rows, self.count_partial)
                    },
                )
            },
        )
    }

    fn finish(
        self,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        // Only the terminal join can preserve unmatched build rows. Finish
        // even without a probe batch or after a representation decline.
        if let (Some(last), Some(join)) = (self.stages.values.last(), self.joins.values.last()) {
            join.finish(context, batch_rows, &mut |array| {
                Plan::ordinary(
                    &self.stages.values,
                    self.input,
                    &mut [],
                    (last.node, array),
                    context,
                    batch_rows,
                    &mut |array| {
                        aggregate.consume_batch(&array, context, batch_rows, self.count_partial)
                    },
                )
            })?;
        }
        for join in &self.joins.values {
            context.record_native_join_work(&join.join_work()?)?;
        }
        record_work(context, self.work)
    }
}

fn position_dtype(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::Null | DType::Bool(_) | DType::Utf8(_) | DType::Binary(_) | DType::Primitive(..)
    ) && !matches!(dtype, DType::Primitive(PType::F16, _))
}

fn position(node: &Node, name: &str) -> Option<usize> {
    node.fields.iter().position(|(field, _)| field == name)
}

impl<'a> Plan<'a> {
    pub(super) fn admit(
        input: &'a Node,
        aggregate: &AggregateSpec,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<Self>> {
        if !aggregate.admits_matches() {
            return Ok(None);
        }
        let mut stages = ReservedVec::new(context.memory())?;
        let Some((fact, origins)) = bind(input, &mut stages, true, context)? else {
            return Ok(None);
        };
        if stages.values.is_empty() {
            return Ok(None);
        }
        let mut groups = ReservedVec::new(context.memory())?;
        groups.reserve(aggregate.group_names.len())?;
        for name in aggregate.group_names.iter() {
            let Some(index) = position(input, name) else {
                return Ok(None);
            };
            // Group publication borrows flat values. Rich fields may still
            // cross their validation barrier without becoming group keys.
            if !position_dtype(&input.fields[index].1) {
                return Ok(None);
            }
            groups.values.push(origins.values[index]);
        }
        let mut measures = ReservedVec::new(context.memory())?;
        measures.reserve(aggregate.measures.len())?;
        for measure in &aggregate.measures {
            let origin = if let Some(name) = &measure.column {
                let Some(index) = position(input, name) else {
                    return Ok(None);
                };
                let origin = origins.values[index];
                let dtype = if origin.source == 0 {
                    fact.fields.get(origin.column).map(|(_, dtype)| dtype)
                } else {
                    stages
                        .values
                        .get(origin.source - 1)
                        .and_then(|stage| stage.right.fields.get(origin.column))
                        .map(|(_, dtype)| dtype)
                };
                if !dtype.is_some_and(|dtype| {
                    position_dtype(dtype)
                        && (measure.function == Function::Count
                            || matches!(dtype, DType::Primitive(..)))
                }) {
                    return Ok(None);
                }
                Some(origin)
            } else {
                None
            };
            measures.values.push(origin);
        }
        Ok(Some(Self {
            input,
            fact,
            stages,
            groups,
            measures,
        }))
    }

    fn stage_validation_infallible(
        &self,
        stage: &Stage<'_>,
        dimensions: &mut [Source],
        context: &NativeExecutionContext<'_>,
        proof: &mut ProbeValidation<'_>,
    ) -> Result<bool> {
        // The same proof covers ordinary output and matched positions.
        // A resident dimension may also validate its own held text once.
        for origin in stage.probe.values.iter().chain(&stage.validation.values) {
            if origin.source == 0 {
                if !proof.probe(origin.column) {
                    return Ok(false);
                }
                continue;
            }
            let Some((_, dtype)) = self
                .stages
                .values
                .get(origin.source - 1)
                .and_then(|stage| stage.right.fields.get(origin.column))
            else {
                return Ok(false);
            };
            if proof.build(dtype) {
                continue;
            }
            if matches!(dtype, DType::Utf8(_))
                && let Some(dim) = dimensions.get_mut(origin.source - 1)
                && dim.prove_text(origin.column, context)?
            {
                continue;
            }
            return Ok(false);
        }
        Ok(true)
    }

    fn seal(
        &self,
        prepared: &PreparedVortexRelational,
        spec: &Program,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
    ) -> Result<Sealed<'a>> {
        let mut work = NativeJoinAggregateWork {
            chains_considered: 1,
            ..Default::default()
        };
        let joins = self.build_joins(prepared, context, metrics, batch_rows)?;
        let mut dimensions = ReservedVec::new(context.memory())?;
        dimensions.reserve(joins.values.len())?;
        let mut direct = joins.values.iter().all(Join::supplies_positions);
        work.chains_declined_duplicates = u64::from(!direct);
        if direct {
            for (index, (join, stage)) in joins.values.iter().zip(&self.stages.values).enumerate() {
                // An unobserved build contributes no source or validation
                // fields. Preserve its stage number for any later mappings.
                let fields = if stage.spec.needs_build_columns() {
                    stage.right.fields.as_slice()
                } else {
                    &[]
                };
                let batches = join.right_table().batches().map(|(_, batch)| &batch.array);
                if let Some(source) =
                    Source::try_new(fields, &batches, context, |column| {
                        let origin = Origin {
                            source: index + 1,
                            column,
                        };
                        let needs_flat = self.measures.values.iter().zip(&spec.measures).any(
                            |(input, measure)| {
                                *input == Some(origin) && measure.function != Function::Count
                            },
                        );
                        if stage.spec.null_extends_build() {
                            // Keys and counts borrow nullable positions. Keep
                            // validation-only columns on their selected barrier.
                            needs_flat
                                || (!self.groups.values.contains(&origin)
                                    && !self.measures.values.contains(&Some(origin)))
                        } else {
                            batches.len() > 1 && needs_flat
                        }
                    })?
                {
                    dimensions.values.push(source);
                } else {
                    direct = false;
                    work.chains_declined_representation = 1;
                    break;
                }
            }
        }
        if !direct {
            dimensions.values.clear();
        }
        let mut fact_probe_filters = Vec::new();
        let target = fact_probe_filter_target(self.fact);
        if target != FactProbeFilterTarget::UnsupportedOrMemory {
            let mut proof = ProbeValidation::new(prepared, self.fact, target, metrics);
            for (stage_idx, (join, stage)) in
                joins.values.iter().zip(&self.stages.values).enumerate()
            {
                // Earlier stages were already verified on previous iterations.
                if stage_idx > 0
                    && !self.stage_validation_infallible(
                        &self.stages.values[stage_idx - 1],
                        &mut dimensions.values,
                        context,
                        &mut proof,
                    )?
                {
                    break;
                }
                let keys = stage
                    .probe
                    .values
                    .iter()
                    .map(|origin| &self.fact.fields[origin.column].0);
                let need_membership = !direct || target != FactProbeFilterTarget::FileOrRetained;
                let filters = join.probe_filters_for(keys, need_membership, context)?;
                if !filters.is_empty() {
                    proof.record(metrics);
                }
                fact_probe_filters.extend(filters);
            }
        }
        work.probe_filters_pushed = u64::try_from(fact_probe_filters.len()).unwrap_or(u64::MAX);
        Ok(Sealed {
            joins,
            dimensions,
            filters: fact_probe_filters,
            work,
            direct,
        })
    }

    fn probe_input<'p>(
        &self,
        prepared: &PreparedVortexRelational,
        (direct, filters): (bool, &'p [ProbeRuntimeFilter]),
        spec: &Program,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
    ) -> (source_path::Input<'a, 'p>, bool) {
        let single = direct && self.stages.values.len() == 1;
        let try_workers = single && context.cpu_lanes() > 1 && spec.merges_exact_ranges();
        let lend = single && self.stages.values[0].probe.values.iter().all(|origin| {
            origin.source == 0
                && matches!(&self.fact.fields[origin.column].1, DType::Primitive(ptype, _) if ptype.is_int())
        });
        let mut input =
            source_path::Input::resolve(prepared, self.fact, filters, try_workers || lend);
        if lend && let Some(chain) = &mut input.scan {
            chain.lend_file_batch(batch_rows, metrics, context);
        }
        (input, try_workers)
    }

    pub(super) fn run(
        self,
        prepared: &PreparedVortexRelational,
        spec: &Program,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        count_partial: bool,
    ) -> Result<Aggregate<'static>> {
        let Sealed {
            joins,
            dimensions,
            filters,
            work,
            direct,
        } = self.seal(prepared, spec, context, metrics, batch_rows)?;
        context.check_cancelled()?;
        let (input, try_workers) = self.probe_input(
            prepared,
            (direct, &filters),
            spec,
            context,
            metrics,
            batch_rows,
        );
        let reduction = Reduction {
            dimensions,
            groups: self.groups,
            measures: self.measures,
            dtype: DType::struct_(self.input.fields.clone(), Nullability::NonNullable),
        };
        if try_workers
            && let Some(chain) = &input.scan
            && let Some(admitted) = chain.admit(prepared, context, metrics)?
        {
            let shared = Arc::new(probe::Shared::new(
                self.stages,
                joins,
                (self.fact, self.input),
                reduction,
                count_partial,
                context,
            )?);
            let worker = Arc::clone(&shared);
            let mut aggregate = admitted.reduce(
                chain,
                prepared,
                context,
                metrics,
                batch_rows,
                spec,
                false, // The join may still supply unmatched rows after the scan.
                move |state, array, ctx, rows| worker.consume(state, array, ctx, rows),
            )?;
            shared.finish(&mut aggregate, context, batch_rows)?;
            record_work(context, work)?;
            return Ok(aggregate);
        }
        let mut aggregate = spec.start(context.memory())?;
        let input_rows = input
            .scan
            .as_ref()
            .map_or(batch_rows, |chain| chain.delivery_rows(batch_rows));
        let mut local = Local {
            stages: self.stages,
            joins,
            fact: self.fact,
            input: self.input,
            reduction: direct.then_some(reduction),
            work,
            count_partial,
        };
        prepared.run_input(&input, context, metrics, input_rows, None, &mut |array| {
            local.consume(array, &mut aggregate, context, batch_rows)
        })?;
        local.finish(&mut aggregate, context, batch_rows)?;
        Ok(aggregate)
    }

    fn build_joins(
        &self,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
    ) -> Result<ReservedVec<Join<'a>>> {
        // Outer build before inner build, exactly as recursive ordinary joins.
        let mut joins = ReservedVec::new(context.memory())?;
        joins.reserve(self.stages.values.len())?;
        for stage in self.stages.values.iter().rev() {
            let NodeKind::Join { left, .. } = &stage.node.kind else {
                return Err(failed("join stage requires its bound probe input"));
            };
            let mut join = Join::bound(stage.spec, &left.fields, context.memory())?;
            prepared.run(
                stage.right,
                context,
                metrics,
                batch_rows,
                None,
                &mut |array| {
                    join.build(
                        metrics.detach_join_build(array, context)?,
                        context,
                        batch_rows,
                    )
                },
            )?;
            join.finish_build(Some(&left.fields), context)?;
            joins.values.push(join);
        }
        joins.values.reverse();
        Ok(joins)
    }

    fn ordinary(
        bindings: &[Stage<'_>],
        node: &Node,
        joins: &mut [Join<'_>],
        (source, array): (&Node, ArrayRef),
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if std::ptr::eq(node, source) {
            return consume(array);
        }
        match &node.kind {
            NodeKind::Join { left, .. } => {
                let index = bindings
                    .iter()
                    .position(|stage| std::ptr::eq(stage.node, node))
                    .ok_or_else(|| failed("prepared join stage is absent"))?;
                let (before, rest) = joins.split_at_mut(index);
                Self::ordinary(
                    bindings,
                    left,
                    before,
                    (source, array),
                    context,
                    batch_rows,
                    &mut |array| {
                        rest[0]
                            .consume(array, context, batch_rows, consume)
                            .map(|_| ())
                    },
                )
            }
            NodeKind::Project { input, expressions } => Self::ordinary(
                bindings,
                input,
                joins,
                (source, array),
                context,
                batch_rows,
                &mut |array| {
                    consume(transform::project_array(
                        &node.fields,
                        expressions,
                        &array,
                        context,
                    )?)
                },
            ),
            NodeKind::Pipeline { input, stages } => Self::ordinary(
                bindings,
                input,
                joins,
                (source, array),
                context,
                batch_rows,
                &mut |mut array| {
                    for stage in stages {
                        let PipelineKind::Project(expressions) = &stage.kind else {
                            return Err(failed("direct join projection contract changed"));
                        };
                        array =
                            transform::project_array(&stage.fields, expressions, &array, context)?;
                    }
                    consume(array)
                },
            ),
            _ => Err(failed("direct join source boundary changed")),
        }
    }
}

fn record_work(context: &NativeExecutionContext<'_>, work: NativeJoinAggregateWork) -> Result<()> {
    context.record_native_join_work(&NativeJoinWork {
        direct_aggregate: work,
        ..Default::default()
    })
}

type Binding<'a> = Option<(&'a Node, ReservedVec<Origin>)>;

fn bind<'a>(
    node: &'a Node,
    stages: &mut ReservedVec<Stage<'a>>,
    terminal: bool,
    context: &NativeExecutionContext<'_>,
) -> Result<Binding<'a>> {
    match &node.kind {
        NodeKind::Join { left, right, spec }
            if spec.admits_positions() && (terminal || !spec.outer()) =>
        {
            bind_join(node, left, right, spec, stages, context)
        }
        NodeKind::Project { input, expressions } if transform::column_projection(expressions) => {
            let Some((fact, origins)) = bind(input, stages, terminal, context)? else {
                return Ok(None);
            };
            Ok(
                project_origins(&input.fields, expressions, &origins.values, context)?
                    .map(|origins| (fact, origins)),
            )
        }
        NodeKind::Pipeline {
            input,
            stages: pipeline,
        } if plain_projections(pipeline) => {
            let Some((fact, mut origins)) = bind(input, stages, terminal, context)? else {
                return Ok(None);
            };
            let mut fields = &input.fields;
            for stage in pipeline {
                let PipelineKind::Project(expressions) = &stage.kind else {
                    unreachable!();
                };
                let Some(next) = project_origins(fields, expressions, &origins.values, context)?
                else {
                    return Ok(None);
                };
                origins = next;
                fields = &stage.fields;
            }
            Ok(Some((fact, origins)))
        }
        _ => {
            let mut origins = ReservedVec::new(context.memory())?;
            origins.reserve(node.fields.len())?;
            origins
                .values
                .extend((0..node.fields.len()).map(|column| Origin { source: 0, column }));
            Ok(Some((node, origins)))
        }
    }
}

fn plain_projections(stages: &[super::PipelineStage]) -> bool {
    stages.iter().all(|stage| {
        matches!(&stage.kind, PipelineKind::Project(expressions)
            if transform::column_projection(expressions))
    })
}

fn bind_join<'a>(
    node: &'a Node,
    left: &'a Node,
    right: &'a Node,
    spec: &'a Spec,
    stages: &mut ReservedVec<Stage<'a>>,
    context: &NativeExecutionContext<'_>,
) -> Result<Binding<'a>> {
    let Some((fact, origins)) = bind(left, stages, false, context)? else {
        return Ok(None);
    };
    let mut probe = ReservedVec::new(context.memory())?;
    probe.reserve(spec.left_keys.len())?;
    for key in &spec.left_keys {
        let Some(index) = position(left, key) else {
            return Ok(None);
        };
        let origin = origins.values[index];
        // The key belongs to the left input. A joined output with the same
        // name may be an unrelated column on the right.
        if origin.source != 0 || left.fields[index].1 != fact.fields[origin.column].1 {
            return Ok(None);
        }
        probe.values.push(origin);
    }
    let source = stages.values.len() + 1;
    let mut validation = ReservedVec::new(context.memory())?;
    let mut output = ReservedVec::new(context.memory())?;
    validation.reserve(spec.columns.len())?;
    output.reserve(node.fields.len())?;
    for (index, (side, name)) in spec.columns.iter().enumerate() {
        let origin = match side {
            Side::Left => {
                let Some(index) = position(left, name) else {
                    return Ok(None);
                };
                origins.values[index]
            }
            Side::Right => {
                let Some(column) = position(right, name) else {
                    return Ok(None);
                };
                Origin { source, column }
            }
        };
        validation.values.push(origin);
        if spec.retains(index) {
            output.values.push(origin);
        }
    }
    if output.values.len() != node.fields.len() {
        return Ok(None);
    }
    stages.push(Stage {
        node,
        right,
        spec,
        probe,
        validation,
    })?;
    Ok(Some((fact, output)))
}

fn project_origins(
    fields: &[(String, DType)],
    expressions: &[crate::local_primitives::native_relational_expression::Expression],
    origins: &[Origin],
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ReservedVec<Origin>>> {
    let mut projected = ReservedVec::new(context.memory())?;
    projected.reserve(expressions.len())?;
    for expression in expressions {
        let ExpressionKind::Column(name) = &expression.kind else {
            return Ok(None);
        };
        let Some(index) = fields.iter().position(|(field, _)| field == name) else {
            return Ok(None);
        };
        projected.values.push(origins[index]);
    }
    Ok(Some(projected))
}
