//! A pure inner dimension chain can feed exact matches to its existing
//! aggregate. Physical or uniqueness declines reuse every completed build.

use super::source_path::{FactProbeFilterTarget, fact_probe_filter_target};
use super::{Metrics, Node, NodeKind, PipelineKind, PreparedVortexRelational, transform};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec,
        native_relational_aggregate::{Aggregate, Spec as AggregateSpec},
        native_relational_batch::{Batch, failed},
        native_relational_expression::Kind as ExpressionKind,
        native_relational_join::{Join, Spec},
        native_relational_matches::{Frame, Input, Origin, ProbeRows, Source},
    },
    relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side},
    resident_session::NativeExecutionContext,
};
use shardloom_core::{
    Result,
    native_join_work::{NativeJoinAggregateWork, NativeJoinWork},
};
use vortex::array::{
    ArrayRef,
    dtype::{DType, Nullability, PType},
};

struct ProbeValidation {
    detached_build: bool,
    typed_fact: bool,
    used_footer: bool,
}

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
        let Some((fact, origins)) = bind(input, &mut stages, context)? else {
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
            if !matches!(
                input.fields[index].1,
                DType::Null
                    | DType::Bool(_)
                    | DType::Utf8(_)
                    | DType::Binary(_)
                    | DType::Primitive(..)
            ) || matches!(input.fields[index].1, DType::Primitive(PType::F16, _))
            {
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
                if !matches!(dtype, Some(DType::Primitive(ptype, _)) if *ptype != PType::F16) {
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
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        proof: &mut ProbeValidation,
    ) -> Result<bool> {
        // Probe keys are prepared even when a projection drops them. A
        // later filter must preserve that work as well as the values the
        // first join would have emitted or checked at its match barrier.
        for origin in stage.probe.values.iter().chain(&stage.validation.values) {
            let source = if origin.source == 0 {
                self.fact
            } else {
                let Some(dim) = self.stages.values.get(origin.source - 1) else {
                    return Ok(false);
                };
                dim.right
            };
            let Some((name, dtype)) = source.fields.get(origin.column) else {
                return Ok(false);
            };
            if super::super::native_relational_probe_filter::is_infallible_payload_dtype(dtype) {
                continue;
            }
            // A detached build has already passed complete payload validation.
            // A resident dimension may prove its own text. The fact input has
            // not been read yet and cannot borrow either proof.
            if origin.source != 0 {
                if matches!(dtype, DType::Utf8(_)) {
                    if proof.detached_build {
                        continue;
                    }
                    if let Some(dim) = dimensions.get_mut(origin.source - 1)
                        && dim.prove_text(origin.column, context)?
                    {
                        continue;
                    }
                }
                return Ok(false);
            }
            // Only the bound private reader supplies validated text batches.
            // Its physical projection and sparse reads remain subject to the
            // reader's own schema and payload checks. A caller or a held
            // native file can still contain unchecked text.
            if proof.typed_fact && matches!(dtype, DType::Utf8(_)) {
                continue;
            }
            // A later membership filter can omit earlier matches. Preserve
            // their validation unless the exact fact file proves every
            // non-null value finite.
            if matches!(dtype, DType::Primitive(PType::F32 | PType::F64, _))
                && let NodeKind::Scan {
                    source: super::ScanSource::File(index),
                    columns,
                    residual: None,
                    ..
                } = source.semantic_kind()
                && columns.get(origin.column) == Some(name)
                && let Some(file) = prepared.sources.get(*index)
                && super::provider::validated_payload(file.file(), name, dtype)
            {
                proof.used_footer = true;
                continue;
            }
            return Ok(false);
        }
        Ok(true)
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn run(
        &self,
        prepared: &PreparedVortexRelational,
        aggregate: &mut Aggregate<'_>,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        count_partial: bool,
    ) -> Result<()> {
        let mut work = NativeJoinAggregateWork {
            chains_considered: 1,
            ..Default::default()
        };
        let mut joins = self.build_joins(prepared, context, metrics, batch_rows)?;
        let mut dimensions = ReservedVec::new(context.memory())?;
        dimensions.reserve(joins.values.len())?;
        let mut direct = joins.values.iter().all(Join::unique_inner);
        work.chains_declined_duplicates = u64::from(!direct);
        if direct {
            for (index, (join, stage)) in joins.values.iter().zip(&self.stages.values).enumerate() {
                if let Some(source) = Source::try_new(
                    &stage.right.fields,
                    &join.right_table().batches().map(|(_, batch)| &batch.array),
                    context,
                    |column| {
                        self.measures.values.contains(&Some(Origin {
                            source: index + 1,
                            column,
                        }))
                    },
                )? {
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
            let mut proof = ProbeValidation {
                detached_build: metrics.detaches_join_build(),
                typed_fact: matches!(target, FactProbeFilterTarget::ColumnarBatch(index)
                    if prepared.batch_sources.get(index).is_some_and(|source| !source.external())),
                used_footer: false,
            };
            for (stage_idx, (join, stage)) in
                joins.values.iter().zip(&self.stages.values).enumerate()
            {
                // Earlier stages were already verified on previous iterations.
                if stage_idx > 0
                    && !self.stage_validation_infallible(
                        &self.stages.values[stage_idx - 1],
                        &mut dimensions.values,
                        prepared,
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
                if proof.used_footer && !filters.is_empty() {
                    metrics.pipeline.finite_join_filter.set(true);
                }
                fact_probe_filters.extend(filters);
            }
        }
        work.probe_filters_pushed = u64::try_from(fact_probe_filters.len()).unwrap_or(u64::MAX);
        let dtype = DType::struct_(self.input.fields.clone(), Nullability::NonNullable);
        prepared.run_with_probe_filters(
            self.fact,
            context,
            metrics,
            batch_rows,
            None,
            &fact_probe_filters,
            &mut |array| {
                if direct
                    && let Some(fact) = Source::try_new(
                        &self.fact.fields,
                        &std::iter::once(&array),
                        context,
                        |_| false,
                    )?
                {
                    work.merge(NativeJoinAggregateWork {
                        source_batches_direct: 1,
                        ..Default::default()
                    })?;
                    // Only the first probe owes complete key preparation.
                    // Later keys are bound by the preceding match barrier.
                    let names = self.stages.values[0]
                        .probe
                        .values
                        .iter()
                        .map(|origin| self.fact.fields[origin.column].0.as_str());
                    let keys = Batch::from_key_names(array, names, context)?;
                    self.matches(
                        0,
                        &mut joins.values,
                        &keys,
                        None,
                        &fact,
                        &dimensions.values,
                        aggregate,
                        &dtype,
                        context,
                        batch_rows,
                        &mut work,
                    )
                } else {
                    work.merge(NativeJoinAggregateWork {
                        source_batches_declined: 1,
                        ..Default::default()
                    })?;
                    self.ordinary(
                        self.input,
                        &mut joins.values,
                        array,
                        context,
                        batch_rows,
                        &mut |array| {
                            aggregate.consume_batch(&array, context, batch_rows, count_partial)
                        },
                    )
                }
            },
        )?;
        for join in &joins.values {
            context.record_native_join_work(&join.join_work()?)?;
        }
        context.record_native_join_work(&NativeJoinWork {
            direct_aggregate: work,
            ..Default::default()
        })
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
            let mut join = Join::new(stage.spec, context.memory())?;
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
            let NodeKind::Join { left, .. } = &stage.node.kind else {
                return Err(failed("join stage requires its bound probe input"));
            };
            join.finish_build(Some(&left.fields), context)?;
            joins.values.push(join);
        }
        joins.values.reverse();
        Ok(joins)
    }

    #[allow(clippy::too_many_arguments)] // Borrowed source owners and coordinates live only for this join flush.
    fn matches(
        &self,
        index: usize,
        joins: &mut [Join<'_>],
        keys: &impl ProbeRows,
        parent: Option<&Frame<'_>>,
        fact: &Source,
        dimensions: &[Source],
        aggregate: &mut Aggregate<'_>,
        dtype: &DType,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        work: &mut NativeJoinAggregateWork,
    ) -> Result<()> {
        let (join, tail) = joins
            .split_first_mut()
            .ok_or_else(|| failed("direct join stage is absent"))?;
        join.match_unique(keys, context, batch_rows, &mut |parents, right| {
            let frame = Frame::extend(parent, parents, right, context)?;
            let mut input = Input::new(
                fact,
                dimensions,
                &frame,
                if tail.is_empty() {
                    &self.groups.values
                } else {
                    &self.stages.values[index + 1].probe.values
                },
                context,
            )?;
            input.validate(
                &self.stages.values[index].validation.values,
                if tail.is_empty() {
                    &self.measures.values
                } else {
                    &[]
                },
                context,
            )?;
            let rows =
                u64::try_from(frame.len()).map_err(|_| failed("direct join row count overflow"))?;
            let columns = u64::try_from(self.stages.values[index].validation.values.len())
                .map_err(|_| failed("direct join column count overflow"))?;
            work.merge(NativeJoinAggregateWork {
                match_batches: 1,
                match_rows: rows,
                validated_cells: rows
                    .checked_mul(columns)
                    .ok_or_else(|| failed("direct join validation count overflow"))?,
                aggregate_rows: if tail.is_empty() { rows } else { 0 },
                ..Default::default()
            })?;
            if tail.is_empty() {
                aggregate.consume_matches(&input, &self.measures.values, dtype, context, batch_rows)
            } else {
                self.matches(
                    index + 1,
                    tail,
                    &input,
                    Some(&frame),
                    fact,
                    dimensions,
                    aggregate,
                    dtype,
                    context,
                    batch_rows,
                    work,
                )
            }
        })
    }

    fn ordinary(
        &self,
        node: &Node,
        joins: &mut [Join<'_>],
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if std::ptr::eq(node, self.fact) {
            return consume(array);
        }
        match &node.kind {
            NodeKind::Join { left, .. } => {
                let index = self
                    .stages
                    .values
                    .iter()
                    .position(|stage| std::ptr::eq(stage.node, node))
                    .ok_or_else(|| failed("prepared join stage is absent"))?;
                let (before, rest) = joins.split_at_mut(index);
                self.ordinary(left, before, array, context, batch_rows, &mut |array| {
                    rest[0]
                        .consume(array, context, batch_rows, consume)
                        .map(|_| ())
                })
            }
            NodeKind::Project { input, expressions } => {
                self.ordinary(input, joins, array, context, batch_rows, &mut |array| {
                    consume(transform::project_array(
                        &node.fields,
                        expressions,
                        &array,
                        context,
                    )?)
                })
            }
            NodeKind::Pipeline { input, stages } => self.ordinary(
                input,
                joins,
                array,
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

type Binding<'a> = Option<(&'a Node, ReservedVec<Origin>)>;

fn bind<'a>(
    node: &'a Node,
    stages: &mut ReservedVec<Stage<'a>>,
    context: &NativeExecutionContext<'_>,
) -> Result<Binding<'a>> {
    match &node.kind {
        NodeKind::Join { left, right, spec } if plain_inner(spec) => {
            bind_join(node, left, right, spec, stages, context)
        }
        NodeKind::Project { input, expressions } if transform::column_projection(expressions) => {
            let Some((fact, origins)) = bind(input, stages, context)? else {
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
            let Some((fact, mut origins)) = bind(input, stages, context)? else {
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

fn plain_inner(spec: &Spec) -> bool {
    spec.kind == Kind::Inner
        && spec.asof.is_none()
        && spec.condition.is_none()
        && !spec.left_keys.is_empty()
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
    let Some((fact, origins)) = bind(left, stages, context)? else {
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
