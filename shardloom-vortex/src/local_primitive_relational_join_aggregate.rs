//! A chain of exact matches can feed its existing aggregate. Inner and
//! terminal outer joins preserve multiplicity. A semi or anti join lends
//! only probe rows. Representation declines reuse every completed build.

use super::join_probe::ProbeValidation;
use super::source_path::{self, FactProbeFilterTarget, fact_probe_filter_target};
use super::{Metrics, Node, NodeKind, PipelineKind, PreparedVortexRelational, transform};
use crate::{
    local_primitives::{
        native_capacity::ReservedVec,
        native_relational_aggregate::{Aggregate, Function, Program, Spec as AggregateSpec},
        native_relational_batch::failed,
        native_relational_expression::Kind as ExpressionKind,
        native_relational_join::{CountTarget, Join, Spec},
        native_relational_matches::{MeasureInput, Measures, Origin, Source},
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

#[path = "local_primitive_relational_join_measure_bind.rs"]
mod measure_bind;

#[path = "local_primitive_relational_join_weighted.rs"]
mod weighted;
pub(super) use weighted::weighted_join;

#[path = "local_primitive_relational_join_aggregate_probe.rs"]
mod probe;
pub(super) use probe::Execution as Probe;
use probe::{Execution, Reduction};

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
    measures: Measures,
}

struct Sealed<'a> {
    joins: ReservedVec<Join<'a>>,
    dimensions: ReservedVec<Source>,
    filters: Vec<ProbeRuntimeFilter>,
    work: NativeJoinAggregateWork,
    direct: bool,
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
        let (source, projection) = measure_bind::terminal(input);
        let Some((fact, origins)) = bind(source, &mut stages, true, context)? else {
            return Ok(None);
        };
        if stages.values.is_empty() {
            return Ok(None);
        }
        let Some(measure_bind::Inputs { groups, measures }) = measure_bind::bind(
            input,
            source,
            projection,
            &origins.values,
            aggregate,
            context,
        )?
        else {
            return Ok(None);
        };
        Ok(Some(Self {
            input,
            fact,
            stages,
            groups,
            measures,
        }))
    }

    /// A left join with only the probe key as its grouping axis preserves
    /// every probe. Its required integer payloads cannot fail validation.
    /// The physical build key determines the weight. An outer output's
    /// nullable type does not prove that the original build value is present.
    fn count_target(&self, spec: &Program) -> Option<CountTarget> {
        use crate::relational_query::VortexRelationalJoinKind as Kind;
        let ([stage], [group], [measure], [slot]) = (
            &self.stages.values[..],
            &self.groups.values[..],
            &spec.measures[..],
            &self.measures.slots.values[..],
        ) else {
            return None;
        };
        let [build] = &stage.spec.right_keys[..] else {
            return None;
        };
        let build_key = position(stage.right, build)?;
        let signed = |dtype: &DType| matches!(dtype, DType::Primitive(p, _) if p.is_signed_int());
        let valid = |column: &Origin| match column.source {
            0 => column == group,
            1 => {
                signed(&stage.right.fields[column.column].1)
                    && (column.column == build_key
                        || matches!(slot, MeasureInput::Column(counted) if counted == column))
            }
            _ => false,
        };
        if stage.spec.kind != Kind::Left
            || !stage.spec.admits_count_condition()
            || group.source != 0
            || stage.probe.values.as_slice() != [*group]
            || !signed(&self.fact.fields[group.column].1)
            || !matches!(&spec.groups[..], [(_, dtype)] if *dtype == self.fact.fields[group.column].1)
            || !signed(&stage.right.fields[build_key].1)
            || measure.function != Function::Count
            || !self.measures.calculations.values.is_empty()
            || !stage.validation.values.iter().all(valid)
        {
            return None;
        }
        match slot {
            MeasureInput::All => Some(CountTarget::All),
            MeasureInput::Column(origin) if origin == group => Some(CountTarget::ProbeKey),
            MeasureInput::Column(Origin { source: 1, column })
                if *column == build_key || !stage.right.fields[*column].1.is_nullable() =>
            {
                Some(CountTarget::Build)
            }
            _ => None,
        }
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
        let (joins, prepared_filters) = self.build_joins(
            prepared,
            context,
            metrics,
            batch_rows,
            self.count_target(spec),
        )?;
        let mut dimensions = ReservedVec::new(context.memory())?;
        dimensions.reserve(joins.values.len())?;
        let mut direct = joins
            .values
            .iter()
            .all(|join| join.count_bound().is_some() || join.supplies_positions());
        work.chains_declined_duplicates = u64::from(!direct);
        if direct {
            for (index, (join, stage)) in joins.values.iter().zip(&self.stages.values).enumerate() {
                if join.count_bound().is_some() {
                    // The compact build has no payload or representation
                    // decline. Only the single grouped consumer can own it.
                    continue;
                }
                // An unobserved build contributes no source or validation
                // fields. Preserve its stage number for any later mappings.
                let fields = if stage.spec.needs_build_columns() {
                    stage.right.fields.as_slice()
                } else {
                    &[]
                };
                let multiple = join.right_table().batches().len() > 1;
                if let Some(source) = Source::try_build(fields, join, context, |column| {
                    let origin = Origin {
                        source: index + 1,
                        column,
                    };
                    let needs_flat = self.measures.slots.values.iter().zip(&spec.measures).any(
                        |(input, measure)| {
                            matches!(input, MeasureInput::Column(column) if *column == origin)
                                && measure.function != Function::Count
                        },
                    );
                    if stage.spec.null_extends_build() {
                        // Keys and counts borrow nullable positions. Keep
                        // validation-only columns on their selected barrier.
                        needs_flat
                            || (!self.groups.values.contains(&origin)
                                && !self.measures.required.values.contains(&origin))
                    } else {
                        multiple && needs_flat
                    }
                })? {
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
        let mut sealed = Sealed {
            joins,
            dimensions,
            filters: Vec::new(),
            work,
            direct,
        };
        self.bind_fact_filters(&mut sealed, prepared_filters, prepared, context, metrics)?;
        Ok(sealed)
    }

    fn bind_fact_filters(
        &self,
        sealed: &mut Sealed<'_>,
        mut prepared_filters: Vec<ProbeRuntimeFilter>,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
    ) -> Result<()> {
        let target = fact_probe_filter_target(self.fact);
        if target != FactProbeFilterTarget::UnsupportedOrMemory {
            let mut proof = ProbeValidation::new(prepared, self.fact, target, metrics);
            for (stage_idx, (join, stage)) in sealed
                .joins
                .values
                .iter()
                .zip(&self.stages.values)
                .enumerate()
            {
                // A key supplied by a previous build is in that build's
                // row space. Its filter cannot be attached to the fact scan.
                if stage.probe.values.iter().any(|key| key.source != 0) {
                    break;
                }
                // Earlier stages were already verified on previous iterations.
                if stage_idx > 0
                    && !self.stage_validation_infallible(
                        &self.stages.values[stage_idx - 1],
                        &mut sealed.dimensions.values,
                        context,
                        &mut proof,
                    )?
                {
                    break;
                }
                let need_membership =
                    !sealed.direct || target != FactProbeFilterTarget::FileOrRetained;
                let filters = if stage_idx == 0 && !prepared_filters.is_empty() {
                    // The earlier stage lent this summary to the adjacent
                    // build. Its predicate is still bound to this exact fact.
                    if !need_membership {
                        prepared_filters.retain_mut(|filter| {
                            filter.membership = None;
                            filter.empty_build || filter.key_predicate.is_some()
                        });
                    }
                    std::mem::take(&mut prepared_filters)
                } else {
                    let keys = stage
                        .probe
                        .values
                        .iter()
                        .map(|origin| &self.fact.fields[origin.column].0);
                    join.probe_filters_for(keys, need_membership, context)?
                };
                if !filters.is_empty() {
                    proof.record(metrics);
                }
                sealed.filters.extend(filters);
            }
        }
        sealed.work.probe_filters_pushed = u64::try_from(sealed.filters.len()).unwrap_or(u64::MAX);
        Ok(())
    }

    fn probe_input<'p>(
        &self,
        prepared: &PreparedVortexRelational,
        (direct, filters): (bool, &'p [ProbeRuntimeFilter]),
        spec: &Program,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> (source_path::Input<'a, 'p>, bool) {
        // A position decline still has a sealed join and ordinary page
        // consumer. Match bounds and reduction admission apply to both.
        let try_workers = context.cpu_lanes() > 1 && spec.merges_exact_ranges();
        let lend = direct && self.stages.values[0].probe.values.iter().all(|origin| {
            origin.source == 0
                && matches!(&self.fact.fields[origin.column].1, DType::Primitive(ptype, _) if ptype.is_int())
        });
        let mut input =
            source_path::Input::resolve(prepared, self.fact, filters, try_workers || lend);
        if lend && let Some(chain) = &mut input.scan {
            chain.lend_file_batch(batch_rows, context);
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
            mut work,
            direct,
        } = self.seal(prepared, spec, context, metrics, batch_rows)?;
        context.check_cancelled()?;
        let (input, try_workers) =
            self.probe_input(prepared, (direct, &filters), spec, context, batch_rows);
        let reduction = Reduction {
            products: None,
            page: None,
            dimensions,
            groups: self.groups,
            measures: self.measures,
            dtype: DType::struct_(self.input.fields.clone(), Nullability::NonNullable),
        };
        // Serial and worker ranges use the same immutable indexes, selection
        // contracts, projection programs, and terminal build completion.
        let execution = Execution::new(
            self.stages,
            joins,
            (self.fact, self.input),
            direct.then_some(reduction),
            count_partial,
            context,
        )?;
        if try_workers
            && let Some(chain) = &input.scan
            && let Some(admitted) = chain.admit_reduction(prepared, context, metrics, spec)?
            && execution.bounded_matches(admitted.source_rows())
        {
            let aggregate = execution.reduce(
                chain, admitted, prepared, spec, context, metrics, batch_rows,
            )?;
            record_work(context, work)?;
            return Ok(aggregate);
        }
        let mut aggregate = spec.start(context.memory())?;
        let input_rows = input
            .scan
            .as_ref()
            .map_or(batch_rows, |chain| chain.delivery_rows(batch_rows));
        prepared.run_input(&input, context, metrics, input_rows, None, &mut |array| {
            execution.consume(&mut aggregate, array, context, batch_rows, &mut work)
        })?;
        execution.finish(&mut aggregate, context, batch_rows)?;
        record_work(context, work)?;
        Ok(aggregate)
    }

    fn build_joins(
        &self,
        prepared: &PreparedVortexRelational,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        target: Option<CountTarget>,
    ) -> Result<(ReservedVec<Join<'a>>, Vec<ProbeRuntimeFilter>)> {
        let execution = super::join_stage::Execution {
            prepared,
            context,
            metrics,
            batch_rows,
            parameter: None,
        };
        // Consume each admitted stage once. A scheduled inner build
        // replaces exactly the next stage, even if its filter declined.
        let mut prepared_filters = Vec::new();
        let mut joins = ReservedVec::with_capacity(context.memory(), self.stages.values.len())?;
        let mut stages = self.stages.values.iter().rev();
        while let Some(stage) = stages.next() {
            let NodeKind::Join { left, .. } = &stage.node.kind else {
                return Err(failed("join stage requires its bound probe input"));
            };
            let (current, earlier) =
                execution.prepare_positions(left, stage.right, stage.spec, target)?;
            joins.values.push(current.join);
            if let Some(inner) = earlier {
                if stages
                    .next()
                    .is_none_or(|prior| !std::ptr::eq(prior.node, left.as_ref()))
                {
                    return Err(failed(
                        "scheduled build differs from its admitted join stage",
                    ));
                }
                if stages.len() == 0 && std::ptr::eq(inner.left, self.fact) {
                    prepared_filters = inner.filters;
                }
                joins.values.push(inner.join);
            }
        }
        joins.values.reverse();
        Ok((joins, prepared_filters))
    }
}

impl Execution {
    pub(super) fn record_matches(
        &self,
        context: &NativeExecutionContext<'_>,
        work: NativeJoinAggregateWork,
    ) -> Result<()> {
        if self.position_plan {
            record_work(context, work)?;
        }
        Ok(())
    }

    /// All probes use the same worker and completion barriers. Only a
    /// position plan owes a direct-aggregation work report.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn reduce(
        self,
        chain: &source_path::ScanPath<'_, '_>,
        admitted: super::scan_parallel::Admitted<'_>,
        prepared: &PreparedVortexRelational,
        spec: &Program,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
    ) -> Result<Aggregate<'static>> {
        let shared = Arc::new(self);
        let worker = Arc::clone(&shared);
        let reduced = admitted.reduce(
            chain,
            prepared,
            context,
            metrics,
            batch_rows,
            spec,
            false, // The join may still supply unmatched rows after the scan.
            move |state, array, ctx, rows| {
                let mut work = NativeJoinAggregateWork::default();
                worker.consume(state, array, ctx, rows, &mut work)?;
                worker.record_matches(ctx, work)
            },
        )?;
        let super::group_completion::Reduction::Single(mut aggregate) = reduced else {
            return Err(failed(
                "a join cannot finalize groups before its unmatched tail",
            ));
        };
        shared.finish(&mut aggregate, context, batch_rows)?;
        Ok(aggregate)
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
            if spec.admits_positions()
                && (terminal || (!spec.outer() && spec.condition.is_none())) =>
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
    // A later stage has only a match frame. The ordinary ON evaluator
    // requires the source batch and must run before any unmatched tail.
    if spec.condition.is_some() && !stages.values.is_empty() {
        return Ok(None);
    }
    let mut probe = ReservedVec::new(context.memory())?;
    probe.reserve(spec.left_keys.len())?;
    for key in &spec.left_keys {
        let Some(index) = position(left, key) else {
            return Ok(None);
        };
        let origin = origins.values[index];
        // The key belongs to the left input. A joined output with the same
        // name may be an unrelated column on the right.
        let source = if origin.source == 0 {
            fact
        } else {
            stages.values[origin.source - 1].right
        };
        if left.fields[index].1 != source.fields[origin.column].1
            || (origin.source != 0 && !position_dtype(&left.fields[index].1))
        {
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
