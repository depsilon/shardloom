//! Streaming expression/projection/filter/range and retained native ordering.

use super::source_path::{self, Step};
use super::{
    ArrayRef, FieldNames, Metrics, NativeExecutionContext, Node, NodeKind, PipelineKind,
    PipelineStage, PreparedVortexRelational, ReservedVec, Result, StructArray, Validity, add,
    failed, native_relational_expression, native_relational_sort, vortex_error,
};

#[cfg(all(test, debug_assertions, feature = "vortex-write"))]
#[path = "local_primitive_relational_survivor_admission_tests.rs"]
mod survivor_admission_tests;

#[cfg(all(test, debug_assertions, feature = "vortex-write"))]
#[path = "local_primitive_relational_fsst_admission_tests.rs"]
mod fsst_admission_tests;

pub(super) fn column_projection(expressions: &[native_relational_expression::Expression]) -> bool {
    expressions.iter().all(|expression| {
        matches!(
            expression.kind,
            native_relational_expression::Kind::Column(_)
        )
    })
}

struct PipelineState<'a> {
    batch_rows: usize,
    ranges: ReservedVec<(usize, usize)>,
    observations: ReservedVec<(usize, super::native_relational_aggregate::Aggregate<'a>)>,
}

fn prepare_pipeline_state<'a>(
    stages: &'a [PipelineStage],
    metrics: &Metrics<'_>,
    batch_rows: usize,
    context: &NativeExecutionContext<'_>,
) -> Result<PipelineState<'a>> {
    let mut ranges = ReservedVec::new(context.memory())?;
    let batch_rows = stages
        .iter()
        .fold(batch_rows, |rows, stage| match &stage.kind {
            PipelineKind::ApplicationBatch(spec) => rows.min(spec.max_batch_rows()),
            _ => rows,
        });
    ranges.reserve(stages.len())?;
    let mut observations = ReservedVec::new(context.memory())?;
    for (index, stage) in stages.iter().enumerate() {
        if let PipelineKind::ApplicationBatch(spec) = &stage.kind {
            spec.observation(metrics, context)?;
        }
        ranges.values.push(match stage.kind {
            PipelineKind::Limit { offset, count } => (offset, count),
            _ => (0, 0),
        });
        if let PipelineKind::Observe(observation) = &stage.kind {
            observations.push((
                index,
                super::native_relational_aggregate::Aggregate::new(
                    &observation.spec,
                    context.memory(),
                )?,
            ))?;
        }
    }
    Ok(PipelineState {
        batch_rows,
        ranges,
        observations,
    })
}

impl PipelineStage {
    /// Evaluate a row-local expression with the program prepared by the binder.
    /// Stateful and effectful stages stay under the ordered pipeline owner.
    pub(super) fn apply_expression(
        &self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        Step::pipeline(self)
            .ok_or_else(|| failed("stateful pipeline stage requires ordered execution"))?
            .apply(array, context)
    }
}

impl Node {
    /// Look through exactly one terminal projection. Limits, observations
    /// and other pipeline stages must stay under their original producer.
    pub(super) fn terminal_projection(&self) -> Option<(&Self, &super::BoundExpressions)> {
        match &self.kind {
            NodeKind::Project { input, expressions } => Some((input, expressions)),
            NodeKind::Pipeline { input, stages } if stages.len() == 1 => match &stages[0].kind {
                PipelineKind::Project(expressions) => Some((input, expressions)),
                _ => None,
            },
            _ => None,
        }
    }

    /// Direct field selections preserve the producer's value-validation scope.
    pub(super) fn before_column_projections(&self) -> &Self {
        let mut node = self;
        loop {
            node = match node.semantic_kind() {
                NodeKind::Project { input, expressions } if column_projection(expressions) => input,
                NodeKind::Pipeline { input, stages } if stages.iter().all(|stage| {
                    matches!(&stage.kind, PipelineKind::Project(expressions) if column_projection(expressions))
                }) => input,
                _ => return node,
            };
        }
    }
}

impl PreparedVortexRelational {
    #[allow(clippy::too_many_arguments)]
    pub(super) fn run_transform(
        &self,
        kind: &NodeKind,
        fields: &[(String, super::DType)],
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        probe_filters: &[super::super::native_relational_probe_filter::ProbeRuntimeFilter],
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        match kind {
            NodeKind::Project { input, expressions } => {
                let child_filters = Step::Project(fields, expressions).probes(probe_filters);
                self.run_with_probe_filters(
                    input,
                    context,
                    metrics,
                    batch_rows,
                    parameter,
                    &child_filters,
                    &mut |array| consume(project_array(fields, expressions, &array, context)?),
                )
            }
            NodeKind::Filter { input, predicate } => {
                if self.try_group_filter(
                    input, predicate, context, metrics, batch_rows, parameter, consume,
                )? {
                    return Ok(());
                }
                let child_filters = Step::Filter(fields, predicate).probes(probe_filters);
                if let NodeKind::Retained(binding) = input.semantic_kind()
                    && !binding.definition.recursive()
                {
                    return self.run_retained_filtered(
                        binding,
                        Some(predicate),
                        fields,
                        context,
                        metrics,
                        batch_rows,
                        &child_filters,
                        consume,
                    );
                }
                self.run_with_probe_filters(
                    input,
                    context,
                    metrics,
                    batch_rows,
                    parameter,
                    &child_filters,
                    &mut |array| {
                        let rows = predicate.filter_rows(&array, context)?;
                        rows.for_each_batch(&array, fields, array.len().max(1), context, consume)
                    },
                )
            }
            NodeKind::Sort { .. } => {
                self.run_sort(kind, context, metrics, batch_rows, parameter, consume)
            }
            NodeKind::Limit {
                input,
                offset,
                count,
            } => {
                // Streaming sources, observations and retained relations still
                // owe completion when no output rows are requested.
                if *count == 0 && metrics.input.is_none() && !input.requires_completion() {
                    return Ok(());
                }
                let mut skip = *offset;
                let mut remaining = *count;
                self.run(
                    input,
                    context,
                    metrics,
                    batch_rows,
                    parameter,
                    &mut |array| {
                        let start = skip.min(array.len());
                        skip -= start;
                        let count = remaining.min(array.len() - start);
                        remaining -= count;
                        if count == 0 {
                            return Ok(());
                        }
                        consume(array.slice(start..start + count).map_err(vortex_error)?)
                    },
                )
            }
            _ => Err(failed("transform dispatch received another operator")),
        }
    }

    #[allow(clippy::too_many_arguments)] // Same shared runtime/callback contract as run_transform.
    pub(super) fn run_pipeline(
        &self,
        input: &Node,
        stages: &[PipelineStage],
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        probe_filters: &[super::super::native_relational_probe_filter::ProbeRuntimeFilter],
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if metrics.input.is_none()
            && !input.requires_completion()
            && !stages.iter().any(|stage| stage.kind.requires_completion())
            && stages
                .iter()
                .any(|stage| matches!(stage.kind, PipelineKind::Limit { count: 0, .. }))
        {
            return Ok(());
        }
        let child_filters = source_path::pipeline_probes(stages, probe_filters);
        let mut state = prepare_pipeline_state(stages, metrics, batch_rows, context)?;
        let rows = state.batch_rows;
        // The producing operator may consume only the first row-local filter.
        // Observations, effects and positional stages stay in source order.
        let filtered = if let Some(PipelineStage {
            kind: PipelineKind::Filter(predicate),
            ..
        }) = stages.first()
        {
            let mut deliver = |array| {
                self.execute_pipeline_stages(
                    stages, 1, array, context, metrics, &mut state, consume,
                )
            };
            if let NodeKind::Retained(binding) = input.semantic_kind()
                && !binding.definition.recursive()
            {
                self.run_retained_filtered(
                    binding,
                    Some(predicate),
                    &input.fields,
                    context,
                    metrics,
                    rows,
                    &child_filters,
                    &mut deliver,
                )?;
                true
            } else {
                self.try_group_filter(
                    input,
                    predicate,
                    context,
                    metrics,
                    rows,
                    parameter,
                    &mut deliver,
                )?
            }
        } else {
            false
        };
        if !filtered {
            self.run_with_probe_filters(
                input,
                context,
                metrics,
                rows,
                parameter,
                &child_filters,
                &mut |array| {
                    self.execute_pipeline_stages(
                        stages, 0, array, context, metrics, &mut state, consume,
                    )
                },
            )?;
        }
        for (index, aggregate) in &state.observations.values {
            if let PipelineKind::Observe(observation) = &stages[*index].kind {
                metrics.complete_observation(observation, aggregate, context)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn execute_pipeline_stages<'a>(
        &self,
        stages: &'a [PipelineStage],
        start_stage: usize,
        mut array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        state: &mut PipelineState<'a>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let mut observation_index = 0;
        for (index, stage) in stages.iter().enumerate() {
            if index < start_stage {
                if matches!(stage.kind, PipelineKind::Observe(_)) {
                    observation_index += 1;
                }
                continue;
            }
            context.check_cancelled()?;
            array = match &stage.kind {
                PipelineKind::ApplicationBatch(spec) => {
                    spec.execute(&array, &self.session, context, metrics)?
                }
                PipelineKind::Project(_) | PipelineKind::Filter(_) => {
                    let Some(selected) = stage.apply_expression(&array, context)? else {
                        return Ok(());
                    };
                    selected
                }
                PipelineKind::Limit { .. } => {
                    let (skip, remaining) = &mut state.ranges.values[index];
                    let start = (*skip).min(array.len());
                    *skip -= start;
                    let count = (*remaining).min(array.len() - start);
                    *remaining -= count;
                    if count == 0 {
                        return Ok(());
                    }
                    array.slice(start..start + count).map_err(vortex_error)?
                }
                PipelineKind::Observe(observation) => {
                    let projected = observation
                        .projection
                        .as_ref()
                        .map(|(fields, expressions)| {
                            project_array(fields, expressions, &array, context)
                        })
                        .transpose()?;
                    state.observations.values[observation_index].1.consume(
                        projected.as_ref().unwrap_or(&array),
                        context,
                        state.batch_rows,
                    )?;
                    observation_index += 1;
                    array
                }
            };
        }
        consume(array)
    }

    fn run_ordered_input(
        &self,
        input: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        build: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        if parameter.is_none()
            && super::scan_parallel::try_ordered_scan(
                self, input, context, metrics, batch_rows, build,
            )?
        {
            return Ok(());
        }
        self.run(input, context, metrics, batch_rows, parameter, build)
    }

    /// One admission and ordered reduction for full rows or keys with source positions.
    pub(super) fn build_prefix(
        &self,
        input: &Node,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        sort: &mut native_relational_sort::StreamingPrefix<'_>,
    ) -> Result<()> {
        let input_rows = if parameter.is_none() && batch_rows == super::BATCH_ROWS {
            sort.admit_scan_batch(
                batch_rows,
                prefix_input_rows(input, metrics, batch_rows),
                context,
            )
        } else {
            batch_rows
        };
        if parameter.is_none()
            && super::scan_parallel::try_prefix(self, input, context, metrics, input_rows, sort)?
        {
            return Ok(());
        }
        // Unproven types or insufficient range headroom keep one retention owner.
        let mut build = |array| metrics.ordering.build_ordering_prefix(sort, array, context);
        self.run_ordered_input(input, context, metrics, input_rows, parameter, &mut build)
    }

    fn run_sort(
        &self,
        kind: &NodeKind,
        context: &NativeExecutionContext<'_>,
        metrics: &Metrics<'_>,
        batch_rows: usize,
        parameter: Option<&ArrayRef>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let NodeKind::Sort {
            input,
            spec,
            output_prefix,
        } = kind
        else {
            return Err(failed("sort dispatch received another operator"));
        };
        #[cfg(feature = "vortex-write")]
        if let Some(spill) = &metrics.spill {
            let mut sort = super::super::native_relational_spill::Ordering::new(
                spec, spill, batch_rows, context,
            )?;
            self.run(
                input,
                context,
                metrics,
                batch_rows,
                parameter,
                &mut |array| {
                    sort.build(
                        metrics.detach_ordering_input(array, &spec.unobserved_fields, context)?,
                        context,
                    )
                },
            )?;
            return sort.finish(context, batch_rows, consume);
        }
        if spec.unobserved_fields.is_empty()
            && self.run_ranked_sort(kind, context, metrics, batch_rows, parameter, consume)?
        {
            return Ok(());
        }
        if output_prefix.is_some()
            && (metrics.input.is_some() || prepared_prefix_input(self, input, spec))
            && let Some(mut sort) =
                native_relational_sort::StreamingPrefix::try_new(spec, *output_prefix, context)?
        {
            self.build_prefix(input, context, metrics, batch_rows, parameter, &mut sort)?;
            return sort.finish(context, batch_rows, consume);
        }
        let mut sort = native_relational_sort::Sort::new(spec, context.memory())?;
        let mut build = |array| {
            sort.build(
                metrics.detach_ordering_input(array, &spec.unobserved_fields, context)?,
                context,
            )
        };
        // A pushed filter may leave very few rows for a blocking sort.
        // Keep a single ordered owner of those rows. The same reader grant
        // as a bounded prefix can evaluate the predicate on disjoint ranges.
        let filtered = matches!(
            input.before_column_projections().semantic_kind(),
            NodeKind::Scan { plan, residual: None, .. }
                if plan.filter.is_some() && plan.residual_predicate.is_none()
        );
        if filtered {
            self.run_ordered_input(input, context, metrics, batch_rows, parameter, &mut build)?;
        } else {
            self.run(input, context, metrics, batch_rows, parameter, &mut build)?;
        }
        sort.finish_with_grant(
            context,
            batch_rows,
            *output_prefix,
            metrics.input.is_some(),
            Some(super::super::native_relational_order::Grant {
                session: &self.session,
                operator_workers: &metrics.operator_workers,
            }),
            consume,
        )
    }
}

impl Metrics<'_> {
    fn detach_ordering_input(
        &self,
        array: ArrayRef,
        unobserved_fields: &[usize],
        context: &NativeExecutionContext<'_>,
    ) -> Result<ArrayRef> {
        if self.input.is_none() {
            return super::super::native_payload::compact_retained_record(array, context);
        }
        let detached = super::super::native_payload::detach_with_unobserved_fields(
            &array,
            unobserved_fields,
            context,
        )?;
        self.ordering
            .record_ordering_copy(array.len(), detached.nbytes())?;
        Ok(detached)
    }
}

impl super::OrderingMetrics {
    pub(super) fn build_ordering_prefix(
        &self,
        sort: &mut native_relational_sort::StreamingPrefix<'_>,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<()> {
        let rows = array.len() as u64;
        let copied = sort.build(array, context)?;
        add(&self.prefix_batches, 1)?;
        add(&self.prefix_rows_validated, rows)?;
        self.record_prefix_copy(&copied)
    }

    pub(super) fn record_prefix_copy(
        &self,
        copied: &native_relational_sort::CopyReport,
    ) -> Result<()> {
        if copied.rows != 0 || copied.buffer_bytes != 0 {
            self.record_ordering_copy(copied.rows, copied.buffer_bytes)?;
        }
        self.prefix_peak_retained_buffer_bytes.set(
            self.prefix_peak_retained_buffer_bytes
                .get()
                .max(copied.retained_buffer_bytes),
        );
        Ok(())
    }

    pub(super) fn merge(&self, partial: &Self) -> Result<()> {
        add(&self.batches_detached, partial.batches_detached.get())?;
        add(&self.rows_detached, partial.rows_detached.get())?;
        add(
            &self.payload_buffer_bytes_copied,
            partial.payload_buffer_bytes_copied.get(),
        )?;
        add(&self.prefix_batches, partial.prefix_batches.get())?;
        add(
            &self.prefix_rows_validated,
            partial.prefix_rows_validated.get(),
        )?;
        self.prefix_peak_retained_buffer_bytes.set(
            self.prefix_peak_retained_buffer_bytes
                .get()
                .max(partial.prefix_peak_retained_buffer_bytes.get()),
        );
        Ok(())
    }

    pub(super) fn record_ordering_copy(&self, rows: usize, buffer_bytes: u64) -> Result<()> {
        add(&self.batches_detached, 1)?;
        add(&self.rows_detached, rows as u64)?;
        add(&self.payload_buffer_bytes_copied, buffer_bytes)
    }
}

fn prefix_input_rows(input: &Node, metrics: &Metrics<'_>, batch_rows: usize) -> usize {
    let NodeKind::Scan {
        source,
        predicate: None,
        residual: None,
        plan,
        ..
    } = input.before_column_projections().semantic_kind()
    else {
        return batch_rows;
    };
    // A provider batch is already bounded and held until its callback
    // returns. File delivery and result batching have independent limits.
    match source {
        super::ScanSource::File(_) => super::scan::scan_batch_rows(metrics, batch_rows),
        super::ScanSource::Batch { .. }
            if plan.source_order_limit.is_none() && plan.source_order_offset == 0 =>
        {
            super::scan::SCAN_ROWS
        }
        _ => batch_rows,
    }
}

fn prepared_prefix_input(
    prepared: &PreparedVortexRelational,
    input: &Node,
    spec: &native_relational_sort::Spec,
) -> bool {
    let origin = input.before_column_projections().semantic_kind();
    // The completed producers have validated every emitted payload.
    if matches!(
        origin,
        NodeKind::Window { .. } | NodeKind::Aggregate { .. } | NodeKind::Join { .. }
    ) {
        return true;
    }

    // Leave all expressions and filters below the sort. A later input row
    // can fail even when it cannot win. Only change payload validation order
    // for a row-local file path when the output has no fallible conversions.
    let direct = matches!(
        origin,
        NodeKind::Scan {
            source: super::ScanSource::File(_),
            ..
        }
    );
    let infallible = spec.fields.iter().all(|(_, dtype)| {
        super::super::native_relational_probe_filter::is_infallible_key_dtype(dtype)
            || crate::native_temporal::accepts_all_storage_values(dtype)
    });
    if !(direct || infallible && source_path::is_file_transform(input)) {
        return false;
    }

    // Direct integer ordering already checks the complete payload on input.
    // In either case a later NULL cannot introduce a new ordering error.
    spec.keys.iter().all(|key| {
        spec.fields.iter().any(|(name, dtype)| {
            name == key.column.as_str()
                && (infallible
                    || matches!(dtype, super::DType::Primitive(ptype, _) if ptype.is_int()))
                && (key.nulls.is_some()
                    || !dtype.is_nullable()
                    || source_path::proves_no_nulls(prepared, input, name, dtype))
        })
    })
}

pub(super) fn apply_filter(
    predicate: &native_relational_expression::Expression,
    fields: &[(String, super::DType)],
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    let rows = predicate.filter_rows(array, context)?;
    rows.for_each_batch(array, fields, array.len().max(1), context, consume)
}

pub(super) fn filter_array(
    predicate: &native_relational_expression::Expression,
    fields: &[(String, super::DType)],
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<ArrayRef>> {
    let mut selected = None;
    // Selection cannot produce more rows than this input. Use one native
    // selection batch, preserving its ownership.
    apply_filter(predicate, fields, array, context, &mut |batch| {
        if selected.replace(batch).is_some() {
            return Err(failed("streaming selection exceeded its input batch"));
        }
        Ok(())
    })?;
    Ok(selected)
}

/// A terminal projection may lend one conditional expression to the
/// grouped consumer. Keep its complete declaration for pages that decline.
pub(super) struct AggregateProjection {
    projection: super::BoundProjection,
    rule: super::native_relational_aggregate::Conditional,
}

impl AggregateProjection {
    pub(super) fn bind<'a>(
        input: &'a Node,
        program: &super::native_relational_aggregate::Program,
    ) -> (&'a Node, Option<std::sync::Arc<Self>>) {
        if let Some((source, expressions)) = input.terminal_projection()
            && matches!(
                &source.kind,
                NodeKind::Scan { .. } | NodeKind::FileKernel(_)
            )
            && matches!(source.semantic_kind(), NodeKind::Scan { .. })
            && let Some(rule) = super::native_relational_aggregate::Conditional::bind(
                program,
                &input.fields,
                expressions,
            )
        {
            return (
                source,
                Some(std::sync::Arc::new(Self {
                    projection: (input.fields.clone(), expressions.clone()),
                    rule,
                })),
            );
        }
        (input, None)
    }

    pub(super) fn consume(
        &self,
        aggregate: &mut super::native_relational_aggregate::Aggregate<'_>,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
        batch_rows: usize,
    ) -> Result<()> {
        let (fields, expressions) = &self.projection;
        self.rule
            .consume(aggregate, expressions, array, context, batch_rows, || {
                project_array(fields, expressions, array, context)
            })
    }
}

pub(super) fn project_array(
    fields: &[(String, super::DType)],
    expressions: &[native_relational_expression::Expression],
    array: &ArrayRef,
    context: &NativeExecutionContext<'_>,
) -> Result<ArrayRef> {
    let mut columns = ReservedVec::new(context.memory())?;
    columns.reserve(expressions.len())?;
    for expression in expressions {
        columns
            .values
            .push(expression.evaluate_reusing(array, context, &columns.values)?);
    }
    let (columns, _ownership) = columns.into_parts();
    let output = StructArray::try_new(
        fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect::<FieldNames>(),
        columns,
        array.len(),
        Validity::NonNullable,
    )
    .map_err(vortex_error)?;
    Ok(vortex::array::IntoArray::into_array(output))
}
