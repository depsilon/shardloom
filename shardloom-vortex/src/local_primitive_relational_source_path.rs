//! One walk from a consumer to its source. Probe facts flow towards the
//! source, and the same steps run in reverse order on the selected batches.

use super::super::BoundScanExpressions;
use std::{borrow::Cow, sync::Arc};

use super::{
    ArrayRef, BoundExpressions, BoundPredicate, DType, LocalVortexScanPlan,
    MaterializedPredicateEvaluator, Metrics, NativeExecutionContext, Node, NodeKind, PipelineKind,
    PipelineStage, PreparedVortexRelational, Result, ScanSource, add,
    native_relational_expression::Kind, native_relational_probe_filter::ProbeRuntimeFilter, scan,
    transform,
};

type Fields<'a> = &'a [(String, DType)];
type Probes<'a> = Cow<'a, [ProbeRuntimeFilter]>;

#[derive(Clone, Copy)]
pub(super) enum Step<'a> {
    ProjectionKernel(Option<&'a Arc<BoundScanExpressions>>),
    Project(Fields<'a>, &'a BoundExpressions),
    Filter(Fields<'a>, &'a BoundPredicate),
}

impl<'a> Step<'a> {
    pub(super) fn pipeline(stage: &'a PipelineStage) -> Option<Self> {
        match &stage.kind {
            PipelineKind::Project(exprs) => Some(Self::Project(&stage.fields, exprs)),
            PipelineKind::Filter(predicate) => Some(Self::Filter(&stage.fields, predicate)),
            PipelineKind::Limit { .. }
            | PipelineKind::Observe(_)
            | PipelineKind::ApplicationBatch(_) => None,
        }
    }

    fn permits_probes(self) -> bool {
        match self {
            Self::ProjectionKernel(_) => true,
            Self::Project(_, exprs) => transform::column_projection(exprs),
            Self::Filter(_, predicate) => predicate.is_infallible_for_join_pushdown(true),
        }
    }

    pub(super) fn apply(
        self,
        array: &ArrayRef,
        context: &NativeExecutionContext<'_>,
    ) -> Result<Option<ArrayRef>> {
        match self {
            Self::ProjectionKernel(_) => Ok(Some(array.clone())),
            Self::Project(fields, exprs) => {
                transform::project_array(fields, exprs, array, context).map(Some)
            }
            Self::Filter(fields, predicate) => {
                transform::filter_array(predicate, fields, array, context)
            }
        }
    }

    fn source_column<'s>(self, name: &'s str) -> Option<&'s str>
    where
        'a: 's,
    {
        let Self::Project(fields, expressions) = self else {
            return Some(name);
        };
        fields
            .iter()
            .zip(expressions.iter())
            .find_map(|((output, _), expr)| {
                if output == name
                    && let Kind::Column(input) = &expr.kind
                {
                    Some(input.as_str())
                } else {
                    None
                }
            })
    }

    pub(super) fn probes(self, filters: &[ProbeRuntimeFilter]) -> Probes<'_> {
        mapped_probes(&std::iter::once(Some(self)), filters)
    }
}

/// Compose aliases before rebuilding any predicate. Identity paths keep the
/// caller's filters, including a rename followed by its inverse. A computed
/// expression, effect or fallible predicate must see its original rows.
fn mapped_probes<'a, 'p>(
    steps: &(impl Iterator<Item = Option<Step<'a>>> + Clone),
    filters: &'p [ProbeRuntimeFilter],
) -> Probes<'p> {
    if filters.is_empty() {
        return Cow::Borrowed(filters);
    }
    if !steps
        .clone()
        .all(|step| step.is_some_and(Step::permits_probes))
    {
        return Cow::Borrowed(&[]);
    }
    let mut mapped: Option<Vec<ProbeRuntimeFilter>> = None;
    for (index, filter) in filters.iter().enumerate() {
        let mut renamed: Option<Vec<String>> = None;
        let complete = filter.probe_columns.iter().enumerate().all(|(slot, name)| {
            let Some(physical) = steps
                .clone()
                .try_fold(name.as_str(), |name, step| step?.source_column(name))
            else {
                return false;
            };
            if physical != name || renamed.is_some() {
                renamed
                    .get_or_insert_with(|| filter.probe_columns[..slot].to_vec())
                    .push(physical.to_owned());
            }
            true
        });
        if !complete || renamed.is_some() || mapped.is_some() {
            let output = mapped.get_or_insert_with(|| filters[..index].to_vec());
            if complete {
                output.push(match renamed {
                    Some(columns) => filter.with_columns(columns),
                    None => filter.clone(),
                });
            }
        }
    }
    mapped.map_or(Cow::Borrowed(filters), Cow::Owned)
}

pub(super) fn pipeline_probes<'p>(
    stages: &[PipelineStage],
    filters: &'p [ProbeRuntimeFilter],
) -> Probes<'p> {
    mapped_probes(&stages.iter().rev().map(Step::pipeline), filters)
}

pub(super) struct Source<'a> {
    pub(super) kind: &'a NodeKind,
    pub(super) fields: Fields<'a>,
}

/// Visit logical steps outside-in without rebuilding a tree or cloning a plan.
/// A physical projection is transparent. Other executable kernels, limits,
/// observations, effects and recursive definitions remain boundaries.
pub(super) fn walk<'a>(
    kind: &'a NodeKind,
    fields: Fields<'a>,
    visit: impl FnMut(Step<'a>) -> Option<()>,
) -> Option<Source<'a>> {
    walk_until(kind, fields, |_| false, visit)
}

fn walk_until<'a>(
    mut kind: &'a NodeKind,
    mut fields: Fields<'a>,
    boundary: impl Fn(&NodeKind) -> bool,
    mut visit: impl FnMut(Step<'a>) -> Option<()>,
) -> Option<Source<'a>> {
    loop {
        if boundary(kind) {
            return Some(Source { kind, fields });
        }
        let input = match kind {
            NodeKind::FileKernel(kernel) if kernel.operation.is_projection() => {
                visit(Step::ProjectionKernel(kernel.operation.shared_projection()))?;
                kind = &kernel.declaration;
                continue;
            }
            NodeKind::Project { input, expressions } => {
                visit(Step::Project(fields, expressions))?;
                input
            }
            NodeKind::Filter { input, predicate } => {
                visit(Step::Filter(fields, predicate))?;
                input
            }
            NodeKind::Pipeline { input, stages } => {
                for stage in stages.iter().rev() {
                    visit(Step::pipeline(stage)?)?;
                }
                input
            }
            NodeKind::Scan { plan, .. } if plan.source_order_limit.is_none() => {
                return Some(Source { kind, fields });
            }
            NodeKind::Retained(binding) if !binding.definition.recursive() => {
                return Some(Source { kind, fields });
            }
            _ => return None,
        };
        kind = &input.kind;
        fields = &input.fields;
    }
}

/// Workers keep handles to the same programs as the declaration. Both
/// the source reader and a declined join must replay in producer order.
#[derive(Default)]
pub(super) struct WorkerSteps {
    local: Vec<PipelineStage>,
    membership: Option<Box<Membership>>,
}

/// Membership cannot be pushed through its producer. Execute the original
/// transforms on either side of the marker, with one immutable index.
struct Membership {
    before: WorkerSteps,
    index: super::native_relational_subquery::Subquery<'static>,
}

impl WorkerSteps {
    fn push(&mut self, step: Step<'_>) {
        let (fields, kind) = match step {
            Step::ProjectionKernel(_) => return,
            Step::Project(fields, expressions) => {
                (fields, PipelineKind::Project(Arc::clone(expressions)))
            }
            Step::Filter(fields, predicate) => {
                (fields, PipelineKind::Filter(Arc::clone(predicate)))
            }
        };
        self.local.push(PipelineStage {
            fields: fields.to_vec(),
            kind,
        });
    }

    /// Stop at a join or subquery. Only complete, row-local consumers can
    /// move with its probe. An ordered limit, observation or effect stays put.
    pub(super) fn after_probe(node: &Node) -> Option<(&NodeKind, Self)> {
        let mut steps = Self::default();
        let source = walk_until(
            &node.kind,
            &node.fields,
            |kind| matches!(kind, NodeKind::Join { .. } | NodeKind::Subquery { .. }),
            |step| {
                if matches!(step, Step::ProjectionKernel(_)) {
                    return None;
                }
                steps.push(step);
                Some(())
            },
        )?;
        steps.local.reverse();
        Some((source.kind, steps))
    }

    /// The join plan has already checked which projections it can execute
    /// on positions. A representation decline replays the original bound
    /// programs, including terminal arithmetic, in producer order.
    pub(super) fn projections(node: &Node, producer: &Node) -> Result<Self> {
        let mut steps = Self::default();
        let target = &producer.kind;
        let source = walk_until(
            &node.kind,
            &node.fields,
            |kind| std::ptr::eq(kind, target),
            |step| {
                let Step::Project(..) = step else {
                    return None;
                };
                steps.push(step);
                Some(())
            },
        );
        if !source.is_some_and(|source| std::ptr::eq(source.kind, target)) {
            return Err(super::failed("direct join projection contract changed"));
        }
        steps.local.reverse();
        Ok(steps)
    }

    /// Transfer the terminal projection to an exact reduction without
    /// changing the scan, validation or page sizing chosen for this path.
    pub(super) fn take_decimal_projection(
        &mut self,
        spec: &super::native_relational_aggregate::Program,
    ) -> Option<BoundExpressions> {
        let last = self.local.last()?;
        let PipelineKind::Project(expressions) = &last.kind else {
            return None;
        };
        if !spec.admits_decimal_projection(&last.fields, expressions) {
            return None;
        }
        let values = Arc::clone(expressions);
        self.local.pop();
        Some(values)
    }

    pub(super) fn prepend_membership(
        &mut self,
        before: Self,
        index: super::native_relational_subquery::Subquery<'static>,
    ) {
        self.membership = Some(Box::new(Membership { before, index }));
    }

    pub(super) fn apply(
        &self,
        array: ArrayRef,
        context: &NativeExecutionContext<'_>,
        consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
    ) -> Result<()> {
        let mut local = |array| {
            apply(
                self.local
                    .iter()
                    .map(|stage| Step::pipeline(stage).expect("worker transforms are row-local")),
                array,
                context,
                consume,
            )
        };
        if let Some(membership) = &self.membership {
            membership.before.apply(array, context, &mut |array| {
                context.check_cancelled()?;
                local(membership.index.probe_batch(array, context)?)
            })
        } else {
            local(array)
        }
    }
}

impl ScanPath<'_, '_> {
    pub(super) fn worker_transforms(&self) -> WorkerSteps {
        let mut transforms = WorkerSteps::default();
        for &step in self.steps.iter().rev() {
            transforms.push(step);
        }
        transforms
    }
}

/// A local import can rename, reorder, duplicate or drop columns. Filters,
/// expressions and limits stay on the general result writer, even when the
/// optimizer has fused adjacent stages or pushed a predicate into the scan.
#[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
pub(super) fn projected_batch(input: &Node) -> Option<usize> {
    let source = walk(&input.kind, &input.fields, |step| match step {
        Step::Project(_, expressions) if transform::column_projection(expressions) => Some(()),
        _ => None,
    })?;
    match source.kind {
        NodeKind::Scan {
            source: ScanSource::Batch { index, .. },
            predicate: None,
            residual: None,
            file_expressions: None,
            plan,
            ..
        } if plan.filter.is_none()
            && plan.pushdown_predicate.is_none()
            && plan.residual_predicate.is_none()
            && plan.embedded_derived_column_rewrites.is_empty() =>
        {
            Some(*index)
        }
        _ => None,
    }
}

impl Metrics<'_> {
    /// Scope the handoff to the direct producer of a blocking operator.
    /// Do not infer it from the root query or pass a tuning hint into demand.
    pub(super) fn with_ordered_input<T>(
        &self,
        input: &Node,
        eligible: bool,
        run: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        if eligible && let Some(index) = projected_batch(input) {
            let previous = self.ordered_input.replace(Some(index));
            let result = run();
            self.ordered_input.set(previous);
            return result;
        }
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        let _ = (self, input, eligible);
        run()
    }
}

/// A single scan accounts for its source rows in u64. Projection and filters
/// can remove rows but never duplicate one. Retained and expanding producers
/// need their own proof before an aggregate can omit any contribution.
pub(super) fn bounded_by_scan(input: &Node) -> bool {
    matches!(
        walk(&input.kind, &input.fields, |_| Some(())).map(|source| source.kind),
        Some(NodeKind::Scan { .. })
    )
}

/// A row-local step can still fail. The caller must consume every
/// output batch in order and must not move a limit across these steps.
pub(super) fn is_file_transform(input: &Node) -> bool {
    matches!(
        walk(&input.kind, &input.fields, |_| Some(())).map(|source| source.kind),
        Some(NodeKind::Scan {
            source: ScanSource::File(_),
            ..
        })
    )
}

/// Follow an unchanged value through aliases and row removal. A computed
/// value with the same name must never inherit a physical column's facts.
pub(super) fn physical_column<'a>(
    input: &'a Node,
    mut name: &'a str,
) -> Option<(Source<'a>, &'a str)> {
    let source = walk(&input.kind, &input.fields, |step| {
        name = step.source_column(name)?;
        Some(())
    })?;
    Some((source, name))
}

pub(super) fn proves_no_nulls<'a>(
    prepared: &PreparedVortexRelational,
    input: &'a Node,
    name: &'a str,
    dtype: &DType,
) -> bool {
    let Some((
        Source {
            kind:
                NodeKind::Scan {
                    source: ScanSource::File(index),
                    ..
                },
            fields,
        },
        name,
    )) = physical_column(input, name)
    else {
        return false;
    };
    fields
        .iter()
        .any(|(column, field)| column == name && field == dtype)
        && super::super::file_pruning::proves_no_nulls(prepared.sources[*index].file(), name, dtype)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FactProbeFilterTarget {
    ColumnarBatch(usize),
    FileOrRetained,
    UnsupportedOrMemory,
}

pub(super) fn fact_probe_filter_target(input: &Node) -> FactProbeFilterTarget {
    let target = walk(&input.kind, &input.fields, |step| {
        step.permits_probes().then_some(())
    });
    match target.map(|source| source.kind) {
        Some(NodeKind::Scan {
            source: ScanSource::Memory(_),
            ..
        })
        | None => FactProbeFilterTarget::UnsupportedOrMemory,
        Some(NodeKind::Scan {
            source: ScanSource::Batch { index, .. },
            ..
        }) => FactProbeFilterTarget::ColumnarBatch(*index),
        Some(_) => FactProbeFilterTarget::FileOrRetained,
    }
}

pub(super) fn apply<'n>(
    steps: impl Iterator<Item = Step<'n>>,
    mut array: ArrayRef,
    context: &NativeExecutionContext<'_>,
    consume: &mut dyn FnMut(ArrayRef) -> Result<()>,
) -> Result<()> {
    for step in steps {
        if matches!(step, Step::ProjectionKernel(_)) {
            continue;
        }
        context.check_cancelled()?;
        let Some(selected) = step.apply(&array, context)? else {
            return Ok(());
        };
        array = selected;
    }
    consume(array)
}

/// The caller and range workers share the same bound scan, physical filter
/// names, and file decision. A declined range grant leaves them intact.
pub(super) struct ScanPath<'n, 'p> {
    pub(super) source: &'n ScanSource,
    pub(super) plan: &'n LocalVortexScanPlan,
    pub(super) columns: &'n [String],
    pub(super) fields: Fields<'n>,
    pub(super) residual: Option<&'n MaterializedPredicateEvaluator>,
    pub(super) finite_float_predicate: bool,
    pub(super) steps: Vec<Step<'n>>,
    pub(super) probes: Probes<'p>,
    pub(super) file_probe: scan::FileProbe,
    pub(super) file_expressions: Option<&'n Arc<BoundScanExpressions>>,
    lend_batch: bool,
}

impl<'n, 'p> ScanPath<'n, 'p> {
    pub(super) fn build(
        prepared: &PreparedVortexRelational,
        input: &'n Node,
        filters: &'p [ProbeRuntimeFilter],
    ) -> Option<Self> {
        let mut steps = Vec::new();
        let source = if matches!(&input.kind, NodeKind::Scan { .. }) {
            Source {
                kind: &input.kind,
                fields: &input.fields,
            }
        } else {
            walk(&input.kind, &input.fields, |step| {
                steps.push(step);
                Some(())
            })?
        };
        let NodeKind::Scan {
            source: target,
            plan,
            file_expressions,
            columns,
            residual,
            finite_float_predicate,
            ..
        } = source.kind
        else {
            return None;
        };
        let probes = if plan.source_order_limit.is_some() {
            // A runtime filter cannot change which rows belong to an ordered prefix.
            Probes::Borrowed(&[])
        } else {
            mapped_probes(&steps.iter().copied().map(Some), filters)
        };
        let file_probe = match target {
            ScanSource::File(index) => scan::FileProbe::assess(
                &prepared.sources[*index],
                plan,
                residual.is_some(),
                &probes,
            ),
            _ => scan::FileProbe::Unchanged,
        };
        let file_expressions = file_expressions.as_ref().or_else(|| {
            steps.iter().find_map(|step| match step {
                Step::ProjectionKernel(shared) => *shared,
                _ => None,
            })
        });
        Some(Self {
            source: target,
            file_expressions,
            plan,
            columns,
            fields: source.fields,
            residual: residual.as_ref(),
            finite_float_predicate: *finite_float_predicate,
            steps,
            probes,
            file_probe,
            lend_batch: false,
        })
    }

    pub(super) fn only_column_projections(&self) -> bool {
        self.steps.iter().all(|step| match step {
            Step::ProjectionKernel(_) => true,
            Step::Project(_, expressions) => transform::column_projection(expressions),
            Step::Filter(..) => false,
        })
    }

    /// A blocking reduction consumes the held batch before any output sink
    /// can see it. Preserve smaller explicit pages and the reader's grant.
    /// Direct projections only borrow or rename fields. Filters and
    /// computed expressions still need the original evaluation pages.
    pub(super) fn lend_file_batch(
        &mut self,
        batch_rows: usize,
        context: &NativeExecutionContext<'_>,
    ) {
        self.lend_batch = batch_rows == super::BATCH_ROWS
            && matches!(self.source, ScanSource::File(_))
            && self.only_column_projections()
            && self.residual.is_none()
            && self.plan.filter.is_none()
            && self.plan.pushdown_predicate.is_none()
            && self.plan.residual_predicate.is_none()
            && self.probes.iter().all(|probe| probe.membership.is_none())
            && scan::has_batch_headroom(self.fields, context);
    }

    pub(super) fn delivery_rows(&self, batch_rows: usize) -> usize {
        if self.lend_batch {
            scan::SCAN_ROWS
        } else {
            batch_rows
        }
    }

    pub(super) fn finish(&self, metrics: &Metrics<'_>) -> Result<()> {
        if self.finite_float_predicate {
            add(&metrics.pipeline.finite_float_scans, 1)?;
        }
        for step in &self.steps {
            if let Step::ProjectionKernel(_) = step {
                metrics.pipeline.record_projection_scan()?;
            }
        }
        Ok(())
    }

    pub(super) fn use_probe_scan(&self) -> bool {
        !self.probes.is_empty()
            && (!self
                .steps
                .iter()
                .any(|step| matches!(step, Step::ProjectionKernel(_)))
                || !matches!(self.file_probe, scan::FileProbe::Unchanged))
    }
}

/// Resolve at the operator boundary, before asking for workers. When a
/// projection would gain nothing, retain the already admitted file kernel.
pub(super) struct Input<'n, 'p> {
    pub(super) node: &'n Node,
    pub(super) filters: &'p [ProbeRuntimeFilter],
    pub(super) group_domain: Option<&'p super::group_domain::Filter>,
    pub(super) scan: Option<ScanPath<'n, 'p>>,
}

impl<'n, 'p> Input<'n, 'p> {
    pub(super) fn resolve(
        prepared: &PreparedVortexRelational,
        node: &'n Node,
        filters: &'p [ProbeRuntimeFilter],
        need_scan: bool,
    ) -> Self {
        let scan =
            if need_scan || !filters.is_empty() || matches!(&node.kind, NodeKind::Scan { .. }) {
                ScanPath::build(prepared, node, filters)
            } else {
                None
            };
        let filters = if scan.is_some() { &[] } else { filters };
        Self {
            node,
            filters,
            group_domain: None,
            scan,
        }
    }
}
