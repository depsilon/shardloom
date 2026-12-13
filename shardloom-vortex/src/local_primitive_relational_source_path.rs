//! One walk from a consumer to its source. Probe facts flow towards the
//! source, and the same steps run in reverse order on the selected batches.

use std::borrow::Cow;

use super::{
    BoundExpressions, BoundPredicate, DType, Node, NodeKind, PipelineKind, PipelineStage,
    PreparedVortexRelational, ScanSource, native_relational_expression::Kind,
    native_relational_probe_filter::ProbeRuntimeFilter, scan, transform,
};

type Fields<'a> = &'a [(String, DType)];
pub(super) type Probes<'a> = Cow<'a, [ProbeRuntimeFilter]>;

#[derive(Clone, Copy)]
pub(super) enum Step<'a> {
    ProjectionKernel,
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
            Self::ProjectionKernel => true,
            Self::Project(_, exprs) => transform::column_projection(exprs),
            Self::Filter(_, predicate) => predicate.is_infallible_for_join_pushdown(true),
        }
    }

    /// A computed projection or fallible predicate must observe its original
    /// rows. An optional probe can stop here even when workers can run the step.
    pub(super) fn propagate(self, probes: &mut Probes<'_>) {
        if probes.is_empty() {
            return;
        }
        if !self.permits_probes() {
            *probes = Cow::Borrowed(&[]);
            return;
        }
        if let Self::Project(fields, exprs) = self {
            let source = |name: &str| {
                fields
                    .iter()
                    .zip(exprs.iter())
                    .find_map(|((output, _), expr)| {
                        if output == name
                            && let Kind::Column(input) = &expr.kind
                        {
                            Some(input.as_str())
                        } else {
                            None
                        }
                    })
            };
            if probes
                .iter()
                .flat_map(|filter| &filter.probe_columns)
                .all(|name| source(name) == Some(name.as_str()))
            {
                return;
            }
            *probes = Cow::Owned(
                probes
                    .iter()
                    .filter_map(|filter| filter.remap(|name| source(name).map(str::to_owned)))
                    .collect(),
            );
        }
    }
}

pub(super) fn pipeline_probes<'p>(
    stages: &[PipelineStage],
    filters: &'p [ProbeRuntimeFilter],
) -> Probes<'p> {
    let mut probes = Cow::Borrowed(filters);
    for stage in stages.iter().rev() {
        if probes.is_empty() {
            break;
        }
        let Some(step) = Step::pipeline(stage) else {
            return Cow::Borrowed(&[]);
        };
        step.propagate(&mut probes);
    }
    probes
}

pub(super) struct Source<'a> {
    pub(super) kind: &'a NodeKind,
    pub(super) fields: Fields<'a>,
}

/// Visit logical steps outside-in without rebuilding a tree or cloning a plan.
/// A physical projection is transparent. Other executable kernels, limits,
/// observations, effects and recursive definitions remain boundaries.
pub(super) fn walk<'a>(
    mut kind: &'a NodeKind,
    mut fields: Fields<'a>,
    mut visit: impl FnMut(Step<'a>) -> Option<()>,
) -> Option<Source<'a>> {
    loop {
        let input = match kind {
            NodeKind::FileKernel(kernel) if kernel.operation.is_projection() => {
                visit(Step::ProjectionKernel)?;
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

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum FactProbeFilterTarget {
    ColumnarBatch,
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
            source: ScanSource::Batch { .. },
            ..
        }) => FactProbeFilterTarget::ColumnarBatch,
        Some(_) => FactProbeFilterTarget::FileOrRetained,
    }
}

impl PreparedVortexRelational {
    pub(super) fn file_kernel_should_unwrap_for_probe_filters(
        &self,
        declaration: &NodeKind,
        fields: Fields<'_>,
        filters: &[ProbeRuntimeFilter],
    ) -> bool {
        let mut probes = Cow::Borrowed(filters);
        let Some(source) = walk(declaration, fields, |step| {
            step.propagate(&mut probes);
            (!probes.is_empty()).then_some(())
        }) else {
            return false;
        };
        if let NodeKind::Scan {
            source: ScanSource::File(index),
            residual,
            ..
        } = source.kind
        {
            self.sources.get(*index).is_some_and(|file| {
                scan::file_probe_filters_can_prune_or_narrow(file, residual.is_some(), &probes)
            })
        } else {
            !probes.is_empty()
        }
    }
}
