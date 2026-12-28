//! Derive physical source demand from the shared, fully bound native tree.

use super::super::{PipelineKind, ScanSource, SubqueryRelation, transform::column_projection};
use super::{Binder, Node, NodeKind, Result, failed};
use shardloom_core::ColumnRef;
use shardloom_plan::{ProjectionRequest, SourceDemand};
use std::ops::Range;

/// An engine-owned local reader can accept a new schema before opening.
/// A held input can expose a narrower view but still owes value checks.
/// Absence means a barrier or a caller-owned provider.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ProjectionScope {
    Local,
    Held,
}

#[derive(Clone, Copy)]
enum Demand {
    Rewrite,
    Fields,
}

fn empty_demand() -> SourceDemand {
    SourceDemand {
        projection: ProjectionRequest::Columns(Vec::new()),
        predicates: Vec::new(),
        max_rows: Some(0),
    }
}

// Scan binding has already rejected duplicate names within each projection.
// Intersect against earlier consumers before extending their physical union.
fn include_columns(demand: &mut SourceDemand, columns: &[String]) -> Result<bool> {
    let ProjectionRequest::Columns(wanted) = &mut demand.projection else {
        unreachable!()
    };
    let mut overlap = false;
    for name in columns {
        if wanted.iter().any(|column| column.as_str() == name) {
            overlap = true;
        } else {
            wanted.push(ColumnRef::new(name)?);
        }
    }
    Ok(overlap)
}

impl Binder<'_> {
    pub(super) fn projection_scope(&self, node: &Node) -> Option<ProjectionScope> {
        self.scope_for(node, Demand::Rewrite)
    }

    /// A scalar can lend its outer projection without admitting a change in
    /// predicate placement, join order or the point where its value is forced.
    pub(super) fn field_demand_scope(&self, node: &Node) -> Option<ProjectionScope> {
        self.scope_for(node, Demand::Fields)
    }

    fn scope_for(&self, node: &Node, demand: Demand) -> Option<ProjectionScope> {
        use crate::local_primitives::native_relational_subquery::Kind;
        use ProjectionScope::{Held, Local};
        let scope_of = |child: &Node| self.scope_for(child, demand);
        match &node.kind {
            NodeKind::Scan {
                source: ScanSource::Batch { index, .. },
                ..
            } => (!self.batch_sources.values[*index].external()).then_some(Local),
            NodeKind::Scan {
                plan,
                residual: None,
                ..
            } if plan.source_order_limit.is_none()
                && plan.embedded_derived_column_rewrites.is_empty() =>
            {
                Some(Held)
            }
            NodeKind::Filter { input, .. }
            | NodeKind::Limit { input, .. }
            | NodeKind::Project { input, .. } => scope_of(input),
            NodeKind::Pipeline { input, stages }
                if stages.iter().all(|stage| {
                    matches!(
                        stage.kind,
                        PipelineKind::Project(_)
                            | PipelineKind::Filter(_)
                            | PipelineKind::Limit { .. }
                    )
                }) =>
            {
                scope_of(input)
            }
            // A grouped result can carry the ownership proof of a whole
            // bound input, including joins. Parent demand may narrow its
            // peers. It stops at the aggregate itself, which still consumes
            // and validates every key and measure. Held inputs retain their
            // individual value checks. Mixed and external trees stay opaque.
            NodeKind::Aggregate {
                input,
                spec,
                expansion: None,
                ..
            } if !spec.groups.is_empty() => scope_of(input),
            NodeKind::Join { left, right, .. } => {
                let scope = scope_of(left)?;
                (scope_of(right)? == scope).then_some(scope)
            }
            NodeKind::Sort { input, .. } | NodeKind::Window { input, .. } => {
                scope_of(input).filter(|scope| *scope == Local)
            }
            NodeKind::Unary { input, operation } if operation.accepts_output_demand() => {
                scope_of(input).filter(|scope| *scope == Local)
            }
            NodeKind::Subquery {
                input: outer,
                relation: SubqueryRelation::Bound(inner),
                spec,
                parameterized: false,
                initialize_on_demand: false,
            } => {
                let inner = match (&spec.kind, demand) {
                    (Kind::In, _) => inner.as_ref(),
                    (Kind::Scalar { .. }, Demand::Fields) => match &inner.kind {
                        // A global reduction proves ownership via its input.
                        // Its entire scalar, including all measures, stays live.
                        NodeKind::Aggregate {
                            input,
                            spec,
                            expansion: None,
                            ..
                        } if spec.groups.is_empty() => input.as_ref(),
                        _ => inner.as_ref(),
                    },
                    _ => return None,
                };
                let scope = scope_of(outer)?;
                (scope_of(inner) == Some(scope)).then_some(scope)
            }
            _ => None,
        }
    }

    pub(super) fn apply_source_demand(&mut self, root: &mut Node) -> Result<()> {
        // An execution-time binder borrows already admitted local descriptors.
        // Only a complete static declaration can narrow their shared schema.
        let local = self.execution.is_none()
            && self
                .batch_sources
                .values
                .iter()
                .any(|source| !source.external());
        // A pivot may have consumed and compiled earlier definitions.
        let retained = &self.retained.values[self.demanded_retained..];
        self.demanded_retained = self.retained.values.len();
        // Skip the demand walk on a single file or a set of distinct inputs.
        let repeated = self.execution.is_none()
            && self.bound_file_scans > self.sources.values.len()
            && !self.sources.values.is_empty();
        if !local
            && !repeated
            && !self.bound_limits
            && !self
                .memory_sources
                .values
                .iter()
                .any(|(_, input)| input.is_generated_range())
        {
            return Ok(());
        }
        let _scratch = local
            .then(|| self.session.reserve_input_scratch(self.metadata.bytes()))
            .transpose()?;
        let mut demands = if local {
            vec![empty_demand(); self.batch_sources.values.len()]
        } else {
            Vec::new()
        };
        // Extra projection metadata is optional. Decline under pressure
        // without reclaiming mandatory state or changing either projection.
        let file_scratch = if repeated {
            self.session.memory().try_reserve(self.metadata.bytes())?
        } else {
            None
        };
        let mut files = if file_scratch.is_some() {
            vec![(empty_demand(), false); self.sources.values.len()]
        } else {
            Vec::new()
        };
        let mut extents = [false; crate::relational_query::NATIVE_SOURCE_LIMIT];
        let complete = definitions(
            root,
            retained,
            Some(&mut extents),
            &mut |source, columns, predicate, plan, rows| {
                if let ScanSource::Batch { index, .. } = source {
                    // External producers still owe end-of-input and all failures.
                    if !local || self.batch_sources.values[*index].external() {
                        return Ok(false);
                    }
                    let demand = &mut demands[*index];
                    include_columns(demand, columns)?;
                    demand.predicates.push(predicate.clone());
                    demand.max_rows = demand
                        .max_rows
                        .zip(rows)
                        .map(|(old, new)| old.max(new.end as u64));
                    return Ok(false);
                }
                if let ScanSource::File(index) = source
                    && let Some((demand, overlap)) = files.get_mut(*index)
                    && rows.is_none()
                    && plan.source_order_limit.is_none()
                {
                    // Empty physical names cannot become a ColumnRef.
                    // Optional byte reuse must never reject an otherwise
                    // legal held schema, including whitespace-only fields.
                    if !*overlap && columns.iter().all(|name| !name.trim().is_empty()) {
                        *overlap = include_columns(demand, columns)?;
                    }
                }
                // File, retained array and resident memory readers all address
                // physical rows. A range belongs to this scan, never its siblings.
                if let Some(rows) = rows
                    && plan.source_order_limit.is_none()
                {
                    plan.source_order_offset = rows.start;
                    plan.source_order_limit = Some(rows.len());
                    return Ok(true);
                }
                Ok(false)
            },
        )?;
        // Deferred discovery may introduce additional requirements.
        // Store the hint on the binding so pipeline compilation and worker
        // selection cannot discard it when they specialize a scan.
        if complete && let Some(mut scratch) = file_scratch {
            let mut indices = Vec::new();
            for (index, (_, overlap)) in files.iter().enumerate() {
                if *overlap {
                    indices.push(index);
                }
            }
            drop(files);
            scratch.resize((indices.capacity() * size_of::<usize>()) as u64)?;
            self.metadata.absorb(&mut scratch)?;
            self.repeated_files = indices;
        }
        if !complete || !local {
            return Ok(());
        }
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        self.prepare_local_demand(root, demands, &extents)?;
        Ok(())
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn prepare_local_demand(
        &mut self,
        root: &mut Node,
        demands: Vec<SourceDemand>,
        extents: &[bool],
    ) -> Result<()> {
        for ((source, demand), &extent) in self
            .batch_sources
            .values
            .iter_mut()
            .zip(demands)
            .zip(extents)
        {
            if let Some(local) = &source.local {
                self.cancellation.check()?;
                if demand.predicates.is_empty() {
                    return Err(failed(
                        "declared local source is not referenced by the bound plan",
                    ));
                }
                let mut local = local
                    .source
                    .prepare(&demand, self.session, &self.cancellation)?;
                // Use the existing held directory, including for an indexed
                // input whose footer alone cannot establish its row count.
                if extent {
                    local.hold_complete_extent(self.session, &self.cancellation)?;
                }
                source.schema = local.empty_schema(self.session, &self.cancellation)?;
                source.local = Some(local);
            }
        }
        definitions(
            root,
            &self.retained.values,
            None,
            &mut |source, columns, predicate, plan, _| {
                if let ScanSource::Batch { index, .. } = source
                    && !self.batch_sources.values[*index].external()
                {
                    // Bound Vortex expressions encode source field positions. A
                    // narrowed physical schema requires fresh binding, not just a
                    // smaller payload underneath the original expression.
                    plan.filter = predicate
                        .as_ref()
                        .map(|predicate| {
                            crate::local_primitives::predicate_to_vortex_expr(
                                predicate,
                                self.batch_sources.values[*index].schema.dtype(),
                                crate::local_primitives::VortexQueryPrimitiveKind::FilterAndProject,
                            )
                        })
                        .transpose()?;
                    plan.pushdown_predicate.clone_from(predicate);
                    self.refresh_projection(source, columns, plan)?;
                }
                Ok(false)
            },
        )?;
        Ok(())
    }
}

// Only a continuous chain of ranges and column projections can carry
// positions. A range below a barrier may still narrow its own input.
struct Coverage {
    complete: bool,
    positioned: bool,
}

impl Coverage {
    fn barrier(complete: bool) -> Self {
        Self {
            complete,
            positioned: false,
        }
    }
}

type VisitScan<'a> = dyn FnMut(
        &mut ScanSource,
        &[String],
        &Option<shardloom_core::PredicateExpr>,
        &mut super::super::LocalVortexScanPlan,
        Option<Range<usize>>,
    ) -> Result<bool>
    + 'a;

fn definitions(
    root: &mut Node,
    retained: &[super::super::retained::Binding],
    mut extents: Option<&mut [bool]>,
    visit: &mut VisitScan<'_>,
) -> Result<bool> {
    let mut complete = scans(root, None, extents.as_deref_mut(), visit)?.complete;
    // One node per retained identity, even for a diamond of references. Its
    // own limits may narrow its input. Consumers never cap the definition.
    for definition in retained {
        complete &= scans(
            &mut *definition.node()?,
            None,
            extents.as_deref_mut(),
            visit,
        )?
        .complete;
    }
    Ok(complete)
}

// Only an exact interval makes a match offset a source offset. Preserve
// the predicate so the ordinary scan still checks every delivered row.
fn scan_rows(
    rows: Option<Range<usize>>,
    source: &ScanSource,
    predicate: Option<&shardloom_core::PredicateExpr>,
    plan: &super::super::LocalVortexScanPlan,
) -> Result<Option<Range<usize>>> {
    if predicate.is_none() && plan.filter.is_none() && plan.pushdown_predicate.is_none() {
        return Ok(rows);
    }
    if let (ScanSource::Memory(projection), Some(bound)) = (source, predicate)
        && plan.pushdown_predicate.as_ref() == Some(bound)
        && plan.filter.is_some()
        && plan.embedded_derived_column_rewrites.is_empty()
        && let Some(matches) = projection.source().sequence_match_range(bound)
    {
        return source_rows(rows, matches.start, matches.len()).map(Some);
    }
    Ok(None)
}

fn mark_join_extents(node: &Node, flags: &mut [bool]) {
    if let NodeKind::Join { left, right, spec } = &node.kind
        && let Some(
            [
                ScanSource::Batch { index: a, .. },
                ScanSource::Batch { index: b, .. },
                ScanSource::Batch { index: c, .. },
            ],
        ) = super::super::probe_domain::candidates(left, right, spec)
    {
        for &index in [a, b, c] {
            if let Some(flag) = flags.get_mut(index) {
                *flag = true;
            }
        }
    }
}

fn pipeline_range(
    stages: &[super::super::PipelineStage],
    mut rows: Option<Range<usize>>,
) -> Result<(Option<Range<usize>>, usize)> {
    let mut transparent = stages.len();
    for (index, stage) in stages.iter().enumerate().rev() {
        match &stage.kind {
            PipelineKind::Project(expressions) if column_projection(expressions) => {}
            PipelineKind::Limit { offset, count } => {
                rows = Some(source_rows(rows, *offset, *count)?);
            }
            _ => {
                rows = None;
                transparent = index;
            }
        }
    }

    Ok((rows, transparent))
}

fn scans(
    node: &mut Node,
    rows: Option<Range<usize>>,
    mut extents: Option<&mut [bool]>,
    visit: &mut VisitScan<'_>,
) -> Result<Coverage> {
    if let Some(flags) = extents.as_deref_mut() {
        mark_join_extents(node, flags);
    }
    match &mut node.kind {
        NodeKind::Unadmitted | NodeKind::FileKernel(_) => Err(failed(
            "source demand must be bound before native pipeline compilation",
        )),
        NodeKind::Scan {
            source,
            columns,
            predicate,
            plan,
            residual,
            ..
        } => {
            let rows = if residual.is_none() {
                scan_rows(rows, source, predicate.as_ref(), plan)?
            } else {
                None
            };
            let positioned = visit(source, columns, predicate, plan, rows)?;
            Ok(Coverage {
                complete: true,
                positioned,
            })
        }
        NodeKind::Project { input, expressions } if column_projection(expressions) => {
            scans(input, rows, extents, visit)
        }
        NodeKind::Limit {
            input,
            offset,
            count,
        } => {
            let wanted = source_rows(rows, *offset, *count)?;
            let coverage = scans(input, Some(wanted), extents, visit)?;
            if coverage.positioned {
                // The reader already skipped these rows. Keep the bound limit
                // in place as an ordering barrier for probes and later stages.
                *offset = 0;
            }
            Ok(coverage)
        }
        NodeKind::Pipeline { input, stages } => {
            let (rows, transparent) = pipeline_range(stages, rows)?;
            let mut coverage = scans(input, rows, extents, visit)?;
            if coverage.positioned {
                for stage in &mut stages[..transparent] {
                    if let PipelineKind::Limit { offset, .. } = &mut stage.kind {
                        *offset = 0;
                    }
                }
                coverage.positioned = transparent == stages.len();
            }
            Ok(coverage)
        }
        NodeKind::Project { input, .. }
        | NodeKind::Unary { input, .. }
        | NodeKind::Aggregate { input, .. }
        | NodeKind::Filter { input, .. }
        | NodeKind::Sort { input, .. }
        | NodeKind::GapFill { input, .. }
        | NodeKind::Window { input, .. } => Ok(Coverage::barrier(
            scans(input, None, extents, visit)?.complete,
        )),
        NodeKind::Join { left, right, .. }
        | NodeKind::Set { left, right, .. }
        | NodeKind::Recursive {
            anchor: left,
            step: right,
            ..
        } => {
            let left = scans(left, None, extents.as_deref_mut(), visit)?;
            let right = scans(right, None, extents, visit)?;
            Ok(Coverage::barrier(left.complete && right.complete))
        }
        NodeKind::Subquery {
            input, relation, ..
        } => {
            let input = scans(input, None, extents.as_deref_mut(), visit)?;
            let complete = match relation {
                SubqueryRelation::Bound(node) => scans(node, None, extents, visit)?.complete,
                SubqueryRelation::Dynamic(_) => false,
            };
            Ok(Coverage::barrier(input.complete && complete))
        }
        NodeKind::Retained(_)
        | NodeKind::CompletedPivot { .. }
        | NodeKind::Outer
        | NodeKind::RecursiveInput(_) => Ok(Coverage::barrier(true)),
    }
}

fn source_rows(rows: Option<Range<usize>>, offset: usize, count: usize) -> Result<Range<usize>> {
    let rows = rows.unwrap_or(0..count);
    if rows.start >= count || rows.is_empty() {
        return Ok(0..0);
    }
    let end = offset
        .checked_add(rows.end.min(count))
        .ok_or_else(|| failed("source demand prefix overflow"))?;
    Ok(offset + rows.start..end)
}
