//! Schema names and source rebinding for typed templates. The native binder
//! remains responsible for all expression, type and operator semantics.

use super::{
    CancellationToken, DatasetUri, ParsedRelationLeaf, Plan, ResolvedSources, Result, failed,
};
use crate::sql_local_source_runtime::native_relational::{
    declared_join_outputs, native_source_plan, prune_bound_plan, unary_columns,
    unary_preserves_name, validate_aliases,
};
use shardloom_plan::ProjectionRequest;
use shardloom_vortex::{
    VortexQueryPrimitiveKind, local_primitives::prepared_relational::VortexRelationalPreparation,
    relational_query::VortexRelationalStage as Stage,
};

pub(super) fn leaf(uri: &DatasetUri) -> ParsedRelationLeaf {
    ParsedRelationLeaf {
        reference: uri.as_str().into(),
        declared_identifier: false,
        memory_input: None,
    }
}

pub(super) fn rebind(
    plan: &mut Plan,
    sources: &ResolvedSources,
    schemas: &mut VortexRelationalPreparation<'_>,
    cancellation: &CancellationToken,
) -> Result<()> {
    let mut pending = vec![plan];
    while let Some(plan) = pending.pop() {
        cancellation.check()?;
        match plan {
            Plan::Input(_) => return Err(failed("native declaration input is not bound")),
            Plan::Scan(scan) => {
                let Some(source) = sources.get(&leaf(&scan.source_uri)) else {
                    // A SQL child already resolved its physical source through
                    // this same map. It must remain inside that admitted set.
                    if sources
                        .values()
                        .any(|source| source.uris.contains(&scan.source_uri))
                    {
                        continue;
                    }
                    return Err(failed("native source was not declared"));
                };
                if let [uri] = source.uris.as_ref() {
                    scan.source_uri = uri.clone();
                } else {
                    *plan = native_source_plan(scan, &source.uris, schemas)?.plan;
                }
            }
            Plan::Project(node) => {
                // The join binder owns its output names and their error order.
                if !declared_join_outputs(&node.input, &node.expressions) {
                    validate_aliases(node.expressions.iter().map(|(name, _)| name.as_str()))?;
                }
                pending.push(&mut node.input);
            }
            Plan::Filter(node) => pending.push(&mut node.input),
            Plan::Sort(node) => pending.push(&mut node.input),
            Plan::Limit(node) => pending.push(&mut node.input),
            Plan::Pipeline(node) => {
                for (index, stage) in node.stages.iter().enumerate() {
                    if let Stage::Project(items) = stage
                        && (index != 0 || !declared_join_outputs(&node.input, items))
                    {
                        validate_aliases(items.iter().map(|(name, _)| name.as_str()))?;
                    }
                }
                pending.push(&mut node.input);
            }
            Plan::Aggregate(node) => pending.push(&mut node.input),
            Plan::Window(node) => pending.push(&mut node.input),
            Plan::GapFill(node) => pending.push(&mut node.input),
            Plan::Unary(node) => pending.push(&mut node.input),
            Plan::Join(node) => {
                pending.push(&mut node.right);
                pending.push(&mut node.left);
            }
            Plan::AsOfJoin(node) => {
                pending.push(&mut node.right);
                pending.push(&mut node.left);
            }
            Plan::Set(node) => {
                pending.push(&mut node.right);
                pending.push(&mut node.left);
            }
            Plan::Subquery(node) | Plan::CorrelatedSubquery(node) => {
                pending.push(&mut node.relation);
                pending.push(&mut node.input);
            }
            // Shared definitions were lowered and rebound once before their Arc
            // was published by the action's lowering memo.
            Plan::Materialized(_)
            | Plan::Recursive(_)
            | Plan::RecursiveInput(_)
            | Plan::Outer
            | Plan::ExecutionResult(_)
            | Plan::DeferredSubquery(_) => {}
        }
    }
    Ok(())
}

/// Read the declaration before its input slot is spliced out. A retained
/// input and row-only stages keep the originating names; a projection,
/// application schema or reduction owns a new namespace.
pub(super) fn preserves_name(mut plan: &Plan, slot: usize, name: &str) -> bool {
    loop {
        plan = match plan {
            Plan::Input(index) => return *index == slot,
            Plan::Materialized(input) => input,
            Plan::Filter(node) => &node.input,
            Plan::Sort(node) => &node.input,
            Plan::Limit(node) => &node.input,
            Plan::GapFill(node) => &node.input,
            Plan::Unary(node) if unary_preserves_name(&node.request, name) => &node.input,
            Plan::Pipeline(node)
                if node.stages.iter().all(|stage| {
                    matches!(
                        stage,
                        Stage::Filter(_) | Stage::Limit { .. } | Stage::Observe(_)
                    )
                }) =>
            {
                &node.input
            }
            _ => return false,
        };
    }
}

#[allow(clippy::too_many_lines)] // One iterative visitor resolves every native plan's visible columns.
pub(super) fn columns(
    mut plan: &mut Plan,
    schemas: &mut VortexRelationalPreparation<'_>,
    cancellation: &CancellationToken,
) -> Result<Vec<String>> {
    loop {
        cancellation.check()?;
        match plan {
            Plan::Scan(scan) => {
                return match &scan.projection {
                    ProjectionRequest::All => schemas.source_columns(&scan.source_uri),
                    ProjectionRequest::Columns(columns) => Ok(columns
                        .iter()
                        .map(|column| column.as_str().to_owned())
                        .collect()),
                };
            }
            Plan::Project(node) => {
                return Ok(node
                    .expressions
                    .iter()
                    .map(|(name, _)| name.clone())
                    .collect());
            }
            Plan::Filter(node) => plan = &mut node.input,
            Plan::Sort(node) => plan = &mut node.input,
            Plan::Limit(node) => plan = &mut node.input,
            Plan::Pipeline(node) => {
                for stage in node.stages.iter().rev() {
                    match stage {
                        Stage::Project(expressions) => {
                            return Ok(expressions.iter().map(|(name, _)| name.clone()).collect());
                        }
                        Stage::ApplicationBatch(function) => {
                            return Ok(function
                                .declaration()
                                .output
                                .as_struct_fields()
                                .names()
                                .iter()
                                .map(ToString::to_string)
                                .collect());
                        }
                        Stage::Filter(_) | Stage::Limit { .. } | Stage::Observe(_) => {}
                    }
                }
                plan = &mut node.input;
            }
            Plan::Aggregate(node) => {
                return Ok(node.output_columns().map(str::to_owned).collect());
            }
            Plan::GapFill(node) => plan = &mut node.input,
            Plan::Join(node) => {
                return Ok(node
                    .columns
                    .iter()
                    .map(|column| column.output_column.clone())
                    .collect());
            }
            Plan::AsOfJoin(node) => {
                return Ok(node
                    .columns
                    .iter()
                    .map(|column| column.output_column.clone())
                    .collect());
            }
            Plan::Set(node) => plan = &mut node.left,
            Plan::Materialized(input) => {
                return columns(&mut input.as_ref().clone(), schemas, cancellation);
            }
            Plan::Recursive(input) => {
                return columns(&mut input.anchor.clone(), schemas, cancellation);
            }
            Plan::RecursiveInput(input) => return Ok(input.columns.clone()),
            Plan::Window(node) => {
                return Ok(node
                    .columns
                    .iter()
                    .map(|column| column.as_str().to_owned())
                    .chain(
                        node.expressions
                            .iter()
                            .map(|expression| expression.output_column.clone()),
                    )
                    .collect());
            }
            Plan::Subquery(node) | Plan::CorrelatedSubquery(node) => {
                let mut names = columns(&mut node.input, schemas, cancellation)?;
                names.push(node.output_column.clone());
                return Ok(names);
            }
            Plan::Unary(node) if node.request.kind != VortexQueryPrimitiveKind::PivotRows => {
                return unary_columns(&node.request, || {
                    columns(&mut node.input, schemas, cancellation)
                });
            }
            Plan::Unary(_) | Plan::ExecutionResult(_) => {
                // Pivot discovery binds this subtree before final action pruning.
                if matches!(plan, Plan::Unary(_)) {
                    prune_bound_plan(plan, schemas, cancellation)?;
                }
                let (resolved, columns) = schemas.resolve_output(plan)?;
                *plan = resolved;
                return Ok(columns);
            }
            Plan::Input(_) | Plan::Outer | Plan::DeferredSubquery(_) => {
                return Err(failed("relation output schema requires a bound input"));
            }
        }
    }
}
