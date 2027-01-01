//! Opt-in structural evidence for integration tests. Observe the already bound
//! operators before the first row. Never derive or select an execution plan here.
//! Exclude literals, identifiers, paths and session-specific identities.

use super::{Node, NodeKind, PipelineKind, ScanSource, transform::column_projection};
use crate::relational_query::{
    VortexRelationalNullOrder as Nulls, VortexRelationalWindowFunction as Window,
};
use std::fmt::{self, Write as _};

/// A partial shape must never look like an observed complete tree.
pub(super) fn observe(root: &Node) -> Option<(String, String)> {
    let mut semantic = String::new();
    let mut physical = String::new();
    describe::<false>(root, &mut semantic, &mut 64).ok()?;
    describe::<true>(root, &mut physical, &mut 64).ok()?;
    (semantic.len() + physical.len() <= 1024).then_some((semantic, physical))
}

fn direction(output: &mut String, descending: bool, nulls: Option<Nulls>) {
    output.push(if descending { 'd' } else { 'a' });
    output.push(match nulls {
        Some(Nulls::First) => 'f',
        Some(Nulls::Last) => 'l',
        None => '_',
    });
}

fn scan(out: &mut String, source: &ScanSource, width: usize, filtered: bool) -> fmt::Result {
    let kind = match source {
        ScanSource::File(_) => "file",
        ScanSource::Batch { .. } => "batch",
        _ => return Err(fmt::Error),
    };
    if filtered {
        out.push_str("filter/");
    }
    write!(out, "{kind}{width}")
}

fn window(out: &mut String, spec: &super::native_relational_window::Spec) -> fmt::Result {
    use super::super::native_relational_window_frame::Function;
    let group = &spec.groups[0];
    match &spec.functions[0] {
        Window::RowNumber => out.push_str("row_number"),
        Window::Framed(_) => {
            let Some(frame) = &spec.frames[0] else {
                return Err(fmt::Error);
            };
            let Function::Aggregate(reducer) = frame.function else {
                return Err(fmt::Error);
            };
            write!(out, "framed.{reducer:?}")?;
        }
        _ => return Err(fmt::Error),
    }
    if group.order.len() > 16 {
        return Err(fmt::Error);
    }
    write!(out, "{}.", group.partition.len())?;
    for key in &group.order {
        direction(out, key.descending, key.nulls);
    }
    out.push('/');
    Ok(())
}

fn project(
    out: &mut String,
    expressions: &[super::native_relational_expression::Expression],
) -> fmt::Result {
    use super::native_relational_expression::Kind;
    write!(out, "project{}", expressions.len())?;
    if !column_projection(expressions) {
        if expressions.len() > 32 {
            return Err(fmt::Error);
        }
        for expr in expressions {
            out.push_str(match &expr.kind {
                Kind::Column(_) => ".col",
                Kind::Cast {
                    input,
                    tolerant,
                    temporal: None,
                } if matches!(input.kind, Kind::Column(_)) => {
                    if *tolerant {
                        ".try_cast"
                    } else {
                        ".cast"
                    }
                }
                Kind::Literal(_) => ".literal",
                Kind::Unary(..) => ".unary",
                Kind::Binary(..) => ".binary",
                Kind::Compare(..) => ".compare",
                Kind::Conditional(..) => ".conditional",
                Kind::Cast { .. } => ".typed_cast",
                Kind::Function { .. } => ".function",
                _ => return Err(fmt::Error),
            });
        }
    }
    out.push('/');
    Ok(())
}

fn children<const PHYSICAL: bool>(
    left: &Node,
    right: &Node,
    out: &mut String,
    budget: &mut u8,
) -> fmt::Result {
    describe::<PHYSICAL>(left, out, budget)?;
    out.push(',');
    describe::<PHYSICAL>(right, out, budget)?;
    out.push(')');
    Ok(())
}

fn pipeline_stage(stage: &PipelineKind, out: &mut String, budget: &mut u8) -> fmt::Result {
    *budget = budget.checked_sub(1).ok_or(fmt::Error)?;
    match stage {
        PipelineKind::Project(exprs) => project(out, exprs)?,
        PipelineKind::Filter(_) => out.push_str("filter/"),
        PipelineKind::Limit { offset, count } => write!(out, "limit{offset}+{count}/")?,
        _ => return Err(fmt::Error),
    }
    Ok(())
}

// Prefix order. A join or set has two children. A scan is a leaf. Unpack fused
// stages and include even direct projections so extra invocations are visible.
fn describe<const PHYSICAL: bool>(node: &Node, out: &mut String, budget: &mut u8) -> fmt::Result {
    *budget = budget.checked_sub(1).ok_or(fmt::Error)?;
    if out.len() > 1024 {
        return Err(fmt::Error);
    }
    // A file kernel owns its complete declaration. Counting its semantic
    // children as physical operators would invent work the engine never ran.
    if PHYSICAL && let NodeKind::FileKernel(kernel) = &node.kind {
        return out.write_str(kernel.operation.observed_kind());
    }
    let child = match node.semantic_kind() {
        NodeKind::Scan {
            source,
            columns,
            predicate,
            residual,
            ..
        } => {
            let filtered = predicate.is_some() || residual.is_some();
            return scan(out, source, columns.len(), filtered);
        }
        NodeKind::Pipeline { input, stages } => {
            if PHYSICAL {
                write!(out, "pipeline{}.", stages.len())?;
            }
            for stage in stages.iter().rev() {
                pipeline_stage(&stage.kind, out, budget)?;
            }
            input
        }
        NodeKind::Project { input, expressions } => {
            project(out, expressions)?;
            input
        }
        NodeKind::Limit {
            input,
            offset,
            count,
        } => {
            write!(out, "limit{offset}+{count}/")?;
            input
        }
        NodeKind::Filter { input, .. } => {
            out.push_str("filter/");
            input
        }
        NodeKind::Sort {
            input,
            spec,
            output_prefix,
        } if spec.keys.len() <= 16 => {
            out.push_str("sort");
            for key in &spec.keys {
                direction(out, key.descending, key.nulls);
            }
            write!(out, "{output_prefix:?}/")?;
            input
        }
        NodeKind::Aggregate {
            input,
            spec,
            expansion: None,
            ..
        } if spec.measures.len() <= 16 => {
            write!(out, "group{}", spec.groups.len())?;
            for measure in &spec.measures {
                write!(out, ".{:?}", measure.function)?;
            }
            out.push('/');
            input
        }
        NodeKind::Window { input, spec } if spec.groups.len() == 1 && spec.functions.len() == 1 => {
            window(out, spec)?;
            input
        }
        NodeKind::Set {
            left, right, kind, ..
        } => {
            write!(out, "{kind:?}(")?;
            return children::<PHYSICAL>(left, right, out, budget);
        }
        NodeKind::Join { left, right, spec } if spec.asof.is_none() => {
            let retained = (0..spec.columns.len())
                .filter(|&index| spec.retains(index))
                .count();
            let condition = if spec.condition.is_some() {
                ".residual"
            } else {
                ""
            };
            write!(
                out,
                "{:?}{}.{retained}{condition}(",
                spec.kind,
                spec.left_keys.len()
            )?;
            return children::<PHYSICAL>(left, right, out, budget);
        }
        _ => return Err(fmt::Error),
    };
    describe::<PHYSICAL>(child, out, budget)
}
