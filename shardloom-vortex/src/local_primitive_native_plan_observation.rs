//! Opt-in structural evidence for integration tests. Observe the already bound
//! operators before the first row. Never derive or select an execution plan here.
//! Exclude literals, identifiers, paths and session-specific identities.

use super::{Node, NodeKind, PipelineKind, ScanSource, transform::column_projection};
use crate::relational_query::{
    VortexRelationalNullOrder as Nulls, VortexRelationalWindowFunction as Window,
};
use std::fmt::{self, Write as _};

/// A partial shape must never look like an observed complete tree.
pub(super) fn observe(root: &Node) -> Option<String> {
    let mut output = String::new();
    describe(root, &mut output, &mut 64).ok()?;
    (output.len() <= 1024).then_some(output)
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

// Prefix order. A join has two children. A scan is a leaf. Unpack fused
// stages and include even direct projections so extra invocations are visible.
fn describe(node: &Node, out: &mut String, budget: &mut u8) -> fmt::Result {
    *budget = budget.checked_sub(1).ok_or(fmt::Error)?;
    if out.len() > 1024 {
        return Err(fmt::Error);
    }
    let child = match node.semantic_kind() {
        NodeKind::Scan {
            source,
            columns,
            predicate,
            residual,
            ..
        } => {
            return scan(
                out,
                source,
                columns.len(),
                predicate.is_some() || residual.is_some(),
            );
        }
        NodeKind::Pipeline { input, stages } => {
            for stage in stages.iter().rev() {
                *budget = budget.checked_sub(1).ok_or(fmt::Error)?;
                match &stage.kind {
                    PipelineKind::Project(exprs) if column_projection(exprs) => {
                        write!(out, "project{}/", exprs.len())?;
                    }
                    PipelineKind::Filter(_) => out.push_str("filter/"),
                    PipelineKind::Limit { offset, count } => write!(out, "limit{offset}+{count}/")?,
                    _ => return Err(fmt::Error),
                }
            }
            input
        }
        NodeKind::Project { input, expressions } if column_projection(expressions) => {
            write!(out, "project{}/", expressions.len())?;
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
        NodeKind::Join { left, right, spec } if spec.asof.is_none() && spec.condition.is_none() => {
            let retained = (0..spec.columns.len())
                .filter(|&index| spec.retains(index))
                .count();
            write!(out, "{:?}{}.{retained}(", spec.kind, spec.left_keys.len())?;
            describe(left, out, budget)?;
            out.push(',');
            describe(right, out, budget)?;
            out.push(')');
            return Ok(());
        }
        _ => return Err(fmt::Error),
    };
    describe(child, out, budget)
}
