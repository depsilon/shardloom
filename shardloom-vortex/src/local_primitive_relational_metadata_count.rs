//! Resolve scalar input only through the same lossless source projections
//! used by ranking and output. No metadata is trusted across a filter or limit.

use super::{
    Metrics, NativeExecutionContext, Node, NodeKind, ReservedVec, Result,
    native_relational_aggregate::{Aggregate, Function, Program, Spec},
    source_path,
};
use crate::universal_format_io::demanded::IntegerColumn;
use shardloom_core::native_io_decisions::{
    NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
};

pub(super) fn eligible_root(mut node: &Node) -> bool {
    while let NodeKind::Limit { input, .. } = &node.kind {
        node = input;
    }
    matches!(&node.kind,
        NodeKind::Aggregate { input, spec, expansion: None, .. }
            if spec.is_scalar_count_all() && source_path::projected_batch(input).is_some())
}

pub(super) fn complete<'a>(
    node: &Node,
    program: &'a Program,
    metrics: &Metrics<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Aggregate<'a>>> {
    if program.is_scalar_count_all() {
        let Some(rows) = source_count(node, metrics, context)? else {
            return Ok(None);
        };
        let mut aggregate = Aggregate::new(program, context.memory())?;
        aggregate.add_metadata_count(rows, context)?;
        return Ok(Some(aggregate));
    }
    if metrics.spill.is_some() {
        return Ok(None);
    }
    source_totals(node, program, metrics, context)
}

fn source_count(
    node: &Node,
    metrics: &Metrics<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<u64>> {
    let Some(input) = metrics.input else {
        context.record_capability_decision(
            NativeIoCapability::MetadataCount,
            NativeIoDecisionOutcome::Declined,
            NativeIoDecisionReason::SourceCapabilityUnavailable,
            NativeIoObservedWork::default(),
        )?;
        return Ok(None);
    };
    let Some(index) = source_path::projected_batch(node) else {
        context.record_capability_decision(
            NativeIoCapability::MetadataCount,
            NativeIoDecisionOutcome::Declined,
            NativeIoDecisionReason::RequiredValueEvaluation,
            NativeIoObservedWork::default(),
        )?;
        return Ok(None);
    };
    input.metadata_aggregate(index, &mut [], context)
}

fn accepts_integer_facts(spec: &Spec) -> bool {
    spec.groups.is_empty()
        && spec.group_names.is_empty()
        && !spec.measures.is_empty()
        && spec.fields.len() == spec.measures.len()
        && spec.measures.len() <= super::super::footer_aggregate::MAX_MEASURES
        && spec.admits_parallel_range_merge()
        && spec.measures.iter().all(|m| {
            m.filter_column.is_none()
                && matches!(
                    m.function,
                    Function::Sum | Function::Avg | Function::Count | Function::Min | Function::Max
                )
        })
}

/// Resolve each physical column once, even for SUM, AVG and COUNT of
/// different aliases. Slots refer to this one complete source generation.
fn source_totals<'a>(
    node: &Node,
    program: &'a Program,
    metrics: &Metrics<'_>,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Aggregate<'a>>> {
    let Some(input) = metrics.input else {
        return Ok(None);
    };
    let Some(spec) = program.plain_measures() else {
        return Ok(None);
    };
    if !accepts_integer_facts(spec) {
        return Ok(None);
    }
    let Some(index) = source_path::projected_batch(node) else {
        return Ok(None);
    };
    let Some(mut columns) =
        ReservedVec::<IntegerColumn<'_>>::try_with_capacity(context.memory(), spec.measures.len())?
    else {
        return Ok(None);
    };
    let mut slots = [None; super::super::footer_aggregate::MAX_MEASURES];
    for (measure, slot) in spec.measures.iter().zip(&mut slots) {
        let Some(name) = &measure.column else {
            if measure.function != Function::Count {
                return Ok(None);
            }
            continue;
        };
        let Some(ptype) = measure.input_ptype.filter(|p| p.is_signed_int()) else {
            return Ok(None);
        };
        let Some((scan, physical)) = source_path::physical_column(node, name) else {
            return Ok(None);
        };
        if !scan.fields.iter().any(|(n, dt)| {
            n == physical && matches!(dt,super::DType::Primitive(p,_) if *p == ptype)
        }) {
            return Ok(None);
        }
        let needs_sum = matches!(measure.function, Function::Sum | Function::Avg);
        let needs_bounds = matches!(measure.function, Function::Min | Function::Max);
        *slot = Some(
            if let Some(i) = columns.values.iter().position(|col| col.name == physical) {
                columns.values[i].needs_sum |= needs_sum;
                columns.values[i].needs_bounds |= needs_bounds;
                i
            } else {
                let i = columns.values.len();
                columns.push(IntegerColumn {
                    name: physical,
                    ptype,
                    needs_sum,
                    needs_bounds,
                    facts: crate::universal_format_io::demanded::IntegerFacts::default(),
                })?;
                i
            },
        );
    }
    if columns.values.is_empty() {
        return Ok(None);
    }
    let rows = if let Some(rows) = input.metadata_aggregate(index, &mut columns.values, context)? {
        super::add(
            &metrics.metadata_integer_columns,
            columns.values.len() as u64,
        )?;
        super::add(&metrics.metadata_integer_rows, rows)?;
        rows
    } else {
        // No reader can supply just a subset of the proof. A declined
        // metadata attempt may already have filled a constant column.
        if !columns.values.iter().any(|column| column.needs_sum) {
            return Ok(None);
        }
        let mut completed = None;
        input.with_execution(&mut |execution| {
            completed = execution.consume_integer_pages(index, &mut columns.values, context)?;
            Ok(())
        })?;
        let Some(rows) = completed else {
            return Ok(None);
        };
        rows
    };
    Aggregate::from_integer_facts(
        spec,
        rows,
        &columns.values,
        &slots[..spec.measures.len()],
        context,
    )
    .map(Some)
}
