//! Only row-preserving, noncomputing views may use exact source cardinality.

use super::{
    Metrics, NativeExecutionContext, Node, NodeKind, PipelineKind, Result, ScanSource,
    native_relational_expression,
};
use shardloom_core::native_io_decisions::{
    NativeIoCapability, NativeIoDecisionOutcome, NativeIoDecisionReason, NativeIoObservedWork,
};

pub(super) fn eligible_root(mut node: &Node) -> bool {
    while let NodeKind::Limit { input, .. } = &node.kind {
        node = input;
    }
    matches!(&node.kind,
        NodeKind::Aggregate { input, spec, expansion: None, .. }
            if spec.is_scalar_count_all() && source_index(input).is_some())
}

pub(super) fn source_count(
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
    let Some(index) = source_index(node) else {
        context.record_capability_decision(
            NativeIoCapability::MetadataCount,
            NativeIoDecisionOutcome::Declined,
            NativeIoDecisionReason::RequiredValueEvaluation,
            NativeIoObservedWork::default(),
        )?;
        return Ok(None);
    };
    input.metadata_count(index, context)
}

fn source_index(mut node: &Node) -> Option<usize> {
    loop {
        match &node.kind {
            NodeKind::Project {
                input,
                expressions,
            } if direct(expressions) => node = input,
            NodeKind::Pipeline { input, stages }
                if stages.iter().all(|stage| {
                    matches!(&stage.kind, PipelineKind::Project(expressions) if direct(expressions))
                }) => node = input,
            NodeKind::Scan {
                source: ScanSource::Batch { index, .. },
                predicate: None,
                residual: None,
                plan,
                ..
            } if plan.filter.is_none()
                && plan.residual_predicate.is_none()
                && plan.embedded_derived_column_rewrites.is_empty()
                && plan.source_order_limit.is_none() => return Some(*index),
            _ => return None,
        }
    }
}

fn direct(expressions: &[native_relational_expression::Expression]) -> bool {
    expressions.iter().all(|expression| {
        matches!(
            expression.kind,
            native_relational_expression::Kind::Column(_)
        )
    })
}
