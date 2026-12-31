//! Fuse adjacent ordered semi and anti probes only when both bind to
//! the same original coordinates. Keep the positive join's key filter,
//! worker admission and checked gather. The exclusion never filters keys.

use super::{
    BoundPredicate, Node, NodeKind, PipelineKind, PreparedVortexRelational, ScanSource, join_probe,
    native_relational_join::Spec,
    native_relational_probe_filter::is_infallible_payload_dtype,
    source_path::{ScanPath, Step},
};
use crate::relational_query::{VortexRelationalJoinKind as Kind, VortexRelationalSide as Side};
use shardloom_core::ComparisonOp;

pub(super) struct Pair<'a> {
    pub(super) probe: &'a Node,
    pub(super) build: &'a Node,
    pub(super) combined: Spec,
    pub(super) predicate: &'a BoundPredicate,
    pub(super) op: ComparisonOp,
    pub(super) reversed: bool,
}

pub(super) fn simple(path: &ScanPath<'_, '_>) -> bool {
    let plan = path.plan;
    plan.filter.is_none()
        && plan.pushdown_predicate.is_none()
        && plan.residual_predicate.is_none()
        && plan.source_order_limit.is_none()
        && plan.source_order_offset == 0
        && plan.embedded_derived_column_rewrites.is_empty()
        && path.residual.is_none()
        && !path.finite_float_predicate
        && path.fields.len() == path.columns.len()
        && path
            .fields
            .iter()
            .zip(path.columns)
            .all(|((name, dtype), source)| {
                name == source
                    && (dtype.is_int() || crate::native_temporal::accepts_all_storage_values(dtype))
            })
        && path
            .steps
            .iter()
            .all(|step| matches!(step, Step::ProjectionKernel(_)))
}

pub(super) fn unfiltered(right: &Node) -> Option<(&Node, &BoundPredicate)> {
    match &right.kind {
        NodeKind::Filter { input, predicate } => Some((input, predicate)),
        NodeKind::Pipeline { input, stages } if stages.len() == 1 => {
            let PipelineKind::Filter(predicate) = &stages[0].kind else {
                return None;
            };
            Some((input, predicate))
        }
        _ => None,
    }
}

impl<'a> Pair<'a> {
    pub(super) fn admit(
        prepared: &PreparedVortexRelational,
        left: &'a Node,
        right: &'a Node,
        spec: &Spec,
    ) -> Option<Self> {
        if spec.kind != Kind::LeftAnti {
            return None;
        }
        let NodeKind::Join {
            left: probe,
            right: inner_build,
            spec: inner,
        } = &left.kind
        else {
            return None;
        };
        if inner.kind != Kind::LeftSemi || inner.right_keys != spec.right_keys {
            return None;
        }
        let (probe_idx, build_idx, op, reversed) = spec.ordered_witnesses(&left.fields)?;
        let (base_probe, base_build, ..) = inner.ordered_witnesses(&probe.fields)?;
        let source = |name: &str| {
            inner.visible_columns().find_map(|(output, side, input)| {
                (side == Side::Left && output == name).then_some(input)
            })
        };
        let condition = spec.condition.as_ref()?;
        let base = inner.condition.as_ref()?;
        if source(&spec.left_keys[0])? != inner.left_keys[0]
            || source(&condition.columns[probe_idx].1)? != base.columns[base_probe].1
            || condition.columns[build_idx].1 != base.columns[base_build].1
        {
            return None;
        }

        // A rejected probe no longer passes through the first gather.
        // Account for its validation-only payloads too. Only a preceding
        // checked join can supply text or decimal evidence here.
        let checked = matches!(probe.semantic_kind(), NodeKind::Join { .. });
        if !inner.fields.iter().all(|(_, dtype)| {
            is_infallible_payload_dtype(dtype)
                || crate::native_temporal::accepts_all_storage_values(dtype)
                || checked && join_probe::intake_validated(dtype)
        }) {
            return None;
        }
        let (build, predicate) = unfiltered(right)?;
        if !predicate.is_infallible_for_join_pushdown(true) {
            return None;
        }
        let outer = ScanPath::build(prepared, build, &[])?;
        let inner_path = ScanPath::build(prepared, inner_build, &[])?;
        match (outer.source, inner_path.source) {
            (ScanSource::File(a), ScanSource::File(b)) if a == b => {}
            (ScanSource::Batch { index: a, .. }, ScanSource::Batch { index: b, .. })
                if a == b && !prepared.batch_sources.get(*a)?.external() => {}
            _ => return None,
        }
        if !simple(&outer)
            || !simple(&inner_path)
            || !inner_path
                .fields
                .iter()
                .all(|field| outer.fields.contains(field))
        {
            return None;
        }

        let mut combined = inner.clone();
        combined.fields.clone_from(&spec.fields);
        combined.retained.clone_from(&spec.retained);
        combined.columns = spec
            .columns
            .iter()
            .map(|(_, name)| Some((Side::Left, source(name)?.to_owned())))
            .collect::<Option<_>>()?;
        Some(Self {
            probe,
            build,
            combined,
            predicate,
            op,
            reversed,
        })
    }
}
