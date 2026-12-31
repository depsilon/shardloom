//! A keyed existence predicate can hide the consumer's order demand until
//! both operands have types. Change only which input of one inner join is
//! retained. The membership tests, join tree and selected fields stay put.
use super::{Binder, DType, JoinKind, Node, NodeKind, ScanSource, Side, cross::Order};
use crate::local_primitives::native_relational_join::Spec;

fn signed_keys(node: &Node, keys: &[String]) -> bool {
    keys.iter().all(|name| {
        node.fields
            .iter()
            .any(|(n, t)| n == name && matches!(t, DType::Primitive(p, _) if p.is_signed_int()))
    })
}

pub(in crate::local_primitives::prepared_relational) fn keyed_inner(
    spec: &Spec,
    left: &Node,
    right: &Node,
) -> bool {
    spec.kind == JoinKind::Inner
        && spec.asof.is_none()
        && spec.condition.is_none()
        && !spec.left_keys.is_empty()
        && signed_keys(left, &spec.left_keys)
        && signed_keys(right, &spec.right_keys)
}

/// Consider only independent scans with their existing filters. Limits,
/// computed projections, retained inputs and external callbacks keep their
/// input order. Do not turn a fallible streamed probe into a full build.
fn owned_join_scan(mut node: &Node) -> Option<&Node> {
    while let NodeKind::Filter { input, predicate } = &node.kind {
        if !predicate.is_infallible_for_join_pushdown(true) {
            return None;
        }
        node = input;
    }
    let NodeKind::Scan {
        source: ScanSource::Batch { .. } | ScanSource::File(_),
        plan,
        residual: None,
        ..
    } = &node.kind
    else {
        return None;
    };
    if plan.source_order_limit.is_some()
        || plan.source_order_offset != 0
        || !plan.embedded_derived_column_rewrites.is_empty()
        || !node.fields.iter().all(|(_, dtype)| match dtype {
            DType::Bool(_) | DType::Utf8(_) => true,
            DType::Primitive(p, _) => p.is_int(),
            DType::Extension(_) => crate::native_temporal::accepts_all_storage_values(dtype),
            _ => false,
        })
    {
        return None;
    }
    Some(node)
}

impl Binder<'_> {
    /// A scalar count or fully ordered grouped count cannot observe which
    /// probe first supplies a match. A signed min/max witness is also
    /// independent of probe order. Prove every intervening stage on the
    /// bound tree, after validation-only slots and aliases are established.
    pub(super) fn orient_existence_probe(&self, mut node: &mut Node) {
        if self.product_order != Order::Commutative || self.projection_scope(node).is_none() {
            return;
        }
        let mut saw_witness = false;
        while let NodeKind::Join { left, right, spec } = &mut node.kind {
            if spec.ordered_witnesses(&left.fields).is_some() {
                if owned_join_scan(right).is_none() {
                    return;
                }
                saw_witness = true;
            } else if saw_witness && keyed_inner(spec, left, right) {
                let Some(build) = owned_join_scan(right) else {
                    return;
                };
                if let Some(probe) = owned_join_scan(left) {
                    if let Some(costs) = self.product_costs(&[probe, build])
                        && costs[0] < costs[1]
                    {
                        std::mem::swap(left, right);
                        std::mem::swap(&mut spec.left_keys, &mut spec.right_keys);
                        for (side, _) in &mut spec.columns {
                            *side = match side {
                                Side::Left => Side::Right,
                                Side::Right => Side::Left,
                            };
                        }
                    }
                    return;
                }
            } else {
                return;
            }
            node = left;
        }
    }
}
