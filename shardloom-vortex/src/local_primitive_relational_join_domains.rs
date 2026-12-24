//! A disjunction can narrow each input without deciding which pairs pass.
//! Keep the original predicate above the join. The derived restrictions are
//! necessary only, and cannot establish a match or bypass a fallible stage.

use super::{
    BinaryOp, Binder, BoundExpression, DType, JoinKind, Kind, Node, NodeKind, Result, ScanSource,
    Side, combine,
};
use crate::local_primitives::{
    native_relational_expression::PREPARATION_BYTES, native_relational_join::Spec,
};
use shardloom_core::ComparisonOp;

// Bound inferred plan growth independent of the number of columns and joins.
const MAX_DOMAINS: usize = 4;

fn equality(expr: &BoundExpression) -> Option<(&str, &BoundExpression, &BoundExpression)> {
    let Kind::Compare(left, ComparisonOp::Eq, right) = &expr.kind else {
        return None;
    };
    let (column, value) = match (&left.kind, &right.kind) {
        (Kind::Column(_), Kind::Literal(_)) => (left, right),
        (Kind::Literal(_), Kind::Column(_)) => (right, left),
        _ => return None,
    };
    let (Kind::Column(name), Kind::Literal(literal)) = (&column.kind, &value.kind) else {
        return None;
    };
    (name.len() <= 256
        && literal.is_valid()
        && (column.dtype.is_int() || matches!(column.dtype, DType::Utf8(_) | DType::Bool(_)))
        && column.dtype.as_nonnullable() == value.dtype.as_nonnullable())
    .then_some((name, column, value))
}

impl Binder<'_> {
    pub(super) fn allows_join_domains(&self, node: &Node) -> bool {
        match &node.kind {
            NodeKind::Join { left, right, spec } => {
                matches!(spec.kind, JoinKind::Inner | JoinKind::Cross)
                    && spec.asof.is_none()
                    && spec.condition.is_none()
                    && spec.retained.is_none()
                    && self.allows_join_domains(left)
                    && self.allows_join_domains(right)
            }
            // A private columnar scan validates the typed batch on intake.
            // No caller-owned producer or computed expression may be skipped.
            NodeKind::Scan {
                source: ScanSource::Batch { index, .. },
                plan,
                residual: None,
                ..
            } => {
                !self.batch_sources.values[*index].external()
                    && plan.source_order_limit.is_none()
                    && plan.embedded_derived_column_rewrites.is_empty()
                    && node.fields.iter().all(|(_, dtype)| {
                        crate::local_primitives::prepared_relational::join_probe::intake_validated(
                            dtype,
                        )
                    })
            }
            NodeKind::Scan {
                source: ScanSource::File(_),
                residual: None,
                ..
            } => {
                self.projection_scope(node).is_some()
                    && node
                        .fields
                        .iter()
                        .all(|(name, _)| self.infallible_held_field(node, name))
            }
            _ => false,
        }
    }

    /// A small build can validate its own held text during the existing
    /// build scan. Keep the predicate off the scan until that proof exists.
    pub(super) fn defer_build_domain(
        &self,
        node: &mut Node,
        mut predicate: BoundExpression,
    ) -> Result<()> {
        let NodeKind::Join { spec, right, .. } = &mut node.kind else {
            return Ok(());
        };
        let NodeKind::Scan {
            source: ScanSource::File(_),
            plan,
            residual: None,
            ..
        } = &right.kind
        else {
            return Ok(());
        };
        if spec.kind != JoinKind::Inner
            || spec.asof.is_some()
            || spec.condition.is_some()
            || spec.build_domain.is_some()
            || spec.right_keys.is_empty()
            || spec.retained.is_some()
            || self.projection_scope(right).is_none()
            || plan.residual_predicate.is_some()
            || right.upper_rows(&self.sources.values).is_none_or(|rows| {
                rows > crate::local_primitives::prepared_relational::BATCH_ROWS as u64
            })
            || !right.fields.iter().any(|(_, dtype)| matches!(dtype, DType::Utf8(_)))
            || !right.fields.iter().all(|(_, dtype)| matches!(dtype, DType::Utf8(_)) ||
                crate::local_primitives::native_relational_probe_filter::is_infallible_payload_dtype(dtype))
        {
            return Ok(());
        }
        let mut referenced = std::collections::BTreeSet::new();
        predicate.visit_columns(&mut |name| {
            referenced.insert(name.to_owned());
            Ok(())
        })?;
        if super::join_pushdown_side(spec, &referenced) == Some(Side::Right)
            && predicate.remap_columns(&super::join_side_column_map(spec, Side::Right, &referenced))
        {
            spec.build_domain = Some(predicate.into());
        }
        Ok(())
    }

    pub(super) fn derive_join_domains(
        &mut self,
        spec: &Spec,
        branches: &[Vec<BoundExpression>],
        domains: &mut Vec<BoundExpression>,
    ) -> Result<()> {
        // A single-side OR already goes to that side. Require constraints
        // on both sides, and never rederive a domain from a generated OR.
        if domains.len() >= MAX_DOMAINS || branches.iter().any(|row| row.len() < 2) {
            return Ok(());
        }
        let side = |name: &str| {
            spec.visible_columns()
                .find_map(|(output, side, _)| (output == name).then_some(side))
        };
        let constrained = |s| {
            branches[0]
                .iter()
                .filter_map(equality)
                .any(|(name, _, _)| side(name) == Some(s))
        };
        if !constrained(Side::Left) || !constrained(Side::Right) {
            return Ok(());
        }
        for (i, term) in branches[0].iter().enumerate() {
            let Some((name, column, _)) = equality(term) else {
                continue;
            };
            if branches[0][..i]
                .iter()
                .filter_map(equality)
                .any(|(seen, _, _)| seen == name)
            {
                continue;
            }
            if domains.len() == MAX_DOMAINS {
                break;
            }
            let mut values: Vec<&BoundExpression> = Vec::new();
            for row in branches {
                let Some((_, _, value)) = row
                    .iter()
                    .filter_map(equality)
                    .find(|(key, _, _)| *key == name)
                else {
                    values.clear();
                    break;
                };
                if !values.iter().any(|other| other.same_expression(value)) {
                    values.push(value);
                }
            }
            if values.len() < 2 {
                continue;
            }
            // At most 16 branches were admitted by the common factor pass.
            // Each equality needs two leaves, one comparison and at most
            // one OR. Literal scalars share the existing admitted buffers.
            let bytes = values.len() * 4 * PREPARATION_BYTES;
            if !crate::owned_buffers::has_headroom(self.session.memory(), bytes as u64) {
                break;
            }
            self.charge(bytes)?;
            let tests = values
                .into_iter()
                .map(|value| {
                    let Kind::Literal(scalar) = &value.kind else {
                        unreachable!()
                    };
                    let left =
                        BoundExpression::new(column.dtype.clone(), Kind::Column(name.to_owned()));
                    let right =
                        BoundExpression::new(value.dtype.clone(), Kind::Literal(scalar.clone()));
                    BoundExpression::new(
                        DType::Bool(column.dtype.nullability()),
                        Kind::Compare(Box::new(left), ComparisonOp::Eq, Box::new(right)),
                    )
                })
                .collect();
            domains.push(combine(tests, BinaryOp::Or).expect("two or more alternatives"));
        }
        Ok(())
    }
}
