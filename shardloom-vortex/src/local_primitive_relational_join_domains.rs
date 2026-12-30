//! A disjunction can narrow each input without deciding which pairs pass.
//! Keep the original predicate above the join. The derived restrictions are
//! necessary only, and cannot establish a match or bypass a fallible stage.

use super::{
    BinaryOp, Binder, BoundExpression, DType, JoinKind, Kind, Node, NodeKind, Result, ScanSource,
    Side, combine,
};
use crate::local_primitives::{
    native_relational_expression::PREPARATION_BYTES, native_relational_join::Spec,
    native_relational_probe_filter::ProbeRuntimeFilter,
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

// The scan binder already lowers an OR of equalities to an IN list.
// A mixed arm, e.g. (x = 1 OR y = 2), gives no such proof for x.
const MAX_VALUES: usize = 16;

fn first_equality(mut term: &BoundExpression) -> Option<(&str, &BoundExpression)> {
    while let Kind::Binary(left, BinaryOp::Or, _) = &term.kind {
        term = left;
    }
    equality(term).map(|(name, column, _)| (name, column))
}

fn collect_values<'a>(
    term: &'a BoundExpression,
    name: &str,
    values: &mut Vec<&'a BoundExpression>,
    remaining: &mut usize,
) -> bool {
    if *remaining == 0 {
        return false;
    }
    *remaining -= 1;
    if let Kind::Binary(left, BinaryOp::Or, right) = &term.kind {
        return collect_values(left, name, values, remaining)
            && collect_values(right, name, values, remaining);
    }
    let Some((key, _, value)) = equality(term) else {
        return false;
    };
    if key != name {
        return false;
    }
    if !values.iter().any(|other| other.same_expression(value)) {
        if values.len() == MAX_VALUES {
            return false;
        }
        values.push(value);
    }
    true
}

/// Convert only domains we just derived from bounded, typed equalities.
/// Lower through the scan provider once, using the join's output names.
/// Runtime filters will follow the actual sides and aliases after ordering.
pub(super) fn deferred(
    spec: &Spec,
    domains: &[BoundExpression],
) -> Option<std::sync::Arc<[ProbeRuntimeFilter]>> {
    let mut filters = Vec::new();
    for expr in domains {
        let (name, column) = first_equality(expr)?;
        // Only text needs a held-value proof. Keep potentially unbounded
        // scalar copies out of the optional runtime predicate.
        if !matches!(column.dtype, DType::Utf8(_)) || !short_alternatives(expr) {
            continue;
        }
        let (_, dtype) = spec.fields.iter().find(|(output, _)| output == name)?;
        let source = DType::struct_(
            [(name.to_owned(), dtype.clone())],
            super::Nullability::NonNullable,
        );
        let aliases = [(name.to_owned(), name.to_owned())].into();
        if let Some((predicate, false)) =
            super::provider::scan_predicate(expr, &aliases, &source, None)
        {
            filters.push(ProbeRuntimeFilter {
                probe_columns: vec![name.to_owned()],
                key_predicate: Some(predicate),
                membership: None,
                empty_build: false,
            });
        }
    }
    (!filters.is_empty()).then(|| filters.into())
}

fn short_alternatives(expr: &BoundExpression) -> bool {
    if let Kind::Binary(left, BinaryOp::Or, right) = &expr.kind {
        return short_alternatives(left) && short_alternatives(right);
    }
    let Some((_, _, value)) = equality(expr) else {
        return false;
    };
    matches!(&value.kind, Kind::Literal(scalar) if matches!(scalar.dtype(), DType::Utf8(_)) && scalar.as_utf8().value().is_some_and(|val| val.as_str().len() <= 128))
}

impl Binder<'_> {
    pub(super) fn allows_join_domains(&self, node: &Node, require_proof: bool) -> bool {
        match &node.kind {
            NodeKind::Join { left, right, spec } => {
                matches!(spec.kind, JoinKind::Inner | JoinKind::Cross)
                    && spec.asof.is_none()
                    && spec.condition.is_none()
                    && spec.retained.is_none()
                    && self.allows_join_domains(left, require_proof)
                    && self.allows_join_domains(right, require_proof)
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
                    && (!require_proof
                        || node
                            .fields
                            .iter()
                            .all(|(name, _)| self.infallible_held_field(node, name)))
            }
            _ => false,
        }
    }

    pub(super) fn derive_join_domains(
        &mut self,
        spec: &Spec,
        branches: &[Vec<BoundExpression>],
        domains: &mut Vec<BoundExpression>,
    ) -> Result<()> {
        // One-sided predicates can already move intact. Across two
        // inputs, only the constrained column needs an equality in every
        // branch. Its peer can have a range or a different condition.
        if domains.len() >= MAX_DOMAINS || branches.is_empty() || branches.iter().any(Vec::is_empty)
        {
            return Ok(());
        }
        let (mut left, mut right) = (false, false);
        for term in branches.iter().flatten() {
            term.visit_columns(&mut |name| {
                match spec
                    .visible_columns()
                    .find(|(output, _, _)| *output == name)
                {
                    Some((_, Side::Left, _)) => left = true,
                    Some((_, Side::Right, _)) => right = true,
                    None => {}
                }
                Ok(())
            })?;
            if left && right {
                break;
            }
        }
        if !(left && right) {
            return Ok(());
        }
        for (i, term) in branches[0].iter().enumerate() {
            let Some((name, column)) = first_equality(term) else {
                continue;
            };
            if branches[0][..i]
                .iter()
                .filter_map(first_equality)
                .any(|(seen, _)| seen == name)
            {
                continue;
            }
            if domains.len() == MAX_DOMAINS {
                break;
            }
            let mut values = Vec::new();
            if !branches.iter().all(|row| {
                row.iter().any(|item| {
                    let start = values.len();
                    let mut remaining = 2 * MAX_VALUES - 1;
                    if collect_values(item, name, &mut values, &mut remaining) {
                        return true;
                    }
                    // Never keep a valid prefix of an unproved alternative.
                    values.truncate(start);
                    false
                })
            }) || values.len() < 2
            {
                continue;
            }
            // The union of values is bounded independently of branch count.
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
