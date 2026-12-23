//! A right-only ON restriction can be evaluated once by the existing
//! scan/filter path before building the join. A WHERE restriction on a
//! null-extended row has different semantics and never enters here.

use super::{Binder, DType, JoinInput, JoinKind, Node, NodeKind, Result, failed, field};
use super::{scan::conjoin_bound_expressions, source_demand::ProjectionScope};
use crate::local_primitives::{
    native_relational_expression::{Expression, Kind},
    native_relational_join::Condition,
};
use shardloom_core::{BinaryOp, ComparisonOp};
use std::collections::BTreeMap;

// The frontend may retain the entire ON predicate when even one conjunct
// is not an equality. Only remove redundant, exact, mandatory key tests.
fn key_test(expr: &Expression, join: &JoinInput<'_>) -> bool {
    let Kind::Compare(a, ComparisonOp::Eq, b) = &expr.kind else {
        return false;
    };
    let (Kind::Column(x), Kind::Column(y)) = (&a.kind, &b.kind) else {
        return false;
    };
    if a.dtype.as_nonnullable() != b.dtype.as_nonnullable() {
        return false;
    }
    let same_pair = |x: &str, y: &str| {
        join.keys.iter().any(|key| {
            x.strip_prefix("left.") == Some(key.left.as_str())
                && y.strip_prefix("right.") == Some(key.right.as_str())
        })
    };
    same_pair(x, y) || same_pair(y, x)
}

// Inspect by reference so an ineligible ON tree stays exactly as bound.
fn build_columns(
    expr: &Expression,
    join: &JoinInput<'_>,
    map: &mut BTreeMap<String, String>,
) -> Result<bool> {
    if let Kind::Binary(left, BinaryOp::And, right) = &expr.kind {
        return Ok(build_columns(left, join, map)? && build_columns(right, join, map)?);
    }
    if key_test(expr, join) {
        return Ok(true);
    }
    let mut only_build = true;
    expr.visit_columns(&mut |name| {
        if let Some(local) = name.strip_prefix("right.") {
            map.insert(name.to_owned(), local.to_owned());
        } else {
            only_build = false;
        }
        Ok(())
    })?;
    Ok(only_build)
}

fn safe_domain(dtype: &DType) -> bool {
    match dtype {
        DType::Bool(_) | DType::Utf8(_) => true,
        DType::Primitive(p, _) => p.is_signed_int() || p.is_unsigned_int(),
        _ => false,
    }
}

impl Binder<'_> {
    pub(super) fn bind_join_predicate(
        &mut self,
        join: &JoinInput<'_>,
        left: &[(String, DType)],
        right: &mut Node,
    ) -> Result<Option<Condition>> {
        let before = self.metadata.bytes();
        let Some(condition) = self.join_condition(join.condition, left, &right.fields)? else {
            return Ok(None);
        };
        let metadata = self.metadata.bytes() - before;
        if join.keys.is_empty()
            || !matches!(
                join.kind,
                JoinKind::Inner | JoinKind::Left | JoinKind::LeftSemi | JoinKind::LeftAnti
            )
            || !matches!(right.kind, NodeKind::Scan { .. })
            || !condition.expression.is_infallible_for_join_pushdown(true)
            || !condition.fields.iter().all(|(_, t)| safe_domain(t))
        {
            return Ok(Some(condition));
        }
        // Never turn a caller-owned producer into a private filtered build,
        // or hide value checks owed by held inputs and floating keys.
        let can_push = match self.projection_scope(right) {
            Some(ProjectionScope::Local) => true,
            Some(ProjectionScope::Held) => right
                .fields
                .iter()
                .all(|(name, _)| self.infallible_held_field(right, name)),
            None => return Ok(Some(condition)),
        };
        for key in join.keys {
            if !safe_domain(field(&right.fields, key.right.as_str())?) {
                return Ok(Some(condition));
            }
        }
        let mut map = BTreeMap::new();
        if !build_columns(&condition.expression, join, &mut map)? || map.is_empty() {
            return Ok(Some(condition));
        }
        let mut parts = Vec::new();
        condition.expression.split_conjuncts(&mut parts);
        parts.retain(|expr| !key_test(expr, join));
        let mut predicate =
            conjoin_bound_expressions(parts).ok_or_else(|| failed("empty build predicate"))?;
        if !can_push {
            // Hash lookup already proved the mandatory equalities. Keep the
            // remaining predicate at the join, in its original scope, so no
            // payload is read or rejected on a key that never matched.
            let (fields, columns) = condition
                .fields
                .into_iter()
                .zip(condition.columns)
                .filter(|((name, _), _)| map.contains_key(name))
                .unzip();
            return Ok(Some(Condition {
                expression: predicate,
                fields,
                columns,
            }));
        }
        if !predicate.remap_columns(&map) {
            return Err(failed("unmapped build predicate column"));
        }
        if self
            .push_into_join_child(right, predicate, metadata)?
            .is_some()
        {
            return Err(failed("expected an infallible build filter"));
        }
        Ok(None)
    }
}
