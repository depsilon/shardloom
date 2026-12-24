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
    if !safe_domain(&a.dtype) || a.dtype.as_nonnullable() != b.dtype.as_nonnullable() {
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

// Key lookup already proved every mandatory equality on a matching
// pair. Remove these tests before collecting column demand. The same
// bound condition must reach execution when a caller supplies keys and
// the residual separately or keeps the original ON expression.
pub(super) fn residual(expression: Expression, join: &JoinInput<'_>) -> Option<Expression> {
    fn contains_key(expr: &Expression, join: &JoinInput<'_>) -> bool {
        match &expr.kind {
            Kind::Binary(a, BinaryOp::And, b) => contains_key(a, join) || contains_key(b, join),
            _ => key_test(expr, join),
        }
    }
    if join.keys.is_empty()
        || !expression.is_infallible_for_join_pushdown(true)
        || !contains_key(&expression, join)
    {
        return Some(expression);
    }
    let mut parts = Vec::new();
    expression.split_conjuncts(&mut parts);
    parts.retain(|expr| !key_test(expr, join));
    conjoin_bound_expressions(parts)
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
        let Some(condition) = self.join_condition(join, left, &right.fields)? else {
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
        if !can_push
            || condition.columns.is_empty()
            || condition
                .columns
                .iter()
                .any(|(side, _)| *side != super::Side::Right)
        {
            return Ok(Some(condition));
        }
        let map = condition
            .fields
            .into_iter()
            .zip(condition.columns)
            .map(|((name, _), (_, local))| (name, local))
            .collect::<BTreeMap<_, _>>();
        let mut predicate = condition.expression;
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
