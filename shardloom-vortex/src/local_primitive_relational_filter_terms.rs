//! Preserve one conjunction's row comparisons as a single typed filter.
//! Literal bounds can reach the reader before a residual selection is
//! installed. Nothing crosses an existing filter or producer boundary.

use super::{
    Binder, BoundExpression, Kind, Node, NodeKind, Result, ScanSource, conjoin_bound_expressions,
};
use crate::local_primitives::prepared_relational::join_probe::safe_storage;
use shardloom_core::BinaryOp;

fn total_comparison(expr: &BoundExpression) -> bool {
    let Kind::Compare(left, _, right) = &expr.kind else {
        return false;
    };
    matches!(left.kind, Kind::Column(_))
        && matches!(right.kind, Kind::Literal(_) | Kind::Column(_))
        && left.dtype.as_nonnullable() == right.dtype.as_nonnullable()
        && safe_storage(&left.dtype)
        && expr.filter_recipe().is_some()
        && !expr.has_descendant_reuse()
}

fn row_comparison(expr: &BoundExpression) -> bool {
    matches!(&expr.kind, Kind::Compare(left, _, right)
        if matches!(left.kind, Kind::Column(_)) && matches!(right.kind, Kind::Column(_)))
}

impl Binder<'_> {
    /// The callback and held-memory boundaries keep their original source
    /// demand. Even an infallible comparison may not cross a row limit.
    fn accepts_row_terms(&self, node: &Node) -> bool {
        let NodeKind::Scan {
            source,
            plan,
            residual: None,
            ..
        } = &node.before_column_projections().kind
        else {
            return false;
        };
        plan.source_order_limit.is_none()
            && plan.source_order_offset == 0
            && plan.residual_predicate.is_none()
            && plan.embedded_derived_column_rewrites.is_empty()
            && match source {
                ScanSource::File(_) => true,
                ScanSource::Batch { index, .. } => !self.batch_sources.values[*index].external(),
                ScanSource::Memory(_) => false,
                #[cfg(feature = "vortex-write")]
                ScanSource::OwnedArray { .. } => false,
            }
    }

    /// A source predicate can express literal bounds, but not comparisons
    /// between fields. Bind all bounds together so the reader sees one
    /// predicate and the binder only reserves lowering credit once.
    pub(in super::super) fn bind_scan_filter(
        &mut self,
        node: &mut Node,
        expr: BoundExpression,
        bytes: u64,
    ) -> Result<Option<BoundExpression>> {
        if !matches!(expr.kind, Kind::Binary(_, BinaryOp::And, _))
            || expr.filter_recipe().is_none()
            || !mixed_terms(&expr)
            || !self.accepts_row_terms(node)
        {
            return Ok((!self.push_scan_filter(node, &expr, bytes)?).then_some(expr));
        }
        let mut terms = Vec::new();
        expr.split_conjuncts(&mut terms);
        let (rows, bounds) = terms.into_iter().partition(row_comparison);
        let rows = conjoin_bound_expressions(rows).expect("mixed filter includes row comparisons");
        let bounds = conjoin_bound_expressions(bounds).expect("mixed filter includes bounds");
        if self.push_scan_filter(node, &bounds, bytes)? {
            return Ok(Some(rows));
        }
        // Both parts are total, including on NULL. If the provider declines
        // or the memory grant is too small, evaluate the whole conjunction.
        Ok(conjoin_bound_expressions(vec![rows, bounds]))
    }
}

fn mixed_terms(expr: &BoundExpression) -> bool {
    fn visit(expr: &BoundExpression, row: &mut bool, bound: &mut bool) -> bool {
        if expr.reuse_output.is_some() {
            return false;
        }
        if let Kind::Binary(left, BinaryOp::And, right) = &expr.kind {
            return visit(left, row, bound) && visit(right, row, bound);
        }
        if !total_comparison(expr) {
            return false;
        }
        if row_comparison(expr) {
            *row = true;
        } else {
            *bound = true;
        }
        true
    }
    let (mut row, mut bound) = (false, false);
    visit(expr, &mut row, &mut bound) && row && bound
}

/// Queue a run on one join input. Only infallible comparisons with an
/// existing typed recipe may share a mask. Flush before another expression,
/// preserving the placement of fallible operations.
#[derive(Default)]
pub(super) struct RowTerms {
    terms: Vec<BoundExpression>,
}

impl RowTerms {
    pub(super) fn defer(
        &mut self,
        binder: &mut Binder<'_>,
        child: &mut Node,
        expr: BoundExpression,
    ) -> Result<Option<BoundExpression>> {
        if !total_comparison(&expr) {
            self.flush(binder, child)?;
        } else if row_comparison(&expr)
            && (!self.terms.is_empty() || binder.accepts_row_terms(child))
        {
            // Even disjoint pairs must fit the eight-column block evaluator.
            if self.terms.len() < 4 {
                self.terms.push(expr);
                return Ok(None);
            }
            self.flush(binder, child)?;
        }
        Ok(Some(expr))
    }

    pub(super) fn flush(&mut self, binder: &mut Binder<'_>, child: &mut Node) -> Result<()> {
        if let Some(predicate) = conjoin_bound_expressions(std::mem::take(&mut self.terms)) {
            binder.wrap_node_with_filter(child, predicate)?;
        }
        Ok(())
    }
}
