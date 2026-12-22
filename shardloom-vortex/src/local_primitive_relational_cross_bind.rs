//! Turn mandatory equalities on a product into native equijoins. Work on
//! bound names so casts, nullability and source identity are already known.
//! Neither the SQL spelling nor the file adapter takes part in this decision.

use super::{Binder, DType, JoinKind, Node, NodeKind, Result, ScanSource, Side, failed};
use crate::local_primitives::{
    native_relational_expression::{Expression, Kind},
    native_relational_join::Spec,
};
use crate::relational_query::{VortexRelationalPlan as Plan, VortexRelationalStage as Stage};
use shardloom_core::{BinaryOp, ComparisonOp};
use std::collections::BTreeSet;

type Edge = (usize, usize);

// A projected product without a consuming sort or reduction has observable
// encounter order. A limit, window, callback or other intervening operator
// restores that requirement, even if a later consumer sorts its own result.
pub(super) fn allows_reordering(plan: &Plan, parent: bool) -> bool {
    match plan {
        Plan::Sort(_) => true,
        Plan::Aggregate(a) => {
            a.grouping_sets.is_none()
                && a.measures.iter().all(|m| {
                    m.order_by.is_empty()
                        && matches!(
                            m.function.as_str(),
                            "count" | "count_distinct" | "sum" | "avg" | "min" | "max"
                        )
                })
        }
        Plan::Filter(_) | Plan::Project(_) | Plan::Subquery(_) => parent,
        // A downstream sort or reduction also consumes rows from each
        // side of a keyed join (including a scalar aggregate joined back
        // to its group). This never moves a key across that join.
        Plan::Join(j) => parent && j.condition.is_none(),
        Plan::Pipeline(p) => {
            parent
                && p.stages
                    .iter()
                    .all(|s| matches!(s, Stage::Filter(_) | Stage::Project(_)))
        }
        _ => false,
    }
}

struct Origin {
    leaf: usize,
    column: String,
}

fn product(node: &Node) -> Option<(&Node, &Node, &Spec)> {
    match &node.kind {
        NodeKind::Join { left, right, spec }
            if spec.kind == JoinKind::Cross
                && spec.retained.is_none()
                && spec.asof.is_none()
                && spec.condition.is_none()
                && spec.left_keys.is_empty() =>
        {
            Some((left, right, spec))
        }
        _ => None,
    }
}

fn equality(expr: &Expression, fields: &[(String, DType)]) -> Option<Edge> {
    let Kind::Compare(left, ComparisonOp::Eq, right) = &expr.kind else {
        return None;
    };
    let (Kind::Column(a), Kind::Column(b)) = (&left.kind, &right.kind) else {
        return None;
    };
    // A cast in the comparison, a NULL-only column or a fallible float
    // comparison cannot be replaced by equality on the original keys.
    if left.dtype == DType::Null
        || right.dtype == DType::Null
        // A scalar predicate can compare unlike decimal scales or a
        // decimal and an integer. Their hashes have distinct domains.
        || ((matches!(left.dtype, DType::Decimal(..)) || matches!(right.dtype, DType::Decimal(..)))
            && left.dtype.as_nonnullable() != right.dtype.as_nonnullable())
        || !expr.is_infallible_for_join_pushdown(true)
    {
        return None;
    }
    let i = fields.iter().position(|(name, _)| name == a)?;
    let j = fields.iter().position(|(name, _)| name == b)?;
    (i != j).then_some((i.min(j), i.max(j)))
}

fn mandatory(expr: &Expression, fields: &[(String, DType)]) -> BTreeSet<Edge> {
    match &expr.kind {
        Kind::Binary(left, BinaryOp::And, right) => {
            let mut keys = mandatory(left, fields);
            keys.extend(mandatory(right, fields));
            keys
        }
        Kind::Binary(left, BinaryOp::Or, right) if expr.is_infallible_for_join_pushdown(true) => {
            let mut keys = mandatory(left, fields);
            if !keys.is_empty() {
                let other = mandatory(right, fields);
                keys.retain(|key| other.contains(key));
            }
            keys
        }
        _ => equality(expr, fields).into_iter().collect(),
    }
}

// Stop at every non-product (including an outer join, a derived table or
// a retained definition). Distinct aliases of one input are distinct leaves.
fn leaves<'a>(node: &'a Node, out: &mut Vec<&'a Node>) -> bool {
    if let Some((left, right, _)) = product(node) {
        if product(right).is_some() || !leaves(left, out) {
            return false;
        }
        out.push(right);
    } else {
        out.push(node);
    }
    true
}

fn origin(node: &Node, name: &str, inputs: &[&Node]) -> Option<Origin> {
    let Some((left, right, spec)) = product(node) else {
        return Some(Origin {
            leaf: inputs.iter().position(|input| std::ptr::eq(*input, node))?,
            column: name.to_owned(),
        });
    };
    let (_, side, source) = spec
        .visible_columns()
        .find(|(field, _, _)| *field == name)?;
    origin(
        if side == Side::Left { left } else { right },
        source,
        inputs,
    )
}

fn take_leaves(node: Box<Node>, out: &mut Vec<Option<Box<Node>>>) {
    if product(&node).is_some() {
        if let NodeKind::Join { left, right, .. } = node.kind {
            take_leaves(left, out);
            take_leaves(right, out);
        }
    } else {
        out.push(Some(node));
    }
}

impl Binder<'_> {
    // Metadata already held by the binder. No count query, source reopening
    // or sampling. Opaque inputs disallow product reassociation.
    fn product_rows(&self, node: &Node) -> Option<u64> {
        let NodeKind::Scan { source, .. } = &node.kind else {
            return None;
        };
        match source {
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            ScanSource::Batch { index, .. } => self.batch_sources.values[*index]
                .local
                .as_ref()
                .filter(|source| source.has_bound_regions())
                .map(|source| source.total_selected_rows()),
            #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
            ScanSource::Batch { .. } => None,
            _ => node.upper_rows(&self.sources.values),
        }
    }

    pub(super) fn bind_cross_keys(
        &mut self,
        input: &mut Node,
        conjuncts: &mut Vec<Expression>,
    ) -> Result<()> {
        if product(input).is_none() {
            return Ok(());
        }
        let mut edges = BTreeSet::new();
        for conjunct in conjuncts.iter() {
            edges.extend(mandatory(conjunct, &input.fields));
        }
        if edges.is_empty() || edges.len() > 128 {
            return Ok(());
        }
        let mut inputs = Vec::new();
        // Rebuilding a left-deep chain of scans preserves its admitted
        // depth. Keep nested products, arbitrary derived inputs and
        // caller-owned streams under their original evaluation contracts.
        if !leaves(input, &mut inputs)
            || inputs.len() > crate::relational_query::NATIVE_RECURSION_LIMIT
            || inputs.iter().any(|node| match &node.kind {
                NodeKind::Scan {
                    source: ScanSource::Batch { index, .. },
                    ..
                } => self.batch_sources.values[*index].external(),
                NodeKind::Scan { .. } | NodeKind::Retained(_) => false,
                _ => true,
            })
        {
            return Ok(());
        }
        let rows = inputs
            .iter()
            .map(|node| self.product_rows(node))
            .collect::<Option<Vec<_>>>();
        self.charge_fields(input.fields.len())?;
        let origins = input
            .fields
            .iter()
            .map(|(name, _)| {
                origin(input, name, &inputs)
                    .ok_or_else(|| failed("cross join output lost its input field"))
            })
            .collect::<Result<Vec<_>>>()?;
        edges.retain(|&(a, b)| origins[a].leaf != origins[b].leaf);
        if edges.is_empty() {
            return Ok(());
        }
        let mut filtered = vec![false; inputs.len()];
        for expr in conjuncts
            .iter()
            .filter(|e| e.is_infallible_for_join_pushdown(true))
        {
            let mut leaf = None;
            let mut mixed = false;
            expr.visit_columns(&mut |name| {
                if let Some(i) = input.fields.iter().position(|(n, _)| n == name) {
                    let id = origins[i].leaf;
                    mixed |= leaf.is_some_and(|old| old != id);
                    leaf = Some(id);
                } else {
                    mixed = true;
                }
                Ok(())
            })?;
            if !mixed && let Some(i) = leaf {
                filtered[i] = true;
            }
        }
        let order = if self.reorder_products
            && let Some(rows) = rows
        {
            connected_order(&origins, &edges, &rows, &filtered)
        } else {
            // Unknown cardinality and retained definitions may still use
            // exact keys with unchanged scan, build and duplicate order.
            let connected = (1..inputs.len()).all(|next| {
                edges.iter().any(|&(a, b)| {
                    let (a, b) = (origins[a].leaf, origins[b].leaf);
                    a.max(b) == next && a.min(b) < next
                })
            });
            connected.then(|| (0..inputs.len()).collect())
        };
        let Some(order) = order else {
            return Ok(());
        };
        // Retain every residual, including the entire disjunction when a
        // necessary key came from the intersection of its branches.
        conjuncts
            .retain(|expr| !equality(expr, &input.fields).is_some_and(|key| edges.contains(&key)));
        let fields = std::mem::take(&mut input.fields);
        let mut nodes = Vec::with_capacity(order.len());
        let kind = std::mem::replace(&mut input.kind, NodeKind::Unadmitted);
        take_leaves(
            Box::new(Node {
                fields: Vec::new(),
                kind,
            }),
            &mut nodes,
        );
        *input = *self.build_connected(&fields, &origins, &edges, &order, &mut nodes)?;
        Ok(())
    }

    fn build_connected(
        &mut self,
        outputs: &[(String, DType)],
        origins: &[Origin],
        edges: &BTreeSet<Edge>,
        order: &[usize],
        nodes: &mut [Option<Box<Node>>],
    ) -> Result<Box<Node>> {
        let mut take = |i: usize| {
            nodes[i]
                .take()
                .ok_or_else(|| failed("duplicate cross join input"))
        };
        let mut left = take(order[0])?;
        for (step, &next) in order.iter().enumerate().skip(1) {
            let right = take(next)?;
            let prior = &order[..step];
            let left_name = |i: usize| {
                if step == 1 {
                    &origins[i].column
                } else {
                    &outputs[i].0
                }
            };
            let mut left_keys = Vec::new();
            let mut right_keys = Vec::new();
            for &(a, b) in edges {
                let (l, r) = if origins[a].leaf == next {
                    (b, a)
                } else {
                    (a, b)
                };
                if origins[r].leaf == next && prior.contains(&origins[l].leaf) {
                    super::validate_key_pair(&outputs[l].1, &outputs[r].1, self.schema_scope())?;
                    self.charge_names([left_name(l).as_str(), origins[r].column.as_str()])?;
                    left_keys.push(left_name(l).clone());
                    right_keys.push(origins[r].column.clone());
                }
            }
            self.charge_named_fields(outputs)?;
            let mut fields = Vec::new();
            let mut columns = Vec::new();
            for (i, source) in origins.iter().enumerate() {
                if source.leaf == next {
                    columns.push((Side::Right, source.column.clone()));
                } else if prior.contains(&source.leaf) {
                    columns.push((Side::Left, left_name(i).clone()));
                } else {
                    continue;
                }
                fields.push(outputs[i].clone());
            }
            let spec = Spec {
                kind: JoinKind::Inner,
                asof: None,
                left_keys,
                right_keys,
                right_key_fields: Vec::new(),
                fields: fields.clone(),
                columns,
                retained: None,
                condition: None,
            };
            left = Box::new(Node {
                fields,
                kind: NodeKind::Join { left, right, spec },
            });
        }
        Ok(left)
    }
}

fn connected_order(
    origins: &[Origin],
    edges: &BTreeSet<Edge>,
    rows: &[u64],
    filtered: &[bool],
) -> Option<Vec<usize>> {
    // The right input is retained. Stream the largest known source, then
    // prefer connected small builds. Stable ordinal breaks ties.
    let mut order = vec![(0..rows.len()).max_by_key(|&i| (rows[i], std::cmp::Reverse(i)))?];
    while order.len() < rows.len() {
        let mut links = vec![0usize; rows.len()];
        let mut direct = vec![false; rows.len()];
        for &(a, b) in edges {
            let (a, b) = (origins[a].leaf, origins[b].leaf);
            direct[b] |= a == order[0];
            direct[a] |= b == order[0];
            if order.contains(&a) {
                links[b] += 1;
            }
            if order.contains(&b) {
                links[a] += 1;
            }
        }
        let next = (0..rows.len())
            .filter(|&i| links[i] != 0 && !order.contains(&i))
            // A secondary edge can be a low-cardinality attribute shared
            // by two dimensions. Bind every direct probe edge first to
            // avoid expanding it before its second key becomes available.
            .min_by_key(|&i| {
                (
                    !direct[i],
                    !filtered[i],
                    std::cmp::Reverse(links[i]),
                    rows[i],
                    i,
                )
            })?;
        order.push(next);
    }
    Some(order)
}
