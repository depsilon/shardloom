//! Turn mandatory equalities on a product into native equijoins. Work on
//! bound names so casts, nullability and source identity are already known.
//! Neither the SQL spelling nor the file adapter takes part in this decision.

use super::{Binder, DType, JoinKind, Node, NodeKind, Result, ScanSource, Side, failed};
use crate::local_primitives::{
    native_relational_expression::{Expression, Kind},
    native_relational_join::Spec,
};
use crate::relational_query::NATIVE_RECURSION_LIMIT as MAX_INPUTS;
use crate::relational_query::{VortexRelationalPlan as Plan, VortexRelationalStage as Stage};
use shardloom_core::{BinaryOp, ComparisonOp};
use std::collections::BTreeSet;
use std::ops::Range;

#[path = "local_primitive_relational_product_order.rs"]
mod alternative;

type Edge = (usize, usize);

// A stable sort breaks ties by input ordinal. Only a sort that includes
// every grouping column makes the first appearance of each group immaterial.
// Follow plain column aliases, never a calculated key (which can collapse
// distinct values). Stop at any intervening order-sensitive operation.
fn orders_all_groups(sort: &crate::relational_query::VortexRelationalSort) -> bool {
    let mut input = &sort.input;
    let mut keys: Vec<_> = sort.keys.iter().map(|key| key.column.as_str()).collect();
    loop {
        match input {
            Plan::Aggregate(a) => {
                return a.grouping_sets.is_none()
                    && a.group_by.iter().all(|c| keys.contains(&c.as_str()));
            }
            Plan::Project(p) => {
                keys = keys
                    .into_iter()
                    .filter_map(|name| {
                        let (_, expr) = p.expressions.iter().find(|(alias, _)| alias == name)?;
                        match &expr.kind {
                            shardloom_core::ExpressionKind::Column(c) => Some(c.as_str()),
                            _ => None,
                        }
                    })
                    .collect();
                input = &p.input;
            }
            Plan::Filter(f) => input = &f.input,
            _ => return false,
        }
    }
}

// Separate the order of output groups from the order of values within each
// reduction. Even a scalar FLOAT sum observes every addition in input order.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Order {
    Written,
    SortedGroups,
    Commutative,
    ExactInputs,
}

impl Order {
    fn project(self, expressions: &[(String, shardloom_core::Expression)]) -> Self {
        if self == Self::ExactInputs
            && expressions
                .iter()
                .any(|(_, expr)| !preserves_exact_inputs(expr, 0))
        {
            Self::Written
        } else {
            self
        }
    }

    fn permits(self, fields: &[(String, DType)]) -> bool {
        self == Self::Commutative
            || (self == Self::ExactInputs
                && fields.iter().all(|(_, dtype)| match dtype {
                    DType::Primitive(p, _) => !p.is_float(),
                    DType::Decimal(..) | DType::Bool(_) | DType::Utf8(_) | DType::Null => true,
                    DType::Extension(_) => crate::native_temporal::temporal_dtype(dtype).is_some(),
                    _ => false,
                }))
    }
}

// Only walk an expression while proving that a projection of non-floating
// sources cannot introduce a floating accumulator. Unknown functions and
// casts need the ordinary ordered plan. Binding still checks the actual types.
fn preserves_exact_inputs(expr: &shardloom_core::Expression, depth: usize) -> bool {
    use shardloom_core::{ExpressionKind as E, ScalarValue};
    if depth > crate::relational_query::NATIVE_RECURSION_LIMIT {
        return false;
    }
    let next = |e| preserves_exact_inputs(e, depth + 1);
    match &expr.kind {
        E::Column(_) | E::Compare { .. } => true,
        E::Literal(value) => !matches!(value, ScalarValue::Float64(_)),
        E::Alias { expr, .. } | E::Unary { expr, .. } => next(expr),
        E::Binary { left, right, .. } => next(left) && next(right),
        E::FunctionCall { name, args } => match name.as_str() {
            "case_when" | "coalesce" | "nullif" => args.iter().all(next),
            "date_year" | "date_month" | "date_day" => true,
            _ => false,
        },
        _ => false,
    }
}

// Limits, windows, callbacks and direct output observe encounter order.
pub(super) fn input_order(plan: &Plan, parent: Order) -> Order {
    use Order::{Commutative, ExactInputs, SortedGroups, Written};
    match plan {
        Plan::Sort(s) if orders_all_groups(s) => SortedGroups,
        Plan::Aggregate(a)
            if (a.group_by.is_empty() || parent == SortedGroups) && a.grouping_sets.is_none() =>
        {
            let mut order = Commutative;
            for m in &a.measures {
                if !m.order_by.is_empty() {
                    return Written;
                }
                match m.function.as_str() {
                    "count" | "count_distinct" => {}
                    "sum" | "avg" | "min" | "max" => order = ExactInputs,
                    _ => return Written,
                }
            }
            order
        }
        Plan::Filter(_) => parent,
        Plan::Project(p) => parent.project(&p.expressions),
        Plan::Join(j) if parent == Commutative && j.condition.is_none() => parent,
        Plan::Pipeline(p) => p
            .stages
            .iter()
            .rev()
            .fold(parent, |order, stage| match stage {
                Stage::Filter(_) => order,
                Stage::Project(expressions) => order.project(expressions),
                _ => Written,
            }),
        _ => Written,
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
    // Exact extents come first. File length is a relative planning cost
    // only. Never use it as a cardinality, reservation or pruning proof.
    fn product_rows(&self, node: &Node) -> Option<u64> {
        let NodeKind::Scan { source, .. } = &node.kind else {
            return None;
        };
        match source {
            #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
            ScanSource::Batch { index, .. } => self.batch_sources.values[*index]
                .local
                .as_ref()
                .and_then(|source| source.bound_extent()),
            #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
            ScanSource::Batch { .. } => None,
            _ => node.upper_rows(&self.sources.values),
        }
    }

    pub(super) fn product_costs(&self, inputs: &[&Node]) -> Option<Vec<u64>> {
        let rows = inputs
            .iter()
            .map(|node| self.product_rows(node))
            .collect::<Option<Vec<_>>>();
        if rows.is_some() {
            return rows;
        }

        // Compare one unit across the entire product. Held file generations
        // already own their lengths, even if row counts require a data read.
        // Mixed owners with no comparable unit keep their written order.
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        return inputs
            .iter()
            .map(|node| {
                let NodeKind::Scan {
                    source: ScanSource::Batch { index, .. },
                    ..
                } = &node.kind
                else {
                    return None;
                };
                let local = self.batch_sources.values[*index].local.as_ref()?;
                local.source.source_byte_size().ok()
            })
            .collect();
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        None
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
            || inputs.len() > MAX_INPUTS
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
        // Joining adjacent intervals only needs stable, owned scans.
        // A missing estimate must never force a Cartesian prefix. Retained
        // nodes still keep their original build position. External producers
        // were excluded above, including streams with a cardinality hint.
        let can_nest = inputs
            .iter()
            .all(|node| matches!(node.kind, NodeKind::Scan { .. }));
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
        let order = if can_nest
            && self.product_order.permits(&input.fields)
            && let Some(costs) = self.product_costs(&inputs)
        {
            let filtered = filtered_leaves(&input.fields, &origins, inputs.len(), conjuncts)?;
            let Some(mut order) = connected_order(&origins, &edges, &costs, &filtered) else {
                return Ok(());
            };
            alternative::refine(
                self,
                &inputs,
                &input.fields,
                &origins,
                &edges,
                conjuncts,
                &mut order,
            )?;
            order
        } else {
            (0..inputs.len()).collect()
        };
        let Some(splits) = connected_splits(&order, &origins, &edges, can_nest) else {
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
        let tree = ProductTree {
            outputs: &fields,
            origins: &origins,
            edges: &edges,
            order: &order,
            splits,
        };
        *input = *self.build_connected(&tree, 0..order.len(), &mut nodes)?;
        Ok(())
    }

    fn build_connected(
        &mut self,
        tree: &ProductTree<'_>,
        range: Range<usize>,
        nodes: &mut [Option<Box<Node>>],
    ) -> Result<Box<Node>> {
        if range.len() == 1 {
            return nodes[tree.order[range.start]]
                .take()
                .ok_or_else(|| failed("duplicate cross join input"));
        }
        let mid = usize::from(tree.splits[range.start][range.end - 1]);
        let left = self.build_connected(tree, range.start..mid, nodes)?;
        let right = self.build_connected(tree, mid..range.end, nodes)?;
        let lhs = &tree.order[range.start..mid];
        let rhs = &tree.order[mid..range.end];
        let name = |i: usize, group: &[usize]| {
            if group.len() == 1 {
                &tree.origins[i].column
            } else {
                &tree.outputs[i].0
            }
        };
        let mut left_keys = Vec::new();
        let mut right_keys = Vec::new();
        for &(a, b) in tree.edges {
            let (l, r) = if lhs.contains(&tree.origins[a].leaf) {
                (a, b)
            } else {
                (b, a)
            };
            if lhs.contains(&tree.origins[l].leaf) && rhs.contains(&tree.origins[r].leaf) {
                super::validate_key_pair(
                    &tree.outputs[l].1,
                    &tree.outputs[r].1,
                    self.schema_scope(),
                )?;
                self.charge_names([name(l, lhs).as_str(), name(r, rhs).as_str()])?;
                left_keys.push(name(l, lhs).clone());
                right_keys.push(name(r, rhs).clone());
            }
        }
        self.charge_named_fields(tree.outputs)?;
        let mut fields = Vec::new();
        let mut columns = Vec::new();
        for (i, source) in tree.origins.iter().enumerate() {
            if lhs.contains(&source.leaf) {
                columns.push((Side::Left, name(i, lhs).clone()));
            } else if rhs.contains(&source.leaf) {
                columns.push((Side::Right, name(i, rhs).clone()));
            } else {
                continue;
            }
            fields.push(tree.outputs[i].clone());
        }
        let spec = Spec {
            kind: JoinKind::Inner,
            asof: None,
            left_keys,
            right_keys,
            domains: None,
            right_key_fields: Vec::new(),
            fields: fields.clone(),
            columns,
            retained: None,
            condition: None,
        };
        Ok(Box::new(Node {
            fields,
            kind: NodeKind::Join { left, right, spec },
        }))
    }
}

type Splits = [[u8; MAX_INPUTS]; MAX_INPUTS];

struct ProductTree<'a> {
    outputs: &'a [(String, DType)],
    origins: &'a [Origin],
    edges: &'a BTreeSet<Edge>,
    order: &'a [usize],
    splits: Splits,
}

// Each native inner join visits its left rows, then matching right rows in
// build order. Combining adjacent intervals preserves the product's exact
// lexicographic order, even when the first two sources have no direct key.
// Prefer left-deep plans. Keep opaque and retained inputs in their original
// build positions. Leave the whole product intact if no keyed tree exists.
fn connected_splits(
    order: &[usize],
    origins: &[Origin],
    edges: &BTreeSet<Edge>,
    can_nest: bool,
) -> Option<Splits> {
    let mut splits = [[0; MAX_INPUTS]; MAX_INPUTS];
    let mut position = [0; MAX_INPUTS];
    for (pos, &source) in order.iter().enumerate() {
        position[source] = pos;
    }
    for width in 2..=order.len() {
        for start in 0..=order.len() - width {
            let end = start + width;
            let first = if can_nest { start + 1 } else { end - 1 };
            for mid in (first..end).rev() {
                if (mid > start + 1 && splits[start][mid - 1] == 0)
                    || (end > mid + 1 && splits[mid][end - 1] == 0)
                {
                    continue;
                }
                if edges.iter().any(|&(a, b)| {
                    let a = position[origins[a].leaf];
                    let b = position[origins[b].leaf];
                    (start..mid).contains(&a.min(b)) && (mid..end).contains(&a.max(b))
                }) {
                    splits[start][end - 1] = u8::try_from(mid).ok()?;
                    break;
                }
            }
        }
    }
    (splits[0][order.len() - 1] != 0).then_some(splits)
}

fn filtered_leaves(
    fields: &[(String, DType)],
    origins: &[Origin],
    len: usize,
    conjuncts: &[Expression],
) -> Result<Vec<bool>> {
    let mut filtered = vec![false; len];
    for expr in conjuncts
        .iter()
        .filter(|e| e.is_infallible_for_join_pushdown(true))
    {
        let mut leaf = None;
        let mut mixed = false;
        expr.visit_columns(&mut |name| {
            if let Some(i) = fields.iter().position(|(n, _)| n == name) {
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
    Ok(filtered)
}

fn connected_order(
    origins: &[Origin],
    edges: &BTreeSet<Edge>,
    costs: &[u64],
    filtered: &[bool],
) -> Option<Vec<usize>> {
    // The right input is retained. Stream the highest-cost source, then
    // prefer connected small builds. Stable ordinal breaks ties.
    let mut order = vec![(0..costs.len()).max_by_key(|&i| (costs[i], std::cmp::Reverse(i)))?];
    while order.len() < costs.len() {
        let mut links = vec![0usize; costs.len()];
        let mut direct = vec![false; costs.len()];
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
        let next = (0..costs.len())
            .filter(|&i| links[i] != 0 && !order.contains(&i))
            // A secondary edge can be a low-cardinality attribute shared
            // by two dimensions. Bind every direct probe edge first to
            // avoid expanding it before its second key becomes available.
            .min_by_key(|&i| {
                (
                    !direct[i],
                    !filtered[i],
                    std::cmp::Reverse(links[i]),
                    costs[i],
                    i,
                )
            })?;
        order.push(next);
    }
    Some(order)
}
