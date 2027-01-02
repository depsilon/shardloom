//! Compare connected orders only after the product binder has established
//! commutativity and the complete equality graph. Estimates rank physical
//! alternatives. They never remove a predicate, a row or a validation step.

use super::{
    Binder, ComparisonOp, DType, Edge, Expression, Node, NodeKind, Order, Origin, Result,
    ScanSource, equality,
};
use crate::local_primitives::{file_pruning, vortex_scalar_to_stat_value};
use std::collections::BTreeSet;

// Up to 720 permutations. Larger eligible trees take at most one greedy
// completion per starting vertex. No unbounded plan or frontier allocation.
const EXHAUSTIVE: usize = 6;
const LIMIT: usize = 12;
type Path = [usize; LIMIT];

#[derive(Clone, Copy, Default)]
struct Input {
    rows: u64,
    width: u64,
    neighbors: u16,
}

struct Graph {
    inputs: [Input; LIMIT],
    len: usize,
    available: u64,
}

fn complete_rows(binder: &Binder<'_>, source: &ScanSource) -> Option<u64> {
    match source {
        ScanSource::File(i) => Some(binder.sources.values.get(*i)?.file().row_count()),
        ScanSource::Memory(projection) => projection
            .has_infallible_fixed_width_values()
            .then(|| projection.source_rows() as u64),
        #[cfg(feature = "vortex-write")]
        ScanSource::OwnedArray { rows, .. } => Some(*rows),
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        ScanSource::Batch { index, .. } => {
            let source = binder.batch_sources.values.get(*index)?.local.as_ref()?;
            u64::try_from(source.complete_output_rows()?).ok()
        }
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        ScanSource::Batch { .. } => None,
    }
}

fn input(binder: &Binder<'_>, node: &Node) -> Option<Input> {
    let NodeKind::Scan {
        source,
        predicate: None,
        residual: None,
        plan,
        file_expressions: None,
        columns,
        ..
    } = &node.kind
    else {
        return None;
    };
    if plan.filter.is_some()
        || plan.pushdown_predicate.is_some()
        || plan.residual_predicate.is_some()
        || plan.source_order_limit.is_some()
        || plan.source_order_offset != 0
        || !plan.embedded_derived_column_rewrites.is_empty()
        || columns.len() != node.fields.len()
    {
        return None;
    }
    let mut width = 0u64;
    for (column, (name, dtype)) in columns.iter().zip(&node.fields) {
        if column != name || !dtype.is_int() {
            return None;
        }
        width = width
            .checked_add(dtype.as_ptype().byte_width() as u64 + u64::from(dtype.is_nullable()))?;
    }
    let rows = complete_rows(binder, source)?;
    (rows != 0 && width != 0).then_some(Input {
        rows,
        width,
        neighbors: 0,
    })
}

fn key_domain(
    binder: &Binder<'_>,
    nodes: &[&Node],
    origin: &Origin,
    dtype: &DType,
) -> Option<(i128, i128, u64)> {
    let NodeKind::Scan {
        source: ScanSource::File(index),
        ..
    } = &nodes[origin.leaf].kind
    else {
        return None;
    };
    let file = binder.sources.values.get(*index)?.file();
    file_pruning::integer_domain(file, &origin.column, dtype)
}

fn interval_width(lo: i128, hi: i128) -> Option<u128> {
    u128::try_from(hi.checked_sub(lo)?).ok()?.checked_add(1)
}

// A field's exact min/max delimit possible keys, not their frequency
// distribution. Sum neither independent ranges nor data from other
// generations. A collapsed domain has exactly one non-null key. A wider
// range supplies only an upper bound on distinct keys.
fn forced_duplicates(domain: Option<(i128, i128, u64)>) -> Option<bool> {
    let Some((lo, hi, valid)) = domain else {
        return Some(false);
    };
    Some(u128::from(valid) > interval_width(lo, hi)?)
}

// Only one local range on one physical field. Do not multiply independent
// guesses for correlated predicates, OR arms or casts. The observed integer
// interval supplies a uniform-density estimate, never a uniqueness proof.
fn filter_estimate(
    binder: &Binder<'_>,
    nodes: &[&Node],
    fields: &[(String, DType)],
    origins: &[Origin],
    expr: &Expression,
) -> Option<(usize, u64)> {
    if !expr.is_infallible_for_join_pushdown(true) {
        return None;
    }
    let (name, dtype, op, lit) = expr.column_comparison()?;
    let at = fields.iter().position(|(n, _)| n == name)?;
    let origin = &origins[at];
    let domain = key_domain(binder, nodes, origin, dtype)?;
    let value = file_pruning::stat_value_as_i128(&vortex_scalar_to_stat_value(lit)?)?;
    let estimate = selected(domain, op, value)?;
    Some((origin.leaf, estimate))
}

fn selected((lo, hi, valid): (i128, i128, u64), op: ComparisonOp, value: i128) -> Option<u64> {
    let (start, end) = match op {
        ComparisonOp::Lt => (lo, hi.min(value.checked_sub(1)?)),
        ComparisonOp::LtEq => (lo, hi.min(value)),
        ComparisonOp::Gt => (lo.max(value.checked_add(1)?), hi),
        ComparisonOp::GtEq => (lo.max(value), hi),
        ComparisonOp::Eq => (lo.max(value), hi.min(value)),
        ComparisonOp::NotEq => return None,
    };
    // A disjoint range is left to existing exact file pruning.
    let span = interval_width(lo, hi)?;
    let overlap = interval_width(start, end)?;
    u64::try_from(u128::from(valid).checked_mul(overlap)?.div_ceil(span)).ok()
}

impl Graph {
    fn bind(
        binder: &Binder<'_>,
        nodes: &[&Node],
        fields: &[(String, DType)],
        origins: &[Origin],
        edges: &BTreeSet<Edge>,
        predicates: &[Expression],
    ) -> Option<Self> {
        let len = nodes.len();
        if !(3..=LIMIT).contains(&len)
            || edges.len() + 1 != len
            || predicates.len() != len
            || binder.product_order != Order::Commutative
            || binder.parameterized_binding
            || binder.execution.is_some()
        {
            return None;
        }
        let mut inputs = [Input::default(); LIMIT];
        for (slot, node) in inputs.iter_mut().zip(nodes) {
            *slot = input(binder, node)?;
        }
        // A tree has just one complete incoming key for each connected
        // extension. A second attribute or cycle needs joint statistics.
        for &(a, b) in edges {
            let (i, j) = (origins[a].leaf, origins[b].leaf);
            if i == j
                || inputs[i].neighbors & (1 << j) != 0
                || fields[a].1.as_nonnullable() != fields[b].1.as_nonnullable()
            {
                return None;
            }
            // Once even the widest possible key set would repeat,
            // the prefix estimate below lacks the required fanout facts.
            for at in [a, b] {
                let facts = key_domain(binder, nodes, &origins[at], &fields[at].1);
                if forced_duplicates(facts)? {
                    return None;
                }
            }
            inputs[i].neighbors |= 1 << j;
            inputs[j].neighbors |= 1 << i;
        }
        let mut filter = None;
        for expr in predicates {
            if equality(expr, fields).is_some_and(|key| edges.contains(&key)) {
                continue;
            }
            if filter.is_some() {
                return None;
            }
            filter = Some(filter_estimate(binder, nodes, fields, origins, expr)?);
        }
        let (id, retained) = filter?;
        if retained == 0 || retained > inputs[id].rows / 4 {
            return None;
        }
        inputs[id].rows = retained;
        let snapshot = binder.session.memory().snapshot();
        let available = snapshot.limit_bytes.saturating_sub(snapshot.reserved_bytes);
        Some(Self {
            inputs,
            len,
            available,
        })
    }

    fn score(&self, path: &[usize]) -> Option<Cost> {
        let mut cost = Cost::default();
        let mut seen = 0u16;
        let mut incoming = self.inputs[path[0]].rows;
        for (i, &id) in path.iter().enumerate() {
            let node = self.inputs[id];
            if (i > 0 && node.neighbors & seen == 0) || seen & (1 << id) != 0 {
                return None;
            }
            seen |= 1 << id;
            if i == 0 {
                continue;
            }
            cost.build_rows = cost.build_rows.checked_add(node.rows)?;
            cost.build_bytes = cost.build_bytes.checked_add(node.build_bytes()?)?;
            cost.probes = cost.probes.checked_add(incoming)?;
            // A small dimension may restrict a prefix. Unknown multiplicity
            // never proves a key unique or authorizes dropping any match.
            incoming = incoming.min(node.rows);
        }
        Some(cost)
    }
}

impl Input {
    // Model one hash and two row coordinates in addition to the projected
    // native payload. This is a relative footprint, never a reservation.
    fn build_bytes(self) -> Option<u64> {
        self.rows.checked_mul(
            self.width
                .checked_add(std::mem::size_of::<(u64, usize, usize)>() as u64)?,
        )
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Cost {
    build_rows: u64,
    build_bytes: u64,
    probes: u64,
}

impl Cost {
    fn work(self) -> u128 {
        u128::from(self.build_bytes.div_ceil(8))
            + u128::from(self.build_rows)
            + u128::from(self.probes)
    }
}

struct Search<'a> {
    graph: &'a Graph,
    best: Path,
    greedy_bytes: u64,
    best_cost: Cost,
    candidates: u64,
}

impl Search<'_> {
    fn consider(&mut self, path: &Path) {
        let Some(cost) = self.graph.score(&path[..self.graph.len]) else {
            return;
        };
        self.candidates += 1;
        // Retain the existing order on ties. Never buy a better work
        // score with a larger build or a footprint beyond the pool.
        if cost.build_bytes <= self.graph.available
            && cost.build_bytes <= self.greedy_bytes
            && cost.work() < self.best_cost.work()
        {
            self.best_cost = cost;
            self.best = *path;
        }
    }

    fn enumerate(&mut self, path: &mut Path, seen: u16, depth: usize) {
        if depth == self.graph.len {
            self.consider(path);
            return;
        }
        for i in 0..self.graph.len {
            if seen & (1 << i) == 0 && self.graph.inputs[i].neighbors & seen != 0 {
                path[depth] = i;
                self.enumerate(path, seen | (1 << i), depth + 1);
            }
        }
    }

    fn complete(&mut self, path: &mut Path, mut seen: u16) {
        for item in &mut path[1..self.graph.len] {
            let Some(id) = (0..self.graph.len)
                .filter(|i| seen & (1 << i) == 0 && self.graph.inputs[*i].neighbors & seen != 0)
                .min_by_key(|&i| (self.graph.inputs[i].build_bytes().unwrap_or(u64::MAX), i))
            else {
                return;
            };
            *item = id;
            seen |= 1 << id;
        }
        self.consider(path);
    }
}

impl Graph {
    fn choose(
        &self,
        order: &mut [usize],
        cancel: &shardloom_exec::compute_pool::CancellationToken,
    ) -> Result<Option<(Cost, Cost, u64)>> {
        let Some(original) = self.score(order) else {
            return Ok(None);
        };
        let mut best = [0; LIMIT];
        best[..self.len].copy_from_slice(order);
        let mut search = Search {
            graph: self,
            best,
            greedy_bytes: original.build_bytes,
            best_cost: original,
            candidates: 0,
        };
        let mut path = [0; LIMIT];
        for root in 0..self.len {
            cancel.check()?;
            path[0] = root;
            if self.len <= EXHAUSTIVE {
                search.enumerate(&mut path, 1 << root, 1);
            } else {
                search.complete(&mut path, 1 << root);
            }
        }
        cancel.check()?;
        order.copy_from_slice(&search.best[..self.len]);
        Ok(Some((original, search.best_cost, search.candidates)))
    }
}

pub(super) fn refine(
    binder: &mut Binder<'_>,
    nodes: &[&Node],
    fields: &[(String, DType)],
    origins: &[Origin],
    edges: &BTreeSet<Edge>,
    predicates: &[Expression],
    order: &mut [usize],
) -> Result<()> {
    let Some(graph) = Graph::bind(binder, nodes, fields, origins, edges, predicates) else {
        return Ok(());
    };
    let Some((original, selected, candidates)) = graph.choose(order, &binder.cancellation)? else {
        return Ok(());
    };
    #[cfg(not(feature = "native-plan-observation"))]
    let _ = (original, selected, candidates);
    #[cfg(feature = "native-plan-observation")]
    {
        let p = &mut binder.product_search;
        p.graphs += 1;
        p.candidates = p.candidates.saturating_add(candidates);
        p.changed += u64::from(original != selected);
        p.greedy_build_rows = p.greedy_build_rows.saturating_add(original.build_rows);
        p.estimated_build_rows = p.estimated_build_rows.saturating_add(selected.build_rows);
        p.greedy_build_bytes = p.greedy_build_bytes.saturating_add(original.build_bytes);
        p.estimated_build_bytes = p.estimated_build_bytes.saturating_add(selected.build_bytes);
        p.greedy_probes = p.greedy_probes.saturating_add(original.probes);
        p.estimated_probes = p.estimated_probes.saturating_add(selected.probes);
    }
    Ok(())
}

#[cfg(test)]
#[path = "local_primitive_relational_product_order_tests.rs"]
mod tests;
