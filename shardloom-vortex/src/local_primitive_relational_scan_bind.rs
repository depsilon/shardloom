//! Narrow fully bound operator inputs and normalize safe predicates into the
//! native scan. Expressions keep their original evaluation order.

use super::super::{PipelineKind, PipelineStage, SubqueryRelation};
use super::{Binder, DType, Node, NodeKind, Result, Side, failed, field};
use crate::{
    local_primitives::{
        self as native,
        native_relational_expression::{Expression as BoundExpression, Kind},
        prepared_relational::{ScanSource, provider},
    },
    relational_query::VortexRelationalJoinKind as JoinKind,
};
use shardloom_core::{BinaryOp, ColumnRef, PredicateExpr};
use shardloom_plan::ProjectionRequest;
use std::collections::{BTreeMap, BTreeSet};
use vortex::array::dtype::Nullability;

#[path = "local_primitive_relational_filter_terms.rs"]
mod filter_terms;
#[path = "local_primitive_relational_join_domains.rs"]
mod join_domains;

impl Binder<'_> {
    pub(super) fn narrow_source_demand<'name>(
        &mut self,
        input: &mut Node,
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        if matches!(input.kind, NodeKind::Join { .. }) {
            return self.narrow_join_outputs(input, needed);
        }
        let Some(scope) = self.field_demand_scope(input) else {
            return Ok(());
        };
        match &mut input.kind {
            NodeKind::Filter {
                input: child,
                predicate,
            } => {
                self.narrow_filter_demand(child, predicate, needed)?;
                input.fields.clone_from(&child.fields);
            }
            NodeKind::Limit { input: child, .. } => {
                self.narrow_source_demand(child, needed)?;
                input.fields.clone_from(&child.fields);
            }
            NodeKind::Sort {
                input: child, spec, ..
            } => {
                self.narrow_sort_demand(child, spec, needed)?;
                input.fields.clone_from(&child.fields);
            }
            NodeKind::Unary {
                input: child,
                operation,
            } => {
                self.narrow_unary_demand(child, operation, needed)?;
                input.fields.clear();
                input.fields.extend_from_slice(operation.fields());
            }
            NodeKind::Project {
                input: child,
                expressions,
            } => {
                self.charge_named_fields(&input.fields)?;
                retain_projection(
                    &mut input.fields,
                    expressions,
                    needed.into_iter().map(str::to_owned).collect(),
                )?;
                self.narrow_scan_projection(child, expressions)?;
            }
            NodeKind::Pipeline {
                input: child,
                stages,
            } => {
                self.narrow_pipeline_demand(child, stages, needed)?;
                input
                    .fields
                    .clone_from(stages.last().map_or(&child.fields, |stage| &stage.fields));
            }
            NodeKind::Window { input: child, spec } => {
                let spec = std::sync::Arc::get_mut(spec)
                    .ok_or_else(|| failed("window source demand changed after binding"))?;
                self.charge_named_fields(&input.fields)?;
                let needed: BTreeSet<_> = needed.into_iter().collect();
                let columns = spec.columns.len();
                let mut index = 0;
                spec.fields.retain(|(name, _)| {
                    let keep = index >= columns || needed.contains(name.as_str());
                    index += 1;
                    keep
                });
                spec.columns.retain(|name| needed.contains(name.as_str()));
                input.fields.clone_from(&spec.fields);
                self.narrow_source_demand(child, super::window::input_columns(spec))?;
            }
            NodeKind::Subquery {
                input: outer,
                relation: SubqueryRelation::Bound(inner),
                spec,
                ..
            } => {
                let spec = std::sync::Arc::get_mut(spec)
                    .ok_or_else(|| failed("subquery source demand changed after binding"))?;
                self.narrow_subquery_inputs(outer, inner, spec, needed, scope)?;
                input.fields.clear();
                input.fields.extend(spec.visible_fields().cloned());
            }
            NodeKind::Scan { .. } => self.narrow_scan_columns(input, needed)?,
            _ => {}
        }
        Ok(())
    }

    fn narrow_filter_demand<'name>(
        &mut self,
        input: &mut Node,
        predicate: &BoundExpression,
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        // The predicate still executes in the same place on every admitted
        // row. Its hidden columns remain in the child shape.
        self.charge_named_fields(&input.fields)?;
        let mut columns: BTreeSet<String> = needed.into_iter().map(str::to_owned).collect();
        predicate.visit_columns(&mut |name| {
            columns.insert(name.to_owned());
            Ok(())
        })?;
        self.narrow_source_demand(input, columns.iter().map(String::as_str))
    }

    fn narrow_unary_demand<'name>(
        &mut self,
        input: &mut Node,
        operation: &mut native::prepared_unary::BoundUnary,
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        self.charge_named_fields(operation.fields())?;
        let needed: BTreeSet<_> = needed.into_iter().collect();
        let Some(narrowed) = operation.narrow_explode_output(
            &needed,
            &DType::struct_(
                input.fields.clone(),
                vortex::array::dtype::Nullability::NonNullable,
            ),
            self.schema_scope(),
        )?
        else {
            return Ok(());
        };
        self.narrow_source_demand(input, narrowed.input_columns().iter().map(String::as_str))?;
        *operation = narrowed;
        Ok(())
    }

    fn narrow_sort_demand<'name>(
        &mut self,
        input: &mut Node,
        spec: &mut native::native_relational_sort::Spec,
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        // Ordering needs every key and its complete row population, but an
        // owned demanded source need not read unused payload. Child projections
        // retain computed expressions, including their observable errors.
        self.charge_named_fields(&input.fields)?;
        let columns: BTreeSet<String> = needed
            .into_iter()
            .map(str::to_owned)
            .chain(spec.names.iter().cloned())
            .collect();
        self.narrow_source_demand(input, columns.iter().map(String::as_str))?;
        spec.unobserved_fields.clear();
        for (index, (name, _)) in input.fields.iter().enumerate() {
            if input.carries_unobserved(name) {
                spec.unobserved_fields.push(index);
            }
        }
        spec.fields.clone_from(&input.fields);
        Ok(())
    }

    fn narrow_pipeline_demand<'name>(
        &mut self,
        input: &mut Node,
        stages: &mut [PipelineStage],
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        // Apply the same projection/filter/range rules in reverse dataflow
        // order, without allocating temporary nodes for a flat declaration.
        self.charge_named_fields(stages.last().map_or(&input.fields, |stage| &stage.fields))?;
        let mut needed: BTreeSet<String> = needed.into_iter().map(str::to_owned).collect();
        if stages
            .last()
            .map_or(&input.fields, |stage| &stage.fields)
            .iter()
            .all(|(name, _)| needed.contains(name))
        {
            // Earlier binding already propagated this complete demand. Merely
            // renaming the same fields must not recharge every previous stage.
            return Ok(());
        }
        for stage in stages.iter_mut().rev() {
            self.cancellation.check()?;
            self.charge_named_fields(&stage.fields)?;
            match &mut stage.kind {
                PipelineKind::Project(expressions) => {
                    retain_projection(&mut stage.fields, expressions, needed)?;
                    needed = BTreeSet::new();
                    for expression in expressions.iter() {
                        expression.visit_columns(&mut |name| {
                            needed.insert(name.to_owned());
                            Ok(())
                        })?;
                    }
                }
                PipelineKind::Filter(predicate) => {
                    predicate.visit_columns(&mut |name| {
                        needed.insert(name.to_owned());
                        Ok(())
                    })?;
                }
                PipelineKind::Limit { .. } => {}
                PipelineKind::Observe(_) | PipelineKind::ApplicationBatch(_) => {
                    unreachable!("source-demand admission excludes effect/completion barriers")
                }
            }
        }
        self.narrow_source_demand(input, needed.iter().map(String::as_str))?;
        // Pass-through stages use the narrowed upstream schema. Project stages
        // already retain their own aliases and all computed outputs.
        let mut fields = &input.fields;
        for stage in stages {
            if !matches!(stage.kind, PipelineKind::Project(_)) {
                stage.fields.clone_from(fields);
            }
            fields = &stage.fields;
        }
        Ok(())
    }

    pub(super) fn narrow_scan_projection(
        &mut self,
        input: &mut Node,
        expressions: &[BoundExpression],
    ) -> Result<()> {
        // Binding has already checked every expression, including unused or
        // fallible computations. Only narrow its input; do not remove or move
        // the computation across a predicate or range.
        let demanded = self.field_demand_scope(input).is_some();
        let pushdown_capable = matches!(input.kind, NodeKind::Scan { .. } | NodeKind::Join { .. });
        if !demanded && !pushdown_capable {
            return Ok(());
        }
        // A caller-owned batch still owes complete input validation. A
        // closed plan keeps every computed output and its dependencies.
        if !demanded
            && expressions
                .iter()
                .any(|expression| !matches!(expression.kind, Kind::Column(_)))
        {
            return Ok(());
        }
        let bytes = (input.fields.len() as u64)
            .checked_mul(4096)
            .ok_or_else(|| failed("scan projection metadata overflow"))?;
        let capacity = self.session.memory().snapshot();
        if bytes > capacity.limit_bytes.saturating_sub(capacity.reserved_bytes) / 2 {
            return Ok(());
        }
        let _scratch = self.session.reserve_input_scratch(bytes)?;
        let mut needed = BTreeSet::new();
        for expression in expressions {
            expression.visit_columns(&mut |name| {
                needed.insert(name.to_owned());
                Ok(())
            })?;
        }
        if demanded || matches!(input.kind, NodeKind::Join { .. }) {
            self.narrow_source_demand(input, needed.iter().map(String::as_str))
        } else {
            self.narrow_scan_columns(input, needed.iter().map(String::as_str))
        }
    }

    pub(super) fn narrow_scan_columns<'name>(
        &mut self,
        input: &mut Node,
        needed: impl IntoIterator<Item = &'name str>,
    ) -> Result<()> {
        let NodeKind::Scan {
            source,
            plan,
            columns,
            residual,
            predicate,
            ..
        } = &mut input.kind
        else {
            return Ok(());
        };
        if residual.is_some() || plan.source_order_limit.is_some() {
            return Ok(());
        }
        let bytes = (input.fields.len() as u64)
            .checked_mul(4096)
            .ok_or_else(|| failed("scan projection metadata overflow"))?;
        let capacity = self.session.memory().snapshot();
        if bytes > capacity.limit_bytes.saturating_sub(capacity.reserved_bytes) / 2 {
            return Ok(());
        }
        let Some(_scratch) = self
            .session
            .shared_memory_pool()
            .try_reserve((input.fields.len() as u64).saturating_mul(128))?
        else {
            return Ok(());
        };
        let mut seen = BTreeSet::new();
        let names = needed
            .into_iter()
            .filter(|name| seen.insert(*name))
            .collect::<Vec<_>>();
        // A complete demand already has the original validated plan and
        // consumer order. Avoid recharging it through each parent stage.
        if names.len() == input.fields.len()
            && input
                .fields
                .iter()
                .all(|(name, _)| seen.contains(name.as_str()))
        {
            return Ok(());
        }
        self.charge(usize::try_from(bytes).map_err(native::vortex_error)?)?;
        let mut projected = names
            .into_iter()
            .map(ColumnRef::new)
            .collect::<Result<Vec<_>>>()?;
        let mut hidden_carrier = false;
        if projected.is_empty() {
            let owned = matches!(source, ScanSource::Batch { index, .. }
                if !self.batch_sources.values[*index].external());
            let name = scan_row_carrier(&input.fields, predicate.as_ref(), owned)?;
            hidden_carrier = !input.fields.iter().any(|(field, _)| field == name);
            projected.push(ColumnRef::new(name)?);
        }
        let mut narrowed = native::projection_scan_plan(
            self.scan_dtype(source),
            &ProjectionRequest::Columns(projected),
            native::VortexQueryPrimitiveKind::ProjectColumns,
        )?;
        let fields = narrowed
            .projected_columns
            .iter()
            .map(|name| {
                let dtype = if hidden_carrier {
                    // The original declaration and predicate were already
                    // validated. Only an owned source's value-free consumer
                    // can expose this required predicate field as its carrier.
                    native::completed_result::source_field(self.scan_dtype(source), name)?
                } else {
                    field(&input.fields, name)?.clone()
                };
                Ok((name.clone(), dtype))
            })
            .collect::<Result<Vec<_>>>()?;
        narrowed.filter = plan.filter.take();
        narrowed.pushdown_predicate = plan.pushdown_predicate.take();
        narrowed.embedded_derived_column_rewrites =
            std::mem::take(&mut plan.embedded_derived_column_rewrites);
        columns.clone_from(&narrowed.projected_columns);
        **plan = narrowed;
        input.fields = fields;
        self.refresh_projection(source, columns, plan)?;
        Ok(())
    }

    pub(super) fn push_join_filter(
        &mut self,
        input: &mut Node,
        predicate: BoundExpression,
        predicate_metadata: u64,
    ) -> Result<Option<BoundExpression>> {
        let NodeKind::Join { spec, .. } = &input.kind else {
            return Ok(Some(predicate));
        };
        let mut conjuncts = Vec::new();
        predicate.split_conjuncts(&mut conjuncts);
        // Factoring a conjunction that every disjunct requires is valid
        // under SQL three-valued logic. Reuse the ordinary pushdown rules.
        let mut domains = Vec::new();
        if matches!(spec.kind, JoinKind::Inner | JoinKind::Cross)
            && conjuncts
                .iter()
                .any(|e| matches!(e.kind, Kind::Binary(_, BinaryOp::Or, _)))
        {
            let infer = conjuncts
                .iter()
                .all(|part| part.is_infallible_for_join_pushdown(true));
            let immediate = infer && self.allows_join_domains(input, true);
            let allowed = immediate || infer && self.allows_join_domains(input, false);
            factor_common_predicates(&mut conjuncts, |rows| {
                if allowed {
                    self.derive_join_domains(spec, rows, &mut domains)?;
                }
                Ok(())
            })?;
            if immediate {
                conjuncts.append(&mut domains);
            }
        }
        self.bind_cross_keys(input, &mut conjuncts)?;
        let NodeKind::Join { left, right, spec } = &mut input.kind else {
            unreachable!("product reduction preserves a join root")
        };
        if !domains.is_empty() && spec.kind == JoinKind::Inner && spec.domains.is_none() {
            spec.domains = join_domains::deferred(spec, &domains);
        }
        let mut left_terms = filter_terms::RowTerms::default();
        let mut right_terms = filter_terms::RowTerms::default();
        let mut remaining = Vec::new();
        for conjunct in conjuncts {
            let mut referenced = BTreeSet::new();
            conjunct.visit_columns(&mut |name| {
                referenced.insert(name.to_owned());
                Ok(())
            })?;
            let Some(side) = join_pushdown_side(spec, &referenced) else {
                remaining.push(conjunct);
                continue;
            };
            let mut mapped = conjunct;
            let column_map = join_side_column_map(spec, side, &referenced);
            if !mapped.remap_columns(&column_map) {
                return Err(failed("join filter pushdown referenced an unmapped column"));
            }
            let (target, terms) = match side {
                Side::Left => (left.as_mut(), &mut left_terms),
                Side::Right => (right.as_mut(), &mut right_terms),
            };
            let Some(mapped) = terms.defer(self, target, mapped)? else {
                continue;
            };
            if let Some(unpushed) = self.push_into_join_child(target, mapped, predicate_metadata)? {
                let Some(restored) = restore_join_output_columns(unpushed, &column_map) else {
                    return Err(failed("failed to restore join filter output columns"));
                };
                remaining.push(restored);
            }
        }
        left_terms.flush(self, left)?;
        right_terms.flush(self, right)?;
        Ok(conjoin_bound_expressions(remaining))
    }

    pub(super) fn push_into_join_child(
        &mut self,
        child: &mut Node,
        predicate: BoundExpression,
        predicate_metadata: u64,
    ) -> Result<Option<BoundExpression>> {
        let infallible = predicate.is_infallible_for_join_pushdown(true);
        if matches!(child.kind, NodeKind::Join { .. }) {
            if !infallible {
                return Ok(Some(predicate));
            }
            if let Some(unpushed) = self.push_join_filter(child, predicate, predicate_metadata)? {
                self.wrap_node_with_filter(child, unpushed)?;
            }
            return Ok(None);
        }
        if self.push_scan_filter(child, &predicate, predicate_metadata)? {
            return Ok(None);
        }
        if infallible {
            self.wrap_node_with_filter(child, predicate)?;
            return Ok(None);
        }
        Ok(Some(predicate))
    }

    fn wrap_node_with_filter(
        &mut self,
        child: &mut Node,
        predicate: BoundExpression,
    ) -> Result<()> {
        self.charge_named_fields(&child.fields)?;
        let placeholder = Node {
            fields: Vec::new(),
            kind: NodeKind::Unadmitted,
        };
        let inner = std::mem::replace(child, placeholder);
        let fields = inner.fields.clone();
        *child = Node {
            fields,
            kind: NodeKind::Filter {
                input: Box::new(inner),
                predicate: predicate.into(),
            },
        };
        Ok(())
    }

    pub(super) fn push_scan_filter(
        &mut self,
        input: &mut Node,
        predicate: &BoundExpression,
        predicate_metadata: u64,
    ) -> Result<bool> {
        let Some(width) = alias_scan_width(input) else {
            return Ok(false);
        };
        let mut float_columns = false;
        predicate.visit_columns(&mut |name| {
            float_columns |= input.fields.iter().any(|(field, dtype)| {
                field == name && matches!(dtype, DType::Primitive(ptype, _) if ptype.is_float())
            });
            Ok(())
        })?;
        // Reserve the lowered predicate before cloning it, including literal
        // bytes already counted by the ordinary expression binder. Low
        // headroom retains the fully bound general evaluator.
        let bytes = predicate_metadata
            // Signed-zero normalization may expand one comparison into three
            // predicate nodes. Credit both trees before constructing them.
            .checked_mul(if float_columns { 4 } else { 2 })
            .and_then(|bytes| bytes.checked_add((width as u64).checked_mul(4096)?))
            .ok_or_else(|| failed("scan predicate metadata overflow"))?;
        let capacity = self.session.memory().snapshot();
        if bytes > capacity.limit_bytes.saturating_sub(capacity.reserved_bytes) / 2 {
            return Ok(false);
        }
        self.charge(usize::try_from(bytes).map_err(native::vortex_error)?)?;
        let mut aliases: BTreeMap<_, _> = input
            .fields
            .iter()
            .map(|(name, _)| (name.clone(), name.clone()))
            .collect();
        let mut node = input;
        loop {
            match &mut node.kind {
                NodeKind::Project { input, expressions } => {
                    // Even an unused computed column may fail. Only traverse
                    // encoded column views, never a computed projection.
                    if !remap_aliases(&node.fields, expressions, &mut aliases) {
                        return Ok(false);
                    }
                    node = input;
                }
                NodeKind::Pipeline { input, stages } => {
                    for stage in stages.iter().rev() {
                        let PipelineKind::Project(expressions) = &stage.kind else {
                            return Ok(false);
                        };
                        if !remap_aliases(&stage.fields, expressions, &mut aliases) {
                            return Ok(false);
                        }
                    }
                    node = input;
                }
                NodeKind::Scan {
                    source,
                    predicate: prior_predicate,
                    finite_float_predicate,
                    plan,
                    residual,
                    columns,
                    ..
                } if residual.is_none() && plan.source_order_limit.is_none() => {
                    let dtype = self.scan_dtype(source);
                    let file = match &*source {
                        ScanSource::File(index) => Some(self.sources.values[*index].file()),
                        _ => None,
                    };
                    let Some((predicate, used_facts)) =
                        provider::scan_predicate(predicate, &aliases, dtype, file)
                    else {
                        return Ok(false);
                    };
                    let filter = native::typed_scan_filter(&predicate, dtype)?;
                    // Keep existing physical rewrites, while using Vortex's
                    // conjunct extraction and balanced builder. Flat programs
                    // must not create an unbounded recursive AND chain. The
                    // original predicates' binding credits cover these borrowed
                    // expression handles and the overlapping balanced tree.
                    plan.filter = Some(match plan.filter.take() {
                        Some(prior) => vortex::expr::and_collect(
                            vortex::expr::forms::conjuncts(&prior)
                                .into_iter()
                                .chain(std::iter::once(filter)),
                        )
                        .expect("a new filter is always present"),
                        None => filter,
                    });
                    *prior_predicate = Some(provider::conjoin(prior_predicate.take(), predicate));
                    plan.pushdown_predicate.clone_from(prior_predicate);
                    *finite_float_predicate |= used_facts;
                    self.refresh_projection(source, columns, plan)?;
                    return Ok(true);
                }
                _ => return Ok(false),
            }
        }
    }

    fn scan_dtype<'a>(&'a self, source: &'a ScanSource) -> &'a DType {
        match source {
            ScanSource::File(index) => self.sources.values[*index].dtype(),
            ScanSource::Memory(projection) => projection.source().dtype(),
            ScanSource::Batch { index, .. } => self.batch_sources.values[*index].schema.dtype(),
            #[cfg(feature = "vortex-write")]
            ScanSource::OwnedArray { index, .. } => {
                self.owned_array_sources.values[*index].1.dtype()
            }
        }
    }

    pub(super) fn refresh_projection(
        &self,
        source: &mut ScanSource,
        columns: &[String],
        plan: &native::LocalVortexScanPlan,
    ) -> Result<()> {
        match source {
            ScanSource::Memory(projection) => {
                **projection = input_projection(projection.source(), columns, plan)?;
            }
            ScanSource::Batch { index, projection } => {
                *projection = std::sync::Arc::new(input_projection(
                    &self.batch_sources.values[*index].schema,
                    columns,
                    plan,
                )?);
            }
            ScanSource::File(_) => {}
            #[cfg(feature = "vortex-write")]
            ScanSource::OwnedArray { .. } => {}
        }
        Ok(())
    }
}

pub(super) fn input_projection(
    source: &super::ResidentMemorySource,
    columns: &[String],
    plan: &native::LocalVortexScanPlan,
) -> Result<crate::resident_memory_source::PreparedMemoryProjection> {
    source.prepare_projection(
        &columns.iter().map(String::as_str).collect::<Vec<_>>(),
        plan.filter.clone(),
        None,
    )
}

fn join_pushdown_side(
    spec: &native::native_relational_join::Spec,
    referenced: &BTreeSet<String>,
) -> Option<Side> {
    if referenced.is_empty() {
        return None;
    }
    let (allow_left, allow_right) = match spec.kind {
        JoinKind::Inner | JoinKind::Cross => (true, spec.asof.is_none()),
        JoinKind::Left | JoinKind::LeftSemi | JoinKind::LeftAnti => (true, false),
        JoinKind::Right => (false, spec.asof.is_none()),
        JoinKind::Full => (false, false),
    };
    let mut side: Option<Side> = None;
    for col_name in referenced {
        let (_, found_side, _) = spec
            .visible_columns()
            .find(|(name, _, _)| *name == col_name)?;
        match side {
            Some(prev) if prev != found_side => return None,
            Some(_) => {}
            None => side = Some(found_side),
        }
    }
    side.filter(|s| match s {
        Side::Left => allow_left,
        Side::Right => allow_right,
    })
}

fn join_side_column_map(
    spec: &native::native_relational_join::Spec,
    side: Side,
    referenced: &BTreeSet<String>,
) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for (out_name, col_side, src_name) in spec.visible_columns() {
        if col_side == side && referenced.contains(out_name) {
            map.insert(out_name.to_owned(), src_name.to_owned());
        }
    }
    map
}

fn restore_join_output_columns(
    mut expr: BoundExpression,
    forward_map: &BTreeMap<String, String>,
) -> Option<BoundExpression> {
    let reverse: BTreeMap<String, String> = forward_map
        .iter()
        .map(|(out_name, src_name)| (src_name.clone(), out_name.clone()))
        .collect();
    expr.remap_columns(&reverse).then_some(expr)
}

pub(super) fn conjoin_bound_expressions(exprs: Vec<BoundExpression>) -> Option<BoundExpression> {
    combine(exprs, BinaryOp::And)
}

// Move subtrees instead of cloning codecs or literal payloads. Keep both
// the search and the reconstructed tree bounded even on large IN lists.
fn factor_common_predicates(
    conjuncts: &mut Vec<BoundExpression>,
    mut derive: impl FnMut(&[Vec<BoundExpression>]) -> Result<()>,
) -> Result<()> {
    const LIMIT: usize = 16;
    fn count(expr: &BoundExpression, op: BinaryOp, limit: usize) -> usize {
        if limit == 0 {
            return 1;
        }
        if let Kind::Binary(left, kind, right) = &expr.kind
            && *kind == op
        {
            let n = count(left, op, limit);
            if n >= limit {
                return limit + 1;
            }
            return n + count(right, op, limit - n);
        }
        1
    }
    fn branches(expr: BoundExpression, out: &mut Vec<Vec<BoundExpression>>) {
        if let Kind::Binary(left, BinaryOp::Or, right) = expr.kind {
            branches(*left, out);
            branches(*right, out);
        } else {
            let mut terms = Vec::new();
            expr.split_conjuncts(&mut terms);
            out.push(terms);
        }
    }
    let mut output = Vec::with_capacity(conjuncts.len());
    for expr in conjuncts.drain(..) {
        if !matches!(expr.kind, Kind::Binary(_, BinaryOp::Or, _))
            || count(&expr, BinaryOp::Or, LIMIT) > LIMIT
            || !expr.is_infallible_for_join_pushdown(true)
        {
            output.push(expr);
            continue;
        }
        let mut rows = Vec::new();
        branches(expr, &mut rows);
        if rows.iter().all(|row| row.len() <= LIMIT) {
            let mut i = 0;
            while i < rows[0].len() {
                let term = &rows[0][i];
                if rows[1..]
                    .iter()
                    .all(|row| row.iter().any(|other| term.same_expression(other)))
                {
                    let common = rows[0].remove(i);
                    for row in &mut rows[1..] {
                        let j = row
                            .iter()
                            .position(|t| common.same_expression(t))
                            .expect("tested common predicate");
                        row.remove(j);
                    }
                    output.push(common);
                } else {
                    i += 1;
                }
            }
            derive(&rows)?;
        }
        // P OR (P AND Q) reduces to P, including when P is NULL.
        if rows.iter().all(|row| !row.is_empty()) {
            let branches = rows
                .into_iter()
                .filter_map(conjoin_bound_expressions)
                .collect();
            output.push(combine(branches, BinaryOp::Or).expect("nonempty disjunction"));
        }
    }
    *conjuncts = output;
    Ok(())
}

fn combine(exprs: Vec<BoundExpression>, op: BinaryOp) -> Option<BoundExpression> {
    fn build(
        exprs: &mut impl Iterator<Item = BoundExpression>,
        op: BinaryOp,
        count: usize,
    ) -> Option<BoundExpression> {
        if count < 2 {
            return exprs.next();
        }
        let left = build(exprs, op, count / 2)?;
        let right = build(exprs, op, count - count / 2)?;
        let nullable = left.dtype.is_nullable() || right.dtype.is_nullable();
        let dtype = DType::Bool(if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        });
        Some(BoundExpression::new(
            dtype,
            Kind::Binary(Box::new(left), op, Box::new(right)),
        ))
    }
    let count = exprs.len();
    build(&mut exprs.into_iter(), op, count)
}

/// COUNT(*) and constant projections still consume the source row population.
/// Prefer a predicate field, preserving nulls in the row carrier. Only owned
/// readers can supply a hidden field absent from the declared projection.
fn scan_row_carrier<'a>(
    fields: &'a [(String, DType)],
    predicate: Option<&'a PredicateExpr>,
    owned: bool,
) -> Result<&'a str> {
    if let Some(predicate) = predicate {
        if let Some((name, _)) = fields
            .iter()
            .find(|(name, _)| predicate_uses_column(predicate, name))
        {
            return Ok(name);
        }
        if owned && let Some(name) = first_predicate_column(predicate) {
            return Ok(name);
        }
    }
    fields
        .first()
        .map(|(name, _)| name.as_str())
        .ok_or_else(|| failed("scan has no row-bearing field"))
}

pub(super) fn predicate_uses_column(predicate: &PredicateExpr, name: &str) -> bool {
    predicate
        .column()
        .is_some_and(|column| column.as_str() == name)
        || matches!(predicate, PredicateExpr::And(children) if children.iter().any(|child| predicate_uses_column(child, name)))
}

fn first_predicate_column(predicate: &PredicateExpr) -> Option<&str> {
    predicate
        .column()
        .map(ColumnRef::as_str)
        .or_else(|| match predicate {
            PredicateExpr::And(children) => children.iter().find_map(first_predicate_column),
            _ => None,
        })
}

fn retain_projection(
    fields: &mut Vec<(String, DType)>,
    expressions: &mut super::super::BoundExpressions,
    mut retained: BTreeSet<String>,
) -> Result<()> {
    let expressions = std::sync::Arc::get_mut(expressions)
        .ok_or_else(|| failed("projection was shared before source demand was bound"))?;
    // Every computed expression retains its original execution and error
    // order, even when its output is not requested by the consumer.
    for ((name, _), expression) in fields.iter().zip(expressions.iter()) {
        if !matches!(expression.kind, Kind::Column(_)) {
            retained.insert(name.clone());
        }
    }
    let mut index = 0;
    expressions.retain(|_| {
        let keep = retained.contains(&fields[index].0);
        index += 1;
        keep
    });
    fields.retain(|(name, _)| retained.contains(name));
    BoundExpression::bind_projection_reuse(expressions);
    Ok(())
}

fn remap_aliases(
    fields: &[(String, DType)],
    expressions: &[BoundExpression],
    aliases: &mut BTreeMap<String, String>,
) -> bool {
    let mut columns = BTreeMap::new();
    for ((name, _), expression) in fields.iter().zip(expressions) {
        let Kind::Column(source) = &expression.kind else {
            return false;
        };
        columns.insert(name.as_str(), source.as_str());
    }
    for name in aliases.values_mut() {
        let Some(source) = columns.get(name.as_str()) else {
            return false;
        };
        name.clear();
        name.push_str(source);
    }
    true
}

fn alias_scan_width(mut node: &Node) -> Option<usize> {
    let mut width = 0;
    loop {
        width = width.max(node.fields.len());
        node = match &node.kind {
            NodeKind::Project { input, expressions }
                if super::super::transform::column_projection(expressions) =>
            {
                input
            }
            NodeKind::Pipeline { input, stages } => {
                for stage in stages {
                    let PipelineKind::Project(expressions) = &stage.kind else {
                        return None;
                    };
                    if !super::super::transform::column_projection(expressions) {
                        return None;
                    }
                    width = width.max(stage.fields.len());
                }
                input
            }
            NodeKind::Scan {
                plan,
                residual: None,
                ..
            } if plan.source_order_limit.is_none() => {
                return Some(width);
            }
            _ => return None,
        };
    }
}
