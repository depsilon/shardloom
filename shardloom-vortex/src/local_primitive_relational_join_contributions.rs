//! A complete counted existence pair already knows which detail
//! identities survive. Send those identities through the same sealed
//! dimensions, then update the existing grouped COUNT using weights.

use super::{
    BoundPredicate, DType, Metrics, NativeExecutionContext, Node, NodeKind, Nullability,
    PreparedVortexRelational, Result, ScanSource, join_probe, join_stage,
    join_witnesses::{self, Pair},
    native_pipeline,
    native_relational_aggregate::{Aggregate, Function, Program},
    native_relational_expression::Kind as Expr,
    native_relational_join::Spec,
    source_path::ScanPath,
};
use crate::relational_query::VortexRelationalSide as Side;
use shardloom_core::ComparisonOp;

fn same_predicate(first: &BoundPredicate, second: &BoundPredicate) -> bool {
    let Expr::Compare(left, op, right) = &first.kind else {
        return false;
    };
    let Expr::Compare(other_left, other_op, other_right) = &second.kind else {
        return false;
    };
    let column = |left: &super::native_relational_expression::Expression,
                  right: &super::native_relational_expression::Expression| {
        matches!((&left.kind, &right.kind), (Expr::Column(a), Expr::Column(b)) if a == b && left.dtype == right.dtype)
    };
    op == other_op
        && first.dtype == second.dtype
        && column(left, other_left)
        && column(right, other_right)
}

fn origin<'a>(join: &'a Spec, name: &str) -> Option<&'a str> {
    join.visible_columns()
        .find_map(|(output, side, input)| (output == name && side == Side::Left).then_some(input))
}

fn dimension(prepared: &PreparedVortexRelational, left: &Node, right: &Node, spec: &Spec) -> bool {
    super::bind::keyed_inner(spec, left, right)
        && spec.domains.is_none()
        && join_probe::validated_scan(prepared, right.semantic_kind(), &right.fields)
}

struct Plan<'a> {
    pair: Pair<'a>,
    source: &'a ScanSource,
    fields: [(String, DType); 2],
    group: &'a str,
}

impl<'a> Plan<'a> {
    fn bind(
        prepared: &PreparedVortexRelational,
        input: &'a Node,
        spec: &'a Program,
    ) -> Option<Self> {
        let NodeKind::Join {
            left,
            right,
            spec: anti,
        } = &input.kind
        else {
            return None;
        };
        if !spec.unordered_count || !spec.plain_measures()?.admits_matches() {
            return None;
        }
        let ([(name, _)], [measure]) = (&spec.groups[..], &spec.measures[..]) else {
            return None;
        };
        if measure.function != Function::Count || measure.column.is_some() {
            return None;
        }
        let pair = Pair::admit(prepared, left, right, anti)?;
        let (i, j, op, _) = pair.combined.ordered_witnesses(&pair.probe.fields)?;
        if op != ComparisonOp::NotEq || pair.op != ComparisonOp::NotEq {
            return None;
        }
        let condition = pair.combined.condition.as_ref()?;
        let mut key = pair.combined.left_keys[0].as_str();
        let mut identity = condition.columns[i].1.as_str();
        let mut detail = pair.probe;
        while let NodeKind::Join { left, right, spec } = &detail.kind {
            if !dimension(prepared, left, right, spec) {
                return None;
            }
            key = origin(spec, key)?;
            identity = origin(spec, identity)?;
            if !matches!(&left.kind, NodeKind::Join { .. }) {
                // Even validation-only columns must be supplied to the
                // first join. Later stages see its ordinary output.
                let supplied = |name: &str| name == key || name == identity;
                if !spec.left_keys.iter().all(|n| supplied(n))
                    || spec
                        .columns
                        .iter()
                        .any(|(side, n)| *side == Side::Left && !supplied(n))
                {
                    return None;
                }
            }
            detail = left;
        }
        if key == identity
            || key != pair.combined.right_keys[0]
            || identity != condition.columns[j].1
        {
            return None;
        }
        let (source, filter) = join_witnesses::unfiltered(detail)?;
        let raw = ScanPath::build(prepared, source, &[])?;
        let build = ScanPath::build(prepared, pair.build, &[])?;
        if !join_witnesses::simple(&raw)
            || !same_predicate(filter, pair.predicate)
            || !raw.fields.iter().all(|field| build.fields.contains(field))
        {
            return None;
        }
        let owner = match (raw.source, build.source) {
            (ScanSource::File(a), ScanSource::File(b)) if a == b => raw.source,
            (ScanSource::Batch { index: a, .. }, ScanSource::Batch { index: b, .. }) if a == b => {
                raw.source
            }
            _ => return None,
        };
        let field = |n: &str| raw.fields.iter().find(|(name, _)| name == n).cloned();
        let fields = [field(key)?, field(identity)?];
        let NodeKind::Join { spec: semi, .. } = &left.kind else {
            return None;
        };
        let group = origin(semi, origin(anti, name)?)?;
        if std::ptr::eq(detail, pair.probe) && group != key && group != identity {
            return None;
        }
        Some(Self {
            pair,
            source: owner,
            fields,
            group,
        })
    }

    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    fn claim_batch(&self, metrics: &Metrics<'_>) -> Result<bool> {
        if let ScanSource::Batch { index, .. } = self.source
            && let Some(input) = metrics.input
        {
            let mut claimed = false;
            input.with_execution(&mut |execution| {
                claimed = execution.collapse_witness_read(*index);
                Ok(())
            })?;
            return Ok(claimed);
        }
        Ok(false)
    }
}

pub(super) fn reduce(
    prepared: &PreparedVortexRelational,
    input: &Node,
    spec: &Program,
    context: &NativeExecutionContext<'_>,
    metrics: &Metrics<'_>,
    batch_rows: usize,
) -> Result<Option<Aggregate<'static>>> {
    #[cfg(test)]
    if super::join_cost::is_active() {
        return Ok(None);
    }
    let Some(plan) = Plan::bind(prepared, input, spec) else {
        return Ok(None);
    };
    // Keep the existing bounded probe page. Count two signed identities
    // in staging and output, validity, a weight and both metadata grants.
    let page = batch_rows.min(super::BATCH_ROWS);
    let per_row = 2 * size_of::<[i64; 2]>() + 2 + size_of::<u64>();
    let names = crate::native_payload_schema::names_bytes(2, |i| &plan.fields[i].0)?
        .saturating_add(crate::native_payload_schema::names_bytes(1, |_| {
            plan.group
        })?);
    let scratch = (page as u64)
        .saturating_mul(per_row as u64)
        .saturating_add(names);
    if page == 0 || !crate::owned_buffers::has_headroom(context.memory(), scratch) {
        return Ok(None);
    }
    let claimed = matches!(plan.source, ScanSource::File(_));
    #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
    let claimed = claimed || plan.claim_batch(metrics)?;
    if !claimed {
        return Ok(None);
    }

    context.check_cancelled()?;
    let stage = join_stage::Execution {
        prepared,
        context,
        metrics,
        batch_rows,
        parameter: None,
    };
    native_pipeline::record_operator(metrics)?;
    let (owner, joins) = stage.seal_contributions(&plan.pair, &plan.fields)?;
    context.record_native_join_work(&owner.join_work()?)?;
    let summary = owner.contributions()?;
    let dtype = DType::struct_(input.fields.clone(), Nullability::NonNullable);
    let mut aggregate = spec.start(context.memory())?;
    let mut count = |array| {
        summary.consume(
            array,
            &plan.pair.combined.left_keys[0],
            plan.group,
            &dtype,
            &mut aggregate,
            context,
            page,
        )
    };
    summary.produce(&plan.fields, page, context, &mut |array| {
        joins.consume_values(array, context, page, &mut count)
    })?;
    joins.finish_values(context, page, &mut count)?;
    Ok(Some(aggregate))
}
