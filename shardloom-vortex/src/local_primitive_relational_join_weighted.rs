//! A filtered detail scan may be much smaller than the relation that
//! supplies its conditional measures. Preserve intake order. Choose the
//! index after a bounded prefix of the detail, before emitting any pairs.

use super::super::{
    ScanSource, batch_input, group_domain, join_probe, join_stage, native_pipeline, probe_domain,
    replay,
};
use super::{
    Aggregate, DType, ExpressionKind, Function, Node, NodeKind, PType, Program, Result, Side, Spec,
    measure_bind, position, transform,
};
use crate::{
    local_primitives::{
        native_relational_expression::Expression, native_relational_join::Conditions,
    },
    relational_query::VortexRelationalJoinKind as Kind,
};
use vortex::array::dtype::Nullability;

struct Plan<'a> {
    detail: &'a Node,
    build: &'a Node,
    join: &'a Spec,
    projection: &'a [Expression],
    conditions: Conditions<'a>,
}

fn literal(expr: &Expression, n: i64) -> bool {
    matches!(&expr.kind, ExpressionKind::Literal(s)
        if s.is_valid() && matches!(s.dtype(), DType::Primitive(PType::I64, _))
            && s.as_primitive().as_::<i64>() == Some(n))
}

fn eligible_input(
    node: &Node,
    key: &str,
    filtered: bool,
    execution: &join_stage::Execution<'_, '_, '_>,
) -> Option<()> {
    if !matches!(
        group_domain::column(node, key)?,
        DType::Primitive(PType::I64, _)
    ) {
        return None;
    }
    let input = probe_domain::unrestricted(node)?;
    let prepared = execution.prepared;
    if filtered != input.filtered
        || !join_probe::validated_scan(prepared, input.leaf.kind, input.leaf.fields)
        || !node
            .fields
            .iter()
            .all(|(_, t)| join_probe::intake_validated(t))
    {
        return None;
    }
    if let ScanSource::Batch { index, .. } = input.source
        && !prepared
            .batch_sources
            .get(*index)?
            .usage
            .admits_independent_read()
    {
        return None;
    }
    if !filtered
        && probe_domain::extent(prepared, input.source)
            .is_some_and(|rows| rows < super::super::ranges::MIN_PARALLEL_ROWS)
    {
        return None;
    }
    Some(())
}

struct Checks<'a> {
    output: &'a str,
    predicates: [Option<&'a Expression>; 2],
}

fn bind_measures<'a>(
    input: &Node,
    spec: &Program,
    projection: &'a [Expression],
    index: usize,
) -> Option<Checks<'a>> {
    let mut predicates = [None; 2];
    let mut column = None;
    let mut n = 0;
    let mut used = 1_usize << index;
    for m in &spec.measures {
        if m.function == Function::Count && m.column.is_none() {
            continue;
        }
        if m.function != Function::Sum || m.input_ptype != Some(PType::I64) || n == predicates.len()
        {
            return None;
        }
        let i = position(input, m.column.as_deref()?)?;
        let expr = &projection[i];
        let ExpressionKind::Conditional(cond, yes, no) = &expr.kind else {
            return None;
        };
        if used & (1 << i) != 0
            || expr.dtype != DType::Primitive(PType::I64, Nullability::NonNullable)
            || !literal(yes, 1)
            || !literal(no, 0)
            || !cond.is_infallible_for_join_pushdown(true)
        {
            return None;
        }
        // Every projected condition uses the very same build value.
        // A second alias, a probe column or a constant-only projection
        // keeps the ordinary program.
        let mut valid = true;
        let mut seen = false;
        cond.visit_columns(&mut |name| {
            seen = true;
            valid &= column.is_none_or(|c| name == c);
            column = Some(name);
            Ok(())
        })
        .ok()?;
        if !valid || !seen {
            return None;
        }
        predicates[n] = Some(cond.as_ref());
        n += 1;
        used |= 1 << i;
    }
    if used != (1 << projection.len()) - 1 {
        return None;
    }
    Some(Checks {
        output: column?,
        predicates,
    })
}

impl<'a> Plan<'a> {
    fn admit(
        input: &'a Node,
        spec: &Program,
        execution: &join_stage::Execution<'_, '_, '_>,
    ) -> Option<Self> {
        let (source, Some(projection)) = measure_bind::terminal(input) else {
            return None;
        };
        let NodeKind::Join {
            left,
            right,
            spec: join,
        } = &source.kind
        else {
            return None;
        };
        let [(group, dtype)] = &spec.groups[..] else {
            return None;
        };
        if !group_domain::plain(join, Kind::Inner)
            || !spec.admits_matches()
            || spec.prefix.is_some()
            || spec.group_names.first() != Some(group)
            || spec.group_names.len() != 1
            || projection.len() != input.fields.len()
            || !(2..=3).contains(&projection.len())
            || projection.iter().any(Expression::has_descendant_reuse)
            || !join.columns.iter().any(|(side, _)| *side == Side::Right)
        {
            return None;
        }
        let index = position(input, group)?;
        let ExpressionKind::Column(alias) = &projection[index].kind else {
            return None;
        };
        let (_, Side::Left, field) = join.visible_columns().find(|(name, _, _)| name == alias)?
        else {
            return None;
        };
        let group_field = &left.fields[position(left, field)?];
        let key_field = &left.fields[position(left, &join.left_keys[0])?];
        if group_field.1 != *dtype
            || field == join.left_keys[0]
            || input.fields[index].1 != *dtype
            || !(join_probe::safe_storage(dtype) || matches!(dtype, DType::Utf8(_)))
        {
            return None;
        }
        let Checks { output, predicates } = bind_measures(input, spec, projection, index)?;
        let (_, Side::Right, payload) = join
            .visible_columns()
            .find(|(name, _, _)| *name == output)?
        else {
            return None;
        };
        let value = &right.fields[position(right, payload)?];
        if !join_probe::safe_storage(&value.1) && !matches!(value.1, DType::Utf8(_)) {
            return None;
        }
        eligible_input(left, &join.left_keys[0], true, execution)?;
        eligible_input(right, &join.right_keys[0], false, execution)?;
        Some(Self {
            detail: left,
            build: right,
            join,
            projection,
            conditions: Conditions {
                key_field,
                group_field,
                group_name: &input.fields[index].0,
                value,
                output,
                predicates,
            },
        })
    }
}

pub(in super::super) fn weighted_join(
    input: &Node,
    spec: &Program,
    execution: &join_stage::Execution<'_, '_, '_>,
) -> Result<Option<Aggregate<'static>>> {
    let Some(plan) = Plan::admit(input, spec, execution) else {
        return Ok(None);
    };
    let join_stage::Execution {
        prepared,
        context,
        metrics,
        batch_rows,
        ..
    } = *execution;
    if crate::owned_buffers::optional_headroom(context.memory()) < 1 << 20 {
        return Ok(None);
    }
    native_pipeline::record_operator(metrics)?;
    let mut join = execution.hold_records(plan.detail, plan.build, plan.join)?;
    let builds = join.right_table().rows() as u64;
    // Allow for both exact directories, duplicate counters, retained
    // names and resize overlap. Cap the entire prefix, including payload.
    let budget = crate::owned_buffers::optional_headroom(context.memory());
    let limit = (builds / 8).min(budget / 256);
    let _metadata = crate::native_payload_schema::reserve_fields(&plan.detail.fields, context)?;
    let dtype = DType::struct_(plan.detail.fields.clone(), Nullability::NonNullable);
    let schema = replay::Schema::new(&dtype, context)?;
    let mut pending = Some(replay::Recorder::with_batch_rows(
        &schema, metrics, context, batch_rows,
    )?);
    let mut copied = replay::CopyStats::default();
    let mut state = spec.start(context.memory())?;
    let mut ordinary = |page| {
        let values = transform::project_array(&input.fields, plan.projection, &page, context)?;
        state.consume_batch(&values, context, batch_rows, false)
    };
    prepared.run(
        plan.detail,
        context,
        metrics,
        batch_rows,
        None,
        &mut |array| {
            if array.is_empty() {
                return Ok(());
            }
            if let Some(mut recorder) = pending.take() {
                let rows = copied.rows.saturating_add(array.len() as u64);
                if rows <= limit
                    && rows
                        .checked_mul(builds)
                        .and_then(|n| n.checked_mul(plan.join.columns.len() as u64))
                        .is_some()
                    && array.nbytes().saturating_add(copied.buffer_bytes) <= budget / 2
                {
                    recorder.build(&array, &mut copied, context)?;
                    pending = Some(recorder);
                    return Ok(());
                }
                // Demand was broader than anticipated. Reuse the original
                // rows in encounter order without a second read of either side.
                let held = recorder.finish(context)?;
                join.index_held(&plan.detail.fields, context)?;
                held.run(&dtype, metrics, context, &mut |page| {
                    join.consume(page.clone(), context, batch_rows, &mut ordinary)
                        .map(|_| ())
                })?;
            }
            join.consume(array, context, batch_rows, &mut ordinary)
                .map(|_| ())
        },
    )?;
    batch_input::record_replay_capture(&copied, context)?;
    if let Some(recorder) = pending {
        let held = recorder.finish(context)?;
        let records = match &held {
            replay::Completed::Resident(values) => &values.values,
            #[cfg(feature = "vortex-write")]
            replay::Completed::Stored(_) => {
                return Err(super::failed("conditional join requires resident detail"));
            }
        };
        join.consume_weighted(&plan.conditions, records, &mut state, context, batch_rows)?;
    } else {
        join.finish(context, batch_rows, &mut ordinary)?;
        context.record_native_join_work(&join.join_work()?)?;
    }
    Ok(Some(state))
}
