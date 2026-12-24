//! A final projection can compute measures from either side of a join.
//! Preserve the projection's order and every intermediate validation.
//! A computation that supplies a key or changes shape stays in the
//! ordinary projection and aggregate operators.

use super::{
    AggregateSpec, DType, ExpressionKind, MeasureInput, Measures, Node, NodeKind, Origin, PType,
    ReservedVec, Result, position, position_dtype, transform,
};
use crate::{
    local_primitives::{
        native_relational_aggregate::Function, native_relational_expression::Expression,
        native_relational_matches::Calculation,
    },
    resident_session::NativeExecutionContext,
};
use shardloom_core::BinaryOp;

pub(super) fn terminal(input: &Node) -> (&Node, Option<&[Expression]>) {
    if let NodeKind::Project {
        input: source,
        expressions,
    } = &input.kind
        && !transform::column_projection(expressions)
    {
        return (source, Some(expressions));
    }
    (input, None)
}

fn integer(expr: &Expression) -> bool {
    matches!(expr.dtype, DType::Primitive(PType::I64, _))
}

fn operand(expr: &Expression, source: &Node, origins: &[Origin]) -> Option<Origin> {
    let ExpressionKind::Column(name) = &expr.kind else {
        return None;
    };
    let index = position(source, name)?;
    (source.fields[index].1 == expr.dtype).then_some(origins[index])
}

fn calculation(
    expr: &Expression,
    source: &Node,
    origins: &[Origin],
    previous: &[Expression],
) -> Option<Calculation> {
    let ExpressionKind::Binary(left, op, right) = &expr.kind else {
        return None;
    };
    if !matches!(
        op,
        BinaryOp::Add
            | BinaryOp::Subtract
            | BinaryOp::Multiply
            | BinaryOp::Divide
            | BinaryOp::Remainder
    ) || !integer(expr)
        || !integer(left)
        || !integer(right)
        || [left, right].iter().any(|child| {
            child.reuse_output.is_some_and(|index| {
                previous
                    .get(index)
                    .is_none_or(|prior| !child.same_expression(prior))
            })
        })
    {
        return None;
    }
    Some(Calculation {
        left: operand(left, source, origins)?,
        right: operand(right, source, origins)?,
        op: *op,
        dtype: expr.dtype.clone(),
    })
}

pub(super) struct Inputs {
    pub(super) groups: ReservedVec<Origin>,
    pub(super) measures: Measures,
}

pub(super) fn bind(
    input: &Node,
    source: &Node,
    projection: Option<&[Expression]>,
    origins: &[Origin],
    aggregate: &AggregateSpec,
    context: &NativeExecutionContext<'_>,
) -> Result<Option<Inputs>> {
    let mut measures = Measures::new(context)?;
    let mut computed = ReservedVec::new(context.memory())?;
    if let Some(expressions) = projection {
        if input.fields.len() != expressions.len() {
            return Ok(None);
        }
        computed.reserve(expressions.len())?;
        for (ordinal, expr) in expressions.iter().enumerate() {
            let previous = &expressions[..ordinal];
            // Honor the bound projection's output reuse. A repeated measure
            // shares the first calculated column, including its validity.
            let binding = if let Some(index) = expr.reuse_output {
                if previous
                    .get(index)
                    .is_none_or(|prior| !expr.same_expression(prior))
                {
                    return Ok(None);
                }
                computed.values[index]
            } else if let Some(origin) = operand(expr, source, origins) {
                MeasureInput::Column(origin)
            } else if let Some(calc) = calculation(expr, source, origins, previous) {
                let index = measures.calculations.values.len();
                measures.required.push(calc.left)?;
                measures.required.push(calc.right)?;
                measures.calculations.push(calc)?;
                MeasureInput::Calculated(index)
            } else {
                return Ok(None);
            };
            computed.values.push(binding);
        }
    }
    let field = |index: usize| match projection {
        Some(_) => computed.values[index],
        None => MeasureInput::Column(origins[index]),
    };
    let mut groups = ReservedVec::with_capacity(context.memory(), aggregate.group_names.len())?;
    for name in aggregate.group_names.iter() {
        let Some(index) = position(input, name) else {
            return Ok(None);
        };
        let MeasureInput::Column(origin) = field(index) else {
            return Ok(None);
        };
        if !position_dtype(&input.fields[index].1) {
            return Ok(None);
        }
        groups.values.push(origin);
    }
    measures.slots.reserve(aggregate.measures.len())?;
    for measure in &aggregate.measures {
        let Some(name) = &measure.column else {
            measures.slots.values.push(MeasureInput::All);
            continue;
        };
        let Some(index) = position(input, name) else {
            return Ok(None);
        };
        let dtype = &input.fields[index].1;
        if !position_dtype(dtype)
            || (measure.function != Function::Count && !matches!(dtype, DType::Primitive(..)))
        {
            return Ok(None);
        }
        let binding = field(index);
        if let MeasureInput::Column(origin) = binding {
            measures.required.push(origin)?;
        }
        measures.slots.values.push(binding);
    }
    Ok(Some(Inputs { groups, measures }))
}
