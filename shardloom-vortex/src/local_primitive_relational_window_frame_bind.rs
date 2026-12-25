//! Bind frame shape, native value types and literal offsets before reading rows.

#[path = "local_primitive_relational_window_temporal_bind.rs"]
mod temporal;

use super::{Binder, DType, Result, failed, field, key, validate_key, validate_name, validity_key};
use crate::{
    local_primitives::{
        native_relational_aggregate::Function as Aggregate, native_relational_window as window,
        native_relational_window_frame as frame,
    },
    relational_query::{
        VortexRelationalFrameBound as Bound, VortexRelationalFrameFunction as Function,
        VortexRelationalFrameOffset as Offset, VortexRelationalFrameUnit as Unit,
        VortexRelationalWindowExpression, VortexRelationalWindowFrame,
    },
};
use shardloom_core::ScalarValue;
use vortex::array::dtype::PType;

pub(super) fn bind(
    declaration: &Function,
    expression: &VortexRelationalWindowExpression,
    fields: &[(String, DType)],
    window: &mut window::Spec,
    binder: &mut Binder<'_>,
) -> Result<(frame::Spec, DType)> {
    let column = declaration.column().map(shardloom_core::ColumnRef::as_str);
    let source = column
        .map(|name| {
            validate_name(name)?;
            field(fields, name)
        })
        .transpose()?;
    let function = frame_function(declaration)?;
    let decimal_output = if let Function::Aggregate(measure) = declaration {
        measure.decimal_output
    } else {
        None
    };
    let dtype = match function {
        frame::Function::Aggregate(function) => {
            if let Some(source) = source {
                validate_key(source, binder.schema_scope())?;
            }
            super::super::aggregate::declared_reduction_dtype(function, source, decimal_output)?
        }
        _ => source
            .ok_or_else(|| failed("window value function requires an argument"))?
            .as_nullable(),
    };
    // Validate the explicit primitive-only type contract first. Existing
    // Framed sums and averages already use this total for additions and removals.
    let function = match function {
        frame::Function::Aggregate(Aggregate::SumExact) => {
            frame::Function::Aggregate(Aggregate::Sum)
        }
        frame::Function::Aggregate(Aggregate::AvgExact) => {
            frame::Function::Aggregate(Aggregate::Avg)
        }
        other => other,
    };
    let quantile_level = if let Function::Aggregate(measure) = declaration {
        Aggregate::parse(&measure.function)?.quantile_level(measure.quantile_level)?
    } else {
        None
    };
    let measure_key = match function {
        frame::Function::Aggregate(Aggregate::First | Aggregate::Last | Aggregate::List) => None,
        frame::Function::Aggregate(
            Aggregate::ArgMin | Aggregate::ArgMax | Aggregate::StringAgg,
        ) => column
            .map(|column| validity_key(window, fields, column, binder.schema_scope()))
            .transpose()?,
        frame::Function::Aggregate(_) => column
            .map(|column| key(window, fields, column, binder.schema_scope()))
            .transpose()?,
        _ => None,
    };
    let decimal = match (function, source) {
        (
            frame::Function::Aggregate(
                Aggregate::Sum
                | Aggregate::Avg
                | Aggregate::SumDistinct
                | Aggregate::AvgDistinct
                | Aggregate::Median
                | Aggregate::QuantileCont,
            ),
            Some(DType::Decimal(dtype, _)),
        ) => Some(*dtype),
        _ => None,
    };
    let (secondary_key, selection_order) =
        aggregate_keys(declaration, fields, window, binder.schema_scope())?;
    Ok((
        frame::Spec {
            function,
            column: column.map(str::to_owned),
            key: measure_key,
            secondary_key,
            filter_key: aggregate_filter(declaration, fields, window, binder.schema_scope())?,
            quantile_level,
            separator: if let Function::Aggregate(measure) = declaration {
                measure.separator.clone()
            } else {
                None
            },
            selection_order,
            decimal,
            decimal_output,
            frame: policy(
                expression
                    .frame
                    .as_ref()
                    .unwrap_or(&VortexRelationalWindowFrame::default()),
                expression,
                fields,
                window,
                binder,
            )?,
        },
        dtype,
    ))
}

fn frame_function(declaration: &Function) -> Result<frame::Function> {
    Ok(match declaration {
        Function::Aggregate(measure) => aggregate_function(measure)?,
        Function::CountAll | Function::Count(_) => frame::Function::Aggregate(Aggregate::Count),
        Function::CountDistinct(_) => frame::Function::Aggregate(Aggregate::CountDistinct),
        Function::Sum(_) => frame::Function::Aggregate(Aggregate::Sum),
        Function::Avg(_) => frame::Function::Aggregate(Aggregate::Avg),
        Function::Min(_) => frame::Function::Aggregate(Aggregate::Min),
        Function::Max(_) => frame::Function::Aggregate(Aggregate::Max),
        Function::FirstValue(_) => frame::Function::First,
        Function::LastValue(_) => frame::Function::Last,
        Function::NthValue { index, .. } => {
            if *index == 0 {
                return Err(failed("NTH_VALUE position must be positive"));
            }
            frame::Function::Nth(
                usize::try_from(*index)
                    .map_err(|_| failed("NTH_VALUE position exceeds addressable rows"))?,
            )
        }
    })
}

fn aggregate_filter(
    declaration: &Function,
    fields: &[(String, DType)],
    window: &mut window::Spec,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<Option<usize>> {
    let Function::Aggregate(measure) = declaration else {
        return Ok(None);
    };
    super::super::aggregate::filter_column(measure, fields)?
        .map(|column| key(window, fields, &column, scope))
        .transpose()
}

fn aggregate_keys(
    declaration: &Function,
    fields: &[(String, DType)],
    window: &mut window::Spec,
    scope: crate::native_payload_schema::Scope<'_>,
) -> Result<(Option<usize>, Vec<window::OrderKey>)> {
    let Function::Aggregate(measure) = declaration else {
        return Ok((None, vec![]));
    };
    let secondary = measure
        .secondary_column
        .as_ref()
        .map(|column| {
            let source = field(fields, column.as_str())?;
            let function = Aggregate::parse(&measure.function)?;
            if function.is_pair() {
                super::super::aggregate::reduction_dtype(function, Some(source))?;
            } else {
                validate_key(source, scope)?;
            }
            key(window, fields, column.as_str(), scope)
        })
        .transpose()?;
    let order = measure
        .order_by
        .iter()
        .map(|order| {
            Ok(window::OrderKey {
                key: key(window, fields, order.column.as_str(), scope)?,
                descending: order.descending,
                nulls: order.nulls,
            })
        })
        .collect::<Result<_>>()?;
    Ok((secondary, order))
}

fn aggregate_function(
    measure: &crate::query_primitive::VortexSimpleAggregateMeasure,
) -> Result<frame::Function> {
    if measure.argument_offset.is_some() || measure.value_transform.is_some() {
        return Err(failed(
            "window aggregate arguments require explicit native projections",
        ));
    }
    let function = Aggregate::parse(&measure.function)?;
    if function == Aggregate::CollectSet {
        return Err(failed("collect_set requires scalar or grouped reduction"));
    }
    function.validate_separator(measure.separator.as_deref())?;
    if !function.is_ordered_value() && !measure.order_by.is_empty() {
        return Err(failed(
            "aggregate-local ordering requires an ordered value reducer",
        ));
    }
    if function.requires_secondary() != measure.secondary_column.is_some() {
        return Err(failed(
            "paired statistics and arg_min/arg_max windows require exactly two input columns",
        ));
    }
    if measure.column.is_none() && function != Aggregate::Count {
        return Err(failed("window aggregate requires an input column"));
    }
    Ok(frame::Function::Aggregate(function))
}

pub(super) fn policy(
    requested: &VortexRelationalWindowFrame,
    expression: &VortexRelationalWindowExpression,
    fields: &[(String, DType)],
    window: &mut window::Spec,
    binder: &mut Binder<'_>,
) -> Result<frame::Frame> {
    if matches!(requested.start, Bound::UnboundedFollowing)
        || matches!(requested.end, Bound::UnboundedPreceding)
        || bound_rank(&requested.start) > bound_rank(&requested.end)
    {
        return Err(failed(
            "window frame end category precedes its start, or uses an invalid unbounded endpoint",
        ));
    }
    if requested.unit == Unit::Groups && expression.order_by.is_empty() {
        return Err(failed("GROUPS frames require ORDER BY"));
    }
    let bounded_range = requested.unit == Unit::Range
        && [&requested.start, &requested.end]
            .iter()
            .any(|bound| matches!(bound, Bound::Preceding(_) | Bound::Following(_)));
    if bounded_range && expression.order_by.len() != 1 {
        return Err(failed(
            "bounded RANGE frames require exactly one ORDER BY key",
        ));
    }
    let order = if bounded_range {
        let requested = &expression.order_by[0];
        Some(window::OrderKey {
            key: key(
                window,
                fields,
                requested.column.as_str(),
                binder.schema_scope(),
            )?,
            descending: requested.descending,
            nulls: requested.nulls,
        })
    } else {
        None
    };
    let order_dtype = if bounded_range {
        Some(field(fields, expression.order_by[0].column.as_str())?)
    } else {
        None
    };
    Ok(frame::Frame {
        unit: requested.unit,
        start: bind_bound(&requested.start, requested.unit, order_dtype, binder)?,
        end: bind_bound(&requested.end, requested.unit, order_dtype, binder)?,
        exclusion: requested.exclusion,
        order,
    })
}

fn bound_rank(bound: &Bound) -> u8 {
    match bound {
        Bound::UnboundedPreceding => 0,
        // Zero remains typed for domain admission, but has CURRENT ROW's
        // position when checking the relative endpoint categories.
        Bound::Preceding(offset) | Bound::Following(offset) if zero_offset(offset) => 2,
        Bound::Preceding(_) => 1,
        Bound::CurrentRow => 2,
        Bound::Following(_) => 3,
        Bound::UnboundedFollowing => 4,
    }
}

#[allow(clippy::float_cmp)] // Only exact signed zero is a current-row offset.
fn zero_offset(offset: &Offset) -> bool {
    match offset {
        Offset::Number(
            ScalarValue::Int64(0)
            | ScalarValue::UInt64(0)
            | ScalarValue::Decimal128 { value: 0, .. },
        ) => true,
        Offset::Number(ScalarValue::Float64(value)) => *value == 0.0,
        Offset::Number(_) => false,
        Offset::DurationMicros(value)
        | Offset::Duration { value, .. }
        | Offset::CalendarDays { days: value, .. }
        | Offset::CalendarMonths { months: value, .. } => *value == 0,
    }
}

fn bind_bound(
    bound: &Bound,
    unit: Unit,
    order: Option<&DType>,
    binder: &mut Binder<'_>,
) -> Result<frame::Bound> {
    Ok(match bound {
        Bound::UnboundedPreceding => frame::Bound::UnboundedPreceding,
        Bound::UnboundedFollowing => frame::Bound::UnboundedFollowing,
        Bound::CurrentRow => frame::Bound::CurrentRow,
        Bound::Preceding(offset) => {
            frame::Bound::Preceding(bind_offset(offset, unit, order, binder)?)
        }
        Bound::Following(offset) => {
            frame::Bound::Following(bind_offset(offset, unit, order, binder)?)
        }
    })
}

fn nonnegative_integer(value: &ScalarValue) -> Result<u64> {
    match value {
        ScalarValue::UInt64(value) => Ok(*value),
        ScalarValue::Int64(value) if *value >= 0 => Ok(value.unsigned_abs()),
        _ => Err(failed(
            "window frame offset requires a nonnegative integer literal",
        )),
    }
}

#[allow(clippy::cast_precision_loss)] // The existing primitive-to-F64 numeric policy.
fn bind_offset(
    offset: &Offset,
    unit: Unit,
    order: Option<&DType>,
    binder: &mut Binder<'_>,
) -> Result<frame::Offset> {
    if unit != Unit::Range {
        let Offset::Number(number) = offset else {
            return Err(failed(
                "ROWS and GROUPS frame offsets count rows or peer groups, not durations",
            ));
        };
        return Ok(frame::Offset::Count(
            usize::try_from(nonnegative_integer(number)?)
                .map_err(|_| failed("window frame offset exceeds addressable rows"))?,
        ));
    }
    let order = order.ok_or_else(|| failed("bounded RANGE has no bound ordering domain"))?;
    let offset = match (order, offset) {
        (DType::Primitive(ptype, _), Offset::Number(value)) if ptype.is_int() => {
            frame::RangeOffset::Integer(nonnegative_integer(value)?)
        }
        (DType::Primitive(PType::F16 | PType::F32 | PType::F64, _), Offset::Number(value)) => {
            let value = match value {
                ScalarValue::Float64(value) => *value,
                value => nonnegative_integer(value)? as f64,
            };
            if !value.is_finite() || value < 0.0 {
                return Err(failed(
                    "RANGE floating offset must be finite and nonnegative",
                ));
            }
            frame::RangeOffset::Float(value)
        }
        (DType::Decimal(_, _), Offset::Number(value)) => {
            let (value, scale) = match value {
                ScalarValue::Decimal128 {
                    value,
                    precision,
                    scale,
                } => {
                    shardloom_core::expression::Decimal128Operand::decimal(
                        *value, *precision, *scale,
                    )?;
                    (*value, *scale)
                }
                value => (i128::from(nonnegative_integer(value)?), 0),
            };
            if value < 0 {
                return Err(failed("RANGE decimal offset must be nonnegative"));
            }
            frame::RangeOffset::Decimal { value, scale }
        }
        (DType::Extension(_), offset) if !matches!(offset, Offset::Number(_)) => {
            temporal::bind(offset, order, binder)?
        }
        _ => {
            return Err(failed(
                "RANGE offset does not match its numeric or temporal ordering key",
            ));
        }
    };
    Ok(frame::Offset::Range(offset))
}
