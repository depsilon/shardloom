//! Match expressions with physical fields on the admitted Vortex schema.
//! A scalar root and a source-independent proof have no derived fields.

use super::{
    AggregateValueTransform, ColumnRef, ComparisonOp, PredicateExpr, Result, ShardLoomError,
    SimpleAggregateFunction, StatValue, VortexQueryPrimitiveKind, VortexSimpleAggregateRequest,
    is_shardloom_hidden_derived_column, push_unique_string, scan_plan::source_fields,
    shardloom_date_trunc_minute_derived_column, shardloom_extract_minute_derived_column,
    shardloom_url_domain_derived_column, shardloom_utf8_length_derived_column,
};
use vortex::array::dtype::{DType, StructFields};

fn has_field(available: Option<&StructFields>, name: &str) -> bool {
    available.is_some_and(|fields| fields.find(name).is_some())
}

pub(super) struct AggregateEmbeddedDerivedRewrite {
    pub(super) aggregate: VortexSimpleAggregateRequest,
    pub(super) predicate: Option<PredicateExpr>,
    pub(super) rewritten_columns: Vec<String>,
}

pub(super) struct PredicateEmbeddedDerivedRewrite {
    pub(super) predicate: PredicateExpr,
    pub(super) rewritten_columns: Vec<String>,
}

pub(super) fn rewrite_simple_aggregate_for_embedded_derived_columns(
    dtype: &DType,
    aggregate: &VortexSimpleAggregateRequest,
    predicate: Option<&PredicateExpr>,
) -> Result<AggregateEmbeddedDerivedRewrite> {
    #[cfg(all(test, debug_assertions, unix))]
    super::native_relational_observation::record(|counts| counts.aggregate_input_rewrites += 1);
    let available = source_fields(dtype, VortexQueryPrimitiveKind::SimpleAggregate)?;
    if should_preserve_transformed_dictionary_source_lane(aggregate, available)? {
        return Ok(AggregateEmbeddedDerivedRewrite {
            aggregate: aggregate.clone(),
            predicate: predicate.cloned(),
            rewritten_columns: Vec::new(),
        });
    }
    let mut aggregate = aggregate.clone();
    let mut rewritten_columns = Vec::new();
    for expression in &mut aggregate.group_expressions {
        let transform = AggregateValueTransform::from_expression(expression)?;
        if let Some(hidden) =
            embedded_derived_column_for_transform(transform, expression.column.as_str())
            && has_field(available, &hidden)
        {
            expression.column = ColumnRef::new(&hidden)?;
            expression.function = "identity".to_string();
            expression.argument_offset = None;
            expression.extra_columns.clear();
            push_unique_string(&mut rewritten_columns, hidden);
        }
    }
    for measure in &mut aggregate.measures {
        let Some(column) = measure.column.as_ref() else {
            continue;
        };
        let transform =
            AggregateValueTransform::from_measure_transform(measure.value_transform.as_deref())?;
        if let Some(hidden) = embedded_derived_column_for_transform(transform, column.as_str())
            && has_field(available, &hidden)
        {
            measure.column = Some(ColumnRef::new(&hidden)?);
            measure.value_transform = None;
            push_unique_string(&mut rewritten_columns, hidden);
        }
    }
    let predicate = predicate
        .map(|predicate| {
            rewrite_predicate_for_embedded_derived_columns(
                predicate,
                available,
                &mut rewritten_columns,
            )
        })
        .transpose()?;
    Ok(AggregateEmbeddedDerivedRewrite {
        aggregate,
        predicate,
        rewritten_columns,
    })
}

pub(super) fn should_preserve_transformed_dictionary_source_lane(
    aggregate: &VortexSimpleAggregateRequest,
    available: Option<&StructFields>,
) -> Result<bool> {
    if aggregate.order_by.is_empty()
        || !aggregate.group_by.is_empty()
        || aggregate.group_expressions.len() != 1
    {
        return Ok(false);
    }
    let expression = &aggregate.group_expressions[0];
    if !expression.extra_columns.is_empty()
        || is_shardloom_hidden_derived_column(expression.column.as_str())
    {
        return Ok(false);
    }
    let group_transform = AggregateValueTransform::from_expression(expression)?;
    if !matches!(
        group_transform,
        AggregateValueTransform::Length
            | AggregateValueTransform::UrlDomain
            | AggregateValueTransform::RegexDomain
    ) {
        return Ok(false);
    }
    let source_column = expression.column.as_str();
    let hidden_length_column = shardloom_utf8_length_derived_column(source_column);
    // RegexDomain has no equivalent embedded group column. Its key and length
    // measures can still share the source dictionary; rewriting only length
    // would split that source and disable the admitted dictionary reduction.
    if !has_field(available, &hidden_length_column)
        || embedded_derived_column_for_transform(group_transform, source_column)
            .is_some_and(|hidden| !has_field(available, &hidden))
    {
        return Ok(false);
    }

    let mut has_same_source_length_measure = false;
    for measure in &aggregate.measures {
        let function = SimpleAggregateFunction::parse(&measure.function)?;
        let value_transform =
            AggregateValueTransform::from_measure_transform(measure.value_transform.as_deref())?;
        let measure_column = measure.column.as_ref().map(ColumnRef::as_str);
        match function {
            SimpleAggregateFunction::Count => {
                if let Some(column) = measure_column
                    && (column != source_column
                        || !matches!(
                            value_transform,
                            AggregateValueTransform::Identity | AggregateValueTransform::Length
                        ))
                {
                    return Ok(false);
                }
            }
            SimpleAggregateFunction::Sum | SimpleAggregateFunction::Avg => {
                if measure_column != Some(source_column)
                    || !matches!(value_transform, AggregateValueTransform::Length)
                {
                    return Ok(false);
                }
                has_same_source_length_measure = true;
            }
            SimpleAggregateFunction::Min | SimpleAggregateFunction::Max => {
                if measure_column != Some(source_column)
                    || !matches!(
                        value_transform,
                        AggregateValueTransform::Identity | AggregateValueTransform::Length
                    )
                {
                    return Ok(false);
                }
                if matches!(value_transform, AggregateValueTransform::Length) {
                    has_same_source_length_measure = true;
                }
            }
            SimpleAggregateFunction::CountDistinct => return Ok(false),
        }
    }

    Ok(has_same_source_length_measure)
}

pub(super) fn embedded_derived_column_for_transform(
    transform: AggregateValueTransform,
    column: &str,
) -> Option<String> {
    match transform {
        AggregateValueTransform::Length => Some(shardloom_utf8_length_derived_column(column)),
        AggregateValueTransform::UrlDomain => Some(shardloom_url_domain_derived_column(column)),
        AggregateValueTransform::ExtractMinute => {
            Some(shardloom_extract_minute_derived_column(column))
        }
        AggregateValueTransform::DateTruncMinute => {
            Some(shardloom_date_trunc_minute_derived_column(column))
        }
        AggregateValueTransform::Identity
        | AggregateValueTransform::RegexDomain
        | AggregateValueTransform::ConstantInt(_)
        | AggregateValueTransform::AddOffset(_)
        | AggregateValueTransform::SignedAddOffset(_)
        | AggregateValueTransform::CaseSearchAdvZeroRefererElseEmpty => None,
    }
}

pub(super) fn rewrite_predicate_for_embedded_derived_columns(
    predicate: &PredicateExpr,
    available: Option<&StructFields>,
    rewritten_columns: &mut Vec<String>,
) -> Result<PredicateExpr> {
    match predicate {
        PredicateExpr::And(predicates) => Ok(simplify_rewritten_and_predicates(
            predicates
                .iter()
                .map(|predicate| {
                    rewrite_predicate_for_embedded_derived_columns(
                        predicate,
                        available,
                        rewritten_columns,
                    )
                })
                .collect::<Result<Vec<_>>>()?,
        )),
        PredicateExpr::Compare { column, op, value } => {
            if matches!(value, StatValue::Utf8(text) if text.is_empty())
                && matches!(op, ComparisonOp::Eq | ComparisonOp::NotEq)
            {
                let hidden = shardloom_utf8_length_derived_column(column.as_str());
                if has_field(available, &hidden) {
                    push_unique_string(rewritten_columns, hidden.clone());
                    return Ok(PredicateExpr::Compare {
                        column: ColumnRef::new(hidden)?,
                        op: match op {
                            ComparisonOp::Eq => ComparisonOp::Eq,
                            ComparisonOp::NotEq => ComparisonOp::Gt,
                            _ => *op,
                        },
                        value: StatValue::UInt64(0),
                    });
                }
            }
            Ok(predicate.clone())
        }
        PredicateExpr::StringContains { .. } => {
            rewrite_string_contains_for_embedded_length(predicate, available, rewritten_columns)
        }
        PredicateExpr::InList {
            values, negated, ..
        } if values.is_empty() => Ok(if *negated {
            PredicateExpr::AlwaysTrue
        } else {
            PredicateExpr::AlwaysFalse
        }),
        PredicateExpr::InList {
            column,
            values,
            negated,
        } if values.len() == 1 => match (&values[0], negated) {
            (StatValue::Null, false) => Ok(PredicateExpr::IsNull {
                column: column.clone(),
            }),
            (StatValue::Null, true) => Ok(PredicateExpr::IsNotNull {
                column: column.clone(),
            }),
            (value, false) => Ok(PredicateExpr::Compare {
                column: column.clone(),
                op: ComparisonOp::Eq,
                value: value.clone(),
            }),
            (_, true) => Ok(predicate.clone()),
        },
        PredicateExpr::AlwaysTrue
        | PredicateExpr::AlwaysFalse
        | PredicateExpr::IsNull { .. }
        | PredicateExpr::IsNotNull { .. }
        | PredicateExpr::InList { .. } => Ok(predicate.clone()),
    }
}

fn rewrite_string_contains_for_embedded_length(
    predicate: &PredicateExpr,
    available: Option<&StructFields>,
    rewritten_columns: &mut Vec<String>,
) -> Result<PredicateExpr> {
    let PredicateExpr::StringContains {
        column,
        needle,
        negated,
    } = predicate
    else {
        return Ok(predicate.clone());
    };
    if needle.is_empty() {
        return Ok(if *negated {
            PredicateExpr::AlwaysFalse
        } else {
            PredicateExpr::IsNotNull {
                column: column.clone(),
            }
        });
    }
    if *negated {
        return Ok(predicate.clone());
    }
    let hidden = shardloom_utf8_length_derived_column(column.as_str());
    if !has_field(available, &hidden) {
        return Ok(predicate.clone());
    }
    let minimum_len = u64::try_from(needle.len()).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "local primitive UTF-8 contains predicate length exceeded u64: {error}; no fallback execution was attempted"
        ))
    })?;
    push_unique_string(rewritten_columns, hidden.clone());
    Ok(simplify_rewritten_and_predicates(vec![
        PredicateExpr::Compare {
            column: ColumnRef::new(hidden)?,
            op: ComparisonOp::GtEq,
            value: StatValue::UInt64(minimum_len),
        },
        predicate.clone(),
    ]))
}

fn simplify_rewritten_and_predicates(predicates: Vec<PredicateExpr>) -> PredicateExpr {
    let mut simplified = Vec::new();
    for predicate in predicates {
        match predicate {
            PredicateExpr::AlwaysFalse => return PredicateExpr::AlwaysFalse,
            PredicateExpr::AlwaysTrue => {}
            PredicateExpr::And(nested) => {
                let nested = simplify_rewritten_and_predicates(nested);
                match nested {
                    PredicateExpr::AlwaysFalse => return PredicateExpr::AlwaysFalse,
                    PredicateExpr::AlwaysTrue => {}
                    predicate => simplified.push(predicate),
                }
            }
            predicate => simplified.push(predicate),
        }
    }
    match simplified.len() {
        0 => PredicateExpr::AlwaysTrue,
        1 => simplified.pop().expect("checked length"),
        _ => PredicateExpr::And(simplified),
    }
}

pub(super) fn rewrite_predicate_for_embedded_derived_columns_with_evidence(
    dtype: &DType,
    primitive_kind: VortexQueryPrimitiveKind,
    predicate: &PredicateExpr,
) -> Result<PredicateEmbeddedDerivedRewrite> {
    let available = source_fields(dtype, primitive_kind)?;
    let mut rewritten_columns = Vec::new();
    let predicate = rewrite_predicate_for_embedded_derived_columns(
        predicate,
        available,
        &mut rewritten_columns,
    )?;
    Ok(PredicateEmbeddedDerivedRewrite {
        predicate,
        rewritten_columns,
    })
}
