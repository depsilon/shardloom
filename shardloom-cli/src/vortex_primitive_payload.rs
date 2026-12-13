//! Lower public primitive arguments and composed SQL operations to the
//! same typed requests. These parsers never open an input or output.

use super::{parse_comparison_op, parse_tiny_predicate};
use shardloom_core::{ColumnRef, DatasetUri, ScalarValue, ShardLoomError};
use shardloom_plan::ProjectionRequest;
use shardloom_vortex::{
    VortexAggregateExpression, VortexAggregateHavingExpr, VortexAggregateOrderExpr,
    VortexExplodeProjectionRequest, VortexExpressionProjectionRequest, VortexExpressionRewrite,
    VortexMeltProjectionRequest, VortexPivotProjectionRequest, VortexRollingWindowRequest,
    VortexSimpleAggregateMeasure, VortexSimpleAggregateRequest, VortexSortRowsRequest,
    VortexSortTiePolicy, VortexStructuredProjectionColumn, VortexStructuredProjectionExpr,
    VortexStructuredProjectionRequest,
};

#[path = "vortex_aggregate_spill_policy.rs"]
mod aggregate_spill_policy;

#[path = "vortex_primitive_projection.rs"]
mod projection;
use projection::json_optional_column_array_field_any;
pub(crate) use projection::{declared_projection, parse_projection_columns};

#[path = "vortex_primitive_input.rs"]
mod input;
pub(crate) use input::{PrimitiveInput, parse_vortex_primitive_request};

pub(crate) fn parse_melt_primitive_request(
    uri: impl Into<Option<DatasetUri>>,
    payload: &str,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("melt payload must be valid JSON: {error}"))
    })?;
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("melt payload must be a JSON object".to_string())
    })?;
    let ProjectionRequest::Columns(id_columns) =
        projection::melt_field(object, &["id_columns", "id_vars"])?
    else {
        return Err(ShardLoomError::InvalidOperation(
            "melt id columns must name explicit columns, not *".into(),
        ));
    };
    let source_uri = uri.into();
    // The scalar selector binds to the immediate input of a relational
    // operation. A literal "*" in an array remains an ordinary field.
    let (value_columns, remaining) =
        match projection::melt_field(object, &["value_columns", "value_vars"])? {
            ProjectionRequest::Columns(columns) => (columns, false),
            ProjectionRequest::All if source_uri.is_none() => (vec![ColumnRef::new("*")?], true),
            ProjectionRequest::All => {
                return Err(ShardLoomError::InvalidOperation(
                    "melt value columns must name explicit columns, not *".into(),
                ));
            }
        };
    if value_columns.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "melt payload requires at least one value column".to_string(),
        ));
    }
    let variable_column = json_optional_string_field_any(object, &["variable_column", "var_name"])?
        .unwrap_or("variable")
        .to_string();
    let value_column = json_optional_string_field_any(object, &["value_column", "value_name"])?
        .unwrap_or("value")
        .to_string();
    let projection =
        VortexMeltProjectionRequest::new(id_columns, value_columns, variable_column, value_column);
    let columns = if remaining {
        ProjectionRequest::All
    } else {
        ProjectionRequest::columns(projection.projected_columns())
    };
    Ok(shardloom_vortex::VortexQueryPrimitiveRequest {
        source_uri,
        melt_projection: Some(projection),
        ..shardloom_vortex::VortexQueryPrimitiveRequest::for_relational_input(
            shardloom_vortex::VortexQueryPrimitiveKind::MeltRows,
            columns,
        )
    })
}

pub(crate) fn parse_explode_primitive_request(
    source_uri: Option<DatasetUri>,
    payload: &str,
    columns: Option<&str>,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("explode payload must be valid JSON: {error}"))
    })?;
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("explode payload must be a JSON object".to_string())
    })?;
    let single_column =
        json_optional_string_field_any(object, &["column", "explode_column", "target_column"])?
            .map(ColumnRef::new)
            .transpose()?;
    // 'columns' selects output for a single-column target and declares
    // the targets otherwise. Never reinterpret one meaning as the other.
    let targets =
        json_optional_column_array_field_any(object, &["explode_columns", "target_columns"])?;
    if targets.is_some() && (single_column.is_some() || object.contains_key("columns")) {
        return Err(ShardLoomError::InvalidOperation(
            "explode payload has conflicting target columns".into(),
        ));
    }
    let output_fields = explode_output_fields(object);
    let explode_columns = if let Some(column) = single_column {
        vec![column]
    } else if let Some(targets) = targets {
        targets
    } else {
        json_optional_column_array_field_any(object, &["columns"])?.unwrap_or_default()
    };
    if explode_columns.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "explode payload requires column or explode_columns".into(),
        ));
    }
    let selected = declared_projection(object, output_fields, columns)?;
    if let Some(ProjectionRequest::Columns(names)) = &selected {
        for column in &explode_columns {
            if !names.contains(column) {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "explode output columns must include explode column '{}'",
                    column.as_str()
                )));
            }
        }
    }
    let element_field =
        json_optional_string_field_any(object, &["element_field", "field", "field_path"])?;
    let element_output_column =
        json_optional_string_field_any(object, &["element_output_column", "output_column"])?;
    if element_output_column.is_some() && element_field.is_none() {
        return Err(ShardLoomError::InvalidOperation(
            "explode output_column requires element_field".into(),
        ));
    }
    let element_projection = if let Some(field) = element_field {
        let field_ref = ColumnRef::new(field)?;
        let output = element_output_column
            .map(ColumnRef::new)
            .transpose()?
            .unwrap_or_else(|| field_ref.clone());
        Some((field_ref.as_str().to_string(), output.as_str().to_string()))
    } else {
        None
    };
    if element_projection.is_some() && explode_columns.len() != 1 {
        return Err(ShardLoomError::InvalidOperation(
            "explode element_field requires exactly one explode column".to_string(),
        ));
    }
    let mut projection = VortexExplodeProjectionRequest::new(explode_columns[0].clone())
        .with_columns(explode_columns);
    if let Some((field, output)) = element_projection {
        projection = projection.with_element_field(field, output);
    }
    let selected = selected.unwrap_or_else(|| {
        if source_uri.is_none() {
            ProjectionRequest::All
        } else {
            ProjectionRequest::columns(projection.explode_columns())
        }
    });
    Ok(shardloom_vortex::VortexQueryPrimitiveRequest {
        source_uri,
        explode_projection: Some(projection),
        ..shardloom_vortex::VortexQueryPrimitiveRequest::for_relational_input(
            shardloom_vortex::VortexQueryPrimitiveKind::ExplodeRows,
            selected,
        )
    })
}

fn explode_output_fields(
    object: &serde_json::Map<String, serde_json::Value>,
) -> &'static [&'static str] {
    if ["column", "explode_column", "target_column"]
        .iter()
        .any(|k| object.contains_key(*k))
    {
        &["columns", "output_columns", "projected_columns"]
    } else {
        &["output_columns", "projected_columns"]
    }
}

pub(crate) fn parse_pivot_primitive_request(
    uri: impl Into<Option<DatasetUri>>,
    payload: &str,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("pivot payload must be valid JSON: {error}"))
    })?;
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("pivot payload must be a JSON object".to_string())
    })?;
    let index_column = ColumnRef::new(json_string_field_any(object, &["index", "index_column"])?)?;
    let pivot_column = ColumnRef::new(json_string_field_any(
        object,
        &["columns", "pivot_column", "column_column"],
    )?)?;
    let value_column = ColumnRef::new(json_string_field_any(object, &["values", "value_column"])?)?;
    let aggregate = json_optional_string_field_any(object, &["aggregate", "aggfunc"])?
        .unwrap_or("first_unique")
        .to_string();
    let fill_value = json_optional_scalar_value_field_any(object, &["fill_value", "fill"])?;
    let dropna = json_optional_bool_field_any(object, &["dropna"])?.unwrap_or(true);
    let margins = json_optional_bool_field_any(object, &["margins"])?.unwrap_or(false);
    let margins_name = json_optional_string_field_any(object, &["margins_name"])?
        .unwrap_or("All")
        .to_string();
    let pivot =
        VortexPivotProjectionRequest::new(index_column, pivot_column, value_column, aggregate)
            .with_output_policy(fill_value, dropna, margins, margins_name);
    Ok(shardloom_vortex::VortexQueryPrimitiveRequest {
        source_uri: uri.into(),
        projection: ProjectionRequest::columns(pivot.projected_columns()),
        pivot_projection: Some(pivot),
        ..shardloom_vortex::VortexQueryPrimitiveRequest::for_relational_input(
            shardloom_vortex::VortexQueryPrimitiveKind::PivotRows,
            ProjectionRequest::All,
        )
    })
}

pub(crate) fn parse_rolling_primitive_request(
    uri: impl Into<Option<DatasetUri>>,
    payload: &str,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("rolling payload must be valid JSON: {error}"))
    })?;
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("rolling payload must be a JSON object".to_string())
    })?;
    let source_column = ColumnRef::new(json_string_field_any(
        object,
        &["source_column", "column", "on"],
    )?)?;
    let output_column = json_string_field_any(object, &["output_column", "alias"])?.to_string();
    let window_size = json_usize_field_any(object, &["window_size", "window"])?;
    let min_periods = json_usize_field_any(object, &["min_periods"])?;
    let aggregate = json_string_field_any(object, &["aggregate", "agg"])?.to_string();
    let center = json_optional_bool_field_any(object, &["center"])?.unwrap_or(false);
    let rolling = VortexRollingWindowRequest::new(
        source_column,
        output_column,
        window_size,
        min_periods,
        aggregate,
    )
    .with_center(center);
    let columns = rolling.projected_columns();
    Ok(shardloom_vortex::VortexQueryPrimitiveRequest {
        source_uri: uri.into(),
        rolling_window: Some(rolling),
        ..shardloom_vortex::VortexQueryPrimitiveRequest::for_relational_input(
            shardloom_vortex::VortexQueryPrimitiveKind::RollingWindowRows,
            ProjectionRequest::columns(columns),
        )
    })
}

fn parse_simple_aggregate_primitive_request(
    uri: DatasetUri,
    payload: &str,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("aggregate payload must be valid JSON: {error}"))
    })?;
    Ok(
        shardloom_vortex::VortexQueryPrimitiveRequest::simple_aggregate(
            uri,
            parse_simple_aggregate_value(&value)?,
        ),
    )
}

pub(crate) fn parse_simple_aggregate_value(
    value: &serde_json::Value,
) -> Result<VortexSimpleAggregateRequest, ShardLoomError> {
    let group_by = value
        .as_object()
        .map(|object| {
            json_optional_column_array_field_any(object, &["group_by", "groupBy", "keys"])
        })
        .transpose()?
        .flatten()
        .unwrap_or_default();
    let measures = if let Some(array) = value.get("measures").and_then(serde_json::Value::as_array)
    {
        array
            .iter()
            .map(parse_simple_aggregate_measure)
            .collect::<Result<Vec<_>, _>>()?
    } else if value.is_object() {
        vec![parse_simple_aggregate_measure(value)?]
    } else {
        return Err(ShardLoomError::InvalidOperation(
            "aggregate payload must be a JSON object with a measure or measures array".to_string(),
        ));
    };
    if measures.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "aggregate payload requires at least one measure".to_string(),
        ));
    }
    let order_by = value
        .as_object()
        .map(|object| {
            json_optional_aggregate_order_array_field_any(object, &["order_by", "orderBy"])
        })
        .transpose()?
        .flatten()
        .unwrap_or_default();
    let offset = value
        .as_object()
        .map(|object| json_optional_usize_field_any(object, &["offset"]))
        .transpose()?
        .flatten()
        .unwrap_or(0);
    let group_expressions = value
        .as_object()
        .map(|object| {
            json_optional_aggregate_expression_array_field_any(
                object,
                &["group_expressions", "groupExpressions", "computed_group_by"],
            )
        })
        .transpose()?
        .flatten()
        .unwrap_or_default();
    let having = value
        .as_object()
        .map(|object| json_optional_aggregate_having_array_field_any(object, &["having"]))
        .transpose()?
        .flatten()
        .unwrap_or_default();
    let mut aggregate = VortexSimpleAggregateRequest::grouped(group_by, measures)
        .with_group_expressions(group_expressions)
        .with_order_by(order_by)
        .with_having(having)
        .with_offset(offset);
    aggregate.spill = aggregate_spill_policy::parse(value.get("spill"))?;
    Ok(aggregate)
}

fn parse_sort_rows_primitive_request(
    uri: DatasetUri,
    payload: &str,
    predicate: Option<&str>,
    columns: Option<&str>,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!("sort rows payload must be valid JSON: {error}"))
    })?;
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("sort rows payload must be a JSON object".to_string())
    })?;
    let order_by = json_optional_aggregate_order_array_field_any(object, &["order_by", "orderBy"])?
        .ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "sort rows payload requires order_by array".to_string(),
            )
        })?;
    let offset = json_optional_usize_field_any(object, &["offset"])?.unwrap_or(0);
    let tie_policy = json_optional_string_field_any(object, &["tie_policy", "keep"])?
        .map(parse_sort_tie_policy)
        .transpose()?
        .unwrap_or(VortexSortTiePolicy::First);
    let limit =
        json_optional_usize_field_any(object, &["limit", "source_order_limit"])?.unwrap_or(1);
    // In a compound sort, '*' means every column of the declared sort
    // projection. It must never widen that projection to the source schema.
    let projection = declared_projection(object, &["columns", "projection"], columns)?
        .unwrap_or_else(ProjectionRequest::all);
    let mut sort_rows = VortexSortRowsRequest::new(order_by)
        .with_offset(offset)
        .with_tie_policy(tie_policy);
    if let Some(spill) = object.get("spill") {
        let spill = spill.as_object().ok_or_else(|| {
            ShardLoomError::InvalidOperation("sort spill policy must be an object".into())
        })?;
        let workspace = json_string_field_any(spill, &["workspace"])?;
        let required_bytes = |field: &str| {
            spill
                .get(field)
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(format!(
                        "sort spill policy requires unsigned {field}"
                    ))
                })
        };
        sort_rows = sort_rows.with_spill(shardloom_vortex::VortexSortSpillPolicy::new(
            workspace,
            required_bytes("quota_bytes")?,
            required_bytes("memory_bytes")?,
        )?);
    }
    let request = shardloom_vortex::VortexQueryPrimitiveRequest::sort_rows(
        uri,
        projection,
        predicate.map(parse_tiny_predicate).transpose()?,
        sort_rows,
        limit,
    );
    Ok(request)
}

fn parse_sort_tie_policy(value: &str) -> Result<VortexSortTiePolicy, ShardLoomError> {
    match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "first" => Ok(VortexSortTiePolicy::First),
        "last" => Ok(VortexSortTiePolicy::Last),
        "all" | "all_ties" | "ties" => Ok(VortexSortTiePolicy::All),
        _ => Err(ShardLoomError::InvalidOperation(
            "sort rows tie policy must be first, last, or all".to_string(),
        )),
    }
}

fn parse_simple_aggregate_measure(
    value: &serde_json::Value,
) -> Result<VortexSimpleAggregateMeasure, ShardLoomError> {
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("aggregate measure must be a JSON object".to_string())
    })?;
    let function = json_string_field_any(object, &["function", "agg", "aggregate"])?.to_string();
    let column = json_optional_string_field_any(object, &["column", "source_column", "on"])?
        .map(ColumnRef::new)
        .transpose()?;
    let alias = json_optional_string_field_any(object, &["alias", "output_column"])?.map_or_else(
        || {
            format!(
                "{}_{}",
                function.trim().to_ascii_lowercase(),
                column.as_ref().map_or("all", ColumnRef::as_str)
            )
        },
        str::to_string,
    );
    let argument_offset =
        json_optional_i64_field_any(object, &["argument_offset", "arg_offset", "offset"])?;
    let value_transform =
        json_optional_string_field_any(object, &["value_transform", "transform"])?
            .map(str::to_string);
    if ["decimal_output", "precision", "scale", "rounding"]
        .iter()
        .any(|name| object.contains_key(*name))
    {
        return Err(ShardLoomError::InvalidOperation(
            "decimal output options require the native SQL or relation surface".to_string(),
        ));
    }
    if object.contains_key("secondary_column") {
        return Err(ShardLoomError::InvalidOperation(
            "paired aggregates require the native SQL or relation surface".to_string(),
        ));
    }
    let mut measure = VortexSimpleAggregateMeasure::new(function, column, alias);
    if let Some(argument_offset) = argument_offset {
        measure = measure.with_argument_offset(argument_offset);
    }
    if let Some(value_transform) = value_transform {
        measure = measure.with_value_transform(value_transform);
    }
    Ok(measure)
}

fn parse_aggregate_expression(
    value: &serde_json::Value,
) -> Result<VortexAggregateExpression, ShardLoomError> {
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation("aggregate expression must be a JSON object".to_string())
    })?;
    let alias = json_string_field_any(object, &["alias", "output_column"])?.to_string();
    let column = ColumnRef::new(json_string_field_any(
        object,
        &["column", "source_column", "on"],
    )?)?;
    let extra_columns =
        json_optional_column_array_field_any(object, &["extra_columns", "extraColumns"])?
            .unwrap_or_default();
    let function = json_string_field_any(object, &["function", "expr", "transform"])?.to_string();
    let argument_offset =
        json_optional_i64_field_any(object, &["argument_offset", "arg_offset", "offset"])?;
    let mut expression =
        VortexAggregateExpression::new(alias, column, function).with_extra_columns(extra_columns);
    if let Some(argument_offset) = argument_offset {
        expression = expression.with_argument_offset(argument_offset);
    }
    Ok(expression)
}

fn json_optional_aggregate_expression_array_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<Vec<VortexAggregateExpression>>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            return match value {
                serde_json::Value::Array(array) => array
                    .iter()
                    .map(parse_aggregate_expression)
                    .collect::<Result<Vec<_>, _>>()
                    .map(Some),
                _ => Err(ShardLoomError::InvalidOperation(format!(
                    "aggregate {field} must be an array"
                ))),
            };
        }
    }
    Ok(None)
}

fn parse_aggregate_having(
    value: &serde_json::Value,
) -> Result<VortexAggregateHavingExpr, ShardLoomError> {
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "aggregate having expression must be a JSON object".to_string(),
        )
    })?;
    let column = json_string_field_any(object, &["column", "alias"])?.to_string();
    let op = parse_comparison_op(json_string_field_any(object, &["op", "operator"])?).ok_or_else(
        || {
            ShardLoomError::InvalidOperation(
                "aggregate having operator must be one of eq, neq, gt, gte, lt, or lte".to_string(),
            )
        },
    )?;
    let raw_value = object.get("value").ok_or_else(|| {
        ShardLoomError::InvalidOperation("aggregate having expression requires value".to_string())
    })?;
    let value = match raw_value {
        serde_json::Value::String(value) => value.clone(),
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        serde_json::Value::Null | serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            return Err(ShardLoomError::InvalidOperation(
                "aggregate having value must be a scalar string, number, or boolean".to_string(),
            ));
        }
    };
    Ok(VortexAggregateHavingExpr::new(column, op, value))
}

fn json_optional_aggregate_having_array_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<Vec<VortexAggregateHavingExpr>>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            return match value {
                serde_json::Value::Array(array) => array
                    .iter()
                    .map(parse_aggregate_having)
                    .collect::<Result<Vec<_>, _>>()
                    .map(Some),
                _ => Err(ShardLoomError::InvalidOperation(format!(
                    "aggregate {field} must be an array"
                ))),
            };
        }
    }
    Ok(None)
}

fn json_optional_aggregate_order_array_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<Vec<VortexAggregateOrderExpr>>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            let values = value.as_array().ok_or_else(|| {
                ShardLoomError::InvalidOperation(format!(
                    "aggregate field {field} must be an array of order objects"
                ))
            })?;
            let mut out = Vec::with_capacity(values.len());
            for value in values {
                let order = value.as_object().ok_or_else(|| {
                    ShardLoomError::InvalidOperation(
                        "aggregate order_by entries must be JSON objects".to_string(),
                    )
                })?;
                let column = json_string_field_any(order, &["column", "alias", "by"])?;
                let descending =
                    json_optional_bool_field_any(order, &["descending", "desc"])?.unwrap_or(false);
                let mut expression = VortexAggregateOrderExpr::new(column, descending);
                if let Some(nulls) = order.get("nulls") {
                    use shardloom_vortex::relational_query::VortexRelationalNullOrder;
                    expression = expression.with_nulls(match nulls.as_str() {
                        Some(value) if value.eq_ignore_ascii_case("first") => VortexRelationalNullOrder::First,
                        Some(value) if value.eq_ignore_ascii_case("last") => VortexRelationalNullOrder::Last,
                        _ => return Err(ShardLoomError::InvalidOperation(
                            "aggregate/sort order_by nulls must be 'first' or 'last'; no fallback execution was attempted".into(),
                        )),
                    });
                }
                out.push(expression);
            }
            return Ok(Some(out));
        }
    }
    Ok(None)
}

fn json_optional_usize_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<usize>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            let Some(value) = value.as_u64() else {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "field {field} must be a non-negative integer"
                )));
            };
            return usize::try_from(value).map(Some).map_err(|_| {
                ShardLoomError::InvalidOperation(format!("field {field} exceeded usize"))
            });
        }
    }
    Ok(None)
}

fn json_optional_i64_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<i64>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            return value.as_i64().map(Some).ok_or_else(|| {
                ShardLoomError::InvalidOperation(format!("field {field} must be an integer"))
            });
        }
    }
    Ok(None)
}

pub(crate) fn parse_expression_project_primitive_request(
    uri: impl Into<Option<DatasetUri>>,
    payload: &str,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let value = serde_json::from_str::<serde_json::Value>(payload).map_err(|error| {
        ShardLoomError::InvalidOperation(format!(
            "expression-project payload must be valid JSON: {error}"
        ))
    })?;
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project payload must be a JSON object".to_string(),
        )
    })?;
    if object.contains_key("structured_columns") {
        let uri = uri.into().ok_or_else(|| ShardLoomError::InvalidOperation(
            "composed REWRITE admits flat scalar rewrites only; no fallback execution was attempted".into()
        ))?;
        return parse_structured_expression_project_primitive_request(uri, object);
    }
    let columns_value = object.get("columns").ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project payload requires a columns field".to_string(),
        )
    })?;
    let columns = projection::parse_value(columns_value, "expression-project columns")?;
    let rewrites_value = object.get("rewrites").ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project payload requires a non-empty rewrites array".to_string(),
        )
    })?;
    let rewrites_array = rewrites_value.as_array().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project rewrites field must be an array".to_string(),
        )
    })?;
    if rewrites_array.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "expression-project rewrites array must not be empty".to_string(),
        ));
    }
    let mut rewrites = Vec::with_capacity(rewrites_array.len());
    for rewrite_value in rewrites_array {
        rewrites.push(parse_expression_project_rewrite(rewrite_value)?);
    }
    Ok(shardloom_vortex::VortexQueryPrimitiveRequest {
        source_uri: uri.into(),
        expression_projection: Some(VortexExpressionProjectionRequest::new(rewrites)),
        ..shardloom_vortex::VortexQueryPrimitiveRequest::for_relational_input(
            shardloom_vortex::VortexQueryPrimitiveKind::ExpressionProjectRows,
            columns,
        )
    })
}

fn parse_structured_expression_project_primitive_request(
    uri: DatasetUri,
    object: &serde_json::Map<String, serde_json::Value>,
) -> Result<shardloom_vortex::VortexQueryPrimitiveRequest, ShardLoomError> {
    let columns_value = object.get("structured_columns").ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project structured payload requires structured_columns".to_string(),
        )
    })?;
    let columns_array = columns_value.as_array().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project structured_columns must be an array".to_string(),
        )
    })?;
    if columns_array.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "expression-project structured_columns must not be empty".to_string(),
        ));
    }
    let mut columns = Vec::with_capacity(columns_array.len());
    for column in columns_array {
        columns.push(parse_structured_projection_column(column)?);
    }
    Ok(
        shardloom_vortex::VortexQueryPrimitiveRequest::structured_project_rows(
            uri,
            VortexStructuredProjectionRequest::new(columns),
        ),
    )
}

fn parse_structured_projection_column(
    value: &serde_json::Value,
) -> Result<VortexStructuredProjectionColumn, ShardLoomError> {
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project structured column must be a JSON object".to_string(),
        )
    })?;
    let name = json_string_field_any(object, &["name", "alias", "output_column"])?.to_string();
    if object.get("source").is_some() || object.get("source_column").is_some() {
        let source = json_string_field_any(object, &["source", "source_column"])?;
        return Ok(VortexStructuredProjectionColumn::new(
            name,
            VortexStructuredProjectionExpr::SourceColumn(ColumnRef::new(source)?),
        ));
    }
    if let Some(array) = object.get("array").or_else(|| object.get("array_literal")) {
        let values = array.as_array().ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "expression-project structured array column requires an array literal".to_string(),
            )
        })?;
        let mut scalars = Vec::with_capacity(values.len());
        for (index, value) in values.iter().enumerate() {
            scalars.push(parse_structured_scalar(
                value,
                &format!("structured array literal element {index}"),
            )?);
        }
        return Ok(VortexStructuredProjectionColumn::new(
            name,
            VortexStructuredProjectionExpr::ArrayLiteral(scalars),
        ));
    }
    if let Some(struct_value) = object
        .get("struct")
        .or_else(|| object.get("struct_columns"))
    {
        let ProjectionRequest::Columns(columns) =
            projection::parse_value(struct_value, "expression-project structured struct column")?
        else {
            return Err(ShardLoomError::InvalidOperation(
                "expression-project structured struct column must name explicit source columns, not *".into(),
            ));
        };
        if columns.is_empty() {
            return Err(ShardLoomError::InvalidOperation(
                "expression-project structured struct column requires at least one source column"
                    .to_string(),
            ));
        }
        return Ok(VortexStructuredProjectionColumn::new(
            name,
            VortexStructuredProjectionExpr::StructColumns(columns),
        ));
    }
    Err(ShardLoomError::InvalidOperation(
        "expression-project structured column requires source, array, or struct".to_string(),
    ))
}

fn parse_structured_scalar(
    value: &serde_json::Value,
    field: &str,
) -> Result<ScalarValue, ShardLoomError> {
    let value = parse_expression_scalar(value, field, NullScalarPolicy::Allow)?;
    if matches!(
        value,
        ScalarValue::Binary(_)
            | ScalarValue::Decimal128 { .. }
            | ScalarValue::Date32(_)
            | ScalarValue::TimestampMicros(_)
    ) {
        return Err(ShardLoomError::InvalidOperation(
            "structured scalar declarations require primitive literals; typed unary literals do not widen nested construction".into(),
        ));
    }
    Ok(value)
}

fn parse_expression_project_rewrite(
    value: &serde_json::Value,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let object = value.as_object().ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "expression-project rewrite must be a JSON object".to_string(),
        )
    })?;
    let kind = json_string_field(object, "kind")?;
    let target = json_string_field_any(object, &["target_column", "target"])?;
    let target_column = ColumnRef::new(target)?;
    match kind.trim().to_ascii_lowercase().replace('-', "_").as_str() {
        "mask_scalar" | "mask" => parse_mask_scalar_rewrite(object, target_column),
        "replace_scalar" | "replace" => parse_replace_scalar_rewrite(object, target_column),
        "string_replace_scalar" | "string_replace" | "replace_substring" => {
            parse_string_replace_scalar_rewrite(object, target_column)
        }
        "regex_replace_scalar" | "regex_replace" | "replace_regex" => {
            parse_regex_replace_scalar_rewrite(object, target_column)
        }
        "numeric_scalar_arithmetic" | "numeric_arithmetic" | "arithmetic_scalar" => {
            parse_numeric_scalar_arithmetic_rewrite(object, target_column)
        }
        "forward_fill_null" | "ffill_null" | "fill_forward_null" | "pad_null" => {
            parse_forward_fill_null_rewrite(object, target_column)
        }
        "row_number" | "source_order_row_number" | "ordinal" => {
            parse_row_number_rewrite(object, target_column)
        }
        _ => Err(ShardLoomError::InvalidOperation(
            "expression-project rewrite kind must be mask_scalar, replace_scalar, string_replace_scalar, regex_replace_scalar, numeric_scalar_arithmetic, forward_fill_null, or row_number"
                .to_string(),
        )),
    }
}

fn parse_mask_scalar_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let predicate = json_string_field(object, "predicate")?;
    let replacement = object.get("replacement").ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "mask_scalar rewrite requires a replacement scalar".to_string(),
        )
    })?;
    Ok(VortexExpressionRewrite::MaskScalar {
        target_column,
        predicate: parse_tiny_predicate(predicate)?,
        replacement: parse_expression_scalar(replacement, "replacement", NullScalarPolicy::Allow)?,
    })
}

fn parse_replace_scalar_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let to_replace = object
        .get("to_replace")
        .or_else(|| object.get("old"))
        .ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "replace_scalar rewrite requires a to_replace scalar".to_string(),
            )
        })?;
    let replacement = object
        .get("replacement")
        .or_else(|| object.get("new"))
        .ok_or_else(|| {
            ShardLoomError::InvalidOperation(
                "replace_scalar rewrite requires a replacement scalar".to_string(),
            )
        })?;
    Ok(VortexExpressionRewrite::ReplaceScalar {
        target_column,
        to_replace: parse_expression_scalar(to_replace, "to_replace", NullScalarPolicy::Reject)?,
        replacement: parse_expression_scalar(replacement, "replacement", NullScalarPolicy::Allow)?,
    })
}

fn parse_string_replace_scalar_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let needle = json_string_field_any(object, &["needle", "to_replace", "old"])?;
    if needle.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "string_replace_scalar rewrite requires a non-empty needle".to_string(),
        ));
    }
    let replacement = json_string_field_any(object, &["replacement", "new"]).map(str::to_string)?;
    Ok(VortexExpressionRewrite::StringReplaceScalar {
        target_column,
        needle: needle.to_string(),
        replacement,
    })
}

fn parse_regex_replace_scalar_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let pattern = json_string_field_any(object, &["pattern", "regex", "to_replace"])?;
    if pattern.is_empty() {
        return Err(ShardLoomError::InvalidOperation(
            "regex_replace_scalar rewrite requires a non-empty pattern".to_string(),
        ));
    }
    let replacement = json_string_field_any(object, &["replacement", "new"]).map(str::to_string)?;
    Ok(VortexExpressionRewrite::RegexReplaceScalar {
        target_column,
        pattern: pattern.to_string(),
        replacement,
    })
}

fn parse_numeric_scalar_arithmetic_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let operator = json_string_field_any(object, &["operator", "op"])?.trim();
    if !matches!(operator, "+" | "-" | "*" | "/") {
        return Err(ShardLoomError::InvalidOperation(
            "numeric_scalar_arithmetic rewrite operator must be one of +, -, *, or /".to_string(),
        ));
    }
    let operand = object.get("operand").ok_or_else(|| {
        ShardLoomError::InvalidOperation(
            "numeric_scalar_arithmetic rewrite requires an operand scalar".to_string(),
        )
    })?;
    Ok(VortexExpressionRewrite::NumericScalarArithmetic {
        target_column,
        operator: operator.to_string(),
        operand: parse_expression_scalar(operand, "operand", NullScalarPolicy::Reject)?,
    })
}

fn parse_forward_fill_null_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let limit = json_optional_usize_field_any(object, &["limit", "max_fill"])?;
    if limit == Some(0) {
        return Err(ShardLoomError::InvalidOperation(
            "forward_fill_null rewrite limit must be >= 1 when provided".to_string(),
        ));
    }
    Ok(VortexExpressionRewrite::ForwardFillNull {
        target_column,
        limit,
    })
}

fn parse_row_number_rewrite(
    object: &serde_json::Map<String, serde_json::Value>,
    target_column: ColumnRef,
) -> Result<VortexExpressionRewrite, ShardLoomError> {
    let start = json_optional_usize_field_any(object, &["start", "base", "offset"])?.unwrap_or(0);
    Ok(VortexExpressionRewrite::RowNumber {
        target_column,
        start: u64::try_from(start).map_err(|_| {
            ShardLoomError::InvalidOperation("row_number rewrite start exceeded u64".to_string())
        })?,
    })
}

fn json_string_field<'a>(
    object: &'a serde_json::Map<String, serde_json::Value>,
    field: &str,
) -> Result<&'a str, ShardLoomError> {
    json_string_field_any(object, &[field])
}

fn json_usize_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<usize, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            if let Some(number) = value.as_u64() {
                return usize::try_from(number).map_err(|_| {
                    ShardLoomError::InvalidOperation(format!(
                        "rolling field {field} is too large for this platform"
                    ))
                });
            }
            if let Some(text) = value.as_str() {
                return text.parse::<usize>().map_err(|error| {
                    ShardLoomError::InvalidOperation(format!(
                        "rolling field {field} must be a non-negative integer: {error}"
                    ))
                });
            }
            return Err(ShardLoomError::InvalidOperation(format!(
                "rolling field {field} must be an integer or integer string"
            )));
        }
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "rolling payload missing required field {}",
        fields.join("/")
    )))
}

fn json_optional_bool_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<bool>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            if let Some(value) = value.as_bool() {
                return Ok(Some(value));
            }
            if let Some(text) = value.as_str() {
                return match text.trim().to_ascii_lowercase().as_str() {
                    "true" => Ok(Some(true)),
                    "false" => Ok(Some(false)),
                    _ => Err(ShardLoomError::InvalidOperation(format!(
                        "field {field} must be a boolean"
                    ))),
                };
            }
            return Err(ShardLoomError::InvalidOperation(format!(
                "field {field} must be a boolean"
            )));
        }
    }
    Ok(None)
}

fn json_optional_scalar_value_field_any(
    object: &serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<ScalarValue>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            return json_scalar_value(value, field).map(Some);
        }
    }
    Ok(None)
}

fn json_scalar_value(
    value: &serde_json::Value,
    field: &str,
) -> Result<ScalarValue, ShardLoomError> {
    if value.is_object() {
        return parse_expression_scalar(value, field, NullScalarPolicy::Allow);
    }
    match value {
        serde_json::Value::Null => Ok(ScalarValue::Null),
        serde_json::Value::Bool(value) => Ok(ScalarValue::Boolean(*value)),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Ok(ScalarValue::Int64(value))
            } else if let Some(value) = value.as_u64() {
                Ok(ScalarValue::UInt64(value))
            } else if let Some(value) = value.as_f64() {
                if value.is_finite() {
                    Ok(ScalarValue::Float64(value))
                } else {
                    Err(ShardLoomError::InvalidOperation(format!(
                        "field {field} must be a finite scalar"
                    )))
                }
            } else {
                Err(ShardLoomError::InvalidOperation(format!(
                    "field {field} must be a scalar fill value"
                )))
            }
        }
        serde_json::Value::String(value) => Ok(ScalarValue::Utf8(value.clone())),
        serde_json::Value::Array(_) | serde_json::Value::Object(_) => {
            Err(ShardLoomError::InvalidOperation(format!(
                "field {field} supports only scalar fill values"
            )))
        }
    }
}

fn json_optional_string_field_any<'a>(
    object: &'a serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<Option<&'a str>, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            return value
                .as_str()
                .filter(|value| !value.trim().is_empty())
                .map(Some)
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(format!(
                        "field {field} must be a non-empty string"
                    ))
                });
        }
    }
    Ok(None)
}

fn json_string_field_any<'a>(
    object: &'a serde_json::Map<String, serde_json::Value>,
    fields: &[&str],
) -> Result<&'a str, ShardLoomError> {
    for field in fields {
        if let Some(value) = object.get(*field) {
            return value
                .as_str()
                .filter(|value| !value.trim().is_empty())
                .ok_or_else(|| {
                    ShardLoomError::InvalidOperation(format!(
                        "expression-project field {field} must be a non-empty string"
                    ))
                });
        }
    }
    Err(ShardLoomError::InvalidOperation(format!(
        "expression-project payload missing required field {}",
        fields.join("/")
    )))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NullScalarPolicy {
    Allow,
    Reject,
}

fn parse_expression_scalar(
    value: &serde_json::Value,
    field: &str,
    null_policy: NullScalarPolicy,
) -> Result<ScalarValue, ShardLoomError> {
    if let Some(object) = value.as_object() {
        let raw_dtype = json_string_field(object, "type")?.trim();
        let dtype = shardloom_core::temporal::TemporalDType::parse_declaration(raw_dtype)
            .map_or_else(
                || raw_dtype.to_ascii_lowercase().replace('-', "_"),
                |dtype| dtype.as_str().to_owned(),
            );
        let Some(raw) = object.get("value") else {
            return Err(ShardLoomError::InvalidOperation(format!(
                "expression-project scalar {field} requires a value"
            )));
        };
        return parse_typed_expression_scalar(&dtype, raw, field, null_policy);
    }
    parse_untyped_expression_scalar(value, field, null_policy)
}

fn parse_typed_expression_scalar(
    dtype: &str,
    value: &serde_json::Value,
    field: &str,
    null_policy: NullScalarPolicy,
) -> Result<ScalarValue, ShardLoomError> {
    match dtype {
        "null" => {
            if null_policy == NullScalarPolicy::Reject {
                return Err(ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} does not admit null"
                )));
            }
            if value.is_null() {
                Ok(ScalarValue::Null)
            } else {
                Err(ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} null value must be JSON null"
                )))
            }
        }
        "boolean" | "bool" => value.as_bool().map(ScalarValue::Boolean).ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!(
                "expression-project scalar {field} boolean value must be true or false"
            ))
        }),
        "int64" | "int" | "integer" => value.as_i64().map(ScalarValue::Int64).ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!(
                "expression-project scalar {field} int64 value must be an integer"
            ))
        }),
        "uint64" | "uint" | "unsigned" => {
            value.as_u64().map(ScalarValue::UInt64).ok_or_else(|| {
                ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} uint64 value must be a non-negative integer"
                ))
            })
        }
        "float64" | "float" | "double" => value
            .as_f64()
            .filter(|value| value.is_finite())
            .map(ScalarValue::Float64)
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} float64 value must be finite"
                ))
            }),
        "utf8" | "string" | "str" => value
            .as_str()
            .map(|value| ScalarValue::Utf8(value.to_string()))
            .ok_or_else(|| {
                ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} utf8 value must be a string"
                ))
            }),
        _ => parse_exact_expression_scalar(dtype, value, field),
    }
}

fn parse_exact_expression_scalar(
    dtype: &str,
    value: &serde_json::Value,
    field: &str,
) -> Result<ScalarValue, ShardLoomError> {
    use shardloom_core::expression::{
        decimal128_dtype_parts, decode_hex_bytes, parse_decimal128_text, parse_iso_date32,
        parse_iso_timestamp_micros,
    };
    let decimal = decimal128_dtype_parts(&shardloom_core::LogicalDType::Extension(dtype.into()));
    let temporal = shardloom_core::temporal::TemporalDType::parse(dtype);
    if dtype != "binary" && temporal.is_none() && decimal.is_none() {
        return Err(ShardLoomError::InvalidOperation(format!(
            "expression-project scalar {field} has unsupported type {dtype}"
        )));
    }
    let raw = value.as_str().ok_or_else(|| {
        ShardLoomError::InvalidOperation(format!(
            "expression-project scalar {field} {dtype} value must be exact text"
        ))
    })?;
    let invalid = |reason: String| {
        ShardLoomError::InvalidOperation(format!(
            "expression-project scalar {field} {dtype}: {reason}"
        ))
    };
    match dtype {
        "binary" => decode_hex_bytes(raw)
            .map(ScalarValue::Binary)
            .map_err(|reason| invalid(reason.into())),
        "date32" => raw
            .parse::<i32>()
            .map(ScalarValue::Date32)
            .or_else(|_| parse_iso_date32(raw).map(ScalarValue::Date32))
            .map_err(|reason| invalid(reason.to_string())),
        "timestamp_micros" => raw
            .parse::<i64>()
            .map(ScalarValue::TimestampMicros)
            .or_else(|_| parse_iso_timestamp_micros(raw).map(ScalarValue::TimestampMicros))
            .map_err(|reason| invalid(reason.to_string())),
        _ if temporal.is_some() => {
            use shardloom_core::temporal::{TemporalValue, text::TemporalTextCodec};
            let dtype = temporal.expect("admitted temporal type");
            if let Ok(ticks) = raw.parse::<i64>() {
                TemporalValue::new(ticks, dtype).map(TemporalValue::into_scalar)
            } else {
                TemporalTextCodec::new(dtype)?.parse_scalar(raw)
            }
            .map_err(|reason| invalid(reason.to_string()))
        }
        _ => {
            let (precision, scale) = decimal.expect("admitted decimal type above");
            parse_decimal128_text(raw, precision, scale)
                .map(|value| ScalarValue::Decimal128 {
                    value,
                    precision,
                    scale,
                })
                .map_err(invalid)
        }
    }
}

fn parse_untyped_expression_scalar(
    value: &serde_json::Value,
    field: &str,
    null_policy: NullScalarPolicy,
) -> Result<ScalarValue, ShardLoomError> {
    match value {
        serde_json::Value::Null => {
            if null_policy == NullScalarPolicy::Allow {
                Ok(ScalarValue::Null)
            } else {
                Err(ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} does not admit null"
                )))
            }
        }
        serde_json::Value::Bool(value) => Ok(ScalarValue::Boolean(*value)),
        serde_json::Value::Number(value) => {
            if let Some(value) = value.as_i64() {
                Ok(ScalarValue::Int64(value))
            } else if let Some(value) = value.as_u64() {
                Ok(ScalarValue::UInt64(value))
            } else if let Some(value) = value.as_f64().filter(|value| value.is_finite()) {
                Ok(ScalarValue::Float64(value))
            } else {
                Err(ShardLoomError::InvalidOperation(format!(
                    "expression-project scalar {field} numeric value must be finite"
                )))
            }
        }
        serde_json::Value::String(value) => Ok(ScalarValue::Utf8(value.clone())),
        _ => Err(ShardLoomError::InvalidOperation(format!(
            "expression-project scalar {field} must be a typed scalar object, null, boolean, finite number, or string"
        ))),
    }
}

#[cfg(test)]
#[path = "vortex_primitive_payload_tests.rs"]
mod tests;
