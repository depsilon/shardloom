//! Single-source SQL compatibility names and inert operation hints.
use super::super::{
    declared_sql_source_identifier_matches, find_sql_keyword_outside_quotes_and_parens,
};
use super::predicate::{
    compact_ascii_lower, is_summary_identifier, parse_sql_single_quoted_literal,
    split_sql_conjunction_predicates, summary_sql_literal_to_tiny_scalar,
    summary_tiny_predicate_from_sql,
};
use super::{
    OperationHint, PublicVortexPrimitive, PublicWorkflowRouteRequest, is_local_file_format,
};
use shardloom_plan::sql_binder::SqlSingleSourceShape;
use std::collections::BTreeSet;

pub(in crate::public_workflow_route) fn infer_native_vortex_sql_payload(
    request: &PublicWorkflowRouteRequest,
) -> Option<OperationHint> {
    let syntax = request.sql_statement.as_ref()?.syntax();
    if syntax.relational {
        return None;
    }
    let shape = syntax.single_source.as_ref()?;
    // An empty SQL result needs the native relational limit operator. Metadata
    // count and positive-limit primitives must not omit LIMIT 0.
    if shape
        .limit
        .as_deref()
        .is_some_and(|limit| limit.parse::<usize>() == Ok(0))
    {
        return None;
    }
    if request.requested_output != "collect" && !super::super::is_write_request(request) {
        return None;
    }
    if !native_vortex_sql_source_ref_matches_request(
        &shape.source_ref,
        shape.source_is_identifier,
        request,
    ) {
        return None;
    }
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    if let Some(names) = request
        .sql_statement
        .as_ref()?
        .declaration()
        .ok()
        .and_then(|declaration| declaration.file_names.as_deref())
    {
        return Some(aggregate_hint(
            shape,
            &names.projection,
            names.predicate.clone(),
        ));
    }
    let predicate = predicate_for_shape(shape).ok()?;
    if metadata_count(shape) {
        let primitive = if predicate.is_some() {
            PublicVortexPrimitive::CountWhere
        } else {
            PublicVortexPrimitive::Count
        };
        return Some(OperationHint {
            predicate,
            ..OperationHint::new(primitive)
        });
    }
    if let Some(aggregate) = aggregate_for_shape(shape) {
        return Some(aggregate_hint(shape, &aggregate, predicate));
    }
    if shape.group_by.is_none()
        && shape.having.is_none()
        && let (Some(order_by), Some(limit)) = (shape.order_by.as_deref(), shape.limit.as_deref())
    {
        let columns = if shape.projection.trim() == "*" {
            None
        } else {
            Some(normalize_sql_projection_columns(&shape.projection)?)
        };
        return Some(OperationHint {
            predicate,
            columns,
            source_order_limit: Some(limit.to_string()),
            sort_rows: Some(sort_rows_payload_from_sql_order_by(
                order_by,
                shape.offset.as_deref(),
                limit,
            )?),
            ..OperationHint::new(PublicVortexPrimitive::SortRows)
        });
    }
    if shape.group_by.is_some()
        || shape.having.is_some()
        || shape.order_by.is_some()
        || shape.offset.is_some()
    {
        return None;
    }
    // A bare star is the existing native all-column projection. Keep filtered
    // stars on their established filter route and lower an unfiltered star
    // directly instead of rejecting it before reaching the shared writer.
    let columns = normalize_sql_projection_columns(&shape.projection).or_else(|| {
        (shape.projection.trim() == "*" && shape.where_clause.is_none()).then(|| "*".to_string())
    });
    // Only SELECT * may omit a projection in the filter primitive. A scalar
    // expression still needs evaluation after the predicate has selected rows.
    if columns.is_none() && shape.projection.trim() != "*" {
        return None;
    }
    let primitive = match (predicate.is_some(), columns.is_some()) {
        (true, true) => PublicVortexPrimitive::FilterProject,
        (true, false) => PublicVortexPrimitive::Filter,
        (false, true) => PublicVortexPrimitive::Project,
        (false, false) => return None,
    };
    Some(OperationHint {
        predicate,
        columns,
        source_order_limit: shape.limit.clone(),
        ..OperationHint::new(primitive)
    })
}

fn native_vortex_sql_source_ref_matches_request(
    source_ref: &str,
    source_is_identifier: bool,
    request: &PublicWorkflowRouteRequest,
) -> bool {
    request
        .input_format
        .as_deref()
        .is_some_and(|format| format == "vortex" || is_local_file_format(format))
        && request.input_uri.as_deref().is_some_and(|uri| {
            uri == source_ref
                || (source_is_identifier && declared_sql_source_identifier_matches(source_ref, uri))
        })
}

pub(in crate::public_workflow_route) fn normalize_sql_projection_columns(
    projection: &str,
) -> Option<String> {
    let projection = projection.trim();
    if projection == "*" {
        return None;
    }
    let columns = projection
        .split(',')
        .map(str::trim)
        .map(|column| column.strip_prefix("f.").unwrap_or(column))
        .collect::<Vec<_>>();
    if columns.is_empty()
        || !columns.iter().all(|column| {
            is_summary_identifier(column)
                && !["null", "true", "false"]
                    .iter()
                    .any(|literal| column.eq_ignore_ascii_case(literal))
        })
    {
        return None;
    }
    Some(columns.join(","))
}

fn metadata_count(shape: &SqlSingleSourceShape) -> bool {
    // A SQL alias does not turn a footer count into a materializing aggregate.
    compact_ascii_lower(strip_sql_alias(&shape.projection)) == "count(*)"
        && shape.group_by.is_none()
        && shape.having.is_none()
        && shape.order_by.is_none()
        && shape.offset.is_none()
}

fn predicate_for_shape(shape: &SqlSingleSourceShape) -> Result<Option<String>, ()> {
    // A missing WHERE is admissible. A present but unrepresentable filter
    // must decline the hint, never turn into an unfiltered primitive.
    shape
        .where_clause
        .as_deref()
        .map(|clause| summary_tiny_predicate_from_sql(clause).ok_or(()))
        .transpose()
}

fn aggregate_hint(
    shape: &SqlSingleSourceShape,
    projection: &AggregateProjection,
    predicate: Option<String>,
) -> OperationHint {
    OperationHint {
        predicate,
        source_order_limit: shape.limit.clone(),
        aggregate: Some(projection.payload.to_string()),
        ..OperationHint::new(PublicVortexPrimitive::Aggregate)
    }
}

pub(in crate::public_workflow_route) struct AggregateProjection {
    pub(in crate::public_workflow_route) payload: serde_json::Value,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(in crate::public_workflow_route) aliases: Vec<(usize, String)>,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    pub(in crate::public_workflow_route) signed_offset: bool,
}

fn aggregate_for_shape(shape: &SqlSingleSourceShape) -> Option<AggregateProjection> {
    aggregate_payload_from_sql_projection(
        &shape.projection,
        shape.group_by.as_deref(),
        shape.having.as_deref(),
        shape.order_by.as_deref(),
        shape.offset.as_deref(),
    )
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(in crate::public_workflow_route) fn file_projection(
    shape: &SqlSingleSourceShape,
) -> Option<(AggregateProjection, Option<String>)> {
    if metadata_count(shape) {
        return None;
    }
    let projection = aggregate_for_shape(shape)?;
    if projection.aliases.is_empty() {
        return None;
    }
    Some((projection, predicate_for_shape(shape).ok()?))
}

pub(in crate::public_workflow_route) fn aggregate_payload_from_sql_projection(
    projection: &str,
    group_by: Option<&str>,
    having: Option<&str>,
    order_by: Option<&str>,
    offset: Option<&str>,
) -> Option<AggregateProjection> {
    let mut group_spec = if let Some(group_by) = group_by {
        parse_sql_group_by_spec(group_by, projection)?
    } else {
        ParsedSqlGroupSpec::default()
    };
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    let mut aliases = Vec::new();
    let mut parsed_measures = Vec::new();
    let mut projected_columns = Vec::new();
    for (index, item) in split_sql_projection_list(projection)
        .into_iter()
        .enumerate()
    {
        if let Some(measure) = scalar_aggregate_measure_from_sql(index, item) {
            projected_columns.push(measure.alias.clone());
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            if sql_explicit_alias(item).is_none() {
                aliases.push((index, measure.alias.clone()));
            }
            parsed_measures.push(measure);
            continue;
        }
        let projected_group_raw = strip_sql_alias(item.trim()).trim();
        let projected_group = normalize_sql_group_item(projected_group_raw);
        let projected_group_alias = sql_explicit_alias(item.trim());
        let direct_group_matches = projected_group.as_ref().is_some_and(|projected_group| {
            group_spec
                .columns
                .iter()
                .any(|column| column == projected_group)
        });
        let expression_group_matches = group_spec.expressions.iter().any(|expression| {
            expression.expression_key == compact_ascii_lower(projected_group_raw)
                || projected_group_alias.is_some_and(|alias| alias == expression.alias)
        });
        if !direct_group_matches && !expression_group_matches {
            return None;
        }
        projected_columns.push(group_spec.projected_name(
            projected_group_raw,
            projected_group_alias,
            projected_group,
        )?);
    }
    if group_spec.columns.is_empty() && group_spec.expressions.is_empty() && group_by.is_some() {
        return None;
    }
    if parsed_measures.is_empty() {
        return None;
    }
    group_spec.admit_output_layout(&projected_columns, &parsed_measures)?;
    let order_by = match order_by {
        Some(order_by) => parse_sql_aggregate_order_by(order_by, &group_spec, &parsed_measures)?,
        None => Vec::new(),
    };
    let having = match having {
        Some(having) => parse_sql_aggregate_having(having, &parsed_measures)?,
        None => Vec::new(),
    };
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    let signed_offset = parsed_measures
        .iter()
        .any(|measure| measure.payload.get("argument_offset").is_some())
        || group_spec
            .expressions
            .iter()
            .any(|expression| expression.payload["function"] == "add_offset");
    let mut payload = group_spec.into_payload(parsed_measures);
    if !order_by.is_empty() {
        payload.insert("order_by".to_string(), serde_json::Value::Array(order_by));
    }
    if !having.is_empty() {
        payload.insert("having".to_string(), serde_json::Value::Array(having));
    }
    if let Some(offset) = offset {
        let parsed = offset.parse::<usize>().ok()?;
        if parsed > 0 {
            payload.insert(
                "offset".to_string(),
                serde_json::Value::Number(serde_json::Number::from(parsed)),
            );
        }
    }
    Some(AggregateProjection {
        payload: serde_json::Value::Object(payload),
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        aliases,
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        signed_offset,
    })
}

fn sort_rows_payload_from_sql_order_by(
    order_by: &str,
    offset: Option<&str>,
    limit: &str,
) -> Option<String> {
    let order_by = split_sql_projection_list(order_by)
        .into_iter()
        .map(|item| {
            let (expression, descending, nulls) = parse_sql_order_item(item);
            let column = normalize_sql_group_item(strip_sql_alias(expression).trim())?;
            let mut order = serde_json::json!({
                "column": column,
                "descending": descending
            });
            if let Some(nulls) = nulls {
                order["nulls"] = nulls.into();
            }
            Some(order)
        })
        .collect::<Option<Vec<_>>>()?;
    if order_by.is_empty() {
        return None;
    }
    let parsed_limit = limit.parse::<usize>().ok()?;
    if parsed_limit == 0 {
        return None;
    }
    let mut payload = serde_json::Map::new();
    payload.insert("order_by".to_string(), serde_json::Value::Array(order_by));
    payload.insert(
        "limit".to_string(),
        serde_json::Value::Number(serde_json::Number::from(parsed_limit)),
    );
    if let Some(offset) = offset {
        let parsed = offset.parse::<usize>().ok()?;
        if parsed > 0 {
            payload.insert(
                "offset".to_string(),
                serde_json::Value::Number(serde_json::Number::from(parsed)),
            );
        }
    }
    Some(serde_json::Value::Object(payload).to_string())
}

#[derive(Debug, Clone)]
struct ParsedSqlAggregateMeasure {
    payload: serde_json::Value,
    alias: String,
    expression_key: String,
}

#[derive(Debug, Clone)]
struct ParsedSqlGroupExpression {
    payload: serde_json::Value,
    alias: String,
    expression_key: String,
}

#[derive(Debug, Clone, Default)]
struct ParsedSqlGroupSpec {
    columns: Vec<String>,
    expressions: Vec<ParsedSqlGroupExpression>,
}

impl ParsedSqlGroupSpec {
    fn into_payload(
        self,
        parsed_measures: Vec<ParsedSqlAggregateMeasure>,
    ) -> serde_json::Map<String, serde_json::Value> {
        let mut payload = serde_json::Map::new();
        if !self.columns.is_empty() {
            payload.insert(
                "group_by".to_string(),
                serde_json::Value::Array(
                    self.columns
                        .into_iter()
                        .map(serde_json::Value::String)
                        .collect(),
                ),
            );
        }
        if !self.expressions.is_empty() {
            payload.insert(
                "group_expressions".to_string(),
                serde_json::Value::Array(
                    self.expressions
                        .into_iter()
                        .map(|expression| expression.payload)
                        .collect(),
                ),
            );
        }
        let measures = parsed_measures
            .into_iter()
            .map(|measure| measure.payload)
            .collect();
        payload.insert("measures".to_string(), serde_json::Value::Array(measures));
        payload
    }

    fn projected_name(
        &self,
        raw: &str,
        alias: Option<&str>,
        column: Option<String>,
    ) -> Option<String> {
        alias
            .map(str::to_owned)
            .or_else(|| {
                self.expressions
                    .iter()
                    .find(|expression| expression.expression_key == compact_ascii_lower(raw))
                    .map(|expression| expression.alias.clone())
            })
            .or(column)
    }

    // This strategy emits every group key followed by its measures. Mixed raw
    // and computed keys use the existing identity expression to keep the SQL
    // key order in one native key vector. Other projection changes belong to
    // the shared native projection lowerer, not another result rewriter here.
    fn admit_output_layout(
        &mut self,
        projected_columns: &[String],
        measures: &[ParsedSqlAggregateMeasure],
    ) -> Option<()> {
        if projected_columns.iter().eq(self
            .columns
            .iter()
            .chain(self.expressions.iter().map(|expression| &expression.alias))
            .chain(measures.iter().map(|measure| &measure.alias)))
        {
            return Some(());
        }
        let groups = self.columns.len() + self.expressions.len();
        if self.expressions.is_empty()
            || projected_columns.len() != groups + measures.len()
            || !projected_columns[groups..]
                .iter()
                .eq(measures.iter().map(|measure| &measure.alias))
            || projected_columns[..groups]
                .iter()
                .collect::<BTreeSet<_>>()
                .len()
                != groups
        {
            return None;
        }
        let expressions = projected_columns[..groups]
            .iter()
            .map(|name| {
                if let Some(expression) = self
                    .expressions
                    .iter()
                    .find(|expression| &expression.alias == name)
                {
                    return Some(expression.clone());
                }
                self.columns.contains(name).then(|| ParsedSqlGroupExpression {
                payload: serde_json::json!({"alias":name,"column":name,"function":"identity"}),
                alias: name.clone(),
                expression_key: compact_ascii_lower(name),
            })
            })
            .collect::<Option<Vec<_>>>()?;
        self.columns.clear();
        self.expressions = expressions;
        Some(())
    }
}

fn scalar_aggregate_measure_from_sql(
    index: usize,
    item: &str,
) -> Option<ParsedSqlAggregateMeasure> {
    let raw_item = item.trim();
    let alias = sql_explicit_alias(raw_item);
    let item = strip_sql_alias(raw_item).trim();
    let open = item.find('(')?;
    if !item.ends_with(')') || open == 0 {
        return None;
    }
    let function = item[..open].trim().to_ascii_lowercase();
    if !matches!(function.as_str(), "sum" | "count" | "avg" | "min" | "max") {
        return None;
    }
    let argument = item[open + 1..item.len() - 1].trim();
    if function == "count" && argument == "*" {
        let alias = alias
            .filter(|alias| is_summary_identifier(alias))
            .map_or_else(|| format!("count_all_{index}"), str::to_string);
        return Some(ParsedSqlAggregateMeasure {
            payload: serde_json::json!({
            "function": "count",
            "alias": alias
            }),
            alias,
            expression_key: compact_ascii_lower(item),
        });
    }
    if function == "count"
        && let Some(distinct_argument) = argument
            .strip_prefix("DISTINCT ")
            .or_else(|| argument.strip_prefix("distinct "))
    {
        let column = distinct_argument
            .trim()
            .strip_prefix("f.")
            .unwrap_or(distinct_argument.trim());
        if !is_summary_identifier(column) {
            return None;
        }
        let alias = alias
            .filter(|alias| is_summary_identifier(alias))
            .map_or_else(
                || format!("count_distinct_{column}_{index}"),
                str::to_string,
            );
        return Some(ParsedSqlAggregateMeasure {
            payload: serde_json::json!({
                "function": "count_distinct",
                "column": column,
                "alias": alias
            }),
            alias,
            expression_key: compact_ascii_lower(item),
        });
    }
    let (column, argument_offset, value_transform) =
        if let Some(column) = parse_sql_length_expression(argument) {
            (column, 0, Some("length"))
        } else if function == "sum" {
            let (column, offset) = parse_sql_additive_aggregate_argument(argument)
                .unwrap_or_else(|| (argument.strip_prefix("f.").unwrap_or(argument).trim(), 0));
            (column, offset, None)
        } else {
            (
                argument.strip_prefix("f.").unwrap_or(argument).trim(),
                0,
                None,
            )
        };
    if !is_summary_identifier(column) {
        return None;
    }
    let alias = alias
        .filter(|alias| is_summary_identifier(alias))
        .map_or_else(|| format!("{function}_{column}_{index}"), str::to_string);
    let mut payload = serde_json::json!({
        "function": function,
        "column": column,
        "alias": alias
    });
    if argument_offset != 0
        && let serde_json::Value::Object(ref mut object) = payload
    {
        object.insert(
            "argument_offset".to_string(),
            serde_json::Value::Number(serde_json::Number::from(argument_offset)),
        );
    }
    if let Some(value_transform) = value_transform
        && let serde_json::Value::Object(ref mut object) = payload
    {
        object.insert(
            "value_transform".to_string(),
            serde_json::Value::String(value_transform.to_string()),
        );
    }
    Some(ParsedSqlAggregateMeasure {
        payload,
        alias,
        expression_key: compact_ascii_lower(item),
    })
}

fn parse_sql_additive_aggregate_argument(argument: &str) -> Option<(&str, i64)> {
    let argument = argument.trim();
    for operator in ['+', '-'] {
        let Some((column, literal)) = argument.rsplit_once(operator) else {
            continue;
        };
        let column = column.trim().strip_prefix("f.").unwrap_or(column.trim());
        if !is_summary_identifier(column) {
            continue;
        }
        let literal = literal.trim().parse::<i64>().ok()?;
        let offset = if operator == '-' {
            literal.checked_neg()?
        } else {
            literal
        };
        return Some((column, offset));
    }
    let column = argument.strip_prefix("f.").unwrap_or(argument).trim();
    is_summary_identifier(column).then_some((column, 0))
}

fn parse_sql_group_by_spec(group_by: &str, projection: &str) -> Option<ParsedSqlGroupSpec> {
    let mut spec = ParsedSqlGroupSpec::default();
    let projection_items = split_sql_projection_list(projection);
    let projection_expressions = split_sql_projection_list(projection)
        .into_iter()
        .filter_map(parse_sql_group_expression)
        .collect::<Vec<_>>();
    let fallback_column = split_sql_projection_list(group_by)
        .into_iter()
        .find_map(normalize_sql_group_item)
        .or_else(|| {
            projection_items
                .iter()
                .find_map(|item| normalize_sql_group_item(strip_sql_alias(item.trim()).trim()))
        });
    for item in split_sql_projection_list(group_by) {
        if let Ok(ordinal) = item.trim().parse::<usize>()
            && ordinal > 0
            && let Some(projection_item) = projection_items.get(ordinal - 1)
            && let Ok(value) = strip_sql_alias(projection_item.trim())
                .trim()
                .parse::<i64>()
        {
            let column = fallback_column.clone()?;
            let alias = format!("literal_{value}");
            spec.expressions.push(ParsedSqlGroupExpression {
                payload: serde_json::json!({
                    "alias": alias,
                    "column": column,
                    "function": "constant_int",
                    "argument_offset": value
                }),
                alias,
                expression_key: value.to_string(),
            });
            continue;
        }
        if let Some(expression) = projection_expressions
            .iter()
            .find(|expression| expression.alias.eq_ignore_ascii_case(item.trim()))
            .cloned()
        {
            if !spec
                .expressions
                .iter()
                .any(|existing| existing.alias == expression.alias)
            {
                spec.expressions.push(expression);
            }
            continue;
        }
        if let Some(column) = normalize_sql_group_item(item) {
            if !spec.columns.iter().any(|existing| existing == &column) {
                spec.columns.push(column);
            }
            continue;
        }
        let key = compact_ascii_lower(strip_sql_alias(item.trim()).trim());
        let expression = projection_expressions
            .iter()
            .find(|expression| {
                expression.expression_key == key
                    || expression.alias.eq_ignore_ascii_case(item.trim())
            })
            .cloned()
            .or_else(|| parse_sql_group_expression(item))?;
        if !spec
            .expressions
            .iter()
            .any(|existing| existing.alias == expression.alias)
        {
            spec.expressions.push(expression);
        }
    }
    Some(spec)
}

#[allow(clippy::too_many_lines)]
fn parse_sql_group_expression(item: &str) -> Option<ParsedSqlGroupExpression> {
    let alias = sql_explicit_alias(item)
        .filter(|alias| is_summary_identifier(alias))
        .map(str::to_string);
    let expression = strip_sql_alias(item.trim()).trim();
    let expression_key = compact_ascii_lower(expression);
    if let Some(alias) = alias.clone()
        && let Some(column) = normalize_sql_group_item(expression)
        && alias != column
    {
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": column,
                "function": "identity"
            }),
            alias,
            expression_key,
        });
    }
    if let Some((column, offset)) = parse_sql_additive_aggregate_argument(expression)
        && offset != 0
    {
        let alias = alias.unwrap_or_else(|| {
            format!(
                "{}_{}{}",
                column,
                if offset < 0 { "minus" } else { "plus" },
                offset.unsigned_abs()
            )
        });
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": column,
                "function": "add_offset",
                "argument_offset": offset
            }),
            alias,
            expression_key,
        });
    }
    if let Some(column) = parse_sql_length_expression(expression) {
        let alias = alias.unwrap_or_else(|| format!("length_{column}"));
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": column,
                "function": "length"
            }),
            alias,
            expression_key,
        });
    }
    if let Some(column) = parse_sql_extract_minute_expression(expression) {
        let alias = alias.unwrap_or_else(|| "minute".to_string());
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": column,
                "function": "extract_minute"
            }),
            alias,
            expression_key,
        });
    }
    if let Some(column) = parse_sql_date_trunc_minute_expression(expression) {
        let alias = alias.unwrap_or_else(|| "date_trunc_minute".to_string());
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": column,
                "function": "date_trunc_minute"
            }),
            alias,
            expression_key,
        });
    }
    if let Some(column) = parse_sql_regex_domain_expression(expression) {
        let alias = alias.unwrap_or_else(|| "domain".to_string());
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": column,
                "function": "regex_domain"
            }),
            alias,
            expression_key,
        });
    }
    if let Some((referer, search_engine, adv_engine)) =
        parse_sql_case_search_adv_zero_referer_expression(expression)
    {
        let alias = alias.unwrap_or_else(|| "traffic_source_referer".to_string());
        return Some(ParsedSqlGroupExpression {
            payload: serde_json::json!({
                "alias": alias,
                "column": referer,
                "extra_columns": [search_engine, adv_engine],
                "function": "case_search_adv_zero_referer_else_empty"
            }),
            alias,
            expression_key,
        });
    }
    None
}

fn parse_sql_length_expression(expression: &str) -> Option<&str> {
    let inner = parse_sql_function_call(expression, "length")?;
    let column = inner.trim().strip_prefix("f.").unwrap_or(inner.trim());
    is_summary_identifier(column).then_some(column)
}

fn parse_sql_extract_minute_expression(expression: &str) -> Option<&str> {
    let normalized = expression.trim();
    let inner = parse_sql_function_call(normalized, "extract")?;
    let (unit, tail) = inner
        .split_once("FROM")
        .or_else(|| inner.split_once("from"))?;
    if !unit.trim().eq_ignore_ascii_case("minute") {
        return None;
    }
    let column = tail.trim().strip_prefix("f.").unwrap_or(tail.trim());
    is_summary_identifier(column).then_some(column)
}

fn parse_sql_date_trunc_minute_expression(expression: &str) -> Option<&str> {
    let inner = parse_sql_function_call(expression, "date_trunc")?;
    let parts = split_sql_projection_list(inner);
    if parts.len() != 2 {
        return None;
    }
    if !parse_sql_single_quoted_literal(parts[0])?.eq_ignore_ascii_case("minute") {
        return None;
    }
    let column = parts[1]
        .trim()
        .strip_prefix("f.")
        .unwrap_or(parts[1].trim());
    is_summary_identifier(column).then_some(column)
}

pub(in crate::public_workflow_route) fn parse_sql_regex_domain_expression(
    expression: &str,
) -> Option<&str> {
    let inner = parse_sql_function_call(expression, "regexp_replace")?;
    let parts = split_sql_projection_list(inner);
    if parts.len() != 3 {
        return None;
    }
    let column = parts[0]
        .trim()
        .strip_prefix("f.")
        .unwrap_or(parts[0].trim());
    let pattern = parse_sql_single_quoted_literal(parts[1])?;
    let replacement = parse_sql_single_quoted_literal(parts[2])?;
    (is_summary_identifier(column)
        && pattern == r"^https?://(?:www\.)?([^/]+)/.*$"
        && replacement == "\\1")
        .then_some(column)
}

fn parse_sql_case_search_adv_zero_referer_expression(
    expression: &str,
) -> Option<(&str, &str, &str)> {
    let lowered = expression.trim().to_ascii_lowercase();
    if !lowered.starts_with("case when ")
        || !lowered.contains(" then ")
        || !lowered.contains(" else ")
        || !lowered.ends_with(" end")
    {
        return None;
    }
    let when_tail = expression.trim()[4..].trim();
    let when_tail = when_tail
        .strip_prefix("WHEN")
        .or_else(|| when_tail.strip_prefix("when"))?
        .trim();
    let then_position = find_sql_keyword_outside_quotes_and_parens(when_tail, "THEN")?;
    let condition = when_tail[..then_position].trim();
    let then_tail = when_tail[then_position + "THEN".len()..].trim();
    let else_position = find_sql_keyword_outside_quotes_and_parens(then_tail, "ELSE")?;
    let then_value = then_tail[..else_position].trim();
    let else_tail = then_tail[else_position + "ELSE".len()..].trim();
    let else_value = else_tail
        .strip_suffix("END")
        .or_else(|| else_tail.strip_suffix("end"))?
        .trim();
    if !parse_sql_single_quoted_literal(else_value)?.is_empty() {
        return None;
    }
    let referer = then_value
        .trim()
        .strip_prefix("f.")
        .unwrap_or(then_value.trim());
    if !is_summary_identifier(referer) {
        return None;
    }
    let predicates = split_sql_conjunction_predicates(
        condition
            .strip_prefix('(')
            .and_then(|value| value.strip_suffix(')'))
            .unwrap_or(condition),
    );
    let mut zero_columns = Vec::new();
    for predicate in predicates {
        let (column, literal) = predicate.split_once('=')?;
        if summary_sql_literal_to_tiny_scalar(literal.trim())? != "0" {
            return None;
        }
        let column = column.trim().strip_prefix("f.").unwrap_or(column.trim());
        if !is_summary_identifier(column) {
            return None;
        }
        zero_columns.push(column);
    }
    let search_engine = zero_columns
        .iter()
        .find(|column| column.eq_ignore_ascii_case("SearchEngineID"))?;
    let adv_engine = zero_columns
        .iter()
        .find(|column| column.eq_ignore_ascii_case("AdvEngineID"))?;
    Some((referer, search_engine, adv_engine))
}

fn parse_sql_function_call<'a>(expression: &'a str, function: &str) -> Option<&'a str> {
    let trimmed = expression.trim();
    let open = trimmed.find('(')?;
    if !trimmed[..open].trim().eq_ignore_ascii_case(function) || !trimmed.ends_with(')') {
        return None;
    }
    Some(&trimmed[open + 1..trimmed.len() - 1])
}

fn parse_sql_aggregate_order_by(
    order_by: &str,
    group_spec: &ParsedSqlGroupSpec,
    measures: &[ParsedSqlAggregateMeasure],
) -> Option<Vec<serde_json::Value>> {
    split_sql_projection_list(order_by)
        .into_iter()
        .map(|item| {
            let (expression, descending, nulls) = parse_sql_order_item(item);
            let expression = strip_sql_alias(expression).trim();
            let column = normalize_sql_group_item(expression)
                .filter(|column| group_spec.columns.iter().any(|group| group == column))
                .or_else(|| {
                    group_spec
                        .expressions
                        .iter()
                        .find(|group_expression| {
                            group_expression.alias.eq_ignore_ascii_case(expression)
                                || group_expression.expression_key
                                    == compact_ascii_lower(expression)
                        })
                        .map(|group_expression| group_expression.alias.clone())
                })
                .or_else(|| {
                    measures
                        .iter()
                        .find(|measure| {
                            measure.alias.eq_ignore_ascii_case(expression)
                                || measure.expression_key == compact_ascii_lower(expression)
                        })
                        .map(|measure| measure.alias.clone())
                })?;
            let mut order = serde_json::json!({
                "column": column,
                "descending": descending
            });
            if let Some(nulls) = nulls {
                order["nulls"] = nulls.into();
            }
            Some(order)
        })
        .collect()
}

fn parse_sql_aggregate_having(
    having: &str,
    measures: &[ParsedSqlAggregateMeasure],
) -> Option<Vec<serde_json::Value>> {
    split_sql_conjunction_predicates(having)
        .into_iter()
        .map(|predicate| {
            for (sql_op, op) in [
                (">=", "gte"),
                ("<=", "lte"),
                ("!=", "neq"),
                ("<>", "neq"),
                (">", "gt"),
                ("<", "lt"),
                ("=", "eq"),
            ] {
                let Some((left, right)) = predicate.split_once(sql_op) else {
                    continue;
                };
                let left = left.trim();
                let column = measures
                    .iter()
                    .find(|measure| {
                        measure.alias.eq_ignore_ascii_case(left)
                            || measure.expression_key == compact_ascii_lower(left)
                    })
                    .map(|measure| measure.alias.clone())?;
                let value = summary_sql_literal_to_tiny_scalar(right.trim())?;
                return Some(serde_json::json!({
                    "column": column,
                    "op": op,
                    "value": value
                }));
            }
            None
        })
        .collect()
}

fn parse_sql_order_item(item: &str) -> (&str, bool, Option<&'static str>) {
    let item = item.trim();
    let (item, nulls) = ["first", "last"]
        .into_iter()
        .find_map(|placement| {
            let position = find_sql_trailing_keyword(item, placement)?;
            let preceding = item[..position].trim();
            let nulls_position = find_sql_trailing_keyword(preceding, "NULLS")?;
            Some((preceding[..nulls_position].trim(), Some(placement)))
        })
        .unwrap_or((item, None));
    if let Some(position) = find_sql_trailing_keyword(item, "DESC") {
        return (item[..position].trim(), true, nulls);
    }
    if let Some(position) = find_sql_trailing_keyword(item, "ASC") {
        return (item[..position].trim(), false, nulls);
    }
    (item, false, nulls)
}

fn find_sql_trailing_keyword(value: &str, keyword: &str) -> Option<usize> {
    let trimmed = value.trim_end();
    let suffix_start = trimmed.len().checked_sub(keyword.len())?;
    let suffix = &trimmed[suffix_start..];
    if !suffix.eq_ignore_ascii_case(keyword) {
        return None;
    }
    if suffix_start == 0 {
        return Some(0);
    }
    trimmed.as_bytes()[suffix_start - 1]
        .is_ascii_whitespace()
        .then_some(suffix_start - 1)
}

fn normalize_sql_group_item(item: &str) -> Option<String> {
    let item = item.trim();
    let column = item.strip_prefix("f.").unwrap_or(item);
    is_summary_identifier(column).then(|| column.to_string())
}

pub(super) fn split_sql_projection_list(projection: &str) -> Vec<&str> {
    let trimmed = projection.trim();
    if let Ok(items) = shardloom_plan::sql_binder::split_top_level_csv_slices(trimmed) {
        return items.into_iter().filter(|item| !item.is_empty()).collect();
    }
    if trimmed.is_empty() {
        Vec::new()
    } else {
        vec![trimmed]
    }
}

fn strip_sql_alias(item: &str) -> &str {
    shardloom_plan::sql_binder::split_sql_alias(item).0
}

fn sql_explicit_alias(item: &str) -> Option<&str> {
    shardloom_plan::sql_binder::split_sql_alias(item).1
}
