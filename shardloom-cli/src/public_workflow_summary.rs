//! Legacy `DataFrame` operation summaries adapt to the same primitive declaration.
//! An executable SQL statement takes precedence over any accompanying summary.
use super::super::sample_fraction_arg;
use super::predicate::{
    is_summary_identifier, parse_sql_single_quoted_literal, summary_tiny_predicate_from_sql,
};
use super::projection::{normalize_sql_projection_columns, split_sql_projection_list};
use super::{OperationHint, PublicVortexPrimitive, PublicWorkflowRouteRequest};

#[derive(Debug, Clone, Copy)]
pub(in crate::public_workflow_route) struct SummaryOperation<'a> {
    pub(in crate::public_workflow_route) kind: &'a str,
    pub(in crate::public_workflow_route) arg: &'a str,
}

#[derive(Debug, Clone)]
struct SummarySampleShape {
    source_order_limit: Option<String>,
    sample_fraction: Option<String>,
    sample_seed: String,
    sample_replacement: bool,
    sample_weight_column: Option<String>,
}

pub(in crate::public_workflow_route) fn parse_plan_summary_operations(
    summary: &str,
) -> Option<Vec<SummaryOperation<'_>>> {
    let mut operations = Vec::new();
    for segment in summary.split(" -> ") {
        let open = segment.find('(')?;
        if !segment.ends_with(')') || open == 0 {
            return None;
        }
        let kind = &segment[..open];
        if !kind
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch == '_' || ch.is_ascii_digit())
        {
            return None;
        }
        operations.push(SummaryOperation {
            kind,
            arg: &segment[open + 1..segment.len() - 1],
        });
    }
    (!operations.is_empty()).then_some(operations)
}

pub(in crate::public_workflow_route) fn strip_index_metadata_operations<'a>(
    operations: &[SummaryOperation<'a>],
) -> Vec<SummaryOperation<'a>> {
    operations
        .iter()
        .copied()
        .filter(|operation| operation.kind != "set_index")
        .collect()
}

pub(in crate::public_workflow_route) fn summary_read_vortex_matches_input(
    operations: &[SummaryOperation<'_>],
    input_uri: &str,
) -> bool {
    operations.first().is_some_and(|operation| {
        operation.kind == "read_vortex" && operation.arg.trim() == input_uri
    })
}

fn matches_summary_kinds(operations: &[SummaryOperation<'_>], kinds: &[&str]) -> bool {
    operations.len() == kinds.len()
        && operations
            .iter()
            .zip(kinds)
            .all(|(operation, kind)| operation.kind == *kind)
}

fn summary_positive_limit(value: &str) -> bool {
    value.trim().parse::<usize>().is_ok_and(|parsed| parsed > 0)
}

pub(super) fn infer_native_vortex_primitive_payload(
    request: &PublicWorkflowRouteRequest,
    summary: &str,
) -> Option<OperationHint> {
    if request.requested_output != "collect" && !super::super::is_write_request(request) {
        return None;
    }
    let operations = parse_plan_summary_operations(summary)?;
    let operations = strip_index_metadata_operations(&operations);
    if !summary_read_vortex_matches_input(&operations, request.input_uri.as_deref()?) {
        return None;
    }
    infer_native_vortex_sample_primitive_payload(&operations)
        .or_else(|| infer_native_vortex_structured_export_payload(request, &operations))
        .or_else(|| infer_native_vortex_explode_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_rolling_window_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_sort_rows_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_tail_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_drop_duplicates_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_duplicate_mask_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_distinct_primitive_payload(&operations))
        .or_else(|| infer_native_vortex_basic_primitive_payload(&operations))
}

fn native_vortex_primitive_payload(
    primitive: PublicVortexPrimitive,
    predicate: Option<String>,
    columns: Option<String>,
    source_order_limit: Option<String>,
) -> OperationHint {
    OperationHint {
        predicate,
        columns,
        source_order_limit,
        ..OperationHint::new(primitive)
    }
}

fn native_vortex_structured_export_payload(
    source_columns: &[String],
    structured_projection: &serde_json::Value,
    source_order_limit: Option<String>,
) -> OperationHint {
    OperationHint {
        columns: Some(source_columns.join(",")),
        source_order_limit,
        expression_projection: Some(structured_projection.to_string()),
        ..OperationHint::new(PublicVortexPrimitive::ExpressionProject)
    }
}

fn native_vortex_duplicate_mask_primitive_payload(
    columns: String,
    source_order_limit: Option<String>,
    duplicate_keep: Option<String>,
) -> OperationHint {
    OperationHint {
        columns: Some(columns),
        source_order_limit,
        duplicate_keep,
        ..OperationHint::new(PublicVortexPrimitive::DuplicateMask)
    }
}

fn native_vortex_drop_duplicates_primitive_payload(
    predicate: Option<String>,
    output_columns: Option<String>,
    key_columns: String,
    source_order_limit: Option<String>,
    duplicate_keep: Option<String>,
) -> OperationHint {
    OperationHint {
        predicate,
        columns: output_columns,
        source_order_limit,
        duplicate_keep,
        deduplicate_key_columns: Some(key_columns),
        ..OperationHint::new(PublicVortexPrimitive::DropDuplicates)
    }
}

fn native_vortex_sample_primitive_payload(
    predicate: Option<String>,
    columns: Option<String>,
    sample_shape: SummarySampleShape,
) -> OperationHint {
    OperationHint {
        predicate,
        columns,
        source_order_limit: sample_shape.source_order_limit,
        sample_seed: Some(sample_shape.sample_seed),
        sample_fraction: sample_shape.sample_fraction,
        sample_replacement: sample_shape.sample_replacement,
        sample_weight_column: sample_shape.sample_weight_column,
        ..OperationHint::new(PublicVortexPrimitive::Sample)
    }
}

fn infer_native_vortex_structured_export_payload(
    request: &PublicWorkflowRouteRequest,
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if !matches!(
        request.requested_output.as_str(),
        "write_vortex" | "write_parquet" | "write_arrow_ipc" | "write_avro" | "write_orc"
    ) {
        return None;
    }
    if operations.len() < 2 {
        return None;
    }
    let limit = operations
        .last()
        .filter(|operation| operation.kind == "limit" && summary_positive_limit(operation.arg))
        .map(|operation| operation.arg.trim().to_string());
    let end = if limit.is_some() {
        operations.len().saturating_sub(1)
    } else {
        operations.len()
    };
    if operations.get(1)?.kind != "select" {
        return None;
    }
    if operations[2..end]
        .iter()
        .any(|operation| operation.kind != "with_column")
    {
        return None;
    }
    let mut structured_columns = Vec::new();
    let mut source_columns = Vec::new();
    for column in split_sql_projection_list(operations[1].arg) {
        if !is_summary_identifier(column) {
            return None;
        }
        push_unique_string(&mut source_columns, column.to_string());
        structured_columns.push(serde_json::json!({
            "name": column,
            "source": column
        }));
    }
    for operation in &operations[2..end] {
        let (name, expression) = operation.arg.split_once(',')?;
        let name = name.trim();
        if !is_summary_identifier(name) {
            return None;
        }
        let expression = expression.trim();
        let structured_column = if let Some(values) = parse_summary_array_literal(expression) {
            serde_json::json!({
                "name": name,
                "array": values
            })
        } else {
            let columns = parse_summary_struct_columns(expression)?;
            for column in &columns {
                push_unique_string(&mut source_columns, column.clone());
            }
            serde_json::json!({
                "name": name,
                "struct": columns
            })
        };
        structured_columns.push(structured_column);
    }
    if structured_columns.is_empty() || source_columns.is_empty() {
        return None;
    }
    let structured_projection = serde_json::json!({ "structured_columns": structured_columns });
    Some(native_vortex_structured_export_payload(
        &source_columns,
        &structured_projection,
        limit,
    ))
}

fn parse_summary_array_literal(value: &str) -> Option<Vec<serde_json::Value>> {
    let inner = value.trim().strip_prefix("ARRAY[")?.strip_suffix(']')?;
    split_sql_projection_list(inner)
        .into_iter()
        .map(parse_summary_structured_literal)
        .collect()
}

fn parse_summary_struct_columns(value: &str) -> Option<Vec<String>> {
    let inner = value.trim().strip_prefix("STRUCT(")?.strip_suffix(')')?;
    let columns = split_sql_projection_list(inner)
        .into_iter()
        .map(str::trim)
        .map(|column| is_summary_identifier(column).then(|| column.to_string()))
        .collect::<Option<Vec<_>>>()?;
    (!columns.is_empty()).then_some(columns)
}

fn parse_summary_structured_literal(value: &str) -> Option<serde_json::Value> {
    let trimmed = value.trim();
    if trimmed.eq_ignore_ascii_case("NULL") {
        return Some(serde_json::Value::Null);
    }
    if trimmed.eq_ignore_ascii_case("TRUE") {
        return Some(serde_json::Value::Bool(true));
    }
    if trimmed.eq_ignore_ascii_case("FALSE") {
        return Some(serde_json::Value::Bool(false));
    }
    if let Ok(value) = trimmed.parse::<i64>() {
        return Some(serde_json::json!(value));
    }
    if let Ok(value) = trimmed.parse::<f64>()
        && value.is_finite()
    {
        return Some(serde_json::json!(value));
    }
    parse_sql_single_quoted_literal(trimmed).map(serde_json::Value::String)
}

fn push_unique_string(out: &mut Vec<String>, value: String) {
    if !out.iter().any(|existing| existing == &value) {
        out.push(value);
    }
}

fn native_vortex_explode_primitive_payload(
    payload: String,
    columns: Option<String>,
    source_order_limit: Option<String>,
) -> OperationHint {
    OperationHint {
        columns,
        source_order_limit,
        explode_projection: Some(payload),
        ..OperationHint::new(PublicVortexPrimitive::Explode)
    }
}

fn infer_native_vortex_explode_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(operations, &["read_vortex", "explode", "limit"])
        && summary_positive_limit(operations[2].arg)
    {
        let (payload, column) = summary_explode_projection_payload(operations[1].arg)?;
        Some(native_vortex_explode_primitive_payload(
            payload,
            Some(column),
            Some(operations[2].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "explode"]) {
        let (payload, column) = summary_explode_projection_payload(operations[1].arg)?;
        Some(native_vortex_explode_primitive_payload(
            payload,
            Some(column),
            None,
        ))
    } else {
        None
    }
}

fn summary_explode_projection_payload(value: &str) -> Option<(String, String)> {
    let column = value.trim();
    if !is_summary_identifier(column) {
        return None;
    }
    let payload = serde_json::json!({ "column": column }).to_string();
    Some((payload, column.to_string()))
}

fn native_vortex_rolling_window_primitive_payload(
    payload: String,
    columns: Option<String>,
    source_order_limit: Option<String>,
) -> OperationHint {
    OperationHint {
        columns,
        source_order_limit,
        rolling_window: Some(payload),
        ..OperationHint::new(PublicVortexPrimitive::RollingWindow)
    }
}

fn infer_native_vortex_rolling_window_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(operations, &["read_vortex", "rolling_window", "limit"])
        && summary_positive_limit(operations[2].arg)
    {
        let payload = summary_rolling_window_payload(operations[1].arg)?;
        let columns = summary_rolling_window_source_column(&payload)?;
        Some(native_vortex_rolling_window_primitive_payload(
            payload,
            Some(columns),
            Some(operations[2].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "rolling_window"]) {
        let payload = summary_rolling_window_payload(operations[1].arg)?;
        let columns = summary_rolling_window_source_column(&payload)?;
        Some(native_vortex_rolling_window_primitive_payload(
            payload,
            Some(columns),
            None,
        ))
    } else {
        None
    }
}

fn summary_rolling_window_payload(value: &str) -> Option<String> {
    let payload = value.trim();
    (!payload.is_empty()).then(|| payload.to_string())
}

fn summary_rolling_window_source_column(payload: &str) -> Option<String> {
    let value = serde_json::from_str::<serde_json::Value>(payload).ok()?;
    let column = value
        .get("source_column")
        .or_else(|| value.get("column"))
        .or_else(|| value.get("on"))
        .and_then(serde_json::Value::as_str)?
        .trim();
    is_summary_identifier(column).then(|| column.to_string())
}

fn native_vortex_sort_rows_primitive_payload(
    predicate: Option<String>,
    columns: Option<String>,
    source_order_limit: String,
    sort_rows: String,
) -> OperationHint {
    OperationHint {
        predicate,
        columns,
        source_order_limit: Some(source_order_limit),
        sort_rows: Some(sort_rows),
        ..OperationHint::new(PublicVortexPrimitive::SortRows)
    }
}

fn infer_native_vortex_sort_rows_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(operations, &["read_vortex", "select", "sort", "limit"])
        && summary_positive_limit(operations[3].arg)
    {
        let limit = operations[3].arg.trim().to_string();
        return Some(native_vortex_sort_rows_primitive_payload(
            None,
            Some(operations[1].arg.trim().to_string()),
            limit.clone(),
            summary_sort_rows_payload(operations[2].arg, &limit)?,
        ));
    }
    if matches_summary_kinds(
        operations,
        &["read_vortex", "filter", "select", "sort", "limit"],
    ) && summary_positive_limit(operations[4].arg)
    {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        let limit = operations[4].arg.trim().to_string();
        return Some(native_vortex_sort_rows_primitive_payload(
            Some(predicate),
            Some(operations[2].arg.trim().to_string()),
            limit.clone(),
            summary_sort_rows_payload(operations[3].arg, &limit)?,
        ));
    }
    None
}

fn summary_sort_rows_payload(sort: &str, limit: &str) -> Option<String> {
    let parts = sort.split(',').map(str::trim).collect::<Vec<_>>();
    let (descending, column) = match parts.as_slice() {
        ["desc" | "DESC", column] | [column, "desc" | "DESC"] => (true, *column),
        ["asc" | "ASC", column] | [column, "asc" | "ASC"] | [column] => (false, *column),
        _ => return None,
    };
    if !is_summary_identifier(column) {
        return None;
    }
    let parsed_limit = limit.parse::<usize>().ok()?;
    if parsed_limit == 0 {
        return None;
    }
    Some(
        serde_json::json!({
            "order_by": [{"column": column, "descending": descending}],
            "limit": parsed_limit
        })
        .to_string(),
    )
}

fn infer_native_vortex_distinct_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(
        operations,
        &["read_vortex", "filter", "select", "distinct", "limit"],
    ) && summary_positive_limit(operations[4].arg)
    {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            Some(predicate),
            Some(operations[2].arg.trim().to_string()),
            Some(operations[4].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter", "select", "distinct"]) {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            Some(predicate),
            Some(operations[2].arg.trim().to_string()),
            None,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter", "distinct", "limit"])
        && summary_positive_limit(operations[3].arg)
    {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            Some(predicate),
            None,
            Some(operations[3].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter", "distinct"]) {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            Some(predicate),
            None,
            None,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "select", "distinct", "limit"])
        && summary_positive_limit(operations[3].arg)
    {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            None,
            Some(operations[1].arg.trim().to_string()),
            Some(operations[3].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "select", "distinct"]) {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            None,
            Some(operations[1].arg.trim().to_string()),
            None,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "distinct", "limit"])
        && summary_positive_limit(operations[2].arg)
    {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            None,
            None,
            Some(operations[2].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "distinct"]) {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Distinct,
            None,
            None,
            None,
        ))
    } else {
        None
    }
}

fn infer_native_vortex_drop_duplicates_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    for duplicate_kind in ["drop_duplicates", "drop-duplicates", "drop_duplicate_rows"] {
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", "filter", "select", duplicate_kind, "limit"],
            Some(1),
            Some(2),
            3,
            Some(4),
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", "filter", "select", duplicate_kind],
            Some(1),
            Some(2),
            3,
            None,
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", "filter", duplicate_kind, "limit"],
            Some(1),
            None,
            2,
            Some(3),
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", "filter", duplicate_kind],
            Some(1),
            None,
            2,
            None,
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", "select", duplicate_kind, "limit"],
            None,
            Some(1),
            2,
            Some(3),
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", "select", duplicate_kind],
            None,
            Some(1),
            2,
            None,
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", duplicate_kind, "limit"],
            None,
            None,
            1,
            Some(2),
        ) {
            return Some(payload);
        }
        if let Some(payload) = infer_native_vortex_drop_duplicates_variant(
            operations,
            &["read_vortex", duplicate_kind],
            None,
            None,
            1,
            None,
        ) {
            return Some(payload);
        }
    }
    None
}

fn infer_native_vortex_drop_duplicates_variant(
    operations: &[SummaryOperation<'_>],
    kinds: &[&str],
    predicate_index: Option<usize>,
    output_index: Option<usize>,
    duplicate_index: usize,
    limit_index: Option<usize>,
) -> Option<OperationHint> {
    if !matches_summary_kinds(operations, kinds) {
        return None;
    }
    let source_order_limit = if let Some(index) = limit_index {
        if !summary_positive_limit(operations[index].arg) {
            return None;
        }
        Some(operations[index].arg.trim().to_string())
    } else {
        None
    };
    let predicate = if let Some(index) = predicate_index {
        Some(summary_tiny_predicate_from_sql(operations[index].arg)?)
    } else {
        None
    };
    let output_columns = if let Some(index) = output_index {
        Some(normalize_sql_projection_columns(operations[index].arg)?)
    } else {
        None
    };
    let (key_columns, duplicate_keep) =
        summary_duplicate_mask_columns_and_keep(operations[duplicate_index].arg)?;
    Some(native_vortex_drop_duplicates_primitive_payload(
        predicate,
        output_columns,
        key_columns,
        source_order_limit,
        duplicate_keep,
    ))
}

fn infer_native_vortex_duplicate_mask_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    for duplicate_kind in ["duplicate_mask", "duplicated"] {
        if matches_summary_kinds(
            operations,
            &["read_vortex", "select", duplicate_kind, "limit"],
        ) && summary_positive_limit(operations[3].arg)
        {
            let (columns, duplicate_keep) =
                summary_duplicate_mask_columns_and_keep(operations[2].arg)?;
            return Some(native_vortex_duplicate_mask_primitive_payload(
                columns,
                Some(operations[3].arg.trim().to_string()),
                duplicate_keep,
            ));
        }
        if matches_summary_kinds(operations, &["read_vortex", "select", duplicate_kind]) {
            let (columns, duplicate_keep) =
                summary_duplicate_mask_columns_and_keep(operations[2].arg)?;
            return Some(native_vortex_duplicate_mask_primitive_payload(
                columns,
                None,
                duplicate_keep,
            ));
        }
        if matches_summary_kinds(operations, &["read_vortex", duplicate_kind, "limit"])
            && summary_positive_limit(operations[2].arg)
        {
            let (columns, duplicate_keep) =
                summary_duplicate_mask_columns_and_keep(operations[1].arg)?;
            return Some(native_vortex_duplicate_mask_primitive_payload(
                columns,
                Some(operations[2].arg.trim().to_string()),
                duplicate_keep,
            ));
        }
        if matches_summary_kinds(operations, &["read_vortex", duplicate_kind]) {
            let (columns, duplicate_keep) =
                summary_duplicate_mask_columns_and_keep(operations[1].arg)?;
            return Some(native_vortex_duplicate_mask_primitive_payload(
                columns,
                None,
                duplicate_keep,
            ));
        }
    }
    None
}

fn summary_duplicate_mask_columns_and_keep(value: &str) -> Option<(String, Option<String>)> {
    let mut columns = Vec::new();
    let mut duplicate_keep = None;
    for part in value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
    {
        if let Some(keep) = part.strip_prefix("keep=") {
            if duplicate_keep.is_some() || !matches!(keep, "first" | "last" | "false") {
                return None;
            }
            duplicate_keep = Some(keep.to_string());
        } else {
            if !is_summary_identifier(part) {
                return None;
            }
            columns.push(part.to_string());
        }
    }
    (!columns.is_empty()).then(|| (columns.join(","), duplicate_keep))
}

fn infer_native_vortex_sample_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(operations, &["read_vortex", "filter", "select", "sample"]) {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        let sample_shape = summary_sample_shape(operations[3].arg)?;
        Some(native_vortex_sample_primitive_payload(
            Some(predicate),
            Some(operations[2].arg.trim().to_string()),
            sample_shape,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter", "sample"]) {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        let sample_shape = summary_sample_shape(operations[2].arg)?;
        Some(native_vortex_sample_primitive_payload(
            Some(predicate),
            None,
            sample_shape,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "select", "sample"]) {
        let sample_shape = summary_sample_shape(operations[2].arg)?;
        Some(native_vortex_sample_primitive_payload(
            None,
            Some(operations[1].arg.trim().to_string()),
            sample_shape,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "sample"]) {
        let sample_shape = summary_sample_shape(operations[1].arg)?;
        Some(native_vortex_sample_primitive_payload(
            None,
            None,
            sample_shape,
        ))
    } else {
        None
    }
}

fn summary_sample_shape(value: &str) -> Option<SummarySampleShape> {
    let parts = value
        .split(',')
        .map(str::trim)
        .filter(|part| !part.is_empty())
        .collect::<Vec<_>>();
    if parts.is_empty() {
        return None;
    }
    if parts.first().copied() == Some("fraction") {
        let fraction = *parts.get(1)?;
        let seed = parts.get(2).copied().unwrap_or("0");
        let replacement = matches!(parts.get(3).copied(), Some("replacement" | "replace=true"));
        let valid_replacement_marker = match parts.get(3).copied() {
            None | Some("replacement" | "replace=true") => true,
            Some(_) => false,
        };
        if parts.len() <= if replacement { 4 } else { 3 }
            && sample_fraction_arg("sample fraction", fraction).is_ok()
            && seed.parse::<u64>().is_ok()
            && valid_replacement_marker
        {
            return Some(SummarySampleShape {
                source_order_limit: None,
                sample_fraction: Some(fraction.to_string()),
                sample_seed: seed.to_string(),
                sample_replacement: replacement,
                sample_weight_column: None,
            });
        }
        return None;
    }
    let mut source_order_limit = None;
    let mut sample_fraction = None;
    let mut sample_seed = "0".to_string();
    let mut sample_replacement = false;
    let mut sample_weight_column = None;
    let mut saw_seed = false;
    for (index, part) in parts.iter().enumerate() {
        if let Some(value) = part.strip_prefix("n=") {
            if source_order_limit.is_some() || !summary_positive_limit(value) {
                return None;
            }
            source_order_limit = Some(value.to_string());
        } else if let Some(value) = part
            .strip_prefix("frac=")
            .or_else(|| part.strip_prefix("fraction="))
        {
            if sample_fraction.is_some() || sample_fraction_arg("sample fraction", value).is_err() {
                return None;
            }
            sample_fraction = Some(value.to_string());
        } else if let Some(value) = part
            .strip_prefix("seed=")
            .or_else(|| part.strip_prefix("random_state="))
        {
            if saw_seed || value.parse::<u64>().is_err() {
                return None;
            }
            sample_seed = value.to_string();
            saw_seed = true;
        } else if *part == "replacement" || *part == "replace=true" {
            if sample_replacement {
                return None;
            }
            sample_replacement = true;
        } else if let Some(value) = part
            .strip_prefix("weights=")
            .or_else(|| part.strip_prefix("weight="))
        {
            if sample_weight_column.is_some() || shardloom_core::ColumnRef::new(value).is_err() {
                return None;
            }
            sample_weight_column = Some(value.to_string());
        } else if index == 0 && source_order_limit.is_none() && summary_positive_limit(part) {
            source_order_limit = Some((*part).to_string());
        } else if index == 1 && !saw_seed && part.parse::<u64>().is_ok() {
            sample_seed = (*part).to_string();
            saw_seed = true;
        } else {
            return None;
        }
    }
    if source_order_limit.is_some() == sample_fraction.is_some() {
        None
    } else {
        Some(SummarySampleShape {
            source_order_limit,
            sample_fraction,
            sample_seed,
            sample_replacement,
            sample_weight_column,
        })
    }
}

fn infer_native_vortex_tail_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(operations, &["read_vortex", "select", "tail"])
        && summary_positive_limit(operations[2].arg)
    {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Tail,
            None,
            Some(operations[1].arg.trim().to_string()),
            Some(operations[2].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "tail"])
        && summary_positive_limit(operations[1].arg)
    {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Tail,
            None,
            None,
            Some(operations[1].arg.trim().to_string()),
        ))
    } else {
        None
    }
}

fn infer_native_vortex_basic_primitive_payload(
    operations: &[SummaryOperation<'_>],
) -> Option<OperationHint> {
    if matches_summary_kinds(operations, &["read_vortex", "filter", "select", "limit"])
        && summary_positive_limit(operations[3].arg)
    {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::FilterProject,
            Some(predicate),
            Some(operations[2].arg.trim().to_string()),
            Some(operations[3].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter", "select"]) {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::FilterProject,
            Some(predicate),
            Some(operations[2].arg.trim().to_string()),
            None,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter", "limit"])
        && summary_positive_limit(operations[2].arg)
    {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Filter,
            Some(predicate),
            None,
            Some(operations[2].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "filter"]) {
        let predicate = summary_tiny_predicate_from_sql(operations[1].arg)?;
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Filter,
            Some(predicate),
            None,
            None,
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "select", "limit"])
        && summary_positive_limit(operations[2].arg)
    {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Project,
            None,
            Some(operations[1].arg.trim().to_string()),
            Some(operations[2].arg.trim().to_string()),
        ))
    } else if matches_summary_kinds(operations, &["read_vortex", "select"]) {
        Some(native_vortex_primitive_payload(
            PublicVortexPrimitive::Project,
            None,
            Some(operations[1].arg.trim().to_string()),
            None,
        ))
    } else {
        None
    }
}
