//! Validate the declared operation and bind it to the shared native request.
//! Pure route inspection never opens the declared dataset or its outputs.

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
use super::{DatasetUri, spill};
use super::{
    Diagnostic, PublicVortexPrimitive, PublicWorkflowRoutePlan, PublicWorkflowRouteRequest,
    ShardLoomError, blocked_route, native_vortex_payload_blocked_route,
    native_vortex_resource_hint_blocker, vortex_primitive_execution,
};

pub(super) fn native_vortex_primitive_input(
    request: &PublicWorkflowRouteRequest,
    primitive: PublicVortexPrimitive,
) -> Result<vortex_primitive_execution::PrimitiveInput<'_>, ShardLoomError> {
    use PublicVortexPrimitive as Kind;
    use vortex_primitive_execution::PrimitiveInput as Input;
    let predicate = request.vortex_predicate.as_deref();
    let projection = request.vortex_columns.as_deref();
    let columns = projection.unwrap_or("*");
    let required_predicate = || required_native_vortex_payload(predicate, "vortex predicate");
    let required_columns = || required_native_vortex_payload(projection, "vortex columns");
    Ok(match primitive {
        Kind::Count => Input::Count,
        Kind::CountWhere => Input::CountWhere(required_predicate()?),
        Kind::Filter => Input::Filter(required_predicate()?),
        Kind::Project => Input::Project(required_columns()?),
        Kind::FilterProject => Input::FilterProject {
            predicate: required_predicate()?,
            columns: required_columns()?,
        },
        Kind::Distinct => Input::Distinct { predicate, columns },
        Kind::DropDuplicates => Input::DropDuplicates {
            predicate,
            columns,
            keys: required_native_vortex_payload(
                request.vortex_deduplicate_key_columns.as_deref(),
                "vortex deduplicate key columns",
            )?,
        },
        Kind::DuplicateMask => Input::DuplicateMask(required_columns()?),
        Kind::Tail => Input::Tail(columns),
        Kind::Sample => Input::Sample { predicate, columns },
        Kind::ExpressionProject => Input::ExpressionProject(required_native_vortex_payload(
            request.vortex_expression_projection.as_deref(),
            "vortex expression projection",
        )?),
        Kind::Melt => Input::Melt(required_native_vortex_payload(
            request.vortex_melt_projection.as_deref(),
            "vortex melt projection",
        )?),
        Kind::Explode => Input::Explode {
            payload: required_native_vortex_payload(
                request.vortex_explode_projection.as_deref(),
                "vortex explode projection",
            )?,
            columns: projection,
        },
        Kind::Pivot => Input::Pivot(required_native_vortex_payload(
            request.vortex_pivot_projection.as_deref(),
            "vortex pivot projection",
        )?),
        Kind::RollingWindow => Input::RollingWindow(required_native_vortex_payload(
            request.vortex_rolling_window.as_deref(),
            "vortex rolling window",
        )?),
        Kind::Aggregate => Input::Aggregate {
            predicate,
            payload: required_native_vortex_payload(
                request.vortex_aggregate.as_deref(),
                "vortex aggregate",
            )?,
        },
        Kind::SortRows => Input::SortRows {
            predicate,
            columns: projection,
            payload: required_native_vortex_payload(
                request.vortex_sort_rows.as_deref(),
                "vortex sort rows",
            )?,
        },
    })
}

// Computed unary payloads describe the operation, not the source predicate.
// Preserve the separate public predicate before computation and LIMIT.
#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
fn attach_native_unary_source_predicate(
    request: &PublicWorkflowRouteRequest,
    primitive_request: &mut shardloom_vortex::VortexQueryPrimitiveRequest,
) -> Result<(), ShardLoomError> {
    use shardloom_vortex::VortexQueryPrimitiveKind as Kind;
    let Some(predicate) = request.vortex_predicate.as_deref() else {
        return Ok(());
    };
    match primitive_request.kind {
        Kind::TailRows | Kind::DuplicateMaskRows => {
            return Err(ShardLoomError::InvalidOperation(
                "source predicates are not admitted for tail or duplicate_mask; no fallback execution was attempted".to_owned(),
            ));
        }
        Kind::ExpressionProjectRows
        | Kind::MeltRows
        | Kind::ExplodeRows
        | Kind::PivotRows
        | Kind::RollingWindowRows => {}
        _ => return Ok(()),
    }
    // Constructed lists and structs use the same shared scan/filter/limit/project
    // plan as other native expressions. The predicate belongs to the source and
    // must remain attached even when its columns are absent from the output.
    primitive_request.predicate =
        Some(vortex_primitive_execution::parse_tiny_predicate(predicate)?);
    Ok(())
}

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
pub(super) fn bind_native_vortex_request(
    request: &PublicWorkflowRouteRequest,
    primitive: PublicVortexPrimitive,
    uri: DatasetUri,
) -> Result<
    (
        shardloom_vortex::VortexQueryPrimitiveRequest,
        vortex_primitive_execution::PrimitiveInput<'_>,
    ),
    ShardLoomError,
> {
    let input = native_vortex_primitive_input(request, primitive)?;
    let mut primitive_request = input.bind(uri)?;
    if let Some(columns) = request.vortex_columns.as_deref()
        && matches!(
            primitive,
            PublicVortexPrimitive::ExpressionProject
                | PublicVortexPrimitive::Melt
                | PublicVortexPrimitive::Pivot
                | PublicVortexPrimitive::RollingWindow
                | PublicVortexPrimitive::Aggregate
        )
    {
        validate_computed_projection(columns, &primitive_request.projection)?;
    }
    spill::attach(request, &mut primitive_request)?;
    attach_native_unary_source_predicate(request, &mut primitive_request)?;
    if let Some(limit) = request.vortex_source_order_limit.as_ref() {
        primitive_request = primitive_request
            .with_source_order_limit(positive_usize_arg("source-order limit", limit)?);
    }
    if let Some(seed) = request.vortex_sample_seed.as_ref() {
        primitive_request =
            primitive_request.with_sample_seed(non_negative_u64_arg("sample seed", seed)?);
    }
    if let Some(fraction) = request.vortex_sample_fraction.as_ref() {
        primitive_request = primitive_request
            .with_sample_fraction(sample_fraction_arg("sample fraction", fraction)?);
    }
    primitive_request =
        primitive_request.with_sample_replacement(request.vortex_sample_replacement);
    if let Some(column) = request.vortex_sample_weight_column.as_ref() {
        primitive_request =
            primitive_request.with_sample_weight_column(shardloom_core::ColumnRef::new(column)?);
    }
    primitive_request = primitive_request.with_duplicate_keep(duplicate_keep_policy_arg(
        request.vortex_duplicate_keep.as_deref(),
    )?);
    Ok((primitive_request, input))
}

/// A computed payload already determines its input fields. A second list
/// must describe the same selection, including the order of projected fields.
#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
fn validate_computed_projection(
    columns: &str,
    projection: &shardloom_plan::ProjectionRequest,
) -> Result<(), ShardLoomError> {
    use shardloom_plan::ProjectionRequest;
    let supplied = vortex_primitive_execution::parse_projection_columns(columns)?;
    if supplied.is_all() || &supplied == projection {
        return Ok(());
    }
    // A pivot can read one input as both its index and its pivot key.
    if let (ProjectionRequest::Columns(supplied), ProjectionRequest::Columns(required)) =
        (&supplied, projection)
    {
        let mut seen = std::collections::BTreeSet::new();
        if required
            .iter()
            .filter(|column| seen.insert(column.as_str()))
            .eq(supplied)
        {
            return Ok(());
        }
    }
    Err(ShardLoomError::InvalidOperation(
        "conflicting projection declarations; omit --vortex-columns or match the computed payload; no fallback execution was attempted".into(),
    ))
}

pub(super) fn native_vortex_primitive_payload_blocker(
    request: &PublicWorkflowRouteRequest,
    primitive: PublicVortexPrimitive,
) -> Option<PublicWorkflowRoutePlan> {
    if let Some(plan) = required_primitive_payload(request, primitive) {
        return Some(plan);
    }
    if request.vortex_source_order_limit.is_some() && !primitive.allows_source_order_limit() {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_source_order_limit",
            "native Vortex primitive does not admit a source-order limit",
            "use --vortex-source-order-limit only with filter, project, filter_project, distinct, drop_duplicates, duplicate_mask, tail, sample, expression_project, melt, explode, pivot, rolling_window, aggregate, or sort_rows",
        ));
    }
    if let Some(plan) = row_selection_blocker(request, primitive)
        .or_else(|| unexpected_primitive_payload(request, primitive))
    {
        return Some(plan);
    }
    if primitive == PublicVortexPrimitive::SortRows && request.vortex_source_order_limit.is_none() {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_source_order_limit",
            "native Vortex sort rows require a bounded row count",
            "pass --vortex-source-order-limit with the requested top row count",
        ));
    }
    if let Some(fraction) = request.vortex_sample_fraction.as_ref()
        && sample_fraction_arg("sample fraction", fraction).is_err()
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_fraction",
            "native Vortex sample fraction must be finite and in the range (0, 1]",
            "pass --vortex-sample-fraction with a decimal value greater than 0 and no greater than 1",
        ));
    }
    if request.materialization_policy == "zero_decode" && primitive != PublicVortexPrimitive::Count
    {
        let reason = match primitive {
            PublicVortexPrimitive::Aggregate => {
                "aggregate compute requires admitted native array decoding and typed materialization"
            }
            PublicVortexPrimitive::CountWhere => {
                "zero_decode requires an admitted metadata count without a row predicate"
            }
            PublicVortexPrimitive::Project
            | PublicVortexPrimitive::Filter
            | PublicVortexPrimitive::FilterProject
                if request.requested_output == "collect" =>
            {
                "JSON collect requires scalar decoding at its sink"
            }
            _ => "native row computation requires admitted materialization",
        };
        return Some(blocked_route(
            "cg21.route.source_materialization_required",
            reason,
            Diagnostic::materialization_required(
                "public_workflow_route.materialization_policy",
                reason,
                "use --materialization-policy bounded or request a metadata-only count",
            ),
        ));
    }
    native_vortex_resource_hint_blocker(request)
}

fn required_primitive_payload(
    request: &PublicWorkflowRouteRequest,
    primitive: PublicVortexPrimitive,
) -> Option<PublicWorkflowRoutePlan> {
    if primitive.requires_predicate() && request.vortex_predicate.is_none() {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_predicate",
            "native Vortex primitive requires a predicate payload",
            "pass --vortex-predicate with the scoped tiny predicate expression",
        ));
    }
    if primitive.requires_columns() && request.vortex_columns.is_none() {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_columns",
            "native Vortex primitive requires a projection payload",
            "pass --vortex-columns with comma-separated projected columns",
        ));
    }
    if request.vortex_predicate.is_some()
        && matches!(
            primitive,
            PublicVortexPrimitive::Count | PublicVortexPrimitive::Project
        )
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_predicate",
            "the declared primitive does not consume a predicate",
            "use count_where for a filtered count or filter_project for a filtered projection",
        ));
    }
    if request.vortex_columns.is_some()
        && matches!(
            primitive,
            PublicVortexPrimitive::Count
                | PublicVortexPrimitive::CountWhere
                | PublicVortexPrimitive::Filter
        )
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_columns",
            "the declared primitive does not consume a projection",
            "remove --vortex-columns for a count or use filter_project for a filtered projection",
        ));
    }
    let (field, reason, action) = match primitive {
        PublicVortexPrimitive::DropDuplicates
            if request.vortex_deduplicate_key_columns.is_none() =>
        {
            (
                "public_workflow_route.vortex_deduplicate_key_columns",
                "native Vortex drop_duplicates requires explicit row-key columns",
                "pass --vortex-deduplicate-key-columns with comma-separated key columns",
            )
        }
        PublicVortexPrimitive::ExpressionProject
            if request.vortex_expression_projection.is_none() =>
        {
            (
                "public_workflow_route.vortex_expression_projection",
                "native Vortex expression-project primitive requires an expression projection payload",
                "pass --vortex-expression-projection with the scoped typed rewrite JSON",
            )
        }
        PublicVortexPrimitive::Melt if request.vortex_melt_projection.is_none() => (
            "public_workflow_route.vortex_melt_projection",
            "native Vortex melt primitive requires a melt projection payload",
            "pass --vortex-melt-projection with the scoped typed melt JSON",
        ),
        PublicVortexPrimitive::Explode if request.vortex_explode_projection.is_none() => (
            "public_workflow_route.vortex_explode_projection",
            "native Vortex explode primitive requires an explode projection payload",
            "pass --vortex-explode-projection with the scoped list explode JSON",
        ),
        PublicVortexPrimitive::Pivot if request.vortex_pivot_projection.is_none() => (
            "public_workflow_route.vortex_pivot_projection",
            "native Vortex pivot primitive requires a pivot projection payload",
            "pass --vortex-pivot-projection with the scoped wide-reshape JSON",
        ),
        PublicVortexPrimitive::RollingWindow if request.vortex_rolling_window.is_none() => (
            "public_workflow_route.vortex_rolling_window",
            "native Vortex rolling-window primitive requires a rolling-window payload",
            "pass --vortex-rolling-window with the scoped source-order rolling JSON",
        ),
        PublicVortexPrimitive::Aggregate if request.vortex_aggregate.is_none() => (
            "public_workflow_route.vortex_aggregate",
            "native Vortex aggregate primitive requires an aggregate payload",
            "pass --vortex-aggregate with the scoped scalar aggregate JSON",
        ),
        PublicVortexPrimitive::SortRows if request.vortex_sort_rows.is_none() => (
            "public_workflow_route.vortex_sort_rows",
            "native Vortex sort-row primitive requires a sort payload",
            "pass --vortex-sort-rows with the scoped order_by JSON",
        ),
        _ => return None,
    };
    Some(native_vortex_payload_blocked_route(field, reason, action))
}

fn row_selection_blocker(
    request: &PublicWorkflowRouteRequest,
    primitive: PublicVortexPrimitive,
) -> Option<PublicWorkflowRoutePlan> {
    if primitive == PublicVortexPrimitive::Tail && request.vortex_source_order_limit.is_none() {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_source_order_limit",
            "native Vortex tail requires a bounded row count",
            "pass --vortex-source-order-limit with the requested tail row count",
        ));
    }
    if primitive == PublicVortexPrimitive::Sample
        && request.vortex_source_order_limit.is_none()
        && request.vortex_sample_fraction.is_none()
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_shape",
            "native Vortex sample requires a bounded row count or fraction",
            "pass --vortex-source-order-limit for sample(n=...) or --vortex-sample-fraction for sample(frac=...)",
        ));
    }
    if primitive == PublicVortexPrimitive::Sample
        && request.vortex_source_order_limit.is_some()
        && request.vortex_sample_fraction.is_some()
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_shape",
            "native Vortex sample accepts either row count or fraction, not both",
            "pass only one of --vortex-source-order-limit or --vortex-sample-fraction",
        ));
    }
    if request.vortex_sample_seed.is_some() && primitive != PublicVortexPrimitive::Sample {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_seed",
            "native Vortex sample seed is only valid for sample primitives",
            "use --vortex-sample-seed only with --vortex-primitive sample",
        ));
    }
    if let Some(seed) = request.vortex_sample_seed.as_ref()
        && non_negative_u64_arg("sample seed", seed).is_err()
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_seed",
            "native Vortex sample seed must be a non-negative integer",
            "pass --vortex-sample-seed with an unsigned integer seed",
        ));
    }
    if request.vortex_sample_fraction.is_some() && primitive != PublicVortexPrimitive::Sample {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_fraction",
            "native Vortex sample fraction is only valid for sample primitives",
            "use --vortex-sample-fraction only with --vortex-primitive sample",
        ));
    }
    if request.vortex_sample_replacement && primitive != PublicVortexPrimitive::Sample {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_replacement",
            "native Vortex sample replacement is only valid for sample primitives",
            "use --vortex-sample-replacement only with --vortex-primitive sample",
        ));
    }
    if request.vortex_sample_weight_column.is_some() && primitive != PublicVortexPrimitive::Sample {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_weight_column",
            "native Vortex sample weights are only valid for sample primitives",
            "use --vortex-sample-weight-column only with --vortex-primitive sample",
        ));
    }
    if let Some(column) = request.vortex_sample_weight_column.as_ref()
        && shardloom_core::ColumnRef::new(column).is_err()
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sample_weight_column",
            "native Vortex sample weight column must be a valid column name",
            "pass --vortex-sample-weight-column with one scoped numeric column name",
        ));
    }
    None
}

fn unexpected_primitive_payload(
    request: &PublicWorkflowRouteRequest,
    primitive: PublicVortexPrimitive,
) -> Option<PublicWorkflowRoutePlan> {
    if request.vortex_duplicate_keep.is_some()
        && !matches!(
            primitive,
            PublicVortexPrimitive::DuplicateMask | PublicVortexPrimitive::DropDuplicates
        )
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_duplicate_keep",
            "native Vortex duplicate keep policy is only valid for duplicate-mask or drop-duplicates primitives",
            "use --vortex-duplicate-keep only with --vortex-primitive duplicate_mask or drop_duplicates",
        ));
    }
    if request.vortex_deduplicate_key_columns.is_some()
        && primitive != PublicVortexPrimitive::DropDuplicates
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_deduplicate_key_columns",
            "native Vortex deduplicate key columns are only valid for drop-duplicates primitives",
            "use --vortex-deduplicate-key-columns only with --vortex-primitive drop_duplicates",
        ));
    }
    if let Some(columns) = request.vortex_deduplicate_key_columns.as_ref()
        && vortex_primitive_execution::parse_projection_columns(columns).is_err()
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_deduplicate_key_columns",
            "native Vortex drop_duplicates key columns must be a valid projection list",
            "pass --vortex-deduplicate-key-columns with comma-separated scoped column names",
        ));
    }
    if request.vortex_expression_projection.is_some()
        && primitive != PublicVortexPrimitive::ExpressionProject
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_expression_projection",
            "native Vortex expression projection is only valid for expression-project primitives",
            "use --vortex-expression-projection only with --vortex-primitive expression_project",
        ));
    }
    if request.vortex_melt_projection.is_some() && primitive != PublicVortexPrimitive::Melt {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_melt_projection",
            "native Vortex melt projection is only valid for melt primitives",
            "use --vortex-melt-projection only with --vortex-primitive melt",
        ));
    }
    if request.vortex_explode_projection.is_some() && primitive != PublicVortexPrimitive::Explode {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_explode_projection",
            "native Vortex explode projection is only valid for explode primitives",
            "use --vortex-explode-projection only with --vortex-primitive explode",
        ));
    }
    if request.vortex_pivot_projection.is_some() && primitive != PublicVortexPrimitive::Pivot {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_pivot_projection",
            "native Vortex pivot projection is only valid for pivot primitives",
            "use --vortex-pivot-projection only with --vortex-primitive pivot",
        ));
    }
    if request.vortex_rolling_window.is_some() && primitive != PublicVortexPrimitive::RollingWindow
    {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_rolling_window",
            "native Vortex rolling-window payload is only valid for rolling-window primitives",
            "use --vortex-rolling-window only with --vortex-primitive rolling_window",
        ));
    }
    if request.vortex_aggregate.is_some() && primitive != PublicVortexPrimitive::Aggregate {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_aggregate",
            "native Vortex aggregate payload is only valid for aggregate primitives",
            "use --vortex-aggregate only with --vortex-primitive aggregate",
        ));
    }
    if request.vortex_sort_rows.is_some() && primitive != PublicVortexPrimitive::SortRows {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_sort_rows",
            "native Vortex sort-row payload is only valid for sort-row primitives",
            "use --vortex-sort-rows only with --vortex-primitive sort_rows",
        ));
    }
    None
}

fn required_native_vortex_payload<'a>(
    value: Option<&'a str>,
    label: &str,
) -> Result<&'a str, ShardLoomError> {
    value
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            ShardLoomError::InvalidOperation(format!(
                "public native Vortex run requires {label}; fallback execution was not attempted"
            ))
        })
}

fn non_negative_u64_arg(label: &str, value: &str) -> Result<u64, ShardLoomError> {
    value.parse::<u64>().map_err(|_| {
        ShardLoomError::InvalidOperation(format!("{label} must be a non-negative integer"))
    })
}

pub(super) fn sample_fraction_arg(label: &str, value: &str) -> Result<f64, ShardLoomError> {
    let parsed = value.parse::<f64>().map_err(|_| {
        ShardLoomError::InvalidOperation(format!("{label} must be a finite decimal"))
    })?;
    if !parsed.is_finite() || parsed <= 0.0 || parsed > 1.0 {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{label} must be finite and in the range (0, 1]"
        )));
    }
    Ok(parsed)
}

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
fn duplicate_keep_policy_arg(
    value: Option<&str>,
) -> Result<shardloom_vortex::VortexDuplicateKeepPolicy, ShardLoomError> {
    match value {
        None | Some("first") => Ok(shardloom_vortex::VortexDuplicateKeepPolicy::First),
        Some("last") => Ok(shardloom_vortex::VortexDuplicateKeepPolicy::Last),
        Some("false") => Ok(shardloom_vortex::VortexDuplicateKeepPolicy::AllDuplicates),
        Some(other) => Err(ShardLoomError::InvalidOperation(format!(
            "duplicate keep must be first, last, or false: {other}"
        ))),
    }
}

pub(super) fn positive_usize_arg(label: &str, value: &str) -> Result<usize, ShardLoomError> {
    let parsed = value.parse::<usize>().map_err(|_| {
        ShardLoomError::InvalidOperation(format!("{label} must be an unsigned integer"))
    })?;
    if parsed == 0 {
        return Err(ShardLoomError::InvalidOperation(format!(
            "{label} must be >= 1"
        )));
    }
    Ok(parsed)
}
