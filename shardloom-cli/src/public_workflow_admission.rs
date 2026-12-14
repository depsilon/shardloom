//! Inert admission shared by the command, embedded session and batch transports.
//! Delivery can require a complete SQL statement. It cannot weaken a source,
//! output, spill or materialization restriction.

#[cfg(not(all(feature = "vortex-local-primitives", unix)))]
use super::native_vortex_materializing_primitive_feature_gated_route;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use super::resident_relational;
use super::{
    CommandStatus, Diagnostic, DiagnosticCategory, DiagnosticCode, DiagnosticSeverity,
    FallbackStatus, NativeOperatorOptions, PublicWorkflowRoutePlan, PublicWorkflowRouteRequest,
    ShardLoomError, blocked_route, input_format_not_admitted_route, input_not_declared_route,
    is_local_file_format, is_native_vortex_route, local_file_route,
    native_vortex_artifact_prepare_route, native_vortex_input_required_route, native_vortex_route,
    spill,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Delivery {
    Command,
    /// Keep source preparation inside the session that owns the transport and float policy.
    ResidentSql,
}

pub(super) fn plan_public_workflow_route(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    plan_for_delivery(request, Delivery::Command)
}

pub(super) fn plan_for_delivery(
    request: &PublicWorkflowRouteRequest,
    delivery: Delivery,
) -> PublicWorkflowRoutePlan {
    let plan = spill::validate_route(request, select_route(request, delivery));
    if plan.status == CommandStatus::Success
        && matches!(
            request.requested_output.as_str(),
            "route" | "explain" | "evidence"
        )
    {
        return blocked_route(
            "cg21.route.inspection_only",
            "an inspection request cannot run a native data operation",
            Diagnostic::unsupported(
                DiagnosticCode::NotImplemented,
                "public_workflow_route.request",
                "inspection requests cannot execute data operations",
                Some("use shardloom route with the intended collect or write request for side-effect-free inspection".to_string()),
            ),
        );
    }
    plan
}

pub(super) fn validate_source_materialization(
    request: &PublicWorkflowRouteRequest,
    format: &str,
) -> Result<(), ShardLoomError> {
    if request.materialization_policy == "zero_decode"
        && format != "vortex"
        && !(matches!(format, "parquet" | "orc" | "arrow-ipc")
            && request.execution_policy == "vortex_middle"
            && request.requested_output != "prepare")
    {
        return Err(ShardLoomError::InvalidOperation(
            "zero_decode requires a native Vortex input or an exact metadata count from Parquet, ORC or an Arrow IPC file; choose bounded materialization for conversion".into(),
        ));
    }
    Ok(())
}

pub(super) fn collection_blocker(
    request: &PublicWorkflowRouteRequest,
) -> Option<PublicWorkflowRoutePlan> {
    if request.requested_output == "collect" {
        if !request.fanout_outputs.is_empty() {
            return Some(collect_fanout_blocked_route());
        }
        if !request.bounded {
            return Some(unbounded_collect_blocked_route());
        }
    }
    None
}

fn select_route(
    request: &PublicWorkflowRouteRequest,
    delivery: Delivery,
) -> PublicWorkflowRoutePlan {
    if let Some(blocked) = collection_blocker(request) {
        return blocked;
    }
    if delivery == Delivery::ResidentSql
        && (request.native_operator_options == NativeOperatorOptions::Explicit
            || request.sql_statement.is_none()
            || request.requested_output == "prepare")
    {
        return blocked_route(
            "cg21.route.native_relational_not_admitted",
            "session delivery requires a complete SQL declaration",
            Diagnostic::unsupported(
                DiagnosticCode::UnsupportedSql,
                "public_workflow_route.sql_statement",
                "batch delivery or extended float_policy requires a complete shared SQL declaration without explicit primitive options",
                Some("express the operation in SQL alone".into()),
            ),
        );
    }

    if let Some(format) = request.input_format.as_deref()
        && let Err(error) = validate_source_materialization(request, format)
    {
        return blocked_route(
            "cg21.route.source_materialization_required",
            "source needs materialization",
            Diagnostic::materialization_required(
                "public_workflow_route.materialization_policy",
                error.to_string(),
                "use bounded materialization or a metadata-capable source",
            ),
        );
    }
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    if let Some(plan) = resident_relational::route(request, delivery) {
        return plan;
    }

    if request.execution_policy == "native_vortex"
        && request.input_format.as_deref() != Some("vortex")
    {
        return native_vortex_input_required_route();
    }

    #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
    if request
        .source_bindings
        .values()
        .any(|binding| binding.input_format == "memory")
        || request.requested_output != "prepare"
            && (request.input_uri.is_none()
                || request
                    .sql_statement
                    .as_ref()
                    .is_some_and(|sql| sql.syntax().relational))
    {
        return native_vortex_materializing_primitive_feature_gated_route();
    }

    if request.input_format.as_deref() == Some("vortex") && request.requested_output == "prepare" {
        return native_vortex_artifact_prepare_route(request);
    }

    if is_native_vortex_route(request) {
        return native_vortex_route(request);
    }

    match request.input_format.as_deref() {
        Some(format) if is_local_file_format(format) => local_file_route(request),
        Some(other) => input_format_not_admitted_route(other),
        None => input_not_declared_route(),
    }
}

fn unbounded_collect_blocked_route() -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.unbounded_collect_blocked",
        "bounded collect requires an explicit LIMIT, bounded=true, or a write/materialized output request",
        Diagnostic::materialization_required(
            "public_workflow_route.collect",
            "unbounded public collect is not admitted through the facade",
            "add LIMIT, pass bounded=true for a proven bounded request, or use an explicit write route",
        ),
    )
}

fn collect_fanout_blocked_route() -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.collect_fanout_blocked",
        "collect routes cannot carry fanout output payloads",
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            "public collect routes do not admit fanout outputs".to_string(),
            Some("public_workflow_route.fanout_outputs".to_string()),
            Some("fanout outputs require an explicit write request".to_string()),
            Some(
                "use --request write_jsonl/write_csv/etc. with --output and --fanout-output"
                    .to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}
