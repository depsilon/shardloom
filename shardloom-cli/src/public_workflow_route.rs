//! Public workflow route facade.
//!
//! This module is the side-effect-free narrow waist for user-facing route
//! inspection. It resolves a declared SQL/Python/DataFrame/CLI workflow into a
//! ShardLoom-internal command route or a deterministic blocker before any
//! runtime command is allowed to execute.

use std::{
    path::{Path, PathBuf},
    process::ExitCode,
};

use shardloom_core::{
    CommandStatus, DatasetUri, Diagnostic, DiagnosticCategory, DiagnosticCode, DiagnosticSeverity,
    ExecutionResources, FallbackStatus, OutputFormat, ShardLoomError,
};

use crate::{
    cli_output::{emit, emit_error},
    cli_unknown_arg_error,
    command_context::CommandAdmission,
    execution_resources::ResourceArguments,
    sql_local_source_runtime, vortex_planning, vortex_primitive_execution,
};

const ROUTE_SCHEMA_VERSION: &str = "shardloom.public_workflow_route.v1";
const FACADE_SCHEMA_VERSION: &str = "shardloom.public_workflow_execution_facade.v1";
const NATIVE_VORTEX_USER_ROUTE_CONTRACT_SCHEMA_VERSION: &str =
    "shardloom.native_vortex_user_route_contract.v1";
const NATIVE_VORTEX_PLAN_CONTRACT_SCHEMA_VERSION: &str =
    "shardloom.native_vortex_unified_plan_contract.v1";
const TYPED_RESULT_SINK_CONTRACT_SCHEMA_VERSION: &str = "shardloom.typed_result_sink_contract.v1";
const ROUTE_REPORT_ID: &str = "gar-runtime-impl-6d.public_workflow_route_facade";
const ROUTE_DOCS_REF: &str = "docs/status/cli-command-registry.md#public-route-facade-command";
const FALLBACK_BOUNDARY: &str =
    "route inspection is side-effect-free and never invokes fallback or external engines";
const CLAIM_BOUNDARY: &str = "simplified public facade over admitted ShardLoom routes only; not broad SQL/DataFrame support, production readiness, or performance superiority";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NativeOperatorOptions {
    Automatic,
    Explicit,
}

#[path = "public_workflow_sql.rs"]
mod workflow_sql;
use workflow_sql::WorkflowSql;

#[path = "public_workflow_admission.rs"]
mod admission;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use admission::validate_source_materialization;
use admission::{Delivery, plan_for_delivery, plan_public_workflow_route};

#[derive(Debug, Clone, PartialEq, Eq)]
struct PublicWorkflowRouteRequest {
    surface: String,
    input_uri: Option<String>,
    input_format: Option<String>,
    source_schema: Option<String>,
    source_bindings: SourceBindings,
    raw_source_bindings: Option<String>,
    sql_statement: Option<WorkflowSql>,
    // Kept for the request report only. No planner or sink reads this field.
    advisory_sql: Option<WorkflowSql>,
    plan_summary: Option<String>,
    requested_output: String,
    output_ref: Option<String>,
    execution_policy: String,
    materialization_policy: String,
    evidence_level: String,
    bounded: bool,
    allow_overwrite: bool,
    fanout_outputs: Vec<String>,
    source_fingerprint_policy: Option<String>,
    // Explicit operation payloads must never be discarded in favor of SQL.
    native_operator_options: NativeOperatorOptions,
    // Omission permits inference. An unsupported explicit name must survive
    // until admission can return its normal structured refusal.
    native_vortex_operation_family: Option<Result<NativeVortexOperationFamily, ()>>,
    native_vortex_right_input: Option<String>,
    vortex_primitive: Option<Result<PublicVortexPrimitive, ()>>,
    vortex_predicate: Option<String>,
    vortex_columns: Option<String>,
    vortex_source_order_limit: Option<String>,
    vortex_sample_seed: Option<String>,
    vortex_sample_fraction: Option<String>,
    vortex_sample_replacement: bool,
    vortex_sample_weight_column: Option<String>,
    vortex_duplicate_keep: Option<String>,
    vortex_deduplicate_key_columns: Option<String>,
    vortex_expression_projection: Option<String>,
    vortex_melt_projection: Option<String>,
    vortex_explode_projection: Option<String>,
    vortex_pivot_projection: Option<String>,
    vortex_rolling_window: Option<String>,
    vortex_aggregate: Option<String>,
    vortex_sort_rows: Option<String>,
    resources: ResourceArguments,
    spill: Option<spill::Options>,
}

#[path = "public_source_bindings.rs"]
mod source_bindings;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use source_bindings::PublicTableSnapshot;
use source_bindings::{PublicSourceBinding, SourceBindings, parse_public_source_bindings};

#[path = "public_workflow_outputs.rs"]
mod workflow_outputs;
use workflow_outputs::{NativeVortexPrimitiveRowExportTarget, requested_writer};

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_operator_resources.rs"]
mod operator_resources;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use operator_resources::{
    append_local_primitive_memory_admission_fields, append_local_primitive_physical_policy_fields,
    append_local_primitive_resource_envelope_fields, append_local_primitive_state_budget_fields,
};

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
#[path = "public_embedded_layout.rs"]
mod embedded_layout;
#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
use embedded_layout::append_local_primitive_embedded_layout_fields;

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
#[path = "public_writer_evidence.rs"]
mod writer_evidence;
#[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
use writer_evidence::append_native_vortex_primitive_row_export_target_fields_with_execution;
#[cfg(test)]
use writer_evidence::native_vortex_row_export_fidelity_status;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use writer_evidence::{
    append_native_vortex_primitive_row_export_fields,
    append_native_vortex_primitive_row_export_target_fields,
};

#[path = "public_primitive_summary.rs"]
mod primitive_summary;
#[cfg(test)]
use primitive_summary::local_primitive_result_summary_payload;
pub(crate) use primitive_summary::{
    append_local_primitive_result_summary_evidence_fields, append_native_scan_column_fields,
};

#[path = "public_workflow_contract.rs"]
mod workflow_contract;
#[path = "public_workflow_fields.rs"]
mod workflow_fields;
#[cfg(all(test, feature = "vortex-local-primitives", unix))]
use workflow_contract::native_vortex_plan_source_count;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use workflow_fields::append_hot_runtime_timing_surface_fields;
use workflow_fields::{execution_attachment_fields, route_fields};

#[path = "public_workflow_plan.rs"]
mod workflow_plan;
use workflow_plan::{
    PublicWorkflowRoutePlan, RequiredFeatures, WorkflowAction, admitted_route, blocked_route,
};

type PublicWorkflowRoutePlanResult<T> = Result<T, Box<PublicWorkflowRoutePlan>>;

#[path = "public_workflow_spill.rs"]
mod spill;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_resident_count.rs"]
mod resident_count;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_resident_sql.rs"]
mod resident_sql;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_resident_count_where.rs"]
mod resident_count_where;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_prepared_command.rs"]
mod prepared_command;
#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_resident_primitive.rs"]
mod resident_primitive;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "public_resident_relational.rs"]
mod resident_relational;
#[cfg(all(test, feature = "vortex-local-primitives", unix))]
pub(crate) use resident_relational::prepare_sql_fixture;

#[cfg(all(feature = "vortex-local-primitives", unix))]
#[path = "native_runtime.rs"]
pub mod native;

#[path = "public_execution_session.rs"]
mod execution_session;
pub(crate) use execution_session::PublicExecutionSession;

pub(crate) fn handle_public_workflow_route(
    args: impl Iterator<Item = String>,
    format: OutputFormat,
) -> ExitCode {
    let request = match PublicWorkflowRouteRequest::parse(args) {
        Ok(request) => request,
        Err(error) => {
            return emit_error("route", format, "public workflow route failed", &error);
        }
    };
    let plan = plan_public_workflow_route(&request);
    emit(
        "route",
        format,
        plan.status,
        "public workflow route".to_string(),
        String::new(),
        plan.diagnostics.clone(),
        route_fields(&request, &plan),
    );
    ExitCode::SUCCESS
}

pub(crate) fn handle_public_workflow_run(
    args: impl Iterator<Item = String>,
    format: OutputFormat,
    execution_session: &mut PublicExecutionSession,
    context: &crate::command_context::CommandContext<'_>,
) -> ExitCode {
    let request = match PublicWorkflowRouteRequest::parse_execution_in_context(args, context) {
        Ok(request) => request,
        Err(error) => {
            execution_session.clear_operation_slots();
            return emit_error("run", format, "public workflow run failed", &error);
        }
    };
    let delivery = match context.requested_float_policy(None) {
        Ok(Some(shardloom_core::FloatPolicy::Extended)) => Delivery::ResidentSql,
        Ok(_) => Delivery::Command,
        Err(error) => {
            execution_session.clear_operation_slots();
            return emit_error("run", format, "invalid floating policy", &error);
        }
    };
    let plan = plan_for_delivery(&request, delivery);
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    execution_session.invalidate_changed_request(&request, &plan);
    if plan.status != CommandStatus::Success {
        execution_session.clear_operation_slots();
        return emit_blocked_facade("run", format, &request, &plan);
    }
    let resources = match request.resources.resolve() {
        Ok(resources) => resources,
        Err(error) => return emit_error("run", format, "resource declaration failed", &error),
    };
    let admission = match context.admit_for_command(resources, "run", format) {
        Ok(admission) => admission,
        Err(exit) => return exit,
    };
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    if let Err(error) = execution_session.bind_native_owner(&admission) {
        return emit_error("run", format, "native command ownership failed", &error);
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    if let Err(error) = workflow_outputs::preflight(&plan, &request) {
        execution_session.clear_operation_slots();
        return emit_error("run", format, "output preflight failed", &error);
    }

    if let WorkflowAction::PrepareAndRun(prepared) = &plan.action {
        let result = execute_local_file_prepare_once_first_query_run(
            &request,
            &plan,
            prepared,
            format,
            execution_session,
            &admission,
        );
        if result != ExitCode::SUCCESS {
            execution_session.clear_operation_slots();
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            execution_session.evict_prepared_request_inputs(&request);
        }
        return result;
    }
    execute_native_route(
        &request,
        &plan,
        format,
        PreparedDelivery::default(),
        execution_session,
        &admission,
    )
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(crate) fn handle_batch_workflow(
    args: impl Iterator<Item = String>,
    transport: &mut crate::python_batch_protocol::Transport,
) -> ExitCode {
    let (args, recursion_limit) = match crate::parse_recursion_limit(args.collect()) {
        Ok((args, limit)) => (args, limit.unwrap_or_default()),
        Err(error) => {
            return emit_error("run", OutputFormat::Json, "invalid recursion limit", &error);
        }
    };
    let (args, float_policy) = match crate::parse_float_policy(args) {
        Ok((args, policy)) => (args, policy.unwrap_or_default()),
        Err(error) => {
            return emit_error("run", OutputFormat::Json, "invalid floating policy", &error);
        }
    };
    let args = args.into_iter();
    let request = match PublicWorkflowRouteRequest::parse_execution(args) {
        Ok(request) => request,
        Err(error) => {
            return emit_error(
                "run",
                OutputFormat::Json,
                "batch declaration rejected",
                &error,
            );
        }
    };
    let plan = plan_for_delivery(&request, Delivery::ResidentSql);
    if plan.status != CommandStatus::Success {
        return emit_blocked_facade("run", OutputFormat::Json, &request, &plan);
    }
    resident_relational::run_batches(&request, &plan, transport, float_policy, recursion_limit)
}

fn execute_native_vortex_profile_run(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    mut extra_fields: Vec<(String, String)>,
    admission: &CommandAdmission<'_>,
) -> ExitCode {
    if let Err(error) = admission.check() {
        return emit_error("run", format, "native profile cancelled", &error);
    }
    let Some(input_uri) = request.input_uri.clone() else {
        let blocked = input_not_declared_route();
        return emit_blocked_facade("run", format, request, &blocked);
    };
    let mut attachment_fields = execution_attachment_fields("run", request, plan);
    attachment_fields.extend(native_vortex_profile_projection_attachment_fields(request));
    attachment_fields.append(&mut extra_fields);
    vortex_planning::handle_vortex_metadata_summary_with_facade(
        vec![input_uri].into_iter(),
        format,
        "run",
        attachment_fields,
    )
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn emit_native_vortex_primitive_row_export(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    extra_fields: DeliveryFields,
    targets: &[NativeVortexPrimitiveRowExportTarget],
    written: &NativeVortexPrimitiveRowExports,
    opened: bool,
) -> ExitCode {
    let reports = &written.outputs;
    let mut fields = extra_fields
        .with_prefix(execution_attachment_fields("run", request, plan))
        .completed(&written.execution);
    let primary_report = reports
        .first()
        .expect("native Vortex primitive row export has a primary target");
    append_native_vortex_primitive_row_export_fields(&mut fields, primary_report);
    append_native_vortex_primitive_row_export_target_fields(&mut fields, targets, reports);
    resident_relational::append_execution(
        &mut fields,
        &written.execution,
        resident_relational::HandleUse {
            footer_opened_this_call: Some(opened),
            ..resident_relational::HandleUse::ONCE
        },
    );
    #[cfg(all(feature = "vortex-local-primitives", feature = "vortex-write", unix))]
    resident_relational::append_output_replay_fields(&mut fields, written.replay.as_ref());
    let has_errors = reports
        .iter()
        .any(shardloom_vortex::VortexLocalPrimitiveRowExportReport::has_errors);
    let diagnostics = reports
        .iter()
        .flat_map(|report| report.diagnostics.clone())
        .collect::<Vec<_>>();
    emit(
        "run",
        format,
        if has_errors {
            CommandStatus::Unsupported
        } else {
            CommandStatus::Success
        },
        "native Vortex primitive row export".to_string(),
        format!(
            "native Vortex primitive row export wrote {} {} rows to {} across {} target(s)",
            primary_report.rows_written,
            primary_report.output_format,
            primary_report.output_path,
            reports.len()
        ),
        diagnostics,
        fields,
    );
    if has_errors {
        ExitCode::from(1)
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
type NativeVortexPrimitiveRowExports =
    shardloom_vortex::local_primitives::output_fanout::WrittenVortexRelationalFanout;

#[path = "public_primitive_binding.rs"]
mod primitive_binding;
#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
use primitive_binding::bind_native_vortex_request;
use primitive_binding::{
    native_vortex_primitive_input, native_vortex_primitive_payload_blocker, positive_usize_arg,
    sample_fraction_arg,
};

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
#[path = "native_vortex_input_binding.rs"]
mod input_binding;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use input_binding::NativeVortexInputBinding;

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn native_vortex_input_binding_for_request(
    request: &PublicWorkflowRouteRequest,
    admission: &CommandAdmission<'_>,
) -> Result<NativeVortexInputBinding, ShardLoomError> {
    let input_uri = request.input_uri.as_ref().ok_or_else(|| {
        ShardLoomError::InvalidOperation("public native Vortex run requires --input".to_string())
    })?;
    native_vortex_input_binding_for_uri(input_uri, admission, &admission.cancellation())
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn native_vortex_input_binding_for_uri(
    input_uri: &str,
    memory: &shardloom_exec::live_memory::LiveMemoryPool,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
) -> Result<NativeVortexInputBinding, ShardLoomError> {
    input_binding::bind(input_uri, memory, cancellation)
}

#[cfg(not(all(feature = "vortex-local-primitives", unix)))]
fn shared_native_owner_required() -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.native_execution_unavailable",
        "the shared native execution owner is unavailable in this build",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "native collection and export require the shared Vortex execution owner",
            Some("native_vortex_resource_admission".into()),
            Some("the native execution owner requires Unix and vortex-local-primitives".into()),
            Some("use a Unix release-user-surfaces build for native Vortex execution".into()),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn emit_owned_collect(
    format: OutputFormat,
    mut fields: Vec<(String, String)>,
    primitive: PublicVortexPrimitive,
    result: shardloom_vortex::local_primitives::collect::CollectedVortexRows,
) -> ExitCode {
    let effects = &result.native_io_certificate.side_effects;
    append_owned_collect_fields(&mut fields, primitive, &result);
    crate::execution_resources::append_query_timing_fields(&mut fields, result.timing);
    let (schema, _schema_ownership) = result.result_schema_json.into_parts();
    let (values_json, _json_ownership) = result.values_json.into_parts();
    append_native_result_schema_fields(&mut fields, schema);
    fields.extend([
        ("result_values_json".into(), values_json),
        ("result_payload_complete".into(), "true".into()),
        ("result_known".to_string(), "true".to_string()),
        ("output_row_count".to_string(), result.rows.to_string()),
        ("fallback_attempted".to_string(), "false".to_string()),
        ("external_engine_invoked".to_string(), "false".to_string()),
        ("data_read".to_string(), effects.data_read.to_string()),
        ("data_decoded".to_string(), effects.data_decoded.to_string()),
        (
            "data_materialized".to_string(),
            effects.data_materialized.to_string(),
        ),
        ("row_read".to_string(), effects.row_read.to_string()),
        (
            "local_primitive_no_query_answer_cache".to_string(),
            "true".to_string(),
        ),
        (
            "native_result_payload".to_string(),
            "owned_vortex_arrays_to_bounded_json_sink".to_string(),
        ),
        (
            "resident_source_opens".to_string(),
            result.runtime.prepared_source_opens.to_string(),
        ),
        (
            "resident_completed_executions".to_string(),
            result.runtime.completed_executions.to_string(),
        ),
        (
            "resident_peak_reserved_buffer_bytes".to_string(),
            result.runtime.memory.peak_reserved_bytes.to_string(),
        ),
    ]);
    emit(
        "run",
        format,
        CommandStatus::Success,
        "native Vortex bounded row collect".to_string(),
        format!("collected {} native rows", result.rows),
        Vec::new(),
        fields,
    );
    ExitCode::SUCCESS
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_result_schema_fields(fields: &mut Vec<(String, String)>, schema: String) {
    fields.extend([
        ("result_schema_json".into(), schema),
        (
            "result_schema_format".into(),
            "vortex.dtype.serde.v1".into(),
        ),
    ]);
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_owned_collect_fields(
    fields: &mut Vec<(String, String)>,
    primitive: PublicVortexPrimitive,
    result: &shardloom_vortex::local_primitives::collect::CollectedVortexRows,
) {
    let (prefix, kind) = match primitive {
        PublicVortexPrimitive::Project => ("project", "project_columns"),
        PublicVortexPrimitive::FilterProject => ("filter_project", "filter_and_project"),
        _ => ("filter", "filter_predicate"),
    };
    fields.extend([
        ("mode".into(), format!("vortex_{prefix}")),
        ("primitive".into(), kind.into()),
        (
            "execution".into(),
            "resident_vortex_scan_to_json_sink".into(),
        ),
        ("rows_projected".into(), result.rows.to_string()),
        ("columns".into(), result.projected_columns.join(",")),
        ("resident_provider_crate".into(), "vortex".into()),
        (
            "resident_provider_version".into(),
            shardloom_vortex::UPSTREAM_VORTEX_PROVIDER_VERSION.into(),
        ),
        (
            "resident_decoded_byte_accounting".into(),
            "not_instrumented".into(),
        ),
    ]);
    for (key, value) in [
        ("status", "executed".into()),
        ("result_known", "true".into()),
        ("rows_projected", result.rows.to_string()),
        ("projected_columns", result.projected_columns.join(",")),
        (
            "source_order_limit_requested",
            result
                .source_order_limit
                .map_or_else(|| "none".into(), |limit| limit.to_string()),
        ),
        (
            "source_order_limit_applied",
            result.source_order_limit.is_some().to_string(),
        ),
        (
            "data_read",
            result
                .native_io_certificate
                .side_effects
                .data_read
                .to_string(),
        ),
        (
            "data_decoded",
            result
                .native_io_certificate
                .side_effects
                .data_decoded
                .to_string(),
        ),
        (
            "data_materialized",
            result
                .native_io_certificate
                .side_effects
                .data_materialized
                .to_string(),
        ),
        ("fallback_attempted", "false".into()),
        ("external_engine_invoked", "false".into()),
    ] {
        fields.push((format!("{prefix}_local_execution_{key}"), value));
    }
    vortex_primitive_execution::append_vortex_local_primitive_native_io_certificate_fields(
        fields,
        Some(&result.native_io_certificate),
    );
    // No independent correctness oracle is run as part of ordinary execution.
    vortex_primitive_execution::append_vortex_local_primitive_execution_certificate_fields(
        fields, None,
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn native_vortex_materializing_error(
    format: OutputFormat,
    primitive: PublicVortexPrimitive,
    error: &ShardLoomError,
) -> ExitCode {
    let summary = format!("public native Vortex {} failed", primitive.as_str());
    emit_error("run", format, &summary, error)
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn native_vortex_materializing_policy(
    request: &PublicWorkflowRouteRequest,
) -> Result<shardloom_vortex::VortexLocalPrimitiveExecutionPolicy, ShardLoomError> {
    shardloom_vortex::VortexLocalPrimitiveExecutionPolicy::from_resources(
        request.resources.resolve()?,
    )
}

fn public_workflow_effective_resource_envelope(
    request: &PublicWorkflowRouteRequest,
) -> Result<ExecutionResources, ShardLoomError> {
    request.resources.resolve()
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_materializing_primitive_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveExecutionReport,
    primitive_arg: &str,
    native_io_certificate: Option<&shardloom_core::NativeIoCertificate>,
    execution_certificate: Option<&shardloom_core::ExecutionCertificate>,
) {
    append_hot_runtime_timing_surface_fields(fields);
    if report.status == shardloom_vortex::VortexLocalPrimitiveExecutionStatus::Executed {
        crate::execution_resources::append_admission_fields(
            fields,
            report.resource_envelope.memory_budget_bytes,
            report.resource_envelope.max_parallelism,
            "native_operator_policy_ceiling;runtime_may_use_fewer_lanes",
        );
        crate::execution_resources::append_spill_observation_fields(
            fields,
            report.spill_io_performed,
            report
                .state_budget
                .native_weighted_count_spill
                .as_ref()
                .map(|spill| spill.native_bytes_written),
        );
    }
    append_native_vortex_materializing_identity_fields(fields, report, primitive_arg);
    append_native_vortex_materializing_row_fields(fields, report);
    append_native_vortex_materializing_side_effect_fields(fields, report);
    append_native_vortex_materializing_limit_fields(fields, report);
    append_native_scan_column_fields(fields, report);
    append_local_primitive_result_summary_evidence_fields(fields, report.result_summary.as_deref());
    append_local_primitive_resource_envelope_fields(fields, &report.resource_envelope);
    append_local_primitive_physical_policy_fields(fields, &report.physical_policy);
    append_local_primitive_state_budget_fields(fields, &report.state_budget);
    append_local_primitive_memory_admission_fields(
        fields,
        &report.resource_envelope,
        &report.state_budget,
    );
    append_local_primitive_embedded_layout_fields(fields, &report.embedded_layout);
    vortex_primitive_execution::append_vortex_local_primitive_native_io_certificate_fields(
        fields,
        native_io_certificate,
    );
    vortex_primitive_execution::append_vortex_local_primitive_execution_certificate_fields(
        fields,
        execution_certificate,
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_materializing_identity_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveExecutionReport,
    primitive_arg: &str,
) {
    let primitive = native_vortex_materializing_public_primitive_name(report.primitive_kind);
    push_field(fields, "fallback_execution_allowed", "false");
    push_field(fields, "fallback_attempted", "false");
    push_field(fields, "external_engine_invoked", "false");
    push_field(fields, "mode", "native_vortex_primitive");
    push_field(fields, "primitive", primitive);
    push_field(fields, "vortex_primitive_arg", primitive_arg);
    push_field(
        fields,
        "execution",
        if report.has_errors() {
            format!("local_vortex_{primitive}_primitive_not_performed")
        } else {
            format!("local_vortex_{primitive}_primitive_performed")
        },
    );
    push_field(fields, "local_primitive_report_present", "true");
    push_field(
        fields,
        "local_primitive_status",
        report.status.as_str().to_string(),
    );
    push_field(
        fields,
        "local_primitive_mode",
        report.mode.as_str().to_string(),
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn native_vortex_materializing_public_primitive_name(
    kind: shardloom_vortex::VortexQueryPrimitiveKind,
) -> &'static str {
    match kind {
        shardloom_vortex::VortexQueryPrimitiveKind::DistinctRows => "distinct",
        shardloom_vortex::VortexQueryPrimitiveKind::DropDuplicateRows => "drop_duplicates",
        shardloom_vortex::VortexQueryPrimitiveKind::DuplicateMaskRows => "duplicate_mask",
        shardloom_vortex::VortexQueryPrimitiveKind::TailRows => "tail",
        shardloom_vortex::VortexQueryPrimitiveKind::SampleRows => "sample",
        shardloom_vortex::VortexQueryPrimitiveKind::ExpressionProjectRows => "expression_project",
        shardloom_vortex::VortexQueryPrimitiveKind::MeltRows => "melt",
        shardloom_vortex::VortexQueryPrimitiveKind::ExplodeRows => "explode",
        shardloom_vortex::VortexQueryPrimitiveKind::PivotRows => "pivot",
        shardloom_vortex::VortexQueryPrimitiveKind::RollingWindowRows => "rolling_window",
        shardloom_vortex::VortexQueryPrimitiveKind::SimpleAggregate => "aggregate",
        shardloom_vortex::VortexQueryPrimitiveKind::SortRows => "sort_rows",
        _ => kind.as_str(),
    }
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_materializing_row_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveExecutionReport,
) {
    push_field(
        fields,
        "local_primitive_rows_scanned",
        report.rows_scanned.to_string(),
    );
    push_field(
        fields,
        "local_primitive_rows_selected",
        report
            .rows_selected
            .map_or_else(|| "unknown".to_string(), |rows| rows.to_string()),
    );
    push_field(
        fields,
        "local_primitive_rows_projected",
        report
            .rows_projected
            .map_or_else(|| "unknown".to_string(), |rows| rows.to_string()),
    );
    push_field(
        fields,
        "rows_selected",
        report
            .rows_selected
            .map_or_else(|| "unknown".to_string(), |rows| rows.to_string()),
    );
    push_field(
        fields,
        "rows_projected",
        report
            .rows_projected
            .map_or_else(|| "unknown".to_string(), |rows| rows.to_string()),
    );
    push_field(
        fields,
        "output_row_count",
        report
            .rows_projected
            .or(report.rows_selected)
            .map_or_else(|| "0".to_string(), |rows| rows.to_string()),
    );
    push_bool_field(
        fields,
        "result_known",
        report.rows_projected.or(report.rows_selected).is_some(),
    );
    push_field(
        fields,
        "selected_input_row_count",
        report
            .rows_selected
            .map_or_else(|| "unknown".to_string(), |rows| rows.to_string()),
    );
    push_field(
        fields,
        "local_primitive_projected_columns",
        report.projected_columns.join(","),
    );
    push_field(
        fields,
        "local_primitive_arrays_read_count",
        report.arrays_read_count.to_string(),
    );
    push_field(
        fields,
        "local_primitive_max_chunk_rows",
        report.max_chunk_rows.to_string(),
    );
    push_field(
        fields,
        "local_primitive_max_parallelism_requested",
        report.max_parallelism_requested.to_string(),
    );
    push_field(
        fields,
        "local_primitive_scan_concurrency_per_worker",
        report.scan_concurrency_per_worker.to_string(),
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_materializing_side_effect_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveExecutionReport,
) {
    push_bool_field(fields, "data_read", report.data_read);
    push_bool_field(fields, "data_decoded", report.data_decoded);
    push_bool_field(fields, "data_materialized", report.data_materialized);
    push_bool_field(fields, "row_read", report.row_read);
    push_bool_field(fields, "arrow_converted", report.arrow_converted);
    push_bool_field(fields, "object_store_io", report.object_store_io);
    push_bool_field(fields, "write_io", report.write_io);
    push_bool_field(fields, "spill_io_performed", report.spill_io_performed);
    push_bool_field(
        fields,
        "upstream_vortex_scan_called",
        report.upstream_scan_called,
    );
    push_bool_field(
        fields,
        "local_primitive_filter_pushdown_applied",
        report.filter_pushdown_applied,
    );
    push_bool_field(
        fields,
        "local_primitive_projection_pushdown_applied",
        report.projection_pushdown_applied,
    );
    push_bool_field(
        fields,
        "local_primitive_materialization_boundary_reported",
        report.materialization_boundary_reported,
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_native_vortex_materializing_limit_fields(
    fields: &mut Vec<(String, String)>,
    report: &shardloom_vortex::VortexLocalPrimitiveExecutionReport,
) {
    append_primitive_limit_fields(
        fields,
        report.source_order_limit_requested,
        report.source_order_limit_applied,
        report.source_order_limit_rows_output,
    );
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
fn append_primitive_limit_fields(
    fields: &mut Vec<(String, String)>,
    requested: Option<u64>,
    applied: bool,
    output: Option<u64>,
) {
    push_field(
        fields,
        "local_primitive_source_order_limit_requested",
        requested.map_or_else(|| "none".to_string(), |limit| limit.to_string()),
    );
    push_bool_field(
        fields,
        "local_primitive_source_order_limit_applied",
        applied,
    );
    push_field(
        fields,
        "local_primitive_source_order_limit_rows_output",
        output.map_or_else(|| "none".to_string(), |rows| rows.to_string()),
    );
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PreparedLocalWorkflowRun {
    plan: PublicWorkflowRoutePlan,
    request: PublicWorkflowRouteRequest,
    left_source_uri: String,
    left_source_format: String,
    left_target: PathBuf,
    right_source: Option<PreparedLocalWorkflowRightSource>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct PreparedLocalWorkflowRightSource {
    source_uri: String,
    source_format: String,
    target: PathBuf,
}

#[derive(Clone, Default)]
struct PublicSourcePreparations {
    #[cfg(all(
        feature = "vortex-local-primitives",
        feature = "vortex-write",
        feature = "universal-format-io",
        unix
    ))]
    sources:
        Vec<std::sync::Arc<shardloom_vortex::prepared_source_binding::LocalPreparationIdentity>>,
}

impl PublicSourcePreparations {
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    fn is_empty(&self) -> bool {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        return self.sources.is_empty();
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        {
            let _ = self;
            true
        }
    }

    #[cfg(all(feature = "vortex-local-primitives", unix))]
    #[cfg_attr(
        not(all(feature = "vortex-write", feature = "universal-format-io")),
        allow(clippy::unused_self, unused_variables)
    )]
    fn same_generations(&self, other: &Self) -> bool {
        #[cfg(all(feature = "vortex-write", feature = "universal-format-io"))]
        return self.sources.len() == other.sources.len()
            && self
                .sources
                .iter()
                .zip(&other.sources)
                .all(|(left, right)| {
                    left.source_digest == right.source_digest
                        && left.prepared_digest == right.prepared_digest
                });
        #[cfg(not(all(feature = "vortex-write", feature = "universal-format-io")))]
        true
    }
}

#[derive(Clone, Copy)]
struct PublicWorkflowPreparationInput<'a> {
    source_uri: &'a str,
    source_format: &'a str,
    target: &'a Path,
    source_schema: Option<&'a str>,
    error_title: &'static str,
}

fn execute_local_file_prepare_once_first_query_run(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    prepared_run: &PreparedLocalWorkflowRun,
    format: OutputFormat,
    execution_session: &mut PublicExecutionSession,
    admission: &CommandAdmission<'_>,
) -> ExitCode {
    let resources = match public_workflow_effective_resource_envelope(request) {
        Ok(values) => values,
        Err(error) => {
            return emit_error(
                "run",
                format,
                "public workflow resource validation failed",
                &error,
            );
        }
    };

    let left_input = PublicWorkflowPreparationInput {
        source_uri: &prepared_run.left_source_uri,
        source_format: &prepared_run.left_source_format,
        target: &prepared_run.left_target,
        source_schema: request.source_schema.as_deref(),
        error_title: "public local Vortex preparation failed",
    };
    let mut left_preparation = match prepare_local_source_for_public_workflow_or_emit(
        left_input, request, format, resources, admission,
    ) {
        Ok(preparation) => preparation,
        Err(exit) => return exit,
    };

    let mut extra_fields = local_prepared_vortex_execution_attachment_fields(
        request,
        plan,
        &mut left_preparation,
        prepared_run.right_source.is_some(),
    );
    let right_preparation = if let Some(right) = &prepared_run.right_source {
        let right_input = PublicWorkflowPreparationInput {
            source_uri: &right.source_uri,
            source_format: &right.source_format,
            target: &right.target,
            source_schema: None,
            error_title: "public local Vortex right-input preparation failed",
        };
        let mut right_preparation = match prepare_local_source_for_public_workflow_or_emit(
            right_input,
            request,
            format,
            resources,
            admission,
        ) {
            Ok(preparation) => preparation,
            Err(exit) => return exit,
        };
        extra_fields.extend(local_prepared_vortex_right_execution_attachment_fields(
            &mut right_preparation,
        ));
        Some(right_preparation)
    } else {
        None
    };

    with_prepared_source_generations(&left_preparation, right_preparation.as_ref(), || {
        let preparations = PublicSourcePreparations {
            #[cfg(all(
                feature = "vortex-local-primitives",
                feature = "vortex-write",
                feature = "universal-format-io",
                unix
            ))]
            sources: std::iter::once(&left_preparation)
                .chain(right_preparation.as_ref())
                .filter_map(|preparation| preparation.identity.clone())
                .collect(),
        };
        execute_native_route(
            &prepared_run.request,
            &prepared_run.plan,
            format,
            PreparedDelivery {
                extra_fields: DeliveryFields::prepared(extra_fields, &left_preparation),
                preparations,
            },
            execution_session,
            admission,
        )
    })
    .unwrap_or_else(|error| {
        emit_error(
            "run",
            format,
            "prepared source generation changed during execution",
            &error,
        )
    })
}

pub(crate) fn with_prepared_source_generations<T>(
    left: &sql_local_source_runtime::PublicWorkflowVortexPreparation,
    right: Option<&sql_local_source_runtime::PublicWorkflowVortexPreparation>,
    execute: impl FnOnce() -> T,
) -> Result<T, ShardLoomError> {
    crate::cli_output::with_validated_output(
        || {
            left.validate_generation()?;
            if let Some(right) = right {
                right.validate_generation()?;
            }
            Ok(())
        },
        execute,
    )
}

#[derive(Default)]
struct PreparedDelivery {
    extra_fields: DeliveryFields,
    preparations: PublicSourcePreparations,
}

fn execute_native_route(
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
    format: OutputFormat,
    prepared: PreparedDelivery,
    execution_session: &mut PublicExecutionSession,
    admission: &CommandAdmission<'_>,
) -> ExitCode {
    // A prepared input changes generation ownership only. Keep the identities
    // through delivery and the final publication checks on the same operator.
    match plan.action {
        WorkflowAction::Profile => execute_native_vortex_profile_run(
            request,
            plan,
            format,
            prepared.extra_fields.values,
            admission,
        ),
        WorkflowAction::RelationalCollect
        | WorkflowAction::RelationalWrite(_)
        | WorkflowAction::Primitive(_)
        | WorkflowAction::Export(..) => {
            #[cfg(all(feature = "vortex-local-primitives", unix))]
            return prepared_command::run(
                request,
                plan,
                format,
                prepared,
                execution_session,
                admission,
            );
            #[cfg(not(all(feature = "vortex-local-primitives", unix)))]
            {
                let _ = prepared.preparations;
                execution_session.clear_operation_slots();
                emit_blocked_facade("run", format, request, &shared_native_owner_required())
            }
        }
        _ => {
            let blocked = run_route_not_executable_yet(plan);
            emit_blocked_facade("run", format, request, &blocked)
        }
    }
}

enum PreparationFacadeError {
    FeatureGated,
    Runtime(ShardLoomError),
}

fn prepare_local_source_for_public_workflow_or_emit(
    input: PublicWorkflowPreparationInput<'_>,
    request: &PublicWorkflowRouteRequest,
    format: OutputFormat,
    resources: ExecutionResources,
    admission: &CommandAdmission<'_>,
) -> Result<sql_local_source_runtime::PublicWorkflowVortexPreparation, ExitCode> {
    match prepare_local_source_for_public_workflow_controlled(
        input.source_uri,
        input.source_format,
        input.target,
        false,
        resources,
        Some(admission),
        request.source_fingerprint_policy.as_deref(),
        input.source_schema,
        &admission.cancellation(),
    ) {
        Ok(preparation) => Ok(preparation),
        Err(PreparationFacadeError::FeatureGated) => {
            let blocked = local_file_vortex_ingest_feature_gated_route(request);
            Err(emit_blocked_facade("run", format, request, &blocked))
        }
        Err(PreparationFacadeError::Runtime(error)) => {
            Err(emit_error("run", format, input.error_title, &error))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn prepare_local_source_for_public_workflow_controlled(
    source_uri: &str,
    source_format: &str,
    target: &Path,
    allow_overwrite: bool,
    resources: ExecutionResources,
    shared_memory_pool: Option<&shardloom_exec::live_memory::LiveMemoryPool>,
    source_fingerprint_policy: Option<&str>,
    source_schema: Option<&str>,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
) -> Result<sql_local_source_runtime::PublicWorkflowVortexPreparation, PreparationFacadeError> {
    prepare_local_source_for_public_workflow_with_float_policy(
        source_uri,
        source_format,
        target,
        allow_overwrite,
        resources,
        shared_memory_pool,
        source_fingerprint_policy,
        source_schema,
        cancellation,
        shardloom_core::FloatPolicy::Strict,
    )
}

#[allow(clippy::too_many_arguments)]
fn prepare_local_source_for_public_workflow_with_float_policy(
    source_uri: &str,
    source_format: &str,
    target: &Path,
    allow_overwrite: bool,
    resources: ExecutionResources,
    shared_memory_pool: Option<&shardloom_exec::live_memory::LiveMemoryPool>,
    source_fingerprint_policy: Option<&str>,
    source_schema: Option<&str>,
    cancellation: &shardloom_exec::compute_pool::CancellationToken,
    float_policy: shardloom_core::FloatPolicy,
) -> Result<sql_local_source_runtime::PublicWorkflowVortexPreparation, PreparationFacadeError> {
    sql_local_source_runtime::prepare_local_source_as_vortex_for_public_workflow_with_float_policy(
        source_uri,
        target,
        Some(source_format),
        allow_overwrite,
        resources,
        shared_memory_pool,
        source_fingerprint_policy,
        source_schema,
        cancellation,
        float_policy,
    )
    .map_err(|error| match error {
        ShardLoomError::NotImplemented(feature)
            if feature == "vortex_ingest feature gate is not enabled" =>
        {
            PreparationFacadeError::FeatureGated
        }
        other => PreparationFacadeError::Runtime(other),
    })
}

fn prepare_profile_runtime_requested(request: &PublicWorkflowRouteRequest) -> bool {
    if request.sql_statement.is_some() {
        return true;
    }
    request
        .plan_summary
        .as_deref()
        .and_then(parse_plan_summary_operations)
        .is_some_and(|operations| operations.len() > 1)
}

fn prepared_profile_native_runtime_request(
    request: &PublicWorkflowRouteRequest,
    prepared_target: &Path,
) -> Result<PublicWorkflowRouteRequest, Box<PublicWorkflowRoutePlan>> {
    let mut native_request = request.clone();
    if let Some(plan_summary) = prepared_local_workflow_plan_summary(request, prepared_target, None)
    {
        native_request.surface = "dataframe".to_string();
        native_request.input_uri = Some(prepared_target.display().to_string());
        native_request.input_format = Some("vortex".to_string());
        native_request.sql_statement =
            prepared_local_workflow_sql_statement(request, prepared_target, None).map(Into::into);
        native_request.plan_summary = Some(plan_summary);
    } else if let Some(statement) =
        prepared_local_workflow_sql_statement(request, prepared_target, None)
    {
        native_request.surface = "sql".to_string();
        native_request.input_uri = Some(prepared_target.display().to_string());
        native_request.input_format = Some("vortex".to_string());
        native_request.sql_statement = Some(statement.into());
        native_request.plan_summary = Some("sql(statement)".to_string());
    } else {
        return Err(Box::new(local_file_vortex_middle_required_route(request)));
    }

    native_request.source_schema = None;
    native_request.requested_output = "collect".to_string();
    native_request.output_ref = None;
    native_request.fanout_outputs.clear();
    native_request.execution_policy = "native_vortex".to_string();
    native_request.bounded = true;
    Ok(native_request.with_inferred_payload())
}

#[allow(clippy::too_many_lines)]
fn prepared_profile_runtime_plan_fields(
    request: &PublicWorkflowRouteRequest,
    preparation: &sql_local_source_runtime::PublicWorkflowVortexPreparation,
) -> Vec<(String, String)> {
    let mut fields = vec![
        (
            "public_workflow_preparation_profile_runtime_schema_version".to_string(),
            "shardloom.public_workflow_preparation_profile_runtime.v1".to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_fallback_attempted".to_string(),
            "false".to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_external_engine_invoked".to_string(),
            "false".to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_contract".to_string(),
            "single_vortex_artifact_native_runtime_no_query_answer_sidecar".to_string(),
        ),
    ];
    if !prepare_profile_runtime_requested(request) {
        fields.push((
            "public_workflow_preparation_profile_runtime_plan_status".to_string(),
            "not_declared".to_string(),
        ));
        fields.push((
            "public_workflow_preparation_profile_runtime_next_action".to_string(),
            "pass --sql or a DataFrame plan summary when prepare should record native Vortex profile planning evidence"
                .to_string(),
        ));
        return fields;
    }

    let native_request =
        match prepared_profile_native_runtime_request(request, &preparation.target_path) {
            Ok(native_request) => native_request,
            Err(blocked) => {
                fields.extend([
                    (
                        "public_workflow_preparation_profile_runtime_plan_status".to_string(),
                        "not_admitted".to_string(),
                    ),
                    (
                        "public_workflow_preparation_profile_runtime_blocker_id".to_string(),
                        blocked.blocker_id.to_string(),
                    ),
                    (
                        "public_workflow_preparation_profile_runtime_next_action".to_string(),
                        blocked
                            .diagnostics
                            .first()
                            .and_then(|diagnostic| diagnostic.suggested_next_step.clone())
                            .unwrap_or_else(|| {
                                "use an admitted native Vortex aggregate or bounded sort profile"
                                    .to_string()
                            }),
                    ),
                ]);
                return fields;
            }
        };
    let native_plan = plan_public_workflow_route(&native_request);
    fields.extend([
        (
            "public_workflow_preparation_profile_runtime_route_id".to_string(),
            native_plan.route_id().to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_route_status".to_string(),
            native_plan.status.as_str().to_string(),
        ),
    ]);
    if native_plan.status != CommandStatus::Success {
        fields.extend([
            (
                "public_workflow_preparation_profile_runtime_plan_status".to_string(),
                "not_admitted".to_string(),
            ),
            (
                "public_workflow_preparation_profile_runtime_blocker_id".to_string(),
                native_plan.blocker_id.to_string(),
            ),
        ]);
        return fields;
    }

    let Some(primitive) = normalized_vortex_primitive(&native_request) else {
        fields.extend([
            (
                "public_workflow_preparation_profile_runtime_plan_status".to_string(),
                "not_reusable_family".to_string(),
            ),
            (
                "public_workflow_preparation_profile_runtime_next_action".to_string(),
                "profile resolved without a native Vortex primitive payload".to_string(),
            ),
        ]);
        return fields;
    };
    fields.extend([
        (
            "public_workflow_preparation_profile_runtime_plan_status".to_string(),
            "planned_single_vortex_artifact_native_route".to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_primitive".to_string(),
            primitive.as_str().to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_execution_status".to_string(),
            "not_executed_during_prepare".to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_query_answer_sidecar_status".to_string(),
            "disabled_public_runtime_single_vortex_artifact_policy".to_string(),
        ),
        (
            "public_workflow_preparation_profile_runtime_prepared_target".to_string(),
            preparation.target_path.display().to_string(),
        ),
    ]);
    fields
}

fn prepared_local_workflow_native_request(
    request: &PublicWorkflowRouteRequest,
) -> Result<PreparedLocalWorkflowRun, Box<PublicWorkflowRoutePlan>> {
    let Some(input_uri) = request.input_uri.clone() else {
        return Err(Box::new(input_not_declared_route()));
    };
    let Some(source_format) = request.input_format.clone() else {
        return Err(Box::new(input_format_not_admitted_route("not_declared")));
    };
    let left_target = auto_prepared_vortex_target_path_with_schema(
        &input_uri,
        &source_format,
        request.source_schema.as_deref(),
    );
    let right_source = prepared_local_workflow_right_source(request)?;
    let mut native_request = request.clone();
    // Normalization changes both the SQL source leaf and its declaration. The
    // original request still owns the compatibility schema and preparation proof;
    // the native request must bind only the prepared artifact's authoritative type.
    for (source, target) in std::iter::once((input_uri.as_str(), left_target.as_path())).chain(
        right_source
            .as_ref()
            .map(|right| (right.source_uri.as_str(), right.target.as_path())),
    ) {
        if native_request
            .source_bindings_mut()
            .remove(source)
            .is_some()
        {
            native_request.source_bindings_mut().insert(
                target.display().to_string(),
                PublicSourceBinding {
                    input_format: "vortex".into(),
                    source_schema: None,
                    memory_input: None,
                    table_snapshot: None,
                },
            );
        }
    }
    if let Some(plan_summary) =
        prepared_local_workflow_plan_summary(request, &left_target, right_source.as_ref())
    {
        native_request.surface = "dataframe".to_string();
        native_request.input_uri = Some(left_target.display().to_string());
        native_request.input_format = Some("vortex".to_string());
        // Python supplies executable SQL alongside its descriptive operation
        // summary. Preserve that lowering when rebinding to the prepared file;
        // summaries do not encode every admitted aggregate or expression.
        native_request.sql_statement =
            prepared_local_workflow_sql_statement(request, &left_target, right_source.as_ref())
                .map(Into::into);
        native_request.source_schema = None;
        native_request.plan_summary = Some(plan_summary);
    } else if let Some(statement) =
        prepared_local_workflow_sql_statement(request, &left_target, right_source.as_ref())
    {
        native_request.surface = "sql".to_string();
        native_request.input_uri = Some(left_target.display().to_string());
        native_request.input_format = Some("vortex".to_string());
        native_request.sql_statement = Some(statement.into());
        native_request.source_schema = None;
        native_request.plan_summary = Some("sql(statement)".to_string());
    } else {
        return Err(Box::new(local_file_vortex_middle_required_route(request)));
    }

    native_request.execution_policy = "native_vortex".to_string();
    native_request
        .materialization_policy
        .clone_from(&request.materialization_policy);
    native_request.bounded = true;
    let request = native_request.with_inferred_payload();
    // Preserve inert normalization for inspection even when this build cannot
    // execute the underlying operator. Only local_file_route admits the pair.
    let plan = plan_public_workflow_route(&request);
    Ok(PreparedLocalWorkflowRun {
        plan,
        request,
        left_source_uri: input_uri,
        left_source_format: source_format,
        left_target,
        right_source,
    })
}

fn prepared_local_workflow_right_source(
    request: &PublicWorkflowRouteRequest,
) -> Result<Option<PreparedLocalWorkflowRightSource>, Box<PublicWorkflowRoutePlan>> {
    let right_uri = if let Some(summary) = request.plan_summary.as_deref() {
        parse_plan_summary_operations(summary).and_then(|operations| {
            operations
                .iter()
                .find(|operation| operation.kind == "join")
                .map(|operation| operation.arg)
                .and_then(|join_arg| join_arg.split(',').next())
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
        })
    } else if let Some(statement) = request.sql_statement.as_deref() {
        quoted_source_refs(statement)
            .into_iter()
            .skip(1)
            .find(|ref_| {
                ref_ != request.input_uri.as_deref().unwrap_or("")
                    && infer_input_format_from_ref(ref_).is_some()
            })
    } else {
        None
    };
    let Some(right_uri) = right_uri else {
        return Ok(None);
    };
    if infer_input_format_from_ref(&right_uri) == Some("vortex") {
        return Ok(None);
    }
    let Some(source_format) = infer_input_format_from_ref(&right_uri) else {
        return Err(Box::new(local_file_vortex_middle_required_route(request)));
    };
    let target = auto_prepared_vortex_target_path(&right_uri, source_format);
    Ok(Some(PreparedLocalWorkflowRightSource {
        source_uri: right_uri,
        source_format: source_format.to_string(),
        target,
    }))
}

fn prepared_local_workflow_plan_summary(
    request: &PublicWorkflowRouteRequest,
    left_target: &Path,
    right_source: Option<&PreparedLocalWorkflowRightSource>,
) -> Option<String> {
    let operations = parse_plan_summary_operations(request.plan_summary.as_deref()?)?;
    let input_uri = request.input_uri.as_deref()?;
    let first = operations.first()?;
    if !first.kind.starts_with("read_") || first.arg.trim() != input_uri {
        return None;
    }
    let mut rewritten = Vec::with_capacity(operations.len());
    for (index, operation) in operations.iter().enumerate() {
        if index == 0 {
            rewritten.push(format!("read_vortex({})", left_target.display()));
        } else if operation.kind == "join" {
            let arg = prepared_local_join_arg(operation.arg, right_source);
            rewritten.push(format!("{}({arg})", operation.kind));
        } else {
            rewritten.push(format!("{}({})", operation.kind, operation.arg));
        }
    }
    Some(rewritten.join(" -> "))
}

fn prepared_local_workflow_sql_statement(
    request: &PublicWorkflowRouteRequest,
    left_target: &Path,
    right_source: Option<&PreparedLocalWorkflowRightSource>,
) -> Option<String> {
    let statement = request.sql_statement.as_ref()?;
    let input_uri = request.input_uri.as_deref()?;
    let source_refs = &statement.syntax().sources;
    let mut rewritten = statement.to_string();
    for source_ref in source_refs.iter().rev() {
        let matches =
            |uri: &str| request.matches_sql_source(&source_ref.value, !source_ref.quoted, uri);
        let target = if matches(input_uri) {
            Some(left_target)
        } else {
            right_source
                .filter(|right| matches(&right.source_uri))
                .map(|right| right.target.as_path())
        };
        if let Some(target) = target {
            rewritten.replace_range(
                source_ref.start..source_ref.end,
                &sql_string_literal(&target.display().to_string()),
            );
        }
    }
    (rewritten != **statement).then_some(rewritten)
}

fn single_sql_identifier(
    syntax: &shardloom_plan::sql_binder::SqlRoutingSyntax,
    name: &str,
) -> bool {
    let [source] = syntax.sources.as_slice() else {
        return false;
    };
    syntax.single_source.is_some()
        && !source.quoted
        && is_summary_identifier(name)
        && source.value.eq_ignore_ascii_case(name)
}

/// Binding, inspection and explicit preparation use the same source identity.
/// Only ordinary identifiers can denote a declared name or file stem.
fn declared_sql_source_matches(name: &str, identifier: bool, uri: &str) -> bool {
    if name == uri {
        return true;
    }
    if !identifier || !is_summary_identifier(name) {
        return false;
    }
    let path = Path::new(uri);
    [path.file_stem(), path.file_name()]
        .into_iter()
        .flatten()
        .any(|part| part.to_str().is_some_and(|s| s.eq_ignore_ascii_case(name)))
}

fn sql_string_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

fn prepared_local_join_arg(
    arg: &str,
    right_source: Option<&PreparedLocalWorkflowRightSource>,
) -> String {
    let Some(right_source) = right_source else {
        return arg.to_string();
    };
    let Some((_old_right, rest)) = arg.split_once(',') else {
        return arg.to_string();
    };
    format!("{},{}", right_source.target.display(), rest)
}

#[path = "public_preparation_evidence.rs"]
mod preparation_evidence;
#[cfg(test)]
use preparation_evidence::local_prepared_olap_query_attachment_fields;
use preparation_evidence::{
    DeliveryFields, local_prepared_vortex_execution_attachment_fields,
    local_prepared_vortex_right_execution_attachment_fields,
};

#[allow(clippy::too_many_lines)] // Keep validation, admission and dispatch in one command boundary.
pub(crate) fn handle_public_workflow_prepare(
    args: impl Iterator<Item = String>,
    format: OutputFormat,
    context: &crate::command_context::CommandContext<'_>,
) -> ExitCode {
    let mut request = match PublicWorkflowRouteRequest::parse_execution_in_context(args, context) {
        Ok(request) => request,
        Err(error) => {
            return emit_error("prepare", format, "public workflow prepare failed", &error);
        }
    };
    request.requested_output = "prepare".to_string();
    request.execution_policy = "prepare_once".to_string();
    request.bounded = true;

    let plan = plan_public_workflow_route(&request);
    if plan.status != CommandStatus::Success {
        return emit_blocked_facade("prepare", format, &request, &plan);
    }
    let Some(input_uri) = request.input_uri.clone() else {
        let blocked = input_not_declared_route();
        return emit_blocked_facade("prepare", format, &request, &blocked);
    };
    let Some(output_ref) = request.output_ref.clone() else {
        let blocked = output_required_route("prepare", "prepared Vortex target");
        return emit_blocked_facade("prepare", format, &request, &blocked);
    };
    let source_format = request
        .input_format
        .clone()
        .unwrap_or_else(|| "csv".to_string());
    let resources = match public_workflow_effective_resource_envelope(&request) {
        Ok(values) => values,
        Err(error) => {
            return emit_error(
                "prepare",
                format,
                "public workflow resource validation failed",
                &error,
            );
        }
    };
    let admission = match context.admit_for_command(resources, "prepare", format) {
        Ok(admission) => admission,
        Err(code) => return code,
    };
    let preparation = match prepare_local_source_for_public_workflow_controlled(
        &input_uri,
        &source_format,
        Path::new(&output_ref),
        request.allow_overwrite,
        admission.resources(),
        Some(&admission),
        request.source_fingerprint_policy.as_deref(),
        request.source_schema.as_deref(),
        &admission.cancellation(),
    ) {
        Ok(preparation) => preparation,
        Err(PreparationFacadeError::FeatureGated) => {
            let blocked = local_file_vortex_ingest_feature_gated_route(&request);
            return emit_blocked_facade("prepare", format, &request, &blocked);
        }
        Err(PreparationFacadeError::Runtime(error)) => {
            return emit_error(
                "prepare",
                format,
                "public local Vortex preparation failed",
                &error,
            );
        }
    };

    let mut fields = execution_attachment_fields("prepare", &request, &plan);
    fields.extend([
        ("runtime_execution".to_string(), "true".to_string()),
        ("source_io_performed".to_string(), "true".to_string()),
        ("output_io_performed".to_string(), "true".to_string()),
        ("execution".to_string(), "performed".to_string()),
        ("fallback_attempted".to_string(), "false".to_string()),
        ("external_engine_invoked".to_string(), "false".to_string()),
        (
            "claim_gate_status".to_string(),
            "local_workflow_runtime_supported".to_string(),
        ),
        (
            "public_workflow_prepared_vortex_path".to_string(),
            preparation.target_path.display().to_string(),
        ),
    ]);
    let profile_runtime_fields = prepared_profile_runtime_plan_fields(&request, &preparation);
    if let Err(error) = preparation.validate_generation() {
        return emit_error(
            "prepare",
            format,
            "prepared source generation changed",
            &error,
        );
    }
    fields.extend(preparation.fields);
    fields.extend(profile_runtime_fields);
    emit(
        "prepare",
        format,
        CommandStatus::Success,
        "public workflow prepare completed".to_string(),
        String::new(),
        Vec::new(),
        fields,
    );
    ExitCode::SUCCESS
}

#[path = "public_workflow_request.rs"]
mod request;
use request::{infer_input_format_from_ref, normalize_input_format};

fn is_native_vortex_route(request: &PublicWorkflowRouteRequest) -> bool {
    request.input_format.as_deref() == Some("vortex")
}

#[path = "public_primitive_kind.rs"]
mod primitive_kind;
use primitive_kind::{NativeVortexOperationFamily, PublicVortexPrimitive};

fn native_vortex_route(request: &PublicWorkflowRouteRequest) -> PublicWorkflowRoutePlan {
    if request.input_uri.is_none() {
        return input_not_declared_route();
    }
    let Ok(requested_family) = normalized_native_vortex_operation_family(request) else {
        return native_vortex_payload_blocked_route(
            "public_workflow_route.native_vortex_operation_family",
            "unsupported native Vortex operation family",
            "use count, filter_project_limit, aggregate, join, top_n, cast, contains, distinct, duplicate_mask, sample, expression_project, melt, explode, rolling_window, profile, or sink",
        );
    };
    let primitive = normalized_vortex_primitive(request);
    if is_write_request(request)
        || request.output_ref.is_some()
        || !request.fanout_outputs.is_empty()
    {
        if let Some(primitive) = primitive {
            return native_vortex_primitive_row_export_route(request, requested_family, primitive);
        }
        return native_vortex_operation_blocked_route(NativeVortexOperationFamily::Sink);
    }
    if requested_family == Some(NativeVortexOperationFamily::Profile)
        || request.requested_output == "profile"
    {
        return native_vortex_profile_route(request);
    }
    let Some(primitive) = primitive else {
        if request.vortex_primitive.is_some() {
            return native_vortex_payload_blocked_route(
                "public_workflow_route.vortex_primitive",
                "unsupported native Vortex primitive",
                "use count, count_where, filter, project, filter_project, distinct, duplicate_mask, tail, sample, expression_project, melt, explode, pivot, rolling_window, aggregate, or sort_rows",
            );
        }
        return native_vortex_operation_blocked_route(
            requested_family.unwrap_or(NativeVortexOperationFamily::GeneralQuery),
        );
    };
    let operation_family =
        requested_family.unwrap_or_else(|| NativeVortexOperationFamily::from_primitive(primitive));
    if !operation_family.allows_primitive(primitive) {
        return native_vortex_operation_blocked_route(operation_family);
    }
    if let Some(plan) = native_vortex_primitive_payload_blocker(request, primitive) {
        return plan;
    }
    if !cfg!(feature = "vortex-local-primitives") {
        return native_vortex_materializing_primitive_feature_gated_route();
    }
    #[cfg(not(unix))]
    if cfg!(feature = "vortex-local-primitives") {
        return shared_native_owner_required();
    }
    admitted_route(
        match WorkflowAction::query(request, Some(primitive)) {
            Ok(action) => action,
            Err(blocked) => return *blocked,
        },
        "native_vortex_file",
        "native_vortex_boundary",
        "native_vortex",
        false,
        true,
    )
}

fn native_vortex_primitive_row_export_route(
    request: &PublicWorkflowRouteRequest,
    requested_family: Option<NativeVortexOperationFamily>,
    primitive: PublicVortexPrimitive,
) -> PublicWorkflowRoutePlan {
    if !cfg!(feature = "vortex-local-primitives") {
        return native_vortex_primitive_row_export_feature_gated_route();
    }
    #[cfg(not(unix))]
    if cfg!(feature = "vortex-local-primitives") {
        return shared_native_owner_required();
    }
    if !is_write_request(request) {
        return native_vortex_sink_format_blocked_route(&request.requested_output);
    }
    let operation_family =
        requested_family.unwrap_or_else(|| NativeVortexOperationFamily::from_primitive(primitive));
    if !matches!(operation_family, NativeVortexOperationFamily::Sink)
        && !operation_family.allows_primitive(primitive)
    {
        return native_vortex_operation_blocked_route(operation_family);
    }
    if let Some(plan) = native_vortex_primitive_payload_blocker(request, primitive) {
        return plan;
    }
    admitted_route(
        match WorkflowAction::query(request, Some(primitive)) {
            Ok(action) => action,
            Err(blocked) => return *blocked,
        },
        "native_vortex_file",
        "native_vortex_primitive_row_export",
        "native_vortex",
        false,
        true,
    )
}

fn native_vortex_primitive_row_export_feature_gated_route() -> PublicWorkflowRoutePlan {
    blocked_route(
        "py-vortex-route-unify-1.native_vortex_primitive_row_export_feature_gated",
        "native Vortex primitive row export requires the vortex-local-primitives feature",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "native Vortex primitive row export is feature-gated in this binary".to_string(),
            Some("public_workflow_route.vortex_primitive".to_string()),
            Some("compiled_without=vortex-local-primitives".to_string()),
            Some(
                "build with --features release-user-surfaces for admitted native and compatibility sinks, or vortex-local-primitives for scoped JSON/JSONL/CSV row exports".to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn native_vortex_materializing_primitive_feature_gated_route() -> PublicWorkflowRoutePlan {
    blocked_route(
        "py-vortex-route-unify-1.native_vortex_materializing_primitive_feature_gated",
        "native Vortex collection requires the vortex-local-primitives feature",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
                "native Vortex collection is feature-gated in this binary"
                .to_string(),
            Some("public_workflow_route.vortex_primitive".to_string()),
            Some("compiled_without=vortex-local-primitives".to_string()),
            Some(
                "build the release binary with --features release-user-surfaces or vortex-local-primitives to execute native Vortex queries".to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn native_vortex_profile_route(request: &PublicWorkflowRouteRequest) -> PublicWorkflowRoutePlan {
    if !native_vortex_metadata_profile_shape_admitted(request) {
        return native_vortex_operation_blocked_route(NativeVortexOperationFamily::Profile);
    }
    admitted_route(
        WorkflowAction::Profile,
        "native_vortex_file",
        "native_vortex_metadata_profile",
        "native_vortex",
        false,
        true,
    )
}

fn native_vortex_metadata_profile_shape_admitted(request: &PublicWorkflowRouteRequest) -> bool {
    if request.requested_output != "profile" {
        return false;
    }
    let Some(summary) = request.plan_summary.as_deref() else {
        return true;
    };
    let Some(operations) = parse_plan_summary_operations(summary) else {
        return false;
    };
    let operations = strip_index_metadata_operations(&operations);
    if !summary_read_vortex_matches_input(&operations, request.input_uri.as_deref().unwrap_or("")) {
        return false;
    }
    operations
        .iter()
        .skip(1)
        .all(|operation| matches!(operation.kind, "select" | "limit"))
}

fn native_vortex_profile_projection_attachment_fields(
    request: &PublicWorkflowRouteRequest,
) -> Vec<(String, String)> {
    let projected_columns = request
        .plan_summary
        .as_deref()
        .and_then(|summary| profile_projection_columns_from_summary(summary, request));
    let (scope, columns) = match projected_columns {
        Some(columns) => ("selected_columns", columns),
        None => ("all_columns", "all".to_string()),
    };
    vec![
        (
            "public_workflow_profile_projection_scope".to_string(),
            scope.to_string(),
        ),
        (
            "public_workflow_profile_projected_columns".to_string(),
            columns,
        ),
        (
            "metadata_summary_projection_scope".to_string(),
            scope.to_string(),
        ),
    ]
}

fn profile_projection_columns_from_summary(
    summary: &str,
    request: &PublicWorkflowRouteRequest,
) -> Option<String> {
    let operations = parse_plan_summary_operations(summary)?;
    let operations = strip_index_metadata_operations(&operations);
    if !summary_read_vortex_matches_input(&operations, request.input_uri.as_deref()?) {
        return None;
    }
    let columns = operations
        .iter()
        .rev()
        .find(|operation| operation.kind == "select")?
        .arg
        .trim();
    if columns.is_empty() || columns == "*" {
        return None;
    }
    normalize_sql_projection_columns(columns)
}

fn native_vortex_resource_hint_blocker(
    request: &PublicWorkflowRouteRequest,
) -> Option<PublicWorkflowRoutePlan> {
    if let Err(error) = request.resources.optional() {
        return Some(blocked_route(
            "cg21.route.execution_resources_invalid",
            "the execution resource declaration is invalid",
            error.to_diagnostic(),
        ));
    }
    if let Some(error) = positive_usize_option_error(
        "--vortex-source-order-limit",
        request.vortex_source_order_limit.as_deref(),
    ) {
        return Some(native_vortex_payload_blocked_route(
            "public_workflow_route.vortex_source_order_limit",
            error,
            "pass --vortex-source-order-limit with an integer >= 1",
        ));
    }
    None
}

fn native_vortex_input_required_route() -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.native_vortex_input_required",
        "native Vortex execution policy requires declared Vortex input",
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            "native Vortex public routes require input_format=vortex".to_string(),
            Some("public_workflow_route.input_format".to_string()),
            Some("execution_policy=native_vortex was requested for a non-Vortex input".to_string()),
            Some("prepare compatibility input into Vortex first, or pass input_format=vortex with an admitted native Vortex route".to_string()),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn native_vortex_artifact_prepare_route(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    if !RequiredFeatures::VortexPreparation.enabled() {
        return local_file_vortex_ingest_feature_gated_route(request);
    }
    admitted_route(
        WorkflowAction::PrepareVortex,
        "native_vortex_file",
        "VortexPreparedState",
        "prepared_vortex",
        true,
        true,
    )
}

fn native_vortex_operation_blocked_route(
    family: NativeVortexOperationFamily,
) -> PublicWorkflowRoutePlan {
    blocked_route(
        family.blocker_id(),
        family.blocker_reason(),
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            family.blocker_reason().to_string(),
            Some("public_workflow_route.native_vortex_operation_family".to_string()),
            Some(format!(
                "operation_family={} required_evidence={}",
                family.as_str(),
                family.required_evidence()
            )),
            Some(family.next_action().to_string()),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn normalized_native_vortex_operation_family(
    request: &PublicWorkflowRouteRequest,
) -> Result<Option<NativeVortexOperationFamily>, ()> {
    request.native_vortex_operation_family.transpose()
}

fn normalized_vortex_primitive(
    request: &PublicWorkflowRouteRequest,
) -> Option<PublicVortexPrimitive> {
    request.vortex_primitive.and_then(Result::ok)
}

#[path = "public_workflow_operation.rs"]
mod operation;
#[cfg(all(feature = "vortex-local-primitives", unix))]
use operation::uses_primitive_source_demand;
#[cfg(test)]
use operation::{
    predicate::summary_tiny_predicate_from_sql,
    projection::{aggregate_payload_from_sql_projection, parse_sql_regex_domain_expression},
};
use operation::{
    predicate::{is_summary_identifier, quoted_source_refs},
    projection::{infer_native_vortex_sql_payload, normalize_sql_projection_columns},
    summary::{
        parse_plan_summary_operations, strip_index_metadata_operations,
        summary_read_vortex_matches_input,
    },
};

fn positive_usize_option_error<'a>(flag: &str, value: Option<&str>) -> Option<&'a str> {
    let value = value?;
    match value.parse::<usize>() {
        Ok(parsed) if parsed >= 1 => None,
        Ok(_) => Some(match flag {
            "--max-parallelism" => "max_parallelism must be >= 1",
            "--vortex-source-order-limit" => "source-order limit must be >= 1",
            _ => "value must be >= 1",
        }),
        Err(_) => Some(match flag {
            "--max-parallelism" => "max_parallelism must be an unsigned integer",
            "--vortex-source-order-limit" => "source-order limit must be an unsigned integer",
            _ => "value must be an unsigned integer",
        }),
    }
}

fn is_local_file_format(format: &str) -> bool {
    matches!(
        format,
        "csv" | "tsv" | "json" | "jsonl" | "ndjson" | "parquet" | "arrow-ipc" | "avro" | "orc"
    )
}

fn local_file_route(request: &PublicWorkflowRouteRequest) -> PublicWorkflowRoutePlan {
    if request.execution_policy == "direct" {
        return direct_local_file_route_blocked(request);
    }
    if !RequiredFeatures::LocalPreparation.enabled() {
        return local_file_vortex_ingest_feature_gated_route(request);
    }
    if request.requested_output != "prepare" && !RequiredFeatures::Primitive.enabled() {
        return local_file_vortex_primitive_feature_gated_route(request);
    }
    if request.requested_output == "prepare" {
        admitted_route(
            WorkflowAction::PrepareLocal,
            "compatibility_local_source",
            "VortexPreparedState",
            "prepared_vortex",
            true,
            true,
        )
    } else if request.execution_policy == "prepare_once" {
        let prepared_run = match prepared_local_workflow_native_request(request) {
            Ok(prepared_run) => prepared_run,
            Err(blocked) => return *blocked,
        };
        if prepared_run.plan.status != CommandStatus::Success {
            return prepared_run.plan;
        }
        admitted_route(
            WorkflowAction::PrepareAndRun(Box::new(prepared_run)),
            "compatibility_local_source",
            "VortexPreparedState",
            "prepared_vortex",
            true,
            true,
        )
    } else {
        local_file_vortex_middle_required_route(request)
    }
}

fn direct_local_file_route_blocked(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.direct_local_file_blocked",
        "direct local-file compatibility execution is not admitted as a public workflow route",
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "public local-file workflows require a Vortex normalization or native Vortex execution layer"
                .to_string(),
            Some("public_workflow_route.execution_policy".to_string()),
            Some(format!(
                "execution_policy=direct input_format={} requested_output={} direct_compatibility_runtime=disabled_for_public_workflows",
                request.input_format.as_deref().unwrap_or("not_declared"),
                request.requested_output
            )),
            Some(
                "use prepare dataframe to create VortexPreparedState, then run an admitted prepared/native Vortex route; direct compatibility remains an internal diagnostic safeguard only"
                    .to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn local_file_vortex_primitive_feature_gated_route(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.local_file_vortex_primitive_feature_gated",
        "local-file public workflow requires the vortex-local-primitives feature gate before the prepared Vortex query can run",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "public local-file primitive workflows require native Vortex primitive execution, but this binary was compiled without vortex-local-primitives"
                .to_string(),
            Some("public_workflow_route.required_feature_gate".to_string()),
            Some(format!(
                "input_format={} requested_output={} required_feature_gate=vortex-local-primitives,vortex-write,universal-format-io",
                request.input_format.as_deref().unwrap_or("not_declared"),
                request.requested_output
            )),
            Some(
                "use a release-user-surfaces build"
                    .to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    ).requiring(RequiredFeatures::Compatibility)
}

fn local_file_vortex_middle_required_route(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.local_file_vortex_middle_required",
        "local-file public workflow requires an admitted native declaration",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "local-source execution requires complete SQL, a typed plan or an admitted primitive declaration"
                .to_string(),
            Some("public_workflow_route.vortex_normalization_point".to_string()),
            Some(format!(
                "execution_policy={} input_format={} requested_output={} required_execution=shared_native_plan",
                request.execution_policy,
                request.input_format.as_deref().unwrap_or("not_declared"),
                request.requested_output
            )),
            Some(
                "supply a complete native declaration; use prepare explicitly when a durable Vortex copy is wanted"
                    .to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        )
    )
}

fn local_file_vortex_ingest_feature_gated_route(
    request: &PublicWorkflowRouteRequest,
) -> PublicWorkflowRoutePlan {
    let native =
        request.requested_output == "prepare" && request.input_format.as_deref() == Some("vortex");
    let required = if native {
        RequiredFeatures::VortexPreparation
    } else if request.requested_output == "prepare" {
        RequiredFeatures::LocalPreparation
    } else {
        RequiredFeatures::Compatibility
    };
    let reason = if native {
        "native Vortex preparation requires vortex-write"
    } else if cfg!(feature = "vortex-write") {
        "native Vortex compatibility preparation requires universal-format-io for shared resource admission"
    } else {
        "local-file public workflow requires the vortex-write feature gate before Vortex preparation can run"
    };
    blocked_route(
        "cg21.route.local_file_vortex_ingest_feature_gated",
        reason,
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            format!("{reason}; no input was read, no output was created and no fallback execution was attempted"),
            Some("public_workflow_route.required_feature_gate".to_string()),
            Some(format!(
                "input_format={} requested_output={} required_feature_gate={}",
                request.input_format.as_deref().unwrap_or("not_declared"),
                request.requested_output, required.label(),
            )),
            Some("use a release-user-surfaces build".to_string()),
            FallbackStatus::disabled_by_policy(),
        ),
    ).requiring(required)
}

fn native_vortex_sink_format_blocked_route(output: &str) -> PublicWorkflowRoutePlan {
    blocked_route(
        "py-vortex-route-unify-1.native_vortex_sink_format_missing",
        "native Vortex result export requires a supported writer format",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "native Vortex provider result export does not yet support the requested sink format"
                .to_string(),
            Some("public_workflow_route.requested_output".to_string()),
            Some(format!(
                "requested_output={output} admitted_result_sink_formats=vortex,json,jsonl,csv,parquet,arrow-ipc,avro,orc"
            )),
            Some(
                "choose write_vortex for native output or an enabled compatibility writer"
                    .to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn native_vortex_expression_projection_is_structured(value: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(value).is_ok_and(|payload| {
        payload
            .get("structured_columns")
            .and_then(serde_json::Value::as_array)
            .is_some_and(|columns| !columns.is_empty())
    })
}

fn is_write_request(request: &PublicWorkflowRouteRequest) -> bool {
    requested_writer(&request.requested_output).is_some()
}

fn native_vortex_payload_blocked_route(
    field: &'static str,
    reason: &'static str,
    remediation: &'static str,
) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.native_vortex_payload_invalid",
        reason,
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            reason,
            Some(field.to_string()),
            Some(reason.to_string()),
            Some(remediation.to_string()),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn input_format_not_admitted_route(format: &str) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.input_format_not_admitted",
        "input format is not admitted by the public route facade",
        Diagnostic::unsupported(
            DiagnosticCode::UnsupportedEncoding,
            "public_workflow_route.input_format",
            format!("input format {format:?} is not admitted by the public route facade"),
            Some("use csv, jsonl, parquet, arrow-ipc, avro, orc, or vortex".to_string()),
        ),
    )
}

fn input_not_declared_route() -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.route.input_not_declared",
        "route requires a declared input or an admitted SQL statement",
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            "public workflow route requires a declared input or an admitted SQL statement",
            Some("public_workflow_route.input".to_string()),
            Some("no input URI or inferable SQL source was provided".to_string()),
            Some(
                "pass --input with --input-format, --source-bindings for native memory inputs, or an admitted source-free SQL statement".to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn push_field(
    fields: &mut Vec<(String, String)>,
    key: impl Into<String>,
    value: impl Into<String>,
) {
    fields.push((key.into(), value.into()));
}

#[cfg(any(test, all(feature = "vortex-local-primitives", unix)))]
fn push_bool_field(fields: &mut Vec<(String, String)>, key: impl Into<String>, value: bool) {
    push_field(fields, key, value.to_string());
}

fn emit_blocked_facade(
    command: &'static str,
    format: OutputFormat,
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
) -> ExitCode {
    emit(
        command,
        format,
        CommandStatus::Unsupported,
        format!("public workflow {command} blocked before execution"),
        String::new(),
        plan.diagnostics.clone(),
        blocked_facade_fields(command, request, plan),
    );
    ExitCode::from(1)
}

fn blocked_facade_fields(
    command: &str,
    request: &PublicWorkflowRouteRequest,
    plan: &PublicWorkflowRoutePlan,
) -> Vec<(String, String)> {
    let mut fields = execution_attachment_fields(command, request, plan);
    fields.extend([
        ("runtime_execution".to_string(), "false".to_string()),
        ("source_io_performed".to_string(), "false".to_string()),
        ("output_io_performed".to_string(), "false".to_string()),
        (
            "execution".to_string(),
            "blocked_before_execution".to_string(),
        ),
        ("fallback_attempted".to_string(), "false".to_string()),
        ("external_engine_invoked".to_string(), "false".to_string()),
        (
            "claim_gate_status".to_string(),
            "not_claim_grade".to_string(),
        ),
    ]);
    fields
}

#[cfg(test)]
fn append_declared_local_input_format_args(
    args: &mut Vec<String>,
    request: &PublicWorkflowRouteRequest,
) {
    if let Some(input_format) = request
        .input_format
        .as_deref()
        .filter(|format| is_local_file_format(format))
    {
        args.extend(["--input-format".to_string(), input_format.to_string()]);
    }
}

fn output_required_route(
    command: &'static str,
    target_name: &'static str,
) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.facade.output_required",
        "public workflow facade requires an explicit output target for this operation",
        Diagnostic::new(
            DiagnosticCode::InvalidInput,
            DiagnosticSeverity::Error,
            DiagnosticCategory::InvalidInput,
            format!("public workflow {command} requires an explicit {target_name}"),
            Some(format!("public_workflow_{command}.output")),
            Some("no output target was provided".to_string()),
            Some("pass --output with a caller-owned local target".to_string()),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn run_route_not_executable_yet(plan: &PublicWorkflowRoutePlan) -> PublicWorkflowRoutePlan {
    blocked_route(
        "cg21.run.route_not_executable_yet",
        "this admitted route still requires a dedicated execution wrapper before public run can execute it",
        Diagnostic::new(
            DiagnosticCode::NotImplemented,
            DiagnosticSeverity::Error,
            DiagnosticCategory::UnsupportedFeature,
            "public workflow run route is not executable by this facade slice".to_string(),
            Some("public_workflow_run.route_id".to_string()),
            Some(format!(
                "route_id={} resolved_internal_command={}",
                plan.route_id(),
                plan.resolved_internal_command()
            )),
            Some(
                "use the lower-level explicit runtime command until this wrapper is promoted"
                    .to_string(),
            ),
            FallbackStatus::disabled_by_policy(),
        ),
    )
}

fn auto_prepared_vortex_target_path(source_uri: &str, source_format: &str) -> PathBuf {
    auto_prepared_vortex_target_path_with_schema(source_uri, source_format, None)
}

fn auto_prepared_vortex_target_path_with_schema(
    source_uri: &str,
    source_format: &str,
    source_schema: Option<&str>,
) -> PathBuf {
    let source_path = Path::new(source_uri);
    let source_name = source_path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("source");
    let stem = source_path
        .file_stem()
        .and_then(|stem| stem.to_str())
        .map(safe_generated_vortex_stem)
        .filter(|stem| !stem.is_empty())
        .unwrap_or_else(|| safe_generated_vortex_stem(source_name));
    let identity = source_schema.map_or_else(
        || format!("{source_uri}|{source_format}"),
        |schema| format!("{source_uri}|{source_format}|{schema}"),
    );
    let digest = fnv64_digest_hex(&identity);
    let parent = source_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    parent
        .join(".shardloom")
        .join("prepared")
        .join(format!("{stem}-{digest}.vortex"))
}

fn safe_generated_vortex_stem(value: &str) -> String {
    let mut normalized = String::with_capacity(value.len());
    let mut previous_dash = false;
    for ch in value.trim().chars() {
        if ch.is_ascii_alphanumeric() {
            normalized.push(ch.to_ascii_lowercase());
            previous_dash = false;
        } else if !previous_dash {
            normalized.push('-');
            previous_dash = true;
        }
    }
    let normalized = normalized.trim_matches('-').to_string();
    if normalized.is_empty() {
        "source".to_string()
    } else {
        normalized
    }
}

fn fnv64_digest_hex(value: &str) -> String {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    for byte in value.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    format!("{hash:016x}")
}

fn find_sql_keyword_outside_quotes_and_parens(raw: &str, keyword: &str) -> Option<usize> {
    shardloom_plan::sql_binder::find_top_level_keyword(raw, keyword)
        .ok()
        .flatten()
}

#[cfg(test)]
#[path = "routing/public_workflow_route_tests.rs"]
mod tests;
