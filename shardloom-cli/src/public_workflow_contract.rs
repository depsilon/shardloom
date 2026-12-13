//! Stable public labels for an inert, typed route. These describe admission
//! and materialization requirements. Only runtime evidence can prove actual
//! reads, pruning, decoding, conversion or copies.
use super::{
    NATIVE_VORTEX_PLAN_CONTRACT_SCHEMA_VERSION, NATIVE_VORTEX_USER_ROUTE_CONTRACT_SCHEMA_VERSION,
    NativeVortexOperationFamily as Family, PublicVortexPrimitive as Primitive,
    PublicWorkflowRoutePlan as Plan, PublicWorkflowRouteRequest as Request,
    TYPED_RESULT_SINK_CONTRACT_SCHEMA_VERSION, WorkflowAction as Action, is_native_vortex_route,
    is_write_request, native_vortex_expression_projection_is_structured,
    normalized_native_vortex_operation_family, normalized_vortex_primitive, push_field,
};
use shardloom_vortex::VortexLocalPrimitiveRowExportFormat as Format;

pub(super) fn push_native_vortex_contract_fields(
    fields: &mut Vec<(String, String)>,
    prefix: &str,
    request: &Request,
    plan: &Plan,
) {
    let active = contract_applies(request, plan);
    let admitted = !matches!(plan.action, Action::Blocked(_));
    let operator = operation_family(request, plan);
    let family = contract_family(request, plan, operator);
    let result = result_contract(plan.action.native());
    let sink = sink_contract(request, plan);
    let evidence = if plan.action.native().is_relational() {
        "bound_native_relational_plan,all_source_generations,complete_typed_result,resource_admission,explicit_sink_boundary,no_fallback"
    } else {
        operator.map_or("not_applicable", Family::required_evidence)
    };
    let next = admitted_native_vortex_next_action(plan.action.native())
        .or_else(|| operator.map(Family::next_action))
        .unwrap_or("not_applicable");

    let applicable = |value| if active { value } else { "not_applicable" };
    let status = if admitted {
        "admitted"
    } else {
        "blocked_before_execution"
    };
    let stages = if active {
        operator_capillaries(&plan.action, family)
    } else {
        "not_applicable".into()
    };
    let sources = if active {
        native_vortex_plan_source_count(request, plan)
    } else {
        0
    }
    .to_string();
    let contract = if is_write_request(request) {
        sink
    } else {
        result
    };
    for (name, value) in [
        (
            "native_vortex_user_route_contract_schema_version",
            NATIVE_VORTEX_USER_ROUTE_CONTRACT_SCHEMA_VERSION,
        ),
        (
            "typed_result_sink_contract_schema_version",
            TYPED_RESULT_SINK_CONTRACT_SCHEMA_VERSION,
        ),
        (
            "native_vortex_plan_contract_schema_version",
            NATIVE_VORTEX_PLAN_CONTRACT_SCHEMA_VERSION,
        ),
        ("native_vortex_plan_contract_status", applicable(status)),
        (
            "native_vortex_plan_route_family",
            applicable("native_vortex_unified_plan"),
        ),
        (
            "native_vortex_plan_route_alias",
            applicable(plan.route_id()),
        ),
        (
            "native_vortex_plan_payload_kind",
            applicable(payload_kind(&plan.action)),
        ),
        ("native_vortex_plan_operator_capillaries", &stages),
        ("native_vortex_plan_source_count", &sources),
        (
            "native_vortex_plan_result_or_sink_contract",
            applicable(contract),
        ),
        ("native_vortex_plan_fallback_attempted", "false"),
        ("native_vortex_plan_external_engine_invoked", "false"),
        ("native_vortex_operation_family", family),
        (
            "native_vortex_right_input",
            request
                .native_vortex_right_input
                .as_deref()
                .unwrap_or("none"),
        ),
        (
            "native_vortex_capability_status",
            capability_status(request, plan),
        ),
        (
            "native_vortex_required_feature_gate",
            required_feature_gate(request, plan),
        ),
        ("native_vortex_required_evidence", evidence),
        ("native_vortex_next_action", next),
        ("typed_result_contract", result),
        ("typed_sink_contract", sink),
        ("decode_materialization_boundary", decode_boundary(plan)),
    ] {
        push_field(fields, format!("{prefix}{name}"), value);
    }
}

fn contract_applies(request: &Request, plan: &Plan) -> bool {
    !matches!(plan.action, Action::Blocked(_))
        || is_native_vortex_route(request)
        || native_vortex_family_from_plan_blocker(plan).is_some()
        || matches!(
            plan.blocker_id,
            "cg21.route.local_file_vortex_ingest_feature_gated"
                | "cg21.route.local_file_vortex_primitive_feature_gated"
        )
}

fn contract_family(request: &Request, plan: &Plan, operator: Option<Family>) -> &'static str {
    if matches!(plan.action.native(), Action::Export(..))
        || (is_native_vortex_route(request)
            && is_write_request(request)
            && !plan.action.native().is_relational())
        || plan.blocker_id == "py-vortex-route-unify-1.native_vortex_sink_contract_missing"
    {
        "sink"
    } else {
        operator.map_or("not_applicable", Family::as_str)
    }
}

fn payload_kind(action: &Action) -> &'static str {
    match action {
        Action::PrepareLocal | Action::PrepareAndRun(_) => "prepared_compatibility_source",
        Action::PrepareVortex => "native_vortex_artifact_source",
        Action::Profile => "metadata_profile",
        Action::RelationalCollect | Action::RelationalWrite(_) => "native_relational_plan",
        Action::Export(..) => "primitive_row_export",
        Action::Primitive(_) => "primitive_operator",
        Action::Blocked(_) => "blocked_native_vortex_operator",
    }
}

fn operator_capillaries(action: &Action, family: &str) -> String {
    match action {
        Action::PrepareLocal | Action::PrepareAndRun(_) => {
            "compatibility_import,prepared_vortex_state,native_vortex_query".to_owned()
        }
        Action::Profile => "metadata_profile,typed_profile_certificate".to_owned(),
        Action::Export(..) => format!("vortex_scan,{family},typed_sink_materialization"),
        Action::Primitive(_) => format!("vortex_scan,{family},bounded_materialization"),
        Action::Blocked(_) => format!("admission_diagnostic,{family},no_fallback_boundary"),
        _ => format!("vortex_scan,{family},typed_boundary"),
    }
}

pub(super) fn native_vortex_plan_source_count(request: &Request, plan: &Plan) -> usize {
    if let Action::PrepareAndRun(prepared) = &plan.action {
        return 1 + usize::from(prepared.right_source.is_some());
    }
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    if plan.action.is_relational() {
        if super::uses_primitive_source_demand(request) {
            return usize::from(request.input_uri.is_some());
        }
        return request
            .sql_statement
            .as_ref()
            .and_then(|statement| statement.source_count().ok())
            .unwrap_or(0);
    }
    1 + usize::from(request.native_vortex_right_input.is_some())
}

fn operation_family(request: &Request, plan: &Plan) -> Option<Family> {
    if plan.action.native().is_relational() {
        return Some(Family::GeneralQuery);
    }
    if let Some(family) = native_vortex_family_from_plan_blocker(plan) {
        return Some(family);
    }
    if matches!(plan.action.native(), Action::Profile) || request.requested_output == "profile" {
        return Some(Family::Profile);
    }
    if let Ok(Some(family)) = normalized_native_vortex_operation_family(request) {
        return Some(family);
    }
    let primitive = match plan.action.native() {
        Action::Primitive(kind) | Action::Export(kind, _) => Some(*kind),
        _ => normalized_vortex_primitive(request),
    };
    primitive
        .map(Family::from_primitive)
        .or_else(|| is_native_vortex_route(request).then_some(Family::GeneralQuery))
}

fn native_vortex_family_from_plan_blocker(plan: &Plan) -> Option<Family> {
    match plan.blocker_id {
        "py-vortex-route-unify-1.native_vortex_aggregate_route_missing" => Some(Family::Aggregate),
        "py-vortex-route-unify-1.native_vortex_join_state_missing" => Some(Family::Join),
        "py-vortex-route-unify-1.native_vortex_top_n_route_missing" => Some(Family::TopN),
        "py-vortex-route-unify-1.native_vortex_cast_route_missing" => Some(Family::Cast),
        "py-vortex-route-unify-1.native_vortex_contains_route_missing" => Some(Family::Contains),
        "py-vortex-route-unify-1.native_vortex_distinct_route_missing" => Some(Family::Distinct),
        "py-vortex-route-unify-1.native_vortex_duplicate_mask_route_missing" => {
            Some(Family::DuplicateMask)
        }
        "py-vortex-route-unify-1.native_vortex_sample_route_missing" => Some(Family::Sample),
        "py-vortex-route-unify-1.native_vortex_expression_project_route_missing" => {
            Some(Family::ExpressionProject)
        }
        "py-vortex-route-unify-1.native_vortex_melt_route_missing" => Some(Family::Melt),
        "py-vortex-route-unify-1.native_vortex_explode_route_missing" => Some(Family::Explode),
        "py-vortex-route-unify-1.native_vortex_pivot_route_missing" => Some(Family::Pivot),
        "py-vortex-route-unify-1.native_vortex_rolling_window_route_missing" => {
            Some(Family::RollingWindow)
        }
        "py-vortex-route-unify-1.native_vortex_profile_route_missing" => Some(Family::Profile),
        "py-vortex-route-unify-1.native_vortex_sink_contract_missing"
        | "py-vortex-route-unify-1.native_vortex_sink_format_missing" => Some(Family::Sink),
        _ => None,
    }
}

fn admitted_native_vortex_next_action(action: &Action) -> Option<&'static str> {
    let primitive = match action {
        Action::RelationalCollect | Action::RelationalWrite(_) => {
            return Some(
                "execute the native relational plan; preparation validates every source schema, type and resource requirement",
            );
        }
        Action::Export(..) => {
            return Some("execute the admitted native Vortex write with the requested targets");
        }
        Action::Profile => {
            return Some(
                "execute the admitted metadata-first native Vortex profile route; broader profile options remain blocked",
            );
        }
        Action::Primitive(kind) => *kind,
        _ => return None,
    };
    Some(match primitive {
        Primitive::Count | Primitive::CountWhere => {
            "execute the admitted native Vortex count primitive route"
        }
        Primitive::Filter | Primitive::Project | Primitive::FilterProject => {
            "execute the admitted native Vortex filter/project primitive route"
        }
        Primitive::Distinct => {
            "execute the admitted native Vortex row-level distinct primitive route with explicit materialization evidence"
        }
        Primitive::DropDuplicates => {
            "execute the admitted native Vortex retained-row drop_duplicates primitive route with explicit row-key retention evidence"
        }
        Primitive::DuplicateMask => {
            "execute the admitted native Vortex duplicate-mask primitive route with explicit row-key state evidence"
        }
        Primitive::Tail => {
            "execute the admitted native Vortex bounded source-order tail primitive route"
        }
        Primitive::Sample => {
            "execute the admitted native Vortex deterministic sample primitive route with a declared seed and row-count or fractional replacement policy"
        }
        Primitive::ExpressionProject => {
            "execute the admitted native Vortex expression-project primitive route with explicit rewrite materialization evidence"
        }
        Primitive::Melt => {
            "execute the admitted native Vortex melt primitive route with explicit row-expansion materialization evidence"
        }
        Primitive::Explode => {
            "execute the admitted native Vortex explode primitive route with explicit list row-expansion materialization evidence"
        }
        Primitive::Pivot => {
            "execute the admitted native Vortex pivot primitive route with explicit wide-reshape materialization evidence"
        }
        Primitive::RollingWindow => {
            "execute the admitted native Vortex rolling-window primitive route with explicit source-order window-state materialization evidence"
        }
        Primitive::Aggregate => {
            "execute the admitted native Vortex scalar aggregate primitive route with explicit aggregate-state materialization evidence"
        }
        Primitive::SortRows => {
            "execute the admitted native Vortex bounded sort/top-N primitive route with explicit order-state materialization evidence"
        }
    })
}

fn capability_status(request: &Request, plan: &Plan) -> &'static str {
    match plan.action.native() {
        Action::Primitive(Primitive::Count | Primitive::CountWhere) => "supported",
        Action::Primitive(_) | Action::RelationalCollect => {
            "supported_with_materialization_boundary"
        }
        Action::RelationalWrite(_) | Action::Export(..) => {
            if only_native_output(plan) {
                "supported_with_materialization_boundary"
            } else {
                "supported_with_explicit_decode_sink_boundary"
            }
        }
        Action::Blocked(_)
            if plan.blocker_id.ends_with("_feature_gated")
                || plan.blocker_id == "cg21.route.native_execution_unavailable" =>
        {
            "feature_gated"
        }
        Action::Blocked(_) if plan.blocker_id.starts_with("py-vortex-route-unify-1.") => {
            "blocked_until_native_route_admitted"
        }
        Action::Blocked(_) if !is_native_vortex_route(request) => "not_applicable",
        Action::Blocked(_) => "blocked_by_public_route_contract",
        _ => "supported",
    }
}

fn required_feature_gate(request: &Request, plan: &Plan) -> &'static str {
    use super::RequiredFeatures as Features;
    if let Some(gate) = plan.action.required_features(plan.preparation_included) {
        return gate.label();
    }
    // An earlier rejection can precede target parsing. Only report what
    // is known about the declaration at that point.
    if !plan.blocker_id.ends_with("_feature_gated")
        && plan.blocker_id != "cg21.route.native_execution_unavailable"
        && normalized_vortex_primitive(request).is_none()
    {
        return "not_applicable";
    }
    if super::requested_writer(&request.requested_output)
        .is_some_and(Format::is_compatibility_binary)
    {
        Features::Compatibility.label()
    } else if request.requested_output == "write_vortex" || !request.fanout_outputs.is_empty() {
        Features::Writer.label()
    } else {
        Features::Primitive.label()
    }
}

fn result_contract(action: &Action) -> &'static str {
    match action {
        Action::Blocked(_) => "none_blocked_before_execution",
        Action::Primitive(Primitive::Count | Primitive::CountWhere) => {
            "bounded_python_scalar_summary_with_native_vortex_evidence"
        }
        Action::Primitive(_) | Action::RelationalCollect => {
            "bounded_python_rows_with_explicit_materialization_boundary"
        }
        Action::RelationalWrite(_) => {
            "native_relational_batches_with_explicit_sink_materialization"
        }
        Action::Profile => "metadata_first_native_vortex_profile_summary",
        Action::Export(..) => {
            "native_vortex_primitive_row_stream_with_explicit_sink_materialization"
        }
        _ => "route_metadata_only",
    }
}

fn sink_contract(request: &Request, plan: &Plan) -> &'static str {
    if plan.blocker_id == "py-vortex-route-unify-1.native_vortex_sink_contract_missing" {
        return "blocked_until_native_vortex_typed_sink_contract";
    }
    if !is_write_request(request) {
        return "not_applicable_collect";
    }
    let Some(primary) = plan.action.targets().and_then(|targets| targets.first()) else {
        return "not_admitted";
    };
    let structured = matches!(
        plan.action.native(),
        Action::Export(Primitive::ExpressionProject, _)
    ) && request
        .vortex_expression_projection
        .as_deref()
        .is_some_and(native_vortex_expression_projection_is_structured);
    let source = if plan.action.native().is_relational() {
        WriterSource::Relational
    } else if structured {
        WriterSource::Structured
    } else {
        WriterSource::Primitive
    };
    writer_contract(primary.format, source)
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum WriterSource {
    Primitive,
    Structured,
    Relational,
    #[cfg(all(feature = "vortex-local-primitives", unix))]
    NativeArrays,
}

pub(super) fn writer_contract(format: Format, source: WriterSource) -> &'static str {
    match format {
        Format::Orc => "native_vortex_result_to_checked_orc_compatibility_sink",
        Format::Vortex if source == WriterSource::Structured => {
            "native_vortex_structured_row_stream_to_vortex_sink"
        }
        Format::Parquet | Format::ArrowIpc | Format::Avro if source == WriterSource::Structured => {
            "native_vortex_structured_row_stream_to_parquet_arrow_avro_compatibility_sink"
        }
        Format::Vortex => "native_vortex_array_stream_to_vortex_sink",
        Format::Parquet => "native_vortex_arrays_to_parquet_compatibility_sink",
        Format::ArrowIpc => "native_vortex_arrays_to_arrow_ipc_compatibility_sink",
        Format::Avro => "native_vortex_arrays_to_avro_compatibility_sink",
        #[cfg(all(feature = "vortex-local-primitives", unix))]
        Format::Json | Format::Jsonl | Format::Csv if source == WriterSource::NativeArrays => {
            "native_vortex_arrays_to_terminal_text_compatibility_sink"
        }
        Format::Json | Format::Jsonl | Format::Csv if source == WriterSource::Relational => {
            "native_relational_batches_to_text_compatibility_sink"
        }
        Format::Json => "native_vortex_row_stream_to_json_array_compatibility_sink",
        Format::Jsonl | Format::Csv => {
            "native_vortex_primitive_row_stream_to_jsonl_csv_compatibility_sink"
        }
    }
}

fn only_native_output(plan: &Plan) -> bool {
    plan.action
        .targets()
        .is_some_and(|targets| targets.iter().all(|t| t.format == Format::Vortex))
}

fn decode_boundary(plan: &Plan) -> &'static str {
    match plan.action.native() {
        Action::Blocked(_) => "not_executed",
        Action::Profile => "metadata_only_no_decode_materialization",
        Action::RelationalCollect => {
            "native_relational_key_execution_and_bounded_result_materialization;provider_decode_bytes_unobserved"
        }
        Action::Export(..) | Action::RelationalWrite(_) if only_native_output(plan) => {
            "native_vortex_writer;provider_decode_bytes_unobserved"
        }
        Action::Export(..) | Action::RelationalWrite(_) => {
            "explicit_compatibility_sink;provider_decode_bytes_unobserved"
        }
        Action::Primitive(Primitive::Count | Primitive::CountWhere) => {
            "native_vortex_scalar_result;provider_decode_bytes_unobserved"
        }
        Action::Primitive(_) => "bounded_result_materialization;provider_decode_bytes_unobserved",
        _ => "prepared_vortex_state_boundary",
    }
}

pub(super) fn route_support_status(plan: &Plan) -> &'static str {
    match plan.action {
        Action::Blocked(_) => "unsupported_boundary",
        Action::PrepareLocal
        | Action::PrepareAndRun(_)
        | Action::PrepareVortex
        | Action::Primitive(
            Primitive::Count
            | Primitive::CountWhere
            | Primitive::Filter
            | Primitive::Project
            | Primitive::FilterProject,
        ) => "global_runtime_supported",
        _ => "production_admitted_local_workflow",
    }
}

pub(super) fn route_runtime_status(plan: &Plan) -> &'static str {
    if matches!(plan.action, Action::Blocked(_)) {
        "blocked_before_execution"
    } else {
        route_support_status(plan)
    }
}

pub(super) fn vortex_middle_status(plan: &Plan) -> &'static str {
    match plan.action {
        Action::RelationalCollect | Action::RelationalWrite(_) => "native_vortex_relational_plan",
        Action::PrepareLocal | Action::PrepareAndRun(_) | Action::PrepareVortex => {
            "prepared_vortex_state"
        }
        Action::Primitive(_) | Action::Export(..) => "native_vortex_primitive",
        Action::Profile => "native_vortex_metadata_profile",
        Action::Blocked(_) => "blocked_or_unsupported",
    }
}

pub(super) fn local_workflow_runtime_profile(plan: &Plan) -> &'static str {
    match plan.action {
        Action::PrepareLocal | Action::PrepareAndRun(_) | Action::PrepareVortex => {
            "product_local_workflow"
        }
        _ => "not_applicable",
    }
}
