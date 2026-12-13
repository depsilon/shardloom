//! Inspection and execution publish the same decisions. Keep the wire names
//! and field order of both schemas, including the execution-only prefix.

use super::{
    CLAIM_BOUNDARY, CommandStatus, ExecutionResources, FACADE_SCHEMA_VERSION, FALLBACK_BOUNDARY,
    PublicVortexPrimitive, PublicWorkflowRoutePlan as Plan, PublicWorkflowRouteRequest as Request,
    ROUTE_DOCS_REF, ROUTE_REPORT_ID, ROUTE_SCHEMA_VERSION, ShardLoomError,
    normalized_vortex_primitive, push_field, spill,
    workflow_contract::{
        local_workflow_runtime_profile, push_native_vortex_contract_fields, route_runtime_status,
        route_support_status, vortex_middle_status,
    },
};

type Fields = Vec<(String, String)>;

pub(super) fn route_fields(request: &Request, plan: &Plan) -> Fields {
    let mut fields = Vec::with_capacity(128);
    let mut report = Report {
        fields: &mut fields,
        prefix: "",
    };
    report.schema();
    report.route(plan);
    report.field(
        "resolved_internal_command",
        plan.resolved_internal_command(),
    );
    report.field("surface", &request.surface);
    for key in ["declared_inputs", "primary_input"] {
        report.field(key, optional_or_none(request.input_uri.as_ref()));
    }
    report.source_format(request);
    let sql = request
        .sql_statement
        .as_ref()
        .or(request.advisory_sql.as_ref());
    report.field("sql_statement_present", sql.is_some().to_string());
    report.field(
        "sql_statement",
        sql.map_or_else(|| "none".into(), |sql| sql.to_string()),
    );
    report.field(
        "plan_summary",
        optional_or_none(request.plan_summary.as_ref()),
    );
    report.outputs(request);
    report.field("execution_policy", &request.execution_policy);
    report.field(
        "materialization_decode_policy",
        &request.materialization_policy,
    );
    report.field("evidence_level", &request.evidence_level);
    report.bounds(request);
    report.contract(request, plan);
    report.primitive(request);
    let resources = request.resources.optional();
    report.declaration(&resources);
    spill::append_request_fields(report.fields, request);
    report.grant(&resources);
    report.execution(plan);
    report.field("route_runtime_status", route_runtime_status(plan));
    report.no_fallback();
    for (key, value) in [
        ("runtime_execution", "false"),
        ("route_side_effect_free", "true"),
        ("side_effect_free", "true"),
        ("source_io_performed", "false"),
        ("output_io_performed", "false"),
        ("execution", "not_performed"),
        ("plan_only", "true"),
    ] {
        report.field(key, value);
    }
    report.blocker(plan);
    report.boundary();
    report.field("claim_gate_status", "route_inspection_only");
    fields
}

pub(super) fn execution_attachment_fields(command: &str, request: &Request, plan: &Plan) -> Fields {
    let mut fields = Vec::with_capacity(128);
    let mut report = Report {
        fields: &mut fields,
        prefix: "public_workflow_",
    };
    report.field("facade_schema_version", FACADE_SCHEMA_VERSION);
    report.schema();
    report.field("facade_command", command);
    report.field("route_attached", "true");
    report.field("surface", &request.surface);
    report.route(plan);
    report.field("route_runtime_status", route_runtime_status(plan));
    report.field(
        "resolved_internal_command",
        plan.resolved_internal_command(),
    );
    report.source_format(request);
    report.execution(plan);
    report.outputs(request);
    report.field("evidence_level", &request.evidence_level);
    report.timing(
        public_workflow_timing_surface(command, plan),
        plan.status == CommandStatus::Success && command != "route",
    );
    report.bounds(request);
    report.field(
        "source_fingerprint_policy",
        request
            .source_fingerprint_policy
            .as_deref()
            .unwrap_or("metadata_only"),
    );
    report.primitive(request);
    let resources = request.resources.optional();
    report.grant(&resources);
    report.blocker(plan);
    report.no_fallback();
    report.boundary();
    report.contract(request, plan);
    spill::append_request_fields(report.fields, request);
    report.declaration(&resources);
    fields
}

#[cfg(all(feature = "vortex-local-primitives", unix))]
pub(super) fn append_hot_runtime_timing_surface_fields(fields: &mut Fields) {
    Report { fields, prefix: "" }.timing("hot_runtime", true);
}

struct Report<'a> {
    fields: &'a mut Fields,
    prefix: &'static str,
}

type Grant = Result<Option<ExecutionResources>, ShardLoomError>;

impl Report<'_> {
    fn field(&mut self, name: &str, value: impl Into<String>) {
        let mut key = String::with_capacity(self.prefix.len() + name.len());
        key.push_str(self.prefix);
        key.push_str(name);
        self.fields.push((key, value.into()));
    }

    fn schema(&mut self) {
        push_field(
            self.fields,
            "public_workflow_route_schema_version",
            ROUTE_SCHEMA_VERSION,
        );
        push_field(
            self.fields,
            "public_workflow_route_report_id",
            ROUTE_REPORT_ID,
        );
        push_field(
            self.fields,
            "public_workflow_route_docs_ref",
            ROUTE_DOCS_REF,
        );
    }

    fn route(&mut self, plan: &Plan) {
        self.field("route_id", plan.route_id());
        self.field("route_status", plan.route_status);
        self.field("route_support_status", route_support_status(plan));
    }

    fn source_format(&mut self, request: &Request) {
        self.field(
            "source_format",
            request.input_format.as_deref().unwrap_or("not_declared"),
        );
    }

    fn outputs(&mut self, request: &Request) {
        self.field("requested_output", &request.requested_output);
        self.field("output_ref", optional_or_none(request.output_ref.as_ref()));
        self.field(
            "fanout_output_count",
            request.fanout_outputs.len().to_string(),
        );
        self.field("fanout_outputs", fanout_outputs_field(request));
    }

    fn bounds(&mut self, request: &Request) {
        self.field("bounded_request", request.bounded.to_string());
        self.field("allow_overwrite", request.allow_overwrite.to_string());
    }

    fn contract(&mut self, request: &Request, plan: &Plan) {
        push_native_vortex_contract_fields(self.fields, self.prefix, request, plan);
    }

    fn primitive(&mut self, request: &Request) {
        self.field(
            "vortex_primitive",
            normalized_vortex_primitive(request).map_or("none", PublicVortexPrimitive::as_str),
        );
        self.field(
            "vortex_predicate",
            optional_or_none(request.vortex_predicate.as_ref()),
        );
        self.field(
            "vortex_columns",
            optional_or_none(request.vortex_columns.as_ref()),
        );
        self.field(
            "vortex_source_order_limit",
            optional_or_none(request.vortex_source_order_limit.as_ref()),
        );
        self.field(
            "vortex_sample_seed",
            optional_or_none(request.vortex_sample_seed.as_ref()),
        );
        self.field(
            "vortex_sample_fraction",
            optional_or_none(request.vortex_sample_fraction.as_ref()),
        );
        self.field(
            "vortex_sample_replacement",
            request.vortex_sample_replacement.to_string(),
        );
        self.field(
            "vortex_sample_weight_column",
            optional_or_none(request.vortex_sample_weight_column.as_ref()),
        );
        self.field(
            "vortex_duplicate_keep",
            request.vortex_duplicate_keep.as_deref().unwrap_or("first"),
        );
        self.field(
            "vortex_deduplicate_key_columns",
            optional_or_none(request.vortex_deduplicate_key_columns.as_ref()),
        );
        self.field(
            "vortex_expression_projection_present",
            request.vortex_expression_projection.is_some().to_string(),
        );
        self.field(
            "vortex_expression_projection_changed_columns",
            expression_projection_changed_columns(request.vortex_expression_projection.as_ref()),
        );
        self.field(
            "vortex_melt_projection_present",
            request.vortex_melt_projection.is_some().to_string(),
        );
        self.field(
            "vortex_explode_projection_present",
            request.vortex_explode_projection.is_some().to_string(),
        );
        self.field(
            "vortex_pivot_projection_present",
            request.vortex_pivot_projection.is_some().to_string(),
        );
        self.field(
            "vortex_rolling_window_present",
            request.vortex_rolling_window.is_some().to_string(),
        );
        self.field(
            "vortex_aggregate_present",
            request.vortex_aggregate.is_some().to_string(),
        );
        self.field(
            "vortex_sort_rows_present",
            request.vortex_sort_rows.is_some().to_string(),
        );
        self.field(
            "vortex_sort_tie_policy",
            sort_rows_tie_policy(request.vortex_sort_rows.as_ref()),
        );
    }

    fn declaration(&mut self, resources: &Grant) {
        if let Ok(Some(grant)) = resources {
            crate::execution_resources::append_declaration_fields(self.fields, *grant);
        }
    }

    fn grant(&mut self, resources: &Grant) {
        let (memory, parallelism) = match resources {
            Ok(Some(grant)) => (
                grant
                    .whole_gib()
                    .map_or_else(|| "unavailable".to_owned(), |gib| gib.to_string()),
                grant.max_parallelism().to_string(),
            ),
            Ok(None) => ("unavailable".to_owned(), "unavailable".to_owned()),
            Err(_) => ("invalid".to_owned(), "invalid".to_owned()),
        };
        self.field("memory_gb", memory);
        self.field("max_parallelism", &parallelism);
        self.field("requested_max_parallelism", parallelism);
        self.field("dynamic_parallelism_floor_applied", "false");
    }

    fn execution(&mut self, plan: &Plan) {
        self.field("start_state", plan.start_state);
        self.field(
            "vortex_normalization_point",
            plan.vortex_normalization_point,
        );
        self.field("vortex_middle_status", vortex_middle_status(plan));
        self.field(
            "underlying_runtime_command",
            plan.resolved_internal_command(),
        );
        self.field(
            "local_workflow_runtime_profile",
            local_workflow_runtime_profile(plan),
        );
        self.field("execution_mode", plan.execution_mode);
        self.field(
            "preparation_included",
            plan.preparation_included.to_string(),
        );
        self.field(
            "query_timing_starts_after_preparation",
            plan.query_timing_starts_after_preparation.to_string(),
        );
    }

    fn timing(&mut self, surface: &str, runtime: bool) {
        self.field("timing_surface", surface);
        self.field(
            "actual_evidence_tier",
            if runtime {
                "metadata_sink"
            } else {
                "diagnostic_only"
            },
        );
        self.field("route_total_timing_reported", "false");
        self.field("result_sink_timing_included_in_route_total", "false");
        self.field("evidence_render_timing_included_in_route_total", "false");
        self.field(
            "timing_claim_boundary",
            if runtime {
                "runtime_route_evidence_only_no_benchmark_or_publication_claim"
            } else {
                "route_readiness_only_no_benchmark_runtime_claim"
            },
        );
    }

    fn no_fallback(&mut self) {
        self.field("fallback_attempted", "false");
        self.field("external_engine_invoked", "false");
    }

    fn blocker(&mut self, plan: &Plan) {
        self.field("blocker_id", plan.blocker_id);
        self.field("blocker_reason", plan.blocker_reason);
    }

    fn boundary(&mut self) {
        self.field("claim_boundary", CLAIM_BOUNDARY);
        self.field("fallback_boundary", FALLBACK_BOUNDARY);
    }
}

fn optional_or_none(value: Option<&String>) -> String {
    value.cloned().unwrap_or_else(|| "none".to_string())
}

fn expression_projection_changed_columns(value: Option<&String>) -> String {
    let Some(value) = value else {
        return "none".to_string();
    };
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(value) else {
        return "invalid".to_string();
    };
    let Some(rewrites) = payload
        .get("rewrites")
        .and_then(serde_json::Value::as_array)
    else {
        return "none".to_string();
    };
    let mut columns = std::collections::BTreeSet::new();
    for rewrite in rewrites {
        let Some(object) = rewrite.as_object() else {
            continue;
        };
        let column = object
            .get("target_column")
            .or_else(|| object.get("target"))
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|value| !value.is_empty());
        if let Some(column) = column {
            columns.insert(column.to_string());
        }
    }
    if columns.is_empty() {
        "none".to_string()
    } else {
        columns.into_iter().collect::<Vec<_>>().join(",")
    }
}

fn sort_rows_tie_policy(value: Option<&String>) -> String {
    let Some(value) = value else {
        return "none".to_string();
    };
    let Ok(payload) = serde_json::from_str::<serde_json::Value>(value) else {
        return "invalid".to_string();
    };
    payload
        .get("tie_policy")
        .or_else(|| payload.get("keep"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("first")
        .to_string()
}

fn fanout_outputs_field(request: &Request) -> String {
    if request.fanout_outputs.is_empty() {
        "none".to_string()
    } else {
        request.fanout_outputs.join(";")
    }
}

fn public_workflow_timing_surface(command: &str, plan: &Plan) -> &'static str {
    if plan.status != CommandStatus::Success {
        return "route_inspection_no_timing";
    }
    match command {
        "run" => "hot_runtime",
        "prepare" => "prepare_runtime",
        _ => "route_inspection_no_timing",
    }
}
